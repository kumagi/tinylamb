/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "table/table_statistics.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <istream>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <ostream>
#include <random>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/crc32c.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/flat_hash_map.hpp"
#include "common/fulltext_analyzer.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/platform/random.hpp"
#include "common/query_grant.hpp"
#include "common/serdes.hpp"
#include "common/string_util.hpp"
#include "common/sublime_sketch.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/unary_expression.hpp"
#include "index/lsm_index.hpp"
#include "page/page_manager.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

// Stats v9 (ADR-0011): single canonical TLSTMET9 / TLSTCOL9 / TLSTFD09 /
// TLSTSMP9 / TLSTEXT9 / TLCSST09 codecs; stats v8, legacy monolithic TLSTATS
// v7, TLSTMET7, and kTlcsStatsNormsMagic are retired and rejected fail-closed.
constexpr size_t kMaxSublimeSketchBytes = size_t{36} * 1024;
constexpr size_t kStoredStringPrefixLength = 64;
constexpr size_t kMaxOrderTrackBytes = 256;
constexpr size_t kMaxCompactCompositeBytes = 128;
constexpr size_t kMaxRowSampleCellBytes = 256;
constexpr size_t kStatSampleSize = 16384;
constexpr size_t kMinStatSampleSize = 1024;
constexpr size_t kDefaultLpCmWidth = 2048;
constexpr size_t kMaxLpCmWidth = 16384;
constexpr size_t kLpCmRows = 4;
constexpr size_t kLpSpaceSavingCap = 256;
constexpr size_t kMaxAutoCompositeLpEntries = 4;
constexpr size_t kMaxAutoCondLpEntries = 8;
constexpr size_t kMaxAutoCondBuckets = 16;
constexpr size_t kCondLpExactKeyCap = kLpSpaceSavingCap;
constexpr size_t kCondLpSketchWidth = 256;
constexpr size_t kCompositeLpMaxSketchWidth = 1024;
constexpr size_t kMaxCondValBytes = 128;
constexpr size_t kMaxTrackedBigrams = 8192;
constexpr size_t kMaxBigramScanBytes = size_t{64} << 10;
constexpr size_t kMaxBigramIndexedScanBytes = size_t{1} << 20;
constexpr size_t kMaxArrayElemSample = 1024;
constexpr size_t kMaxTrackedJsonKeys = 256;
constexpr size_t kMaxJsonKeyScanBytes = size_t{1} << 20;
constexpr size_t kMaxIndexPrefixHlls = 64;
constexpr size_t kMaxGapSplits = 64;
constexpr size_t kStatsMemoryBatchBytes = size_t{64} << 10;
constexpr size_t kBlockSampleMorselThreshold = 4096;
constexpr size_t kBlockSampleMorselTarget = 1024;
constexpr uint64_t kStatsRngSeed = 0x544C53544D455438ULL;
constexpr double kNormRelTol = 1e-9;

double RoundUpU64ToDouble(uint64_t n) noexcept {
  const double d = static_cast<double>(n);
  if (n > (uint64_t{1} << 53U)) {
    return std::nextafter(d, std::numeric_limits<double>::infinity());
  }
  return d;
}

double RoundUpNormCushion(double v, bool exact_int_within_53) noexcept {
  if (!(v > 0.0) || !std::isfinite(v)) {
    return 0.0;
  }
  if (exact_int_within_53) {
    return v;
  }
  const double bumped = v * (1.0 + 1e-12);
  if (!std::isfinite(bumped)) {
    return std::numeric_limits<double>::max();
  }
  return std::nextafter(bumped, std::numeric_limits<double>::infinity());
}

bool LeWithinNormTol(double a, double b) noexcept {
  return a <= b * (1.0 + kNormRelTol);
}

void StoreLe64(uint8_t* dst, uint64_t v) noexcept {
  for (size_t i = 0; i < 8; ++i) {
    dst[i] = static_cast<uint8_t>((v >> (i * 8U)) & 0xFFU);
  }
}

void StoreLe32(uint8_t* dst, uint32_t v) noexcept {
  for (size_t i = 0; i < 4; ++i) {
    dst[i] = static_cast<uint8_t>((v >> (i * 8U)) & 0xFFU);
  }
}

constexpr size_t SatAddSize(size_t a, size_t b) noexcept {
  return a > std::numeric_limits<size_t>::max() - b
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

constexpr size_t SatMulSize(size_t a, size_t b) noexcept {
  if (a == 0 || b == 0) {
    return 0;
  }
  return a > std::numeric_limits<size_t>::max() / b
             ? std::numeric_limits<size_t>::max()
             : a * b;
}

QueryMemoryGrant* ResolveStatsGrant(QueryMemoryGrant* explicit_grant) noexcept {
  if (explicit_grant != nullptr) {
    return explicit_grant;
  }
  if (OocQueryScope* scope = OocQueryScope::CurrentScope(); scope != nullptr) {
    return scope->Grant();
  }
  return nullptr;
}

size_t AvailableStatsMemoryBytes(const QueryMemoryGrant* grant) noexcept {
  if (grant != nullptr && !grant->Unlimited()) {
    const size_t granted = grant->GrantedBytes();
    const size_t used = grant->UsedBytes();
    return granted > used ? granted - used : 0;
  }
  const auto& budget = ProcessMemoryBudget::Global();
  if (budget.Unlimited()) {
    return std::numeric_limits<size_t>::max();
  }
  const size_t pool_max = budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  const size_t pool_used = budget.QueryUsed();
  const size_t pool_avail = pool_max > pool_used ? pool_max - pool_used : 0;
  return std::min(budget.Available(), pool_avail);
}

// Batched (64 KiB) RAII reservation against an active limited QueryMemoryGrant
// or ProcessMemoryBudget::Global() (kQuery pool) to avoid per-row atomics.
class StatsMemoryTracker {
 public:
  explicit StatsMemoryTracker(QueryMemoryGrant* grant = nullptr) noexcept {
    if (grant != nullptr && !grant->Unlimited()) {
      grant_ = grant;
      alive_ = grant->LifetimeToken();
    }
  }
  StatsMemoryTracker(const StatsMemoryTracker&) = delete;
  StatsMemoryTracker& operator=(const StatsMemoryTracker&) = delete;
  StatsMemoryTracker(StatsMemoryTracker&& other) noexcept
      : grant_(std::exchange(other.grant_, nullptr)),
        alive_(std::move(other.alive_)),
        reserved_(std::exchange(other.reserved_, 0)) {}
  StatsMemoryTracker& operator=(StatsMemoryTracker&& other) noexcept {
    if (this != &other) {
      ReleaseAll();
      grant_ = std::exchange(other.grant_, nullptr);
      alive_ = std::move(other.alive_);
      reserved_ = std::exchange(other.reserved_, 0);
    }
    return *this;
  }
  ~StatsMemoryTracker() { ReleaseAll(); }

  [[nodiscard]] bool SyncTo(size_t needed_bytes, bool allow_reclaim = false) {
    if (needed_bytes <= reserved_) {
      return true;
    }
    const size_t diff = needed_bytes - reserved_;
    const size_t max_delta = std::numeric_limits<size_t>::max() - reserved_;
    const size_t batched =
        diff > max_delta - std::min(max_delta, kStatsMemoryBatchBytes)
            ? diff
            : ((diff + kStatsMemoryBatchBytes - 1) / kStatsMemoryBatchBytes) *
                  kStatsMemoryBatchBytes;
    if (TryReserveDelta(batched, allow_reclaim)) {
      reserved_ += batched;
      return true;
    }
    if (batched != diff && TryReserveDelta(diff, allow_reclaim)) {
      reserved_ += diff;
      return true;
    }
    return false;
  }

  void ReleaseAll() noexcept {
    const size_t bytes = std::exchange(reserved_, 0);
    if (bytes == 0) {
      return;
    }
    if (grant_ != nullptr) {
      if (const auto anchor = alive_.lock(); anchor != nullptr) {
        std::shared_lock lk(anchor->mu);
        if (anchor->alive) {
          grant_->ReleaseConsumed(bytes);
        }
      }
      return;
    }
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kQuery, bytes);
  }

 private:
  [[nodiscard]] bool TryReserveDelta(size_t delta, bool allow_reclaim) {
    if (delta == 0) {
      return true;
    }
    if (grant_ != nullptr) {
      if (const auto anchor = alive_.lock(); anchor != nullptr) {
        std::shared_lock lk(anchor->mu);
        if (anchor->alive) {
          return grant_->TryConsume(delta);
        }
      }
      return false;
    }
    auto& budget = ProcessMemoryBudget::Global();
    if (allow_reclaim) {
      return budget.TryReserveWithReclaim(MemoryPoolKind::kQuery, delta);
    }
    return budget.TryReserve(MemoryPoolKind::kQuery, delta,
                             /*respect_soft_limit=*/false);
  }

  QueryMemoryGrant* grant_{nullptr};
  std::weak_ptr<const QueryMemoryGrant::LifetimeAnchor> alive_;
  size_t reserved_{0};
};

template <typename T>
constexpr double Dbl(T v) noexcept {
  return static_cast<double>(v);
}

template <typename T>
constexpr uint64_t U64(T v) noexcept {
  return static_cast<uint64_t>(v);
}

size_t Utf8SafePrefixLength(std::string_view s, size_t max_bytes) noexcept {
  if (s.size() <= max_bytes ||
      (static_cast<unsigned char>(s[max_bytes]) & 0xC0U) != 0x80U) {
    return std::min(s.size(), max_bytes);
  }
  size_t len = max_bytes;
  for (size_t back = 0;
       len > 0 && back < 3 &&
       (static_cast<unsigned char>(s[len - 1]) & 0xC0U) == 0x80U;
       ++back) {
    --len;
  }
  return (len > 0 && (static_cast<unsigned char>(s[len - 1]) & 0xC0U) == 0xC0U)
             ? len - 1
             : max_bytes;
}

uint64_t StatsHashBytes64(std::string_view s) noexcept {
  constexpr uint64_t kMul = 0xc6a4a7935bd1e995ULL;
  uint64_t h = 0x9e3779b97f4a7c15ULL ^ (s.size() * kMul);
  const char* p = s.data();
  size_t n = s.size();
  for (; n >= 8; p += 8, n -= 8) {
    uint64_t w = 0;
    std::memcpy(&w, p, 8);
    w *= kMul;
    w ^= w >> 47;
    h = (h ^ (w * kMul)) * kMul;
  }
  if (n > 0) {
    uint64_t tail = 0;
    std::memcpy(&tail, p, n);
    h = (h ^ tail) * kMul;
  }
  return SplitMix64Finalizer(h);
}

uint64_t HashFoldedVarChar(std::string_view sv) {
  return SplitMix64Finalizer(U64(HashFoldedForCollation(sv)));
}

// Deterministic, canonical-distinct 64-bit hash used by persisted HLL sketches
// and FD detection. Folds -0.0 == +0.0 and all NaN payloads, distinguishes
// INT64 from UINT64, normalizes NUMERIC scales, and folds und:ci VARCHAR.
// NOLINTNEXTLINE(misc-no-recursion)
uint64_t HashFullValue(const Value& value,
                       Collation override_coll = Collation::kNone) {
  switch (value.type) {
    case ValueType::kNull:
      return SplitMix64Finalizer(0x9e3779b97f4a7c15ULL);
    case ValueType::kInt64: {
      const uint64_t tag =
          value.IsUnsigned() ? 0x5549363400000001ULL : 0x494E363400000001ULL;
      return SplitMix64Finalizer(
          HashCombine64(tag, SplitMix64Finalizer(U64(value.value.int_value))));
    }
    case ValueType::kDate:
      return SplitMix64Finalizer(
          HashCombine64(0x4441544500000001ULL,
                        SplitMix64Finalizer(U64(value.value.int_value))));
    case ValueType::kTime:
      return SplitMix64Finalizer(
          HashCombine64(0x54494D4500000001ULL,
                        SplitMix64Finalizer(U64(value.value.int_value))));
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      const uint64_t tag = value.type == ValueType::kTimestamp
                               ? 0x5453545000000001ULL
                               : 0x4454494D00000001ULL;
      const TimestampValue ts = value.value.timestamp_value;
      uint64_t h = HashCombine64(tag, SplitMix64Finalizer(U64(ts.seconds)));
      h = HashCombine64(h, SplitMix64Finalizer(U64(ts.nanos)));
      return SplitMix64Finalizer(h);
    }
    case ValueType::kInterval: {
      const IntervalValue& iv = value.AsInterval();
      uint64_t h = 0x494E545600000001ULL;
      h = HashCombine64(h, SplitMix64Finalizer(U64(iv.months)));
      h = HashCombine64(h, SplitMix64Finalizer(U64(iv.days)));
      h = HashCombine64(h, SplitMix64Finalizer(U64(iv.nanos)));
      return SplitMix64Finalizer(h);
    }
    case ValueType::kDouble: {
      const double d = value.value.double_value;
      uint64_t bits = 0;
      if (std::isnan(d)) {
        bits = 0x7ff8000000000000ULL;
      } else if (d == 0.0) {
        bits = 0;
      } else {
        bits = std::bit_cast<uint64_t>(d);
      }
      return SplitMix64Finalizer(
          HashCombine64(0x4636340000000001ULL, SplitMix64Finalizer(bits)));
    }
    case ValueType::kNumeric:
      return SplitMix64Finalizer(HashCombine64(
          0x4E554D3132380001ULL, value.value.numeric_value.Hash()));
    case ValueType::kVarChar: {
      if (value.IsJson()) {
        return SplitMix64Finalizer(
            HashCombine64(0x4A534F4E00000001ULL,
                          StatsHashBytes64(value.value.varchar_value)));
      }
      const bool ci = override_coll == Collation::kCaseInsensitive ||
                      CollationOf(value) == Collation::kCaseInsensitive;
      return ci ? HashFoldedVarChar(value.value.varchar_value)
                : StatsHashBytes64(value.value.varchar_value);
    }
    case ValueType::kBytes: {
      const uint64_t h = StatsHashBytes64(value.value.varchar_value);
      return value.IsVector() ? SplitMix64Finalizer(h ^ 0x564543544f525631ULL)
                              : h;
    }
    case ValueType::kArray: {
      uint64_t h = HashCombine64(0x4152525900000001ULL,
                                 StatsHashBytes64(CanonicalArrayElementType(
                                     value.ArrayElementSqlType())));
      h = HashCombine64(h, U64(value.ArrayElements().size()));
      for (const Value& elem : value.ArrayElements()) {
        h = HashCombine64(h, HashFullValue(elem));
      }
      return SplitMix64Finalizer(h);
    }
    case ValueType::kStruct: {
      uint64_t h = HashCombine64(0x5354524300000001ULL,
                                 U64(value.StructFields().size()));
      for (const auto& [_, field] : value.StructFields()) {
        h = HashCombine64(h, HashFullValue(field));
      }
      return SplitMix64Finalizer(h);
    }
  }
  return SplitMix64Finalizer(0);
}

// Inline equivalent of StatsHashValueV9 for 12-byte scalar payloads
// (kInt64, kDate, kTime, and canonicalized kDouble bits).
[[nodiscard]] constexpr uint64_t HashScalar12V9(ValueType vt, bool is_unsigned,
                                                uint64_t payload,
                                                uint64_t seed) noexcept {
  constexpr uint64_t kMul = 0xC6A4A7935BD1E995ULL;
  const uint64_t hdr = static_cast<uint64_t>(static_cast<uint8_t>(vt)) |
                       (static_cast<uint64_t>(is_unsigned ? 1U : 0U) << 8U);
  uint64_t w = hdr | (payload << 32U);
  w *= kMul;
  w ^= w >> 47U;
  w *= kMul;
  uint64_t h = (seed ^ (uint64_t{12} * kMul)) ^ w;
  h *= kMul;
  h ^= (payload >> 32U);
  h *= kMul;
  return SplitMix64Finalizer(h);
}

[[nodiscard]] constexpr int CompareIntWithSign(int64_t a, bool au, int64_t b,
                                               bool bu) noexcept {
  if (au || bu) {
    if (!au && a < 0) {
      return -1;
    }
    if (!bu && b < 0) {
      return 1;
    }
    const uint64_t ua = U64(a);
    const uint64_t ub = U64(b);
    return ua < ub ? -1 : (ua > ub ? 1 : 0);
  }
  return a < b ? -1 : (a > b ? 1 : 0);
}

// Exact strictly-open (0, 1) IEEE-754 binary64 draw using 52 random bits plus
// the exact 53rd half-ULP bit (never rounds to 0.0 or 1.0).
[[nodiscard]] inline double UniformOpen01(std::mt19937_64& rng) noexcept {
  constexpr double kInv2Pow52 = 1.0 / 4503599627370496.0;
  const uint64_t u = rng() >> 12U;
  return (static_cast<double>(u) + 0.5) * kInv2Pow52;
}

// Deterministic Li (1994) Algorithm L geometric-skip reservoir sampler:
// O(k * (1 + log(n / k))) RNG draws instead of O(n), producing an exact uniform
// sample without replacement identical across row-major and block callers.
struct ReservoirSkipState {
  double w{1.0};
  uint64_t next_pick{0};  // 1-based `seen` index; 0 means not yet armed.
  bool fallback_alg_r{false};

  void MarkMerged() noexcept {
    w = 1.0;
    next_pick = 0;
    fallback_alg_r = true;
  }

  void ArmNext(uint64_t cur_seen, size_t cap, std::mt19937_64& rng) noexcept {
    constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
    if (cur_seen >= kMaxU64 - 1ULL) {
      next_pick = kMaxU64;
      return;
    }
    const double u1 = UniformOpen01(rng);
    w *= std::exp(std::log(u1) / static_cast<double>(cap));
    if (!(w > 0.0 && w < 1.0)) {
      next_pick = kMaxU64;
      return;
    }
    const double denom = std::log1p(-w);
    if (!(denom < 0.0)) {
      next_pick = kMaxU64;
      return;
    }
    const double u2 = UniformOpen01(rng);
    const double skip_d = std::floor(std::log(u2) / denom);
    const uint64_t max_skip = kMaxU64 - cur_seen - 1ULL;
    if (!(skip_d >= 0.0)) {
      next_pick = cur_seen + 1ULL;
    } else if (skip_d >= static_cast<double>(max_skip)) {
      next_pick = kMaxU64;
    } else {
      next_pick = cur_seen + 1ULL + static_cast<uint64_t>(skip_d);
    }
  }

  // Returns replacement slot in [0, cap - 1] when 1-based `seen` (> cap) is
  // picked, or `cap` when skipped.
  [[nodiscard]] size_t TryPick(uint64_t seen, size_t cap,
                               std::mt19937_64& rng) noexcept {
    if (fallback_alg_r) {
      const uint64_t slot = platform::UniformInt<uint64_t>(rng, 0, seen - 1ULL);
      return slot < cap ? static_cast<size_t>(slot) : cap;
    }
    if (next_pick == 0) {
      ArmNext(seen - 1ULL, cap, rng);
    }
    if (seen != next_pick || seen == std::numeric_limits<uint64_t>::max()) {
      return cap;
    }
    const auto slot =
        static_cast<size_t>(platform::UniformInt<uint64_t>(rng, 0, cap - 1U));
    if (seen < std::numeric_limits<uint64_t>::max()) {
      ArmNext(seen, cap, rng);
    }
    return slot;
  }
};

uint64_t ValueWidthBytes(const Value& value) {
  switch (value.type) {
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return value.value.varchar_value.size();
    case ValueType::kNumeric:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      return 16;
    case ValueType::kInterval:
      return sizeof(IntervalValue);
    case ValueType::kArray:
    case ValueType::kStruct:
      return value.Size();
    default:
      return sizeof(int64_t);
  }
}

using stats::HllSketch;

template <typename T>
void MergeUniformReservoir(std::vector<T>* dst, size_t n1, std::vector<T>* src,
                           size_t n2, size_t cap, std::mt19937_64* rng) {
  if (n2 == 0) {
    return;
  }
  if (n1 == 0) {
    *dst = std::move(*src);
    return;
  }
  if (n1 + n2 <= cap) {
    dst->insert(dst->end(), std::make_move_iterator(src->begin()),
                std::make_move_iterator(src->end()));
    return;
  }
  size_t r1 = n1, r2 = n2, k1 = 0, k2 = 0;
  for (size_t d = 0; d < cap; ++d) {
    if (platform::UniformInt<uint64_t>(*rng, 0, r1 + r2 - 1) < r1) {
      ++k1, --r1;
    } else {
      ++k2, --r2;
    }
  }
  k1 = std::min(k1, dst->size());
  k2 = std::min(k2, src->size());
  auto shuffle_k = [&](std::vector<T>& v, size_t k) {
    for (size_t i = 0; i < k; ++i) {
      const auto j = static_cast<size_t>(
          platform::UniformInt<uint64_t>(*rng, i, v.size() - 1));
      if (j != i) {
        std::swap(v[i], v[j]);
      }
    }
  };
  shuffle_k(*dst, k1);
  dst->resize(k1);
  dst->reserve(k1 + k2);
  shuffle_k(*src, k2);
  dst->insert(
      dst->end(), std::make_move_iterator(src->begin()),
      std::make_move_iterator(src->begin() + static_cast<std::ptrdiff_t>(k2)));
}

struct CompactResult {
  Value value;
  bool truncated{false};
  bool omitted{false};
};

CompactResult CompactValueWithInfo(
    const Value& value, size_t max_bytes = kStoredStringPrefixLength) {
  if (value.IsVector()) {
    // VECTOR payloads are summarized by VectorColumnStatistics, never
    // truncated or retained in scalar reservoirs/boundaries/MCVs.
    return CompactResult{.value = Value{}, .truncated = true, .omitted = true};
  }
  if (value.type == ValueType::kArray || value.type == ValueType::kStruct) {
    if (value.Size() > kMaxCompactCompositeBytes) {
      return CompactResult{
          .value = Value{}, .truncated = true, .omitted = true};
    }
    return CompactResult{.value = value, .truncated = false, .omitted = false};
  }
  if (value.type != ValueType::kVarChar && value.type != ValueType::kBytes) {
    return CompactResult{.value = value, .truncated = false, .omitted = false};
  }
  if (value.value.varchar_value.size() <= max_bytes) {
    return CompactResult{.value = value, .truncated = false, .omitted = false};
  }
  const size_t safe_len =
      value.type == ValueType::kVarChar
          ? Utf8SafePrefixLength(value.value.varchar_value, max_bytes)
          : max_bytes;
  const std::string_view prefix = value.value.varchar_value.substr(0, safe_len);
  Value out = value.type == ValueType::kVarChar ? Value(std::string(prefix))
                                                : Value::Bytes(prefix);
  // Value::Collation() carries the full per-Value tag (binary, und:ci, JSON).
  return CompactResult{.value = out.WithCollation(value.Collation()),
                       .truncated = true,
                       .omitted = false};
}

bool CompactFrequencies(std::vector<ValueFrequency>* frequencies,
                        size_t max_bytes = kStoredStringPrefixLength) {
  bool any_truncated = false;
  for (ValueFrequency& f : *frequencies) {
    CompactResult res = CompactValueWithInfo(f.value, max_bytes);
    if (!res.omitted) {
      f.value = std::move(res.value);
    }
    if (res.truncated) {
      f.truncated = true;
    }
    any_truncated = any_truncated || f.truncated;
  }
  return any_truncated;
}

bool IsPrefixOrderAmbiguous(const Value& a, bool a_trunc, const Value& b,
                            bool b_trunc, bool case_insensitive) {
  if (!a_trunc && !b_trunc) {
    return false;
  }
  if ((a.type == ValueType::kVarChar || a.type == ValueType::kBytes) &&
      a.type == b.type) {
    const std::string_view sa = a.value.varchar_value;
    const std::string_view sb = b.value.varchar_value;
    const size_t m = std::min(sa.size(), sb.size());
    if (!((sa.size() == m && a_trunc) || (sb.size() == m && b_trunc))) {
      return false;
    }
    if (a.type == ValueType::kVarChar) {
      return CompareVarCharForOrderBy(sa.substr(0, m), sb.substr(0, m),
                                      case_insensitive) == 0;
    }
    return sa.substr(0, m) == sb.substr(0, m);
  }
  return true;
}

struct SampleItem {
  Value value;
  uint64_t pos{0};
  uint64_t full_hash{0};
  uint32_t full_len{0};
  bool truncated{false};
  bool has_full_hash{false};
};

struct CollectedColumn {
  size_t non_null_count{0};
  size_t null_count{0};
  size_t nan_count{0};
  size_t distinct_count{0};
  std::optional<ColumnMinMax> min_max;
  std::vector<HistogramBucket> histogram;
  std::vector<ValueFrequency> lowest;
  std::vector<ValueFrequency> highest;
  std::vector<ValueFrequency> most_common;
  double correlation{0.0};
  double degree_l1_norm{0.0};
  double degree_l2_norm{0.0};
  double degree_l4_norm{0.0};
  double degree_linf_norm{0.0};
  double degree_l2_est{0.0};
  double avg_width_bytes{0.0};
  uint8_t collation{0};
  bool norms_exact_upper{false};
  bool linf_exact_upper{false};
  bool is_non_decreasing{false};
  bool has_truncated_values{false};
  bool is_unsigned{false};
  bool is_json{false};
  bool is_bool{false};
  std::shared_ptr<const HllSketch> hll;
  std::shared_ptr<const BigramDfStats> bigram_df;
  std::shared_ptr<const CompositeColumnStats> composite_stats;
};

ColumnStats BuildColumnStatsFromCollected(ValueType type, CollectedColumn&& c) {
  ColumnStats stats = ColumnStats::FromRawParts(
      type, c.non_null_count, c.null_count, c.distinct_count,
      std::move(c.histogram), std::move(c.lowest), std::move(c.highest),
      std::move(c.most_common), c.correlation, c.degree_l2_norm,
      c.degree_linf_norm, c.avg_width_bytes, c.collation, c.norms_exact_upper,
      /*is_measured=*/true, c.is_non_decreasing, c.distinct_count,
      std::move(c.hll), c.has_truncated_values);
  stats.SetTypeFlags(c.is_unsigned, c.is_json, c.is_bool);
  stats.SetNanCount(c.nan_count);
  stats.SetMinMax(std::move(c.min_max));
  stats.SetNormsV9(c.degree_l1_norm, c.degree_l2_norm, c.degree_l4_norm,
                   c.degree_linf_norm, c.degree_l2_est, c.norms_exact_upper,
                   c.linf_exact_upper);
  if (c.bigram_df != nullptr) {
    stats.SetBigramDf(std::move(c.bigram_df));
  }
  if (c.composite_stats != nullptr) {
    stats.SetCompositeStats(std::move(c.composite_stats));
  }
  return stats;
}

long double Position(const Value& value, uint8_t collation = 0,
                     size_t offset = 0);
bool IsValidScalarElemValue(const Value& v) noexcept;

bool IsDoubleNaN(const Value& v) noexcept {
  return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
}

bool ValueContainsNaNRec(const Value& v,  // NOLINT(misc-no-recursion)
                         size_t depth) noexcept {
  if (v.IsNull() || depth > Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (v.type == ValueType::kDouble) {
    return std::isnan(v.value.double_value);
  }
  if (v.type == ValueType::kArray) {
    return std::ranges::any_of(v.ArrayElements(), [depth](const Value& e) {
      return ValueContainsNaNRec(e, depth + 1);
    });
  }
  if (v.type == ValueType::kStruct) {
    return std::ranges::any_of(v.StructFields(), [depth](const auto& f) {
      return ValueContainsNaNRec(f.second, depth + 1);
    });
  }
  return false;
}

bool SameValue(const Value& left, const Value& right) {
  return left.type == right.type && left == right;
}

// Indices of the first occurrence of each distinct value in `vals` (same
// ValueType and CompareUnderCollation == 0), in original order: an
// O(n log n) replacement for pairwise any_of/none_of IN-list dedup that keeps
// first-occurrence order (and thus floating-point summation order).
std::vector<size_t> FirstDistinctValueIndices(const std::vector<Value>& vals,
                                              Collation coll) {
  // Mirrors IsCollatableText (type/collation.cpp) so CompareUnderCollation's
  // case-insensitive and binary branches never mix inside one sort group,
  // keeping the comparator a strict weak ordering.
  const auto ci_text = [coll](const Value& v) {
    return coll == Collation::kCaseInsensitive &&
           v.type == ValueType::kVarChar && !v.IsInterval() && !v.IsJson();
  };
  const auto same_group = [&](const Value& a, const Value& b) {
    return a.type == b.type && ci_text(a) == ci_text(b);
  };
  std::vector<size_t> order(vals.size());
  std::iota(order.begin(), order.end(), size_t{0});
  // stable_sort never walks out of bounds even if a comparator is inconsistent.
  std::ranges::stable_sort(order, [&](size_t a, size_t b) {
    const Value& x = vals[a];
    const Value& y = vals[b];
    if (x.type != y.type) {
      return x.type < y.type;
    }
    if (const bool cx = ci_text(x), cy = ci_text(y); cx != cy) {
      return !cx;
    }
    const int c = CompareUnderCollation(x, y, coll);
    return c != 0 ? c < 0 : a < b;
  });
  std::vector<size_t> keep;
  keep.reserve(order.size());
  size_t head = 0;
  for (size_t k = 0; k < order.size(); ++k) {
    const size_t i = order[k];
    if (k == 0 || !same_group(vals[head], vals[i]) ||
        CompareUnderCollation(vals[head], vals[i], coll) != 0) {
      keep.push_back(i);
      head = i;
    }
  }
  std::ranges::sort(keep);
  return keep;
}

size_t SafeRoundToSize(long double x) noexcept {
  if (!(x > 0.0L)) {
    return 0;
  }
  if (!std::isfinite(x)) {
    return std::numeric_limits<size_t>::max();
  }
  // 2^63 - 1024 is exact in IEEE-754 binary64 and strictly below LLONG_MAX.
  constexpr long double kLlroundLimit = 9223372036854774784.0L;
  if (x >= kLlroundLimit) {
    constexpr long double kSizeLimit = sizeof(size_t) >= 8 ? 0x1p64L : 0x1p32L;
    const long double r = std::round(x);
    return r >= kSizeLimit ? std::numeric_limits<size_t>::max()
                           : static_cast<size_t>(r);
  }
  return static_cast<size_t>(std::llround(x));
}

size_t ScaleCount(size_t count, double multiplier) {
  if (count == 0 || !(multiplier > 0.0)) {
    return 0;
  }
  return SafeRoundToSize(static_cast<long double>(count) * multiplier);
}

bool IsGapMetricType(ValueType t) noexcept {
  return t == ValueType::kInt64 || t == ValueType::kDouble ||
         t == ValueType::kNumeric || t == ValueType::kDate ||
         t == ValueType::kTime || t == ValueType::kTimestamp ||
         t == ValueType::kDatetime || t == ValueType::kInterval;
}

bool IsLpSketchType(ValueType t) noexcept {
  return t == ValueType::kInt64 || t == ValueType::kDouble ||
         t == ValueType::kDate || t == ValueType::kTimestamp ||
         t == ValueType::kDatetime || t == ValueType::kTime ||
         t == ValueType::kNumeric || t == ValueType::kVarChar ||
         t == ValueType::kBytes;
}

struct ExactLpNorms {
  double l1{0.0};
  double l2{0.0};
  double l4{0.0};
  double linf{0.0};
  double raw_l2{0.0};
};

ExactLpNorms FinalizeExactLpNorms(uint64_t nn, long double sum_sq,
                                  long double sum_4,
                                  uint64_t max_deg_u) noexcept {
  ExactLpNorms out;
  out.l1 = RoundUpU64ToDouble(nn);
  if (nn == 0) {
    return out;
  }
  constexpr long double kExact53 = static_cast<long double>(1ULL << 53U);
  const double raw_l2 =
      std::isfinite(sum_sq) ? static_cast<double>(std::sqrt(sum_sq)) : out.l1;
  const double raw_l4 = std::isfinite(sum_4)
                            ? static_cast<double>(std::sqrt(std::sqrt(sum_4)))
                            : out.l1;
  double l2 = raw_l2;
  if (!std::isfinite(sum_sq)) {
    l2 = out.l1;
  } else if (sum_sq <= kExact53) {
    if (static_cast<long double>(l2) * static_cast<long double>(l2) < sum_sq) {
      l2 = std::nextafter(l2, std::numeric_limits<double>::infinity());
    }
  } else {
    l2 = RoundUpNormCushion(raw_l2, false);
  }
  double l4 = raw_l4;
  if (!std::isfinite(sum_4)) {
    l4 = out.l1;
  } else if (sum_4 <= kExact53) {
    const auto l4_ld = static_cast<long double>(l4);
    if ((l4_ld * l4_ld) * (l4_ld * l4_ld) < sum_4) {
      l4 = std::nextafter(l4, std::numeric_limits<double>::infinity());
    }
  } else {
    l4 = RoundUpNormCushion(raw_l4, false);
  }
  double linf = RoundUpU64ToDouble(max_deg_u);
  // Monotonic clamp preserves soundness (||d||_inf <= ||d||_4 <= ||d||_2
  // <= ||d||_1) and keeps exact integers such as linf == 1.0 unperturbed.
  l2 = std::min(l2, out.l1);
  l4 = std::min(l4, l2);
  linf = std::min(linf, l4);
  out.l2 = l2;
  out.l4 = l4;
  out.linf = linf;
  out.raw_l2 = std::min(raw_l2, l2);
  return out;
}

ExactLpNorms ComputeExactUniqueNorms(uint64_t nn) noexcept {
  const auto n_ld = static_cast<long double>(nn);
  return FinalizeExactLpNorms(nn, n_ld, n_ld, nn == 0 ? 0ULL : 1ULL);
}

// O(1)-memory, parallel-mergeable run-length accumulator for non-decreasing
// columns (produces exact L_1/L_2/L_4/L_inf for arbitrary N > 16K).
struct SortedRleState {
  uint64_t first_run_len{0};
  uint64_t last_run_len{0};
  uint64_t max_interior_run{0};
  long double interior_sum_sq{0.0L};
  long double interior_sum_4{0.0L};
  bool single_run{true};
  bool valid{true};

  void AddInterior(uint64_t len) noexcept {
    if (len == 0) {
      return;
    }
    const auto c = static_cast<long double>(len);
    const long double c2 = c * c;
    interior_sum_sq += c2;
    interior_sum_4 += c2 * c2;
    max_interior_run = std::max(max_interior_run, len);
  }

  void InitFirst() noexcept {
    first_run_len = 1;
    last_run_len = 1;
    single_run = true;
  }

  void Step(int cmp, bool either_truncated) noexcept {
    if (!valid) {
      return;
    }
    if (cmp < 0) {
      if (single_run) {
        single_run = false;
      } else {
        AddInterior(last_run_len);
      }
      last_run_len = 1;
    } else if (cmp == 0 && !either_truncated) {
      ++last_run_len;
      if (single_run) {
        ++first_run_len;
      }
    } else {
      valid = false;
    }
  }

  void MergeRight(const SortedRleState& other, int boundary_cmp,
                  bool boundary_truncated) noexcept {
    if (!valid || !other.valid || boundary_cmp > 0 ||
        (boundary_cmp == 0 && boundary_truncated)) {
      valid = false;
      return;
    }
    if (boundary_cmp == 0) {
      const uint64_t joined = last_run_len + other.first_run_len;
      if (single_run && other.single_run) {
        first_run_len = joined;
        last_run_len = joined;
      } else if (single_run) {
        first_run_len = joined;
        last_run_len = other.last_run_len;
        single_run = false;
        interior_sum_sq += other.interior_sum_sq;
        interior_sum_4 += other.interior_sum_4;
        max_interior_run = std::max(max_interior_run, other.max_interior_run);
      } else if (other.single_run) {
        last_run_len = joined;
      } else {
        AddInterior(joined);
        interior_sum_sq += other.interior_sum_sq;
        interior_sum_4 += other.interior_sum_4;
        max_interior_run = std::max(max_interior_run, other.max_interior_run);
        last_run_len = other.last_run_len;
      }
      return;
    }
    if (!single_run) {
      AddInterior(last_run_len);
    }
    if (!other.single_run) {
      AddInterior(other.first_run_len);
    }
    interior_sum_sq += other.interior_sum_sq;
    interior_sum_4 += other.interior_sum_4;
    max_interior_run = std::max(max_interior_run, other.max_interior_run);
    last_run_len = other.last_run_len;
    single_run = false;
  }

  [[nodiscard]] ExactLpNorms Finish(uint64_t nn) const noexcept {
    SortedRleState acc = *this;
    acc.AddInterior(first_run_len);
    if (!single_run) {
      acc.AddInterior(last_run_len);
    }
    return FinalizeExactLpNorms(nn, acc.interior_sum_sq, acc.interior_sum_4,
                                acc.max_interior_run);
  }
};

// Bounded, parallel-mergeable sound L_p upper-bound sketch for unsorted >16K
// full-scan columns: saturating uint32_t Count-Min (d=4, w in [2048, 16384])
// paired with Space-Saving (k=256, binary min-heap) and Karamata greedy
// mass-R packing (stats_v9_design.md §2.2.4).
class LpNormSketch {
 public:
  explicit LpNormSketch(size_t cm_width)
      : width_(cm_width), mask_(cm_width - 1), cm_(kLpCmRows * cm_width, 0U) {
    ss_slots_.reserve(kLpSpaceSavingCap);
    ss_heap_.reserve(kLpSpaceSavingCap);
    ss_index_.reserve(kLpSpaceSavingCap * 2);
  }

  // Exact O(|exact|) promotion from a deduplicated map of <= kLpSpaceSavingCap
  // keys (eps == 0 for every inserted key).
  [[nodiscard]] static std::unique_ptr<LpNormSketch> FromExactMap(
      size_t cm_width, const FlatHashMap<uint64_t, uint64_t>& exact) {
    auto sk = std::make_unique<LpNormSketch>(cm_width);
    if (exact.size() > kLpSpaceSavingCap) {
      sk->ss_valid_ = false;
    }
    for (const auto& [key_hash, cnt] : exact) {
      if (cnt == 0) {
        continue;
      }
      for (size_t r = 0; r < kLpCmRows; ++r) {
        if (sk->row_saturated_[r]) {
          continue;
        }
        const auto idx = static_cast<size_t>(
            SplitMix64Finalizer(key_hash ^ kBigramCmsSeed[r]) & sk->mask_);
        uint32_t& cell = sk->cm_[(r * sk->width_) + idx];
        const uint64_t sum = static_cast<uint64_t>(cell) + cnt;
        if (sum > std::numeric_limits<uint32_t>::max()) {
          cell = std::numeric_limits<uint32_t>::max();
          sk->row_saturated_[r] = true;
        } else {
          cell = static_cast<uint32_t>(sum);
        }
      }
      if (sk->ss_valid_) {
        const auto sid = static_cast<uint32_t>(sk->ss_slots_.size());
        sk->ss_slots_.push_back(
            SsSlot{.key = key_hash, .count = cnt, .eps = 0, .heap_pos = sid});
        sk->ss_heap_.push_back(sid);
        sk->ss_index_.emplace(key_hash, sid);
      }
    }
    if (sk->ss_valid_) {
      for (size_t i = sk->ss_heap_.size() / 2; i > 0; --i) {
        sk->SiftDown(static_cast<uint32_t>(i - 1));
      }
    }
    return sk;
  }

  [[nodiscard]] static size_t EstimatedBytesForWidth(size_t w) noexcept {
    if (w == 0) {
      return 0;
    }
    return sizeof(LpNormSketch) + (kLpCmRows * w * sizeof(uint32_t)) +
           (kLpSpaceSavingCap * (sizeof(SsSlot) + sizeof(uint32_t) + 32));
  }

  [[nodiscard]] size_t Width() const noexcept { return width_; }
  [[nodiscard]] bool HasMergedBaseMin() const noexcept {
    return ss_base_min_ > 0;
  }

  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return sizeof(*this) + (cm_.capacity() * sizeof(uint32_t)) +
           (ss_slots_.capacity() * sizeof(SsSlot)) +
           (ss_heap_.capacity() * sizeof(uint32_t)) + ss_index_.MemoryBytes();
  }

  void Add(uint64_t key_hash) {
    for (size_t r = 0; r < kLpCmRows; ++r) {
      const auto idx = static_cast<size_t>(
          SplitMix64Finalizer(key_hash ^ kBigramCmsSeed[r]) & mask_);
      uint32_t& cell = cm_[(r * width_) + idx];
      if (cell == std::numeric_limits<uint32_t>::max()) {
        row_saturated_[r] = true;
      } else {
        ++cell;
      }
    }
    if (auto it = ss_index_.find(key_hash); it != ss_index_.end()) {
      const uint32_t sid = it->second;
      ++ss_slots_[sid].count;
      SiftDown(ss_slots_[sid].heap_pos);
      return;
    }
    if (ss_slots_.size() < kLpSpaceSavingCap) {
      const auto sid = static_cast<uint32_t>(ss_slots_.size());
      const auto hpos = static_cast<uint32_t>(ss_heap_.size());
      ss_slots_.push_back(SsSlot{.key = key_hash,
                                 .count = ss_base_min_ + 1,
                                 .eps = ss_base_min_,
                                 .heap_pos = hpos});
      ss_heap_.push_back(sid);
      ss_index_.emplace(key_hash, sid);
      SiftUp(hpos);
      return;
    }
    const uint32_t min_sid = ss_heap_[0];
    SsSlot& slot = ss_slots_[min_sid];
    const uint64_t evict_ub = std::max(ss_base_min_, slot.count);
    ss_index_.erase(slot.key);
    slot.key = key_hash;
    slot.eps = evict_ub;
    slot.count = evict_ub + 1;
    ss_index_.emplace(key_hash, min_sid);
    SiftDown(0);
  }

  void Merge(const LpNormSketch& other) {
    if (width_ != other.width_) {
      row_saturated_.fill(true);
      ss_valid_ = false;
      return;
    }
    for (size_t r = 0; r < kLpCmRows; ++r) {
      if (row_saturated_[r] || other.row_saturated_[r]) {
        row_saturated_[r] = true;
        continue;
      }
      const size_t base = r * width_;
      for (size_t c = 0; c < width_; ++c) {
        const uint64_t sum =
            static_cast<uint64_t>(cm_[base + c]) + other.cm_[base + c];
        if (sum > std::numeric_limits<uint32_t>::max()) {
          cm_[base + c] = std::numeric_limits<uint32_t>::max();
          row_saturated_[r] = true;
          break;
        }
        cm_[base + c] = static_cast<uint32_t>(sum);
      }
    }
    if (!ss_valid_ || !other.ss_valid_) {
      ss_valid_ = false;
      return;
    }
    const uint64_t m1 = UntrackedUpper();
    const uint64_t m2 = other.UntrackedUpper();
    const auto sat_add = [](uint64_t a, uint64_t b, bool* ovf) noexcept {
      if (a > std::numeric_limits<uint64_t>::max() - b) {
        *ovf = true;
        return std::numeric_limits<uint64_t>::max();
      }
      return a + b;
    };
    bool ovf = false;
    uint64_t new_m = sat_add(m1, m2, &ovf);
    std::vector<SsSlot> merged;
    merged.reserve(ss_slots_.size() + other.ss_slots_.size());
    for (const SsSlot& s : ss_slots_) {
      uint64_t cb = m2;
      uint64_t eb = m2;
      if (auto it = other.ss_index_.find(s.key); it != other.ss_index_.end()) {
        const SsSlot& os = other.ss_slots_[it->second];
        cb = os.count;
        eb = os.eps;
      }
      merged.push_back(SsSlot{.key = s.key,
                              .count = sat_add(s.count, cb, &ovf),
                              .eps = sat_add(s.eps, eb, &ovf),
                              .heap_pos = 0});
    }
    for (const SsSlot& os : other.ss_slots_) {
      if (ss_index_.find(os.key) != ss_index_.end()) {
        continue;
      }
      merged.push_back(SsSlot{.key = os.key,
                              .count = sat_add(m1, os.count, &ovf),
                              .eps = sat_add(m1, os.eps, &ovf),
                              .heap_pos = 0});
    }
    if (ovf) {
      ss_valid_ = false;
      return;
    }
    if (merged.size() > kLpSpaceSavingCap) {
      std::ranges::nth_element(merged, merged.begin() + kLpSpaceSavingCap,
                               [](const SsSlot& a, const SsSlot& b) {
                                 return a.count != b.count ? a.count > b.count
                                                           : a.key < b.key;
                               });
      new_m = std::max(new_m, merged[kLpSpaceSavingCap].count);
      merged.resize(kLpSpaceSavingCap);
    }
    ss_base_min_ = new_m;
    ss_slots_ = std::move(merged);
    ss_heap_.resize(ss_slots_.size());
    ss_index_.clear();
    for (uint32_t i = 0; i < ss_slots_.size(); ++i) {
      ss_slots_[i].heap_pos = i;
      ss_heap_[i] = i;
      ss_index_.emplace(ss_slots_[i].key, i);
    }
    for (size_t i = ss_heap_.size() / 2; i > 0; --i) {
      SiftDown(static_cast<uint32_t>(i - 1));
    }
  }

  [[nodiscard]] std::optional<ExactLpNorms> ComputeBounds(
      uint64_t finite_n, uint64_t nan_n) const {
    bool have_cm = false;
    uint64_t best_linf = std::numeric_limits<uint64_t>::max();
    long double best_s2 = std::numeric_limits<long double>::infinity();
    long double best_s4 = std::numeric_limits<long double>::infinity();
    for (size_t r = 0; r < kLpCmRows; ++r) {
      if (row_saturated_[r]) {
        continue;
      }
      have_cm = true;
      const size_t base = r * width_;
      uint64_t r_max = 0;
      long double r_s2 = 0.0L;
      long double r_s4 = 0.0L;
      for (size_t c = 0; c < width_; ++c) {
        const uint32_t v = cm_[base + c];
        if (v == 0) {
          continue;
        }
        r_max = std::max<uint64_t>(r_max, v);
        const auto ld = static_cast<long double>(v);
        const long double ld2 = ld * ld;
        r_s2 += ld2;
        r_s4 += ld2 * ld2;
      }
      best_linf = std::min(best_linf, r_max);
      best_s2 = std::min(best_s2, r_s2);
      best_s4 = std::min(best_s4, r_s4);
    }
    bool have_ss = false;
    if (ss_valid_) {
      const uint64_t m = UntrackedUpper();
      uint64_t exact_mass = 0;
      uint64_t exact_max = 0;
      uint64_t inexact_max = m;
      long double ss_s2 = 0.0L;
      long double ss_s4 = 0.0L;
      std::vector<uint64_t> caps;
      bool ok = true;
      for (const SsSlot& s : ss_slots_) {
        if (s.eps == 0) {
          if (s.count > finite_n - exact_mass) {
            ok = false;
            break;
          }
          exact_mass += s.count;
          exact_max = std::max(exact_max, s.count);
          const auto ld = static_cast<long double>(s.count);
          const long double ld2 = ld * ld;
          ss_s2 += ld2;
          ss_s4 += ld2 * ld2;
        } else {
          inexact_max = std::max(inexact_max, s.count);
          if (s.count > m) {
            caps.push_back(s.count);
          }
        }
      }
      if (ok) {
        uint64_t rem = finite_n - exact_mass;
        const uint64_t ss_linf =
            std::max(exact_max, std::min(rem, inexact_max));
        std::ranges::sort(caps, std::greater<>{});
        for (const uint64_t cap : caps) {
          if (rem == 0) {
            break;
          }
          const uint64_t x = std::min(cap, rem);
          const auto ld = static_cast<long double>(x);
          const long double ld2 = ld * ld;
          ss_s2 += ld2;
          ss_s4 += ld2 * ld2;
          rem -= x;
        }
        if (rem > 0) {
          if (m == 0) {
            ok = false;
          } else {
            const uint64_t q = rem / m;
            const uint64_t r = rem % m;
            const auto m_ld = static_cast<long double>(m);
            const long double m2 = m_ld * m_ld;
            ss_s2 += static_cast<long double>(q) * m2;
            ss_s4 += static_cast<long double>(q) * (m2 * m2);
            if (r > 0) {
              const auto r_ld = static_cast<long double>(r);
              const long double r2 = r_ld * r_ld;
              ss_s2 += r2;
              ss_s4 += r2 * r2;
            }
          }
        }
        if (ok) {
          have_ss = true;
          best_linf = std::min(best_linf, ss_linf);
          best_s2 = std::min(best_s2, ss_s2);
          best_s4 = std::min(best_s4, ss_s4);
        }
      }
    }
    if (!have_cm && !have_ss) {
      return std::nullopt;
    }
    if (nan_n > 0) {
      const auto n_ld = static_cast<long double>(nan_n);
      const long double n2 = n_ld * n_ld;
      best_s2 += n2;
      best_s4 += n2 * n2;
      best_linf = std::max(best_linf, nan_n);
    }
    return FinalizeExactLpNorms(finite_n + nan_n, best_s2, best_s4, best_linf);
  }

 private:
  struct SsSlot {
    uint64_t key{0};
    uint64_t count{0};
    uint64_t eps{0};
    uint32_t heap_pos{0};
  };

  [[nodiscard]] uint64_t UntrackedUpper() const noexcept {
    if (ss_slots_.size() < kLpSpaceSavingCap || ss_heap_.empty()) {
      return ss_base_min_;
    }
    return std::max(ss_base_min_, ss_slots_[ss_heap_[0]].count);
  }

  void SwapHeap(uint32_t a, uint32_t b) noexcept {
    const uint32_t sa = ss_heap_[a];
    const uint32_t sb = ss_heap_[b];
    ss_heap_[a] = sb;
    ss_heap_[b] = sa;
    ss_slots_[sb].heap_pos = a;
    ss_slots_[sa].heap_pos = b;
  }

  void SiftUp(uint32_t pos) noexcept {
    while (pos > 0) {
      const uint32_t parent = (pos - 1) / 2;
      if (ss_slots_[ss_heap_[parent]].count <= ss_slots_[ss_heap_[pos]].count) {
        break;
      }
      SwapHeap(parent, pos);
      pos = parent;
    }
  }

  void SiftDown(uint32_t pos) noexcept {
    const auto n = static_cast<uint32_t>(ss_heap_.size());
    while (true) {
      const uint32_t left = (2 * pos) + 1;
      const uint32_t right = left + 1;
      uint32_t smallest = pos;
      if (left < n && ss_slots_[ss_heap_[left]].count <
                          ss_slots_[ss_heap_[smallest]].count) {
        smallest = left;
      }
      if (right < n && ss_slots_[ss_heap_[right]].count <
                           ss_slots_[ss_heap_[smallest]].count) {
        smallest = right;
      }
      if (smallest == pos) {
        break;
      }
      SwapHeap(pos, smallest);
      pos = smallest;
    }
  }

  size_t width_{0};
  uint64_t mask_{0};
  std::vector<uint32_t> cm_;
  std::array<bool, kLpCmRows> row_saturated_{};
  std::vector<SsSlot> ss_slots_;
  std::vector<uint32_t> ss_heap_;
  FlatHashMap<uint64_t, uint32_t> ss_index_;
  uint64_t ss_base_min_{0};
  bool ss_valid_{true};
};

// Compact, parallel-mergeable sound L_p accumulator for composite and
// conditional LpBound entries. Keeps an exact map up to kCondLpExactKeyCap
// distinct hashes (or just a row counter when `unique_keys == true`), then
// promotes lazily to LpNormSketch(sketch_width).
struct CompactLpCounter {
  explicit CompactLpCounter(size_t width = kCondLpSketchWidth,
                            bool unique_keys = false)
      : sketch_width(width), is_unique(unique_keys) {}

  void Add(uint64_t key_hash) {
    ++total_nn;
    if (is_unique) {
      return;
    }
    if (sketch != nullptr) {
      sketch->Add(key_hash);
      return;
    }
    if (auto it = exact.find(key_hash); it != exact.end()) {
      ++it->second;
      return;
    }
    if (exact.size() < kCondLpExactKeyCap) {
      exact.emplace(key_hash, 1ULL);
      return;
    }
    sketch = LpNormSketch::FromExactMap(sketch_width, exact);
    FlatHashMap<uint64_t, uint64_t>().swap(exact);
    sketch->Add(key_hash);
  }

  void Merge(const CompactLpCounter& other) {
    if (other.total_nn == 0) {
      return;
    }
    total_nn += other.total_nn;
    if (is_unique) {
      return;
    }
    if (sketch == nullptr && other.sketch == nullptr &&
        exact.size() + other.exact.size() <= kCondLpExactKeyCap) {
      for (const auto& [k, c] : other.exact) {
        if (auto it = exact.find(k); it != exact.end()) {
          it->second += c;
        } else {
          exact.emplace(k, c);
        }
      }
      return;
    }
    if (sketch == nullptr) {
      sketch = LpNormSketch::FromExactMap(sketch_width, exact);
      FlatHashMap<uint64_t, uint64_t>().swap(exact);
    }
    if (other.sketch != nullptr) {
      sketch->Merge(*other.sketch);
    } else {
      auto tmp = LpNormSketch::FromExactMap(sketch_width, other.exact);
      sketch->Merge(*tmp);
    }
  }

  [[nodiscard]] std::optional<ExactLpNorms> ComputeBounds() const {
    if (total_nn == 0) {
      return ExactLpNorms{};
    }
    if (is_unique) {
      return ComputeExactUniqueNorms(total_nn);
    }
    if (sketch != nullptr) {
      return sketch->ComputeBounds(total_nn, 0);
    }
    long double s2 = 0.0L;
    long double s4 = 0.0L;
    uint64_t mx = 0;
    for (const auto& [_, c] : exact) {
      mx = std::max(mx, c);
      const auto ld = static_cast<long double>(c);
      const long double ld2 = ld * ld;
      s2 += ld2;
      s4 += ld2 * ld2;
    }
    return FinalizeExactLpNorms(total_nn, s2, s4, mx);
  }

  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return exact.MemoryBytes() +
           (sketch != nullptr ? sketch->MemoryBytes() : 0);
  }

  size_t sketch_width{kCondLpSketchWidth};
  bool is_unique{false};
  uint64_t total_nn{0};
  FlatHashMap<uint64_t, uint64_t> exact;
  std::unique_ptr<LpNormSketch> sketch;
};

// Bounded, parallel-mergeable bigram document-frequency collector for kVarChar.
struct BigramCollector {
  // Pure-ASCII bigrams have b0 in [0x00, 0x7F] and b1 in [0x00, 0x7F] | {0xFF}.
  static constexpr size_t kAsciiSlots = 128U * 129U;
  static constexpr uint16_t kAsciiEmpty = 0xFFFFU;
  static constexpr size_t kAsciiStackMaxBytes = 128U;
  static constexpr uint64_t kAsciiPromoteThreshold = 256U;

  explicit BigramCollector(uint8_t width_log2) : cms_width_log2(width_log2) {}

  [[nodiscard]] static bool IsAsciiBigram(std::string_view g) noexcept {
    if (g.size() != 2U) {
      return false;
    }
    const auto b0 = static_cast<unsigned char>(g[0]);
    const auto b1 = static_cast<unsigned char>(g[1]);
    return b0 < 0x80U && (b1 < 0x80U || b1 == 0xFFU);
  }

  [[nodiscard]] static uint16_t PackAsciiBigram(std::string_view g) noexcept {
    return static_cast<uint16_t>(
        (static_cast<uint16_t>(static_cast<unsigned char>(g[0])) << 8U) |
        static_cast<unsigned char>(g[1]));
  }

  [[nodiscard]] static constexpr size_t AsciiSlot(uint16_t code) noexcept {
    const auto b0 = static_cast<size_t>(code >> 8U);
    const auto b1 = static_cast<size_t>(code & 0xFFU);
    return (b0 * 129U) + (b1 == 0xFFU ? 128U : b1);
  }

  [[nodiscard]] size_t TrackedCount() const noexcept {
    return counts.size() + ascii_entries.size();
  }

  void EnsureAsciiIndex() {
    if (ascii_index != nullptr) {
      return;
    }
    auto idx = std::make_unique<std::array<uint16_t, kAsciiSlots>>();
    idx->fill(kAsciiEmpty);
    FlatHashMap<std::string, uint64_t> remaining;
    std::vector<std::pair<uint16_t, uint64_t>> entries;
    entries.reserve(counts.size());
    for (const auto& [g, df] : counts) {
      if (IsAsciiBigram(g)) {
        const uint16_t code = PackAsciiBigram(g);
        (*idx)[AsciiSlot(code)] = static_cast<uint16_t>(entries.size());
        entries.emplace_back(code, df);
      } else {
        remaining.emplace(g, df);
      }
    }
    ascii_index = std::move(idx);
    ascii_entries = std::move(entries);
    counts = std::move(remaining);
  }

  void AddAsciiGramCount(uint16_t code, uint64_t delta) {
    const size_t slot = AsciiSlot(code);
    const uint16_t pos = (*ascii_index)[slot];
    if (pos != kAsciiEmpty) {
      ascii_entries[pos].second += delta;
      return;
    }
    const char buf[2] = {static_cast<char>(code >> 8U),
                         static_cast<char>(code & 0xFFU)};
    const std::string_view sv(buf, 2U);
    if (TrackedCount() < kMaxTrackedBigrams) {
      (*ascii_index)[slot] = static_cast<uint16_t>(ascii_entries.size());
      ascii_entries.emplace_back(code, delta);
      if (overflow_hll.has_value()) {
        overflow_hll->AddHash(StatsHash64V9(sv, kBigramCmsSeed[0]));
      }
      return;
    }
    EnsureOverflow();
    overflow_hll->AddHash(StatsHash64V9(sv, kBigramCmsSeed[0]));
    AddToCms(&overflow_cms, sv, delta);
  }

  void AddDoc(std::string_view val, bool indexed) {
    const size_t cap =
        indexed ? kMaxBigramIndexedScanBytes : kMaxBigramScanBytes;
    if (val.size() > cap) {
      val = val.substr(0, Utf8SafePrefixLength(val, cap));
      had_truncated_doc = true;
    }
    if (val.size() <= kAsciiStackMaxBytes) {
      std::array<uint16_t, kAsciiStackMaxBytes> codes{};
      size_t ncodes = 0;
      uint16_t prev = 0x100U;
      bool pure_ascii = true;
      for (const char ch : val) {
        const auto b = static_cast<unsigned char>(ch);
        if (b >= 0x80U) [[unlikely]] {
          pure_ascii = false;
          break;
        }
        if (b == ' ' || (b >= '\t' && b <= '\r')) {
          if (prev != 0x100U) {
            codes[ncodes++] = static_cast<uint16_t>(prev | 0xFFU);
            prev = 0x100U;
          }
        } else {
          const uint8_t lo =
              (b >= 'A' && b <= 'Z') ? static_cast<uint8_t>(b + 32U) : b;
          if (prev != 0x100U) {
            codes[ncodes++] = static_cast<uint16_t>(prev | lo);
          }
          prev = static_cast<uint16_t>(static_cast<uint16_t>(lo) << 8U);
        }
      }
      if (pure_ascii) {
        if (prev != 0x100U) {
          codes[ncodes++] = static_cast<uint16_t>(prev | 0xFFU);
        }
        if (ncodes == 0) {
          return;
        }
        auto end_it = codes.begin() + static_cast<std::ptrdiff_t>(ncodes);
        std::sort(codes.begin(), end_it);
        ncodes = static_cast<size_t>(std::unique(codes.begin(), end_it) -
                                     codes.begin());
        if (ascii_index == nullptr &&
            total_gram_docs >= kAsciiPromoteThreshold) {
          EnsureAsciiIndex();
        }
        total_gram_docs += ncodes;
        if (ascii_index != nullptr) {
          for (size_t i = 0; i < ncodes; ++i) {
            AddAsciiGramCount(codes[i], 1);
          }
        } else {
          std::string gram(2U, '\0');
          for (size_t i = 0; i < ncodes; ++i) {
            gram[0] = static_cast<char>(codes[i] >> 8U);
            gram[1] = static_cast<char>(codes[i] & 0xFFU);
            AddGramCount(gram, 1);
          }
        }
        return;
      }
    }
    const std::vector<std::string> grams = fulltext::BodyBigrams(val);
    for (const std::string& g : grams) {
      if (g.empty() || g.size() > kMaxBigramBytes) {
        continue;
      }
      ++total_gram_docs;
      AddGramCount(g, 1);
    }
  }

  void AddGramCount(const std::string& g, uint64_t delta) {
    if (ascii_index != nullptr && IsAsciiBigram(g)) {
      AddAsciiGramCount(PackAsciiBigram(g), delta);
      return;
    }
    if (auto it = counts.find(g); it != counts.end()) {
      it->second += delta;
      return;
    }
    if (TrackedCount() < kMaxTrackedBigrams) {
      counts.emplace(g, delta);
      if (overflow_hll.has_value()) {
        overflow_hll->AddHash(StatsHash64V9(g, kBigramCmsSeed[0]));
      }
      return;
    }
    EnsureOverflow();
    overflow_hll->AddHash(StatsHash64V9(g, kBigramCmsSeed[0]));
    AddToCms(&overflow_cms, g, delta);
  }

  void EnsureOverflow() {
    if (overflow_cms.empty()) {
      overflow_cms.assign(size_t{4} * (size_t{1} << cms_width_log2), 0ULL);
      overflow_hll.emplace();
      for (const auto& [k, _] : counts) {
        overflow_hll->AddHash(StatsHash64V9(k, kBigramCmsSeed[0]));
      }
      for (const auto& [code, _] : ascii_entries) {
        const char buf[2] = {static_cast<char>(code >> 8U),
                             static_cast<char>(code & 0xFFU)};
        overflow_hll->AddHash(
            StatsHash64V9(std::string_view(buf, 2U), kBigramCmsSeed[0]));
      }
    }
  }

  void AddToCms(std::vector<uint64_t>* cms, std::string_view g,
                uint64_t delta) const {
    const size_t w = size_t{1} << cms_width_log2;
    const uint64_t mask = static_cast<uint64_t>(w - 1);
    for (size_t r = 0; r < 4; ++r) {
      const auto idx =
          static_cast<size_t>(StatsHash64V9(g, kBigramCmsSeed[r]) & mask);
      uint64_t& cell = (*cms)[(r * w) + idx];
      cell = cell > std::numeric_limits<uint64_t>::max() - delta
                 ? std::numeric_limits<uint64_t>::max()
                 : cell + delta;
    }
  }

  void Merge(const BigramCollector& other) {
    total_gram_docs += other.total_gram_docs;
    had_truncated_doc = had_truncated_doc || other.had_truncated_doc;
    if (!other.overflow_cms.empty() && cms_width_log2 == other.cms_width_log2) {
      EnsureOverflow();
      for (size_t i = 0; i < overflow_cms.size(); ++i) {
        const uint64_t d = other.overflow_cms[i];
        overflow_cms[i] =
            overflow_cms[i] > std::numeric_limits<uint64_t>::max() - d
                ? std::numeric_limits<uint64_t>::max()
                : overflow_cms[i] + d;
      }
      if (other.overflow_hll.has_value()) {
        overflow_hll->Merge(*other.overflow_hll);
      }
    }
    for (const auto& [g, df] : other.counts) {
      AddGramCount(g, df);
    }
    if (!other.ascii_entries.empty()) {
      if (ascii_index != nullptr) {
        for (const auto& [code, df] : other.ascii_entries) {
          AddAsciiGramCount(code, df);
        }
      } else {
        std::string gram(2U, '\0');
        for (const auto& [code, df] : other.ascii_entries) {
          gram[0] = static_cast<char>(code >> 8U);
          gram[1] = static_cast<char>(code & 0xFFU);
          AddGramCount(gram, df);
        }
      }
    }
  }

  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return sizeof(*this) + counts.MemoryBytes() +
           (ascii_index != nullptr ? sizeof(*ascii_index) : 0) +
           (ascii_entries.capacity() * sizeof(std::pair<uint16_t, uint64_t>)) +
           (overflow_cms.capacity() * sizeof(uint64_t)) +
           (overflow_hll.has_value() ? overflow_hll->MemoryBytes() : 0);
  }

  [[nodiscard]] std::shared_ptr<const BigramDfStats> Finish(
      uint64_t raw_doc_count, uint64_t scaled_doc_count, double pop_scale,
      size_t top_cap) const {
    if (raw_doc_count == 0 || scaled_doc_count == 0) {
      return nullptr;
    }
    auto out = std::make_shared<BigramDfStats>();
    out->doc_count = scaled_doc_count;
    const size_t tracked = TrackedCount();
    const size_t est_distinct =
        overflow_hll.has_value() ? std::max(tracked, overflow_hll->Estimate())
                                 : tracked;
    out->distinct_grams = static_cast<uint32_t>(
        std::min<size_t>(est_distinct, std::numeric_limits<uint32_t>::max()));
    out->total_gram_docs =
        pop_scale > 1.0
            ? U64(ScaleCount(
                  static_cast<size_t>(std::min<uint64_t>(
                      total_gram_docs, std::numeric_limits<size_t>::max())),
                  pop_scale))
            : total_gram_docs;

    std::vector<std::pair<std::string, uint64_t>> items;
    items.reserve(tracked);
    for (const auto& [g, df] : counts) {
      if (df > 0) {
        items.emplace_back(g, df);
      }
    }
    for (const auto& [code, df] : ascii_entries) {
      if (df > 0) {
        const char buf[2] = {static_cast<char>(code >> 8U),
                             static_cast<char>(code & 0xFFU)};
        items.emplace_back(std::string(buf, 2U), df);
      }
    }
    const bool need_cms =
        items.size() > top_cap || !overflow_cms.empty() || had_truncated_doc;
    if (items.size() > top_cap) {
      std::ranges::partial_sort(
          items, items.begin() + static_cast<std::ptrdiff_t>(top_cap),
          [](const auto& a, const auto& b) {
            return a.second != b.second ? a.second > b.second
                                        : a.first < b.first;
          });
    }
    const size_t keep = std::min(items.size(), top_cap);
    const size_t w = size_t{1} << cms_width_log2;
    const uint64_t mask = static_cast<uint64_t>(w - 1);
    out->top.reserve(keep);
    for (size_t i = 0; i < keep; ++i) {
      uint64_t raw_df = items[i].second;
      if (!overflow_cms.empty()) {
        uint64_t min_ovf = std::numeric_limits<uint64_t>::max();
        for (size_t r = 0; r < 4; ++r) {
          const auto idx = static_cast<size_t>(
              StatsHash64V9(items[i].first, kBigramCmsSeed[r]) & mask);
          min_ovf = std::min(min_ovf, overflow_cms[(r * w) + idx]);
        }
        raw_df = raw_df > raw_doc_count - std::min(raw_doc_count, min_ovf)
                     ? raw_doc_count
                     : raw_df + min_ovf;
      }
      raw_df = std::min(raw_df, raw_doc_count);
      uint64_t df =
          pop_scale > 1.0
              ? U64(ScaleCount(static_cast<size_t>(raw_df), pop_scale))
              : raw_df;
      df = std::clamp<uint64_t>(df, 1, scaled_doc_count);
      out->top.push_back(BigramDfEntry{.gram = items[i].first, .df = df});
    }
    std::ranges::sort(out->top, {}, &BigramDfEntry::gram);
    if (need_cms) {
      std::vector<uint64_t> cms =
          overflow_cms.empty() ? std::vector<uint64_t>(size_t{4} * w, 0ULL)
                               : overflow_cms;
      for (size_t i = keep; i < items.size(); ++i) {
        AddToCms(&cms, items[i].first, items[i].second);
      }
      out->cms_rows = 4;
      out->cms_width_log2 = cms_width_log2;
      out->cms_counters.resize(cms.size());
      const uint64_t denom = std::max<uint64_t>(1, raw_doc_count);
      __extension__ using U128 = unsigned __int128;
      for (size_t i = 0; i < cms.size(); ++i) {
        const U128 num = static_cast<U128>(cms[i]) * 65535U;
        const U128 q = (num + denom - 1U) / denom;
        uint16_t q16 = static_cast<uint16_t>(q > 65535U ? 65535U : q);
        if (had_truncated_doc && q16 == 0) {
          q16 = 1;
        }
        out->cms_counters[i] = q16;
      }
    }
    return out;
  }

  uint8_t cms_width_log2{8};
  bool had_truncated_doc{false};
  uint64_t total_gram_docs{0};
  FlatHashMap<std::string, uint64_t> counts;
  std::unique_ptr<std::array<uint16_t, kAsciiSlots>> ascii_index;
  std::vector<std::pair<uint16_t, uint64_t>> ascii_entries;
  std::vector<uint64_t> overflow_cms;
  std::optional<HllSketch> overflow_hll;
};

void SkipJsonWs(std::string_view sv, size_t* pos) noexcept {
  while (*pos < sv.size()) {
    const char c = sv[*pos];
    if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
      ++(*pos);
    } else {
      break;
    }
  }
}

bool ParseJsonQuotedString(std::string_view sv, size_t* pos, std::string* out,
                           size_t max_bytes, bool* too_long) {
  if (too_long != nullptr) {
    *too_long = false;
  }
  out->clear();
  if (*pos >= sv.size() || sv[*pos] != '"') {
    return false;
  }
  ++(*pos);
  auto push_byte = [&](char ch) {
    if (out->size() < max_bytes) {
      out->push_back(ch);
    } else if (too_long != nullptr) {
      *too_long = true;
    }
  };
  while (*pos < sv.size()) {
    const char c = sv[(*pos)++];
    if (c == '"') {
      return true;
    }
    if (c != '\\') {
      push_byte(c);
      continue;
    }
    if (*pos >= sv.size()) {
      return false;
    }
    const char esc = sv[(*pos)++];
    switch (esc) {
      case '"':
      case '\\':
      case '/':
        push_byte(esc);
        break;
      case 'b':
        push_byte('\b');
        break;
      case 'f':
        push_byte('\f');
        break;
      case 'n':
        push_byte('\n');
        break;
      case 'r':
        push_byte('\r');
        break;
      case 't':
        push_byte('\t');
        break;
      case 'u': {
        if (*pos + 4 > sv.size()) {
          return false;
        }
        uint32_t cp = 0;
        for (int i = 0; i < 4; ++i) {
          const char h = sv[(*pos)++];
          cp <<= 4U;
          if (h >= '0' && h <= '9') {
            cp |= static_cast<uint32_t>(h - '0');
          } else if (h >= 'a' && h <= 'f') {
            cp |= static_cast<uint32_t>(h - 'a' + 10);
          } else if (h >= 'A' && h <= 'F') {
            cp |= static_cast<uint32_t>(h - 'A' + 10);
          } else {
            return false;
          }
        }
        if (cp <= 0x7FU) {
          push_byte(static_cast<char>(cp));
        } else if (cp <= 0x7FFU) {
          push_byte(static_cast<char>(0xC0U | (cp >> 6U)));
          push_byte(static_cast<char>(0x80U | (cp & 0x3FU)));
        } else {
          push_byte(static_cast<char>(0xE0U | (cp >> 12U)));
          push_byte(static_cast<char>(0x80U | ((cp >> 6U) & 0x3FU)));
          push_byte(static_cast<char>(0x80U | (cp & 0x3FU)));
        }
        break;
      }
      default:
        return false;
    }
  }
  return false;
}

bool ParseJsonKeyString(std::string_view sv, size_t* pos, std::string* out,
                        bool* too_long) {
  return ParseJsonQuotedString(sv, pos, out, kMaxCompositeJsonKeyBytes,
                               too_long);
}

bool SkipJsonValue(std::string_view sv, size_t* pos,
                   std::string_view* slice_out) noexcept {
  SkipJsonWs(sv, pos);
  if (*pos >= sv.size()) {
    return false;
  }
  const size_t start = *pos;
  const char first = sv[*pos];
  if (first == '"') {
    ++(*pos);
    while (*pos < sv.size()) {
      const char c = sv[(*pos)++];
      if (c == '\\') {
        if (*pos >= sv.size()) {
          return false;
        }
        ++(*pos);
      } else if (c == '"') {
        *slice_out = sv.substr(start, *pos - start);
        return true;
      }
    }
    return false;
  }
  if (first == '{' || first == '[') {
    int depth = 0;
    bool in_str = false;
    while (*pos < sv.size()) {
      const char c = sv[(*pos)++];
      if (in_str) {
        if (c == '\\') {
          if (*pos >= sv.size()) {
            return false;
          }
          ++(*pos);
        } else if (c == '"') {
          in_str = false;
        }
      } else if (c == '"') {
        in_str = true;
      } else if (c == '{' || c == '[') {
        ++depth;
      } else if (c == '}' || c == ']') {
        if (--depth == 0) {
          *slice_out = sv.substr(start, *pos - start);
          return true;
        }
      }
    }
    return false;
  }
  while (*pos < sv.size()) {
    const char c = sv[*pos];
    if (c == ',' || c == '}' || c == ']' || c == ' ' || c == '\t' ||
        c == '\r' || c == '\n') {
      break;
    }
    ++(*pos);
  }
  if (*pos == start) {
    return false;
  }
  *slice_out = sv.substr(start, *pos - start);
  return true;
}

// Bounded, parallel-mergeable collector for ARRAY, STRUCT, and JSON columns.
struct CompositeCollector {
  struct StructFieldAcc {
    uint64_t null_count{0};
    HllSketch hll;
  };
  struct JsonKeyAcc {
    uint64_t present_count{0};
    HllSketch hll;
  };

  explicit CompositeCollector(uint64_t seed_salt)
      : rng(kStatsRngSeed ^ 0xA24BAED4963EE407ULL ^ seed_salt) {}

  void AddArray(const Value& v) {
    const auto& elems = v.ArrayElements();
    const auto len = static_cast<uint32_t>(
        std::min<size_t>(elems.size(), std::numeric_limits<uint32_t>::max()));
    if (elems.empty()) {
      ++arr_empty;
    }
    arr_min_len = std::min(arr_min_len, len);
    arr_max_len = std::max(arr_max_len, len);
    arr_total_elems += elems.size();
    for (const Value& e : elems) {
      if (e.IsNull()) {
        ++arr_null_elems;
        continue;
      }
      arr_elem_hll.AddHash(HashFullValue(e, Collation::kNone));
      if (!IsValidScalarElemValue(e)) {
        arr_any_non_scalar_or_trunc = true;
        continue;
      }
      CompactResult cr = CompactValueWithInfo(e, kStoredStringPrefixLength);
      if (cr.omitted || cr.truncated) {
        arr_any_non_scalar_or_trunc = true;
        continue;
      }
      ++arr_sample_seen;
      if (arr_elem_sample.size() < kMaxArrayElemSample) {
        arr_elem_sample.push_back(std::move(cr.value));
      } else {
        const uint64_t slot =
            platform::UniformInt<uint64_t>(rng, 0, arr_sample_seen - 1);
        if (slot < kMaxArrayElemSample) {
          arr_elem_sample[static_cast<size_t>(slot)] = std::move(cr.value);
        }
      }
    }
  }

  void AddStruct(const Value& v) {
    const auto& sf = v.StructFields();
    const size_t nf = std::min(sf.size(), kMaxCompositeStructFields);
    if (nf > struct_fields.size()) {
      struct_fields.resize(nf);
    }
    for (size_t i = 0; i < nf; ++i) {
      if (sf[i].second.IsNull()) {
        ++struct_fields[i].null_count;
      } else {
        struct_fields[i].hll.AddHash(
            HashFullValue(sf[i].second, Collation::kNone));
      }
    }
  }

  void AddJson(std::string_view sv) {
    size_t pos = 0;
    SkipJsonWs(sv, &pos);
    if (pos >= sv.size()) {
      return;
    }
    const char c = sv[pos];
    if (c == 'n') {
      ++json_types[0];
      return;
    }
    if (c == 't' || c == 'f') {
      ++json_types[1];
      return;
    }
    if (c == '-' || (c >= '0' && c <= '9')) {
      ++json_types[2];
      return;
    }
    if (c == '"') {
      ++json_types[3];
      return;
    }
    if (c == '[') {
      ++json_types[4];
      return;
    }
    if (c != '{') {
      return;
    }
    ++json_types[5];
    if (sv.size() > kMaxJsonKeyScanBytes) {
      return;
    }
    ++pos;
    SkipJsonWs(sv, &pos);
    if (pos < sv.size() && sv[pos] == '}') {
      return;
    }
    std::string key;
    std::vector<std::string> seen_in_obj;
    while (pos < sv.size()) {
      SkipJsonWs(sv, &pos);
      bool too_long = false;
      if (!ParseJsonKeyString(sv, &pos, &key, &too_long)) {
        break;
      }
      SkipJsonWs(sv, &pos);
      if (pos >= sv.size() || sv[pos] != ':') {
        break;
      }
      ++pos;
      std::string_view val_slice;
      if (!SkipJsonValue(sv, &pos, &val_slice)) {
        break;
      }
      if (!too_long &&
          std::ranges::find(seen_in_obj, key) == seen_in_obj.end()) {
        const uint64_t vh = StatsHash64V9(val_slice, kMcvHashSeed);
        if (auto it = json_keys.find(key); it != json_keys.end()) {
          ++it->second.present_count;
          it->second.hll.AddHash(vh);
          seen_in_obj.push_back(key);
        } else if (json_keys.size() < kMaxTrackedJsonKeys) {
          JsonKeyAcc acc;
          acc.present_count = 1;
          acc.hll.AddHash(vh);
          json_keys.emplace(key, std::move(acc));
          seen_in_obj.push_back(key);
        }
      }
      SkipJsonWs(sv, &pos);
      if (pos >= sv.size() || sv[pos] != ',') {
        break;
      }
      ++pos;
    }
  }

  void Merge(CompositeCollector&& other, ValueType type) {
    if (type == ValueType::kArray) {
      arr_empty += other.arr_empty;
      arr_min_len = std::min(arr_min_len, other.arr_min_len);
      arr_max_len = std::max(arr_max_len, other.arr_max_len);
      arr_total_elems += other.arr_total_elems;
      arr_null_elems += other.arr_null_elems;
      arr_any_non_scalar_or_trunc =
          arr_any_non_scalar_or_trunc || other.arr_any_non_scalar_or_trunc;
      arr_elem_hll.Merge(other.arr_elem_hll);
      MergeUniformReservoir(
          &arr_elem_sample, static_cast<size_t>(arr_sample_seen),
          &other.arr_elem_sample, static_cast<size_t>(other.arr_sample_seen),
          kMaxArrayElemSample, &rng);
      arr_sample_seen += other.arr_sample_seen;
    } else if (type == ValueType::kStruct) {
      if (other.struct_fields.size() > struct_fields.size()) {
        struct_fields.resize(other.struct_fields.size());
      }
      for (size_t i = 0; i < other.struct_fields.size(); ++i) {
        struct_fields[i].null_count += other.struct_fields[i].null_count;
        struct_fields[i].hll.Merge(other.struct_fields[i].hll);
      }
    } else if (type == ValueType::kVarChar) {
      for (size_t i = 0; i < json_types.size(); ++i) {
        json_types[i] += other.json_types[i];
      }
      for (auto& [k, acc] : other.json_keys) {
        if (auto it = json_keys.find(k); it != json_keys.end()) {
          it->second.present_count += acc.present_count;
          it->second.hll.Merge(acc.hll);
        } else if (json_keys.size() < kMaxTrackedJsonKeys) {
          json_keys.emplace(k, std::move(acc));
        }
      }
    }
  }

  [[nodiscard]] size_t MemoryBytes() const noexcept {
    size_t total = sizeof(*this) + arr_elem_hll.MemoryBytes() +
                   (arr_elem_sample.capacity() * (sizeof(Value) + 32)) +
                   (struct_fields.capacity() * sizeof(StructFieldAcc)) +
                   json_keys.MemoryBytes();
    for (const auto& f : struct_fields) {
      total += f.hll.MemoryBytes();
    }
    for (const auto& [k, acc] : json_keys) {
      total += k.capacity() + acc.hll.MemoryBytes();
    }
    return total;
  }

  [[nodiscard]] std::shared_ptr<const CompositeColumnStats> Finish(
      ValueType type, bool is_json, uint64_t raw_nn, uint64_t scaled_nn,
      double pop_scale) const {
    if (raw_nn == 0 || scaled_nn == 0) {
      return nullptr;
    }
    if (type == ValueType::kArray) {
      ArrayColumnStats arr;
      arr.empty_count = std::min<uint64_t>(
          scaled_nn,
          pop_scale > 1.0
              ? U64(ScaleCount(static_cast<size_t>(arr_empty), pop_scale))
              : arr_empty);
      arr.min_len = arr_min_len == std::numeric_limits<uint32_t>::max()
                        ? 0U
                        : arr_min_len;
      arr.max_len = std::max(arr.min_len, arr_max_len);
      arr.avg_len = Dbl(arr_total_elems) / Dbl(raw_nn);
      arr.elem_null_frac =
          arr_total_elems > 0
              ? std::clamp(Dbl(arr_null_elems) / Dbl(arr_total_elems), 0.0, 1.0)
              : 0.0;
      const uint64_t raw_nn_elems = arr_total_elems > arr_null_elems
                                        ? arr_total_elems - arr_null_elems
                                        : 0;
      const uint64_t scaled_nn_elems =
          pop_scale > 1.0
              ? U64(ScaleCount(
                    static_cast<size_t>(std::min<uint64_t>(
                        raw_nn_elems, std::numeric_limits<size_t>::max())),
                    pop_scale))
              : raw_nn_elems;
      std::vector<Value> sorted = arr_elem_sample;
      // Elements of an undeclared column may mix collations, so group by the
      // folding tag to keep a strict weak ordering.
      const auto compare_elems = [](const Value& a, const Value& b) {
        if (a.type != b.type) {
          return a.type < b.type ? -1 : 1;
        }
        const bool ci = a.IsCaseInsensitive();
        if (ci != b.IsCaseInsensitive()) {
          return ci ? 1 : -1;
        }
        return CompareUnderCollation(
            a, b, ci ? Collation::kCaseInsensitive : Collation::kNone);
      };
      std::ranges::sort(sorted, [&](const Value& a, const Value& b) {
        return compare_elems(a, b) < 0;
      });
      std::vector<ValueFrequency> freqs;
      for (const Value& v : sorted) {
        if (!freqs.empty() && compare_elems(freqs.back().value, v) == 0) {
          ++freqs.back().count;
        } else {
          freqs.push_back(ValueFrequency{.value = v, .count = 1});
        }
      }
      if (raw_nn_elems == 0) {
        arr.elem_ndv = 0;
      } else if (!arr_any_non_scalar_or_trunc &&
                 arr_sample_seen <= kMaxArrayElemSample && pop_scale <= 1.0) {
        arr.elem_ndv = std::min<uint64_t>(scaled_nn_elems, freqs.size());
      } else {
        arr.elem_ndv = std::min<uint64_t>(
            scaled_nn_elems,
            std::max<uint64_t>(freqs.size(), arr_elem_hll.Estimate()));
      }
      if (!sorted.empty() && arr_sample_seen > 0) {
        const double escale = (Dbl(arr_sample_seen) / Dbl(sorted.size())) *
                              (pop_scale > 1.0 ? pop_scale : 1.0);
        std::erase_if(freqs,
                      [](const ValueFrequency& f) { return f.count < 2; });
        std::ranges::sort(
            freqs, [&](const ValueFrequency& a, const ValueFrequency& b) {
              return a.count != b.count ? a.count > b.count
                                        : compare_elems(a.value, b.value) < 0;
            });
        if (freqs.size() > kMaxCompositeArrayMcv) {
          freqs.resize(kMaxCompositeArrayMcv);
        }
        for (ValueFrequency& f : freqs) {
          f.count = std::max<size_t>(1, ScaleCount(f.count, escale));
        }
        arr.elem_mcv = std::move(freqs);
      }
      return std::make_shared<CompositeColumnStats>(
          CompositeColumnStats{std::move(arr)});
    }
    if (type == ValueType::kStruct) {
      if (struct_fields.empty()) {
        return nullptr;  // Empty STRUCT<> omits has_composite_stats.
      }
      StructColumnStats st;
      st.fields.reserve(struct_fields.size());
      for (size_t i = 0; i < struct_fields.size(); ++i) {
        const uint64_t nc = std::min<uint64_t>(
            scaled_nn, pop_scale > 1.0
                           ? U64(ScaleCount(static_cast<size_t>(
                                                struct_fields[i].null_count),
                                            pop_scale))
                           : struct_fields[i].null_count);
        const uint64_t f_nn = scaled_nn - nc;
        uint64_t ndv = 0;
        if (f_nn > 0 && !struct_fields[i].hll.Empty()) {
          ndv = std::clamp<uint64_t>(struct_fields[i].hll.Estimate(), 1, f_nn);
        }
        st.fields.push_back(StructFieldStat{
            .field_idx = static_cast<uint16_t>(i),
            .null_count = nc,
            .ndv = ndv,
        });
      }
      return std::make_shared<CompositeColumnStats>(
          CompositeColumnStats{std::move(st)});
    }
    if (type == ValueType::kVarChar && is_json) {
      JsonColumnStats js;
      uint64_t acc = 0;
      for (size_t i = 0; i < json_types.size(); ++i) {
        uint64_t tc =
            pop_scale > 1.0
                ? U64(ScaleCount(static_cast<size_t>(json_types[i]), pop_scale))
                : json_types[i];
        tc = std::min(tc, scaled_nn - acc);
        js.type_counts[i] = tc;
        acc += tc;
      }
      if (js.type_counts[5] > 0 && !json_keys.empty()) {
        std::vector<std::pair<std::string, const JsonKeyAcc*>> items;
        items.reserve(json_keys.size());
        for (const auto& [k, ka] : json_keys) {
          if (ka.present_count > 0 && k.size() <= kMaxCompositeJsonKeyBytes) {
            items.emplace_back(k, &ka);
          }
        }
        const size_t keep = std::min(items.size(), kMaxCompositeJsonKeys);
        if (items.size() > keep) {
          std::ranges::partial_sort(
              items, items.begin() + static_cast<std::ptrdiff_t>(keep),
              [](const auto& a, const auto& b) {
                return a.second->present_count != b.second->present_count
                           ? a.second->present_count > b.second->present_count
                           : a.first < b.first;
              });
          items.resize(keep);
        }
        js.keys.reserve(items.size());
        for (const auto& [k, ka] : items) {
          uint64_t pc =
              pop_scale > 1.0
                  ? U64(ScaleCount(static_cast<size_t>(ka->present_count),
                                   pop_scale))
                  : ka->present_count;
          pc = std::clamp<uint64_t>(pc, 1, js.type_counts[5]);
          const uint64_t ndv =
              ka->hll.Empty() ? 1ULL
                              : std::clamp<uint64_t>(ka->hll.Estimate(), 1, pc);
          js.keys.push_back(
              JsonKeyStat{.key = k, .present_count = pc, .ndv = ndv});
        }
        std::ranges::sort(js.keys, {}, &JsonKeyStat::key);
      }
      return std::make_shared<CompositeColumnStats>(
          CompositeColumnStats{std::move(js)});
    }
    return nullptr;
  }

  uint64_t arr_empty{0};
  uint32_t arr_min_len{std::numeric_limits<uint32_t>::max()};
  uint32_t arr_max_len{0};
  uint64_t arr_total_elems{0};
  uint64_t arr_null_elems{0};
  uint64_t arr_sample_seen{0};
  bool arr_any_non_scalar_or_trunc{false};
  HllSketch arr_elem_hll;
  std::vector<Value> arr_elem_sample;
  std::vector<StructFieldAcc> struct_fields;
  std::array<uint64_t, 6> json_types{};
  FlatHashMap<std::string, JsonKeyAcc> json_keys;
  std::mt19937_64 rng;  // NOLINT(cert-msc32-c,cert-msc51-cpp)
};

uint64_t LpStringKeyHash(uint64_t full_hash, uint64_t full_len,
                         bool is_json) noexcept {
  uint64_t h = HashCombine64(full_hash, full_len);
  if (is_json) {
    h = HashCombine64(h, 0x4A534F4EULL);
  }
  return SplitMix64Finalizer(h);
}

class ColumnCollector {
 public:
  explicit ColumnCollector(
      ValueType type, uint64_t seed_salt = 0, uint8_t collation = 0,
      bool is_vector = false, size_t sample_cap = kStatSampleSize,
      bool allow_sketch = true, bool is_unsigned = false, bool is_bool = false,
      size_t lp_cm_width = kDefaultLpCmWidth, bool is_unique_col = false,
      bool has_search_index = false, bool allow_bigram = true)
      : sample_cap_(std::max<size_t>(1, sample_cap)),
        lp_cm_width_((!is_vector && !is_unique_col && IsLpSketchType(type) &&
                      lp_cm_width >= 256 &&
                      (lp_cm_width & (lp_cm_width - 1)) == 0)
                         ? std::min(lp_cm_width, kMaxLpCmWidth)
                         : 0),
        seed_salt_(seed_salt),
        rng_(kStatsRngSeed ^ 0x9E3779B97F4A7C15ULL ^ seed_salt),
        type_(type),
        collation_(type == ValueType::kVarChar
                       ? static_cast<uint8_t>(CollationOf(collation))
                       : uint8_t{0}),
        is_vector_(is_vector),
        is_unsigned_(type == ValueType::kInt64 && is_unsigned),
        is_bool_(type == ValueType::kInt64 && !is_unsigned && is_bool),
        is_unique_col_(is_unique_col && !is_vector),
        has_search_index_(has_search_index && type == ValueType::kVarChar),
        allow_bigram_(type == ValueType::kVarChar &&
                      (has_search_index || allow_bigram)),
        sketch_disabled_(
            !allow_sketch ||
            platform::EnvTruthy("TINYLAMB_DISABLE_SUBLIME_SKETCH")) {}

  void AddNull() { ++null_count_; }

  void Add(const Value& value) {
    if (value.IsNull()) {
      ++null_count_;
      return;
    }
    CHECK_MSG(value.type == type_, "column statistics type mismatch");
    const uint64_t pos = U64(non_null_count_);
    ++non_null_count_;
    if (type_ == ValueType::kInt64 && value.IsUnsigned()) {
      ++unsigned_count_;
    } else if (type_ == ValueType::kVarChar && value.IsJson()) {
      ++json_count_;
    }
    total_width_bytes_ += ValueWidthBytes(value);
    const Collation coll = IsCaseInsensitiveVarChar()
                               ? Collation::kCaseInsensitive
                               : Collation::kNone;
    const uint64_t h = HashFullValue(value, coll);
    hll_.AddHash(h);
    if (is_vector_ || value.IsVector()) {
      is_vector_ = true;
      order_ambiguous_ = true;
      rle_.valid = false;
      any_omitted_ = true;
      lp_sketch_.reset();
      lp_cm_width_ = 0;
      return;
    }
    if (value.type == ValueType::kArray) {
      EnsureComposite().AddArray(value);
    } else if (value.type == ValueType::kStruct) {
      EnsureComposite().AddStruct(value);
    } else if (value.type == ValueType::kVarChar) {
      if (value.IsJson()) {
        EnsureComposite().AddJson(value.value.varchar_value);
      } else {
        RecordBigram(value.value.varchar_value);
      }
    }
    if ((value.type == ValueType::kArray || value.type == ValueType::kStruct) &&
        value.Size() > kMaxOrderTrackBytes) {
      order_ambiguous_ = true;
      rle_.valid = false;
      has_prev_ = false;
      prev_truncated_ = false;
    } else {
      const bool need_order_compact =
          (value.type == ValueType::kVarChar ||
           value.type == ValueType::kBytes) &&
          value.value.varchar_value.size() > kMaxOrderTrackBytes;
      if (need_order_compact) {
        CompactResult ord = CompactValueWithInfo(value, kMaxOrderTrackBytes);
        TrackOrderValue(ord.value, ord.truncated);
      } else {
        TrackOrderValue(value, false);
      }
    }
    // Stats v9 accounts for kDouble NaN exclusively in nan_count_ so NaN never
    // enters min/max, lowest/highest, MCVs, or histogram buckets.
    if (IsDoubleNaN(value)) {
      ++nan_count_;
      const auto p = static_cast<long double>(pos);
      const long double delta = p - nan_pos_mean_;
      nan_pos_mean_ += delta / static_cast<long double>(nan_count_);
      nan_pos_m2_ += delta * (p - nan_pos_mean_);
      return;
    }
    if (value.type == ValueType::kVarChar || value.type == ValueType::kBytes) {
      RecordTrackedString(value.value.varchar_value, value.IsJson(), pos);
      return;
    }
    CompactResult cr = CompactValueWithInfo(value, kStoredStringPrefixLength);
    if (cr.truncated) {
      any_truncated_ = true;
    }
    if (cr.omitted) {
      any_omitted_ = true;
      lp_sketch_.reset();
      lp_cm_width_ = 0;
      return;
    }
    RecordTracked(cr.value, cr.truncated, false, 0, 0, pos);
  }

  void AddVarChar(std::string_view val, bool is_json = false) {
    if (type_ != ValueType::kVarChar && type_ != ValueType::kBytes) {
      LOG(FATAL) << "column statistics type mismatch";
    }
    const uint64_t pos = U64(non_null_count_);
    ++non_null_count_;
    total_width_bytes_ += val.size();
    const bool json_val = is_json && type_ == ValueType::kVarChar;
    if (json_val) {
      ++json_count_;
    }
    uint64_t h = 0;
    if (json_val) {
      h = SplitMix64Finalizer(
          HashCombine64(0x4A534F4E00000001ULL, StatsHashBytes64(val)));
    } else if (is_vector_ && type_ == ValueType::kBytes) {
      h = SplitMix64Finalizer(StatsHashBytes64(val) ^ 0x564543544f525631ULL);
    } else {
      h = IsCaseInsensitiveVarChar() ? HashFoldedVarChar(val)
                                     : StatsHashBytes64(val);
    }
    hll_.AddHash(h);
    if (is_vector_) {
      order_ambiguous_ = true;
      rle_.valid = false;
      any_omitted_ = true;
      lp_sketch_.reset();
      lp_cm_width_ = 0;
      return;
    }
    if (type_ == ValueType::kVarChar) {
      if (json_val) {
        EnsureComposite().AddJson(val);
      } else {
        RecordBigram(val);
      }
    }
    const bool ord_trunc = val.size() > kMaxOrderTrackBytes;
    const std::string_view ord_sv =
        ord_trunc
            ? val.substr(0, type_ == ValueType::kVarChar
                                ? Utf8SafePrefixLength(val, kMaxOrderTrackBytes)
                                : kMaxOrderTrackBytes)
            : val;
    TrackOrderVarChar(ord_sv, ord_trunc, json_val);
    RecordTrackedString(val, json_val, pos);
  }

  void AddIntBlock(std::span<const int64_t> vals, const uint8_t* nulls,
                   bool is_unsigned) {
    CHECK_MSG(type_ == ValueType::kInt64 || type_ == ValueType::kDate ||
                  type_ == ValueType::kTime,
              "column statistics type mismatch");
    if (vals.empty()) {
      return;
    }
    const bool unsigned_val = is_unsigned && type_ == ValueType::kInt64;
    if (is_vector_) [[unlikely]] {
      for (size_t r = 0; r < vals.size(); ++r) {
        if (nulls != nullptr && nulls[r] != 0) {
          ++null_count_;
          continue;
        }
        Value v(vals[r]);
        v.type = type_;
        if (unsigned_val) {
          v.SetUnsigned();
        }
        Add(v);
      }
      return;
    }
    if (nulls == nullptr) {
      if (unsigned_val) {
        AddIntBlockImpl<false, true>(vals, nullptr);
      } else {
        AddIntBlockImpl<false, false>(vals, nullptr);
      }
    } else if (unsigned_val) {
      AddIntBlockImpl<true, true>(vals, nulls);
    } else {
      AddIntBlockImpl<true, false>(vals, nulls);
    }
  }

  void AddDoubleBlock(std::span<const double> vals, const uint8_t* nulls) {
    CHECK_MSG(type_ == ValueType::kDouble, "column statistics type mismatch");
    if (vals.empty()) {
      return;
    }
    if (is_vector_) [[unlikely]] {
      for (size_t r = 0; r < vals.size(); ++r) {
        if (nulls != nullptr && nulls[r] != 0) {
          ++null_count_;
        } else {
          Add(Value(vals[r]));
        }
      }
      return;
    }
    if (nulls == nullptr) {
      AddDoubleBlockImpl<false>(vals, nullptr);
    } else {
      AddDoubleBlockImpl<true>(vals, nulls);
    }
  }

  void AddVarCharBlock(const char* bytes, std::span<const uint32_t> ends,
                       const uint8_t* nulls, bool is_json) {
    if (type_ != ValueType::kVarChar && type_ != ValueType::kBytes) {
      LOG(FATAL) << "column statistics type mismatch";
    }
    if (ends.empty()) {
      return;
    }
    const char* base = bytes != nullptr ? bytes : "";
    const bool json_val = is_json && type_ == ValueType::kVarChar;
    // JSON values carry the JSON tag instead of the column collation, so order
    // tracking compares them bytewise exactly like Add(const Value&).
    const bool ci = IsCaseInsensitiveVarChar() && !json_val;
    const bool enum_ranks =
        type_ == ValueType::kVarChar && HasComplianceEnumRanks();
    auto cmp_sv = [&](std::string_view a, std::string_view b) -> int {
      if (type_ == ValueType::kVarChar && (ci || enum_ranks)) {
        return CompareVarCharForOrderBy(a, b, ci);
      }
      const int c = a.compare(b);
      return static_cast<int>(c > 0) - static_cast<int>(c < 0);
    };
    bool local_has_first = has_first_;
    bool set_first = false;
    std::string_view first_sv;
    bool local_first_trunc = false;
    bool local_has_prev = has_prev_;
    bool saw_any = false;
    std::string_view prev_sv = local_has_prev
                                   ? std::string_view(prev_.value.varchar_value)
                                   : std::string_view{};
    bool local_prev_trunc = prev_truncated_;
    uint32_t prev_end = 0;
    for (size_t r = 0; r < ends.size(); ++r) {
      const uint32_t end = ends[r];
      const uint32_t b0 = prev_end;
      prev_end = end;
      if (nulls != nullptr && nulls[r] != 0) {
        ++null_count_;
        continue;
      }
      const std::string_view val(base + b0, end - b0);
      const uint64_t pos = U64(non_null_count_);
      ++non_null_count_;
      total_width_bytes_ += val.size();
      if (json_val) {
        ++json_count_;
      }
      uint64_t h = 0;
      if (json_val) {
        h = SplitMix64Finalizer(
            HashCombine64(0x4A534F4E00000001ULL, StatsHashBytes64(val)));
      } else if (is_vector_ && type_ == ValueType::kBytes) {
        h = SplitMix64Finalizer(StatsHashBytes64(val) ^ 0x564543544f525631ULL);
      } else {
        h = ci ? HashFoldedVarChar(val) : StatsHashBytes64(val);
      }
      hll_.AddHash(h);
      if (is_vector_) {
        order_ambiguous_ = true;
        rle_.valid = false;
        any_omitted_ = true;
        lp_sketch_.reset();
        lp_cm_width_ = 0;
        continue;
      }
      if (type_ == ValueType::kVarChar) {
        if (json_val) {
          EnsureComposite().AddJson(val);
        } else {
          RecordBigram(val);
        }
      }
      const bool ord_trunc = val.size() > kMaxOrderTrackBytes;
      const std::string_view ord_sv =
          ord_trunc ? val.substr(0, type_ == ValueType::kVarChar
                                        ? Utf8SafePrefixLength(
                                              val, kMaxOrderTrackBytes)
                                        : kMaxOrderTrackBytes)
                    : val;
      if (!local_has_first) {
        first_sv = ord_sv;
        local_first_trunc = ord_trunc;
        local_has_first = true;
        set_first = true;
        rle_.InitFirst();
      }
      if (local_has_prev) {
        ++total_pairs_;
        if (local_prev_trunc || ord_trunc) {
          const size_t m = std::min(prev_sv.size(), ord_sv.size());
          const bool shorter_trunc =
              (prev_sv.size() == m && local_prev_trunc) ||
              (ord_sv.size() == m && ord_trunc);
          if (shorter_trunc &&
              cmp_sv(prev_sv.substr(0, m), ord_sv.substr(0, m)) == 0) {
            order_ambiguous_ = true;
            rle_.valid = false;
          } else {
            const int cmp = cmp_sv(prev_sv, ord_sv);
            if (cmp <= 0) {
              ++ordered_pairs_;
            }
            rle_.Step(cmp, true);
          }
        } else {
          const int cmp = cmp_sv(prev_sv, ord_sv);
          if (cmp <= 0) {
            ++ordered_pairs_;
          }
          rle_.Step(cmp, false);
        }
      }
      prev_sv = ord_sv;
      local_prev_trunc = ord_trunc;
      local_has_prev = true;
      saw_any = true;
      RecordTrackedString(val, json_val, pos);
    }
    if (set_first) {
      AssignVarCharValue(&first_, first_sv);
      if (json_val) {
        first_.SetJson();
      }
      first_truncated_ = local_first_trunc;
      has_first_ = true;
    }
    if (saw_any) {
      AssignVarCharValue(&prev_, prev_sv);
      if (json_val) {
        prev_.SetJson();
      }
      prev_truncated_ = local_prev_trunc;
      has_prev_ = true;
    }
  }

  // Merge `other` (strictly following `*this` in scan/physical order).
  void MergeOrdered(ColumnCollector&& other) {
    null_count_ += other.null_count_;
    if (other.non_null_count_ == 0) {
      return;
    }
    if (non_null_count_ == 0) {
      other.null_count_ = null_count_;
      other.rng_ = rng_;
      other.is_vector_ = is_vector_ || other.is_vector_;
      other.is_unsigned_ = is_unsigned_ || other.is_unsigned_;
      other.is_bool_ = (is_bool_ || other.is_bool_) && !other.is_unsigned_;
      other.is_unique_col_ = is_unique_col_ && other.is_unique_col_;
      other.has_search_index_ = has_search_index_ || other.has_search_index_;
      other.allow_bigram_ = allow_bigram_ && other.allow_bigram_;
      other.sketch_disabled_ = sketch_disabled_ || other.sketch_disabled_;
      if (other.sketch_disabled_) {
        other.sketch_.reset();
      }
      if (lp_cm_width_ == 0 || other.lp_cm_width_ != lp_cm_width_) {
        other.lp_cm_width_ = 0;
        other.lp_sketch_.reset();
      }
      other.order_ambiguous_ = order_ambiguous_ || other.order_ambiguous_;
      other.rle_.valid = rle_.valid && other.rle_.valid;
      other.any_truncated_ = any_truncated_ || other.any_truncated_;
      other.any_omitted_ = any_omitted_ || other.any_omitted_;
      *this = std::move(other);
      return;
    }
    const size_t n1 = non_null_count_, n2 = other.non_null_count_;
    const size_t t1 = tracked_count_, t2 = other.tracked_count_;
    non_null_count_ = n1 + n2;
    if (other.nan_count_ > 0) {
      const long double other_mean =
          other.nan_pos_mean_ + static_cast<long double>(n1);
      if (nan_count_ == 0) {
        nan_pos_mean_ = other_mean;
        nan_pos_m2_ = other.nan_pos_m2_;
      } else {
        const auto c1 = static_cast<long double>(nan_count_);
        const auto c2 = static_cast<long double>(other.nan_count_);
        const long double tot = c1 + c2;
        const long double delta = other_mean - nan_pos_mean_;
        nan_pos_mean_ += delta * (c2 / tot);
        nan_pos_m2_ += other.nan_pos_m2_ + (delta * delta * (c1 * c2 / tot));
      }
      nan_count_ += other.nan_count_;
    }
    unsigned_count_ += other.unsigned_count_;
    json_count_ += other.json_count_;
    tracked_count_ = t1 + t2;
    total_width_bytes_ += other.total_width_bytes_;
    is_vector_ = is_vector_ || other.is_vector_;
    is_unsigned_ = is_unsigned_ || other.is_unsigned_;
    is_bool_ = (is_bool_ || other.is_bool_) && !is_unsigned_;
    is_unique_col_ = is_unique_col_ && other.is_unique_col_;
    has_search_index_ = has_search_index_ || other.has_search_index_;
    allow_bigram_ = allow_bigram_ && other.allow_bigram_;
    any_truncated_ = any_truncated_ || other.any_truncated_;
    any_omitted_ = any_omitted_ || other.any_omitted_;
    order_ambiguous_ = order_ambiguous_ || other.order_ambiguous_;
    hll_.Merge(other.hll_);
    if (other.bigram_ != nullptr) {
      if (bigram_ == nullptr) {
        bigram_ = std::move(other.bigram_);
      } else {
        bigram_->Merge(*other.bigram_);
      }
    }
    if (other.composite_ != nullptr) {
      if (composite_ == nullptr) {
        composite_ = std::move(other.composite_);
      } else {
        composite_->Merge(std::move(*other.composite_), type_);
      }
    }
    if (other.has_first_) {
      if (!has_first_) {
        first_ = std::move(other.first_);
        first_truncated_ = other.first_truncated_;
        has_first_ = true;
        rle_.valid = false;
      } else if (has_prev_) {
        ++total_pairs_;
        // JSON text ignores the column collation (CompareValue compares it
        // bytewise), so the truncated-prefix check must too.
        if (IsPrefixOrderAmbiguous(
                prev_, prev_truncated_, other.first_, other.first_truncated_,
                IsCaseInsensitiveVarChar() && !prev_.IsJson() &&
                    !other.first_.IsJson())) {
          order_ambiguous_ = true;
          rle_.valid = false;
        } else {
          const int bcmp = CompareValue(prev_, other.first_);
          if (bcmp <= 0) {
            ++ordered_pairs_;
          }
          rle_.MergeRight(other.rle_, bcmp,
                          prev_truncated_ || other.first_truncated_);
        }
      } else {
        order_ambiguous_ = true;
        rle_.valid = false;
      }
      ordered_pairs_ += other.ordered_pairs_;
      total_pairs_ += other.total_pairs_;
      prev_ = std::move(other.prev_);
      prev_truncated_ = other.prev_truncated_;
      has_prev_ = other.has_prev_;
    } else if (other.non_null_count_ > 0) {
      order_ambiguous_ = true;
      rle_.valid = false;
      has_prev_ = false;
      prev_truncated_ = false;
    }
    for (const ValueFrequency& vf : other.lowest_) {
      UpdateBoundary<true>(vf.value, vf.count, vf.truncated);
    }
    for (const ValueFrequency& vf : other.highest_) {
      UpdateBoundary<false>(vf.value, vf.count, vf.truncated);
    }
    if (type_ == ValueType::kInt64) {
      if (sketch_disabled_ || other.sketch_disabled_) {
        DisableSketch();
      } else if (non_null_count_ > sample_cap_) {
        EnsureSketch();
        if (!sketch_disabled_ && sketch_) {
          if (other.sketch_) {
            if (!sketch_->Merge(*other.sketch_)) {
              DisableSketch();
            }
          } else {
            FeedSketchFromSample(other.sample_);
          }
          if (sketch_ && sketch_->MemoryBytes() > kMaxSublimeSketchBytes) {
            DisableSketch();
          }
        }
      }
    }
    if (lp_cm_width_ == 0 || other.lp_cm_width_ != lp_cm_width_ || is_vector_ ||
        any_omitted_ || is_unique_col_) {
      lp_cm_width_ = 0;
      lp_sketch_.reset();
    } else if (tracked_count_ > sample_cap_ || lp_sketch_ != nullptr ||
               other.lp_sketch_ != nullptr) {
      EnsureLpSketch();
      if (other.lp_sketch_ != nullptr) {
        lp_sketch_->Merge(*other.lp_sketch_);
      } else if (lp_sketch_->HasMergedBaseMin()) {
        LpNormSketch tmp(lp_cm_width_);
        FeedLpSketchFromSample(&tmp, other.sample_);
        lp_sketch_->Merge(tmp);
      } else {
        FeedLpSketchFromSample(lp_sketch_.get(), other.sample_);
      }
    }
    for (SampleItem& item : other.sample_) {
      item.pos += U64(n1);
    }
    MergeUniformReservoir(&sample_, t1, &other.sample_, t2, sample_cap_, &rng_);
    if (tracked_count_ >= sample_cap_) {
      sample_skip_.MarkMerged();
    }
    RecomputeSampleHeapBytes();
  }

  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept {
    return sizeof(*this) + (sample_.capacity() * sizeof(SampleItem)) +
           sample_heap_bytes_ + hll_.MemoryBytes() +
           (sketch_.has_value() ? sketch_->MemoryBytes() : 0) +
           (lp_sketch_ != nullptr ? lp_sketch_->MemoryBytes() : 0) +
           (bigram_ != nullptr ? bigram_->MemoryBytes() : 0) +
           (composite_ != nullptr ? composite_->MemoryBytes() : 0);
  }

  [[nodiscard]] CollectedColumn Finish(bool block_sampled = false,
                                       double block_scale = 1.0) const {
    CollectedColumn result;
    const double pop_scale =
        (block_sampled && block_scale > 1.0) ? block_scale : 1.0;
    result.null_count =
        pop_scale > 1.0 ? ScaleCount(null_count_, pop_scale) : null_count_;
    result.non_null_count = pop_scale > 1.0
                                ? ScaleCount(non_null_count_, pop_scale)
                                : non_null_count_;
    result.nan_count =
        type_ == ValueType::kDouble
            ? std::min(result.non_null_count,
                       pop_scale > 1.0 ? ScaleCount(nan_count_, pop_scale)
                                       : nan_count_)
            : 0;
    const size_t finite_nn = result.non_null_count - result.nan_count;
    const size_t raw_finite_nn =
        non_null_count_ > nan_count_ ? non_null_count_ - nan_count_ : 0;
    const size_t nan_ndv = result.nan_count > 0 ? size_t{1} : size_t{0};
    result.is_unsigned = type_ == ValueType::kInt64 &&
                         (is_unsigned_ || (non_null_count_ > 0 &&
                                           unsigned_count_ == non_null_count_));
    result.is_json = type_ == ValueType::kVarChar && non_null_count_ > 0 &&
                     json_count_ == non_null_count_;
    result.is_bool =
        type_ == ValueType::kInt64 && !result.is_unsigned && is_bool_;
    result.collation = result.is_json ? uint8_t{0} : collation_;
    result.has_truncated_values = any_truncated_;
    result.avg_width_bytes =
        non_null_count_ > 0 ? Dbl(total_width_bytes_) / Dbl(non_null_count_)
                            : 0.0;
    result.is_non_decreasing = !block_sampled && !order_ambiguous_ &&
                               !is_vector_ && (ordered_pairs_ == total_pairs_);
    if (!block_sampled && !is_vector_ && type_ != ValueType::kNull &&
        non_null_count_ > 0 && !hll_.Empty()) {
      result.hll = std::make_shared<HllSketch>(hll_);
    }
    std::vector<SampleItem> sorted(sample_);
    std::ranges::sort(sorted, [this](const SampleItem& l, const SampleItem& r) {
      const int cmp = CompareValue(l.value, r.value);
      if (cmp != 0) {
        return cmp < 0;
      }
      if (l.truncated != r.truncated) {
        return !l.truncated;
      }
      if (l.has_full_hash != r.has_full_hash) {
        return l.has_full_hash;
      }
      if (l.has_full_hash) {
        if (l.full_len != r.full_len) {
          return l.full_len < r.full_len;
        }
        if (l.full_hash != r.full_hash) {
          return l.full_hash < r.full_hash;
        }
      }
      return l.pos < r.pos;
    });
    result.correlation = ComputeRankCorrelation(sorted);
    std::vector<ValueFrequency> values;
    values.reserve(sorted.size());
    for (const SampleItem& item : sorted) {
      if (!values.empty() && SameFreqKey(values.back(), item)) {
        ++values.back().count;
      } else {
        values.push_back(ValueFrequency{.value = item.value,
                                        .count = 1,
                                        .truncated = item.truncated,
                                        .has_full_hash = item.has_full_hash,
                                        .full_len = item.full_len,
                                        .full_hash = item.full_hash});
      }
    }
    const size_t observed_ndv = values.size() + nan_ndv;
    result.distinct_count = observed_ndv;
    std::vector<size_t> raw_counts;
    raw_counts.reserve(values.size());
    size_t singletons = 0;
    size_t exact_repeats = 0;
    for (const ValueFrequency& vf : values) {
      raw_counts.push_back(vf.count);
      if (vf.count == 1) {
        ++singletons;
      } else if (!vf.truncated && vf.count >= 2) {
        ++exact_repeats;
      }
    }
    const bool is_sampled =
        block_sampled || any_omitted_ || raw_finite_nn > sample_cap_;
    const double scale = (!sorted.empty() && (is_sampled || pop_scale > 1.0))
                             ? Dbl(finite_nn) / Dbl(sorted.size())
                             : 1.0;
    if (scale != 1.0) {
      for (ValueFrequency& f : values) {
        f.count = ScaleCount(f.count, scale);
      }
    }
    if (result.non_null_count == 0) {
      result.distinct_count = 0;
    } else if (block_sampled) {
      result.distinct_count = EstimateBlockSampledGeeNdv(
          non_null_count_, result.non_null_count, pop_scale, hll_.Estimate(),
          sorted.size(), observed_ndv, singletons, exact_repeats);
    } else if (raw_finite_nn > sample_cap_ || any_truncated_ || any_omitted_) {
      result.distinct_count = std::clamp(
          hll_.Estimate(), std::min(observed_ndv, result.non_null_count),
          result.non_null_count);
    } else {
      result.distinct_count = std::min(observed_ndv, result.non_null_count);
    }
    result.lowest.assign(lowest_.begin(), lowest_.end());
    result.highest.assign(highest_.rbegin(), highest_.rend());
    if (pop_scale > 1.0) {
      for (ValueFrequency& f : result.lowest) {
        f.count = ScaleCount(f.count, pop_scale);
      }
      for (ValueFrequency& f : result.highest) {
        f.count = ScaleCount(f.count, pop_scale);
      }
    }
    std::erase_if(result.lowest,
                  [](const ValueFrequency& f) { return f.count == 0; });
    std::erase_if(result.highest,
                  [](const ValueFrequency& f) { return f.count == 0; });
    result.most_common = values;
    std::vector<bool> refined(result.most_common.size(), false);
    if (!block_sampled && !sketch_disabled_ && sketch_.has_value() &&
        type_ == ValueType::kInt64) {
      for (size_t i = 0; i < result.most_common.size(); ++i) {
        auto& vf = result.most_common[i];
        if (vf.truncated || raw_counts[i] < 2) {
          continue;
        }
        const auto key = U64(vf.value.value.int_value);
        if (const auto exact = sketch_->ExactHeavyCount(key);
            exact.has_value()) {
          const size_t clamped =
              static_cast<size_t>(std::min<uint64_t>(*exact, non_null_count_));
          vf.count = clamped;
          if (clamped >= non_null_count_ / 256) {
            refined[i] = true;
          }
        } else {
          // Tail-promoted / CMS estimates are sound upper bounds only; never
          // overwrite an unbiased sample estimate upward with tail noise.
          const uint64_t ub = sketch_->Estimate(key);
          if (ub < vf.count) {
            vf.count = static_cast<size_t>(ub);
          }
        }
      }
    }
    ComputeNorms(&result, raw_counts, refined, sorted.size(), scale,
                 block_sampled, exact_repeats);
    {
      const double avg_freq =
          result.distinct_count > 0
              ? Dbl(result.non_null_count) / Dbl(result.distinct_count)
              : Dbl(result.non_null_count);
      const bool capture_full_domain =
          !any_truncated_ && !any_omitted_ &&
          result.distinct_count <= kMostCommonValueCount &&
          values.size() <= kMostCommonValueCount;
      const double s = Dbl(sorted.size());
      const double lambda =
          result.distinct_count > 0 ? s / Dbl(result.distinct_count) : s;
      // Bonferroni-adjusted Poisson Chernoff threshold: P(max_{d in NDV} X_d >=
      // rc) <= 0.01 under a uniform distribution, preventing birthday-paradox
      // noise MCVs on high-NDV sampled columns.
      const double chernoff_target =
          std::log(100.0 * std::max(1.0, Dbl(result.distinct_count)));
      std::vector<ValueFrequency> filtered_mcv;
      filtered_mcv.reserve(result.most_common.size());
      for (size_t i = 0; i < result.most_common.size(); ++i) {
        ValueFrequency& vf = result.most_common[i];
        const size_t rc = raw_counts[i];
        if ((vf.truncated && !vf.has_full_hash) || rc < 2 || vf.count == 0) {
          continue;
        }
        bool keep = false;
        if (!is_sampled) {
          keep = values.size() <= kMostCommonValueCount ||
                 Dbl(vf.count) >= 1.25 * avg_freq;
        } else if (capture_full_domain && rc >= 3) {
          keep = true;
        } else if (rc >= 3 && Dbl(vf.count) >= 1.25 * avg_freq) {
          if (refined[i]) {
            keep = true;
          } else if (lambda > 0.0 && Dbl(rc) > lambda) {
            const double k = Dbl(rc);
            const double kl = (k * std::log(k / lambda)) - k + lambda;
            keep = std::isfinite(kl) && kl >= chernoff_target;
          }
        }
        if (keep) {
          filtered_mcv.push_back(std::move(vf));
        }
      }
      result.most_common = std::move(filtered_mcv);
    }
    std::ranges::sort(result.most_common,
                      [this](const ValueFrequency& l, const ValueFrequency& r) {
                        if (l.count != r.count) {
                          return l.count > r.count;
                        }
                        const int cmp = CompareValue(l.value, r.value);
                        if (cmp != 0) {
                          return cmp < 0;
                        }
                        if (l.truncated != r.truncated) {
                          return !l.truncated;
                        }
                        if (l.full_len != r.full_len) {
                          return l.full_len < r.full_len;
                        }
                        return l.full_hash < r.full_hash;
                      });
    if (result.most_common.size() > kMostCommonValueCount) {
      result.most_common.resize(kMostCommonValueCount);
    }
    for (auto* f : {&result.lowest, &result.highest}) {
      if (CompactFrequencies(f, kStoredStringPrefixLength)) {
        result.has_truncated_values = true;
      }
    }
    if (type_ == ValueType::kVarChar && !result.is_json && !is_vector_ &&
        result.non_null_count > 0 &&
        (has_search_index_ ||
         (allow_bigram_ && result.avg_width_bytes >= 4.0))) {
      const size_t top_cap = has_search_index_ ? kMaxBigramTopCount : 256;
      if (bigram_ != nullptr) {
        result.bigram_df =
            bigram_->Finish(U64(non_null_count_), U64(result.non_null_count),
                            pop_scale, top_cap);
      } else if (has_search_index_) {
        auto empty_bd = std::make_shared<BigramDfStats>();
        empty_bd->doc_count = U64(result.non_null_count);
        result.bigram_df = std::move(empty_bd);
      }
    }
    if (composite_ != nullptr && result.non_null_count > 0 &&
        (type_ == ValueType::kArray || type_ == ValueType::kStruct ||
         result.is_json)) {
      result.composite_stats =
          composite_->Finish(type_, result.is_json, U64(non_null_count_),
                             U64(result.non_null_count), pop_scale);
    }
    if (finite_nn > 0 && !result.lowest.empty() && !result.highest.empty()) {
      const ValueFrequency& lo = result.lowest.front();
      const ValueFrequency& hi = result.highest.back();
      if (CompareValue(lo.value, hi.value) <= 0) {
        const bool exact_scan = !block_sampled && !any_omitted_;
        result.min_max = ColumnMinMax{
            .min_value = lo.value,
            .max_value = hi.value,
            .min_exact = exact_scan && !lo.truncated,
            .max_exact = exact_scan && !hi.truncated,
            .min_truncated = lo.truncated,
            .max_truncated = hi.truncated,
        };
      }
    }
    if (values.empty() || finite_nn == 0) {
      return result;
    }
    // Always separate MCVs from the residual histogram so MCV frequency mass
    // is never double-counted in buckets. Unhashed truncated entries remain in
    // the residual histogram; >256B hashed MCVs match on (prefix, len, hash).
    struct ResidualEntry {
      ValueFrequency vf;
      size_t raw_count{0};
    };
    std::vector<ResidualEntry> residual;
    residual.reserve(values.size());
    bool any_res_compacted = false;
    auto push_residual = [&](const ValueFrequency& src, size_t rc) {
      ValueFrequency rv = src;
      if (type_ == ValueType::kVarChar || type_ == ValueType::kBytes) {
        CompactResult cr =
            CompactValueWithInfo(rv.value, kStoredStringPrefixLength);
        if (cr.truncated) {
          rv.value = std::move(cr.value);
          rv.truncated = true;
          rv.has_full_hash = false;
          rv.full_len = 0;
          rv.full_hash = 0;
          any_res_compacted = true;
          result.has_truncated_values = true;
        }
      }
      residual.push_back(ResidualEntry{.vf = std::move(rv), .raw_count = rc});
    };
    for (size_t i = 0; i < values.size(); ++i) {
      const ValueFrequency& f = values[i];
      const bool is_mcv =
          (!f.truncated || f.has_full_hash) &&
          std::ranges::any_of(result.most_common, [&](const ValueFrequency& m) {
            return SameMcvKey(m, f);
          });
      if (!is_mcv) {
        push_residual(f, raw_counts[i]);
      }
    }
    if (ShrinkMcvToBudget(&result.most_common)) {
      result.has_truncated_values = true;
    }
    // Enforce sum(mcv.count) <= finite_nn (reserving >= 1 row per residual
    // entry when residual is non-empty; NaN mass lives in nan_count).
    const size_t min_residual =
        residual.empty() ? 0 : std::min(residual.size(), finite_nn);
    const size_t max_mcv_mass =
        finite_nn > min_residual ? finite_nn - min_residual : 0;
    uint64_t mcv_mass = 0;
    for (const ValueFrequency& mcv : result.most_common) {
      mcv_mass += mcv.count;
    }
    if (mcv_mass > max_mcv_mass) {
      // Prefer trimming sample-estimated MCVs before exact sketch-refined ones
      // so exact heavy-hitter counts are not perturbed by sample rounding.
      auto is_exact_mcv = [&](const ValueFrequency& m) -> bool {
        return !block_sampled && !sketch_disabled_ && sketch_.has_value() &&
               type_ == ValueType::kInt64 && !m.truncated &&
               sketch_->ExactHeavyCount(U64(m.value.value.int_value))
                   .has_value();
      };
      uint64_t exact_mass = 0;
      for (const ValueFrequency& mcv : result.most_common) {
        if (is_exact_mcv(mcv)) {
          exact_mass += mcv.count;
        }
      }
      uint64_t new_mass = 0;
      if (exact_mass <= max_mcv_mass && mcv_mass > exact_mass) {
        const uint64_t inexact_budget = max_mcv_mass - exact_mass;
        const uint64_t inexact_mass = mcv_mass - exact_mass;
        const double factor = Dbl(inexact_budget) / Dbl(inexact_mass);
        for (ValueFrequency& mcv : result.most_common) {
          if (!is_exact_mcv(mcv)) {
            mcv.count =
                static_cast<size_t>(std::floor(Dbl(mcv.count) * factor));
          }
          new_mass += mcv.count;
        }
      } else {
        const double factor =
            mcv_mass > 0 ? Dbl(max_mcv_mass) / Dbl(mcv_mass) : 0.0;
        for (ValueFrequency& mcv : result.most_common) {
          mcv.count = static_cast<size_t>(std::floor(Dbl(mcv.count) * factor));
          new_mass += mcv.count;
        }
      }
      for (size_t i = result.most_common.size();
           i > 0 && new_mass > max_mcv_mass; --i) {
        ValueFrequency& mcv = result.most_common[i - 1];
        const size_t take = static_cast<size_t>(
            std::min<uint64_t>(new_mass - max_mcv_mass, mcv.count));
        mcv.count -= take;
        new_mass -= take;
      }
      // Remove any MCV pushed down to 0 so zero-count MCVs are never emitted.
      bool dropped_any = false;
      for (const ValueFrequency& mcv : result.most_common) {
        if (mcv.count == 0) {
          ValueFrequency dropped = mcv;
          dropped.count = 1;
          push_residual(dropped, 1);
          dropped_any = true;
        }
      }
      if (dropped_any) {
        std::erase_if(result.most_common,
                      [](const ValueFrequency& m) { return m.count == 0; });
        any_res_compacted = true;
      }
      mcv_mass = new_mass;
    }
    if (any_res_compacted && residual.size() > 1) {
      // UTF-8-safe 64B truncation can reorder a multibyte suffix straddling
      // byte 64 ahead of an ASCII 64B string; re-sort so bucket bounds stay
      // monotonic.
      std::ranges::stable_sort(
          residual, [this](const ResidualEntry& l, const ResidualEntry& r) {
            const int cmp = CompareValue(l.vf.value, r.vf.value);
            if (cmp != 0) {
              return cmp < 0;
            }
            return !l.vf.truncated && r.vf.truncated;
          });
    }
    if (residual.empty()) {
      return result;
    }
    const size_t residual_non_null =
        finite_nn > mcv_mass ? finite_nn - static_cast<size_t>(mcv_mass) : 0;
    if (residual_non_null == 0) {
      return result;
    }
    uint64_t residual_sum = 0;
    for (const ResidualEntry& e : residual) {
      residual_sum += std::max<size_t>(1, e.vf.count);
    }
    // Gap-aware splitting: force bucket breaks across large empty gaps on
    // numeric/temporal domains (and across +/-inf boundaries) so a single
    // equi-depth bucket never straddles a bimodal void, while keeping total
    // buckets <= kMaxHistogramBucketCount (256).
    std::vector<uint8_t> force_split(residual.size(), 0);
    size_t remaining_forced = 0;
    if (residual.size() > 1 && IsGapMetricType(type_)) {
      std::vector<long double> rpos(residual.size());
      size_t first_fin = residual.size();
      size_t last_fin = 0;
      for (size_t i = 0; i < residual.size(); ++i) {
        rpos[i] = Position(residual[i].vf.value, collation_, 0);
        if (std::isfinite(rpos[i])) {
          if (first_fin == residual.size()) {
            first_fin = i;
          }
          last_fin = i;
        }
        if (i > 0 && std::isfinite(rpos[i - 1]) != std::isfinite(rpos[i])) {
          force_split[i] = 1;
          ++remaining_forced;
        }
      }
      if (first_fin < last_fin) {
        const long double total_span = rpos[last_fin] - rpos[first_fin];
        if (std::isfinite(total_span) && total_span > 0.0L) {
          const size_t ngaps = last_fin - first_fin;
          std::vector<long double> gaps;
          gaps.reserve(ngaps);
          for (size_t i = first_fin + 1; i <= last_fin; ++i) {
            const long double g = rpos[i] - rpos[i - 1];
            gaps.push_back((std::isfinite(g) && g > 0.0L) ? g : 0.0L);
          }
          const long double avg_gap =
              total_span / static_cast<long double>(ngaps);
          std::vector<long double> med_buf = gaps;
          const size_t mid = med_buf.size() / 2;
          std::ranges::nth_element(
              med_buf, med_buf.begin() + static_cast<std::ptrdiff_t>(mid));
          const long double median_gap = med_buf[mid];
          const long double threshold = std::max(
              8.0L * std::max(median_gap, avg_gap), 0.02L * total_span);
          std::vector<std::pair<long double, size_t>> cands;
          for (size_t k = 0; k < ngaps; ++k) {
            if (gaps[k] > threshold && force_split[first_fin + 1 + k] == 0) {
              cands.emplace_back(gaps[k], first_fin + 1 + k);
            }
          }
          if (!cands.empty()) {
            const size_t budget = kMaxGapSplits > remaining_forced
                                      ? kMaxGapSplits - remaining_forced
                                      : 0;
            const size_t take = std::min(cands.size(), budget);
            if (cands.size() > take) {
              std::ranges::partial_sort(
                  cands, cands.begin() + static_cast<std::ptrdiff_t>(take),
                  [](const auto& a, const auto& b) {
                    return a.first != b.first ? a.first > b.first
                                              : a.second < b.second;
                  });
            }
            for (size_t k = 0; k < take; ++k) {
              force_split[cands[k].second] = 1;
              ++remaining_forced;
            }
          }
        }
      }
    }
    const uint64_t target = std::max<uint64_t>(
        1, (residual_sum + kHistogramBucketCount - 1) / kHistogramBucketCount);
    std::vector<size_t> lower_raw_counts;
    std::vector<size_t> upper_raw_counts;
    HistogramBucket bucket;
    size_t cur_lower_raw = 0;
    size_t cur_upper_raw = 0;
    size_t equi_splits = 0;
    for (size_t ri = 0; ri < residual.size(); ++ri) {
      const ResidualEntry& e = residual[ri];
      const bool forced = force_split[ri] != 0;
      if (forced && remaining_forced > 0) {
        --remaining_forced;
      }
      const size_t c = std::max<size_t>(1, e.vf.count);
      const bool do_forced =
          forced && result.histogram.size() + 1 < kMaxHistogramBucketCount;
      const bool do_equi = !do_forced && bucket.count >= target &&
                           equi_splits + 1 < kHistogramBucketCount &&
                           result.histogram.size() + 1 + remaining_forced <
                               kMaxHistogramBucketCount;
      if (bucket.distinct > 0 && (do_forced || do_equi)) {
        if (do_equi) {
          ++equi_splits;
        }
        result.histogram.push_back(std::move(bucket));
        lower_raw_counts.push_back(cur_lower_raw);
        upper_raw_counts.push_back(cur_upper_raw);
        bucket = HistogramBucket{};
      }
      if (bucket.distinct == 0) {
        bucket.lower = e.vf.value;
        bucket.lower_repeat = c;
        bucket.lower_truncated = e.vf.truncated;
        bucket.lower_inclusive = true;
        bucket.upper_inclusive = true;
        cur_lower_raw = e.raw_count;
      }
      bucket.upper = e.vf.value;
      bucket.count += c;
      bucket.repeat_count = c;
      bucket.upper_truncated = e.vf.truncated;
      cur_upper_raw = e.raw_count;
      ++bucket.distinct;
    }
    result.histogram.push_back(std::move(bucket));
    lower_raw_counts.push_back(cur_lower_raw);
    upper_raw_counts.push_back(cur_upper_raw);

    // Rescale bucket counts so they sum to residual_non_null.
    if (residual_sum > 0 && residual_sum != residual_non_null) {
      const double rscale = Dbl(residual_non_null) / Dbl(residual_sum);
      const bool can_keep_one = residual_non_null >= result.histogram.size();
      uint64_t scaled_sum = 0;
      size_t largest_idx = 0;
      for (size_t i = 0; i < result.histogram.size(); ++i) {
        HistogramBucket& b = result.histogram[i];
        size_t nc = ScaleCount(b.count, rscale);
        if (can_keep_one && nc == 0) {
          nc = 1;
        }
        const bool singleton =
            b.distinct == 1 && CompareValue(b.lower, b.upper) == 0;
        b.lower_repeat =
            singleton ? nc : std::min(nc, ScaleCount(b.lower_repeat, rscale));
        b.repeat_count =
            singleton ? nc : std::min(nc, ScaleCount(b.repeat_count, rscale));
        b.count = nc;
        scaled_sum += nc;
        if (nc >= result.histogram[largest_idx].count) {
          largest_idx = i;
        }
      }
      if (scaled_sum < residual_non_null) {
        HistogramBucket& b = result.histogram[largest_idx];
        const bool singleton =
            b.distinct == 1 && CompareValue(b.lower, b.upper) == 0;
        b.count += residual_non_null - static_cast<size_t>(scaled_sum);
        if (singleton) {
          b.lower_repeat = b.count;
          b.repeat_count = b.count;
        }
      } else if (scaled_sum > residual_non_null) {
        uint64_t excess = scaled_sum - residual_non_null;
        for (size_t i = result.histogram.size(); i > 0 && excess > 0; --i) {
          HistogramBucket& b = result.histogram[i - 1];
          const size_t floor_c = can_keep_one ? 1 : 0;
          if (b.count <= floor_c) {
            continue;
          }
          const size_t take = static_cast<size_t>(
              std::min<uint64_t>(excess, b.count - floor_c));
          b.count -= take;
          b.lower_repeat = std::min(b.lower_repeat, b.count);
          b.repeat_count = std::min(b.repeat_count, b.count);
          excess -= take;
        }
      }
    }

    const size_t accounted_ndv = result.most_common.size() + nan_ndv;
    const size_t residual_ndv = result.distinct_count > accounted_ndv
                                    ? result.distinct_count - accounted_ndv
                                    : 0;
    const double ndv_scale =
        ((is_sampled || any_truncated_) && residual_ndv > residual.size() &&
         !residual.empty())
            ? Dbl(residual_ndv) / Dbl(residual.size())
            : 1.0;
    std::vector<HistogramBucket> final_hist;
    final_hist.reserve(result.histogram.size());
    for (size_t i = 0; i < result.histogram.size(); ++i) {
      HistogramBucket& b = result.histogram[i];
      if (b.count == 0) {
        continue;
      }
      const bool eq_bounds = CompareValue(b.lower, b.upper) == 0;
      const bool exact_eq_bounds =
          eq_bounds && !b.lower_truncated && !b.upper_truncated;
      if (exact_eq_bounds) {
        b.distinct = 1;
        b.lower_repeat = b.count;
        b.repeat_count = b.count;
        final_hist.push_back(std::move(b));
        continue;
      }
      if (ndv_scale > 1.0 && b.distinct > 0) {
        const size_t scaled =
            SafeRoundToSize(static_cast<long double>(b.distinct) * ndv_scale);
        b.distinct = std::max(b.distinct, scaled);
      }
      b.distinct = std::clamp<size_t>(b.distinct, 1, b.count);
      if (b.distinct == 1) {
        if (!eq_bounds) {
          if (b.count >= 2) {
            b.distinct = 2;
          } else {
            b.upper = b.lower;
            b.upper_truncated = b.lower_truncated;
          }
        }
        if (b.distinct == 1) {
          b.lower_repeat = b.count;
          b.repeat_count = b.count;
          final_hist.push_back(std::move(b));
          continue;
        }
      }
      if (is_sampled) {
        const size_t avg_rep =
            std::max<size_t>(1, ScaleCount(b.count, 1.0 / Dbl(b.distinct)));
        if (upper_raw_counts[i] == 1) {
          b.repeat_count = std::min(b.repeat_count, avg_rep);
        }
        if (lower_raw_counts[i] == 1) {
          b.lower_repeat = std::min(b.lower_repeat, avg_rep);
        }
      }
      b.repeat_count = std::min(b.repeat_count, b.count);
      b.lower_repeat = std::min(b.lower_repeat, b.count);
      if (b.lower_repeat > b.count - b.repeat_count) {
        const double sum_rep = Dbl(b.lower_repeat) + Dbl(b.repeat_count);
        const auto new_lo = static_cast<size_t>(
            std::floor(Dbl(b.count) * (Dbl(b.lower_repeat) / sum_rep)));
        b.lower_repeat = std::min(new_lo, b.count);
        b.repeat_count = std::min(b.repeat_count, b.count - b.lower_repeat);
      }
      final_hist.push_back(std::move(b));
    }
    // Stats v9 keeps each bucket's actual closed [lower, upper] bounds so
    // (hist[i-1].upper, hist[i].lower) represents an explicit empty gap.
    result.histogram = std::move(final_hist);
    return result;
  }

 private:
  [[nodiscard]] double ComputeRankCorrelation(
      const std::vector<SampleItem>& sorted) const {
    const size_t s = sorted.size();
    if (s == 0) {
      return nan_count_ > 0 ? 1.0 : 0.0;
    }
    if (s == 1 && nan_count_ == 0) {
      return 1.0;
    }
    const size_t raw_finite_nn =
        non_null_count_ > nan_count_ ? non_null_count_ - nan_count_ : 0;
    // Include NaNs at canonical-min rank (matching CompareForOrderBy) using
    // their exact O(1) Welford position moments, scaled to the finite sample
    // fraction when the finite reservoir overflowed.
    const long double nan_weight =
        (nan_count_ > 0 && raw_finite_nn > 0 && s < raw_finite_nn)
            ? (static_cast<long double>(s) /
               static_cast<long double>(raw_finite_nn))
            : 1.0L;
    const long double nw =
        nan_count_ > 0 ? static_cast<long double>(nan_count_) * nan_weight
                       : 0.0L;
    const long double tot = static_cast<long double>(s) + nw;
    long double sum_pos = 0.0L;
    for (const SampleItem& item : sorted) {
      sum_pos += static_cast<long double>(item.pos);
    }
    const long double mean_pos = (sum_pos + (nw * nan_pos_mean_)) / tot;
    const long double mean_rank = 0.5L * (tot - 1.0L);
    long double cov = 0.0L;
    long double var_pos = 0.0L;
    long double var_rank = 0.0L;
    if (nw > 0.0L) {
      const long double nan_rank = 0.5L * (nw - 1.0L);
      const long double dr = nan_rank - mean_rank;
      const long double dp = nan_pos_mean_ - mean_pos;
      cov += nw * dp * dr;
      var_pos += (nan_weight * nan_pos_m2_) + (nw * dp * dp);
      var_rank += nw * dr * dr;
    }
    for (size_t i = 0; i < s;) {
      size_t j = i + 1;
      while (j < s && ValuesEqual(sorted[i].value, sorted[j].value)) {
        ++j;
      }
      const long double avg_rank =
          nw + (0.5L * static_cast<long double>(i + j - 1));
      const long double dr = avg_rank - mean_rank;
      for (size_t k = i; k < j; ++k) {
        const long double dp =
            static_cast<long double>(sorted[k].pos) - mean_pos;
        cov += dp * dr;
        var_pos += dp * dp;
        var_rank += dr * dr;
      }
      i = j;
    }
    if (var_rank <= 0.0L || var_pos <= 0.0L) {
      return 1.0;
    }
    const long double denom = std::sqrt(var_pos * var_rank);
    if (!(denom > 0.0L) || !std::isfinite(denom)) {
      return 0.0;
    }
    const auto r = static_cast<double>(cov / denom);
    return std::isfinite(r) ? std::clamp(r, -1.0, 1.0) : 0.0;
  }

  void ComputeNorms(CollectedColumn* result,
                    const std::vector<size_t>& raw_counts,
                    const std::vector<bool>& refined, size_t sample_sz,
                    double scale, bool block_sampled,
                    size_t exact_repeats) const {
    const double l1 = RoundUpU64ToDouble(U64(result->non_null_count));
    result->degree_l1_norm = l1;
    const size_t raw_finite_nn =
        non_null_count_ > nan_count_ ? non_null_count_ - nan_count_ : 0;
    const bool full_exact_scan = !block_sampled && !any_omitted_ && !is_vector_;
    auto apply_exact = [&](const ExactLpNorms& en,
                           std::optional<double> est_override = std::nullopt) {
      result->degree_l1_norm = en.l1;
      result->degree_l2_norm = en.l2;
      result->degree_l4_norm = en.l4;
      result->degree_linf_norm = en.linf;
      result->degree_l2_est = std::min(est_override.value_or(en.raw_l2), en.l2);
      result->norms_exact_upper = true;
      result->linf_exact_upper = true;
    };
    if (full_exact_scan && raw_finite_nn <= sample_cap_) {
      long double sum_sq = 0.0L;
      long double sum_4 = 0.0L;
      uint64_t max_deg_u = 0;
      auto accum = [&](uint64_t cnt) {
        if (cnt == 0) {
          return;
        }
        const auto c = static_cast<long double>(cnt);
        const long double c2 = c * c;
        sum_sq += c2;
        sum_4 += c2 * c2;
        max_deg_u = std::max(max_deg_u, cnt);
      };
      for (const ValueFrequency& vf : result->most_common) {
        accum(U64(vf.count));
      }
      // All NaN values form one canonical group (sound upper bound for both
      // GROUP BY / IS NOT DISTINCT FROM and SQL `=` equi-joins).
      accum(U64(nan_count_));
      apply_exact(FinalizeExactLpNorms(U64(result->non_null_count), sum_sq,
                                       sum_4, max_deg_u));
      return;
    }
    if (full_exact_scan && is_unique_col_ && nan_count_ <= 1 &&
        exact_repeats == 0) {
      apply_exact(ComputeExactUniqueNorms(U64(result->non_null_count)));
      return;
    }
    if (full_exact_scan && result->is_non_decreasing && rle_.valid) {
      apply_exact(rle_.Finish(U64(result->non_null_count)));
      return;
    }
    if (result->non_null_count == 0) {
      return;
    }
    if (result->most_common.empty()) {
      if (result->nan_count > 0) {
        const double nc = Dbl(result->nan_count);
        result->degree_l2_norm = nc;
        result->degree_l4_norm = nc;
        result->degree_linf_norm = nc;
        result->degree_l2_est = nc;
      }
      return;
    }
    const double n = Dbl(result->non_null_count);
    const double fn = Dbl(result->non_null_count - result->nan_count);
    const double s = Dbl(sample_sz);
    const double pair_scale =
        (s > 1.0 && fn > 1.0) ? ((fn * (fn - 1.0)) / (s * (s - 1.0))) : 0.0;
    const double avg_deg =
        result->distinct_count > 0
            ? std::clamp(n / Dbl(result->distinct_count), 1.0, n)
            : 1.0;
    double max_deg =
        (result->distinct_count * 20 >= result->non_null_count * 19) ? 1.0
                                                                     : avg_deg;
    double sum_sq = Dbl(result->nan_count) * Dbl(result->nan_count);
    max_deg = std::max(max_deg, Dbl(result->nan_count));
    for (size_t i = 0; i < result->most_common.size(); ++i) {
      if (refined[i]) {
        const double c = Dbl(result->most_common[i].count);
        sum_sq += c * c;
        max_deg = std::max(max_deg, c);
      } else {
        const size_t rc = raw_counts[i];
        const double c_raw = Dbl(rc);
        sum_sq += (c_raw * scale) +
                  (rc >= 2 ? c_raw * (c_raw - 1.0) * pair_scale : 0.0);
        if (rc >= 3) {
          max_deg = std::max(max_deg, std::min(c_raw * scale, n));
        }
      }
    }
    const double min_f2 =
        result->distinct_count > 0
            ? std::max(n, (n * n) / Dbl(result->distinct_count))
            : n;
    const double l2_est = std::sqrt(std::clamp(sum_sq, min_f2, n * n));
    if (full_exact_scan && lp_sketch_ != nullptr) {
      if (const auto ub =
              lp_sketch_->ComputeBounds(U64(raw_finite_nn), U64(nan_count_));
          ub.has_value()) {
        apply_exact(*ub, l2_est);
        return;
      }
    }
    result->degree_l2_norm = l2_est;
    result->degree_l2_est = l2_est;
    result->degree_linf_norm = std::min(max_deg, n);
    result->degree_l4_norm = std::min(
        l2_est, std::sqrt(l2_est * std::min(result->degree_linf_norm, l2_est)));
  }

  [[nodiscard]] bool IsCaseInsensitiveVarChar() const noexcept {
    return type_ == ValueType::kVarChar &&
           CollationOf(collation_) == Collation::kCaseInsensitive;
  }

  // STRUCT/ARRAY text carries its declared COLLATE as a value tag.
  [[nodiscard]] bool IsNested() const noexcept {
    return type_ == ValueType::kStruct || type_ == ValueType::kArray;
  }

  // The order in which the encoder and decoder validate min/max and histogram
  // bounds (CompareUnderCollation under the column's collation).
  [[nodiscard]] int CompareValue(const Value& left, const Value& right) const {
    if (IsCaseInsensitiveVarChar()) {
      return CompareUnderCollation(left, right, Collation::kCaseInsensitive);
    }
    return IsNested() ? CompareUnderCollation(left, right, Collation::kNone)
                      : CompareForOrderBy(left, right);
  }

  [[nodiscard]] bool ValuesEqual(const Value& left, const Value& right) const {
    return IsCaseInsensitiveVarChar() || IsNested()
               ? CompareValue(left, right) == 0
               : SameValue(left, right);
  }

  [[nodiscard]] bool SameFreqKey(const ValueFrequency& a,
                                 const SampleItem& b) const {
    if (a.truncated != b.truncated || a.has_full_hash != b.has_full_hash ||
        !ValuesEqual(a.value, b.value)) {
      return false;
    }
    if (a.has_full_hash) {
      return a.full_len == b.full_len && a.full_hash == b.full_hash;
    }
    return true;
  }

  [[nodiscard]] bool SameMcvKey(const ValueFrequency& a,
                                const ValueFrequency& b) const {
    if (a.truncated != b.truncated || a.has_full_hash != b.has_full_hash ||
        CompareValue(a.value, b.value) != 0) {
      return false;
    }
    if (a.has_full_hash) {
      return a.full_len == b.full_len && a.full_hash == b.full_hash;
    }
    return !a.truncated;
  }

  bool ShrinkMcvToBudget(std::vector<ValueFrequency>* mcvs) const {
    if (type_ != ValueType::kVarChar && type_ != ValueType::kBytes) {
      return CompactFrequencies(mcvs, kStoredMcvMaxBytes);
    }
    size_t payload = 0;
    bool any_trunc = false;
    for (const ValueFrequency& f : *mcvs) {
      payload += f.value.value.varchar_value.size();
      any_trunc = any_trunc || f.truncated;
    }
    if (payload <= kMaxMcvPayloadBytesPerColumn) {
      return any_trunc;
    }
    const bool ci = IsCaseInsensitiveVarChar();
    for (size_t i = mcvs->size();
         i > 0 && payload > kMaxMcvPayloadBytesPerColumn; --i) {
      ValueFrequency& f = (*mcvs)[i - 1];
      const std::string_view cur = f.value.value.varchar_value;
      if (cur.size() <= kStoredStringPrefixLength) {
        continue;
      }
      const bool is_json = f.value.IsJson();
      const size_t old_len = cur.size();
      if (!f.truncated) {
        std::string folded;
        std::string_view src = cur;
        if (ci && !is_json) {
          folded = FoldCaseForCollation(cur);
          src = folded;
        }
        const size_t safe =
            type_ == ValueType::kVarChar
                ? Utf8SafePrefixLength(src, kStoredStringPrefixLength)
                : kStoredStringPrefixLength;
        if (src.size() > safe &&
            src.size() <= std::numeric_limits<uint32_t>::max()) {
          f.full_len = static_cast<uint32_t>(src.size());
          f.full_hash = StatsHash64V9(src, kMcvHashSeed);
          f.has_full_hash = true;
          f.truncated = true;
          Value pfx = MakeVarCharValue(src.substr(0, safe));
          if (is_json) {
            pfx.SetJson();
          }
          f.value = std::move(pfx);
          any_trunc = true;
        }
      } else {
        const size_t safe =
            type_ == ValueType::kVarChar
                ? Utf8SafePrefixLength(cur, kStoredStringPrefixLength)
                : kStoredStringPrefixLength;
        Value pfx = MakeVarCharValue(cur.substr(0, safe));
        if (is_json) {
          pfx.SetJson();
        }
        f.value = std::move(pfx);
        any_trunc = true;
      }
      payload = payload - old_len + f.value.value.varchar_value.size();
    }
    return any_trunc;
  }

  void RecordBigram(std::string_view val) {
    if (!allow_bigram_ || val.empty() ||
        (!has_search_index_ && val.size() < 2)) {
      return;
    }
    if (bigram_ == nullptr) {
      bigram_ = std::make_unique<BigramCollector>(has_search_index_ ? 10 : 8);
    }
    bigram_->AddDoc(val, has_search_index_);
  }

  CompositeCollector& EnsureComposite() {
    if (composite_ == nullptr) {
      composite_ = std::make_unique<CompositeCollector>(seed_salt_);
    }
    return *composite_;
  }

  template <bool HasNulls, bool Unsigned>
  void AddIntBlockImpl(std::span<const int64_t> vals, const uint8_t* nulls) {
    const uint64_t hll_tag =
        type_ == ValueType::kInt64
            ? (Unsigned ? 0x5549363400000001ULL : 0x494E363400000001ULL)
            : (type_ == ValueType::kDate ? 0x4441544500000001ULL
                                         : 0x54494D4500000001ULL);
    auto make_val = [&](int64_t iv) {
      Value v(iv);
      v.type = type_;
      if constexpr (Unsigned) {
        v.SetUnsigned();
      }
      return v;
    };
    bool local_has_first = has_first_;
    bool set_first = false;
    int64_t first_iv = 0;
    bool local_has_prev = has_prev_;
    bool saw_any = false;
    int64_t prev_iv = local_has_prev ? prev_.value.int_value : 0;
    bool prev_u =
        local_has_prev && type_ == ValueType::kInt64 && prev_.IsUnsigned();
    bool have_lo_cap = false;
    int64_t lo_max = 0;
    bool lo_max_u = false;
    if (lowest_.size() == kBoundaryValueCount) {
      have_lo_cap = true;
      lo_max = lowest_.back().value.value.int_value;
      lo_max_u =
          type_ == ValueType::kInt64 && lowest_.back().value.IsUnsigned();
    }
    bool have_hi_cap = false;
    int64_t hi_min = 0;
    bool hi_min_u = false;
    if (highest_.size() == kBoundaryValueCount) {
      have_hi_cap = true;
      hi_min = highest_.back().value.value.int_value;
      hi_min_u =
          type_ == ValueType::kInt64 && highest_.back().value.IsUnsigned();
    }
    const bool is_int64 = type_ == ValueType::kInt64;
    size_t added_nn = 0;
    for (size_t r = 0; r < vals.size(); ++r) {
      if constexpr (HasNulls) {
        if (nulls[r] != 0) {
          ++null_count_;
          continue;
        }
      }
      const int64_t iv = vals[r];
      const uint64_t u = U64(iv);
      const uint64_t pos = U64(non_null_count_);
      ++non_null_count_;
      ++added_nn;
      hll_.AddHash(
          SplitMix64Finalizer(HashCombine64(hll_tag, SplitMix64Finalizer(u))));
      if (!local_has_first) {
        first_iv = iv;
        local_has_first = true;
        set_first = true;
        rle_.InitFirst();
      }
      if (local_has_prev) {
        ++total_pairs_;
        const int cmp = (!Unsigned && !prev_u)
                            ? (prev_iv < iv ? -1 : (prev_iv > iv ? 1 : 0))
                            : CompareIntWithSign(prev_iv, prev_u, iv, Unsigned);
        if (cmp <= 0) {
          ++ordered_pairs_;
        }
        rle_.Step(cmp, false);
      }
      prev_iv = iv;
      prev_u = Unsigned;
      local_has_prev = true;
      saw_any = true;
      ++tracked_count_;
      const bool lo_outside =
          have_lo_cap &&
          ((!Unsigned && !lo_max_u)
               ? (lo_max < iv)
               : (CompareIntWithSign(lo_max, lo_max_u, iv, Unsigned) < 0));
      if (!lo_outside) [[unlikely]] {
        UpdateBoundary<true>(make_val(iv), 1, false);
        if (lowest_.size() == kBoundaryValueCount) {
          have_lo_cap = true;
          lo_max = lowest_.back().value.value.int_value;
          lo_max_u = is_int64 && lowest_.back().value.IsUnsigned();
        }
      }
      const bool hi_outside =
          have_hi_cap &&
          ((!Unsigned && !hi_min_u)
               ? (iv < hi_min)
               : (CompareIntWithSign(iv, Unsigned, hi_min, hi_min_u) < 0));
      if (!hi_outside) [[unlikely]] {
        UpdateBoundary<false>(make_val(iv), 1, false);
        if (highest_.size() == kBoundaryValueCount) {
          have_hi_cap = true;
          hi_min = highest_.back().value.value.int_value;
          hi_min_u = is_int64 && highest_.back().value.IsUnsigned();
        }
      }
      if (is_int64 && !sketch_disabled_ && non_null_count_ > sample_cap_) {
        EnsureSketch();
        if (!sketch_disabled_ && sketch_) {
          UpdateSketchKey(u);
        }
      }
      if (lp_cm_width_ > 0 && tracked_count_ > sample_cap_) {
        EnsureLpSketch();
        lp_sketch_->Add(HashScalar12V9(type_, Unsigned, u, kMcvHashSeed));
      }
      if (sample_.size() < sample_cap_) [[unlikely]] {
        PushSampleItem(make_val(iv), false, false, 0, 0, pos);
      } else {
        const size_t slot =
            sample_skip_.TryPick(tracked_count_, sample_cap_, rng_);
        if (slot < sample_cap_) [[unlikely]] {
          ReplaceSampleItem(slot, make_val(iv), false, false, 0, 0, pos);
        }
      }
    }
    if constexpr (Unsigned) {
      unsigned_count_ += added_nn;
    }
    total_width_bytes_ += static_cast<uint64_t>(added_nn) * sizeof(int64_t);
    if (set_first) {
      first_ = make_val(first_iv);
      first_truncated_ = false;
      has_first_ = true;
    }
    if (saw_any) {
      prev_ = make_val(prev_iv);
      prev_truncated_ = false;
      has_prev_ = true;
    }
  }

  template <bool HasNulls>
  void AddDoubleBlockImpl(std::span<const double> vals, const uint8_t* nulls) {
    bool local_has_first = has_first_;
    bool set_first = false;
    double first_d = 0.0;
    bool local_has_prev = has_prev_;
    bool saw_any = false;
    double prev_d = local_has_prev ? prev_.value.double_value : 0.0;
    bool prev_nan = local_has_prev && std::isnan(prev_d);
    bool have_lo_cap = lowest_.size() == kBoundaryValueCount;
    double lo_max = have_lo_cap ? lowest_.back().value.value.double_value : 0.0;
    bool have_hi_cap = highest_.size() == kBoundaryValueCount;
    double hi_min =
        have_hi_cap ? highest_.back().value.value.double_value : 0.0;
    size_t added_nn = 0;
    for (size_t r = 0; r < vals.size(); ++r) {
      if constexpr (HasNulls) {
        if (nulls[r] != 0) {
          ++null_count_;
          continue;
        }
      }
      const double d = vals[r];
      const bool cur_nan = std::isnan(d);
      const uint64_t bits =
          cur_nan ? 0x7FF8000000000000ULL
                  : (d == 0.0 ? 0ULL : std::bit_cast<uint64_t>(d));
      const uint64_t pos = U64(non_null_count_);
      ++non_null_count_;
      ++added_nn;
      hll_.AddHash(SplitMix64Finalizer(
          HashCombine64(0x4636340000000001ULL, SplitMix64Finalizer(bits))));
      if (!local_has_first) {
        first_d = d;
        local_has_first = true;
        set_first = true;
        rle_.InitFirst();
      }
      if (local_has_prev) {
        ++total_pairs_;
        const int cmp = (prev_nan || cur_nan)
                            ? ((prev_nan && cur_nan) ? 0 : (prev_nan ? -1 : 1))
                            : (prev_d < d ? -1 : (prev_d > d ? 1 : 0));
        if (cmp <= 0) {
          ++ordered_pairs_;
        }
        rle_.Step(cmp, false);
      }
      prev_d = d;
      prev_nan = cur_nan;
      local_has_prev = true;
      saw_any = true;
      if (cur_nan) [[unlikely]] {
        ++nan_count_;
        const auto p = static_cast<long double>(pos);
        const long double delta = p - nan_pos_mean_;
        nan_pos_mean_ += delta / static_cast<long double>(nan_count_);
        nan_pos_m2_ += delta * (p - nan_pos_mean_);
        continue;
      }
      ++tracked_count_;
      if (!(have_lo_cap && lo_max < d)) [[unlikely]] {
        UpdateBoundary<true>(Value(d), 1, false);
        if (lowest_.size() == kBoundaryValueCount) {
          have_lo_cap = true;
          lo_max = lowest_.back().value.value.double_value;
        }
      }
      if (!(have_hi_cap && d < hi_min)) [[unlikely]] {
        UpdateBoundary<false>(Value(d), 1, false);
        if (highest_.size() == kBoundaryValueCount) {
          have_hi_cap = true;
          hi_min = highest_.back().value.value.double_value;
        }
      }
      if (lp_cm_width_ > 0 && tracked_count_ > sample_cap_) {
        EnsureLpSketch();
        lp_sketch_->Add(
            HashScalar12V9(ValueType::kDouble, false, bits, kMcvHashSeed));
      }
      if (sample_.size() < sample_cap_) [[unlikely]] {
        PushSampleItem(Value(d), false, false, 0, 0, pos);
      } else {
        const size_t slot =
            sample_skip_.TryPick(tracked_count_, sample_cap_, rng_);
        if (slot < sample_cap_) [[unlikely]] {
          ReplaceSampleItem(slot, Value(d), false, false, 0, 0, pos);
        }
      }
    }
    total_width_bytes_ += static_cast<uint64_t>(added_nn) * sizeof(int64_t);
    if (set_first) {
      first_ = Value(first_d);
      first_truncated_ = false;
      has_first_ = true;
    }
    if (saw_any) {
      prev_ = Value(prev_d);
      prev_truncated_ = false;
      has_prev_ = true;
    }
  }

  template <bool Lowest>
  void UpdateBoundaryString(std::string_view sv, bool truncated, bool ci) {
    auto& buf = Lowest ? lowest_ : highest_;
    auto cmp_sv = [&](std::string_view a, std::string_view b) -> int {
      if (ci) {
        return CompareVarCharForOrderBy(a, b, true);
      }
      const int c = a.compare(b);
      return static_cast<int>(c > 0) - static_cast<int>(c < 0);
    };
    if (buf.size() == kBoundaryValueCount) {
      const std::string_view back_sv = buf.back().value.value.varchar_value;
      const bool outside =
          Lowest ? (cmp_sv(back_sv, sv) < 0) : (cmp_sv(sv, back_sv) < 0);
      if (outside) {
        return;
      }
    }
    for (size_t i = 0; i < buf.size(); ++i) {
      const int cmp = cmp_sv(sv, buf[i].value.value.varchar_value);
      if (cmp == 0) {
        ++buf[i].count;
        buf[i].truncated = buf[i].truncated || truncated;
        return;
      }
      const bool before = Lowest ? (cmp < 0) : (cmp > 0);
      if (before) {
        buf.insert(buf.begin() + static_cast<std::ptrdiff_t>(i),
                   ValueFrequency{.value = MakeVarCharValue(sv),
                                  .count = 1,
                                  .truncated = truncated});
        if (buf.size() > kBoundaryValueCount) {
          buf.pop_back();
        }
        return;
      }
    }
    if (buf.size() < kBoundaryValueCount) {
      buf.push_back(ValueFrequency{
          .value = MakeVarCharValue(sv), .count = 1, .truncated = truncated});
    }
  }

  void RecordTrackedString(std::string_view raw, bool is_json, uint64_t pos) {
    if (raw.size() > kStoredStringPrefixLength) {
      any_truncated_ = true;
    }
    const bool ci = IsCaseInsensitiveVarChar() && !is_json;
    std::string folded;
    std::string_view tracked_sv = raw;
    bool truncated = false;
    bool has_full_hash = false;
    uint32_t flen = 0;
    uint64_t fhash = 0;
    if (raw.size() > kStoredMcvMaxBytes) {
      std::string_view src = raw;
      if (ci) {
        folded = FoldCaseForCollation(raw);
        src = folded;
      }
      if (src.size() <= kStoredMcvMaxBytes) {
        tracked_sv = src;
      } else {
        const size_t safe = type_ == ValueType::kVarChar
                                ? Utf8SafePrefixLength(src, kStoredMcvMaxBytes)
                                : kStoredMcvMaxBytes;
        has_full_hash = src.size() <= std::numeric_limits<uint32_t>::max();
        flen = has_full_hash ? static_cast<uint32_t>(src.size()) : 0;
        fhash = has_full_hash ? StatsHash64V9(src, kMcvHashSeed) : 0;
        tracked_sv = src.substr(0, safe);
        truncated = true;
      }
    }
    ++tracked_count_;
    std::string_view bnd_sv = tracked_sv;
    bool bnd_trunc = truncated;
    if (tracked_sv.size() > kStoredStringPrefixLength) {
      const size_t safe_b =
          type_ == ValueType::kVarChar
              ? Utf8SafePrefixLength(tracked_sv, kStoredStringPrefixLength)
              : kStoredStringPrefixLength;
      bnd_sv = tracked_sv.substr(0, safe_b);
      bnd_trunc = true;
    }
    const bool fast_bnd =
        !is_vector_ && !is_json && json_count_ == 0 &&
        !(type_ == ValueType::kVarChar && HasComplianceEnumRanks());
    if (fast_bnd) {
      UpdateBoundaryString<true>(bnd_sv, bnd_trunc, ci);
      UpdateBoundaryString<false>(bnd_sv, bnd_trunc, ci);
    } else {
      Value bnd_val = MakeVarCharValue(bnd_sv);
      if (is_json) {
        bnd_val.SetJson();
      }
      UpdateBoundary<true>(bnd_val, 1, bnd_trunc);
      UpdateBoundary<false>(bnd_val, 1, bnd_trunc);
    }
    if (lp_cm_width_ > 0 && tracked_count_ > sample_cap_) {
      EnsureLpSketch();
      uint64_t lp_h = 0;
      if (has_full_hash) {
        lp_h = LpStringKeyHash(fhash, flen, is_json);
      } else if (ci) {
        if (folded.empty() && !tracked_sv.empty()) {
          folded = FoldCaseForCollation(tracked_sv);
        }
        const std::string_view lp_src =
            tracked_sv.empty() ? tracked_sv : std::string_view(folded);
        lp_h = LpStringKeyHash(StatsHash64V9(lp_src, kMcvHashSeed),
                               lp_src.size(), false);
      } else {
        lp_h = LpStringKeyHash(StatsHash64V9(tracked_sv, kMcvHashSeed),
                               tracked_sv.size(), is_json);
      }
      lp_sketch_->Add(lp_h);
    }
    auto make_tracked = [&]() {
      Value v = MakeVarCharValue(tracked_sv);
      if (is_json) {
        v.SetJson();
      }
      return v;
    };
    if (sample_.size() < sample_cap_) [[unlikely]] {
      PushSampleItem(make_tracked(), truncated, has_full_hash, flen, fhash,
                     pos);
    } else {
      const size_t slot =
          sample_skip_.TryPick(tracked_count_, sample_cap_, rng_);
      if (slot < sample_cap_) [[unlikely]] {
        ReplaceSampleItem(slot, make_tracked(), truncated, has_full_hash, flen,
                          fhash, pos);
      }
    }
  }

  void RecordTracked(const Value& tracked, bool truncated, bool has_full_hash,
                     uint32_t full_len, uint64_t full_hash, uint64_t pos) {
    ++tracked_count_;
    if ((tracked.type == ValueType::kVarChar ||
         tracked.type == ValueType::kBytes) &&
        tracked.value.varchar_value.size() > kStoredStringPrefixLength) {
      CompactResult bnd =
          CompactValueWithInfo(tracked, kStoredStringPrefixLength);
      UpdateBoundary<true>(bnd.value, 1, true);
      UpdateBoundary<false>(bnd.value, 1, true);
    } else {
      UpdateBoundary<true>(tracked, 1, truncated);
      UpdateBoundary<false>(tracked, 1, truncated);
    }
    Sample(tracked, truncated, has_full_hash, full_len, full_hash, pos);
  }

  [[nodiscard]] uint64_t ComputeLpHash(const Value& v, bool has_full_hash,
                                       uint32_t full_len,
                                       uint64_t full_hash) const {
    if (type_ == ValueType::kVarChar || type_ == ValueType::kBytes) {
      const bool is_json = v.IsJson();
      if (has_full_hash) {
        return LpStringKeyHash(full_hash, full_len, is_json);
      }
      const std::string_view sv = v.value.varchar_value;
      if (IsCaseInsensitiveVarChar() && !is_json) {
        const std::string folded = FoldCaseForCollation(sv);
        return LpStringKeyHash(StatsHash64V9(folded, kMcvHashSeed),
                               folded.size(), false);
      }
      return LpStringKeyHash(StatsHash64V9(sv, kMcvHashSeed), sv.size(),
                             is_json);
    }
    return StatsHashValueV9(v, 0, kMcvHashSeed);
  }

  void FeedLpSketchFromSample(LpNormSketch* dst,
                              const std::vector<SampleItem>& items) const {
    for (const SampleItem& item : items) {
      dst->Add(ComputeLpHash(item.value, item.has_full_hash, item.full_len,
                             item.full_hash));
    }
  }

  void EnsureLpSketch() {
    if (lp_sketch_ == nullptr && lp_cm_width_ > 0) {
      lp_sketch_ = std::make_unique<LpNormSketch>(lp_cm_width_);
      FeedLpSketchFromSample(lp_sketch_.get(), sample_);
    }
  }

  void TrackOrderValue(const Value& bounded, bool truncated) {
    // CompareForOrderBy puts NaN before non-NaN to match ORDER BY elision.
    if (!has_first_) {
      first_ = bounded;
      first_truncated_ = truncated;
      has_first_ = true;
      rle_.InitFirst();
    }
    if (has_prev_) {
      ++total_pairs_;
      // JSON text ignores the column collation (CompareValue compares it
      // bytewise), so the truncated-prefix check must too.
      if (IsPrefixOrderAmbiguous(prev_, prev_truncated_, bounded, truncated,
                                 IsCaseInsensitiveVarChar() &&
                                     !prev_.IsJson() && !bounded.IsJson())) {
        order_ambiguous_ = true;
        rle_.valid = false;
      } else {
        const int cmp = CompareValue(prev_, bounded);
        if (cmp <= 0) {
          ++ordered_pairs_;
        }
        rle_.Step(cmp, prev_truncated_ || truncated);
      }
    }
    prev_ = bounded;
    prev_truncated_ = truncated;
    has_prev_ = true;
  }

  void TrackOrderVarChar(std::string_view bounded, bool truncated,
                         bool is_json) {
    if (!has_first_) {
      AssignVarCharValue(&first_, bounded);
      if (is_json) {
        first_.SetJson();
      }
      first_truncated_ = truncated;
      has_first_ = true;
      rle_.InitFirst();
    }
    if (has_prev_) {
      ++total_pairs_;
      // JSON values carry the JSON tag instead of the column collation, so
      // order tracking compares them bytewise like Add(const Value&).
      const bool ci = IsCaseInsensitiveVarChar() && !prev_.IsJson() && !is_json;
      if (prev_truncated_ || truncated) {
        const std::string_view ps = prev_.value.varchar_value;
        const size_t m = std::min(ps.size(), bounded.size());
        const bool shorter_trunc = (ps.size() == m && prev_truncated_) ||
                                   (bounded.size() == m && truncated);
        const bool prefix_eq =
            shorter_trunc &&
            (type_ == ValueType::kVarChar
                 ? CompareVarCharForOrderBy(ps.substr(0, m),
                                            bounded.substr(0, m), ci) == 0
                 : ps.substr(0, m) == bounded.substr(0, m));
        if (prefix_eq) {
          order_ambiguous_ = true;
          rle_.valid = false;
        } else {
          const int cmp = type_ == ValueType::kVarChar
                              ? CompareVarCharForOrderBy(ps, bounded, ci)
                              : CompareValue(prev_, MakeVarCharValue(bounded));
          if (cmp <= 0) {
            ++ordered_pairs_;
          }
          rle_.Step(cmp, true);
        }
      } else {
        const int cmp = prev_.type == ValueType::kVarChar
                            ? CompareVarCharForOrderBy(
                                  prev_.value.varchar_value, bounded, ci)
                            : CompareValue(prev_, MakeVarCharValue(bounded));
        if (cmp <= 0) {
          ++ordered_pairs_;
        }
        rle_.Step(cmp, false);
      }
    }
    AssignVarCharValue(&prev_, bounded);
    if (is_json) {
      prev_.SetJson();
    }
    prev_truncated_ = truncated;
    has_prev_ = true;
  }

  void AssignVarCharValue(Value* dst, std::string_view sv) const {
    if (type_ == ValueType::kBytes) {
      *dst = Value::Bytes(std::string(sv));
      return;
    }
    dst->CopyFromStringView(sv);
    if (collation_ != 0) {
      dst->SetCollation(collation_);
    }
  }

  [[nodiscard]] Value MakeVarCharValue(std::string_view sv) const {
    Value v;
    AssignVarCharValue(&v, sv);
    return v;
  }

  void DisableSketch() {
    sketch_disabled_ = true;
    sketch_.reset();
  }

  void EnsureSketch() {
    if (!sketch_ && !sketch_disabled_) {
      sketch_.emplace();
      FeedSketchFromSample(sample_);
    }
  }

  void UpdateSketchKey(uint64_t key) {
    if (!sketch_.has_value()) {
      return;
    }
    auto& sk = *sketch_;
    if (sk.MemoryBytes() >= kMaxSublimeSketchBytes) {
      DisableSketch();
      return;
    }
    sk.Update(key);
    if (sk.MemoryBytes() > kMaxSublimeSketchBytes) {
      DisableSketch();
    }
  }

  void FeedSketchFromSample(const std::vector<SampleItem>& items) {
    for (const SampleItem& item : items) {
      if (sketch_disabled_) {
        return;
      }
      UpdateSketchKey(U64(item.value.value.int_value));
    }
  }

  static size_t ValueHeapBytes(const Value& v) noexcept {
    if (v.type == ValueType::kVarChar || v.type == ValueType::kBytes) {
      return v.value.varchar_value.size() + 32;
    }
    if (v.type == ValueType::kArray || v.type == ValueType::kStruct ||
        v.type == ValueType::kInterval) {
      return v.owned_data.RetainedHeapBytes();
    }
    return 0;
  }

  void RecomputeSampleHeapBytes() noexcept {
    size_t total = 0;
    for (const SampleItem& item : sample_) {
      total += ValueHeapBytes(item.value);
    }
    sample_heap_bytes_ = total;
  }

  template <bool Lowest>
  void UpdateBoundary(const Value& value, size_t count, bool truncated) {
    auto& buf = Lowest ? lowest_ : highest_;
    if (buf.size() == kBoundaryValueCount &&
        (value.type == ValueType::kInt64 || value.type == ValueType::kDouble ||
         value.type == ValueType::kDate || value.type == ValueType::kNumeric ||
         value.type == ValueType::kTime ||
         value.type == ValueType::kTimestamp ||
         value.type == ValueType::kDatetime ||
         value.type == ValueType::kInterval)) {
      const bool outside = Lowest ? (CompareValue(buf.back().value, value) < 0)
                                  : (CompareValue(value, buf.back().value) < 0);
      if (outside) {
        return;
      }
    }
    for (size_t i = 0; i < buf.size(); ++i) {
      if (ValuesEqual(buf[i].value, value)) {
        buf[i].count += count;
        buf[i].truncated = buf[i].truncated || truncated;
        return;
      }
      const bool before = Lowest ? (CompareValue(value, buf[i].value) < 0)
                                 : (CompareValue(buf[i].value, value) < 0);
      if (before) {
        buf.insert(buf.begin() + static_cast<std::ptrdiff_t>(i),
                   ValueFrequency{
                       .value = value, .count = count, .truncated = truncated});
        if (buf.size() > kBoundaryValueCount) {
          buf.pop_back();
        }
        return;
      }
    }
    if (buf.size() < kBoundaryValueCount) {
      buf.push_back(ValueFrequency{
          .value = value, .count = count, .truncated = truncated});
    }
  }

  void PushSampleItem(Value value, bool truncated, bool has_full_hash,
                      uint32_t full_len, uint64_t full_hash, uint64_t pos) {
    if (sample_.size() == sample_.capacity()) {
      // Grow geometrically up to sample_cap_ instead of eagerly reserving
      // 16,384 entries per column per worker on the first row.
      const size_t next_cap =
          std::min(sample_cap_, std::max<size_t>(64, sample_.capacity() * 2));
      sample_.reserve(next_cap);
    }
    sample_heap_bytes_ += ValueHeapBytes(value);
    sample_.push_back(SampleItem{.value = std::move(value),
                                 .pos = pos,
                                 .full_hash = full_hash,
                                 .full_len = full_len,
                                 .truncated = truncated,
                                 .has_full_hash = has_full_hash});
  }

  void ReplaceSampleItem(size_t slot, Value value, bool truncated,
                         bool has_full_hash, uint32_t full_len,
                         uint64_t full_hash, uint64_t pos) {
    const size_t old_b = ValueHeapBytes(sample_[slot].value);
    const size_t new_b = ValueHeapBytes(value);
    sample_heap_bytes_ =
        (sample_heap_bytes_ >= old_b ? sample_heap_bytes_ - old_b : 0) + new_b;
    sample_[slot] = SampleItem{.value = std::move(value),
                               .pos = pos,
                               .full_hash = full_hash,
                               .full_len = full_len,
                               .truncated = truncated,
                               .has_full_hash = has_full_hash};
  }

  void Sample(const Value& value, bool truncated, bool has_full_hash,
              uint32_t full_len, uint64_t full_hash, uint64_t pos) {
    if (type_ == ValueType::kInt64 && !sketch_disabled_ &&
        non_null_count_ > sample_cap_) {
      EnsureSketch();
      if (!sketch_disabled_ && sketch_) {
        UpdateSketchKey(U64(value.value.int_value));
      }
    }
    if (lp_cm_width_ > 0 && tracked_count_ > sample_cap_) {
      EnsureLpSketch();
      lp_sketch_->Add(ComputeLpHash(value, has_full_hash, full_len, full_hash));
    }
    if (sample_.size() < sample_cap_) {
      PushSampleItem(value, truncated, has_full_hash, full_len, full_hash, pos);
      return;
    }
    const size_t slot = sample_skip_.TryPick(tracked_count_, sample_cap_, rng_);
    if (slot < sample_cap_) {
      ReplaceSampleItem(slot, value, truncated, has_full_hash, full_len,
                        full_hash, pos);
    }
  }

  size_t null_count_{0};
  size_t non_null_count_{0};
  size_t nan_count_{0};
  long double nan_pos_mean_{0.0L};
  long double nan_pos_m2_{0.0L};
  size_t unsigned_count_{0};
  size_t json_count_{0};
  size_t tracked_count_{0};
  size_t sample_cap_{kStatSampleSize};
  size_t lp_cm_width_{0};
  uint64_t seed_salt_{0};
  size_t sample_heap_bytes_{0};
  uint64_t total_width_bytes_{0};
  size_t ordered_pairs_{0};
  size_t total_pairs_{0};
  SortedRleState rle_;
  std::vector<SampleItem> sample_;
  std::vector<ValueFrequency> lowest_;
  std::vector<ValueFrequency> highest_;
  HllSketch hll_;
  Value first_;
  Value prev_;
  std::optional<SublimeSketch> sketch_;
  std::unique_ptr<LpNormSketch> lp_sketch_;
  std::unique_ptr<BigramCollector> bigram_;
  std::unique_ptr<CompositeCollector> composite_;
  std::mt19937_64 rng_{// NOLINT(cert-msc32-c,cert-msc51-cpp)
                       kStatsRngSeed ^ 0x9E3779B97F4A7C15ULL};
  ReservoirSkipState sample_skip_;
  ValueType type_;
  uint8_t collation_{0};
  bool is_vector_{false};
  bool is_unsigned_{false};
  bool is_bool_{false};
  bool is_unique_col_{false};
  bool has_search_index_{false};
  bool allow_bigram_{false};
  bool any_truncated_{false};
  bool any_omitted_{false};
  bool order_ambiguous_{false};
  bool first_truncated_{false};
  bool prev_truncated_{false};
  bool sketch_disabled_{false};
  bool has_first_{false};
  bool has_prev_{false};
};

size_t CommonPrefixLen(const Value& a, const Value& b, uint8_t collation = 0) {
  if ((a.type != ValueType::kVarChar && a.type != ValueType::kBytes) ||
      a.type != b.type) {
    return 0;
  }
  const std::string_view sa = a.value.varchar_value;
  const std::string_view sb = b.value.varchar_value;
  const bool ci = a.type == ValueType::kVarChar &&
                  CollationOf(collation) == Collation::kCaseInsensitive;
  const size_t lim = std::min(sa.size(), sb.size());
  size_t i = 0;
  for (; i < lim; ++i) {
    unsigned char ca = static_cast<unsigned char>(sa[i]);
    unsigned char cb = static_cast<unsigned char>(sb[i]);
    if (ci) {
      if (ca >= 'A' && ca <= 'Z')
        ca = static_cast<unsigned char>(ca - 'A' + 'a');
      if (cb >= 'A' && cb <= 'Z')
        cb = static_cast<unsigned char>(cb - 'A' + 'a');
    }
    if (ca != cb) {
      break;
    }
  }
  return i;
}

long double Position(const Value& value, uint8_t collation, size_t offset) {
  switch (value.type) {
    case ValueType::kInt64:
      return value.IsUnsigned()
                 ? static_cast<long double>(U64(value.value.int_value))
                 : static_cast<long double>(value.value.int_value);
    case ValueType::kDate:
    case ValueType::kTime:
      return static_cast<long double>(value.value.int_value);
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      const TimestampValue ts = value.value.timestamp_value;
      return (static_cast<long double>(ts.seconds) * 1e9L) +
             static_cast<long double>(ts.nanos);
    }
    case ValueType::kInterval: {
      const IntervalValue& iv = value.AsInterval();
      constexpr long double kDayNs = 86400.0L * 1e9L;
      constexpr long double kMonthNs = 30.0L * kDayNs;
      return (static_cast<long double>(iv.months) * kMonthNs) +
             (static_cast<long double>(iv.days) * kDayNs) +
             static_cast<long double>(iv.nanos);
    }
    case ValueType::kDouble: {
      const double d = value.value.double_value;
      if (std::isnan(d)) {
        return std::numeric_limits<long double>::quiet_NaN();
      }
      return static_cast<long double>(d == 0.0 ? 0.0 : d);
    }
    case ValueType::kNumeric:
      return static_cast<long double>(value.AsNumeric().ToDouble());
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      long double pos = 0;
      const std::string_view sv = value.value.varchar_value;
      for (size_t i = 0; i < 8; ++i) {
        pos *= 257;
        const size_t idx = offset + i;
        if (idx < sv.size()) {
          unsigned char ch = static_cast<unsigned char>(sv[idx]);
          if (value.type == ValueType::kVarChar &&
              CollationOf(collation) == Collation::kCaseInsensitive &&
              ch >= 'A' && ch <= 'Z') {
            ch = static_cast<unsigned char>(ch - 'A' + 'a');
          }
          pos += ch + 1;
        }
      }
      return pos;
    }
    default:
      return 0;
  }
}

// Adaptive-alphabet string/scalar interpolation (PostgreSQL
// convert_string_to_scalar style) shared by ClipToRange, EstimateLessThan, and
// EstimateJoinMatches so narrow ASCII ranges (e.g. 'aaa'..'zzz') are not
// distorted by a fixed base-257 radix.
double InterpolateSubrangeFraction(const Value& lo, const Value& hi,
                                   const Value& sub_lo, const Value& sub_hi,
                                   uint8_t collation, double fallback) {
  if ((lo.type == ValueType::kVarChar || lo.type == ValueType::kBytes) &&
      hi.type == lo.type && sub_lo.type == lo.type && sub_hi.type == lo.type) {
    const bool ci = lo.type == ValueType::kVarChar &&
                    CollationOf(collation) == Collation::kCaseInsensitive &&
                    !lo.IsJson() && !hi.IsJson();
    const size_t lcp = CommonPrefixLen(lo, hi, collation);
    auto byte_at = [&](std::string_view sv, size_t idx,
                       uint8_t* out) noexcept -> bool {
      if (idx >= sv.size()) {
        return false;
      }
      uint8_t b = static_cast<uint8_t>(sv[idx]);
      if (ci && b >= 'A' && b <= 'Z') {
        b = static_cast<uint8_t>(b - 'A' + 'a');
      }
      *out = b;
      return true;
    };
    const std::array<std::string_view, 4> svs = {
        lo.value.varchar_value, hi.value.varchar_value,
        sub_lo.value.varchar_value, sub_hi.value.varchar_value};
    uint8_t min_b = 255;
    uint8_t max_b = 0;
    bool any_b = false;
    for (std::string_view sv : svs) {
      for (size_t i = 0; i < 12; ++i) {
        uint8_t b = 0;
        if (byte_at(sv, lcp + i, &b)) {
          min_b = std::min(min_b, b);
          max_b = std::max(max_b, b);
          any_b = true;
        }
      }
    }
    if (!any_b) {
      return fallback;
    }
    const long double base = static_cast<long double>((max_b - min_b) + 2U);
    const size_t depth = (max_b - min_b) + 2U <= 64U ? 10U : 8U;
    auto encode = [&](std::string_view sv) noexcept -> long double {
      long double acc = 0.0L;
      for (size_t i = 0; i < depth; ++i) {
        acc *= base;
        uint8_t b = 0;
        if (byte_at(sv, lcp + i, &b)) {
          acc += static_cast<long double>((b - min_b) + 1U);
        }
      }
      return acc;
    };
    const long double p_lo = encode(svs[0]);
    const long double p_hi = encode(svs[1]);
    const long double span = p_hi - p_lo;
    if (!std::isfinite(span) || span <= 0.0L) {
      return fallback;
    }
    const long double s_lo = std::clamp(encode(svs[2]), p_lo, p_hi);
    const long double s_hi = std::clamp(encode(svs[3]), s_lo, p_hi);
    const double raw = Dbl((s_hi - s_lo) / span);
    return std::isfinite(raw) ? std::clamp(raw, 0.0, 1.0) : fallback;
  }
  const long double p_lo = Position(lo, collation, 0);
  const long double p_hi = Position(hi, collation, 0);
  const long double span = p_hi - p_lo;
  if (!std::isfinite(span) || span <= 0.0L) {
    return fallback;
  }
  const long double s_lo = Position(sub_lo, collation, 0);
  const long double s_hi = Position(sub_hi, collation, 0);
  if (!std::isfinite(s_lo) || !std::isfinite(s_hi)) {
    return fallback;
  }
  const double raw = Dbl((s_hi - s_lo) / span);
  return std::isfinite(raw) ? std::clamp(raw, 0.0, 1.0) : fallback;
}

double InterpolateFraction(const Value& lo, const Value& hi, const Value& q,
                           uint8_t collation, double fallback) {
  return InterpolateSubrangeFraction(lo, hi, lo, q, collation, fallback);
}

bool ParseAsciiUint(std::string_view sv, size_t* pos, size_t min_digits,
                    size_t max_digits, int64_t* out) noexcept {
  const size_t start = *pos;
  int64_t val = 0;
  while (*pos < sv.size() && (*pos - start) < max_digits) {
    const char ch = sv[*pos];
    if (ch < '0' || ch > '9') {
      break;
    }
    val = (val * 10) + (ch - '0');
    ++(*pos);
  }
  if (*pos - start < min_digits) {
    return false;
  }
  *out = val;
  return true;
}

bool TryParseIsoTimePrefix(std::string_view sv, int64_t* nanos_out,
                           size_t* consumed_out) noexcept {
  size_t pos = 0;
  int64_t hh = 0, mm = 0, ss = 0;
  if (!ParseAsciiUint(sv, &pos, 1, 2, &hh) || pos >= sv.size() ||
      sv[pos++] != ':' || !ParseAsciiUint(sv, &pos, 1, 2, &mm) ||
      pos >= sv.size() || sv[pos++] != ':' ||
      !ParseAsciiUint(sv, &pos, 1, 2, &ss) || hh > 23 || mm > 59 || ss > 59) {
    return false;
  }
  int64_t frac = 0;
  if (pos < sv.size() && sv[pos] == '.') {
    ++pos;
    size_t digits = 0;
    while (pos < sv.size() && sv[pos] >= '0' && sv[pos] <= '9') {
      if (digits == 9) {
        // Reject (rather than truncate) beyond nanosecond precision so CE
        // never coerces a literal the executor would reject.
        return false;
      }
      frac = (frac * 10) + (sv[pos] - '0');
      ++digits;
      ++pos;
    }
    if (digits == 0) {
      return false;
    }
    while (digits < 9) {
      frac *= 10;
      ++digits;
    }
  }
  const int64_t total =
      (((hh * 3600) + (mm * 60) + ss) * int64_t{kNanosPerSecond}) + frac;
  if (!IsValidTimeNanos(total)) {
    return false;
  }
  *nanos_out = total;
  *consumed_out = pos;
  return true;
}

std::optional<TimestampValue> TryParseIsoTimestamp(std::string_view sv,
                                                   bool allow_tz) {
  while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t')) {
    sv.remove_prefix(1);
  }
  while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t')) {
    sv.remove_suffix(1);
  }
  const size_t sep = sv.find_first_of(" Tt");
  const std::string_view date_part =
      sep == std::string_view::npos ? sv : sv.substr(0, sep);
  const auto days = TryParseDateDays(date_part);
  if (!days.HasValue()) {
    return std::nullopt;
  }
  int64_t sec = days.Value() * kSecondsPerDay;
  int64_t nanos = 0;
  if (sep != std::string_view::npos) {
    const std::string_view rest = sv.substr(sep + 1);
    int64_t time_ns = 0;
    size_t used = 0;
    if (!TryParseIsoTimePrefix(rest, &time_ns, &used)) {
      return std::nullopt;
    }
    sec += time_ns / kNanosPerSecond;
    nanos = time_ns % kNanosPerSecond;
    std::string_view tz = rest.substr(used);
    while (!tz.empty() && tz.front() == ' ') {
      tz.remove_prefix(1);
    }
    if (!tz.empty()) {
      if (!allow_tz) {
        return std::nullopt;
      }
      if (tz == "Z" || tz == "z" || tz == "UTC" || tz == "utc") {
        // UTC offset 0.
      } else if (tz.front() == '+' || tz.front() == '-') {
        const int64_t sign = tz.front() == '+' ? 1 : -1;
        size_t p = 1;
        int64_t tzh = 0, tzm = 0;
        if (!ParseAsciiUint(tz, &p, 1, 2, &tzh) || tzh > 23) {
          return std::nullopt;
        }
        if (p < tz.size()) {
          if (tz[p] == ':') {
            ++p;
          }
          if (!ParseAsciiUint(tz, &p, 2, 2, &tzm) || tzm > 59 ||
              p != tz.size()) {
            return std::nullopt;
          }
        }
        sec -= sign * ((tzh * 3600) + (tzm * 60));
      } else {
        return std::nullopt;
      }
    }
  }
  const auto ts = TryMakeTimestamp(sec, nanos);
  return ts.HasValue() ? std::optional<TimestampValue>(ts.Value())
                       : std::nullopt;
}

bool ApplySchemaNestedCollationsRec(
    const Column& col,  // NOLINT(misc-no-recursion)
    Value* v, size_t depth) {
  if (v == nullptr || v->IsNull() || depth > Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (!col.HasNestedType()) {
    if (col.Type() == ValueType::kVarChar && v->type == ValueType::kVarChar &&
        !v->IsJson() && CollationOf(*v) == Collation::kNone &&
        col.GetCollation() != 0) {
      v->SetCollation(col.GetCollation());
      return true;
    }
    return false;
  }
  const auto& kids = col.NestedColumns();
  if (col.Type() == ValueType::kArray && v->type == ValueType::kArray &&
      kids.size() == 1) {
    std::vector<Value> elems = v->ArrayElements();
    bool changed = false;
    for (Value& e : elems) {
      changed |= ApplySchemaNestedCollationsRec(kids[0], &e, depth + 1);
    }
    if (changed) {
      *v = Value::Array(std::move(elems), v->ArrayElementSqlType());
    }
    return changed;
  }
  if (col.Type() == ValueType::kStruct && v->type == ValueType::kStruct &&
      v->StructFields().size() == kids.size()) {
    std::vector<std::pair<std::string, Value>> out = v->StructFields();
    bool changed = false;
    for (size_t i = 0; i < kids.size(); ++i) {
      changed |=
          ApplySchemaNestedCollationsRec(kids[i], &out[i].second, depth + 1);
    }
    if (changed) {
      *v = Value::Struct(std::move(out));
    }
    return changed;
  }
  return false;
}

Value NormalizePredicateLiteralForColumn(const Schema& schema, int col_idx,
                                         const Value& raw) {
  if (col_idx < 0 || static_cast<size_t>(col_idx) >= schema.ColumnCount()) {
    return raw;
  }
  const Column& col = schema.GetColumn(static_cast<size_t>(col_idx));
  if (!col.HasNestedType() || raw.IsNull() ||
      (raw.type != ValueType::kStruct && raw.type != ValueType::kArray)) {
    return raw;
  }
  Value copy = raw;
  (void)ApplySchemaNestedCollationsRec(col, &copy, 0);
  return copy;
}

bool HasUntaggedNestedVarCharRec(const Value& v,  // NOLINT(misc-no-recursion)
                                 size_t depth) {
  if (v.IsNull() || depth > Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (v.type == ValueType::kVarChar) {
    return !v.IsJson() && CollationOf(v) == Collation::kNone;
  }
  if (v.type == ValueType::kArray) {
    for (const Value& e : v.ArrayElements()) {
      if (HasUntaggedNestedVarCharRec(e, depth + 1)) {
        return true;
      }
    }
  } else if (v.type == ValueType::kStruct) {
    for (const auto& [name, fv] : v.StructFields()) {
      (void)name;
      if (HasUntaggedNestedVarCharRec(fv, depth + 1)) {
        return true;
      }
    }
  }
  return false;
}

struct NestedCollationMask {
  bool seen{false};
  bool ambiguous{false};
  uint8_t tag{0};
  bool children_init{false};
  bool children_ambiguous{false};
  std::vector<NestedCollationMask> children;

  void ObserveTag(uint8_t t) noexcept {
    if (ambiguous) {
      return;
    }
    if (!seen) {
      seen = true;
      tag = t;
    } else if (tag != t) {
      ambiguous = true;
    }
  }
};

void ObserveNestedValue(const Value& v,  // NOLINT(misc-no-recursion)
                        NestedCollationMask* mask, size_t depth) {
  if (v.IsNull() || mask == nullptr || depth > Value::kMaxArrayNestingDepth) {
    return;
  }
  if (v.type == ValueType::kVarChar) {
    if (!v.IsJson()) {
      mask->ObserveTag(v.Collation());
    }
    return;
  }
  if (mask->children_ambiguous) {
    return;
  }
  if (v.type == ValueType::kArray) {
    const auto& elems = v.ArrayElements();
    if (elems.empty()) {
      return;
    }
    if (!mask->children_init) {
      mask->children.resize(1);
      mask->children_init = true;
    } else if (mask->children.size() != 1) {
      mask->children_ambiguous = true;
      return;
    }
    for (const Value& e : elems) {
      ObserveNestedValue(e, &mask->children[0], depth + 1);
    }
  } else if (v.type == ValueType::kStruct) {
    const auto& fields = v.StructFields();
    if (!mask->children_init) {
      mask->children.resize(fields.size());
      mask->children_init = true;
    } else if (mask->children.size() != fields.size()) {
      mask->children_ambiguous = true;
      return;
    }
    for (size_t i = 0; i < fields.size(); ++i) {
      ObserveNestedValue(fields[i].second, &mask->children[i], depth + 1);
    }
  }
}

bool ApplyNestedMaskRec(  // NOLINT(misc-no-recursion)
    const NestedCollationMask& mask, Value* v, size_t depth) {
  if (v == nullptr || v->IsNull() || depth > Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (v->type == ValueType::kVarChar) {
    if (!v->IsJson() && CollationOf(*v) == Collation::kNone && mask.seen &&
        !mask.ambiguous && mask.tag != 0) {
      v->SetCollation(mask.tag);
      return true;
    }
    return false;
  }
  if (!mask.children_init || mask.children_ambiguous) {
    return false;
  }
  if (v->type == ValueType::kArray && mask.children.size() == 1) {
    std::vector<Value> elems = v->ArrayElements();
    bool changed = false;
    for (Value& e : elems) {
      changed |= ApplyNestedMaskRec(mask.children[0], &e, depth + 1);
    }
    if (changed) {
      *v = Value::Array(std::move(elems), v->ArrayElementSqlType());
    }
    return changed;
  }
  if (v->type == ValueType::kStruct &&
      v->StructFields().size() == mask.children.size()) {
    std::vector<std::pair<std::string, Value>> out = v->StructFields();
    bool changed = false;
    for (size_t i = 0; i < out.size(); ++i) {
      changed |=
          ApplyNestedMaskRec(mask.children[i], &out[i].second, depth + 1);
    }
    if (changed) {
      *v = Value::Struct(std::move(out));
    }
    return changed;
  }
  return false;
}

NestedCollationMask BuildObservedNestedCollationMask(const ColumnStats& st) {
  NestedCollationMask mask;
  const ValueType type = st.Type();
  if (type != ValueType::kStruct && type != ValueType::kArray) {
    return mask;
  }
  if (st.MinMax().has_value()) {
    const ColumnMinMax& mm = *st.MinMax();
    if (!mm.min_truncated && mm.min_value.type == type) {
      ObserveNestedValue(mm.min_value, &mask, 0);
    }
    if (!mm.max_truncated && mm.max_value.type == type) {
      ObserveNestedValue(mm.max_value, &mask, 0);
    }
  }
  for (const ValueFrequency& f : st.MostCommonValues()) {
    if (!f.truncated && f.count > 0 && f.value.type == type) {
      ObserveNestedValue(f.value, &mask, 0);
    }
  }
  for (const ValueFrequency& f : st.LowestValues()) {
    if (!f.truncated && f.value.type == type) {
      ObserveNestedValue(f.value, &mask, 0);
    }
  }
  for (const ValueFrequency& f : st.HighestValues()) {
    if (!f.truncated && f.value.type == type) {
      ObserveNestedValue(f.value, &mask, 0);
    }
  }
  for (const HistogramBucket& b : st.Histogram()) {
    if (!b.lower_truncated && b.lower.type == type) {
      ObserveNestedValue(b.lower, &mask, 0);
    }
    if (!b.upper_truncated && b.upper.type == type) {
      ObserveNestedValue(b.upper, &mask, 0);
    }
  }
  return mask;
}

bool HasNestedCiLeafRec(const Value& v,  // NOLINT(misc-no-recursion)
                        size_t depth) {
  if (v.IsNull() || depth > Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (v.type == ValueType::kVarChar) {
    return !v.IsJson() && CollationOf(v) == Collation::kCaseInsensitive;
  }
  if (v.type == ValueType::kArray) {
    for (const Value& e : v.ArrayElements()) {
      if (HasNestedCiLeafRec(e, depth + 1)) {
        return true;
      }
    }
  } else if (v.type == ValueType::kStruct) {
    for (const auto& [name, fv] : v.StructFields()) {
      (void)name;
      if (HasNestedCiLeafRec(fv, depth + 1)) {
        return true;
      }
    }
  }
  return false;
}

bool HasNestedCrossCollationRec(  // NOLINT(misc-no-recursion)
    const NestedCollationMask& mask, const Value& v, size_t depth) {
  if (v.IsNull() || depth > Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (v.type == ValueType::kVarChar) {
    return !v.IsJson() && CollationOf(v) == Collation::kCaseInsensitive &&
           mask.seen &&
           (mask.ambiguous || CollationOf(mask.tag) == Collation::kNone);
  }
  if (!mask.children_init) {
    return false;
  }
  if (mask.children_ambiguous) {
    return HasNestedCiLeafRec(v, depth);
  }
  if (v.type == ValueType::kArray && mask.children.size() == 1) {
    for (const Value& e : v.ArrayElements()) {
      if (HasNestedCrossCollationRec(mask.children[0], e, depth + 1)) {
        return true;
      }
    }
  } else if (v.type == ValueType::kStruct &&
             v.StructFields().size() == mask.children.size()) {
    const auto& fields = v.StructFields();
    for (size_t i = 0; i < fields.size(); ++i) {
      if (HasNestedCrossCollationRec(mask.children[i], fields[i].second,
                                     depth + 1)) {
        return true;
      }
    }
  }
  return false;
}

bool HasNestedCrossCollation(const ColumnStats& st, const Value& v) {
  if (v.IsNull() ||
      (st.Type() != ValueType::kStruct && st.Type() != ValueType::kArray) ||
      v.type != st.Type() || !HasNestedCiLeafRec(v, 0)) {
    return false;
  }
  const NestedCollationMask mask = BuildObservedNestedCollationMask(st);
  return mask.children_init && HasNestedCrossCollationRec(mask, v, 0);
}

bool NestedCollationMasksMatchRec(  // NOLINT(misc-no-recursion)
    const NestedCollationMask& a, const NestedCollationMask& b, size_t depth) {
  if (depth > Value::kMaxArrayNestingDepth || a.ambiguous || b.ambiguous ||
      a.children_ambiguous || b.children_ambiguous || a.seen != b.seen) {
    return false;
  }
  if (a.seen && a.tag != b.tag) {
    return false;
  }
  if (a.children_init != b.children_init) {
    return false;
  }
  if (a.children_init) {
    if (a.children.size() != b.children.size()) {
      return false;
    }
    for (size_t i = 0; i < a.children.size(); ++i) {
      if (!NestedCollationMasksMatchRec(a.children[i], b.children[i],
                                        depth + 1)) {
        return false;
      }
    }
  }
  return true;
}

bool SameStatsCollation(const ColumnStats& l, const ColumnStats& r) {
  if (l.CollationId() != r.CollationId()) {
    return false;
  }
  if (l.Type() == ValueType::kStruct || l.Type() == ValueType::kArray) {
    if (r.Type() != l.Type()) {
      return false;
    }
    const NestedCollationMask lm = BuildObservedNestedCollationMask(l);
    const NestedCollationMask rm = BuildObservedNestedCollationMask(r);
    if (!lm.children_init || !rm.children_init) {
      return false;
    }
    return NestedCollationMasksMatchRec(lm, rm, 0);
  }
  return true;
}

bool MasksHaveBinaryConflictRec(  // NOLINT(misc-no-recursion)
    const NestedCollationMask& a, const NestedCollationMask& b, size_t depth) {
  if (depth > Value::kMaxArrayNestingDepth || a.ambiguous || b.ambiguous ||
      a.children_ambiguous || b.children_ambiguous) {
    return true;
  }
  if (a.seen && b.seen) {
    const Collation ca = CollationOf(a.tag);
    const Collation cb = CollationOf(b.tag);
    if ((ca == Collation::kBinary && cb == Collation::kCaseInsensitive) ||
        (ca == Collation::kCaseInsensitive && cb == Collation::kBinary)) {
      return true;
    }
  }
  if (a.children_init && b.children_init) {
    if (a.children.size() != b.children.size()) {
      return true;
    }
    for (size_t i = 0; i < a.children.size(); ++i) {
      if (MasksHaveBinaryConflictRec(a.children[i], b.children[i], depth + 1)) {
        return true;
      }
    }
  }
  return false;
}

bool HasNestedBinaryConflict(const ColumnStats& l, const ColumnStats& r) {
  const NestedCollationMask lm = BuildObservedNestedCollationMask(l);
  const NestedCollationMask rm = BuildObservedNestedCollationMask(r);
  if (!lm.children_init || !rm.children_init) {
    return true;
  }
  return MasksHaveBinaryConflictRec(lm, rm, 0);
}

bool SameExactValueRec(const Value& a,  // NOLINT(misc-no-recursion)
                       const Value& b, size_t depth) {
  if (a.type != b.type || depth > Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && b.IsNull();
  }
  if (a.type == ValueType::kVarChar) {
    return a.IsJson() == b.IsJson() && a.Collation() == b.Collation() &&
           a.value.varchar_value == b.value.varchar_value;
  }
  if (a.type == ValueType::kArray) {
    const auto& la = a.ArrayElements();
    const auto& rb = b.ArrayElements();
    if (la.size() != rb.size() ||
        a.ArrayElementSqlType() != b.ArrayElementSqlType()) {
      return false;
    }
    for (size_t i = 0; i < la.size(); ++i) {
      if (!SameExactValueRec(la[i], rb[i], depth + 1)) {
        return false;
      }
    }
    return true;
  }
  if (a.type == ValueType::kStruct) {
    const auto& lf = a.StructFields();
    const auto& rf = b.StructFields();
    if (lf.size() != rf.size()) {
      return false;
    }
    for (size_t i = 0; i < lf.size(); ++i) {
      if (!SameExactValueRec(lf[i].second, rf[i].second, depth + 1)) {
        return false;
      }
    }
    return true;
  }
  return a == b;
}

int CompareNestedPairwiseRec(const Value& lhs,  // NOLINT(misc-no-recursion)
                             const Value& rhs, size_t depth) {
  if (lhs.IsNull() || rhs.IsNull()) {
    return (lhs.IsNull() && rhs.IsNull()) ? 0 : (lhs.IsNull() ? -1 : 1);
  }
  if (lhs.type == ValueType::kVarChar && rhs.type == ValueType::kVarChar) {
    if (!lhs.IsJson() && !rhs.IsJson()) {
      const Collation lc = CollationOf(lhs);
      const Collation rc = CollationOf(rhs);
      if ((lc == Collation::kBinary && rc == Collation::kCaseInsensitive) ||
          (lc == Collation::kCaseInsensitive && rc == Collation::kBinary)) {
        return CompareUnderCollation(lhs, rhs, Collation::kNone);
      }
      return CompareUnderCollation(lhs, rhs, ResolveCollation(lc, rc));
    }
    return CompareUnderCollation(lhs, rhs, Collation::kNone);
  }
  if ((lhs.type == ValueType::kStruct || lhs.type == ValueType::kArray) &&
      lhs.type == rhs.type && depth <= Value::kMaxArrayNestingDepth) {
    const bool is_array = lhs.type == ValueType::kArray;
    if (is_array && lhs.ArrayElementSqlType() != rhs.ArrayElementSqlType()) {
      const int tc =
          CompareForOrderBy(Value::Array({}, lhs.ArrayElementSqlType()),
                            Value::Array({}, rhs.ArrayElementSqlType()));
      if (tc != 0) {
        return tc;
      }
    }
    const size_t na =
        is_array ? lhs.ArrayElements().size() : lhs.StructFields().size();
    const size_t nb =
        is_array ? rhs.ArrayElements().size() : rhs.StructFields().size();
    const size_t n = std::min(na, nb);
    for (size_t i = 0; i < n; ++i) {
      const Value& l =
          is_array ? lhs.ArrayElements()[i] : lhs.StructFields()[i].second;
      const Value& r =
          is_array ? rhs.ArrayElements()[i] : rhs.StructFields()[i].second;
      const int c = CompareNestedPairwiseRec(l, r, depth + 1);
      if (c != 0) {
        return c;
      }
    }
    return static_cast<int>(na > nb) - static_cast<int>(na < nb);
  }
  return CompareUnderCollation(lhs, rhs, Collation::kNone);
}

int CompareNestedPairwise(const Value& lhs, const Value& rhs) {
  return CompareNestedPairwiseRec(lhs, rhs, 0);
}

bool SameNestedCollationLayoutRec(  // NOLINT(misc-no-recursion)
    const Value& a, const Value& b, size_t depth) noexcept {
  if (depth > Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && b.IsNull();
  }
  if (a.type != b.type) {
    return false;
  }
  if (a.type == ValueType::kVarChar) {
    if (a.IsJson() != b.IsJson()) {
      return false;
    }
    return a.IsJson() || CollationOf(a) == CollationOf(b);
  }
  if (a.type == ValueType::kArray) {
    const auto& ae = a.ArrayElements();
    const auto& be = b.ArrayElements();
    if (ae.size() != be.size()) {
      return false;
    }
    for (size_t i = 0; i < ae.size(); ++i) {
      if (!SameNestedCollationLayoutRec(ae[i], be[i], depth + 1)) {
        return false;
      }
    }
    return true;
  }
  if (a.type == ValueType::kStruct) {
    const auto& af = a.StructFields();
    const auto& bf = b.StructFields();
    if (af.size() != bf.size()) {
      return false;
    }
    for (size_t i = 0; i < af.size(); ++i) {
      if (!SameNestedCollationLayoutRec(af[i].second, bf[i].second,
                                        depth + 1)) {
        return false;
      }
    }
    return true;
  }
  return true;
}

bool SameNestedCollationLayout(const Value& a, const Value& b) noexcept {
  return SameNestedCollationLayoutRec(a, b, 0);
}

std::vector<size_t> FirstDistinctNestedIndices(const ColumnStats& st,
                                               const std::vector<Value>& vals,
                                               Collation coll) {
  if ((st.Type() != ValueType::kStruct && st.Type() != ValueType::kArray) ||
      vals.size() <= 1) {
    return FirstDistinctValueIndices(vals, coll);
  }
  std::vector<size_t> plain_idx;
  std::vector<size_t> cross_idx;
  plain_idx.reserve(vals.size());
  for (size_t i = 0; i < vals.size(); ++i) {
    if (HasNestedCrossCollation(st, vals[i])) {
      cross_idx.push_back(i);
    } else {
      plain_idx.push_back(i);
    }
  }
  if (cross_idx.empty()) {
    return FirstDistinctValueIndices(vals, coll);
  }
  auto dedup_subset = [&](const std::vector<size_t>& indices, Collation c) {
    std::vector<Value> sub;
    sub.reserve(indices.size());
    for (const size_t i : indices) {
      sub.push_back(vals[i]);
    }
    const std::vector<size_t> local = FirstDistinctValueIndices(sub, c);
    std::vector<size_t> out;
    out.reserve(local.size());
    for (const size_t li : local) {
      out.push_back(indices[li]);
    }
    return out;
  };
  const std::vector<size_t> keep_cross =
      dedup_subset(cross_idx, Collation::kNone);
  const std::vector<size_t> keep_plain = dedup_subset(plain_idx, coll);
  std::vector<size_t> keep = keep_cross;
  for (const size_t pi : keep_plain) {
    const bool subsumed = std::ranges::any_of(keep_cross, [&](size_t ci) {
      return vals[pi].type == vals[ci].type &&
             CompareNestedPairwise(vals[pi], vals[ci]) == 0;
    });
    if (!subsumed) {
      keep.push_back(pi);
    }
  }
  std::ranges::sort(keep);
  return keep;
}

NestedCollationMask UnionNestedCollationMasksRec(  // NOLINT(misc-no-recursion)
    const NestedCollationMask& a, const NestedCollationMask& b, size_t depth) {
  NestedCollationMask out;
  if (depth > Value::kMaxArrayNestingDepth) {
    out.ambiguous = true;
    out.children_ambiguous = true;
    return out;
  }
  if (a.ambiguous || b.ambiguous) {
    out.ambiguous = true;
  } else if (a.seen && b.seen) {
    out.seen = true;
    const Collation ca = CollationOf(a.tag);
    const Collation cb = CollationOf(b.tag);
    if (ca == Collation::kCaseInsensitive ||
        cb == Collation::kCaseInsensitive) {
      out.tag = static_cast<uint8_t>(Collation::kCaseInsensitive);
    } else if (ca == Collation::kBinary || cb == Collation::kBinary) {
      out.tag = static_cast<uint8_t>(Collation::kBinary);
    } else {
      out.tag = a.tag;
    }
  } else if (a.seen) {
    out.seen = true;
    out.tag = a.tag;
  } else if (b.seen) {
    out.seen = true;
    out.tag = b.tag;
  }
  if (a.children_ambiguous || b.children_ambiguous) {
    out.children_ambiguous = true;
  } else if (a.children_init && b.children_init) {
    if (a.children.size() != b.children.size()) {
      out.children_ambiguous = true;
    } else {
      out.children_init = true;
      out.children.reserve(a.children.size());
      for (size_t i = 0; i < a.children.size(); ++i) {
        out.children.push_back(UnionNestedCollationMasksRec(
            a.children[i], b.children[i], depth + 1));
      }
    }
  } else if (a.children_init) {
    out.children_init = true;
    out.children = a.children;
  } else if (b.children_init) {
    out.children_init = true;
    out.children = b.children;
  }
  return out;
}

enum class NestedBucketRel : uint8_t {
  kAllLess = 0,
  kAllGreaterEq = 1,
  kAmbiguous = 2,
};

NestedBucketRel ClassifyVarCharRangeVsCiQuery(std::string_view lo,
                                              std::string_view hi,
                                              std::string_view q) noexcept {
  const size_t min_lh = std::min(lo.size(), hi.size());
  size_t p = 0;
  while (p < min_lh && lo[p] == hi[p]) {
    ++p;
  }
  const size_t cmp_n = std::min(p, q.size());
  for (size_t i = 0; i < cmp_n; ++i) {
    const auto lc = static_cast<unsigned char>(AsciiToLower(lo[i]));
    const auto qc = static_cast<unsigned char>(AsciiToLower(q[i]));
    if (lc != qc) {
      return lc < qc ? NestedBucketRel::kAllLess
                     : NestedBucketRel::kAllGreaterEq;
    }
  }
  if (q.size() <= p) {
    return NestedBucketRel::kAllGreaterEq;
  }
  if (p >= lo.size() || p >= hi.size()) {
    return NestedBucketRel::kAmbiguous;
  }
  const auto lb = static_cast<unsigned char>(lo[p]);
  const auto hb = static_cast<unsigned char>(hi[p]);
  if (lb > hb) {
    return NestedBucketRel::kAmbiguous;
  }
  const bool same_band =
      (lb <= 0x5AU && hb <= 0x5AU) || (lb >= 0x5BU && hb >= 0x5BU);
  if (!same_band) {
    return NestedBucketRel::kAmbiguous;
  }
  const auto fl =
      static_cast<unsigned char>(AsciiToLower(static_cast<char>(lb)));
  const auto fh =
      static_cast<unsigned char>(AsciiToLower(static_cast<char>(hb)));
  const auto fq = static_cast<unsigned char>(AsciiToLower(q[p]));
  if (fh < fq) {
    return NestedBucketRel::kAllLess;
  }
  if (fl > fq) {
    return NestedBucketRel::kAllGreaterEq;
  }
  return NestedBucketRel::kAmbiguous;
}

NestedBucketRel ClassifyNestedRangeVsQueryRec(  // NOLINT(misc-no-recursion)
    const Value& lo, const Value& hi, const Value& q, size_t depth) {
  if (lo.IsNull() || hi.IsNull() || q.IsNull()) {
    if (lo.IsNull() && hi.IsNull()) {
      return q.IsNull() ? NestedBucketRel::kAllGreaterEq
                        : NestedBucketRel::kAllLess;
    }
    return NestedBucketRel::kAmbiguous;
  }
  if (lo.type == ValueType::kVarChar && hi.type == ValueType::kVarChar &&
      q.type == ValueType::kVarChar) {
    if (!lo.IsJson() && !hi.IsJson() && !q.IsJson() &&
        CollationOf(lo) == Collation::kNone &&
        CollationOf(hi) == Collation::kNone &&
        CollationOf(q) == Collation::kCaseInsensitive) {
      return HasComplianceEnumRanks()
                 ? NestedBucketRel::kAmbiguous
                 : ClassifyVarCharRangeVsCiQuery(lo.value.varchar_value,
                                                 hi.value.varchar_value,
                                                 q.value.varchar_value);
    }
  }
  if ((lo.type == ValueType::kStruct || lo.type == ValueType::kArray) &&
      lo.type == hi.type && lo.type == q.type &&
      depth <= Value::kMaxArrayNestingDepth) {
    const bool is_array = lo.type == ValueType::kArray;
    if (is_array) {
      if (lo.ArrayElementSqlType() != hi.ArrayElementSqlType()) {
        return NestedBucketRel::kAmbiguous;
      }
      if (lo.ArrayElementSqlType() != q.ArrayElementSqlType()) {
        const int tc =
            CompareForOrderBy(Value::Array({}, lo.ArrayElementSqlType()),
                              Value::Array({}, q.ArrayElementSqlType()));
        if (tc != 0) {
          return tc < 0 ? NestedBucketRel::kAllLess
                        : NestedBucketRel::kAllGreaterEq;
        }
      }
    }
    const size_t nlo =
        is_array ? lo.ArrayElements().size() : lo.StructFields().size();
    const size_t nhi =
        is_array ? hi.ArrayElements().size() : hi.StructFields().size();
    const size_t nq =
        is_array ? q.ArrayElements().size() : q.StructFields().size();
    const size_t n_lh = std::min(nlo, nhi);
    for (size_t i = 0; i < n_lh; ++i) {
      const Value& lv =
          is_array ? lo.ArrayElements()[i] : lo.StructFields()[i].second;
      const Value& hv =
          is_array ? hi.ArrayElements()[i] : hi.StructFields()[i].second;
      if (SameExactValueRec(lv, hv, depth + 1)) {
        if (i >= nq) {
          return NestedBucketRel::kAllGreaterEq;
        }
        const Value& qv =
            is_array ? q.ArrayElements()[i] : q.StructFields()[i].second;
        const int c = CompareNestedPairwiseRec(lv, qv, depth + 1);
        if (c < 0) {
          return NestedBucketRel::kAllLess;
        }
        if (c > 0) {
          return NestedBucketRel::kAllGreaterEq;
        }
        continue;
      }
      if (i >= nq) {
        return NestedBucketRel::kAllGreaterEq;
      }
      const Value& qv =
          is_array ? q.ArrayElements()[i] : q.StructFields()[i].second;
      return ClassifyNestedRangeVsQueryRec(lv, hv, qv, depth + 1);
    }
    if (nlo == nhi && nlo < nq) {
      return NestedBucketRel::kAllLess;
    }
    if (nlo >= nq && nhi >= nq) {
      return NestedBucketRel::kAllGreaterEq;
    }
    return NestedBucketRel::kAmbiguous;
  }
  const int clo = CompareNestedPairwiseRec(lo, q, depth);
  const int chi = CompareNestedPairwiseRec(hi, q, depth);
  if (clo < 0 && chi < 0) {
    return NestedBucketRel::kAllLess;
  }
  if (clo >= 0 && chi >= 0) {
    return NestedBucketRel::kAllGreaterEq;
  }
  return NestedBucketRel::kAmbiguous;
}

Value NormalizeNestedLiteralForStats(const ColumnStats& st, const Value& raw) {
  if (raw.IsNull() ||
      (st.Type() != ValueType::kStruct && st.Type() != ValueType::kArray) ||
      raw.type != st.Type() || !HasUntaggedNestedVarCharRec(raw, 0)) {
    return raw;
  }
  const NestedCollationMask mask = BuildObservedNestedCollationMask(st);
  if (!mask.children_init || mask.children_ambiguous) {
    return raw;
  }
  Value copy = raw;
  (void)ApplyNestedMaskRec(mask, &copy, 0);
  return copy;
}

std::optional<Value> CoerceValue(const Value& value, ValueType type) {
  if (value.IsNull()) {
    return std::nullopt;
  }
  if (value.type == type) {
    return value;
  }
  if (type == ValueType::kDouble && value.type == ValueType::kInt64) {
    return Value(value.IsUnsigned() ? Dbl(U64(value.value.int_value))
                                    : Dbl(value.value.int_value));
  }
  if (type == ValueType::kInt64 && value.type == ValueType::kDouble) {
    const double i = std::trunc(value.value.double_value);
    if (i == value.value.double_value && i >= -9223372036854775808.0 &&
        i < 9223372036854775808.0) {
      return Value(static_cast<int64_t>(i));
    }
  }
  if (type == ValueType::kNumeric && value.type == ValueType::kInt64) {
    return Value::Numeric(
        value.IsUnsigned() ? Numeric128::FromUint64(U64(value.value.int_value))
                           : Numeric128::FromInt64(value.value.int_value));
  }
  if (type == ValueType::kDate && value.type == ValueType::kVarChar) {
    if (auto days = TryParseDateDays(value.value.varchar_value);
        days.HasValue()) {
      return Value::DateFromDays(days.Value());
    }
    return std::nullopt;
  }
  if (type == ValueType::kTime && value.type == ValueType::kVarChar) {
    std::string_view sv = value.value.varchar_value;
    while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t')) {
      sv.remove_prefix(1);
    }
    while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t')) {
      sv.remove_suffix(1);
    }
    int64_t ns = 0;
    size_t used = 0;
    if (TryParseIsoTimePrefix(sv, &ns, &used) && used == sv.size()) {
      return Value::TimeFromNanos(ns);
    }
    return std::nullopt;
  }
  if ((type == ValueType::kTimestamp || type == ValueType::kDatetime) &&
      value.type == ValueType::kVarChar) {
    if (auto ts = TryParseIsoTimestamp(value.value.varchar_value,
                                       type == ValueType::kTimestamp);
        ts.has_value()) {
      return type == ValueType::kTimestamp ? Value::Timestamp(*ts)
                                           : Value::Datetime(*ts);
    }
    return std::nullopt;
  }
  if (type == ValueType::kDatetime && value.type == ValueType::kDate) {
    const int64_t days = value.value.int_value;
    if (days >= kDateMinDays && days <= kDateMaxDays) {
      if (auto dt = Value::TryDatetime(days * kSecondsPerDay, 0);
          dt.HasValue()) {
        return dt.MoveValue();
      }
    }
    return std::nullopt;
  }
  if (type == ValueType::kInterval && value.type == ValueType::kVarChar) {
    if (auto iv = IntervalValue::TryParse(value.value.varchar_value);
        iv.HasValue()) {
      return Value::Interval(iv.Value());
    }
    return std::nullopt;
  }
  if (type == ValueType::kDouble && value.type == ValueType::kNumeric) {
    return Value(value.AsNumeric().ToDouble());
  }
  if (type == ValueType::kNumeric && value.type == ValueType::kDouble) {
    if (auto num = Numeric128::FromDouble(value.value.double_value);
        num.HasValue()) {
      return Value::Numeric(num.Value());
    }
  }
  return std::nullopt;
}

bool IsUnsignedIntColumn(const ColumnStats& stats) noexcept {
  if (stats.Type() != ValueType::kInt64) {
    return false;
  }
  if (stats.IsUnsigned()) {
    return true;
  }
  if (!stats.LowestValues().empty()) {
    return stats.LowestValues().front().value.IsUnsigned();
  }
  if (!stats.HighestValues().empty()) {
    return stats.HighestValues().front().value.IsUnsigned();
  }
  if (!stats.MostCommonValues().empty()) {
    return stats.MostCommonValues().front().value.IsUnsigned();
  }
  if (!stats.Histogram().empty()) {
    return stats.Histogram().front().lower.IsUnsigned();
  }
  return false;
}

bool IsUnsignedColumn(const Schema& schema, size_t col,
                      const ColumnStats& stats) noexcept {
  return (col < schema.ColumnCount() && schema.GetColumn(col).IsUnsigned()) ||
         IsUnsignedIntColumn(stats);
}

bool IsRelationalOp(BinaryOperation op) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      return true;
    default:
      return false;
  }
}

struct CoercedBound {
  enum class Kind : uint8_t { kValue, kAlwaysFalse, kAllNonNull, kUnknown };
  Kind kind{Kind::kAlwaysFalse};
  BinaryOperation op{BinaryOperation::kEquals};
  Value value{};
};

// Exact comparison-bound coercion (handles fractional DOUBLE vs INT64/UINT64,
// ±Inf, NaN matching BinaryExpression's IEEE semantics, and signed/unsigned
// INT64 boundaries without precision loss or UB).
CoercedBound CoerceBound(const Value& raw, ValueType type, bool is_unsigned,
                         BinaryOperation op) {
  if (raw.IsNull()) {
    return CoercedBound{.kind = CoercedBound::Kind::kAlwaysFalse};
  }
  if (IsDoubleNaN(raw)) {
    return CoercedBound{
        .kind = op == BinaryOperation::kNotEquals
                    ? CoercedBound::Kind::kAllNonNull
                    : CoercedBound::Kind::kAlwaysFalse,
    };
  }
  if ((op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) &&
      (raw.type == ValueType::kStruct || raw.type == ValueType::kArray) &&
      ValueContainsNaNRec(raw, 0)) {
    return CoercedBound{
        .kind = op == BinaryOperation::kNotEquals
                    ? CoercedBound::Kind::kAllNonNull
                    : CoercedBound::Kind::kAlwaysFalse,
    };
  }
  auto below_min = [&]() -> CoercedBound {
    const bool all = op == BinaryOperation::kNotEquals ||
                     op == BinaryOperation::kGreaterThan ||
                     op == BinaryOperation::kGreaterThanEquals;
    return CoercedBound{.kind = all ? CoercedBound::Kind::kAllNonNull
                                    : CoercedBound::Kind::kAlwaysFalse};
  };
  auto above_max = [&]() -> CoercedBound {
    const bool all = op == BinaryOperation::kNotEquals ||
                     op == BinaryOperation::kLessThan ||
                     op == BinaryOperation::kLessThanEquals;
    return CoercedBound{.kind = all ? CoercedBound::Kind::kAllNonNull
                                    : CoercedBound::Kind::kAlwaysFalse};
  };
  if (type == ValueType::kInt64 && raw.type == ValueType::kDouble) {
    const double d = raw.value.double_value;
    const double lo_d = is_unsigned ? 0.0 : -9223372036854775808.0;
    const double hi_excl_d =
        is_unsigned ? 18446744073709551616.0 : 9223372036854775808.0;
    if (d < lo_d) {
      return below_min();
    }
    if (d >= hi_excl_d) {
      return above_max();
    }
    auto make_int = [&](double iv) -> Value {
      if (is_unsigned) {
        return Value(static_cast<int64_t>(static_cast<uint64_t>(iv)))
            .WithUnsigned();
      }
      return Value(static_cast<int64_t>(iv));
    };
    const double fl = std::floor(d);
    const double cl = std::ceil(d);
    if (fl == d) {
      return CoercedBound{
          .kind = CoercedBound::Kind::kValue, .op = op, .value = make_int(d)};
    }
    switch (op) {
      case BinaryOperation::kEquals:
        return CoercedBound{.kind = CoercedBound::Kind::kAlwaysFalse};
      case BinaryOperation::kNotEquals:
        return CoercedBound{.kind = CoercedBound::Kind::kAllNonNull};
      case BinaryOperation::kLessThan:
      case BinaryOperation::kLessThanEquals:
        return CoercedBound{.kind = CoercedBound::Kind::kValue,
                            .op = BinaryOperation::kLessThanEquals,
                            .value = make_int(fl)};
      case BinaryOperation::kGreaterThan:
      case BinaryOperation::kGreaterThanEquals:
        if (cl >= hi_excl_d) {
          return CoercedBound{.kind = CoercedBound::Kind::kAlwaysFalse};
        }
        return CoercedBound{.kind = CoercedBound::Kind::kValue,
                            .op = BinaryOperation::kGreaterThanEquals,
                            .value = make_int(cl)};
      default:
        return CoercedBound{.kind = CoercedBound::Kind::kAlwaysFalse};
    }
  }
  if (type == ValueType::kInt64 && raw.type == ValueType::kInt64 &&
      is_unsigned != raw.IsUnsigned()) {
    if (is_unsigned) {
      if (raw.value.int_value < 0) {
        return below_min();
      }
      return CoercedBound{.kind = CoercedBound::Kind::kValue,
                          .op = op,
                          .value = Value(raw.value.int_value).WithUnsigned()};
    }
    if (U64(raw.value.int_value) > U64(std::numeric_limits<int64_t>::max())) {
      return above_max();
    }
    return CoercedBound{.kind = CoercedBound::Kind::kValue,
                        .op = op,
                        .value = Value(raw.value.int_value)};
  }
  if (type == ValueType::kNumeric && raw.type == ValueType::kDouble) {
    // Numeric128 holds strictly less than 10^38 in magnitude at every scale.
    // In IEEE-754 binary64, 1e38 rounds just below 10^38 (so ±1e38 itself fits
    // at scale 0), while every double strictly beyond ±1e38 exceeds 10^38.
    const double d = raw.value.double_value;
    if (d < -1e38) {
      return below_min();
    }
    if (d > 1e38) {
      return above_max();
    }
  }
  if (auto coerced = CoerceValue(raw, type); coerced.has_value()) {
    return CoercedBound{.kind = CoercedBound::Kind::kValue,
                        .op = op,
                        .value = std::move(*coerced)};
  }
  return CoercedBound{.kind = CoercedBound::Kind::kUnknown};
}

struct LikePrefixRange {
  Value lower;
  std::optional<Value> upper;
  size_t extra_literal_segments{0};
  bool has_underscore{false};
};

struct ParsedLikePrefix {
  std::string literal;
  bool has_wildcard{false};
  size_t wild_pos{0};
};

ParsedLikePrefix ParseLikePrefix(std::string_view pat) {
  ParsedLikePrefix out;
  out.literal.reserve(pat.size());
  for (size_t i = 0; i < pat.size(); ++i) {
    const char c = pat[i];
    if (c == '\\' && i + 1 < pat.size()) {
      out.literal.push_back(pat[++i]);
      continue;
    }
    if (c == '%' || c == '_') {
      out.has_wildcard = true;
      out.wild_pos = i;
      return out;
    }
    out.literal.push_back(c);
  }
  return out;
}

void CountLikeTailWildcards(std::string_view pat, size_t wild_pos,
                            size_t* extra_segs_out, bool* has_underscore_out) {
  size_t extra_segs = 0;
  bool in_seg = false;
  bool has_underscore = (pat[wild_pos] == '_');
  for (size_t i = wild_pos + 1; i < pat.size(); ++i) {
    const char c = pat[i];
    if (c == '\\' && i + 1 < pat.size()) {
      if (!in_seg) {
        ++extra_segs;
        in_seg = true;
      }
      ++i;
      continue;
    }
    if (c == '%' || c == '_') {
      if (c == '_') {
        has_underscore = true;
      }
      in_seg = false;
    } else if (!in_seg) {
      ++extra_segs;
      in_seg = true;
    }
  }
  *extra_segs_out = extra_segs;
  *has_underscore_out = has_underscore;
}

std::optional<LikePrefixRange> ExtractLikePrefixRange(std::string_view pat) {
  ParsedLikePrefix parsed = ParseLikePrefix(pat);
  if (!parsed.has_wildcard || parsed.literal.empty()) {
    return std::nullopt;
  }
  std::string lo = std::move(parsed.literal);
  std::string hi = lo;
  while (!hi.empty() && static_cast<unsigned char>(hi.back()) == 0xFF) {
    hi.pop_back();
  }
  std::optional<Value> upper;
  if (!hi.empty()) {
    hi.back() = static_cast<char>(static_cast<unsigned char>(hi.back()) + 1U);
    upper = Value(std::move(hi));
  }
  size_t extra_segs = 0;
  bool has_underscore = false;
  CountLikeTailWildcards(pat, parsed.wild_pos, &extra_segs, &has_underscore);
  return LikePrefixRange{.lower = Value(std::move(lo)),
                         .upper = std::move(upper),
                         .extra_literal_segments = extra_segs,
                         .has_underscore = has_underscore};
}

// Prefix range under FoldCaseForCollation (`und:ci`, ASCII A-Z folded to a-z).
// Because bytes 0x41..0x5A do not appear in folded sort order, incrementing
// 0x40 ('@') jumps directly to 0x5B ('[') so ['@', '[') never falsely covers
// '['..'`'.
std::optional<LikePrefixRange> ExtractFoldedLikePrefixRange(
    std::string_view pat) {
  ParsedLikePrefix parsed = ParseLikePrefix(pat);
  if (!parsed.has_wildcard || parsed.literal.empty()) {
    return std::nullopt;
  }
  std::string lo = FoldCaseForCollation(parsed.literal);
  std::string hi = lo;
  while (!hi.empty() && static_cast<unsigned char>(hi.back()) == 0xFF) {
    hi.pop_back();
  }
  constexpr auto kCi = static_cast<uint8_t>(Collation::kCaseInsensitive);
  std::optional<Value> upper;
  if (!hi.empty()) {
    auto b = static_cast<unsigned char>(hi.back());
    b = (b == 0x40U) ? 0x5BU : static_cast<unsigned char>(b + 1U);
    hi.back() = static_cast<char>(b);
    upper = Value(std::move(hi)).WithCollation(kCi);
  }
  size_t extra_segs = 0;
  bool has_underscore = false;
  CountLikeTailWildcards(pat, parsed.wild_pos, &extra_segs, &has_underscore);
  return LikePrefixRange{.lower = Value(std::move(lo)).WithCollation(kCi),
                         .upper = std::move(upper),
                         .extra_literal_segments = extra_segs,
                         .has_underscore = has_underscore};
}

struct BinaryCaseVariantPrefixRanges {
  std::vector<std::pair<Value, std::optional<Value>>> ranges;
  size_t extra_literal_segments{0};
  bool has_underscore{false};
};

// Enumerates up to 16 disjoint binary prefix ranges when a binary column is
// probed with a short `und:ci` LIKE prefix (<= 4 ASCII letters).
BinaryCaseVariantPrefixRanges ExtractBinaryCaseVariantPrefixRanges(
    std::string_view pat) {
  BinaryCaseVariantPrefixRanges out;
  ParsedLikePrefix parsed = ParseLikePrefix(pat);
  if (!parsed.has_wildcard || parsed.literal.empty()) {
    return out;
  }
  std::vector<size_t> alpha_pos;
  for (size_t i = 0; i < parsed.literal.size(); ++i) {
    const unsigned char c = static_cast<unsigned char>(parsed.literal[i]);
    if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) {
      alpha_pos.push_back(i);
      if (alpha_pos.size() > 4) {
        return out;
      }
    }
  }
  CountLikeTailWildcards(pat, parsed.wild_pos, &out.extra_literal_segments,
                         &out.has_underscore);
  const size_t nvar = size_t{1} << alpha_pos.size();
  out.ranges.reserve(nvar);
  for (size_t mask = 0; mask < nvar; ++mask) {
    std::string lo = parsed.literal;
    for (size_t b = 0; b < alpha_pos.size(); ++b) {
      char& ch = lo[alpha_pos[b]];
      const char lower =
          (ch >= 'A' && ch <= 'Z') ? static_cast<char>(ch - 'A' + 'a') : ch;
      ch = ((mask & (size_t{1} << b)) != 0)
               ? static_cast<char>(lower - 'a' + 'A')
               : lower;
    }
    std::string hi = lo;
    while (!hi.empty() && static_cast<unsigned char>(hi.back()) == 0xFF) {
      hi.pop_back();
    }
    std::optional<Value> upper;
    if (!hi.empty()) {
      hi.back() = static_cast<char>(static_cast<unsigned char>(hi.back()) + 1U);
      upper = Value(std::move(hi));
    }
    out.ranges.emplace_back(Value(std::move(lo)), std::move(upper));
  }
  return out;
}

bool SharesTruncatedPrefix(const Value& full, const Value& prefix,
                           Collation coll) noexcept {
  if ((full.type != ValueType::kVarChar && full.type != ValueType::kBytes) ||
      full.type != prefix.type) {
    return false;
  }
  const std::string_view sf = full.value.varchar_value;
  const std::string_view sp = prefix.value.varchar_value;
  if (sf.size() < sp.size()) {
    return false;
  }
  if (full.type == ValueType::kVarChar) {
    return CompareVarCharForOrderBy(sf.substr(0, sp.size()), sp,
                                    coll == Collation::kCaseInsensitive) == 0;
  }
  return sf.substr(0, sp.size()) == sp;
}

double EstimateNaNCount(const ColumnStats& stats) noexcept {
  if (stats.Type() != ValueType::kDouble || stats.NonNullCount() == 0) {
    return 0.0;
  }
  const double nn = Dbl(stats.NonNullCount());
  if (stats.NanCount() > 0) {
    return std::min(nn, Dbl(stats.NanCount()));
  }
  // Fallback for in-memory derived/test ColumnStats constructed via
  // FromRawParts without SetNanCount().
  const double ds = stats.DistScale();
  for (const ValueFrequency& f : stats.MostCommonValues()) {
    if (IsDoubleNaN(f.value)) {
      return std::min(nn, Dbl(f.count) * ds);
    }
  }
  if (!stats.LowestValues().empty() && stats.LowestValues().front().count > 0 &&
      IsDoubleNaN(stats.LowestValues().front().value)) {
    return std::min(nn, Dbl(stats.LowestValues().front().count) * ds);
  }
  if (!stats.Histogram().empty() &&
      IsDoubleNaN(stats.Histogram().front().lower) &&
      IsDoubleNaN(stats.Histogram().front().upper)) {
    return std::min(nn, Dbl(stats.Histogram().front().count) * ds);
  }
  return 0.0;
}

bool IsNumericValueType(ValueType t) noexcept {
  return t == ValueType::kInt64 || t == ValueType::kDouble ||
         t == ValueType::kNumeric;
}

inline int CmpStatsVal(const Value& a, const Value& b, Collation coll) {
  if (a.type == ValueType::kInt64 && b.type == ValueType::kInt64 &&
      a.IsUnsigned() == b.IsUnsigned()) {
    if (a.IsUnsigned()) {
      const uint64_t ua = static_cast<uint64_t>(a.value.int_value);
      const uint64_t ub = static_cast<uint64_t>(b.value.int_value);
      return static_cast<int>(ua > ub) - static_cast<int>(ua < ub);
    }
    const int64_t sa = a.value.int_value;
    const int64_t sb = b.value.int_value;
    return static_cast<int>(sa > sb) - static_cast<int>(sa < sb);
  }
  if ((a.type == ValueType::kDate || a.type == ValueType::kTime) &&
      a.type == b.type) {
    const int64_t sa = a.value.int_value;
    const int64_t sb = b.value.int_value;
    return static_cast<int>(sa > sb) - static_cast<int>(sa < sb);
  }
  return CompareUnderCollation(a, b, coll);
}

bool IsBucketLeftOpen(const std::vector<HistogramBucket>& hist, size_t idx,
                      Collation coll) {
  if (!hist[idx].lower_inclusive) {
    return true;
  }
  if (idx == 0 || IsDoubleNaN(hist[idx - 1].upper) ||
      hist[idx - 1].upper_truncated || hist[idx].lower_truncated) {
    return false;
  }
  return CmpStatsVal(hist[idx].lower, hist[idx - 1].upper, coll) == 0 &&
         CmpStatsVal(hist[idx].lower, hist[idx].upper, coll) < 0;
}

BinaryOperation ReverseComparison(BinaryOperation op) {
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
}

std::optional<BinaryOperation> InvertRangeComparison(
    BinaryOperation op) noexcept {
  switch (op) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThanEquals;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThan;
    default:
      return std::nullopt;
  }
}

bool DecodeRangeOp(BinaryOperation op, bool* is_upper, bool* inclusive) {
  switch (op) {
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
      *is_upper = true;
      *inclusive = (op == BinaryOperation::kLessThanEquals);
      return true;
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      *is_upper = false;
      *inclusive = (op == BinaryOperation::kGreaterThanEquals);
      return true;
    default:
      return false;
  }
}

int ResolveColumn(const Schema& schema, const ColumnName& column) {
  if (const int exact = schema.Offset(column); exact >= 0) {
    return exact;
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ColumnName& c = schema.GetColumn(i).Name();
    if (c.name == column.name &&
        (column.schema.empty() || c.schema == column.schema)) {
      return static_cast<int>(i);
    }
  }
  return -1;
}

int ResolveColumnForExprStats(const Schema& schema, const ColumnName& column) {
  if (const int off = ResolveColumn(schema, column); off >= 0) {
    return off;
  }
  // On a single-relation base schema (non-empty table name), tolerate query
  // table aliases such as `FROM t AS alias WHERE LOWER(alias.s) = 'a'`.
  if (!column.schema.empty() && !schema.Name().empty()) {
    return schema.Offset(ColumnName("", column.name));
  }
  return -1;
}

std::string CanonicalizeConstForExprKey(const Value& v) {
  if (v.IsNull()) {
    return "N";
  }
  switch (v.type) {
    case ValueType::kInt64:
      return v.IsUnsigned()
                 ? ("U:" +
                    std::to_string(static_cast<uint64_t>(v.value.int_value)))
                 : ("I:" + std::to_string(v.value.int_value));
    case ValueType::kDouble: {
      double d = v.value.double_value;
      if (std::isnan(d)) {
        return "D:NaN";
      }
      if (d == 0.0) {
        d = 0.0;
      }
      uint64_t bits = 0;
      std::memcpy(&bits, &d, sizeof(bits));
      return "D:" + std::to_string(bits);
    }
    case ValueType::kVarChar:
      return "S:" + std::to_string(v.value.varchar_value.size()) + ":" +
             std::string(v.value.varchar_value);
    case ValueType::kBytes:
      return "Y:" + std::to_string(v.value.varchar_value.size()) + ":" +
             std::string(v.value.varchar_value);
    case ValueType::kDate:
      return "DT:" + std::to_string(v.value.int_value);
    case ValueType::kTime:
      return "TM:" + std::to_string(v.value.int_value);
    case ValueType::kTimestamp:
      return "TS:" + std::to_string(v.value.timestamp_value.seconds) + ":" +
             std::to_string(v.value.timestamp_value.nanos);
    case ValueType::kDatetime:
      return "DN:" + std::to_string(v.value.timestamp_value.seconds) + ":" +
             std::to_string(v.value.timestamp_value.nanos);
    default:
      return "V:" + std::to_string(static_cast<int>(v.type)) + ":" +
             v.AsString();
  }
}

std::optional<std::string> NormalizeOpaqueExprToString(const Expression& expr,
                                                       const Schema& schema) {
  const auto touched = expr->TouchedColumns();
  std::vector<std::tuple<std::string, std::string, int>> resolved;
  resolved.reserve(touched.size());
  for (const ColumnName& cn : touched) {
    const int off = ResolveColumnForExprStats(schema, cn);
    if (off < 0) {
      return std::nullopt;
    }
    resolved.emplace_back(AsciiToLower(cn.schema), AsciiToLower(cn.name), off);
  }
  const std::string raw = expr->ToString();
  std::string out = "F:";
  out.reserve(raw.size() + 8);
  const auto is_ident_start = [](unsigned char ch) noexcept {
    return std::isalpha(ch) != 0 || ch == '_';
  };
  const auto is_ident_char = [](unsigned char ch) noexcept {
    return std::isalnum(ch) != 0 || ch == '_';
  };
  bool pending_space = false;
  size_t i = 0;
  while (i < raw.size()) {
    const unsigned char ch = static_cast<unsigned char>(raw[i]);
    if (ch == '\'') {
      if (pending_space && !out.empty() && out.back() != '(' &&
          out.back() != ',' && out.back() != ':') {
        out.push_back(' ');
      }
      pending_space = false;
      out.push_back('\'');
      ++i;
      while (i < raw.size()) {
        out.push_back(raw[i]);
        if (raw[i] == '\\' && i + 1 < raw.size()) {
          out.push_back(raw[++i]);
        } else if (raw[i] == '\'') {
          if (i + 1 < raw.size() && raw[i + 1] == '\'') {
            out.push_back(raw[++i]);
          } else {
            ++i;
            break;
          }
        }
        ++i;
      }
      continue;
    }
    if (std::isspace(ch) != 0) {
      pending_space = true;
      ++i;
      continue;
    }
    if (ch == '(' || ch == ')' || ch == ',') {
      pending_space = false;
      out.push_back(static_cast<char>(ch));
      ++i;
      continue;
    }
    if (is_ident_start(ch)) {
      if (pending_space && !out.empty() && out.back() != '(' &&
          out.back() != ',' && out.back() != ':') {
        out.push_back(' ');
      }
      pending_space = false;
      const size_t start = i;
      while (i < raw.size() &&
             is_ident_char(static_cast<unsigned char>(raw[i]))) {
        ++i;
      }
      std::string id1 =
          AsciiToLower(std::string_view(raw).substr(start, i - start));
      // Check for qualified `qual.col`.
      if (i + 1 < raw.size() && raw[i] == '.' &&
          is_ident_start(static_cast<unsigned char>(raw[i + 1]))) {
        const size_t dot_pos = i;
        ++i;
        const size_t s2 = i;
        while (i < raw.size() &&
               is_ident_char(static_cast<unsigned char>(raw[i]))) {
          ++i;
        }
        std::string id2 =
            AsciiToLower(std::string_view(raw).substr(s2, i - s2));
        size_t peek = i;
        while (peek < raw.size() &&
               std::isspace(static_cast<unsigned char>(raw[peek])) != 0) {
          ++peek;
        }
        const bool is_call = peek < raw.size() && raw[peek] == '(';
        int matched_slot = -1;
        if (!is_call) {
          for (const auto& [qs, qn, slot] : resolved) {
            if (qs == id1 && qn == id2) {
              matched_slot = slot;
              break;
            }
          }
        }
        if (matched_slot >= 0) {
          out += "#" + std::to_string(matched_slot);
        } else {
          i = dot_pos;
          out += id1;
        }
        continue;
      }
      size_t peek = i;
      while (peek < raw.size() &&
             std::isspace(static_cast<unsigned char>(raw[peek])) != 0) {
        ++peek;
      }
      const bool is_call = peek < raw.size() && raw[peek] == '(';
      int matched_slot = -1;
      if (!is_call) {
        for (const auto& [qs, qn, slot] : resolved) {
          if (qs.empty() && qn == id1) {
            matched_slot = slot;
            break;
          }
        }
      }
      if (matched_slot >= 0) {
        out += "#" + std::to_string(matched_slot);
      } else {
        out += id1;
      }
      continue;
    }
    if (pending_space && !out.empty() && out.back() != '(' &&
        out.back() != ',' && out.back() != ':') {
      out.push_back(' ');
    }
    pending_space = false;
    out.push_back(AsciiToLower(static_cast<char>(ch)));
    ++i;
  }
  return out;
}

std::optional<std::string> CanonicalizeExprRecursive(const Schema& schema,
                                                     const Expression& expr,
                                                     int depth) {
  if (!expr || depth > 16) {
    return std::nullopt;
  }
  switch (expr->Type()) {
    case TypeTag::kColumnValue: {
      const int off = ResolveColumnForExprStats(
          schema, expr->AsColumnValue().GetColumnName());
      if (off < 0) {
        return std::nullopt;
      }
      return "#" + std::to_string(off);
    }
    case TypeTag::kConstantValue:
      return CanonicalizeConstForExprKey(expr->AsConstantValue().GetValue());
    case TypeTag::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      auto ch = CanonicalizeExprRecursive(schema, u.Child(), depth + 1);
      if (!ch.has_value()) {
        return std::nullopt;
      }
      return "U(" + std::to_string(static_cast<int>(u.Op())) + "," + *ch + ")";
    }
    case TypeTag::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      auto l = CanonicalizeExprRecursive(schema, b.Left(), depth + 1);
      auto r = CanonicalizeExprRecursive(schema, b.Right(), depth + 1);
      if (!l.has_value() || !r.has_value()) {
        return std::nullopt;
      }
      const BinaryOperation op = b.Op();
      const bool comm =
          op == BinaryOperation::kAdd || op == BinaryOperation::kMultiply ||
          op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals ||
          op == BinaryOperation::kAnd || op == BinaryOperation::kOr ||
          op == BinaryOperation::kXor ||
          op == BinaryOperation::kIsDistinctFrom ||
          op == BinaryOperation::kIsNotDistinctFrom;
      if (comm && *r < *l) {
        std::swap(*l, *r);
      }
      return "B(" + std::to_string(static_cast<int>(op)) + "," + *l + "," + *r +
             ")";
    }
    case TypeTag::kInExp: {
      const auto& in = expr->AsInExpression();
      auto ch = CanonicalizeExprRecursive(schema, in.child_, depth + 1);
      if (!ch.has_value()) {
        return std::nullopt;
      }
      std::vector<std::string> items;
      items.reserve(in.list_.size());
      for (const Expression& it : in.list_) {
        auto k = CanonicalizeExprRecursive(schema, it, depth + 1);
        if (!k.has_value()) {
          return std::nullopt;
        }
        items.push_back(std::move(*k));
      }
      std::ranges::sort(items);
      std::string out = "IN(" + *ch;
      for (const std::string& it : items) {
        out.push_back(',');
        out += it;
      }
      out.push_back(')');
      return out;
    }
    default:
      return NormalizeOpaqueExprToString(expr, schema);
  }
}

int ResolveStatsColumn(const TableStatistics& table, const Schema& schema,
                       const ColumnName& column) {
  const int off = ResolveColumn(schema, column);
  return (off < 0 || static_cast<size_t>(off) >= table.Columns()) ? -1 : off;
}

double ClampProbability(double p) {
  return std::isfinite(p) ? std::clamp(p, 0.0, 1.0) : 0.0;
}

constexpr double kUnmeasuredDefaultRows = 1000.0;

std::optional<bool> ValueSatisfies(const Value& value, BinaryOperation op,
                                   const Value& boundary,
                                   Collation coll = Collation::kNone);

bool GetDomainMinMax(const ColumnStats& stats, const Value** lo_out,
                     const Value** hi_out, bool* lo_exact = nullptr,
                     bool* hi_exact = nullptr) noexcept {
  if (stats.MinMax().has_value() && !IsDoubleNaN(stats.MinMax()->min_value) &&
      !IsDoubleNaN(stats.MinMax()->max_value)) {
    *lo_out = &stats.MinMax()->min_value;
    *hi_out = &stats.MinMax()->max_value;
    if (lo_exact != nullptr) *lo_exact = stats.MinMax()->min_exact;
    if (hi_exact != nullptr) *hi_exact = stats.MinMax()->max_exact;
    return true;
  }
  const auto& lowest = stats.LowestValues();
  const auto& highest = stats.HighestValues();
  if (!lowest.empty() && !highest.empty() &&
      !IsDoubleNaN(lowest.front().value) &&
      !IsDoubleNaN(highest.back().value)) {
    *lo_out = &lowest.front().value;
    *hi_out = &highest.back().value;
    if (lo_exact != nullptr) *lo_exact = !lowest.front().truncated;
    if (hi_exact != nullptr) *hi_exact = !highest.back().truncated;
    return true;
  }
  return false;
}

// Extrapolates expected rows outside `[dom_lo, dom_hi]` when unanalyzed
// committed mutations exist (`mod_count > 0`):
//  - For ascending / strongly correlated gap-metric columns, projects linear
//    velocity over `(dom_hi, dom_hi + avg_step * ext_rows]`.
//  - For non-ascending columns, allocates a smooth decaying share of
//  `mod_count`
//    to queries reaching above `dom_hi` (or pure lower-OOR below `dom_lo`) so
//    appended out-of-range predicates do not collapse to 1 row.
double ExtrapolateOorEqualRows(const ColumnStats& stats, const Value& val,
                               uint64_t mod_count, bool is_unique) noexcept;

double ExtrapolateOorRangeRows(const ColumnStats& stats,
                               const std::optional<Value>& lower,
                               bool lower_inc,
                               const std::optional<Value>& upper,
                               bool upper_inc, uint64_t mod_count,
                               bool is_unique = false) noexcept {
  if (mod_count == 0 || stats.Unmeasured() || stats.NonNullCount() == 0) {
    return 0.0;
  }
  const Value* dom_lo = nullptr;
  const Value* dom_hi = nullptr;
  if (!GetDomainMinMax(stats, &dom_lo, &dom_hi)) {
    return 0.0;
  }
  const Collation coll = CollationOf(stats.CollationId());
  if (lower.has_value() && upper.has_value()) {
    const int c = CompareUnderCollation(*upper, *lower, coll);
    if (c < 0 || (c == 0 && (!lower_inc || !upper_inc))) {
      return 0.0;
    }
    if (c == 0) {
      return ExtrapolateOorEqualRows(stats, *lower, mod_count, is_unique);
    }
  }
  if (IsGapMetricType(stats.Type()) && stats.Distinct() >= 10 &&
      (stats.IsNonDecreasing() || stats.Correlation() >= 0.9)) {
    const long double p_lo = Position(*dom_lo, 0, 0);
    const long double p_hi = Position(*dom_hi, 0, 0);
    const long double span = p_hi - p_lo;
    if (!std::isfinite(p_lo) || !std::isfinite(p_hi) || !std::isfinite(span) ||
        !(span > 0.0L)) {
      return 0.0;
    }
    const double ext_rows =
        stats.IsNonDecreasing() ? Dbl(mod_count) : (0.5 * Dbl(mod_count));
    if (!(ext_rows > 0.0)) {
      return 0.0;
    }
    const long double avg_step =
        span /
        static_cast<long double>(std::max<size_t>(1, stats.Distinct() - 1));
    const long double ext_span = avg_step * static_cast<long double>(ext_rows);
    if (!std::isfinite(ext_span) || !(ext_span > 0.0L)) {
      return 0.0;
    }
    const long double ext_hi = p_hi + ext_span;
    long double a = p_hi;
    if (lower.has_value()) {
      const long double ql = Position(*lower, 0, 0);
      if (std::isnan(ql) || ql >= ext_hi) {
        return 0.0;
      }
      if (ql > p_hi) {
        a = ql;
      }
    }
    long double b = ext_hi;
    if (upper.has_value()) {
      const long double qu = Position(*upper, 0, 0);
      if (std::isnan(qu) ||
          (qu <= p_hi && CompareUnderCollation(*upper, *dom_hi, coll) <= 0)) {
        return 0.0;
      }
      if (qu < ext_hi) {
        b = qu;
      }
    }
    double rows = 0.0;
    if (b > a) {
      const double frac = std::clamp(Dbl((b - a) / ext_span), 0.0, 1.0);
      rows = ext_rows * frac;
    }
    if (lower.has_value() && upper.has_value()) {
      if (lower_inc && CompareUnderCollation(*lower, *dom_hi, coll) > 0) {
        rows = std::max(
            rows, ExtrapolateOorEqualRows(stats, *lower, mod_count, is_unique));
      }
      if (upper_inc && CompareUnderCollation(*upper, *dom_hi, coll) > 0) {
        rows = std::max(
            rows, ExtrapolateOorEqualRows(stats, *upper, mod_count, is_unique));
      }
    }
    return rows;
  }
  if (IsGapMetricType(stats.Type()) && stats.Distinct() >= 10 &&
      stats.Correlation() <= -0.9) {
    const long double p_lo = Position(*dom_lo, 0, 0);
    const long double p_hi = Position(*dom_hi, 0, 0);
    const long double span = p_hi - p_lo;
    if (!std::isfinite(p_lo) || !std::isfinite(p_hi) || !std::isfinite(span) ||
        !(span > 0.0L)) {
      return 0.0;
    }
    const double ext_rows = 0.5 * Dbl(mod_count);
    if (!(ext_rows > 0.0)) {
      return 0.0;
    }
    const long double avg_step =
        span /
        static_cast<long double>(std::max<size_t>(1, stats.Distinct() - 1));
    const long double ext_span = avg_step * static_cast<long double>(ext_rows);
    if (!std::isfinite(ext_span) || !(ext_span > 0.0L)) {
      return 0.0;
    }
    const long double ext_lo = p_lo - ext_span;
    if (!std::isfinite(ext_lo)) {
      return 0.0;
    }
    long double b = p_lo;
    if (upper.has_value()) {
      const long double qu = Position(*upper, 0, 0);
      if (std::isnan(qu) || qu <= ext_lo) {
        return 0.0;
      }
      if (qu < p_lo) {
        b = qu;
      }
    }
    long double a = ext_lo;
    if (lower.has_value()) {
      const long double ql = Position(*lower, 0, 0);
      if (std::isnan(ql) ||
          (ql >= p_lo && CompareUnderCollation(*lower, *dom_lo, coll) >= 0)) {
        return 0.0;
      }
      if (ql > ext_lo) {
        a = ql;
      }
    }
    double rows = 0.0;
    if (b > a) {
      const double frac = std::clamp(Dbl((b - a) / ext_span), 0.0, 1.0);
      rows = ext_rows * frac;
    }
    if (lower.has_value() && upper.has_value()) {
      if (upper_inc && CompareUnderCollation(*upper, *dom_lo, coll) < 0) {
        rows = std::max(
            rows, ExtrapolateOorEqualRows(stats, *upper, mod_count, is_unique));
      }
      if (lower_inc && CompareUnderCollation(*lower, *dom_lo, coll) < 0) {
        rows = std::max(
            rows, ExtrapolateOorEqualRows(stats, *lower, mod_count, is_unique));
      }
    }
    return rows;
  }

  const double nn = Dbl(stats.NonNullCount());
  const double eff_mod =
      Dbl(mod_count) * (nn / std::max(1.0, nn + Dbl(stats.NullCount())));
  if (!(eff_mod > 0.0)) {
    return 0.0;
  }
  double ext_above = 0.0;
  if (lower.has_value() && (!upper.has_value() ||
                            CompareUnderCollation(*upper, *dom_hi, coll) > 0)) {
    if (IsGapMetricType(stats.Type())) {
      const long double p_lo = Position(*dom_lo, 0, 0);
      const long double p_hi = Position(*dom_hi, 0, 0);
      const long double span = p_hi - p_lo;
      const long double ql = Position(*lower, 0, 0);
      if (std::isfinite(p_lo) && std::isfinite(p_hi) && std::isfinite(ql)) {
        const double overshoot =
            ql > p_hi ? (span > 0.0L ? Dbl((ql - p_hi) / span) : 1.0) : 0.0;
        const double decay = 1.0 / (1.0 + std::max(0.0, overshoot));
        if (!upper.has_value()) {
          ext_above = 0.5 * eff_mod * decay;
        } else {
          const long double qu = Position(*upper, 0, 0);
          if (std::isfinite(qu) && qu > p_hi) {
            const long double a = std::max(ql, p_hi);
            const long double w = qu - a;
            if (w > 0.0L) {
              const long double ref_span = span > 0.0L ? span : 1.0L;
              const double min_frac =
                  1.0 / Dbl(std::max<size_t>(1, stats.Distinct()));
              const double width_frac =
                  std::clamp(Dbl(w / ref_span), min_frac, 1.0);
              ext_above = 0.5 * eff_mod * width_frac * decay;
            }
          }
        }
      }
    } else {
      ext_above = upper.has_value() ? (0.25 * eff_mod) : (0.5 * eff_mod);
    }
    if (upper.has_value()) {
      if (lower_inc && CompareUnderCollation(*lower, *dom_hi, coll) > 0) {
        ext_above = std::max(
            ext_above,
            ExtrapolateOorEqualRows(stats, *lower, mod_count, is_unique));
      }
      if (upper_inc && CompareUnderCollation(*upper, *dom_hi, coll) > 0) {
        ext_above = std::max(
            ext_above,
            ExtrapolateOorEqualRows(stats, *upper, mod_count, is_unique));
      }
    }
  }
  double ext_below = 0.0;
  if (upper.has_value()) {
    const int u_vs_lo = CompareUnderCollation(*upper, *dom_lo, coll);
    const bool touches_below =
        u_vs_lo < 0 || (u_vs_lo == 0 && !upper_inc) ||
        (lower.has_value() && CompareUnderCollation(*lower, *dom_lo, coll) < 0);
    if (touches_below) {
      if (IsGapMetricType(stats.Type())) {
        const long double p_lo = Position(*dom_lo, 0, 0);
        const long double p_hi = Position(*dom_hi, 0, 0);
        const long double span = p_hi - p_lo;
        const long double qu = Position(*upper, 0, 0);
        if (std::isfinite(p_lo) && std::isfinite(p_hi) && std::isfinite(qu)) {
          const double overshoot =
              qu < p_lo ? (span > 0.0L ? Dbl((p_lo - qu) / span) : 1.0) : 0.0;
          const double decay = 1.0 / (1.0 + std::max(0.0, overshoot));
          if (!lower.has_value()) {
            ext_below = 0.25 * eff_mod * decay;
          } else {
            const long double ql = Position(*lower, 0, 0);
            if (std::isfinite(ql) && ql < p_lo) {
              const long double b = std::min(qu, p_lo);
              const long double w = b - ql;
              if (w > 0.0L) {
                const long double ref_span = span > 0.0L ? span : 1.0L;
                const double min_frac =
                    1.0 / Dbl(std::max<size_t>(1, stats.Distinct()));
                const double width_frac =
                    std::clamp(Dbl(w / ref_span), min_frac, 1.0);
                ext_below = 0.25 * eff_mod * width_frac * decay;
              }
            }
          }
        }
      } else {
        ext_below = lower.has_value() ? (0.125 * eff_mod) : (0.25 * eff_mod);
      }
      if (lower.has_value()) {
        if (upper_inc && u_vs_lo < 0) {
          ext_below = std::max(
              ext_below,
              ExtrapolateOorEqualRows(stats, *upper, mod_count, is_unique));
        }
        if (lower_inc && CompareUnderCollation(*lower, *dom_lo, coll) < 0) {
          ext_below = std::max(
              ext_below,
              ExtrapolateOorEqualRows(stats, *lower, mod_count, is_unique));
        }
      }
    }
  }
  return std::min(eff_mod, ext_above + ext_below);
}

// Extrapolates expected rows for an out-of-range equality predicate `col = val`
// when `EstimateEqual(val) == 0` and unanalyzed mutations (`mod_count > 0`)
// exist. Preserves exact 1-row estimates on unique / PK columns while avoiding
// 1-row collapse on bulk-appended non-unique values.
double ExtrapolateOorEqualRows(const ColumnStats& stats, const Value& val,
                               uint64_t mod_count, bool is_unique) noexcept {
  if (mod_count == 0 || stats.Unmeasured() || stats.NonNullCount() == 0 ||
      IsDoubleNaN(val)) {
    return 0.0;
  }
  const Value* dom_lo = nullptr;
  const Value* dom_hi = nullptr;
  if (!GetDomainMinMax(stats, &dom_lo, &dom_hi)) {
    return 0.0;
  }
  const Collation coll = CollationOf(stats.CollationId());
  const bool is_above = CompareUnderCollation(val, *dom_hi, coll) > 0;
  const bool is_below = CompareUnderCollation(val, *dom_lo, coll) < 0;
  if (!is_above && !is_below) {
    return 0.0;
  }
  const double nn = Dbl(stats.NonNullCount());
  const double eff_mod =
      Dbl(mod_count) * (nn / std::max(1.0, nn + Dbl(stats.NullCount())));
  if (!(eff_mod > 0.0)) {
    return 0.0;
  }
  double est = 0.0;
  if (is_unique || stats.Distinct() >= stats.NonNullCount()) {
    est = std::min(1.0, eff_mod);
  } else {
    const double avg_freq = nn / Dbl(std::max<size_t>(1, stats.Distinct()));
    const double base = std::max(avg_freq, std::sqrt(eff_mod));
    est = std::clamp(base, 1.0, std::max(1.0, 0.5 * eff_mod));
  }
  if (IsGapMetricType(stats.Type())) {
    const long double p_lo = Position(*dom_lo, 0, 0);
    const long double p_hi = Position(*dom_hi, 0, 0);
    const long double pv = Position(val, 0, 0);
    if (std::isfinite(p_lo) && std::isfinite(p_hi) && std::isfinite(pv)) {
      const long double span = p_hi - p_lo;
      const double overshoot =
          is_above ? (pv > p_hi ? (span > 0.0L ? Dbl((pv - p_hi) / span) : 1.0)
                                : 0.0)
                   : (pv < p_lo ? (span > 0.0L ? Dbl((p_lo - pv) / span) : 1.0)
                                : 0.0);
      const double decay = 1.0 / (1.0 + std::max(0.0, overshoot));
      est = std::min(est,
                     std::max(1.0, (is_above ? 0.5 : 0.25) * eff_mod * decay));
    }
  }
  const double range_cap =
      is_above
          ? ExtrapolateOorRangeRows(stats, val, /*lower_inc=*/true,
                                    std::nullopt, false, mod_count, is_unique)
          : ExtrapolateOorRangeRows(stats, std::nullopt, false, val,
                                    /*upper_inc=*/true, mod_count, is_unique);
  return std::min(est, range_cap);
}

bool IsUniqueSchemaCol(const Schema& schema, size_t col_idx) noexcept {
  if (col_idx >= schema.ColumnCount()) {
    return false;
  }
  const auto ct = schema.GetColumn(col_idx).GetConstraint().ctype;
  return ct == Constraint::kPrimaryKey || ct == Constraint::kUnique;
}

double UniformLessThanProb(long double a, long double b, long double c,
                           long double d) noexcept {
  if (b <= c) {
    return 1.0;
  }
  if (a >= d) {
    return 0.0;
  }
  const long double w1 = b - a;
  const long double w2 = d - c;
  if (!(w1 > 0.0L) || !(w2 > 0.0L)) {
    return 0.5;
  }
  // Exact P(U[a,b] < U[c,d]) over overlapping x in [max(a,c), min(b,d)].
  const long double ol = std::max(a, c);
  const long double oh = std::min(b, d);
  const long double left_prob = ol > a ? (ol - a) / w1 : 0.0L;
  const long double mid_len = oh > ol ? (oh - ol) : 0.0L;
  const long double mid_prob = (mid_len / w1) * ((d - (0.5L * (ol + oh))) / w2);
  return std::clamp(Dbl(left_prob + mid_prob), 0.0, 1.0);
}

std::optional<double> EstimateColumnLessThanProb(const ColumnStats& a_st,
                                                 const ColumnStats& b_st,
                                                 bool inc, Collation coll,
                                                 uint8_t coll_id) {
  const ValueType vt = a_st.Type();
  if (vt != b_st.Type() || vt == ValueType::kStruct ||
      vt == ValueType::kArray ||
      IsUnsignedIntColumn(a_st) != IsUnsignedIntColumn(b_st) ||
      a_st.IsJson() != b_st.IsJson()) {
    return std::nullopt;
  }
  struct DistPiece {
    const Value* lo{nullptr};
    const Value* hi{nullptr};
    double mass{0.0};
    double distinct{1.0};
    bool is_point{false};
    bool has_lo_rep{false};
    bool has_hi_rep{false};
  };
  auto build_pieces = [&](const ColumnStats& st, std::vector<DistPiece>* out,
                          double* total_out) -> bool {
    const double ds = st.DistScale();
    if (!(ds > 0.0) || !std::isfinite(ds)) {
      return false;
    }
    const auto& hist = st.Histogram();
    const auto& mcv = st.MostCommonValues();
    out->reserve((hist.size() * 3) + mcv.size());
    bool has_hist = false;
    double total = 0.0;
    double mcv_total = 0.0;
    for (const ValueFrequency& f : mcv) {
      if (f.count == 0 || f.truncated || IsDoubleNaN(f.value)) {
        continue;
      }
      const double fc = Dbl(f.count) * ds;
      if (!(fc > 0.0) || !std::isfinite(fc)) {
        continue;
      }
      out->push_back(DistPiece{
          .lo = &f.value,
          .hi = &f.value,
          .mass = fc,
          .distinct = 1.0,
          .is_point = true,
      });
      mcv_total += fc;
      total += fc;
    }
    for (const HistogramBucket& b : hist) {
      if (b.count == 0 || IsDoubleNaN(b.lower) || IsDoubleNaN(b.upper)) {
        continue;
      }
      if (b.lower_truncated || b.upper_truncated) {
        return false;
      }
      const int cmp = CmpStatsVal(b.lower, b.upper, coll);
      if (cmp > 0) {
        return false;
      }
      const double cnt = Dbl(b.count) * ds;
      if (!(cnt > 0.0) || !std::isfinite(cnt)) {
        continue;
      }
      has_hist = true;
      total += cnt;
      if (cmp == 0) {
        out->push_back(DistPiece{
            .lo = &b.lower,
            .hi = &b.upper,
            .mass = cnt,
            .distinct = 1.0,
            .is_point = true,
        });
        continue;
      }
      double rem = cnt;
      double rem_d = std::max(1.0, Dbl(b.distinct));
      bool split_hi = false;
      bool split_lo = false;
      if (b.repeat_count > 0 && rem > 0.0) {
        const double hr = std::min(rem, Dbl(b.repeat_count) * ds);
        if (hr > 0.0) {
          out->push_back(DistPiece{
              .lo = &b.upper,
              .hi = &b.upper,
              .mass = hr,
              .distinct = 1.0,
              .is_point = true,
          });
          rem -= hr;
          rem_d = std::max(1.0, rem_d - 1.0);
          split_hi = true;
        }
      }
      if (b.lower_inclusive && b.lower_repeat > 0 && rem > 0.0) {
        const double lr = std::min(rem, Dbl(b.lower_repeat) * ds);
        if (lr > 0.0) {
          out->push_back(DistPiece{
              .lo = &b.lower,
              .hi = &b.lower,
              .mass = lr,
              .distinct = 1.0,
              .is_point = true,
          });
          rem -= lr;
          rem_d = std::max(1.0, rem_d - 1.0);
          split_lo = true;
        }
      }
      if (rem > 0.0) {
        out->push_back(DistPiece{
            .lo = &b.lower,
            .hi = &b.upper,
            .mass = rem,
            .distinct = rem_d,
            .is_point = false,
            .has_lo_rep = split_lo,
            .has_hi_rep = split_hi,
        });
      }
    }
    const double fin_rows =
        std::max(0.0, Dbl(st.NonNullCount()) - EstimateNaNCount(st));
    if (!has_hist && (fin_rows <= 0.0 || mcv_total < fin_rows * (1.0 - 1e-6))) {
      return false;
    }
    if (!(total > 0.0) || !std::isfinite(total) || out->empty()) {
      return false;
    }
    *total_out = total;
    return true;
  };
  std::vector<DistPiece> a_pieces;
  std::vector<DistPiece> b_pieces;
  double a_total = 0.0;
  double b_total = 0.0;
  if (!build_pieces(a_st, &a_pieces, &a_total) ||
      !build_pieces(b_st, &b_pieces, &b_total)) {
    return std::nullopt;
  }
  std::ranges::sort(b_pieces, [&](const DistPiece& x, const DistPiece& y) {
    const int c = CmpStatsVal(*x.lo, *y.lo, coll);
    return c != 0 ? c < 0 : CmpStatsVal(*x.hi, *y.hi, coll) < 0;
  });
  const size_t nb = b_pieces.size();
  std::vector<const Value*> b_pref_max_hi(nb, nullptr);
  b_pref_max_hi[0] = b_pieces[0].hi;
  for (size_t j = 1; j < nb; ++j) {
    b_pref_max_hi[j] =
        CmpStatsVal(*b_pieces[j].hi, *b_pref_max_hi[j - 1], coll) > 0
            ? b_pieces[j].hi
            : b_pref_max_hi[j - 1];
  }
  std::vector<double> b_suf(nb + 1, 0.0);
  for (size_t j = nb; j-- > 0;) {
    b_suf[j] = b_suf[j + 1] + b_pieces[j].mass;
  }
  const bool gap_metric = IsGapMetricType(vt);
  auto piece_prob = [&](const DistPiece& a, const DistPiece& b) -> double {
    const int ah_bl = CmpStatsVal(*a.hi, *b.lo, coll);
    if (ah_bl < 0) {
      return 1.0;
    }
    if (ah_bl == 0) {
      if (a.is_point && b.is_point) {
        return inc ? 1.0 : 0.0;
      }
      if (a.is_point && !b.is_point) {
        const double pe =
            b.has_lo_rep ? 0.0 : (1.0 / std::max(1.0, b.distinct));
        return inc ? 1.0 : std::max(0.0, 1.0 - pe);
      }
      if (!a.is_point && b.is_point) {
        const double pe =
            a.has_hi_rep ? 0.0 : (1.0 / std::max(1.0, a.distinct));
        return inc ? 1.0 : std::max(0.0, 1.0 - pe);
      }
      return 1.0;
    }
    const int al_bh = CmpStatsVal(*a.lo, *b.hi, coll);
    if (al_bh > 0) {
      return 0.0;
    }
    if (al_bh == 0) {
      if (a.is_point && b.is_point) {
        return inc ? 1.0 : 0.0;
      }
      if (!inc) {
        return 0.0;
      }
      if (a.is_point && !b.is_point) {
        return b.has_hi_rep ? 0.0 : (1.0 / std::max(1.0, b.distinct));
      }
      if (!a.is_point && b.is_point) {
        return a.has_lo_rep ? 0.0 : (1.0 / std::max(1.0, a.distinct));
      }
      return 0.0;
    }
    if (a.is_point && !b.is_point) {
      const double f = std::clamp(
          InterpolateFraction(*b.lo, *b.hi, *a.lo, coll_id, 0.5), 0.0, 1.0);
      const double pe = std::min(1.0, 1.0 / std::max(1.0, b.distinct));
      const double lt = (1.0 - f) * (1.0 - pe);
      return std::clamp(inc ? (lt + pe) : lt, 0.0, 1.0);
    }
    if (!a.is_point && b.is_point) {
      const double f = std::clamp(
          InterpolateFraction(*a.lo, *a.hi, *b.lo, coll_id, 0.5), 0.0, 1.0);
      const double pe = std::min(1.0, 1.0 / std::max(1.0, a.distinct));
      const double lt = f * (1.0 - pe);
      return std::clamp(inc ? (lt + pe) : lt, 0.0, 1.0);
    }
    long double pa0 = 0.0L, pa1 = 0.0L, pb0 = 0.0L, pb1 = 0.0L;
    if (gap_metric) {
      pa0 = Position(*a.lo, coll_id, 0);
      pa1 = Position(*a.hi, coll_id, 0);
      pb0 = Position(*b.lo, coll_id, 0);
      pb1 = Position(*b.hi, coll_id, 0);
    } else {
      const Value& ulo = CmpStatsVal(*a.lo, *b.lo, coll) <= 0 ? *a.lo : *b.lo;
      const Value& uhi = CmpStatsVal(*a.hi, *b.hi, coll) >= 0 ? *a.hi : *b.hi;
      pa0 = static_cast<long double>(
          InterpolateFraction(ulo, uhi, *a.lo, coll_id, 0.0));
      pa1 = static_cast<long double>(
          InterpolateFraction(ulo, uhi, *a.hi, coll_id, 1.0));
      pb0 = static_cast<long double>(
          InterpolateFraction(ulo, uhi, *b.lo, coll_id, 0.0));
      pb1 = static_cast<long double>(
          InterpolateFraction(ulo, uhi, *b.hi, coll_id, 1.0));
    }
    if (!std::isfinite(pa0) || !std::isfinite(pa1) || !std::isfinite(pb0) ||
        !std::isfinite(pb1) || !(pa1 > pa0) || !(pb1 > pb0)) {
      return 0.5;
    }
    const double raw_lt = UniformLessThanProb(pa0, pa1, pb0, pb1);
    const long double ol = std::max(pa0, pb0);
    const long double oh = std::min(pa1, pb1);
    double pe = 0.0;
    if (oh > ol) {
      const double fa = std::clamp(Dbl((oh - ol) / (pa1 - pa0)), 0.0, 1.0);
      const double fb = std::clamp(Dbl((oh - ol) / (pb1 - pb0)), 0.0, 1.0);
      const double da = std::max(1.0, a.distinct * fa);
      const double db = std::max(1.0, b.distinct * fb);
      pe = std::clamp((fa * fb) / std::max(da, db), 0.0, 1.0);
    }
    return std::clamp(inc ? (raw_lt + (0.5 * pe)) : (raw_lt - (0.5 * pe)), 0.0,
                      1.0);
  };
  double prob_sum = 0.0;
  for (const DistPiece& a : a_pieces) {
    const auto it_after =
        std::upper_bound(b_pieces.begin(), b_pieces.end(), a.hi,
                         [&](const Value* ahi, const DistPiece& bp) {
                           return CmpStatsVal(*ahi, *bp.lo, coll) < 0;
                         });
    const auto j_after = static_cast<size_t>(it_after - b_pieces.begin());
    prob_sum += a.mass * b_suf[j_after];
    const auto it_first = std::lower_bound(
        b_pref_max_hi.begin(),
        b_pref_max_hi.begin() + static_cast<ptrdiff_t>(j_after), a.lo,
        [&](const Value* mx, const Value* alo) {
          return CmpStatsVal(*mx, *alo, coll) < 0;
        });
    for (auto j = static_cast<size_t>(it_first - b_pref_max_hi.begin());
         j < j_after; ++j) {
      const DistPiece& bp = b_pieces[j];
      if (CmpStatsVal(*bp.hi, *a.lo, coll) < 0) {
        continue;
      }
      prob_sum += a.mass * bp.mass * piece_prob(a, bp);
    }
  }
  const double denom = a_total * b_total;
  if (!(denom > 0.0) || !std::isfinite(denom) || !std::isfinite(prob_sum)) {
    return std::nullopt;
  }
  return std::clamp(prob_sum / denom, 0.0, 1.0);
}

bool IsSignificantOor(double in_range, double oor, double cap) noexcept {
  return oor > 0.0 && std::min(cap, in_range + oor) > in_range &&
         (in_range == 0.0 || oor >= in_range);
}

double ColumnConstantSelectivity(const ColumnStats& stats, size_t rows,
                                 BinaryOperation op, const Value& raw_value,
                                 bool* is_blind_fallback = nullptr,
                                 bool apply_oor_floor = true,
                                 bool schema_unsigned = false,
                                 bool is_sampled = false,
                                 uint64_t mod_count = 0, bool is_unique = false,
                                 bool* oor_applied = nullptr) {
  if (raw_value.IsNull()) {
    return 0.0;
  }
  bool is_upper = false, inc = false;
  // Check Unmeasured() BEFORE CoerceValue so kNull/unmeasured columns yield
  // neutral priors instead of collapsing to 0.0.
  if (stats.Unmeasured()) {
    if (IsRelationalOp(op) && IsDoubleNaN(raw_value)) {
      return op == BinaryOperation::kNotEquals ? 1.0 : 0.0;
    }
    const double eff_rows = rows > 0 ? Dbl(rows) : kUnmeasuredDefaultRows;
    if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals ||
        op == BinaryOperation::kLike || op == BinaryOperation::kNotLike) {
      const double eq = std::min(0.25, 1.0 / std::sqrt(eff_rows));
      return (op == BinaryOperation::kEquals || op == BinaryOperation::kLike)
                 ? eq
                 : 1.0 - eq;
    }
    return DecodeRangeOp(op, &is_upper, &inc) ? 1.0 / 3.0 : 1.0;
  }
  if (rows == 0) {
    return 0.0;
  }
  const double nn = Dbl(stats.NonNullCount());
  const auto floor_if_oor = [&](double count) -> double {
    if (apply_oor_floor && stats.NonNullCount() > 0 && count < 1.0) {
      return std::min(1.0, nn);
    }
    return count;
  };
  if (IsRelationalOp(op)) {
    const CoercedBound cb =
        CoerceBound(raw_value, stats.Type(),
                    schema_unsigned || IsUnsignedIntColumn(stats), op);
    if (cb.kind == CoercedBound::Kind::kAlwaysFalse) {
      return 0.0;
    }
    if (cb.kind == CoercedBound::Kind::kAllNonNull) {
      return ClampProbability(nn / Dbl(rows));
    }
    if (stats.NonNullCount() == 0) {
      return 0.0;
    }
    if (cb.kind == CoercedBound::Kind::kUnknown) {
      if (is_blind_fallback != nullptr) {
        *is_blind_fallback = true;
      }
      const double nn_frac = nn / Dbl(rows);
      if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
        const double eq = 1.0 / Dbl(std::max<size_t>(1, stats.Distinct()));
        return ClampProbability(
            nn_frac * (op == BinaryOperation::kEquals ? eq : (1.0 - eq)));
      }
      return ClampProbability(nn_frac * (1.0 / 3.0));
    }
    double count = 0.0;
    if (cb.op == BinaryOperation::kEquals) {
      double eq = stats.EstimateEqual(cb.value);
      if (eq == 0.0 && mod_count > 0) {
        eq = ExtrapolateOorEqualRows(stats, cb.value, mod_count, is_unique);
        if (eq > 0.0 && oor_applied != nullptr) {
          *oor_applied = true;
        }
      }
      count = floor_if_oor(std::min(nn, eq));
    } else if (cb.op == BinaryOperation::kNotEquals) {
      const double eq = stats.EstimateEqual(cb.value);
      count = floor_if_oor(std::max(0.0, nn - eq));
    } else if (DecodeRangeOp(cb.op, &is_upper, &inc)) {
      const std::optional<Value> lo =
          is_upper ? std::nullopt : std::optional<Value>(cb.value);
      const std::optional<Value> hi =
          is_upper ? std::optional<Value>(cb.value) : std::nullopt;
      const bool lo_inc = is_upper ? false : inc;
      const bool hi_inc = is_upper ? inc : false;
      const double in_range = stats.EstimateRange(lo, lo_inc, hi, hi_inc);
      const double oor =
          mod_count > 0 ? ExtrapolateOorRangeRows(stats, lo, lo_inc, hi, hi_inc,
                                                  mod_count, is_unique)
                        : 0.0;
      if (oor_applied != nullptr && IsSignificantOor(in_range, oor, nn)) {
        *oor_applied = true;
      }
      const double raw_cnt = std::min(nn, in_range + oor);
      count = floor_if_oor(raw_cnt);
    }
    return ClampProbability(count / Dbl(rows));
  }
  if (op == BinaryOperation::kLike || op == BinaryOperation::kNotLike) {
    const std::optional<Value> value = CoerceValue(raw_value, stats.Type());
    if (!value || stats.NonNullCount() == 0) {
      return 0.0;
    }
    if (value->type == ValueType::kVarChar ||
        value->type == ValueType::kBytes) {
      const std::string_view pat = value->value.varchar_value;
      if (!pat.empty() &&
          pat.find_first_not_of('%') == std::string_view::npos) {
        return op == BinaryOperation::kLike ? ClampProbability(nn / Dbl(rows))
                                            : 0.0;
      }
    }
    const bool is_str =
        value->type == ValueType::kVarChar || value->type == ValueType::kBytes;
    const ParsedLikePrefix parsed =
        is_str ? ParseLikePrefix(value->value.varchar_value)
               : ParsedLikePrefix{};
    double match = 0.0;
    if (!is_str || !parsed.has_wildcard) {
      Value lit = is_str ? (value->type == ValueType::kVarChar
                                ? Value(std::string(parsed.literal))
                                      .WithCollation(value->Collation())
                                : Value::Bytes(parsed.literal))
                         : *value;
      match = stats.EstimateEqual(lit);
    } else if (value->type == ValueType::kVarChar && !stats.IsJson() &&
               !value->IsJson()) {
      const std::string_view pat = value->value.varchar_value;
      const Collation col_coll = CollationOf(stats.CollationId());
      const bool col_ci = (col_coll == Collation::kCaseInsensitive);
      const bool pat_ci = value->IsCaseInsensitive();
      const bool pat_explicit_binary =
          (CollationOf(*value) == Collation::kBinary);
      const double ds = stats.DistScale();

      if ((!col_ci && !pat_ci) || (col_ci && !pat_explicit_binary)) {
        const Collation eff_coll =
            col_ci ? Collation::kCaseInsensitive : col_coll;
        double mcv_match = 0.0;
        double mcv_total = 0.0;
        double mcv_in_prefix = 0.0;
        const auto pr = col_ci ? ExtractFoldedLikePrefixRange(pat)
                               : ExtractLikePrefixRange(pat);
        for (const ValueFrequency& f : stats.MostCommonValues()) {
          if (f.truncated || f.count == 0 ||
              f.value.type != ValueType::kVarChar) {
            continue;
          }
          const double fc = Dbl(f.count) * ds;
          mcv_total += fc;
          const auto sat =
              ValueSatisfies(f.value, BinaryOperation::kLike, *value, eff_coll);
          if (sat.has_value() && *sat) {
            mcv_match += fc;
          }
          if (pr.has_value()) {
            const int cl = CompareUnderCollation(f.value, pr->lower, eff_coll);
            const bool ok_u =
                !pr->upper.has_value() ||
                CompareUnderCollation(f.value, *pr->upper, eff_coll) < 0;
            if (cl >= 0 && ok_u) {
              mcv_in_prefix += fc;
            }
          }
        }
        const double residual_nn = std::max(0.0, nn - mcv_total);
        if (mcv_total >= nn - 1e-9) {
          match = mcv_match;
        } else if (pr.has_value()) {
          const double range_cnt =
              stats.EstimateRange(pr->lower, true, pr->upper, false);
          double res_range = std::max(0.0, range_cnt - mcv_in_prefix);
          if (pr->extra_literal_segments > 0) {
            res_range *= std::pow(
                0.25, Dbl(std::min<size_t>(pr->extra_literal_segments, 4)));
          }
          if (pr->has_underscore) {
            res_range *= 0.5;
          }
          match = std::min(nn, mcv_match + res_range);
        } else {
          std::optional<double> bigram_sel;
          if (stats.BigramDf() != nullptr) {
            if (const auto q = fulltext::LikePatternSearchQuery(pat);
                q.has_value()) {
              bigram_sel = stats.EstimateBigramSelectivity(*q, is_sampled);
            }
          }
          if (bigram_sel.has_value()) {
            match = std::max(mcv_match, std::min(nn, nn * (*bigram_sel)));
          } else {
            if (is_blind_fallback != nullptr) {
              *is_blind_fallback = true;
            }
            const double base = stats.Distinct() == 0
                                    ? 0.0
                                    : 1.0 / std::sqrt(Dbl(stats.Distinct()));
            match = std::min(
                nn, mcv_match + (residual_nn * std::clamp(base, 0.05, 0.25)));
          }
        }
      } else if (!col_ci && pat_ci) {
        // Binary column queried with `und:ci` LIKE pattern: match MCVs case-
        // insensitively, sum disjoint binary case-variant ranges for short
        // prefixes (<= 4 ASCII letters), or fall back to ASCII-folded
        // BigramDfStats for contains/suffix/long prefixes.
        double mcv_match = 0.0;
        double mcv_total = 0.0;
        double mcv_in_prefix = 0.0;
        const BinaryCaseVariantPrefixRanges variants =
            ExtractBinaryCaseVariantPrefixRanges(pat);
        for (const ValueFrequency& f : stats.MostCommonValues()) {
          if (f.truncated || f.count == 0 ||
              f.value.type != ValueType::kVarChar) {
            continue;
          }
          const double fc = Dbl(f.count) * ds;
          mcv_total += fc;
          const Value ci_val =
              ApplyCollation(f.value, Collation::kCaseInsensitive);
          const auto sat = ValueSatisfies(ci_val, BinaryOperation::kLike,
                                          *value, Collation::kCaseInsensitive);
          if (sat.has_value() && *sat) {
            mcv_match += fc;
          }
          for (const auto& [vlo, vhi] : variants.ranges) {
            const int cl = CompareUnderCollation(f.value, vlo, col_coll);
            const bool ok_u =
                !vhi.has_value() ||
                CompareUnderCollation(f.value, *vhi, col_coll) < 0;
            if (cl >= 0 && ok_u) {
              mcv_in_prefix += fc;
              break;
            }
          }
        }
        const double residual_nn = std::max(0.0, nn - mcv_total);
        if (mcv_total >= nn - 1e-9) {
          match = mcv_match;
        } else if (!variants.ranges.empty()) {
          double range_cnt = 0.0;
          for (const auto& [vlo, vhi] : variants.ranges) {
            range_cnt += stats.EstimateRange(vlo, true, vhi, false);
          }
          range_cnt = std::min(nn, range_cnt);
          double res_range = std::max(0.0, range_cnt - mcv_in_prefix);
          if (variants.extra_literal_segments > 0) {
            res_range *= std::pow(
                0.25,
                Dbl(std::min<size_t>(variants.extra_literal_segments, 4)));
          }
          if (variants.has_underscore) {
            res_range *= 0.5;
          }
          match = std::min(nn, mcv_match + res_range);
        } else {
          std::optional<double> bigram_sel;
          if (stats.BigramDf() != nullptr) {
            if (const auto q = fulltext::LikePatternSearchQuery(pat);
                q.has_value()) {
              bigram_sel = stats.EstimateBigramSelectivity(*q, is_sampled);
            }
          }
          if (bigram_sel.has_value()) {
            match = std::max(mcv_match, std::min(nn, nn * (*bigram_sel)));
          } else {
            if (is_blind_fallback != nullptr) {
              *is_blind_fallback = true;
            }
            const double base = stats.Distinct() == 0
                                    ? 0.0
                                    : 1.0 / std::sqrt(Dbl(stats.Distinct()));
            match = std::min(
                nn, mcv_match + (residual_nn * std::clamp(base, 0.05, 0.25)));
          }
        }
      } else {
        if (is_blind_fallback != nullptr) {
          *is_blind_fallback = true;
        }
        const double base = stats.Distinct() == 0
                                ? 0.0
                                : 1.0 / std::sqrt(Dbl(stats.Distinct()));
        match = nn * std::clamp(base, 0.05, 0.25);
      }
    } else {
      if (is_blind_fallback != nullptr) {
        *is_blind_fallback = true;
      }
      const double base =
          stats.Distinct() == 0 ? 0.0 : 1.0 / std::sqrt(Dbl(stats.Distinct()));
      match = nn * std::clamp(base, 0.05, 0.25);
    }
    const double count =
        op == BinaryOperation::kLike ? match : std::max(0.0, nn - match);
    return ClampProbability(floor_if_oor(count) / Dbl(rows));
  }
  return 1.0;
}

struct AtomicColumnPredicate {
  int column{-1};
  BinaryOperation operation{BinaryOperation::kEquals};
  Value value;
};

std::optional<Value> TryExtractConstantLiteral(const Expression& expr,
                                               int depth = 0) {
  if (!expr || depth > 16) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    return expr->AsConstantValue().GetValue();
  }
  if (expr->Type() == TypeTag::kArrayExp) {
    if (!expr->TouchedColumns().empty() ||
        !expr->IsSafeForSampleEval(16 - depth)) {
      return std::nullopt;
    }
    StatusOr<Value> val = expr->TryEvaluate(Row(), Schema());
    // TryEvaluate defaults untyped empty `[]` to INT64, so inspect ToString()
    // (avoids including expression/array_expression.hpp across the layer edge)
    // to reject only untyped `ARRAY<>[]` and allow typed empty `ARRAY<T>[]`.
    if (!val.HasValue() || val.Value().type != ValueType::kArray ||
        (val.Value().ArrayElements().empty() &&
         expr->ToString() == "ARRAY<>[]")) {
      return std::nullopt;
    }
    return val.MoveValue();
  }
  return std::nullopt;
}

std::optional<AtomicColumnPredicate> ExtractAtomicPredicate(
    const Schema& schema, const Expression& expr) {
  if (!expr || expr->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& b = expr->AsBinaryExpression();
  if (b.Left()->Type() == TypeTag::kColumnValue) {
    if (const std::optional<Value> rhs_val =
            TryExtractConstantLiteral(b.Right())) {
      const int col =
          ResolveColumn(schema, b.Left()->AsColumnValue().GetColumnName());
      return AtomicColumnPredicate{
          .column = col,
          .operation = b.Op(),
          .value = NormalizePredicateLiteralForColumn(schema, col, *rhs_val)};
    }
  }
  // Only flip symmetric/reversible relational comparisons; never rewrite
  // `'foo%' LIKE col` into `col LIKE 'foo%'`.
  if (b.Right()->Type() == TypeTag::kColumnValue && IsRelationalOp(b.Op())) {
    if (const std::optional<Value> lhs_val =
            TryExtractConstantLiteral(b.Left())) {
      const int col =
          ResolveColumn(schema, b.Right()->AsColumnValue().GetColumnName());
      return AtomicColumnPredicate{
          .column = col,
          .operation = ReverseComparison(b.Op()),
          .value = NormalizePredicateLiteralForColumn(schema, col, *lhs_val)};
    }
  }
  return std::nullopt;
}

std::optional<bool> ValueSatisfies(const Value& value, BinaryOperation op,
                                   const Value& boundary, Collation coll) {
  if (value.IsNull() || boundary.IsNull()) {
    return false;
  }
  const bool is_like =
      op == BinaryOperation::kLike || op == BinaryOperation::kNotLike;
  if (is_like) {
    if ((value.type != ValueType::kVarChar &&
         value.type != ValueType::kBytes) ||
        boundary.type != value.type) {
      return false;
    }
  } else if (!IsRelationalOp(op)) {
    return std::nullopt;
  }
  Value lhs = value;
  Value rhs = boundary;
  if (coll != Collation::kNone && lhs.type == ValueType::kVarChar &&
      rhs.type == ValueType::kVarChar && !lhs.IsJson() && !rhs.IsJson()) {
    if (CollationOf(lhs) == Collation::kNone) {
      lhs = ApplyCollation(lhs, coll);
    }
    if (CollationOf(rhs) == Collation::kNone) {
      rhs = ApplyCollation(rhs, coll);
    }
  }
  StatusOr<Value> res = TryEvaluateBinary(op, lhs, rhs);
  if (!res.HasValue()) {
    return std::nullopt;
  }
  if (res.Value().IsNull()) {
    return false;
  }
  return res.Value().Truthy();
}

std::optional<double> ExtractNumericConstant(const Expression& expr) {
  if (!expr || !expr->TouchedColumns().empty()) {
    return std::nullopt;
  }
  StatusOr<Value> val_or = expr->TryEvaluate(Row(), Schema());
  if (!val_or.HasValue() || val_or.Value().IsNull()) {
    return std::nullopt;
  }
  const Value& val = val_or.Value();
  if (val.type == ValueType::kDouble) {
    return std::isnan(val.value.double_value)
               ? std::nullopt
               : std::optional<double>(val.value.double_value);
  }
  if (val.type == ValueType::kInt64) {
    return val.IsUnsigned() ? Dbl(U64(val.value.int_value))
                            : Dbl(val.value.int_value);
  }
  return val.type == ValueType::kNumeric
             ? std::optional<double>(val.AsNumeric().ToDouble())
             : std::nullopt;
}

std::vector<std::string_view> SplitTopLevelArgs(std::string_view text) {
  std::vector<std::string_view> args;
  int paren = 0, bracket = 0;
  bool in_quotes = false, escaped = false;
  size_t start = 0;
  for (size_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    if (in_quotes) {
      in_quotes = escaped || c != '"';
      escaped = !escaped && c == '\\';
      continue;
    }
    if (c == '"') {
      in_quotes = true;
    } else if (c == '(' || c == ')') {
      paren += (c == '(' ? 1 : -1);
      if (paren < 0) {
        return {};
      }
    } else if (c == '[' || c == ']') {
      bracket += (c == '[' ? 1 : -1);
      if (bracket < 0) {
        return {};
      }
    } else if (c == ',' && paren == 0 && bracket == 0) {
      args.push_back(TrimAsciiWhitespace(text.substr(start, i - start)));
      start = i + 1;
    }
  }
  if (in_quotes || paren != 0 || bracket != 0) {
    return {};
  }
  args.push_back(TrimAsciiWhitespace(text.substr(start)));
  return args;
}

bool ParseQueryVectorArg(std::string_view arg, uint16_t expected_dim,
                         std::vector<float>* out_vec) {
  auto parse_bracket = [&](std::string_view text) {
    std::string payload;
    uint16_t dim = 0;
    return ParseVectorText(text, expected_dim, &payload) == Status::kSuccess &&
           DecodeVectorPayload(payload, &dim, out_vec) == Status::kSuccess &&
           dim == expected_dim;
  };
  arg = TrimAsciiWhitespace(arg);
  if (arg.size() >= 2 && arg.front() == '[' && arg.back() == ']') {
    return parse_bracket(arg);
  }
  for (std::string_view p : {"__cast_vector(", "__safe_cast_vector("}) {
    if (arg.starts_with(p) && arg.ends_with(")")) {
      arg.remove_prefix(p.size());
      arg.remove_suffix(1);
      const auto args = SplitTopLevelArgs(arg);
      uint64_t parsed_dim = 0;
      if (args.size() != 2) {
        return false;
      }
      const auto [ptr, ec] = std::from_chars(
          args[1].data(), args[1].data() + args[1].size(), parsed_dim);
      if (ec != std::errc() || ptr != args[1].data() + args[1].size() ||
          parsed_dim != expected_dim) {
        return false;
      }
      const std::string_view v = args[0];
      if (v.size() >= 2 && v.front() == '[' && v.back() == ']') {
        return parse_bracket(v);
      }
      if (v.size() < 2 || v.front() != '"' || v.back() != '"') {
        return false;
      }
      std::string unquoted;
      unquoted.reserve(v.size() - 2);
      bool escaped = false;
      for (size_t i = 1; i + 1 < v.size(); ++i) {
        if (!escaped && v[i] == '\\') {
          escaped = true;
        } else {
          unquoted.push_back(v[i]);
          escaped = false;
        }
      }
      return !escaped && parse_bracket(unquoted);
    }
  }
  return false;
}

struct CosineDistanceBound {
  const VectorColumnStatistics* stats{nullptr};
  int column{-1};
  std::vector<float> query;
  bool is_upper_bound{false};
  bool is_strict{false};
  double threshold{0.0};
};

std::optional<CosineDistanceBound> ExtractCosineDistanceBound(
    const TableStatistics& table, const Schema& schema,
    const Expression& expr) {
  if (!expr || expr->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& b = expr->AsBinaryExpression();
  const std::array<
      std::tuple<const Expression&, BinaryOperation, const Expression&>, 2>
      sides{{{b.Left(), b.Op(), b.Right()},
             {b.Right(), ReverseComparison(b.Op()), b.Left()}}};
  for (const auto& [fn_expr, op, thr_expr] : sides) {
    bool is_upper = false, inc = false;
    if (!DecodeRangeOp(op, &is_upper, &inc) || !fn_expr ||
        fn_expr->Type() != TypeTag::kFunctionCallExp) {
      continue;
    }
    const auto threshold = ExtractNumericConstant(thr_expr);
    const auto touched = fn_expr->TouchedColumns();
    if (!threshold || touched.size() != 1) {
      continue;
    }
    const ColumnName& col_name = *touched.begin();
    const int offset = ResolveStatsColumn(table, schema, col_name);
    if (offset < 0) {
      continue;
    }
    const auto& vs_opt =
        table.Column(static_cast<size_t>(offset)).VectorStats();
    if (!vs_opt.has_value()) {
      continue;
    }
    const VectorColumnStatistics& vs = *vs_opt;
    const std::string printed = fn_expr->ToString();
    constexpr std::string_view kPrefix = "cosine_distance(";
    if (!printed.starts_with(kPrefix) || !printed.ends_with(")")) {
      continue;
    }
    std::string_view inner(printed);
    inner.remove_prefix(kPrefix.size());
    inner.remove_suffix(1);
    const auto args = SplitTopLevelArgs(inner);
    const std::string col_str = col_name.ToString();
    if (args.size() != 2 || (args[0] != col_str && args[1] != col_str)) {
      continue;
    }
    std::vector<float> q_vec;
    if (!ParseQueryVectorArg(args[0] == col_str ? args[1] : args[0], vs.dim,
                             &q_vec)) {
      continue;
    }
    return CosineDistanceBound{.stats = &vs,
                               .column = offset,
                               .query = std::move(q_vec),
                               .is_upper_bound = is_upper,
                               .is_strict = !inc,
                               .threshold = *threshold};
  }
  return std::nullopt;
}

std::optional<double> EvalCosineInterval(
    const std::optional<CosineDistanceBound>& lo,
    const std::optional<CosineDistanceBound>& hi) {
  if ((lo && std::isnan(lo->threshold)) || (hi && std::isnan(hi->threshold)) ||
      (hi && hi->is_strict && hi->threshold <= 0.0) ||
      (lo && lo->is_strict && lo->threshold >= 2.0)) {
    return 0.0;
  }
  if (lo && hi &&
      (hi->threshold < lo->threshold ||
       (hi->threshold == lo->threshold && (hi->is_strict || lo->is_strict)))) {
    return 0.0;
  }
  const CosineDistanceBound* ref = hi ? &*hi : (lo ? &*lo : nullptr);
  if (ref == nullptr) {
    return std::nullopt;
  }
  const double f_hi = ref->stats->EstimateCosineRangeSelectivity(
      ref->query, hi ? hi->threshold : 2.0);
  const double f_lo =
      lo ? lo->stats->EstimateCosineRangeSelectivity(lo->query, lo->threshold)
         : 0.0;
  if (!std::isfinite(f_hi) || !std::isfinite(f_lo)) {
    return std::nullopt;
  }
  return std::clamp(f_hi - f_lo, 0.0, 1.0);
}

bool DecodeFullJsonQuotedString(std::string_view sv, std::string* out) {
  size_t pos = 0;
  bool too_long = false;
  constexpr size_t kMaxArgStringBytes = 4096;
  return ParseJsonQuotedString(sv, &pos, out, kMaxArgStringBytes, &too_long) &&
         !too_long && pos == sv.size();
}

bool ParseFunctionCallText(std::string_view printed, std::string* fn_lower,
                           std::vector<std::string_view>* args) {
  printed = TrimAsciiWhitespace(printed);
  const size_t lparen = printed.find('(');
  if (lparen == std::string_view::npos || lparen == 0 ||
      printed.back() != ')') {
    return false;
  }
  const std::string_view raw_name = printed.substr(0, lparen);
  fn_lower->clear();
  fn_lower->reserve(raw_name.size());
  for (const char c : raw_name) {
    if ((c >= 'A' && c <= 'Z')) {
      fn_lower->push_back(static_cast<char>(c - 'A' + 'a'));
    } else if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
      fn_lower->push_back(c);
    } else {
      return false;
    }
  }
  const std::string_view inner =
      printed.substr(lparen + 1, printed.size() - lparen - 2);
  *args = SplitTopLevelArgs(inner);
  return !args->empty();
}

bool UnwrapCastText(std::string_view printed, std::string_view* inner_out,
                    bool* is_safe_cast) {
  printed = TrimAsciiWhitespace(printed);
  constexpr std::string_view kCastPrefix = "CAST(";
  constexpr std::string_view kSafeCastPrefix = "SAFE_CAST(";
  std::string_view body;
  if (printed.starts_with(kSafeCastPrefix) && printed.back() == ')') {
    *is_safe_cast = true;
    body = printed.substr(kSafeCastPrefix.size(),
                          printed.size() - kSafeCastPrefix.size() - 1);
  } else if (printed.starts_with(kCastPrefix) && printed.back() == ')') {
    *is_safe_cast = false;
    body = printed.substr(kCastPrefix.size(),
                          printed.size() - kCastPrefix.size() - 1);
  } else {
    return false;
  }
  int paren = 0;
  int bracket = 0;
  bool in_quotes = false;
  bool escaped = false;
  size_t as_pos = std::string_view::npos;
  for (size_t i = 0; i < body.size(); ++i) {
    const char c = body[i];
    if (in_quotes) {
      in_quotes = escaped || c != '"';
      escaped = !escaped && c == '\\';
      continue;
    }
    if (c == '"') {
      in_quotes = true;
    } else if (c == '(' || c == ')') {
      paren += (c == '(' ? 1 : -1);
      if (paren < 0) {
        return false;
      }
    } else if (c == '[' || c == ']') {
      bracket += (c == '[' ? 1 : -1);
      if (bracket < 0) {
        return false;
      }
    } else if (paren == 0 && bracket == 0 && i + 4 <= body.size() &&
               body.substr(i, 4) == " AS ") {
      as_pos = i;
    }
  }
  if (in_quotes || paren != 0 || bracket != 0 ||
      as_pos == std::string_view::npos) {
    return false;
  }
  *inner_out = TrimAsciiWhitespace(body.substr(0, as_pos));
  return !inner_out->empty();
}

enum class JsonTopPathKind : uint8_t {
  kUnsupported = 0,
  kRoot = 1,
  kTopKey = 2,
};

JsonTopPathKind ParseTopLevelJsonPath(std::string_view path,
                                      std::string* key_out) {
  key_out->clear();
  if (path.empty() || path[0] != '$') {
    return JsonTopPathKind::kUnsupported;
  }
  if (path.size() == 1) {
    return JsonTopPathKind::kRoot;
  }
  if (path[1] == '.') {
    const std::string_view rest = path.substr(2);
    if (rest.empty()) {
      return JsonTopPathKind::kUnsupported;
    }
    if (rest.front() == '"') {
      return DecodeFullJsonQuotedString(rest, key_out)
                 ? JsonTopPathKind::kTopKey
                 : JsonTopPathKind::kUnsupported;
    }
    for (const char c : rest) {
      if (c == '.' || c == '[' || c == ']' || c == '"' || c == '\'' ||
          c == ' ' || c == '\t' || c == '\r' || c == '\n') {
        return JsonTopPathKind::kUnsupported;
      }
    }
    key_out->assign(rest.data(), rest.size());
    return JsonTopPathKind::kTopKey;
  }
  if (path[1] == '[' && path.back() == ']') {
    const std::string_view inner = path.substr(2, path.size() - 3);
    if (inner.size() < 2) {
      return JsonTopPathKind::kUnsupported;
    }
    if (inner.front() == '"' && inner.back() == '"') {
      return DecodeFullJsonQuotedString(inner, key_out)
                 ? JsonTopPathKind::kTopKey
                 : JsonTopPathKind::kUnsupported;
    }
    if (inner.front() == '\'' && inner.back() == '\'') {
      key_out->reserve(inner.size() - 2);
      for (size_t i = 1; i + 1 < inner.size(); ++i) {
        if (inner[i] == '\\') {
          if (i + 2 >= inner.size()) {
            return JsonTopPathKind::kUnsupported;
          }
          key_out->push_back(inner[++i]);
        } else if (inner[i] == '\'') {
          return JsonTopPathKind::kUnsupported;
        } else {
          key_out->push_back(inner[i]);
        }
      }
      return JsonTopPathKind::kTopKey;
    }
  }
  return JsonTopPathKind::kUnsupported;
}

std::optional<Value> ExtractConstantArg(const Expression& expr) {
  if (!expr) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    return expr->AsConstantValue().GetValue();
  }
  if (expr->TouchedColumns().empty() && expr->IsSafeForSampleEval(8)) {
    StatusOr<Value> val = expr->TryEvaluate(Row(), Schema());
    if (val.HasValue()) {
      return val.MoveValue();
    }
  }
  return std::nullopt;
}

std::optional<size_t> JsonTypeNameIndex(std::string_view name) {
  static constexpr std::array<std::string_view, 6> kTypeNames = {
      "null", "boolean", "number", "string", "array", "object"};
  for (size_t i = 0; i < kTypeNames.size(); ++i) {
    if (name == kTypeNames[i]) {
      return i;
    }
  }
  return std::nullopt;
}

struct CompositeAccessor {
  enum class Kind : uint8_t {
    kFieldValue = 0,
    kJsonExists = 1,
    kJsonType = 2,
    kArrayLength = 3,
  };
  Kind kind{Kind::kFieldValue};
  int col{-1};
  std::string sub_id;
  double total_rows{0.0};
  double non_null_rows{0.0};
  double null_rows{0.0};
  double ndv{0.0};
  bool is_bool{false};
  bool is_safe_cast{false};
  double exists_true_rows{0.0};
  std::array<uint64_t, 6> json_type_counts{};
  const ArrayColumnStats* array_stats{nullptr};
};

std::optional<CompositeAccessor> ExtractCompositeAccessor(
    const TableStatistics& table, const Schema& schema,
    const Expression& expr) {
  if (!expr || (expr->Type() != TypeTag::kFunctionCallExp &&
                expr->Type() != TypeTag::kCastExp)) {
    return std::nullopt;
  }
  const auto touched = expr->TouchedColumns();
  if (touched.size() != 1) {
    return std::nullopt;
  }
  const ColumnName& col_name = *touched.begin();
  const int offset = ResolveStatsColumn(table, schema, col_name);
  if (offset < 0 || static_cast<size_t>(offset) >= table.Columns()) {
    return std::nullopt;
  }
  const ColumnStats& st = table.Column(static_cast<size_t>(offset));
  if (st.Unmeasured() || st.CompositeStats() == nullptr) {
    return std::nullopt;
  }
  const std::string printed = expr->ToString();
  std::string_view call_text(printed);
  bool is_cast = false;
  bool is_safe_cast = false;
  if (expr->Type() == TypeTag::kCastExp) {
    is_cast = true;
    if (!UnwrapCastText(printed, &call_text, &is_safe_cast)) {
      return std::nullopt;
    }
  }
  std::string fn_lower;
  std::vector<std::string_view> args;
  if (!ParseFunctionCallText(call_text, &fn_lower, &args) || args.empty() ||
      args[0] != col_name.ToString()) {
    return std::nullopt;
  }
  const double total_rows = Dbl(table.Rows());
  const CompositeColumnStats& comp = *st.CompositeStats();

  if (const auto* a_stats = std::get_if<ArrayColumnStats>(&comp.data)) {
    if (fn_lower != "array_length" || is_cast || args.size() != 1) {
      return std::nullopt;
    }
    const double len_span = Dbl(a_stats->max_len >= a_stats->min_len
                                    ? (a_stats->max_len - a_stats->min_len + 1U)
                                    : 1U);
    return CompositeAccessor{
        .kind = CompositeAccessor::Kind::kArrayLength,
        .col = offset,
        .sub_id = "a:len",
        .total_rows = total_rows,
        .non_null_rows = Dbl(st.NonNullCount()),
        .null_rows = Dbl(st.NullCount()),
        .ndv = std::clamp(len_span, 1.0, std::max(1.0, Dbl(st.NonNullCount()))),
        .is_bool = false,
        .is_safe_cast = false,
        .array_stats = a_stats,
    };
  }

  if (const auto* s_stats = std::get_if<StructColumnStats>(&comp.data)) {
    if ((fn_lower != "get_field" && fn_lower != "__get_field_safe") ||
        args.size() != 2) {
      return std::nullopt;
    }
    std::string field_name;
    if (!DecodeFullJsonQuotedString(args[1], &field_name)) {
      return std::nullopt;
    }
    std::optional<uint16_t> field_idx;
    const std::vector<Column>* nested = nullptr;
    if (static_cast<size_t>(offset) < schema.ColumnCount()) {
      nested = &schema.GetColumn(static_cast<size_t>(offset)).NestedColumns();
      for (size_t i = 0; i < nested->size(); ++i) {
        if (IdentifierEquals((*nested)[i].Name().name, field_name)) {
          field_idx = static_cast<uint16_t>(i);
          break;
        }
      }
    }
    if (!field_idx.has_value() && field_name.size() >= 2 &&
        (field_name[0] == 'f' || field_name[0] == 'F')) {
      uint32_t parsed_idx = 0;
      const char* beg = field_name.data() + 1;
      const char* end = field_name.data() + field_name.size();
      const auto [ptr, ec] = std::from_chars(beg, end, parsed_idx);
      if (ec == std::errc() && ptr == end &&
          parsed_idx < kMaxCompositeStructFields &&
          (nested == nullptr || nested->empty() ||
           parsed_idx < nested->size())) {
        field_idx = static_cast<uint16_t>(parsed_idx);
      }
    }
    if (!field_idx.has_value()) {
      return std::nullopt;
    }
    const auto it = std::ranges::lower_bound(s_stats->fields, *field_idx, {},
                                             &StructFieldStat::field_idx);
    if (it == s_stats->fields.end() || it->field_idx != *field_idx) {
      return std::nullopt;
    }
    const double null_rows =
        std::min(total_rows, Dbl(st.NullCount()) + Dbl(it->null_count));
    const double nn_rows = std::max(0.0, total_rows - null_rows);
    const double ndv =
        nn_rows > 0.0 ? std::clamp(Dbl(it->ndv), 1.0, nn_rows) : 0.0;
    const bool is_bool = !is_cast && nested != nullptr &&
                         *field_idx < nested->size() &&
                         (*nested)[*field_idx].IsBool();
    return CompositeAccessor{
        .kind = CompositeAccessor::Kind::kFieldValue,
        .col = offset,
        .sub_id = "s:" + std::to_string(*field_idx),
        .total_rows = total_rows,
        .non_null_rows = nn_rows,
        .null_rows = null_rows,
        .ndv = ndv,
        .is_bool = is_bool,
        .is_safe_cast = is_safe_cast,
    };
  }

  if (const auto* j_stats = std::get_if<JsonColumnStats>(&comp.data)) {
    auto lookup_json_key = [&](const std::string& key, double* present_out,
                               double* ndv_out) {
      const uint64_t obj_rows = j_stats->type_counts[5];
      if (obj_rows == 0) {
        *present_out = 0.0;
        *ndv_out = 0.0;
        return;
      }
      const auto it =
          std::ranges::lower_bound(j_stats->keys, key, {}, &JsonKeyStat::key);
      if (it != j_stats->keys.end() && it->key == key) {
        const uint64_t pc = std::min<uint64_t>(it->present_count, obj_rows);
        *present_out = Dbl(pc);
        *ndv_out = pc > 0 ? Dbl(std::clamp<uint64_t>(it->ndv, 1, pc)) : 0.0;
        return;
      }
      if (j_stats->keys.size() >= kMaxCompositeJsonKeys) {
        uint64_t min_pc = obj_rows;
        for (const JsonKeyStat& k : j_stats->keys) {
          min_pc = std::min(min_pc, k.present_count);
        }
        *present_out = std::clamp(0.5 * Dbl(min_pc), 1.0, Dbl(obj_rows));
        *ndv_out = std::clamp(std::sqrt(*present_out), 1.0, *present_out);
      } else {
        *present_out = std::min(1.0, Dbl(obj_rows));
        *ndv_out = 1.0;
      }
    };

    if (fn_lower == "json_type" && !is_cast) {
      if (args.size() == 2) {
        std::string path_str;
        std::string ignored_key;
        if (!DecodeFullJsonQuotedString(args[1], &path_str) ||
            ParseTopLevelJsonPath(path_str, &ignored_key) !=
                JsonTopPathKind::kRoot) {
          return std::nullopt;
        }
      } else if (args.size() != 1) {
        return std::nullopt;
      }
      return CompositeAccessor{
          .kind = CompositeAccessor::Kind::kJsonType,
          .col = offset,
          .sub_id = "jt:$",
          .total_rows = total_rows,
          .non_null_rows = Dbl(st.NonNullCount()),
          .null_rows = Dbl(st.NullCount()),
          .ndv = 0.0,
          .is_bool = false,
          .is_safe_cast = false,
          .exists_true_rows = 0.0,
          .json_type_counts = j_stats->type_counts,
      };
    }

    if (fn_lower == "json_exists" && !is_cast && args.size() == 2) {
      std::string path_str;
      std::string key;
      if (!DecodeFullJsonQuotedString(args[1], &path_str)) {
        return std::nullopt;
      }
      const JsonTopPathKind pk = ParseTopLevelJsonPath(path_str, &key);
      if (pk == JsonTopPathKind::kUnsupported) {
        return std::nullopt;
      }
      double true_rows = Dbl(st.NonNullCount());
      std::string sub_id = "j:$";
      if (pk == JsonTopPathKind::kTopKey) {
        double ignored_ndv = 0.0;
        lookup_json_key(key, &true_rows, &ignored_ndv);
        sub_id = "jk:" + key;
      }
      return CompositeAccessor{
          .kind = CompositeAccessor::Kind::kJsonExists,
          .col = offset,
          .sub_id = std::move(sub_id),
          .total_rows = total_rows,
          .non_null_rows = Dbl(st.NonNullCount()),
          .null_rows = Dbl(st.NullCount()),
          .ndv = 2.0,
          .is_bool = true,
          .is_safe_cast = false,
          .exists_true_rows =
              std::clamp(true_rows, 0.0, Dbl(st.NonNullCount())),
      };
    }

    const bool is_json_get_field =
        (fn_lower == "get_field" || fn_lower == "__get_field_safe") &&
        args.size() == 2;
    const bool is_json_extract =
        (fn_lower == "json_value" || fn_lower == "json_extract_scalar" ||
         fn_lower == "json_extract" || fn_lower == "json_query") &&
        (args.size() == 1 || args.size() == 2);
    if (!is_json_get_field && !is_json_extract) {
      return std::nullopt;
    }
    JsonTopPathKind pk = JsonTopPathKind::kRoot;
    std::string key;
    if (is_json_get_field) {
      if (!DecodeFullJsonQuotedString(args[1], &key)) {
        return std::nullopt;
      }
      pk = JsonTopPathKind::kTopKey;
    } else if (args.size() == 2) {
      std::string path_str;
      if (!DecodeFullJsonQuotedString(args[1], &path_str)) {
        return std::nullopt;
      }
      pk = ParseTopLevelJsonPath(path_str, &key);
      if (pk == JsonTopPathKind::kUnsupported) {
        return std::nullopt;
      }
    }
    double nn_rows = 0.0;
    double ndv = 0.0;
    std::string sub_id;
    if (pk == JsonTopPathKind::kTopKey) {
      lookup_json_key(key, &nn_rows, &ndv);
      sub_id = "jk:" + key;
    } else {
      if (fn_lower == "json_value" || fn_lower == "json_extract_scalar") {
        nn_rows = Dbl(j_stats->type_counts[1] + j_stats->type_counts[2] +
                      j_stats->type_counts[3]);
      } else if (fn_lower == "json_query") {
        nn_rows = Dbl(j_stats->type_counts[4] + j_stats->type_counts[5]);
      } else {
        nn_rows = Dbl(st.NonNullCount());
      }
      nn_rows = std::min(nn_rows, total_rows);
      ndv = nn_rows > 0.0 ? std::clamp(Dbl(st.Distinct()), 1.0, nn_rows) : 0.0;
      sub_id = "j:$";
    }
    const double null_rows = std::max(0.0, total_rows - nn_rows);
    return CompositeAccessor{
        .kind = CompositeAccessor::Kind::kFieldValue,
        .col = offset,
        .sub_id = std::move(sub_id),
        .total_rows = total_rows,
        .non_null_rows = nn_rows,
        .null_rows = null_rows,
        .ndv = ndv,
        .is_bool = false,
        .is_safe_cast = is_safe_cast,
    };
  }
  return std::nullopt;
}

std::optional<double> EstimateArrayLengthProb(const ArrayColumnStats& arr,
                                              double nn, BinaryOperation op,
                                              const Value& v) {
  if (!(nn > 0.0) || v.IsNull() || IsDoubleNaN(v)) {
    return 0.0;
  }
  const CoercedBound cb =
      CoerceBound(v, ValueType::kInt64, /*is_unsigned=*/false, op);
  if (cb.kind == CoercedBound::Kind::kAlwaysFalse) {
    return 0.0;
  }
  if (cb.kind == CoercedBound::Kind::kAllNonNull) {
    return 1.0;
  }
  if (cb.kind != CoercedBound::Kind::kValue ||
      cb.value.type != ValueType::kInt64) {
    return std::nullopt;
  }
  const double empty = std::min(nn, Dbl(arr.empty_count));
  const double ne = std::max(0.0, nn - empty);
  const double p0 = empty / nn;
  auto trunc_geom_cdf = [](double u, double s, double mu) -> double {
    if (u < 0.0) {
      return 0.0;
    }
    if (u >= s || mu <= 1e-9) {
      return 1.0;
    }
    const double q = mu / (1.0 + mu);
    const double log_q = std::log(q);
    const double z = -std::expm1((s + 1.0) * log_q);
    if (!(z > 1e-15)) {
      return (u + 1.0) / (s + 1.0);
    }
    return std::clamp((-std::expm1((u + 1.0) * log_q)) / z, 0.0, 1.0);
  };
  auto cdf = [&](int64_t x) -> double {
    if (x < 0) {
      return 0.0;
    }
    if (ne <= 0.0 || arr.max_len == 0) {
      return ne <= 0.0 ? 1.0 : p0;
    }
    if (x == 0) {
      return p0;
    }
    const uint32_t pos_min = std::max<uint32_t>(1, arr.min_len);
    const uint32_t max_len = std::max(pos_min, arr.max_len);
    if (x < static_cast<int64_t>(pos_min)) {
      return p0;
    }
    if (x >= static_cast<int64_t>(max_len)) {
      return 1.0;
    }
    const double span = Dbl(max_len - pos_min);
    const double pos_avg =
        std::clamp((arr.avg_len * nn) / ne, Dbl(pos_min), Dbl(max_len));
    const double mid = Dbl(pos_min) + (0.5 * span);
    const double p_pos =
        pos_avg <= mid ? trunc_geom_cdf(Dbl(x) - Dbl(pos_min), span,
                                        pos_avg - Dbl(pos_min))
                       : (1.0 - trunc_geom_cdf(Dbl(max_len) - Dbl(x) - 1.0,
                                               span, Dbl(max_len) - pos_avg));
    return std::clamp(p0 + ((ne / nn) * p_pos), 0.0, 1.0);
  };
  const int64_t k = cb.value.value.int_value;
  const double prev =
      k > std::numeric_limits<int64_t>::min() ? cdf(k - 1) : 0.0;
  switch (cb.op) {
    case BinaryOperation::kLessThanEquals:
      return cdf(k);
    case BinaryOperation::kLessThan:
      return prev;
    case BinaryOperation::kGreaterThan:
      return std::clamp(1.0 - cdf(k), 0.0, 1.0);
    case BinaryOperation::kGreaterThanEquals:
      return std::clamp(1.0 - prev, 0.0, 1.0);
    case BinaryOperation::kEquals:
      return std::clamp(cdf(k) - prev, 0.0, 1.0);
    case BinaryOperation::kNotEquals:
      return std::clamp(1.0 - (cdf(k) - prev), 0.0, 1.0);
    default:
      return std::nullopt;
  }
}

double EstimateCompositeFieldConstOp(const CompositeAccessor& acc,
                                     BinaryOperation op, const Value& v) {
  if (acc.total_rows <= 0.0) {
    return 0.0;
  }
  if (op == BinaryOperation::kIsDistinctFrom ||
      op == BinaryOperation::kIsNotDistinctFrom) {
    const bool is_distinct = op == BinaryOperation::kIsDistinctFrom;
    double eq_prob = 0.0;
    if (v.IsNull()) {
      eq_prob = acc.null_rows / acc.total_rows;
    } else if (acc.kind == CompositeAccessor::Kind::kJsonType) {
      if (v.type == ValueType::kVarChar) {
        if (const auto idx = JsonTypeNameIndex(v.value.varchar_value)) {
          eq_prob = Dbl(acc.json_type_counts[*idx]) / acc.total_rows;
        }
      }
    } else if (acc.kind == CompositeAccessor::Kind::kJsonExists) {
      if (v.type == ValueType::kInt64) {
        const double match =
            v.value.int_value != 0
                ? acc.exists_true_rows
                : std::max(0.0, acc.non_null_rows - acc.exists_true_rows);
        eq_prob = match / acc.total_rows;
      }
    } else if (acc.kind == CompositeAccessor::Kind::kArrayLength &&
               acc.array_stats != nullptr) {
      if (const auto p =
              EstimateArrayLengthProb(*acc.array_stats, acc.non_null_rows,
                                      BinaryOperation::kEquals, v)) {
        eq_prob = (*p * acc.non_null_rows) / acc.total_rows;
      }
    } else if (!IsDoubleNaN(v) && acc.non_null_rows > 0.0 && acc.ndv > 0.0) {
      eq_prob = (acc.non_null_rows / acc.ndv) / acc.total_rows;
    }
    return is_distinct ? ClampProbability(1.0 - eq_prob)
                       : ClampProbability(eq_prob);
  }
  if (v.IsNull() || IsDoubleNaN(v)) {
    return 0.0;
  }
  if (acc.non_null_rows <= 0.0) {
    return 0.0;
  }
  if (acc.kind == CompositeAccessor::Kind::kArrayLength &&
      acc.array_stats != nullptr) {
    if (IsRelationalOp(op)) {
      if (const auto p = EstimateArrayLengthProb(*acc.array_stats,
                                                 acc.non_null_rows, op, v)) {
        return ClampProbability((*p * acc.non_null_rows) / acc.total_rows);
      }
    }
    return ClampProbability(0.25 * (acc.non_null_rows / acc.total_rows));
  }
  if (acc.kind == CompositeAccessor::Kind::kJsonType) {
    if (op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals) {
      double match = 0.0;
      if (v.type == ValueType::kVarChar) {
        if (const auto idx = JsonTypeNameIndex(v.value.varchar_value)) {
          match = Dbl(acc.json_type_counts[*idx]);
        }
      }
      return op == BinaryOperation::kEquals
                 ? ClampProbability(match / acc.total_rows)
                 : ClampProbability(std::max(0.0, acc.non_null_rows - match) /
                                    acc.total_rows);
    }
    return ClampProbability((acc.non_null_rows / acc.total_rows) / 3.0);
  }
  if (acc.kind == CompositeAccessor::Kind::kJsonExists) {
    if (v.type != ValueType::kInt64) {
      return 0.0;
    }
    const bool want_true = v.value.int_value != 0;
    const double true_p = acc.exists_true_rows / acc.total_rows;
    const double false_p =
        std::max(0.0, acc.non_null_rows - acc.exists_true_rows) /
        acc.total_rows;
    if (op == BinaryOperation::kEquals) {
      return ClampProbability(want_true ? true_p : false_p);
    }
    if (op == BinaryOperation::kNotEquals) {
      return ClampProbability(want_true ? false_p : true_p);
    }
    if (op == BinaryOperation::kGreaterThan) {
      return want_true ? 0.0 : ClampProbability(true_p);
    }
    if (op == BinaryOperation::kLessThan) {
      return want_true ? ClampProbability(false_p) : 0.0;
    }
    if (op == BinaryOperation::kGreaterThanEquals) {
      return want_true ? ClampProbability(true_p)
                       : ClampProbability(true_p + false_p);
    }
    if (op == BinaryOperation::kLessThanEquals) {
      return want_true ? ClampProbability(true_p + false_p)
                       : ClampProbability(false_p);
    }
    return ClampProbability(true_p);
  }
  const double eq_rows = acc.ndv > 0.0 ? acc.non_null_rows / acc.ndv : 0.0;
  switch (op) {
    case BinaryOperation::kEquals:
      return ClampProbability(eq_rows / acc.total_rows);
    case BinaryOperation::kNotEquals:
      return ClampProbability(std::max(0.0, acc.non_null_rows - eq_rows) /
                              acc.total_rows);
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      return ClampProbability((acc.non_null_rows / acc.total_rows) / 3.0);
    case BinaryOperation::kLike:
    case BinaryOperation::kNotLike: {
      if (v.type != ValueType::kVarChar) {
        return 0.0;
      }
      const std::string_view pat = v.value.varchar_value;
      double match_frac = 0.0;
      if (pat == "%") {
        match_frac = 1.0;
      } else if (pat.find('%') == std::string_view::npos &&
                 pat.find('_') == std::string_view::npos &&
                 pat.find('\\') == std::string_view::npos) {
        match_frac = acc.ndv > 0.0 ? 1.0 / acc.ndv : 0.0;
      } else {
        match_frac =
            std::clamp(1.0 / std::sqrt(std::max(1.0, acc.ndv)), 0.05, 0.25);
      }
      const double nn_frac = acc.non_null_rows / acc.total_rows;
      return op == BinaryOperation::kLike
                 ? ClampProbability(nn_frac * match_frac)
                 : ClampProbability(nn_frac * (1.0 - match_frac));
    }
    default:
      return ClampProbability(0.25 * (acc.non_null_rows / acc.total_rows));
  }
}

std::optional<double> EstimateCompositeBinaryPredicate(
    const TableStatistics& table, const Schema& schema,
    const BinaryExpression& binary) {
  const BinaryOperation op = binary.Op();
  const bool reversible = IsRelationalOp(op) ||
                          op == BinaryOperation::kIsDistinctFrom ||
                          op == BinaryOperation::kIsNotDistinctFrom;
  const bool like_op =
      op == BinaryOperation::kLike || op == BinaryOperation::kNotLike;
  if (!reversible && !like_op) {
    return std::nullopt;
  }
  if (const auto acc = ExtractCompositeAccessor(table, schema, binary.Left())) {
    if (const auto c = ExtractConstantArg(binary.Right())) {
      return EstimateCompositeFieldConstOp(*acc, op, *c);
    }
  }
  if (reversible) {
    if (const auto acc =
            ExtractCompositeAccessor(table, schema, binary.Right())) {
      if (const auto c = ExtractConstantArg(binary.Left())) {
        const BinaryOperation rev = (op == BinaryOperation::kIsDistinctFrom ||
                                     op == BinaryOperation::kIsNotDistinctFrom)
                                        ? op
                                        : ReverseComparison(op);
        return EstimateCompositeFieldConstOp(*acc, rev, *c);
      }
    }
  }
  return std::nullopt;
}

std::optional<double> EstimateCompositeInPredicate(const TableStatistics& table,
                                                   const Schema& schema,
                                                   const InExpression& in) {
  const auto acc = ExtractCompositeAccessor(table, schema, in.child_);
  if (!acc) {
    return std::nullopt;
  }
  if (acc->total_rows <= 0.0 || acc->non_null_rows <= 0.0) {
    return 0.0;
  }
  std::vector<Value> cand;
  cand.reserve(in.list_.size());
  for (const Expression& item : in.list_) {
    const auto c = ExtractConstantArg(item);
    if (!c) {
      return std::nullopt;
    }
    if (c->IsNull() || IsDoubleNaN(*c)) {
      continue;
    }
    cand.push_back(*c);
  }
  const std::vector<size_t> distinct =
      FirstDistinctValueIndices(cand, Collation::kNone);
  if (distinct.empty()) {
    return 0.0;
  }
  if (acc->kind == CompositeAccessor::Kind::kArrayLength &&
      acc->array_stats != nullptr) {
    double match = 0.0;
    for (const size_t i : distinct) {
      if (const auto p =
              EstimateArrayLengthProb(*acc->array_stats, acc->non_null_rows,
                                      BinaryOperation::kEquals, cand[i])) {
        match += *p * acc->non_null_rows;
      }
    }
    return ClampProbability(std::min(match, acc->non_null_rows) /
                            acc->total_rows);
  }
  if (acc->kind == CompositeAccessor::Kind::kJsonType) {
    double match = 0.0;
    for (const size_t i : distinct) {
      if (cand[i].type == ValueType::kVarChar) {
        if (const auto idx = JsonTypeNameIndex(cand[i].value.varchar_value)) {
          match += Dbl(acc->json_type_counts[*idx]);
        }
      }
    }
    return ClampProbability(std::min(match, acc->non_null_rows) /
                            acc->total_rows);
  }
  if (acc->kind == CompositeAccessor::Kind::kJsonExists) {
    bool saw_true = false;
    bool saw_false = false;
    for (const size_t i : distinct) {
      if (cand[i].type == ValueType::kInt64) {
        if (cand[i].value.int_value != 0) {
          saw_true = true;
        } else {
          saw_false = true;
        }
      }
    }
    double match = 0.0;
    if (saw_true) {
      match += acc->exists_true_rows;
    }
    if (saw_false) {
      match += std::max(0.0, acc->non_null_rows - acc->exists_true_rows);
    }
    return ClampProbability(match / acc->total_rows);
  }
  if (acc->ndv <= 0.0) {
    return 0.0;
  }
  const double rows =
      std::min(acc->non_null_rows,
               Dbl(distinct.size()) * (acc->non_null_rows / acc->ndv));
  return ClampProbability(rows / acc->total_rows);
}

std::optional<double> CompositePredicateUnknownFrac(
    const TableStatistics& table, const Schema& schema,
    const Expression& expr) {
  if (!expr || table.Rows() == 0) {
    return std::nullopt;
  }
  if (const auto acc = ExtractCompositeAccessor(table, schema, expr)) {
    if (acc->kind == CompositeAccessor::Kind::kJsonExists || acc->is_bool) {
      return ClampProbability(acc->null_rows / acc->total_rows);
    }
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kBinaryExp) {
    const auto& b = expr->AsBinaryExpression();
    const BinaryOperation op = b.Op();
    if (!IsRelationalOp(op) && op != BinaryOperation::kLike &&
        op != BinaryOperation::kNotLike) {
      return std::nullopt;
    }
    if (const auto acc = ExtractCompositeAccessor(table, schema, b.Left())) {
      if (ExtractConstantArg(b.Right()).has_value()) {
        return ClampProbability(acc->null_rows / acc->total_rows);
      }
    }
    if (IsRelationalOp(op)) {
      if (const auto acc = ExtractCompositeAccessor(table, schema, b.Right())) {
        if (ExtractConstantArg(b.Left()).has_value()) {
          return ClampProbability(acc->null_rows / acc->total_rows);
        }
      }
    }
  }
  return std::nullopt;
}

bool IsPureAscii(std::string_view sv) noexcept {
  return std::ranges::all_of(
      sv, [](char c) { return static_cast<unsigned char>(c) < 0x80U; });
}

bool HasAsciiLetter(std::string_view sv) noexcept {
  return std::ranges::any_of(sv, [](char c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
  });
}

// Extracts mandatory ASCII literal fragments from trivial regexes (no
// alternation, groups, character classes, or backreferences) for BigramDfStats.
std::optional<std::string> ExtractTrivialRegexpBigramQuery(
    std::string_view pat) {
  if (!IsPureAscii(pat)) {
    return std::nullopt;
  }
  std::string query;
  std::string cur;
  auto flush = [&] {
    if (cur.size() >= 2) {
      query += cur;
      query.push_back(' ');
    }
    cur.clear();
  };
  auto consume_quant = [&](size_t* idx, size_t* min_rep,
                           bool* exact_rep) -> bool {
    *min_rep = 1;
    *exact_rep = true;
    if (*idx + 1 >= pat.size()) {
      return true;
    }
    const char q = pat[*idx + 1];
    bool consumed = false;
    if (q == '*' || q == '?') {
      ++(*idx);
      *min_rep = 0;
      *exact_rep = false;
      consumed = true;
    } else if (q == '+') {
      ++(*idx);
      *min_rep = 1;
      *exact_rep = false;
      consumed = true;
    } else if (q == '{') {
      size_t p = *idx + 2;
      size_t m = 0;
      const size_t m_start = p;
      while (p < pat.size() && pat[p] >= '0' && pat[p] <= '9') {
        m = std::min<size_t>(1000,
                             (m * 10) + static_cast<size_t>(pat[p] - '0'));
        ++p;
      }
      if (p == m_start || p >= pat.size()) {
        return false;
      }
      if (pat[p] == '}') {
        *min_rep = m;
        *exact_rep = true;
      } else if (pat[p] == ',') {
        ++p;
        if (p < pat.size() && pat[p] == '}') {
          *min_rep = m;
          *exact_rep = false;
        } else {
          size_t n = 0;
          const size_t n_start = p;
          while (p < pat.size() && pat[p] >= '0' && pat[p] <= '9') {
            n = std::min<size_t>(1000,
                                 (n * 10) + static_cast<size_t>(pat[p] - '0'));
            ++p;
          }
          if (p == n_start || p >= pat.size() || pat[p] != '}' || n < m) {
            return false;
          }
          *min_rep = m;
          *exact_rep = (n == m);
        }
      } else {
        return false;
      }
      *idx = p;
      consumed = true;
    }
    if (consumed && *idx + 1 < pat.size()) {
      if (pat[*idx + 1] == '?') {
        ++(*idx);
      }
      if (*idx + 1 < pat.size()) {
        const char next = pat[*idx + 1];
        if (next == '*' || next == '+' || next == '?' || next == '{') {
          return false;
        }
      }
    }
    return true;
  };
  for (size_t i = 0; i < pat.size(); ++i) {
    const char c = pat[i];
    if (c == '|' || c == '(' || c == ')' || c == '[' || c == ']' || c == '*' ||
        c == '+' || c == '?' || c == '{' || c == '}') {
      return std::nullopt;
    }
    if (c == '^' || c == '$') {
      flush();
      continue;
    }
    bool is_literal = false;
    char lit = c;
    if (c == '.') {
      is_literal = false;
    } else if (c == '\\') {
      if (i + 1 >= pat.size()) {
        return std::nullopt;
      }
      const char esc = pat[++i];
      switch (esc) {
        case '.':
        case '*':
        case '+':
        case '?':
        case '^':
        case '$':
        case '(':
        case ')':
        case '[':
        case ']':
        case '{':
        case '}':
        case '|':
        case '\\':
        case '-':
        case '/':
          is_literal = true;
          lit = esc;
          break;
        case 'd':
        case 'D':
        case 'w':
        case 'W':
        case 's':
        case 'S':
        case 'b':
        case 'B':
        case 'n':
        case 't':
        case 'r':
          is_literal = false;
          break;
        default:
          return std::nullopt;
      }
    } else {
      is_literal = true;
    }
    size_t min_rep = 1;
    bool exact_rep = true;
    if (!consume_quant(&i, &min_rep, &exact_rep)) {
      return std::nullopt;
    }
    if (!is_literal || min_rep == 0) {
      flush();
      continue;
    }
    const size_t copies = std::min<size_t>(min_rep, 2);
    cur.append(copies, lit);
    if (!exact_rep) {
      flush();
      cur.push_back(lit);
    }
  }
  flush();
  return fulltext::SplitTerms(query).empty()
             ? std::nullopt
             : std::optional<std::string>(std::move(query));
}

std::optional<Value> ParsePrintedScalarLiteral(std::string_view sv) {
  sv = TrimAsciiWhitespace(sv);
  if (sv.empty()) {
    return std::nullopt;
  }
  if (sv == "NULL") {
    return Value();
  }
  if (sv == "true" || sv == "TRUE") {
    return Value(true);
  }
  if (sv == "false" || sv == "FALSE") {
    return Value(false);
  }
  if (sv.size() >= 2 && sv.front() == '"' && sv.back() == '"') {
    std::string s;
    if (DecodeFullJsonQuotedString(sv, &s)) {
      return Value(std::move(s));
    }
    return std::nullopt;
  }
  if (sv == "nan" || sv == "NaN" || sv == "-nan" || sv == "-NaN") {
    return Value(std::numeric_limits<double>::quiet_NaN());
  }
  {
    int64_t iv = 0;
    const auto [ptr, ec] =
        std::from_chars(sv.data(), sv.data() + sv.size(), iv);
    if (ec == std::errc() && ptr == sv.data() + sv.size()) {
      return Value(iv);
    }
  }
  if (sv.front() != '-') {
    uint64_t uv = 0;
    const auto [ptr, ec] =
        std::from_chars(sv.data(), sv.data() + sv.size(), uv);
    if (ec == std::errc() && ptr == sv.data() + sv.size()) {
      return Value(static_cast<int64_t>(uv)).WithUnsigned();
    }
  }
  {
    double dv = 0.0;
    const auto [ptr, ec] =
        std::from_chars(sv.data(), sv.data() + sv.size(), dv);
    if (ec == std::errc() && ptr == sv.data() + sv.size()) {
      return Value(dv);
    }
  }
  return std::nullopt;
}

std::optional<double> EstimateScalarFunctionPredicate(
    const TableStatistics& table, const Schema& schema, const Expression& expr,
    double* unknown_frac_out = nullptr, bool negated = false) {
  if (!expr || expr->Type() != TypeTag::kFunctionCallExp) {
    return std::nullopt;
  }
  const auto touched = expr->TouchedColumns();
  if (touched.size() != 1) {
    return std::nullopt;
  }
  const ColumnName& col_name = *touched.begin();
  const int offset = ResolveStatsColumn(table, schema, col_name);
  if (offset < 0 || static_cast<size_t>(offset) >= table.Columns()) {
    return std::nullopt;
  }
  const ColumnStats& st = table.Column(static_cast<size_t>(offset));
  if (st.Unmeasured()) {
    return std::nullopt;
  }
  std::string fn_lower;
  std::vector<std::string_view> args;
  const std::string printed = expr->ToString();
  if (!ParseFunctionCallText(printed, &fn_lower, &args)) {
    return std::nullopt;
  }
  const std::string col_str = col_name.ToString();
  const double total_rows = Dbl(table.Rows());
  const double nn = Dbl(st.NonNullCount());

  if ((fn_lower == "contains_substr" || fn_lower == "regexp_contains") &&
      args.size() == 2 && args[0] == col_str &&
      st.Type() == ValueType::kVarChar && !st.IsJson()) {
    if (args[1] == "NULL") {
      if (unknown_frac_out != nullptr && total_rows > 0.0) {
        *unknown_frac_out = 1.0;
      }
      return 0.0;
    }
    if (unknown_frac_out != nullptr && total_rows > 0.0) {
      *unknown_frac_out = ClampProbability(Dbl(st.NullCount()) / total_rows);
    }
    if (total_rows <= 0.0 || nn <= 0.0) {
      return 0.0;
    }
    std::string pat;
    if (!DecodeFullJsonQuotedString(args[1], &pat)) {
      return std::nullopt;
    }
    if (pat.empty()) {
      return ClampProbability(nn / total_rows);
    }
    if (st.BigramDf() == nullptr) {
      return std::nullopt;
    }
    std::optional<std::string> query;
    if (fn_lower == "contains_substr") {
      // CONTAINS_SUBSTR uses NFKC + Unicode casefold; restrict to ASCII where
      // it matches BigramDfStats ASCII folding.
      if (!IsPureAscii(pat)) {
        return std::nullopt;
      }
      query = pat;
    } else {
      // BigramDfStats is ASCII-lowercased while REGEXP_CONTAINS is
      // case-sensitive. Keep it on the positive side as a safe upper bound,
      // but disable it under NOT whenever the pattern contains ASCII letters so
      // case folding cannot invert an upper bound into an under-estimate.
      if (negated && HasAsciiLetter(pat)) {
        return std::nullopt;
      }
      query = ExtractTrivialRegexpBigramQuery(pat);
    }
    if (!query.has_value()) {
      return std::nullopt;
    }
    const auto bigram_sel =
        st.EstimateBigramSelectivity(*query, table.IsSampled());
    if (!bigram_sel.has_value()) {
      return std::nullopt;
    }
    const double count = std::min(nn, std::max(nn * (*bigram_sel), 1.0));
    return ClampProbability(count / total_rows);
  }

  std::string_view val_arg;
  bool is_array_includes = false;
  if (fn_lower == "__quantified__" && args.size() == 4 && args[1] == col_str) {
    std::string op_str;
    std::string quant_str;
    if (!DecodeFullJsonQuotedString(args[2], &op_str) ||
        !DecodeFullJsonQuotedString(args[3], &quant_str) || op_str != "=" ||
        (quant_str != "ANY" && quant_str != "SOME")) {
      return std::nullopt;
    }
    val_arg = args[0];
  } else if (fn_lower == "array_includes" && args.size() == 2 &&
             args[0] == col_str) {
    val_arg = args[1];
    is_array_includes = true;
  } else {
    return std::nullopt;
  }
  if (st.Type() != ValueType::kArray || st.CompositeStats() == nullptr) {
    return std::nullopt;
  }
  const auto* arr = std::get_if<ArrayColumnStats>(&st.CompositeStats()->data);
  if (arr == nullptr) {
    return std::nullopt;
  }
  const auto lit_opt = ParsePrintedScalarLiteral(val_arg);
  if (!lit_opt.has_value()) {
    return std::nullopt;
  }
  if (total_rows <= 0.0) {
    return 0.0;
  }
  if (unknown_frac_out != nullptr && is_array_includes) {
    *unknown_frac_out =
        lit_opt->IsNull() ? 1.0
                          : ClampProbability(Dbl(st.NullCount()) / total_rows);
  }
  const double empty = std::min(nn, Dbl(arr->empty_count));
  const double ne = std::max(0.0, nn - empty);
  auto set_null_elem_unknown = [&](double match_rows) {
    if (unknown_frac_out == nullptr || is_array_includes || !(ne > 0.0) ||
        !(arr->avg_len > 0.0) || !(arr->elem_null_frac > 0.0)) {
      return;
    }
    const double p_has_null =
        arr->elem_null_frac >= 1.0
            ? 1.0
            : std::clamp(-std::expm1((nn * arr->avg_len / ne) *
                                     std::log1p(-arr->elem_null_frac)),
                         0.0, 1.0);
    *unknown_frac_out = ClampProbability(
        (std::max(0.0, ne - match_rows) * p_has_null) / total_rows);
  };
  if (nn <= 0.0 || lit_opt->IsNull() || IsDoubleNaN(*lit_opt)) {
    if (unknown_frac_out != nullptr && !is_array_includes && nn > 0.0) {
      if (lit_opt->IsNull()) {
        *unknown_frac_out = ClampProbability(ne / total_rows);
      } else {
        set_null_elem_unknown(0.0);
      }
    }
    return 0.0;
  }
  const double nn_elem_frac = std::clamp(1.0 - arr->elem_null_frac, 0.0, 1.0);
  const double total_nn_elems = nn * std::max(0.0, arr->avg_len) * nn_elem_frac;
  if (ne <= 0.0 || !(total_nn_elems > 0.0)) {
    set_null_elem_unknown(0.0);
    return 0.0;
  }
  const double avg_nn_per_ne = total_nn_elems / ne;
  double mcv_sum = 0.0;
  double matched_mcv_count = 0.0;
  for (const ValueFrequency& f : arr->elem_mcv) {
    if (f.count == 0 || f.truncated || IsDoubleNaN(f.value)) {
      continue;
    }
    const double fc = Dbl(f.count);
    mcv_sum += fc;
    const CoercedBound cb = CoerceBound(
        *lit_opt, f.value.type, f.value.IsUnsigned(), BinaryOperation::kEquals);
    if (cb.kind == CoercedBound::Kind::kValue) {
      const Collation c = f.value.IsCaseInsensitive()
                              ? Collation::kCaseInsensitive
                              : Collation::kNone;
      if (CompareUnderCollation(f.value, cb.value, c) == 0) {
        matched_mcv_count += fc;
      }
    }
  }
  double match_rows = 0.0;
  auto row_hit_prob = [&](double p_elem) -> double {
    if (p_elem >= 1.0) {
      return 1.0;
    }
    if (!(p_elem > 0.0)) {
      return 0.0;
    }
    return std::clamp(-std::expm1(avg_nn_per_ne * std::log1p(-p_elem)), 0.0,
                      1.0);
  };
  if (matched_mcv_count > 0.0) {
    const double p_elem =
        std::clamp(matched_mcv_count / total_nn_elems, 0.0, 1.0);
    match_rows = std::min({ne * row_hit_prob(p_elem), matched_mcv_count, ne});
  } else {
    const double rem_elems = std::max(0.0, total_nn_elems - mcv_sum);
    const double rem_ndv = arr->elem_ndv > arr->elem_mcv.size()
                               ? Dbl(arr->elem_ndv - arr->elem_mcv.size())
                               : 0.0;
    if (rem_elems > 0.0 && rem_ndv > 0.0) {
      const double p_elem =
          std::clamp((rem_elems / total_nn_elems) / rem_ndv, 0.0, 1.0);
      match_rows = std::min(ne * row_hit_prob(p_elem), ne);
    } else if (table.IsSampled()) {
      match_rows = 0.5;
    }
  }
  set_null_elem_unknown(match_rows);
  return ClampProbability(match_rows / total_rows);
}

double EstimatePredicate(const TableStatistics& table, const Schema& schema,
                         const Expression& predicate,
                         bool* is_blind_fallback = nullptr,
                         bool* oor_applied = nullptr);

struct GroupedAtom {
  AtomicColumnPredicate atom;
  Expression expr;
};

double EstimateColumnConjuncts(const TableStatistics& table,
                               const Schema& schema, int col,
                               const std::vector<GroupedAtom>& atoms,
                               bool* is_blind_fallback = nullptr,
                               bool* oor_applied = nullptr) {
  if (atoms.size() == 1) {
    return EstimatePredicate(table, schema, atoms[0].expr, is_blind_fallback,
                             oor_applied);
  }
  const ColumnStats& stats = table.Column(static_cast<size_t>(col));
  const Collation coll = CollationOf(stats.CollationId());
  auto eq_it = std::ranges::find_if(atoms, [&](const GroupedAtom& a) {
    return a.atom.operation == BinaryOperation::kEquals &&
           !HasNestedCrossCollation(stats, a.atom.value);
  });
  if (eq_it == atoms.end()) {
    eq_it = std::ranges::find_if(atoms, [](const GroupedAtom& a) {
      return a.atom.operation == BinaryOperation::kEquals;
    });
  }
  if (eq_it != atoms.end()) {
    if (eq_it->atom.value.IsNull() || IsDoubleNaN(eq_it->atom.value)) {
      return 0.0;
    }
    double sel = EstimatePredicate(table, schema, eq_it->expr,
                                   is_blind_fallback, oor_applied);
    if (sel == 0.0) {
      return 0.0;
    }
    for (const GroupedAtom& o : atoms) {
      if (&o == &(*eq_it)) {
        continue;
      }
      const std::optional<bool> sat = ValueSatisfies(
          eq_it->atom.value, o.atom.operation, o.atom.value, coll);
      if (sat.has_value()) {
        if (!*sat) {
          return 0.0;
        }
      } else {
        sel = std::min(sel, EstimatePredicate(table, schema, o.expr));
      }
    }
    return sel;
  }
  if (stats.Unmeasured()) {
    double sel = 1.0;
    bool has_lo = false, has_hi = false;
    for (const GroupedAtom& a : atoms) {
      if (a.atom.value.IsNull()) {
        return 0.0;
      }
      bool is_hi = false, inc = false;
      if (DecodeRangeOp(a.atom.operation, &is_hi, &inc)) {
        if (IsDoubleNaN(a.atom.value)) {
          return 0.0;
        }
        (is_hi ? has_hi : has_lo) = true;
      } else {
        sel = std::min(
            sel, EstimatePredicate(table, schema, a.expr, is_blind_fallback));
      }
    }
    if (has_lo || has_hi) {
      sel = std::min(sel, (has_lo && has_hi) ? 0.25 : (1.0 / 3.0));
    }
    return sel;
  }
  const bool is_unsigned =
      IsUnsignedColumn(schema, static_cast<size_t>(col), stats);
  struct CrossRangeBound {
    bool is_hi{false};
    bool inc{true};
    Value value;
  };
  std::optional<Value> lower, upper;
  bool lower_inc = true, upper_inc = true, any_range = false;
  std::vector<CrossRangeBound> cross_bounds;
  std::vector<const GroupedAtom*> non_range;
  for (const GroupedAtom& a : atoms) {
    bool is_hi = false, inc = false;
    if (!DecodeRangeOp(a.atom.operation, &is_hi, &inc)) {
      non_range.push_back(&a);
      continue;
    }
    const CoercedBound cb =
        CoerceBound(a.atom.value, stats.Type(), is_unsigned, a.atom.operation);
    if (cb.kind == CoercedBound::Kind::kAlwaysFalse) {
      return 0.0;
    }
    if (cb.kind == CoercedBound::Kind::kUnknown) {
      non_range.push_back(&a);
      continue;
    }
    any_range = true;
    if (cb.kind == CoercedBound::Kind::kAllNonNull) {
      continue;
    }
    if (!DecodeRangeOp(cb.op, &is_hi, &inc)) {
      return 0.0;
    }
    if ((stats.Type() == ValueType::kStruct ||
         stats.Type() == ValueType::kArray) &&
        HasNestedCrossCollation(stats, cb.value)) {
      cross_bounds.push_back(
          CrossRangeBound{.is_hi = is_hi, .inc = inc, .value = cb.value});
      continue;
    }
    auto& bound = is_hi ? upper : lower;
    bool& bound_inc = is_hi ? upper_inc : lower_inc;
    if (!bound) {
      bound = cb.value;
      bound_inc = inc;
    } else {
      const int cmp = CompareUnderCollation(cb.value, *bound, coll);
      if ((is_hi ? cmp < 0 : cmp > 0) || (cmp == 0 && !inc)) {
        bound = cb.value;
        bound_inc = inc;
      }
    }
  }
  std::vector<Value> neq_vals;
  std::vector<const GroupedAtom*> other_non_range;
  bool require_non_null = false;
  other_non_range.reserve(non_range.size());
  for (const GroupedAtom* o : non_range) {
    if (o->atom.operation == BinaryOperation::kNotEquals) {
      if (o->atom.value.IsNull()) {
        return 0.0;
      }
      if (IsDoubleNaN(o->atom.value)) {
        // col != NaN is TRUE for every non-null row (incl. NaN).
        require_non_null = true;
        continue;
      }
      const CoercedBound cb = CoerceBound(
          o->atom.value, stats.Type(), is_unsigned, BinaryOperation::kEquals);
      if (cb.kind == CoercedBound::Kind::kValue) {
        neq_vals.push_back(std::move(cb.value));
      } else if (cb.kind == CoercedBound::Kind::kAlwaysFalse) {
        // e.g. col != <nested NaN> or out-of-domain literal is TRUE for every
        // non-null row and UNKNOWN for NULL.
        require_non_null = true;
      } else if (cb.kind == CoercedBound::Kind::kUnknown) {
        other_non_range.push_back(o);
      }
    } else {
      other_non_range.push_back(o);
    }
  }
  double sel = 1.0;
  const double nn = Dbl(stats.NonNullCount());
  if (any_range || require_non_null || !neq_vals.empty()) {
    if (table.Rows() == 0 || stats.NonNullCount() == 0) {
      return 0.0;
    }
    if (lower && upper) {
      const int cmp = CompareUnderCollation(*upper, *lower, coll);
      if (cmp < 0 || (cmp == 0 && (!lower_inc || !upper_inc))) {
        return 0.0;
      }
    }
    const bool is_unique = IsUniqueSchemaCol(schema, static_cast<size_t>(col));
    double cnt = nn;
    if (lower || upper) {
      const double in_range =
          stats.EstimateRange(lower, lower_inc, upper, upper_inc);
      const uint64_t oor_mods = table.OorModificationCount();
      const double oor =
          oor_mods > 0 ? ExtrapolateOorRangeRows(stats, lower, lower_inc, upper,
                                                 upper_inc, oor_mods, is_unique)
                       : 0.0;
      if (oor_applied != nullptr && IsSignificantOor(in_range, oor, cnt)) {
        *oor_applied = true;
      }
      cnt = std::min(cnt, in_range + oor);
    }
    auto check_pair = [&](const Value& lo, bool lo_inc, const Value& hi,
                          bool hi_inc) -> bool {
      if (!SameNestedCollationLayout(lo, hi)) {
        return true;
      }
      const int cmp = CompareNestedPairwise(hi, lo);
      if (cmp < 0 || (cmp == 0 && (!lo_inc || !hi_inc))) {
        return false;
      }
      cnt = std::min(cnt, stats.EstimateRange(lo, lo_inc, hi, hi_inc));
      return true;
    };
    for (const CrossRangeBound& cb : cross_bounds) {
      if (cb.is_hi) {
        cnt = std::min(
            cnt, stats.EstimateRange(std::nullopt, false, cb.value, cb.inc));
        if (lower && !check_pair(*lower, lower_inc, cb.value, cb.inc)) {
          return 0.0;
        }
      } else {
        cnt = std::min(
            cnt, stats.EstimateRange(cb.value, cb.inc, std::nullopt, false));
        if (upper && !check_pair(cb.value, cb.inc, *upper, upper_inc)) {
          return 0.0;
        }
      }
    }
    for (const CrossRangeBound& lo_cb : cross_bounds) {
      if (lo_cb.is_hi) {
        continue;
      }
      for (const CrossRangeBound& hi_cb : cross_bounds) {
        if (!hi_cb.is_hi) {
          continue;
        }
        if (!check_pair(lo_cb.value, lo_cb.inc, hi_cb.value, hi_cb.inc)) {
          return 0.0;
        }
      }
    }
    const std::vector<size_t> distinct_neq =
        FirstDistinctNestedIndices(stats, neq_vals, coll);
    bool subtracted_any = false;
    double mismatch_scale = 1.0;
    const bool is_nested =
        stats.Type() == ValueType::kStruct || stats.Type() == ValueType::kArray;
    for (const size_t idx : distinct_neq) {
      const Value& nv = neq_vals[idx];
      const bool nv_cross = HasNestedCrossCollation(stats, nv);
      if (lower.has_value()) {
        const int cl = nv_cross ? CompareNestedPairwise(nv, *lower)
                                : CompareUnderCollation(nv, *lower, coll);
        if (cl < 0 || (cl == 0 && !lower_inc)) {
          continue;
        }
      }
      if (upper.has_value()) {
        const int cu = nv_cross ? CompareNestedPairwise(nv, *upper)
                                : CompareUnderCollation(nv, *upper, coll);
        if (cu > 0 || (cu == 0 && !upper_inc)) {
          continue;
        }
      }
      bool inside_cross = true;
      for (const CrossRangeBound& cb : cross_bounds) {
        const int c = CompareNestedPairwise(nv, cb.value);
        if (cb.is_hi ? (c > 0 || (c == 0 && !cb.inc))
                     : (c < 0 || (c == 0 && !cb.inc))) {
          inside_cross = false;
          break;
        }
      }
      if (!inside_cross) {
        continue;
      }
      const bool layout_mismatch =
          any_range && is_nested &&
          ((lower.has_value() && !SameNestedCollationLayout(nv, *lower)) ||
           (upper.has_value() && !SameNestedCollationLayout(nv, *upper)) ||
           std::ranges::any_of(cross_bounds, [&](const CrossRangeBound& cb) {
             return !SameNestedCollationLayout(nv, cb.value);
           }));
      const double eq = stats.EstimateEqual(nv);
      if (layout_mismatch) {
        mismatch_scale *= std::clamp(1.0 - (eq / nn), 0.0, 1.0);
      } else {
        cnt -= eq;
        subtracted_any = true;
      }
    }
    cnt = std::max(0.0, cnt) * mismatch_scale;
    const bool provably_exhausted = !any_range && subtracted_any &&
                                    cnt == 0.0 && !stats.HasTruncatedValues() &&
                                    distinct_neq.size() >= stats.Distinct();
    if (!provably_exhausted && cnt < 1.0) {
      cnt = std::min(1.0, nn);
    }
    sel = ClampProbability(cnt / Dbl(table.Rows()));
  }
  for (const GroupedAtom* o : other_non_range) {
    sel = std::min(
        sel, EstimatePredicate(table, schema, o->expr, is_blind_fallback));
  }
  return sel;
}

struct ExprAtomicPredicate {
  std::string canonical_key;
  const ColumnStats* stats{nullptr};
  BinaryOperation operation{BinaryOperation::kEquals};
  Value value;
};

BinaryOperation FlipExprComparison(BinaryOperation op) noexcept {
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
}

std::optional<ExprAtomicPredicate> ExtractExprAtomicPredicate(
    const TableStatistics& table, const Schema& schema,
    const Expression& predicate) {
  if (!predicate || predicate->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& bin = predicate->AsBinaryExpression();
  const BinaryOperation op = bin.Op();
  if (!IsRelationalOp(op) && op != BinaryOperation::kLike &&
      op != BinaryOperation::kNotLike &&
      op != BinaryOperation::kIsDistinctFrom &&
      op != BinaryOperation::kIsNotDistinctFrom) {
    return std::nullopt;
  }
  auto try_side =
      [&](const Expression& lhs, const Expression& rhs,
          BinaryOperation eff_op) -> std::optional<ExprAtomicPredicate> {
    if (!lhs || !rhs || lhs->Type() == TypeTag::kColumnValue ||
        lhs->Type() == TypeTag::kConstantValue ||
        (lhs->Type() == TypeTag::kArrayExp && lhs->TouchedColumns().empty())) {
      return std::nullopt;
    }
    const std::optional<Value> rhs_val = TryExtractConstantLiteral(rhs);
    if (!rhs_val.has_value()) {
      return std::nullopt;
    }
    const ColumnStats* es = table.FindExpressionStats(schema, lhs);
    if (es == nullptr) {
      return std::nullopt;
    }
    auto key = TableStatistics::CanonicalizeExpressionKey(schema, lhs);
    if (!key.has_value()) {
      return std::nullopt;
    }
    return ExprAtomicPredicate{
        .canonical_key = std::move(*key),
        .stats = es,
        .operation = eff_op,
        .value = NormalizeNestedLiteralForStats(*es, *rhs_val)};
  };
  if (auto r = try_side(bin.Left(), bin.Right(), op)) {
    return r;
  }
  if (op != BinaryOperation::kLike && op != BinaryOperation::kNotLike) {
    return try_side(bin.Right(), bin.Left(), FlipExprComparison(op));
  }
  return std::nullopt;
}

double EstimateExprGroupedRange(const TableStatistics& table,
                                const ColumnStats& st,
                                const std::vector<ExprAtomicPredicate>& atoms,
                                bool* is_blind_fallback,
                                bool* oor_applied = nullptr) {
  if (table.Rows() == 0 || st.Unmeasured()) {
    return 0.0;
  }
  const Collation coll = CollationOf(st.CollationId());
  std::optional<Value> lower;
  bool lower_inc = false;
  std::optional<Value> upper;
  bool upper_inc = false;
  bool has_range = false;
  double other_sel = 1.0;
  for (const ExprAtomicPredicate& a : atoms) {
    if (a.value.IsNull()) {
      if (a.operation == BinaryOperation::kIsNotDistinctFrom) {
        other_sel *= ClampProbability(Dbl(st.NullCount()) / Dbl(table.Rows()));
        continue;
      }
      if (a.operation == BinaryOperation::kIsDistinctFrom) {
        other_sel *=
            ClampProbability(1.0 - (Dbl(st.NullCount()) / Dbl(table.Rows())));
        continue;
      }
      return 0.0;
    }
    if (a.operation == BinaryOperation::kEquals ||
        a.operation == BinaryOperation::kGreaterThan ||
        a.operation == BinaryOperation::kGreaterThanEquals ||
        a.operation == BinaryOperation::kLessThan ||
        a.operation == BinaryOperation::kLessThanEquals) {
      const CoercedBound cb =
          CoerceBound(a.value, st.Type(), st.IsUnsigned(), a.operation);
      if (cb.kind == CoercedBound::Kind::kAlwaysFalse) {
        return 0.0;
      }
      if (cb.kind == CoercedBound::Kind::kAllNonNull) {
        other_sel *=
            ClampProbability(Dbl(st.NonNullCount()) / Dbl(table.Rows()));
        continue;
      }
      if (cb.kind == CoercedBound::Kind::kValue) {
        has_range = true;
        const auto apply_lo = [&](const Value& v, bool inc) {
          if (!lower) {
            lower = v;
            lower_inc = inc;
          } else {
            const int cmp = CompareUnderCollation(v, *lower, coll);
            if (cmp > 0 || (cmp == 0 && !inc)) {
              lower = v;
              lower_inc = inc;
            }
          }
        };
        const auto apply_hi = [&](const Value& v, bool inc) {
          if (!upper) {
            upper = v;
            upper_inc = inc;
          } else {
            const int cmp = CompareUnderCollation(v, *upper, coll);
            if (cmp < 0 || (cmp == 0 && !inc)) {
              upper = v;
              upper_inc = inc;
            }
          }
        };
        if (cb.op == BinaryOperation::kEquals) {
          apply_lo(cb.value, true);
          apply_hi(cb.value, true);
        } else if (cb.op == BinaryOperation::kGreaterThan) {
          apply_lo(cb.value, false);
        } else if (cb.op == BinaryOperation::kGreaterThanEquals) {
          apply_lo(cb.value, true);
        } else if (cb.op == BinaryOperation::kLessThan) {
          apply_hi(cb.value, false);
        } else if (cb.op == BinaryOperation::kLessThanEquals) {
          apply_hi(cb.value, true);
        }
        continue;
      }
    }
    other_sel *= ColumnConstantSelectivity(
        st, table.Rows(), a.operation, a.value, is_blind_fallback,
        /*apply_oor_floor=*/true, st.IsUnsigned(), table.IsSampled(),
        table.OorModificationCount(), false, oor_applied);
  }
  if (!has_range) {
    return ClampProbability(other_sel);
  }
  if (lower && upper) {
    const int cmp = CompareUnderCollation(*lower, *upper, coll);
    if (cmp > 0 || (cmp == 0 && (!lower_inc || !upper_inc))) {
      return 0.0;
    }
    if (cmp == 0 && lower_inc && upper_inc) {
      const double eq_sel = ColumnConstantSelectivity(
          st, table.Rows(), BinaryOperation::kEquals, *lower, is_blind_fallback,
          /*apply_oor_floor=*/true, st.IsUnsigned(), table.IsSampled(),
          table.OorModificationCount(), false, oor_applied);
      return ClampProbability(eq_sel * other_sel);
    }
  }
  const double nn = Dbl(st.NonNullCount());
  const double in_range = st.EstimateRange(lower, lower_inc, upper, upper_inc);
  const uint64_t oor_mods = table.OorModificationCount();
  const double oor = oor_mods > 0
                         ? ExtrapolateOorRangeRows(st, lower, lower_inc, upper,
                                                   upper_inc, oor_mods, false)
                         : 0.0;
  if (oor_applied != nullptr && IsSignificantOor(in_range, oor, nn)) {
    *oor_applied = true;
  }
  const double cnt = std::min(nn, in_range + oor);
  double range_sel = cnt / Dbl(table.Rows());
  if (st.NonNullCount() > 0 && cnt > 0.0 &&
      range_sel < 1.0 / Dbl(table.Rows())) {
    range_sel = 1.0 / Dbl(table.Rows());
  }
  return ClampProbability(range_sel * other_sel);
}

bool IsSingleCoveredExprPred(const TableStatistics& table, const Schema& schema,
                             const Expression& predicate) {
  if (!predicate || table.ExtendedStats() == nullptr) {
    return false;
  }
  std::string matched_key;
  auto match_key = [&](const Expression& e) -> bool {
    if (!e || e->Type() == TypeTag::kColumnValue ||
        e->Type() == TypeTag::kConstantValue ||
        table.FindExpressionStats(schema, e) == nullptr) {
      return false;
    }
    auto k = TableStatistics::CanonicalizeExpressionKey(schema, e);
    if (!k.has_value()) {
      return false;
    }
    if (matched_key.empty()) {
      matched_key = std::move(*k);
      return true;
    }
    return matched_key == *k;
  };
  auto check = [&](const auto& self, const Expression& e, int depth) -> bool {
    if (!e || depth > 16) {
      return false;
    }
    if (e->Type() == TypeTag::kUnaryExp) {
      const auto& u = e->AsUnaryExpression();
      if (u.Op() == UnaryOperation::kIsNull ||
          u.Op() == UnaryOperation::kIsNotNull) {
        return match_key(u.Child());
      }
      if (u.Op() == UnaryOperation::kNot) {
        return self(self, u.Child(), depth + 1);
      }
      return false;
    }
    if (e->Type() == TypeTag::kInExp) {
      const auto& in = e->AsInExpression();
      if (!match_key(in.child_)) {
        return false;
      }
      return std::ranges::all_of(in.list_, [](const Expression& it) {
        return TryExtractConstantLiteral(it).has_value();
      });
    }
    if (e->Type() == TypeTag::kBinaryExp) {
      const auto& b = e->AsBinaryExpression();
      if (b.Op() == BinaryOperation::kAnd) {
        return self(self, b.Left(), depth + 1) &&
               self(self, b.Right(), depth + 1);
      }
      if (const auto ea = ExtractExprAtomicPredicate(table, schema, e)) {
        if (matched_key.empty()) {
          matched_key = ea->canonical_key;
          return true;
        }
        return matched_key == ea->canonical_key;
      }
      return false;
    }
    return false;
  };
  return check(check, predicate, 0) && !matched_key.empty();
}

double EstimateAndPredicate(const TableStatistics& table, const Schema& schema,
                            const BinaryExpression& binary,
                            bool* is_blind_fallback = nullptr,
                            bool* oor_applied = nullptr) {
  std::vector<Expression> unique, stack{binary.Right(), binary.Left()};
  std::vector<std::string> seen;
  while (!stack.empty()) {
    Expression cur = std::move(stack.back());
    stack.pop_back();
    if (cur && cur->Type() == TypeTag::kBinaryExp &&
        cur->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
      const auto& b = cur->AsBinaryExpression();
      stack.push_back(b.Right());
      stack.push_back(b.Left());
    } else {
      std::string text = cur ? cur->ToString() : std::string{};
      if (std::ranges::find(seen, text) == seen.end()) {
        seen.push_back(std::move(text));
        unique.push_back(std::move(cur));
      }
    }
  }
  if (unique.size() == 1) {
    return EstimatePredicate(table, schema, unique.front(), is_blind_fallback,
                             oor_applied);
  }
  struct ColGroupEntry {
    int col{-1};
    std::vector<GroupedAtom> atoms;
    std::vector<Expression> in_exprs;
  };
  std::vector<ColGroupEntry> col_groups;
  auto find_or_add_group = [&](int col) -> ColGroupEntry& {
    auto it = std::ranges::find_if(
        col_groups, [&](const ColGroupEntry& g) { return g.col == col; });
    if (it == col_groups.end()) {
      col_groups.push_back(
          ColGroupEntry{.col = col, .atoms = {}, .in_exprs = {}});
      return col_groups.back();
    }
    return *it;
  };
  std::vector<std::pair<CosineDistanceBound, Expression>> cos_conjs;
  struct ExprGroupEntry {
    std::string key;
    const ColumnStats* stats{nullptr};
    std::vector<ExprAtomicPredicate> atoms;
  };
  std::vector<ExprGroupEntry> expr_groups;
  auto find_or_add_expr_group = [&](const std::string& key,
                                    const ColumnStats* st) -> ExprGroupEntry& {
    auto it = std::ranges::find_if(
        expr_groups, [&](const ExprGroupEntry& g) { return g.key == key; });
    if (it == expr_groups.end()) {
      expr_groups.push_back(
          ExprGroupEntry{.key = key, .stats = st, .atoms = {}});
      return expr_groups.back();
    }
    return *it;
  };
  std::vector<Expression> others;
  for (const Expression& conj : unique) {
    if (auto atom = ExtractAtomicPredicate(schema, conj);
        atom && atom->column >= 0 &&
        static_cast<size_t>(atom->column) < table.Columns()) {
      find_or_add_group(atom->column)
          .atoms.push_back(GroupedAtom{.atom = std::move(*atom), .expr = conj});
    } else if (conj && conj->Type() == TypeTag::kInExp &&
               conj->AsInExpression().child_ &&
               conj->AsInExpression().child_->Type() == TypeTag::kColumnValue) {
      const int off = ResolveStatsColumn(
          table, schema,
          conj->AsInExpression().child_->AsColumnValue().GetColumnName());
      if (off >= 0) {
        find_or_add_group(off).in_exprs.push_back(conj);
      } else {
        others.push_back(conj);
      }
    } else if (auto eatom = ExtractExprAtomicPredicate(table, schema, conj)) {
      find_or_add_expr_group(eatom->canonical_key, eatom->stats)
          .atoms.push_back(std::move(*eatom));
    } else if (auto cos = ExtractCosineDistanceBound(table, schema, conj)) {
      cos_conjs.emplace_back(std::move(*cos), conj);
    } else {
      others.push_back(conj);
    }
  }
  double total = 1.0;
  double pk_eq_sel = 1.0;
  bool has_pk_eq = false;
  std::string_view pk_schema;
  bool single_table_schema = true;
  std::string_view first_schema;
  struct ColSelEntry {
    size_t col{0};
    double sel{1.0};
    bool is_eq_or_in{false};
    std::optional<Value> eq_val;
  };
  std::vector<ColSelEntry> non_pk_col_sels;
  non_pk_col_sels.reserve(col_groups.size());
  // Detect x IS NULL AND (x IS NOT NULL | null-rejecting predicate on x), and
  // drop redundant x IS NOT NULL when a null-rejecting predicate on x already
  // exists in col_groups so selectivity is not double-multiplied.
  {
    std::vector<uint8_t> null_state(table.Columns(), 0);  // 1=null, 2=non-null
    std::vector<uint8_t> null_rejected_by_group(table.Columns(), 0);
    auto mark = [&](int off, uint8_t bit) -> bool {
      if (off < 0 || static_cast<size_t>(off) >= null_state.size()) {
        return true;
      }
      uint8_t& st = null_state[static_cast<size_t>(off)];
      st |= bit;
      return st != 3U;
    };
    for (const ColGroupEntry& grp : col_groups) {
      if (!grp.in_exprs.empty()) {
        if (!mark(grp.col, 2U)) {
          return 0.0;
        }
        null_rejected_by_group[static_cast<size_t>(grp.col)] = 1;
      }
      for (const GroupedAtom& ga : grp.atoms) {
        if (IsRelationalOp(ga.atom.operation) ||
            ga.atom.operation == BinaryOperation::kLike ||
            ga.atom.operation == BinaryOperation::kNotLike) {
          if (!mark(grp.col, 2U)) {
            return 0.0;
          }
          null_rejected_by_group[static_cast<size_t>(grp.col)] = 1;
        }
      }
    }
    for (const Expression& other : others) {
      if (!other || other->Type() != TypeTag::kUnaryExp) {
        continue;
      }
      const auto& u = other->AsUnaryExpression();
      if ((u.Op() == UnaryOperation::kIsNull ||
           u.Op() == UnaryOperation::kIsNotNull) &&
          u.Child() && u.Child()->Type() == TypeTag::kColumnValue) {
        const int off = ResolveStatsColumn(
            table, schema, u.Child()->AsColumnValue().GetColumnName());
        if (!mark(off, u.Op() == UnaryOperation::kIsNull ? 1U : 2U)) {
          return 0.0;
        }
      }
    }
    std::erase_if(others, [&](const Expression& other) {
      if (!other || other->Type() != TypeTag::kUnaryExp) {
        return false;
      }
      const auto& u = other->AsUnaryExpression();
      if (u.Op() != UnaryOperation::kIsNotNull || !u.Child() ||
          u.Child()->Type() != TypeTag::kColumnValue) {
        return false;
      }
      const int off = ResolveStatsColumn(
          table, schema, u.Child()->AsColumnValue().GetColumnName());
      return off >= 0 && null_rejected_by_group[static_cast<size_t>(off)] != 0;
    });
    // Also detect IS NULL contradictions and drop redundant IS NOT NULL /
    // JSON_EXISTS predicates on the same composite struct field or JSON key
    // when a stricter null-rejecting value predicate is already present.
    std::unordered_map<std::string, uint8_t> comp_null_state;
    std::unordered_set<std::string> comp_value_pred;
    auto comp_key = [](const CompositeAccessor& acc) {
      return std::to_string(acc.col) + ":" + acc.sub_id;
    };
    auto mark_comp = [&](const CompositeAccessor& acc, uint8_t bit) -> bool {
      uint8_t& st = comp_null_state[comp_key(acc)];
      st |= bit;
      return st != 3U;
    };
    for (const Expression& other : others) {
      if (!other) {
        continue;
      }
      if (other->Type() == TypeTag::kUnaryExp) {
        const auto& u = other->AsUnaryExpression();
        if (u.Op() == UnaryOperation::kIsNull ||
            u.Op() == UnaryOperation::kIsNotNull) {
          if (const auto acc =
                  ExtractCompositeAccessor(table, schema, u.Child());
              acc && acc->kind == CompositeAccessor::Kind::kFieldValue &&
              !acc->is_safe_cast) {
            if (!mark_comp(*acc, u.Op() == UnaryOperation::kIsNull ? 1U : 2U)) {
              return 0.0;
            }
          }
        }
      } else if (other->Type() == TypeTag::kInExp) {
        if (const auto acc = ExtractCompositeAccessor(
                table, schema, other->AsInExpression().child_);
            acc && acc->kind == CompositeAccessor::Kind::kFieldValue) {
          if (!mark_comp(*acc, 2U)) {
            return 0.0;
          }
          comp_value_pred.insert(comp_key(*acc));
        }
      } else if (other->Type() == TypeTag::kBinaryExp) {
        const auto& b = other->AsBinaryExpression();
        if (IsRelationalOp(b.Op()) || b.Op() == BinaryOperation::kLike ||
            b.Op() == BinaryOperation::kNotLike) {
          auto acc = ExtractCompositeAccessor(table, schema, b.Left());
          if (!acc && IsRelationalOp(b.Op())) {
            acc = ExtractCompositeAccessor(table, schema, b.Right());
          }
          if (acc && acc->kind == CompositeAccessor::Kind::kFieldValue) {
            if (!mark_comp(*acc, 2U)) {
              return 0.0;
            }
            comp_value_pred.insert(comp_key(*acc));
          }
        }
      } else if (const auto acc =
                     ExtractCompositeAccessor(table, schema, other);
                 acc && acc->kind == CompositeAccessor::Kind::kJsonExists) {
        if (!mark_comp(*acc, 2U)) {
          return 0.0;
        }
      }
    }
    if (!comp_value_pred.empty()) {
      std::erase_if(others, [&](const Expression& other) {
        if (!other) {
          return false;
        }
        if (other->Type() == TypeTag::kUnaryExp &&
            other->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull) {
          if (const auto acc = ExtractCompositeAccessor(
                  table, schema, other->AsUnaryExpression().Child());
              acc && acc->kind == CompositeAccessor::Kind::kFieldValue &&
              !acc->is_safe_cast) {
            return comp_value_pred.contains(comp_key(*acc));
          }
        }
        if (const auto acc = ExtractCompositeAccessor(table, schema, other);
            acc && acc->kind == CompositeAccessor::Kind::kJsonExists) {
          return comp_value_pred.contains(comp_key(*acc));
        }
        return false;
      });
    }
  }
  for (const ColGroupEntry& grp : col_groups) {
    const int col = grp.col;
    const auto& atoms = grp.atoms;
    const auto& in_exprs = grp.in_exprs;
    const Column& c = schema.GetColumn(static_cast<size_t>(col));
    const ColumnStats& cs = table.Column(static_cast<size_t>(col));
    const Collation coll = CollationOf(cs.CollationId());
    double s = 1.0;
    if (in_exprs.empty()) {
      s = EstimateColumnConjuncts(table, schema, col, atoms, is_blind_fallback,
                                  oor_applied);
    } else if (atoms.empty() && in_exprs.size() == 1) {
      s = EstimatePredicate(table, schema, in_exprs[0], is_blind_fallback,
                            oor_applied);
    } else {
      // Intersect constant IN-list values against every IN list and atomic
      // predicate on this column to catch contradictions (e.g. x IN (1,2) AND
      // x > 5) without double-counting.
      const bool is_unsigned =
          IsUnsignedColumn(schema, static_cast<size_t>(col), cs);
      bool all_const_in = !cs.Unmeasured();
      std::vector<std::vector<Value>> parsed_ins;
      if (all_const_in) {
        for (const Expression& ie : in_exprs) {
          std::vector<Value> cur;
          for (const Expression& item : ie->AsInExpression().list_) {
            const std::optional<Value> item_val =
                TryExtractConstantLiteral(item);
            if (!item_val.has_value()) {
              all_const_in = false;
              break;
            }
            Value norm_val =
                NormalizePredicateLiteralForColumn(schema, col, *item_val);
            if (static_cast<size_t>(col) >= schema.ColumnCount() ||
                !schema.GetColumn(static_cast<size_t>(col)).HasNestedType()) {
              norm_val = NormalizeNestedLiteralForStats(cs, norm_val);
            }
            CoercedBound cb = CoerceBound(norm_val, cs.Type(), is_unsigned,
                                          BinaryOperation::kEquals);
            if (cb.kind == CoercedBound::Kind::kUnknown) {
              all_const_in = false;
              break;
            }
            if (cb.kind == CoercedBound::Kind::kValue) {
              cur.push_back(std::move(cb.value));
            }
          }
          if (!all_const_in) {
            break;
          }
          parsed_ins.push_back(std::move(cur));
        }
      }
      if (all_const_in && !parsed_ins.empty()) {
        bool any_cross = std::ranges::any_of(atoms, [&](const GroupedAtom& ga) {
          return HasNestedCrossCollation(cs, ga.atom.value);
        });
        for (const auto& lst : parsed_ins) {
          if (any_cross) {
            break;
          }
          any_cross = std::ranges::any_of(lst, [&](const Value& v) {
            return HasNestedCrossCollation(cs, v);
          });
        }
        if (any_cross) {
          all_const_in = false;
        }
      }
      if (all_const_in && !parsed_ins.empty()) {
        if (table.Rows() == 0 || cs.NonNullCount() == 0) {
          return 0.0;
        }
        std::vector<Value> survivors;
        for (const size_t idx :
             FirstDistinctValueIndices(parsed_ins[0], coll)) {
          const Value& cand = parsed_ins[0][idx];
          bool keep = true;
          for (size_t k = 1; k < parsed_ins.size() && keep; ++k) {
            keep = std::ranges::any_of(parsed_ins[k], [&](const Value& ov) {
              return CompareUnderCollation(cand, ov, coll) == 0;
            });
          }
          for (const GroupedAtom& ga : atoms) {
            if (!keep) {
              break;
            }
            const auto sat =
                ValueSatisfies(cand, ga.atom.operation, ga.atom.value, coll);
            if (sat.has_value() && !*sat) {
              keep = false;
            }
          }
          if (keep) {
            survivors.push_back(cand);
          }
        }
        if (survivors.empty()) {
          return 0.0;
        }
        double total_eq = 0.0;
        double oor_eq_sum = 0.0;
        const uint64_t oor_mods = table.OorModificationCount();
        const bool is_unique =
            IsUniqueSchemaCol(schema, static_cast<size_t>(col));
        for (const Value& sv : survivors) {
          const double eq = cs.EstimateEqual(sv);
          if (eq > 0.0) {
            total_eq += eq;
          } else if (oor_mods > 0) {
            oor_eq_sum += ExtrapolateOorEqualRows(cs, sv, oor_mods, is_unique);
          }
        }
        if (oor_eq_sum > 0.0) {
          const double oor_added = std::min(oor_eq_sum, Dbl(oor_mods));
          if (oor_applied != nullptr &&
              IsSignificantOor(total_eq, oor_added, Dbl(cs.NonNullCount()))) {
            *oor_applied = true;
          }
          total_eq += oor_added;
        }
        const double floored =
            std::min(Dbl(cs.NonNullCount()), std::max(total_eq, 1.0));
        s = ClampProbability(floored / Dbl(table.Rows()));
      } else {
        if (!atoms.empty()) {
          s = std::min(s,
                       EstimateColumnConjuncts(table, schema, col, atoms,
                                               is_blind_fallback, oor_applied));
        }
        for (const Expression& ie : in_exprs) {
          s = std::min(s, EstimatePredicate(table, schema, ie,
                                            is_blind_fallback, oor_applied));
        }
      }
    }
    if (s == 0.0) {
      return 0.0;
    }
    if (first_schema.empty()) {
      first_schema = c.Name().schema;
    } else if (c.Name().schema != first_schema) {
      single_table_schema = false;
    }
    // Gate the PK shortcut on a base-table layout stamp or a proven
    // exact L_inf <= 1.0 norm so post-join/post-UNNEST schemas that still
    // carry Constraint::kPrimaryKey do not suppress other conjuncts.
    const bool proven_unexpanded =
        table.LayoutGeneration() != 0 ||
        (cs.NormsExactUpper() && cs.DegreeLinfNorm() <= 1.0);
    const bool is_unique_key =
        proven_unexpanded &&
        (c.GetConstraint().ctype == Constraint::kPrimaryKey ||
         (c.GetConstraint().ctype == Constraint::kUnique && c.IsNotNull())) &&
        !cs.Unmeasured();
    const bool has_eq = std::ranges::any_of(atoms, [](const GroupedAtom& ga) {
      return ga.atom.operation == BinaryOperation::kEquals;
    });
    const bool is_eq_or_in = has_eq || !in_exprs.empty();
    if (is_unique_key && has_eq) {
      has_pk_eq = true;
      pk_schema = c.Name().schema;
      pk_eq_sel = std::min(pk_eq_sel, s);
    } else {
      std::optional<Value> eq_val;
      if (in_exprs.empty() && atoms.size() == 1 &&
          atoms[0].atom.operation == BinaryOperation::kEquals &&
          !atoms[0].atom.value.IsNull()) {
        eq_val = atoms[0].atom.value;
      }
      non_pk_col_sels.push_back(ColSelEntry{
          .col = static_cast<size_t>(col),
          .sel = s,
          .is_eq_or_in = is_eq_or_in,
          .eq_val = std::move(eq_val),
      });
    }
  }
  if (has_pk_eq && single_table_schema && pk_schema == first_schema) {
    // Functional dependency: PK/NOT-NULL-UNIQUE equality on a single base table
    // determines all other attributes on that table, so additional predicates
    // must not cascade into sub-row underestimation when non-contradictory.
    total = pk_eq_sel;
  } else {
    // Combine correlated/dependent columns using user-declared kMultiColStats
    // (MCV first, then dependencies) before auto-detected FunctionalDeps.
    std::vector<bool> absorbed(non_pk_col_sels.size(), false);
    if (single_table_schema && table.ExtendedStats() != nullptr &&
        !table.ExtendedStats()->empty() && non_pk_col_sels.size() >= 2 &&
        table.Rows() > 0) {
      const double total_rows = Dbl(table.Rows());
      for (;;) {
        const ExtendedStatEntry* best_entry = nullptr;
        const MultiColStats* best_mc = nullptr;
        std::vector<std::pair<size_t, size_t>> best_match;  // (entry_j, sel_i)
        for (const ExtendedStatEntry& entry : *table.ExtendedStats()) {
          const auto* mc = std::get_if<MultiColStats>(&entry.payload);
          if (mc == nullptr || !mc->has_mcv || mc->mcv.empty()) {
            continue;
          }
          std::vector<std::pair<size_t, size_t>> match;
          for (size_t j = 0; j < entry.cols.size(); ++j) {
            const uint16_t col = entry.cols[j];
            for (size_t i = 0; i < non_pk_col_sels.size(); ++i) {
              if (!absorbed[i] && non_pk_col_sels[i].col == col &&
                  non_pk_col_sels[i].eq_val.has_value()) {
                match.emplace_back(j, i);
                break;
              }
            }
          }
          if (match.size() < 2) {
            continue;
          }
          if (match.size() > best_match.size()) {
            best_entry = &entry;
            best_mc = mc;
            best_match = std::move(match);
          }
        }
        if (best_entry == nullptr) {
          break;
        }
        bool any_trunc_on_matched = false;
        double mcv_match_sel = 0.0;
        double mcv_base_match_sel = 0.0;
        double mcv_total_sel = 0.0;
        for (const MultiColMcvItem& item : best_mc->mcv) {
          const double item_sel =
              ClampProbability(Dbl(item.count) / total_rows);
          mcv_total_sel += item_sel;
          bool eq_all = true;
          for (const auto& [j, sel_i] : best_match) {
            if ((item.trunc_col_mask & (uint16_t{1} << j)) != 0) {
              any_trunc_on_matched = true;
              eq_all = false;
              break;
            }
            const Value& mv = item.values[j];
            if (mv.IsNull()) {
              eq_all = false;
              break;
            }
            const ColumnStats& mc_cs = table.Column(non_pk_col_sels[sel_i].col);
            const Collation coll = CollationOf(mc_cs.CollationId());
            const Value eq_v = NormalizeNestedLiteralForStats(
                mc_cs, *non_pk_col_sels[sel_i].eq_val);
            const bool use_nested_pw = (mc_cs.Type() == ValueType::kStruct ||
                                        mc_cs.Type() == ValueType::kArray) &&
                                       mv.type == mc_cs.Type() &&
                                       eq_v.type == mc_cs.Type() &&
                                       HasNestedCrossCollation(mc_cs, eq_v);
            const int cmp = use_nested_pw
                                ? CompareNestedPairwise(mv, eq_v)
                                : CompareUnderCollation(mv, eq_v, coll);
            if (cmp != 0) {
              eq_all = false;
              break;
            }
          }
          if (any_trunc_on_matched) {
            break;
          }
          if (eq_all) {
            mcv_match_sel += item_sel;
            mcv_base_match_sel += item.base_freq;
          }
        }
        if (any_trunc_on_matched) {
          break;
        }
        double simple_sel = 1.0;
        for (const auto& [j, sel_i] : best_match) {
          simple_sel *= non_pk_col_sels[sel_i].sel;
        }
        const bool full_tuple = best_match.size() == best_entry->cols.size();
        const double min_floor =
            (!best_entry->is_sampled && mcv_total_sel >= 1.0 - 1e-9)
                ? 0.0
                : std::min(1.0, 1.0 / total_rows);
        double combined = 0.0;
        if (full_tuple && mcv_match_sel > 0.0) {
          combined = ClampProbability(mcv_match_sel);
        } else if (full_tuple) {
          const double rem = std::max(0.0, 1.0 - mcv_total_sel);
          combined =
              ClampProbability(std::max(min_floor, std::min(simple_sel, rem)));
        } else {
          const double residual =
              std::max(0.0, simple_sel - mcv_base_match_sel);
          combined = ClampProbability(
              std::max(mcv_match_sel > 0.0 ? mcv_match_sel : min_floor,
                       mcv_match_sel + residual));
        }
        const size_t anchor = best_match[0].second;
        non_pk_col_sels[anchor].sel = combined;
        non_pk_col_sels[anchor].eq_val.reset();
        for (size_t k = 1; k < best_match.size(); ++k) {
          absorbed[best_match[k].second] = true;
        }
      }
      for (const ExtendedStatEntry& entry : *table.ExtendedStats()) {
        const auto* mc = std::get_if<MultiColStats>(&entry.payload);
        if (mc == nullptr || !mc->has_deps) {
          continue;
        }
        for (const MultiColDep& dep : mc->deps) {
          if (dep.degree <= 0.0 || dep.det_mask == 0 ||
              dep.dep_idx >= entry.cols.size()) {
            continue;
          }
          const uint16_t dep_c = entry.cols[dep.dep_idx];
          size_t dep_idx = non_pk_col_sels.size();
          for (size_t i = 0; i < non_pk_col_sels.size(); ++i) {
            if (!absorbed[i] && non_pk_col_sels[i].is_eq_or_in &&
                non_pk_col_sels[i].col == dep_c) {
              dep_idx = i;
              break;
            }
          }
          if (dep_idx >= non_pk_col_sels.size()) {
            continue;
          }
          std::vector<size_t> det_indices;
          bool all_det = true;
          for (size_t j = 0; j < entry.cols.size(); ++j) {
            if ((dep.det_mask & (uint16_t{1} << j)) == 0) {
              continue;
            }
            const uint16_t dc = entry.cols[j];
            size_t found = non_pk_col_sels.size();
            for (size_t i = 0; i < non_pk_col_sels.size(); ++i) {
              if (!absorbed[i] && i != dep_idx &&
                  non_pk_col_sels[i].is_eq_or_in &&
                  non_pk_col_sels[i].col == dc) {
                found = i;
                break;
              }
            }
            if (found >= non_pk_col_sels.size()) {
              all_det = false;
              break;
            }
            det_indices.push_back(found);
          }
          if (all_det && !det_indices.empty()) {
            double det_sel = 1.0;
            for (const size_t di : det_indices) {
              det_sel *= non_pk_col_sels[di].sel;
            }
            const double combined = stats::ExtendedStats::CombineWithDependency(
                det_sel, non_pk_col_sels[dep_idx].sel, dep.degree);
            const double ratio =
                det_sel > 0.0 ? std::clamp(combined / det_sel, 0.0, 1.0) : 1.0;
            non_pk_col_sels[det_indices[0]].sel =
                ClampProbability(non_pk_col_sels[det_indices[0]].sel * ratio);
            absorbed[dep_idx] = true;
          }
        }
      }
    }
    if (single_table_schema && table.FunctionalDeps() != nullptr &&
        !table.FunctionalDeps()->empty() && non_pk_col_sels.size() >= 2) {
      for (const auto& fd : *table.FunctionalDeps()) {
        if (fd.determinant_cols.empty() || fd.degree <= 0.0) {
          continue;
        }
        size_t dep_idx = non_pk_col_sels.size();
        for (size_t i = 0; i < non_pk_col_sels.size(); ++i) {
          if (!absorbed[i] && non_pk_col_sels[i].is_eq_or_in &&
              non_pk_col_sels[i].col == fd.dependent_col) {
            dep_idx = i;
            break;
          }
        }
        if (dep_idx >= non_pk_col_sels.size()) {
          continue;
        }
        std::vector<size_t> det_indices;
        det_indices.reserve(fd.determinant_cols.size());
        bool all_det = true;
        for (const size_t det_c : fd.determinant_cols) {
          size_t found = non_pk_col_sels.size();
          for (size_t i = 0; i < non_pk_col_sels.size(); ++i) {
            if (!absorbed[i] && i != dep_idx &&
                non_pk_col_sels[i].is_eq_or_in &&
                non_pk_col_sels[i].col == det_c) {
              found = i;
              break;
            }
          }
          if (found >= non_pk_col_sels.size()) {
            all_det = false;
            break;
          }
          det_indices.push_back(found);
        }
        if (all_det && !det_indices.empty()) {
          double det_sel = 1.0;
          for (const size_t di : det_indices) {
            det_sel *= non_pk_col_sels[di].sel;
          }
          const double combined = stats::ExtendedStats::CombineWithDependency(
              det_sel, non_pk_col_sels[dep_idx].sel, fd.degree);
          const double ratio =
              det_sel > 0.0 ? std::clamp(combined / det_sel, 0.0, 1.0) : 1.0;
          non_pk_col_sels[det_indices[0]].sel =
              ClampProbability(non_pk_col_sels[det_indices[0]].sel * ratio);
          absorbed[dep_idx] = true;
        }
      }
    }
    std::vector<double> non_pk_sels;
    non_pk_sels.reserve(non_pk_col_sels.size() + 1);
    for (size_t i = 0; i < non_pk_col_sels.size(); ++i) {
      if (!absorbed[i]) {
        non_pk_sels.push_back(non_pk_col_sels[i].sel);
      }
    }
    if (has_pk_eq) {
      non_pk_sels.push_back(pk_eq_sel);
    }
    if (non_pk_sels.size() <= 2) {
      for (const double s : non_pk_sels) {
        total *= s;
      }
    } else {
      std::ranges::sort(non_pk_sels);
      total = non_pk_sels[0] * non_pk_sels[1];
      double exp_weight = 0.75;
      for (size_t i = 2; i < non_pk_sels.size(); ++i) {
        total *= std::pow(non_pk_sels[i], exp_weight);
        exp_weight *= 0.75;
      }
    }
  }
  std::vector<bool> used(cos_conjs.size(), false);
  for (size_t i = 0; i < cos_conjs.size(); ++i) {
    if (used[i]) {
      continue;
    }
    used[i] = true;
    const auto& [first_cos, first_expr] = cos_conjs[i];
    if (std::isnan(first_cos.threshold)) {
      return 0.0;
    }
    std::optional<CosineDistanceBound> lo, hi;
    (first_cos.is_upper_bound ? hi : lo) = first_cos;
    size_t group_count = 1;
    double best = EstimatePredicate(table, schema, first_expr);
    for (size_t j = i + 1; j < cos_conjs.size(); ++j) {
      const auto& o = cos_conjs[j].first;
      if (used[j] || o.column != first_cos.column ||
          o.query != first_cos.query) {
        continue;
      }
      used[j] = true;
      ++group_count;
      if (std::isnan(o.threshold)) {
        return 0.0;
      }
      auto& dst = o.is_upper_bound ? hi : lo;
      if (!dst ||
          (o.is_upper_bound ? o.threshold < dst->threshold
                            : o.threshold > dst->threshold) ||
          (o.threshold == dst->threshold && o.is_strict)) {
        dst = o;
      }
      best =
          std::min(best, EstimatePredicate(table, schema, cos_conjs[j].second));
    }
    if (group_count > 1 && lo && hi) {
      const auto interval_sel = EvalCosineInterval(lo, hi);
      if (interval_sel == 0.0) {
        return 0.0;
      }
      total *=
          interval_sel.value_or(EstimatePredicate(table, schema, first_expr));
    } else {
      total *= best;
    }
  }
  for (const ExprGroupEntry& eg : expr_groups) {
    total *= EstimateExprGroupedRange(table, *eg.stats, eg.atoms,
                                      is_blind_fallback, oor_applied);
  }
  for (const Expression& other : others) {
    total *=
        EstimatePredicate(table, schema, other, is_blind_fallback, oor_applied);
  }
  return ClampProbability(total);
}

// Recursion mirrors the expression tree structure.
double EstimatePredicate(const TableStatistics& table,
                         const Schema& schema,  // NOLINT(misc-no-recursion)
                         const Expression& predicate, bool* is_blind_fallback,
                         bool* oor_applied) {
  if (!predicate) {
    return 1;
  }
  if (predicate->TouchedColumns().empty()) {
    StatusOr<Value> val = predicate->TryEvaluate(Row(), Schema());
    return !val.HasValue()
               ? 1
               : ((!val.Value().IsNull() && val.Value().Truthy()) ? 1 : 0);
  }
  if (predicate->Type() == TypeTag::kUnaryExp) {
    const auto& unary = predicate->AsUnaryExpression();
    if (unary.Op() == UnaryOperation::kNot) {
      const Expression& ch = unary.Child();
      // 3-valued NOT: account for UNKNOWN probability from nullable columns
      // and NULL elements in NOT IN lists.
      if (ch && ch->Type() == TypeTag::kInExp) {
        const auto& in = ch->AsInExpression();
        for (const Expression& item : in.list_) {
          if (!item) {
            continue;
          }
          if (item->Type() == TypeTag::kConstantValue &&
              item->AsConstantValue().GetValue().IsNull()) {
            return 0.0;
          }
          if (item->TouchedColumns().empty() && item->IsSafeForSampleEval(8)) {
            if (auto v = item->TryEvaluate(Row(), Schema());
                v.HasValue() && v.Value().IsNull()) {
              return 0.0;
            }
          }
        }
        double null_frac = 0.0;
        if (in.child_ && in.child_->Type() == TypeTag::kColumnValue &&
            table.Rows() > 0) {
          const int off = ResolveStatsColumn(
              table, schema, in.child_->AsColumnValue().GetColumnName());
          if (off >= 0) {
            const ColumnStats& st = table.Column(static_cast<size_t>(off));
            null_frac =
                st.Unmeasured() ? 0.0 : Dbl(st.NullCount()) / Dbl(table.Rows());
          }
        } else if (const ColumnStats* es =
                       table.FindExpressionStats(schema, in.child_);
                   es != nullptr && table.Rows() > 0) {
          null_frac =
              es->Unmeasured() ? 0.0 : Dbl(es->NullCount()) / Dbl(table.Rows());
        } else if (const auto acc =
                       ExtractCompositeAccessor(table, schema, in.child_);
                   acc && acc->total_rows > 0.0) {
          null_frac = ClampProbability(acc->null_rows / acc->total_rows);
        }
        const double p_in =
            EstimatePredicate(table, schema, ch, is_blind_fallback);
        return ClampProbability(1.0 - p_in - null_frac);
      }
      if (ch && ch->Type() == TypeTag::kBinaryExp) {
        const auto& cb = ch->AsBinaryExpression();
        if (cb.Op() == BinaryOperation::kAnd) {
          const Expression not_a =
              UnaryExpressionExp(cb.Left(), UnaryOperation::kNot);
          const Expression not_b =
              UnaryExpressionExp(cb.Right(), UnaryOperation::kNot);
          return EstimatePredicate(
              table, schema,
              BinaryExpressionExp(not_a, BinaryOperation::kOr, not_b),
              is_blind_fallback, oor_applied);
        }
        if (cb.Op() == BinaryOperation::kOr) {
          const Expression not_a =
              UnaryExpressionExp(cb.Left(), UnaryOperation::kNot);
          const Expression not_b =
              UnaryExpressionExp(cb.Right(), UnaryOperation::kNot);
          return EstimatePredicate(
              table, schema,
              BinaryExpressionExp(not_a, BinaryOperation::kAnd, not_b),
              is_blind_fallback, oor_applied);
        }
        if (cb.Op() != BinaryOperation::kIsDistinctFrom &&
            cb.Op() != BinaryOperation::kIsNotDistinctFrom &&
            ((cb.Left() && cb.Left()->Type() == TypeTag::kConstantValue &&
              cb.Left()->AsConstantValue().GetValue().IsNull()) ||
             (cb.Right() && cb.Right()->Type() == TypeTag::kConstantValue &&
              cb.Right()->AsConstantValue().GetValue().IsNull()))) {
          return 0.0;
        }
      }
      auto try_invert_range =
          [&](const ColumnStats& st,
              const Value& rhs_val) -> std::optional<double> {
        if (!ch || ch->Type() != TypeTag::kBinaryExp || st.Unmeasured() ||
            table.Rows() == 0 || IsDoubleNaN(rhs_val) ||
            st.Type() == ValueType::kStruct || st.Type() == ValueType::kArray) {
          return std::nullopt;
        }
        const auto& cb = ch->AsBinaryExpression();
        const auto inv_op = InvertRangeComparison(cb.Op());
        if (!inv_op.has_value()) {
          return std::nullopt;
        }
        if (rhs_val.IsNull()) {
          return 0.0;
        }
        const Expression inverted =
            BinaryExpressionExp(cb.Left(), *inv_op, cb.Right());
        const double inv_sel = EstimatePredicate(
            table, schema, inverted, is_blind_fallback, oor_applied);
        if (st.Type() == ValueType::kDouble) {
          const double rows = Dbl(table.Rows());
          const double nn_frac =
              ClampProbability(Dbl(st.NonNullCount()) / rows);
          const double nan_frac = EstimateNaNCount(st) / rows;
          return std::min(ClampProbability(inv_sel + nan_frac), nn_frac);
        }
        return ClampProbability(inv_sel);
      };
      double unknown_frac = 0.0;
      if (const auto atom = ExtractAtomicPredicate(schema, ch);
          atom && atom->column >= 0 &&
          static_cast<size_t>(atom->column) < table.Columns()) {
        const ColumnStats& st = table.Column(static_cast<size_t>(atom->column));
        if (const auto inv_sel = try_invert_range(st, atom->value)) {
          return *inv_sel;
        }
        if (table.Rows() > 0 &&
            atom->operation != BinaryOperation::kIsDistinctFrom &&
            atom->operation != BinaryOperation::kIsNotDistinctFrom) {
          unknown_frac =
              st.Unmeasured() ? 0.0 : Dbl(st.NullCount()) / Dbl(table.Rows());
        }
      } else if (const auto eatom =
                     ExtractExprAtomicPredicate(table, schema, ch);
                 eatom && eatom->stats != nullptr) {
        if (const auto inv_sel =
                try_invert_range(*eatom->stats, eatom->value)) {
          return *inv_sel;
        }
        if (table.Rows() > 0 &&
            eatom->operation != BinaryOperation::kIsDistinctFrom &&
            eatom->operation != BinaryOperation::kIsNotDistinctFrom) {
          unknown_frac =
              eatom->stats->Unmeasured()
                  ? 0.0
                  : Dbl(eatom->stats->NullCount()) / Dbl(table.Rows());
        }
      } else if (const auto comp_unk =
                     CompositePredicateUnknownFrac(table, schema, ch)) {
        unknown_frac = *comp_unk;
      } else if (ch && ch->Type() == TypeTag::kFunctionCallExp) {
        double fn_unk = 0.0;
        if (const auto fn_sel = EstimateScalarFunctionPredicate(
                table, schema, ch, &fn_unk, /*negated=*/true);
            fn_sel.has_value()) {
          return ClampProbability(1.0 - *fn_sel - fn_unk);
        }
        if (!ExtractCompositeAccessor(table, schema, ch).has_value()) {
          if (is_blind_fallback != nullptr) {
            *is_blind_fallback = true;
          }
          return ClampProbability(0.75 * (1.0 - fn_unk));
        }
      }
      return ClampProbability(
          1.0 - EstimatePredicate(table, schema, ch, is_blind_fallback) -
          unknown_frac);
    }
    if (unary.Op() == UnaryOperation::kIsNull ||
        unary.Op() == UnaryOperation::kIsNotNull) {
      if (unary.Child() && unary.Child()->Type() == TypeTag::kColumnValue) {
        const int offset = ResolveStatsColumn(
            table, schema, unary.Child()->AsColumnValue().GetColumnName());
        if (offset < 0) {
          return 0.0;
        }
        const ColumnStats& stats = table.Column(static_cast<size_t>(offset));
        if (stats.Unmeasured()) {
          return unary.Op() == UnaryOperation::kIsNull ? 0.1 : 0.9;
        }
        if (table.Rows() == 0) {
          return 0.0;
        }
        const double null_frac = Dbl(stats.NullCount()) / Dbl(table.Rows());
        return ClampProbability(unary.Op() == UnaryOperation::kIsNull
                                    ? null_frac
                                    : 1.0 - null_frac);
      }
      if (const ColumnStats* es =
              table.FindExpressionStats(schema, unary.Child());
          es != nullptr) {
        if (es->Unmeasured()) {
          return unary.Op() == UnaryOperation::kIsNull ? 0.1 : 0.9;
        }
        if (table.Rows() == 0) {
          return 0.0;
        }
        const double null_frac = Dbl(es->NullCount()) / Dbl(table.Rows());
        return ClampProbability(unary.Op() == UnaryOperation::kIsNull
                                    ? null_frac
                                    : 1.0 - null_frac);
      }
      if (const auto acc =
              ExtractCompositeAccessor(table, schema, unary.Child());
          acc && !acc->is_safe_cast) {
        if (acc->total_rows <= 0.0) {
          return 0.0;
        }
        const double null_frac = acc->null_rows / acc->total_rows;
        return ClampProbability(unary.Op() == UnaryOperation::kIsNull
                                    ? null_frac
                                    : 1.0 - null_frac);
      }
    }
  }
  if (predicate->Type() == TypeTag::kInExp) {
    const auto& in = predicate->AsInExpression();
    if (const auto comp_sel = EstimateCompositeInPredicate(table, schema, in)) {
      return *comp_sel;
    }
    const ColumnStats* target_cs = nullptr;
    int target_col = -1;
    bool target_is_unsigned = false;
    bool target_is_unique = false;
    if (in.child_ && in.child_->Type() == TypeTag::kColumnValue) {
      const int offset = ResolveStatsColumn(
          table, schema, in.child_->AsColumnValue().GetColumnName());
      if (offset >= 0) {
        target_col = offset;
        target_cs = &table.Column(static_cast<size_t>(offset));
        target_is_unsigned =
            IsUnsignedColumn(schema, static_cast<size_t>(offset), *target_cs);
        target_is_unique =
            IsUniqueSchemaCol(schema, static_cast<size_t>(offset));
      }
    } else if (in.child_) {
      target_cs = table.FindExpressionStats(schema, in.child_);
      if (target_cs != nullptr) {
        target_is_unsigned = target_cs->IsUnsigned();
      }
    }
    if (target_cs == nullptr) {
      if (is_blind_fallback != nullptr) {
        *is_blind_fallback = true;
      }
      return 0.25;
    }
    const ColumnStats& st = *target_cs;
    const Collation coll = CollationOf(st.CollationId());
    if (st.Unmeasured()) {
      std::vector<Value> cand;
      cand.reserve(in.list_.size());
      for (const Expression& item : in.list_) {
        const std::optional<Value> item_val = TryExtractConstantLiteral(item);
        if (!item_val.has_value()) {
          if (is_blind_fallback != nullptr) {
            *is_blind_fallback = true;
          }
          return 0.25;
        }
        if (item_val->IsNull() || IsDoubleNaN(*item_val)) {
          continue;
        }
        cand.push_back(*item_val);
      }
      double sel = 0.0;
      for (const size_t i : FirstDistinctValueIndices(cand, coll)) {
        sel += ColumnConstantSelectivity(st, table.Rows(),
                                         BinaryOperation::kEquals, cand[i]);
      }
      return ClampProbability(sel);
    }
    if (table.Rows() == 0 || st.NonNullCount() == 0) {
      return 0.0;
    }
    const bool is_unsigned = target_is_unsigned;
    std::vector<Value> cand;
    cand.reserve(in.list_.size());
    size_t unknown_items = 0;
    for (const Expression& item : in.list_) {
      const std::optional<Value> item_val = TryExtractConstantLiteral(item);
      if (!item_val.has_value()) {
        if (is_blind_fallback != nullptr) {
          *is_blind_fallback = true;
        }
        return 0.25;
      }
      Value norm_val =
          NormalizePredicateLiteralForColumn(schema, target_col, *item_val);
      if (target_col < 0 ||
          static_cast<size_t>(target_col) >= schema.ColumnCount() ||
          !schema.GetColumn(static_cast<size_t>(target_col)).HasNestedType()) {
        norm_val = NormalizeNestedLiteralForStats(st, norm_val);
      }
      CoercedBound cb = CoerceBound(norm_val, st.Type(), is_unsigned,
                                    BinaryOperation::kEquals);
      if (cb.kind == CoercedBound::Kind::kUnknown) {
        ++unknown_items;
        continue;
      }
      if (cb.kind != CoercedBound::Kind::kValue) {
        continue;
      }
      cand.push_back(std::move(cb.value));
    }
    const std::vector<size_t> distinct =
        FirstDistinctNestedIndices(st, cand, coll);
    const bool is_unique = target_is_unique;
    double total_eq = 0.0;
    double oor_eq_sum = 0.0;
    for (const size_t i : distinct) {
      const double eq = st.EstimateEqual(cand[i]);
      if (eq > 0.0) {
        total_eq += eq;
      } else if (table.OorModificationCount() > 0) {
        oor_eq_sum += ExtrapolateOorEqualRows(
            st, cand[i], table.OorModificationCount(), is_unique);
      }
    }
    if (oor_eq_sum > 0.0) {
      const double oor_added =
          std::min(oor_eq_sum, Dbl(table.OorModificationCount()));
      if (oor_applied != nullptr &&
          IsSignificantOor(total_eq, oor_added, Dbl(st.NonNullCount()))) {
        *oor_applied = true;
      }
      total_eq += oor_added;
    }
    if (distinct.empty() && unknown_items == 0) {
      return 0.0;
    }
    const double nn = Dbl(st.NonNullCount());
    if (unknown_items > 0) {
      if (is_blind_fallback != nullptr) {
        *is_blind_fallback = true;
      }
      total_eq +=
          Dbl(unknown_items) * (nn / Dbl(std::max<size_t>(1, st.Distinct())));
    }
    const double floored = std::min(nn, std::max(total_eq, 1.0));
    return ClampProbability(floored / Dbl(table.Rows()));
  }
  if (predicate->Type() == TypeTag::kColumnValue) {
    const int off = ResolveStatsColumn(
        table, schema, predicate->AsColumnValue().GetColumnName());
    if (off >= 0) {
      const ColumnStats& st = table.Column(static_cast<size_t>(off));
      const bool is_bool =
          st.IsBool() || (static_cast<size_t>(off) < schema.ColumnCount() &&
                          schema.GetColumn(static_cast<size_t>(off)).IsBool());
      if (is_bool) {
        if (st.Unmeasured()) {
          return 0.5;
        }
        return ColumnConstantSelectivity(
            st, table.Rows(), BinaryOperation::kEquals, Value(int64_t{1}),
            is_blind_fallback, /*apply_oor_floor=*/false, false);
      }
    }
  }
  if (predicate->Type() == TypeTag::kFunctionCallExp) {
    if (const auto acc = ExtractCompositeAccessor(table, schema, predicate)) {
      if (acc->total_rows <= 0.0) {
        return 0.0;
      }
      if (acc->kind == CompositeAccessor::Kind::kJsonExists) {
        return ClampProbability(acc->exists_true_rows / acc->total_rows);
      }
      if (acc->kind == CompositeAccessor::Kind::kFieldValue && acc->is_bool) {
        return ClampProbability(0.5 * acc->non_null_rows / acc->total_rows);
      }
    }
    if (const auto fn_sel =
            EstimateScalarFunctionPredicate(table, schema, predicate)) {
      return *fn_sel;
    }
  }
  if (predicate->Type() != TypeTag::kBinaryExp) {
    if (is_blind_fallback != nullptr) {
      *is_blind_fallback = true;
    }
    return 0.25;
  }
  const auto& binary = predicate->AsBinaryExpression();
  if (binary.Op() == BinaryOperation::kAnd) {
    return EstimateAndPredicate(table, schema, binary, is_blind_fallback,
                                oor_applied);
  }
  if (binary.Op() == BinaryOperation::kOr ||
      binary.Op() == BinaryOperation::kXor) {
    if (binary.Op() == BinaryOperation::kXor) {
      const double l = EstimatePredicate(table, schema, binary.Left(),
                                         is_blind_fallback, oor_applied);
      const double r = EstimatePredicate(table, schema, binary.Right(),
                                         is_blind_fallback, oor_applied);
      return ClampProbability((l * (1 - r)) + (r * (1 - l)));
    }
    // Flatten multi-branch OR trees so 3+ same-column disjuncts and overlapping
    // compound range intervals like (a>1 AND a<5) OR (a>3 AND a<7) merge
    // cleanly without double-counting overlap.
    std::vector<Expression> disjuncts;
    std::vector<Expression> stack{binary.Right(), binary.Left()};
    while (!stack.empty()) {
      Expression cur = std::move(stack.back());
      stack.pop_back();
      if (cur && cur->Type() == TypeTag::kBinaryExp &&
          cur->AsBinaryExpression().Op() == BinaryOperation::kOr) {
        stack.push_back(cur->AsBinaryExpression().Right());
        stack.push_back(cur->AsBinaryExpression().Left());
      } else if (cur) {
        disjuncts.push_back(std::move(cur));
      }
    }
    struct ColInterval {
      int column{-1};
      std::optional<Value> lower;
      bool lower_inc{false};
      std::optional<Value> upper;
      bool upper_inc{false};
      bool empty{false};
    };
    auto extract_interval =
        [&](const Expression& expr) -> std::optional<ColInterval> {
      std::vector<Expression> conjs;
      std::vector<Expression> cstack{expr};
      while (!cstack.empty()) {
        Expression c = std::move(cstack.back());
        cstack.pop_back();
        if (c && c->Type() == TypeTag::kBinaryExp &&
            c->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
          cstack.push_back(c->AsBinaryExpression().Right());
          cstack.push_back(c->AsBinaryExpression().Left());
        } else if (c) {
          conjs.push_back(std::move(c));
        }
      }
      ColInterval iv;
      for (const Expression& c : conjs) {
        const auto atom = ExtractAtomicPredicate(schema, c);
        if (!atom || atom->column < 0 ||
            static_cast<size_t>(atom->column) >= table.Columns()) {
          return std::nullopt;
        }
        if (iv.column < 0) {
          iv.column = atom->column;
        } else if (iv.column != atom->column) {
          return std::nullopt;
        }
        const ColumnStats& st = table.Column(static_cast<size_t>(iv.column));
        if (st.Unmeasured()) {
          return std::nullopt;
        }
        if (atom->operation != BinaryOperation::kEquals &&
            atom->operation != BinaryOperation::kGreaterThan &&
            atom->operation != BinaryOperation::kGreaterThanEquals &&
            atom->operation != BinaryOperation::kLessThan &&
            atom->operation != BinaryOperation::kLessThanEquals) {
          return std::nullopt;
        }
        if (atom->value.IsNull()) {
          iv.empty = true;
          continue;
        }
        const CoercedBound cb = CoerceBound(
            atom->value, st.Type(),
            IsUnsignedColumn(schema, static_cast<size_t>(iv.column), st),
            atom->operation);
        if (cb.kind == CoercedBound::Kind::kUnknown) {
          return std::nullopt;
        }
        if (cb.kind == CoercedBound::Kind::kAlwaysFalse) {
          iv.empty = true;
          continue;
        }
        if (cb.kind == CoercedBound::Kind::kAllNonNull) {
          continue;
        }
        if (HasNestedCrossCollation(st, cb.value)) {
          return std::nullopt;
        }
        const Collation coll = CollationOf(st.CollationId());
        const auto apply_lower = [&](const Value& v, bool inc) {
          if (!iv.lower) {
            iv.lower = v;
            iv.lower_inc = inc;
          } else {
            const int cmp = CompareUnderCollation(v, *iv.lower, coll);
            if (cmp > 0 || (cmp == 0 && !inc)) {
              iv.lower = v;
              iv.lower_inc = inc;
            }
          }
        };
        const auto apply_upper = [&](const Value& v, bool inc) {
          if (!iv.upper) {
            iv.upper = v;
            iv.upper_inc = inc;
          } else {
            const int cmp = CompareUnderCollation(v, *iv.upper, coll);
            if (cmp < 0 || (cmp == 0 && !inc)) {
              iv.upper = v;
              iv.upper_inc = inc;
            }
          }
        };
        switch (cb.op) {
          case BinaryOperation::kEquals:
            apply_lower(cb.value, true);
            apply_upper(cb.value, true);
            break;
          case BinaryOperation::kGreaterThan:
            apply_lower(cb.value, false);
            break;
          case BinaryOperation::kGreaterThanEquals:
            apply_lower(cb.value, true);
            break;
          case BinaryOperation::kLessThan:
            apply_upper(cb.value, false);
            break;
          case BinaryOperation::kLessThanEquals:
            apply_upper(cb.value, true);
            break;
          default:
            return std::nullopt;
        }
      }
      if (iv.column < 0) {
        return std::nullopt;
      }
      if (iv.lower && iv.upper) {
        const Collation coll = CollationOf(
            table.Column(static_cast<size_t>(iv.column)).CollationId());
        const int cmp = CompareUnderCollation(*iv.lower, *iv.upper, coll);
        if (cmp > 0 || (cmp == 0 && (!iv.lower_inc || !iv.upper_inc))) {
          iv.empty = true;
        }
      }
      return iv;
    };

    // Group interval disjuncts by column; keep non-interval disjuncts separate.
    std::vector<std::pair<int, std::vector<ColInterval>>> by_col;
    std::vector<Expression> others;
    for (const Expression& d : disjuncts) {
      if (auto iv = extract_interval(d)) {
        auto it = std::ranges::find_if(
            by_col, [&](const auto& kv) { return kv.first == iv->column; });
        if (it == by_col.end()) {
          by_col.push_back({iv->column, {*iv}});
        } else {
          it->second.push_back(*iv);
        }
      } else {
        others.push_back(d);
      }
    }

    double not_sel = 1.0;
    for (auto& [col, ivs] : by_col) {
      const ColumnStats& st = table.Column(static_cast<size_t>(col));
      const Collation coll = CollationOf(st.CollationId());
      std::vector<ColInterval> non_empty;
      for (const ColInterval& iv : ivs) {
        if (!iv.empty) {
          non_empty.push_back(iv);
        }
      }
      if (non_empty.empty() || table.Rows() == 0) {
        continue;
      }
      std::sort(non_empty.begin(), non_empty.end(),
                [&](const ColInterval& a, const ColInterval& b) {
                  if (!a.lower && !b.lower) {
                    return false;
                  }
                  if (!a.lower) {
                    return true;
                  }
                  if (!b.lower) {
                    return false;
                  }
                  const int cmp =
                      CompareUnderCollation(*a.lower, *b.lower, coll);
                  if (cmp != 0) {
                    return cmp < 0;
                  }
                  return a.lower_inc && !b.lower_inc;
                });
      std::vector<ColInterval> merged;
      for (const ColInterval& iv : non_empty) {
        if (merged.empty()) {
          merged.push_back(iv);
          continue;
        }
        ColInterval& cur = merged.back();
        bool overlaps = false;
        if (!cur.upper || !iv.lower) {
          overlaps = true;
        } else {
          const int cmp = CompareUnderCollation(*iv.lower, *cur.upper, coll);
          if (cmp < 0 || (cmp == 0 && (cur.upper_inc || iv.lower_inc))) {
            overlaps = true;
          }
        }
        if (!overlaps) {
          merged.push_back(iv);
        } else if (!iv.upper) {
          cur.upper = std::nullopt;
          cur.upper_inc = false;
        } else if (cur.upper) {
          const int ucmp = CompareUnderCollation(*iv.upper, *cur.upper, coll);
          if (ucmp > 0 || (ucmp == 0 && iv.upper_inc)) {
            cur.upper = iv.upper;
            cur.upper_inc = iv.upper_inc;
          }
        }
      }
      const uint64_t oor_mods = table.OorModificationCount();
      const bool is_unique =
          IsUniqueSchemaCol(schema, static_cast<size_t>(col));
      double col_in_rows = 0.0;
      double col_oor_rows = 0.0;
      for (const ColInterval& iv : merged) {
        if (!iv.lower && !iv.upper) {
          col_in_rows = Dbl(st.NonNullCount());
          col_oor_rows = 0.0;
          break;
        }
        col_in_rows +=
            st.EstimateRange(iv.lower, iv.lower_inc, iv.upper, iv.upper_inc);
        if (oor_mods > 0) {
          col_oor_rows +=
              ExtrapolateOorRangeRows(st, iv.lower, iv.lower_inc, iv.upper,
                                      iv.upper_inc, oor_mods, is_unique);
        }
      }
      const double nn = Dbl(st.NonNullCount());
      const double oor_added = std::min(col_oor_rows, Dbl(oor_mods));
      if (oor_applied != nullptr &&
          IsSignificantOor(col_in_rows, oor_added, nn)) {
        *oor_applied = true;
      }
      double col_sel =
          std::min(nn, col_in_rows + oor_added) / Dbl(table.Rows());
      const double max_non_null =
          st.Unmeasured() ? 1.0 : nn / Dbl(table.Rows());
      if (st.NonNullCount() > 0 && col_sel < 1.0 / Dbl(table.Rows())) {
        col_sel = 1.0 / Dbl(table.Rows());
      }
      col_sel = std::min(ClampProbability(col_sel), max_non_null);
      not_sel *= (1.0 - col_sel);
    }
    for (const Expression& d : others) {
      not_sel *= (1.0 - EstimatePredicate(table, schema, d, is_blind_fallback,
                                          oor_applied));
    }
    return ClampProbability(1.0 - not_sel);
  }
  if (binary.Op() == BinaryOperation::kIsDistinctFrom ||
      binary.Op() == BinaryOperation::kIsNotDistinctFrom) {
    const bool is_distinct = binary.Op() == BinaryOperation::kIsDistinctFrom;
    const auto col_const = [&](const Expression& a,
                               const Expression& b) -> std::optional<double> {
      if (a->Type() != TypeTag::kColumnValue) {
        return std::nullopt;
      }
      const std::optional<Value> b_val = TryExtractConstantLiteral(b);
      if (!b_val.has_value()) {
        return std::nullopt;
      }
      const int off =
          ResolveStatsColumn(table, schema, a->AsColumnValue().GetColumnName());
      if (off < 0) {
        return std::nullopt;
      }
      const ColumnStats& st = table.Column(static_cast<size_t>(off));
      if (!st.Unmeasured() && table.Rows() == 0) {
        return 0.0;
      }
      const Value v = NormalizePredicateLiteralForColumn(schema, off, *b_val);
      double eq_prob = 0.0;
      if (v.IsNull()) {
        eq_prob =
            st.Unmeasured() ? 0.1 : Dbl(st.NullCount()) / Dbl(table.Rows());
      } else if (IsDoubleNaN(v)) {
        eq_prob = (!st.Unmeasured() && st.Type() == ValueType::kDouble)
                      ? (EstimateNaNCount(st) / Dbl(table.Rows()))
                      : 0.0;
      } else if ((v.type == ValueType::kStruct ||
                  v.type == ValueType::kArray) &&
                 ValueContainsNaNRec(v, 0)) {
        eq_prob = (!st.Unmeasured() && st.Type() == v.type)
                      ? (st.EstimateEqual(v) / Dbl(table.Rows()))
                      : 0.0;
      } else {
        eq_prob = ColumnConstantSelectivity(
            st, table.Rows(), BinaryOperation::kEquals, v, nullptr, true,
            static_cast<size_t>(off) < schema.ColumnCount() &&
                schema.GetColumn(static_cast<size_t>(off)).IsUnsigned(),
            table.IsSampled(), table.OorModificationCount(),
            IsUniqueSchemaCol(schema, static_cast<size_t>(off)),
            is_distinct ? nullptr : oor_applied);
      }
      return is_distinct ? ClampProbability(1.0 - eq_prob)
                         : ClampProbability(eq_prob);
    };
    if (const auto p = col_const(binary.Left(), binary.Right())) {
      return *p;
    }
    if (const auto p = col_const(binary.Right(), binary.Left())) {
      return *p;
    }
    if (const auto eatom = ExtractExprAtomicPredicate(table, schema, predicate);
        eatom && eatom->stats != nullptr) {
      const ColumnStats& st = *eatom->stats;
      if (!st.Unmeasured() && table.Rows() == 0) {
        return 0.0;
      }
      double eq_prob = 0.0;
      if (eatom->value.IsNull()) {
        eq_prob =
            st.Unmeasured() ? 0.1 : Dbl(st.NullCount()) / Dbl(table.Rows());
      } else if (IsDoubleNaN(eatom->value)) {
        eq_prob = (!st.Unmeasured() && st.Type() == ValueType::kDouble)
                      ? (EstimateNaNCount(st) / Dbl(table.Rows()))
                      : 0.0;
      } else if ((eatom->value.type == ValueType::kStruct ||
                  eatom->value.type == ValueType::kArray) &&
                 ValueContainsNaNRec(eatom->value, 0)) {
        eq_prob = (!st.Unmeasured() && st.Type() == eatom->value.type)
                      ? (st.EstimateEqual(eatom->value) / Dbl(table.Rows()))
                      : 0.0;
      } else {
        eq_prob = ColumnConstantSelectivity(
            st, table.Rows(), BinaryOperation::kEquals, eatom->value, nullptr,
            true, st.IsUnsigned(), table.IsSampled(),
            table.OorModificationCount(), false,
            is_distinct ? nullptr : oor_applied);
      }
      return is_distinct ? ClampProbability(1.0 - eq_prob)
                         : ClampProbability(eq_prob);
    }
  }
  if (const auto atom = ExtractAtomicPredicate(schema, predicate)) {
    if (atom->column < 0 ||
        static_cast<size_t>(atom->column) >= table.Columns()) {
      if (is_blind_fallback != nullptr) {
        *is_blind_fallback = true;
      }
      return 0.25;
    }
    const auto col_idx = static_cast<size_t>(atom->column);
    return ColumnConstantSelectivity(
        table.Column(col_idx), table.Rows(), atom->operation, atom->value,
        is_blind_fallback, true,
        col_idx < schema.ColumnCount() &&
            schema.GetColumn(col_idx).IsUnsigned(),
        table.IsSampled(), table.OorModificationCount(),
        IsUniqueSchemaCol(schema, col_idx), oor_applied);
  }
  if (const auto eatom = ExtractExprAtomicPredicate(table, schema, predicate);
      eatom && eatom->stats != nullptr) {
    return ColumnConstantSelectivity(
        *eatom->stats, table.Rows(), eatom->operation, eatom->value,
        is_blind_fallback, /*apply_oor_floor=*/true, eatom->stats->IsUnsigned(),
        table.IsSampled(), table.OorModificationCount(), false, oor_applied);
  }
  if (binary.Left()->Type() == TypeTag::kColumnValue &&
      binary.Right()->Type() == TypeTag::kColumnValue &&
      IsRelationalOp(binary.Op())) {
    const int l_off = ResolveStatsColumn(
        table, schema, binary.Left()->AsColumnValue().GetColumnName());
    const int r_off = ResolveStatsColumn(
        table, schema, binary.Right()->AsColumnValue().GetColumnName());
    const BinaryOperation op = binary.Op();
    if (l_off < 0 || r_off < 0) {
      return op == BinaryOperation::kEquals
                 ? 0.1
                 : (op == BinaryOperation::kNotEquals ? 0.9 : 0.25);
    }
    const ColumnStats& l = table.Column(static_cast<size_t>(l_off));
    const ColumnStats& r = table.Column(static_cast<size_t>(r_off));
    const bool comparable =
        op == BinaryOperation::kEquals || l.Type() == r.Type() ||
        (IsNumericValueType(l.Type()) && IsNumericValueType(r.Type())) ||
        l.Unmeasured() || r.Unmeasured();
    if (comparable) {
      if (table.Rows() == 0 && table.IsMeasured()) {
        return 0.0;
      }
      const double rows = table.Rows() > 0 ? Dbl(table.Rows()) : 0.0;
      const double l_nn =
          (l.Unmeasured() || rows == 0.0) ? 1.0 : Dbl(l.NonNullCount()) / rows;
      const double r_nn =
          (r.Unmeasured() || rows == 0.0) ? 1.0 : Dbl(r.NonNullCount()) / rows;
      if (l_off == r_off) {
        const double nan_frac =
            (l.Type() == ValueType::kDouble && !l.Unmeasured() && rows > 0.0)
                ? EstimateNaNCount(l) / rows
                : 0.0;
        if (op == BinaryOperation::kEquals ||
            op == BinaryOperation::kLessThanEquals ||
            op == BinaryOperation::kGreaterThanEquals) {
          return ClampProbability(l_nn - nan_frac);
        }
        if (op == BinaryOperation::kNotEquals) {
          return ClampProbability(nan_frac);
        }
        return 0.0;
      }
      const double both_nn = l_nn * r_nn;
      double eq_sel = 0.0;
      if (l.Unmeasured() && r.Unmeasured()) {
        eq_sel = 0.1 * both_nn;
      } else if (l.Unmeasured() || r.Unmeasured()) {
        const size_t known_ndv = l.Unmeasured() ? r.Distinct() : l.Distinct();
        eq_sel = both_nn / Dbl(std::max<size_t>(1, known_ndv));
      } else if ((op == BinaryOperation::kEquals ||
                  op == BinaryOperation::kNotEquals) &&
                 rows > 0.0 && l.Type() == r.Type() &&
                 l.IsJson() == r.IsJson() && SameStatsCollation(l, r)) {
        const double l_fin =
            std::max(0.0, Dbl(l.NonNullCount()) - EstimateNaNCount(l)) / rows;
        const double r_fin =
            std::max(0.0, Dbl(r.NonNullCount()) - EstimateNaNCount(r)) / rows;
        const double both_fin = std::clamp(l_fin * r_fin, 0.0, both_nn);
        const double matches = l.EstimateJoinMatches(r, /*null_safe=*/false);
        eq_sel = std::clamp(matches / (rows * rows), 0.0, both_fin);
      } else {
        const size_t max_ndv = std::max(l.Distinct(), r.Distinct());
        eq_sel = max_ndv == 0 ? 0.0 : both_nn / Dbl(max_ndv);
      }
      eq_sel = std::clamp(eq_sel, 0.0, both_nn);
      switch (op) {
        case BinaryOperation::kEquals:
          return ClampProbability(eq_sel);
        case BinaryOperation::kNotEquals:
          return ClampProbability(both_nn - eq_sel);
        case BinaryOperation::kLessThan:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThanEquals: {
          const bool inc = (op == BinaryOperation::kLessThanEquals ||
                            op == BinaryOperation::kGreaterThanEquals);
          const bool same_coll = SameStatsCollation(l, r);
          if (!l.Unmeasured() && !r.Unmeasured() && l.Type() == r.Type() &&
              rows > 0.0) {
            const bool swap_lr = (op == BinaryOperation::kGreaterThan ||
                                  op == BinaryOperation::kGreaterThanEquals);
            const ColumnStats& a_st = swap_lr ? r : l;
            const ColumnStats& b_st = swap_lr ? l : r;
            const Value* a_lo = nullptr;
            const Value* a_hi = nullptr;
            const Value* b_lo = nullptr;
            const Value* b_hi = nullptr;
            if (GetDomainMinMax(a_st, &a_lo, &a_hi) &&
                GetDomainMinMax(b_st, &b_lo, &b_hi)) {
              const double a_fin = std::max(0.0, Dbl(a_st.NonNullCount()) -
                                                     EstimateNaNCount(a_st)) /
                                   rows;
              const double b_fin = std::max(0.0, Dbl(b_st.NonNullCount()) -
                                                     EstimateNaNCount(b_st)) /
                                   rows;
              const double both_fin = a_fin * b_fin;
              const bool trunc_any =
                  a_st.HasTruncatedValues() || b_st.HasTruncatedValues();
              if (same_coll) {
                const Collation cc = CollationOf(a_st.CollationId());
                const int hi_vs_lo = CompareUnderCollation(*a_hi, *b_lo, cc);
                if (!trunc_any && (hi_vs_lo < 0 || (hi_vs_lo == 0 && inc))) {
                  return ClampProbability(both_fin);
                }
                const int lo_vs_hi = CompareUnderCollation(*a_lo, *b_hi, cc);
                if (!trunc_any && (lo_vs_hi > 0 || (lo_vs_hi == 0 && !inc))) {
                  return 0.0;
                }
                if (!trunc_any) {
                  if (const auto hp = EstimateColumnLessThanProb(
                          a_st, b_st, inc, cc, a_st.CollationId());
                      hp.has_value()) {
                    return ClampProbability(both_fin * (*hp));
                  }
                }
                if (IsGapMetricType(a_st.Type())) {
                  const long double pa0 = Position(*a_lo, 0, 0);
                  const long double pa1 = Position(*a_hi, 0, 0);
                  const long double pb0 = Position(*b_lo, 0, 0);
                  const long double pb1 = Position(*b_hi, 0, 0);
                  if (std::isfinite(pa0) && std::isfinite(pa1) &&
                      std::isfinite(pb0) && std::isfinite(pb1) && pa1 > pa0 &&
                      pb1 > pb0) {
                    const double lt_p = UniformLessThanProb(pa0, pa1, pb0, pb1);
                    const double p =
                        inc ? std::min(1.0, lt_p + (eq_sel /
                                                    std::max(both_fin, 1e-12)))
                            : lt_p;
                    return ClampProbability(both_fin * p);
                  }
                }
              } else if (!trunc_any &&
                         (a_st.Type() == ValueType::kStruct ||
                          a_st.Type() == ValueType::kArray) &&
                         !HasNestedBinaryConflict(a_st, b_st) &&
                         SameExactValueRec(*a_lo, *a_hi, 0) &&
                         SameExactValueRec(*b_lo, *b_hi, 0)) {
                const int scmp = CompareNestedPairwise(*a_lo, *b_lo);
                if (scmp < 0 || (scmp == 0 && inc)) {
                  return ClampProbability(both_fin);
                }
                return 0.0;
              }
            }
          }
          return inc ? ClampProbability(0.5 * (both_nn - eq_sel) + eq_sel)
                     : ClampProbability(0.5 * (both_nn - eq_sel));
        }
        default:
          break;
      }
    }
  }
  if (const auto comp_sel =
          EstimateCompositeBinaryPredicate(table, schema, binary)) {
    return *comp_sel;
  }
  if (const auto cos = ExtractCosineDistanceBound(table, schema, predicate)) {
    const std::optional<double> sel =
        cos->is_upper_bound ? EvalCosineInterval(std::nullopt, cos)
                            : EvalCosineInterval(cos, std::nullopt);
    if (sel) {
      return *sel;
    }
  }
  if (is_blind_fallback != nullptr) {
    *is_blind_fallback = true;
  }
  return 0.25;
}

}  // namespace

namespace {
void ApplyScaledNorms(double orig_l2, double orig_linf, size_t new_nn,
                      double mult, double* out_l2, double* out_linf) {
  if (new_nn == 0) {
    *out_l2 = 0.0;
    *out_linf = 0.0;
    return;
  }
  const auto nn = static_cast<double>(new_nn);
  if (orig_linf > 0.0) {
    *out_linf = std::clamp(orig_linf * std::max(1.0, mult), 1.0, nn);
  }
  if (orig_l2 > 0.0) {
    *out_l2 = mult >= 1.0 ? std::clamp(orig_l2 * mult, std::sqrt(nn), nn) : 0.0;
  }
}

constexpr size_t kMaxVectorStatsBlobBytes = size_t{1} << 20;
constexpr size_t kBlobSliceBytes = size_t{32} << 10;
constexpr size_t kMaxFdDeterminantCols = 16;

// Writes a length-prefixed byte blob using <= 32 KiB Encoder slices so payloads
// of 65,536+ bytes (e.g. VectorColumnStatistics::kDefaultByteBudget) do not hit
// Encoder::operator<<(string_view)'s uint16_t bin_size_t limit.
void WriteBlob32(Encoder& encoder, std::string_view blob) {
  if (blob.size() > std::numeric_limits<uint32_t>::max()) {
    encoder.SetFormatError("stats blob exceeds uint32_t length");
    return;
  }
  encoder << static_cast<uint32_t>(blob.size());
  for (size_t off = 0; off < blob.size(); off += kBlobSliceBytes) {
    const size_t n = std::min(kBlobSliceBytes, blob.size() - off);
    encoder << blob.substr(off, n);
  }
}

bool ReadBlob32(Decoder& decoder, size_t max_bytes, std::string* out) {
  out->clear();
  uint32_t total = 0;
  decoder >> total;
  if (decoder.Failed() || total == 0 || total > max_bytes) {
    decoder.Fail();
    return false;
  }
  std::string slice;
  size_t remaining = total;
  while (remaining > 0) {
    const size_t expected = std::min(kBlobSliceBytes, remaining);
    decoder >> slice;
    if (decoder.Failed() || slice.size() != expected) {
      out->clear();
      decoder.Fail();
      return false;
    }
    out->append(slice);
    remaining -= expected;
  }
  return true;
}

size_t EstimateValueExtraBytes(const Value& v) noexcept {
  if (v.type == ValueType::kVarChar || v.type == ValueType::kBytes) {
    return v.value.varchar_value.size() + 32;
  }
  if (v.type == ValueType::kArray || v.type == ValueType::kStruct ||
      v.type == ValueType::kInterval) {
    return v.owned_data.RetainedHeapBytes();
  }
  return 0;
}

bool IsValidStatsValue(const Value& v, ValueType expected_type) noexcept {
  return v.type == expected_type &&
         Value::IsValidTagForType(v.type, v.Collation());
}

bool IsValidStatsValueV9(const Value& v, const StatsColumnSpec& spec,
                         bool allow_nan) noexcept {
  if (v.IsNull() || !IsValidStatsValue(v, spec.type)) {
    return false;
  }
  if (!allow_nan && IsDoubleNaN(v)) {
    return false;
  }
  if (spec.type == ValueType::kInt64 && v.IsUnsigned() != spec.is_unsigned) {
    return false;
  }
  if (spec.type == ValueType::kVarChar && spec.is_json && !v.IsJson()) {
    return false;
  }
  return true;
}

bool IsValidScalarElemValue(const Value& v) noexcept {
  if (v.IsNull() || v.type == ValueType::kNull || v.type == ValueType::kArray ||
      v.type == ValueType::kStruct || v.IsVector() || IsDoubleNaN(v)) {
    return false;
  }
  return Value::IsValidTagForType(v.type, v.Collation());
}

bool ValueWithinCellCap(const Value& v, size_t max_bytes) noexcept {
  if (v.IsNull()) {
    return true;
  }
  if (v.type == ValueType::kVarChar || v.type == ValueType::kBytes) {
    return v.value.varchar_value.size() <= max_bytes;
  }
  if (v.type == ValueType::kArray || v.type == ValueType::kStruct) {
    return v.Size() <= max_bytes;
  }
  return true;
}

bool UnusedHighBitsZero(std::span<const uint8_t> mask,
                        uint64_t bit_count) noexcept {
  const uint64_t needed = (bit_count + 7U) >> 3U;
  for (size_t i = static_cast<size_t>(std::min<uint64_t>(needed, mask.size()));
       i < mask.size(); ++i) {
    if (mask[i] != 0) {
      return false;
    }
  }
  const auto rem = static_cast<unsigned>(bit_count & 7U);
  if (rem != 0 && needed > 0 && needed - 1 < mask.size()) {
    const auto valid = static_cast<uint8_t>((1U << rem) - 1U);
    if ((mask[static_cast<size_t>(needed - 1)] & ~valid) != 0) {
      return false;
    }
  }
  return true;
}

bool IsMaskBitSet(std::span<const uint8_t> mask, uint64_t bit) noexcept {
  const uint64_t byte = bit >> 3U;
  return byte < mask.size() && (mask[static_cast<size_t>(byte)] &
                                static_cast<uint8_t>(1U << (bit & 7U))) != 0;
}

bool MasksEqualZeroPadded(std::span<const uint8_t> a,
                          std::span<const uint8_t> b) noexcept {
  const size_t n = std::max(a.size(), b.size());
  for (size_t i = 0; i < n; ++i) {
    const uint8_t x = i < a.size() ? a[i] : uint8_t{0};
    const uint8_t y = i < b.size() ? b[i] : uint8_t{0};
    if (x != y) {
      return false;
    }
  }
  return true;
}

bool ValidateValueFrequencyV9(const ValueFrequency& f) noexcept {
  if (f.count == 0) {
    return false;
  }
  const bool is_str =
      f.value.type == ValueType::kVarChar || f.value.type == ValueType::kBytes;
  if (is_str && f.value.value.varchar_value.size() > kStoredMcvMaxBytes) {
    return false;
  }
  if (f.has_full_hash) {
    if (!f.truncated || !is_str ||
        f.full_len <= f.value.value.varchar_value.size()) {
      return false;
    }
  }
  return true;
}

bool ValidateHistogramBucketV9(const HistogramBucket& b,
                               const StatsColumnSpec& spec, Collation coll,
                               const HistogramBucket* prev) {
  if (b.count == 0 || b.distinct == 0 || b.distinct > b.count ||
      b.lower_repeat > b.count || b.repeat_count > b.count) {
    return false;
  }
  if (!IsValidStatsValueV9(b.lower, spec, /*allow_nan=*/false) ||
      !IsValidStatsValueV9(b.upper, spec, /*allow_nan=*/false)) {
    return false;
  }
  const int cmp = CompareUnderCollation(b.lower, b.upper, coll);
  if (cmp > 0) {
    return false;
  }
  if (cmp == 0 && !b.lower_truncated && !b.upper_truncated) {
    if (b.distinct != 1 || b.lower_repeat != b.count ||
        b.repeat_count != b.count) {
      return false;
    }
  } else if (b.distinct == 1) {
    if (cmp != 0 || b.lower_repeat != b.count || b.repeat_count != b.count) {
      return false;
    }
  } else if (b.lower_repeat > b.count - b.repeat_count) {
    return false;
  }
  if (prev != nullptr) {
    const int pcmp = CompareUnderCollation(prev->upper, b.lower, coll);
    if (pcmp > 0) {
      return false;
    }
    if (pcmp == 0 && !prev->upper_truncated && !b.lower_truncated &&
        b.lower_inclusive) {
      return false;
    }
  }
  return true;
}

void EncodeVectorStatsBlob(const std::optional<VectorColumnStatistics>& vs,
                           std::string* out) {
  out->clear();
  if (vs && vs->Serialize(out) != Status::kSuccess) {
    out->clear();
  }
}

template <typename State, typename RowFn>
Status RunRowScanPass(const Table& target, Transaction& txn,
                      const std::vector<Table::ScanMorsel>& morsels,
                      size_t nworkers, std::vector<State>& states,
                      size_t expected_cols, RowFn&& row_fn,
                      bool use_morsels = false) {
  auto scan_iter = [&](Iterator& it, State& ws,
                       const std::atomic<bool>* abort_flag) -> Status {
    uint64_t rows_seen = 0;
    for (; it.IsValid() &&
           (!abort_flag || !abort_flag->load(std::memory_order_relaxed));
         ++it) {
      if ((rows_seen++ & 1023U) == 0) {
        RETURN_IF_FAIL(txn.CheckStatementTimeout());
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      const Row& row = *it;
      if (row.Count() != expected_cols) {
        return StatusError(StatusCode::kCorrupt,
                           "row column count does not match table schema");
      }
      RETURN_IF_FAIL(row_fn(row, ws));
    }
    return (abort_flag && abort_flag->load(std::memory_order_relaxed))
               ? Status::kSuccess
               : it.GetStatus();
  };
  if (nworkers <= 1) {
    if (use_morsels) {
      for (const Table::ScanMorsel& morsel : morsels) {
        RETURN_IF_FAIL(txn.CheckStatementTimeout());
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        Iterator it = target.BeginMorselScan(txn, morsel);
        RETURN_IF_FAIL(scan_iter(it, states[0], nullptr));
      }
      return Status::kSuccess;
    }
    Iterator it = target.BeginFullScan(txn);
    return scan_iter(it, states[0], nullptr);
  }
  std::atomic<bool> failed{false};
  RETURN_IF_FAIL(RunParallelTasks(nworkers, [&](size_t w) {
    const size_t begin = (w * morsels.size()) / nworkers;
    const size_t end = ((w + 1) * morsels.size()) / nworkers;
    for (size_t m = begin; m < end && !failed.load(std::memory_order_relaxed);
         ++m) {
      Iterator it = target.BeginMorselScan(txn, morsels[m]);
      if (const Status st = scan_iter(it, states[w], &failed);
          st != Status::kSuccess) {
        states[w].status = st;
        failed.store(true, std::memory_order_relaxed);
        return;
      }
    }
  }));
  for (const State& st : states) {
    RETURN_IF_FAIL(st.status);
  }
  return Status::kSuccess;
}
struct McvMassSummary {
  bool ready{false};
  double mass{0.0};
  size_t ndv{0};
};

double EstimateEqualImpl(const ColumnStats& st, const Value& raw_value,
                         bool check_mcv, McvMassSummary* mcv_summary) {
  const size_t non_null_count = st.NonNullCount();
  const size_t distinct_count = st.Distinct();
  if (IsDoubleNaN(raw_value) || non_null_count == 0 || distinct_count == 0) {
    return 0.0;
  }
  const ValueType type = st.Type();
  const std::optional<Value> raw_coerced = CoerceValue(raw_value, type);
  const std::optional<Value> value =
      raw_coerced ? std::optional<Value>(
                        NormalizeNestedLiteralForStats(st, *raw_coerced))
                  : std::nullopt;
  if (!value || IsDoubleNaN(*value)) {
    return 0.0;
  }
  const double nn = Dbl(non_null_count);
  const double finite_nn = std::max(0.0, nn - EstimateNaNCount(st));
  if (finite_nn == 0.0) {
    return 0.0;
  }
  const double ds = st.DistScale();
  const Collation coll = CollationOf(st.CollationId());
  const auto& mcv = st.MostCommonValues();
  const auto& lowest = st.LowestValues();
  const auto& highest = st.HighestValues();
  const auto& hist = st.Histogram();
  const bool has_truncated = st.HasTruncatedValues();
  const bool is_str =
      (type == ValueType::kVarChar || type == ValueType::kBytes);
  const bool nested_cross_coll =
      (type == ValueType::kStruct || type == ValueType::kArray) &&
      value->type == type && HasNestedCrossCollation(st, *value);
  if (nested_cross_coll) {
    double mcv_mass = 0.0;
    size_t mcv_ndv = 0;
    if (mcv_summary != nullptr && mcv_summary->ready) {
      mcv_mass = mcv_summary->mass;
      mcv_ndv = mcv_summary->ndv;
    } else {
      for (const ValueFrequency& f : mcv) {
        if ((!f.truncated || f.has_full_hash) && !IsDoubleNaN(f.value)) {
          mcv_mass += Dbl(f.count) * ds;
          ++mcv_ndv;
        }
      }
      if (mcv_summary != nullptr) {
        mcv_summary->mass = mcv_mass;
        mcv_summary->ndv = mcv_ndv;
        mcv_summary->ready = true;
      }
    }
    std::vector<const Value*> seen;
    seen.reserve(mcv.size() + lowest.size() + highest.size());
    double mcv_hits = 0.0;
    double non_mcv_hits = 0.0;
    auto accumulate = [&](const std::vector<ValueFrequency>& list,
                          double* out) {
      for (const ValueFrequency& f : list) {
        if (f.count == 0 || f.truncated || f.value.type != type) {
          continue;
        }
        if (std::ranges::any_of(seen, [&](const Value* prev) {
              return SameExactValueRec(*prev, f.value, 0);
            })) {
          continue;
        }
        seen.push_back(&f.value);
        if (CompareNestedPairwise(f.value, *value) == 0) {
          *out += Dbl(f.count) * ds;
        }
      }
    };
    if (check_mcv) {
      accumulate(mcv, &mcv_hits);
    }
    accumulate(lowest, &non_mcv_hits);
    accumulate(highest, &non_mcv_hits);
    if (mcv_ndv > 0 && mcv_mass >= finite_nn - 1e-9) {
      return std::min(finite_nn, mcv_hits + non_mcv_hits);
    }
    const double rem_rows = std::max(0.0, finite_nn - mcv_mass - non_mcv_hits);
    const size_t rem_ndv =
        distinct_count > mcv_ndv ? distinct_count - mcv_ndv : 1;
    return std::min(finite_nn,
                    mcv_hits + non_mcv_hits + (rem_rows / Dbl(rem_ndv)));
  }
  // When an explicit und:ci literal queries a binary/uncollated VARCHAR column,
  // multiple distinct stored entries may fold to the same value and `hist` is
  // ordered under `coll` rather than und:ci (so do not lower_bound `hist`).
  if (type == ValueType::kVarChar && !value->IsJson() &&
      coll != Collation::kCaseInsensitive &&
      CollationOf(*value) == Collation::kCaseInsensitive) {
    double mcv_mass = 0.0;
    size_t mcv_ndv = 0;
    if (mcv_summary != nullptr && mcv_summary->ready) {
      mcv_mass = mcv_summary->mass;
      mcv_ndv = mcv_summary->ndv;
    } else {
      for (const ValueFrequency& f : mcv) {
        if ((!f.truncated || f.has_full_hash) && !IsDoubleNaN(f.value)) {
          mcv_mass += Dbl(f.count) * ds;
          ++mcv_ndv;
        }
      }
      if (mcv_summary != nullptr) {
        mcv_summary->mass = mcv_mass;
        mcv_summary->ndv = mcv_ndv;
        mcv_summary->ready = true;
      }
    }
    std::vector<std::string_view> seen;
    seen.reserve(mcv.size() + lowest.size() + highest.size());
    double mcv_hits = 0.0;
    double non_mcv_hits = 0.0;
    auto accumulate = [&](const std::vector<ValueFrequency>& list,
                          double* out) {
      for (const ValueFrequency& f : list) {
        if (f.count == 0 || f.truncated ||
            f.value.type != ValueType::kVarChar || f.value.IsJson()) {
          continue;
        }
        const std::string_view sv = f.value.value.varchar_value;
        if (std::ranges::find(seen, sv) != seen.end()) {
          continue;
        }
        seen.push_back(sv);
        if (CmpStatsVal(f.value, *value, Collation::kCaseInsensitive) == 0) {
          *out += Dbl(f.count) * ds;
        }
      }
    };
    if (check_mcv) {
      accumulate(mcv, &mcv_hits);
    }
    accumulate(lowest, &non_mcv_hits);
    accumulate(highest, &non_mcv_hits);
    if (mcv_ndv > 0 && mcv_mass >= finite_nn - 1e-9) {
      return std::min(finite_nn, mcv_hits + non_mcv_hits);
    }
    const double rem_rows = std::max(0.0, finite_nn - mcv_mass - non_mcv_hits);
    const size_t rem_ndv =
        distinct_count > mcv_ndv ? distinct_count - mcv_ndv : 1;
    return std::min(finite_nn,
                    mcv_hits + non_mcv_hits + (rem_rows / Dbl(rem_ndv)));
  }
  // Check exact (up to 256 B) and hashed (>256 B) MCV/boundary entries before
  // compacting the query value to the 64 B histogram prefix.
  if (is_str) {
    std::optional<std::string> folded_cache;
    std::optional<uint64_t> hash_cache;
    auto folded_view = [&]() -> std::string_view {
      if (type == ValueType::kVarChar && coll == Collation::kCaseInsensitive &&
          !value->IsJson()) {
        if (!folded_cache.has_value()) {
          folded_cache = FoldCaseForCollation(value->value.varchar_value);
        }
        return *folded_cache;
      }
      return value->value.varchar_value;
    };
    const auto scan_str_list = [&](const std::vector<ValueFrequency>& list) {
      for (const ValueFrequency& f : list) {
        if (f.count == 0 || f.value.type != value->type) {
          continue;
        }
        if (!f.truncated) {
          if (CmpStatsVal(f.value, *value, coll) == 0) {
            return std::optional<double>(
                std::min(finite_nn, Dbl(f.count) * ds));
          }
        } else if (f.has_full_hash) {
          const std::string_view fv = folded_view();
          const std::string_view fp = f.value.value.varchar_value;
          if (fv.size() == f.full_len && fv.size() > fp.size() &&
              fv.substr(0, fp.size()) == fp) {
            if (!hash_cache.has_value()) {
              hash_cache = StatsHash64V9(fv, kMcvHashSeed);
            }
            if (*hash_cache == f.full_hash) {
              return std::optional<double>(
                  std::min(finite_nn, Dbl(f.count) * ds));
            }
          }
        }
      }
      return std::optional<double>{};
    };
    if (check_mcv) {
      if (const auto hit = scan_str_list(mcv); hit.has_value()) {
        return *hit;
      }
    }
    if (const auto hit = scan_str_list(lowest); hit.has_value()) {
      return *hit;
    }
    if (const auto hit = scan_str_list(highest); hit.has_value()) {
      return *hit;
    }
  }
  const CompactResult cr = CompactValueWithInfo(*value);
  if (cr.omitted) {
    return finite_nn / Dbl(distinct_count);
  }
  const Value& q = cr.value;
  const bool q_trunc = cr.truncated;
  if (!is_str && !q_trunc) {
    const auto scan_list = [&](const std::vector<ValueFrequency>& list) {
      for (const ValueFrequency& f : list) {
        if (!f.truncated && f.count > 0 && f.value.type == q.type &&
            !IsDoubleNaN(f.value) && CmpStatsVal(f.value, q, coll) == 0) {
          return std::optional<double>(std::min(finite_nn, Dbl(f.count) * ds));
        }
      }
      return std::optional<double>{};
    };
    if (check_mcv) {
      if (const auto hit = scan_list(mcv); hit.has_value()) {
        return *hit;
      }
    }
    if (const auto hit = scan_list(lowest); hit.has_value()) {
      return *hit;
    }
    if (const auto hit = scan_list(highest); hit.has_value()) {
      return *hit;
    }
  }
  if (!hist.empty()) {
    const auto it =
        std::lower_bound(hist.begin(), hist.end(), q,
                         [&](const HistogramBucket& b, const Value& target) {
                           return CmpStatsVal(b.upper, target, coll) < 0;
                         });
    if (it != hist.end() && !IsDoubleNaN(it->upper)) {
      const auto idx = static_cast<size_t>(it - hist.begin());
      const int cmp_lo = CmpStatsVal(q, it->lower, coll);
      const int cmp_hi = CmpStatsVal(q, it->upper, coll);
      const bool left_open = IsBucketLeftOpen(hist, idx, coll);
      const bool right_open = !it->upper_inclusive;
      if ((cmp_lo > 0 || (cmp_lo == 0 && !left_open)) &&
          (cmp_hi < 0 ||
           (cmp_hi == 0 && (!right_open || q_trunc || it->upper_truncated)))) {
        if (it->count == 0) {
          return 0.0;
        }
        const bool upper_may_be_trunc =
            q_trunc || it->upper_truncated ||
            (has_truncated && cmp_hi == 0 && is_str &&
             it->upper.value.varchar_value.size() + 3 >=
                 kStoredStringPrefixLength);
        const bool lower_may_be_trunc =
            q_trunc || it->lower_truncated ||
            (has_truncated && cmp_lo == 0 && is_str &&
             it->lower.value.varchar_value.size() + 3 >=
                 kStoredStringPrefixLength);
        if (cmp_hi == 0 && !upper_may_be_trunc && it->repeat_count > 0) {
          return std::min(finite_nn,
                          Dbl(std::min(it->repeat_count, it->count)) * ds);
        }
        if (cmp_lo == 0 && !lower_may_be_trunc && it->lower_repeat > 0) {
          return std::min(finite_nn,
                          Dbl(std::min(it->lower_repeat, it->count)) * ds);
        }
        if (upper_may_be_trunc || lower_may_be_trunc ||
            (it->repeat_count == 0 && it->lower_repeat == 0)) {
          const size_t d = std::max<size_t>(1, it->distinct);
          return std::min(finite_nn, (Dbl(it->count) * ds) / Dbl(d));
        }
        const size_t hi_rep = std::min(it->repeat_count, it->count);
        const size_t lo_rep =
            (!left_open && it->lower_repeat > 0 &&
             CmpStatsVal(it->lower, it->upper, coll) < 0)
                ? std::min(it->lower_repeat, it->count - hi_rep)
                : 0;
        const size_t rem_c = it->count - hi_rep - lo_rep;
        const size_t end_d = (hi_rep > 0 ? size_t{1} : size_t{0}) +
                             (lo_rep > 0 ? size_t{1} : size_t{0});
        const size_t rem_d = it->distinct > end_d ? it->distinct - end_d : 1;
        return std::min(finite_nn, (Dbl(rem_c) * ds) / Dbl(rem_d));
      }
    }
    // Truncated upper-bound guard: a query string longer than the stored
    // prefix that shares highest.back()'s prefix is not provably out of range.
    if (has_truncated && !highest.empty() && highest.back().truncated &&
        SharesTruncatedPrefix(*value, highest.back().value, coll)) {
      return std::min(finite_nn, finite_nn / Dbl(distinct_count));
    }
    return 0.0;
  }
  double mcv_mass = 0.0;
  size_t mcv_ndv = 0;
  if (mcv_summary != nullptr && mcv_summary->ready) {
    mcv_mass = mcv_summary->mass;
    mcv_ndv = mcv_summary->ndv;
  } else {
    for (const ValueFrequency& f : mcv) {
      if ((!f.truncated || f.has_full_hash) && !IsDoubleNaN(f.value)) {
        mcv_mass += Dbl(f.count) * ds;
        ++mcv_ndv;
      }
    }
    if (mcv_summary != nullptr) {
      mcv_summary->mass = mcv_mass;
      mcv_summary->ndv = mcv_ndv;
      mcv_summary->ready = true;
    }
  }
  if (mcv_ndv > 0 && mcv_mass >= finite_nn - 1e-9) {
    return 0.0;
  }
  const size_t nan_ndv = (nn > finite_nn) ? 1 : 0;
  const size_t finite_ndv =
      distinct_count > nan_ndv ? distinct_count - nan_ndv : 1;
  const double rem_rows = std::max(0.0, finite_nn - mcv_mass);
  const size_t rem_ndv = finite_ndv > mcv_ndv ? finite_ndv - mcv_ndv : 1;
  return std::min(finite_nn, rem_rows / Dbl(rem_ndv));
}

}  // namespace

double ColumnStats::EstimateEqual(const Value& raw_value) const {
  return EstimateEqualImpl(*this, raw_value, /*check_mcv=*/true, nullptr);
}

double ColumnStats::ClusteringStrength() const {
  return std::isfinite(correlation_)
             ? std::clamp(std::abs(correlation_), 0.0, 1.0)
             : 0.0;
}

void ColumnStats::SetCounts(size_t non_null_count, size_t null_count,
                            size_t distinct_count) noexcept {
  non_null_count_ = non_null_count;
  null_count_ = null_count;
  if (nan_count_ > non_null_count_) {
    nan_count_ = non_null_count_;
  }
  if (non_null_count_ == 0 || non_null_count_ == nan_count_) {
    min_max_.reset();
  }
  distinct_count_ =
      non_null_count == 0 ? 0 : std::min(distinct_count, non_null_count);
}

void ColumnStats::SetNorms(double degree_l2_norm, double degree_linf_norm,
                           bool exact_upper) noexcept {
  const bool l2_ok = std::isfinite(degree_l2_norm) && degree_l2_norm >= 0.0;
  const bool linf_ok =
      std::isfinite(degree_linf_norm) && degree_linf_norm >= 0.0;
  degree_l2_norm_ = l2_ok ? std::max(0.0, degree_l2_norm) : 0.0;
  degree_linf_norm_ = linf_ok ? std::max(0.0, degree_linf_norm) : 0.0;
  norms_exact_upper_ = exact_upper && l2_ok && linf_ok;
  linf_exact_upper_ = norms_exact_upper_;
  if (norms_exact_upper_) {
    degree_l1_norm_ =
        std::max(RoundUpU64ToDouble(U64(non_null_count_)), degree_l2_norm_);
    degree_l4_norm_ = degree_l2_norm_;
    degree_l2_est_ = degree_l2_norm_;
  } else {
    degree_l2_est_ = degree_l2_norm_;
  }
}

void ColumnStats::SetNormsV9(double degree_l1_norm, double degree_l2_norm,
                             double degree_l4_norm, double degree_linf_norm,
                             double degree_l2_est, bool norms_exact_upper,
                             bool linf_exact_upper) noexcept {
  auto clean = [](double v, bool* ok) noexcept {
    if (std::isfinite(v) && v >= 0.0) {
      *ok = true;
      return v == 0.0 ? 0.0 : v;
    }
    *ok = false;
    return 0.0;
  };
  bool l1_ok = false, l2_ok = false, l4_ok = false, linf_ok = false,
       est_ok = false;
  degree_l1_norm_ = clean(degree_l1_norm, &l1_ok);
  degree_l2_norm_ = clean(degree_l2_norm, &l2_ok);
  degree_l4_norm_ = clean(degree_l4_norm, &l4_ok);
  degree_linf_norm_ = clean(degree_linf_norm, &linf_ok);
  degree_l2_est_ = clean(degree_l2_est, &est_ok);
  norms_exact_upper_ = norms_exact_upper && l1_ok && l2_ok && l4_ok && linf_ok;
  linf_exact_upper_ = (linf_exact_upper || norms_exact_upper_) && linf_ok;
  if (!linf_exact_upper_) {
    norms_exact_upper_ = false;
  }
}

void ColumnStats::ClipToRange(const std::optional<Value>& raw_lower,
                              bool lower_inclusive,
                              const std::optional<Value>& raw_upper,
                              bool upper_inclusive) {
  if (!is_measured_ || (!raw_lower.has_value() && !raw_upper.has_value())) {
    return;
  }
  hll_.reset();
  synopsis_flags_ = 0;
  nan_count_ = 0;
  if ((raw_lower && IsDoubleNaN(*raw_lower)) ||
      (raw_upper && IsDoubleNaN(*raw_upper))) {
    dist_.reset();
    min_max_.reset();
    dist_scale_ = 1.0;
    return;
  }
  const std::optional<Value> raw_lo =
      raw_lower ? CoerceValue(*raw_lower, type_) : std::nullopt;
  const std::optional<Value> raw_hi =
      raw_upper ? CoerceValue(*raw_upper, type_) : std::nullopt;
  const std::optional<Value> lo =
      raw_lo
          ? std::optional<Value>(NormalizeNestedLiteralForStats(*this, *raw_lo))
          : std::nullopt;
  const std::optional<Value> hi =
      raw_hi
          ? std::optional<Value>(NormalizeNestedLiteralForStats(*this, *raw_hi))
          : std::nullopt;
  if ((raw_lower && !lo) || (raw_upper && !hi)) {
    return;
  }
  if ((lo && IsDoubleNaN(*lo)) || (hi && IsDoubleNaN(*hi))) {
    dist_.reset();
    min_max_.reset();
    dist_scale_ = 1.0;
    return;
  }
  const bool nested_cross_coll =
      (type_ == ValueType::kStruct || type_ == ValueType::kArray) &&
      ((lo && HasNestedCrossCollation(*this, *lo)) ||
       (hi && HasNestedCrossCollation(*this, *hi)));
  if (nested_cross_coll) {
    return;
  }
  const Collation coll = CollationOf(collation_);
  if (lo && hi) {
    const int cmp = CompareUnderCollation(*lo, *hi, coll);
    if (cmp > 0 || (cmp == 0 && (!lower_inclusive || !upper_inclusive))) {
      dist_.reset();
      min_max_.reset();
      dist_scale_ = 1.0;
      return;
    }
  }
  const std::optional<CompactResult> lo_cr =
      lo ? std::optional<CompactResult>(CompactValueWithInfo(*lo))
         : std::nullopt;
  const std::optional<CompactResult> hi_cr =
      hi ? std::optional<CompactResult>(CompactValueWithInfo(*hi))
         : std::nullopt;
  if ((lo_cr && lo_cr->omitted) || (hi_cr && hi_cr->omitted)) {
    return;
  }
  const std::optional<Value> clo =
      lo_cr ? std::optional<Value>(lo_cr->value) : std::nullopt;
  const std::optional<Value> chi =
      hi_cr ? std::optional<Value>(hi_cr->value) : std::nullopt;
  const bool lo_inc = lower_inclusive || (lo_cr && lo_cr->truncated);
  const bool hi_inc = upper_inclusive || (hi_cr && hi_cr->truncated);
  if (clo && chi) {
    const int cmp = CompareUnderCollation(*clo, *chi, coll);
    if (cmp > 0 || (cmp == 0 && (!lo_inc || !hi_inc))) {
      dist_.reset();
      min_max_.reset();
      dist_scale_ = 1.0;
      return;
    }
  }
  // Update separated min_max_ directly (never emit count == 0 sentinels).
  if (min_max_.has_value()) {
    if (clo && CompareUnderCollation(min_max_->min_value, *clo, coll) < 0) {
      min_max_->min_value = *clo;
      min_max_->min_truncated = lo_cr->truncated;
      min_max_->min_exact = false;
    } else if (clo && !lo_inc &&
               CompareUnderCollation(min_max_->min_value, *clo, coll) == 0) {
      min_max_->min_exact = false;
    }
    if (chi && CompareUnderCollation(min_max_->max_value, *chi, coll) > 0) {
      min_max_->max_value = *chi;
      min_max_->max_truncated = hi_cr->truncated;
      min_max_->max_exact = false;
    } else if (chi && !hi_inc &&
               CompareUnderCollation(min_max_->max_value, *chi, coll) == 0) {
      min_max_->max_exact = false;
    }
    if (CompareUnderCollation(min_max_->min_value, min_max_->max_value, coll) >
        0) {
      min_max_.reset();
    }
  } else if (clo && chi && non_null_count_ > 0) {
    min_max_ = ColumnMinMax{.min_value = *clo,
                            .max_value = *chi,
                            .min_exact = false,
                            .max_exact = false,
                            .min_truncated = lo_cr->truncated,
                            .max_truncated = hi_cr->truncated};
  }
  if (dist_ == nullptr) {
    return;
  }
  const auto in_bounds = [&](const Value& v, bool v_trunc) {
    if (IsDoubleNaN(v)) {
      return false;
    }
    if (clo) {
      const int c = CompareUnderCollation(v, *clo, coll);
      if ((lo_inc || v_trunc) ? (c < 0) : (c <= 0)) {
        return false;
      }
    }
    if (chi) {
      const int c = CompareUnderCollation(v, *chi, coll);
      if ((hi_inc || v_trunc) ? (c > 0) : (c >= 0)) {
        return false;
      }
    }
    return true;
  };
  ColumnDistribution& d = MutableDist();
  for (auto* list : {&d.lowest, &d.highest, &d.most_common}) {
    std::erase_if(*list, [&](const ValueFrequency& f) {
      return !in_bounds(f.value, f.truncated);
    });
  }
  const bool hist_lo_inc = lo_inc || has_truncated_values_;
  const bool hist_hi_inc = hi_inc || has_truncated_values_;
  std::vector<HistogramBucket> kept;
  kept.reserve(d.histogram.size());
  for (size_t i = 0; i < d.histogram.size(); ++i) {
    HistogramBucket b = d.histogram[i];
    if (IsDoubleNaN(b.upper)) {
      continue;
    }
    const bool left_open = IsBucketLeftOpen(d.histogram, i, coll);
    if (clo) {
      const int c = CompareUnderCollation(b.upper, *clo, coll);
      if (hist_lo_inc ? (c < 0) : (c <= 0)) {
        continue;
      }
    }
    if (chi) {
      const int c = CompareUnderCollation(b.lower, *chi, coll);
      if (c > 0 ||
          (c == 0 && (!hist_hi_inc || (left_open && !has_truncated_values_)))) {
        continue;
      }
    }
    const bool clip_lo = clo && CompareUnderCollation(b.lower, *clo, coll) < 0;
    const bool clip_hi = chi && CompareUnderCollation(b.upper, *chi, coll) > 0;
    const bool drop_upper =
        chi && !hist_hi_inc && CompareUnderCollation(b.upper, *chi, coll) == 0;
    if (drop_upper) {
      const size_t rep =
          b.repeat_count > 0
              ? std::min(b.repeat_count, b.count)
              : (b.distinct > 0 ? std::max<size_t>(1, b.count / b.distinct)
                                : 0);
      b.count = b.count > rep ? b.count - rep : 0;
      b.repeat_count = 0;
      b.upper_inclusive = false;
      b.lower_repeat = std::min(b.lower_repeat, b.count);
      b.distinct = b.distinct > 1 ? b.distinct - 1 : 0;
      if (b.count == 0) {
        continue;
      }
    }
    const bool drop_lower = clo && !hist_lo_inc && !left_open &&
                            CompareUnderCollation(b.lower, *clo, coll) == 0;
    if (drop_lower) {
      const size_t lrep =
          b.lower_repeat > 0
              ? std::min(b.lower_repeat, b.count)
              : (b.distinct > 0 ? std::max<size_t>(1, b.count / b.distinct)
                                : 0);
      b.count = b.count > lrep ? b.count - lrep : 0;
      b.lower_repeat = 0;
      b.lower_inclusive = false;
      b.repeat_count = std::min(b.repeat_count, b.count);
      b.distinct = b.distinct > 1 ? b.distinct - 1 : 0;
      if (b.count == 0) {
        continue;
      }
    }
    if (clip_lo || clip_hi) {
      const Value new_lo = clip_lo ? *clo : b.lower;
      const Value new_hi = clip_hi ? *chi : b.upper;
      const bool point_clip = CompareUnderCollation(new_lo, new_hi, coll) == 0;
      const size_t orig_hi_rep =
          (!drop_upper && b.upper_inclusive && !b.upper_truncated)
              ? std::min(b.repeat_count, b.count)
              : 0;
      const size_t orig_lo_rep =
          (!drop_lower && !left_open && !b.lower_truncated &&
           CompareUnderCollation(b.lower, b.upper, coll) < 0)
              ? std::min(b.lower_repeat, b.count - orig_hi_rep)
              : 0;
      const size_t keep_hi_rep = clip_hi ? 0 : orig_hi_rep;
      const size_t keep_lo_rep = clip_lo ? 0 : orig_lo_rep;
      const size_t interior = b.count - orig_hi_rep - orig_lo_rep;
      const size_t orig_end_d = (orig_hi_rep > 0 ? size_t{1} : size_t{0}) +
                                (orig_lo_rep > 0 ? size_t{1} : size_t{0});
      const size_t int_d =
          b.distinct > orig_end_d ? b.distinct - orig_end_d : 0;
      const size_t eff_int_d =
          int_d > 0 ? int_d : (interior > 0 ? size_t{1} : size_t{0});
      size_t new_interior = 0;
      size_t new_int_d = 0;
      if (interior > 0) {
        if (point_clip) {
          // A degenerate [v, v] clip has zero continuous width, so
          // InterpolateSubrangeFraction returns 0.0 when b.lower < b.upper;
          // when neither kept endpoint repeat already accounts for v, assign
          // one average interior value's mass instead of collapsing to 1 row.
          if (keep_lo_rep == 0 && keep_hi_rep == 0) {
            const bool eff_lo_inc =
                clip_lo ? hist_lo_inc : (!left_open && !drop_lower);
            const bool eff_hi_inc = clip_hi ? hist_hi_inc : b.upper_inclusive;
            if (eff_lo_inc && eff_hi_inc) {
              new_interior = std::max<size_t>(
                  1, ScaleCount(interior, 1.0 / std::max(1.0, Dbl(eff_int_d))));
              new_int_d = 1;
            }
          }
        } else {
          const double frac = InterpolateSubrangeFraction(
              b.lower, b.upper, new_lo, new_hi, collation_, 0.5);
          new_interior = std::max<size_t>((clip_hi && keep_lo_rep == 0) ? 1 : 0,
                                          ScaleCount(interior, frac));
          new_int_d = ScaleCount(eff_int_d, frac);
          if (new_interior > 0 && new_int_d == 0) {
            new_int_d = 1;
          }
        }
      }
      b.count = new_interior + keep_lo_rep + keep_hi_rep;
      if (clip_lo) {
        b.lower_inclusive = lo_inc;
        b.lower_truncated = lo_cr->truncated;
      }
      if (clip_hi) {
        b.upper_inclusive = hi_inc;
        b.upper_truncated = hi_cr->truncated;
      }
      if (b.count == 0) {
        continue;
      }
      if (point_clip && !b.lower_truncated && !b.upper_truncated) {
        b.lower_repeat = b.count;
        b.repeat_count = b.count;
        b.distinct = 1;
      } else {
        b.lower_repeat = std::min(keep_lo_rep, b.count);
        b.repeat_count = std::min(keep_hi_rep, b.count - b.lower_repeat);
        const size_t keep_end_d = (keep_hi_rep > 0 ? size_t{1} : size_t{0}) +
                                  (keep_lo_rep > 0 ? size_t{1} : size_t{0});
        const size_t new_d = new_int_d + keep_end_d;
        b.distinct = std::clamp<size_t>(new_d, 1, std::max<size_t>(1, b.count));
      }
      b.lower = new_lo;
      b.upper = new_hi;
    }
    kept.push_back(std::move(b));
  }
  d.histogram = std::move(kept);
  if (d.Empty()) {
    dist_.reset();
    dist_scale_ = 1.0;
    return;
  }
  if (non_null_count_ > 0) {
    // Collapse an exact non-truncated singleton [v, v] so surviving
    // lowest/highest/MCV counts match non_null_count_ without rounding skew
    // from a clipped histogram bucket.
    if (clo && chi && lo_inc && hi_inc && !lo_cr->truncated &&
        !hi_cr->truncated && !has_truncated_values_ &&
        CompareUnderCollation(*clo, *chi, coll) == 0) {
      const ValueFrequency vf{
          .value = *clo, .count = non_null_count_, .truncated = false};
      d.histogram.clear();
      d.most_common = {vf};
      d.lowest = {vf};
      d.highest = {vf};
      min_max_ = ColumnMinMax{.min_value = *clo,
                              .max_value = *clo,
                              .min_exact = false,
                              .max_exact = false,
                              .min_truncated = false,
                              .max_truncated = false};
      dist_scale_ = 1.0;
      return;
    }
    double raw_mass = 0.0;
    for (const ValueFrequency& f : d.most_common) {
      raw_mass += Dbl(f.count);
    }
    for (const HistogramBucket& b : d.histogram) {
      raw_mass += Dbl(b.count);
    }
    if (raw_mass <= 0.0 && distinct_count_ > 0) {
      // Only boundary values survived; renormalize from them only when they
      // cover the full distinct domain (never inflate 2 endpoints of a wide
      // domain to non_null_count_).
      std::vector<const ValueFrequency*> seen;
      seen.reserve(d.lowest.size() + d.highest.size());
      double boundary_mass = 0.0;
      for (const auto* list : {&d.lowest, &d.highest}) {
        for (const ValueFrequency& f : *list) {
          if (f.count == 0 || f.truncated) {
            continue;
          }
          if (std::ranges::none_of(seen, [&](const ValueFrequency* k) {
                return k->value.type == f.value.type &&
                       CompareUnderCollation(k->value, f.value, coll) == 0;
              })) {
            seen.push_back(&f);
            boundary_mass += Dbl(f.count);
          }
        }
      }
      if (seen.size() >= distinct_count_) {
        raw_mass = boundary_mass;
      }
    }
    if (raw_mass > 0.0) {
      const double next_scale = Dbl(non_null_count_) / raw_mass;
      dist_scale_ = std::isfinite(next_scale)
                        ? next_scale
                        : std::numeric_limits<double>::max();
    }
  }
}

ColumnStats ColumnStats::UntransformedPrior() const {
  ColumnStats prior(*this);
  prior.dist_.reset();
  prior.min_max_.reset();
  prior.dist_scale_ = 1.0;
  prior.nan_count_ = 0;
  prior.base_domain_ndv_ = 0;
  prior.compressed_bytes_ = 0;
  prior.synopsis_flags_ = 0;
  prior.correlation_ = 0.0;
  prior.degree_l1_norm_ = 0.0;
  prior.degree_l2_norm_ = 0.0;
  prior.degree_l4_norm_ = 0.0;
  prior.degree_linf_norm_ = 0.0;
  prior.degree_l2_est_ = 0.0;
  prior.is_non_decreasing_ = false;
  prior.has_truncated_values_ = false;
  prior.norms_exact_upper_ = false;
  prior.linf_exact_upper_ = false;
  prior.vector_stats_.reset();
  prior.hll_.reset();
  prior.bigram_df_.reset();
  prior.composite_stats_.reset();
  prior.origin_group_ = 0;
  prior.origin_col_ = 0;
  prior.origin_null_padded_ = false;
  prior.origin_sample_.reset();
  return prior;
}

size_t BigramDfStats::EstimatedMemoryBytes() const noexcept {
  size_t total = sizeof(*this);
  total = SatAddSize(total, top.capacity() * sizeof(BigramDfEntry));
  total = SatAddSize(total, cms_counters.capacity() * sizeof(uint16_t));
  return total;
}

size_t CompositeColumnStats::EstimatedMemoryBytes() const noexcept {
  size_t total = sizeof(*this);
  if (const auto* arr = std::get_if<ArrayColumnStats>(&data)) {
    total =
        SatAddSize(total, arr->elem_mcv.capacity() * sizeof(ValueFrequency));
    for (const ValueFrequency& f : arr->elem_mcv) {
      total = SatAddSize(total, EstimateValueExtraBytes(f.value));
    }
  } else if (const auto* st = std::get_if<StructColumnStats>(&data)) {
    total = SatAddSize(total, st->fields.capacity() * sizeof(StructFieldStat));
  } else if (const auto* js = std::get_if<JsonColumnStats>(&data)) {
    total = SatAddSize(total, js->keys.capacity() * sizeof(JsonKeyStat));
    for (const JsonKeyStat& k : js->keys) {
      total = SatAddSize(total, k.key.capacity());
    }
  }
  return total;
}

size_t ExtendedStatEntry::EstimatedMemoryBytes() const noexcept {
  size_t total = sizeof(*this) + stat_name.capacity() +
                 (cols.capacity() * sizeof(uint16_t));
  if (const auto* mc = std::get_if<MultiColStats>(&payload)) {
    total = SatAddSize(
        total, (mc->ndv_subsets.capacity() * sizeof(MultiColNdvSubset)) +
                   (mc->mcv.capacity() * sizeof(MultiColMcvItem)) +
                   (mc->deps.capacity() * sizeof(MultiColDep)));
    for (const auto& item : mc->mcv) {
      total = SatAddSize(total, item.values.capacity() * sizeof(Value));
      for (const Value& v : item.values) {
        total = SatAddSize(total, EstimateValueExtraBytes(v));
      }
    }
  } else if (const auto* cs2 = std::get_if<Cs2CorrelatedSample>(&payload)) {
    total =
        SatAddSize(total, (cs2->key_cols.capacity() * sizeof(uint16_t)) +
                              (cs2->proj_cols.capacity() * sizeof(uint16_t)) +
                              cs2->elided_proj_mask.capacity() +
                              cs2->cell_trunc_mask.capacity() +
                              (cs2->rows.capacity() * sizeof(Cs2SampleRow)));
    for (const auto& r : cs2->rows) {
      total = SatAddSize(total, r.values.capacity() * sizeof(Value));
      for (const Value& v : r.values) {
        total = SatAddSize(total, EstimateValueExtraBytes(v));
      }
    }
  } else if (const auto* lp = std::get_if<ConditionalLpNorms>(&payload)) {
    total =
        SatAddSize(total, lp->buckets.capacity() * sizeof(ConditionalLpBucket));
    for (const auto& b : lp->buckets) {
      total = SatAddSize(total, EstimateValueExtraBytes(b.val_lo) +
                                    EstimateValueExtraBytes(b.val_hi));
    }
  } else if (const auto* es = std::get_if<ExpressionStats>(&payload)) {
    total =
        SatAddSize(total, es->items.capacity() * sizeof(ExpressionStatItem));
    for (const auto& it : es->items) {
      total = SatAddSize(total, it.expr_sql.capacity() +
                                    it.canonical_key.capacity() +
                                    it.stats.EstimatedMemoryBytes());
    }
  }
  return total;
}

size_t ColumnStats::EstimatedMemoryBytes() const noexcept {
  size_t total = sizeof(*this);
  if (min_max_.has_value()) {
    total = SatAddSize(total, EstimateValueExtraBytes(min_max_->min_value) +
                                  EstimateValueExtraBytes(min_max_->max_value));
  }
  const auto& hist = Histogram();
  total = SatAddSize(total, hist.capacity() * sizeof(HistogramBucket));
  for (const HistogramBucket& b : hist) {
    total = SatAddSize(total, EstimateValueExtraBytes(b.lower) +
                                  EstimateValueExtraBytes(b.upper));
  }
  for (const auto* list :
       {&LowestValues(), &HighestValues(), &MostCommonValues()}) {
    total = SatAddSize(total, list->capacity() * sizeof(ValueFrequency));
    for (const ValueFrequency& f : *list) {
      total = SatAddSize(total, EstimateValueExtraBytes(f.value));
    }
  }
  if (vector_stats_.has_value()) {
    total = SatAddSize(total, vector_stats_->SerializedBytes());
  }
  if (hll_ != nullptr) {
    total = SatAddSize(total, hll_->MemoryBytes());
  }
  if (bigram_df_ != nullptr) {
    total = SatAddSize(total, bigram_df_->EstimatedMemoryBytes());
  }
  if (composite_stats_ != nullptr) {
    total = SatAddSize(total, composite_stats_->EstimatedMemoryBytes());
  }
  return total;
}

bool ColumnStats::operator==(const ColumnStats& o) const {
  const auto ptr_eq = [](const auto& a, const auto& b) {
    return (a == b) || (a != nullptr && b != nullptr && *a == *b);
  };
  return type_ == o.type_ && non_null_count_ == o.non_null_count_ &&
         null_count_ == o.null_count_ && nan_count_ == o.nan_count_ &&
         distinct_count_ == o.distinct_count_ &&
         base_domain_ndv_ == o.base_domain_ndv_ &&
         compressed_bytes_ == o.compressed_bytes_ && min_max_ == o.min_max_ &&
         dist_scale_ == o.dist_scale_ && Histogram() == o.Histogram() &&
         LowestValues() == o.LowestValues() &&
         HighestValues() == o.HighestValues() &&
         MostCommonValues() == o.MostCommonValues() &&
         correlation_ == o.correlation_ &&
         degree_l1_norm_ == o.degree_l1_norm_ &&
         degree_l2_norm_ == o.degree_l2_norm_ &&
         degree_l4_norm_ == o.degree_l4_norm_ &&
         degree_linf_norm_ == o.degree_linf_norm_ &&
         degree_l2_est_ == o.degree_l2_est_ &&
         avg_width_bytes_ == o.avg_width_bytes_ && collation_ == o.collation_ &&
         synopsis_flags_ == o.synopsis_flags_ &&
         is_measured_ == o.is_measured_ &&
         is_non_decreasing_ == o.is_non_decreasing_ &&
         has_truncated_values_ == o.has_truncated_values_ &&
         norms_exact_upper_ == o.norms_exact_upper_ &&
         linf_exact_upper_ == o.linf_exact_upper_ &&
         is_unsigned_ == o.is_unsigned_ && is_json_ == o.is_json_ &&
         is_bool_ == o.is_bool_ && vector_stats_ == o.vector_stats_ &&
         ptr_eq(hll_, o.hll_) && ptr_eq(bigram_df_, o.bigram_df_) &&
         ptr_eq(composite_stats_, o.composite_stats_);
}

std::optional<double> ColumnStats::EstimateBigramSelectivity(
    std::string_view query, bool is_sampled) const {
  if (bigram_df_ == nullptr || type_ != ValueType::kVarChar) {
    return std::nullopt;
  }
  const BigramDfStats& bd = *bigram_df_;
  if (bd.doc_count == 0) {
    return 0.0;
  }
  std::vector<std::string> grams;
  for (const std::string& term : fulltext::SplitTerms(query)) {
    for (std::string& g : fulltext::TermBigrams(fulltext::FoldAscii(term))) {
      grams.push_back(std::move(g));
    }
  }
  if (grams.empty()) {
    return std::nullopt;
  }
  std::ranges::sort(grams);
  grams.erase(std::unique(grams.begin(), grams.end()), grams.end());

  const double docs = Dbl(bd.doc_count);
  const size_t width =
      bd.cms_rows > 0 ? (size_t{1} << bd.cms_width_log2) : size_t{0};
  const uint64_t mask = width > 0 ? static_cast<uint64_t>(width - 1) : 0;
  std::vector<double> probs;
  probs.reserve(grams.size());
  for (const std::string& g : grams) {
    const auto it =
        std::ranges::lower_bound(bd.top, g, {}, &BigramDfEntry::gram);
    double p = 0.0;
    if (it != bd.top.end() && it->gram == g) {
      p = std::clamp(Dbl(it->df) / docs, 0.0, 1.0);
    } else if (bd.cms_rows > 0 &&
               bd.cms_counters.size() == bd.cms_rows * width) {
      uint16_t min_q = std::numeric_limits<uint16_t>::max();
      for (uint8_t r = 0; r < bd.cms_rows; ++r) {
        const auto idx =
            static_cast<size_t>(StatsHash64V9(g, kBigramCmsSeed[r]) & mask);
        min_q = std::min(min_q, bd.cms_counters[(r * width) + idx]);
      }
      p = Dbl(min_q) / 65535.0;
    } else {
      // cms_rows == 0 means `top` covered all distinct bigrams observed.
      p = is_sampled ? (0.5 / docs) : 0.0;
    }
    if (p == 0.0 && is_sampled) {
      p = 0.5 / docs;
    }
    probs.push_back(p);
  }
  std::ranges::sort(probs);
  double sel = probs.front();
  if (sel <= 0.0) {
    return 0.0;
  }
  // Adjacent bigrams are strongly correlated; attenuate remaining grams with
  // decaying conditional exponents (capped to avoid underflow on long terms).
  double weight = 0.5;
  const size_t limit = std::min<size_t>(probs.size(), 7);
  for (size_t i = 1; i < limit; ++i) {
    sel *= std::pow(std::clamp(probs[i], 0.0, 1.0), weight);
    weight *= 0.5;
  }
  return std::clamp(sel, 0.0, probs.front());
}

double ColumnStats::EstimateJoinMatches(const ColumnStats& other,
                                        bool null_safe) const {
  const double cross = Dbl(non_null_count_) * Dbl(other.non_null_count_);
  const double null_pairs =
      null_safe ? Dbl(null_count_) * Dbl(other.null_count_) : 0.0;
  if (cross == 0.0) {
    return null_pairs;
  }
  if (type_ != other.type_) {
    return (cross / Dbl(std::max(
                        {size_t{1}, distinct_count_, other.distinct_count_}))) +
           null_pairs;
  }
  const auto& l_hist = Histogram();
  const auto& r_hist = other.Histogram();
  const auto& l_mcv = MostCommonValues();
  const auto& r_mcv = other.MostCommonValues();
  const bool same_collation = SameStatsCollation(*this, other);
  const Collation coll =
      same_collation ? CollationOf(collation_) : Collation::kNone;

  // Separate NaN mass: in SQL, NaN = NaN is FALSE while NaN IS NOT DISTINCT
  // FROM NaN is TRUE.
  const double l_nan = EstimateNaNCount(*this);
  const double r_nan = EstimateNaNCount(other);
  double pairs = null_safe ? (l_nan * r_nan) : 0.0;
  double l_mass = std::max(0.0, Dbl(non_null_count_) - l_nan);
  double r_mass = std::max(0.0, Dbl(other.non_null_count_) - r_nan);
  double l_ndv =
      std::max(0.0, Dbl(distinct_count_) - (l_nan > 0.0 ? 1.0 : 0.0));
  double r_ndv =
      std::max(0.0, Dbl(other.distinct_count_) - (r_nan > 0.0 ? 1.0 : 0.0));
  if (l_mass == 0.0 || r_mass == 0.0) {
    return std::clamp(pairs, 0.0, cross) + null_pairs;
  }

  auto first_non_nan = [](const std::vector<HistogramBucket>& h) -> size_t {
    size_t i = 0;
    while (i < h.size() && IsDoubleNaN(h[i].upper)) {
      ++i;
    }
    return i;
  };
  const size_t l_start = first_non_nan(l_hist);
  const size_t r_start = first_non_nan(r_hist);
  const bool l_has_hist = l_start < l_hist.size();
  const bool r_has_hist = r_start < r_hist.size();
  const auto trunc_may_overlap = [&](const Value& hi, bool hi_trunc,
                                     const Value& lo, bool lo_trunc) {
    if (type_ != ValueType::kVarChar && type_ != ValueType::kBytes) {
      // Oversized ARRAY/STRUCT values are omitted from histogram buckets (not
      // prefix-truncated), so an omitted value on either side can overlap.
      return hi_trunc || lo_trunc;
    }
    return hi_trunc && SharesTruncatedPrefix(lo, hi, coll);
  };
  const bool l_strictly_below =
      same_collation && l_has_hist && r_has_hist &&
      CmpStatsVal(l_hist.back().upper, r_hist[r_start].lower, coll) < 0;
  const bool r_strictly_below =
      same_collation && l_has_hist && r_has_hist &&
      CmpStatsVal(r_hist.back().upper, l_hist[l_start].lower, coll) < 0;
  const bool trunc_boundary_ambiguous =
      (l_strictly_below &&
       trunc_may_overlap(l_hist.back().upper, has_truncated_values_,
                         r_hist[r_start].lower, other.has_truncated_values_)) ||
      (r_strictly_below &&
       trunc_may_overlap(r_hist.back().upper, other.has_truncated_values_,
                         l_hist[l_start].lower, has_truncated_values_));
  const bool histograms_disjoint =
      !trunc_boundary_ambiguous && (l_strictly_below || r_strictly_below);
  if (histograms_disjoint && l_mcv.empty() && r_mcv.empty()) {
    return std::clamp(pairs, 0.0, cross) + null_pairs;
  }
  double matched_mcv_ndv = 0.0;
  const auto record_mcv_pair = [&](double l_raw, double r_raw) {
    const double l = std::min(l_mass, l_raw);
    const double r = std::min(r_mass, r_raw);
    pairs += l * r;
    l_mass -= l;
    r_mass -= r;
    l_ndv -= l > 0.0 ? 1.0 : 0.0;
    r_ndv -= r > 0.0 ? 1.0 : 0.0;
    if (l > 0.0 && r > 0.0) {
      matched_mcv_ndv += 1.0;
    }
  };
  std::vector<std::pair<size_t, double>> l_bucket_deducts;
  std::vector<std::pair<size_t, double>> r_bucket_deducts;
  bool per_bucket_deduct_valid = false;
  auto record_hist_deduct = [&](const std::vector<HistogramBucket>& h,
                                const Value& v, double cnt,
                                std::vector<std::pair<size_t, double>>* dst) {
    if (!(cnt > 0.0) || h.empty()) {
      return;
    }
    CompactResult cr = CompactValueWithInfo(v, kStoredStringPrefixLength);
    if (cr.omitted) {
      return;
    }
    const auto it =
        std::lower_bound(h.begin(), h.end(), cr.value,
                         [&](const HistogramBucket& b, const Value& target) {
                           return CmpStatsVal(b.upper, target, coll) < 0;
                         });
    if (it != h.end() && !IsDoubleNaN(it->upper) &&
        CmpStatsVal(cr.value, it->lower, coll) >= 0) {
      dst->emplace_back(static_cast<size_t>(it - h.begin()), cnt);
    }
  };
  if (!l_mcv.empty() || !r_mcv.empty()) {
    const auto fast_mcv_ok = [](const ValueFrequency& f, ValueType t) {
      if (f.count == 0 || f.value.type != t || f.value.IsVector()) {
        return false;
      }
      if (f.value.type == ValueType::kVarChar ||
          f.value.type == ValueType::kBytes) {
        return f.value.value.varchar_value.size() <= kStoredMcvMaxBytes;
      }
      if (f.value.type == ValueType::kArray ||
          f.value.type == ValueType::kStruct) {
        return f.value.Size() <= kMaxCompactCompositeBytes;
      }
      return true;
    };
    const auto ci_text = [coll](const Value& v) {
      return coll == Collation::kCaseInsensitive &&
             v.type == ValueType::kVarChar && !v.IsInterval() && !v.IsJson();
    };
    const auto cmp_mcv = [&](const Value& a, const Value& b) {
      if (const bool ca = ci_text(a), cb = ci_text(b); ca != cb) {
        return ca ? 1 : -1;
      }
      return CmpStatsVal(a, b, coll);
    };
    bool all_fast =
        same_collation && distinct_count_ > 0 && other.distinct_count_ > 0;
    std::vector<size_t> l_idx;
    std::vector<size_t> r_idx;
    if (all_fast) {
      l_idx.reserve(l_mcv.size());
      r_idx.reserve(r_mcv.size());
      for (size_t i = 0; i < l_mcv.size(); ++i) {
        if (l_mcv[i].truncated || IsDoubleNaN(l_mcv[i].value)) {
          continue;
        }
        if (!fast_mcv_ok(l_mcv[i], type_)) {
          all_fast = false;
          break;
        }
        l_idx.push_back(i);
      }
    }
    if (all_fast) {
      for (size_t i = 0; i < r_mcv.size(); ++i) {
        if (r_mcv[i].truncated || IsDoubleNaN(r_mcv[i].value)) {
          continue;
        }
        if (!fast_mcv_ok(r_mcv[i], other.type_)) {
          all_fast = false;
          break;
        }
        r_idx.push_back(i);
      }
    }
    if (all_fast) {
      auto sort_dedup = [&](const std::vector<ValueFrequency>& mcv,
                            std::vector<size_t>& idx) {
        if (idx.size() <= 1) {
          return;
        }
        std::ranges::stable_sort(idx, [&](size_t a, size_t b) {
          const int c = cmp_mcv(mcv[a].value, mcv[b].value);
          return c != 0 ? c < 0 : a < b;
        });
        size_t out_n = 1;
        for (size_t i = 1; i < idx.size(); ++i) {
          if (cmp_mcv(mcv[idx[out_n - 1]].value, mcv[idx[i]].value) != 0) {
            idx[out_n++] = idx[i];
          }
        }
        idx.resize(out_n);
      };
      per_bucket_deduct_valid = true;
      sort_dedup(l_mcv, l_idx);
      sort_dedup(r_mcv, r_idx);
      const double l_nn = Dbl(non_null_count_);
      const double r_nn = Dbl(other.non_null_count_);
      McvMassSummary l_sum;
      McvMassSummary r_sum;
      size_t li = 0;
      size_t ri = 0;
      while (li < l_idx.size() && ri < r_idx.size()) {
        const ValueFrequency& lf = l_mcv[l_idx[li]];
        const ValueFrequency& rf = r_mcv[r_idx[ri]];
        const int c = cmp_mcv(lf.value, rf.value);
        if (c == 0) {
          record_mcv_pair(std::min(l_nn, Dbl(lf.count) * dist_scale_),
                          std::min(r_nn, Dbl(rf.count) * other.dist_scale_));
          ++li;
          ++ri;
        } else if (c < 0) {
          const double r_cnt =
              EstimateEqualImpl(other, lf.value, /*check_mcv=*/false, &r_sum);
          record_hist_deduct(r_hist, lf.value, r_cnt, &r_bucket_deducts);
          record_mcv_pair(std::min(l_nn, Dbl(lf.count) * dist_scale_), r_cnt);
          ++li;
        } else {
          const double l_cnt =
              EstimateEqualImpl(*this, rf.value, /*check_mcv=*/false, &l_sum);
          record_hist_deduct(l_hist, rf.value, l_cnt, &l_bucket_deducts);
          record_mcv_pair(l_cnt,
                          std::min(r_nn, Dbl(rf.count) * other.dist_scale_));
          ++ri;
        }
      }
      while (li < l_idx.size()) {
        const ValueFrequency& lf = l_mcv[l_idx[li++]];
        const double r_cnt =
            EstimateEqualImpl(other, lf.value, /*check_mcv=*/false, &r_sum);
        record_hist_deduct(r_hist, lf.value, r_cnt, &r_bucket_deducts);
        record_mcv_pair(std::min(l_nn, Dbl(lf.count) * dist_scale_), r_cnt);
      }
      while (ri < r_idx.size()) {
        const ValueFrequency& rf = r_mcv[r_idx[ri++]];
        const double l_cnt =
            EstimateEqualImpl(*this, rf.value, /*check_mcv=*/false, &l_sum);
        record_hist_deduct(l_hist, rf.value, l_cnt, &l_bucket_deducts);
        record_mcv_pair(l_cnt,
                        std::min(r_nn, Dbl(rf.count) * other.dist_scale_));
      }
    } else {
      std::vector<Value> tracked_raw;
      tracked_raw.reserve(l_mcv.size() + r_mcv.size());
      for (const auto* mcv : {&l_mcv, &r_mcv}) {
        for (const auto& entry : *mcv) {
          if (!entry.truncated && !IsDoubleNaN(entry.value)) {
            tracked_raw.push_back(entry.value);
          }
        }
      }
      if ((type_ == ValueType::kStruct || type_ == ValueType::kArray) &&
          !same_collation && !HasNestedBinaryConflict(*this, other)) {
        const NestedCollationMask union_mask = UnionNestedCollationMasksRec(
            BuildObservedNestedCollationMask(*this),
            BuildObservedNestedCollationMask(other), 0);
        for (Value& entry : tracked_raw) {
          (void)ApplyNestedMaskRec(union_mask, &entry, 0);
        }
        const std::vector<size_t> keep =
            FirstDistinctValueIndices(tracked_raw, Collation::kNone);
        for (const size_t i : keep) {
          const Value& value = tracked_raw[i];
          record_mcv_pair(EstimateEqual(value), other.EstimateEqual(value));
        }
      } else {
        const std::vector<size_t> keep = FirstDistinctValueIndices(
            tracked_raw, same_collation ? coll : Collation::kNone);
        for (size_t i : keep) {
          const Value& value = tracked_raw[i];
          record_mcv_pair(EstimateEqual(value), other.EstimateEqual(value));
        }
      }
    }
  }
  if (histograms_disjoint || l_mass <= 0.0 || r_mass <= 0.0) {
    return std::clamp(pairs, 0.0, cross) + null_pairs;
  }

  double residual_pairs = l_mass * r_mass / std::max({1.0, l_ndv, r_ndv});
  if (same_collation && l_has_hist && r_has_hist && !trunc_boundary_ambiguous) {
    // Two-pointer bucket-aligned join over non-MCV, non-NaN residual mass.
    double l_hist_total = 0.0, r_hist_total = 0.0;
    for (size_t i = l_start; i < l_hist.size(); ++i) {
      l_hist_total += Dbl(l_hist[i].count) * dist_scale_;
    }
    for (size_t i = r_start; i < r_hist.size(); ++i) {
      r_hist_total += Dbl(r_hist[i].count) * other.dist_scale_;
    }
    if (l_hist_total > 0.0 && r_hist_total > 0.0) {
      const bool use_per_bucket =
          per_bucket_deduct_valid &&
          (!l_bucket_deducts.empty() || !r_bucket_deducts.empty());
      std::vector<double> l_rem;
      std::vector<double> r_rem;
      std::vector<double> l_ndv_rem;
      std::vector<double> r_ndv_rem;
      if (use_per_bucket) {
        l_rem.resize(l_hist.size());
        l_ndv_rem.resize(l_hist.size());
        for (size_t i = l_start; i < l_hist.size(); ++i) {
          l_rem[i] = Dbl(l_hist[i].count) * dist_scale_;
          l_ndv_rem[i] = Dbl(l_hist[i].distinct);
        }
        for (const auto& [bi, d] : l_bucket_deducts) {
          l_rem[bi] = std::max(0.0, l_rem[bi] - d);
          l_ndv_rem[bi] = std::max(0.0, l_ndv_rem[bi] - 1.0);
        }
        r_rem.resize(r_hist.size());
        r_ndv_rem.resize(r_hist.size());
        for (size_t i = r_start; i < r_hist.size(); ++i) {
          r_rem[i] = Dbl(r_hist[i].count) * other.dist_scale_;
          r_ndv_rem[i] = Dbl(r_hist[i].distinct);
        }
        for (const auto& [bi, d] : r_bucket_deducts) {
          r_rem[bi] = std::max(0.0, r_rem[bi] - d);
          r_ndv_rem[bi] = std::max(0.0, r_ndv_rem[bi] - 1.0);
        }
      }
      const double l_scale = l_mass / l_hist_total;
      const double r_scale = r_mass / r_hist_total;
      double bucket_pairs = 0.0;
      struct BucketPosCache {
        bool open_ready{false};
        bool open{false};
        bool pos_ready{false};
        size_t lcp{0};
        long double lo{0.0L};
        long double hi{0.0L};
        long double span{0.0L};
        void Reset() {
          open_ready = false;
          pos_ready = false;
        }
        bool Open(const std::vector<HistogramBucket>& h, size_t idx,
                  Collation c) {
          if (!open_ready) {
            open = IsBucketLeftOpen(h, idx, c);
            open_ready = true;
          }
          return open;
        }
        void EnsurePos(const HistogramBucket& b, uint8_t coll_id) {
          if (!pos_ready) {
            lcp = CommonPrefixLen(b.lower, b.upper, coll_id);
            lo = Position(b.lower, coll_id, lcp);
            hi = Position(b.upper, coll_id, lcp);
            span = hi - lo;
            pos_ready = true;
          }
        }
      };
      size_t li = l_start, ri = r_start;
      BucketPosCache lcache, rcache;
      bool saw_trunc_skip = false;
      while (li < l_hist.size() && ri < r_hist.size()) {
        const auto& lb = l_hist[li];
        const auto& rb = r_hist[ri];
        const int lr = CmpStatsVal(lb.upper, rb.lower, coll);
        if (lr < 0 || (lr == 0 && !has_truncated_values_ &&
                       rcache.Open(r_hist, ri, coll))) {
          if (lr < 0 &&
              trunc_may_overlap(lb.upper, has_truncated_values_, rb.lower,
                                other.has_truncated_values_)) {
            saw_trunc_skip = true;
          }
          ++li;
          lcache.Reset();
          continue;
        }
        const int rl = CmpStatsVal(rb.upper, lb.lower, coll);
        if (rl < 0 || (rl == 0 && !other.has_truncated_values_ &&
                       lcache.Open(l_hist, li, coll))) {
          if (rl < 0 && trunc_may_overlap(rb.upper, other.has_truncated_values_,
                                          lb.lower, has_truncated_values_)) {
            saw_trunc_skip = true;
          }
          ++ri;
          rcache.Reset();
          continue;
        }
        const bool l_lo_wins = CmpStatsVal(lb.lower, rb.lower, coll) >= 0;
        const int ucmp = CmpStatsVal(lb.upper, rb.upper, coll);
        const bool l_hi_wins = ucmp <= 0;
        const Value& ov_lo = l_lo_wins ? lb.lower : rb.lower;
        const Value& ov_hi = l_hi_wins ? lb.upper : rb.upper;
        const double l_base = use_per_bucket
                                  ? l_rem[li]
                                  : (Dbl(lb.count) * dist_scale_ * l_scale);
        const double r_base =
            use_per_bucket ? r_rem[ri]
                           : (Dbl(rb.count) * other.dist_scale_ * r_scale);
        const double l_base_d =
            use_per_bucket ? l_ndv_rem[li] : Dbl(lb.distinct);
        const double r_base_d =
            use_per_bucket ? r_ndv_rem[ri] : Dbl(rb.distinct);
        if (CmpStatsVal(ov_lo, ov_hi, coll) == 0) {
          auto point_mass = [&](const HistogramBucket& b, double base,
                                double base_d, double ds) -> double {
            if (base <= 0.0) {
              return 0.0;
            }
            if (CmpStatsVal(ov_lo, b.upper, coll) == 0 && b.repeat_count > 0) {
              return std::min(base, Dbl(b.repeat_count) * ds);
            }
            if (CmpStatsVal(ov_lo, b.lower, coll) == 0 && b.lower_inclusive &&
                b.lower_repeat > 0) {
              return std::min(base, Dbl(b.lower_repeat) * ds);
            }
            return base / std::max(1.0, base_d);
          };
          bucket_pairs += point_mass(lb, l_base, l_base_d, dist_scale_) *
                          point_mass(rb, r_base, r_base_d, other.dist_scale_);
        } else {
          auto frac = [&](const HistogramBucket& b, BucketPosCache& cache,
                          bool reuse_lo, bool reuse_hi) -> double {
            if (reuse_lo && reuse_hi) {
              return 1.0;
            }
            if (type_ == ValueType::kVarChar || type_ == ValueType::kBytes) {
              return InterpolateSubrangeFraction(
                  b.lower, b.upper, ov_lo, ov_hi, collation_,
                  1.0 / std::max(1.0, Dbl(b.distinct)));
            }
            cache.EnsurePos(b, collation_);
            if (!std::isfinite(cache.span) || cache.span <= 0.0L) {
              return 1.0;
            }
            const long double p_lo =
                reuse_lo ? cache.lo : Position(ov_lo, collation_, cache.lcp);
            const long double p_hi =
                reuse_hi ? cache.hi : Position(ov_hi, collation_, cache.lcp);
            const long double sub = p_hi - p_lo;
            if (!std::isfinite(sub) || sub <= 0.0L) {
              return 1.0 / std::max(1.0, Dbl(b.distinct));
            }
            return std::clamp(Dbl(sub / cache.span), 0.0, 1.0);
          };
          const double fl = frac(lb, lcache, l_lo_wins, l_hi_wins);
          const double fr = frac(rb, rcache, !l_lo_wins, !l_hi_wins);
          const double l_cnt = l_base * fl;
          const double r_cnt = r_base * fr;
          const double l_d = std::max(1.0, l_base_d * fl);
          const double r_d = std::max(1.0, r_base_d * fr);
          if (l_cnt > 0.0 && r_cnt > 0.0) {
            bucket_pairs += (l_cnt * r_cnt) / std::max({1.0, l_d, r_d});
          }
        }
        if (ucmp < 0) {
          ++li;
          lcache.Reset();
        } else if (ucmp > 0) {
          ++ri;
          rcache.Reset();
        } else {
          ++li;
          ++ri;
          lcache.Reset();
          rcache.Reset();
        }
      }
      if (bucket_pairs > 0.0 || !saw_trunc_skip) {
        residual_pairs = bucket_pairs;
      }
    }
  }

  // Refine blind containment using persisted HLL union/overlap when both sides
  // share type, signedness, and collation, and the non-containment signal
  // exceeds 3 * SE of the union estimate (exact when both stay sparse).
  if (same_collation && hll_ != nullptr && other.hll_ != nullptr &&
      !hll_->Empty() && !other.hll_->Empty() &&
      IsUnsignedIntColumn(*this) == IsUnsignedIntColumn(other) &&
      is_json_ == other.is_json_) {
    const size_t a_sz = hll_->Estimate();
    const size_t b_sz = other.hll_->Estimate();
    const size_t u_sz = HllSketch::EstimateUnion(*hll_, *other.hll_);
    const bool sparse_exact = !hll_->IsDense() && !other.hll_->IsDense() &&
                              (a_sz + b_sz <= HllSketch::kSparseLimit);
    const double a = Dbl(a_sz);
    const double b = Dbl(b_sz);
    const double u = Dbl(u_sz);
    const double se =
        sparse_exact ? 0.0 : HllSketch::kRelativeStandardError * u;
    const double min_ab = std::min(a, b);
    const double raw_inter = a + b - u;
    if (min_ab > 3.0 * se && (min_ab - raw_inter) > 3.0 * se) {
      const double inter =
          sparse_exact
              ? std::clamp(raw_inter, 0.0, min_ab)
              : (raw_inter > 3.0 * se
                     ? std::clamp(raw_inter, 0.0, min_ab)
                     : std::clamp(std::max(raw_inter, 0.5 * se), 0.0, min_ab));
      const double nan_shared = (l_nan > 0.0 && r_nan > 0.0) ? 1.0 : 0.0;
      const double res_inter =
          std::max(0.0, inter - matched_mcv_ndv - nan_shared);
      const double hll_res_pairs =
          l_mass * r_mass *
          (res_inter / (std::max(1.0, l_ndv) * std::max(1.0, r_ndv)));
      residual_pairs = std::min(residual_pairs, hll_res_pairs);
    }
  }

  pairs += residual_pairs;
  return std::clamp(pairs, 0.0, cross) + null_pairs;
}

stats::JoinKeyNorms TableStatistics::ExtractSoundJoinKeyNorms(
    size_t col_idx, const Table& table,
    std::optional<uint64_t> max_delta_rows) const noexcept {
  stats::JoinKeyNorms empty{};
  if (col_idx >= stats_->size()) {
    return empty;
  }
  const ColumnStats& cs = (*stats_)[col_idx];
  if (!cs.NormsExactUpper() && !cs.LinfExactUpper()) {
    return empty;
  }
  const stats::JoinKeyNorms base{
      .l1 = cs.DegreeL1Norm(),
      .l2 = cs.DegreeL2Norm(),
      .linf = cs.DegreeLinfNorm(),
      .exact_upper = cs.NormsExactUpper(),
      .l4 = cs.DegreeL4Norm(),
      .linf_exact_upper = cs.LinfExactUpper(),
  };
  const uint64_t live_gen = table.LayoutGeneration();
  const bool fresh = layout_generation_ != 0 && live_gen != 0 &&
                     layout_generation_ == live_gen &&
                     !table.RowsRewrittenInPlace();
  if (fresh) {
    return stats::RelaxJoinKeyNormsForDelta(
        base, max_delta_rows.has_value() ? Dbl(*max_delta_rows) : 0.0);
  }
  if (!max_delta_rows.has_value()) {
    return empty;
  }
  return stats::RelaxJoinKeyNormsForDelta(base, Dbl(*max_delta_rows));
}

double ColumnStats::DegreeL2Norm() const {
  return degree_l2_norm_ > 0.0 ? degree_l2_norm_ : 0.0;
}

double ColumnStats::DegreeLinfNorm() const {
  if (degree_linf_norm_ > 0.0) {
    return degree_linf_norm_;
  }
  const auto& mcv = MostCommonValues();
  if (!mcv.empty()) {
    return Dbl(std::ranges::max_element(mcv, {}, &ValueFrequency::count)
                   ->count) *
           dist_scale_;
  }
  return (non_null_count_ > 0 && distinct_count_ >= non_null_count_) ? 1.0
                                                                     : 0.0;
}

namespace {
size_t ScaleDistinctYao(size_t distinct, size_t old_nn, size_t new_nn,
                        double mult);

std::optional<double> EstimateTupleNdvFromSample(
    const RowSampleData& sample, size_t sample_row_count,
    size_t sample_col_count, bool sample_is_sampled,
    std::span<const size_t> cols, std::span<const uint8_t> collations,
    double lo_bound, double hi_bound, bool* is_high_conf_out = nullptr) {
  if (is_high_conf_out != nullptr) {
    *is_high_conf_out = false;
  }
  if (sample.rows.empty() || sample_row_count == 0 || cols.empty() ||
      cols.size() != collations.size()) {
    return std::nullopt;
  }
  for (const size_t c : cols) {
    if (c >= sample_col_count || sample.IsColumnElided(c)) {
      return std::nullopt;
    }
  }
  const bool any_cell_trunc = sample.HasAnyCellTruncated();
  FlatHashMap<uint64_t, uint32_t> tuple_freq;
  tuple_freq.reserve(std::min<size_t>(sample.rows.size(), 4096));
  size_t eval_n = 0;
  size_t skipped_trunc = 0;
  for (size_t ri = 0; ri < sample.rows.size(); ++ri) {
    const Row& r = sample.rows[ri];
    if (r.Count() < sample_col_count) {
      return std::nullopt;
    }
    bool row_trunc = false;
    if (any_cell_trunc) {
      for (const size_t c : cols) {
        if (sample.IsCellTruncated(ri, c, sample_col_count)) {
          row_trunc = true;
          break;
        }
      }
    }
    if (row_trunc) {
      ++skipped_trunc;
      continue;
    }
    uint64_t h = kMultiColTupleHashSeed;
    for (size_t k = 0; k < cols.size(); ++k) {
      h = HashCombine64(h, StatsHashValueV9(r[cols[k]], collations[k],
                                            kMultiColTupleHashSeed));
    }
    ++tuple_freq[SplitMix64Finalizer(h)];
    ++eval_n;
  }
  if (eval_n == 0) {
    return std::nullopt;
  }
  const size_t d = tuple_freq.size();
  const double rows = Dbl(sample_row_count);
  const double eff_hi = std::max(1.0, hi_bound);
  const double eff_lo = std::clamp(lo_bound, 1.0, eff_hi);
  if (eval_n == sample_row_count && !sample_is_sampled && skipped_trunc == 0) {
    if (is_high_conf_out != nullptr) {
      *is_high_conf_out = true;
    }
    return std::clamp(Dbl(d), eff_lo, eff_hi);
  }
  if (eval_n >= 32 && eval_n * 2 >= sample.rows.size()) {
    size_t f1 = 0;
    size_t f2 = 0;
    for (const auto& [k, cnt] : tuple_freq) {
      (void)k;
      if (cnt == 1) {
        ++f1;
      } else if (cnt == 2) {
        ++f2;
      }
    }
    if (is_high_conf_out != nullptr && !sample_is_sampled && f1 == 0 &&
        skipped_trunc == 0 && eval_n * 2 >= sample_row_count) {
      // At least half the population was observed with zero singletons (e.g. a
      // filtered 2,048-row reservoir covering a correlated column): trust `d`
      // over a stale pre-filter single-column NDV lower bound.
      *is_high_conf_out = true;
    }
    const double dn = Dbl(eval_n);
    const double q = std::min(1.0, dn / rows);
    const double chao_unseen =
        (1.0 - q) * (Dbl(f1) * Dbl(f1)) / (2.0 * (Dbl(f2) + 1.0));
    const double gt_unseen = (Dbl(f1) / dn) * std::max(0.0, rows - dn);
    double unseen = std::min(chao_unseen, gt_unseen);
    if (f1 * 10 >= eval_n * 9) {
      // Chao1 is a lower bound, and its `f2 + 1` bias correction caps it at
      // `dn^2 / 2` unseen values (~2.1M for a 2,048-row reservoir) no matter
      // how large the population is. In a saturated sample (>= 90%
      // singletons) the doubletons are the only collision evidence, so use
      // the moment estimate for an equal-frequency population sampled without
      // replacement, `E[f2] ~= C(dn, 2) * (rows / D - 1) / (rows - 1)`. It
      // tracks Chao1 once collisions are observed and tends to `rows` (the
      // Good-Turing bound below) when none are.
      const double pairs = dn * (dn - 1.0) / 2.0;
      const double moment_ndv =
          rows / (1.0 + (Dbl(f2) * std::max(0.0, rows - 1.0) / pairs));
      unseen = std::min(gt_unseen, std::max(chao_unseen, moment_ndv - Dbl(d)));
    }
    return std::clamp(Dbl(d) + unseen, std::clamp(Dbl(d), eff_lo, eff_hi),
                      eff_hi);
  }
  return std::nullopt;
}

double CombineBackoff(std::vector<double> terms, double cap) {
  std::ranges::sort(terms, std::greater<>());
  double estimate = 1.0;
  double weight = 1.0;
  for (const double ndv : terms) {
    estimate *= std::pow(std::max(1.0, ndv), weight);
    if (!std::isfinite(estimate) || estimate >= cap) {
      return cap;
    }
    weight *= 0.5;
  }
  return std::clamp(estimate, 1.0, cap);
}

// Cardenas / Yao expected distinct tuples when drawing `rows` samples from a
// uniform domain of size `domain = prod(origin_ndvs)`.
double CombineIndependentOrigins(std::span<const double> origin_ndvs,
                                 double rows) {
  if (origin_ndvs.empty() || rows <= 0.0) {
    return 0.0;
  }
  if (origin_ndvs.size() == 1) {
    return std::clamp(origin_ndvs[0], 1.0, rows);
  }
  double max_g = 1.0;
  double domain = 1.0;
  for (const double raw : origin_ndvs) {
    const double d = std::max(1.0, raw);
    max_g = std::max(max_g, d);
    domain = std::min(domain * d, 1e18);
  }
  if (domain <= 1.0) {
    return 1.0;
  }
  if (domain >= rows * 1e9) {
    return rows;
  }
  const double est = -domain * std::expm1(rows * std::log1p(-1.0 / domain));
  if (!std::isfinite(est)) {
    return rows;
  }
  return std::clamp(est, std::min(max_g, rows), rows);
}

void ClearOriginSamplesInSet(std::vector<ColumnStats>* cols,
                             std::span<const uint16_t> origins) noexcept {
  if (cols == nullptr || origins.empty()) {
    return;
  }
  for (ColumnStats& c : *cols) {
    const uint16_t og = c.OriginGroup();
    if (og != 0 && std::ranges::find(origins, og) != origins.end()) {
      c.ClearOriginSample();
    }
  }
}
}  // namespace

double TableStatistics::EstimateDistinctRows(
    const std::vector<size_t>& columns) const {
  if (row_count_ == 0) {
    return 0.0;
  }
  if (columns.empty()) {
    return 1.0;
  }
  const double rows = Dbl(row_count_);
  std::vector<size_t> seen;
  seen.reserve(columns.size());
  size_t out_of_range = 0;
  for (size_t column : columns) {
    if (column >= stats_->size()) {
      ++out_of_range;
      continue;
    }
    if (std::ranges::find(seen, column) == seen.end()) {
      seen.push_back(column);
    }
  }
  // Sort so mutual FDs (a <-> b) eliminate deterministically regardless of
  // caller key order.
  std::ranges::sort(seen);
  std::vector<bool> dropped(seen.size(), false);
  std::vector<bool> ndv_consumed(seen.size(), false);
  std::vector<double> counts;
  counts.reserve(seen.size() + out_of_range);
  if (extended_stats_ != nullptr && seen.size() >= 2) {
    // Prefer exact/largest user-declared kMultiColStats::ndv subsets first.
    for (;;) {
      std::vector<size_t> best_indices;
      double best_ndv = 0.0;
      for (const ExtendedStatEntry& entry : *extended_stats_) {
        const auto* mc = std::get_if<MultiColStats>(&entry.payload);
        if (mc == nullptr || !mc->has_ndv) {
          continue;
        }
        for (const MultiColNdvSubset& sub : mc->ndv_subsets) {
          if (sub.ndv == 0) {
            continue;
          }
          std::vector<size_t> idxs;
          bool ok = true;
          for (size_t j = 0; j < entry.cols.size(); ++j) {
            if ((sub.col_mask & (uint16_t{1} << j)) == 0) {
              continue;
            }
            const uint16_t c = entry.cols[j];
            size_t found = seen.size();
            for (size_t i = 0; i < seen.size(); ++i) {
              if (!dropped[i] && seen[i] == c) {
                found = i;
                break;
              }
            }
            if (found >= seen.size()) {
              ok = false;
              break;
            }
            idxs.push_back(found);
          }
          if (ok && idxs.size() >= 2 && idxs.size() > best_indices.size()) {
            best_indices = std::move(idxs);
            best_ndv = std::clamp(Dbl(sub.ndv), 1.0, rows);
          }
        }
      }
      if (best_indices.empty()) {
        break;
      }
      for (const size_t i : best_indices) {
        dropped[i] = true;
        ndv_consumed[i] = true;
      }
      counts.push_back(best_ndv);
    }
    if (out_of_range == 0 && counts.size() == 1 &&
        std::ranges::all_of(dropped, [](bool d) { return d; })) {
      return counts[0];
    }
    // Collect strong FDs (degree >= 0.99) from user-declared extended stats and
    // auto-detected FDs, then eliminate redundant keys via Armstrong closure so
    // transitive cross-join chains (e.g. ss_item_sk -> i_item_sk -> i_category)
    // collapse cleanly.
  }
  struct FdRule {
    std::vector<size_t> det;
    size_t dep{0};
  };
  std::vector<FdRule> rules;
  FlatHashMap<size_t, uint8_t> closure;
  auto expand_closure = [&](const auto& seed_fn) {
    closure.clear();
    seed_fn(&closure);
    bool changed = true;
    while (changed) {
      changed = false;
      for (const FdRule& r : rules) {
        if (closure.contains(r.dep)) {
          continue;
        }
        if (std::ranges::all_of(
                r.det, [&](size_t d) { return closure.contains(d); })) {
          closure.emplace(r.dep, uint8_t{1});
          changed = true;
        }
      }
    }
  };
  if (seen.size() >= 2 &&
      (extended_stats_ != nullptr || functional_deps_ != nullptr)) {
    if (extended_stats_ != nullptr) {
      for (const ExtendedStatEntry& entry : *extended_stats_) {
        const auto* mc = std::get_if<MultiColStats>(&entry.payload);
        if (mc == nullptr || !mc->has_deps) {
          continue;
        }
        for (const MultiColDep& dep : mc->deps) {
          if (dep.degree < 0.99 || dep.det_mask == 0 ||
              dep.dep_idx >= entry.cols.size()) {
            continue;
          }
          std::vector<size_t> det;
          for (size_t j = 0; j < entry.cols.size(); ++j) {
            if ((dep.det_mask & (uint16_t{1} << j)) != 0) {
              det.push_back(entry.cols[j]);
            }
          }
          const size_t dep_c = entry.cols[dep.dep_idx];
          if (!det.empty() && std::ranges::find(det, dep_c) == det.end()) {
            rules.push_back(FdRule{std::move(det), dep_c});
          }
        }
      }
    }
    if (functional_deps_ != nullptr) {
      for (const auto& fd : *functional_deps_) {
        if (fd.degree < 0.99 || fd.determinant_cols.empty() ||
            std::ranges::find(fd.determinant_cols, fd.dependent_col) !=
                fd.determinant_cols.end()) {
          continue;
        }
        rules.push_back(FdRule{fd.determinant_cols, fd.dependent_col});
      }
    }
    if (!rules.empty()) {
      // Deterministic, caller-order-independent order: try dropping higher
      // column indexes first so symmetric FDs (e.g. `(1, 2) <-> 3` or
      // `0 <-> 1`) consistently keep the lowest-index determinant set.
      std::vector<size_t> order(seen.size());
      for (size_t i = 0; i < seen.size(); ++i) {
        order[i] = seen.size() - 1 - i;
      }
      closure.reserve(seen.size() + rules.size());
      for (const size_t i : order) {
        if (dropped[i]) {
          continue;
        }
        expand_closure([&](FlatHashMap<size_t, uint8_t>* out) {
          for (size_t j = 0; j < seen.size(); ++j) {
            if (j != i && !dropped[j]) {
              out->emplace(seen[j], uint8_t{1});
            }
          }
        });
        if (closure.contains(seen[i])) {
          dropped[i] = true;
        }
      }
    }
  }
  if (index_stats_ != nullptr && seen.size() >= 2) {
    // Consume measured composite-index HLL prefix NDVs after explicit
    // MultiColStats and FD elimination.
    for (;;) {
      std::vector<size_t> best_indices;
      size_t best_uncovered = 0;
      double best_ndv = 0.0;
      bool best_is_full_unique = false;
      for (const IndexStats& idx : *index_stats_) {
        if (idx.kind != IndexStatKind::kLsm) {
          continue;
        }
        const size_t max_p =
            std::min(idx.prefix_ndv.size(), idx.key_cols.size());
        if (max_p < 2) {
          continue;
        }
        for (size_t p = max_p; p >= 2; --p) {
          const uint64_t pndv = idx.prefix_ndv[p - 1];
          if (pndv == 0) {
            continue;
          }
          std::vector<size_t> idxs;
          idxs.reserve(p);
          size_t uncovered = 0;
          bool has_fd_dropped = false;
          bool ok = true;
          for (size_t k = 0; k < p; ++k) {
            const uint16_t c = idx.key_cols[k];
            size_t found = seen.size();
            for (size_t i = 0; i < seen.size(); ++i) {
              if (!ndv_consumed[i] && seen[i] == c) {
                found = i;
                break;
              }
            }
            if (found >= seen.size() ||
                std::ranges::find(idxs, found) != idxs.end()) {
              ok = false;
              break;
            }
            if (dropped[found]) {
              has_fd_dropped = true;
            } else {
              ++uncovered;
            }
            idxs.push_back(found);
          }
          if (!ok || uncovered < 2) {
            continue;
          }
          if (has_fd_dropped) {
            if (rules.empty()) {
              continue;
            }
            expand_closure([&](FlatHashMap<size_t, uint8_t>* out) {
              for (const size_t i : idxs) {
                if (!dropped[i]) {
                  out->emplace(seen[i], uint8_t{1});
                }
              }
            });
            const bool all_determined =
                std::ranges::all_of(idxs, [&](size_t i) {
                  return !dropped[i] || closure.contains(seen[i]);
                });
            if (!all_determined) {
              continue;
            }
          }
          const bool is_full_unique =
              idx.is_unique && idx.key_cols.size() == idx.prefix_ndv.size() &&
              p == idx.key_cols.size();
          if (uncovered > best_uncovered ||
              (uncovered == best_uncovered &&
               (idxs.size() > best_indices.size() ||
                (idxs.size() == best_indices.size() && is_full_unique &&
                 !best_is_full_unique)))) {
            best_indices = std::move(idxs);
            best_uncovered = uncovered;
            best_ndv = std::clamp(Dbl(pndv), 1.0, rows);
            best_is_full_unique = is_full_unique;
          }
          break;
        }
      }
      if (best_indices.empty()) {
        break;
      }
      for (const size_t i : best_indices) {
        dropped[i] = true;
        ndv_consumed[i] = true;
      }
      counts.push_back(best_ndv);
    }
    if (out_of_range == 0 && counts.size() == 1 &&
        std::ranges::all_of(dropped, [](bool d) { return d; })) {
      return counts[0];
    }
  }
  bool any_measured = !counts.empty();
  for (size_t i = 0; i < seen.size(); ++i) {
    if (!dropped[i] && !(*stats_)[seen[i]].Unmeasured()) {
      any_measured = true;
      break;
    }
  }
  if (!any_measured) {
    return rows;
  }
  const double unknown_prior =
      std::clamp(std::sqrt(rows), 1.0, std::min(rows, 200.0));
  std::vector<size_t> rem_cols;
  rem_cols.reserve(seen.size());
  for (size_t i = 0; i < seen.size(); ++i) {
    if (!dropped[i]) {
      rem_cols.push_back(seen[i]);
    }
  }
  auto col_ndv = [&](size_t c) -> double {
    const auto& s = (*stats_)[c];
    if (s.Unmeasured()) {
      return unknown_prior;
    }
    return std::clamp(Dbl(s.Distinct()) + (s.NullCount() > 0 ? 1.0 : 0.0), 1.0,
                      rows);
  };
  bool used_row_sample = false;
  if (rem_cols.size() >= 2 && row_sample_ != nullptr &&
      !row_sample_->rows.empty()) {
    double lo_bound = 1.0;
    double prod_bound = 1.0;
    std::vector<uint8_t> collations;
    collations.reserve(rem_cols.size());
    for (const size_t c : rem_cols) {
      const auto& s = (*stats_)[c];
      const double c_ndv = col_ndv(c);
      if (!s.Unmeasured()) {
        lo_bound = std::max(lo_bound, c_ndv);
      }
      prod_bound = std::min(rows, prod_bound * c_ndv);
      collations.push_back(s.CollationId());
    }
    const double hi_bound = std::clamp(prod_bound, lo_bound, rows);
    if (const auto est = EstimateTupleNdvFromSample(
            *row_sample_, row_count_, stats_->size(), is_sampled_, rem_cols,
            collations, lo_bound, hi_bound)) {
      counts.push_back(*est);
      used_row_sample = true;
    }
  }
  if (!used_row_sample) {
    const bool has_origin = std::ranges::any_of(
        rem_cols, [&](size_t c) { return (*stats_)[c].OriginGroup() != 0; });
    if (!has_origin) {
      for (const size_t c : rem_cols) {
        counts.push_back(col_ndv(c));
      }
    } else {
      struct OriginBucket {
        uint16_t group{0};
        std::vector<size_t> cols;
      };
      std::vector<OriginBucket> buckets;
      for (const size_t c : rem_cols) {
        const uint16_t g = (*stats_)[c].OriginGroup();
        if (g == 0) {
          counts.push_back(col_ndv(c));
          continue;
        }
        auto it = std::ranges::find(buckets, g, &OriginBucket::group);
        if (it == buckets.end()) {
          buckets.push_back(OriginBucket{g, {c}});
        } else {
          it->cols.push_back(c);
        }
      }
      std::ranges::sort(buckets, {}, &OriginBucket::group);
      std::vector<double> origin_ndvs;
      origin_ndvs.reserve(buckets.size());
      for (const OriginBucket& b : buckets) {
        double g_lo = 1.0;
        double g_prod = 1.0;
        std::vector<double> g_counts;
        g_counts.reserve(b.cols.size());
        const OriginTableSample* shared_os =
            (*stats_)[b.cols.front()].OriginSample().get();
        bool same_sample = shared_os != nullptr &&
                           shared_os->row_sample != nullptr &&
                           !shared_os->row_sample->rows.empty() &&
                           shared_os->row_count > 0 && shared_os->col_count > 0;
        bool any_padded = false;
        for (const size_t c : b.cols) {
          const auto& s = (*stats_)[c];
          const double ndv = col_ndv(c);
          g_counts.push_back(ndv);
          if (!s.Unmeasured()) {
            g_lo = std::max(g_lo, ndv);
          }
          g_prod = std::min(rows, g_prod * ndv);
          if (same_sample && (s.OriginSample().get() != shared_os ||
                              s.OriginColumn() >= shared_os->col_count)) {
            same_sample = false;
          }
          any_padded = any_padded || s.OriginNullPadded();
        }
        const bool high_cov_sample =
            same_sample && !shared_os->is_sampled &&
            (shared_os->row_sample->rows.size() == shared_os->row_count ||
             (shared_os->row_sample->rows.size() >= 32 &&
              shared_os->row_sample->rows.size() * 2 >= shared_os->row_count));
        std::optional<double> g_est;
        if (same_sample && (b.cols.size() >= 2 || high_cov_sample)) {
          std::vector<size_t> s_cols;
          std::vector<uint8_t> s_colls;
          s_cols.reserve(b.cols.size());
          s_colls.reserve(b.cols.size());
          for (const size_t c : b.cols) {
            s_cols.push_back((*stats_)[c].OriginColumn());
            s_colls.push_back((*stats_)[c].CollationId());
          }
          bool is_high_conf = false;
          if (const auto raw = EstimateTupleNdvFromSample(
                  *shared_os->row_sample, shared_os->row_count,
                  shared_os->col_count, shared_os->is_sampled, s_cols, s_colls,
                  1.0, Dbl(shared_os->row_count), &is_high_conf)) {
            if (b.cols.size() >= 2 || is_high_conf) {
              double est = *raw;
              const size_t target_pop =
                  (shared_os->effective_rows > 0 &&
                   shared_os->effective_rows < shared_os->row_count)
                      ? std::min(shared_os->effective_rows, row_count_)
                      : row_count_;
              if (target_pop < shared_os->row_count) {
                est = Dbl(ScaleDistinctYao(
                    SafeRoundToSize(est), shared_os->row_count, target_pop,
                    Dbl(target_pop) / Dbl(shared_os->row_count)));
              }
              if (any_padded) {
                est += 1.0;
              }
              const double hi = std::max(1.0, std::min(rows, g_prod));
              const double lo = is_high_conf ? 1.0 : std::min(g_lo, hi);
              g_est = std::clamp(est, lo, hi);
            }
          }
        }
        origin_ndvs.push_back(
            g_est.value_or(CombineBackoff(std::move(g_counts), rows)));
      }
      if (!origin_ndvs.empty()) {
        counts.push_back(CombineIndependentOrigins(origin_ndvs, rows));
      }
    }
  }
  for (size_t i = 0; i < out_of_range; ++i) {
    counts.push_back(unknown_prior);
  }
  return CombineBackoff(std::move(counts), rows);
}

std::optional<std::string> TableStatistics::CanonicalizeExpressionKey(
    const Schema& schema, const Expression& expr) {
  if (!expr || !expr->IsSafeForSampleEval(16)) {
    return std::nullopt;
  }
  return CanonicalizeExprRecursive(schema, expr, 0);
}

const ColumnStats* TableStatistics::FindExpressionStats(
    const Schema& schema, const Expression& expr) const {
  if (!expr || extended_stats_ == nullptr || extended_stats_->empty()) {
    return nullptr;
  }
  bool any_expr_stat = false;
  for (const ExtendedStatEntry& entry : *extended_stats_) {
    if (std::holds_alternative<ExpressionStats>(entry.payload)) {
      any_expr_stat = true;
      break;
    }
  }
  if (!any_expr_stat) {
    return nullptr;
  }
  const auto key = CanonicalizeExpressionKey(schema, expr);
  if (!key.has_value()) {
    return nullptr;
  }
  for (const ExtendedStatEntry& entry : *extended_stats_) {
    const auto* es = std::get_if<ExpressionStats>(&entry.payload);
    if (es == nullptr) {
      continue;
    }
    for (const ExpressionStatItem& item : es->items) {
      if (item.canonical_key == *key && item.stats.IsMeasured()) {
        return &item.stats;
      }
    }
  }
  return nullptr;
}

std::optional<double> TableStatistics::EstimateExpressionDistinct(
    const Schema& schema, const Expression& expr) const {
  const ColumnStats* cs = FindExpressionStats(schema, expr);
  if (cs == nullptr || cs->Unmeasured()) {
    return std::nullopt;
  }
  if (row_count_ == 0) {
    return 0.0;
  }
  const double rows = Dbl(row_count_);
  const double ndv = Dbl(cs->Distinct()) + (cs->NullCount() > 0 ? 1.0 : 0.0);
  return std::clamp(ndv, 1.0, rows);
}

double TableStatistics::EstimateDistinctExprs(
    const Schema& schema, std::span<const Expression> exprs) const {
  const double rows = Dbl(row_count_);
  if (rows <= 0.0) {
    return 0.0;
  }
  if (exprs.empty()) {
    return 1.0;
  }
  std::vector<size_t> bare_cols;
  std::vector<Expression> computed;
  std::vector<std::string> seen_keys;
  bare_cols.reserve(exprs.size());
  for (const Expression& e : exprs) {
    if (!e) {
      return rows;
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const int off =
          ResolveColumnForExprStats(schema, e->AsColumnValue().GetColumnName());
      if (off < 0) {
        return rows;
      }
      const auto uoff = static_cast<size_t>(off);
      if (std::ranges::find(bare_cols, uoff) == bare_cols.end()) {
        bare_cols.push_back(uoff);
      }
      continue;
    }
    std::string k =
        CanonicalizeExpressionKey(schema, e).value_or(e->ToString());
    if (std::ranges::find(seen_keys, k) == seen_keys.end()) {
      seen_keys.push_back(std::move(k));
      computed.push_back(e);
    }
  }
  if (computed.empty()) {
    return bare_cols.empty()
               ? 1.0
               : std::clamp(EstimateDistinctRows(bare_cols), 1.0, rows);
  }
  std::vector<size_t> all_cols = bare_cols;
  std::vector<double> extra_ndvs;
  extra_ndvs.reserve(computed.size());
  for (const Expression& e : computed) {
    if (!e->IsSafeForSampleEval(16)) {
      return rows;
    }
    const auto touched = e->TouchedColumns();
    if (touched.empty()) {
      continue;
    }
    std::vector<size_t> touched_offs;
    touched_offs.reserve(touched.size());
    bool covered_by_bare = true;
    for (const ColumnName& cn : touched) {
      const int off = ResolveColumnForExprStats(schema, cn);
      if (off < 0) {
        return rows;
      }
      const auto uoff = static_cast<size_t>(off);
      if (std::ranges::find(touched_offs, uoff) == touched_offs.end()) {
        touched_offs.push_back(uoff);
      }
      if (std::ranges::find(bare_cols, uoff) == bare_cols.end()) {
        covered_by_bare = false;
      }
      if (std::ranges::find(all_cols, uoff) == all_cols.end()) {
        all_cols.push_back(uoff);
      }
    }
    if (covered_by_bare) {
      continue;
    }
    if (const auto ed = EstimateExpressionDistinct(schema, e)) {
      extra_ndvs.push_back(std::clamp(*ed, 1.0, rows));
    } else {
      extra_ndvs.push_back(
          std::clamp(EstimateDistinctRows(touched_offs), 1.0, rows));
    }
  }
  if (extra_ndvs.empty()) {
    return bare_cols.empty()
               ? 1.0
               : std::clamp(EstimateDistinctRows(bare_cols), 1.0, rows);
  }
  std::vector<double> terms;
  terms.reserve(extra_ndvs.size() + 1);
  if (!bare_cols.empty()) {
    terms.push_back(std::clamp(EstimateDistinctRows(bare_cols), 1.0, rows));
  }
  for (const double d : extra_ndvs) {
    terms.push_back(d);
  }
  std::ranges::sort(terms, std::greater<double>{});
  double est = 1.0;
  double weight = 1.0;
  for (const double d : terms) {
    est *= std::pow(std::max(1.0, d), weight);
    if (!std::isfinite(est) || est >= rows) {
      est = rows;
      break;
    }
    weight *= 0.5;
  }
  const double union_cap =
      all_cols.empty() ? 1.0 : EstimateDistinctRows(all_cols);
  return std::clamp(std::min(est, union_cap), 1.0, rows);
}

double ColumnStats::EstimateLessThan(const Value& raw_value) const {
  if (IsDoubleNaN(raw_value) || non_null_count_ == 0) {
    return 0.0;
  }
  const std::optional<Value> raw_coerced = CoerceValue(raw_value, type_);
  const std::optional<Value> value =
      raw_coerced ? std::optional<Value>(
                        NormalizeNestedLiteralForStats(*this, *raw_coerced))
                  : std::nullopt;
  if (!value || IsDoubleNaN(*value)) {
    return 0.0;
  }
  const double nn = Dbl(non_null_count_);
  const double finite_nn = std::max(0.0, nn - EstimateNaNCount(*this));
  if (finite_nn == 0.0) {
    return 0.0;
  }
  const CompactResult cr = CompactValueWithInfo(*value);
  if (cr.omitted) {
    return finite_nn * 0.5;
  }
  const Value& q = cr.value;
  const double ds = dist_scale_;
  const Collation coll = CollationOf(collation_);
  const auto& mcv = MostCommonValues();
  const auto& lowest = LowestValues();
  const auto& highest = HighestValues();
  const auto& hist = Histogram();
  const bool nested_cross_coll =
      (type_ == ValueType::kStruct || type_ == ValueType::kArray) &&
      value->type == type_ && HasNestedCrossCollation(*this, *value);
  if (nested_cross_coll) {
    if (!has_truncated_values_) {
      std::vector<const ValueFrequency*> tracked;
      tracked.reserve(mcv.size() + lowest.size() + highest.size());
      double tracked_total = 0.0;
      for (const auto* list : {&mcv, &lowest, &highest}) {
        for (const ValueFrequency& f : *list) {
          if (f.truncated || f.count == 0 || IsDoubleNaN(f.value)) {
            continue;
          }
          if (std::ranges::none_of(tracked, [&](const ValueFrequency* k) {
                return SameExactValueRec(k->value, f.value, 0);
              })) {
            tracked.push_back(&f);
            tracked_total += Dbl(f.count) * ds;
          }
        }
      }
      if (!tracked.empty() && tracked_total >= finite_nn - 1e-9) {
        double exact = 0.0;
        for (const ValueFrequency* f : tracked) {
          if (CompareNestedPairwise(f->value, *value) < 0) {
            exact += Dbl(f->count) * ds;
          }
        }
        return std::clamp(exact, 0.0, finite_nn);
      }
    }
    double mcv_lt = 0.0;
    double mcv_finite_total = 0.0;
    for (const ValueFrequency& f : mcv) {
      if (IsDoubleNaN(f.value)) {
        continue;
      }
      const double fc = Dbl(f.count) * ds;
      mcv_finite_total += fc;
      if (!f.truncated && CompareNestedPairwise(f.value, *value) < 0) {
        mcv_lt += fc;
      } else if (f.truncated && CompareNestedPairwise(f.value, q) < 0) {
        mcv_lt += fc;
      }
    }
    if (hist.empty()) {
      const double residual = std::max(0.0, finite_nn - mcv_finite_total);
      return std::clamp(mcv_lt + (0.5 * residual), 0.0, finite_nn);
    }
    double result = mcv_lt;
    for (const HistogramBucket& b : hist) {
      if (IsDoubleNaN(b.upper)) {
        continue;
      }
      const NestedBucketRel rel =
          ClassifyNestedRangeVsQueryRec(b.lower, b.upper, q, 0);
      if (rel == NestedBucketRel::kAllLess) {
        result += Dbl(b.count) * ds;
      } else if (rel == NestedBucketRel::kAmbiguous) {
        result += 0.5 * Dbl(b.count) * ds;
      }
    }
    return std::clamp(result, 0.0, finite_nn);
  }
  auto cmp_fast = [&](const Value& a, const Value& b) -> int {
    if (a.type == ValueType::kInt64 && b.type == ValueType::kInt64 &&
        a.IsUnsigned() == b.IsUnsigned()) {
      if (a.IsUnsigned()) {
        const auto ua = static_cast<uint64_t>(a.value.int_value);
        const auto ub = static_cast<uint64_t>(b.value.int_value);
        return ua < ub ? -1 : (ua > ub ? 1 : 0);
      }
      return a.value.int_value < b.value.int_value
                 ? -1
                 : (a.value.int_value > b.value.int_value ? 1 : 0);
    }
    return CompareUnderCollation(a, b, coll);
  };
  if (!lowest.empty() && !lowest.front().truncated &&
      !lowest.front().value.IsNull() && !IsDoubleNaN(lowest.front().value) &&
      cmp_fast(*value, lowest.front().value) <= 0) {
    return 0.0;
  }
  if (!highest.empty() && !highest.back().truncated &&
      !highest.back().value.IsNull() && !IsDoubleNaN(highest.back().value) &&
      cmp_fast(*value, highest.back().value) > 0) {
    return finite_nn;
  }

  if (!has_truncated_values_) {
    std::vector<const ValueFrequency*> tracked;
    tracked.reserve(mcv.size() + lowest.size() + highest.size());
    double tracked_total = 0.0;
    for (const auto* list : {&mcv, &lowest, &highest}) {
      for (const ValueFrequency& f : *list) {
        if (f.truncated || f.count == 0 || IsDoubleNaN(f.value)) {
          continue;
        }
        if (std::ranges::none_of(tracked, [&](const ValueFrequency* k) {
              return k->value.type == f.value.type &&
                     cmp_fast(k->value, f.value) == 0;
            })) {
          tracked.push_back(&f);
          tracked_total += Dbl(f.count) * ds;
        }
      }
    }
    if (!tracked.empty() && tracked_total >= finite_nn - 1e-9) {
      double exact = 0.0;
      for (const ValueFrequency* f : tracked) {
        if (!IsDoubleNaN(f->value) && cmp_fast(f->value, *value) < 0) {
          exact += Dbl(f->count) * ds;
        }
      }
      return std::clamp(exact, 0.0, finite_nn);
    }
  }

  // In stats v8, histogram_ is always disjoint from most_common_values_.
  double mcv_lt = 0.0;
  double mcv_finite_total = 0.0;
  for (const ValueFrequency& f : mcv) {
    if (IsDoubleNaN(f.value)) {
      continue;
    }
    const double fc = Dbl(f.count) * ds;
    mcv_finite_total += fc;
    if (f.truncated && (f.value.type == ValueType::kVarChar ||
                        f.value.type == ValueType::kBytes)) {
      const size_t plen = f.value.value.varchar_value.size();
      const std::string_view vs = value->value.varchar_value;
      if (vs.size() > plen) {
        const CompactResult q_cmp = CompactValueWithInfo(*value, plen);
        if (!q_cmp.omitted &&
            CompareUnderCollation(f.value, q_cmp.value, coll) < 0) {
          mcv_lt += fc;
        }
      } else if (CompareUnderCollation(f.value, *value, coll) < 0) {
        mcv_lt += fc;
      }
    } else if (CompareUnderCollation(f.value, f.truncated ? q : *value, coll) <
               0) {
      mcv_lt += fc;
    }
  }
  if (hist.empty()) {
    const double residual = std::max(0.0, finite_nn - mcv_finite_total);
    return std::clamp(mcv_lt + (0.5 * residual), 0.0, finite_nn);
  }
  double result = mcv_lt;
  for (const HistogramBucket& b : hist) {
    if (IsDoubleNaN(b.upper)) {
      continue;
    }
    if (CompareUnderCollation(q, b.lower, coll) <= 0) {
      break;
    }
    if (CompareUnderCollation(b.upper, q, coll) < 0) {
      result += Dbl(b.count) * ds;
      continue;
    }
    const double hi_rep =
        b.repeat_count > 0
            ? Dbl(std::min(b.repeat_count, b.count))
            : (b.distinct > 0 ? Dbl(b.count) / Dbl(b.distinct) : 0.0);
    const double without_hi = std::max(0.0, Dbl(b.count) - hi_rep);
    if (CompareUnderCollation(q, b.upper, coll) == 0) {
      result += without_hi * ds;
      break;
    }
    const double lo_rep =
        (b.lower_inclusive && b.lower_repeat > 0 && !b.lower_truncated)
            ? std::min(without_hi, Dbl(b.lower_repeat))
            : 0.0;
    const double interior = std::max(0.0, without_hi - lo_rep);
    const double frac = InterpolateFraction(b.lower, b.upper, q, collation_,
                                            b.distinct > 1 ? 0.5 : 0.0);
    result += (lo_rep + (interior * frac)) * ds;
    break;
  }
  return std::clamp(result, 0.0, finite_nn);
}

double ColumnStats::EstimateRange(const std::optional<Value>& raw_lower,
                                  bool lower_inclusive,
                                  const std::optional<Value>& raw_upper,
                                  bool upper_inclusive) const {
  if ((raw_lower && IsDoubleNaN(*raw_lower)) ||
      (raw_upper && IsDoubleNaN(*raw_upper)) || non_null_count_ == 0) {
    return 0.0;
  }
  const auto raw_lo = raw_lower ? CoerceValue(*raw_lower, type_) : std::nullopt;
  const auto raw_hi = raw_upper ? CoerceValue(*raw_upper, type_) : std::nullopt;
  const auto lower =
      raw_lo
          ? std::optional<Value>(NormalizeNestedLiteralForStats(*this, *raw_lo))
          : std::nullopt;
  const auto upper =
      raw_hi
          ? std::optional<Value>(NormalizeNestedLiteralForStats(*this, *raw_hi))
          : std::nullopt;
  if ((raw_lower && (!lower || IsDoubleNaN(*lower))) ||
      (raw_upper && (!upper || IsDoubleNaN(*upper)))) {
    return 0.0;
  }
  const Collation coll = CollationOf(collation_);
  const bool nested_cross_coll =
      (type_ == ValueType::kStruct || type_ == ValueType::kArray) &&
      ((lower && HasNestedCrossCollation(*this, *lower)) ||
       (upper && HasNestedCrossCollation(*this, *upper)));
  if (lower && upper) {
    const int cmp = nested_cross_coll
                        ? CompareNestedPairwise(*lower, *upper)
                        : CompareUnderCollation(*lower, *upper, coll);
    if (cmp > 0) {
      return 0.0;
    }
    if (cmp == 0) {
      return (lower_inclusive && upper_inclusive) ? EstimateEqual(*lower) : 0.0;
    }
  }
  const double finite_nn =
      std::max(0.0, Dbl(non_null_count_) - EstimateNaNCount(*this));
  if (finite_nn == 0.0) {
    return 0.0;
  }
  const auto& hist = Histogram();
  const auto& mcv = MostCommonValues();
  if (hist.empty() && lower && upper) {
    // Avoid 0.5 * residual - 0.5 * residual cancelling to 0.0 on two-sided
    // ranges when only MCVs (or no distribution) are present.
    double mcv_in = 0.0;
    double mcv_finite_total = 0.0;
    for (const ValueFrequency& f : mcv) {
      if (IsDoubleNaN(f.value)) {
        continue;
      }
      const double fc = Dbl(f.count) * dist_scale_;
      mcv_finite_total += fc;
      const int cl = nested_cross_coll
                         ? CompareNestedPairwise(f.value, *lower)
                         : CompareUnderCollation(f.value, *lower, coll);
      const int cu = nested_cross_coll
                         ? CompareNestedPairwise(f.value, *upper)
                         : CompareUnderCollation(f.value, *upper, coll);
      const bool ok_l = lower_inclusive ? (cl >= 0) : (cl > 0);
      const bool ok_u = upper_inclusive ? (cu <= 0) : (cu < 0);
      if (ok_l && ok_u) {
        mcv_in += fc;
      }
    }
    const double residual = std::max(0.0, finite_nn - mcv_finite_total);
    return std::clamp(mcv_in + (0.25 * residual), 0.0, finite_nn);
  }
  const double before_upper =
      upper ? EstimateLessThan(*upper) +
                  (upper_inclusive ? EstimateEqual(*upper) : 0.0)
            : finite_nn;
  const double before_lower =
      lower ? EstimateLessThan(*lower) +
                  (lower_inclusive ? 0.0 : EstimateEqual(*lower))
            : 0.0;
  double est = std::clamp(before_upper - before_lower, 0.0, finite_nn);
  const auto& highest = HighestValues();
  if (est <= 0.0 && has_truncated_values_ && lower && !highest.empty() &&
      highest.back().truncated &&
      SharesTruncatedPrefix(*lower, highest.back().value, coll)) {
    const double hi_mass =
        highest.back().count > 0
            ? Dbl(highest.back().count) * dist_scale_
            : (distinct_count_ > 0 ? finite_nn / Dbl(distinct_count_) : 1.0);
    est = std::min(finite_nn, std::max(1.0, hi_mass * 0.5));
  }
  return est;
}

namespace {
// Yao / Cardenas expected distinct count under uniform selection with rate p.
size_t ScaleDistinctYao(size_t distinct, size_t old_nn, size_t new_nn,
                        double mult) {
  if (new_nn == 0 || distinct == 0) {
    return 0;
  }
  if (mult >= 1.0 || old_nn == 0) {
    return std::min(new_nn, distinct);
  }
  const double p = std::clamp(mult, 0.0, 1.0);
  const double avg_freq = std::max(1.0, Dbl(old_nn) / Dbl(distinct));
  const double expected = Dbl(distinct) * (1.0 - std::pow(1.0 - p, avg_freq));
  if (!std::isfinite(expected) || expected <= 0.0) {
    return 1;
  }
  if (expected >= Dbl(new_nn)) {
    return new_nn;
  }
  return std::clamp(SafeRoundToSize(expected), size_t{1}, new_nn);
}
std::shared_ptr<const CompositeColumnStats> ScaleCompositeStats(
    const std::shared_ptr<const CompositeColumnStats>& src, size_t old_nn,
    size_t new_nn, double mult, bool preserve_ndv) {
  if (src == nullptr || new_nn == 0 || !std::isfinite(mult) || mult <= 0.0) {
    return nullptr;
  }
  if (mult == 1.0 && old_nn == new_nn) {
    return src;
  }
  if (const auto* arr = std::get_if<ArrayColumnStats>(&src->data)) {
    ArrayColumnStats out = *arr;
    out.empty_count = std::min<uint64_t>(
        U64(new_nn),
        U64(ScaleCount(static_cast<size_t>(arr->empty_count), mult)));
    const auto elem_factor =
        std::max(0.0, arr->avg_len * (1.0 - arr->elem_null_frac));
    const auto old_nn_elems = static_cast<size_t>(
        std::llround(std::clamp(Dbl(old_nn) * elem_factor, 0.0,
                                Dbl(std::numeric_limits<size_t>::max() / 2))));
    const auto new_nn_elems = static_cast<size_t>(
        std::llround(std::clamp(Dbl(new_nn) * elem_factor, 0.0,
                                Dbl(std::numeric_limits<size_t>::max() / 2))));
    if (new_nn_elems == 0) {
      out.elem_ndv = 0;
      out.elem_mcv.clear();
    } else {
      out.elem_ndv =
          preserve_ndv
              ? std::min<uint64_t>(U64(new_nn_elems), arr->elem_ndv)
              : U64(ScaleDistinctYao(static_cast<size_t>(arr->elem_ndv),
                                     old_nn_elems, new_nn_elems, mult));
      out.elem_mcv.clear();
      out.elem_mcv.reserve(arr->elem_mcv.size());
      for (const ValueFrequency& f : arr->elem_mcv) {
        const size_t sc = std::min(new_nn_elems, ScaleCount(f.count, mult));
        if (sc > 0) {
          ValueFrequency sf = f;
          sf.count = sc;
          out.elem_mcv.push_back(std::move(sf));
        }
      }
    }
    return std::make_shared<CompositeColumnStats>(
        CompositeColumnStats{std::move(out)});
  }
  if (const auto* st = std::get_if<StructColumnStats>(&src->data)) {
    if (st->fields.empty()) {
      return nullptr;
    }
    StructColumnStats out;
    out.fields.reserve(st->fields.size());
    for (const StructFieldStat& f : st->fields) {
      const size_t old_f_nn = old_nn > f.null_count
                                  ? old_nn - static_cast<size_t>(f.null_count)
                                  : 0;
      const uint64_t new_nc = std::min<uint64_t>(
          U64(new_nn),
          U64(ScaleCount(static_cast<size_t>(f.null_count), mult)));
      const size_t new_f_nn = new_nn - static_cast<size_t>(new_nc);
      const uint64_t new_ndv =
          new_f_nn == 0
              ? 0ULL
              : (preserve_ndv
                     ? std::min<uint64_t>(U64(new_f_nn), f.ndv)
                     : U64(ScaleDistinctYao(static_cast<size_t>(f.ndv),
                                            old_f_nn, new_f_nn, mult)));
      out.fields.push_back(StructFieldStat{
          .field_idx = f.field_idx,
          .null_count = new_nc,
          .ndv = new_ndv,
      });
    }
    return std::make_shared<CompositeColumnStats>(
        CompositeColumnStats{std::move(out)});
  }
  if (const auto* js = std::get_if<JsonColumnStats>(&src->data)) {
    JsonColumnStats out;
    uint64_t acc = 0;
    for (size_t i = 0; i < js->type_counts.size(); ++i) {
      uint64_t tc =
          U64(ScaleCount(static_cast<size_t>(js->type_counts[i]), mult));
      tc = std::min(tc, U64(new_nn) - acc);
      out.type_counts[i] = tc;
      acc += tc;
    }
    if (out.type_counts[5] > 0) {
      out.keys.reserve(js->keys.size());
      for (const JsonKeyStat& k : js->keys) {
        const uint64_t pc = std::min<uint64_t>(
            out.type_counts[5],
            U64(ScaleCount(static_cast<size_t>(k.present_count), mult)));
        if (pc == 0) {
          continue;
        }
        const uint64_t ndv =
            preserve_ndv
                ? std::clamp<uint64_t>(k.ndv, 1, pc)
                : std::clamp<uint64_t>(
                      U64(ScaleDistinctYao(static_cast<size_t>(k.ndv),
                                           static_cast<size_t>(k.present_count),
                                           static_cast<size_t>(pc), mult)),
                      1, pc);
        out.keys.push_back(JsonKeyStat{
            .key = k.key,
            .present_count = pc,
            .ndv = ndv,
        });
      }
    }
    return std::make_shared<CompositeColumnStats>(
        CompositeColumnStats{std::move(out)});
  }
  return nullptr;
}

}  // namespace

ColumnStats& ColumnStats::operator*=(double multiplier) {
  if (!std::isfinite(multiplier) || multiplier <= 0.0) {
    non_null_count_ = 0;
    null_count_ = 0;
    nan_count_ = 0;
    distinct_count_ = 0;
    min_max_.reset();
    dist_.reset();
    dist_scale_ = 1.0;
    degree_l1_norm_ = 0.0;
    degree_l2_norm_ = 0.0;
    degree_l4_norm_ = 0.0;
    degree_linf_norm_ = 0.0;
    degree_l2_est_ = 0.0;
    norms_exact_upper_ = false;
    linf_exact_upper_ = false;
    is_non_decreasing_ = false;
    synopsis_flags_ = 0;
    hll_.reset();
    bigram_df_.reset();
    composite_stats_.reset();
    return *this;
  }
  const size_t old_nn = non_null_count_;
  non_null_count_ = ScaleCount(non_null_count_, multiplier);
  null_count_ = ScaleCount(null_count_, multiplier);
  nan_count_ = std::min(non_null_count_, ScaleCount(nan_count_, multiplier));
  if (non_null_count_ == 0 || non_null_count_ == nan_count_) {
    min_max_.reset();
  }
  distinct_count_ =
      ScaleDistinctYao(distinct_count_, old_nn, non_null_count_, multiplier);
  if (dist_ != nullptr) {
    const double next_scale = dist_scale_ * multiplier;
    dist_scale_ = std::isfinite(next_scale)
                      ? next_scale
                      : std::numeric_limits<double>::max();
  }
  if (multiplier != 1.0) {
    hll_.reset();
    bigram_df_.reset();
    composite_stats_ = ScaleCompositeStats(composite_stats_, old_nn,
                                           non_null_count_, multiplier, false);
    ClearLayoutProofs();
  }
  if (!(multiplier == 1.0 && norms_exact_upper_)) {
    degree_l1_norm_ = RoundUpU64ToDouble(U64(non_null_count_));
    ApplyScaledNorms(degree_l2_norm_, degree_linf_norm_, non_null_count_,
                     multiplier, &degree_l2_norm_, &degree_linf_norm_);
    degree_l4_norm_ = multiplier >= 1.0 ? std::min(degree_l2_norm_,
                                                   degree_l4_norm_ * multiplier)
                                        : 0.0;
    degree_l2_est_ = multiplier >= 1.0 ? std::min(degree_l1_norm_,
                                                  degree_l2_est_ * multiplier)
                                       : degree_l2_est_ * multiplier;
  }
  return *this;
}

void ColumnStats::Duplicate(size_t multiplier) {
  if (multiplier == 0) {
    *this *= 0.0;
    return;
  }
  const size_t old_nn = non_null_count_;
  const double m = Dbl(multiplier);
  non_null_count_ = ScaleCount(non_null_count_, m);
  null_count_ = ScaleCount(null_count_, m);
  nan_count_ = std::min(non_null_count_, ScaleCount(nan_count_, m));
  if (dist_ != nullptr) {
    const double next_scale = dist_scale_ * m;
    dist_scale_ = std::isfinite(next_scale)
                      ? next_scale
                      : std::numeric_limits<double>::max();
  }
  degree_l1_norm_ *= m;
  degree_l2_norm_ *= m;
  degree_l4_norm_ *= m;
  degree_linf_norm_ *= m;
  degree_l2_est_ *= m;
  if (multiplier != 1) {
    bigram_df_.reset();
    composite_stats_ = ScaleCompositeStats(
        composite_stats_, old_nn, non_null_count_, m, /*preserve_ndv=*/true);
    ClearLayoutProofs();
  }
}

ColumnStats ColumnStats::FromRawParts(
    ValueType type, size_t non_null_count, size_t null_count,
    size_t distinct_count, std::vector<HistogramBucket> histogram,
    std::vector<ValueFrequency> lowest_values,
    std::vector<ValueFrequency> highest_values,
    std::vector<ValueFrequency> most_common_values, double correlation,
    double degree_l2_norm, double degree_linf_norm, double avg_width_bytes,
    uint8_t collation, bool norms_exact_upper, bool is_measured,
    bool is_non_decreasing, size_t base_domain_ndv,
    std::shared_ptr<const stats::HllSketch> hll, bool has_truncated_values) {
  ColumnStats stats(type);
  stats.non_null_count_ = non_null_count;
  stats.null_count_ = null_count;
  stats.distinct_count_ = distinct_count;
  stats.base_domain_ndv_ =
      base_domain_ndv != 0 ? base_domain_ndv : distinct_count;
  stats.correlation_ =
      std::isfinite(correlation) ? std::clamp(correlation, -1.0, 1.0) : 0.0;
  const bool l2_ok = std::isfinite(degree_l2_norm) && degree_l2_norm >= 0.0;
  const bool linf_ok =
      std::isfinite(degree_linf_norm) && degree_linf_norm >= 0.0;
  stats.degree_l2_norm_ = l2_ok ? std::max(0.0, degree_l2_norm) : 0.0;
  stats.degree_linf_norm_ = linf_ok ? std::max(0.0, degree_linf_norm) : 0.0;
  stats.avg_width_bytes_ =
      std::isfinite(avg_width_bytes) ? std::max(0.0, avg_width_bytes) : 0.0;
  stats.collation_ = collation;
  stats.is_measured_ = is_measured;
  stats.is_non_decreasing_ = is_non_decreasing;
  stats.has_truncated_values_ = has_truncated_values;
  stats.norms_exact_upper_ = norms_exact_upper && l2_ok && linf_ok;
  stats.linf_exact_upper_ = stats.norms_exact_upper_;
  stats.degree_l1_norm_ =
      stats.norms_exact_upper_
          ? std::max(RoundUpU64ToDouble(U64(non_null_count)),
                     stats.degree_l2_norm_)
          : (is_measured ? RoundUpU64ToDouble(U64(non_null_count)) : 0.0);
  stats.degree_l4_norm_ =
      stats.norms_exact_upper_ ? stats.degree_l2_norm_ : 0.0;
  stats.degree_l2_est_ = stats.degree_l2_norm_;
  stats.hll_ = std::move(hll);
  for (auto* v : {&lowest_values, &highest_values}) {
    if (CompactFrequencies(v, kStoredStringPrefixLength)) {
      stats.has_truncated_values_ = true;
    }
  }
  if (CompactFrequencies(&most_common_values, kStoredMcvMaxBytes)) {
    stats.has_truncated_values_ = true;
  }
  for (HistogramBucket& b : histogram) {
    CompactResult lo = CompactValueWithInfo(b.lower);
    if (!lo.omitted) {
      b.lower = std::move(lo.value);
    }
    CompactResult hi = CompactValueWithInfo(b.upper);
    if (!hi.omitted) {
      b.upper = std::move(hi.value);
    }
    if (lo.truncated) {
      b.lower_truncated = true;
      stats.has_truncated_values_ = true;
    }
    if (hi.truncated) {
      b.upper_truncated = true;
      stats.has_truncated_values_ = true;
    }
  }
  if (type == ValueType::kInt64) {
    size_t seen = 0, uns = 0;
    auto obs = [&](const Value& v) {
      if (!v.IsNull() && v.type == ValueType::kInt64) {
        ++seen;
        if (v.IsUnsigned()) ++uns;
      }
    };
    for (const auto& b : histogram) {
      obs(b.lower);
      obs(b.upper);
    }
    for (const auto* list :
         {&lowest_values, &highest_values, &most_common_values}) {
      for (const auto& f : *list) obs(f.value);
    }
    if (seen > 0 && seen == uns) {
      stats.is_unsigned_ = true;
    }
  }
  if (!histogram.empty() || !lowest_values.empty() || !highest_values.empty() ||
      !most_common_values.empty()) {
    stats.dist_ = std::make_shared<ColumnDistribution>(ColumnDistribution{
        .histogram = std::move(histogram),
        .lowest = std::move(lowest_values),
        .highest = std::move(highest_values),
        .most_common = std::move(most_common_values),
    });
  }
  return stats;
}

TableStatistics::TableStatistics(const Schema& schema) {
  stats_->reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const tinylamb::Column& col = schema.GetColumn(i);
    ColumnStats cs(col.Type());
    cs.SetTypeFlags(col.IsUnsigned(), /*is_json=*/false, col.IsBool());
    stats_->push_back(std::move(cs));
  }
}

uint64_t StatsHash64V9(std::span<const uint8_t> data, uint64_t seed) noexcept {
  constexpr uint64_t kMul = 0xC6A4A7935BD1E995ULL;
  uint64_t h = seed ^ (static_cast<uint64_t>(data.size()) * kMul);
  const uint8_t* p = data.data();
  size_t n = data.size();
  while (n >= 8) {
    uint64_t w = static_cast<uint64_t>(p[0]) |
                 (static_cast<uint64_t>(p[1]) << 8U) |
                 (static_cast<uint64_t>(p[2]) << 16U) |
                 (static_cast<uint64_t>(p[3]) << 24U) |
                 (static_cast<uint64_t>(p[4]) << 32U) |
                 (static_cast<uint64_t>(p[5]) << 40U) |
                 (static_cast<uint64_t>(p[6]) << 48U) |
                 (static_cast<uint64_t>(p[7]) << 56U);
    w *= kMul;
    w ^= w >> 47U;
    w *= kMul;
    h ^= w;
    h *= kMul;
    p += 8;
    n -= 8;
  }
  if (n > 0) {
    uint64_t tail = 0;
    for (size_t i = 0; i < n; ++i) {
      tail |= static_cast<uint64_t>(p[i]) << (i * 8U);
    }
    h ^= tail;
    h *= kMul;
  }
  return SplitMix64Finalizer(h);
}

// NOLINTNEXTLINE(misc-no-recursion)
uint64_t StatsHashValueV9(const Value& value, uint8_t collation,
                          uint64_t seed) {
  const ValueType vt = value.IsNull() ? ValueType::kNull : value.type;
  const uint8_t is_unsigned =
      (vt == ValueType::kInt64 && value.IsUnsigned()) ? 1U : 0U;
  const uint8_t is_json =
      (vt == ValueType::kVarChar && value.IsJson()) ? 1U : 0U;
  const uint8_t eff_coll =
      (vt == ValueType::kVarChar && is_json == 0 &&
       (CollationOf(collation) == Collation::kCaseInsensitive ||
        value.IsCaseInsensitive()))
          ? static_cast<uint8_t>(Collation::kCaseInsensitive)
          : uint8_t{0};
  std::array<uint8_t, 32> buf{};
  buf[0] = static_cast<uint8_t>(vt);
  buf[1] = is_unsigned;
  buf[2] = is_json;
  buf[3] = eff_coll;
  switch (vt) {
    case ValueType::kNull:
      return StatsHash64V9(std::span<const uint8_t>(buf.data(), 4), seed);
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
      StoreLe64(buf.data() + 4, U64(value.value.int_value));
      return StatsHash64V9(std::span<const uint8_t>(buf.data(), 12), seed);
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      const TimestampValue ts = value.value.timestamp_value;
      StoreLe64(buf.data() + 4, U64(ts.seconds));
      StoreLe32(buf.data() + 12, static_cast<uint32_t>(ts.nanos));
      return StatsHash64V9(std::span<const uint8_t>(buf.data(), 16), seed);
    }
    case ValueType::kInterval: {
      const IntervalValue& iv = value.AsInterval();
      StoreLe64(buf.data() + 4, U64(iv.months));
      StoreLe64(buf.data() + 12, U64(iv.days));
      StoreLe64(buf.data() + 20, U64(iv.nanos));
      return StatsHash64V9(std::span<const uint8_t>(buf.data(), 28), seed);
    }
    case ValueType::kDouble: {
      const double d = value.value.double_value;
      const uint64_t bits =
          std::isnan(d) ? 0x7FF8000000000000ULL
                        : (d == 0.0 ? 0ULL : std::bit_cast<uint64_t>(d));
      StoreLe64(buf.data() + 4, bits);
      return StatsHash64V9(std::span<const uint8_t>(buf.data(), 12), seed);
    }
    case ValueType::kNumeric: {
      // Numeric128::ToString() strips trailing fractional zeros and emits
      // canonical positive "0" for all zero scales.
      const std::string canon = value.value.numeric_value.ToString();
      const uint64_t ph = StatsHash64V9(canon, seed);
      StoreLe64(buf.data() + 4, static_cast<uint64_t>(canon.size()));
      StoreLe64(buf.data() + 12, ph);
      return StatsHash64V9(std::span<const uint8_t>(buf.data(), 20), seed);
    }
    case ValueType::kVarChar: {
      const std::string_view raw = value.value.varchar_value;
      if (eff_coll == static_cast<uint8_t>(Collation::kCaseInsensitive)) {
        const std::string folded = FoldCaseForCollation(raw);
        StoreLe64(buf.data() + 4, static_cast<uint64_t>(folded.size()));
        StoreLe64(buf.data() + 12, StatsHash64V9(folded, seed));
      } else {
        StoreLe64(buf.data() + 4, static_cast<uint64_t>(raw.size()));
        StoreLe64(buf.data() + 12, StatsHash64V9(raw, seed));
      }
      return StatsHash64V9(std::span<const uint8_t>(buf.data(), 20), seed);
    }
    case ValueType::kBytes: {
      const std::string_view raw = value.value.varchar_value;
      buf[4] = value.IsVector() ? 1U : 0U;
      StoreLe64(buf.data() + 5, static_cast<uint64_t>(raw.size()));
      StoreLe64(buf.data() + 13, StatsHash64V9(raw, seed));
      return StatsHash64V9(std::span<const uint8_t>(buf.data(), 21), seed);
    }
    case ValueType::kArray: {
      const auto& elems = value.ArrayElements();
      std::vector<uint8_t> packed(20 + (elems.size() * 8));
      std::memcpy(packed.data(), buf.data(), 4);
      StoreLe64(
          packed.data() + 4,
          StatsHash64V9(CanonicalArrayElementType(value.ArrayElementSqlType()),
                        seed));
      StoreLe64(packed.data() + 12, static_cast<uint64_t>(elems.size()));
      for (size_t i = 0; i < elems.size(); ++i) {
        StoreLe64(packed.data() + 20 + (i * 8),
                  StatsHashValueV9(elems[i], 0, seed));
      }
      return StatsHash64V9(packed, seed);
    }
    case ValueType::kStruct: {
      const auto& fields = value.StructFields();
      std::vector<uint8_t> packed(12 + (fields.size() * 8));
      std::memcpy(packed.data(), buf.data(), 4);
      StoreLe64(packed.data() + 4, static_cast<uint64_t>(fields.size()));
      for (size_t i = 0; i < fields.size(); ++i) {
        StoreLe64(packed.data() + 12 + (i * 8),
                  StatsHashValueV9(fields[i].second, 0, seed));
      }
      return StatsHash64V9(packed, seed);
    }
  }
  return StatsHash64V9(std::span<const uint8_t>(buf.data(), 4), seed);
}

uint64_t ComputeCs2KeyHashV9(std::span<const Value> key_vals,
                             std::span<const uint8_t> key_colls,
                             uint64_t seed) {
  if (key_vals.empty()) {
    return StatsHash64V9(std::span<const uint8_t>{}, seed);
  }
  const uint8_t c0 = key_colls.empty() ? uint8_t{0} : key_colls[0];
  if (key_vals.size() == 1) {
    return StatsHashValueV9(key_vals[0], c0, seed);
  }
  std::array<uint8_t, kMaxCs2KeyCols * 8> packed{};
  const size_t n = std::min(key_vals.size(), kMaxCs2KeyCols);
  for (size_t i = 0; i < n; ++i) {
    const uint8_t ci = i < key_colls.size() ? key_colls[i] : uint8_t{0};
    StoreLe64(packed.data() + (i * 8), StatsHashValueV9(key_vals[i], ci, seed));
  }
  return StatsHash64V9(std::span<const uint8_t>(packed.data(), n * 8), seed);
}

StatusOr<std::string> EncodeTlcsStats(const TlcsStatsBundle& bundle) {
  if (bundle.is_sampled) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TLCSST09 forbids sampled statistics");
  }
  if (bundle.columns.size() > kMaxStatisticsColumns) {
    return StatusError(StatusCode::kTooBigData,
                       "TLCSST09 column count exceeds limit");
  }
  std::vector<std::string> col_blobs;
  col_blobs.reserve(bundle.columns.size());
  std::vector<StatsColumnSpec> col_specs;
  col_specs.reserve(bundle.columns.size());
  for (const ColumnStats& cs : bundle.columns) {
    ASSIGN_OR_RETURN(std::string, blob, TryEncode(cs));
    if (blob.empty() || blob.size() > kMaxStatsColBytes) {
      return StatusError(StatusCode::kTooBigData,
                         "TLCSST09 column payload exceeds 2 MiB limit");
    }
    col_blobs.push_back(std::move(blob));
    col_specs.push_back(cs.ColumnSpec());
  }
  const uint64_t row_count = bundle.columns.empty()
                                 ? 0
                                 : (U64(bundle.columns[0].NonNullCount()) +
                                    U64(bundle.columns[0].NullCount()));
  std::string fd_blob;
  const bool has_fds =
      bundle.functional_deps != nullptr && !bundle.functional_deps->empty();
  if (has_fds) {
    ASSIGN_OR_RETURN(
        std::string, encoded_fd,
        EncodeFunctionalDepsV9(*bundle.functional_deps, bundle.columns.size(),
                               /*table_is_sampled=*/false));
    fd_blob = std::move(encoded_fd);
  }
  std::vector<std::string> sample_chunks;
  const bool has_sample =
      bundle.row_sample != nullptr && !bundle.row_sample->Empty();
  if (has_sample) {
    ASSIGN_OR_RETURN(
        std::vector<std::string>, encoded_chunks,
        EncodeRowSampleChunksV9(*bundle.row_sample, bundle.columns.size()));
    sample_chunks = std::move(encoded_chunks);
  }
  std::vector<std::string> ext_blobs;
  if (bundle.extended_stats != nullptr && !bundle.extended_stats->empty()) {
    if (bundle.extended_stats->size() > kMaxExtendedStatsEntries) {
      return StatusError(StatusCode::kTooBigData,
                         "TLCSST09 extended stats count exceeds limit");
    }
    ext_blobs.reserve(bundle.extended_stats->size());
    std::vector<std::string_view> seen_names;
    size_t total_ext = 0;
    for (const ExtendedStatEntry& entry : *bundle.extended_stats) {
      if (entry.is_sampled) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLCSST09 forbids block-sampled extended stats");
      }
      if (!entry.stat_name.empty()) {
        if (std::ranges::find(seen_names, entry.stat_name) !=
            seen_names.end()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TLCSST09 duplicate extended stat name");
        }
        seen_names.push_back(entry.stat_name);
      }
      ASSIGN_OR_RETURN(std::string, blob,
                       EncodeExtendedStatV9(entry, col_specs, row_count,
                                            /*table_is_sampled=*/false));
      if (blob.size() > kMaxExtendedStatBytes ||
          total_ext > kMaxExtendedStatsTotalBytes - blob.size()) {
        return StatusError(StatusCode::kTooBigData,
                           "TLCSST09 extended stats exceed byte limit");
      }
      total_ext += blob.size();
      ext_blobs.push_back(std::move(blob));
    }
  }
  uint8_t flags = 0;
  if (bundle.is_measured) flags |= 0x01U;
  if (has_fds) flags |= 0x02U;
  if (!sample_chunks.empty()) flags |= 0x04U;
  if (!ext_blobs.empty()) flags |= 0x08U;
  std::string out;
  Encoder encoder(out);
  encoder << kTlcsStatsMagicV9 << flags
          << static_cast<uint32_t>(col_blobs.size());
  RETURN_IF_FAIL(encoder.GetStatus());
  for (const std::string& blob : col_blobs) {
    encoder << static_cast<uint32_t>(blob.size());
    RETURN_IF_FAIL(encoder.GetStatus());
    out.append(blob);
  }
  if (has_fds) {
    encoder << static_cast<uint32_t>(fd_blob.size());
    RETURN_IF_FAIL(encoder.GetStatus());
    out.append(fd_blob);
  }
  if (!sample_chunks.empty()) {
    encoder << static_cast<slot_t>(sample_chunks.size());
    RETURN_IF_FAIL(encoder.GetStatus());
    for (const std::string& chunk : sample_chunks) {
      encoder << static_cast<uint32_t>(chunk.size());
      RETURN_IF_FAIL(encoder.GetStatus());
      out.append(chunk);
    }
  }
  if (!ext_blobs.empty()) {
    encoder << static_cast<slot_t>(ext_blobs.size());
    RETURN_IF_FAIL(encoder.GetStatus());
    for (const std::string& blob : ext_blobs) {
      encoder << static_cast<uint32_t>(blob.size());
      RETURN_IF_FAIL(encoder.GetStatus());
      out.append(blob);
    }
  }
  const uint32_t crc = Crc32C(out.data(), out.size());
  encoder << crc;
  RETURN_IF_FAIL(encoder.GetStatus());
  return out;
}

StatusOr<TlcsStatsBundle> DecodeTlcsStatsV9(std::string_view encoded,
                                            size_t column_count) {
  constexpr size_t kMinBytes =
      sizeof(uint64_t) + sizeof(uint8_t) + sizeof(uint32_t) + sizeof(uint32_t);
  if (encoded.size() < kMinBytes ||
      encoded.size() > TlcsFile::kMaxSerializedStatsBytes ||
      column_count > kMaxStatisticsColumns) {
    return StatusError(StatusCode::kCorrupt, "TLCSST09 invalid payload size");
  }
  const std::string_view body = encoded.substr(0, encoded.size() - 4);
  uint32_t stored_crc = 0;
  DeserializeU32(encoded.data() + body.size(), &stored_crc);
  if (Crc32C(body.data(), body.size()) != stored_crc) {
    return StatusError(StatusCode::kCorrupt, "TLCSST09 CRC32C mismatch");
  }
  try {
    detail::StringViewBuffer buffer(body);
    std::istream stream(&buffer);
    Decoder decoder(stream);
    uint64_t magic = 0;
    uint8_t flags = 0;
    uint32_t count = 0;
    decoder >> magic >> flags >> count;
    if (decoder.Failed() || magic != kTlcsStatsMagicV9 ||
        (flags & ~uint8_t{0x0FU}) != 0 || count != column_count) {
      return StatusError(StatusCode::kCorrupt, "TLCSST09 invalid header");
    }
    const bool is_measured = (flags & 0x01U) != 0;
    const bool has_fds = (flags & 0x02U) != 0;
    const bool has_sample = (flags & 0x04U) != 0;
    const bool has_ext = (flags & 0x08U) != 0;

    auto read_raw = [&](uint32_t len, size_t max_len,
                        std::string* dst) -> bool {
      if (len == 0 || len > max_len ||
          static_cast<std::streamsize>(len) > buffer.in_avail()) {
        return false;
      }
      dst->resize(len);
      stream.read(dst->data(), static_cast<std::streamsize>(len));
      return stream.gcount() == static_cast<std::streamsize>(len) &&
             !stream.fail();
    };

    std::vector<ColumnStats> columns;
    columns.reserve(count);
    std::vector<StatsColumnSpec> col_specs;
    col_specs.reserve(count);
    std::string col_blob;
    for (uint32_t i = 0; i < count; ++i) {
      uint32_t col_len = 0;
      decoder >> col_len;
      if (decoder.Failed() ||
          !read_raw(col_len, kMaxStatsColBytes, &col_blob)) {
        return StatusError(StatusCode::kCorrupt,
                           "TLCSST09 invalid column slice");
      }
      auto col_or = Decode<ColumnStats>(col_blob);
      if (!col_or.HasValue()) {
        return StatusError(StatusCode::kCorrupt,
                           "TLCSST09 corrupt TLSTCOL9 entry");
      }
      ColumnStats col = col_or.MoveValue();
      col_specs.push_back(col.ColumnSpec());
      columns.push_back(std::move(col));
    }
    const uint64_t row_count =
        columns.empty()
            ? 0
            : (U64(columns[0].NonNullCount()) + U64(columns[0].NullCount()));

    std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>> fds;
    if (has_fds) {
      uint32_t fd_len = 0;
      decoder >> fd_len;
      std::string fd_blob;
      if (decoder.Failed() || !read_raw(fd_len, kMaxStatsFdBytes, &fd_blob)) {
        return StatusError(StatusCode::kCorrupt, "TLCSST09 invalid FD slice");
      }
      auto fds_or = DecodeFunctionalDepsV9(fd_blob, column_count,
                                           /*table_is_sampled=*/false);
      if (!fds_or.HasValue() || fds_or.Value().empty()) {
        return StatusError(StatusCode::kCorrupt, "TLCSST09 corrupt TLSTFD09");
      }
      fds = std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
          fds_or.MoveValue());
    }

    std::shared_ptr<const RowSampleData> row_sample;
    if (has_sample) {
      slot_t num_chunks = 0;
      decoder >> num_chunks;
      if (decoder.Failed() || num_chunks == 0 ||
          num_chunks > kMaxRowSampleChunks) {
        return StatusError(StatusCode::kCorrupt,
                           "TLCSST09 invalid sample chunk count");
      }
      auto sample = std::make_shared<RowSampleData>();
      size_t total_chunk_bytes = 0;
      std::string chunk_blob;
      for (slot_t i = 0; i < num_chunks; ++i) {
        uint32_t chunk_len = 0;
        decoder >> chunk_len;
        if (decoder.Failed() || chunk_len > kMaxRowSampleChunkBytes ||
            total_chunk_bytes > kMaxRowSampleTotalBytes - chunk_len ||
            !read_raw(chunk_len, kMaxRowSampleChunkBytes, &chunk_blob)) {
          return StatusError(StatusCode::kCorrupt,
                             "TLCSST09 invalid sample chunk slice");
        }
        total_chunk_bytes += chunk_len;
        if (!DecodeRowSampleChunkV9(chunk_blob, col_specs, sample.get()).ok() ||
            sample->rows.size() > kMaxRowSampleRows) {
          return StatusError(StatusCode::kCorrupt,
                             "TLCSST09 corrupt TLSTSMP9 chunk");
        }
      }
      if (sample->Empty()) {
        return StatusError(StatusCode::kCorrupt, "TLCSST09 empty row sample");
      }
      sample->NormalizeMask();
      row_sample = std::move(sample);
    }

    std::shared_ptr<const std::vector<ExtendedStatEntry>> extended_stats;
    if (has_ext) {
      slot_t ext_count = 0;
      decoder >> ext_count;
      if (decoder.Failed() || ext_count == 0 ||
          ext_count > kMaxExtendedStatsEntries) {
        return StatusError(StatusCode::kCorrupt,
                           "TLCSST09 invalid extended stats count");
      }
      auto exts = std::make_shared<std::vector<ExtendedStatEntry>>();
      exts->reserve(ext_count);
      size_t total_ext_bytes = 0;
      std::string ext_blob;
      for (slot_t i = 0; i < ext_count; ++i) {
        uint32_t ext_len = 0;
        decoder >> ext_len;
        if (decoder.Failed() || ext_len > kMaxExtendedStatBytes ||
            total_ext_bytes > kMaxExtendedStatsTotalBytes - ext_len ||
            !read_raw(ext_len, kMaxExtendedStatBytes, &ext_blob)) {
          return StatusError(StatusCode::kCorrupt,
                             "TLCSST09 invalid extended stats slice");
        }
        total_ext_bytes += ext_len;
        auto ext_or = DecodeExtendedStatV9(ext_blob, col_specs, row_count,
                                           /*table_is_sampled=*/false);
        if (!ext_or.HasValue() || ext_or.Value().is_sampled) {
          return StatusError(StatusCode::kCorrupt,
                             "TLCSST09 corrupt or sampled TLSTEXT9 entry");
        }
        ExtendedStatEntry entry = ext_or.MoveValue();
        if (!entry.stat_name.empty() &&
            std::ranges::any_of(*exts, [&](const ExtendedStatEntry& prev) {
              return prev.stat_name == entry.stat_name;
            })) {
          return StatusError(StatusCode::kCorrupt,
                             "TLCSST09 duplicate extended stat name");
        }
        exts->push_back(std::move(entry));
      }
      extended_stats = std::move(exts);
    }

    if (decoder.Failed() || !decoder.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLCSST09 truncated or trailing bytes");
    }
    return TlcsStatsBundle{
        .columns = std::move(columns),
        .row_sample = std::move(row_sample),
        .functional_deps = std::move(fds),
        .extended_stats = std::move(extended_stats),
        .is_measured = is_measured,
        .is_sampled = false,
    };
  } catch (...) {
    return StatusFromCurrentException("DecodeTlcsStatsV9 failed");
  }
}

namespace {
std::atomic<uint64_t> g_stats_full_scan_count{0};

size_t RowSampleMaskBytes(size_t column_count) noexcept {
  return (column_count + 7U) >> 3U;
}

size_t RowSampleChunkHeaderBytes(size_t column_count) noexcept {
  // magic(u64) + chunk_flags(u8) + chunk_rows(u32) + mask_bytes(u16) +
  // elided_col_mask[mask_bytes] + row_trunc_bytes(u32).
  return sizeof(uint64_t) + sizeof(uint8_t) + sizeof(uint32_t) +
         sizeof(slot_t) + RowSampleMaskBytes(column_count) + sizeof(uint32_t);
}

void MarkMaskBit(std::vector<uint8_t>* mask, size_t col) {
  const size_t byte = col >> 3U;
  if (byte >= mask->size()) {
    mask->resize(byte + 1, 0);
  }
  (*mask)[byte] |= static_cast<uint8_t>(1U << (col & 7U));
}

struct SampledRow {
  Row row;
  // Non-sticky per-row truncation bitset (empty when no cell was truncated);
  // evicted together with `row` when replaced in the reservoir.
  std::vector<uint8_t> trunc_mask;
  // Monotonic physical scan ordinal used to order finalized sample rows in
  // physical table scan order (zero extra I/O for composite index clustering).
  uint64_t phys_ord{0};
};

void ClearMaskBit(std::vector<uint8_t>* mask, size_t col) noexcept {
  const size_t byte = col >> 3U;
  if (byte < mask->size()) {
    (*mask)[byte] &= static_cast<uint8_t>(~(1U << (col & 7U)));
  }
}

Value CompactSampleCell(const Value& v, bool is_vector, bool* truncated_out) {
  if (v.IsNull()) {
    return Value{};
  }
  if (is_vector || v.IsVector()) {
    *truncated_out = true;
    return Value{};
  }
  CompactResult cr = CompactValueWithInfo(v, kMaxRowSampleCellBytes);
  if (cr.omitted || cr.truncated) {
    // Truncated cells are NULLed and flagged in cell_trunc_mask (non-sticky);
    // columns with >50% truncated cells are promoted to elided_col_mask in
    // FinalizeRowSample.
    *truncated_out = true;
    return Value{};
  }
  return std::move(cr.value);
}

SampledRow CompactRowForSample(const Row& row,
                               const std::vector<bool>& is_vector_col) {
  std::vector<Value> cells;
  cells.reserve(row.Count());
  std::vector<uint8_t> trunc_mask;
  for (size_t c = 0; c < row.Count(); ++c) {
    bool trunc = false;
    const bool is_vec = c < is_vector_col.size() && is_vector_col[c];
    cells.push_back(CompactSampleCell(row[c], is_vec, &trunc));
    if (trunc && !is_vec) {
      MarkMaskBit(&trunc_mask, c);
    }
  }
  return SampledRow{.row = Row(std::move(cells)),
                    .trunc_mask = std::move(trunc_mask)};
}

size_t EstimateSampleRowMemoryBytes(const Row& row) noexcept {
  size_t total = sizeof(Row) + (row.values_.capacity() * sizeof(Value));
  for (const Value& v : row.values_) {
    if (v.type == ValueType::kVarChar || v.type == ValueType::kBytes) {
      total += v.value.varchar_value.size() + 32;
    } else if (v.type == ValueType::kArray || v.type == ValueType::kStruct ||
               v.type == ValueType::kInterval) {
      total += v.owned_data.RetainedHeapBytes();
    }
  }
  return total;
}

size_t EstimateSampleRowMemoryBytes(const SampledRow& sr) noexcept {
  return sizeof(SampledRow) - sizeof(Row) + sr.trunc_mask.capacity() +
         EstimateSampleRowMemoryBytes(sr.row);
}

std::shared_ptr<const RowSampleData> FinalizeRowSample(
    std::vector<SampledRow> sampled, const std::vector<bool>& is_vector_col,
    size_t col_count, std::mt19937_64* rng) {
  if (sampled.empty() || col_count == 0 || col_count > kMaxStatisticsColumns) {
    return nullptr;
  }
  const size_t header_bytes = RowSampleChunkHeaderBytes(col_count);
  if (header_bytes >= kMaxRowSampleChunkBytes) {
    return nullptr;
  }
  std::vector<size_t> trunc_counts(col_count, 0);
  for (const SampledRow& sr : sampled) {
    if (sr.row.Count() != col_count) {
      return nullptr;
    }
    if (sr.trunc_mask.empty()) {
      continue;
    }
    for (size_t c = 0; c < col_count; ++c) {
      if (IsMaskBitSet(sr.trunc_mask, c)) {
        ++trunc_counts[c];
      }
    }
  }
  std::vector<uint8_t> elided_mask;
  size_t elided_cols = 0;
  for (size_t c = 0; c < col_count; ++c) {
    const bool is_vec = c < is_vector_col.size() && is_vector_col[c];
    if (is_vec || trunc_counts[c] * 2 > sampled.size()) {
      MarkMaskBit(&elided_mask, c);
      ++elided_cols;
    }
  }
  if (elided_cols == col_count) {
    return nullptr;
  }
  // TLSTSMP9 invariant: elided columns must have NULL cells and 0 in
  // cell_trunc_mask.
  if (elided_cols > 0) {
    for (SampledRow& sr : sampled) {
      for (size_t c = 0; c < col_count; ++c) {
        if (IsMaskBitSet(elided_mask, c)) {
          if (!sr.row.values_[c].IsNull()) {
            sr.row.values_[c].SetNull();
          }
          ClearMaskBit(&sr.trunc_mask, c);
        }
      }
    }
  }
  // Preserve physical scan order so composite-index clustering correlation can
  // be measured directly from the uniform row sample without extra I/O.
  std::ranges::stable_sort(sampled, {}, &SampledRow::phys_ord);
  auto trunc_bytes_for = [&](size_t nrows, bool any_t) noexcept -> size_t {
    if (!any_t || nrows == 0) {
      return 0;
    }
    const uint64_t cells = static_cast<uint64_t>(nrows) * col_count;
    return static_cast<size_t>((cells + 7U) >> 3U);
  };
  std::vector<size_t> row_bytes;
  std::vector<uint8_t> row_has_trunc;
  row_bytes.reserve(sampled.size());
  row_has_trunc.reserve(sampled.size());
  std::string scratch;
  size_t total_bytes = 0;
  for (const SampledRow& sr : sampled) {
    scratch.clear();
    Encoder enc(scratch);
    for (size_t c = 0; c < col_count; ++c) {
      enc << sr.row[c];
    }
    const bool has_t = std::ranges::any_of(
        sr.trunc_mask, [](uint8_t b) noexcept { return b != 0; });
    const size_t single_rt = trunc_bytes_for(1, has_t);
    if (!enc.GetStatus().ok() ||
        header_bytes + single_rt + scratch.size() > kMaxRowSampleChunkBytes) {
      return nullptr;
    }
    row_bytes.push_back(scratch.size());
    row_has_trunc.push_back(has_t ? uint8_t{1} : uint8_t{0});
    total_bytes += scratch.size();
  }
  auto fits_budget = [&](std::span<const size_t> order, size_t count) -> bool {
    if (count == 0) {
      return false;
    }
    size_t chunks = 0;
    size_t cur_rows = 0;
    size_t cur_body = 0;
    bool cur_any_trunc = false;
    size_t flushed_total = 0;
    for (size_t i = 0; i < count; ++i) {
      const size_t idx = order[i];
      const size_t rb = row_bytes[idx];
      const bool rt = row_has_trunc[idx] != 0;
      const bool next_any = cur_any_trunc || rt;
      const size_t next_rt = trunc_bytes_for(cur_rows + 1, next_any);
      if (cur_rows > 0 &&
          header_bytes + next_rt + cur_body + rb > kMaxRowSampleChunkBytes) {
        const size_t csz =
            header_bytes + trunc_bytes_for(cur_rows, cur_any_trunc) + cur_body;
        ++chunks;
        if (chunks >= kMaxRowSampleChunks ||
            flushed_total > kMaxRowSampleTotalBytes - csz) {
          return false;
        }
        flushed_total += csz;
        cur_rows = 0;
        cur_body = 0;
        cur_any_trunc = false;
      }
      ++cur_rows;
      cur_body += rb;
      cur_any_trunc = cur_any_trunc || rt;
    }
    const size_t last_sz =
        header_bytes + trunc_bytes_for(cur_rows, cur_any_trunc) + cur_body;
    return chunks + 1 <= kMaxRowSampleChunks &&
           last_sz <= kMaxRowSampleChunkBytes &&
           flushed_total <= kMaxRowSampleTotalBytes - last_sz;
  };
  std::vector<size_t> order(sampled.size());
  std::iota(order.begin(), order.end(), size_t{0});
  if (!fits_budget(order, order.size())) {
    // Uniformly shuffle once, then downsample by shrinking target count
    // (never skipping individual wide rows) to preserve unbiasedness, and
    // restore physical scan order across the surviving subset.
    for (size_t i = order.size(); i > 1; --i) {
      const auto j =
          static_cast<size_t>(platform::UniformInt<uint64_t>(*rng, 0, i - 1));
      if (j != i - 1) {
        std::swap(order[i - 1], order[j]);
      }
    }
    const size_t usable =
        kMaxRowSampleTotalBytes > kMaxRowSampleChunks * header_bytes
            ? kMaxRowSampleTotalBytes - (kMaxRowSampleChunks * header_bytes)
            : 0;
    size_t keep =
        total_bytes > 0
            ? std::min(order.size() - 1,
                       static_cast<size_t>(std::floor(
                           Dbl(order.size()) * Dbl(usable) / Dbl(total_bytes))))
            : 0;
    while (keep > 0) {
      std::vector<size_t> sorted_keep(
          order.begin(), order.begin() + static_cast<ptrdiff_t>(keep));
      std::ranges::sort(sorted_keep);
      if (fits_budget(sorted_keep, sorted_keep.size())) {
        order = std::move(sorted_keep);
        break;
      }
      keep = (keep * 7) / 8;
    }
    if (keep == 0) {
      return nullptr;
    }
  }
  auto data = std::make_shared<RowSampleData>();
  data->rows.reserve(order.size());
  for (size_t r = 0; r < order.size(); ++r) {
    const size_t idx = order[r];
    if (row_has_trunc[idx] != 0) {
      for (size_t c = 0; c < col_count; ++c) {
        if (IsMaskBitSet(sampled[idx].trunc_mask, c)) {
          data->MarkCellTruncated(r, c, col_count);
        }
      }
    }
    data->rows.push_back(std::move(sampled[idx].row));
  }
  data->elided_col_mask = std::move(elided_mask);
  data->NormalizeMask();
  return data;
}

std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>>
DetectFunctionalDependencies(
    const Schema& schema, const std::vector<ColumnStats>& cols,
    const RowSampleData* sample, bool exact_full_scan = false,
    size_t row_count = 0, const std::vector<uint8_t>* priority_cols = nullptr,
    const std::vector<ExtendedStatEntry>* covered_ext = nullptr) {
  if (sample == nullptr || sample->rows.size() < 32 || cols.size() < 2 ||
      schema.ColumnCount() != cols.size()) {
    return nullptr;
  }
  const size_t nrows = sample->rows.size();
  const size_t pop_rows = std::max(row_count, nrows);
  const auto is_priority = [&](size_t c) -> uint8_t {
    return (priority_cols != nullptr && c < priority_cols->size() &&
            (*priority_cols)[c] != 0)
               ? uint8_t{1}
               : uint8_t{0};
  };
  std::vector<size_t> cand_cols;
  for (size_t c = 0; c < cols.size(); ++c) {
    const Column& sc = schema.GetColumn(c);
    const ValueType vt = cols[c].Type();
    if (sc.IsVector() || cols[c].IsJson() || vt == ValueType::kNull ||
        vt == ValueType::kArray || vt == ValueType::kStruct ||
        sample->IsColumnElided(c) || cols[c].Distinct() < 2) {
      continue;
    }
    cand_cols.push_back(c);
  }
  if (cand_cols.size() < 2) {
    return nullptr;
  }
  const size_t half_pop = std::max<size_t>(2, pop_rows / 2);
  const auto col_rank = [&](size_t c) {
    const size_t ndv = cols[c].Distinct();
    const bool sweet = ndv >= 2 && ndv <= half_pop;
    return std::tuple<uint8_t, bool, size_t, size_t>(
        is_priority(c) == 0 ? uint8_t{1} : uint8_t{0}, !sweet, ndv, c);
  };
  constexpr size_t kMaxRankedFdCols = 128;
  if (cand_cols.size() > kMaxRankedFdCols) {
    std::ranges::nth_element(
        cand_cols, cand_cols.begin() + kMaxRankedFdCols,
        [&](size_t l, size_t r) { return col_rank(l) < col_rank(r); });
    cand_cols.resize(kMaxRankedFdCols);
    std::ranges::sort(cand_cols);
  }
  FlatHashMap<uint32_t, uint8_t> covered_pairs;
  FlatHashMap<uint64_t, uint8_t> covered_triples;
  auto pack_triple = [](uint32_t a, uint32_t b, uint32_t c) noexcept {
    if (a > b) {
      std::swap(a, b);
    }
    return (static_cast<uint64_t>(a) << 32U) |
           (static_cast<uint64_t>(b) << 16U) | static_cast<uint64_t>(c);
  };
  if (covered_ext != nullptr) {
    for (const ExtendedStatEntry& entry : *covered_ext) {
      const auto* mc = std::get_if<MultiColStats>(&entry.payload);
      if (mc == nullptr || !mc->has_deps) {
        continue;
      }
      for (const MultiColDep& dep : mc->deps) {
        if (dep.dep_idx >= entry.cols.size()) {
          continue;
        }
        const int det_cnt = std::popcount(dep.det_mask);
        if (det_cnt == 1) {
          const unsigned det_bit =
              static_cast<unsigned>(std::countr_zero(dep.det_mask));
          if (det_bit >= entry.cols.size()) {
            continue;
          }
          const uint32_t det_c = entry.cols[det_bit];
          const uint32_t dep_c = entry.cols[dep.dep_idx];
          covered_pairs.emplace((det_c << 16) | dep_c, uint8_t{1});
        } else if (det_cnt == 2) {
          uint16_t mask = dep.det_mask;
          const unsigned b0 = static_cast<unsigned>(std::countr_zero(mask));
          mask &= static_cast<uint16_t>(mask - 1U);
          const unsigned b1 = static_cast<unsigned>(std::countr_zero(mask));
          if (b0 < entry.cols.size() && b1 < entry.cols.size()) {
            covered_triples.emplace(pack_triple(entry.cols[b0], entry.cols[b1],
                                                entry.cols[dep.dep_idx]),
                                    uint8_t{1});
          }
        }
      }
    }
  }
  struct CandidatePair {
    uint16_t ai{0};
    uint16_t bi{0};
    uint8_t prio_sum{0};
    bool det_sweet{false};
    double ndv_ratio{0.0};
  };
  std::vector<CandidatePair> cand_pairs;
  for (size_t ai = 0; ai < cand_cols.size(); ++ai) {
    const size_t a = cand_cols[ai];
    const Column& ca = schema.GetColumn(a);
    // Declared single-column PK / UNIQUE NOT NULL determinants are handled
    // directly by schema key properties.
    if (ca.GetConstraint().ctype == Constraint::kPrimaryKey ||
        (ca.GetConstraint().ctype == Constraint::kUnique && ca.IsNotNull())) {
      continue;
    }
    const size_t ndv_a = cols[a].Distinct();
    // High-NDV determinants on unsampled-incomplete scans are almost all
    // singletons and produce spurious 1.0 FDs.
    if (!exact_full_scan && Dbl(ndv_a) > 0.9 * Dbl(pop_rows)) {
      continue;
    }
    const bool det_sweet = ndv_a >= 2 && ndv_a <= half_pop;
    const uint8_t pa = is_priority(a);
    for (size_t bi = 0; bi < cand_cols.size(); ++bi) {
      if (ai == bi) {
        continue;
      }
      const size_t b = cand_cols[bi];
      const size_t ndv_b = cols[b].Distinct();
      // Allow small HLL tolerance for near-bijections on sampled columns.
      if (ndv_b > ndv_a + (ndv_a / 10) + 1) {
        continue;
      }
      if (!covered_pairs.empty() &&
          covered_pairs.contains((static_cast<uint32_t>(a) << 16) |
                                 static_cast<uint32_t>(b))) {
        continue;
      }
      cand_pairs.push_back(CandidatePair{
          .ai = static_cast<uint16_t>(ai),
          .bi = static_cast<uint16_t>(bi),
          .prio_sum = static_cast<uint8_t>(pa + is_priority(b)),
          .det_sweet = det_sweet,
          .ndv_ratio = Dbl(ndv_b) / Dbl(std::max<size_t>(ndv_a, 1)),
      });
    }
  }
  if (cand_pairs.empty() && cand_cols.size() < 3) {
    return nullptr;
  }
  constexpr size_t kMaxFdPairChecks = 4096;
  const auto pair_less = [&](const CandidatePair& l, const CandidatePair& r) {
    if (l.prio_sum != r.prio_sum) {
      return l.prio_sum > r.prio_sum;
    }
    if (l.det_sweet != r.det_sweet) {
      return l.det_sweet;
    }
    if (l.ndv_ratio != r.ndv_ratio) {
      return l.ndv_ratio < r.ndv_ratio;
    }
    if (cand_cols[l.ai] != cand_cols[r.ai]) {
      return cand_cols[l.ai] < cand_cols[r.ai];
    }
    return cand_cols[l.bi] < cand_cols[r.bi];
  };
  if (cand_pairs.size() > kMaxFdPairChecks) {
    std::ranges::nth_element(cand_pairs, cand_pairs.begin() + kMaxFdPairChecks,
                             pair_less);
    cand_pairs.resize(kMaxFdPairChecks);
    std::ranges::sort(cand_pairs, pair_less);
  }
  std::vector<uint8_t> hashed(cand_cols.size(), 0);
  std::vector<std::vector<uint64_t>> hashes(cand_cols.size());
  std::vector<std::vector<uint8_t>> is_null(cand_cols.size());
  std::vector<uint8_t> col_has_trunc(cand_cols.size(), 0);
  const bool any_cell_trunc = sample->HasAnyCellTruncated();
  auto ensure_hashed = [&](size_t ci) {
    if (hashed[ci] != 0) {
      return;
    }
    hashed[ci] = 1;
    hashes[ci].assign(nrows, 0);
    is_null[ci].assign(nrows, 1);
    const size_t c = cand_cols[ci];
    const Collation coll = CollationOf(cols[c].CollationId());
    for (size_t r = 0; r < nrows; ++r) {
      if (any_cell_trunc && sample->IsCellTruncated(r, c, cols.size())) {
        col_has_trunc[ci] = 1;
        continue;
      }
      const Row& row = sample->rows[r];
      if (c < row.Count() && !row[c].IsNull()) {
        is_null[ci][r] = 0;
        hashes[ci][r] = HashFullValue(row[c], coll);
      }
    }
  };
  for (const CandidatePair& cp : cand_pairs) {
    ensure_hashed(cp.ai);
    ensure_hashed(cp.bi);
  }
  std::vector<stats::FunctionalDependencyStat> detected;
  FlatHashMap<uint32_t, double> single_fd_deg;
  std::vector<std::pair<uint64_t, uint64_t>> pairs;
  pairs.reserve(nrows);
  FlatHashMap<uint64_t, uint32_t> b_freq;
  b_freq.reserve(std::min<size_t>(nrows, 512));
  for (const CandidatePair& cp : cand_pairs) {
    const size_t ai = cp.ai;
    const size_t bi = cp.bi;
    const size_t a = cand_cols[ai];
    const size_t b = cand_cols[bi];
    pairs.clear();
    b_freq.clear();
    uint32_t max_b_count = 0;
    for (size_t r = 0; r < nrows; ++r) {
      if (is_null[ai][r] != 0 || is_null[bi][r] != 0) {
        continue;
      }
      const uint64_t hb = hashes[bi][r];
      pairs.emplace_back(hashes[ai][r], hb);
      if (auto it = b_freq.find(hb); it != b_freq.end()) {
        ++it->second;
        max_b_count = std::max(max_b_count, it->second);
      } else {
        b_freq.emplace(hb, 1U);
        max_b_count = std::max(max_b_count, 1U);
      }
    }
    const size_t valid_rows = pairs.size();
    if (valid_rows < 32 || b_freq.size() < 2) {
      continue;
    }
    const double max_b_freq = Dbl(max_b_count) / Dbl(valid_rows);
    if (max_b_freq + 0.1 >= 1.0) {
      continue;
    }
    std::ranges::sort(pairs);
    size_t sample_ndv = 0;
    size_t multi_groups = 0;
    size_t supporting_rows = 0;
    size_t num = 0;
    size_t den = 0;
    for (size_t i = 0; i < valid_rows;) {
      size_t j = i + 1;
      while (j < valid_rows && pairs[j].first == pairs[i].first) {
        ++j;
      }
      ++sample_ndv;
      const size_t g = j - i;
      // Singletons carry zero evidence of a functional dependency.
      if (g >= 2) {
        ++multi_groups;
        supporting_rows += g;
        size_t max_c = 1;
        size_t run = 1;
        for (size_t k = i + 1; k < j; ++k) {
          if (pairs[k].second == pairs[k - 1].second) {
            ++run;
            max_c = std::max(max_c, run);
          } else {
            run = 1;
          }
        }
        num += max_c - 1;
        den += g - 1;
      }
      i = j;
    }
    if (Dbl(sample_ndv) > 0.8 * Dbl(valid_rows) || multi_groups < 2 ||
        supporting_rows < 32 || supporting_rows * 4 < valid_rows || den == 0) {
      continue;
    }
    const double degree = Dbl(num) / Dbl(den);
    if (degree >= 0.90 && degree > max_b_freq + 0.1) {
      const double clamped = std::clamp(degree, 0.0, 1.0);
      single_fd_deg.emplace(
          (static_cast<uint32_t>(a) << 16U) | static_cast<uint32_t>(b),
          clamped);
      detected.push_back(stats::FunctionalDependencyStat{
          .determinant_cols = {a},
          .dependent_col = b,
          .degree = clamped,
          .support_rows = static_cast<uint32_t>(std::clamp<size_t>(
              supporting_rows, 1, std::numeric_limits<uint32_t>::max())),
          .exact_full_scan = exact_full_scan && col_has_trunc[ai] == 0 &&
                             col_has_trunc[bi] == 0,
      });
    }
  }
  // Bounded 2-column LHS FD detection `(a, b) -> c` over `row_sample_`.
  if (cand_cols.size() >= 3) {
    constexpr size_t kMax2ColFdLhsCols = 24;
    constexpr size_t kMax2ColFdRhsCols = 32;
    constexpr size_t kMax2ColFdTripleChecks = 512;
    constexpr size_t kMaxAuto2ColFds = 128;
    std::vector<size_t> lhs_pool;
    std::vector<size_t> rhs_pool;
    lhs_pool.reserve(cand_cols.size());
    rhs_pool.reserve(cand_cols.size());
    for (size_t ci = 0; ci < cand_cols.size(); ++ci) {
      const size_t c = cand_cols[ci];
      const Column& col = schema.GetColumn(c);
      const size_t ndv = cols[c].Distinct();
      rhs_pool.push_back(ci);
      if (col.GetConstraint().ctype == Constraint::kPrimaryKey ||
          (col.GetConstraint().ctype == Constraint::kUnique &&
           col.IsNotNull())) {
        continue;
      }
      if (ndv < 2 || Dbl(ndv) > 0.5 * Dbl(pop_rows)) {
        continue;
      }
      lhs_pool.push_back(ci);
    }
    const auto pool_less = [&](size_t l, size_t r) {
      return col_rank(cand_cols[l]) < col_rank(cand_cols[r]);
    };
    if (lhs_pool.size() > kMax2ColFdLhsCols) {
      std::ranges::nth_element(lhs_pool, lhs_pool.begin() + kMax2ColFdLhsCols,
                               pool_less);
      lhs_pool.resize(kMax2ColFdLhsCols);
    }
    std::ranges::sort(lhs_pool);
    if (rhs_pool.size() > kMax2ColFdRhsCols) {
      std::ranges::nth_element(rhs_pool, rhs_pool.begin() + kMax2ColFdRhsCols,
                               pool_less);
      rhs_pool.resize(kMax2ColFdRhsCols);
    }
    std::ranges::sort(rhs_pool);

    auto has_single_fd = [&](size_t det, size_t dep, double min_deg) noexcept {
      const auto it = single_fd_deg.find((static_cast<uint32_t>(det) << 16U) |
                                         static_cast<uint32_t>(dep));
      return it != single_fd_deg.end() && it->second >= min_deg;
    };
    struct CandidateTriple {
      uint16_t ai{0};
      uint16_t bi{0};
      uint16_t ci{0};
      uint8_t prio_sum{0};
      bool det_sweet{false};
      double ndv_ratio{0.0};
    };
    std::vector<CandidateTriple> cand_triples;
    for (size_t li = 0; li < lhs_pool.size(); ++li) {
      const size_t ai = lhs_pool[li];
      const size_t a = cand_cols[ai];
      const size_t ndv_a = cols[a].Distinct();
      const uint8_t pa = is_priority(a);
      for (size_t lj = li + 1; lj < lhs_pool.size(); ++lj) {
        const size_t bi = lhs_pool[lj];
        const size_t b = cand_cols[bi];
        if (has_single_fd(a, b, 0.95) || has_single_fd(b, a, 0.95)) {
          continue;
        }
        const size_t ndv_b = cols[b].Distinct();
        const double prod_ab = Dbl(ndv_a) * Dbl(ndv_b);
        const double lhs_cap = std::min(Dbl(pop_rows), prod_ab);
        const bool det_sweet = prod_ab <= Dbl(pop_rows) * 0.5;
        const uint8_t pab = static_cast<uint8_t>(pa + is_priority(b));
        for (const size_t ci : rhs_pool) {
          if (ci == ai || ci == bi) {
            continue;
          }
          const size_t c = cand_cols[ci];
          if (has_single_fd(a, c, 0.90) || has_single_fd(b, c, 0.90)) {
            continue;
          }
          if (!covered_triples.empty() &&
              covered_triples.contains(pack_triple(static_cast<uint32_t>(a),
                                                   static_cast<uint32_t>(b),
                                                   static_cast<uint32_t>(c)))) {
            continue;
          }
          const size_t ndv_c = cols[c].Distinct();
          if (Dbl(ndv_c) > (lhs_cap * 1.15) + 1.0) {
            continue;
          }
          cand_triples.push_back(CandidateTriple{
              .ai = static_cast<uint16_t>(ai),
              .bi = static_cast<uint16_t>(bi),
              .ci = static_cast<uint16_t>(ci),
              .prio_sum = static_cast<uint8_t>(pab + is_priority(c)),
              .det_sweet = det_sweet,
              .ndv_ratio = Dbl(ndv_c) / std::max(1.0, lhs_cap),
          });
        }
      }
    }
    const auto triple_less = [&](const CandidateTriple& l,
                                 const CandidateTriple& r) {
      if (l.prio_sum != r.prio_sum) {
        return l.prio_sum > r.prio_sum;
      }
      if (l.det_sweet != r.det_sweet) {
        return l.det_sweet;
      }
      if (l.ndv_ratio != r.ndv_ratio) {
        return l.ndv_ratio < r.ndv_ratio;
      }
      if (cand_cols[l.ai] != cand_cols[r.ai]) {
        return cand_cols[l.ai] < cand_cols[r.ai];
      }
      if (cand_cols[l.bi] != cand_cols[r.bi]) {
        return cand_cols[l.bi] < cand_cols[r.bi];
      }
      return cand_cols[l.ci] < cand_cols[r.ci];
    };
    if (cand_triples.size() > kMax2ColFdTripleChecks) {
      std::ranges::nth_element(cand_triples,
                               cand_triples.begin() + kMax2ColFdTripleChecks,
                               triple_less);
      cand_triples.resize(kMax2ColFdTripleChecks);
      std::ranges::sort(cand_triples, triple_less);
    }
    auto eval_1col_degree = [&](size_t det_i, size_t dep_i,
                                size_t other_i) -> double {
      pairs.clear();
      for (size_t r = 0; r < nrows; ++r) {
        if (is_null[det_i][r] != 0 || is_null[dep_i][r] != 0 ||
            is_null[other_i][r] != 0) {
          continue;
        }
        pairs.emplace_back(hashes[det_i][r], hashes[dep_i][r]);
      }
      if (pairs.size() < 32) {
        return 0.0;
      }
      std::ranges::sort(pairs);
      size_t num = 0;
      size_t den = 0;
      for (size_t i = 0; i < pairs.size();) {
        size_t j = i + 1;
        while (j < pairs.size() && pairs[j].first == pairs[i].first) {
          ++j;
        }
        const size_t g = j - i;
        if (g >= 2) {
          size_t max_c = 1;
          size_t run = 1;
          for (size_t k = i + 1; k < j; ++k) {
            if (pairs[k].second == pairs[k - 1].second) {
              ++run;
              max_c = std::max(max_c, run);
            } else {
              run = 1;
            }
          }
          num += max_c - 1;
          den += g - 1;
        }
        i = j;
      }
      return den > 0 ? Dbl(num) / Dbl(den) : 0.0;
    };
    size_t added_2col = 0;
    for (const CandidateTriple& ct : cand_triples) {
      if (added_2col >= kMaxAuto2ColFds) {
        break;
      }
      const size_t ai = ct.ai;
      const size_t bi = ct.bi;
      const size_t ci = ct.ci;
      ensure_hashed(ai);
      ensure_hashed(bi);
      ensure_hashed(ci);
      pairs.clear();
      b_freq.clear();
      uint32_t max_c_count = 0;
      for (size_t r = 0; r < nrows; ++r) {
        if (is_null[ai][r] != 0 || is_null[bi][r] != 0 || is_null[ci][r] != 0) {
          continue;
        }
        const uint64_t lhs_h =
            SplitMix64Finalizer(HashCombine64(hashes[ai][r], hashes[bi][r]));
        const uint64_t hc = hashes[ci][r];
        pairs.emplace_back(lhs_h, hc);
        if (auto it = b_freq.find(hc); it != b_freq.end()) {
          ++it->second;
          max_c_count = std::max(max_c_count, it->second);
        } else {
          b_freq.emplace(hc, 1U);
          max_c_count = std::max(max_c_count, 1U);
        }
      }
      const size_t valid_rows = pairs.size();
      if (valid_rows < 32 || b_freq.size() < 2) {
        continue;
      }
      const double max_c_freq = Dbl(max_c_count) / Dbl(valid_rows);
      if (max_c_freq + 0.15 >= 1.0) {
        continue;
      }
      std::ranges::sort(pairs);
      size_t sample_ndv = 0;
      size_t multi_groups = 0;
      size_t supporting_rows = 0;
      size_t num = 0;
      size_t den = 0;
      for (size_t i = 0; i < valid_rows;) {
        size_t j = i + 1;
        while (j < valid_rows && pairs[j].first == pairs[i].first) {
          ++j;
        }
        ++sample_ndv;
        const size_t g = j - i;
        if (g >= 2) {
          ++multi_groups;
          supporting_rows += g;
          size_t max_c = 1;
          size_t run = 1;
          for (size_t k = i + 1; k < j; ++k) {
            if (pairs[k].second == pairs[k - 1].second) {
              ++run;
              max_c = std::max(max_c, run);
            } else {
              run = 1;
            }
          }
          num += max_c - 1;
          den += g - 1;
        }
        i = j;
      }
      if (Dbl(sample_ndv) > 0.70 * Dbl(valid_rows) || multi_groups < 4 ||
          supporting_rows < 32 || supporting_rows * 4 < valid_rows ||
          den == 0) {
        continue;
      }
      const double degree = Dbl(num) / Dbl(den);
      if (degree < 0.95 || degree <= max_c_freq + 0.15) {
        continue;
      }
      // Require genuine lift over both individual 1-column determinants to
      // avoid noise-amplified near-1-column FDs.
      const double deg_ac = eval_1col_degree(ai, ci, bi);
      const double deg_bc = eval_1col_degree(bi, ci, ai);
      if (degree < std::max(deg_ac, deg_bc) + 0.10) {
        continue;
      }
      const size_t a = cand_cols[ai];
      const size_t b = cand_cols[bi];
      const size_t c = cand_cols[ci];
      detected.push_back(stats::FunctionalDependencyStat{
          .determinant_cols =
              a < b ? std::vector<size_t>{a, b} : std::vector<size_t>{b, a},
          .dependent_col = c,
          .degree = std::clamp(degree, 0.0, 1.0),
          .support_rows = static_cast<uint32_t>(std::clamp<size_t>(
              supporting_rows, 1, std::numeric_limits<uint32_t>::max())),
          .exact_full_scan = exact_full_scan && col_has_trunc[ai] == 0 &&
                             col_has_trunc[bi] == 0 && col_has_trunc[ci] == 0,
      });
      ++added_2col;
    }
  }
  if (detected.empty()) {
    return nullptr;
  }
  std::ranges::sort(detected, [](const auto& l, const auto& r) {
    if (l.degree != r.degree) {
      return l.degree > r.degree;
    }
    if (l.determinant_cols.size() != r.determinant_cols.size()) {
      return l.determinant_cols.size() < r.determinant_cols.size();
    }
    if (l.determinant_cols != r.determinant_cols) {
      return l.determinant_cols < r.determinant_cols;
    }
    return l.dependent_col < r.dependent_col;
  });
  if (detected.size() > kMaxFunctionalDeps) {
    detected.resize(kMaxFunctionalDeps);
  }
  return std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
      std::move(detected));
}
}  // namespace

uint64_t TableStatistics::FullScanCountForTesting() noexcept {
  return g_stats_full_scan_count.load(std::memory_order_relaxed);
}

namespace {

struct CompositeIndexPrefixSpec {
  size_t index_offset{0};
  std::vector<slot_t> keys;
  std::vector<uint8_t> collations;
  size_t hll_base{0};  // Offset for prefix lengths 2..keys.size().
};

std::vector<bool> ComputeEnforcedUniqueSingleCols(const Table& target) {
  const Schema& schema = target.GetSchema();
  const size_t col_count = schema.ColumnCount();
  std::vector<bool> unique_col(col_count, false);
  for (size_t i = 0; i < target.IndexCount(); ++i) {
    const Index& idx = target.GetIndex(i);
    if (!idx.IsUnique() || idx.sc_.key_.size() != 1) {
      continue;
    }
    const slot_t c = idx.sc_.key_[0];
    if (c >= col_count) {
      continue;
    }
    const tinylamb::Column& col = schema.GetColumn(c);
    if (col.IsVector() || col.Type() == ValueType::kDouble ||
        col.Type() == ValueType::kNull) {
      continue;
    }
    if (idx.sc_.KeyCollation(0) == CollationOf(col.GetCollation())) {
      unique_col[c] = true;
    }
  }
  return unique_col;
}

uint64_t EstimatePrefixNdvFromSample(const RowSampleData& sample,
                                     size_t col_count,
                                     std::span<const slot_t> keys,
                                     std::span<const uint8_t> collations,
                                     size_t prefix_len, uint64_t row_count) {
  if (sample.rows.empty() || prefix_len == 0 || row_count == 0) {
    return 0;
  }
  for (size_t k = 0; k < prefix_len; ++k) {
    if (keys[k] >= col_count || sample.IsColumnElided(keys[k])) {
      return 0;
    }
  }
  const bool any_trunc = sample.HasAnyCellTruncated();
  std::vector<uint64_t> hashes;
  hashes.reserve(sample.rows.size());
  for (size_t r = 0; r < sample.rows.size(); ++r) {
    const Row& row = sample.rows[r];
    if (row.Count() != col_count) {
      return 0;
    }
    bool skip = false;
    uint64_t h = kMultiColTupleHashSeed;
    for (size_t k = 0; k < prefix_len; ++k) {
      const slot_t c = keys[k];
      if (any_trunc && sample.IsCellTruncated(r, c, col_count)) {
        skip = true;
        break;
      }
      const uint64_t ch =
          row[c].IsNull()
              ? 0x9E3779B97F4A7C15ULL
              : StatsHashValueV9(row[c], collations[k], kMultiColTupleHashSeed);
      h = HashCombine64(h, ch);
    }
    if (!skip) {
      hashes.push_back(SplitMix64Finalizer(h));
    }
  }
  if (hashes.empty()) {
    return 0;
  }
  std::ranges::sort(hashes);
  size_t distinct = 0;
  size_t singletons = 0;
  size_t repeats = 0;
  for (size_t i = 0; i < hashes.size();) {
    size_t j = i + 1;
    while (j < hashes.size() && hashes[j] == hashes[i]) {
      ++j;
    }
    ++distinct;
    if (j - i == 1) {
      ++singletons;
    } else {
      ++repeats;
    }
    i = j;
  }
  if (hashes.size() >= row_count) {
    return std::min<uint64_t>(distinct, row_count);
  }
  const double pop_scale = Dbl(row_count) / Dbl(hashes.size());
  return U64(EstimateBlockSampledGeeNdv(
      hashes.size(), static_cast<size_t>(row_count), pop_scale, distinct,
      hashes.size(), distinct, singletons, repeats));
}

double SpearmanAbsFromRanks(std::span<const size_t> phys_ranks) noexcept {
  const size_t n = phys_ranks.size();
  if (n < 2) {
    return 1.0;
  }
  long double sum_d2 = 0.0L;
  for (size_t i = 0; i < n; ++i) {
    const long double diff =
        static_cast<long double>(i) - static_cast<long double>(phys_ranks[i]);
    sum_d2 += diff * diff;
  }
  const long double dn = static_cast<long double>(n);
  const long double denom = dn * ((dn * dn) - 1.0L);
  if (!(denom > 0.0L)) {
    return 1.0;
  }
  const long double rho = 1.0L - ((6.0L * sum_d2) / denom);
  return std::isfinite(rho)
             ? std::clamp(std::fabs(static_cast<double>(rho)), 0.0, 1.0)
             : 0.0;
}

double ComputeIndexClusteringFactor(
    Transaction& txn, const Index& idx, const RowSampleData* row_sample,
    size_t col_count, uint64_t row_count,
    const FlatHashMap<page_id_t, uint32_t>& page_order) {
  if (row_count <= 1 || idx.sc_.key_.empty()) {
    return 1.0;
  }
  // Primary zero-I/O path: compute exact composite-key Spearman |rho| over the
  // physical-order uniform row sample (works for both heap and TLCS tables).
  if (row_sample != nullptr && row_sample->rows.size() >= 2) {
    bool all_cols_ok = true;
    for (const slot_t kc : idx.sc_.key_) {
      if (kc >= col_count || row_sample->IsColumnElided(kc)) {
        all_cols_ok = false;
        break;
      }
    }
    if (all_cols_ok) {
      const bool any_trunc = row_sample->HasAnyCellTruncated();
      std::vector<std::pair<std::string, size_t>> keyed;
      keyed.reserve(row_sample->rows.size());
      bool width_ok = true;
      for (size_t r = 0; r < row_sample->rows.size(); ++r) {
        const Row& row = row_sample->rows[r];
        if (row.Count() < col_count) {
          width_ok = false;
          break;
        }
        bool row_trunc = false;
        if (any_trunc) {
          for (const slot_t kc : idx.sc_.key_) {
            if (row_sample->IsCellTruncated(r, kc, col_count)) {
              row_trunc = true;
              break;
            }
          }
        }
        if (row_trunc) {
          continue;
        }
        keyed.emplace_back(idx.GenerateKey(row), keyed.size());
      }
      if (width_ok && keyed.size() >= 2 &&
          keyed.size() * 2 >= row_sample->rows.size()) {
        std::ranges::sort(keyed);
        std::vector<size_t> phys_ranks;
        phys_ranks.reserve(keyed.size());
        for (const auto& [k, pr] : keyed) {
          phys_ranks.push_back(pr);
        }
        return SpearmanAbsFromRanks(phys_ranks);
      }
    }
  }
  // Bounded fallback walk on the LSM index when key columns were elided or
  // truncated in `row_sample` (e.g. wide VARCHAR keys > 256 B).
  constexpr size_t kMaxDirectClusterWalkEntries = 4096;
  LsmIndex lsm(idx.Root());
  LsmIndexIterator it = lsm.Begin(txn);
  std::vector<uint64_t> phys_keys;
  phys_keys.reserve(std::min<size_t>(static_cast<size_t>(row_count),
                                     kMaxDirectClusterWalkEntries));
  for (size_t walked = 0; walked < kMaxDirectClusterWalkEntries && it.IsValid();
       ++walked, ++it) {
    RowPosition pos;
    bool got_pos = false;
    if (!idx.StoresSingleValue()) {
      const std::string_view kv = it.KeyView();
      if (kv.size() >= 1 + RowPosition::Size() &&
          static_cast<uint8_t>(kv[kv.size() - 1 - RowPosition::Size()]) ==
              LsmIndex::kSqlCompositePosTag) {
        got_pos = LsmIndex::DecodeSqlCompositePos(
            kv.substr(kv.size() - 1 - RowPosition::Size()), &pos);
      }
      if (!got_pos) {
        std::string ignored;
        got_pos = LsmIndex::DecodeNonUniqueKey(kv, &ignored, &pos);
      }
    } else {
      const std::string_view val =
          it.HasCachedEntry() ? it.CachedValue(it.idx_) : std::string_view{};
      std::string owned;
      std::string_view raw = val;
      if (raw.empty()) {
        owned = it.Value();
        raw = owned;
      }
      if (raw.size() >= RowPosition::Size()) {
        pos.Deserialize(raw.data());
        got_pos = true;
      }
    }
    if (!got_pos) {
      continue;
    }
    uint64_t pseq = pos.page_id;
    if (const auto pit = page_order.find(pos.page_id);
        pit != page_order.end()) {
      pseq = pit->second;
    }
    phys_keys.push_back((pseq << 16U) | static_cast<uint64_t>(pos.slot));
  }
  if (phys_keys.size() < 2) {
    return 1.0;
  }
  std::vector<size_t> by_phys(phys_keys.size());
  std::iota(by_phys.begin(), by_phys.end(), size_t{0});
  std::ranges::stable_sort(
      by_phys, [&](size_t a, size_t b) { return phys_keys[a] < phys_keys[b]; });
  std::vector<size_t> phys_ranks(phys_keys.size());
  for (size_t rank = 0; rank < by_phys.size(); ++rank) {
    phys_ranks[by_phys[rank]] = rank;
  }
  return SpearmanAbsFromRanks(phys_ranks);
}

Status PopulatePhysicalIndexAndSynopsisStats(
    Transaction& txn, const Table& target,
    const std::vector<Table::ScanMorsel>* prebuilt_morsels,
    const std::vector<CompositeIndexPrefixSpec>* prefix_specs,
    const std::vector<HllSketch>* prefix_hlls, bool block_sampled,
    double block_scale, uint64_t row_count, uint64_t layout_generation,
    const RowSampleData* row_sample, std::vector<ColumnStats>* cols,
    std::optional<PhysicalTableStats>* phys_out,
    std::vector<IndexStats>* indexes_out) {
  const size_t col_count = cols->size();
  PageManager* pm = txn.GetPageManager();
  PhysicalTableStats phys;
  bool has_non_stub_rows = false;
  FlatHashMap<page_id_t, uint32_t> page_order;
  uint32_t next_page_seq = 0;
  auto inspect_pid = [&](page_id_t pid) {
    if (pid == 0 || pm == nullptr) {
      return;
    }
    page_order.try_emplace(pid, next_page_seq++);
    if (pm->IsPageEvicted(pid)) {
      ++phys.heap_page_count;
      ++phys.cold_page_count;
      has_non_stub_rows = true;
      return;
    }
    auto pr = pm->GetPage(pid, /*read_only=*/true);
    if (pr.HasValue() && pr.Value()->Type() == PageType::kRowPage) {
      const RowPage& rp = pr.Value()->body.row_page;
      if (rp.IsColumnarStub()) {
        ++phys.stub_page_count;
      } else {
        ++phys.heap_page_count;
        if (rp.RowCount() > 0) {
          has_non_stub_rows = true;
        }
      }
      return;
    }
    ++phys.heap_page_count;
    has_non_stub_rows = true;
  };
  bool inspected_chain = false;
  if (prebuilt_morsels != nullptr) {
    inspected_chain = true;
    for (const auto& m : *prebuilt_morsels) {
      for (const page_id_t pid : m) {
        inspect_pid(pid);
      }
    }
  } else if (auto dir = target.GetCleanPageDirectory();
             dir != nullptr && layout_generation != 0 &&
             dir->layout_generation == layout_generation &&
             dir->first_pid == target.FirstPageId()) {
    inspected_chain = true;
    for (const page_id_t pid : dir->page_ids) {
      inspect_pid(pid);
    }
  } else {
    Status ms = Status::kSuccess;
    const auto morsels = target.BuildScanMorsels(txn, 64, &ms);
    if (ms.ok()) {
      inspected_chain = true;
      for (const auto& m : morsels) {
        for (const page_id_t pid : m) {
          inspect_pid(pid);
        }
      }
    } else {
      has_non_stub_rows = true;
    }
  }
  if (!inspected_chain || pm == nullptr) {
    has_non_stub_rows = true;
  }
  phys.heap_bytes =
      phys.heap_page_count > std::numeric_limits<uint64_t>::max() / kPageSize
          ? std::numeric_limits<uint64_t>::max()
          : phys.heap_page_count * static_cast<uint64_t>(kPageSize);

  const auto tlcs_file = target.GetBackingTlcsStore();
  if (tlcs_file != nullptr &&
      tlcs_file->FirstPageId() == target.FirstPageId()) {
    phys.tlcs_compressed_bytes = tlcs_file->FileSize();
    phys.tlcs_block_count = tlcs_file->BlockCount();
    long double est_uncomp = 0.0L;
    for (const ColumnStats& cs : *cols) {
      est_uncomp += static_cast<long double>(cs.NonNullCount()) *
                    static_cast<long double>(cs.AvgWidthBytes());
    }
    if (row_count > 0 && tlcs_file->TotalRows() < row_count) {
      est_uncomp *= static_cast<long double>(tlcs_file->TotalRows()) /
                    static_cast<long double>(row_count);
    }
    phys.tlcs_uncompressed_bytes = U64(SafeRoundToSize(est_uncomp));

    std::vector<uint64_t> col_comp(col_count, 0);
    bool dir_ok = true;
    const uint32_t ngroups = tlcs_file->DirGroupCount();
    for (uint32_t g = 0; g < ngroups; ++g) {
      auto dg_or = tlcs_file->GetDirGroup(g);
      if (!dg_or.HasValue()) {
        if (layout_generation != 0 &&
            tlcs_file->LayoutGeneration() == layout_generation) {
          return dg_or.GetStatus();
        }
        dir_ok = false;
        break;
      }
      const auto& dg = *dg_or.Value();
      for (const auto& blk : dg.blocks) {
        const size_t nc = std::min(col_count, blk.columns.size());
        for (size_t c = 0; c < nc; ++c) {
          const auto& cm = blk.columns[c];
          col_comp[c] += cm.nulls_size + cm.data_size + cm.aux_size;
        }
      }
    }
    if (dir_ok) {
      for (size_t c = 0; c < col_count; ++c) {
        (*cols)[c].SetCompressedBytes(col_comp[c]);
      }
    }

    const bool full_tlcs_coverage =
        !block_sampled && layout_generation != 0 &&
        !target.RowsRewrittenInPlace() && !has_non_stub_rows &&
        tlcs_file->LayoutGeneration() == layout_generation &&
        tlcs_file->TotalRows() == row_count && tlcs_file->HasColumnSynopses() &&
        tlcs_file->ColumnSynopses().size() == col_count;
    if (full_tlcs_coverage) {
      const auto& syns = tlcs_file->ColumnSynopses();
      for (size_t c = 0; c < col_count; ++c) {
        uint8_t sf = kSynopsisHas;
        if (syns[c].is_unique_nonnull) {
          sf |= kSynopsisUniqueNonNull;
        }
        if (syns[c].is_identity_1_to_n) {
          sf |= kSynopsisIdentity1ToN;
        }
        if (syns[c].is_monotonic) {
          sf |= kSynopsisMonotonic;
        }
        (*cols)[c].SetSynopsisFlags(sf);
        if (syns[c].is_unique_nonnull && (*cols)[c].NanCount() <= 1) {
          const ExactLpNorms en =
              ComputeExactUniqueNorms(U64((*cols)[c].NonNullCount()));
          (*cols)[c].SetNormsV9(en.l1, en.l2, en.l4, en.linf, en.raw_l2, true,
                                true);
        }
      }
    } else {
      for (ColumnStats& cs : *cols) {
        cs.SetSynopsisFlags(0);
      }
    }
  } else if (layout_generation == 0 || block_sampled) {
    for (ColumnStats& cs : *cols) {
      cs.SetSynopsisFlags(0);
    }
  }

  // Tighten L_p norms for enforced single-column unique indexes (also covers
  // the TLCS embedded-stats adoption path where StreamingStatsCollector did
  // not see Table::indexes_).
  if (!block_sampled && layout_generation != 0) {
    const std::vector<bool> uniq = ComputeEnforcedUniqueSingleCols(target);
    for (size_t c = 0; c < col_count; ++c) {
      if (uniq[c] && (*cols)[c].NanCount() <= 1) {
        const ExactLpNorms en =
            ComputeExactUniqueNorms(U64((*cols)[c].NonNullCount()));
        (*cols)[c].SetNormsV9(en.l1, en.l2, en.l4, en.linf, en.raw_l2, true,
                              true);
      }
    }
  }

  std::vector<IndexStats> idx_stats;
  idx_stats.reserve(target.IndexCount() + target.SearchIndexCount() +
                    target.VectorIndexCount());
  auto fill_lsm = [&](const Index& idx, IndexStatKind kind,
                      IndexStats* out) -> bool {
    const page_id_t root = idx.Root();
    if (idx.sc_.name_.empty() || idx.sc_.name_.size() > 256 || root == 0 ||
        root == std::numeric_limits<uint64_t>::max()) {
      return false;
    }
    const PageManager::LsmTreeApproxStats approx =
        pm != nullptr ? pm->LsmApproxStats(root)
                      : PageManager::LsmTreeApproxStats{};
    out->index_name = idx.sc_.name_;
    out->kind = kind;
    out->is_unique = (kind == IndexStatKind::kLsm) && idx.IsUnique();
    out->root_pid = root;
    out->entry_count = approx.approximate_entries;
    out->tombstone_count = std::min(approx.tombstone_count, out->entry_count);
    out->live_entries = out->entry_count - out->tombstone_count;
    out->run_count = static_cast<uint32_t>(std::min<size_t>(
        approx.run_count, std::numeric_limits<uint32_t>::max()));
    out->level_count = approx.level_count;
    out->size_bytes = approx.size_bytes;
    return true;
  };
  for (size_t i = 0; i < target.IndexCount(); ++i) {
    const Index& idx = target.GetIndex(i);
    IndexStats is;
    if (!fill_lsm(idx, IndexStatKind::kLsm, &is)) {
      continue;
    }
    const size_t klen = std::min(idx.sc_.key_.size(), kMaxIndexPrefixLen);
    const CompositeIndexPrefixSpec* spec = nullptr;
    if (prefix_specs != nullptr && prefix_hlls != nullptr) {
      for (const auto& ps : *prefix_specs) {
        if (ps.index_offset == i) {
          spec = &ps;
          break;
        }
      }
    }
    std::vector<uint8_t> kcolls;
    kcolls.reserve(klen);
    for (size_t k = 0; k < klen; ++k) {
      kcolls.push_back(static_cast<uint8_t>(idx.sc_.KeyCollation(k)));
    }
    is.prefix_ndv.reserve(klen);
    is.key_cols.reserve(klen);
    bool all_non_null = true;
    bool track_key_cols = true;
    for (size_t k = 0; k < klen; ++k) {
      const slot_t kc = idx.sc_.key_[k];
      if (kc >= col_count) {
        is.prefix_ndv.clear();
        is.key_cols.clear();
        break;
      }
      if ((*cols)[kc].NullCount() > 0) {
        all_non_null = false;
      }
      uint64_t ndv = 0;
      bool has_measured_joint = (k == 0);
      if (k == 0) {
        ndv = U64((*cols)[kc].Distinct());
      } else if (spec != nullptr && k < spec->keys.size()) {
        const HllSketch& hll = (*prefix_hlls)[spec->hll_base + (k - 1)];
        const size_t raw_est = hll.Estimate();
        ndv = (block_sampled && block_scale > 1.0)
                  ? U64(ScaleCount(raw_est, std::sqrt(block_scale)))
                  : U64(raw_est);
        has_measured_joint = (raw_est > 0);
      } else if (row_sample != nullptr) {
        ndv = EstimatePrefixNdvFromSample(*row_sample, col_count, idx.sc_.key_,
                                          kcolls, k + 1, row_count);
        has_measured_joint = (ndv > 0);
      }
      if (idx.IsUnique() && k + 1 == idx.sc_.key_.size() && all_non_null) {
        ndv = row_count;
        has_measured_joint = true;
      }
      const uint64_t floor_ndv = k > 0 ? is.prefix_ndv[k - 1] : 0ULL;
      const uint64_t col_ndv =
          std::min<uint64_t>(U64((*cols)[kc].Distinct()), row_count);
      ndv = std::clamp<uint64_t>(std::max(ndv, col_ndv), floor_ndv, row_count);
      is.prefix_ndv.push_back(ndv);
      if (track_key_cols && has_measured_joint && !(*cols)[kc].Unmeasured() &&
          kcolls[k] == (*cols)[kc].CollationId()) {
        is.key_cols.push_back(kc);
      } else {
        track_key_cols = false;
      }
    }
    is.has_clustering_stats = true;
    is.leaf_page_count =
        pm != nullptr ? LsmIndex(idx.Root()).EstimateLeafPages(*pm) : 0;
    is.clustering_factor_val = ComputeIndexClusteringFactor(
        txn, idx, row_sample, col_count, row_count, page_order);
    idx_stats.push_back(std::move(is));
  }
  for (size_t i = 0; i < target.SearchIndexCount(); ++i) {
    IndexStats is;
    if (fill_lsm(target.GetSearchIndex(i), IndexStatKind::kBigramSearch, &is)) {
      idx_stats.push_back(std::move(is));
    }
  }
  for (size_t i = 0; i < target.VectorIndexCount(); ++i) {
    const VectorIndexEntry& ve = target.GetVectorIndex(i);
    if (ve.sc.name_.empty() || ve.sc.name_.size() > 256) {
      continue;
    }
    IndexStats is;
    is.index_name = ve.sc.name_;
    is.kind = IndexStatKind::kHnsw;
    is.root_pid = 0;
    if (ve.graph != nullptr) {
      is.entry_count = ve.graph->NodeCount();
      is.live_entries = is.entry_count;
      if (is.entry_count > 0) {
        is.level_count = static_cast<uint16_t>(std::min<uint64_t>(
            static_cast<uint64_t>(ve.graph->MaxLevel()) + 1ULL,
            std::numeric_limits<uint16_t>::max()));
      }
      is.size_bytes = ve.graph->TrackedMemoryBytes();
    }
    idx_stats.push_back(std::move(is));
  }
  std::ranges::stable_sort(idx_stats, {}, &IndexStats::index_name);
  const auto dup = std::ranges::unique(idx_stats, {}, &IndexStats::index_name);
  idx_stats.erase(dup.begin(), dup.end());
  if (idx_stats.size() > kMaxIndexStatsCount) {
    idx_stats.resize(kMaxIndexStatsCount);
  }
  *phys_out = phys;
  *indexes_out = std::move(idx_stats);
  return Status::kSuccess;
}

constexpr size_t kMaxAutoCs2Entries = 4;
constexpr size_t kTargetCs2SampleRows = 2048;
constexpr size_t kTargetCs2PayloadBytes = size_t{192} << 10;
constexpr size_t kCs2PerWorkerBudgetBytes = size_t{512} << 10;

struct Cs2Spec {
  std::vector<uint16_t> key_cols;
  std::vector<uint8_t> key_colls;
  std::vector<uint16_t> proj_cols;
  std::vector<uint8_t> proj_is_vec;
  std::vector<StatsColumnSpec> proj_specs;
};

struct Cs2Item {
  uint64_t key_hash{0};
  uint32_t weight{1};
  uint32_t est_bytes{0};
  std::vector<Value> values;
  std::vector<uint8_t> trunc_bits;
};

struct Cs2Collector {
  uint64_t threshold{std::numeric_limits<uint64_t>::max()};
  uint64_t source_nn_rows{0};
  size_t total_est_bytes{0};
  std::vector<Cs2Item> items;

  static uint32_t EstimateItemBytes(const std::vector<Value>& vals) noexcept {
    size_t b = 16;  // key_hash + weight + header overhead.
    for (const Value& v : vals) {
      if (v.IsNull()) {
        b += 2;
      } else if (v.type == ValueType::kVarChar || v.type == ValueType::kBytes) {
        b += 8 + v.value.varchar_value.size();
      } else {
        b += 20;
      }
    }
    return static_cast<uint32_t>(std::min<size_t>(b, size_t{1} << 24));
  }

  void RecomputeBytes() noexcept {
    total_est_bytes = 0;
    for (const Cs2Item& it : items) {
      total_est_bytes = SatAddSize(total_est_bytes, it.est_bytes);
    }
  }

  void Compact(size_t max_rows, size_t max_bytes) {
    if (items.size() <= max_rows && total_est_bytes <= max_bytes) {
      return;
    }
    std::ranges::stable_sort(items, {}, &Cs2Item::key_hash);
    size_t kept_rows = 0;
    size_t kept_bytes = 0;
    size_t lo = 0;
    while (lo < items.size()) {
      const uint64_t h = items[lo].key_hash;
      size_t hi = lo + 1;
      size_t run_bytes = items[lo].est_bytes;
      while (hi < items.size() && items[hi].key_hash == h) {
        run_bytes = SatAddSize(run_bytes, items[hi].est_bytes);
        ++hi;
      }
      const size_t run_rows = hi - lo;
      if (kept_rows + run_rows <= max_rows &&
          SatAddSize(kept_bytes, run_bytes) <= max_bytes) {
        kept_rows += run_rows;
        kept_bytes += run_bytes;
        lo = hi;
        continue;
      }
      break;
    }
    if (lo == items.size()) {
      RecomputeBytes();
      return;
    }
    if (kept_rows > 0) {
      threshold = std::min(threshold, items[lo].key_hash - 1U);
      items.resize(kept_rows);
      RecomputeBytes();
      return;
    }
    // Single smallest key_hash run alone exceeds budget: deterministically
    // subsample within that run and distribute total weight across survivors.
    const uint64_t h_min = items[0].key_hash;
    size_t hi = 1;
    uint64_t total_w = items[0].weight;
    while (hi < items.size() && items[hi].key_hash == h_min) {
      total_w += items[hi].weight;
      ++hi;
    }
    size_t keep = 0;
    size_t acc_b = 0;
    for (size_t i = 0; i < hi && keep < max_rows; ++i) {
      if (SatAddSize(acc_b, items[i].est_bytes) > max_bytes) {
        break;
      }
      acc_b += items[i].est_bytes;
      ++keep;
    }
    if (keep == 0 ||
        (total_w + keep - 1U) / keep > std::numeric_limits<uint32_t>::max()) {
      if (h_min > 0) {
        threshold = std::min(threshold, h_min - 1U);
      }
      items.clear();
      total_est_bytes = 0;
      return;
    }
    threshold = std::min(threshold, h_min);
    const uint64_t base_w = total_w / keep;
    const uint64_t rem = total_w % keep;
    std::vector<Cs2Item> sub;
    sub.reserve(keep);
    size_t sub_bytes = 0;
    for (size_t i = 0; i < keep; ++i) {
      const size_t src_idx = (i * hi) / keep;
      Cs2Item chosen = std::move(items[src_idx]);
      chosen.weight = static_cast<uint32_t>(base_w + (i < rem ? 1U : 0U));
      if (SatAddSize(sub_bytes, chosen.est_bytes) > max_bytes) {
        break;
      }
      sub_bytes += chosen.est_bytes;
      sub.push_back(std::move(chosen));
    }
    if (sub.empty()) {
      if (h_min > 0) {
        threshold = std::min(threshold, h_min - 1U);
      }
      items.clear();
      total_est_bytes = 0;
      return;
    }
    if (sub.size() < keep) {
      const uint64_t k2 = sub.size();
      if ((total_w + k2 - 1U) / k2 > std::numeric_limits<uint32_t>::max()) {
        items.clear();
        total_est_bytes = 0;
        return;
      }
      const uint64_t bw2 = total_w / k2;
      const uint64_t r2 = total_w % k2;
      for (size_t i = 0; i < sub.size(); ++i) {
        sub[i].weight = static_cast<uint32_t>(bw2 + (i < r2 ? 1U : 0U));
      }
    }
    items = std::move(sub);
    RecomputeBytes();
  }

  template <typename GetCellFn>
  void AddRowFn(GetCellFn&& get_cell, const Cs2Spec& spec,
                std::span<const uint8_t> pre_trunc_cols = {}) {
    std::array<Value, kMaxCs2KeyCols> kv{};
    const size_t k = spec.key_cols.size();
    for (size_t i = 0; i < k; ++i) {
      const Value& v = get_cell(spec.key_cols[i]);
      if (v.IsNull() ||
          (v.type == ValueType::kDouble && std::isnan(v.value.double_value))) {
        return;
      }
      kv[i] = v;
    }
    ++source_nn_rows;
    const uint64_t h = ComputeCs2KeyHashV9(std::span<const Value>(kv.data(), k),
                                           spec.key_colls, kCs2HashSeed);
    if (h > threshold) {
      return;
    }
    const size_t pcount = spec.proj_cols.size();
    Cs2Item it;
    it.key_hash = h;
    it.weight = 1;
    it.values.reserve(pcount);
    for (size_t j = 0; j < pcount; ++j) {
      const uint16_t pc = spec.proj_cols[j];
      bool trunc = !pre_trunc_cols.empty() && IsMaskBitSet(pre_trunc_cols, pc);
      Value cv;
      if (!trunc) {
        cv = CompactSampleCell(get_cell(pc), spec.proj_is_vec[j] != 0, &trunc);
        if (!trunc && !cv.IsNull() &&
            (!IsValidStatsValueV9(cv, spec.proj_specs[j], /*allow_nan=*/true) ||
             !ValueWithinCellCap(cv, kMaxCs2CellBytes))) {
          cv = Value{};
          trunc = true;
        }
      }
      if (trunc) {
        if (it.trunc_bits.empty()) {
          it.trunc_bits.assign((pcount + 7U) >> 3U, 0);
        }
        MarkMaskBit(&it.trunc_bits, j);
      }
      it.values.push_back(std::move(cv));
    }
    it.est_bytes = EstimateItemBytes(it.values);
    total_est_bytes = SatAddSize(total_est_bytes, it.est_bytes);
    items.push_back(std::move(it));
    if (items.size() > kTargetCs2SampleRows * 2 ||
        total_est_bytes > kTargetCs2PayloadBytes * 2) {
      Compact(kTargetCs2SampleRows, kTargetCs2PayloadBytes);
    }
  }

  void AddRow(const Row& row, const Cs2Spec& spec) {
    AddRowFn([&](size_t col) -> const Value& { return row[col]; }, spec);
  }

  void Merge(Cs2Collector&& other) {
    source_nn_rows += other.source_nn_rows;
    threshold = std::min(threshold, other.threshold);
    std::erase_if(items,
                  [&](const Cs2Item& it) { return it.key_hash > threshold; });
    size_t add_cnt = 0;
    for (const Cs2Item& it : other.items) {
      if (it.key_hash <= threshold) {
        ++add_cnt;
      }
    }
    if (add_cnt > 0) {
      std::vector<Cs2Item> merged;
      merged.reserve(items.size() + add_cnt);
      for (Cs2Item& it : items) {
        merged.push_back(std::move(it));
      }
      for (Cs2Item& it : other.items) {
        if (it.key_hash <= threshold) {
          merged.push_back(std::move(it));
        }
      }
      items = std::move(merged);
    }
    RecomputeBytes();
    Compact(kTargetCs2SampleRows, kTargetCs2PayloadBytes);
  }

  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return SatAddSize(sizeof(*this) + (items.capacity() * sizeof(Cs2Item)),
                      total_est_bytes);
  }
};

struct CompositeLpSpec {
  std::vector<uint16_t> cols;
  std::vector<uint8_t> collations;
  bool is_unique_no_double{false};
};

bool IsRangeCondLpType(ValueType vt) noexcept {
  return vt == ValueType::kInt64 || vt == ValueType::kDouble ||
         vt == ValueType::kDate || vt == ValueType::kTime ||
         vt == ValueType::kTimestamp || vt == ValueType::kDatetime ||
         vt == ValueType::kNumeric || vt == ValueType::kVarChar;
}

bool IsContinuousRangeCondLpType(ValueType vt) noexcept {
  return vt == ValueType::kDouble || vt == ValueType::kDate ||
         vt == ValueType::kTime || vt == ValueType::kTimestamp ||
         vt == ValueType::kDatetime || vt == ValueType::kNumeric;
}

size_t CondLpRangeThreshold(ValueType vt) noexcept {
  return IsContinuousRangeCondLpType(vt) ? kMaxAutoCondBuckets
                                         : (kMaxAutoCondBuckets * 2);
}

struct CondLpSpec {
  uint16_t key_col{0};
  uint8_t key_coll{0};
  bool key_unique_no_double{false};
  uint16_t cond_col{0};
  uint8_t cond_coll{0};
  bool cond_is_unsigned{false};
  ValueType cond_type{ValueType::kNull};
  // Non-empty => fixed-split range mode (bins 0..range_splits.size()):
  // bin 0: (-inf, splits[0]], bin i: (splits[i-1], splits[i]],
  // last: (splits.back(), +inf).
  std::vector<Value> range_splits;
};

struct CondLpEntryBucket {
  uint64_t cond_hash{0};
  Value cond_val;
  CompactLpCounter counter;
};

struct CondLpRangeBucket {
  bool has_val{false};
  Value min_val;
  Value max_val;
  CompactLpCounter counter;

  CondLpRangeBucket(size_t w, bool u) : counter(w, u) {}
  CondLpRangeBucket(Value lo, Value hi, CompactLpCounter c)
      : has_val(true),
        min_val(std::move(lo)),
        max_val(std::move(hi)),
        counter(std::move(c)) {}
};

struct CondLpCollector {
  CondLpCollector(size_t sketch_width, bool key_unique,
                  std::span<const Value> fixed_splits = {},
                  bool enable_adaptive_range = false,
                  size_t adaptive_trigger = kMaxAutoCondBuckets * 2)
      : width(sketch_width),
        unique(key_unique),
        allow_adaptive_range(enable_adaptive_range && fixed_splits.empty()),
        adaptive_range_trigger(
            std::max<size_t>(kMaxAutoCondBuckets, adaptive_trigger)),
        range_splits(fixed_splits.begin(), fixed_splits.end()),
        null_bucket(sketch_width, key_unique),
        residual_bucket(sketch_width, key_unique) {
    if (!range_splits.empty()) {
      fixed_range_mode = true;
      range_bins.reserve(range_splits.size() + 1);
      for (size_t i = 0; i <= range_splits.size(); ++i) {
        range_bins.emplace_back(sketch_width, key_unique);
      }
    }
  }

  void Add(const Value& cond_val, uint8_t cond_coll, bool cond_is_unsigned,
           uint64_t key_hash) {
    if (cond_val.IsNull()) {
      null_bucket.Add(key_hash);
      return;
    }
    if ((cond_val.type == ValueType::kDouble &&
         std::isnan(cond_val.value.double_value)) ||
        (cond_val.type == ValueType::kVarChar &&
         (cond_val.IsJson() ||
          cond_val.value.varchar_value.size() > kMaxCondValBytes)) ||
        (cond_val.type == ValueType::kInt64 &&
         cond_val.IsUnsigned() != cond_is_unsigned)) {
      residual_bucket.Add(key_hash);
      return;
    }
    // Canonicalize -0.0 to +0.0 for deterministic equality/range matching.
    Value stored = cond_val;
    if (stored.type == ValueType::kDouble && stored.value.double_value == 0.0) {
      stored = Value(0.0);
    }
    const Collation coll = CollationOf(cond_coll);
    if (fixed_range_mode) {
      const auto it =
          std::lower_bound(range_splits.begin(), range_splits.end(), stored,
                           [&](const Value& split, const Value& v) {
                             return CompareUnderCollation(split, v, coll) < 0;
                           });
      const auto bi = static_cast<size_t>(it - range_splits.begin());
      CondLpRangeBucket& rb = range_bins[bi];
      if (!rb.has_val) {
        rb.has_val = true;
        rb.min_val = stored;
        rb.max_val = std::move(stored);
      } else {
        if (CompareUnderCollation(stored, rb.min_val, coll) < 0) {
          rb.min_val = stored;
        }
        if (CompareUnderCollation(stored, rb.max_val, coll) > 0) {
          rb.max_val = std::move(stored);
        }
      }
      rb.counter.Add(key_hash);
      return;
    }
    if (adaptive_range_mode) {
      AddAdaptiveRange(std::move(stored), coll, key_hash);
      return;
    }
    const uint64_t ch = StatsHashValueV9(stored, cond_coll, kMcvHashSeed);
    for (CondLpEntryBucket& b : exact_buckets) {
      if (b.cond_hash == ch &&
          CompareUnderCollation(b.cond_val, stored, coll) == 0) {
        b.counter.Add(key_hash);
        return;
      }
    }
    const size_t track_cap =
        allow_adaptive_range ? adaptive_range_trigger : kMaxAutoCondBuckets;
    if (exact_buckets.size() < track_cap) {
      exact_buckets.push_back(
          CondLpEntryBucket{.cond_hash = ch,
                            .cond_val = std::move(stored),
                            .counter = CompactLpCounter(width, unique)});
      exact_buckets.back().counter.Add(key_hash);
      return;
    }
    if (allow_adaptive_range) {
      // Promote all tracked exact values into sorted disjoint range intervals
      // with zero rows lost to residual.
      adaptive_range_mode = true;
      adaptive_ranges.reserve(exact_buckets.size() + 1);
      for (CondLpEntryBucket& eb : exact_buckets) {
        Value lo = eb.cond_val;
        adaptive_ranges.emplace_back(std::move(lo), std::move(eb.cond_val),
                                     std::move(eb.counter));
      }
      exact_buckets.clear();
      std::ranges::sort(adaptive_ranges, [&](const CondLpRangeBucket& a,
                                             const CondLpRangeBucket& b) {
        return CompareUnderCollation(a.min_val, b.min_val, coll) < 0;
      });
      AddAdaptiveRange(std::move(stored), coll, key_hash);
      return;
    }
    overflowed = true;
    residual_bucket.Add(key_hash);
  }

  void AddAdaptiveRange(Value stored, Collation coll, uint64_t key_hash) {
    const auto it =
        std::lower_bound(adaptive_ranges.begin(), adaptive_ranges.end(), stored,
                         [&](const CondLpRangeBucket& b, const Value& v) {
                           return CompareUnderCollation(b.max_val, v, coll) < 0;
                         });
    if (it != adaptive_ranges.end() &&
        CompareUnderCollation(stored, it->min_val, coll) >= 0) {
      it->counter.Add(key_hash);
      return;
    }
    Value hi = stored;
    CompactLpCounter c(width, unique);
    c.Add(key_hash);
    adaptive_ranges.emplace(it, std::move(stored), std::move(hi), std::move(c));
    constexpr size_t kAdaptiveWorkCap = kMaxAutoCondBuckets * 2;
    if (adaptive_ranges.size() > kAdaptiveWorkCap) {
      CoalesceAdaptiveStep(&adaptive_ranges);
    }
  }

  static void CoalesceAdaptiveStep(std::vector<CondLpRangeBucket>* ranges) {
    if (ranges->size() < 2) {
      return;
    }
    size_t best_i = 0;
    uint64_t best_sum = std::numeric_limits<uint64_t>::max();
    for (size_t i = 0; i + 1 < ranges->size(); ++i) {
      const uint64_t s =
          (*ranges)[i].counter.total_nn + (*ranges)[i + 1].counter.total_nn;
      if (s < best_sum) {
        best_sum = s;
        best_i = i;
      }
    }
    (*ranges)[best_i].max_val = std::move((*ranges)[best_i + 1].max_val);
    (*ranges)[best_i].counter.Merge((*ranges)[best_i + 1].counter);
    ranges->erase(ranges->begin() + static_cast<ptrdiff_t>(best_i + 1));
  }

  void PromoteExactToAdaptive(Collation coll) {
    adaptive_range_mode = true;
    std::vector<CondLpRangeBucket> promoted;
    promoted.reserve(adaptive_ranges.size() + exact_buckets.size());
    for (CondLpRangeBucket& rb : adaptive_ranges) {
      promoted.push_back(std::move(rb));
    }
    for (CondLpEntryBucket& eb : exact_buckets) {
      Value lo = eb.cond_val;
      promoted.emplace_back(std::move(lo), std::move(eb.cond_val),
                            std::move(eb.counter));
    }
    exact_buckets.clear();
    std::ranges::sort(
        promoted, [&](const CondLpRangeBucket& a, const CondLpRangeBucket& b) {
          return CompareUnderCollation(a.min_val, b.min_val, coll) < 0;
        });
    adaptive_ranges = std::move(promoted);
  }

  void MergeAdaptiveRanges(std::vector<CondLpRangeBucket> incoming,
                           Collation coll) {
    std::vector<CondLpRangeBucket> all;
    all.reserve(adaptive_ranges.size() + incoming.size());
    for (CondLpRangeBucket& b : adaptive_ranges) {
      if (b.has_val && b.counter.total_nn > 0) {
        all.push_back(std::move(b));
      }
    }
    for (CondLpRangeBucket& b : incoming) {
      if (b.has_val && b.counter.total_nn > 0) {
        all.push_back(std::move(b));
      }
    }
    std::ranges::sort(
        all, [&](const CondLpRangeBucket& a, const CondLpRangeBucket& b) {
          const int cmp_lo = CompareUnderCollation(a.min_val, b.min_val, coll);
          if (cmp_lo != 0) {
            return cmp_lo < 0;
          }
          return CompareUnderCollation(a.max_val, b.max_val, coll) < 0;
        });
    std::vector<CondLpRangeBucket> merged;
    merged.reserve(all.size());
    for (CondLpRangeBucket& cur : all) {
      if (merged.empty() ||
          CompareUnderCollation(cur.min_val, merged.back().max_val, coll) > 0) {
        merged.push_back(std::move(cur));
      } else {
        if (CompareUnderCollation(cur.max_val, merged.back().max_val, coll) >
            0) {
          merged.back().max_val = std::move(cur.max_val);
        }
        merged.back().counter.Merge(cur.counter);
      }
    }
    constexpr size_t kAdaptiveWorkCap = kMaxAutoCondBuckets * 2;
    while (merged.size() > kAdaptiveWorkCap) {
      CoalesceAdaptiveStep(&merged);
    }
    adaptive_ranges = std::move(merged);
  }

  // Sound parallel merge: fixed-split range bins merge strictly bin-by-bin
  // (guaranteed disjoint across workers); adaptive range collectors coalesce
  // overlapping intervals into sorted disjoint upper-bound ranges without
  // losing rows to `residual_bucket`; equality mode folds missing entries
  // into `residual_bucket` whenever either worker overflowed.
  void Merge(const CondLpCollector& other, uint8_t cond_coll) {
    null_bucket.Merge(other.null_bucket);
    residual_bucket.Merge(other.residual_bucket);
    const Collation coll = CollationOf(cond_coll);
    if (fixed_range_mode && other.fixed_range_mode &&
        range_bins.size() == other.range_bins.size()) {
      for (size_t i = 0; i < range_bins.size(); ++i) {
        const CondLpRangeBucket& src = other.range_bins[i];
        if (!src.has_val) {
          continue;
        }
        CondLpRangeBucket& dst = range_bins[i];
        if (!dst.has_val) {
          dst.has_val = true;
          dst.min_val = src.min_val;
          dst.max_val = src.max_val;
        } else {
          if (CompareUnderCollation(src.min_val, dst.min_val, coll) < 0) {
            dst.min_val = src.min_val;
          }
          if (CompareUnderCollation(src.max_val, dst.max_val, coll) > 0) {
            dst.max_val = src.max_val;
          }
        }
        dst.counter.Merge(src.counter);
      }
      return;
    }
    if (adaptive_range_mode || other.adaptive_range_mode) {
      if (!adaptive_range_mode) {
        PromoteExactToAdaptive(coll);
      }
      std::vector<CondLpRangeBucket> incoming;
      if (other.adaptive_range_mode) {
        incoming.reserve(other.adaptive_ranges.size());
        for (const CondLpRangeBucket& src : other.adaptive_ranges) {
          if (!src.has_val || src.counter.total_nn == 0) {
            continue;
          }
          CompactLpCounter c(width, unique);
          c.Merge(src.counter);
          incoming.emplace_back(src.min_val, src.max_val, std::move(c));
        }
      } else {
        incoming.reserve(other.exact_buckets.size());
        for (const CondLpEntryBucket& eb : other.exact_buckets) {
          if (eb.counter.total_nn == 0) {
            continue;
          }
          CompactLpCounter c(width, unique);
          c.Merge(eb.counter);
          incoming.emplace_back(eb.cond_val, eb.cond_val, std::move(c));
        }
      }
      MergeAdaptiveRanges(std::move(incoming), coll);
      overflowed = overflowed || other.overflowed;
      return;
    }
    std::vector<uint8_t> other_used(other.exact_buckets.size(), 0);
    std::vector<CondLpEntryBucket> kept;
    kept.reserve(std::min(
        allow_adaptive_range ? adaptive_range_trigger : kMaxAutoCondBuckets,
        exact_buckets.size() + other.exact_buckets.size()));
    for (CondLpEntryBucket& b : exact_buckets) {
      size_t match = other.exact_buckets.size();
      for (size_t j = 0; j < other.exact_buckets.size(); ++j) {
        if (other_used[j] == 0 &&
            other.exact_buckets[j].cond_hash == b.cond_hash &&
            CompareUnderCollation(other.exact_buckets[j].cond_val, b.cond_val,
                                  coll) == 0) {
          match = j;
          break;
        }
      }
      if (match < other.exact_buckets.size()) {
        other_used[match] = 1;
        b.counter.Merge(other.exact_buckets[match].counter);
        kept.push_back(std::move(b));
      } else if (other.overflowed) {
        residual_bucket.Merge(b.counter);
      } else {
        kept.push_back(std::move(b));
      }
    }
    for (size_t j = 0; j < other.exact_buckets.size(); ++j) {
      if (other_used[j] != 0) {
        continue;
      }
      if (overflowed) {
        residual_bucket.Merge(other.exact_buckets[j].counter);
      } else {
        CondLpEntryBucket copy{.cond_hash = other.exact_buckets[j].cond_hash,
                               .cond_val = other.exact_buckets[j].cond_val,
                               .counter = CompactLpCounter(width, unique)};
        copy.counter.Merge(other.exact_buckets[j].counter);
        kept.push_back(std::move(copy));
      }
    }
    if (allow_adaptive_range && other.allow_adaptive_range && !overflowed &&
        !other.overflowed) {
      exact_buckets = std::move(kept);
      if (exact_buckets.size() > adaptive_range_trigger) {
        PromoteExactToAdaptive(coll);
        MergeAdaptiveRanges({}, coll);
      }
      return;
    }
    overflowed = overflowed || other.overflowed;
    if (kept.size() > kMaxAutoCondBuckets) {
      std::ranges::sort(
          kept, [](const CondLpEntryBucket& a, const CondLpEntryBucket& b) {
            return a.counter.total_nn > b.counter.total_nn;
          });
      for (size_t i = kMaxAutoCondBuckets; i < kept.size(); ++i) {
        residual_bucket.Merge(kept[i].counter);
      }
      kept.resize(kMaxAutoCondBuckets);
      overflowed = true;
    }
    exact_buckets = std::move(kept);
  }

  [[nodiscard]] size_t MemoryBytes() const noexcept {
    size_t total = sizeof(*this) + null_bucket.MemoryBytes() +
                   residual_bucket.MemoryBytes() +
                   (exact_buckets.capacity() * sizeof(CondLpEntryBucket)) +
                   (range_bins.capacity() * sizeof(CondLpRangeBucket)) +
                   (adaptive_ranges.capacity() * sizeof(CondLpRangeBucket));
    for (const CondLpEntryBucket& b : exact_buckets) {
      total = SatAddSize(total, b.counter.MemoryBytes());
    }
    for (const CondLpRangeBucket& b : range_bins) {
      total = SatAddSize(total, b.counter.MemoryBytes());
    }
    for (const CondLpRangeBucket& b : adaptive_ranges) {
      total = SatAddSize(total, b.counter.MemoryBytes());
    }
    return total;
  }

  size_t width{kCondLpSketchWidth};
  bool unique{false};
  bool overflowed{false};
  bool fixed_range_mode{false};
  bool allow_adaptive_range{false};
  bool adaptive_range_mode{false};
  size_t adaptive_range_trigger{kMaxAutoCondBuckets * 2};
  std::vector<Value> range_splits;
  std::vector<CondLpEntryBucket> exact_buckets;
  std::vector<CondLpRangeBucket> range_bins;
  std::vector<CondLpRangeBucket> adaptive_ranges;
  CompactLpCounter null_bucket;
  CompactLpCounter residual_bucket;
};

struct ExprColumnCollector {
  std::optional<ColumnCollector> collector;
  ValueType bound_type{ValueType::kNull};
  ValueType hint_type{ValueType::kNull};
  uint64_t pending_nulls{0};
  uint64_t salt{0};
  size_t sample_cap{kStatSampleSize};
  bool allow_sketch{true};
  size_t lp_cm_width{0};
  bool allow_bigram{true};
  bool hint_bool{false};

  ExprColumnCollector(ValueType hint, uint64_t s, size_t scap, bool sketch,
                      size_t lp_w, bool bigram, bool is_bool_hint)
      : hint_type(hint),
        salt(s),
        sample_cap(std::max<size_t>(1, scap)),
        allow_sketch(sketch),
        lp_cm_width(lp_w),
        allow_bigram(bigram),
        hint_bool(is_bool_hint) {}

  void Add(const Value& v) {
    if (v.IsNull()) {
      if (collector.has_value()) {
        collector->AddNull();
      } else {
        ++pending_nulls;
      }
      return;
    }
    if (!collector.has_value()) {
      bound_type = v.type;
      const bool is_u = v.type == ValueType::kInt64 && v.IsUnsigned();
      const bool is_b = v.type == ValueType::kInt64 && !is_u && hint_bool;
      const uint8_t coll =
          v.type == ValueType::kVarChar ? v.Collation() : uint8_t{0};
      collector.emplace(bound_type, salt, coll, /*is_vector=*/false, sample_cap,
                        allow_sketch, is_u, is_b, lp_cm_width,
                        /*is_unique_col=*/false, /*has_search_index=*/false,
                        allow_bigram);
      for (uint64_t i = 0; i < pending_nulls; ++i) {
        collector->AddNull();
      }
      pending_nulls = 0;
    }
    if (v.type == bound_type) {
      collector->Add(v);
    } else {
      collector->AddNull();
    }
  }

  void MergeOrdered(ExprColumnCollector&& other) {
    if (!other.collector.has_value()) {
      if (collector.has_value()) {
        for (uint64_t i = 0; i < other.pending_nulls; ++i) {
          collector->AddNull();
        }
      } else {
        pending_nulls += other.pending_nulls;
      }
      return;
    }
    if (!collector.has_value()) {
      const uint64_t prev_nulls = pending_nulls;
      collector = std::move(other.collector);
      bound_type = other.bound_type;
      pending_nulls = 0;
      for (uint64_t i = 0; i < prev_nulls; ++i) {
        collector->AddNull();
      }
      return;
    }
    if (bound_type == other.bound_type) {
      collector->MergeOrdered(std::move(*other.collector));
    }
  }

  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept {
    return sizeof(*this) +
           (collector.has_value() ? collector->EstimatedMemoryBytes() : 0);
  }

  [[nodiscard]] ColumnStats Finish(bool block_sampled, double block_scale) {
    if (collector.has_value()) {
      CollectedColumn c = collector->Finish(block_sampled, block_scale);
      return BuildColumnStatsFromCollected(bound_type, std::move(c));
    }
    const ValueType vt =
        hint_type != ValueType::kNull ? hint_type : ValueType::kInt64;
    ColumnCollector empty_col(vt, salt, /*collation=*/0, /*is_vector=*/false, 1,
                              /*allow_sketch=*/false, /*is_unsigned=*/false,
                              /*is_bool=*/hint_bool, /*lp_cm_width=*/0,
                              /*is_unique_col=*/false,
                              /*has_search_index=*/false,
                              /*allow_bigram=*/false);
    for (uint64_t i = 0; i < pending_nulls; ++i) {
      empty_col.AddNull();
    }
    CollectedColumn c = empty_col.Finish(block_sampled, block_scale);
    return BuildColumnStatsFromCollected(vt, std::move(c));
  }
};

struct ExprStatTargetPlan {
  std::string expr_sql;
  std::string canonical_key;
  Expression compiled_expr;
  ValueType hint_type{ValueType::kNull};
  bool hint_bool{false};
  size_t collector_idx{0};
};

struct ExprStatEntryPlan {
  std::string stat_name;
  std::vector<uint16_t> union_cols;
  std::vector<ExprStatTargetPlan> targets;
};

ValueType ValueTypeHintFromExpr(const Schema& schema, const Expression& expr) {
  if (!expr) {
    return ValueType::kNull;
  }
  const tinylamb::Type rt = expr->ResultType(schema);
  switch (rt.GetType()) {
    case TypeTag::kInteger:
    case TypeTag::kBigInt:
      return ValueType::kInt64;
    case TypeTag::kDouble:
      return ValueType::kDouble;
    case TypeTag::kVarChar:
      return ValueType::kVarChar;
    case TypeTag::kBytes:
      return ValueType::kBytes;
    case TypeTag::kDate:
      return ValueType::kDate;
    case TypeTag::kTime:
      return ValueType::kTime;
    case TypeTag::kTimestamp:
      return ValueType::kTimestamp;
    case TypeTag::kDatetime:
      return ValueType::kDatetime;
    case TypeTag::kNumeric:
      return ValueType::kNumeric;
    default:
      return ValueType::kNull;
  }
}

std::vector<ExprStatEntryPlan> BuildExprStatPlans(
    const Schema& schema, const std::vector<bool>& is_vector_col,
    const std::vector<ExtendedStatDefinition>& defs, size_t* total_collectors) {
  std::vector<ExprStatEntryPlan> plans;
  size_t next_idx = 0;
  const size_t col_count = schema.ColumnCount();
  for (const ExtendedStatDefinition& def : defs) {
    if (!def.IsExpressionStat() || def.stat_name.empty() ||
        def.stat_name.size() > 256 || def.expr_defs.empty() ||
        def.expr_defs.size() > kMaxMultiColStatsCols) {
      continue;
    }
    ExprStatEntryPlan ep;
    ep.stat_name = AsciiToLower(def.stat_name);
    bool entry_ok = true;
    for (const ExpressionStatDef& ed : def.expr_defs) {
      if (!ed.compiled_expr || !ed.compiled_expr->IsSafeForSampleEval(16) ||
          ed.expr_sql.empty() ||
          ed.expr_sql.size() > kMaxExpressionStatExprBytes) {
        entry_ok = false;
        break;
      }
      const auto canon =
          TableStatistics::CanonicalizeExpressionKey(schema, ed.compiled_expr);
      if (!canon.has_value() || canon->empty() || canon->size() > 4096) {
        entry_ok = false;
        break;
      }
      const auto touched = ed.compiled_expr->TouchedColumns();
      if (touched.empty()) {
        entry_ok = false;
        break;
      }
      for (const ColumnName& cn : touched) {
        const int off = ResolveColumnForExprStats(schema, cn);
        if (off < 0 || static_cast<size_t>(off) >= col_count ||
            is_vector_col[static_cast<size_t>(off)]) {
          entry_ok = false;
          break;
        }
        ep.union_cols.push_back(static_cast<uint16_t>(off));
      }
      if (!entry_ok) {
        break;
      }
      ExprStatTargetPlan tp;
      tp.expr_sql = ed.expr_sql;
      tp.canonical_key = *canon;
      tp.compiled_expr = ed.compiled_expr;
      tp.hint_type = ValueTypeHintFromExpr(schema, ed.compiled_expr);
      tp.collector_idx = next_idx++;
      ep.targets.push_back(std::move(tp));
    }
    if (!entry_ok || ep.targets.empty() || ep.union_cols.empty()) {
      continue;
    }
    std::ranges::sort(ep.union_cols);
    ep.union_cols.erase(std::ranges::unique(ep.union_cols).begin(),
                        ep.union_cols.end());
    if (ep.union_cols.size() > kMaxMultiColStatsCols) {
      continue;
    }
    plans.push_back(std::move(ep));
  }
  if (total_collectors != nullptr) {
    *total_collectors = next_idx;
  }
  return plans;
}

void AppendFinishedExprStatEntries(const std::vector<ExprStatEntryPlan>& plans,
                                   std::span<ExprColumnCollector> collectors,
                                   bool block_sampled, double block_scale,
                                   bool clear_proofs,
                                   std::vector<ExtendedStatEntry>* out) {
  if (plans.empty() || out == nullptr) {
    return;
  }
  size_t total_b = 0;
  for (const ExtendedStatEntry& e : *out) {
    total_b = SatAddSize(total_b, e.EstimatedMemoryBytes());
  }
  for (const ExprStatEntryPlan& ep : plans) {
    if (out->size() >= kMaxExtendedStatsEntries) {
      break;
    }
    ExpressionStats payload;
    payload.items.reserve(ep.targets.size());
    for (const ExprStatTargetPlan& tp : ep.targets) {
      ColumnStats cs =
          collectors[tp.collector_idx].Finish(block_sampled, block_scale);
      if (clear_proofs) {
        cs.ClearLayoutProofs();
      }
      payload.items.push_back(
          ExpressionStatItem{.expr_sql = tp.expr_sql,
                             .canonical_key = tp.canonical_key,
                             .stats = std::move(cs)});
    }
    ExtendedStatEntry entry{.user_declared = true,
                            .is_sampled = block_sampled,
                            .stat_name = ep.stat_name,
                            .cols = ep.union_cols,
                            .payload = std::move(payload)};
    const size_t eb = entry.EstimatedMemoryBytes();
    if (eb <= kMaxExtendedStatBytes &&
        SatAddSize(total_b, eb) <= kMaxExtendedStatsTotalBytes) {
      total_b += eb;
      out->push_back(std::move(entry));
    }
  }
}

void EvaluateExprPlansOnRow(const Row& row, const Schema& schema,
                            const std::vector<ExprStatEntryPlan>& plans,
                            std::span<ExprColumnCollector> collectors) {
  for (const ExprStatEntryPlan& ep : plans) {
    for (const ExprStatTargetPlan& tp : ep.targets) {
      const StatusOr<Value> val = tp.compiled_expr->TryEvaluate(row, schema);
      if (val.HasValue()) {
        collectors[tp.collector_idx].Add(val.Value());
      } else {
        collectors[tp.collector_idx].Add(Value());
      }
    }
  }
}

std::shared_ptr<const std::vector<ExtendedStatEntry>> BuildMultiColStatsEntries(
    const Schema& schema, const std::vector<ColumnStats>& cols,
    const RowSampleData* sample, size_t row_count, bool block_sampled,
    const std::vector<ExtendedStatDefinition>& defs) {
  if (defs.empty() || sample == nullptr || sample->rows.empty() ||
      row_count == 0 || cols.size() != schema.ColumnCount()) {
    return nullptr;
  }
  const size_t nrows = sample->rows.size();
  const size_t col_count = cols.size();
  const bool any_cell_trunc = sample->HasAnyCellTruncated();
  const double scale = Dbl(row_count) / Dbl(nrows);
  std::vector<ExtendedStatEntry> entries;
  entries.reserve(std::min(defs.size(), kMaxUserExtendedStatsPerTable));
  for (const ExtendedStatDefinition& def : defs) {
    if (entries.size() >= kMaxExtendedStatsEntries ||
        def.col_names.size() < 2 || def.col_names.size() > 16 ||
        def.kinds_mask == 0 || def.stat_name.empty() ||
        def.stat_name.size() > 256) {
      continue;
    }
    std::vector<uint16_t> mapped;
    mapped.reserve(def.col_names.size());
    bool ok = true;
    for (const std::string& cn : def.col_names) {
      const int off = schema.Offset(ColumnName("", cn));
      if (off < 0 || static_cast<size_t>(off) >= col_count ||
          schema.GetColumn(static_cast<size_t>(off)).IsVector()) {
        ok = false;
        break;
      }
      mapped.push_back(static_cast<uint16_t>(off));
    }
    if (!ok) {
      continue;
    }
    std::ranges::sort(mapped);
    mapped.erase(std::ranges::unique(mapped).begin(), mapped.end());
    if (mapped.size() < 2) {
      continue;
    }
    const size_t k = mapped.size();
    std::vector<uint8_t> colls(k, 0);
    std::vector<uint8_t> elided(k, 0);
    for (size_t j = 0; j < k; ++j) {
      colls[j] = cols[mapped[j]].CollationId();
      if (sample->IsColumnElided(mapped[j])) {
        elided[j] = 1;
      }
    }
    // Precompute per-row, per-column canonical hashes for this stat's columns.
    constexpr uint64_t kNullHash = 0x9E3779B97F4A7C15ULL;
    std::vector<uint64_t> cell_hash(nrows * k, kNullHash);
    std::vector<uint8_t> cell_null(nrows * k, 1);
    std::vector<uint8_t> cell_trunc(nrows * k, 0);
    for (size_t r = 0; r < nrows; ++r) {
      const Row& row = sample->rows[r];
      for (size_t j = 0; j < k; ++j) {
        const size_t c = mapped[j];
        if (elided[j] != 0) {
          cell_trunc[(r * k) + j] = 1;
          continue;
        }
        if (any_cell_trunc && sample->IsCellTruncated(r, c, col_count)) {
          cell_trunc[(r * k) + j] = 1;
        }
        if (c < row.Count() && !row[c].IsNull()) {
          cell_null[(r * k) + j] = 0;
          cell_hash[(r * k) + j] =
              StatsHashValueV9(row[c], colls[j], kMultiColTupleHashSeed);
        }
      }
    }
    MultiColStats mc;
    if ((def.kinds_mask & kExtStatKindNdv) != 0) {
      std::vector<uint16_t> masks;
      if (k <= 8) {
        const uint16_t full = static_cast<uint16_t>((1U << k) - 1U);
        for (uint16_t m = 1; m <= full; ++m) {
          if (std::popcount(m) >= 2) {
            masks.push_back(m);
          }
        }
      } else {
        for (size_t i = 0; i < k; ++i) {
          for (size_t j = i + 1; j < k; ++j) {
            masks.push_back(static_cast<uint16_t>((1U << i) | (1U << j)));
          }
        }
        masks.push_back(static_cast<uint16_t>((1U << k) - 1U));
      }
      std::ranges::sort(masks);
      std::vector<uint64_t> all_h;
      std::vector<uint64_t> nn_h;
      all_h.reserve(nrows);
      nn_h.reserve(nrows);
      auto est_ndv = [&](std::vector<uint64_t>& h, uint64_t cap) -> uint64_t {
        if (h.empty() || cap == 0) {
          return 0;
        }
        std::ranges::sort(h);
        size_t distinct = 0, singletons = 0, repeats = 0;
        for (size_t i = 0; i < h.size();) {
          size_t j = i + 1;
          while (j < h.size() && h[j] == h[i]) ++j;
          ++distinct;
          if (j - i == 1)
            ++singletons;
          else
            ++repeats;
          i = j;
        }
        if (h.size() >= row_count) {
          return std::min<uint64_t>(distinct, cap);
        }
        const double ps = Dbl(cap) / Dbl(h.size());
        return std::min<uint64_t>(
            cap, U64(EstimateBlockSampledGeeNdv(
                     h.size(), static_cast<size_t>(cap), ps, distinct, h.size(),
                     distinct, singletons, repeats)));
      };
      for (const uint16_t mask : masks) {
        all_h.clear();
        nn_h.clear();
        for (size_t r = 0; r < nrows; ++r) {
          uint64_t h = kMultiColTupleHashSeed ^ mask;
          bool skip = false;
          bool any_n = false;
          for (size_t j = 0; j < k; ++j) {
            if ((mask & (uint16_t{1} << j)) == 0) continue;
            if (cell_trunc[(r * k) + j] != 0) {
              skip = true;
              break;
            }
            if (cell_null[(r * k) + j] != 0) any_n = true;
            h = HashCombine64(h, cell_hash[(r * k) + j]);
          }
          if (!skip) {
            const uint64_t fh = SplitMix64Finalizer(h);
            all_h.push_back(fh);
            if (!any_n) nn_h.push_back(fh);
          }
        }
        const uint64_t ndv = est_ndv(all_h, U64(row_count));
        const uint64_t nn_ndv = std::min(est_ndv(nn_h, ndv), ndv);
        mc.ndv_subsets.push_back(MultiColNdvSubset{
            .col_mask = mask, .ndv = ndv, .all_nn_ndv = nn_ndv});
      }
      if (!mc.ndv_subsets.empty()) {
        mc.has_ndv = true;
      }
    }
    const bool any_elided =
        std::ranges::any_of(elided, [](uint8_t e) { return e != 0; });
    if ((def.kinds_mask & kExtStatKindMcv) != 0 && !any_elided) {
      struct TupleBucket {
        size_t first_row{0};
        uint64_t count{0};
        uint64_t full_hash{0};
      };
      FlatHashMap<uint64_t, TupleBucket> counts;
      counts.reserve(std::min<size_t>(nrows, 512));
      for (size_t r = 0; r < nrows; ++r) {
        uint64_t h = kMultiColTupleHashSeed;
        for (size_t j = 0; j < k; ++j) {
          h = HashCombine64(h, cell_hash[(r * k) + j]);
        }
        h = SplitMix64Finalizer(h);
        auto [it, ins] = counts.try_emplace(
            h, TupleBucket{.first_row = r, .count = 0, .full_hash = h});
        ++it->second.count;
      }
      std::vector<TupleBucket> ranked;
      for (const auto& [hk, tb] : counts) {
        if (tb.count >= 2) {
          ranked.push_back(tb);
        }
      }
      std::ranges::sort(ranked, [](const TupleBucket& a, const TupleBucket& b) {
        return a.count != b.count ? a.count > b.count
                                  : a.full_hash < b.full_hash;
      });
      if (ranked.size() > kMaxMultiColMcvCount) {
        ranked.resize(kMaxMultiColMcvCount);
      }
      // Marginal sample frequencies for PG-style base_freq.
      std::vector<FlatHashMap<uint64_t, uint32_t>> marg(k);
      for (size_t j = 0; j < k; ++j) {
        for (size_t r = 0; r < nrows; ++r) {
          ++marg[j][cell_hash[(r * k) + j]];
        }
      }
      size_t approx_bytes = 2;
      for (const TupleBucket& tb : ranked) {
        MultiColMcvItem item;
        item.count = std::max<uint64_t>(
            1, static_cast<uint64_t>(std::llround(Dbl(tb.count) * scale)));
        double bf = 1.0;
        item.values.reserve(k);
        const Row& row = sample->rows[tb.first_row];
        bool valid_row = true;
        size_t item_bytes = 17;
        for (size_t j = 0; j < k; ++j) {
          const size_t c = mapped[j];
          const auto mit = marg[j].find(cell_hash[(tb.first_row * k) + j]);
          bf *= mit != marg[j].end() ? Dbl(mit->second) / Dbl(nrows) : 0.0;
          Value v = c < row.Count() ? row[c] : Value();
          if (cell_trunc[(tb.first_row * k) + j] != 0) {
            item.trunc_col_mask |= static_cast<uint16_t>(1U << j);
          }
          if (!v.IsNull() && !ValueWithinCellCap(v, kMaxMultiColMcvCellBytes)) {
            if (v.type == ValueType::kVarChar || v.type == ValueType::kBytes) {
              std::string s(v.value.varchar_value);
              size_t cut = kMaxMultiColMcvCellBytes;
              if (v.type == ValueType::kVarChar && !v.IsJson()) {
                while (cut > 0 &&
                       (static_cast<uint8_t>(s[cut]) & 0xC0U) == 0x80U) {
                  --cut;
                }
              }
              s.resize(cut);
              Value tv = v.type == ValueType::kBytes ? Value::Bytes(s)
                                                     : Value(std::move(s));
              if (v.IsJson()) tv.SetJson();
              v = std::move(tv);
              item.trunc_col_mask |= static_cast<uint16_t>(1U << j);
            } else {
              valid_row = false;
              break;
            }
          }
          item_bytes += v.IsNull() ? 2 : std::max<size_t>(16, v.Size() + 8);
          item.values.push_back(std::move(v));
        }
        if (!valid_row) {
          continue;
        }
        if (item.trunc_col_mask != 0) {
          item.tuple_hash = tb.full_hash;
          item_bytes += 10;
        }
        item.base_freq = std::clamp(bf, 0.0, 1.0);
        if (approx_bytes + item_bytes > (kMaxMultiColMcvBytes - 1024)) {
          break;
        }
        approx_bytes += item_bytes;
        mc.mcv.push_back(std::move(item));
      }
      mc.has_mcv = true;
    }
    if ((def.kinds_mask & kExtStatKindDeps) != 0 && k <= 8) {
      const int max_det = k <= 4 ? static_cast<int>(k - 1) : 2;
      const uint16_t full = static_cast<uint16_t>((1U << k) - 1U);
      std::vector<std::pair<uint64_t, uint64_t>> pairs;
      pairs.reserve(nrows);
      for (uint16_t dm = 1; dm < full; ++dm) {
        if (std::popcount(dm) > max_det) continue;
        for (size_t dep = 0; dep < k; ++dep) {
          if ((dm & (uint16_t{1} << dep)) != 0) continue;
          pairs.clear();
          for (size_t r = 0; r < nrows; ++r) {
            if (cell_null[(r * k) + dep] != 0 ||
                cell_trunc[(r * k) + dep] != 0) {
              continue;
            }
            uint64_t dh = kMultiColTupleHashSeed ^ dm;
            bool skip = false;
            for (size_t j = 0; j < k; ++j) {
              if ((dm & (uint16_t{1} << j)) == 0) continue;
              if (cell_null[(r * k) + j] != 0 || cell_trunc[(r * k) + j] != 0) {
                skip = true;
                break;
              }
              dh = HashCombine64(dh, cell_hash[(r * k) + j]);
            }
            if (!skip) {
              pairs.emplace_back(SplitMix64Finalizer(dh),
                                 cell_hash[(r * k) + dep]);
            }
          }
          const size_t vr = pairs.size();
          if (vr < 8) continue;
          std::ranges::sort(pairs);
          size_t multi_g = 0, sup = 0, num = 0, den = 0;
          for (size_t i = 0; i < vr;) {
            size_t j = i + 1;
            while (j < vr && pairs[j].first == pairs[i].first) ++j;
            const size_t g = j - i;
            if (g >= 2) {
              ++multi_g;
              sup += g;
              size_t max_c = 1, run = 1;
              for (size_t m = i + 1; m < j; ++m) {
                if (pairs[m].second == pairs[m - 1].second) {
                  ++run;
                  max_c = std::max(max_c, run);
                } else {
                  run = 1;
                }
              }
              num += max_c - 1;
              den += g - 1;
            }
            i = j;
          }
          if (multi_g >= 2 && sup >= 8 && den > 0) {
            const double deg = std::clamp(Dbl(num) / Dbl(den), 0.0, 1.0);
            if (deg >= 0.01) {
              mc.deps.push_back(MultiColDep{
                  .det_mask = dm,
                  .dep_idx = static_cast<uint8_t>(dep),
                  .degree = deg,
                  .support_rows = static_cast<uint32_t>(std::clamp<size_t>(
                      sup, 1, std::numeric_limits<uint32_t>::max())),
              });
            }
          }
        }
      }
      std::ranges::sort(mc.deps,
                        [](const MultiColDep& a, const MultiColDep& b) {
                          if (a.degree != b.degree) return a.degree > b.degree;
                          if (a.det_mask != b.det_mask)
                            return a.det_mask < b.det_mask;
                          return a.dep_idx < b.dep_idx;
                        });
      if (mc.deps.size() > kMaxMultiColDepCount) {
        mc.deps.resize(kMaxMultiColDepCount);
      }
      mc.has_deps = true;
    }
    if (!mc.has_ndv && !mc.has_mcv && !mc.has_deps) {
      continue;
    }
    entries.push_back(ExtendedStatEntry{
        .user_declared = true,
        .is_sampled = block_sampled,
        .stat_name = AsciiToLower(def.stat_name),
        .cols = std::move(mapped),
        .payload = std::move(mc),
    });
  }
  if (entries.empty()) {
    return nullptr;
  }
  return std::make_shared<std::vector<ExtendedStatEntry>>(std::move(entries));
}

struct AutoExtendedSpecs {
  std::vector<CompositeLpSpec> comp_lp;
  std::vector<CondLpSpec> cond_lp;
  std::vector<Cs2Spec> cs2;
  size_t comp_lp_width{0};
  size_t per_worker_bytes{0};
};

std::vector<bool> BuildSearchIndexCols(const Table& target, size_t col_count) {
  std::vector<bool> has_search_index_col(col_count, false);
  for (size_t i = 0; i < target.SearchIndexCount(); ++i) {
    for (const slot_t kc : target.GetSearchIndex(i).sc_.key_) {
      if (kc < col_count) {
        has_search_index_col[kc] = true;
      }
    }
  }
  return has_search_index_col;
}

std::vector<CompositeIndexPrefixSpec> BuildCompositePrefixSpecs(
    const Table& target, size_t col_count, size_t* total_prefix_hlls) {
  std::vector<CompositeIndexPrefixSpec> prefix_specs;
  size_t total = 0;
  for (size_t i = 0; i < target.IndexCount(); ++i) {
    const Index& idx = target.GetIndex(i);
    if (idx.sc_.key_.size() < 2) {
      continue;
    }
    const size_t klen = std::min(idx.sc_.key_.size(), kMaxIndexPrefixLen);
    if (total + (klen - 1) > kMaxIndexPrefixHlls) {
      break;
    }
    bool valid = true;
    CompositeIndexPrefixSpec ps;
    ps.index_offset = i;
    ps.hll_base = total;
    ps.keys.reserve(klen);
    ps.collations.reserve(klen);
    for (size_t k = 0; k < klen; ++k) {
      const slot_t kc = idx.sc_.key_[k];
      if (kc >= col_count) {
        valid = false;
        break;
      }
      ps.keys.push_back(kc);
      ps.collations.push_back(static_cast<uint8_t>(idx.sc_.KeyCollation(k)));
    }
    if (valid) {
      total += klen - 1;
      prefix_specs.push_back(std::move(ps));
    }
  }
  *total_prefix_hlls = total;
  return prefix_specs;
}

std::vector<uint8_t> BuildFdPriority(
    const Table& target, const Schema& schema,
    const std::vector<ExtendedStatDefinition>& ext_defs) {
  const size_t col_count = schema.ColumnCount();
  std::vector<uint8_t> fd_priority(col_count, 0);
  for (size_t i = 0; i < target.IndexCount(); ++i) {
    const Index& idx = target.GetIndex(i);
    if (idx.sc_.key_.size() >= 2) {
      for (const slot_t k : idx.sc_.key_) {
        if (k < col_count) {
          fd_priority[k] = 1;
        }
      }
    }
  }
  for (const ExtendedStatDefinition& def : ext_defs) {
    for (const std::string& cn : def.col_names) {
      const int off = schema.Offset(ColumnName("", cn));
      if (off >= 0 && static_cast<size_t>(off) < col_count) {
        fd_priority[static_cast<size_t>(off)] = 1;
      }
    }
  }
  for (const TableForeignKey& fk : target.AllForeignKeysForEstimation()) {
    for (const std::string& cn : fk.child_columns) {
      const int off = schema.Offset(ColumnName("", cn));
      if (off >= 0 && static_cast<size_t>(off) < col_count) {
        fd_priority[static_cast<size_t>(off)] = 1;
      }
    }
  }
  return fd_priority;
}

AutoExtendedSpecs BuildAutoExtendedSpecs(
    const Schema& schema, const Table* target,
    const std::vector<bool>& is_vector_col,
    const std::vector<bool>& is_unique_col,
    const std::vector<ColumnStats>* known_cols, size_t lp_cm_width,
    size_t extra_budget, size_t requested_workers) {
  AutoExtendedSpecs out;
  const size_t col_count = schema.ColumnCount();
  out.comp_lp_width = std::min(lp_cm_width, kCompositeLpMaxSketchWidth);
  if (col_count == 0 || lp_cm_width < kCondLpSketchWidth) {
    return out;
  }
  // 1. Unconditional composite-key LpNorms for composite indexes.
  if (target != nullptr) {
    for (size_t i = 0; i < target->IndexCount() &&
                       out.comp_lp.size() < kMaxAutoCompositeLpEntries;
         ++i) {
      const Index& idx = target->GetIndex(i);
      if (idx.sc_.key_.size() < 2 ||
          idx.sc_.key_.size() > kMaxMultiColStatsCols) {
        continue;
      }
      std::vector<uint16_t> sorted;
      bool ok = true;
      for (const slot_t kc : idx.sc_.key_) {
        if (kc >= col_count || !IsLpSketchType(schema.GetColumn(kc).Type())) {
          ok = false;
          break;
        }
        sorted.push_back(static_cast<uint16_t>(kc));
      }
      if (!ok) {
        continue;
      }
      std::ranges::sort(sorted);
      sorted.erase(std::ranges::unique(sorted).begin(), sorted.end());
      if (sorted.size() < 2 ||
          std::ranges::any_of(out.comp_lp, [&](const CompositeLpSpec& s) {
            return s.cols == sorted;
          })) {
        continue;
      }
      CompositeLpSpec spec;
      spec.cols = std::move(sorted);
      spec.collations.reserve(spec.cols.size());
      bool has_double = false;
      for (const uint16_t c : spec.cols) {
        spec.collations.push_back(
            static_cast<uint8_t>(schema.GetColumn(c).GetCollation()));
        has_double =
            has_double || schema.GetColumn(c).Type() == ValueType::kDouble;
      }
      spec.is_unique_no_double = idx.IsUnique() &&
                                 spec.cols.size() == idx.sc_.key_.size() &&
                                 !has_double;
      out.comp_lp.push_back(std::move(spec));
    }
  }
  // 2. Conditional single-key LpNorms for indexed/FK (or Schema PK/UNIQUE)
  //    keys paired with low-NDV filter candidate columns.
  std::vector<uint16_t> key_cands;
  auto push_key = [&](uint16_t c) {
    if (c >= col_count || !IsLpSketchType(schema.GetColumn(c).Type()) ||
        std::ranges::find(key_cands, c) != key_cands.end()) {
      return;
    }
    key_cands.push_back(c);
  };
  if (target != nullptr) {
    for (size_t i = 0; i < target->IndexCount(); ++i) {
      const Index& idx = target->GetIndex(i);
      if (idx.sc_.key_.size() == 1) {
        push_key(static_cast<uint16_t>(idx.sc_.key_[0]));
      }
    }
    for (const TableForeignKey& fk : target->AllForeignKeysForEstimation()) {
      if (fk.child_columns.size() == 1) {
        const int off = schema.Offset(ColumnName("", fk.child_columns[0]));
        if (off >= 0) {
          push_key(static_cast<uint16_t>(off));
        }
      }
    }
  } else {
    for (size_t c = 0; c < col_count; ++c) {
      const Constraint::ConstraintType ct =
          schema.GetColumn(c).GetConstraint().ctype;
      if (ct == Constraint::kPrimaryKey || ct == Constraint::kUnique ||
          ct == Constraint::kIndex || ct == Constraint::kForeign) {
        push_key(static_cast<uint16_t>(c));
      }
    }
  }
  std::vector<bool> is_indexed_col(col_count, false);
  std::vector<bool> is_fk_child_col(col_count, false);
  if (target != nullptr) {
    for (size_t i = 0; i < target->IndexCount(); ++i) {
      const Index& idx = target->GetIndex(i);
      if (!idx.sc_.key_.empty() && idx.sc_.key_[0] < col_count) {
        is_indexed_col[idx.sc_.key_[0]] = true;
      }
    }
    for (const TableForeignKey& fk : target->AllForeignKeysForEstimation()) {
      if (fk.child_columns.size() == 1) {
        const int off = schema.Offset(ColumnName("", fk.child_columns[0]));
        if (off >= 0 && static_cast<size_t>(off) < col_count) {
          is_fk_child_col[static_cast<size_t>(off)] = true;
        }
      }
    }
  } else {
    for (size_t c = 0; c < col_count; ++c) {
      const Constraint::ConstraintType ct =
          schema.GetColumn(c).GetConstraint().ctype;
      if (ct == Constraint::kIndex || ct == Constraint::kPrimaryKey ||
          ct == Constraint::kUnique) {
        is_indexed_col[c] = true;
      }
      if (ct == Constraint::kForeign) {
        is_fk_child_col[c] = true;
      }
    }
  }
  auto is_date_time_type = [](ValueType vt) noexcept {
    return vt == ValueType::kDate || vt == ValueType::kTime ||
           vt == ValueType::kTimestamp || vt == ValueType::kDatetime;
  };
  constexpr size_t kMaxAutoCondLpPerKey = 3;
  struct CondLpCandidate {
    int score{0};
    uint16_t col{0};
    std::vector<Value> range_splits;
  };
  for (const uint16_t kc : key_cands) {
    if (out.cond_lp.size() >= kMaxAutoCondLpEntries) {
      break;
    }
    // Only trust uniqueness when backed by an enforced Table unique index
    // (StreamingStatsCollector without Table stays sketch-sound).
    const bool k_uniq = target != nullptr && is_unique_col[kc] &&
                        schema.GetColumn(kc).Type() != ValueType::kDouble;
    std::vector<CondLpCandidate> candidates;
    candidates.reserve(col_count);
    for (size_t cc = 0; cc < col_count; ++cc) {
      if (cc == kc || is_vector_col[cc] || is_unique_col[cc]) {
        continue;
      }
      const tinylamb::Column& ccol = schema.GetColumn(cc);
      const ValueType vt = ccol.Type();
      if (!IsLpSketchType(vt) || vt == ValueType::kBytes ||
          (vt == ValueType::kVarChar && ccol.GetCollation() != 0)) {
        continue;
      }
      const bool date_time = is_date_time_type(vt);
      int score = 0;
      if (date_time) {
        score = 40;
      } else if (ccol.IsBool()) {
        score = 35;
      }
      std::vector<Value> range_splits;
      if (known_cols != nullptr && cc < known_cols->size() &&
          (*known_cols)[cc].IsMeasured()) {
        const ColumnStats& kcs = (*known_cols)[cc];
        const size_t ndv = kcs.Distinct();
        const uint64_t nn = static_cast<uint64_t>(kcs.NonNullCount());
        if (ndv < 2) {
          continue;
        }
        // Skip effectively unique non-date/time columns (e.g. unindexed IDs
        // or free-form strings) so slots go to filterable attributes.
        if (!date_time && nn >= 64 && ndv * 20 >= nn * 19) {
          continue;
        }
        const size_t range_thresh = CondLpRangeThreshold(vt);
        if (ndv <= range_thresh) {
          score += 25;
        } else {
          if (!IsRangeCondLpType(vt)) {
            continue;
          }
          score += (ndv <= 2048) ? 15 : 5;
          const Collation coll = CollationOf(ccol.GetCollation());
          const auto& hist = kcs.Histogram();
          if (hist.size() >= 2) {
            const size_t target_splits = kMaxAutoCondBuckets - 1;
            std::vector<Value> cands;
            cands.reserve(target_splits);
            for (size_t s = 1; s <= target_splits; ++s) {
              const size_t hi = (s * hist.size()) / kMaxAutoCondBuckets;
              if (hi == 0 || hi >= hist.size()) {
                continue;
              }
              const HistogramBucket& hb = hist[hi - 1];
              if (hb.upper_truncated || hb.upper.IsNull() ||
                  hb.upper.type != vt ||
                  (vt == ValueType::kInt64 &&
                   hb.upper.IsUnsigned() != ccol.IsUnsigned()) ||
                  (hb.upper.type == ValueType::kVarChar &&
                   (hb.upper.IsJson() ||
                    hb.upper.value.varchar_value.size() > kMaxCondValBytes))) {
                continue;
              }
              Value v = hb.upper;
              if (v.type == ValueType::kDouble && v.value.double_value == 0.0) {
                v = Value(0.0);
              }
              if (cands.empty() ||
                  CompareUnderCollation(cands.back(), v, coll) < 0) {
                cands.push_back(std::move(v));
              }
            }
            range_splits = std::move(cands);
          }
        }
      } else if (!date_time && !ccol.IsBool()) {
        if (vt == ValueType::kInt64) {
          score = 20;
        } else if (vt == ValueType::kNumeric) {
          score = 15;
        } else if (vt == ValueType::kDouble) {
          score = 10;
        } else {
          score = 5;
        }
      }
      if (is_indexed_col[cc]) {
        score += 6;
      }
      if (is_fk_child_col[cc]) {
        score += 4;
      }
      candidates.push_back(CondLpCandidate{
          .score = score,
          .col = static_cast<uint16_t>(cc),
          .range_splits = std::move(range_splits),
      });
    }
    std::ranges::sort(candidates,
                      [](const CondLpCandidate& a, const CondLpCandidate& b) {
                        if (a.score != b.score) {
                          return a.score > b.score;
                        }
                        return a.col < b.col;
                      });
    size_t added_for_k = 0;
    for (CondLpCandidate& cand : candidates) {
      if (added_for_k >= kMaxAutoCondLpPerKey ||
          out.cond_lp.size() >= kMaxAutoCondLpEntries) {
        break;
      }
      const tinylamb::Column& ccol = schema.GetColumn(cand.col);
      out.cond_lp.push_back(CondLpSpec{
          .key_col = kc,
          .key_coll = static_cast<uint8_t>(schema.GetColumn(kc).GetCollation()),
          .key_unique_no_double = k_uniq,
          .cond_col = cand.col,
          .cond_coll = static_cast<uint8_t>(ccol.GetCollation()),
          .cond_is_unsigned = ccol.IsUnsigned(),
          .cond_type = ccol.Type(),
          .range_splits = std::move(cand.range_splits)});
      ++added_for_k;
    }
  }
  // 3. Correlated key-hash samples (CS2) on indexed/FK/PK join keys.
  std::vector<uint16_t> shared_proj;
  shared_proj.reserve(std::min(col_count, kMaxCs2ProjCols));
  for (size_t c = 0; c < col_count && shared_proj.size() < kMaxCs2ProjCols;
       ++c) {
    if (!is_vector_col[c] && IsLpSketchType(schema.GetColumn(c).Type())) {
      shared_proj.push_back(static_cast<uint16_t>(c));
    }
  }
  auto try_add_cs2 = [&](std::vector<uint16_t> kcols) {
    if (out.cs2.size() >= kMaxAutoCs2Entries || kcols.empty() ||
        kcols.size() > kMaxCs2KeyCols || shared_proj.empty()) {
      return;
    }
    std::vector<uint16_t> sorted_k = kcols;
    std::ranges::sort(sorted_k);
    sorted_k.erase(std::ranges::unique(sorted_k).begin(), sorted_k.end());
    if (sorted_k.size() != kcols.size()) {
      return;
    }
    for (const Cs2Spec& prev : out.cs2) {
      std::vector<uint16_t> pk = prev.key_cols;
      std::ranges::sort(pk);
      if (pk == sorted_k) {
        return;
      }
    }
    std::vector<uint16_t> proj = shared_proj;
    for (const uint16_t kc : sorted_k) {
      if (!std::ranges::binary_search(proj, kc)) {
        if (proj.size() >= kMaxCs2ProjCols) {
          return;
        }
        proj.push_back(kc);
        std::ranges::sort(proj);
      }
    }
    Cs2Spec sp;
    sp.key_cols = std::move(kcols);
    sp.key_colls.reserve(sp.key_cols.size());
    for (const uint16_t kc : sp.key_cols) {
      sp.key_colls.push_back(
          static_cast<uint8_t>(schema.GetColumn(kc).GetCollation()));
    }
    sp.proj_cols = std::move(proj);
    sp.proj_is_vec.reserve(sp.proj_cols.size());
    sp.proj_specs.reserve(sp.proj_cols.size());
    for (const uint16_t pc : sp.proj_cols) {
      const tinylamb::Column& col = schema.GetColumn(pc);
      sp.proj_is_vec.push_back(is_vector_col[pc] ? uint8_t{1} : uint8_t{0});
      sp.proj_specs.push_back(StatsColumnSpec{.type = col.Type(),
                                              .collation = col.GetCollation(),
                                              .is_unsigned = col.IsUnsigned(),
                                              .is_json = false});
    }
    out.cs2.push_back(std::move(sp));
  };
  for (const uint16_t kc : key_cands) {
    try_add_cs2({kc});
  }
  for (const CompositeLpSpec& cs : out.comp_lp) {
    if (cs.cols.size() == 2) {
      try_add_cs2(cs.cols);
    }
  }
  // Keep auto LpNorms + CS2 strictly best-effort inside extra_budget.
  size_t per_w_comp = 0;
  for (const CompositeLpSpec& s : out.comp_lp) {
    if (!s.is_unique_no_double) {
      per_w_comp = SatAddSize(
          per_w_comp, LpNormSketch::EstimatedBytesForWidth(out.comp_lp_width));
    }
  }
  size_t per_w_cond = 0;
  for (const CondLpSpec& s : out.cond_lp) {
    if (!s.key_unique_no_double) {
      per_w_cond = SatAddSize(
          per_w_cond,
          SatMulSize(kMaxAutoCondBuckets + 2,
                     LpNormSketch::EstimatedBytesForWidth(kCondLpSketchWidth)));
    }
  }
  size_t per_w_cs2 = SatMulSize(out.cs2.size(), kCs2PerWorkerBudgetBytes);
  const size_t w = std::max<size_t>(1, requested_workers);
  if (SatMulSize(w, SatAddSize(SatAddSize(per_w_comp, per_w_cond), per_w_cs2)) >
      extra_budget) {
    out.cs2.clear();
    per_w_cs2 = 0;
  }
  if (SatMulSize(w, SatAddSize(per_w_comp, per_w_cond)) > extra_budget) {
    out.cond_lp.clear();
    per_w_cond = 0;
    if (SatMulSize(w, per_w_comp) > extra_budget) {
      out.comp_lp.clear();
      per_w_comp = 0;
    }
  }
  out.per_worker_bytes =
      SatAddSize(SatAddSize(per_w_comp, per_w_cond), per_w_cs2);
  return out;
}

// Fast bounded multi-morsel pre-probe (<= 512 rows total across <= 16 pages/
// morsels) to derive disjoint range split points for medium/high-cardinality
// ordered conditioning columns before launching parallel workers.
void ProbeRangeSplitsForCondLp(const Table& target, Transaction& txn,
                               const std::vector<Table::ScanMorsel>& morsels,
                               size_t col_count,
                               std::vector<CondLpSpec>* specs) {
  if (specs == nullptr || specs->empty() || morsels.empty()) {
    return;
  }
  std::vector<size_t> probe_indices;
  for (size_t i = 0; i < specs->size(); ++i) {
    if ((*specs)[i].range_splits.empty() &&
        IsRangeCondLpType((*specs)[i].cond_type)) {
      probe_indices.push_back(i);
    }
  }
  if (probe_indices.empty()) {
    return;
  }
  constexpr size_t kMaxProbeUnits = 16;
  constexpr size_t kMaxTotalProbeRows = 512;
  std::vector<Table::ScanMorsel> fine_morsels;
  const std::vector<Table::ScanMorsel>* units = &morsels;
  if (morsels.size() < kMaxProbeUnits) {
    Status fm_status = Status::kSuccess;
    fine_morsels =
        target.BuildScanMorsels(txn, /*pages_per_morsel=*/1, &fm_status);
    if (fm_status.ok() && fine_morsels.size() > morsels.size()) {
      units = &fine_morsels;
    }
  }
  const size_t nm = std::min(units->size(), kMaxProbeUnits);
  const size_t per_morsel_cap =
      std::max<size_t>(1, kMaxTotalProbeRows / std::max<size_t>(1, nm));
  std::vector<std::vector<Value>> samples(probe_indices.size());
  for (size_t mi = 0; mi < nm; ++mi) {
    const size_t m_idx = nm == 1 ? 0 : ((mi * (units->size() - 1)) / (nm - 1));
    Iterator it = target.BeginMorselScan(txn, (*units)[m_idx]);
    size_t seen = 0;
    for (; it.IsValid() && seen < per_morsel_cap; ++it, ++seen) {
      const Row& row = *it;
      if (row.Count() != col_count) {
        return;
      }
      for (size_t pi = 0; pi < probe_indices.size(); ++pi) {
        const CondLpSpec& sp = (*specs)[probe_indices[pi]];
        const Value& v = row[sp.cond_col];
        if (v.IsNull() ||
            (v.type == ValueType::kDouble &&
             std::isnan(v.value.double_value)) ||
            (v.type == ValueType::kVarChar &&
             (v.IsJson() || v.value.varchar_value.size() > kMaxCondValBytes)) ||
            (v.type == ValueType::kInt64 &&
             v.IsUnsigned() != sp.cond_is_unsigned)) {
          continue;
        }
        Value stored = v;
        if (stored.type == ValueType::kDouble &&
            stored.value.double_value == 0.0) {
          stored = Value(0.0);
        }
        samples[pi].push_back(std::move(stored));
      }
    }
    if (!it.GetStatus().ok()) {
      return;
    }
  }
  for (size_t pi = 0; pi < probe_indices.size(); ++pi) {
    CondLpSpec& sp = (*specs)[probe_indices[pi]];
    std::vector<Value>& vals = samples[pi];
    if (vals.empty()) {
      continue;
    }
    const Collation coll = CollationOf(sp.cond_coll);
    std::ranges::sort(vals, [&](const Value& a, const Value& b) {
      return CompareUnderCollation(a, b, coll) < 0;
    });
    std::vector<Value> uniq;
    uniq.reserve(vals.size());
    for (const Value& v : vals) {
      if (uniq.empty() || CompareUnderCollation(uniq.back(), v, coll) < 0) {
        uniq.push_back(v);
      }
    }
    if (uniq.size() <= CondLpRangeThreshold(sp.cond_type)) {
      continue;
    }
    const size_t target_splits = kMaxAutoCondBuckets - 1;
    sp.range_splits.reserve(target_splits);
    for (size_t s = 1; s <= target_splits; ++s) {
      const size_t idx = (s * vals.size()) / kMaxAutoCondBuckets;
      if (idx == 0 || idx >= vals.size()) {
        continue;
      }
      const Value& cand = vals[idx];
      if (sp.range_splits.empty() ||
          CompareUnderCollation(sp.range_splits.back(), cand, coll) < 0) {
        sp.range_splits.push_back(cand);
      }
    }
  }
}

void AppendAutoExtendedEntries(const std::vector<ColumnStats>& cols,
                               size_t row_count, uint8_t ex_flags,
                               std::span<const CompositeLpSpec> comp_lp_specs,
                               std::span<const CompactLpCounter> comp_lp,
                               std::span<const CondLpSpec> cond_lp_specs,
                               std::span<CondLpCollector> cond_lp,
                               std::span<const Cs2Spec> cs2_specs,
                               std::span<Cs2Collector> cs2,
                               std::vector<ExtendedStatEntry>* combined) {
  const size_t col_count = cols.size();
  size_t total_ext_bytes = 0;
  for (const ExtendedStatEntry& e : *combined) {
    total_ext_bytes = SatAddSize(total_ext_bytes, e.EstimatedMemoryBytes());
  }
  auto try_append = [&](ExtendedStatEntry entry) {
    const size_t eb = entry.EstimatedMemoryBytes();
    if (combined->size() < kMaxExtendedStatsEntries &&
        eb <= kMaxExtendedStatBytes &&
        SatAddSize(total_ext_bytes, eb) <= kMaxExtendedStatsTotalBytes) {
      total_ext_bytes += eb;
      combined->push_back(std::move(entry));
    }
  };
  for (size_t ci = 0; ci < comp_lp_specs.size(); ++ci) {
    const auto ub = comp_lp[ci].ComputeBounds();
    if (!ub.has_value() || comp_lp[ci].total_nn == 0) {
      continue;
    }
    ConditionalLpNorms payload;
    payload.cond_col = kUnconditionalLpCondCol;
    payload.buckets.push_back(ConditionalLpBucket{.cond_kind = 4,
                                                  .bucket_flags = 0,
                                                  .exact_flags = ex_flags,
                                                  .val_lo = {},
                                                  .val_hi = {},
                                                  .l1 = ub->l1,
                                                  .l2 = ub->l2,
                                                  .l4 = ub->l4,
                                                  .linf = ub->linf});
    try_append(ExtendedStatEntry{.user_declared = false,
                                 .is_sampled = false,
                                 .stat_name = {},
                                 .cols = comp_lp_specs[ci].cols,
                                 .payload = std::move(payload)});
  }
  for (size_t ci = 0; ci < cond_lp_specs.size(); ++ci) {
    const CondLpSpec& cs = cond_lp_specs[ci];
    CondLpCollector& col = cond_lp[ci];
    const bool is_range = col.fixed_range_mode || col.adaptive_range_mode;
    if (!is_range && col.exact_buckets.empty() &&
        col.null_bucket.total_nn == 0) {
      continue;
    }
    const ColumnStats& cond_cs = cols[cs.cond_col];
    const StatsColumnSpec cond_spec{.type = cond_cs.Type(),
                                    .collation = cond_cs.CollationId(),
                                    .is_unsigned = cond_cs.IsUnsigned(),
                                    .is_json = cond_cs.IsJson()};
    const Collation coll = CollationOf(cs.cond_coll);
    ConditionalLpNorms payload;
    payload.cond_col = cs.cond_col;
    std::optional<CompactLpCounter> folded_residual;
    auto fold_into_residual = [&](const CompactLpCounter& src) {
      if (!folded_residual.has_value()) {
        folded_residual.emplace(col.width, col.unique);
        folded_residual->Merge(col.residual_bucket);
      }
      folded_residual->Merge(src);
    };
    bool ok = true;
    if (is_range) {
      if (!col.fixed_range_mode) {
        while (col.adaptive_ranges.size() > kMaxAutoCondBuckets) {
          CondLpCollector::CoalesceAdaptiveStep(&col.adaptive_ranges);
        }
      }
      const std::vector<CondLpRangeBucket>& final_ranges =
          col.fixed_range_mode ? col.range_bins : col.adaptive_ranges;
      bool any_non_empty = false;
      for (const CondLpRangeBucket& rb : final_ranges) {
        if (rb.has_val && rb.counter.total_nn > 0) {
          any_non_empty = true;
          break;
        }
      }
      if (!any_non_empty && col.null_bucket.total_nn == 0 &&
          col.residual_bucket.total_nn == 0) {
        continue;
      }
      for (const CondLpRangeBucket& rb : final_ranges) {
        if (!rb.has_val || rb.counter.total_nn == 0) {
          continue;
        }
        if (!IsValidStatsValueV9(rb.min_val, cond_spec, /*allow_nan=*/false) ||
            !IsValidStatsValueV9(rb.max_val, cond_spec, /*allow_nan=*/false) ||
            CompareUnderCollation(rb.min_val, rb.max_val, coll) > 0) {
          fold_into_residual(rb.counter);
          continue;
        }
        const auto ub = rb.counter.ComputeBounds();
        if (!ub.has_value()) {
          ok = false;
          break;
        }
        // bucket_flags = 0x03 (lo_inc | hi_inc, non-truncated exact extrema).
        payload.buckets.push_back(ConditionalLpBucket{.cond_kind = 1,
                                                      .bucket_flags = 0x03U,
                                                      .exact_flags = ex_flags,
                                                      .val_lo = rb.min_val,
                                                      .val_hi = rb.max_val,
                                                      .l1 = ub->l1,
                                                      .l2 = ub->l2,
                                                      .l4 = ub->l4,
                                                      .linf = ub->linf});
      }
    } else {
      // Equality mode: keep top kMaxAutoCondBuckets if adaptive-enabled
      // collector accumulated between 17..adaptive_range_trigger exact values.
      std::vector<size_t> order(col.exact_buckets.size());
      for (size_t i = 0; i < order.size(); ++i) {
        order[i] = i;
      }
      bool extra_overflow = false;
      if (order.size() > kMaxAutoCondBuckets) {
        std::ranges::sort(order, [&](size_t a, size_t b) {
          return col.exact_buckets[a].counter.total_nn >
                 col.exact_buckets[b].counter.total_nn;
        });
        for (size_t i = kMaxAutoCondBuckets; i < order.size(); ++i) {
          fold_into_residual(col.exact_buckets[order[i]].counter);
        }
        order.resize(kMaxAutoCondBuckets);
        extra_overflow = true;
      }
      std::ranges::sort(order, [&](size_t a, size_t b) {
        return CompareUnderCollation(col.exact_buckets[a].cond_val,
                                     col.exact_buckets[b].cond_val, coll) < 0;
      });
      for (const size_t bi : order) {
        const CondLpEntryBucket& b = col.exact_buckets[bi];
        if (!IsValidStatsValueV9(b.cond_val, cond_spec, /*allow_nan=*/false)) {
          fold_into_residual(b.counter);
          continue;
        }
        const auto ub = b.counter.ComputeBounds();
        if (!ub.has_value()) {
          ok = false;
          break;
        }
        payload.buckets.push_back(ConditionalLpBucket{.cond_kind = 0,
                                                      .bucket_flags = 0,
                                                      .exact_flags = ex_flags,
                                                      .val_lo = b.cond_val,
                                                      .val_hi = {},
                                                      .l1 = ub->l1,
                                                      .l2 = ub->l2,
                                                      .l4 = ub->l4,
                                                      .linf = ub->linf});
      }
      (void)extra_overflow;
    }
    if (!ok || (payload.buckets.empty() && col.null_bucket.total_nn == 0)) {
      continue;
    }
    if (col.null_bucket.total_nn > 0) {
      const auto ub = col.null_bucket.ComputeBounds();
      if (!ub.has_value()) {
        continue;
      }
      payload.buckets.push_back(ConditionalLpBucket{.cond_kind = 3,
                                                    .bucket_flags = 0,
                                                    .exact_flags = ex_flags,
                                                    .val_lo = {},
                                                    .val_hi = {},
                                                    .l1 = ub->l1,
                                                    .l2 = ub->l2,
                                                    .l4 = ub->l4,
                                                    .linf = ub->linf});
    }
    const CompactLpCounter& eff_res =
        folded_residual.has_value() ? *folded_residual : col.residual_bucket;
    // Always emit the residual bucket (even when l1 == 0) in range mode or
    // when non-overflowed/non-empty so consumers have a completeness proof.
    if (is_range || eff_res.total_nn > 0 || !col.overflowed) {
      const auto ub = eff_res.ComputeBounds();
      if (!ub.has_value()) {
        continue;
      }
      payload.buckets.push_back(ConditionalLpBucket{.cond_kind = 2,
                                                    .bucket_flags = 0,
                                                    .exact_flags = ex_flags,
                                                    .val_lo = {},
                                                    .val_hi = {},
                                                    .l1 = ub->l1,
                                                    .l2 = ub->l2,
                                                    .l4 = ub->l4,
                                                    .linf = ub->linf});
    }
    if (!payload.buckets.empty() &&
        payload.buckets.size() <= kMaxConditionalLpBuckets) {
      try_append(ExtendedStatEntry{.user_declared = false,
                                   .is_sampled = false,
                                   .stat_name = {},
                                   .cols = {cs.key_col},
                                   .payload = std::move(payload)});
    }
  }
  if (row_count > 0 && !cs2_specs.empty()) {
    std::vector<StatsColumnSpec> all_specs;
    all_specs.reserve(col_count);
    for (size_t c = 0; c < col_count; ++c) {
      const ColumnStats& cs = cols[c];
      all_specs.push_back(StatsColumnSpec{.type = cs.Type(),
                                          .collation = cs.CollationId(),
                                          .is_unsigned = cs.IsUnsigned(),
                                          .is_json = cs.IsJson()});
    }
    for (size_t ci = 0; ci < cs2_specs.size(); ++ci) {
      const Cs2Spec& sp = cs2_specs[ci];
      Cs2Collector& col = cs2[ci];
      if (col.source_nn_rows == 0) {
        continue;
      }
      size_t budget = kTargetCs2PayloadBytes;
      for (int attempt = 0; attempt < 5; ++attempt) {
        col.Compact(kTargetCs2SampleRows, budget);
        if (col.items.empty()) {
          break;
        }
        const size_t pcount = sp.proj_cols.size();
        const size_t nrows = col.items.size();
        bool any_trunc = false;
        for (const Cs2Item& it : col.items) {
          if (!it.trunc_bits.empty()) {
            any_trunc = true;
            break;
          }
        }
        Cs2CorrelatedSample payload;
        payload.hash_seed = kCs2HashSeed;
        payload.hash_algo = kCs2HashAlgoV1;
        payload.key_cols = sp.key_cols;
        payload.threshold_u64 = col.threshold;
        payload.source_nn_rows = col.source_nn_rows;
        payload.proj_cols = sp.proj_cols;
        if (any_trunc) {
          const uint64_t total_cells = static_cast<uint64_t>(nrows) * pcount;
          payload.cell_trunc_mask.assign(
              static_cast<size_t>((total_cells + 7U) >> 3U), 0);
        }
        payload.rows.reserve(nrows);
        for (size_t r = 0; r < nrows; ++r) {
          const Cs2Item& it = col.items[r];
          std::vector<Value> row_vals = it.values;
          for (size_t j = 0; j < pcount; ++j) {
            const bool was_trunc =
                !it.trunc_bits.empty() && IsMaskBitSet(it.trunc_bits, j);
            const bool bad_json =
                !was_trunc && !row_vals[j].IsNull() &&
                !IsValidStatsValueV9(row_vals[j], all_specs[sp.proj_cols[j]],
                                     /*allow_nan=*/true);
            if (was_trunc || bad_json) {
              if (bad_json) {
                row_vals[j] = Value{};
              }
              if (payload.cell_trunc_mask.empty()) {
                const uint64_t total_cells =
                    static_cast<uint64_t>(nrows) * pcount;
                payload.cell_trunc_mask.assign(
                    static_cast<size_t>((total_cells + 7U) >> 3U), 0);
              }
              MarkMaskBit(&payload.cell_trunc_mask,
                          (static_cast<uint64_t>(r) * pcount) + j);
            }
          }
          payload.rows.push_back(Cs2SampleRow{.key_hash = it.key_hash,
                                              .weight = it.weight,
                                              .values = std::move(row_vals)});
        }
        std::vector<uint16_t> entry_cols = sp.key_cols;
        std::ranges::sort(entry_cols);
        ExtendedStatEntry entry{.user_declared = false,
                                .is_sampled = false,
                                .stat_name = {},
                                .cols = std::move(entry_cols),
                                .payload = std::move(payload)};
        auto enc = EncodeExtendedStatV9(entry, all_specs, U64(row_count),
                                        /*table_is_sampled=*/false);
        if (enc.HasValue() && enc.Value().size() <= kMaxExtendedStatBytes) {
          try_append(std::move(entry));
          break;
        }
        if (col.items.size() <= 1 || budget < 1024) {
          break;
        }
        budget = (budget * 3) / 4;
      }
    }
  }
}

void TightenUniqueConditionalLpNorms(const std::vector<bool>& unique_cols,
                                     const std::vector<ColumnStats>& cols,
                                     std::vector<ExtendedStatEntry>* entries) {
  if (entries == nullptr || entries->empty()) {
    return;
  }
  for (ExtendedStatEntry& e : *entries) {
    if (e.is_sampled || e.cols.size() != 1) {
      continue;
    }
    const uint16_t kc = e.cols[0];
    if (kc >= unique_cols.size() || !unique_cols[kc] || kc >= cols.size() ||
        cols[kc].NanCount() > 1) {
      continue;
    }
    auto* lp = std::get_if<ConditionalLpNorms>(&e.payload);
    if (lp == nullptr || lp->cond_col == kUnconditionalLpCondCol) {
      continue;
    }
    for (ConditionalLpBucket& b : lp->buckets) {
      if (b.exact_flags == 0 || !std::isfinite(b.l1) || b.l1 < 0.0) {
        continue;
      }
      const uint64_t nn = U64(SafeRoundToSize(std::max(0.0, std::ceil(b.l1))));
      const ExactLpNorms en = ComputeExactUniqueNorms(nn);
      b.l1 = std::max(b.l1, en.l1);
      b.l2 = std::min(b.l2 > 0.0 ? b.l2 : en.l2, en.l2);
      b.l4 = std::min(b.l4 > 0.0 ? b.l4 : en.l4, en.l4);
      b.linf = std::min(b.linf > 0.0 ? b.linf : en.linf, en.linf);
      b.exact_flags = 0x03U;
    }
  }
}

}  // namespace

Status TableStatistics::Update(Transaction& txn, const Table& target,
                               QueryMemoryGrant* grant,
                               const AnalyzeOptions& options) {
  QueryMemoryGrant* effective_grant = ResolveStatsGrant(grant);
  const Schema& schema = target.GetSchema();
  const size_t schema_cols = schema.ColumnCount();
  if (options.sample_rate.has_value()) {
    const double r = *options.sample_rate;
    if (!std::isfinite(r) || r <= 0.0 || r > 1.0) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ANALYZE SAMPLE_RATE must be in (0.0, 1.0]");
    }
  }
  if (options.sample_rows.has_value()) {
    const size_t n = *options.sample_rows;
    if (n < 32 || n > kMaxRowSampleRows) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ANALYZE SAMPLE_ROWS must be in [32, 4096]");
    }
  }
  std::vector<uint8_t> collect_col(schema_cols, 1);
  bool is_subset = false;
  if (!options.columns.empty()) {
    collect_col.assign(schema_cols, 0);
    for (const std::string& cn : options.columns) {
      const int off = schema.Offset(ColumnName("", cn));
      if (off < 0 || static_cast<size_t>(off) >= schema_cols) {
        return StatusError(StatusCode::kNotExists,
                           "ANALYZE column not found: " + cn);
      }
      collect_col[static_cast<size_t>(off)] = 1;
    }
    is_subset =
        std::ranges::any_of(collect_col, [](uint8_t v) { return v == 0; });
  }
  const bool explicit_sampled = !options.full_scan &&
                                options.sample_rate.has_value() &&
                                *options.sample_rate < 1.0;
  const bool allow_tlcs_shortcut = !options.full_scan && !is_subset &&
                                   !explicit_sampled &&
                                   !options.sample_rows.has_value();
  const auto prev_stats = stats_;
  const uint64_t prev_layout_gen = layout_generation_;
  const auto prev_ext = extended_stats_;
  const auto& target_inc = target.IncarnationState();
  const uint64_t generation = target.LayoutGeneration();
  const uint64_t start_mutations =
      target_inc != nullptr ? target_inc->CumulativeMutations() : 0;
  const uint64_t start_rewrites =
      target_inc != nullptr ? target_inc->CumulativeRewrites() : 0;
  auto try_load_tlcs_stats = [&](std::string_view encoded, uint64_t total_rows,
                                 Status* err_out) -> bool {
    if (encoded.empty() || generation == 0 || target.RowsRewrittenInPlace()) {
      return false;
    }
    auto decoded_or = DecodeTlcsStatsV9(encoded, schema.ColumnCount());
    if (!decoded_or.HasValue()) {
      *err_out = decoded_or.GetStatus();
      return false;
    }
    if (target.LayoutGeneration() != generation) {
      return false;
    }
    TlcsStatsBundle decoded = decoded_or.MoveValue();
    const size_t col_count = schema.ColumnCount();
    std::vector<bool> is_vector_col(col_count, false);
    for (size_t i = 0; i < col_count; ++i) {
      if (schema.GetColumn(i).IsVector()) {
        is_vector_col[i] = true;
        if (total_rows > 0 && !decoded.columns[i].VectorStats().has_value()) {
          return false;
        }
      }
    }
    const std::vector<bool> is_unique_col =
        ComputeEnforcedUniqueSingleCols(target);
    const std::vector<bool> has_search_index_col =
        BuildSearchIndexCols(target, col_count);
    size_t total_prefix_hlls = 0;
    const std::vector<CompositeIndexPrefixSpec> prefix_specs =
        BuildCompositePrefixSpecs(target, col_count, &total_prefix_hlls);

    // Determine which auto extended stats, composite prefix HLLs, or
    // search-index bigram tables are not already satisfied by TLCSST09.
    const size_t avail_bytes = AvailableStatsMemoryBytes(effective_grant);
    const size_t est_workers = ParallelWorkerCount(8);
    const AutoExtendedSpecs wanted_ext = BuildAutoExtendedSpecs(
        schema, &target, is_vector_col, is_unique_col, &decoded.columns,
        kDefaultLpCmWidth, avail_bytes / 2, est_workers);

    auto has_embedded_comp = [&](const CompositeLpSpec& sp) -> bool {
      for (const uint16_t c : sp.cols) {
        if (decoded.columns[c].NonNullCount() == 0) {
          return true;
        }
      }
      if (decoded.extended_stats == nullptr) {
        return false;
      }
      for (const ExtendedStatEntry& e : *decoded.extended_stats) {
        if (e.user_declared || e.is_sampled || e.cols != sp.cols) {
          continue;
        }
        const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload);
        if (lp != nullptr && lp->cond_col == kUnconditionalLpCondCol &&
            lp->buckets.size() == 1 && lp->buckets[0].exact_flags == 0x03U) {
          return true;
        }
      }
      return false;
    };
    auto has_embedded_cond = [&](const CondLpSpec& sp) -> bool {
      if (decoded.columns[sp.key_col].NonNullCount() == 0) {
        return true;
      }
      if (decoded.extended_stats == nullptr) {
        return false;
      }
      for (const ExtendedStatEntry& e : *decoded.extended_stats) {
        if (e.user_declared || e.is_sampled || e.cols.size() != 1 ||
            e.cols[0] != sp.key_col) {
          continue;
        }
        const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload);
        if (lp != nullptr && lp->cond_col == sp.cond_col &&
            !lp->buckets.empty() &&
            std::ranges::all_of(lp->buckets, [](const ConditionalLpBucket& b) {
              return b.exact_flags == 0x03U;
            })) {
          if (!sp.range_splits.empty()) {
            const bool has_range = std::ranges::any_of(
                lp->buckets,
                [](const ConditionalLpBucket& b) { return b.cond_kind == 1; });
            if (!has_range) {
              continue;
            }
          }
          return true;
        }
      }
      return false;
    };
    auto has_embedded_cs2 = [&](const Cs2Spec& sp) -> bool {
      for (const uint16_t kc : sp.key_cols) {
        if (decoded.columns[kc].NonNullCount() == 0) {
          return true;
        }
      }
      if (decoded.extended_stats == nullptr) {
        return false;
      }
      std::vector<uint16_t> sorted_k = sp.key_cols;
      std::ranges::sort(sorted_k);
      for (const ExtendedStatEntry& e : *decoded.extended_stats) {
        if (e.user_declared || e.is_sampled) {
          continue;
        }
        const auto* c2 = std::get_if<Cs2CorrelatedSample>(&e.payload);
        if (c2 == nullptr) {
          continue;
        }
        std::vector<uint16_t> ek = c2->key_cols;
        std::ranges::sort(ek);
        if (ek == sorted_k) {
          return true;
        }
      }
      return false;
    };

    std::vector<CompositeLpSpec> missing_comp;
    for (const CompositeLpSpec& sp : wanted_ext.comp_lp) {
      if (!has_embedded_comp(sp)) {
        missing_comp.push_back(sp);
      }
    }
    std::vector<CondLpSpec> missing_cond;
    for (const CondLpSpec& sp : wanted_ext.cond_lp) {
      if (!has_embedded_cond(sp)) {
        missing_cond.push_back(sp);
      }
    }
    std::vector<Cs2Spec> missing_cs2;
    for (const Cs2Spec& sp : wanted_ext.cs2) {
      if (!has_embedded_cs2(sp)) {
        missing_cs2.push_back(sp);
      }
    }
    std::vector<size_t> missing_search_cols;
    for (size_t c = 0; c < col_count; ++c) {
      if (has_search_index_col[c] &&
          schema.GetColumn(c).Type() == ValueType::kVarChar &&
          !decoded.columns[c].IsJson() &&
          decoded.columns[c].NonNullCount() > 0) {
        missing_search_cols.push_back(c);
      }
    }
    size_t tlcs_expr_collector_count = 0;
    const std::vector<ExprStatEntryPlan> tlcs_expr_plans =
        BuildExprStatPlans(schema, is_vector_col, options.ext_stats_defs,
                           &tlcs_expr_collector_count);
    const bool need_prefix_hlls = total_prefix_hlls > 0 && total_rows > 0;
    const bool need_supplement =
        total_rows > 0 &&
        (!missing_comp.empty() || !missing_cond.empty() ||
         !missing_cs2.empty() || need_prefix_hlls ||
         !missing_search_cols.empty() || !tlcs_expr_plans.empty());

    std::vector<Table::ScanMorsel> supp_morsels;
    std::vector<HllSketch> supp_prefix_hlls;
    std::vector<ExprColumnCollector> tlcs_expr_collectors;
    std::vector<ExtendedStatEntry> auto_entries;
    if (decoded.extended_stats != nullptr) {
      for (const ExtendedStatEntry& e : *decoded.extended_stats) {
        if (!e.user_declared) {
          auto_entries.push_back(e);
        }
      }
    }

    if (need_supplement) {
      if (txn.HasCommitsAfterSnapshot() && txn.HasAnyPageVersionChains()) {
        return false;
      }
      StatusOr<TableLease> supp_lease_or = target.AcquireLease(txn.ID());
      if (!supp_lease_or.HasValue()) {
        *err_out = supp_lease_or.GetStatus();
        return false;
      }
      Status ms = Status::kSuccess;
      supp_morsels = target.BuildScanMorsels(txn, /*pages_per_morsel=*/8, &ms);
      if (!ms.ok()) {
        *err_out = ms;
        return false;
      }
      struct SuppWorkerState {
        std::vector<HllSketch> prefix_hlls;
        std::vector<CompactLpCounter> comp_lp;
        std::vector<CondLpCollector> cond_lp;
        std::vector<Cs2Collector> cs2;
        std::vector<std::unique_ptr<BigramCollector>> search_bigrams;
        std::vector<ExprColumnCollector> expr_collectors;
        StatsMemoryTracker mem;
        size_t scanned_rows{0};
        Status status{Status::kSuccess};

        [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept {
          size_t total =
              sizeof(*this) + (prefix_hlls.capacity() * sizeof(HllSketch));
          for (const HllSketch& h : prefix_hlls) {
            total = SatAddSize(total, h.MemoryBytes());
          }
          for (const CompactLpCounter& cl : comp_lp) {
            total = SatAddSize(total, cl.MemoryBytes());
          }
          for (const CondLpCollector& cl : cond_lp) {
            total = SatAddSize(total, cl.MemoryBytes());
          }
          for (const Cs2Collector& cc : cs2) {
            total = SatAddSize(total, cc.MemoryBytes());
          }
          for (const auto& bg : search_bigrams) {
            if (bg != nullptr) {
              total = SatAddSize(total, bg->MemoryBytes());
            }
          }
          for (const ExprColumnCollector& ec : expr_collectors) {
            total = SatAddSize(total, ec.EstimatedMemoryBytes());
          }
          return total;
        }
      };
      const size_t req_w = supp_morsels.size() >= 2
                               ? ParallelWorkerCount(supp_morsels.size())
                               : 1;
      const size_t per_w_est = SatAddSize(
          SatMulSize(total_prefix_hlls, HllSketch::kNumRegisters),
          SatAddSize(
              wanted_ext.per_worker_bytes,
              SatAddSize(
                  SatMulSize(missing_search_cols.size(), size_t{64} << 10),
                  SatMulSize(tlcs_expr_collector_count, size_t{128} << 10))));
      const size_t max_w_mem =
          per_w_est > 0 ? std::max<size_t>(1, avail_bytes / per_w_est) : req_w;
      const size_t nworkers = std::min(req_w, max_w_mem);
      if (nworkers >= 2) {
        ProbeRangeSplitsForCondLp(target, txn, supp_morsels, col_count,
                                  &missing_cond);
      }
      std::vector<SuppWorkerState> sw(nworkers);
      for (size_t w = 0; w < nworkers; ++w) {
        const uint64_t salt = U64(w) * 0xBF58476D1CE4E5B9ULL;
        sw[w].mem = StatsMemoryTracker(effective_grant);
        sw[w].prefix_hlls.resize(total_prefix_hlls);
        sw[w].comp_lp.reserve(missing_comp.size());
        for (const CompositeLpSpec& cs : missing_comp) {
          sw[w].comp_lp.emplace_back(wanted_ext.comp_lp_width,
                                     cs.is_unique_no_double);
        }
        sw[w].cond_lp.reserve(missing_cond.size());
        for (const CondLpSpec& cs : missing_cond) {
          sw[w].cond_lp.emplace_back(
              kCondLpSketchWidth, cs.key_unique_no_double, cs.range_splits,
              /*enable_adaptive_range=*/cs.range_splits.empty() &&
                  IsRangeCondLpType(cs.cond_type),
              CondLpRangeThreshold(cs.cond_type));
        }
        sw[w].cs2.resize(missing_cs2.size());
        sw[w].search_bigrams.resize(missing_search_cols.size());
        sw[w].expr_collectors.reserve(tlcs_expr_collector_count);
        for (const ExprStatEntryPlan& ep : tlcs_expr_plans) {
          for (const ExprStatTargetPlan& tp : ep.targets) {
            sw[w].expr_collectors.emplace_back(
                tp.hint_type, salt, kStatSampleSize, /*sketch=*/true,
                /*lp_w=*/0, /*bigram=*/true, tp.hint_bool);
          }
        }
        if (!sw[w].mem.SyncTo(sw[w].EstimatedMemoryBytes(),
                              /*allow_reclaim=*/true)) {
          *err_out = StatusError(StatusCode::kMemoryLimitExceeded,
                                 "ANALYZE exceeded query memory budget");
          return false;
        }
      }
      const Status scan_st = RunRowScanPass(
          target, txn, supp_morsels, nworkers, sw, col_count,
          [&](const Row& row, SuppWorkerState& ws) -> Status {
            ++ws.scanned_rows;
            for (const CompositeIndexPrefixSpec& ps : prefix_specs) {
              uint64_t h = kMultiColTupleHashSeed;
              for (size_t k = 0; k < ps.keys.size(); ++k) {
                const Value& v = row[ps.keys[k]];
                const uint64_t ch =
                    v.IsNull() ? 0x9E3779B97F4A7C15ULL
                               : StatsHashValueV9(v, ps.collations[k],
                                                  kMultiColTupleHashSeed);
                h = HashCombine64(h, ch);
                if (k >= 1) {
                  ws.prefix_hlls[ps.hll_base + (k - 1)].AddHash(
                      SplitMix64Finalizer(h));
                }
              }
            }
            for (size_t ci = 0; ci < missing_comp.size(); ++ci) {
              const CompositeLpSpec& cs = missing_comp[ci];
              bool any_null = false;
              uint64_t h = kMultiColTupleHashSeed;
              for (size_t k = 0; k < cs.cols.size(); ++k) {
                const Value& v = row[cs.cols[k]];
                if (v.IsNull()) {
                  any_null = true;
                  break;
                }
                if (!cs.is_unique_no_double) {
                  h = HashCombine64(h,
                                    StatsHashValueV9(v, cs.collations[k],
                                                     kMultiColTupleHashSeed));
                }
              }
              if (!any_null) {
                ws.comp_lp[ci].Add(SplitMix64Finalizer(h));
              }
            }
            for (size_t ci = 0; ci < missing_cond.size(); ++ci) {
              const CondLpSpec& cs = missing_cond[ci];
              const Value& kv = row[cs.key_col];
              if (kv.IsNull()) {
                continue;
              }
              const uint64_t kh =
                  cs.key_unique_no_double
                      ? 0ULL
                      : StatsHashValueV9(kv, cs.key_coll, kMcvHashSeed);
              ws.cond_lp[ci].Add(row[cs.cond_col], cs.cond_coll,
                                 cs.cond_is_unsigned, kh);
            }
            for (size_t ci = 0; ci < missing_cs2.size(); ++ci) {
              ws.cs2[ci].AddRow(row, missing_cs2[ci]);
            }
            for (size_t si = 0; si < missing_search_cols.size(); ++si) {
              const Value& v = row[missing_search_cols[si]];
              if (v.IsNull() || v.type != ValueType::kVarChar || v.IsJson()) {
                continue;
              }
              if (ws.search_bigrams[si] == nullptr) {
                ws.search_bigrams[si] = std::make_unique<BigramCollector>(10);
              }
              ws.search_bigrams[si]->AddDoc(v.value.varchar_value,
                                            /*has_search_index=*/true);
            }
            if (!tlcs_expr_plans.empty()) {
              EvaluateExprPlansOnRow(row, schema, tlcs_expr_plans,
                                     ws.expr_collectors);
            }
            if (ws.scanned_rows == 1 || (ws.scanned_rows & 255U) == 0) {
              if (!ws.mem.SyncTo(ws.EstimatedMemoryBytes(),
                                 /*allow_reclaim=*/false)) {
                return StatusError(StatusCode::kMemoryLimitExceeded,
                                   "ANALYZE exceeded query memory budget");
              }
            }
            return Status::kSuccess;
          });
      if (!scan_st.ok()) {
        *err_out = scan_st;
        return false;
      }
      for (size_t w = 1; w < nworkers; ++w) {
        sw[0].scanned_rows += sw[w].scanned_rows;
        for (size_t h = 0; h < total_prefix_hlls; ++h) {
          sw[0].prefix_hlls[h].Merge(sw[w].prefix_hlls[h]);
        }
        for (size_t ci = 0; ci < missing_comp.size(); ++ci) {
          sw[0].comp_lp[ci].Merge(sw[w].comp_lp[ci]);
        }
        for (size_t ci = 0; ci < missing_cond.size(); ++ci) {
          sw[0].cond_lp[ci].Merge(sw[w].cond_lp[ci],
                                  missing_cond[ci].cond_coll);
        }
        for (size_t ci = 0; ci < missing_cs2.size(); ++ci) {
          sw[0].cs2[ci].Merge(std::move(sw[w].cs2[ci]));
        }
        for (size_t si = 0; si < missing_search_cols.size(); ++si) {
          if (sw[w].search_bigrams[si] != nullptr) {
            if (sw[0].search_bigrams[si] == nullptr) {
              sw[0].search_bigrams[si] = std::move(sw[w].search_bigrams[si]);
            } else {
              sw[0].search_bigrams[si]->Merge(*sw[w].search_bigrams[si]);
            }
          }
        }
        for (size_t ei = 0; ei < tlcs_expr_collector_count; ++ei) {
          sw[0].expr_collectors[ei].MergeOrdered(
              std::move(sw[w].expr_collectors[ei]));
        }
        sw[w].mem.ReleaseAll();
      }
      if (target.LayoutGeneration() != generation ||
          sw[0].scanned_rows != total_rows) {
        return false;
      }
      for (size_t si = 0; si < missing_search_cols.size(); ++si) {
        const size_t c = missing_search_cols[si];
        const uint64_t nn = U64(decoded.columns[c].NonNullCount());
        if (sw[0].search_bigrams[si] != nullptr) {
          decoded.columns[c].SetBigramDf(sw[0].search_bigrams[si]->Finish(
              nn, nn, /*pop_scale=*/1.0, kMaxBigramTopCount));
        } else {
          auto empty_bd = std::make_shared<BigramDfStats>();
          empty_bd->doc_count = nn;
          decoded.columns[c].SetBigramDf(std::move(empty_bd));
        }
      }
      // Drop any superseded auto entries (e.g. non-exact LpNorms replaced by
      // the supplemental pass) before appending freshly collected entries.
      std::erase_if(auto_entries, [&](const ExtendedStatEntry& e) {
        if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload)) {
          if (lp->cond_col == kUnconditionalLpCondCol) {
            return std::ranges::any_of(
                missing_comp,
                [&](const CompositeLpSpec& sp) { return e.cols == sp.cols; });
          }
          if (e.cols.size() == 1) {
            return std::ranges::any_of(missing_cond, [&](const CondLpSpec& sp) {
              return e.cols[0] == sp.key_col && lp->cond_col == sp.cond_col;
            });
          }
        } else if (const auto* c2 =
                       std::get_if<Cs2CorrelatedSample>(&e.payload)) {
          std::vector<uint16_t> ek = c2->key_cols;
          std::ranges::sort(ek);
          return std::ranges::any_of(missing_cs2, [&](const Cs2Spec& sp) {
            std::vector<uint16_t> sk = sp.key_cols;
            std::ranges::sort(sk);
            return ek == sk;
          });
        }
        return false;
      });
      AppendAutoExtendedEntries(
          decoded.columns, static_cast<size_t>(total_rows), /*ex_flags=*/0x03U,
          missing_comp, sw[0].comp_lp, missing_cond, sw[0].cond_lp, missing_cs2,
          sw[0].cs2, &auto_entries);
      supp_prefix_hlls = std::move(sw[0].prefix_hlls);
      tlcs_expr_collectors = std::move(sw[0].expr_collectors);
    } else if (!tlcs_expr_plans.empty()) {
      tlcs_expr_collectors.reserve(tlcs_expr_collector_count);
      for (const ExprStatEntryPlan& ep : tlcs_expr_plans) {
        for (const ExprStatTargetPlan& tp : ep.targets) {
          tlcs_expr_collectors.emplace_back(tp.hint_type, /*s=*/0, 1,
                                            /*sketch=*/false, /*lp_w=*/0,
                                            /*bigram=*/false, tp.hint_bool);
        }
      }
    }

    std::optional<PhysicalTableStats> phys;
    std::vector<IndexStats> idx_stats;
    if (const Status ps = PopulatePhysicalIndexAndSynopsisStats(
            txn, target, need_supplement ? &supp_morsels : nullptr,
            need_prefix_hlls ? &prefix_specs : nullptr,
            need_prefix_hlls ? &supp_prefix_hlls : nullptr,
            /*block_sampled=*/false, /*block_scale=*/1.0, total_rows,
            generation, decoded.row_sample.get(), &decoded.columns, &phys,
            &idx_stats);
        !ps.ok()) {
      *err_out = ps;
      return false;
    }
    if (target.LayoutGeneration() != generation) {
      return false;
    }
    TightenUniqueConditionalLpNorms(is_unique_col, decoded.columns,
                                    &auto_entries);
    row_count_ = static_cast<size_t>(total_rows);
    stats_ =
        std::make_shared<std::vector<ColumnStats>>(std::move(decoded.columns));
    row_sample_ = std::move(decoded.row_sample);
    std::vector<ExtendedStatEntry> merged_ext;
    if (!options.ext_stats_defs.empty() && row_sample_ != nullptr) {
      if (auto built_ext = BuildMultiColStatsEntries(
              schema, *stats_, row_sample_.get(),
              static_cast<size_t>(total_rows), /*block_sampled=*/false,
              options.ext_stats_defs)) {
        merged_ext = *built_ext;
      }
    }
    if (!tlcs_expr_plans.empty()) {
      AppendFinishedExprStatEntries(tlcs_expr_plans, tlcs_expr_collectors,
                                    /*block_sampled=*/false,
                                    /*block_scale=*/1.0,
                                    /*clear_proofs=*/true, &merged_ext);
    }
    if (!auto_entries.empty()) {
      size_t total_b = 0;
      for (const ExtendedStatEntry& e : merged_ext) {
        total_b = SatAddSize(total_b, e.EstimatedMemoryBytes());
      }
      for (ExtendedStatEntry& e : auto_entries) {
        const size_t eb = e.EstimatedMemoryBytes();
        if (!e.user_declared && merged_ext.size() < kMaxExtendedStatsEntries &&
            eb <= kMaxExtendedStatBytes &&
            SatAddSize(total_b, eb) <= kMaxExtendedStatsTotalBytes) {
          total_b += eb;
          merged_ext.push_back(std::move(e));
        }
      }
    }
    extended_stats_ = merged_ext.empty()
                          ? nullptr
                          : std::make_shared<std::vector<ExtendedStatEntry>>(
                                std::move(merged_ext));
    const std::vector<uint8_t> fd_priority =
        BuildFdPriority(target, schema, options.ext_stats_defs);
    const bool any_fd_priority =
        std::ranges::any_of(fd_priority, [](uint8_t v) { return v != 0; });
    if (row_sample_ != nullptr &&
        (any_fd_priority || extended_stats_ != nullptr)) {
      const bool fd_exact = row_sample_->rows.size() == row_count_;
      functional_deps_ = DetectFunctionalDependencies(
          schema, *stats_, row_sample_.get(), fd_exact, row_count_,
          &fd_priority, extended_stats_.get());
    } else {
      functional_deps_ = std::move(decoded.functional_deps);
    }
    SetPhysicalStats(std::move(phys));
    SetIndexStats(std::move(idx_stats));
    is_measured_ = decoded.is_measured;
    is_sampled_ = false;
    sample_rate_ = is_measured_ ? 1.0 : 0.0;
    layout_generation_ = generation;
    modification_count_ = 0;
    deleted_modification_count_ = 0;
    unanalyzed_delta_upper_.reset();
    if (target_inc != nullptr && generation != 0 && txn.ID() != 0 &&
        txn.IsManagerAttached() &&
        !target_inc->HasOtherActiveWriters(txn.ID())) {
      const uint64_t preimage_bound =
          txn.HasAnyPageVersionChains() ? start_rewrites : 0;
      target_inc->RecordAnalyzedStatsBaseline(generation, start_mutations,
                                              preimage_bound);
    }
    analyzed_at_ms_ = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::system_clock::now().time_since_epoch())
                          .count();
    return true;
  };
  Status tlcs_err = Status::kSuccess;
  if (allow_tlcs_shortcut) {
    if (auto tlcs = target.GetLSTableStore();
        tlcs && tlcs->is_persistent_tlcs &&
        tlcs->layout_generation == generation &&
        tlcs->first_pid == target.FirstPageId()) {
      if (try_load_tlcs_stats(tlcs->serialized_column_stats, tlcs->total_rows,
                              &tlcs_err)) {
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(tlcs_err);
    }
    if (auto tlcs_file = target.GetBackingTlcsStore();
        tlcs_file && tlcs_file->LayoutGeneration() == generation &&
        tlcs_file->FirstPageId() == target.FirstPageId()) {
      if (try_load_tlcs_stats(tlcs_file->SerializedColumnStats(),
                              tlcs_file->TotalRows(), &tlcs_err)) {
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(tlcs_err);
    }
  }

  g_stats_full_scan_count.fetch_add(1, std::memory_order_relaxed);

  constexpr size_t kMaxVectorSampleRows = 4096;
  constexpr size_t kMaxVectorSampleTotalBytes = 4ULL * 1024 * 1024;
  struct VectorReservoir {
    explicit VectorReservoir(uint64_t salt = 0)
        : rng(kStatsRngSeed ^ 0x9E3779B97F4A7C15ULL ^ salt) {}
    std::vector<std::string> samples;
    size_t sample_bytes{0};
    uint64_t non_null_seen{0}, null_seen{0};
    bool overflowed{false};
    std::mt19937_64 rng;  // NOLINT(cert-msc32-c,cert-msc51-cpp)
  };
  struct alignas(64) WorkerState {
    std::vector<ColumnCollector> collectors;
    std::vector<std::unique_ptr<VectorReservoir>> vector_reservoirs;
    std::vector<HllSketch> prefix_hlls;
    std::vector<CompactLpCounter> comp_lp;
    std::vector<CondLpCollector> cond_lp;
    std::vector<Cs2Collector> cs2;
    std::vector<ExprColumnCollector> expr_collectors;
    std::vector<SampledRow> row_sample;
    size_t row_sample_mem_bytes{0};
    uint64_t row_sample_seen{0};
    std::mt19937_64 row_rng{kStatsRngSeed ^ 0x517CC1B727220A95ULL};
    StatsMemoryTracker mem;
    size_t worker_idx{0};
    size_t scanned_rows{0};
    Status status{Status::kSuccess};

    [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept {
      size_t total = sizeof(*this) + row_sample_mem_bytes +
                     (row_sample.capacity() * sizeof(SampledRow)) +
                     (prefix_hlls.capacity() * sizeof(HllSketch));
      for (const ColumnCollector& c : collectors) {
        total = SatAddSize(total, c.EstimatedMemoryBytes());
      }
      for (const HllSketch& h : prefix_hlls) {
        total = SatAddSize(total, h.MemoryBytes());
      }
      for (const CompactLpCounter& cl : comp_lp) {
        total = SatAddSize(total, cl.MemoryBytes());
      }
      for (const CondLpCollector& cl : cond_lp) {
        total = SatAddSize(total, cl.MemoryBytes());
      }
      for (const Cs2Collector& cc : cs2) {
        total = SatAddSize(total, cc.MemoryBytes());
      }
      for (const ExprColumnCollector& ec : expr_collectors) {
        total = SatAddSize(total, ec.EstimatedMemoryBytes());
      }
      for (const auto& vr : vector_reservoirs) {
        if (vr != nullptr) {
          total = SatAddSize(
              total, sizeof(*vr) + vr->sample_bytes +
                         (vr->samples.capacity() * sizeof(std::string)));
        }
      }
      return total;
    }
  };

  const size_t col_count = schema.ColumnCount();
  std::vector<bool> is_vector_col(col_count, false);
  const std::vector<bool> is_unique_col =
      ComputeEnforcedUniqueSingleCols(target);
  const std::vector<bool> has_search_index_col =
      BuildSearchIndexCols(target, col_count);
  size_t total_prefix_hlls = 0;
  const std::vector<CompositeIndexPrefixSpec> prefix_specs =
      BuildCompositePrefixSpecs(target, col_count, &total_prefix_hlls);
  size_t total_vec_bytes = 0;
  size_t int64_col_count = 0;
  size_t lp_col_count = 0;
  for (size_t i = 0; i < col_count; ++i) {
    const tinylamb::Column& col = schema.GetColumn(i);
    if (col.IsVector()) {
      is_vector_col[i] = true;
      total_vec_bytes += VectorPayloadBytes(col.VectorDimension());
    } else {
      if (col.Type() == ValueType::kInt64) {
        ++int64_col_count;
      }
      if (!is_unique_col[i] && IsLpSketchType(col.Type())) {
        ++lp_col_count;
      }
    }
  }
  const size_t vector_sample_cap =
      total_vec_bytes > 0
          ? std::min(kMaxVectorSampleRows,
                     std::max<size_t>(
                         1, kMaxVectorSampleTotalBytes / total_vec_bytes))
          : kMaxVectorSampleRows;
  // Cap per-worker in-memory row reservoir on very wide schemas so 4000-column
  // tables cannot allocate hundreds of MiB before FinalizeRowSample trims them.
  const size_t target_sample_rows =
      options.sample_rows.value_or(kDefaultRowSampleRows);
  const size_t row_sample_cap =
      col_count == 0
          ? 0
          : std::min(
                target_sample_rows,
                std::max<size_t>(
                    1, (size_t{4} << 20) /
                           std::max<size_t>(1, col_count * sizeof(Value))));

  StatusOr<TableLease> scan_lease_or = target.AcquireLease(txn.ID());
  RETURN_IF_FAIL(scan_lease_or.GetStatus());
  std::optional<TableLease> scan_lease(scan_lease_or.MoveValue());
  Status morsel_status = Status::kSuccess;
  const std::vector<Table::ScanMorsel> all_morsels =
      target.BuildScanMorsels(txn, /*pages_per_morsel=*/8, &morsel_status);
  RETURN_IF_FAIL(morsel_status);

  // Deterministic block/morsel sampling for very large non-vector heap tables
  // (> 4096 morsels = > 32,768 pages). Keeps sequential scan order and
  // disables exact order/norm/HLL proofs.
  bool block_sampled = false;
  double block_scale = 1.0;
  std::vector<Table::ScanMorsel> sampled_morsels;
  const bool auto_sample =
      !options.full_scan && !options.sample_rate.has_value() &&
      total_vec_bytes == 0 && all_morsels.size() > kBlockSampleMorselThreshold;
  if (explicit_sampled || auto_sample) {
    block_sampled = true;
    const size_t target_morsels =
        explicit_sampled
            ? (all_morsels.empty()
                   ? 0
                   : std::clamp<size_t>(
                         static_cast<size_t>(std::ceil(Dbl(all_morsels.size()) *
                                                       *options.sample_rate)),
                         1, all_morsels.size()))
            : kBlockSampleMorselTarget;
    if (target_morsels > 0 && target_morsels < all_morsels.size()) {
      std::vector<size_t> indices(all_morsels.size());
      for (size_t i = 0; i < indices.size(); ++i) {
        indices[i] = i;
      }
      std::mt19937_64 mrng(kStatsRngSeed ^ 0xD1B54A32D192ED03ULL);
      for (size_t i = 0; i < target_morsels; ++i) {
        const auto j = static_cast<size_t>(
            platform::UniformInt<uint64_t>(mrng, i, indices.size() - 1));
        if (j != i) {
          std::swap(indices[i], indices[j]);
        }
      }
      indices.resize(target_morsels);
      std::ranges::sort(indices);
      sampled_morsels.reserve(indices.size());
      for (const size_t idx : indices) {
        sampled_morsels.push_back(all_morsels[idx]);
      }
      block_scale = Dbl(all_morsels.size()) / Dbl(sampled_morsels.size());
    } else {
      sampled_morsels = all_morsels;
      block_scale = 1.0;
    }
  }
  const std::vector<Table::ScanMorsel>& morsels =
      block_sampled ? sampled_morsels : all_morsels;

  const size_t avail_bytes = AvailableStatsMemoryBytes(effective_grant);
  const auto est_worker_peak = [&](size_t sc, bool sk, size_t lp_w) -> size_t {
    const size_t per_col = SatAddSize(
        sizeof(ColumnCollector), SatAddSize(SatMulSize(sc, sizeof(SampleItem)),
                                            HllSketch::kNumRegisters));
    size_t total = SatMulSize(col_count, per_col);
    if (sk) {
      total = SatAddSize(total,
                         SatMulSize(int64_col_count, kMaxSublimeSketchBytes));
    }
    if (lp_w > 0 && lp_col_count > 0) {
      total = SatAddSize(
          total,
          SatMulSize(lp_col_count, LpNormSketch::EstimatedBytesForWidth(lp_w)));
    }
    if (total_prefix_hlls > 0) {
      total = SatAddSize(
          total, SatMulSize(total_prefix_hlls, HllSketch::kNumRegisters));
    }
    total = SatAddSize(total, kMaxRowSampleTotalBytes);
    if (total_vec_bytes > 0) {
      total = SatAddSize(total, kMaxVectorSampleTotalBytes);
    }
    return total;
  };
  size_t sample_cap = kStatSampleSize;
  bool allow_sketch = !block_sampled;
  size_t lp_cm_width = !block_sampled ? kDefaultLpCmWidth : 0;
  bool allow_bigram = true;
  if (avail_bytes < est_worker_peak(sample_cap, allow_sketch, lp_cm_width)) {
    allow_sketch = false;
    if (avail_bytes < est_worker_peak(sample_cap, false, lp_cm_width)) {
      lp_cm_width = 0;
      allow_bigram = false;
    }
    while (sample_cap > kMinStatSampleSize &&
           avail_bytes < est_worker_peak(sample_cap, false, lp_cm_width)) {
      sample_cap = std::max(kMinStatSampleSize, sample_cap / 2);
    }
  } else if (lp_cm_width > 0 && lp_col_count > 0) {
    // Scale CM width up to 16384 (256 KiB/col) when the grant comfortably
    // accommodates all requested workers.
    const size_t req_w =
        morsels.size() >= 2 ? ParallelWorkerCount(morsels.size()) : 1;
    while (lp_cm_width < kMaxLpCmWidth) {
      const size_t next_w = lp_cm_width * 2;
      const size_t need =
          SatMulSize(req_w, est_worker_peak(sample_cap, allow_sketch, next_w));
      if (need > avail_bytes / 2) {
        break;
      }
      lp_cm_width = next_w;
    }
  }
  const size_t requested_workers =
      morsels.size() >= 2 ? ParallelWorkerCount(morsels.size()) : 1;
  AutoExtendedSpecs auto_ext;
  if (!block_sampled && !is_subset && lp_cm_width >= kCondLpSketchWidth) {
    const size_t base_peak =
        SatMulSize(requested_workers,
                   est_worker_peak(sample_cap, allow_sketch, lp_cm_width));
    const size_t extra_budget =
        avail_bytes > base_peak ? (avail_bytes - base_peak) / 2 : 0;
    auto_ext = BuildAutoExtendedSpecs(
        schema, &target, is_vector_col, is_unique_col, prev_stats.get(),
        lp_cm_width, extra_budget, requested_workers);
  }
  size_t expr_collector_count = 0;
  std::vector<ExprStatEntryPlan> expr_stat_plans;
  if (!options.ext_stats_defs.empty()) {
    std::vector<ExtendedStatDefinition> active_expr_defs;
    for (const ExtendedStatDefinition& def : options.ext_stats_defs) {
      if (!def.IsExpressionStat()) {
        continue;
      }
      if (is_subset) {
        const bool touches = std::ranges::any_of(
            def.expr_defs, [&](const ExpressionStatDef& ed) {
              return std::ranges::any_of(
                  ed.ref_cols, [&](const std::string& cn) {
                    const int off = schema.Offset(ColumnName("", cn));
                    return off >= 0 && static_cast<size_t>(off) < col_count &&
                           collect_col[static_cast<size_t>(off)] != 0;
                  });
            });
        const bool has_prev =
            prev_ext != nullptr &&
            std::ranges::any_of(*prev_ext, [&](const ExtendedStatEntry& e) {
              return e.user_declared &&
                     IdentifierEquals(e.stat_name, def.stat_name) &&
                     std::holds_alternative<ExpressionStats>(e.payload);
            });
        if (!touches && has_prev) {
          continue;
        }
      }
      active_expr_defs.push_back(def);
    }
    expr_stat_plans = BuildExprStatPlans(
        schema, is_vector_col, active_expr_defs, &expr_collector_count);
  }
  const auto& comp_lp_specs = auto_ext.comp_lp;
  auto& cond_lp_specs = auto_ext.cond_lp;
  const auto& cs2_specs = auto_ext.cs2;
  const size_t comp_lp_width = auto_ext.comp_lp_width;
  const size_t per_w_lp_extra =
      SatAddSize(auto_ext.per_worker_bytes,
                 SatMulSize(expr_collector_count, size_t{128} << 10));
  const size_t peak_per_worker = SatAddSize(
      est_worker_peak(sample_cap, allow_sketch, lp_cm_width), per_w_lp_extra);
  const size_t max_workers_by_mem =
      peak_per_worker > 0 ? std::max<size_t>(1, avail_bytes / peak_per_worker)
                          : 1;
  const size_t nworkers = std::min(requested_workers, max_workers_by_mem);
  if (nworkers >= 2 && !cond_lp_specs.empty()) {
    ProbeRangeSplitsForCondLp(target, txn, morsels, col_count, &cond_lp_specs);
  }
  std::vector<WorkerState> workers(nworkers);
  for (size_t w = 0; w < nworkers; ++w) {
    const uint64_t salt = U64(w) * 0xBF58476D1CE4E5B9ULL;
    workers[w].mem = StatsMemoryTracker(effective_grant);
    workers[w].worker_idx = w;
    workers[w].row_rng.seed(kStatsRngSeed ^ 0x517CC1B727220A95ULL ^ salt);
    workers[w].collectors.reserve(col_count);
    workers[w].vector_reservoirs.resize(col_count);
    workers[w].prefix_hlls.resize(total_prefix_hlls);
    workers[w].comp_lp.reserve(comp_lp_specs.size());
    for (const CompositeLpSpec& cs : comp_lp_specs) {
      workers[w].comp_lp.emplace_back(comp_lp_width, cs.is_unique_no_double);
    }
    workers[w].cond_lp.reserve(cond_lp_specs.size());
    for (const CondLpSpec& cs : cond_lp_specs) {
      workers[w].cond_lp.emplace_back(
          kCondLpSketchWidth, cs.key_unique_no_double, cs.range_splits,
          /*enable_adaptive_range=*/cs.range_splits.empty() &&
              IsRangeCondLpType(cs.cond_type),
          CondLpRangeThreshold(cs.cond_type));
    }
    workers[w].cs2.resize(cs2_specs.size());
    workers[w].expr_collectors.reserve(expr_collector_count);
    for (const ExprStatEntryPlan& ep : expr_stat_plans) {
      for (const ExprStatTargetPlan& tp : ep.targets) {
        workers[w].expr_collectors.emplace_back(tp.hint_type, salt, sample_cap,
                                                allow_sketch, /*lp_w=*/0,
                                                allow_bigram, tp.hint_bool);
      }
    }
    for (size_t i = 0; i < col_count; ++i) {
      const tinylamb::Column& col = schema.GetColumn(i);
      workers[w].collectors.emplace_back(
          col.Type(), salt, col.GetCollation(), is_vector_col[i], sample_cap,
          allow_sketch, col.IsUnsigned(), col.IsBool(), lp_cm_width,
          is_unique_col[i], has_search_index_col[i], allow_bigram);
      if (is_vector_col[i]) {
        workers[w].vector_reservoirs[i] =
            std::make_unique<VectorReservoir>(salt);
      }
    }
    if (!workers[w].mem.SyncTo(workers[w].EstimatedMemoryBytes(),
                               /*allow_reclaim=*/true)) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "ANALYZE exceeded query memory budget");
    }
  }
  RETURN_IF_FAIL(RunRowScanPass(
      target, txn, morsels, nworkers, workers, col_count,
      [&](const Row& row, WorkerState& ws) -> Status {
        for (size_t i = 0; i < col_count; ++i) {
          if (!row[i].IsNull() && row[i].type != schema.GetColumn(i).Type()) {
            return StatusError(StatusCode::kCorrupt,
                               "row value type does not match table schema");
          }
        }
        ++ws.scanned_rows;
        // Include every row with equal probability (no width-based drop);
        // compact cells on acceptance and record truncated columns.
        if (row_sample_cap > 0) {
          ++ws.row_sample_seen;
          const uint64_t phys_ord =
              (static_cast<uint64_t>(ws.worker_idx) << 40U) |
              static_cast<uint64_t>(ws.scanned_rows);
          if (ws.row_sample.size() < row_sample_cap) {
            SampledRow compacted = CompactRowForSample(row, is_vector_col);
            compacted.phys_ord = phys_ord;
            ws.row_sample_mem_bytes += EstimateSampleRowMemoryBytes(compacted);
            ws.row_sample.push_back(std::move(compacted));
          } else {
            const uint64_t slot = platform::UniformInt<uint64_t>(
                ws.row_rng, 0, ws.row_sample_seen - 1);
            if (slot < row_sample_cap) {
              const auto idx = static_cast<size_t>(slot);
              const size_t old_b =
                  EstimateSampleRowMemoryBytes(ws.row_sample[idx]);
              SampledRow compacted = CompactRowForSample(row, is_vector_col);
              compacted.phys_ord = phys_ord;
              const size_t new_b = EstimateSampleRowMemoryBytes(compacted);
              ws.row_sample_mem_bytes = (ws.row_sample_mem_bytes >= old_b
                                             ? ws.row_sample_mem_bytes - old_b
                                             : 0) +
                                        new_b;
              ws.row_sample[idx] = std::move(compacted);
            }
          }
        }
        for (const CompositeIndexPrefixSpec& ps : prefix_specs) {
          uint64_t h = kMultiColTupleHashSeed;
          for (size_t k = 0; k < ps.keys.size(); ++k) {
            const Value& v = row[ps.keys[k]];
            const uint64_t ch = v.IsNull()
                                    ? 0x9E3779B97F4A7C15ULL
                                    : StatsHashValueV9(v, ps.collations[k],
                                                       kMultiColTupleHashSeed);
            h = HashCombine64(h, ch);
            if (k >= 1) {
              ws.prefix_hlls[ps.hll_base + (k - 1)].AddHash(
                  SplitMix64Finalizer(h));
            }
          }
        }
        for (size_t ci = 0; ci < comp_lp_specs.size(); ++ci) {
          const CompositeLpSpec& cs = comp_lp_specs[ci];
          bool any_null = false;
          uint64_t h = kMultiColTupleHashSeed;
          for (size_t k = 0; k < cs.cols.size(); ++k) {
            const Value& v = row[cs.cols[k]];
            if (v.IsNull()) {
              any_null = true;
              break;
            }
            if (!cs.is_unique_no_double) {
              h = HashCombine64(h, StatsHashValueV9(v, cs.collations[k],
                                                    kMultiColTupleHashSeed));
            }
          }
          if (!any_null) {
            ws.comp_lp[ci].Add(SplitMix64Finalizer(h));
          }
        }
        for (size_t ci = 0; ci < cond_lp_specs.size(); ++ci) {
          const CondLpSpec& cs = cond_lp_specs[ci];
          const Value& kv = row[cs.key_col];
          if (kv.IsNull()) {
            continue;
          }
          const uint64_t kh =
              cs.key_unique_no_double
                  ? 0ULL
                  : StatsHashValueV9(kv, cs.key_coll, kMcvHashSeed);
          ws.cond_lp[ci].Add(row[cs.cond_col], cs.cond_coll,
                             cs.cond_is_unsigned, kh);
        }
        for (size_t ci = 0; ci < cs2_specs.size(); ++ci) {
          ws.cs2[ci].AddRow(row, cs2_specs[ci]);
        }
        if (!expr_stat_plans.empty()) {
          EvaluateExprPlansOnRow(row, schema, expr_stat_plans,
                                 ws.expr_collectors);
        }
        for (size_t i = 0; i < col_count; ++i) {
          if (collect_col[i] == 0) {
            continue;
          }
          ws.collectors[i].Add(row[i]);
          if (!is_vector_col[i]) {
            continue;
          }
          VectorReservoir& res = *ws.vector_reservoirs[i];
          if (row[i].IsNull()) {
            ++res.null_seen;
          } else if (res.samples.size() < vector_sample_cap) {
            ++res.non_null_seen;
            res.sample_bytes += row[i].value.varchar_value.size() + 32;
            res.samples.emplace_back(row[i].value.varchar_value);
          } else {
            ++res.non_null_seen;
            res.overflowed = true;
            const auto slot = platform::UniformInt<uint64_t>(
                res.rng, 0, res.non_null_seen - 1);
            if (slot < vector_sample_cap) {
              const size_t old_b = res.samples[slot].size() + 32;
              const size_t new_b = row[i].value.varchar_value.size() + 32;
              res.sample_bytes =
                  (res.sample_bytes >= old_b ? res.sample_bytes - old_b : 0) +
                  new_b;
              res.samples[slot] = row[i].value.varchar_value;
            }
          }
        }
        if (ws.scanned_rows == 1 || (ws.scanned_rows & 255U) == 0) {
          if (!ws.mem.SyncTo(ws.EstimatedMemoryBytes(),
                             /*allow_reclaim=*/false)) {
            return StatusError(StatusCode::kMemoryLimitExceeded,
                               "ANALYZE exceeded query memory budget");
          }
        }
        return Status::kSuccess;
      },
      /*use_morsels=*/block_sampled));
  for (size_t w = 1; w < nworkers; ++w) {
    workers[0].scanned_rows += workers[w].scanned_rows;
    MergeUniformReservoir(
        &workers[0].row_sample, static_cast<size_t>(workers[0].row_sample_seen),
        &workers[w].row_sample, static_cast<size_t>(workers[w].row_sample_seen),
        row_sample_cap, &workers[0].row_rng);
    workers[0].row_sample_seen += workers[w].row_sample_seen;
    for (size_t h = 0; h < total_prefix_hlls; ++h) {
      workers[0].prefix_hlls[h].Merge(workers[w].prefix_hlls[h]);
    }
    for (size_t ci = 0; ci < comp_lp_specs.size(); ++ci) {
      workers[0].comp_lp[ci].Merge(workers[w].comp_lp[ci]);
    }
    for (size_t ci = 0; ci < cond_lp_specs.size(); ++ci) {
      workers[0].cond_lp[ci].Merge(workers[w].cond_lp[ci],
                                   cond_lp_specs[ci].cond_coll);
    }
    for (size_t ci = 0; ci < cs2_specs.size(); ++ci) {
      workers[0].cs2[ci].Merge(std::move(workers[w].cs2[ci]));
    }
    for (size_t ei = 0; ei < expr_collector_count; ++ei) {
      workers[0].expr_collectors[ei].MergeOrdered(
          std::move(workers[w].expr_collectors[ei]));
    }
    for (size_t i = 0; i < col_count; ++i) {
      if (collect_col[i] == 0) {
        continue;
      }
      workers[0].collectors[i].MergeOrdered(
          std::move(workers[w].collectors[i]));
      if (!is_vector_col[i]) {
        continue;
      }
      VectorReservoir& dst = *workers[0].vector_reservoirs[i];
      VectorReservoir& src = *workers[w].vector_reservoirs[i];
      const uint64_t n1 = dst.non_null_seen, n2 = src.non_null_seen;
      dst.null_seen += src.null_seen;
      dst.non_null_seen = n1 + n2;
      dst.overflowed = (dst.non_null_seen > vector_sample_cap) ||
                       dst.overflowed || src.overflowed;
      MergeUniformReservoir(&dst.samples, static_cast<size_t>(n1), &src.samples,
                            static_cast<size_t>(n2), vector_sample_cap,
                            &dst.rng);
    }
    std::vector<ColumnCollector>().swap(workers[w].collectors);
    std::vector<std::unique_ptr<VectorReservoir>>().swap(
        workers[w].vector_reservoirs);
    std::vector<HllSketch>().swap(workers[w].prefix_hlls);
    std::vector<CompactLpCounter>().swap(workers[w].comp_lp);
    std::vector<CondLpCollector>().swap(workers[w].cond_lp);
    std::vector<SampledRow>().swap(workers[w].row_sample);
    workers[w].row_sample_mem_bytes = 0;
    workers[w].mem.ReleaseAll();
  }
  {
    size_t merged_sample_bytes = 0;
    for (const SampledRow& r : workers[0].row_sample) {
      merged_sample_bytes =
          SatAddSize(merged_sample_bytes, EstimateSampleRowMemoryBytes(r));
    }
    workers[0].row_sample_mem_bytes = merged_sample_bytes;
    if (!workers[0].mem.SyncTo(workers[0].EstimatedMemoryBytes(),
                               /*allow_reclaim=*/true)) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "ANALYZE exceeded query memory budget");
    }
  }

  std::vector<ColumnStats> rebuilt;
  rebuilt.reserve(col_count);
  std::vector<size_t> streaming_cols;
  std::vector<std::optional<VectorColumnStatistics>> streaming_stats(col_count);
  for (size_t i = 0; i < col_count; ++i) {
    if (collect_col[i] == 0) {
      if (prev_stats != nullptr && i < prev_stats->size() &&
          (*prev_stats)[i].Type() == schema.GetColumn(i).Type()) {
        ColumnStats kept = (*prev_stats)[i];
        if (prev_layout_gen == 0 || prev_layout_gen != generation ||
            block_sampled) {
          kept.ClearLayoutProofs();
        }
        rebuilt.push_back(std::move(kept));
      } else {
        rebuilt.emplace_back(schema.GetColumn(i).Type());
      }
      continue;
    }
    CollectedColumn c =
        workers[0].collectors[i].Finish(block_sampled, block_scale);
    ColumnStats stats =
        BuildColumnStatsFromCollected(schema.GetColumn(i).Type(), std::move(c));
    if (is_vector_col[i] && workers[0].scanned_rows > 0) {
      VectorReservoir& res = *workers[0].vector_reservoirs[i];
      if (auto vs_or = VectorColumnStatistics::BuildCentroidsFromSample(
              schema.GetColumn(i).VectorDimension(), res.samples,
              VectorColumnStatistics::kDefaultByteBudget);
          vs_or.HasValue()) {
        if (!res.overflowed) {
          VectorColumnStatistics vs = vs_or.MoveValue();
          vs.total_rows = res.null_seen;
          vs.null_count = res.null_seen;
          bool ok = std::ranges::all_of(res.samples, [&](const std::string& p) {
            return vs.AccumulateRow(std::string_view(p)) == Status::kSuccess;
          });
          if (ok && !vs.centroids.empty()) {
            ok = std::ranges::all_of(res.samples, [&](const std::string& p) {
              return vs.AccumulateHistogramRow(std::string_view(p)) ==
                     Status::kSuccess;
            });
          }
          if (ok) {
            stats.vector_stats_ = std::move(vs);
          }
        } else {
          streaming_stats[i] = vs_or.MoveValue();
          streaming_cols.push_back(i);
        }
      }
      std::vector<std::string>().swap(res.samples);
    }
    rebuilt.push_back(std::move(stats));
  }
  if (!streaming_cols.empty()) {
    struct alignas(64) PassState {
      std::vector<std::optional<VectorColumnStatistics>> stats;
      Status status{Status::kSuccess};
    };
    for (int pass = 0; pass < 2; ++pass) {
      if (pass == 1 && std::ranges::none_of(streaming_cols, [&](size_t ci) {
            return streaming_stats[ci] &&
                   !streaming_stats[ci]->centroids.empty();
          })) {
        break;
      }
      auto active = [&](const std::optional<VectorColumnStatistics>& vs) {
        return pass == 0 ? vs.has_value() : (vs && !vs->centroids.empty());
      };
      std::vector<PassState> states(nworkers);
      for (auto& st : states) {
        st.stats = streaming_stats;
      }
      RETURN_IF_FAIL(RunRowScanPass(
          target, txn, morsels, nworkers, states, col_count,
          [&](const Row& row, PassState& ps) -> Status {
            for (const size_t ci : streaming_cols) {
              if (!active(ps.stats[ci])) {
                continue;
              }
              const std::optional<std::string_view> payload =
                  row[ci].IsNull() ? std::nullopt
                                   : std::optional<std::string_view>(
                                         row[ci].value.varchar_value);
              const Status s =
                  pass == 0 ? ps.stats[ci]->AccumulateRow(payload)
                            : ps.stats[ci]->AccumulateHistogramRow(payload);
              if (s != Status::kSuccess) {
                ps.stats[ci].reset();
              }
            }
            return Status::kSuccess;
          }));
      if (nworkers <= 1) {
        streaming_stats = std::move(states[0].stats);
        continue;
      }
      for (const size_t ci : streaming_cols) {
        if (!active(streaming_stats[ci])) {
          continue;
        }
        if (std::ranges::any_of(states, [&](const PassState& ps) {
              return !ps.stats[ci].has_value();
            })) {
          streaming_stats[ci].reset();
        } else if (pass == 0) {
          auto& first_opt = states[0].stats[ci];
          if (!first_opt.has_value()) {
            streaming_stats[ci].reset();
            continue;
          }
          VectorColumnStatistics merged = std::move(*first_opt);
          bool all_present = true;
          for (size_t w = 1; w < nworkers; ++w) {
            const auto& src_opt = states[w].stats[ci];
            if (!src_opt.has_value()) {
              all_present = false;
              break;
            }
            const auto& src = *src_opt;
            merged.total_rows += src.total_rows;
            merged.null_count += src.null_count;
            merged.zero_count += src.zero_count;
            for (size_t c = 0; c < merged.centroids.size(); ++c) {
              merged.centroids[c].count += src.centroids[c].count;
              merged.centroids[c].max_euclid_dist =
                  std::max(merged.centroids[c].max_euclid_dist,
                           src.centroids[c].max_euclid_dist);
            }
          }
          if (all_present) {
            streaming_stats[ci] = std::move(merged);
          } else {
            streaming_stats[ci].reset();
          }
        } else {
          auto& dst_opt = streaming_stats[ci];
          if (!dst_opt.has_value()) {
            continue;
          }
          VectorColumnStatistics& dst = *dst_opt;
          for (const auto& st : states) {
            const auto& src_opt = st.stats[ci];
            if (!src_opt.has_value()) {
              continue;
            }
            const auto& src = *src_opt;
            for (size_t c = 0; c < dst.centroids.size(); ++c) {
              for (size_t b = 0; b < VectorCentroidStats::kHistogramBins; ++b) {
                dst.centroids[c].hist_bins[b] += src.centroids[c].hist_bins[b];
              }
            }
          }
        }
      }
    }
    for (const size_t ci : streaming_cols) {
      if (auto& stat = streaming_stats[ci]; stat.has_value()) {
        rebuilt[ci].vector_stats_ = std::move(*stat);
      }
    }
  }
  scan_lease.reset();
  // Do not stamp a live LayoutGeneration if this transaction reads from an
  // older snapshot while MVCC version chains exist: a post-snapshot commit may
  // be invisible here, and after restart RowsRewrittenInPlace() resets.
  const bool stable =
      !block_sampled && generation != 0 &&
      target.LayoutGeneration() == generation &&
      !(txn.HasCommitsAfterSnapshot() && txn.HasAnyPageVersionChains());
  const size_t new_row_count =
      block_sampled ? ScaleCount(workers[0].scanned_rows, block_scale)
                    : workers[0].scanned_rows;
  const bool all_same_gen =
      !is_subset || (prev_stats != nullptr && prev_layout_gen != 0 &&
                     prev_layout_gen == generation);
  const uint64_t new_layout_gen = (stable && all_same_gen) ? generation : 0;
  auto new_row_sample =
      FinalizeRowSample(std::move(workers[0].row_sample), is_vector_col,
                        col_count, &workers[0].row_rng);
  std::optional<PhysicalTableStats> phys;
  std::vector<IndexStats> idx_stats;
  RETURN_IF_FAIL(PopulatePhysicalIndexAndSynopsisStats(
      txn, target, &all_morsels, &prefix_specs, &workers[0].prefix_hlls,
      block_sampled, block_scale, U64(new_row_count), new_layout_gen,
      new_row_sample.get(), &rebuilt, &phys, &idx_stats));
  if (new_layout_gen == 0) {
    for (ColumnStats& cs : rebuilt) {
      cs.synopsis_flags_ = 0;
    }
  }
  row_count_ = new_row_count;
  is_measured_ = true;
  is_sampled_ = block_sampled;
  sample_rate_ =
      block_sampled ? std::clamp(1.0 / block_scale, 1e-12, 1.0) : 1.0;
  stats_ = std::make_shared<std::vector<ColumnStats>>(std::move(rebuilt));
  row_sample_ = std::move(new_row_sample);
  const std::vector<uint8_t> fd_priority =
      BuildFdPriority(target, schema, options.ext_stats_defs);
  const bool fd_exact = !block_sampled && row_sample_ != nullptr &&
                        row_sample_->rows.size() == row_count_;
  if (is_subset && prev_ext != nullptr && !prev_ext->empty()) {
    std::vector<ExtendedStatEntry> merged_ext;
    std::vector<ExtendedStatDefinition> rebuild_defs;
    auto touches_collected = [&](const std::vector<std::string>& cns) {
      return std::ranges::any_of(cns, [&](const std::string& cn) {
        const int off = schema.Offset(ColumnName("", cn));
        return off >= 0 && static_cast<size_t>(off) < col_count &&
               collect_col[static_cast<size_t>(off)] != 0;
      });
    };
    for (const ExtendedStatDefinition& def : options.ext_stats_defs) {
      const std::string lname = AsciiToLower(def.stat_name);
      const auto pit = std::ranges::find_if(*prev_ext, [&](const auto& e) {
        return e.user_declared && IdentifierEquals(e.stat_name, lname);
      });
      bool touched = false;
      if (def.IsExpressionStat()) {
        touched = std::ranges::any_of(def.expr_defs,
                                      [&](const ExpressionStatDef& ed) {
                                        return touches_collected(ed.ref_cols);
                                      });
      } else {
        touched = touches_collected(def.col_names);
      }
      if (!touched && pit != prev_ext->end()) {
        ExtendedStatEntry kept = *pit;
        if (auto* mc = std::get_if<MultiColStats>(&kept.payload)) {
          for (MultiColNdvSubset& sub : mc->ndv_subsets) {
            sub.ndv = std::min(sub.ndv, U64(row_count_));
            sub.all_nn_ndv = std::min(sub.all_nn_ndv, sub.ndv);
          }
        }
        merged_ext.push_back(std::move(kept));
      } else if (!def.IsExpressionStat()) {
        rebuild_defs.push_back(def);
      }
    }
    if (auto built = BuildMultiColStatsEntries(schema, *stats_,
                                               row_sample_.get(), row_count_,
                                               block_sampled, rebuild_defs)) {
      for (const ExtendedStatEntry& e : *built) {
        merged_ext.push_back(e);
      }
    }
    if (!expr_stat_plans.empty()) {
      AppendFinishedExprStatEntries(expr_stat_plans, workers[0].expr_collectors,
                                    block_sampled, block_scale,
                                    /*clear_proofs=*/true, &merged_ext);
    }
    extended_stats_ = merged_ext.empty()
                          ? nullptr
                          : std::make_shared<std::vector<ExtendedStatEntry>>(
                                std::move(merged_ext));
  } else {
    std::vector<ExtendedStatEntry> combined;
    if (auto built = BuildMultiColStatsEntries(
            schema, *stats_, row_sample_.get(), row_count_, block_sampled,
            options.ext_stats_defs)) {
      combined = *built;
    }
    if (!expr_stat_plans.empty()) {
      AppendFinishedExprStatEntries(expr_stat_plans, workers[0].expr_collectors,
                                    block_sampled, block_scale,
                                    /*clear_proofs=*/true, &combined);
    }
    if (!comp_lp_specs.empty() || !cond_lp_specs.empty() ||
        !cs2_specs.empty()) {
      const uint8_t ex_flags = (new_layout_gen != 0 && !block_sampled)
                                   ? uint8_t{0x03U}
                                   : uint8_t{0x00U};
      AppendAutoExtendedEntries(*stats_, row_count_, ex_flags, comp_lp_specs,
                                workers[0].comp_lp, cond_lp_specs,
                                workers[0].cond_lp, cs2_specs, workers[0].cs2,
                                &combined);
    }
    extended_stats_ = combined.empty()
                          ? nullptr
                          : std::make_shared<std::vector<ExtendedStatEntry>>(
                                std::move(combined));
  }
  functional_deps_ = DetectFunctionalDependencies(
      schema, *stats_, row_sample_.get(), fd_exact, row_count_, &fd_priority,
      extended_stats_.get());
  SetPhysicalStats(std::move(phys));
  SetIndexStats(std::move(idx_stats));
  layout_generation_ = new_layout_gen;
  unanalyzed_delta_upper_.reset();
  if (new_layout_gen == 0 && (block_sampled || is_subset || generation != 0)) {
    ClearLayoutProofs();
  } else if (target_inc != nullptr && new_layout_gen != 0 && txn.ID() != 0 &&
             txn.IsManagerAttached() &&
             !target_inc->HasOtherActiveWriters(txn.ID())) {
    const uint64_t preimage_bound =
        txn.HasAnyPageVersionChains() ? start_rewrites : 0;
    target_inc->RecordAnalyzedStatsBaseline(new_layout_gen, start_mutations,
                                            preimage_bound);
  }
  modification_count_ = 0;
  deleted_modification_count_ = 0;
  analyzed_at_ms_ = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::system_clock::now().time_since_epoch())
                        .count();
  if (stable && !is_subset && !target.RowsRewrittenInPlace()) {
    const auto existing = target.GetLSTableStore();
    if (!existing || !existing->is_persistent_tlcs ||
        existing->layout_generation != generation) {
      std::ignore = target.RebuildLSTableStore(txn);
    }
  }
  return Status::kSuccess;
}

void TableStatistics::PreserveUncompiledExpressionStats(
    const TableStatistics& prev, std::span<const ExtendedStatDefinition> defs) {
  if (prev.extended_stats_ == nullptr || prev.extended_stats_->empty() ||
      defs.empty()) {
    return;
  }
  std::unordered_set<std::string> uncompiled_names;
  for (const ExtendedStatDefinition& def : defs) {
    if (!def.IsExpressionStat() || def.stat_name.empty()) {
      continue;
    }
    const bool has_uncompiled =
        std::ranges::any_of(def.expr_defs, [](const ExpressionStatDef& ed) {
          return ed.compiled_expr == nullptr;
        });
    if (has_uncompiled) {
      uncompiled_names.insert(AsciiToLower(def.stat_name));
    }
  }
  if (uncompiled_names.empty()) {
    return;
  }
  std::vector<ExtendedStatEntry> merged;
  std::unordered_set<std::string> present_names;
  size_t total_b = 0;
  if (extended_stats_ != nullptr) {
    merged = *extended_stats_;
    for (const ExtendedStatEntry& e : merged) {
      total_b = SatAddSize(total_b, e.EstimatedMemoryBytes());
      if (e.user_declared &&
          std::holds_alternative<ExpressionStats>(e.payload)) {
        present_names.insert(AsciiToLower(e.stat_name));
      }
    }
  }
  bool added = false;
  for (const ExtendedStatEntry& e : *prev.extended_stats_) {
    if (!e.user_declared ||
        !std::holds_alternative<ExpressionStats>(e.payload)) {
      continue;
    }
    const std::string lname = AsciiToLower(e.stat_name);
    if (!uncompiled_names.contains(lname) || present_names.contains(lname)) {
      continue;
    }
    ExtendedStatEntry copy = e;
    auto& dst = std::get<ExpressionStats>(copy.payload);
    const double mult = (prev.row_count_ > 0 && row_count_ > 0)
                            ? (Dbl(row_count_) / Dbl(prev.row_count_))
                            : 0.0;
    for (ExpressionStatItem& item : dst.items) {
      ColumnStats& cs = item.stats;
      cs.ClearLayoutProofs();
      if (cs.Unmeasured()) {
        continue;
      }
      if (row_count_ == 0) {
        cs.non_null_count_ = 0;
        cs.null_count_ = 0;
        cs.nan_count_ = 0;
        cs.distinct_count_ = 0;
        cs.dist_.reset();
        cs.hll_.reset();
      } else if (prev.row_count_ == 0) {
        cs.is_measured_ = false;
        cs.non_null_count_ = 0;
        cs.null_count_ = 0;
        cs.nan_count_ = 0;
        cs.distinct_count_ = 0;
        cs.base_domain_ndv_ = 0;
        cs.min_max_.reset();
        cs.dist_.reset();
        cs.hll_.reset();
      } else if (prev.row_count_ > 0 && row_count_ != prev.row_count_) {
        const size_t orig_nn = cs.non_null_count_;
        cs.non_null_count_ = ScaleCount(orig_nn, mult);
        cs.null_count_ = ScaleCount(cs.null_count_, mult);
        cs.nan_count_ =
            std::min(cs.non_null_count_, ScaleCount(cs.nan_count_, mult));
        cs.distinct_count_ = ScaleDistinctYao(cs.distinct_count_, orig_nn,
                                              cs.non_null_count_, mult);
        if (cs.dist_ != nullptr && mult > 0.0 && std::isfinite(mult)) {
          const double next_scale = cs.dist_scale_ * mult;
          cs.dist_scale_ = std::isfinite(next_scale)
                               ? next_scale
                               : std::numeric_limits<double>::max();
        }
        cs.hll_.reset();
      }
    }
    const size_t eb = copy.EstimatedMemoryBytes();
    if (merged.size() >= kMaxExtendedStatsEntries ||
        eb > kMaxExtendedStatBytes ||
        SatAddSize(total_b, eb) > kMaxExtendedStatsTotalBytes) {
      break;
    }
    total_b += eb;
    present_names.insert(lname);
    merged.push_back(std::move(copy));
    added = true;
  }
  if (added) {
    extended_stats_ =
        std::make_shared<std::vector<ExtendedStatEntry>>(std::move(merged));
  }
}

namespace {
bool CanEvaluateOnRowSample(const RowSampleData& sample, const Schema& schema,
                            const Expression& predicate,
                            std::vector<size_t>* touched_out = nullptr) {
  if (!predicate || sample.rows.empty() ||
      schema.ColumnCount() != sample.rows[0].Count() ||
      !predicate->IsSafeForSampleEval(16)) {
    return false;
  }
  if (touched_out != nullptr) {
    touched_out->clear();
  }
  for (const ColumnName& col : predicate->TouchedColumns()) {
    const int off = ResolveColumn(schema, col);
    if (off < 0 || static_cast<size_t>(off) >= schema.ColumnCount() ||
        sample.IsColumnElided(static_cast<size_t>(off))) {
      return false;
    }
    if (touched_out != nullptr) {
      touched_out->push_back(static_cast<size_t>(off));
    }
  }
  return true;
}

bool RowHasTruncatedTouchedCell(const RowSampleData& sample, size_t row_idx,
                                size_t ncols,
                                std::span<const size_t> touched) noexcept {
  for (const size_t c : touched) {
    if (sample.IsCellTruncated(row_idx, c, ncols)) {
      return true;
    }
  }
  return false;
}

std::pair<double, double> WilsonBounds95(size_t hits, size_t n) noexcept {
  if (n == 0) {
    return {0.0, 1.0};
  }
  constexpr double kZ = 1.96;
  constexpr double kZ2 = kZ * kZ;
  const double dn = Dbl(n);
  const double p = Dbl(hits) / dn;
  const double denom = 1.0 + (kZ2 / dn);
  const double center = p + (kZ2 / (2.0 * dn));
  const double half =
      kZ * std::sqrt(((p * (1.0 - p)) + (kZ2 / (4.0 * dn))) / dn);
  return {std::clamp((center - half) / denom, 0.0, 1.0),
          std::clamp((center + half) / denom, 0.0, 1.0)};
}
}  // namespace

size_t TableStatistics::LiveRows() const noexcept {
  if (!is_measured_) {
    return row_count_;
  }
  const uint64_t deleted =
      std::min(deleted_modification_count_, modification_count_);
  const uint64_t added = modification_count_ - deleted;
  if (added == 0 && deleted == 0) {
    return row_count_;
  }
  const auto base = static_cast<uint64_t>(row_count_);
  uint64_t live = 0;
  if (added >= deleted) {
    const uint64_t net_add = added - deleted;
    live = base > std::numeric_limits<uint64_t>::max() - net_add
               ? std::numeric_limits<uint64_t>::max()
               : base + net_add;
  } else {
    const uint64_t net_sub = deleted - added;
    live = base > net_sub ? (base - net_sub) : uint64_t{0};
  }
  if (live == 0 && (base > 0 || added > 0)) {
    live = 1;
  }
  return static_cast<size_t>(
      std::min<uint64_t>(live, std::numeric_limits<size_t>::max()));
}

double TableStatistics::EstimateSelectivity(const Schema& schema,
                                            const Expression& predicate) const {
  if (row_count_ == 0 && is_measured_) {
    if (LiveRows() == 0) {
      return 0.0;
    }
    return TableStatistics(schema).EstimateSelectivity(schema, predicate);
  }
  // Prefer full-table persisted ExpressionStats histogram/MCV over the smaller
  // row_sample_ when the predicate targets a single measured expression stat.
  if (predicate != nullptr &&
      IsSingleCoveredExprPred(*this, schema, predicate)) {
    return ClampProbability(EstimatePredicate(*this, schema, predicate));
  }
  // Use persisted/ANALYZE row sample for multi-column correlated predicates or
  // non-SARGable expressions (LIKE, OR, CASE, CAST, immutable functions).
  std::vector<size_t> sample_touched;
  if (row_count_ > 0 && predicate != nullptr && row_sample_ != nullptr &&
      row_sample_->rows.size() >= 32 &&
      CanEvaluateOnRowSample(*row_sample_, schema, predicate,
                             &sample_touched)) {
    bool is_complex = predicate->TouchedColumns().size() >= 2;
    auto inspect = [&](const auto& self, const Expression& e,
                       int depth) -> void {
      if (!e || is_complex || depth > 16) {
        return;
      }
      const TypeTag t = e->Type();
      if (t == TypeTag::kBinaryExp) {
        const auto& bin = e->AsBinaryExpression();
        if (!IsRelationalOp(bin.Op()) && bin.Op() != BinaryOperation::kAnd &&
            bin.Op() != BinaryOperation::kIsDistinctFrom &&
            bin.Op() != BinaryOperation::kIsNotDistinctFrom) {
          is_complex = true;
          return;
        }
        self(self, bin.Left(), depth + 1);
        self(self, bin.Right(), depth + 1);
      } else if (t == TypeTag::kUnaryExp) {
        self(self, e->AsUnaryExpression().Child(), depth + 1);
      } else if (t == TypeTag::kInExp) {
        const auto& in = e->AsInExpression();
        self(self, in.child_, depth + 1);
        for (const auto& cand : in.List()) {
          self(self, cand, depth + 1);
        }
      } else if (t == TypeTag::kArrayExp) {
        if (!TryExtractConstantLiteral(e).has_value()) {
          is_complex = true;
        }
      } else if (t != TypeTag::kColumnValue && t != TypeTag::kConstantValue) {
        // CASE, CAST, or immutable FunctionCall (already validated by
        // IsSafeForSampleEval).
        is_complex = true;
      }
    };
    inspect(inspect, predicate, 0);
    if (is_complex) {
      size_t hits = 0;
      size_t eval_n = 0;
      bool eval_ok = true;
      const size_t ncols = schema.ColumnCount();
      const bool any_cell_trunc = row_sample_->HasAnyCellTruncated();
      for (size_t ri = 0; ri < row_sample_->rows.size(); ++ri) {
        const Row& r = row_sample_->rows[ri];
        if (r.Count() != ncols) {
          eval_ok = false;
          break;
        }
        if (any_cell_trunc && RowHasTruncatedTouchedCell(
                                  *row_sample_, ri, ncols, sample_touched)) {
          continue;
        }
        auto v_or = predicate->TryEvaluate(r, schema);
        if (!v_or.HasValue()) {
          eval_ok = false;
          break;
        }
        ++eval_n;
        const Value& v = v_or.Value();
        if (!v.IsNull() && v.type == ValueType::kInt64 &&
            v.value.int_value != 0) {
          ++hits;
        }
      }
      if (eval_ok && eval_n >= 32) {
        const size_t n = eval_n;
        const double sample_p = Dbl(hits) / Dbl(n);
        if (n == row_count_ && !is_sampled_ && modification_count_ == 0) {
          return ClampProbability(sample_p);
        }
        const uint64_t oor_mods = OorModificationCount();
        if (hits >= 16 && oor_mods == 0) {
          return ClampProbability(sample_p);
        }
        bool blind = false;
        bool oor_applied = false;
        const double est = ClampProbability(
            EstimatePredicate(*this, schema, predicate, &blind,
                              oor_mods > 0 ? &oor_applied : nullptr));
        if (hits >= 16) {
          // A stale ANALYZE-time sample cannot observe newly appended OOR rows;
          // avoid pulling an OOR-extrapolated estimate back down to sample_p.
          return ClampProbability(oor_applied ? std::max(sample_p, est)
                                              : sample_p);
        }
        if (est == 0.0) {
          return 0.0;
        }
        const auto [lower, upper] = WilsonBounds95(hits, n);
        const double floor_sel = std::min({1.0, 1.0 / Dbl(row_count_), upper});
        const double lo_clamp = std::max(floor_sel, lower);
        if (oor_applied) {
          // Do not let stale RowSampleData hits == 0 (or low hits) clamp away
          // OOR extrapolation down to 0.5 / n or the Wilson upper bound.
          return ClampProbability(std::max(est, lo_clamp));
        }
        if (blind || (hits == 0 && est > upper)) {
          const double sample_est = std::max(sample_p, 0.5 / Dbl(n));
          // When hits == 0, do not let a blind fallback or sample-rejected
          // independence estimate inflate to the 95% Wilson upper bound (nor
          // inflate a sharper non-blind conjunct estimate, e.g. b = 1 AND
          // f(c)).
          const double chosen =
              hits == 0 ? std::min(sample_est, est) : sample_est;
          return ClampProbability(std::clamp(chosen, lo_clamp, upper));
        }
        return ClampProbability(std::clamp(est, lo_clamp, upper));
      }
    }
  }
  return ClampProbability(EstimatePredicate(*this, schema, predicate));
}

double TableStatistics::ReductionFactor(const Schema& schema,
                                        const Expression& predicate) const {
  const double selectivity = EstimateSelectivity(schema, predicate);
  if (selectivity <= 0) {
    return std::numeric_limits<double>::max();
  }
  return std::max(1.0, 1.0 / selectivity);
}

double TableStatistics::EstimateCount(int column_index, const Value& from,
                                      const Value& to) const {
  const bool valid =
      column_index >= 0 && static_cast<size_t>(column_index) < stats_->size();
  CHECK_MSG(valid, "statistics column index");
  if (!valid) {
    return 0;
  }
  const ColumnStats& cs = (*stats_)[static_cast<size_t>(column_index)];
  if (from.IsNull() && to.IsNull()) {
    return Dbl(row_count_);
  }
  if (cs.Unmeasured()) {
    return Dbl(row_count_) / 3.0;
  }
  const auto raw_lo =
      from.IsNull() ? std::nullopt : CoerceValue(from, cs.Type());
  const auto raw_hi = to.IsNull() ? std::nullopt : CoerceValue(to, cs.Type());
  const auto lo =
      raw_lo ? std::optional<Value>(NormalizeNestedLiteralForStats(cs, *raw_lo))
             : std::nullopt;
  const auto hi =
      raw_hi ? std::optional<Value>(NormalizeNestedLiteralForStats(cs, *raw_hi))
             : std::nullopt;
  if ((!from.IsNull() && !lo) || (!to.IsNull() && !hi)) {
    return 0;
  }
  if (lo && hi &&
      CompareUnderCollation(*hi, *lo, CollationOf(cs.CollationId())) < 0) {
    return 0;
  }
  return cs.EstimateRange(lo, true, hi, true);
}

TableStatistics TableStatistics::TransformBy(int column_index,
                                             const Value& from,
                                             const Value& to) const {
  TableStatistics res = ScaleToRows(ScaleCount(
      row_count_, row_count_ == 0 ? 0
                                  : EstimateCount(column_index, from, to) /
                                        Dbl(row_count_)));
  if (column_index >= 0 && static_cast<size_t>(column_index) < stats_->size()) {
    const uint16_t og =
        (*stats_)[static_cast<size_t>(column_index)].OriginGroup();
    if (og != 0) {
      const std::array<uint16_t, 1> touched{og};
      ClearOriginSamplesInSet(&res.MutableColumns(), touched);
    }
  }
  return res;
}

namespace {
enum class NullConstraint : uint8_t {
  kNone,
  kMustBeNull,
  kMustBeNonNull,
  kContradiction,
};

// NOLINTNEXTLINE(misc-no-recursion)
void CollectNullConstraints(const TableStatistics& table, const Schema& schema,
                            const Expression& pred,
                            std::vector<NullConstraint>* out) {
  if (!pred) {
    return;
  }
  auto mark_col = [&](const Expression& node, NullConstraint nc) {
    if (!node || node->Type() != TypeTag::kColumnValue) {
      return;
    }
    const int off = ResolveStatsColumn(table, schema,
                                       node->AsColumnValue().GetColumnName());
    if (off >= 0 && static_cast<size_t>(off) < out->size()) {
      NullConstraint& dst = (*out)[static_cast<size_t>(off)];
      if (nc != NullConstraint::kNone &&
          dst != NullConstraint::kContradiction) {
        dst = (dst == NullConstraint::kNone)
                  ? nc
                  : (dst != nc ? NullConstraint::kContradiction : dst);
      }
    }
  };
  if (pred->Type() == TypeTag::kUnaryExp) {
    const auto& u = pred->AsUnaryExpression();
    bool invert = false;
    const UnaryExpression* inner = &u;
    if (u.Op() == UnaryOperation::kNot && u.Child() &&
        u.Child()->Type() == TypeTag::kUnaryExp) {
      invert = true;
      inner = &u.Child()->AsUnaryExpression();
    }
    if (inner->Op() == UnaryOperation::kIsNull ||
        inner->Op() == UnaryOperation::kIsNotNull) {
      const bool want_null = (inner->Op() == UnaryOperation::kIsNull) != invert;
      mark_col(inner->Child(), want_null ? NullConstraint::kMustBeNull
                                         : NullConstraint::kMustBeNonNull);
    }
    return;
  }
  if (pred->Type() == TypeTag::kInExp) {
    mark_col(pred->AsInExpression().child_, NullConstraint::kMustBeNonNull);
    return;
  }
  if (pred->Type() != TypeTag::kBinaryExp) {
    return;
  }
  const auto& b = pred->AsBinaryExpression();
  if (b.Op() == BinaryOperation::kAnd) {
    CollectNullConstraints(table, schema, b.Left(), out);
    CollectNullConstraints(table, schema, b.Right(), out);
    return;
  }
  if (IsRelationalOp(b.Op()) || b.Op() == BinaryOperation::kLike ||
      b.Op() == BinaryOperation::kNotLike) {
    mark_col(b.Left(), NullConstraint::kMustBeNonNull);
    mark_col(b.Right(), NullConstraint::kMustBeNonNull);
  }
}

struct DomainConstraint {
  std::optional<Value> eq;
  std::optional<Value> lower;
  bool lower_inc{true};
  std::optional<Value> upper;
  bool upper_inc{true};
  std::vector<Value> neq;
  std::optional<std::vector<Value>> in_list;
  bool has_constraint{false};
  bool has_cross_coll{false};
  bool contradiction{false};
};

// NOLINTNEXTLINE(misc-no-recursion)
void CollectDomainConstraints(const TableStatistics& table,
                              const Schema& schema, const Expression& pred,
                              std::vector<DomainConstraint>* out) {
  if (!pred) {
    return;
  }
  if (pred->Type() == TypeTag::kBinaryExp &&
      pred->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
    const auto& b = pred->AsBinaryExpression();
    CollectDomainConstraints(table, schema, b.Left(), out);
    CollectDomainConstraints(table, schema, b.Right(), out);
    return;
  }
  auto tighten_lo = [](DomainConstraint& dc, const Value& v, bool inc,
                       Collation coll) {
    if (dc.has_cross_coll) {
      dc.has_constraint = true;
      return;
    }
    if (!dc.lower) {
      dc.lower = v;
      dc.lower_inc = inc;
    } else {
      const int c = CompareUnderCollation(v, *dc.lower, coll);
      if (c > 0 || (c == 0 && !inc)) {
        dc.lower = v;
        dc.lower_inc = inc;
      }
    }
    dc.has_constraint = true;
  };
  auto tighten_hi = [](DomainConstraint& dc, const Value& v, bool inc,
                       Collation coll) {
    if (dc.has_cross_coll) {
      dc.has_constraint = true;
      return;
    }
    if (!dc.upper) {
      dc.upper = v;
      dc.upper_inc = inc;
    } else {
      const int c = CompareUnderCollation(v, *dc.upper, coll);
      if (c < 0 || (c == 0 && !inc)) {
        dc.upper = v;
        dc.upper_inc = inc;
      }
    }
    dc.has_constraint = true;
  };
  if (pred->Type() == TypeTag::kInExp) {
    const auto& in = pred->AsInExpression();
    if (!in.child_ || in.child_->Type() != TypeTag::kColumnValue) {
      return;
    }
    const int off = ResolveStatsColumn(
        table, schema, in.child_->AsColumnValue().GetColumnName());
    if (off < 0) {
      return;
    }
    const ColumnStats& st = table.Column(static_cast<size_t>(off));
    if (st.Unmeasured()) {
      return;
    }
    const Collation coll = CollationOf(st.CollationId());
    const bool is_unsigned =
        IsUnsignedColumn(schema, static_cast<size_t>(off), st);
    std::vector<Value> cand;
    cand.reserve(in.list_.size());
    for (const Expression& item : in.list_) {
      const std::optional<Value> item_val = TryExtractConstantLiteral(item);
      if (!item_val.has_value()) {
        return;
      }
      Value norm_val =
          NormalizePredicateLiteralForColumn(schema, off, *item_val);
      if (static_cast<size_t>(off) >= schema.ColumnCount() ||
          !schema.GetColumn(static_cast<size_t>(off)).HasNestedType()) {
        norm_val = NormalizeNestedLiteralForStats(st, norm_val);
      }
      CoercedBound cb = CoerceBound(norm_val, st.Type(), is_unsigned,
                                    BinaryOperation::kEquals);
      if (cb.kind == CoercedBound::Kind::kUnknown) {
        return;
      }
      if (cb.kind != CoercedBound::Kind::kValue) {
        continue;
      }
      cand.push_back(std::move(cb.value));
    }
    std::vector<Value> vals;
    const std::vector<size_t> distinct =
        FirstDistinctNestedIndices(st, cand, coll);
    vals.reserve(distinct.size());
    DomainConstraint& dc = (*out)[static_cast<size_t>(off)];
    for (const size_t i : distinct) {
      if (HasNestedCrossCollation(st, cand[i])) {
        dc.has_cross_coll = true;
      }
      vals.push_back(std::move(cand[i]));
    }
    dc.has_constraint = true;
    if (!dc.in_list.has_value()) {
      dc.in_list = std::move(vals);
    } else {
      std::erase_if(*dc.in_list, [&](const Value& existing) {
        return std::ranges::none_of(vals, [&](const Value& v) {
          return v.type == existing.type &&
                 ((dc.has_cross_coll || HasNestedCrossCollation(st, existing))
                      ? CompareNestedPairwise(v, existing) == 0
                      : CompareUnderCollation(v, existing, coll) == 0);
        });
      });
    }
    if (dc.in_list->empty()) {
      dc.contradiction = true;
    }
    return;
  }
  const auto atom = ExtractAtomicPredicate(schema, pred);
  if (!atom || atom->column < 0 ||
      static_cast<size_t>(atom->column) >= table.Columns()) {
    return;
  }
  const ColumnStats& st = table.Column(static_cast<size_t>(atom->column));
  if (st.Unmeasured()) {
    return;
  }
  DomainConstraint& dc = (*out)[static_cast<size_t>(atom->column)];
  const Collation coll = CollationOf(st.CollationId());
  if (atom->operation == BinaryOperation::kLike) {
    if (atom->value.IsNull()) {
      dc.contradiction = true;
      return;
    }
    if (st.Type() == ValueType::kVarChar &&
        atom->value.type == ValueType::kVarChar && !st.IsJson() &&
        !atom->value.IsJson()) {
      std::optional<LikePrefixRange> pr;
      if (!atom->value.IsCaseInsensitive() &&
          coll != Collation::kCaseInsensitive) {
        pr = ExtractLikePrefixRange(atom->value.value.varchar_value);
      } else if (coll == Collation::kCaseInsensitive &&
                 CollationOf(atom->value) != Collation::kBinary) {
        pr = ExtractFoldedLikePrefixRange(atom->value.value.varchar_value);
      }
      if (pr.has_value()) {
        tighten_lo(dc, pr->lower, true, coll);
        if (pr->upper.has_value()) {
          tighten_hi(dc, *pr->upper, false, coll);
        }
      }
    }
    return;
  }
  if (!IsRelationalOp(atom->operation)) {
    return;
  }
  const CoercedBound cb = CoerceBound(
      atom->value, st.Type(),
      IsUnsignedColumn(schema, static_cast<size_t>(atom->column), st),
      atom->operation);
  if (cb.kind == CoercedBound::Kind::kAlwaysFalse) {
    dc.contradiction = true;
    return;
  }
  if (cb.kind == CoercedBound::Kind::kAllNonNull ||
      cb.kind == CoercedBound::Kind::kUnknown) {
    return;
  }
  const bool is_cross =
      (st.Type() == ValueType::kStruct || st.Type() == ValueType::kArray) &&
      HasNestedCrossCollation(st, cb.value);
  if (is_cross) {
    dc.has_cross_coll = true;
  }
  switch (cb.op) {
    case BinaryOperation::kEquals:
      if (dc.eq.has_value()) {
        const bool cmp_cross =
            dc.has_cross_coll || HasNestedCrossCollation(st, *dc.eq);
        const int c = cmp_cross ? CompareNestedPairwise(*dc.eq, cb.value)
                                : CompareUnderCollation(*dc.eq, cb.value, coll);
        if (c != 0) {
          dc.contradiction = true;
        }
      } else {
        dc.eq = cb.value;
        tighten_lo(dc, cb.value, true, coll);
        tighten_hi(dc, cb.value, true, coll);
      }
      break;
    case BinaryOperation::kNotEquals:
      dc.neq.push_back(cb.value);
      dc.has_constraint = true;
      break;
    case BinaryOperation::kLessThan:
      tighten_hi(dc, cb.value, false, coll);
      break;
    case BinaryOperation::kLessThanEquals:
      tighten_hi(dc, cb.value, true, coll);
      break;
    case BinaryOperation::kGreaterThan:
      tighten_lo(dc, cb.value, false, coll);
      break;
    case BinaryOperation::kGreaterThanEquals:
      tighten_lo(dc, cb.value, true, coll);
      break;
    default:
      break;
  }
}
}  // namespace

namespace {

int64_t SaturateToInt64(long double v) noexcept {
  constexpr long double kMin = -9223372036854775808.0L;
  constexpr long double kMax = 9223372036854775807.0L;
  if (!(v > kMin)) {
    return std::numeric_limits<int64_t>::min();
  }
  if (!(v < kMax)) {
    return std::numeric_limits<int64_t>::max();
  }
  return static_cast<int64_t>(v);
}

}  // namespace

// A filter on one column also moves the columns correlated with it: on a
// calendar table `d_year = 2002` keeps one year of `d_date_sk` and of
// `d_week_seq`. Scaling those columns uniformly keeps their whole domain (and
// e.g. a heavy MCV that the surviving rows never take), which skews every join
// on them by the ratio of the domains. The surviving sample rows say where the
// column's values went. Under independence they are a uniform random subset of
// the sample, so all k of them fall in a window holding a fraction w of the
// sample with probability about k * w^(k-1); the column is clipped only when
// that is below 1%. The window [min, max] of the k values is widened by one
// expected gap (max - min) / (k - 1) on each side, the classic unbiased
// estimate of a range from its sample extremes.
void TableStatistics::NarrowCorrelatedRanges(
    const RowSampleData& sample, std::span<const size_t> kept,
    std::span<const uint8_t> candidates, std::vector<ColumnStats>* cols) {
  constexpr size_t kMinKept = 5;
  constexpr size_t kMinSample = 32;
  constexpr double kMaxWindowShare = 0.5;
  constexpr double kFalseNarrowing = 0.01;
  if (kept.size() < kMinKept || sample.rows.size() < kMinSample) {
    return;
  }
  const size_t ncols = cols->size();
  const auto cell = [&](size_t row, size_t col,
                        ValueType type) -> std::optional<int64_t> {
    const Row& r = sample.rows[row];
    if (col >= r.Count() || sample.IsCellTruncated(row, col, ncols)) {
      return std::nullopt;
    }
    const Value& v = r[col];
    if (v.IsNull() || v.type != type || v.IsUnsigned()) {
      return std::nullopt;
    }
    return v.value.int_value;
  };
  for (size_t col = 0; col < ncols && col < candidates.size(); ++col) {
    ColumnStats& s = (*cols)[col];
    const ValueType type = s.Type();
    if (candidates[col] == 0 || !s.IsMeasured() || s.Unmeasured() ||
        s.NonNullCount() == 0 || s.dist_ == nullptr ||
        (type != ValueType::kInt64 && type != ValueType::kDate) ||
        s.IsUnsigned() || s.IsBool() || sample.IsColumnElided(col)) {
      continue;
    }
    size_t k = 0;
    int64_t lo = 0;
    int64_t hi = 0;
    std::optional<Value> proto;
    for (const size_t row : kept) {
      if (row >= sample.rows.size()) {
        continue;
      }
      const auto v = cell(row, col, type);
      if (!v) {
        continue;
      }
      if (!proto) {
        proto = sample.rows[row][col];
        lo = hi = *v;
      }
      lo = std::min(lo, *v);
      hi = std::max(hi, *v);
      ++k;
    }
    // A single surviving value may be one of several; leave it to the scale.
    if (k < kMinKept || lo == hi) {
      continue;
    }
    const long double gap =
        (static_cast<long double>(hi) - static_cast<long double>(lo)) /
        static_cast<long double>(k - 1);
    const int64_t wlo =
        SaturateToInt64(std::floor(static_cast<long double>(lo) - gap));
    const int64_t whi =
        SaturateToInt64(std::ceil(static_cast<long double>(hi) + gap));
    size_t total = 0;
    size_t inside = 0;
    for (size_t row = 0; row < sample.rows.size(); ++row) {
      const auto v = cell(row, col, type);
      if (!v) {
        continue;
      }
      ++total;
      inside += (*v >= wlo && *v <= whi) ? 1 : 0;
    }
    if (total < kMinSample) {
      continue;
    }
    const double share = Dbl(inside) / Dbl(total);
    if (share > kMaxWindowShare ||
        Dbl(k) * std::pow(share, Dbl(k - 1)) > kFalseNarrowing) {
      continue;
    }
    Value lo_v = *proto;
    Value hi_v = *proto;
    lo_v.value.int_value = wlo;
    hi_v.value.int_value = whi;
    ColumnStats narrowed = s;
    narrowed.ClipToRange(lo_v, true, hi_v, true);
    if (narrowed.dist_ == nullptr || narrowed.dist_->Empty()) {
      continue;
    }
    size_t ndv = 0;
    for (const ValueFrequency& f : narrowed.dist_->most_common) {
      ndv = SatAddSize(ndv, f.count > 0 ? 1 : 0);
    }
    for (const HistogramBucket& b : narrowed.dist_->histogram) {
      ndv = SatAddSize(ndv, b.distinct);
    }
    if (ndv > 0) {
      narrowed.distinct_count_ =
          std::clamp<size_t>(std::min(ndv, s.distinct_count_), 1,
                             std::max<size_t>(1, narrowed.non_null_count_));
    }
    s = std::move(narrowed);
  }
}

TableStatistics TableStatistics::Filter(const Schema& schema,
                                        const Expression& predicate) const {
  TableStatistics result(*this);
  std::vector<NullConstraint> ncs(stats_->size(), NullConstraint::kNone);
  CollectNullConstraints(*this, schema, predicate, &ncs);
  std::vector<DomainConstraint> dcs(stats_->size());
  CollectDomainConstraints(*this, schema, predicate, &dcs);
  const bool null_contradiction = std::ranges::any_of(
      ncs,
      [](NullConstraint c) { return c == NullConstraint::kContradiction; });
  bool contradiction = null_contradiction;
  for (size_t i = 0; i < dcs.size() && !contradiction; ++i) {
    const DomainConstraint& dc = dcs[i];
    if (dc.contradiction) {
      contradiction = true;
      break;
    }
    if (dc.lower && dc.upper && !dc.has_cross_coll) {
      const Collation coll = CollationOf((*stats_)[i].CollationId());
      const int c = CompareUnderCollation(*dc.lower, *dc.upper, coll);
      if (c > 0 || (c == 0 && (!dc.lower_inc || !dc.upper_inc))) {
        contradiction = true;
        break;
      }
    }
  }
  const double mult =
      contradiction ? 0.0 : EstimateSelectivity(schema, predicate);
  const size_t raw_rows = ScaleCount(row_count_, mult);
  // Keep proven-empty (contradiction or mult == 0) at 0, while avoiding
  // rounding strictly positive 0 < rows * sel < 0.5 down to 0 and collapsing
  // downstream join/spill cost estimates.
  result.row_count_ =
      (!contradiction && row_count_ > 0 && mult > 0.0 && raw_rows == 0)
          ? size_t{1}
          : raw_rows;
  const double col_mult = (result.row_count_ != raw_rows && row_count_ > 0)
                              ? (Dbl(result.row_count_) / Dbl(row_count_))
                              : mult;
  auto& mutable_cols = result.MutableColumns();
  for (size_t i = 0; i < mutable_cols.size(); ++i) {
    ColumnStats& s = mutable_cols[i];
    const ColumnStats& orig = (*stats_)[i];
    const DomainConstraint& dc = dcs[i];
    const size_t orig_base_ndv = orig.base_domain_ndv_;
    const bool orig_exact = orig.norms_exact_upper_;
    const bool orig_linf_exact = orig.linf_exact_upper_;
    const double orig_l1 = orig.DegreeL1Norm();
    const double orig_l2 = orig.DegreeL2Norm();
    const double orig_l4 = orig.DegreeL4Norm();
    const double orig_linf = orig.DegreeLinfNorm();
    const double orig_nn_d = Dbl(orig.non_null_count_);
    auto reset_prior = [&](size_t null_c) {
      s = s.UntransformedPrior();
      s.non_null_count_ = 0;
      s.null_count_ = null_c;
      s.nan_count_ = 0;
      s.distinct_count_ = 0;
      s.base_domain_ndv_ = orig_base_ndv;
    };
    if (contradiction || ncs[i] == NullConstraint::kContradiction) {
      reset_prior(0);
      if (orig_exact) {
        s.norms_exact_upper_ = true;
        s.linf_exact_upper_ = true;
        if (!null_contradiction && ncs[i] != NullConstraint::kContradiction) {
          // Domain contradictions may stem from rounded cross-type coercions
          // (e.g. INT64/NUMERIC -> DOUBLE); preserve exact upper bounds rather
          // than stamping 0.0.
          s.degree_l1_norm_ = orig_l1;
          s.degree_l2_norm_ = orig_l2;
          s.degree_l4_norm_ = orig_l4;
          s.degree_linf_norm_ = orig_linf;
        }
      } else if (orig_linf_exact) {
        s.linf_exact_upper_ = true;
        if (!null_contradiction && ncs[i] != NullConstraint::kContradiction) {
          s.degree_linf_norm_ = orig_linf;
        }
      }
      continue;
    }
    if (ncs[i] == NullConstraint::kMustBeNull) {
      reset_prior(result.row_count_);
      if (orig_exact) {
        s.norms_exact_upper_ = true;
        s.linf_exact_upper_ = true;
      } else if (orig_linf_exact) {
        s.linf_exact_upper_ = true;
      }
      continue;
    }
    if (ncs[i] == NullConstraint::kNone && !dc.has_constraint) {
      s *= col_mult;
      s.base_domain_ndv_ = orig_base_ndv;
    } else if (orig.Unmeasured() || dc.has_cross_coll) {
      s *= col_mult;
      s.base_domain_ndv_ = orig_base_ndv;
    } else if (orig.non_null_count_ == 0 || result.row_count_ == 0) {
      reset_prior(0);
    } else {
      const Collation coll = CollationOf(orig.CollationId());
      const size_t new_nn = result.row_count_;
      if (dc.eq.has_value()) {
        s.hll_.reset();
        s.nan_count_ = 0;
        const CompactResult cr = CompactValueWithInfo(*dc.eq);
        if (!cr.truncated && !cr.omitted) {
          auto d = std::make_shared<ColumnStats::ColumnDistribution>();
          const ValueFrequency vf{
              .value = cr.value, .count = new_nn, .truncated = false};
          d->most_common.push_back(vf);
          d->lowest.push_back(vf);
          d->highest.push_back(vf);
          s.dist_ = std::move(d);
          s.min_max_ = ColumnMinMax{.min_value = cr.value,
                                    .max_value = cr.value,
                                    .min_exact = false,
                                    .max_exact = false,
                                    .min_truncated = false,
                                    .max_truncated = false};
          s.dist_scale_ = 1.0;
        } else {
          s.non_null_count_ = new_nn;
          s.ClipToRange(dc.eq, true, dc.eq, true);
        }
        s.non_null_count_ = new_nn;
        s.null_count_ = 0;
        s.distinct_count_ = 1;
      } else if (dc.has_constraint) {
        s.hll_.reset();
        const double orig_dist_scale = s.dist_scale_;
        s.non_null_count_ = new_nn;
        if (dc.lower.has_value() || dc.upper.has_value()) {
          s.ClipToRange(dc.lower, dc.lower_inc, dc.upper, dc.upper_inc);
        }
        if (dc.in_list.has_value() && s.dist_ != nullptr) {
          const auto& allowed = *dc.in_list;
          const Value* min_v = &allowed.front();
          const Value* max_v = &allowed.front();
          for (const Value& v : allowed) {
            if (CompareUnderCollation(v, *min_v, coll) < 0) min_v = &v;
            if (CompareUnderCollation(v, *max_v, coll) > 0) max_v = &v;
          }
          s.ClipToRange(*min_v, true, *max_v, true);
          if (s.dist_ != nullptr) {
            auto& d = s.MutableDist();
            auto in_allowed = [&](const ValueFrequency& f) {
              return f.truncated ||
                     std::ranges::any_of(allowed, [&](const Value& v) {
                       return v.type == f.value.type &&
                              CompareUnderCollation(v, f.value, coll) == 0;
                     });
            };
            for (auto* list : {&d.lowest, &d.highest, &d.most_common}) {
              std::erase_if(*list, [&](const ValueFrequency& f) {
                return !in_allowed(f);
              });
            }
          }
        }
        if (!dc.neq.empty() && s.dist_ != nullptr) {
          auto& d = s.MutableDist();
          auto is_excluded = [&](const ValueFrequency& f) {
            return !f.truncated &&
                   std::ranges::any_of(dc.neq, [&](const Value& v) {
                     return v.type == f.value.type &&
                            CompareUnderCollation(v, f.value, coll) == 0;
                   });
          };
          for (auto* list : {&d.lowest, &d.highest, &d.most_common}) {
            std::erase_if(*list, is_excluded);
          }
        }
        double raw_mass = 0.0;
        size_t clipped_ndv = 0;
        if (s.dist_ != nullptr) {
          for (const ValueFrequency& f : s.dist_->most_common) {
            raw_mass += Dbl(f.count);
            ++clipped_ndv;
          }
          for (const HistogramBucket& b : s.dist_->histogram) {
            raw_mass += Dbl(b.count);
            clipped_ndv = SatAddSize(clipped_ndv, b.distinct);
          }
          if (s.dist_->Empty()) {
            s.dist_.reset();
            s.dist_scale_ = 1.0;
          }
        }
        const double scaled_surviving = raw_mass * orig_dist_scale;
        if (raw_mass > 0.0) {
          s.dist_scale_ = Dbl(new_nn) / raw_mass;
        }
        size_t est_ndv =
            (clipped_ndv > 0)
                ? std::min(clipped_ndv,
                           std::max<size_t>(1, orig.distinct_count_))
                : ScaleDistinctYao(orig.distinct_count_, orig.non_null_count_,
                                   new_nn,
                                   std::min(1.0, Dbl(new_nn) / orig_nn_d));
        if (clipped_ndv > 0 && scaled_surviving > Dbl(new_nn) &&
            scaled_surviving > 0.0) {
          est_ndv = ScaleDistinctYao(est_ndv, SafeRoundToSize(scaled_surviving),
                                     new_nn, Dbl(new_nn) / scaled_surviving);
        }
        if (dc.in_list.has_value()) {
          est_ndv = std::min(est_ndv, dc.in_list->size());
        }
        s.non_null_count_ = new_nn;
        s.null_count_ = 0;
        if (dc.lower.has_value() || dc.upper.has_value() ||
            dc.in_list.has_value()) {
          s.nan_count_ = 0;
        } else {
          s.nan_count_ = std::min(s.nan_count_, new_nn);
        }
        s.distinct_count_ = std::clamp<size_t>(est_ndv, 1, new_nn);
      } else {
        const double nn_mult = std::min(1.0, Dbl(new_nn) / orig_nn_d);
        s *= nn_mult;
        s.non_null_count_ = new_nn;
        s.null_count_ = 0;
        s.nan_count_ = std::min(s.nan_count_, new_nn);
        s.distinct_count_ = std::min(s.distinct_count_, s.non_null_count_);
      }
      s.base_domain_ndv_ = orig_base_ndv;
    }
    // Subsetting never increases L_p norms; preserve exact upper bounds
    // directly without clamping to an estimated non_null_count_ (which may
    // already underestimate the true subset after a prior Filter/Scale).
    if (orig_exact) {
      s.norms_exact_upper_ = true;
      s.linf_exact_upper_ = true;
      s.degree_l1_norm_ = orig_l1;
      s.degree_l2_norm_ = orig_l2;
      s.degree_l4_norm_ = orig_l4;
      s.degree_linf_norm_ = orig_linf;
      s.degree_l2_est_ = std::min(s.degree_l2_est_, orig_l2);
    } else if (orig_linf_exact) {
      s.linf_exact_upper_ = true;
      s.degree_linf_norm_ = orig_linf;
    }
    s.is_non_decreasing_ = false;
    s.synopsis_flags_ = 0;
  }
  std::vector<size_t> filter_touched;
  if (contradiction || result.row_count_ == 0 || row_sample_ == nullptr ||
      predicate == nullptr ||
      !CanEvaluateOnRowSample(*row_sample_, schema, predicate,
                              &filter_touched)) {
    result.row_sample_.reset();
  } else {
    std::vector<Row> kept;
    std::vector<size_t> kept_idx;
    bool eval_ok = true;
    const size_t ncols = schema.ColumnCount();
    const bool any_cell_trunc = row_sample_->HasAnyCellTruncated();
    for (size_t ri = 0; ri < row_sample_->rows.size(); ++ri) {
      const Row& r = row_sample_->rows[ri];
      if (r.Count() != ncols) {
        eval_ok = false;
        break;
      }
      if (any_cell_trunc &&
          RowHasTruncatedTouchedCell(*row_sample_, ri, ncols, filter_touched)) {
        continue;
      }
      auto v_or = predicate->TryEvaluate(r, schema);
      if (!v_or.HasValue()) {
        eval_ok = false;
        break;
      }
      const Value& v = v_or.Value();
      if (!v.IsNull() && v.type == ValueType::kInt64 &&
          v.value.int_value != 0) {
        kept.push_back(r);
        kept_idx.push_back(ri);
      }
    }
    if (eval_ok && !kept_idx.empty()) {
      std::vector<uint8_t> candidates(mutable_cols.size(), 0);
      for (size_t i = 0; i < candidates.size(); ++i) {
        candidates[i] = ncs[i] == NullConstraint::kNone &&
                        !dcs[i].has_constraint && !dcs[i].eq.has_value();
      }
      NarrowCorrelatedRanges(*row_sample_, kept_idx, candidates, &mutable_cols);
    }
    if (eval_ok && kept.size() >= 32) {
      auto filtered_sample = std::make_shared<RowSampleData>();
      filtered_sample->rows = std::move(kept);
      filtered_sample->elided_col_mask = row_sample_->elided_col_mask;
      if (any_cell_trunc) {
        for (size_t k = 0; k < kept_idx.size(); ++k) {
          const size_t src_r = kept_idx[k];
          for (size_t c = 0; c < ncols; ++c) {
            if (row_sample_->IsCellTruncated(src_r, c, ncols)) {
              filtered_sample->MarkCellTruncated(k, c, ncols);
            }
          }
        }
        filtered_sample->NormalizeMask();
      }
      result.row_sample_ = std::move(filtered_sample);
    } else {
      result.row_sample_.reset();
    }
  }
  if (result.row_sample_ == nullptr && predicate != nullptr) {
    std::vector<uint16_t> touched_origins;
    auto mark_origin = [&](uint16_t og) {
      if (og != 0 &&
          std::ranges::find(touched_origins, og) == touched_origins.end()) {
        touched_origins.push_back(og);
      }
    };
    for (size_t i = 0; i < stats_->size(); ++i) {
      if (dcs[i].has_constraint || dcs[i].eq.has_value() ||
          ncs[i] != NullConstraint::kNone) {
        mark_origin((*stats_)[i].OriginGroup());
      }
    }
    for (const ColumnName& cn : predicate->TouchedColumns()) {
      const int off = ResolveStatsColumn(*this, schema, cn);
      if (off >= 0 && static_cast<size_t>(off) < stats_->size()) {
        mark_origin((*stats_)[static_cast<size_t>(off)].OriginGroup());
      }
    }
    ClearOriginSamplesInSet(&mutable_cols, touched_origins);
  }
  result.extended_stats_.reset();
  if (extended_stats_ != nullptr && !contradiction && result.row_count_ > 0 &&
      row_count_ > 0) {
    const double mult = Dbl(result.row_count_) / Dbl(row_count_);
    std::vector<ExtendedStatEntry> scaled_expr_exts;
    for (const ExtendedStatEntry& e : *extended_stats_) {
      const auto* es = std::get_if<ExpressionStats>(&e.payload);
      if (es == nullptr || es->items.empty()) {
        continue;
      }
      ExtendedStatEntry copy = e;
      auto& dst = std::get<ExpressionStats>(copy.payload);
      for (ExpressionStatItem& item : dst.items) {
        ColumnStats& cs = item.stats;
        if (cs.Unmeasured()) {
          continue;
        }
        const size_t orig_nn = cs.non_null_count_;
        cs.non_null_count_ = ScaleCount(orig_nn, mult);
        cs.null_count_ = ScaleCount(cs.null_count_, mult);
        cs.nan_count_ =
            std::min(cs.non_null_count_, ScaleCount(cs.nan_count_, mult));
        cs.distinct_count_ = ScaleDistinctYao(cs.distinct_count_, orig_nn,
                                              cs.non_null_count_, mult);
        if (cs.dist_ != nullptr && mult > 0.0 && std::isfinite(mult)) {
          const double next_scale = cs.dist_scale_ * mult;
          cs.dist_scale_ = std::isfinite(next_scale)
                               ? next_scale
                               : std::numeric_limits<double>::max();
        }
        if (mult < 1.0) {
          cs.hll_.reset();
        }
        cs.ClearLayoutProofs();
      }
      scaled_expr_exts.push_back(std::move(copy));
    }
    if (!scaled_expr_exts.empty()) {
      result.extended_stats_ = std::make_shared<std::vector<ExtendedStatEntry>>(
          std::move(scaled_expr_exts));
    }
  }
  result.physical_stats_.reset();
  result.index_stats_.reset();
  result.layout_generation_ = 0;
  result.modification_count_ = 0;
  result.deleted_modification_count_ = 0;
  result.unanalyzed_delta_upper_.reset();
  return result;
}

TableStatistics TableStatistics::ScaleToRows(size_t rows) const {
  if (row_count_ == 0 && is_measured_ && rows > 0) {
    return ScaleCardinality(rows, /*is_subset=*/false);
  }
  TableStatistics result(*this);
  const double mult = row_count_ == 0 ? 0 : Dbl(rows) / Dbl(row_count_);
  result.row_count_ = rows;
  for (ColumnStats& stats : result.MutableColumns()) {
    stats *= mult;
    stats.synopsis_flags_ = 0;
  }
  if (rows == 0) {
    result.row_sample_.reset();
  }
  result.extended_stats_.reset();
  result.physical_stats_.reset();
  result.index_stats_.reset();
  result.layout_generation_ = 0;
  result.modification_count_ = 0;
  result.deleted_modification_count_ = 0;
  result.unanalyzed_delta_upper_.reset();
  return result;
}

TableStatistics TableStatistics::ScaleCardinality(size_t rows,
                                                  bool is_subset) const {
  TableStatistics result(Schema("", {}));
  result.row_count_ = rows;
  if (row_count_ == 0 && is_measured_ && rows > 0) {
    result.stats_->reserve(stats_->size());
    for (const ColumnStats& s : *stats_) {
      ColumnStats unmeasured(s.type_);
      unmeasured.is_unsigned_ = s.is_unsigned_;
      unmeasured.is_json_ = s.is_json_;
      unmeasured.is_bool_ = s.is_bool_;
      unmeasured.collation_ = s.collation_;
      result.stats_->push_back(std::move(unmeasured));
    }
    return result;
  }
  result.is_measured_ = is_measured_;
  result.is_sampled_ = is_sampled_;
  result.sample_rate_ = sample_rate_;
  const double mult = row_count_ == 0 ? 0 : Dbl(rows) / Dbl(row_count_);
  result.stats_->reserve(stats_->size());
  for (const ColumnStats& s : *stats_) {
    ColumnStats scaled(s.type_);
    scaled.is_measured_ = s.is_measured_;
    scaled.is_unsigned_ = s.is_unsigned_;
    scaled.is_json_ = s.is_json_;
    scaled.is_bool_ = s.is_bool_;
    scaled.origin_group_ = s.origin_group_;
    scaled.origin_col_ = s.origin_col_;
    scaled.origin_null_padded_ = s.origin_null_padded_;
    scaled.origin_sample_ = s.origin_sample_;
    scaled.non_null_count_ = ScaleCount(s.non_null_count_, mult);
    scaled.null_count_ = ScaleCount(s.null_count_, mult);
    scaled.nan_count_ =
        std::min(scaled.non_null_count_, ScaleCount(s.nan_count_, mult));
    scaled.distinct_count_ = ScaleDistinctYao(
        s.distinct_count_, s.non_null_count_, scaled.non_null_count_, mult);
    scaled.base_domain_ndv_ = s.base_domain_ndv_;
    scaled.has_truncated_values_ = s.has_truncated_values_;
    if (scaled.non_null_count_ > scaled.nan_count_ && s.min_max_.has_value()) {
      scaled.min_max_ = s.min_max_;
      if (!is_subset || mult != 1.0) {
        scaled.min_max_->min_exact = false;
        scaled.min_max_->max_exact = false;
      }
    }
    if (rows > 0 && mult > 0.0 && std::isfinite(mult) && s.dist_ != nullptr) {
      scaled.dist_ = s.dist_;
      const double next_scale = s.dist_scale_ * mult;
      scaled.dist_scale_ = std::isfinite(next_scale)
                               ? next_scale
                               : std::numeric_limits<double>::max();
    }
    if (is_subset && mult == 1.0) {
      scaled.hll_ = s.hll_;
    }
    scaled.composite_stats_ = ScaleCompositeStats(
        s.composite_stats_, s.non_null_count_, scaled.non_null_count_, mult,
        /*preserve_ndv=*/false);
    scaled.correlation_ = s.correlation_;
    scaled.avg_width_bytes_ = s.avg_width_bytes_;
    scaled.collation_ = s.collation_;
    const bool keep_subset_ub = is_subset && rows <= row_count_;
    scaled.norms_exact_upper_ = keep_subset_ub && s.norms_exact_upper_;
    scaled.linf_exact_upper_ = keep_subset_ub && s.linf_exact_upper_;
    if (scaled.norms_exact_upper_) {
      // Preserve exact base-table upper bounds; do not clamp down to the
      // estimated subset cardinality in case `rows` underestimates the subset.
      scaled.degree_l1_norm_ = s.DegreeL1Norm();
      scaled.degree_l2_norm_ = s.DegreeL2Norm();
      scaled.degree_l4_norm_ = s.DegreeL4Norm();
      scaled.degree_linf_norm_ = s.DegreeLinfNorm();
      scaled.degree_l2_est_ =
          std::min(s.DegreeL2Est() * mult, scaled.degree_l2_norm_);
    } else {
      scaled.degree_l1_norm_ = RoundUpU64ToDouble(U64(scaled.non_null_count_));
      ApplyScaledNorms(s.DegreeL2Norm(), s.DegreeLinfNorm(),
                       scaled.non_null_count_, mult, &scaled.degree_l2_norm_,
                       &scaled.degree_linf_norm_);
      if (mult < 1.0) {
        scaled.degree_l2_norm_ = 0.0;
      }
      if (scaled.linf_exact_upper_) {
        scaled.degree_linf_norm_ = s.DegreeLinfNorm();
      }
      scaled.degree_l2_est_ = s.DegreeL2Est() * mult;
    }
    result.stats_->push_back(std::move(scaled));
  }
  return result;
}

void TableStatistics::AssignDisjointOrigins(const TableStatistics& left,
                                            std::vector<ColumnStats>* lcols,
                                            bool left_null_padded,
                                            const TableStatistics& right,
                                            std::vector<ColumnStats>* rcols,
                                            bool right_null_padded) {
  uint16_t next_id = 1;
  auto assign_side = [&](const TableStatistics& src,
                         std::vector<ColumnStats>* cols, bool null_padded) {
    if (cols == nullptr || cols->empty()) {
      return;
    }
    const bool any_nonzero = std::ranges::any_of(
        *cols, [](const ColumnStats& c) { return c.OriginGroup() != 0; });
    FlatHashMap<uint16_t, uint16_t> remap;
    remap.reserve(std::min<size_t>(cols->size(), 16));
    std::shared_ptr<const OriginTableSample> base_sample;
    if (!any_nonzero && src.row_sample_ != nullptr &&
        !src.row_sample_->rows.empty() && src.row_count_ > 0 &&
        src.stats_ != nullptr && !src.stats_->empty()) {
      base_sample = std::make_shared<OriginTableSample>(OriginTableSample{
          .row_sample = src.row_sample_,
          .row_count = src.row_count_,
          .col_count = src.stats_->size(),
          .effective_rows = src.row_count_,
          .is_sampled = src.is_sampled_,
      });
    }
    for (size_t i = 0; i < cols->size(); ++i) {
      ColumnStats& c = (*cols)[i];
      const uint16_t old_g = c.OriginGroup();
      if (old_g == 0 && any_nonzero) {
        // Leave synthesized/unknown columns on an already-joined side in group
        // 0 so EstimateDistinctRows combines them conservatively via backoff.
        c.SetOrigin(0, 0, nullptr, false);
        continue;
      }
      auto [it, ins] = remap.emplace(old_g, uint16_t{0});
      if (ins && next_id < std::numeric_limits<uint16_t>::max()) {
        it->second = next_id++;
      }
      if (it->second == 0) {
        c.SetOrigin(0, 0, nullptr, false);
        continue;
      }
      if (old_g == 0) {
        const bool attach = base_sample != nullptr && i < src.Columns() &&
                            i <= std::numeric_limits<uint16_t>::max();
        c.SetOrigin(it->second, attach ? static_cast<uint16_t>(i) : uint16_t{0},
                    attach ? base_sample : nullptr, null_padded);
      } else {
        c.SetOrigin(it->second, c.OriginColumn(), c.OriginSample(),
                    c.OriginNullPadded() || null_padded);
      }
    }
  };
  assign_side(left, lcols, left_null_padded);
  assign_side(right, rcols, right_null_padded);
}

void TableStatistics::Concat(const TableStatistics& rhs) {
  const bool was_empty = stats_->empty();
  if (was_empty) {
    row_count_ = rhs.row_count_;
    is_measured_ = rhs.is_measured_;
  } else {
    is_measured_ = is_measured_ && rhs.is_measured_;
  }
  auto& cols = MutableColumns();
  if (was_empty) {
    cols.insert(cols.end(), rhs.stats_->begin(), rhs.stats_->end());
  } else {
    std::vector<ColumnStats> lcols = cols;
    std::vector<ColumnStats> rcols = *rhs.stats_;
    AssignDisjointOrigins(*this, &lcols, false, rhs, &rcols, false);
    const size_t total = lcols.size() + rcols.size();
    std::vector<ColumnStats> merged;
    merged.reserve(total);
    merged.insert(merged.end(), std::make_move_iterator(lcols.begin()),
                  std::make_move_iterator(lcols.end()));
    merged.insert(merged.end(), std::make_move_iterator(rcols.begin()),
                  std::make_move_iterator(rcols.end()));
    cols = std::move(merged);
  }
  for (ColumnStats& c : cols) {
    c.synopsis_flags_ = 0;
  }
  row_sample_.reset();
  functional_deps_.reset();
  extended_stats_.reset();
  physical_stats_.reset();
  index_stats_.reset();
  is_sampled_ = false;
  sample_rate_ = is_measured_ ? 1.0 : 0.0;
  layout_generation_ = 0;
  modification_count_ = 0;
  deleted_modification_count_ = 0;
  unanalyzed_delta_upper_.reset();
}

void TableStatistics::ClearLayoutProofs() {
  layout_generation_ = 0;
  unanalyzed_delta_upper_.reset();
  for (ColumnStats& col : MutableColumns()) {
    col.ClearLayoutProofs();
  }
  if (extended_stats_ != nullptr && !extended_stats_->empty()) {
    bool needs_copy = false;
    for (const ExtendedStatEntry& e : *extended_stats_) {
      if (const auto* lp = std::get_if<ConditionalLpNorms>(&e.payload)) {
        if (std::ranges::any_of(lp->buckets, [](const ConditionalLpBucket& b) {
              return b.exact_flags != 0;
            })) {
          needs_copy = true;
          break;
        }
      } else if (std::holds_alternative<ExpressionStats>(e.payload)) {
        needs_copy = true;
        break;
      }
    }
    if (needs_copy) {
      auto copy =
          std::make_shared<std::vector<ExtendedStatEntry>>(*extended_stats_);
      for (ExtendedStatEntry& e : *copy) {
        if (auto* lp = std::get_if<ConditionalLpNorms>(&e.payload)) {
          for (ConditionalLpBucket& b : lp->buckets) {
            b.exact_flags = 0;
          }
        } else if (auto* es = std::get_if<ExpressionStats>(&e.payload)) {
          for (ExpressionStatItem& item : es->items) {
            item.stats.ClearLayoutProofs();
          }
        }
      }
      extended_stats_ = std::move(copy);
    }
  }
}

void TableStatistics::Assign(
    size_t rows, std::vector<ColumnStats> columns, uint64_t layout_generation,
    std::optional<bool> is_measured,
    std::shared_ptr<const RowSampleData> row_sample,
    std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>>
        functional_deps,
    std::shared_ptr<const std::vector<ExtendedStatEntry>> extended_stats) {
  row_count_ = rows;
  is_measured_ = is_measured.has_value()
                     ? *is_measured
                     : std::ranges::any_of(columns, &ColumnStats::IsMeasured);
  if (layout_generation == 0) {
    for (ColumnStats& col : columns) {
      col.synopsis_flags_ = 0;
    }
  }
  stats_ = std::make_shared<std::vector<ColumnStats>>(std::move(columns));
  row_sample_ = (row_sample != nullptr && !row_sample->Empty())
                    ? std::move(row_sample)
                    : nullptr;
  functional_deps_ = (functional_deps != nullptr && !functional_deps->empty())
                         ? std::move(functional_deps)
                         : nullptr;
  extended_stats_ = (extended_stats != nullptr && !extended_stats->empty())
                        ? std::move(extended_stats)
                        : nullptr;
  physical_stats_.reset();
  index_stats_.reset();
  is_sampled_ = false;
  sample_rate_ = is_measured_ ? 1.0 : 0.0;
  layout_generation_ = layout_generation;
  modification_count_ = 0;
  deleted_modification_count_ = 0;
  unanalyzed_delta_upper_.reset();
}

TableStatistics TableStatistics::operator*(size_t multiplier) const {
  TableStatistics result(*this);
  result.row_count_ = ScaleCount(result.row_count_, Dbl(multiplier));
  for (ColumnStats& stats : result.MutableColumns()) {
    stats.Duplicate(multiplier);
    stats.synopsis_flags_ = 0;
  }
  if (multiplier == 0) {
    result.row_sample_.reset();
  }
  result.extended_stats_.reset();
  result.physical_stats_.reset();
  result.index_stats_.reset();
  result.layout_generation_ = 0;
  result.modification_count_ = 0;
  result.deleted_modification_count_ = 0;
  result.unanalyzed_delta_upper_.reset();
  return result;
}

bool TableStatistics::operator==(const TableStatistics& other) const {
  if (is_measured_ != other.is_measured_ || is_sampled_ != other.is_sampled_ ||
      sample_rate_ != other.sample_rate_ || row_count_ != other.row_count_ ||
      layout_generation_ != other.layout_generation_ ||
      analyzed_at_ms_ != other.analyzed_at_ms_ ||
      modification_count_ != other.modification_count_ ||
      deleted_modification_count_ != other.deleted_modification_count_ ||
      physical_stats_ != other.physical_stats_ || *stats_ != *other.stats_) {
    return false;
  }
  const bool l_smp_empty = row_sample_ == nullptr || row_sample_->Empty();
  const bool r_smp_empty =
      other.row_sample_ == nullptr || other.row_sample_->Empty();
  if (l_smp_empty != r_smp_empty ||
      (!l_smp_empty && row_sample_ != other.row_sample_ &&
       !(*row_sample_ == *other.row_sample_))) {
    return false;
  }
  const auto vec_ptr_eq = [](const auto& l, const auto& r) {
    const bool le = l == nullptr || l->empty();
    const bool re = r == nullptr || r->empty();
    return le == re && (le || l == r || *l == *r);
  };
  return vec_ptr_eq(functional_deps_, other.functional_deps_) &&
         vec_ptr_eq(index_stats_, other.index_stats_) &&
         vec_ptr_eq(extended_stats_, other.extended_stats_);
}

size_t TableStatistics::EstimatedMemoryBytes() const noexcept {
  size_t total = sizeof(*this);
  if (stats_ != nullptr) {
    total = SatAddSize(total, sizeof(*stats_));
    for (const ColumnStats& col : *stats_) {
      total = SatAddSize(total, col.EstimatedMemoryBytes());
    }
  }
  if (row_sample_ != nullptr) {
    total = SatAddSize(total, sizeof(*row_sample_) +
                                  row_sample_->elided_col_mask.capacity() +
                                  row_sample_->cell_trunc_mask.capacity() +
                                  (row_sample_->rows.capacity() * sizeof(Row)));
    for (const Row& r : row_sample_->rows) {
      total = SatAddSize(total, EstimateSampleRowMemoryBytes(r));
    }
  }
  if (functional_deps_ != nullptr) {
    total = SatAddSize(total, sizeof(*functional_deps_) +
                                  (functional_deps_->capacity() *
                                   sizeof(stats::FunctionalDependencyStat)));
    for (const auto& fd : *functional_deps_) {
      total =
          SatAddSize(total, fd.determinant_cols.capacity() * sizeof(size_t));
    }
  }
  if (index_stats_ != nullptr) {
    total =
        SatAddSize(total, sizeof(*index_stats_) +
                              (index_stats_->capacity() * sizeof(IndexStats)));
    for (const IndexStats& idx : *index_stats_) {
      total =
          SatAddSize(total, idx.index_name.capacity() +
                                (idx.prefix_ndv.capacity() * sizeof(uint64_t)) +
                                (idx.key_cols.capacity() * sizeof(uint16_t)));
    }
  }
  if (extended_stats_ != nullptr) {
    total = SatAddSize(total, sizeof(*extended_stats_));
    for (const ExtendedStatEntry& e : *extended_stats_) {
      total = SatAddSize(total, e.EstimatedMemoryBytes());
    }
  }
  return total;
}

Encoder& operator<<(Encoder& encoder, const ValueFrequency& f) {
  if (!ValidateValueFrequencyV9(f)) {
    encoder.SetFormatError("ValueFrequencyV9 invalid entry");
    return encoder;
  }
  uint8_t vf_flags = 0;
  if (f.truncated) vf_flags |= 0x01U;
  if (f.has_full_hash) vf_flags |= 0x02U;
  encoder << f.value << U64(f.count) << vf_flags;
  if (f.has_full_hash) {
    encoder << f.full_len << f.full_hash;
  }
  return encoder;
}

Decoder& operator>>(Decoder& decoder, ValueFrequency& f) {
  ValueFrequency out;
  uint64_t count = 0;
  uint8_t vf_flags = 0;
  decoder >> out.value >> count >> vf_flags;
  if (decoder.Failed() || count == 0 || (vf_flags & ~uint8_t{0x03U}) != 0) {
    decoder.Fail();
    return decoder;
  }
  out.count = static_cast<size_t>(count);
  out.truncated = (vf_flags & 0x01U) != 0;
  out.has_full_hash = (vf_flags & 0x02U) != 0;
  if (out.has_full_hash) {
    decoder >> out.full_len >> out.full_hash;
    if (decoder.Failed()) {
      decoder.Fail();
      return decoder;
    }
  }
  if (!ValidateValueFrequencyV9(out)) {
    decoder.Fail();
    return decoder;
  }
  f = std::move(out);
  return decoder;
}

Encoder& operator<<(Encoder& encoder, const HistogramBucket& b) {
  uint8_t bflags = 0;
  if (b.lower_inclusive) bflags |= 0x01U;
  if (b.upper_inclusive) bflags |= 0x02U;
  if (b.lower_truncated) bflags |= 0x04U;
  if (b.upper_truncated) bflags |= 0x08U;
  return encoder << b.lower << b.upper << U64(b.count) << U64(b.distinct)
                 << U64(b.lower_repeat) << U64(b.repeat_count) << bflags;
}

Decoder& operator>>(Decoder& decoder, HistogramBucket& b) {
  uint64_t count = 0, distinct = 0, lower_repeat = 0, upper_repeat = 0;
  uint8_t bflags = 0;
  decoder >> b.lower >> b.upper >> count >> distinct >> lower_repeat >>
      upper_repeat >> bflags;
  if (decoder.Failed() || count == 0 || distinct == 0 || distinct > count ||
      lower_repeat > count || upper_repeat > count ||
      (bflags & ~uint8_t{0x0FU}) != 0) {
    decoder.Fail();
    return decoder;
  }
  b.count = static_cast<size_t>(count);
  b.distinct = static_cast<size_t>(distinct);
  b.lower_repeat = static_cast<size_t>(lower_repeat);
  b.repeat_count = static_cast<size_t>(upper_repeat);
  b.lower_inclusive = (bflags & 0x01U) != 0;
  b.upper_inclusive = (bflags & 0x02U) != 0;
  b.lower_truncated = (bflags & 0x04U) != 0;
  b.upper_truncated = (bflags & 0x08U) != 0;
  return decoder;
}

namespace {

bool EncodeBigramDfV9(Encoder& encoder, const BigramDfStats& bd, uint64_t nn) {
  if (bd.doc_count > nn || bd.top.size() > kMaxBigramTopCount ||
      (bd.cms_rows != 0 && bd.cms_rows != 4)) {
    return false;
  }
  if (bd.cms_rows == 0) {
    if (bd.cms_width_log2 != 0 || !bd.cms_counters.empty()) {
      return false;
    }
  } else {
    if (bd.cms_width_log2 < 8 || bd.cms_width_log2 > 11) {
      return false;
    }
    const size_t expected =
        static_cast<size_t>(bd.cms_rows) * (size_t{1} << bd.cms_width_log2);
    if (bd.cms_counters.size() != expected) {
      return false;
    }
  }
  for (size_t i = 0; i < bd.top.size(); ++i) {
    const auto& e = bd.top[i];
    if (e.gram.empty() || e.gram.size() > kMaxBigramBytes || e.df == 0 ||
        e.df > bd.doc_count || (i > 0 && e.gram <= bd.top[i - 1].gram)) {
      return false;
    }
  }
  encoder << bd.doc_count << bd.distinct_grams << bd.total_gram_docs
          << static_cast<slot_t>(bd.top.size());
  for (const auto& e : bd.top) {
    encoder << static_cast<uint8_t>(e.gram.size());
    for (const char ch : e.gram) {
      encoder << static_cast<uint8_t>(static_cast<unsigned char>(ch));
    }
    encoder << e.df;
  }
  encoder << bd.cms_rows << bd.cms_width_log2;
  for (const uint16_t c : bd.cms_counters) {
    encoder << static_cast<slot_t>(c);
  }
  return true;
}

bool DecodeBigramDfV9(Decoder& decoder, uint64_t nn, BigramDfStats* out) {
  BigramDfStats bd;
  slot_t top_count = 0;
  decoder >> bd.doc_count >> bd.distinct_grams >> bd.total_gram_docs >>
      top_count;
  if (decoder.Failed() || bd.doc_count > nn || top_count > kMaxBigramTopCount) {
    return false;
  }
  bd.top.reserve(top_count);
  for (slot_t i = 0; i < top_count; ++i) {
    uint8_t glen = 0;
    decoder >> glen;
    if (decoder.Failed() || glen == 0 || glen > kMaxBigramBytes) {
      return false;
    }
    BigramDfEntry e;
    e.gram.resize(glen);
    for (uint8_t j = 0; j < glen; ++j) {
      uint8_t byte = 0;
      decoder >> byte;
      e.gram[j] = static_cast<char>(byte);
    }
    decoder >> e.df;
    if (decoder.Failed() || e.df == 0 || e.df > bd.doc_count ||
        (!bd.top.empty() && e.gram <= bd.top.back().gram)) {
      return false;
    }
    bd.top.push_back(std::move(e));
  }
  decoder >> bd.cms_rows >> bd.cms_width_log2;
  if (decoder.Failed() || (bd.cms_rows != 0 && bd.cms_rows != 4)) {
    return false;
  }
  if (bd.cms_rows == 0) {
    if (bd.cms_width_log2 != 0) {
      return false;
    }
  } else {
    if (bd.cms_width_log2 < 8 || bd.cms_width_log2 > 11) {
      return false;
    }
    const size_t total =
        static_cast<size_t>(bd.cms_rows) * (size_t{1} << bd.cms_width_log2);
    bd.cms_counters.resize(total);
    for (size_t i = 0; i < total; ++i) {
      slot_t c = 0;
      decoder >> c;
      if (decoder.Failed()) {
        return false;
      }
      bd.cms_counters[i] = c;
    }
  }
  *out = std::move(bd);
  return true;
}

bool EncodeCompositeStatsV9(Encoder& encoder, const CompositeColumnStats& cs,
                            ValueType type, bool is_json, uint64_t nn) {
  if (const auto* arr = std::get_if<ArrayColumnStats>(&cs.data)) {
    if (type != ValueType::kArray || arr->empty_count > nn ||
        arr->max_len < arr->min_len || !std::isfinite(arr->avg_len) ||
        arr->avg_len < 0.0 || !std::isfinite(arr->elem_null_frac) ||
        arr->elem_null_frac < 0.0 || arr->elem_null_frac > 1.0 ||
        arr->elem_mcv.size() > kMaxCompositeArrayMcv) {
      return false;
    }
    for (const ValueFrequency& f : arr->elem_mcv) {
      if (!IsValidScalarElemValue(f.value) || !ValidateValueFrequencyV9(f)) {
        return false;
      }
    }
    encoder << uint8_t{1} << arr->empty_count << arr->min_len << arr->max_len
            << arr->avg_len << arr->elem_null_frac << arr->elem_ndv
            << static_cast<slot_t>(arr->elem_mcv.size());
    for (const ValueFrequency& f : arr->elem_mcv) {
      encoder << f;
    }
    return true;
  }
  if (const auto* st = std::get_if<StructColumnStats>(&cs.data)) {
    if (type != ValueType::kStruct || st->fields.empty() ||
        st->fields.size() > kMaxCompositeStructFields) {
      return false;
    }
    for (size_t i = 0; i < st->fields.size(); ++i) {
      const auto& f = st->fields[i];
      if (f.null_count > nn || f.ndv > nn - f.null_count ||
          (i > 0 && f.field_idx <= st->fields[i - 1].field_idx)) {
        return false;
      }
    }
    encoder << uint8_t{2} << static_cast<slot_t>(st->fields.size());
    for (const auto& f : st->fields) {
      encoder << static_cast<slot_t>(f.field_idx) << f.null_count << f.ndv;
    }
    return true;
  }
  if (const auto* js = std::get_if<JsonColumnStats>(&cs.data)) {
    if (type != ValueType::kVarChar || !is_json ||
        js->keys.size() > kMaxCompositeJsonKeys) {
      return false;
    }
    uint64_t acc = 0;
    for (const uint64_t tc : js->type_counts) {
      if (tc > nn - acc) {
        return false;
      }
      acc += tc;
    }
    for (size_t i = 0; i < js->keys.size(); ++i) {
      const auto& k = js->keys[i];
      if (k.key.size() > kMaxCompositeJsonKeyBytes || k.present_count == 0 ||
          k.present_count > js->type_counts[5] || k.ndv > k.present_count ||
          (i > 0 && k.key <= js->keys[i - 1].key)) {
        return false;
      }
    }
    encoder << uint8_t{3};
    for (const uint64_t tc : js->type_counts) {
      encoder << tc;
    }
    encoder << static_cast<slot_t>(js->keys.size());
    for (const auto& k : js->keys) {
      encoder << std::string_view(k.key) << k.present_count << k.ndv;
    }
    return true;
  }
  return false;
}

bool DecodeCompositeStatsV9(Decoder& decoder, ValueType type, bool is_json,
                            uint64_t nn, CompositeColumnStats* out) {
  uint8_t kind = 0;
  decoder >> kind;
  if (decoder.Failed()) {
    return false;
  }
  if (kind == 1) {
    if (type != ValueType::kArray) {
      return false;
    }
    ArrayColumnStats arr;
    slot_t mcv_len = 0;
    decoder >> arr.empty_count >> arr.min_len >> arr.max_len >> arr.avg_len >>
        arr.elem_null_frac >> arr.elem_ndv >> mcv_len;
    if (decoder.Failed() || arr.empty_count > nn || arr.max_len < arr.min_len ||
        !std::isfinite(arr.avg_len) || arr.avg_len < 0.0 ||
        !std::isfinite(arr.elem_null_frac) || arr.elem_null_frac < 0.0 ||
        arr.elem_null_frac > 1.0 || mcv_len > kMaxCompositeArrayMcv) {
      return false;
    }
    arr.elem_mcv.reserve(mcv_len);
    for (slot_t i = 0; i < mcv_len; ++i) {
      ValueFrequency f;
      decoder >> f;
      if (decoder.Failed() || !IsValidScalarElemValue(f.value)) {
        return false;
      }
      arr.elem_mcv.push_back(std::move(f));
    }
    out->data = std::move(arr);
    return true;
  }
  if (kind == 2) {
    if (type != ValueType::kStruct) {
      return false;
    }
    slot_t fcount = 0;
    decoder >> fcount;
    if (decoder.Failed() || fcount == 0 || fcount > kMaxCompositeStructFields) {
      return false;
    }
    StructColumnStats st;
    st.fields.reserve(fcount);
    for (slot_t i = 0; i < fcount; ++i) {
      slot_t fidx = 0;
      StructFieldStat f;
      decoder >> fidx >> f.null_count >> f.ndv;
      f.field_idx = fidx;
      if (decoder.Failed() || f.null_count > nn || f.ndv > nn - f.null_count ||
          (!st.fields.empty() && f.field_idx <= st.fields.back().field_idx)) {
        return false;
      }
      st.fields.push_back(f);
    }
    out->data = std::move(st);
    return true;
  }
  if (kind == 3) {
    if (type != ValueType::kVarChar || !is_json) {
      return false;
    }
    JsonColumnStats js;
    uint64_t acc = 0;
    for (uint64_t& tc : js.type_counts) {
      decoder >> tc;
      if (decoder.Failed() || tc > nn - acc) {
        return false;
      }
      acc += tc;
    }
    slot_t kcount = 0;
    decoder >> kcount;
    if (decoder.Failed() || kcount > kMaxCompositeJsonKeys) {
      return false;
    }
    js.keys.reserve(kcount);
    for (slot_t i = 0; i < kcount; ++i) {
      JsonKeyStat k;
      decoder >> k.key >> k.present_count >> k.ndv;
      if (decoder.Failed() || k.key.size() > kMaxCompositeJsonKeyBytes ||
          k.present_count == 0 || k.present_count > js.type_counts[5] ||
          k.ndv > k.present_count ||
          (!js.keys.empty() && k.key <= js.keys.back().key)) {
        return false;
      }
      js.keys.push_back(std::move(k));
    }
    out->data = std::move(js);
    return true;
  }
  return false;
}

bool ValidateColumnNormsV9(uint64_t nn, double l1, double l2, double l4,
                           double linf, double l2_est, bool norms_exact,
                           bool linf_exact) noexcept {
  for (const double v : {l1, l2, l4, linf, l2_est}) {
    if (!std::isfinite(v) || v < 0.0) {
      return false;
    }
  }
  if (norms_exact) {
    if (!linf_exact || l1 < static_cast<double>(nn) ||
        !LeWithinNormTol(linf, l4) || !LeWithinNormTol(l4, l2) ||
        !LeWithinNormTol(l2, l1) || !LeWithinNormTol(l2_est, l2)) {
      return false;
    }
  }
  return true;
}

}  // namespace

Encoder& operator<<(Encoder& encoder, const ColumnStats& stats) {
  const auto& hist = stats.Histogram();
  const auto& lowest = stats.LowestValues();
  const auto& highest = stats.HighestValues();
  const auto& mcv = stats.MostCommonValues();
  if (hist.size() > kMaxHistogramBucketCount ||
      lowest.size() > kBoundaryValueCount ||
      highest.size() > kBoundaryValueCount ||
      mcv.size() > kMaxMostCommonValueCount) {
    encoder.SetFormatError("TLSTCOL9 distribution exceeds maximum cardinality");
    return encoder;
  }
  const uint64_t nn = U64(stats.non_null_count_);
  const uint64_t nulls = U64(stats.null_count_);
  const uint64_t nans = U64(stats.nan_count_);
  const bool valid_syn = (stats.synopsis_flags_ & ~kSynopsisValidMask) == 0 &&
                         ((stats.synopsis_flags_ & kSynopsisHas) != 0 ||
                          stats.synopsis_flags_ == 0);
  if (nn > std::numeric_limits<uint64_t>::max() - nulls ||
      (stats.type_ != ValueType::kDouble && nans != 0) || nans > nn ||
      (stats.is_unsigned_ && stats.type_ != ValueType::kInt64) ||
      (stats.is_json_ && stats.type_ != ValueType::kVarChar) ||
      (stats.is_bool_ &&
       (stats.type_ != ValueType::kInt64 || stats.is_unsigned_)) ||
      stats.collation_ > static_cast<uint8_t>(Collation::kCaseInsensitive) ||
      ((stats.type_ != ValueType::kVarChar || stats.is_json_) &&
       stats.collation_ != 0) ||
      !valid_syn || !std::isfinite(stats.correlation_) ||
      stats.correlation_ < -1.0 || stats.correlation_ > 1.0 ||
      !std::isfinite(stats.avg_width_bytes_) || stats.avg_width_bytes_ < 0.0 ||
      !ValidateColumnNormsV9(nn, stats.degree_l1_norm_, stats.degree_l2_norm_,
                             stats.degree_l4_norm_, stats.degree_linf_norm_,
                             stats.degree_l2_est_, stats.norms_exact_upper_,
                             stats.linf_exact_upper_)) {
    encoder.SetFormatError("TLSTCOL9 scalar or flag field out of range");
    return encoder;
  }
  const StatsColumnSpec spec = stats.ColumnSpec();
  const Collation col_coll = CollationOf(stats.collation_);
  const bool has_minmax = stats.min_max_.has_value() && nn > 0 && nn > nans;
  if (has_minmax) {
    const ColumnMinMax& mm = *stats.min_max_;
    if ((mm.min_exact && mm.min_truncated) ||
        (mm.max_exact && mm.max_truncated) ||
        !IsValidStatsValueV9(mm.min_value, spec, /*allow_nan=*/false) ||
        !IsValidStatsValueV9(mm.max_value, spec, /*allow_nan=*/false) ||
        CompareUnderCollation(mm.min_value, mm.max_value, col_coll) > 0) {
      encoder.SetFormatError("TLSTCOL9 invalid min/max bounds");
      return encoder;
    }
  }
  std::string vec_blob;
  EncodeVectorStatsBlob(stats.vector_stats_, &vec_blob);
  if (vec_blob.size() > kMaxVectorStatsBlobBytes) {
    encoder.SetFormatError("TLSTCOL9 vector stats blob exceeds limit");
    return encoder;
  }
  const bool has_vec = !vec_blob.empty();
  const bool has_hll = stats.hll_ != nullptr && !stats.hll_->Empty();
  const bool has_bigram = stats.bigram_df_ != nullptr;
  if (has_bigram && stats.type_ != ValueType::kVarChar) {
    encoder.SetFormatError("TLSTCOL9 bigram_df requires kVarChar");
    return encoder;
  }
  bool has_comp = stats.composite_stats_ != nullptr;
  if (has_comp) {
    if (const auto* st =
            std::get_if<StructColumnStats>(&stats.composite_stats_->data);
        st != nullptr && st->fields.empty()) {
      has_comp = false;  // Empty STRUCT<> omits has_composite_stats.
    }
  }
  if (has_comp && stats.type_ != ValueType::kArray &&
      stats.type_ != ValueType::kStruct && !stats.is_json_) {
    encoder.SetFormatError("TLSTCOL9 composite_stats type mismatch");
    return encoder;
  }

  const double ds = (std::isfinite(stats.dist_scale_) && stats.dist_scale_ >= 0)
                        ? stats.dist_scale_
                        : 0.0;
  const bool need_scale = (ds != 1.0);
  std::vector<HistogramBucket> enc_hist;
  enc_hist.reserve(hist.size());
  for (const HistogramBucket& b : hist) {
    HistogramBucket sb = b;
    if (need_scale) {
      sb.count = ScaleCount(b.count, ds);
      if (sb.count == 0) {
        continue;
      }
      sb.distinct = std::clamp<size_t>(
          ScaleDistinctYao(b.distinct, b.count, sb.count, ds), 1, sb.count);
      sb.lower_repeat = std::min(sb.count, ScaleCount(b.lower_repeat, ds));
      sb.repeat_count = std::min(sb.count, ScaleCount(b.repeat_count, ds));
      const bool eq_b =
          CompareUnderCollation(sb.lower, sb.upper, col_coll) == 0;
      if ((eq_b && !sb.lower_truncated && !sb.upper_truncated) ||
          (sb.distinct == 1 && eq_b)) {
        sb.distinct = 1;
        sb.lower_repeat = sb.count;
        sb.repeat_count = sb.count;
      } else if (sb.distinct == 1) {
        if (sb.count >= 2) {
          sb.distinct = 2;
        } else {
          sb.upper = sb.lower;
          sb.upper_truncated = sb.lower_truncated;
          sb.lower_repeat = 1;
          sb.repeat_count = 1;
        }
      }
      if (sb.distinct > 1 && sb.lower_repeat > sb.count - sb.repeat_count) {
        sb.lower_repeat = sb.count - sb.repeat_count;
      }
    }
    const HistogramBucket* prev = enc_hist.empty() ? nullptr : &enc_hist.back();
    if (!ValidateHistogramBucketV9(sb, spec, col_coll, prev)) {
      encoder.SetFormatError("TLSTCOL9 invalid histogram bucket");
      return encoder;
    }
    enc_hist.push_back(std::move(sb));
  }

  auto prep_freqs = [&](const std::vector<ValueFrequency>& list,
                        std::vector<ValueFrequency>* out) -> bool {
    out->reserve(list.size());
    for (const ValueFrequency& f : list) {
      ValueFrequency sf = f;
      if (need_scale) {
        sf.count = ScaleCount(f.count, ds);
      }
      if (sf.count == 0) {
        continue;  // Skip in-memory synthetic count==0 sentinels / scaled-0.
      }
      if (!IsValidStatsValueV9(sf.value, spec, /*allow_nan=*/false) ||
          !ValidateValueFrequencyV9(sf)) {
        return false;
      }
      out->push_back(std::move(sf));
    }
    return true;
  };
  std::vector<ValueFrequency> enc_lo, enc_hi, enc_mcv;
  if (!prep_freqs(lowest, &enc_lo) || !prep_freqs(highest, &enc_hi) ||
      !prep_freqs(mcv, &enc_mcv)) {
    encoder.SetFormatError("TLSTCOL9 invalid frequency entry");
    return encoder;
  }

  slot_t flags = 0;
  if (stats.is_measured_) flags |= 0x0001U;
  if (stats.norms_exact_upper_) flags |= 0x0002U;
  if (stats.linf_exact_upper_) flags |= 0x0004U;
  if (stats.is_non_decreasing_) flags |= 0x0008U;
  if (stats.has_truncated_values_) flags |= 0x0010U;
  if (stats.is_unsigned_) flags |= 0x0020U;
  if (stats.is_json_) flags |= 0x0040U;
  if (stats.is_bool_) flags |= 0x0080U;
  if (has_minmax) flags |= 0x0100U;
  if (has_vec) flags |= 0x0200U;
  if (has_hll) flags |= 0x0400U;
  if (has_bigram) flags |= 0x0800U;
  if (has_comp) flags |= 0x1000U;

  const uint64_t distinct = std::min<uint64_t>(U64(stats.distinct_count_), nn);
  encoder << kStatsColMagicV9 << stats.type_ << flags << stats.collation_ << nn
          << nulls << nans << distinct << U64(stats.base_domain_ndv_)
          << stats.compressed_bytes_ << stats.synopsis_flags_;

  if (has_minmax) {
    const ColumnMinMax& mm = *stats.min_max_;
    uint8_t mm_flags = 0;
    if (mm.min_exact) mm_flags |= 0x01U;
    if (mm.max_exact) mm_flags |= 0x02U;
    if (mm.min_truncated) mm_flags |= 0x04U;
    if (mm.max_truncated) mm_flags |= 0x08U;
    encoder << mm_flags << mm.min_value << mm.max_value;
  }

  encoder << static_cast<uint32_t>(enc_hist.size());
  for (const HistogramBucket& b : enc_hist) {
    encoder << b;
  }
  for (const auto* list : {&enc_lo, &enc_hi, &enc_mcv}) {
    encoder << static_cast<uint32_t>(list->size());
    for (const ValueFrequency& f : *list) {
      encoder << f;
    }
  }

  encoder << stats.correlation_ << stats.avg_width_bytes_
          << stats.degree_l1_norm_ << stats.degree_l2_norm_
          << stats.degree_l4_norm_ << stats.degree_linf_norm_
          << stats.degree_l2_est_;
  if (has_vec) {
    WriteBlob32(encoder, vec_blob);
  }
  if (has_hll) {
    stats.hll_->Encode(encoder);
  }
  if (has_bigram && !EncodeBigramDfV9(encoder, *stats.bigram_df_, nn)) {
    encoder.SetFormatError("TLSTCOL9 invalid BigramDfStats");
    return encoder;
  }
  if (has_comp && !EncodeCompositeStatsV9(encoder, *stats.composite_stats_,
                                          stats.type_, stats.is_json_, nn)) {
    encoder.SetFormatError("TLSTCOL9 invalid CompositeColumnStats");
    return encoder;
  }
  return encoder;
}

Decoder& operator>>(Decoder& decoder, ColumnStats& stats) {
  auto fail = [&]() -> Decoder& {
    stats = ColumnStats{};
    decoder.Fail();
    return decoder;
  };
  uint64_t magic = 0;
  ValueType type = ValueType::kNull;
  slot_t flags = 0;
  uint8_t coll = 0;
  uint64_t nn = 0, nulls = 0, nans = 0, ndv = 0, base_ndv = 0, comp_bytes = 0;
  uint8_t syn_flags = 0;
  decoder >> magic >> type >> flags >> coll >> nn >> nulls >> nans >> ndv >>
      base_ndv >> comp_bytes >> syn_flags;
  if (decoder.Failed() || magic != kStatsColMagicV9 ||
      (flags & ~slot_t{0x1FFFU}) != 0) {
    return fail();
  }
  const bool is_measured = (flags & 0x0001U) != 0;
  const bool norms_exact = (flags & 0x0002U) != 0;
  const bool linf_exact = (flags & 0x0004U) != 0;
  const bool is_non_dec = (flags & 0x0008U) != 0;
  const bool has_trunc = (flags & 0x0010U) != 0;
  const bool is_unsigned = (flags & 0x0020U) != 0;
  const bool is_json = (flags & 0x0040U) != 0;
  const bool is_bool = (flags & 0x0080U) != 0;
  const bool has_minmax = (flags & 0x0100U) != 0;
  const bool has_vec = (flags & 0x0200U) != 0;
  const bool has_hll = (flags & 0x0400U) != 0;
  const bool has_bigram = (flags & 0x0800U) != 0;
  const bool has_comp = (flags & 0x1000U) != 0;

  if ((is_unsigned && type != ValueType::kInt64) ||
      (is_json && type != ValueType::kVarChar) ||
      (is_bool && (type != ValueType::kInt64 || is_unsigned)) ||
      (has_bigram && type != ValueType::kVarChar) ||
      (has_comp && type != ValueType::kArray && type != ValueType::kStruct &&
       !is_json) ||
      coll > static_cast<uint8_t>(Collation::kCaseInsensitive) ||
      ((type != ValueType::kVarChar || is_json) && coll != 0) ||
      nn > std::numeric_limits<uint64_t>::max() - nulls ||
      (type != ValueType::kDouble && nans != 0) || nans > nn || ndv > nn ||
      (has_minmax && (nn == 0 || nn == nans)) ||
      (syn_flags & ~kSynopsisValidMask) != 0 ||
      ((syn_flags & kSynopsisHas) == 0 && syn_flags != 0)) {
    return fail();
  }

  const StatsColumnSpec spec{.type = type,
                             .collation = coll,
                             .is_unsigned = is_unsigned,
                             .is_json = is_json};
  const Collation col_coll = CollationOf(coll);

  std::optional<ColumnMinMax> min_max;
  if (has_minmax) {
    uint8_t mm_flags = 0;
    ColumnMinMax mm;
    decoder >> mm_flags >> mm.min_value >> mm.max_value;
    if (decoder.Failed() || (mm_flags & ~uint8_t{0x0FU}) != 0) {
      return fail();
    }
    mm.min_exact = (mm_flags & 0x01U) != 0;
    mm.max_exact = (mm_flags & 0x02U) != 0;
    mm.min_truncated = (mm_flags & 0x04U) != 0;
    mm.max_truncated = (mm_flags & 0x08U) != 0;
    if ((mm.min_exact && mm.min_truncated) ||
        (mm.max_exact && mm.max_truncated) ||
        !IsValidStatsValueV9(mm.min_value, spec, /*allow_nan=*/false) ||
        !IsValidStatsValueV9(mm.max_value, spec, /*allow_nan=*/false) ||
        CompareUnderCollation(mm.min_value, mm.max_value, col_coll) > 0) {
      return fail();
    }
    min_max = std::move(mm);
  }

  uint32_t hist_len = 0;
  decoder >> hist_len;
  if (decoder.Failed() || hist_len > kMaxHistogramBucketCount) {
    return fail();
  }
  std::vector<HistogramBucket> hist;
  hist.reserve(hist_len);
  for (uint32_t i = 0; i < hist_len; ++i) {
    HistogramBucket b;
    decoder >> b;
    const HistogramBucket* prev = hist.empty() ? nullptr : &hist.back();
    if (decoder.Failed() ||
        !ValidateHistogramBucketV9(b, spec, col_coll, prev)) {
      return fail();
    }
    hist.push_back(std::move(b));
  }

  auto read_freqs = [&](size_t max_len,
                        std::vector<ValueFrequency>* out) -> bool {
    uint32_t len = 0;
    decoder >> len;
    if (decoder.Failed() || len > max_len) {
      return false;
    }
    out->clear();
    out->reserve(len);
    for (uint32_t i = 0; i < len; ++i) {
      ValueFrequency f;
      decoder >> f;
      if (decoder.Failed() ||
          !IsValidStatsValueV9(f.value, spec, /*allow_nan=*/false)) {
        return false;
      }
      out->push_back(std::move(f));
    }
    return true;
  };
  std::vector<ValueFrequency> lowest, highest, mcv;
  if (!read_freqs(kBoundaryValueCount, &lowest) ||
      !read_freqs(kBoundaryValueCount, &highest) ||
      !read_freqs(kMaxMostCommonValueCount, &mcv)) {
    return fail();
  }

  double corr = 0.0, avg_w = 0.0, l1 = 0.0, l2 = 0.0, l4 = 0.0, linf = 0.0,
         l2_est = 0.0;
  decoder >> corr >> avg_w >> l1 >> l2 >> l4 >> linf >> l2_est;
  if (decoder.Failed() || !std::isfinite(corr) || corr < -1.0 || corr > 1.0 ||
      !std::isfinite(avg_w) || avg_w < 0.0 ||
      !ValidateColumnNormsV9(nn, l1, l2, l4, linf, l2_est, norms_exact,
                             linf_exact)) {
    return fail();
  }

  std::optional<VectorColumnStatistics> vec_stats;
  if (has_vec) {
    std::string blob;
    if (!ReadBlob32(decoder, kMaxVectorStatsBlobBytes, &blob)) {
      return fail();
    }
    auto vs = VectorColumnStatistics::Deserialize(blob);
    if (!vs.HasValue()) {
      return fail();
    }
    vec_stats = vs.MoveValue();
  }

  std::shared_ptr<const HllSketch> hll;
  if (has_hll) {
    auto sketch = std::make_shared<HllSketch>();
    sketch->Decode(decoder);
    if (decoder.Failed() || sketch->Empty()) {
      return fail();
    }
    hll = std::move(sketch);
  }

  std::shared_ptr<const BigramDfStats> bigram_df;
  if (has_bigram) {
    auto bd = std::make_shared<BigramDfStats>();
    if (!DecodeBigramDfV9(decoder, nn, bd.get())) {
      return fail();
    }
    bigram_df = std::move(bd);
  }

  std::shared_ptr<const CompositeColumnStats> comp_stats;
  if (has_comp) {
    auto cs = std::make_shared<CompositeColumnStats>();
    if (!DecodeCompositeStatsV9(decoder, type, is_json, nn, cs.get())) {
      return fail();
    }
    comp_stats = std::move(cs);
  }

  ColumnStats out(type);
  out.non_null_count_ = static_cast<size_t>(nn);
  out.null_count_ = static_cast<size_t>(nulls);
  out.nan_count_ = static_cast<size_t>(nans);
  out.distinct_count_ = static_cast<size_t>(ndv);
  out.base_domain_ndv_ = static_cast<size_t>(base_ndv);
  out.compressed_bytes_ = comp_bytes;
  out.min_max_ = std::move(min_max);
  if (!hist.empty() || !lowest.empty() || !highest.empty() || !mcv.empty()) {
    out.dist_ = std::make_shared<ColumnStats::ColumnDistribution>(
        ColumnStats::ColumnDistribution{
            .histogram = std::move(hist),
            .lowest = std::move(lowest),
            .highest = std::move(highest),
            .most_common = std::move(mcv),
        });
  }
  out.dist_scale_ = 1.0;
  out.correlation_ = corr;
  out.avg_width_bytes_ = avg_w;
  out.degree_l1_norm_ = l1;
  out.degree_l2_norm_ = l2;
  out.degree_l4_norm_ = l4;
  out.degree_linf_norm_ = linf;
  out.degree_l2_est_ = l2_est;
  out.collation_ = coll;
  out.synopsis_flags_ = syn_flags;
  out.is_measured_ = is_measured;
  out.norms_exact_upper_ = norms_exact;
  out.linf_exact_upper_ = linf_exact;
  out.is_non_decreasing_ = is_non_dec;
  out.has_truncated_values_ = has_trunc;
  out.is_unsigned_ = is_unsigned;
  out.is_json_ = is_json;
  out.is_bool_ = is_bool;
  out.vector_stats_ = std::move(vec_stats);
  out.hll_ = std::move(hll);
  out.bigram_df_ = std::move(bigram_df);
  out.composite_stats_ = std::move(comp_stats);
  stats = std::move(out);
  return decoder;
}

StatusOr<std::string> EncodeStatsMetaV9(const StatisticsMetaV9& meta) {
  const bool rate_ok =
      std::isfinite(meta.sample_rate) &&
      (!meta.is_measured ? (!meta.is_sampled && meta.sample_rate == 0.0)
                         : (meta.is_sampled ? (meta.sample_rate > 0.0 &&
                                               meta.sample_rate <= 1.0)
                                            : (meta.sample_rate == 1.0)));
  if (!rate_ok || meta.column_count > kMaxStatisticsColumns ||
      (meta.is_sampled && meta.layout_generation != 0) ||
      meta.sample_rows > kMaxRowSampleRows ||
      meta.sample_chunks > kMaxRowSampleChunks ||
      (meta.sample_rows == 0) != (meta.sample_chunks == 0) ||
      meta.fd_count > kMaxFunctionalDeps ||
      meta.ext_count > kMaxExtendedStatsEntries ||
      meta.index_stats.size() > kMaxIndexStatsCount) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TLSTMET9 header field out of range");
  }
  if (meta.deleted_modification_count > meta.modification_count) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "TLSTMT10 deleted_modification_count exceeds modification_count");
  }
  if (meta.physical.has_value() &&
      meta.physical->cold_page_count > meta.physical->heap_page_count) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TLSTMET9 cold_page_count exceeds heap_page_count");
  }
  for (size_t i = 0; i < meta.index_stats.size(); ++i) {
    const IndexStats& idx = meta.index_stats[i];
    const auto kind_u = static_cast<uint8_t>(idx.kind);
    const bool pid_ok =
        idx.kind == IndexStatKind::kHnsw
            ? (idx.root_pid == 0)
            : (idx.root_pid != 0 &&
               idx.root_pid != std::numeric_limits<uint64_t>::max());
    const bool cluster_ok =
        idx.has_clustering_stats
            ? (idx.kind == IndexStatKind::kLsm &&
               std::isfinite(idx.clustering_factor_val) &&
               idx.clustering_factor_val >= 0.0 &&
               idx.clustering_factor_val <= 1.0)
            : (idx.leaf_page_count == 0 && idx.clustering_factor_val == 0.0);
    if (idx.index_name.empty() || idx.index_name.size() > 256 ||
        (i > 0 && idx.index_name <= meta.index_stats[i - 1].index_name) ||
        kind_u > 2 || !pid_ok || idx.live_entries > idx.entry_count ||
        idx.tombstone_count > idx.entry_count ||
        idx.prefix_ndv.size() > kMaxIndexPrefixLen ||
        (idx.kind != IndexStatKind::kLsm && !idx.prefix_ndv.empty()) ||
        !cluster_ok) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TLSTMET9 invalid IndexStats entry");
    }
    for (size_t k = 0; k < idx.prefix_ndv.size(); ++k) {
      if (idx.prefix_ndv[k] > meta.row_count ||
          (k > 0 && idx.prefix_ndv[k] < idx.prefix_ndv[k - 1])) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTMET9 invalid IndexStats prefix_ndv");
      }
    }
  }
  slot_t flags = 0;
  if (meta.is_measured) flags |= 0x0001U;
  if (meta.is_sampled) flags |= 0x0002U;
  if (meta.physical.has_value()) flags |= 0x0004U;
  if (!meta.index_stats.empty()) flags |= 0x0008U;

  std::string out;
  out.reserve(128);
  Encoder enc(out);
  enc << kStatsMetaMagicV10 << flags << meta.column_count << meta.row_count
      << meta.layout_generation << meta.analyzed_at_ms
      << meta.modification_count << meta.deleted_modification_count
      << meta.sample_rate << meta.sample_rows << meta.sample_chunks
      << meta.fd_count << meta.ext_count;
  if (meta.physical.has_value()) {
    const PhysicalTableStats& p = *meta.physical;
    enc << p.heap_page_count << p.stub_page_count << p.cold_page_count
        << p.heap_bytes << p.tlcs_compressed_bytes << p.tlcs_uncompressed_bytes
        << p.tlcs_block_count;
  }
  if (!meta.index_stats.empty()) {
    enc << static_cast<slot_t>(meta.index_stats.size());
    for (const IndexStats& idx : meta.index_stats) {
      uint8_t idx_flags = 0;
      if (idx.is_unique) idx_flags |= 0x01U;
      if (!idx.prefix_ndv.empty()) idx_flags |= 0x02U;
      if (idx.has_clustering_stats) idx_flags |= 0x04U;
      enc << std::string_view(idx.index_name) << static_cast<uint8_t>(idx.kind)
          << idx_flags << idx.root_pid << idx.entry_count << idx.live_entries
          << idx.tombstone_count << idx.run_count
          << static_cast<slot_t>(idx.level_count) << idx.size_bytes
          << static_cast<slot_t>(idx.prefix_ndv.size());
      for (const uint64_t ndv : idx.prefix_ndv) {
        enc << ndv;
      }
      if (idx.has_clustering_stats) {
        enc << idx.leaf_page_count << idx.clustering_factor_val;
      }
    }
  }
  RETURN_IF_FAIL(enc.GetStatus());
  if (out.size() > kMaxStatsMetaBytes) {
    return StatusError(StatusCode::kTooBigData,
                       "TLSTMET9 encoded payload exceeds 256 KiB limit");
  }
  return out;
}

StatusOr<StatisticsMetaV9> DecodeStatsMetaV9(std::string_view encoded) {
  if (encoded.empty() || encoded.size() > kMaxStatsMetaBytes) {
    return StatusError(StatusCode::kCorrupt, "TLSTMET9 invalid payload size");
  }
  try {
    detail::StringViewBuffer buffer(encoded);
    std::istream stream(&buffer);
    Decoder dec(stream);
    uint64_t magic = 0;
    slot_t flags = 0;
    StatisticsMetaV9 m;
    dec >> magic >> flags >> m.column_count >> m.row_count >>
        m.layout_generation >> m.analyzed_at_ms >> m.modification_count >>
        m.deleted_modification_count >> m.sample_rate >> m.sample_rows >>
        m.sample_chunks >> m.fd_count >> m.ext_count;
    if (dec.Failed() || magic != kStatsMetaMagicV10 ||
        (flags & ~slot_t{0x000FU}) != 0 ||
        m.deleted_modification_count > m.modification_count) {
      return StatusError(StatusCode::kCorrupt, "TLSTMT10 invalid header");
    }
    m.is_measured = (flags & 0x0001U) != 0;
    m.is_sampled = (flags & 0x0002U) != 0;
    const bool has_phys = (flags & 0x0004U) != 0;
    const bool has_idx = (flags & 0x0008U) != 0;
    const bool rate_ok =
        std::isfinite(m.sample_rate) &&
        (!m.is_measured
             ? (!m.is_sampled && m.sample_rate == 0.0)
             : (m.is_sampled ? (m.sample_rate > 0.0 && m.sample_rate <= 1.0)
                             : (m.sample_rate == 1.0)));
    if (!rate_ok || m.column_count > kMaxStatisticsColumns ||
        (m.is_sampled && m.layout_generation != 0) ||
        m.sample_rows > kMaxRowSampleRows ||
        m.sample_chunks > kMaxRowSampleChunks ||
        (m.sample_rows == 0) != (m.sample_chunks == 0) ||
        m.fd_count > kMaxFunctionalDeps ||
        m.ext_count > kMaxExtendedStatsEntries) {
      return StatusError(StatusCode::kCorrupt,
                         "TLSTMET9 header field out of range");
    }
    if (has_phys) {
      PhysicalTableStats p;
      dec >> p.heap_page_count >> p.stub_page_count >> p.cold_page_count >>
          p.heap_bytes >> p.tlcs_compressed_bytes >>
          p.tlcs_uncompressed_bytes >> p.tlcs_block_count;
      if (dec.Failed() || p.cold_page_count > p.heap_page_count) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTMET9 invalid PhysicalTableStats");
      }
      m.physical = p;
    }
    if (has_idx) {
      slot_t idx_count = 0;
      dec >> idx_count;
      if (dec.Failed() || idx_count == 0 || idx_count > kMaxIndexStatsCount) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTMET9 invalid index_count");
      }
      m.index_stats.reserve(idx_count);
      for (slot_t i = 0; i < idx_count; ++i) {
        IndexStats idx;
        uint8_t kind_u = 0, idx_flags = 0;
        slot_t level_u = 0, prefix_len = 0;
        dec >> idx.index_name >> kind_u >> idx_flags >> idx.root_pid >>
            idx.entry_count >> idx.live_entries >> idx.tombstone_count >>
            idx.run_count >> level_u >> idx.size_bytes >> prefix_len;
        if (dec.Failed() || idx.index_name.empty() ||
            idx.index_name.size() > 256 ||
            (!m.index_stats.empty() &&
             idx.index_name <= m.index_stats.back().index_name) ||
            kind_u > 2 || (idx_flags & ~uint8_t{0x07U}) != 0) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTMET9 invalid IndexStats header");
        }
        idx.kind = static_cast<IndexStatKind>(kind_u);
        idx.is_unique = (idx_flags & 0x01U) != 0;
        const bool has_prefix = (idx_flags & 0x02U) != 0;
        const bool has_cluster = (idx_flags & 0x04U) != 0;
        idx.level_count = level_u;
        const bool pid_ok =
            idx.kind == IndexStatKind::kHnsw
                ? (idx.root_pid == 0)
                : (idx.root_pid != 0 &&
                   idx.root_pid != std::numeric_limits<uint64_t>::max());
        if (!pid_ok || idx.live_entries > idx.entry_count ||
            idx.tombstone_count > idx.entry_count ||
            (has_prefix && idx.kind != IndexStatKind::kLsm) ||
            (has_cluster && idx.kind != IndexStatKind::kLsm) ||
            (prefix_len == 0) == has_prefix ||
            prefix_len > kMaxIndexPrefixLen) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTMET9 invalid IndexStats fields");
        }
        idx.prefix_ndv.reserve(prefix_len);
        for (slot_t k = 0; k < prefix_len; ++k) {
          uint64_t ndv = 0;
          dec >> ndv;
          if (dec.Failed() || ndv > m.row_count ||
              (!idx.prefix_ndv.empty() && ndv < idx.prefix_ndv.back())) {
            return StatusError(StatusCode::kCorrupt,
                               "TLSTMET9 invalid IndexStats prefix_ndv");
          }
          idx.prefix_ndv.push_back(ndv);
        }
        if (has_cluster) {
          dec >> idx.leaf_page_count >> idx.clustering_factor_val;
          if (dec.Failed() || !std::isfinite(idx.clustering_factor_val) ||
              idx.clustering_factor_val < 0.0 ||
              idx.clustering_factor_val > 1.0) {
            return StatusError(StatusCode::kCorrupt,
                               "TLSTMET9 invalid IndexStats clustering stats");
          }
          idx.has_clustering_stats = true;
        }
        m.index_stats.push_back(std::move(idx));
      }
    }
    if (dec.Failed() || !dec.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLSTMET9 truncated or trailing bytes");
    }
    return m;
  } catch (...) {
    return StatusFromCurrentException("DecodeStatsMetaV9 failed");
  }
}

StatusOr<std::string> EncodeFunctionalDepsV9(
    const std::vector<stats::FunctionalDependencyStat>& fds,
    size_t column_count, bool table_is_sampled) {
  if (fds.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TLSTFD09 requires at least one functional dependency");
  }
  if (column_count > kMaxStatisticsColumns || fds.size() > kMaxFunctionalDeps) {
    return StatusError(StatusCode::kTooBigData,
                       "TLSTFD09 exceeds maximum column or FD count");
  }
  std::string out;
  Encoder encoder(out);
  encoder << kStatsFdMagicV9 << static_cast<uint32_t>(fds.size());
  for (size_t i = 0; i < fds.size(); ++i) {
    const auto& fd = fds[i];
    if (fd.determinant_cols.empty() ||
        fd.determinant_cols.size() > kMaxFdDeterminantCols ||
        fd.determinant_cols.size() > column_count ||
        fd.dependent_col >= column_count || !std::isfinite(fd.degree) ||
        fd.degree < 0.0 || fd.degree > 1.0 || fd.support_rows == 0 ||
        (table_is_sampled && fd.exact_full_scan)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TLSTFD09 invalid functional dependency entry");
    }
    for (size_t j = 0; j < fd.determinant_cols.size(); ++j) {
      if (fd.determinant_cols[j] >= column_count ||
          fd.determinant_cols[j] == fd.dependent_col ||
          (j > 0 && fd.determinant_cols[j] <= fd.determinant_cols[j - 1])) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTFD09 determinant columns must be sorted, "
                           "unique, in-range, and exclude dependent column");
      }
    }
    for (size_t p = 0; p < i; ++p) {
      if (fds[p].dependent_col == fd.dependent_col &&
          fds[p].determinant_cols == fd.determinant_cols) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTFD09 duplicate functional dependency");
      }
    }
    const uint8_t fd_flags = fd.exact_full_scan ? uint8_t{0x01U} : uint8_t{0};
    encoder << fd_flags << static_cast<slot_t>(fd.determinant_cols.size());
    for (const size_t c : fd.determinant_cols) {
      encoder << static_cast<slot_t>(c);
    }
    encoder << static_cast<slot_t>(fd.dependent_col) << fd.degree
            << fd.support_rows;
  }
  RETURN_IF_FAIL(encoder.GetStatus());
  if (out.size() > kMaxStatsFdBytes) {
    return StatusError(StatusCode::kTooBigData,
                       "TLSTFD09 encoded payload exceeds limit");
  }
  return out;
}

StatusOr<std::vector<stats::FunctionalDependencyStat>> DecodeFunctionalDepsV9(
    std::string_view encoded, size_t column_count, bool table_is_sampled) {
  if (encoded.empty() || encoded.size() > kMaxStatsFdBytes ||
      column_count > kMaxStatisticsColumns) {
    return StatusError(StatusCode::kCorrupt, "TLSTFD09 invalid payload size");
  }
  try {
    detail::StringViewBuffer buffer(encoded);
    std::istream stream(&buffer);
    Decoder decoder(stream);
    uint64_t magic = 0;
    uint32_t fd_count = 0;
    decoder >> magic >> fd_count;
    if (decoder.Failed() || magic != kStatsFdMagicV9 || fd_count == 0 ||
        fd_count > kMaxFunctionalDeps) {
      return StatusError(StatusCode::kCorrupt, "TLSTFD09 invalid header");
    }
    std::vector<stats::FunctionalDependencyStat> out;
    out.reserve(fd_count);
    for (uint32_t i = 0; i < fd_count; ++i) {
      uint8_t fd_flags = 0;
      slot_t det_len = 0;
      decoder >> fd_flags >> det_len;
      if (decoder.Failed() || (fd_flags & ~uint8_t{0x01U}) != 0 ||
          det_len == 0 || det_len > kMaxFdDeterminantCols ||
          det_len > column_count) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTFD09 invalid flags or determinant length");
      }
      const bool exact = (fd_flags & 0x01U) != 0;
      if (table_is_sampled && exact) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTFD09 exact_full_scan set on sampled table");
      }
      stats::FunctionalDependencyStat fd;
      fd.exact_full_scan = exact;
      fd.determinant_cols.reserve(det_len);
      for (slot_t j = 0; j < det_len; ++j) {
        slot_t col = 0;
        decoder >> col;
        if (decoder.Failed() || col >= column_count ||
            (j > 0 && col <= fd.determinant_cols.back())) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTFD09 invalid determinant column");
        }
        fd.determinant_cols.push_back(col);
      }
      slot_t dep = 0;
      double degree = 0.0;
      uint32_t support_rows = 0;
      decoder >> dep >> degree >> support_rows;
      if (decoder.Failed() || dep >= column_count || !std::isfinite(degree) ||
          degree < 0.0 || degree > 1.0 || support_rows == 0 ||
          std::ranges::find(fd.determinant_cols, static_cast<size_t>(dep)) !=
              fd.determinant_cols.end()) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTFD09 invalid dependent column, degree, or "
                           "support_rows");
      }
      fd.dependent_col = dep;
      fd.degree = degree;
      fd.support_rows = support_rows;
      for (const auto& prev : out) {
        if (prev.dependent_col == fd.dependent_col &&
            prev.determinant_cols == fd.determinant_cols) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTFD09 duplicate functional dependency");
        }
      }
      out.push_back(std::move(fd));
    }
    if (decoder.Failed() || !decoder.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLSTFD09 truncated or trailing bytes");
    }
    return out;
  } catch (...) {
    return StatusFromCurrentException("DecodeFunctionalDepsV9 failed");
  }
}

StatusOr<std::vector<std::string>> EncodeRowSampleChunksV9(
    const RowSampleData& sample, size_t column_count) {
  if (sample.Empty()) {
    return std::vector<std::string>{};
  }
  if (column_count == 0 || column_count > kMaxStatisticsColumns) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TLSTSMP9 invalid column count");
  }
  if (sample.rows.size() > kMaxRowSampleRows) {
    return StatusError(StatusCode::kTooBigData,
                       "TLSTSMP9 row count exceeds limit");
  }
  const size_t mask_bytes = RowSampleMaskBytes(column_count);
  if (!UnusedHighBitsZero(sample.elided_col_mask, column_count)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TLSTSMP9 elided_col_mask out-of-range bits set");
  }
  const uint64_t all_cells =
      static_cast<uint64_t>(sample.rows.size()) * column_count;
  if (!UnusedHighBitsZero(sample.cell_trunc_mask, all_cells)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TLSTSMP9 cell_trunc_mask out-of-range bits set");
  }
  const size_t header_bytes = RowSampleChunkHeaderBytes(column_count);
  const bool sample_has_trunc = sample.HasAnyCellTruncated();

  std::vector<std::string> chunks;
  std::string cur_body;
  size_t cur_start_row = 0;
  uint32_t cur_rows = 0;
  bool cur_any_trunc = false;
  size_t total_bytes = 0;
  auto trunc_bytes_for = [&](uint32_t nrows, bool any_t) noexcept -> size_t {
    if (!any_t || nrows == 0) {
      return 0;
    }
    const uint64_t cells = static_cast<uint64_t>(nrows) * column_count;
    return static_cast<size_t>((cells + 7U) >> 3U);
  };
  auto flush_chunk = [&]() -> Status {
    if (cur_rows == 0) {
      return Status::kSuccess;
    }
    if (chunks.size() >= kMaxRowSampleChunks) {
      return StatusError(StatusCode::kTooBigData,
                         "TLSTSMP9 exceeds maximum chunk count");
    }
    const size_t rt_bytes = trunc_bytes_for(cur_rows, cur_any_trunc);
    const size_t chunk_size = header_bytes + rt_bytes + cur_body.size();
    if (chunk_size > kMaxRowSampleChunkBytes ||
        total_bytes > kMaxRowSampleTotalBytes - chunk_size) {
      return StatusError(StatusCode::kTooBigData,
                         "TLSTSMP9 exceeds maximum sample byte budget");
    }
    std::string chunk;
    chunk.reserve(chunk_size);
    Encoder enc(chunk);
    enc << kStatsSampleMagicV9 << uint8_t{0} << cur_rows
        << static_cast<slot_t>(mask_bytes);
    for (size_t i = 0; i < mask_bytes; ++i) {
      const uint8_t b = i < sample.elided_col_mask.size()
                            ? sample.elided_col_mask[i]
                            : uint8_t{0};
      enc << b;
    }
    enc << static_cast<uint32_t>(rt_bytes);
    RETURN_IF_FAIL(enc.GetStatus());
    if (rt_bytes > 0) {
      std::vector<uint8_t> ctrunc(rt_bytes, 0);
      for (uint32_t r = 0; r < cur_rows; ++r) {
        for (size_t c = 0; c < column_count; ++c) {
          if (sample.IsCellTruncated(cur_start_row + r, c, column_count)) {
            const uint64_t bit = (static_cast<uint64_t>(r) * column_count) + c;
            ctrunc[static_cast<size_t>(bit >> 3U)] |=
                static_cast<uint8_t>(1U << (bit & 7U));
          }
        }
      }
      chunk.append(reinterpret_cast<const char*>(ctrunc.data()), ctrunc.size());
    }
    chunk.append(cur_body);
    total_bytes += chunk.size();
    chunks.push_back(std::move(chunk));
    cur_body.clear();
    cur_start_row += cur_rows;
    cur_rows = 0;
    cur_any_trunc = false;
    return Status::kSuccess;
  };

  std::string row_buf;
  for (size_t r = 0; r < sample.rows.size(); ++r) {
    const Row& row = sample.rows[r];
    if (row.Count() != column_count) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TLSTSMP9 row width does not match column count");
    }
    bool row_has_trunc = false;
    row_buf.clear();
    Encoder enc(row_buf);
    for (size_t c = 0; c < column_count; ++c) {
      const bool ct =
          sample_has_trunc && sample.IsCellTruncated(r, c, column_count);
      if (sample.IsColumnElided(c) && (!row[c].IsNull() || ct)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "TLSTSMP9 elided column cell must be NULL with trunc bit 0");
      }
      row_has_trunc = row_has_trunc || ct;
      enc << row[c];
    }
    RETURN_IF_FAIL(enc.GetStatus());
    const size_t single_rt = trunc_bytes_for(1, row_has_trunc);
    if (header_bytes + single_rt + row_buf.size() > kMaxRowSampleChunkBytes) {
      return StatusError(StatusCode::kTooBigData,
                         "TLSTSMP9 single row exceeds chunk byte limit");
    }
    if (cur_rows > 0) {
      const size_t next_rt =
          trunc_bytes_for(cur_rows + 1, cur_any_trunc || row_has_trunc);
      if (header_bytes + next_rt + cur_body.size() + row_buf.size() >
          kMaxRowSampleChunkBytes) {
        RETURN_IF_FAIL(flush_chunk());
      }
    }
    cur_body.append(row_buf);
    cur_any_trunc = cur_any_trunc || row_has_trunc;
    ++cur_rows;
  }
  RETURN_IF_FAIL(flush_chunk());
  return chunks;
}

Status DecodeRowSampleChunkV9(std::string_view encoded,
                              std::span<const StatsColumnSpec> expected_cols,
                              RowSampleData* out) {
  const size_t column_count = expected_cols.size();
  if (out == nullptr || column_count == 0 ||
      column_count > kMaxStatisticsColumns || encoded.empty() ||
      encoded.size() > kMaxRowSampleChunkBytes) {
    return StatusError(StatusCode::kCorrupt,
                       "TLSTSMP9 invalid chunk size or schema");
  }
  try {
    detail::StringViewBuffer buffer(encoded);
    std::istream stream(&buffer);
    Decoder decoder(stream);
    uint64_t magic = 0;
    uint8_t chunk_flags = 0;
    uint32_t chunk_rows = 0;
    slot_t mask_bytes = 0;
    decoder >> magic >> chunk_flags >> chunk_rows >> mask_bytes;
    const size_t expected_mask_bytes = RowSampleMaskBytes(column_count);
    if (decoder.Failed() || magic != kStatsSampleMagicV9 || chunk_flags != 0 ||
        chunk_rows == 0 || chunk_rows > kMaxRowSampleRows ||
        out->rows.size() > kMaxRowSampleRows - chunk_rows ||
        mask_bytes != expected_mask_bytes) {
      return StatusError(StatusCode::kCorrupt, "TLSTSMP9 invalid header");
    }
    std::vector<uint8_t> mask(mask_bytes, 0);
    for (slot_t i = 0; i < mask_bytes; ++i) {
      decoder >> mask[i];
    }
    uint32_t row_trunc_bytes = 0;
    decoder >> row_trunc_bytes;
    if (decoder.Failed() || !UnusedHighBitsZero(mask, column_count)) {
      return StatusError(StatusCode::kCorrupt,
                         "TLSTSMP9 invalid elided_col_mask");
    }
    if (!out->rows.empty() &&
        !MasksEqualZeroPadded(out->elided_col_mask, mask)) {
      return StatusError(StatusCode::kCorrupt,
                         "TLSTSMP9 inconsistent elided_col_mask across chunks");
    }
    const uint64_t total_cells =
        static_cast<uint64_t>(chunk_rows) * column_count;
    const uint64_t expected_rt = (total_cells + 7U) >> 3U;
    if (row_trunc_bytes != 0 && row_trunc_bytes != expected_rt) {
      return StatusError(StatusCode::kCorrupt,
                         "TLSTSMP9 invalid row_trunc_bytes");
    }
    const size_t header_bytes = RowSampleChunkHeaderBytes(column_count);
    if (encoded.size() < header_bytes ||
        row_trunc_bytes > encoded.size() - header_bytes ||
        total_cells > encoded.size() - header_bytes - row_trunc_bytes) {
      return StatusError(StatusCode::kCorrupt,
                         "TLSTSMP9 truncated row payload");
    }
    std::vector<uint8_t> ctrunc;
    if (row_trunc_bytes > 0) {
      ctrunc.resize(row_trunc_bytes);
      stream.read(reinterpret_cast<char*>(ctrunc.data()),
                  static_cast<std::streamsize>(row_trunc_bytes));
      if (stream.gcount() != static_cast<std::streamsize>(row_trunc_bytes) ||
          stream.fail() || !UnusedHighBitsZero(ctrunc, total_cells)) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTSMP9 invalid cell_trunc_mask");
      }
    }
    std::vector<Row> decoded_rows;
    decoded_rows.reserve(chunk_rows);
    for (uint32_t r = 0; r < chunk_rows; ++r) {
      std::vector<Value> cells(column_count);
      for (size_t c = 0; c < column_count; ++c) {
        decoder >> cells[c];
        if (decoder.Failed()) {
          return StatusError(StatusCode::kCorrupt, "TLSTSMP9 truncated cell");
        }
        const bool elided = IsMaskBitSet(mask, c);
        const bool ct =
            !ctrunc.empty() &&
            IsMaskBitSet(ctrunc, (static_cast<uint64_t>(r) * column_count) + c);
        if (elided) {
          if (!cells[c].IsNull() || ct) {
            return StatusError(
                StatusCode::kCorrupt,
                "TLSTSMP9 elided cell must be NULL with trunc bit 0");
          }
        } else if (!cells[c].IsNull() &&
                   !IsValidStatsValueV9(cells[c], expected_cols[c],
                                        /*allow_nan=*/true)) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTSMP9 corrupt or mismatched cell value");
        }
      }
      decoded_rows.emplace_back(std::move(cells));
    }
    if (decoder.Failed() || !decoder.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLSTSMP9 truncated or trailing bytes");
    }
    const size_t base_row = out->rows.size();
    if (base_row == 0) {
      out->elided_col_mask = std::move(mask);
    }
    if (!ctrunc.empty()) {
      for (uint32_t r = 0; r < chunk_rows; ++r) {
        for (size_t c = 0; c < column_count; ++c) {
          if (IsMaskBitSet(ctrunc,
                           (static_cast<uint64_t>(r) * column_count) + c)) {
            out->MarkCellTruncated(base_row + r, c, column_count);
          }
        }
      }
    }
    out->rows.insert(out->rows.end(),
                     std::make_move_iterator(decoded_rows.begin()),
                     std::make_move_iterator(decoded_rows.end()));
    out->NormalizeMask();
    return Status::kSuccess;
  } catch (...) {
    return StatusFromCurrentException("DecodeRowSampleChunkV9 failed");
  }
}

StatusOr<std::string> EncodeExtendedStatV9(
    const ExtendedStatEntry& entry, std::span<const StatsColumnSpec> cols,
    uint64_t row_count, bool table_is_sampled) {
  const size_t table_cols = cols.size();
  const size_t k = entry.cols.size();
  const ExtendedStatKind kind = entry.Kind();
  if (table_cols > kMaxStatisticsColumns || entry.stat_name.size() > 256 ||
      k == 0 || k > kMaxMultiColStatsCols ||
      (kind == ExtendedStatKind::kMultiColStats && k < 2)) {
    return StatusError(StatusCode::kInvalidArgument, "TLSTEXT9 invalid header");
  }
  for (size_t i = 0; i < k; ++i) {
    if (entry.cols[i] >= table_cols ||
        (i > 0 && entry.cols[i] <= entry.cols[i - 1])) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TLSTEXT9 cols must be strictly increasing in-range");
    }
  }
  const auto valid_col_mask = static_cast<uint16_t>((uint32_t{1} << k) - 1U);
  uint8_t ext_flags = 0;
  if (entry.user_declared) ext_flags |= 0x01U;
  if (entry.is_sampled) ext_flags |= 0x02U;

  std::string out;
  Encoder enc(out);
  enc << kStatsExtMagicV9 << static_cast<uint8_t>(kind) << ext_flags
      << std::string_view(entry.stat_name) << static_cast<slot_t>(k);
  for (const uint16_t c : entry.cols) {
    enc << static_cast<slot_t>(c);
  }

  if (const auto* mc = std::get_if<MultiColStats>(&entry.payload)) {
    uint8_t km = 0;
    if (mc->has_ndv) km |= 0x01U;
    if (mc->has_mcv) km |= 0x02U;
    if (mc->has_deps) km |= 0x04U;
    if (km == 0 || (!mc->has_ndv && !mc->ndv_subsets.empty()) ||
        (!mc->has_mcv && !mc->mcv.empty()) ||
        (!mc->has_deps && !mc->deps.empty())) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TLSTEXT9 invalid MultiColStats kinds_mask");
    }
    enc << km;
    if (mc->has_ndv) {
      if (mc->ndv_subsets.empty() || mc->ndv_subsets.size() > 255) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTEXT9 invalid ndv subset_count");
      }
      enc << static_cast<slot_t>(mc->ndv_subsets.size());
      for (size_t i = 0; i < mc->ndv_subsets.size(); ++i) {
        const auto& s = mc->ndv_subsets[i];
        if ((s.col_mask & ~valid_col_mask) != 0 ||
            std::popcount(s.col_mask) < 2 ||
            (i > 0 && s.col_mask <= mc->ndv_subsets[i - 1].col_mask) ||
            s.ndv > row_count || s.all_nn_ndv > s.ndv) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TLSTEXT9 invalid ndv subset entry");
        }
        enc << static_cast<slot_t>(s.col_mask) << s.ndv << s.all_nn_ndv;
      }
    }
    if (mc->has_mcv) {
      if (mc->mcv.size() > kMaxMultiColMcvCount) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTEXT9 mcv_count exceeds limit");
      }
      const size_t mcv_start = out.size();
      enc << static_cast<slot_t>(mc->mcv.size());
      for (const auto& item : mc->mcv) {
        if (item.count == 0 || !std::isfinite(item.base_freq) ||
            item.base_freq < 0.0 || item.base_freq > 1.0 ||
            item.values.size() != k ||
            (item.trunc_col_mask & ~valid_col_mask) != 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TLSTEXT9 invalid multi-col MCV item");
        }
        const bool any_trunc = item.trunc_col_mask != 0;
        enc << item.count << item.base_freq
            << static_cast<uint8_t>(any_trunc ? 0x01U : 0x00U);
        for (size_t j = 0; j < k; ++j) {
          const Value& v = item.values[j];
          if (!v.IsNull() &&
              (!IsValidStatsValueV9(v, cols[entry.cols[j]],
                                    /*allow_nan=*/true) ||
               !ValueWithinCellCap(v, kMaxMultiColMcvCellBytes))) {
            return StatusError(StatusCode::kInvalidArgument,
                               "TLSTEXT9 invalid multi-col MCV cell");
          }
          enc << v;
        }
        if (any_trunc) {
          enc << static_cast<slot_t>(item.trunc_col_mask) << item.tuple_hash;
        }
      }
      RETURN_IF_FAIL(enc.GetStatus());
      if (out.size() - mcv_start > kMaxMultiColMcvBytes) {
        return StatusError(StatusCode::kTooBigData,
                           "TLSTEXT9 multi-col MCV exceeds 128 KiB");
      }
    }
    if (mc->has_deps) {
      if (mc->deps.size() > kMaxMultiColDepCount) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTEXT9 dep_count exceeds limit");
      }
      enc << static_cast<slot_t>(mc->deps.size());
      for (size_t i = 0; i < mc->deps.size(); ++i) {
        const auto& d = mc->deps[i];
        if (d.det_mask == 0 || (d.det_mask & ~valid_col_mask) != 0 ||
            d.dep_idx >= k || (d.det_mask & (uint32_t{1} << d.dep_idx)) != 0 ||
            !std::isfinite(d.degree) || d.degree < 0.0 || d.degree > 1.0 ||
            d.support_rows == 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TLSTEXT9 invalid multi-col dep entry");
        }
        for (size_t p = 0; p < i; ++p) {
          if (mc->deps[p].det_mask == d.det_mask &&
              mc->deps[p].dep_idx == d.dep_idx) {
            return StatusError(StatusCode::kInvalidArgument,
                               "TLSTEXT9 duplicate multi-col dep entry");
          }
        }
        enc << static_cast<slot_t>(d.det_mask) << d.dep_idx << d.degree
            << d.support_rows;
      }
    }
  } else if (const auto* cs2 =
                 std::get_if<Cs2CorrelatedSample>(&entry.payload)) {
    if (cs2->hash_algo != 1 || cs2->key_cols.empty() ||
        cs2->key_cols.size() > kMaxCs2KeyCols || cs2->proj_cols.empty() ||
        cs2->proj_cols.size() > kMaxCs2ProjCols ||
        cs2->rows.size() > kMaxRowSampleRows) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TLSTEXT9 invalid CS2 header");
    }
    for (size_t i = 0; i < cs2->key_cols.size(); ++i) {
      const uint16_t kc = cs2->key_cols[i];
      if (kc >= table_cols || !std::ranges::binary_search(entry.cols, kc) ||
          std::find(cs2->key_cols.begin(),
                    cs2->key_cols.begin() + static_cast<ptrdiff_t>(i),
                    kc) != cs2->key_cols.begin() + static_cast<ptrdiff_t>(i)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTEXT9 invalid CS2 key_cols");
      }
    }
    for (size_t i = 0; i < cs2->proj_cols.size(); ++i) {
      if (cs2->proj_cols[i] >= table_cols ||
          (i > 0 && cs2->proj_cols[i] <= cs2->proj_cols[i - 1])) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTEXT9 invalid CS2 proj_cols");
      }
    }
    const size_t pcount = cs2->proj_cols.size();
    const size_t elided_bytes = (pcount + 7U) >> 3U;
    const uint64_t total_cells =
        static_cast<uint64_t>(cs2->rows.size()) * pcount;
    const size_t ct_bytes = static_cast<size_t>((total_cells + 7U) >> 3U);
    const bool has_elided = !cs2->elided_proj_mask.empty();
    const bool has_ct = !cs2->cell_trunc_mask.empty();
    if ((has_elided && (cs2->elided_proj_mask.size() != elided_bytes ||
                        !UnusedHighBitsZero(cs2->elided_proj_mask, pcount))) ||
        (has_ct &&
         (cs2->rows.empty() || cs2->cell_trunc_mask.size() != ct_bytes ||
          !UnusedHighBitsZero(cs2->cell_trunc_mask, total_cells)))) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TLSTEXT9 invalid CS2 mask");
    }
    uint8_t cs2_flags = 0;
    if (has_elided) cs2_flags |= 0x01U;
    if (has_ct) cs2_flags |= 0x02U;
    enc << cs2->hash_seed << cs2->hash_algo << cs2_flags
        << static_cast<uint8_t>(cs2->key_cols.size());
    for (const uint16_t kc : cs2->key_cols) {
      enc << static_cast<slot_t>(kc);
    }
    enc << cs2->threshold_u64 << cs2->source_nn_rows
        << static_cast<slot_t>(pcount);
    for (const uint16_t pc : cs2->proj_cols) {
      enc << static_cast<slot_t>(pc);
    }
    enc << static_cast<uint32_t>(cs2->rows.size());
    RETURN_IF_FAIL(enc.GetStatus());
    if (has_elided) {
      out.append(reinterpret_cast<const char*>(cs2->elided_proj_mask.data()),
                 cs2->elided_proj_mask.size());
    }
    if (has_ct) {
      out.append(reinterpret_cast<const char*>(cs2->cell_trunc_mask.data()),
                 cs2->cell_trunc_mask.size());
    }
    for (size_t r = 0; r < cs2->rows.size(); ++r) {
      const Cs2SampleRow& row = cs2->rows[r];
      if (row.key_hash > cs2->threshold_u64 || row.weight == 0 ||
          row.values.size() != pcount) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTEXT9 invalid CS2 row");
      }
      enc << row.key_hash << row.weight;
      for (size_t j = 0; j < pcount; ++j) {
        const Value& v = row.values[j];
        const bool elided =
            has_elided && IsMaskBitSet(cs2->elided_proj_mask, j);
        const bool ct =
            has_ct && IsMaskBitSet(cs2->cell_trunc_mask,
                                   (static_cast<uint64_t>(r) * pcount) + j);
        if (elided) {
          if (!v.IsNull() || ct) {
            return StatusError(StatusCode::kInvalidArgument,
                               "TLSTEXT9 CS2 elided cell must be NULL");
          }
        } else if (!v.IsNull() &&
                   (!IsValidStatsValueV9(v, cols[cs2->proj_cols[j]],
                                         /*allow_nan=*/true) ||
                    !ValueWithinCellCap(v, kMaxCs2CellBytes))) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TLSTEXT9 invalid CS2 cell");
        }
        enc << v;
      }
    }
  } else if (const auto* lp = std::get_if<ConditionalLpNorms>(&entry.payload)) {
    const bool uncond = lp->cond_col == kUnconditionalLpCondCol;
    if ((uncond && (k < 2 || lp->buckets.size() != 1)) ||
        (!uncond && lp->cond_col >= table_cols) || lp->buckets.empty() ||
        lp->buckets.size() > kMaxConditionalLpBuckets) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TLSTEXT9 invalid ConditionalLpNorms header");
    }
    const bool any_sampled = entry.is_sampled || table_is_sampled;
    enc << static_cast<slot_t>(lp->cond_col)
        << static_cast<slot_t>(lp->buckets.size());
    for (const ConditionalLpBucket& b : lp->buckets) {
      if (b.cond_kind > 4 || (b.cond_kind == 4) != uncond ||
          (b.bucket_flags & ~uint8_t{0x0FU}) != 0 ||
          (b.cond_kind >= 2 && b.bucket_flags != 0) ||
          (b.cond_kind == 0 && (b.bucket_flags & 0x0AU) != 0) ||
          (b.exact_flags & ~uint8_t{0x03U}) != 0 ||
          ((b.exact_flags & 0x01U) != 0 && (b.exact_flags & 0x02U) == 0) ||
          (any_sampled && b.exact_flags != 0)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTEXT9 invalid ConditionalLpBucket flags");
      }
      if (!ValidateColumnNormsV9(0, b.l1, b.l2, b.l4, b.linf, 0.0,
                                 (b.exact_flags & 0x01U) != 0,
                                 (b.exact_flags & 0x02U) != 0)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTEXT9 invalid ConditionalLpBucket norms");
      }
      enc << b.cond_kind << b.bucket_flags << b.exact_flags;
      if (b.cond_kind == 0 || b.cond_kind == 1) {
        const StatsColumnSpec& cspec = cols[lp->cond_col];
        if (!IsValidStatsValueV9(b.val_lo, cspec, /*allow_nan=*/false)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "TLSTEXT9 invalid ConditionalLpBucket val_lo");
        }
        enc << b.val_lo;
        if (b.cond_kind == 1) {
          if (!IsValidStatsValueV9(b.val_hi, cspec, /*allow_nan=*/false) ||
              CompareUnderCollation(b.val_lo, b.val_hi,
                                    CollationOf(cspec.collation)) > 0) {
            return StatusError(StatusCode::kInvalidArgument,
                               "TLSTEXT9 invalid ConditionalLpBucket val_hi");
          }
          enc << b.val_hi;
        }
      }
      enc << b.l1 << b.l2 << b.l4 << b.linf;
    }
  } else if (const auto* es = std::get_if<ExpressionStats>(&entry.payload)) {
    if (es->items.empty() || es->items.size() > kMaxMultiColStatsCols) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TLSTEXT9 invalid ExpressionStats item count");
    }
    enc << static_cast<slot_t>(es->items.size());
    for (const ExpressionStatItem& item : es->items) {
      if (item.expr_sql.empty() ||
          item.expr_sql.size() > kMaxExpressionStatExprBytes ||
          item.canonical_key.empty() || item.canonical_key.size() > 4096) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TLSTEXT9 invalid ExpressionStatItem metadata");
      }
      ASSIGN_OR_RETURN(std::string, cs_blob, TryEncode(item.stats));
      if (cs_blob.empty() || cs_blob.size() > kMaxExtendedStatBytes) {
        return StatusError(StatusCode::kTooBigData,
                           "TLSTEXT9 ExpressionStatItem ColumnStats too large");
      }
      enc << std::string_view(item.expr_sql)
          << std::string_view(item.canonical_key);
      WriteBlob32(enc, cs_blob);
    }
  }
  RETURN_IF_FAIL(enc.GetStatus());
  if (out.size() > kMaxExtendedStatBytes) {
    return StatusError(StatusCode::kTooBigData,
                       "TLSTEXT9 encoded payload exceeds 256 KiB limit");
  }
  return out;
}

StatusOr<ExtendedStatEntry> DecodeExtendedStatV9(
    std::string_view encoded, std::span<const StatsColumnSpec> cols,
    uint64_t row_count, bool table_is_sampled) {
  const size_t table_cols = cols.size();
  if (encoded.empty() || encoded.size() > kMaxExtendedStatBytes ||
      table_cols > kMaxStatisticsColumns) {
    return StatusError(StatusCode::kCorrupt, "TLSTEXT9 invalid payload size");
  }
  try {
    detail::StringViewBuffer buffer(encoded);
    std::istream stream(&buffer);
    Decoder dec(stream);
    uint64_t magic = 0;
    uint8_t kind_u = 0, ext_flags = 0;
    ExtendedStatEntry entry;
    slot_t k = 0;
    dec >> magic >> kind_u >> ext_flags >> entry.stat_name >> k;
    if (dec.Failed() || magic != kStatsExtMagicV9 || kind_u < 1 || kind_u > 4 ||
        (ext_flags & ~uint8_t{0x03U}) != 0 || entry.stat_name.size() > 256 ||
        k == 0 || k > kMaxMultiColStatsCols || (kind_u == 1 && k < 2)) {
      return StatusError(StatusCode::kCorrupt, "TLSTEXT9 invalid header");
    }
    entry.user_declared = (ext_flags & 0x01U) != 0;
    entry.is_sampled = (ext_flags & 0x02U) != 0;
    entry.cols.reserve(k);
    for (slot_t i = 0; i < k; ++i) {
      slot_t c = 0;
      dec >> c;
      if (dec.Failed() || c >= table_cols ||
          (!entry.cols.empty() && c <= entry.cols.back())) {
        return StatusError(StatusCode::kCorrupt, "TLSTEXT9 invalid cols");
      }
      entry.cols.push_back(c);
    }
    const auto valid_col_mask = static_cast<uint16_t>((uint32_t{1} << k) - 1U);

    if (kind_u == 1) {
      uint8_t km = 0;
      dec >> km;
      if (dec.Failed() || km == 0 || (km & ~uint8_t{0x07U}) != 0) {
        return StatusError(StatusCode::kCorrupt, "TLSTEXT9 invalid kinds_mask");
      }
      MultiColStats mc;
      mc.has_ndv = (km & 0x01U) != 0;
      mc.has_mcv = (km & 0x02U) != 0;
      mc.has_deps = (km & 0x04U) != 0;
      if (mc.has_ndv) {
        slot_t scount = 0;
        dec >> scount;
        if (dec.Failed() || scount == 0 || scount > 255) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid ndv subset_count");
        }
        mc.ndv_subsets.reserve(scount);
        for (slot_t i = 0; i < scount; ++i) {
          slot_t cm = 0;
          MultiColNdvSubset s;
          dec >> cm >> s.ndv >> s.all_nn_ndv;
          s.col_mask = cm;
          if (dec.Failed() || (s.col_mask & ~valid_col_mask) != 0 ||
              std::popcount(s.col_mask) < 2 ||
              (!mc.ndv_subsets.empty() &&
               s.col_mask <= mc.ndv_subsets.back().col_mask) ||
              s.ndv > row_count || s.all_nn_ndv > s.ndv) {
            return StatusError(StatusCode::kCorrupt,
                               "TLSTEXT9 invalid ndv subset");
          }
          mc.ndv_subsets.push_back(s);
        }
      }
      if (mc.has_mcv) {
        const std::streamsize before = buffer.in_avail();
        slot_t mcount = 0;
        dec >> mcount;
        if (dec.Failed() || mcount > kMaxMultiColMcvCount) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid mcv_count");
        }
        mc.mcv.reserve(mcount);
        for (slot_t i = 0; i < mcount; ++i) {
          MultiColMcvItem item;
          uint8_t iflags = 0;
          dec >> item.count >> item.base_freq >> iflags;
          if (dec.Failed() || item.count == 0 ||
              !std::isfinite(item.base_freq) || item.base_freq < 0.0 ||
              item.base_freq > 1.0 || (iflags & ~uint8_t{0x01U}) != 0) {
            return StatusError(StatusCode::kCorrupt,
                               "TLSTEXT9 invalid MCV item header");
          }
          item.values.resize(k);
          for (slot_t j = 0; j < k; ++j) {
            dec >> item.values[j];
            if (dec.Failed() ||
                (!item.values[j].IsNull() &&
                 (!IsValidStatsValueV9(item.values[j], cols[entry.cols[j]],
                                       /*allow_nan=*/true) ||
                  !ValueWithinCellCap(item.values[j],
                                      kMaxMultiColMcvCellBytes)))) {
              return StatusError(StatusCode::kCorrupt,
                                 "TLSTEXT9 invalid MCV cell");
            }
          }
          if ((iflags & 0x01U) != 0) {
            slot_t tmask = 0;
            dec >> tmask >> item.tuple_hash;
            if (dec.Failed() || tmask == 0 || (tmask & ~valid_col_mask) != 0) {
              return StatusError(StatusCode::kCorrupt,
                                 "TLSTEXT9 invalid MCV trunc_col_mask");
            }
            item.trunc_col_mask = tmask;
          }
          mc.mcv.push_back(std::move(item));
        }
        const std::streamsize after = buffer.in_avail();
        if (before < after ||
            static_cast<size_t>(before - after) > kMaxMultiColMcvBytes) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 MCV section exceeds 128 KiB");
        }
      }
      if (mc.has_deps) {
        slot_t dcount = 0;
        dec >> dcount;
        if (dec.Failed() || dcount > kMaxMultiColDepCount) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid dep_count");
        }
        mc.deps.reserve(dcount);
        for (slot_t i = 0; i < dcount; ++i) {
          slot_t dm = 0;
          MultiColDep d;
          dec >> dm >> d.dep_idx >> d.degree >> d.support_rows;
          d.det_mask = dm;
          if (dec.Failed() || d.det_mask == 0 ||
              (d.det_mask & ~valid_col_mask) != 0 || d.dep_idx >= k ||
              (d.det_mask & (uint32_t{1} << d.dep_idx)) != 0 ||
              !std::isfinite(d.degree) || d.degree < 0.0 || d.degree > 1.0 ||
              d.support_rows == 0) {
            return StatusError(StatusCode::kCorrupt,
                               "TLSTEXT9 invalid dep entry");
          }
          for (const auto& prev : mc.deps) {
            if (prev.det_mask == d.det_mask && prev.dep_idx == d.dep_idx) {
              return StatusError(StatusCode::kCorrupt,
                                 "TLSTEXT9 duplicate dep entry");
            }
          }
          mc.deps.push_back(d);
        }
      }
      entry.payload = std::move(mc);
    } else if (kind_u == 2) {
      Cs2CorrelatedSample cs2;
      uint8_t cs2_flags = 0, kc_count = 0;
      dec >> cs2.hash_seed >> cs2.hash_algo >> cs2_flags >> kc_count;
      if (dec.Failed() || cs2.hash_algo != 1 ||
          (cs2_flags & ~uint8_t{0x03U}) != 0 || kc_count == 0 ||
          kc_count > kMaxCs2KeyCols) {
        return StatusError(StatusCode::kCorrupt, "TLSTEXT9 invalid CS2 header");
      }
      cs2.key_cols.reserve(kc_count);
      for (uint8_t i = 0; i < kc_count; ++i) {
        slot_t kc = 0;
        dec >> kc;
        if (dec.Failed() || kc >= table_cols ||
            !std::ranges::binary_search(entry.cols, kc) ||
            std::ranges::find(cs2.key_cols, kc) != cs2.key_cols.end()) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid CS2 key_cols");
        }
        cs2.key_cols.push_back(kc);
      }
      slot_t pcount = 0;
      dec >> cs2.threshold_u64 >> cs2.source_nn_rows >> pcount;
      if (dec.Failed() || pcount == 0 || pcount > kMaxCs2ProjCols) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTEXT9 invalid CS2 proj_col_count");
      }
      cs2.proj_cols.reserve(pcount);
      for (slot_t i = 0; i < pcount; ++i) {
        slot_t pc = 0;
        dec >> pc;
        if (dec.Failed() || pc >= table_cols ||
            (!cs2.proj_cols.empty() && pc <= cs2.proj_cols.back())) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid CS2 proj_cols");
        }
        cs2.proj_cols.push_back(pc);
      }
      uint32_t srows = 0;
      dec >> srows;
      const bool has_elided = (cs2_flags & 0x01U) != 0;
      const bool has_ct = (cs2_flags & 0x02U) != 0;
      if (dec.Failed() || srows > kMaxRowSampleRows || (has_ct && srows == 0)) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTEXT9 invalid CS2 sample_rows");
      }
      const size_t elided_bytes = has_elided ? ((pcount + 7U) >> 3U) : 0;
      const uint64_t total_cells = static_cast<uint64_t>(srows) * pcount;
      const size_t ct_bytes =
          has_ct ? static_cast<size_t>((total_cells + 7U) >> 3U) : 0;
      const uint64_t min_row_bytes =
          static_cast<uint64_t>(srows) * (sizeof(uint64_t) + sizeof(uint32_t)) +
          total_cells;
      const auto avail = static_cast<uint64_t>(
          std::max<std::streamsize>(0, buffer.in_avail()));
      if (elided_bytes + ct_bytes + min_row_bytes > avail) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTEXT9 truncated CS2 payload");
      }
      if (has_elided) {
        cs2.elided_proj_mask.resize(elided_bytes);
        stream.read(reinterpret_cast<char*>(cs2.elided_proj_mask.data()),
                    static_cast<std::streamsize>(elided_bytes));
        if (stream.fail() ||
            !UnusedHighBitsZero(cs2.elided_proj_mask, pcount)) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid CS2 elided_proj_mask");
        }
      }
      if (has_ct) {
        cs2.cell_trunc_mask.resize(ct_bytes);
        stream.read(reinterpret_cast<char*>(cs2.cell_trunc_mask.data()),
                    static_cast<std::streamsize>(ct_bytes));
        if (stream.fail() ||
            !UnusedHighBitsZero(cs2.cell_trunc_mask, total_cells)) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid CS2 cell_trunc_mask");
        }
      }
      cs2.rows.reserve(srows);
      for (uint32_t r = 0; r < srows; ++r) {
        Cs2SampleRow row;
        dec >> row.key_hash >> row.weight;
        if (dec.Failed() || row.key_hash > cs2.threshold_u64 ||
            row.weight == 0) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid CS2 row header");
        }
        row.values.resize(pcount);
        for (slot_t j = 0; j < pcount; ++j) {
          dec >> row.values[j];
          if (dec.Failed()) {
            return StatusError(StatusCode::kCorrupt,
                               "TLSTEXT9 truncated CS2 cell");
          }
          const bool elided =
              has_elided && IsMaskBitSet(cs2.elided_proj_mask, j);
          const bool ct =
              has_ct && IsMaskBitSet(cs2.cell_trunc_mask,
                                     (static_cast<uint64_t>(r) * pcount) + j);
          if (elided) {
            if (!row.values[j].IsNull() || ct) {
              return StatusError(StatusCode::kCorrupt,
                                 "TLSTEXT9 CS2 elided cell must be NULL");
            }
          } else if (!row.values[j].IsNull() &&
                     (!IsValidStatsValueV9(row.values[j],
                                           cols[cs2.proj_cols[j]],
                                           /*allow_nan=*/true) ||
                      !ValueWithinCellCap(row.values[j], kMaxCs2CellBytes))) {
            return StatusError(StatusCode::kCorrupt,
                               "TLSTEXT9 invalid CS2 cell");
          }
        }
        cs2.rows.push_back(std::move(row));
      }
      entry.payload = std::move(cs2);
    } else if (kind_u == 3) {
      ConditionalLpNorms lp;
      slot_t cond_col = 0, bcount = 0;
      dec >> cond_col >> bcount;
      const bool uncond = cond_col == kUnconditionalLpCondCol;
      if (dec.Failed() || (uncond && (k < 2 || bcount != 1)) ||
          (!uncond && cond_col >= table_cols) || bcount == 0 ||
          bcount > kMaxConditionalLpBuckets) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTEXT9 invalid ConditionalLpNorms header");
      }
      lp.cond_col = cond_col;
      lp.buckets.reserve(bcount);
      const bool any_sampled = entry.is_sampled || table_is_sampled;
      for (slot_t i = 0; i < bcount; ++i) {
        ConditionalLpBucket b;
        dec >> b.cond_kind >> b.bucket_flags >> b.exact_flags;
        if (dec.Failed() || b.cond_kind > 4 || (b.cond_kind == 4) != uncond ||
            (b.bucket_flags & ~uint8_t{0x0FU}) != 0 ||
            (b.cond_kind >= 2 && b.bucket_flags != 0) ||
            (b.cond_kind == 0 && (b.bucket_flags & 0x0AU) != 0) ||
            (b.exact_flags & ~uint8_t{0x03U}) != 0 ||
            ((b.exact_flags & 0x01U) != 0 && (b.exact_flags & 0x02U) == 0) ||
            (any_sampled && b.exact_flags != 0)) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid ConditionalLpBucket flags");
        }
        if (b.cond_kind == 0 || b.cond_kind == 1) {
          const StatsColumnSpec& cspec = cols[cond_col];
          dec >> b.val_lo;
          if (dec.Failed() ||
              !IsValidStatsValueV9(b.val_lo, cspec, /*allow_nan=*/false)) {
            return StatusError(StatusCode::kCorrupt,
                               "TLSTEXT9 invalid ConditionalLpBucket val_lo");
          }
          if (b.cond_kind == 1) {
            dec >> b.val_hi;
            if (dec.Failed() ||
                !IsValidStatsValueV9(b.val_hi, cspec, /*allow_nan=*/false) ||
                CompareUnderCollation(b.val_lo, b.val_hi,
                                      CollationOf(cspec.collation)) > 0) {
              return StatusError(StatusCode::kCorrupt,
                                 "TLSTEXT9 invalid ConditionalLpBucket val_hi");
            }
          }
        }
        dec >> b.l1 >> b.l2 >> b.l4 >> b.linf;
        if (dec.Failed() ||
            !ValidateColumnNormsV9(0, b.l1, b.l2, b.l4, b.linf, 0.0,
                                   (b.exact_flags & 0x01U) != 0,
                                   (b.exact_flags & 0x02U) != 0)) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid ConditionalLpBucket norms");
        }
        lp.buckets.push_back(std::move(b));
      }
      entry.payload = std::move(lp);
    } else if (kind_u == 4) {
      slot_t icount = 0;
      dec >> icount;
      if (dec.Failed() || icount == 0 || icount > kMaxMultiColStatsCols) {
        return StatusError(StatusCode::kCorrupt,
                           "TLSTEXT9 invalid ExpressionStats item count");
      }
      ExpressionStats es;
      es.items.reserve(icount);
      for (slot_t i = 0; i < icount; ++i) {
        ExpressionStatItem item;
        std::string cs_blob;
        dec >> item.expr_sql >> item.canonical_key;
        if (dec.Failed() || item.expr_sql.empty() ||
            item.expr_sql.size() > kMaxExpressionStatExprBytes ||
            item.canonical_key.empty() || item.canonical_key.size() > 4096 ||
            !ReadBlob32(dec, kMaxExtendedStatBytes, &cs_blob)) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 invalid ExpressionStatItem");
        }
        auto cs_or = Decode<ColumnStats>(cs_blob);
        if (!cs_or.HasValue()) {
          return StatusError(StatusCode::kCorrupt,
                             "TLSTEXT9 corrupt ExpressionStatItem ColumnStats");
        }
        item.stats = cs_or.MoveValue();
        es.items.push_back(std::move(item));
      }
      entry.payload = std::move(es);
    }

    if (dec.Failed() || !dec.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLSTEXT9 truncated or trailing bytes");
    }
    return entry;
  } catch (...) {
    return StatusFromCurrentException("DecodeExtendedStatV9 failed");
  }
}

std::ostream& operator<<(std::ostream& out, const ColumnStats& stats) {
  out << "Type: " << ValueTypeToString(stats.type_)
      << (stats.Unmeasured() ? " UNMEASURED" : "")
      << " NonNull: " << stats.non_null_count_ << " Null: " << stats.null_count_
      << " Distinct: " << stats.distinct_count_
      << " Correlation: " << stats.correlation_
      << " Clustering: " << stats.ClusteringStrength() << " Histogram: [";
  const auto& hist = stats.Histogram();
  for (size_t i = 0; i < hist.size(); ++i) {
    if (i > 0) {
      out << ", ";
    }
    const HistogramBucket& b = hist[i];
    out << b.lower << ".." << b.upper << ":" << b.count << "/" << b.distinct;
  }
  out << "]";
  auto render = [&out](std::string_view label,
                       const std::vector<ValueFrequency>& values) {
    if (values.empty()) {
      return;
    }
    out << " " << label << ": [";
    for (size_t i = 0; i < values.size(); ++i) {
      if (i > 0) {
        out << ", ";
      }
      out << values[i].value << ":" << values[i].count;
    }
    out << "]";
  };
  render("Lowest", stats.LowestValues());
  render("Highest", stats.HighestValues());
  render("MostCommon", stats.MostCommonValues());
  return out;
}

std::ostream& operator<<(std::ostream& out, const TableStatistics& stats) {
  out << "Rows: " << stats.row_count_ << "\n";
  for (size_t i = 0; i < stats.stats_->size(); ++i) {
    out << "col" << i << ": " << (*stats.stats_)[i] << "\n";
  }
  return out;
}

struct StreamingStatsCollector::Impl {
  explicit Impl(const Schema& sc) : schema(sc) {
    const size_t cc = schema.ColumnCount();
    types.reserve(cc);
    collations.reserve(cc);
    is_vector_col.assign(cc, false);
    std::vector<bool> schema_unique_col(cc, false);
    collectors.reserve(cc);
    size_t int64_cols = 0;
    size_t lp_cols = 0;
    for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
      const tinylamb::Column& col = schema.GetColumn(i);
      types.push_back(col.Type());
      collations.push_back(col.GetCollation());
      const Constraint::ConstraintType ct = col.GetConstraint().ctype;
      if (ct == Constraint::kPrimaryKey || ct == Constraint::kUnique) {
        schema_unique_col[i] = true;
      }
      if (col.IsVector()) {
        has_vector_columns = true;
        is_vector_col[i] = true;
      } else {
        if (col.Type() == ValueType::kInt64) {
          ++int64_cols;
        }
        if (IsLpSketchType(col.Type())) {
          ++lp_cols;
        }
      }
      collectors.emplace_back(col.Type(), 0, col.GetCollation(), col.IsVector(),
                              kStatSampleSize, /*allow_sketch=*/true,
                              col.IsUnsigned(), col.IsBool());
    }
    row_sample_cap =
        cc == 0 ? 0
                : std::min(kDefaultRowSampleRows,
                           std::max<size_t>(
                               1, (size_t{4} << 20) /
                                      std::max<size_t>(1, cc * sizeof(Value))));
    if (!has_vector_columns && cc > 0) {
      const size_t avail =
          AvailableStatsMemoryBytes(ResolveStatsGrant(nullptr));
      const size_t per_col =
          SatAddSize(sizeof(ColumnCollector),
                     SatAddSize(SatMulSize(kStatSampleSize, sizeof(SampleItem)),
                                HllSketch::kNumRegisters));
      size_t base_peak = SatAddSize(
          SatMulSize(cc, per_col),
          SatAddSize(SatMulSize(int64_cols, kMaxSublimeSketchBytes),
                     SatAddSize(SatMulSize(lp_cols,
                                           LpNormSketch::EstimatedBytesForWidth(
                                               kDefaultLpCmWidth)),
                                kMaxRowSampleTotalBytes)));
      const size_t extra_budget =
          avail > base_peak ? (avail - base_peak) / 2 : 0;
      auto_ext = BuildAutoExtendedSpecs(
          schema, /*target=*/nullptr, is_vector_col, schema_unique_col,
          /*known_cols=*/nullptr, kDefaultLpCmWidth, extra_budget,
          /*requested_workers=*/1);
      cond_lp.reserve(auto_ext.cond_lp.size());
      for (const CondLpSpec& cs : auto_ext.cond_lp) {
        cond_lp.emplace_back(kCondLpSketchWidth, cs.key_unique_no_double,
                             /*fixed_splits=*/std::span<const Value>{},
                             /*enable_adaptive_range=*/
                             IsRangeCondLpType(cs.cond_type),
                             CondLpRangeThreshold(cs.cond_type));
      }
      cs2.resize(auto_ext.cs2.size());
      has_auto_ext = !auto_ext.cond_lp.empty() || !auto_ext.cs2.empty();
      if (has_auto_ext) {
        ext_needed_col.assign(cc, 0);
        for (const Cs2Spec& sp : auto_ext.cs2) {
          for (const uint16_t pc : sp.proj_cols) {
            if (pc < cc && ext_needed_col[pc] < 1) {
              ext_needed_col[pc] = 1;
            }
          }
          for (const uint16_t kc : sp.key_cols) {
            if (kc < cc) {
              ext_needed_col[kc] = 2;
            }
          }
        }
        for (const CondLpSpec& sp : auto_ext.cond_lp) {
          if (sp.key_col < cc) {
            ext_needed_col[sp.key_col] = 2;
          }
          if (sp.cond_col < cc) {
            ext_needed_col[sp.cond_col] = 2;
          }
        }
        pending_ext_cells.resize(cc);
      }
    }
  }
  void CheckBudget(bool force = false) {
    if (!budget_exceeded.load(std::memory_order_relaxed) &&
        (force || row_count == 1 || (row_count & 255U) == 0)) {
      const size_t rss_hard = ProcessMemoryBudget::Global().RssHardLimit();
      if (rss_hard > 0 &&
          ProcessMemoryBudget::Global().TotalUsed() >= rss_hard) {
        budget_exceeded.store(true, std::memory_order_relaxed);
        pending_sample_active = false;
        pending_ext_active = false;
        return;
      }
      size_t needed = sizeof(*this) + row_sample_mem_bytes +
                      (row_sample.capacity() * sizeof(SampledRow)) +
                      pending_sample_trunc.capacity();
      for (const ColumnCollector& c : collectors) {
        needed = SatAddSize(needed, c.EstimatedMemoryBytes());
      }
      for (const CondLpCollector& cl : cond_lp) {
        needed = SatAddSize(needed, cl.MemoryBytes());
      }
      for (const Cs2Collector& cc : cs2) {
        needed = SatAddSize(needed, cc.MemoryBytes());
      }
      if (!mem.SyncTo(needed, /*allow_reclaim=*/false)) {
        budget_exceeded.store(true, std::memory_order_relaxed);
        pending_sample_active = false;
        pending_ext_active = false;
      }
    }
  }
  void FlushPendingExt() {
    if (!pending_ext_active) {
      return;
    }
    pending_ext_active = false;
    if (budget_exceeded.load(std::memory_order_relaxed) || !has_auto_ext) {
      return;
    }
    for (size_t ci = 0; ci < auto_ext.cond_lp.size(); ++ci) {
      const CondLpSpec& cs = auto_ext.cond_lp[ci];
      const Value& kv = pending_ext_cells[cs.key_col];
      if (kv.IsNull()) {
        continue;
      }
      const uint64_t kh = cs.key_unique_no_double
                              ? 0ULL
                              : StatsHashValueV9(kv, cs.key_coll, kMcvHashSeed);
      cond_lp[ci].Add(pending_ext_cells[cs.cond_col], cs.cond_coll,
                      cs.cond_is_unsigned, kh);
    }
    for (size_t ci = 0; ci < auto_ext.cs2.size(); ++ci) {
      cs2[ci].AddRowFn(
          [&](size_t col) -> const Value& { return pending_ext_cells[col]; },
          auto_ext.cs2[ci], pending_ext_trunc);
    }
  }
  void StoreSampleRow(size_t slot, SampledRow compacted) {
    const size_t new_b = EstimateSampleRowMemoryBytes(compacted);
    if (slot == row_sample.size()) {
      row_sample_mem_bytes += new_b;
      row_sample.push_back(std::move(compacted));
    } else if (slot < row_sample.size()) {
      const size_t old_b = EstimateSampleRowMemoryBytes(row_sample[slot]);
      row_sample_mem_bytes =
          (row_sample_mem_bytes >= old_b ? row_sample_mem_bytes - old_b : 0) +
          new_b;
      row_sample[slot] = std::move(compacted);
    }
  }
  Schema schema;
  std::vector<ValueType> types;
  std::vector<uint8_t> collations;
  std::vector<bool> is_vector_col;
  std::vector<ColumnCollector> collectors;
  AutoExtendedSpecs auto_ext;
  std::vector<CondLpCollector> cond_lp;
  std::vector<Cs2Collector> cs2;
  std::vector<uint8_t> ext_needed_col;
  std::vector<Value> pending_ext_cells;
  std::vector<uint8_t> pending_ext_trunc;
  std::vector<SampledRow> row_sample;
  std::vector<Value> pending_sample_cells;
  std::vector<uint8_t> pending_sample_trunc;
  size_t row_sample_cap{0};
  size_t row_sample_mem_bytes{0};
  size_t pending_sample_slot{0};
  uint64_t row_sample_seen{0};
  std::mt19937_64 row_rng{kStatsRngSeed ^ 0x517CC1B727220A95ULL};
  ReservoirSkipState row_skip;
  StatsMemoryTracker mem{ResolveStatsGrant(nullptr)};
  uint64_t row_count{0};
  bool pending_sample_active{false};
  bool pending_ext_active{false};
  bool has_auto_ext{false};
  bool has_vector_columns{false};
  std::atomic<bool> budget_exceeded{false};
};

StreamingStatsCollector::StreamingStatsCollector(const Schema& schema)
    : impl_(std::make_unique<Impl>(schema)) {}
StreamingStatsCollector::~StreamingStatsCollector() = default;
StreamingStatsCollector::StreamingStatsCollector(
    StreamingStatsCollector&&) noexcept = default;
StreamingStatsCollector& StreamingStatsCollector::operator=(
    StreamingStatsCollector&&) noexcept = default;

void StreamingStatsCollector::AddRow(const Row& row) {
  if (!impl_) {
    return;
  }
  impl_->FlushPendingExt();
  impl_->pending_sample_active = false;
  ++impl_->row_count;
  impl_->CheckBudget();
  if (impl_->budget_exceeded.load(std::memory_order_relaxed)) {
    return;
  }
  const size_t n = std::min(row.Count(), impl_->collectors.size());
  for (size_t i = 0; i < n; ++i) {
    impl_->collectors[i].Add(row[i]);
  }
  if (impl_->has_auto_ext && row.Count() == impl_->collectors.size()) {
    for (size_t ci = 0; ci < impl_->auto_ext.cond_lp.size(); ++ci) {
      const CondLpSpec& cs = impl_->auto_ext.cond_lp[ci];
      const Value& kv = row[cs.key_col];
      if (kv.IsNull()) {
        continue;
      }
      const uint64_t kh = cs.key_unique_no_double
                              ? 0ULL
                              : StatsHashValueV9(kv, cs.key_coll, kMcvHashSeed);
      impl_->cond_lp[ci].Add(row[cs.cond_col], cs.cond_coll,
                             cs.cond_is_unsigned, kh);
    }
    for (size_t ci = 0; ci < impl_->auto_ext.cs2.size(); ++ci) {
      impl_->cs2[ci].AddRow(row, impl_->auto_ext.cs2[ci]);
    }
  }
  if (impl_->row_sample_cap > 0 && row.Count() == impl_->collectors.size()) {
    ++impl_->row_sample_seen;
    if (impl_->row_sample.size() < impl_->row_sample_cap) {
      SampledRow compacted = CompactRowForSample(row, impl_->is_vector_col);
      compacted.phys_ord = impl_->row_count;
      impl_->StoreSampleRow(impl_->row_sample.size(), std::move(compacted));
    } else {
      const size_t slot = impl_->row_skip.TryPick(
          impl_->row_sample_seen, impl_->row_sample_cap, impl_->row_rng);
      if (slot < impl_->row_sample_cap) {
        SampledRow compacted = CompactRowForSample(row, impl_->is_vector_col);
        compacted.phys_ord = impl_->row_count;
        impl_->StoreSampleRow(slot, std::move(compacted));
      }
    }
  }
}

void StreamingStatsCollector::BeginRow() {
  if (!impl_) {
    return;
  }
  impl_->FlushPendingExt();
  impl_->pending_sample_active = false;
  ++impl_->row_count;
  impl_->CheckBudget();
  if (impl_->budget_exceeded.load(std::memory_order_relaxed)) {
    return;
  }
  if (impl_->has_auto_ext) {
    impl_->pending_ext_active = true;
    for (size_t c = 0; c < impl_->ext_needed_col.size(); ++c) {
      if (impl_->ext_needed_col[c] != 0) {
        impl_->pending_ext_cells[c].SetNull();
      }
    }
    impl_->pending_ext_trunc.clear();
  }
  if (impl_->row_sample_cap == 0) {
    return;
  }
  // Decide reservoir acceptance upfront so non-sampled rows pay zero row-copy
  // overhead during column-at-a-time TLCS ingestion.
  ++impl_->row_sample_seen;
  size_t slot = impl_->row_sample_cap;
  if (impl_->row_sample.size() < impl_->row_sample_cap) {
    slot = impl_->row_sample.size();
  } else {
    slot = impl_->row_skip.TryPick(impl_->row_sample_seen,
                                   impl_->row_sample_cap, impl_->row_rng);
  }
  if (slot < impl_->row_sample_cap) {
    impl_->pending_sample_active = true;
    impl_->pending_sample_slot = slot;
    impl_->pending_sample_cells.assign(impl_->collectors.size(), Value{});
    impl_->pending_sample_trunc.clear();
  }
}

void StreamingStatsCollector::EndRow() {
  if (!impl_) {
    return;
  }
  impl_->FlushPendingExt();
  if (!impl_->pending_sample_active) {
    return;
  }
  impl_->pending_sample_active = false;
  if (impl_->budget_exceeded.load(std::memory_order_relaxed)) {
    return;
  }
  impl_->StoreSampleRow(
      impl_->pending_sample_slot,
      SampledRow{.row = Row(std::move(impl_->pending_sample_cells)),
                 .trunc_mask = std::move(impl_->pending_sample_trunc),
                 .phys_ord = impl_->row_count});
  impl_->pending_sample_cells.clear();
  impl_->pending_sample_trunc.clear();
}

void StreamingStatsCollector::AddNull(slot_t col) {
  if (impl_ && !impl_->budget_exceeded.load(std::memory_order_relaxed) &&
      col < impl_->collectors.size()) {
    impl_->collectors[col].AddNull();
  }
}

void StreamingStatsCollector::AddInt(slot_t col, int64_t val,
                                     bool is_unsigned) {
  if (!impl_ || impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      col >= impl_->collectors.size()) {
    return;
  }
  Value v(val);
  v.type = impl_->types[col];
  if (is_unsigned && v.type == ValueType::kInt64) {
    v.SetUnsigned();
  }
  if (impl_->pending_sample_active) {
    impl_->pending_sample_cells[col] = v;
  }
  if (impl_->pending_ext_active && impl_->ext_needed_col[col] != 0) {
    impl_->pending_ext_cells[col] = v;
  }
  impl_->collectors[col].Add(v);
}

void StreamingStatsCollector::AddDouble(slot_t col, double val) {
  if (impl_ && !impl_->budget_exceeded.load(std::memory_order_relaxed) &&
      col < impl_->collectors.size()) {
    const Value v(val);
    if (impl_->pending_sample_active) {
      impl_->pending_sample_cells[col] = v;
    }
    if (impl_->pending_ext_active && impl_->ext_needed_col[col] != 0) {
      impl_->pending_ext_cells[col] = v;
    }
    impl_->collectors[col].Add(v);
  }
}

void StreamingStatsCollector::AddTimestamp(slot_t col, TimestampValue val) {
  if (!impl_ || impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      col >= impl_->collectors.size()) {
    return;
  }
  val.reserved = 0;
  if (!val.IsValid()) {
    return;
  }
  const Value v = impl_->types[col] == ValueType::kDatetime
                      ? Value::Datetime(val)
                      : Value::Timestamp(val);
  if (impl_->pending_sample_active) {
    impl_->pending_sample_cells[col] = v;
  }
  if (impl_->pending_ext_active && impl_->ext_needed_col[col] != 0) {
    impl_->pending_ext_cells[col] = v;
  }
  impl_->collectors[col].Add(v);
}

void StreamingStatsCollector::AddNumeric(slot_t col, const Numeric128& val) {
  if (!impl_ || impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      col >= impl_->collectors.size() ||
      impl_->types[col] != ValueType::kNumeric) {
    return;
  }
  const Value v = Value::Numeric(val);
  if (impl_->pending_sample_active) {
    impl_->pending_sample_cells[col] = v;
  }
  if (impl_->pending_ext_active && impl_->ext_needed_col[col] != 0) {
    impl_->pending_ext_cells[col] = v;
  }
  impl_->collectors[col].Add(v);
}

void StreamingStatsCollector::AddVarChar(slot_t col, std::string_view val,
                                         bool is_json) {
  if (!impl_ || impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      col >= impl_->collectors.size()) {
    return;
  }
  auto make_cell = [&]() -> Value {
    const bool is_bytes = impl_->types[col] == ValueType::kBytes;
    Value cell =
        is_bytes ? Value::Bytes(std::string(val)) : Value(std::string(val));
    if (!is_bytes && is_json) {
      cell.SetJson();
    } else if (!is_bytes && impl_->collations[col] != 0) {
      cell.SetCollation(impl_->collations[col]);
    }
    return cell;
  };
  if (impl_->pending_sample_active) {
    if (impl_->is_vector_col[col] || val.size() > kMaxRowSampleCellBytes) {
      if (!impl_->is_vector_col[col]) {
        MarkMaskBit(&impl_->pending_sample_trunc, col);
      }
      impl_->pending_sample_cells[col].SetNull();
    } else {
      impl_->pending_sample_cells[col] = make_cell();
    }
  }
  if (impl_->pending_ext_active && impl_->ext_needed_col[col] != 0) {
    if (impl_->ext_needed_col[col] == 1 && val.size() > kMaxCs2CellBytes) {
      MarkMaskBit(&impl_->pending_ext_trunc, col);
      impl_->pending_ext_cells[col].SetNull();
    } else if (impl_->pending_sample_active &&
               !impl_->pending_sample_cells[col].IsNull()) {
      impl_->pending_ext_cells[col] = impl_->pending_sample_cells[col];
    } else {
      impl_->pending_ext_cells[col] = make_cell();
    }
  }
  impl_->collectors[col].AddVarChar(val, is_json);
}

void StreamingStatsCollector::AddIntBlock(slot_t col,
                                          std::span<const int64_t> vals,
                                          const uint8_t* nulls,
                                          bool is_unsigned) {
  if (!impl_ || impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      col >= impl_->collectors.size() || vals.empty()) {
    return;
  }
  impl_->collectors[col].AddIntBlock(vals, nulls, is_unsigned);
}

void StreamingStatsCollector::AddDoubleBlock(slot_t col,
                                             std::span<const double> vals,
                                             const uint8_t* nulls) {
  if (!impl_ || impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      col >= impl_->collectors.size() || vals.empty()) {
    return;
  }
  impl_->collectors[col].AddDoubleBlock(vals, nulls);
}

void StreamingStatsCollector::AddVarCharBlock(slot_t col, const char* bytes,
                                              std::span<const uint32_t> ends,
                                              const uint8_t* nulls,
                                              bool is_json) {
  if (!impl_ || impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      col >= impl_->collectors.size() || ends.empty()) {
    return;
  }
  impl_->collectors[col].AddVarCharBlock(bytes, ends, nulls, is_json);
}

void StreamingStatsCollector::AdvanceRowSample(size_t rows,
                                               std::vector<SamplePick>* picks) {
  if (!impl_ || rows == 0) {
    return;
  }
  const uint64_t base_row = impl_->row_count;
  impl_->row_count += rows;
  if (impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      impl_->row_sample_cap == 0) {
    return;
  }
  const size_t cap = impl_->row_sample_cap;
  constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
  const uint64_t start_seen = impl_->row_sample_seen;
  const uint64_t max_add = kMaxU64 - start_seen;
  const uint64_t end_seen =
      rows > max_add ? kMaxU64 : start_seen + static_cast<uint64_t>(rows);
  uint64_t seen = start_seen;
  size_t filled = impl_->row_sample.size();
  size_t offset = 0;
  while (offset < rows && filled < cap) {
    ++seen;
    if (picks != nullptr) {
      picks->push_back(SamplePick{
          .row_offset = offset,
          .slot = filled,
          .phys_ord = base_row + offset + 1ULL,
      });
    }
    ++filled;
    ++offset;
  }
  if (offset < rows) {
    if (impl_->row_skip.next_pick == 0) {
      impl_->row_skip.ArmNext(seen, cap, impl_->row_rng);
    }
    while (impl_->row_skip.next_pick <= end_seen &&
           impl_->row_skip.next_pick < kMaxU64) {
      const uint64_t pick_seen = impl_->row_skip.next_pick;
      const auto slot = static_cast<size_t>(
          platform::UniformInt<uint64_t>(impl_->row_rng, 0, cap - 1U));
      const auto rel = static_cast<size_t>(pick_seen - start_seen - 1ULL);
      if (picks != nullptr) {
        picks->push_back(SamplePick{
            .row_offset = rel,
            .slot = slot,
            .phys_ord = base_row + rel + 1ULL,
        });
      }
      if (pick_seen < std::numeric_limits<uint64_t>::max()) {
        impl_->row_skip.ArmNext(pick_seen, cap, impl_->row_rng);
      } else {
        break;
      }
    }
  }
  impl_->row_sample_seen = end_seen;
}

void StreamingStatsCollector::StoreRowSample(size_t slot, uint64_t phys_ord,
                                             Row row) {
  if (!impl_ || impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      row.Count() != impl_->collectors.size() ||
      slot >= impl_->row_sample_cap) {
    return;
  }
  SampledRow compacted = CompactRowForSample(row, impl_->is_vector_col);
  compacted.phys_ord = phys_ord;
  impl_->StoreSampleRow(slot, std::move(compacted));
}

bool StreamingStatsCollector::HasAutoExtendedStats() const noexcept {
  return impl_ ? impl_->has_auto_ext : false;
}

void StreamingStatsCollector::AddAutoExtendedRow(const Row& row) {
  if (!impl_ || !impl_->has_auto_ext ||
      impl_->budget_exceeded.load(std::memory_order_relaxed) ||
      row.Count() != impl_->collectors.size()) {
    return;
  }
  for (size_t ci = 0; ci < impl_->auto_ext.cond_lp.size(); ++ci) {
    const CondLpSpec& cs = impl_->auto_ext.cond_lp[ci];
    const Value& kv = row[cs.key_col];
    if (kv.IsNull()) {
      continue;
    }
    const uint64_t kh = cs.key_unique_no_double
                            ? 0ULL
                            : StatsHashValueV9(kv, cs.key_coll, kMcvHashSeed);
    impl_->cond_lp[ci].Add(row[cs.cond_col], cs.cond_coll, cs.cond_is_unsigned,
                           kh);
  }
  for (size_t ci = 0; ci < impl_->auto_ext.cs2.size(); ++ci) {
    impl_->cs2[ci].AddRow(row, impl_->auto_ext.cs2[ci]);
  }
}

void StreamingStatsCollector::RefreshBudget() {
  if (!impl_) {
    return;
  }
  impl_->FlushPendingExt();
  impl_->pending_sample_active = false;
  impl_->CheckBudget(/*force=*/true);
}

size_t EstimateBlockSampledGeeNdv(size_t scanned_non_null,
                                  size_t population_non_null, double pop_scale,
                                  size_t hll_estimate, size_t reservoir_rows,
                                  size_t reservoir_distinct,
                                  size_t reservoir_singletons,
                                  size_t reservoir_exact_repeats) noexcept {
  if (population_non_null == 0 || scanned_non_null == 0) {
    return 0;
  }
  const size_t observed =
      std::min(std::max(reservoir_distinct, hll_estimate), scanned_non_null);
  const size_t clamped_obs = std::min(observed, population_non_null);
  if (!(pop_scale > 1.0) || observed == 0) {
    return clamped_obs;
  }
  const size_t exact_repeats = std::min(observed, reservoir_exact_repeats);
  const double max_singletons = Dbl(observed - exact_repeats);
  const size_t non_distinct = scanned_non_null - observed;
  const double pigeonhole_min =
      observed > non_distinct
          ? std::min(max_singletons, Dbl(observed - non_distinct))
          : 0.0;
  double est_singletons = pigeonhole_min;
  if (reservoir_rows > 0) {
    const double scaled = Dbl(reservoir_singletons) *
                          (Dbl(scanned_non_null) / Dbl(reservoir_rows));
    est_singletons = std::isfinite(scaled)
                         ? std::clamp(scaled, pigeonhole_min, max_singletons)
                         : max_singletons;
  }
  const double gee =
      Dbl(observed) + (std::sqrt(pop_scale) - 1.0) * est_singletons;
  const size_t est =
      std::isfinite(gee) && gee > 0.0 ? SafeRoundToSize(gee) : observed;
  return std::clamp(est, clamped_obs, population_non_null);
}

uint64_t StreamingStatsCollector::RowCount() const noexcept {
  return impl_ ? impl_->row_count : 0;
}

bool StreamingStatsCollector::BudgetExceeded() const noexcept {
  return impl_ ? impl_->budget_exceeded.load(std::memory_order_acquire) : false;
}

bool StreamingStatsCollector::HasVectorColumns() const noexcept {
  return impl_ ? impl_->has_vector_columns : false;
}

std::vector<ColumnStats> StreamingStatsCollector::FinishStats() const {
  std::vector<ColumnStats> out;
  if (!impl_) {
    return out;
  }
  out.reserve(impl_->collectors.size());
  for (size_t i = 0; i < impl_->collectors.size(); ++i) {
    CollectedColumn c = impl_->collectors[i].Finish();
    out.push_back(BuildColumnStatsFromCollected(impl_->types[i], std::move(c)));
  }
  return out;
}

std::string StreamingStatsCollector::FinishEncoded() const {
  if (!impl_ || impl_->budget_exceeded.load(std::memory_order_relaxed)) {
    return {};
  }
  impl_->FlushPendingExt();
  TlcsStatsBundle bundle;
  bundle.columns = FinishStats();
  bundle.is_measured = true;
  if (impl_->has_auto_ext && impl_->row_count > 0) {
    std::vector<ExtendedStatEntry> auto_entries;
    std::vector<Cs2Collector> cs2_copy = impl_->cs2;
    AppendAutoExtendedEntries(
        bundle.columns, static_cast<size_t>(impl_->row_count),
        /*ex_flags=*/0x03U, {}, {}, impl_->auto_ext.cond_lp, impl_->cond_lp,
        impl_->auto_ext.cs2, cs2_copy, &auto_entries);
    if (!auto_entries.empty()) {
      bundle.extended_stats = std::make_shared<std::vector<ExtendedStatEntry>>(
          std::move(auto_entries));
    }
  }
  if (!impl_->row_sample.empty()) {
    std::mt19937_64 rng_copy = impl_->row_rng;
    bundle.row_sample =
        FinalizeRowSample(impl_->row_sample, impl_->is_vector_col,
                          impl_->collectors.size(), &rng_copy);
    const bool fd_exact = bundle.row_sample != nullptr &&
                          bundle.row_sample->rows.size() == impl_->row_count;
    bundle.functional_deps = DetectFunctionalDependencies(
        impl_->schema, bundle.columns, bundle.row_sample.get(), fd_exact,
        impl_->row_count, /*priority_cols=*/nullptr,
        bundle.extended_stats.get());
  }
  auto encoded = EncodeTlcsStats(bundle);
  if (!encoded.HasValue() && bundle.extended_stats != nullptr) {
    bundle.extended_stats.reset();
    encoded = EncodeTlcsStats(bundle);
  }
  return encoded.HasValue() ? encoded.MoveValue() : std::string{};
}

}  // namespace tinylamb
