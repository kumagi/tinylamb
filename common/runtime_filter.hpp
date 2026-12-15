/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
//
// Runtime ("dynamic") join filters over one INT64/DATE key domain.
//
// A hash join knows the COMPLETE set of join keys on its build side before it
// starts pulling rows from the probe side.  That key set is a *sound* pruning
// superset for the probe scan: a probe row whose join key is not in the build
// key domain cannot produce a single join match, so the scan may drop it
// before decoding, indexing, or feeding the probe hash lookup.  Three filter
// shapes trade memory for rejection power (the dynamic filter join design):
//
//   kExactSet  information passing: the distinct build keys themselves.
//              No false positives, ~16 bytes/key (8 for the int64 key plus a
//              4-byte hash-table slot at >=2x load), chosen while the domain
//              is small.
//   kMinMax    shared information passing, range half: the [lo, hi]
//              enclosure of the build keys.  Two int64 of state regardless
//              of domain size; very effective when the build side is itself
//              range-restricted (`driver.k < 100`).
//   kBloom     shared information passing, membership half: a bitset with a
//              handful of probes.  False positives are allowed (a probe key
//              that survives still goes through the real join), false
//              negatives never are.
//
// Soundness contract (relied on by every consumer):
//   * Reject(key) == true  =>  no build row carries an equal, non-NULL key.
//   * The filters are built once and are immutable afterwards, so a
//     `RuntimeFilterGroup` may be shared by concurrent scan workers.
//   * NULL build keys and NULL probe keys are NOT part of the domain.  An
//     equi-join (`=`/`<=>` handled by the caller) never matches NULL, so a
//     consumer that sees a NULL key may reject it unconditionally; see
//     ScanRuntimeFilter.
//   * The domain is the raw int64 bit pattern of an INT64 or DATE column.
//     Both order and equality agree with `Value::value.int_value`, but a
//     build/probe pair whose declared types DIFFER (INT64 vs DATE) shares no
//     domain, so callers must gate on type equality before binding.
//
// `common/` is the lowest layer, which is what lets the storage-level scan
// iterator (table/full_scan_iterator.cpp) reject rows before decoding without
// depending on the relational or executor layers.

#ifndef TINYLAMB_COMMON_RUNTIME_FILTER_HPP
#define TINYLAMB_COMMON_RUNTIME_FILTER_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/dynamic_flat_filter.hpp"
#include "common/hash.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

enum class RuntimeFilterKind : uint8_t {
  kExactSet,
  kMinMax,
  kBloom,
  kRejectAll,
  kDynamicFlat,
};

[[nodiscard]] const char* RuntimeFilterKindName(RuntimeFilterKind kind);

// Immutable-after-build sound membership filter over an INT64 key domain.
class RuntimeFilter {
 public:
  RuntimeFilter() = default;
  RuntimeFilter(const RuntimeFilter&) = delete;
  RuntimeFilter& operator=(const RuntimeFilter&) = delete;
  RuntimeFilter(RuntimeFilter&&) = delete;
  RuntimeFilter& operator=(RuntimeFilter&&) = delete;
  virtual ~RuntimeFilter() = default;

  [[nodiscard]] virtual RuntimeFilterKind Kind() const = 0;
  // True when `key` provably has no equal non-NULL counterpart on the build
  // side. False means "maybe" (a Bloom false positive) or "certainly matches".
  [[nodiscard]] virtual bool Reject(int64_t key) const = 0;
  // Distinct build keys the filter was built from (0 when unknown).
  [[nodiscard]] virtual size_t DistinctKeys() const = 0;
  // Resident footprint in bytes, for EXPLAIN / cost accounting.
  [[nodiscard]] virtual size_t MemoryBytes() const = 0;
};

// The distinct build keys themselves: a sorted array (Min/Max/EXPLAIN) plus
// an open-addressing membership table so Reject() answers with one or two
// probe loads instead of a ~log2(n)-level binary search, whose branch
// pattern is unpredictable on data-ordered probe streams.
class ExactSetRuntimeFilter final : public RuntimeFilter {
 public:
  explicit ExactSetRuntimeFilter(std::vector<int64_t> sorted_distinct_keys,
                                 bool already_sorted_unique = false,
                                 bool skip_hash_table = false);

  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kExactSet;
  }
  [[nodiscard]] bool Reject(int64_t key) const override;
  [[nodiscard]] size_t DistinctKeys() const override { return keys_.size(); }
  [[nodiscard]] size_t MemoryBytes() const override {
    return sizeof(*this) + (keys_.capacity() * sizeof(int64_t)) +
           (table_.capacity() * sizeof(uint32_t));
  }
  [[nodiscard]] const std::vector<int64_t>& Keys() const { return keys_; }
  // An empty set rejects every key (see Reject()), so it has no min/max.
  // Guard the accessors instead of calling front()/back() on an empty vector.
  [[nodiscard]] int64_t Min() const {
    return keys_.empty() ? 0 : keys_.front();
  }
  [[nodiscard]] int64_t Max() const { return keys_.empty() ? 0 : keys_.back(); }

 private:
  std::vector<int64_t> keys_;
  // Slot -> sorted-key index + 1 (0 = empty); sized >= 2x keys, power of two.
  std::vector<uint32_t> table_;
  uint64_t table_mask_{0};
};

// [lo, hi] enclosure of the build keys: rejects everything strictly outside.
class MinMaxRuntimeFilter final : public RuntimeFilter {
 public:
  MinMaxRuntimeFilter(int64_t lo, int64_t hi, size_t distinct_keys);

  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kMinMax;
  }
  [[nodiscard]] bool Reject(int64_t key) const override {
    return key < lo_ || hi_ < key;
  }
  [[nodiscard]] size_t DistinctKeys() const override { return distinct_keys_; }
  [[nodiscard]] size_t MemoryBytes() const override { return sizeof(*this); }
  [[nodiscard]] int64_t Lo() const { return lo_; }
  [[nodiscard]] int64_t Hi() const { return hi_; }

 private:
  int64_t lo_;
  int64_t hi_;
  size_t distinct_keys_;
};

// Bloom filter over the build keys. kHashProbes independent bit positions are
// set per key; a key is rejected when any required probe bit is clear.
class BloomRuntimeFilter final : public RuntimeFilter {
 public:
  // `distinct_keys` sizes the bitset at ~10 bits/key. With kHashProbes=2 the
  // Bloom false-positive rate is (1-e^{-2/10})^2 ~= 3.3% (reaching <=2% would
  // need ~20 bits/key), which is the accepted tradeoff for a small filter;
  // the bit count is rounded up to a power of two.
  BloomRuntimeFilter(std::vector<uint64_t> bits, size_t bit_count,
                     size_t distinct_keys, size_t nominal_bit_count = 0);
  // Zero-copy constructor over an immutable memory-mapped word span whose
  // lifetime outlives this filter (e.g. a persistent `.tlcs` file).
  BloomRuntimeFilter(std::span<const uint64_t> borrowed_bits, size_t bit_count,
                     size_t distinct_keys, size_t nominal_bit_count = 0);

  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kBloom;
  }
  [[nodiscard]] bool Reject(int64_t key) const override;
  [[nodiscard]] size_t DistinctKeys() const override { return distinct_keys_; }
  [[nodiscard]] size_t MemoryBytes() const override {
    const size_t words =
        nominal_bit_count_ != 0 ? (nominal_bit_count_ / 64) : bits_view_.size();
    return sizeof(*this) + (words * sizeof(uint64_t));
  }
  [[nodiscard]] size_t BitCount() const { return bit_count_; }
  [[nodiscard]] std::span<const uint64_t> Words() const noexcept {
    return bits_view_;
  }
  // A malformed bitset (non power-of-two size, or fewer words than the bit
  // count claims) makes every probe an out-of-bounds read. The repair is to
  // stop pruning entirely rather than to invent bits: a filter that rejects
  // build keys is worse than no filter at all.
  [[nodiscard]] bool disabled() const { return disabled_; }

  // Exposed for the builder and its tests.
  static constexpr unsigned kHashProbes = 2;
  static uint64_t Hash(int64_t key, unsigned probe);
  // Bits sized for `distinct_keys` at the ~10 bits/key target, minimum 512.
  static size_t BitsForKeys(size_t distinct_keys);

 private:
  std::vector<uint64_t> bits_;
  std::span<const uint64_t> bits_view_;
  size_t bit_count_;
  size_t distinct_keys_;
  size_t nominal_bit_count_{0};
  size_t mask_;
  bool disabled_{false};
};

// 64-bit register-blocked Bloom filter: all 3 probe bits for a key live inside
// a single 64-bit word, so Reject() performs exactly one memory load and one
// bitmask test (halving cache misses vs. scattered 2-probe Bloom while
// lowering FPR at ~12 bits/key and staying directly SIMD/JIT-friendly).
class BlockedBloomRuntimeFilter final : public RuntimeFilter {
 public:
  BlockedBloomRuntimeFilter(std::vector<uint64_t> blocks, size_t distinct_keys);

  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kBloom;
  }
  [[nodiscard]] bool Reject(int64_t key) const override;
  [[nodiscard]] size_t DistinctKeys() const override { return distinct_keys_; }
  [[nodiscard]] size_t MemoryBytes() const override {
    return sizeof(*this) + (blocks_.capacity() * sizeof(uint64_t));
  }
  [[nodiscard]] std::span<const uint64_t> Blocks() const noexcept {
    return blocks_;
  }
  [[nodiscard]] uint64_t BlockMask() const noexcept { return block_mask_; }
  [[nodiscard]] bool disabled() const noexcept { return disabled_; }

  static uint64_t MixKey(int64_t key) noexcept {
    return SplitMix64Finalizer(static_cast<uint64_t>(key));
  }
  static uint64_t WordMask(uint64_t z) noexcept {
    return (uint64_t{1} << (z & 63U)) | (uint64_t{1} << ((z >> 6U) & 63U)) |
           (uint64_t{1} << ((z >> 12U) & 63U));
  }
  static size_t WordsForKeys(size_t distinct_keys);
  [[nodiscard]] static std::unique_ptr<BlockedBloomRuntimeFilter> BuildFromKeys(
      std::span<const int64_t> keys, size_t distinct_keys);

 private:
  std::vector<uint64_t> blocks_;
  uint64_t block_mask_{0};
  size_t distinct_keys_{0};
  bool disabled_{false};
};

// SIGMOD'26 Dynamic Flat Filter wrapper for streaming overflow builds.
class DynamicFlatRuntimeFilter final : public RuntimeFilter {
 public:
  explicit DynamicFlatRuntimeFilter(
      std::shared_ptr<const DynamicFlatFilter> dff)
      : dff_(std::move(dff)) {}

  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kDynamicFlat;
  }
  [[nodiscard]] bool Reject(int64_t key) const override {
    return dff_ != nullptr && !dff_->Contains(static_cast<uint64_t>(key));
  }
  [[nodiscard]] size_t DistinctKeys() const override {
    return dff_ != nullptr ? dff_->Size() : 0;
  }
  [[nodiscard]] size_t MemoryBytes() const override {
    return sizeof(*this) + (dff_ != nullptr ? dff_->MemoryBytes() : 0);
  }
  [[nodiscard]] const DynamicFlatFilter* RawFilter() const noexcept {
    return dff_.get();
  }

 private:
  std::shared_ptr<const DynamicFlatFilter> dff_;
};

// The build side contributed no usable key at all, so no probe row can match.
// (An inner equi-join against an all-NULL / empty build side is empty.)
class RejectAllRuntimeFilter final : public RuntimeFilter {
 public:
  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kRejectAll;
  }
  [[nodiscard]] bool Reject(int64_t key) const override {
    (void)key;
    return true;
  }
  [[nodiscard]] size_t DistinctKeys() const override { return 0; }
  [[nodiscard]] size_t MemoryBytes() const override { return sizeof(*this); }
};

// Conjunctive (AND) combination: a key survives only when EVERY part accepts
// it.  Sharing one group across scan workers is safe because the parts are
// immutable once the group is built.
class RuntimeFilterGroup final {
 public:
  // 2^27 bits = 2^21 words = ~16 MiB of dense bitmap, matching the
  // kMaxTrackedKeys scale. Beyond this the dense form is too large.
  static constexpr uint64_t kMaxDenseSpan = 134'217'728ULL;

  RuntimeFilterGroup() = default;
  // `sorted_distinct_keys` is the sorted distinct build-key domain used to
  // populate the dense bitmap when the [lo, hi] span fits kMaxDenseSpan. It
  // must cover every key any part may accept: a key outside it keeps a clear
  // bit and is rejected even if a part would have accepted it. Bits are only
  // set for candidate keys that EVERY part accepts, so the bitmap never
  // claims membership the conjunctive parts deny.
  explicit RuntimeFilterGroup(
      std::vector<std::unique_ptr<RuntimeFilter>> parts,
      const std::vector<int64_t>* sorted_distinct_keys = nullptr);
  RuntimeFilterGroup(std::vector<std::unique_ptr<RuntimeFilter>> parts,
                     std::vector<uint64_t> prebuilt_dense_bits, int64_t lo,
                     int64_t hi);
  ~RuntimeFilterGroup();
  RuntimeFilterGroup(const RuntimeFilterGroup&) = delete;
  RuntimeFilterGroup& operator=(const RuntimeFilterGroup&) = delete;
  RuntimeFilterGroup(RuntimeFilterGroup&&) = delete;
  RuntimeFilterGroup& operator=(RuntimeFilterGroup&&) = delete;

  [[nodiscard]] bool empty() const {
    return parts_.empty() && !has_string_filter_;
  }
  // RPT+ (PVLDB 2026) dynamic probe-sample selectivity adaptation:
  // When enabled, the first `adaptive_sample_window_` probes measure observed
  // pass rate. If pass_rate > adaptive_max_pass_permille_/1000, the filter
  // transitions to kBypassed and subsequent Reject() calls return false
  // immediately (zero false negatives; exact join still verifies equality).
  enum class AdaptiveMode : uint8_t {
    kDisabled = 0,
    kSampling = 1,
    kActive = 2,
    kBypassed = 3,
  };

  void EnableDynamicBypass(uint32_t sample_window = 2048,
                           double max_useful_pass_rate = 0.80) const noexcept {
    if (reject_all_) {
      return;
    }
    const uint64_t gid = NextBypassGroupId();
    bypass_group_id_.store(gid, std::memory_order_release);
    adaptive_sample_window_.store(sample_window, std::memory_order_relaxed);
    adaptive_max_pass_permille_.store(
        static_cast<uint32_t>(max_useful_pass_rate * 1000.0),
        std::memory_order_relaxed);
    adaptive_probed_.store(0, std::memory_order_relaxed);
    adaptive_passed_.store(0, std::memory_order_relaxed);
    adaptive_bypass_saved_.store(0, std::memory_order_relaxed);
    adaptive_mode_.store(static_cast<uint8_t>(AdaptiveMode::kSampling),
                         std::memory_order_release);
  }
  [[nodiscard]] bool IsDynamicallyBypassed() const noexcept {
    return adaptive_mode_.load(std::memory_order_relaxed) ==
           static_cast<uint8_t>(AdaptiveMode::kBypassed);
  }
  [[nodiscard]] uint64_t DynamicBypassSavedProbes() const noexcept {
    uint64_t total = adaptive_bypass_saved_.load(std::memory_order_relaxed);
    const uint64_t gid = bypass_group_id_.load(std::memory_order_acquire);
    if (gid != 0) {
      const auto& slot = ThreadBypassSlots()[gid & (kThreadBypassSlots - 1)];
      if (slot.group_id == gid) {
        total += slot.pending;
      }
    }
    return total;
  }
  [[nodiscard]] double ObservedPassRate() const noexcept {
    uint64_t p = adaptive_probed_.load(std::memory_order_relaxed);
    uint64_t pass = adaptive_passed_.load(std::memory_order_relaxed);
    const uint64_t gid = bypass_group_id_.load(std::memory_order_acquire);
    if (gid != 0) {
      const auto& slot = ThreadSampleSlots()[gid & (kThreadSampleSlots - 1)];
      if (slot.group_id == gid) {
        p += slot.probed;
        pass += slot.passed;
      }
    }
    if (p == 0) {
      return -1.0;
    }
    return static_cast<double>(pass) / static_cast<double>(p);
  }

  [[nodiscard]] bool Reject(int64_t key) const noexcept {
    if (reject_all_) [[unlikely]] {
      return true;
    }
    const uint8_t amode = adaptive_mode_.load(std::memory_order_acquire);
    if (amode == static_cast<uint8_t>(AdaptiveMode::kBypassed)) {
      RecordBypassSavedProbe();
      return false;
    }
    bool rejected = false;
    if (has_bounds_ && (key < lo_ || key > hi_)) {
      rejected = true;
    } else if (has_dense_bits_) {
      const uint64_t off =
          static_cast<uint64_t>(key) - static_cast<uint64_t>(lo_);
      rejected = (dense_bits_[off >> 6] & (uint64_t{1} << (off & 63))) == 0;
    } else if (blocked_bloom_only_) {
      const uint64_t z = BlockedBloomRuntimeFilter::MixKey(key);
      const uint64_t m = BlockedBloomRuntimeFilter::WordMask(z);
      rejected =
          (blocked_bloom_words_[(z >> 32U) & blocked_bloom_mask_] & m) != m;
    } else if (dynamic_flat_filter_ != nullptr) {
      rejected = !dynamic_flat_filter_->Contains(static_cast<uint64_t>(key));
    } else {
      for (const std::unique_ptr<RuntimeFilter>& part : parts_) {
        if (part->Reject(key)) {
          rejected = true;
          break;
        }
      }
    }
    if (amode == static_cast<uint8_t>(AdaptiveMode::kSampling)) [[unlikely]] {
      RecordSampleOutcome(rejected);
    }
    return rejected;
  }
  // Sound range rejection for ZoneMap block pruning: returns true when NO key
  // in [min_key, max_key] can match the filter.
  [[nodiscard]] bool RejectRange(int64_t min_key,
                                 int64_t max_key) const noexcept {
    if (reject_all_) [[unlikely]] {
      return true;
    }
    if (min_key > max_key) [[unlikely]] {
      return false;
    }
    if (has_bounds_ && (max_key < lo_ || min_key > hi_)) {
      return true;
    }
    if (has_dense_bits_) {
      const int64_t clamped_min = min_key > lo_ ? min_key : lo_;
      const int64_t clamped_max = max_key < hi_ ? max_key : hi_;
      if (clamped_min > clamped_max) {
        return true;
      }
      const uint64_t off_lo =
          static_cast<uint64_t>(clamped_min) - static_cast<uint64_t>(lo_);
      const uint64_t off_hi =
          static_cast<uint64_t>(clamped_max) - static_cast<uint64_t>(lo_);
      const auto word_lo = static_cast<size_t>(off_lo >> 6);
      const auto word_hi = static_cast<size_t>(off_hi >> 6);
      // Bounded bitmap walk: a ZoneMap range spanning at most 8 words is
      // cheap enough to test bit-by-bit on the probe hot path. For a wider
      // range we deliberately give up (report "may survive") rather than
      // scanning an unbounded number of words -- a runtime filter may have
      // false positives but never false negatives, so the wide case only
      // loses pruning, not correctness. 8 is a heuristic cap on per-probe
      // work, not a semantic boundary; no measurement backs a different
      // value and the soundness argument is identical for every threshold.
      if (word_hi - word_lo <= 8) {
        const uint64_t low_mask = ~uint64_t{0} << (off_lo & 63);
        const uint64_t high_mask = (~uint64_t{0}) >> (63 - (off_hi & 63));
        if (word_lo == word_hi) {
          return (dense_bits_[word_lo] & low_mask & high_mask) == 0;
        }
        if ((dense_bits_[word_lo] & low_mask) != 0) {
          return false;
        }
        for (size_t w = word_lo + 1; w < word_hi; ++w) {
          if (dense_bits_[w] != 0) {
            return false;
          }
        }
        return (dense_bits_[word_hi] & high_mask) == 0;
      }
      return false;
    }
    if (exact_keys_ != nullptr) {
      if (exact_keys_->empty()) {
        return true;
      }
      if (max_key < exact_keys_->front() || min_key > exact_keys_->back()) {
        return true;
      }
      size_t lo = 0;
      size_t hi = exact_keys_->size();
      while (lo < hi) {
        const size_t mid = lo + ((hi - lo) >> 1);
        if ((*exact_keys_)[mid] < min_key) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      return lo == exact_keys_->size() || (*exact_keys_)[lo] > max_key;
    }
    return false;
  }
  [[nodiscard]] bool has_dense_bits() const noexcept { return has_dense_bits_; }
  [[nodiscard]] const uint64_t* dense_bits_data() const noexcept {
    return dense_bits_.data();
  }
  [[nodiscard]] size_t dense_bits_word_count() const noexcept {
    return dense_bits_.size();
  }
  [[nodiscard]] bool has_bounds() const noexcept { return has_bounds_; }
  [[nodiscard]] int64_t Lo() const noexcept { return lo_; }
  [[nodiscard]] int64_t Hi() const noexcept { return hi_; }
  // A borrowed sorted enclosure of every key accepted by the conjunction.
  // Null means no exact part exists; callers must still apply Reject().
  [[nodiscard]] const std::vector<int64_t>* ExactKeys() const {
    return exact_keys_;
  }
  [[nodiscard]] size_t PartCount() const { return parts_.size(); }
  [[nodiscard]] bool Has(RuntimeFilterKind kind) const;
  // True when the group rejects unconditionally (the build side contributed no
  // comparable key at all). Such a filter has no comparison domain, so a
  // consumer may bind it to any INT64/DATE/VARCHAR column regardless of the
  // build side's declared type.
  [[nodiscard]] bool RejectsAll() const { return reject_all_; }
  [[nodiscard]] bool HasStringFilter() const noexcept {
    return has_string_filter_;
  }
  [[nodiscard]] bool StringCaseInsensitive() const noexcept {
    return string_case_insensitive_;
  }
  [[nodiscard]] bool RejectString(std::string_view key) const noexcept;
  [[nodiscard]] const uint64_t* BlockedBloomWords() const noexcept {
    return blocked_bloom_words_;
  }
  [[nodiscard]] uint64_t BlockedBloomMask() const noexcept {
    return blocked_bloom_mask_;
  }
  [[nodiscard]] bool IsInlineBlockedBloom() const noexcept {
    return blocked_bloom_only_;
  }
  void RecordRejected(uint64_t n = 1) const noexcept {
    const uint64_t after =
        rejected_rows_.fetch_add(n, std::memory_order_relaxed) + n;
    if (std::atomic<uint64_t>* sink =
            telemetry_rejected_ptr_.load(std::memory_order_acquire);
        sink != nullptr) [[unlikely]] {
      uint64_t cur = sink->load(std::memory_order_relaxed);
      while (cur < after &&
             !sink->compare_exchange_weak(cur, after, std::memory_order_release,
                                          std::memory_order_relaxed)) {
      }
    }
  }
  [[nodiscard]] uint64_t RejectedRows() const noexcept {
    return rejected_rows_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t DistinctKeys() const;
  [[nodiscard]] size_t MemoryBytes() const;
  // Stable, order-independent summary for EXPLAIN / rule fingerprints.
  [[nodiscard]] std::string Describe() const;

  // Constructs a string/byte-key runtime filter (exact set or Bloom).
  [[nodiscard]] static std::shared_ptr<const RuntimeFilterGroup>
  FromStringExact(std::unordered_set<std::string> exact, bool case_insensitive);
  [[nodiscard]] static std::shared_ptr<const RuntimeFilterGroup>
  FromStringBloom(std::vector<uint64_t> bits, size_t bit_count,
                  size_t distinct_keys, bool case_insensitive);

 private:
  friend void RecordRuntimeFilterPushdown(
      std::string table_name, std::vector<slot_t> columns, bool is_string,
      bool is_composite, std::shared_ptr<const RuntimeFilterGroup> group);

  static constexpr size_t kThreadSampleSlots = 16;
  static constexpr uint32_t kSampleFlushBatch = 64;
  struct ThreadSampleSlot {
    uint64_t group_id{0};
    uint32_t probed{0};
    uint32_t passed{0};
    uint32_t next_flush{kSampleFlushBatch};
  };
  static std::array<ThreadSampleSlot, kThreadSampleSlots>&
  ThreadSampleSlots() noexcept {
    thread_local std::array<ThreadSampleSlot, kThreadSampleSlots> slots{};
    return slots;
  }
  void RecordSampleOutcome(bool rejected) const noexcept {
    const uint64_t gid = bypass_group_id_.load(std::memory_order_acquire);
    if (gid == 0) [[unlikely]] {
      return;
    }
    auto& slot = ThreadSampleSlots()[gid & (kThreadSampleSlots - 1)];
    if (slot.group_id != gid) [[unlikely]] {
      slot.group_id = gid;
      slot.probed = 0;
      slot.passed = 0;
      const uint32_t window =
          adaptive_sample_window_.load(std::memory_order_relaxed);
      const uint64_t global_probed =
          adaptive_probed_.load(std::memory_order_relaxed);
      const uint64_t remaining =
          window > global_probed ? (window - global_probed) : 1ULL;
      slot.next_flush = static_cast<uint32_t>(
          std::min<uint64_t>(kSampleFlushBatch, remaining));
    }
    ++slot.probed;
    if (!rejected) {
      ++slot.passed;
    }
    if (slot.probed < slot.next_flush) [[likely]] {
      return;
    }
    FlushSampleSlot(slot);
  }
  void FlushSampleSlot(ThreadSampleSlot& slot) const noexcept {
    const uint32_t delta_p = slot.probed;
    const uint32_t delta_pass = slot.passed;
    slot.probed = 0;
    slot.passed = 0;
    if (delta_p == 0) {
      return;
    }
    const uint64_t probed =
        adaptive_probed_.fetch_add(delta_p, std::memory_order_relaxed) +
        delta_p;
    const uint64_t passed =
        delta_pass > 0 ? (adaptive_passed_.fetch_add(
                              delta_pass, std::memory_order_relaxed) +
                          delta_pass)
                       : adaptive_passed_.load(std::memory_order_relaxed);
    const uint32_t window =
        adaptive_sample_window_.load(std::memory_order_relaxed);
    if (probed >= window) {
      const uint32_t max_permille =
          adaptive_max_pass_permille_.load(std::memory_order_relaxed);
      const bool unselective = (passed * 1000ULL) > (probed * max_permille);
      uint8_t expected = static_cast<uint8_t>(AdaptiveMode::kSampling);
      adaptive_mode_.compare_exchange_strong(
          expected,
          static_cast<uint8_t>(unselective ? AdaptiveMode::kBypassed
                                           : AdaptiveMode::kActive),
          std::memory_order_release, std::memory_order_relaxed);
      slot.next_flush = kSampleFlushBatch;
      return;
    }
    const uint64_t remaining = window - probed;
    slot.next_flush =
        static_cast<uint32_t>(std::min<uint64_t>(kSampleFlushBatch, remaining));
  }

  static constexpr size_t kThreadBypassSlots = 4;
  static constexpr uint64_t kBypassFlushMask = 4095ULL;
  struct ThreadBypassSlot {
    uint64_t group_id{0};
    uint64_t pending{0};
  };
  static std::array<ThreadBypassSlot, kThreadBypassSlots>&
  ThreadBypassSlots() noexcept {
    thread_local std::array<ThreadBypassSlot, kThreadBypassSlots> slots{};
    return slots;
  }
  static uint64_t NextBypassGroupId() noexcept {
    static std::atomic<uint64_t> next_id{1};
    return next_id.fetch_add(1, std::memory_order_relaxed);
  }
  void RecordBypassSavedProbe() const noexcept {
    const uint64_t gid = bypass_group_id_.load(std::memory_order_acquire);
    if (gid == 0) [[unlikely]] {
      return;
    }
    auto& slot = ThreadBypassSlots()[gid & (kThreadBypassSlots - 1)];
    if (slot.group_id != gid) [[unlikely]] {
      slot.group_id = gid;
      slot.pending = 1;
      return;
    }
    ++slot.pending;
    if ((slot.pending & kBypassFlushMask) == 0) [[unlikely]] {
      adaptive_bypass_saved_.fetch_add(slot.pending, std::memory_order_relaxed);
      slot.pending = 0;
    }
  }

  // `parts_` is immutable after construction and holds heap-allocated filters;
  // `exact_keys_` and `blocked_bloom_words_` borrow from parts owned by
  // `parts_` and therefore stay valid for the lifetime of this group.
  std::vector<std::unique_ptr<RuntimeFilter>> parts_;
  std::vector<uint64_t> dense_bits_;
  const std::vector<int64_t>* exact_keys_{nullptr};
  const uint64_t* blocked_bloom_words_{nullptr};
  uint64_t blocked_bloom_mask_{0};
  const DynamicFlatFilter* dynamic_flat_filter_{nullptr};
  int64_t lo_{0};
  int64_t hi_{0};
  bool has_bounds_{false};
  bool has_dense_bits_{false};
  bool blocked_bloom_only_{false};
  bool reject_all_{false};
  bool has_string_filter_{false};
  bool string_case_insensitive_{false};
  bool string_use_bloom_{false};
  std::unordered_set<std::string> string_exact_;
  std::vector<uint64_t> string_bloom_bits_;
  size_t string_bloom_mask_{0};
  size_t string_distinct_keys_{0};
  // Read-mostly adaptive bypass configuration kept separate from hot atomic
  // write counters below to avoid cross-core false sharing.
  mutable std::atomic<uint8_t> adaptive_mode_{0};
  mutable std::atomic<uint32_t> adaptive_sample_window_{2048};
  mutable std::atomic<uint32_t> adaptive_max_pass_permille_{800};
  mutable std::atomic<uint64_t> bypass_group_id_{0};
  mutable std::shared_ptr<std::atomic<uint64_t>> telemetry_rejected_sink_;
  mutable std::atomic<std::atomic<uint64_t>*> telemetry_rejected_ptr_{nullptr};
  alignas(64) mutable std::atomic<uint64_t> rejected_rows_{0};
  alignas(64) mutable std::atomic<uint64_t> adaptive_probed_{0};
  mutable std::atomic<uint64_t> adaptive_passed_{0};
  alignas(64) mutable std::atomic<uint64_t> adaptive_bypass_saved_{0};
};

// Collation- and NULL-aware string (or canonical composite-tuple byte) runtime
// filter builder.
class StringRuntimeFilterBuilder {
 public:
  static constexpr size_t kMaxExactStringKeys = 4096;
  static constexpr size_t kMaxTrackedStringKeys = 65536;

  explicit StringRuntimeFilterBuilder(bool case_insensitive = false)
      : case_insensitive_(case_insensitive) {}

  void Observe(std::string_view key);
  void ObserveNull();
  [[nodiscard]] bool overflowed() const noexcept { return overflowed_; }
  [[nodiscard]] size_t DistinctKeys() const noexcept { return keys_.size(); }

  [[nodiscard]] std::shared_ptr<const RuntimeFilterGroup> Build(
      bool allow_reject_all = false) const;

 private:
  bool case_insensitive_{false};
  bool saw_null_{false};
  bool overflowed_{false};
  size_t observations_{0};
  std::unordered_set<std::string> keys_;
};

// Lightweight pushdown telemetry for verifying which scan(s), column(s), and
// how many probe rows were actually rejected by pushed dynamic filters.
struct RuntimeFilterPushdownRecord {
  std::string table_name;
  std::vector<slot_t> columns;
  bool is_string{false};
  bool is_composite{false};
  size_t distinct_keys{0};
  uint64_t rejected_rows{0};
};

void RecordRuntimeFilterPushdown(
    std::string table_name, std::vector<slot_t> columns, bool is_string,
    bool is_composite, std::shared_ptr<const RuntimeFilterGroup> group);
[[nodiscard]] std::vector<RuntimeFilterPushdownRecord>
GetRuntimeFilterPushdownTelemetry();
void ResetRuntimeFilterPushdownTelemetry();
void DisableRuntimeFilterPushdownTelemetry();

// Canonical tuple-key serialization helpers shared by build-side composite
// runtime filter creation and probe-side scan evaluation.
inline void AppendTupleKeyInt64(std::string* buf, int64_t v) {
  const auto u = static_cast<uint64_t>(v);
  const std::array<char, 8> bytes = {
      static_cast<char>(u & 0xFFU),
      static_cast<char>((u >> 8) & 0xFFU),
      static_cast<char>((u >> 16) & 0xFFU),
      static_cast<char>((u >> 24) & 0xFFU),
      static_cast<char>((u >> 32) & 0xFFU),
      static_cast<char>((u >> 40) & 0xFFU),
      static_cast<char>((u >> 48) & 0xFFU),
      static_cast<char>((u >> 56) & 0xFFU),
  };
  buf->append(bytes.data(), bytes.size());
}

inline void AppendTupleKeyString(std::string* buf, std::string_view s,
                                 bool case_insensitive) {
  const auto len = static_cast<uint32_t>(s.size());
  const std::array<char, 4> hdr = {
      static_cast<char>(len & 0xFFU),
      static_cast<char>((len >> 8) & 0xFFU),
      static_cast<char>((len >> 16) & 0xFFU),
      static_cast<char>((len >> 24) & 0xFFU),
  };
  buf->append(hdr.data(), hdr.size());
  if (!case_insensitive) {
    buf->append(s.data(), s.size());
    return;
  }
  const size_t base = buf->size();
  buf->resize(base + s.size());
  for (size_t i = 0; i < s.size(); ++i) {
    auto ch = static_cast<unsigned char>(s[i]);
    if (ch >= 'A' && ch <= 'Z') {
      ch = static_cast<unsigned char>(ch + ('a' - 'A'));
    }
    (*buf)[base + i] = static_cast<char>(ch);
  }
}

// Ingests build-side key observations and picks the cheapest sound filter.
//
// Shape selection (Phase 2 "Dynamic Filter Join / SIP / Bloom"):
//   * nothing observed        -> nullptr, or RejectAll when allow_reject_all
//   * <= kMaxExactKeys keys   -> kExactSet (no false positives)
//   * otherwise               -> kMinMax + kBloom (SIP)
//   * more than kMaxTrackedKeys observations -> kMinMax only; the exact set
//     and the Bloom bits are dropped rather than truncated, because a filter
//     missing build keys would prune rows that DO match.
//
// MinMax is always worth including once a non-NULL key exists: it costs two
// comparisons and no allocation, and it is the only shape that prunes a probe
// scan when the build domain is a narrow range.
class RuntimeFilterBuilder {
 public:
  // Above this many distinct keys an exact set is replaced by the
  // range+membership pair; 4096 keys is ~64 KiB (16 B/key including the hash
  // table), already more than the probe scan saves in a typical plan.
  static constexpr size_t kMaxExactKeys = 4096;
  // Hard cap on retained keys (2M keys ~ 15.3 MiB) by default; large-scale
  // join drivers can opt into up to kMaxJoinTrackedKeys (16M keys) with O(N)
  // Bloom construction. Beyond the cap only the running [lo, hi] enclosure
  // survives.
  static constexpr size_t kMaxTrackedKeys = 2000000;
  static constexpr size_t kMaxJoinTrackedKeys = 16000000;

  explicit RuntimeFilterBuilder(size_t max_tracked_keys = kMaxTrackedKeys)
      : max_tracked_keys_(max_tracked_keys) {}

  // Also gated at overflow initialization by IsDynamicFlatFilterEnabled()
  // (default OFF; opt in via TINYLAMB_ENABLE_DYNAMIC_FLAT_FILTER=1).
  void EnableDynamicFlatOnOverflow(bool enable = true) noexcept {
    enable_dynamic_flat_on_overflow_ = enable;
  }

  void Observe(int64_t key);
  void Observe(std::span<const int64_t> keys);
  void Reserve(size_t count) {
    keys_.reserve(std::min(count, max_tracked_keys_));
  }
  // A build row whose join key is NULL. NULLs never join, so they only matter
  // as "the build side is not all-NULL"; the filter itself stays NULL-free.
  void ObserveNull();
  [[nodiscard]] size_t DistinctKeys() const { return keys_.size(); }
  [[nodiscard]] size_t Observations() const { return observations_; }
  [[nodiscard]] bool saw_null() const { return saw_null_; }
  [[nodiscard]] bool empty() const { return observations_ == 0; }
  [[nodiscard]] bool overflowed() const { return overflowed_; }

  // Returns nullptr only when nothing was observed and `allow_reject_all` is
  // false; callers that want "no build key at all prunes everything" pass
  // true and get a RejectAll part.
  [[nodiscard]] std::shared_ptr<const RuntimeFilterGroup> Build(
      bool allow_reject_all = false,
      size_t max_exact_keys = kMaxExactKeys) const;

  // Convenience for callers that already hold a key collection (the
  // relational path's uncorrelated-IN membership filter).
  [[nodiscard]] static std::shared_ptr<const RuntimeFilterGroup> FromKeys(
      const std::vector<int64_t>& keys, size_t max_exact_keys = kMaxExactKeys);

 private:
  void MaybeInitOverflowDff();
  bool ObserveOverflowKey(int64_t key);

  size_t max_tracked_keys_{kMaxTrackedKeys};
  std::vector<int64_t> keys_;
  size_t observations_{0};
  bool saw_null_{false};
  bool overflowed_{false};
  bool has_key_{false};
  bool enable_dynamic_flat_on_overflow_{false};
  bool overflow_dff_saturated_{false};
  std::shared_ptr<DynamicFlatFilter> overflow_dff_;
  int64_t lo_{0};
  int64_t hi_{0};
};

// A filter bound to one scanned column.
//
// Rejection rule at the consumer:
//   * a NULL key is rejected whenever the filter is enabled (an equi-join
//     never matches NULL); an unbound filter rejects nothing, including NULL;
//   * a value whose decoded type differs from `type` is never rejected, so a
//     filter built over INT64 can never prune a DATE probe column (or an
//     unexpected type change) by comparing incomparable bit patterns.
struct ScanRuntimeFilter {
  std::shared_ptr<const RuntimeFilterGroup> group{};
  slot_t column{0};
  ValueType type{ValueType::kInt64};
  // Additional selective runtime filters on other columns of the same table
  // discovered by BuildInput when multiple selective join partners are already
  // loaded (e.g. lineitem joined with both filtered orders and filtered
  // supplier/part).
  std::vector<ScanRuntimeFilter> extra{};

  [[nodiscard]] bool enabled() const {
    return group != nullptr && !group->empty();
  }
  // Int64-domain rejection, for the pre-decode scan path where the caller
  // already knows the value is INT64/DATE (Row::TryPeekInteger).
  [[nodiscard]] bool Reject(int64_t key) const {
    return enabled() && group->Reject(key);
  }
  // Type-checked rejection for decoded rows; see RuntimeFilterBuilder.
  [[nodiscard]] bool Reject(int8_t value_type, bool is_null,
                            int64_t key) const {
    if (!enabled() || is_null) {
      return is_null && enabled();
    }
    if (value_type != static_cast<int8_t>(type)) {
      return false;
    }
    return group->Reject(key);
  }
};

// Canonical VARCHAR scan-filter binding shared across scan executors and
// pipeline operators. `table_col` stays zero when only `output_col` is used.
struct VarcharRuntimeFilterEntry {
  std::shared_ptr<const RuntimeFilterGroup> group{};
  slot_t table_col{0};
  slot_t output_col{0};
};

// Canonical composite-key scan-filter binding shared across scan executors and
// pipeline operators. `table_cols` may be left empty on consumers that read
// solely by output slot.
struct CompositeRuntimeFilterEntry {
  std::shared_ptr<const RuntimeFilterGroup> group{};
  std::vector<slot_t> table_cols{};
  std::vector<slot_t> output_cols{};
  std::vector<ValueType> types{};
  std::vector<bool> case_insensitive{};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_RUNTIME_FILTER_HPP
