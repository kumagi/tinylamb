/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Runtime join filters over INT64/DATE, VARCHAR, and composite tuple domains.
// Soundness contract: Reject(key) == true => no non-NULL build row matches key.

#ifndef TINYLAMB_COMMON_RUNTIME_FILTER_HPP
#define TINYLAMB_COMMON_RUNTIME_FILTER_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "common/value_type.hpp"

namespace tinylamb {

namespace runtime_filter_detail {

// Tracks runtime-filter memory against a QueryMemoryGrant (guarded by its
// LifetimeAnchor, with optional auto-grow suppression) when non-null, or
// ProcessMemoryBudget::Global() (kQuery) when null. Always declare BEFORE
// owned heap buffers so destruction frees memory before releasing the charge.
class FilterMemoryCharge {
 public:
  explicit FilterMemoryCharge(QueryMemoryGrant* grant = nullptr,
                              bool allow_auto_grow = true) noexcept;
  FilterMemoryCharge(const FilterMemoryCharge&) = delete;
  FilterMemoryCharge& operator=(const FilterMemoryCharge&) = delete;
  FilterMemoryCharge(FilterMemoryCharge&& other) noexcept;
  FilterMemoryCharge& operator=(FilterMemoryCharge&& other) noexcept;
  ~FilterMemoryCharge() { ReleaseAll(); }

  [[nodiscard]] bool Reserve(size_t bytes) noexcept;
  void Release(size_t bytes) noexcept;
  void ReleaseAll() noexcept;
  [[nodiscard]] size_t TransferTo(FilterMemoryCharge& dst,
                                  size_t bytes) noexcept;
  // Creates a zero-held sibling bound to the same `grant_` and `alive_` anchor
  // without dereferencing `grant_`.
  [[nodiscard]] FilterMemoryCharge SpawnChild(
      bool allow_auto_grow) const noexcept;
  [[nodiscard]] size_t HeldBytes() const noexcept { return held_bytes_; }
  [[nodiscard]] QueryMemoryGrant* Grant() const noexcept { return grant_; }
  [[nodiscard]] bool AllowAutoGrow() const noexcept { return allow_auto_grow_; }

 private:
  QueryMemoryGrant* grant_{nullptr};
  std::weak_ptr<const QueryMemoryGrant::LifetimeAnchor> alive_;
  ProcessMemoryCharge global_{MemoryPoolKind::kQuery};
  size_t held_bytes_{0};
  bool allow_auto_grow_{true};
};

}  // namespace runtime_filter_detail

enum class RuntimeFilterKind : uint8_t {
  kExactSet,
  kMinMax,
  kBloom,
  kRejectAll,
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
  [[nodiscard]] virtual bool Reject(int64_t key) const = 0;
  [[nodiscard]] virtual size_t DistinctKeys() const = 0;
  [[nodiscard]] virtual size_t MemoryBytes() const = 0;
};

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
  [[nodiscard]] size_t MemoryBytes() const override;
  [[nodiscard]] const std::vector<int64_t>& Keys() const { return keys_; }
  [[nodiscard]] bool HasHashTable() const noexcept { return !table_.empty(); }
  [[nodiscard]] const int64_t* KeysData() const noexcept {
    return keys_.data();
  }
  [[nodiscard]] const uint32_t* TableData() const noexcept {
    return table_.data();
  }
  [[nodiscard]] uint64_t TableMask() const noexcept { return table_mask_; }
  [[nodiscard]] int64_t Min() const {
    return keys_.empty() ? 0 : keys_.front();
  }
  [[nodiscard]] int64_t Max() const { return keys_.empty() ? 0 : keys_.back(); }

 private:
  std::vector<int64_t> keys_;
  std::vector<uint32_t> table_;
  uint64_t table_mask_{0};
};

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

class BloomRuntimeFilter final : public RuntimeFilter {
 public:
  BloomRuntimeFilter(std::vector<uint64_t> bits, size_t bit_count,
                     size_t distinct_keys, size_t nominal_bit_count = 0);
  BloomRuntimeFilter(std::span<const uint64_t> borrowed_bits, size_t bit_count,
                     size_t distinct_keys, size_t nominal_bit_count = 0);

  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kBloom;
  }
  [[nodiscard]] bool Reject(int64_t key) const override;
  [[nodiscard]] size_t DistinctKeys() const override { return distinct_keys_; }
  [[nodiscard]] size_t MemoryBytes() const override;
  [[nodiscard]] size_t BitCount() const { return bit_count_; }
  [[nodiscard]] std::span<const uint64_t> Words() const noexcept {
    return bits_view_;
  }
  [[nodiscard]] bool disabled() const { return disabled_; }

  static constexpr unsigned kHashProbes = 2;
  static uint64_t Hash(int64_t key, unsigned probe);
  static size_t BitsForKeys(size_t distinct_keys);

 private:
  void ValidateOrDisable(bool clear_owned);

  std::vector<uint64_t> bits_;
  std::span<const uint64_t> bits_view_;
  size_t bit_count_;
  size_t distinct_keys_;
  size_t nominal_bit_count_{0};
  size_t mask_{0};
  bool disabled_{false};
};

// Register-blocked (64-bit word, 3 probes) or cache-line split-block (512-bit,
// 8 probes across 8 uint64_t words) Bloom filter with optional
// QueryMemoryGrant accounting, worker-wise MergeOr, and saturation disable.
class BlockedBloomRuntimeFilter final : public RuntimeFilter {
 public:
  static constexpr size_t kSplitBlockWords = 8;
  static constexpr size_t kSplitBlockBytes =
      kSplitBlockWords * sizeof(uint64_t);
  static constexpr double kDefaultMaxPublishFpr = 0.5;

  BlockedBloomRuntimeFilter(std::vector<uint64_t> blocks, size_t distinct_keys);

  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kBloom;
  }
  [[nodiscard]] bool Reject(int64_t key) const override;
  [[nodiscard]] bool RejectHash(uint64_t hash) const noexcept;
  [[nodiscard]] size_t DistinctKeys() const override { return distinct_keys_; }
  [[nodiscard]] size_t MemoryBytes() const override;
  [[nodiscard]] size_t ChargedBytes() const noexcept {
    return charge_.HeldBytes();
  }
  [[nodiscard]] std::span<const uint64_t> Blocks() const noexcept {
    return blocks_;
  }
  [[nodiscard]] std::span<uint64_t> MutableBlocks() noexcept {
    return disabled_ ? std::span<uint64_t>{} : std::span<uint64_t>{blocks_};
  }
  [[nodiscard]] uint64_t BlockMask() const noexcept { return block_mask_; }
  [[nodiscard]] bool IsSplitBlock() const noexcept { return split_block_; }
  [[nodiscard]] bool disabled() const noexcept { return disabled_; }

  void Insert(int64_t key) noexcept { InsertHash(MixKey(key)); }
  void InsertHash(uint64_t hash) noexcept;
  // Inserts a pre-hashed key into `blocks` without mutating metadata so
  // callers owning disjoint block/word ranges can populate in parallel without
  // atomics and then call `AddDistinctKeys` once after joining.
  static void InsertHashIntoBlocks(uint64_t* blocks, uint64_t block_mask,
                                   bool split_block, uint64_t hash) noexcept {
    const size_t block_idx = static_cast<size_t>((hash >> 32U) & block_mask);
    if (split_block) {
      SplitBlockBloomInsert(blocks + (block_idx * kSplitBlockWords),
                            static_cast<uint32_t>(hash));
    } else {
      blocks[block_idx] |= WordMask(hash);
    }
  }
  void AddDistinctKeys(size_t count) noexcept;
  void Disable() noexcept { DisableAndRelease(); }
  // Bitwise-OR merges `other` into `*this`. If `other` is disabled or has a
  // different layout/size, `*this` is disabled and returns false so no false
  // negatives can be introduced.
  [[nodiscard]] bool MergeOr(const BlockedBloomRuntimeFilter& other) noexcept;
  // Empirical FPR estimated from bit fill fraction (`p^8` for split-block,
  // `p^3` for 64-bit word-blocked), returning 1.0 when disabled or empty.
  [[nodiscard]] double EstimatedFalsePositiveRate() const noexcept;
  // Returns true iff the filter is enabled and `EstimatedFalsePositiveRate()
  // <= max_fpr`. Otherwise disables the filter, releases its buffer and grant
  // reservation, and returns false (caller must not publish it).
  [[nodiscard]] bool FinalizeOrDisable(
      double max_fpr = kDefaultMaxPublishFpr) noexcept;
  // Same as `FinalizeOrDisable`, using a caller-computed popcount over
  // `Blocks()` so parallel striped builders/mergers avoid an extra scan.
  [[nodiscard]] bool FinalizeWithSetBitsOrDisable(
      size_t set_bits, double max_fpr = kDefaultMaxPublishFpr) noexcept;

  static uint64_t MixKey(int64_t key) noexcept {
    return SplitMix64Finalizer(static_cast<uint64_t>(key));
  }
  // Canonical hash for IEEE-754 DOUBLE join keys: folds -0.0 to +0.0 and
  // returns std::nullopt for NaN (which never matches under SQL `=`).
  [[nodiscard]] static std::optional<uint64_t> HashDoubleKey(
      double value) noexcept;
  // Canonical K14 64-bit hash for BYTES / VARCHAR (`HashBytes64`, or
  // `HashBytes64AsciiCi` with SWAR ASCII case folding matching
  // `FoldCaseForCollation` when `case_insensitive` is true).
  [[nodiscard]] static uint64_t HashBytesKey(
      std::string_view bytes, bool case_insensitive = false) noexcept;
  static uint64_t WordMask(uint64_t z) noexcept {
    return (uint64_t{1} << (z & 63U)) | (uint64_t{1} << ((z >> 6U) & 63U)) |
           (uint64_t{1} << ((z >> 12U) & 63U));
  }
  static size_t WordsForKeys(size_t distinct_keys);
  [[nodiscard]] static size_t BoundedBytesForKeys(
      size_t expected_keys, size_t max_bytes, bool split_block = true) noexcept;
  [[nodiscard]] static std::unique_ptr<BlockedBloomRuntimeFilter> BuildFromKeys(
      std::span<const int64_t> keys, size_t distinct_keys);
  // Allocates a power-of-two-block filter bounded by `max_bytes` and charged
  // against `grant` (or `ProcessMemoryBudget::Global()` kQuery when `grant` is
  // null). Returns nullptr if `max_bytes` cannot hold a single block or if the
  // reservation/allocation fails.
  [[nodiscard]] static std::unique_ptr<BlockedBloomRuntimeFilter>
  CreateBudgeted(size_t expected_keys, size_t max_bytes,
                 QueryMemoryGrant* grant = nullptr, bool split_block = true,
                 bool allow_auto_grow = true);
  // Same as `CreateBudgeted`, charging against a pre-bound `FilterMemoryCharge`
  // (e.g. from `SpawnChild`) without dereferencing `QueryMemoryGrant*` outside
  // its lifetime anchor.
  [[nodiscard]] static std::unique_ptr<BlockedBloomRuntimeFilter>
  CreateBudgetedWithCharge(size_t expected_keys, size_t max_bytes,
                           runtime_filter_detail::FilterMemoryCharge charge,
                           bool split_block = true);

 private:
  BlockedBloomRuntimeFilter(std::vector<uint64_t> blocks, size_t distinct_keys,
                            bool split_block,
                            runtime_filter_detail::FilterMemoryCharge charge);
  void DisableAndRelease() noexcept;

  // Declared before `blocks_` so destruction frees heap memory before releasing
  // the memory reservation.
  runtime_filter_detail::FilterMemoryCharge charge_;
  std::vector<uint64_t> blocks_;
  uint64_t block_mask_{0};
  size_t distinct_keys_{0};
  bool split_block_{false};
  bool disabled_{false};
};

class RejectAllRuntimeFilter final : public RuntimeFilter {
 public:
  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kRejectAll;
  }
  [[nodiscard]] bool Reject([[maybe_unused]] int64_t key) const override {
    return true;
  }
  [[nodiscard]] size_t DistinctKeys() const override { return 0; }
  [[nodiscard]] size_t MemoryBytes() const override { return sizeof(*this); }
};

// Thread-safe immutable conjunctive (AND) filter group with optional RPT+
// dynamic probe-sample selectivity bypass.
class
    RuntimeFilterGroup final {  // NOLINT(clang-analyzer-optin.performance.Padding)
 public:
  static constexpr uint64_t kMaxDenseSpan = 134'217'728ULL;
  enum class AdaptiveMode : uint8_t {
    kDisabled = 0,
    kSampling = 1,
    kActive = 2,
    kBypassed = 3,
  };

  RuntimeFilterGroup() = default;
  explicit RuntimeFilterGroup(
      std::vector<std::unique_ptr<RuntimeFilter>> parts,
      const std::vector<int64_t>* sorted_distinct_keys = nullptr);
  RuntimeFilterGroup(std::vector<std::unique_ptr<RuntimeFilter>> parts,
                     std::vector<uint64_t> prebuilt_dense_bits, int64_t lo,
                     int64_t hi,
                     runtime_filter_detail::FilterMemoryCharge dense_charge =
                         runtime_filter_detail::FilterMemoryCharge{});
  ~RuntimeFilterGroup();
  RuntimeFilterGroup(const RuntimeFilterGroup&) = delete;
  RuntimeFilterGroup& operator=(const RuntimeFilterGroup&) = delete;
  RuntimeFilterGroup(RuntimeFilterGroup&&) = delete;
  RuntimeFilterGroup& operator=(RuntimeFilterGroup&&) = delete;

  [[nodiscard]] bool empty() const {
    return parts_.empty() && !has_string_filter_;
  }
  void EnableDynamicBypass(uint32_t sample_window = 2048,
                           double max_useful_pass_rate = 0.80) const noexcept;
  [[nodiscard]] bool IsDynamicallyBypassed() const noexcept {
    return adaptive_mode_.load(std::memory_order_relaxed) ==
           static_cast<uint8_t>(AdaptiveMode::kBypassed);
  }
  [[nodiscard]] uint64_t DynamicBypassSavedProbes() const noexcept;
  [[nodiscard]] double ObservedPassRate() const noexcept;
  // Counts `n` rows skipped before FilterBatch (e.g. block-level all-NULL or
  // RejectRange pruning) in the adaptive sample window. Does not update
  // RejectedRows(); callers pair it with RecordRejected(n).
  void RecordSampleRejectedBatch(uint64_t n) const noexcept {
    if (n == 0 || adaptive_mode_.load(std::memory_order_acquire) !=
                      Mode(AdaptiveMode::kSampling)) {
      return;
    }
    RecordSampleRejectedBatchSlow(n);
  }

  [[nodiscard]] bool Reject(int64_t key) const noexcept {
    if (reject_all_) [[unlikely]] {
      return true;
    }
    const uint8_t amode = adaptive_mode_.load(std::memory_order_acquire);
    if (amode == Mode(AdaptiveMode::kBypassed)) {
      RecordBypassSavedProbe();
      return false;
    }
    bool rejected = false;
    if (has_bounds_ && (key < lo_ || key > hi_)) {
      rejected = true;
    } else if (has_dense_bits_) {
      const auto off = static_cast<uint64_t>(key) - static_cast<uint64_t>(lo_);
      rejected = (dense_bits_[off >> 6] & (uint64_t{1} << (off & 63))) == 0;
    } else if (blocked_bloom_only_) {
      const uint64_t z = BlockedBloomRuntimeFilter::MixKey(key);
      const uint64_t m = BlockedBloomRuntimeFilter::WordMask(z);
      rejected =
          (blocked_bloom_words_[(z >> 32U) & blocked_bloom_mask_] & m) != m;
    } else {
      for (const auto& part : parts_) {
        if (part->Reject(key)) {
          rejected = true;
          break;
        }
      }
    }
    if (amode == Mode(AdaptiveMode::kSampling)) [[unlikely]] {
      RecordSampleOutcome(rejected);
    }
    return rejected;
  }

  // Batch-evaluate the filter over `n` rows (`first == true` initializes
  // `out_sel` from `0..n-1`; `first == false` filters `out_sel` in place).
  // Hoists adaptive mode and filter pointers out of the per-row loop.
  void FilterBatch(const int64_t* __restrict keys,
                   const uint8_t* __restrict nulls, size_t n, bool first,
                   std::vector<uint32_t>* out_sel) const noexcept {
    if (reject_all_) [[unlikely]] {
      out_sel->clear();
      return;
    }
    const uint8_t amode = adaptive_mode_.load(std::memory_order_acquire);
    auto write_first = [&](auto&& eval_row) noexcept {
      if (n == 0) {
        out_sel->clear();
        return;
      }
      constexpr size_t kChunk = 1024;
      std::array<uint32_t, kChunk> buf;
      if (n <= kChunk) {
        size_t out_n = 0;
        for (size_t i = 0; i < n; ++i) {
          buf[out_n] = static_cast<uint32_t>(i);
          out_n += static_cast<size_t>(eval_row(i));
        }
        out_sel->assign(buf.data(), buf.data() + out_n);
        return;
      }
      out_sel->clear();
      for (size_t base = 0; base < n; base += kChunk) {
        const size_t take = std::min(kChunk, n - base);
        size_t out_n = 0;
        for (size_t i = 0; i < take; ++i) {
          const size_t idx = base + i;
          buf[out_n] = static_cast<uint32_t>(idx);
          out_n += static_cast<size_t>(eval_row(idx));
        }
        if (out_n != 0) {
          out_sel->insert(out_sel->end(), buf.data(), buf.data() + out_n);
        }
      }
    };
    auto compact_sel = [&](auto&& eval_row) noexcept {
      const size_t in_n = out_sel->size();
      if (in_n == 0) {
        return;
      }
      uint32_t* dst = out_sel->data();
      size_t out_n = 0;
      for (size_t i = 0; i < in_n; ++i) {
        const uint32_t r = dst[i];
        dst[out_n] = r;
        out_n += static_cast<size_t>(eval_row(r));
      }
      out_sel->resize(out_n);
    };
    auto run_branchless = [&](auto&& keep_key) noexcept {
      if (first) {
        if (nulls == nullptr) {
          write_first([&](size_t r) noexcept { return keep_key(keys[r]); });
        } else {
          write_first([&](size_t r) noexcept {
            return static_cast<size_t>(nulls[r] == 0U) & keep_key(keys[r]);
          });
        }
      } else {
        if (nulls == nullptr) {
          compact_sel([&](size_t r) noexcept { return keep_key(keys[r]); });
        } else {
          compact_sel([&](size_t r) noexcept {
            return static_cast<size_t>(nulls[r] == 0U) & keep_key(keys[r]);
          });
        }
      }
    };
    if (amode == Mode(AdaptiveMode::kBypassed)) {
      const size_t cnt = first ? n : out_sel->size();
      adaptive_bypass_saved_.fetch_add(cnt, std::memory_order_relaxed);
      if (first) {
        if (nulls == nullptr) {
          out_sel->resize(n);
          uint32_t* dst = out_sel->data();
          for (size_t i = 0; i < n; ++i) {
            dst[i] = static_cast<uint32_t>(i);
          }
        } else {
          write_first([nulls](size_t r) noexcept { return nulls[r] == 0U; });
        }
      } else if (nulls != nullptr) {
        compact_sel([nulls](size_t r) noexcept { return nulls[r] == 0U; });
      }
      return;
    }
    auto run_loop = [&](auto&& keep_key) noexcept {
      if (first) {
        out_sel->clear();
        if (nulls == nullptr) {
          for (size_t i = 0; i < n; ++i) {
            if (keep_key(keys[i])) {
              out_sel->push_back(static_cast<uint32_t>(i));
            }
          }
        } else {
          for (size_t i = 0; i < n; ++i) {
            if (nulls[i] == 0U && keep_key(keys[i])) {
              out_sel->push_back(static_cast<uint32_t>(i));
            }
          }
        }
      } else {
        size_t out_n = 0;
        if (nulls == nullptr) {
          for (const uint32_t r : *out_sel) {
            if (keep_key(keys[r])) {
              (*out_sel)[out_n++] = r;
            }
          }
        } else {
          for (const uint32_t r : *out_sel) {
            if (nulls[r] == 0U && keep_key(keys[r])) {
              (*out_sel)[out_n++] = r;
            }
          }
        }
        out_sel->resize(out_n);
      }
    };
    if (amode == Mode(AdaptiveMode::kSampling)) [[unlikely]] {
      run_loop([this](int64_t k) noexcept { return !Reject(k); });
      return;
    }
    const bool bounds = has_bounds_;
    const int64_t lo = lo_;
    const int64_t hi = hi_;
    if (bounds && lo > hi) [[unlikely]] {
      out_sel->clear();
      return;
    }
    if (has_dense_bits_) {
      const uint64_t lo_u = static_cast<uint64_t>(lo);
      const uint64_t span = static_cast<uint64_t>(hi) - lo_u;
      if (bounds && !dense_bits_.empty() && (span >> 6) < dense_bits_.size())
          [[likely]] {
        const uint64_t* __restrict bits = dense_bits_.data();
        run_branchless([lo_u, span, bits](int64_t k) noexcept {
          const uint64_t off = static_cast<uint64_t>(k) - lo_u;
          const bool in_range = off <= span;
          const uint64_t word = bits[in_range ? (off >> 6) : 0];
          return static_cast<size_t>(in_range) &
                 static_cast<size_t>((word >> (off & 63U)) & 1ULL);
        });
        return;
      }
      run_loop([this, bounds, lo, hi](int64_t k) noexcept {
        if (bounds && (k < lo || k > hi)) {
          return false;
        }
        for (const auto& part : parts_) {
          if (part->Reject(k)) {
            return false;
          }
        }
        return true;
      });
      return;
    }
    if (exact_set_only_ != nullptr) {
      const int64_t* __restrict ek = exact_set_only_->KeysData();
      const uint32_t* __restrict et = exact_set_only_->TableData();
      const uint64_t emask = exact_set_only_->TableMask();
      run_loop([bounds, lo, hi, ek, et, emask](int64_t k) noexcept {
        if (bounds && (k < lo || k > hi)) {
          return false;
        }
        size_t slot = SplitMix64Finalizer(static_cast<uint64_t>(k)) & emask;
        while (const uint32_t idx = et[slot]) {
          if (ek[idx - 1] == k) {
            return true;
          }
          slot = (slot + 1) & emask;
        }
        return false;
      });
      return;
    }
    if (blocked_bloom_only_ && blocked_bloom_words_ != nullptr) {
      const uint64_t* __restrict words = blocked_bloom_words_;
      const uint64_t mask = blocked_bloom_mask_;
      if (bounds) {
        const uint64_t lo_u = static_cast<uint64_t>(lo);
        const uint64_t span = static_cast<uint64_t>(hi) - lo_u;
        run_branchless([lo_u, span, words, mask](int64_t k) noexcept {
          const bool in_range = (static_cast<uint64_t>(k) - lo_u) <= span;
          const uint64_t z = BlockedBloomRuntimeFilter::MixKey(k);
          const uint64_t m = BlockedBloomRuntimeFilter::WordMask(z);
          const uint64_t w = words[in_range ? ((z >> 32U) & mask) : 0];
          return static_cast<size_t>(in_range) &
                 static_cast<size_t>((w & m) == m);
        });
      } else {
        run_branchless([words, mask](int64_t k) noexcept {
          const uint64_t z = BlockedBloomRuntimeFilter::MixKey(k);
          const uint64_t m = BlockedBloomRuntimeFilter::WordMask(z);
          return static_cast<size_t>((words[(z >> 32U) & mask] & m) == m);
        });
      }
      return;
    }
    run_loop([this, bounds, lo, hi](int64_t k) noexcept {
      if (bounds && (k < lo || k > hi)) {
        return false;
      }
      for (const auto& part : parts_) {
        if (part->Reject(k)) {
          return false;
        }
      }
      return true;
    });
  }
  [[nodiscard]] bool RejectRange(int64_t min_key,
                                 int64_t max_key) const noexcept;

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
  [[nodiscard]] const std::vector<int64_t>* ExactKeys() const {
    return exact_keys_;
  }
  [[nodiscard]] size_t PartCount() const { return parts_.size(); }
  [[nodiscard]] bool Has(RuntimeFilterKind kind) const;
  [[nodiscard]] bool RejectsAll() const { return reject_all_; }
  [[nodiscard]] bool HasStringFilter() const noexcept {
    return has_string_filter_;
  }
  [[nodiscard]] bool StringCaseInsensitive() const noexcept {
    return string_case_insensitive_;
  }
  [[nodiscard]] static std::shared_ptr<const RuntimeFilterGroup>
  FromBlockedBloomString(std::unique_ptr<BlockedBloomRuntimeFilter> bloom,
                         bool case_insensitive, size_t distinct_keys);
  [[nodiscard]] bool RejectString(std::string_view key) const noexcept;
  [[nodiscard]] std::span<const uint64_t> StringBlockedBloomWords()
      const noexcept {
    return string_blocked_bloom_ != nullptr ? string_blocked_bloom_->Blocks()
                                            : std::span<const uint64_t>{};
  }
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
    if (auto* sink = telemetry_rejected_ptr_.load(std::memory_order_acquire);
        sink != nullptr) [[unlikely]] {
      SyncTelemetryRejectedSink(sink, after);
    }
  }
  [[nodiscard]] uint64_t RejectedRows() const noexcept {
    return rejected_rows_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t DistinctKeys() const;
  [[nodiscard]] size_t MemoryBytes() const;
  [[nodiscard]] std::string Describe() const;

 private:
  friend class StringRuntimeFilterBuilder;
  friend void RecordRuntimeFilterPushdown(
      std::string table_name, std::vector<slot_t> columns, bool is_string,
      bool is_composite,
      const std::shared_ptr<const RuntimeFilterGroup>& group);

  void AnalyzeParts(bool collect_bloom, bool update_bounds);
  void IntersectBounds(int64_t lo, int64_t hi) noexcept;
  static void SyncTelemetryRejectedSink(std::atomic<uint64_t>* sink,
                                        uint64_t after) noexcept;

  static constexpr size_t kThreadSampleSlots = 16;
  static constexpr uint32_t kSampleFlushBatch = 64;
  struct ThreadSampleSlot {
    uint64_t group_id{0};
    uint32_t probed{0};
    uint32_t passed{0};
    uint32_t next_flush{kSampleFlushBatch};
  };
  static constexpr size_t kThreadBypassSlots = 4;
  static constexpr uint64_t kBypassFlushMask = 4095ULL;
  struct ThreadBypassSlot {
    uint64_t group_id{0};
    uint64_t pending{0};
  };
  static constexpr uint8_t Mode(AdaptiveMode m) noexcept {
    return static_cast<uint8_t>(m);
  }
  template <typename Slot, size_t N>
  static std::array<Slot, N>& ThreadSlots() noexcept {
    thread_local std::array<Slot, N> slots{};
    return slots;
  }
  template <typename Slot, size_t N>
  const Slot* ActiveSlot() const noexcept {
    const uint64_t gid = bypass_group_id_.load(std::memory_order_acquire);
    if (gid == 0) {
      return nullptr;
    }
    const auto& slot = ThreadSlots<Slot, N>()[gid & (N - 1)];
    return slot.group_id == gid ? &slot : nullptr;
  }
  void RecordSampleOutcome(bool rejected) const noexcept {
    const uint64_t gid = bypass_group_id_.load(std::memory_order_acquire);
    if (gid == 0) [[unlikely]] {
      return;
    }
    auto& slot =
        ThreadSlots<ThreadSampleSlot,
                    kThreadSampleSlots>()[gid & (kThreadSampleSlots - 1)];
    if (slot.group_id != gid) [[unlikely]] {
      InitSampleSlot(slot, gid);
    }
    ++slot.probed;
    if (!rejected) {
      ++slot.passed;
    }
    if (slot.probed >= slot.next_flush) [[unlikely]] {
      FlushSampleSlot(slot);
    }
  }
  void InitSampleSlot(ThreadSampleSlot& slot, uint64_t gid) const noexcept;
  void FlushSampleSlot(ThreadSampleSlot& slot) const noexcept;
  void FlushSampleDelta(uint64_t dp, uint64_t dpass,
                        ThreadSampleSlot& slot) const noexcept;
  void RecordSampleRejectedBatchSlow(uint64_t n) const noexcept;
  void RecordBypassSavedProbe() const noexcept {
    const uint64_t gid = bypass_group_id_.load(std::memory_order_acquire);
    if (gid == 0) [[unlikely]] {
      return;
    }
    auto& slot =
        ThreadSlots<ThreadBypassSlot,
                    kThreadBypassSlots>()[gid & (kThreadBypassSlots - 1)];
    slot.pending = (slot.group_id == gid) ? (slot.pending + 1) : 1;
    slot.group_id = gid;
    if ((slot.pending & kBypassFlushMask) == 0) [[unlikely]] {
      adaptive_bypass_saved_.fetch_add(slot.pending, std::memory_order_relaxed);
      slot.pending = 0;
    }
  }

  std::vector<std::unique_ptr<RuntimeFilter>> parts_;
  // Declared before `dense_bits_` so destruction frees memory before release.
  runtime_filter_detail::FilterMemoryCharge dense_charge_;
  std::vector<uint64_t> dense_bits_;
  const std::vector<int64_t>* exact_keys_{nullptr};
  const ExactSetRuntimeFilter* exact_set_only_{nullptr};
  const uint64_t* blocked_bloom_words_{nullptr};
  uint64_t blocked_bloom_mask_{0};
  int64_t lo_{0};
  int64_t hi_{0};
  bool has_bounds_{false};
  bool has_dense_bits_{false};
  bool blocked_bloom_only_{false};
  bool reject_all_{false};
  bool has_string_filter_{false};
  bool string_case_insensitive_{false};
  bool string_use_bloom_{false};
  // Declared before `string_exact_` and `string_bloom_bits_` so destruction
  // frees heap memory before releasing the reservation.
  runtime_filter_detail::FilterMemoryCharge string_charge_;
  std::unordered_set<std::string> string_exact_;
  std::vector<uint64_t> string_bloom_bits_;
  size_t string_bloom_mask_{0};
  std::unique_ptr<BlockedBloomRuntimeFilter> string_blocked_bloom_;
  size_t string_distinct_keys_{0};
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

// Budget and Bloom-demotion settings shared by INT64 and string/composite
// runtime-filter builders.
struct RuntimeFilterBudgetConfig {
  QueryMemoryGrant* grant{nullptr};
  size_t bloom_max_bytes{0};
  size_t expected_keys{0};
  size_t max_tracked_bytes{0};
  bool allow_auto_grow{true};
};

class StringRuntimeFilterBuilder {
 public:
  static constexpr size_t kMaxExactStringKeys = 4096;
  static constexpr size_t kMaxTrackedStringKeys = 65536;

  explicit StringRuntimeFilterBuilder(bool case_insensitive = false)
      : case_insensitive_(case_insensitive) {}
  StringRuntimeFilterBuilder(bool case_insensitive,
                             RuntimeFilterBudgetConfig budget) noexcept;
  StringRuntimeFilterBuilder(const StringRuntimeFilterBuilder&) = delete;
  StringRuntimeFilterBuilder& operator=(const StringRuntimeFilterBuilder&) =
      delete;
  StringRuntimeFilterBuilder(StringRuntimeFilterBuilder&& other) noexcept;
  StringRuntimeFilterBuilder& operator=(
      StringRuntimeFilterBuilder&& other) noexcept;
  ~StringRuntimeFilterBuilder() noexcept;

  void Observe(std::string_view key) noexcept;
  void ObserveNull() noexcept;
  [[nodiscard]] bool overflowed() const noexcept { return overflowed_; }
  [[nodiscard]] bool HasBloom() const noexcept { return bloom_ != nullptr; }
  [[nodiscard]] size_t DistinctKeys() const noexcept { return keys_.size(); }
  [[nodiscard]] size_t ChargedBytes() const noexcept {
    return charge_.HeldBytes() +
           (bloom_ != nullptr ? bloom_->ChargedBytes() : 0);
  }
  // For budgeted or Bloom-backed builders, consumes internal buffered
  // keys/Bloom (subsequent calls on a non-empty builder return nullptr).
  // Unbudgeted builders without a Bloom filter remain reusable across calls.
  [[nodiscard]] std::shared_ptr<const RuntimeFilterGroup> Build(
      bool allow_reject_all = false);

 private:
  void DemoteToBloomOrDrop(std::string_view pending) noexcept;
  void ReleaseExactKeys() noexcept;

  // Declared before `keys_` and `bloom_` so destruction frees heap memory
  // before releasing the reservation.
  runtime_filter_detail::FilterMemoryCharge charge_{};
  size_t bloom_max_bytes_{0};
  size_t expected_keys_{0};
  size_t max_tracked_bytes_{0};
  bool case_insensitive_{false};
  bool saw_null_{false};
  bool overflowed_{false};
  bool budget_configured_{false};
  bool consumed_{false};
  size_t observations_{0};
  std::unordered_set<std::string> keys_;
  std::unique_ptr<BlockedBloomRuntimeFilter> bloom_;
};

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
    bool is_composite, const std::shared_ptr<const RuntimeFilterGroup>& group);
[[nodiscard]] std::vector<RuntimeFilterPushdownRecord>
GetRuntimeFilterPushdownTelemetry();
void ResetRuntimeFilterPushdownTelemetry();
void DisableRuntimeFilterPushdownTelemetry();

template <typename UInt>
inline void AppendTupleKeyLe(std::string* buf, UInt v) {
  std::array<char, sizeof(UInt)> b{};
  for (size_t i = 0; i < sizeof(UInt); ++i) {
    b[i] = static_cast<char>((v >> (i * 8)) & 0xFFU);
  }
  buf->append(b.data(), b.size());
}

inline void AppendTupleKeyInt64(std::string* buf, int64_t v) {
  AppendTupleKeyLe(buf, static_cast<uint64_t>(v));
}

inline void AppendTupleKeyString(std::string* buf, std::string_view s,
                                 bool case_insensitive) {
  AppendTupleKeyLe(buf, static_cast<uint32_t>(s.size()));
  const size_t base = buf->size();
  buf->append(s);
  if (case_insensitive) {
    for (size_t i = base; i < buf->size(); ++i) {
      char& c = (*buf)[i];
      if (c >= 'A' && c <= 'Z') {
        c = static_cast<char>(c + ('a' - 'A'));
      }
    }
  }
}

// Ingests build-side INT64 keys under a QueryMemoryGrant (or
// ProcessMemoryBudget when grant is null): ExactSet for small domains, MinMax +
// BlockedBloom for medium/large, budgeted BlockedBloom demotion (or MinMax if
// bloom_max_bytes == 0 / budget exhausted / allocation failure) on overflow,
// RejectAll if empty.
class RuntimeFilterBuilder {
 public:
  static constexpr size_t kMaxExactKeys = 4096;
  static constexpr size_t kDefaultJoinTrackedKeys = 1'048'576;
  static constexpr size_t kMaxTrackedKeys = 2000000;
  static constexpr size_t kMaxJoinTrackedKeys = 16000000;
  static constexpr size_t kMinJoinBloomBytes = size_t{256} << 10;
  static constexpr size_t kMaxJoinBloomBytes = size_t{16} << 20;

  explicit RuntimeFilterBuilder(size_t max_tracked_keys = kMaxTrackedKeys)
      : max_tracked_keys_(max_tracked_keys) {}
  RuntimeFilterBuilder(size_t max_tracked_keys,
                       RuntimeFilterBudgetConfig budget) noexcept;
  RuntimeFilterBuilder(const RuntimeFilterBuilder&) = delete;
  RuntimeFilterBuilder& operator=(const RuntimeFilterBuilder&) = delete;
  RuntimeFilterBuilder(RuntimeFilterBuilder&& other) noexcept;
  RuntimeFilterBuilder& operator=(RuntimeFilterBuilder&& other) noexcept;
  ~RuntimeFilterBuilder() noexcept;

  void Observe(int64_t key) noexcept;
  void Observe(std::span<const int64_t> keys) noexcept;
  void Reserve(size_t count) noexcept;
  void ObserveNull() noexcept;
  [[nodiscard]] size_t DistinctKeys() const noexcept { return keys_.size(); }
  [[nodiscard]] size_t Observations() const noexcept { return observations_; }
  [[nodiscard]] size_t ChargedBytes() const noexcept {
    return charge_.HeldBytes() +
           (bloom_ != nullptr ? bloom_->ChargedBytes() : 0);
  }
  [[nodiscard]] bool saw_null() const noexcept { return saw_null_; }
  [[nodiscard]] bool empty() const noexcept { return observations_ == 0; }
  [[nodiscard]] bool overflowed() const noexcept { return overflowed_; }
  [[nodiscard]] bool HasBloom() const noexcept { return bloom_ != nullptr; }

  // For budgeted or Bloom-backed builders, consumes internal buffered
  // keys/Bloom (subsequent calls on a non-empty builder return a sound MinMax
  // fallback, or nullptr on allocation failure). Unbudgeted builders without a
  // Bloom filter remain reusable across repeated calls.
  [[nodiscard]] std::shared_ptr<const RuntimeFilterGroup> Build(
      bool allow_reject_all = false, size_t max_exact_keys = kMaxExactKeys);
  [[nodiscard]] static bool CanUseDenseBitmap(int64_t lo, int64_t hi,
                                              size_t key_count,
                                              size_t* words_out) noexcept;
  [[nodiscard]] static std::shared_ptr<const RuntimeFilterGroup> FromKeys(
      const std::vector<int64_t>& keys, size_t max_exact_keys = kMaxExactKeys);

 private:
  [[nodiscard]] size_t KeyCapacityLimit() const noexcept;
  [[nodiscard]] bool TryGrowKeys(size_t want, size_t cap_limit) noexcept;
  void ReleaseKeys() noexcept;
  void DemoteToBloomOrMinMax(std::span<const int64_t> pending) noexcept;
  [[nodiscard]] std::shared_ptr<const RuntimeFilterGroup> MakeFallbackMinMax()
      const noexcept;

  // Declared before `keys_` and `bloom_` so destruction frees heap memory
  // before releasing the reservation.
  runtime_filter_detail::FilterMemoryCharge charge_{};
  size_t max_tracked_keys_{kMaxTrackedKeys};
  size_t max_tracked_bytes_{0};
  size_t bloom_max_bytes_{0};
  size_t expected_keys_{0};
  size_t compacted_floor_{0};
  std::vector<int64_t> keys_;
  std::unique_ptr<BlockedBloomRuntimeFilter> bloom_;
  size_t observations_{0};
  bool saw_null_{false};
  bool overflowed_{false};
  bool has_key_{false};
  bool budget_configured_{false};
  bool consumed_{false};
  int64_t lo_{0};
  int64_t hi_{0};
};

// Filter bound to one scanned INT64/DATE column.
struct ScanRuntimeFilter {
  std::shared_ptr<const RuntimeFilterGroup> group{};
  slot_t column{0};
  ValueType type{ValueType::kInt64};
  std::vector<ScanRuntimeFilter> extra{};

  [[nodiscard]] bool enabled() const {
    return group != nullptr && !group->empty();
  }
  [[nodiscard]] bool Reject(int64_t key) const {
    return enabled() && group->Reject(key);
  }
  [[nodiscard]] bool Reject(int8_t value_type, bool is_null,
                            int64_t key) const {
    return enabled() && (is_null || (value_type == static_cast<int8_t>(type) &&
                                     group->Reject(key)));
  }
};

struct VarcharRuntimeFilterEntry {
  std::shared_ptr<const RuntimeFilterGroup> group{};
  slot_t table_col{0};
  slot_t output_col{0};
};

struct CompositeRuntimeFilterEntry {
  std::shared_ptr<const RuntimeFilterGroup> group{};
  std::vector<slot_t> table_cols{};
  std::vector<slot_t> output_cols{};
  std::vector<ValueType> types{};
  std::vector<bool> case_insensitive{};
};

}  // namespace tinylamb

#endif  // TINYLAMB_COMMON_RUNTIME_FILTER_HPP
