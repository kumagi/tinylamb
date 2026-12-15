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

// 64-bit register-blocked Bloom filter: all 3 probe bits live in one word.
class BlockedBloomRuntimeFilter final : public RuntimeFilter {
 public:
  BlockedBloomRuntimeFilter(std::vector<uint64_t> blocks, size_t distinct_keys);

  [[nodiscard]] RuntimeFilterKind Kind() const override {
    return RuntimeFilterKind::kBloom;
  }
  [[nodiscard]] bool Reject(int64_t key) const override;
  [[nodiscard]] size_t DistinctKeys() const override { return distinct_keys_; }
  [[nodiscard]] size_t MemoryBytes() const override;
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
  [[nodiscard]] size_t MemoryBytes() const override;
  [[nodiscard]] const DynamicFlatFilter* RawFilter() const noexcept {
    return dff_.get();
  }

 private:
  std::shared_ptr<const DynamicFlatFilter> dff_;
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
class RuntimeFilterGroup final {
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
                     int64_t hi);
  ~RuntimeFilterGroup();
  RuntimeFilterGroup(const RuntimeFilterGroup&) = delete;
  RuntimeFilterGroup& operator=(const RuntimeFilterGroup&) = delete;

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
    } else if (dynamic_flat_filter_ != nullptr) {
      rejected = !dynamic_flat_filter_->Contains(static_cast<uint64_t>(key));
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

  [[nodiscard]] static std::shared_ptr<const RuntimeFilterGroup>
  FromStringExact(std::unordered_set<std::string> exact, bool case_insensitive);
  [[nodiscard]] static std::shared_ptr<const RuntimeFilterGroup>
  FromStringBloom(std::vector<uint64_t> bits, size_t bit_count,
                  size_t distinct_keys, bool case_insensitive);

 private:
  friend void RecordRuntimeFilterPushdown(
      std::string table_name, std::vector<slot_t> columns, bool is_string,
      bool is_composite,
      const std::shared_ptr<const RuntimeFilterGroup>& group);

  void AnalyzeParts(bool collect_bloom_and_dff, bool update_bounds);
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

// Ingests build-side INT64 keys: ExactSet for small domains, MinMax + Bloom
// for medium/large, MinMax(+DynamicFlat) on overflow, RejectAll if empty.
class RuntimeFilterBuilder {
 public:
  static constexpr size_t kMaxExactKeys = 4096;
  static constexpr size_t kMaxTrackedKeys = 2000000;
  static constexpr size_t kMaxJoinTrackedKeys = 16000000;

  explicit RuntimeFilterBuilder(size_t max_tracked_keys = kMaxTrackedKeys)
      : max_tracked_keys_(max_tracked_keys) {}

  void EnableDynamicFlatOnOverflow(bool enable = true) noexcept {
    enable_dynamic_flat_on_overflow_ = enable;
  }
  void Observe(int64_t key);
  void Observe(std::span<const int64_t> keys);
  void Reserve(size_t count) {
    keys_.reserve(std::min(count, max_tracked_keys_));
  }
  void ObserveNull();
  [[nodiscard]] size_t DistinctKeys() const { return keys_.size(); }
  [[nodiscard]] size_t Observations() const { return observations_; }
  [[nodiscard]] bool saw_null() const { return saw_null_; }
  [[nodiscard]] bool empty() const { return observations_ == 0; }
  [[nodiscard]] bool overflowed() const { return overflowed_; }

  [[nodiscard]] std::shared_ptr<const RuntimeFilterGroup> Build(
      bool allow_reject_all = false,
      size_t max_exact_keys = kMaxExactKeys) const;
  [[nodiscard]] static std::shared_ptr<const RuntimeFilterGroup> FromKeys(
      const std::vector<int64_t>& keys, size_t max_exact_keys = kMaxExactKeys);

 private:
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
