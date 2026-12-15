/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/runtime_filter.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <mutex>
#include <utility>

#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/string_util.hpp"

namespace tinylamb {
namespace {

inline constexpr auto kAcq = std::memory_order_acquire;
inline constexpr auto kRel = std::memory_order_release;
inline constexpr auto kRlx = std::memory_order_relaxed;

size_t MulSat(size_t a, size_t b) noexcept {
  return a > std::numeric_limits<size_t>::max() / b
             ? std::numeric_limits<size_t>::max()
             : a * b;
}

void IncSat(size_t& target, size_t delta) noexcept {
  target += std::min(delta, std::numeric_limits<size_t>::max() - target);
}

bool SetDenseBit(std::vector<uint64_t>& bits, int64_t lo,
                 int64_t key) noexcept {
  const auto off = static_cast<uint64_t>(key) - static_cast<uint64_t>(lo);
  const uint64_t mask = uint64_t{1} << (off & 63);
  uint64_t& word = bits[off >> 6];
  const bool was_unset = (word & mask) == 0;
  word |= mask;
  return was_unset;
}

bool CanUseDenseBitmap(int64_t lo, int64_t hi, size_t key_count,
                       size_t* words_out) noexcept {
  if (lo > hi) {
    return false;
  }
  const uint64_t span = static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo);
  const size_t max_bytes = std::max<size_t>(4096, key_count * 128);
  const uint64_t words = (span >> 6) + 1;
  if (span > RuntimeFilterGroup::kMaxDenseSpan ||
      words > max_bytes / sizeof(uint64_t)) {
    return false;
  }
  *words_out = static_cast<size_t>(words);
  return true;
}

void UpdateMaxAtomic(std::atomic<uint64_t>& target, uint64_t val,
                     std::memory_order success) noexcept {
  uint64_t cur = target.load(kRlx);
  while (cur < val && !target.compare_exchange_weak(cur, val, success, kRlx)) {
  }
}

std::shared_ptr<const RuntimeFilterGroup> MakeRejectAllGroup() {
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  parts.push_back(std::make_unique<RejectAllRuntimeFilter>());
  return std::make_shared<const RuntimeFilterGroup>(std::move(parts));
}

std::string FoldStringKey(std::string_view key, bool case_insensitive) {
  return case_insensitive ? AsciiToLower(key) : std::string(key);
}

// Single-pass 64-bit word hash for string Bloom filters (SWAR ASCII folding).
uint64_t HashStringBase(std::string_view key, bool case_insensitive) noexcept {
  constexpr uint64_t kMul = 0xc6a4a7935bd1e995ULL;
  uint64_t h = 14695981039346656037ULL ^ (key.size() * kMul);
  const char* p = key.data();
  size_t n = key.size();
  while (n >= 8) {
    uint64_t w = 0;
    std::memcpy(&w, p, sizeof(w));
    if (case_insensitive) {
      w = AsciiToLowerWord(w);
    }
    w *= kMul;
    w = (w ^ (w >> 47)) * kMul;
    h = (h ^ w) * kMul;
    p += 8;
    n -= 8;
  }
  if (n > 0) {
    uint64_t tail = 0;
    for (size_t i = 0; i < n; ++i) {
      const auto uc = static_cast<unsigned char>(
          case_insensitive ? AsciiToLower(p[i]) : p[i]);
      tail |= static_cast<uint64_t>(uc) << (i * 8);
    }
    h = (h ^ tail) * kMul;
  }
  h ^= h >> 47;
  h *= kMul;
  return h ^ (h >> 47);
}

template <typename BitFn>
bool VisitStringBloomBits(uint64_t h, size_t mask, BitFn&& fn) noexcept {
  const uint64_t stride = std::rotl(h, 32) | 1U;
  for (unsigned probe = 0; probe < BloomRuntimeFilter::kHashProbes; ++probe) {
    const size_t bit = static_cast<size_t>(h + (stride * probe)) & mask;
    if (!fn(bit >> 6, uint64_t{1} << (bit & 63))) {
      return false;
    }
  }
  return true;
}

uint32_t ClampSampleBatch(uint64_t rem) noexcept {
  return static_cast<uint32_t>(std::min<uint64_t>(64, rem));
}

struct StoredPushdownEntry {
  std::string table_name;
  std::vector<slot_t> columns;
  bool is_string{false};
  bool is_composite{false};
  size_t distinct_keys{0};
  std::weak_ptr<const RuntimeFilterGroup> group;
  std::shared_ptr<std::atomic<uint64_t>> final_rejected_rows;
};

struct PushdownRegistry {
  std::atomic<bool> enabled{false};
  std::mutex mu;
  std::vector<StoredPushdownEntry> entries;
};

PushdownRegistry& GetPushdownRegistry() {
  static PushdownRegistry reg;
  return reg;
}

void SetPushdownTelemetryEnabled(bool enabled) {
  auto& reg = GetPushdownRegistry();
  std::scoped_lock lk(reg.mu);
  reg.entries.clear();
  reg.enabled.store(enabled, kRel);
}

}  // namespace

const char* RuntimeFilterKindName(RuntimeFilterKind kind) {
  static constexpr std::array<const char*, 5> kNames = {
      "exact_set", "min_max", "bloom", "reject_all", "dynamic_flat"};
  const auto i = static_cast<size_t>(kind);
  return i < kNames.size() ? kNames[i] : "unknown";
}

ExactSetRuntimeFilter::ExactSetRuntimeFilter(
    std::vector<int64_t> sorted_distinct_keys, bool already_sorted_unique,
    bool skip_hash_table)
    : keys_(std::move(sorted_distinct_keys)) {
  if (!already_sorted_unique) {
    std::ranges::sort(keys_);
    const auto last = std::ranges::unique(keys_);
    keys_.erase(last.begin(), last.end());
  }
  const size_t max_slots = std::bit_floor(table_.max_size());
  if (skip_hash_table || keys_.empty() ||
      keys_.size() > std::numeric_limits<uint32_t>::max() ||
      keys_.size() > max_slots / 2 || max_slots < 16) {
    return;
  }
  const size_t slots = std::bit_ceil(std::max<size_t>(16, keys_.size() * 2));
  table_.assign(slots, 0);
  table_mask_ = slots - 1;
  for (size_t i = 0; i < keys_.size(); ++i) {
    size_t slot =
        SplitMix64Finalizer(static_cast<uint64_t>(keys_[i])) & table_mask_;
    while (table_[slot] != 0) {
      slot = (slot + 1) & table_mask_;
    }
    table_[slot] = static_cast<uint32_t>(i + 1);
  }
}

bool ExactSetRuntimeFilter::Reject(int64_t key) const {
  if (keys_.empty()) {
    return true;
  }
  if (table_.empty()) [[unlikely]] {
    return !std::binary_search(keys_.begin(), keys_.end(), key);
  }
  size_t slot = SplitMix64Finalizer(static_cast<uint64_t>(key)) & table_mask_;
  while (const uint32_t index = table_[slot]) {
    if (keys_[index - 1] == key) {
      return false;
    }
    slot = (slot + 1) & table_mask_;
  }
  return true;
}

size_t ExactSetRuntimeFilter::MemoryBytes() const {
  return sizeof(*this) + (keys_.capacity() * sizeof(int64_t)) +
         (table_.capacity() * sizeof(uint32_t));
}

MinMaxRuntimeFilter::MinMaxRuntimeFilter(int64_t lo, int64_t hi,
                                         size_t distinct_keys)
    : lo_(lo), hi_(hi), distinct_keys_(distinct_keys) {
  if (hi_ < lo_) {
    if (distinct_keys_ == 0) {
      lo_ = 1;
      hi_ = 0;
    } else {
      std::swap(lo_, hi_);
    }
  }
}

uint64_t BloomRuntimeFilter::Hash(int64_t key, unsigned probe) {
  const uint64_t z = SplitMix64Finalizer(static_cast<uint64_t>(key));
  return z + ((std::rotl(z, 32) | 1U) * probe);
}

size_t BloomRuntimeFilter::BitsForKeys(size_t distinct_keys) {
  constexpr size_t kMaxBits =
      sizeof(size_t) >= 8 ? (size_t{1} << 34) : (size_t{1} << 30);
  return std::bit_ceil(
      std::clamp(MulSat(distinct_keys, 10), size_t{512}, kMaxBits));
}

void BloomRuntimeFilter::ValidateOrDisable(bool clear_owned) {
  if (!std::has_single_bit(bit_count_) || bits_view_.size() * 64 < bit_count_) {
    if (clear_owned) {
      std::vector<uint64_t>().swap(bits_);
    }
    bits_view_ = {};
    bit_count_ = 0;
    nominal_bit_count_ = 0;
    mask_ = 0;
    disabled_ = true;
  }
}

BloomRuntimeFilter::BloomRuntimeFilter(std::vector<uint64_t> bits,
                                       size_t bit_count, size_t distinct_keys,
                                       size_t nominal_bit_count)
    : bits_(std::move(bits)),
      bits_view_(bits_),
      bit_count_(bit_count),
      distinct_keys_(distinct_keys),
      nominal_bit_count_(nominal_bit_count),
      mask_(bit_count > 0 ? bit_count - 1 : 0) {
  ValidateOrDisable(true);
}

BloomRuntimeFilter::BloomRuntimeFilter(std::span<const uint64_t> borrowed_bits,
                                       size_t bit_count, size_t distinct_keys,
                                       size_t nominal_bit_count)
    : bits_view_(borrowed_bits),
      bit_count_(bit_count),
      distinct_keys_(distinct_keys),
      nominal_bit_count_(nominal_bit_count),
      mask_(bit_count > 0 ? bit_count - 1 : 0) {
  ValidateOrDisable(false);
}

bool BloomRuntimeFilter::Reject(int64_t key) const {
  if (disabled_) [[unlikely]] {
    return false;
  }
  const uint64_t z = SplitMix64Finalizer(static_cast<uint64_t>(key));
  const size_t bit0 = static_cast<size_t>(z) & mask_;
  const size_t bit1 = static_cast<size_t>(z + (std::rotl(z, 32) | 1U)) & mask_;
  return (bits_view_[bit0 >> 6] & (uint64_t{1} << (bit0 & 63))) == 0 ||
         (bits_view_[bit1 >> 6] & (uint64_t{1} << (bit1 & 63))) == 0;
}

size_t BloomRuntimeFilter::MemoryBytes() const {
  const size_t words =
      nominal_bit_count_ != 0 ? (nominal_bit_count_ / 64) : bits_view_.size();
  return sizeof(*this) + (words * sizeof(uint64_t));
}

size_t BlockedBloomRuntimeFilter::WordsForKeys(size_t distinct_keys) {
  constexpr size_t kMaxWords =
      sizeof(size_t) >= 8 ? (size_t{1} << 28) : (size_t{1} << 24);
  const size_t want_bits = std::max<size_t>(512, MulSat(distinct_keys, 12));
  return std::bit_ceil(
      std::clamp((want_bits >> 6) + ((want_bits & 63) != 0 ? 1 : 0), size_t{8},
                 kMaxWords));
}

BlockedBloomRuntimeFilter::BlockedBloomRuntimeFilter(
    std::vector<uint64_t> blocks, size_t distinct_keys)
    : blocks_(std::move(blocks)),
      block_mask_(blocks_.empty() ? 0 : blocks_.size() - 1),
      distinct_keys_(distinct_keys) {
  if (!std::has_single_bit(blocks_.size())) {
    std::vector<uint64_t>().swap(blocks_);
    block_mask_ = 0;
    disabled_ = true;
  }
}

bool BlockedBloomRuntimeFilter::Reject(int64_t key) const {
  if (disabled_) [[unlikely]] {
    return false;
  }
  const uint64_t z = MixKey(key);
  const uint64_t m = WordMask(z);
  return (blocks_[(z >> 32U) & block_mask_] & m) != m;
}

size_t BlockedBloomRuntimeFilter::MemoryBytes() const {
  return sizeof(*this) + (blocks_.capacity() * sizeof(uint64_t));
}

std::unique_ptr<BlockedBloomRuntimeFilter>
BlockedBloomRuntimeFilter::BuildFromKeys(std::span<const int64_t> keys,
                                         size_t distinct_keys) {
  const size_t nwords = WordsForKeys(distinct_keys);
  std::vector<uint64_t> blocks(nwords, 0);
  const auto mask = static_cast<uint64_t>(nwords - 1);
  for (const int64_t key : keys) {
    const uint64_t z = MixKey(key);
    blocks[(z >> 32U) & mask] |= WordMask(z);
  }
  return std::make_unique<BlockedBloomRuntimeFilter>(std::move(blocks),
                                                     distinct_keys);
}

size_t DynamicFlatRuntimeFilter::MemoryBytes() const {
  return sizeof(*this) + (dff_ != nullptr ? dff_->MemoryBytes() : 0);
}

void RuntimeFilterGroup::IntersectBounds(int64_t lo, int64_t hi) noexcept {
  lo_ = has_bounds_ ? std::max(lo_, lo) : lo;
  hi_ = has_bounds_ ? std::min(hi_, hi) : hi;
  has_bounds_ = true;
}

void RuntimeFilterGroup::AnalyzeParts(bool collect_bloom_and_dff,
                                      bool update_bounds) {
  std::erase(parts_, nullptr);
  size_t non_minmax = 0;
  const BlockedBloomRuntimeFilter* single_blocked = nullptr;
  const DynamicFlatRuntimeFilter* single_dff = nullptr;
  for (const auto& part : parts_) {
    switch (part->Kind()) {
      case RuntimeFilterKind::kRejectAll:
        reject_all_ = true;
        ++non_minmax;
        break;
      case RuntimeFilterKind::kMinMax:
        if (update_bounds) {
          const auto& mm = dynamic_cast<const MinMaxRuntimeFilter&>(*part);
          IntersectBounds(mm.Lo(), mm.Hi());
        }
        break;
      case RuntimeFilterKind::kExactSet: {
        ++non_minmax;
        const auto& keys =
            dynamic_cast<const ExactSetRuntimeFilter&>(*part).Keys();
        if (exact_keys_ == nullptr || keys.size() < exact_keys_->size()) {
          exact_keys_ = &keys;
        }
        if (update_bounds) {
          keys.empty() ? (void)(reject_all_ = true)
                       : IntersectBounds(keys.front(), keys.back());
        }
        break;
      }
      case RuntimeFilterKind::kBloom:
        ++non_minmax;
        if (collect_bloom_and_dff) {
          if (const auto* bb =
                  dynamic_cast<const BlockedBloomRuntimeFilter*>(part.get());
              bb != nullptr && !bb->disabled() && !bb->Blocks().empty()) {
            single_blocked = bb;
          }
        }
        break;
      case RuntimeFilterKind::kDynamicFlat:
        ++non_minmax;
        if (collect_bloom_and_dff) {
          if (const auto* df =
                  dynamic_cast<const DynamicFlatRuntimeFilter*>(part.get());
              df != nullptr && df->RawFilter() != nullptr) {
            single_dff = df;
          }
        }
        break;
    }
  }
  if (!collect_bloom_and_dff || reject_all_ || non_minmax != 1) {
    return;
  }
  if (single_blocked != nullptr) {
    blocked_bloom_words_ = single_blocked->Blocks().data();
    blocked_bloom_mask_ = single_blocked->BlockMask();
    blocked_bloom_only_ = true;
  } else if (single_dff != nullptr) {
    dynamic_flat_filter_ = single_dff->RawFilter();
  }
}

RuntimeFilterGroup::RuntimeFilterGroup(
    std::vector<std::unique_ptr<RuntimeFilter>> parts,
    const std::vector<int64_t>* sorted_distinct_keys)
    : parts_(std::move(parts)) {
  AnalyzeParts(true, true);
  if (has_bounds_ && lo_ > hi_) {
    reject_all_ = true;
    return;
  }
  const auto* cands =
      sorted_distinct_keys != nullptr ? sorted_distinct_keys : exact_keys_;
  if (reject_all_ || cands == nullptr || cands->empty()) {
    return;
  }
  if (!has_bounds_) {
    IntersectBounds(cands->front(), cands->back());
  }
  size_t words = 0;
  if (!CanUseDenseBitmap(lo_, hi_, cands->size(), &words)) {
    return;
  }
  dense_bits_.assign(words, 0);
  // Every set bit must satisfy all parts' conjunction.
  for (const int64_t k : *cands) {
    if (k >= lo_ && k <= hi_ &&
        std::ranges::none_of(parts_,
                             [k](const auto& p) { return p->Reject(k); })) {
      SetDenseBit(dense_bits_, lo_, k);
    }
  }
  has_dense_bits_ = true;
}

RuntimeFilterGroup::RuntimeFilterGroup(
    std::vector<std::unique_ptr<RuntimeFilter>> parts,
    std::vector<uint64_t> prebuilt_dense_bits, int64_t lo, int64_t hi)
    : parts_(std::move(parts)),
      dense_bits_(std::move(prebuilt_dense_bits)),
      lo_(lo),
      hi_(hi),
      has_bounds_(lo <= hi) {
  if (has_bounds_) {
    const uint64_t span = static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo);
    has_dense_bits_ =
        span <= kMaxDenseSpan && dense_bits_.size() == (span >> 6) + 1;
  }
  AnalyzeParts(false, false);
  if (!has_dense_bits_ || reject_all_) {
    has_dense_bits_ = false;
    std::vector<uint64_t>().swap(dense_bits_);
  }
}

RuntimeFilterGroup::~RuntimeFilterGroup() {
  if (telemetry_rejected_sink_ != nullptr) {
    UpdateMaxAtomic(*telemetry_rejected_sink_, rejected_rows_.load(kRlx), kRel);
  }
}

void RuntimeFilterGroup::SyncTelemetryRejectedSink(std::atomic<uint64_t>* sink,
                                                   uint64_t after) noexcept {
  UpdateMaxAtomic(*sink, after, kRel);
}

void RuntimeFilterGroup::EnableDynamicBypass(
    uint32_t sample_window, double max_useful_pass_rate) const noexcept {
  if (reject_all_) {
    return;
  }
  static std::atomic<uint64_t> next_id{1};
  bypass_group_id_.store(next_id.fetch_add(1, kRlx), kRel);
  adaptive_sample_window_.store(sample_window, kRlx);
  adaptive_max_pass_permille_.store(
      static_cast<uint32_t>(max_useful_pass_rate * 1000.0), kRlx);
  adaptive_probed_.store(0, kRlx);
  adaptive_passed_.store(0, kRlx);
  adaptive_bypass_saved_.store(0, kRlx);
  adaptive_mode_.store(static_cast<uint8_t>(AdaptiveMode::kSampling), kRel);
}

uint64_t RuntimeFilterGroup::DynamicBypassSavedProbes() const noexcept {
  uint64_t total = adaptive_bypass_saved_.load(kRlx);
  if (const uint64_t gid = bypass_group_id_.load(kAcq); gid != 0) {
    const auto& slot =
        ThreadSlots<ThreadBypassSlot,
                    kThreadBypassSlots>()[gid & (kThreadBypassSlots - 1)];
    if (slot.group_id == gid) {
      total += slot.pending;
    }
  }
  return total;
}

double RuntimeFilterGroup::ObservedPassRate() const noexcept {
  uint64_t p = adaptive_probed_.load(kRlx);
  uint64_t pass = adaptive_passed_.load(kRlx);
  if (const uint64_t gid = bypass_group_id_.load(kAcq); gid != 0) {
    const auto& slot =
        ThreadSlots<ThreadSampleSlot,
                    kThreadSampleSlots>()[gid & (kThreadSampleSlots - 1)];
    if (slot.group_id == gid) {
      p += slot.probed;
      pass += slot.passed;
    }
  }
  return p == 0 ? -1.0 : static_cast<double>(pass) / static_cast<double>(p);
}

void RuntimeFilterGroup::InitSampleSlot(ThreadSampleSlot& slot,
                                        uint64_t gid) const noexcept {
  slot.group_id = gid;
  slot.probed = 0;
  slot.passed = 0;
  const uint32_t win = adaptive_sample_window_.load(kRlx);
  const uint64_t glob = adaptive_probed_.load(kRlx);
  slot.next_flush = ClampSampleBatch(win > glob ? (win - glob) : 1ULL);
}

void RuntimeFilterGroup::FlushSampleSlot(
    ThreadSampleSlot& slot) const noexcept {
  const uint32_t dp = std::exchange(slot.probed, 0);
  const uint32_t dpass = std::exchange(slot.passed, 0);
  if (dp == 0) {
    return;
  }
  const uint64_t probed = adaptive_probed_.fetch_add(dp, kRlx) + dp;
  const uint64_t passed =
      dpass > 0 ? (adaptive_passed_.fetch_add(dpass, kRlx) + dpass)
                : adaptive_passed_.load(kRlx);
  const uint32_t win = adaptive_sample_window_.load(kRlx);
  if (probed >= win) {
    const bool unselective =
        (passed * 1000ULL) > (probed * adaptive_max_pass_permille_.load(kRlx));
    auto expected = static_cast<uint8_t>(AdaptiveMode::kSampling);
    adaptive_mode_.compare_exchange_strong(
        expected,
        static_cast<uint8_t>(unselective ? AdaptiveMode::kBypassed
                                         : AdaptiveMode::kActive),
        kRel, kRlx);
    slot.next_flush = kSampleFlushBatch;
    return;
  }
  slot.next_flush = ClampSampleBatch(win - probed);
}

bool RuntimeFilterGroup::RejectRange(int64_t min_key,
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
    const uint64_t off_lo = static_cast<uint64_t>(std::max(min_key, lo_)) -
                            static_cast<uint64_t>(lo_);
    const uint64_t off_hi = static_cast<uint64_t>(std::min(max_key, hi_)) -
                            static_cast<uint64_t>(lo_);
    const auto wlo = static_cast<size_t>(off_lo >> 6);
    const auto whi = static_cast<size_t>(off_hi >> 6);
    if (whi - wlo > 8) {
      return false;
    }
    for (size_t w = wlo; w <= whi; ++w) {
      uint64_t m = ~uint64_t{0};
      if (w == wlo) {
        m &= ~uint64_t{0} << (off_lo & 63);
      }
      if (w == whi) {
        m &= (~uint64_t{0}) >> (63 - (off_hi & 63));
      }
      if ((dense_bits_[w] & m) != 0) {
        return false;
      }
    }
    return true;
  }
  if (exact_keys_ != nullptr) {
    if (exact_keys_->empty() || max_key < exact_keys_->front() ||
        min_key > exact_keys_->back()) {
      return true;
    }
    const auto it =
        std::lower_bound(exact_keys_->begin(), exact_keys_->end(), min_key);
    return it == exact_keys_->end() || *it > max_key;
  }
  return false;
}

bool RuntimeFilterGroup::Has(RuntimeFilterKind kind) const {
  return std::ranges::any_of(parts_, [&](const auto& part) {
    return part != nullptr && part->Kind() == kind;
  });
}

size_t RuntimeFilterGroup::DistinctKeys() const {
  if (has_string_filter_) {
    return string_distinct_keys_;
  }
  size_t distinct = 0;
  for (const auto& part : parts_) {
    if (part != nullptr) {
      distinct = std::max(distinct, part->DistinctKeys());
    }
  }
  return distinct;
}

size_t RuntimeFilterGroup::MemoryBytes() const {
  size_t bytes = sizeof(*this) + (dense_bits_.size() * sizeof(uint64_t)) +
                 (string_bloom_bits_.size() * sizeof(uint64_t));
  for (const auto& s : string_exact_) {
    bytes += sizeof(std::string) + s.capacity();
  }
  for (const auto& part : parts_) {
    bytes += part->MemoryBytes();
  }
  return bytes;
}

std::string RuntimeFilterGroup::Describe() const {
  std::string out;
  if (has_string_filter_) {
    out = string_use_bloom_ ? "string_bloom" : "string_exact";
    if (string_case_insensitive_) {
      out += "(ci)";
    }
  } else if (parts_.empty()) {
    return "none";
  } else {
    std::vector<std::string> names;
    names.reserve(parts_.size());
    for (const auto& part : parts_) {
      names.emplace_back(RuntimeFilterKindName(part->Kind()));
    }
    std::sort(names.begin(), names.end());
    for (size_t i = 0; i < names.size(); ++i) {
      if (i != 0) {
        out.push_back('+');
      }
      out.append(names[i]);
    }
  }
  return out + " keys=" + std::to_string(DistinctKeys()) +
         " bytes=" + std::to_string(MemoryBytes());
}

void RuntimeFilterBuilder::MaybeInitOverflowDff() {
  if (overflow_dff_ != nullptr || overflow_dff_saturated_) {
    return;
  }
  size_t max_bytes = DynamicFlatFilter::kDefaultMaxMemoryBytes;
  if (const size_t proc_limit = ProcessMemoryBudget::Global().Limit();
      proc_limit > 0) {
    max_bytes = std::min<size_t>(max_bytes, proc_limit / 32);
  }
  if (!IsDynamicFlatFilterEnabled() || max_bytes < 4096) {
    overflow_dff_saturated_ = true;
    return;
  }
  overflow_dff_ = std::make_shared<DynamicFlatFilter>(
      std::max<size_t>(max_tracked_keys_, 4096), max_bytes, true);
  for (const int64_t prev : keys_) {
    overflow_dff_->Insert(static_cast<uint64_t>(prev));
    if (overflow_dff_->Saturated()) {
      overflow_dff_saturated_ = true;
      overflow_dff_.reset();
      return;
    }
  }
}

bool RuntimeFilterBuilder::ObserveOverflowKey(int64_t key) {
  if (!enable_dynamic_flat_on_overflow_ || overflow_dff_saturated_) {
    return false;
  }
  MaybeInitOverflowDff();
  if (overflow_dff_ == nullptr) {
    return false;
  }
  overflow_dff_->Insert(static_cast<uint64_t>(key));
  if (overflow_dff_->Saturated()) {
    overflow_dff_saturated_ = true;
    overflow_dff_.reset();
    return false;
  }
  return true;
}

void RuntimeFilterBuilder::Observe(int64_t key) {
  Observe(std::span<const int64_t>(&key, 1));
}

void RuntimeFilterBuilder::Observe(std::span<const int64_t> keys) {
  if (keys.empty()) {
    return;
  }
  IncSat(observations_, keys.size());
  const auto [low_it, high_it] = std::minmax_element(keys.begin(), keys.end());
  lo_ = has_key_ ? std::min(lo_, *low_it) : *low_it;
  hi_ = has_key_ ? std::max(hi_, *high_it) : *high_it;
  has_key_ = true;
  if (overflowed_ || keys.size() > max_tracked_keys_ - keys_.size()) {
    overflowed_ = true;
    for (const int64_t k : keys) {
      if (!ObserveOverflowKey(k)) {
        break;
      }
    }
    std::vector<int64_t>().swap(keys_);
    return;
  }
  keys_.insert(keys_.end(), keys.begin(), keys.end());
}

void RuntimeFilterBuilder::ObserveNull() {
  IncSat(observations_, 1);
  saw_null_ = true;
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterBuilder::Build(
    bool allow_reject_all, size_t max_exact_keys) const {
  if (observations_ == 0 || !has_key_) {
    return allow_reject_all ? MakeRejectAllGroup() : nullptr;
  }
  std::vector<std::unique_ptr<RuntimeFilter>> parts;
  if (overflowed_) {
    const bool use_dff =
        overflow_dff_ != nullptr && !overflow_dff_->Saturated();
    parts.push_back(std::make_unique<MinMaxRuntimeFilter>(
        lo_, hi_, use_dff ? overflow_dff_->Size() : 0));
    if (use_dff) {
      parts.push_back(
          std::make_unique<DynamicFlatRuntimeFilter>(overflow_dff_));
    }
    return std::make_shared<const RuntimeFilterGroup>(std::move(parts));
  }
  if (size_t words = 0;
      keys_.size() > 64 && CanUseDenseBitmap(lo_, hi_, keys_.size(), &words)) {
    std::vector<uint64_t> dense_bits(words, 0);
    size_t distinct_count = 0;
    for (const int64_t key : keys_) {
      if (key >= lo_ && key <= hi_ && SetDenseBit(dense_bits, lo_, key)) {
        ++distinct_count;
      }
    }
    if (distinct_count <= max_exact_keys) {
      std::vector<int64_t> distinct;
      distinct.reserve(distinct_count);
      const auto base_u = static_cast<uint64_t>(lo_);
      for (size_t w = 0; w < words; ++w) {
        const uint64_t word_base = base_u + (static_cast<uint64_t>(w) << 6);
        for (uint64_t bits = dense_bits[w]; bits != 0; bits &= bits - 1) {
          distinct.push_back(
              static_cast<int64_t>(word_base + std::countr_zero(bits)));
        }
      }
      parts.push_back(std::make_unique<ExactSetRuntimeFilter>(
          std::move(distinct), true, true));
    } else {
      parts.push_back(
          std::make_unique<MinMaxRuntimeFilter>(lo_, hi_, distinct_count));
      parts.push_back(std::make_unique<BloomRuntimeFilter>(
          std::vector<uint64_t>(8, ~uint64_t{0}), 512, distinct_count));
    }
    return std::make_shared<const RuntimeFilterGroup>(
        std::move(parts), std::move(dense_bits), lo_, hi_);
  }
  if (keys_.size() > 1000000 && keys_.size() > max_exact_keys) {
    parts.push_back(
        std::make_unique<MinMaxRuntimeFilter>(lo_, hi_, keys_.size()));
    parts.push_back(
        BlockedBloomRuntimeFilter::BuildFromKeys(keys_, keys_.size()));
    return std::make_shared<const RuntimeFilterGroup>(std::move(parts));
  }
  std::vector<int64_t> distinct = keys_;
  std::ranges::sort(distinct);
  const auto last = std::ranges::unique(distinct);
  distinct.erase(last.begin(), last.end());
  if (distinct.size() <= max_exact_keys) {
    parts.push_back(
        std::make_unique<ExactSetRuntimeFilter>(std::move(distinct), true));
    return std::make_shared<const RuntimeFilterGroup>(std::move(parts));
  }
  parts.push_back(std::make_unique<MinMaxRuntimeFilter>(
      distinct.front(), distinct.back(), distinct.size()));
  parts.push_back(
      BlockedBloomRuntimeFilter::BuildFromKeys(distinct, distinct.size()));
  return std::make_shared<const RuntimeFilterGroup>(std::move(parts),
                                                    &distinct);
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterBuilder::FromKeys(
    const std::vector<int64_t>& keys, size_t max_exact_keys) {
  RuntimeFilterBuilder builder;
  builder.Observe(keys);
  return builder.Build(false, max_exact_keys);
}

bool RuntimeFilterGroup::RejectString(std::string_view key) const noexcept {
  if (reject_all_) [[unlikely]] {
    return true;
  }
  if (!has_string_filter_) {
    return false;
  }
  if (string_use_bloom_) {
    return !VisitStringBloomBits(HashStringBase(key, string_case_insensitive_),
                                 string_bloom_mask_,
                                 [&](size_t w, uint64_t bit) {
                                   return (string_bloom_bits_[w] & bit) != 0;
                                 });
  }
  try {
    return !string_exact_.contains(
        FoldStringKey(key, string_case_insensitive_));
  } catch (...) {
    return false;
  }
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterGroup::FromStringExact(
    std::unordered_set<std::string> exact, bool case_insensitive) {
  auto grp = std::make_shared<RuntimeFilterGroup>();
  grp->has_string_filter_ = true;
  grp->string_case_insensitive_ = case_insensitive;
  grp->string_distinct_keys_ = exact.size();
  grp->string_exact_ = std::move(exact);
  return grp;
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterGroup::FromStringBloom(
    std::vector<uint64_t> bits, size_t bit_count, size_t distinct_keys,
    bool case_insensitive) {
  auto grp = std::make_shared<RuntimeFilterGroup>();
  grp->string_case_insensitive_ = case_insensitive;
  const size_t required_words =
      (bit_count >> 6) + static_cast<size_t>((bit_count & 63) != 0);
  if (!std::has_single_bit(bit_count) || bits.size() < required_words) {
    return grp;
  }
  grp->has_string_filter_ = true;
  grp->string_use_bloom_ = true;
  grp->string_distinct_keys_ = distinct_keys;
  grp->string_bloom_bits_ = std::move(bits);
  grp->string_bloom_mask_ = bit_count - 1;
  return grp;
}

void StringRuntimeFilterBuilder::Observe(std::string_view key) {
  IncSat(observations_, 1);
  if (overflowed_) {
    return;
  }
  if (keys_.size() >= kMaxTrackedStringKeys) {
    overflowed_ = true;
    keys_.clear();
    return;
  }
  keys_.insert(FoldStringKey(key, case_insensitive_));
}

void StringRuntimeFilterBuilder::ObserveNull() {
  IncSat(observations_, 1);
  saw_null_ = true;
}

std::shared_ptr<const RuntimeFilterGroup> StringRuntimeFilterBuilder::Build(
    bool allow_reject_all) const {
  if (overflowed_) {
    return nullptr;
  }
  if (keys_.empty()) {
    return allow_reject_all ? MakeRejectAllGroup() : nullptr;
  }
  if (keys_.size() <= kMaxExactStringKeys) {
    return RuntimeFilterGroup::FromStringExact(keys_, case_insensitive_);
  }
  const size_t bits = BloomRuntimeFilter::BitsForKeys(keys_.size());
  std::vector<uint64_t> words(bits / 64, 0);
  for (const std::string& k : keys_) {
    VisitStringBloomBits(HashStringBase(k, false), bits - 1,
                         [&](size_t w, uint64_t bit) {
                           words[w] |= bit;
                           return true;
                         });
  }
  return RuntimeFilterGroup::FromStringBloom(std::move(words), bits,
                                             keys_.size(), case_insensitive_);
}

void RecordRuntimeFilterPushdown(
    std::string table_name, std::vector<slot_t> columns, bool is_string,
    bool is_composite, const std::shared_ptr<const RuntimeFilterGroup>& group) {
  auto& reg = GetPushdownRegistry();
  if (!reg.enabled.load(kAcq) || !group) {
    return;
  }
  std::scoped_lock lk(reg.mu);
  if (!reg.enabled.load(kRlx)) {
    return;
  }
  if (group->telemetry_rejected_sink_ == nullptr) {
    group->telemetry_rejected_sink_ =
        std::make_shared<std::atomic<uint64_t>>(group->RejectedRows());
    group->telemetry_rejected_ptr_.store(group->telemetry_rejected_sink_.get(),
                                         kRel);
  }
  if (reg.entries.size() >= 256) {
    reg.entries.erase(reg.entries.begin());
  }
  reg.entries.push_back({std::move(table_name), std::move(columns), is_string,
                         is_composite, group->DistinctKeys(), group,
                         group->telemetry_rejected_sink_});
}

std::vector<RuntimeFilterPushdownRecord> GetRuntimeFilterPushdownTelemetry() {
  auto& reg = GetPushdownRegistry();
  std::scoped_lock lk(reg.mu);
  std::vector<RuntimeFilterPushdownRecord> out;
  out.reserve(reg.entries.size());
  for (const auto& e : reg.entries) {
    const auto live = e.group.lock();
    const uint64_t rejected = live != nullptr
                                  ? live->RejectedRows()
                                  : (e.final_rejected_rows != nullptr
                                         ? e.final_rejected_rows->load(kAcq)
                                         : 0);
    out.push_back({e.table_name, e.columns, e.is_string, e.is_composite,
                   e.distinct_keys, rejected});
  }
  return out;
}

void ResetRuntimeFilterPushdownTelemetry() {
  SetPushdownTelemetryEnabled(true);
}

void DisableRuntimeFilterPushdownTelemetry() {
  SetPushdownTelemetryEnabled(false);
}

}  // namespace tinylamb
