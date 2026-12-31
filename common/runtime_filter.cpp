/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/runtime_filter.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <mutex>
#include <new>
#include <utility>

#include "common/hash.hpp"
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

void SortUniqueKeys(std::vector<int64_t>& keys) {
  std::ranges::sort(keys);
  const auto last = std::ranges::unique(keys);
  keys.erase(last.begin(), last.end());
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

// Canonical K14 64-bit hash for string Bloom filters (SWAR ASCII folding).
uint64_t HashStringBase(std::string_view key, bool case_insensitive) noexcept {
  return case_insensitive ? HashBytes64AsciiCi(key) : HashBytes64(key);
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
  static constexpr std::array<const char*, 4> kNames = {"exact_set", "min_max",
                                                        "bloom", "reject_all"};
  const auto i = static_cast<size_t>(kind);
  return i < kNames.size() ? kNames[i] : "unknown";
}

ExactSetRuntimeFilter::ExactSetRuntimeFilter(
    std::vector<int64_t> sorted_distinct_keys, bool already_sorted_unique,
    bool skip_hash_table)
    : keys_(std::move(sorted_distinct_keys)) {
  if (!already_sorted_unique) {
    SortUniqueKeys(keys_);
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
  if (std::has_single_bit(bit_count_) && bits_view_.size() * 64 >= bit_count_) {
    mask_ = bit_count_ - 1;
    return;
  }
  if (clear_owned) {
    std::vector<uint64_t>().swap(bits_);
  }
  bits_view_ = {};
  bit_count_ = 0;
  nominal_bit_count_ = 0;
  mask_ = 0;
  disabled_ = true;
}

BloomRuntimeFilter::BloomRuntimeFilter(std::vector<uint64_t> bits,
                                       size_t bit_count, size_t distinct_keys,
                                       size_t nominal_bit_count)
    : bits_(std::move(bits)),
      bits_view_(bits_),
      bit_count_(bit_count),
      distinct_keys_(distinct_keys),
      nominal_bit_count_(nominal_bit_count) {
  ValidateOrDisable(true);
}

BloomRuntimeFilter::BloomRuntimeFilter(std::span<const uint64_t> borrowed_bits,
                                       size_t bit_count, size_t distinct_keys,
                                       size_t nominal_bit_count)
    : bits_view_(borrowed_bits),
      bit_count_(bit_count),
      distinct_keys_(distinct_keys),
      nominal_bit_count_(nominal_bit_count) {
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

static_assert(BlockedBloomRuntimeFilter::kSplitBlockWords ==
              kSplitBlockBloomSalts.size());

size_t BlockedBloomRuntimeFilter::WordsForKeys(size_t distinct_keys) {
  constexpr size_t kMaxWords =
      sizeof(size_t) >= 8 ? (size_t{1} << 28) : (size_t{1} << 24);
  const size_t want_bits = std::max<size_t>(512, MulSat(distinct_keys, 12));
  return std::bit_ceil(
      std::clamp((want_bits >> 6) + ((want_bits & 63) != 0 ? 1 : 0), size_t{8},
                 kMaxWords));
}

size_t BlockedBloomRuntimeFilter::BoundedBytesForKeys(
    size_t expected_keys, size_t max_bytes, bool split_block) noexcept {
  const size_t block_words = split_block ? kSplitBlockWords : size_t{1};
  const size_t block_bytes = block_words * sizeof(uint64_t);
  const size_t block_bits = block_words * 64U;
  const size_t max_blocks_raw = max_bytes / block_bytes;
  if (max_blocks_raw == 0) {
    return 0;
  }
  const size_t max_blocks = std::bit_floor(max_blocks_raw);
  const size_t want_bits =
      std::max<size_t>(512, MulSat(std::max<size_t>(1, expected_keys), 12));
  const size_t want_blocks_raw =
      (want_bits / block_bits) + ((want_bits % block_bits) != 0 ? 1U : 0U);
  const size_t clamped = std::min(want_blocks_raw, max_blocks);
  const size_t num_blocks = std::min(std::bit_ceil(clamped), max_blocks);
  return num_blocks * block_bytes;
}

BlockedBloomRuntimeFilter::BlockedBloomRuntimeFilter(
    std::vector<uint64_t> blocks, size_t distinct_keys)
    : BlockedBloomRuntimeFilter(std::move(blocks), distinct_keys, false,
                                QueryMemoryGrant::LocalBatchCache{}) {}

namespace {
double BlockedBloomFprFromSetBits(size_t set_bits, size_t word_count,
                                  bool split_block) noexcept {
  const size_t total_bits = MulSat(word_count, size_t{64});
  const double fill = static_cast<double>(std::min(set_bits, total_bits)) /
                      static_cast<double>(total_bits);
  if (split_block) {
    const double f2 = fill * fill;
    const double f4 = f2 * f2;
    return f4 * f4;
  }
  return fill * fill * fill;
}
}  // namespace

BlockedBloomRuntimeFilter::BlockedBloomRuntimeFilter(
    std::vector<uint64_t> blocks, size_t distinct_keys, bool split_block,
    QueryMemoryGrant::LocalBatchCache grant_cache)
    : grant_cache_(std::move(grant_cache)),
      blocks_(std::move(blocks)),
      distinct_keys_(distinct_keys),
      split_block_(split_block) {
  const size_t block_words = split_block_ ? kSplitBlockWords : size_t{1};
  if (blocks_.empty() || (blocks_.size() % block_words) != 0 ||
      !std::has_single_bit(blocks_.size() / block_words)) {
    DisableAndRelease();
    return;
  }
  block_mask_ = (blocks_.size() / block_words) - 1;
}

void BlockedBloomRuntimeFilter::DisableAndRelease() noexcept {
  disabled_ = true;
  block_mask_ = 0;
  std::vector<uint64_t>().swap(blocks_);
  grant_cache_.ReleaseAll();
}

void BlockedBloomRuntimeFilter::InsertHash(uint64_t hash) noexcept {
  if (disabled_) [[unlikely]] {
    return;
  }
  InsertHashIntoBlocks(blocks_.data(), block_mask_, split_block_, hash);
  IncSat(distinct_keys_, 1);
}

void BlockedBloomRuntimeFilter::AddDistinctKeys(size_t count) noexcept {
  IncSat(distinct_keys_, count);
}

bool BlockedBloomRuntimeFilter::RejectHash(uint64_t hash) const noexcept {
  if (disabled_) [[unlikely]] {
    return false;
  }
  const size_t block_idx = static_cast<size_t>((hash >> 32U) & block_mask_);
  if (split_block_) {
    const uint64_t* block = blocks_.data() + (block_idx * kSplitBlockWords);
    return SplitBlockBloomReject(block, static_cast<uint32_t>(hash));
  }
  const uint64_t m = WordMask(hash);
  return (blocks_[block_idx] & m) != m;
}

bool BlockedBloomRuntimeFilter::Reject(int64_t key) const {
  return RejectHash(MixKey(key));
}

bool BlockedBloomRuntimeFilter::MergeOr(
    const BlockedBloomRuntimeFilter& other) noexcept {
  if (disabled_) {
    return false;
  }
  if (this == &other) {
    return true;
  }
  if (other.disabled_ || split_block_ != other.split_block_ ||
      blocks_.size() != other.blocks_.size()) {
    DisableAndRelease();
    return false;
  }
  for (size_t i = 0; i < blocks_.size(); ++i) {
    blocks_[i] |= other.blocks_[i];
  }
  IncSat(distinct_keys_, other.distinct_keys_);
  return true;
}

double BlockedBloomRuntimeFilter::EstimatedFalsePositiveRate() const noexcept {
  if (disabled_ || blocks_.empty()) {
    return 1.0;
  }
  size_t set_bits = 0;
  for (const uint64_t w : blocks_) {
    set_bits += static_cast<size_t>(std::popcount(w));
  }
  return BlockedBloomFprFromSetBits(set_bits, blocks_.size(), split_block_);
}

bool BlockedBloomRuntimeFilter::FinalizeWithSetBitsOrDisable(
    size_t set_bits, double max_fpr) noexcept {
  if (disabled_ || blocks_.empty() || std::isnan(max_fpr) ||
      BlockedBloomFprFromSetBits(set_bits, blocks_.size(), split_block_) >
          max_fpr) {
    DisableAndRelease();
    return false;
  }
  return true;
}

bool BlockedBloomRuntimeFilter::FinalizeOrDisable(double max_fpr) noexcept {
  if (disabled_ || blocks_.empty() || std::isnan(max_fpr)) {
    DisableAndRelease();
    return false;
  }
  size_t set_bits = 0;
  for (const uint64_t w : blocks_) {
    set_bits += static_cast<size_t>(std::popcount(w));
  }
  return FinalizeWithSetBitsOrDisable(set_bits, max_fpr);
}

std::optional<uint64_t> BlockedBloomRuntimeFilter::HashDoubleKey(
    double value) noexcept {
  if (std::isnan(value)) {
    return std::nullopt;
  }
  return HashDouble64(value);
}

uint64_t BlockedBloomRuntimeFilter::HashBytesKey(
    std::string_view bytes, bool case_insensitive) noexcept {
  return HashStringBase(bytes, case_insensitive);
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

std::unique_ptr<BlockedBloomRuntimeFilter>
BlockedBloomRuntimeFilter::CreateBudgeted(size_t expected_keys,
                                          size_t max_bytes,
                                          QueryMemoryGrant* grant,
                                          bool split_block) {
  const size_t alloc_bytes =
      BoundedBytesForKeys(expected_keys, max_bytes, split_block);
  if (alloc_bytes == 0) {
    return nullptr;
  }
  QueryMemoryGrant::LocalBatchCache cache(grant, /*refill_bytes=*/0);
  if (grant != nullptr && !cache.Reserve(alloc_bytes)) {
    return nullptr;
  }
  std::vector<uint64_t> blocks;
  try {
    blocks.assign(alloc_bytes / sizeof(uint64_t), 0ULL);
    return std::unique_ptr<BlockedBloomRuntimeFilter>(
        new BlockedBloomRuntimeFilter(std::move(blocks), 0, split_block,
                                      std::move(cache)));
  } catch (const std::bad_alloc&) {
    return nullptr;
  }
}

void RuntimeFilterGroup::IntersectBounds(int64_t lo, int64_t hi) noexcept {
  lo_ = has_bounds_ ? std::max(lo_, lo) : lo;
  hi_ = has_bounds_ ? std::min(hi_, hi) : hi;
  has_bounds_ = true;
}

void RuntimeFilterGroup::AnalyzeParts(bool collect_bloom, bool update_bounds) {
  std::erase(parts_, nullptr);
  size_t non_minmax = 0;
  const BlockedBloomRuntimeFilter* single_blocked = nullptr;
  const ExactSetRuntimeFilter* single_exact = nullptr;
  for (const auto& part : parts_) {
    const auto kind = part->Kind();
    if (kind != RuntimeFilterKind::kMinMax) {
      ++non_minmax;
    }
    if (kind == RuntimeFilterKind::kRejectAll) {
      reject_all_ = true;
    } else if (kind == RuntimeFilterKind::kMinMax && update_bounds) {
      const auto& mm = dynamic_cast<const MinMaxRuntimeFilter&>(*part);
      IntersectBounds(mm.Lo(), mm.Hi());
    } else if (kind == RuntimeFilterKind::kExactSet) {
      const auto& es = dynamic_cast<const ExactSetRuntimeFilter&>(*part);
      const auto& keys = es.Keys();
      if (exact_keys_ == nullptr || keys.size() < exact_keys_->size()) {
        exact_keys_ = &keys;
      }
      if (es.HasHashTable()) {
        single_exact = &es;
      }
      if (update_bounds) {
        keys.empty() ? (void)(reject_all_ = true)
                     : IntersectBounds(keys.front(), keys.back());
      }
    } else if (kind == RuntimeFilterKind::kBloom && collect_bloom) {
      if (const auto* bb =
              dynamic_cast<const BlockedBloomRuntimeFilter*>(part.get());
          bb != nullptr && !bb->disabled() && !bb->IsSplitBlock() &&
          !bb->Blocks().empty()) {
        single_blocked = bb;
      }
    }
  }
  if (!collect_bloom || reject_all_ || non_minmax != 1) {
    return;
  }
  if (single_blocked != nullptr) {
    blocked_bloom_words_ = single_blocked->Blocks().data();
    blocked_bloom_mask_ = single_blocked->BlockMask();
    blocked_bloom_only_ = true;
  } else if (single_exact != nullptr) {
    exact_set_only_ = single_exact;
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
  if (const auto* slot = ActiveSlot<ThreadBypassSlot, kThreadBypassSlots>()) {
    total += slot->pending;
  }
  return total;
}

double RuntimeFilterGroup::ObservedPassRate() const noexcept {
  uint64_t p = adaptive_probed_.load(kRlx);
  uint64_t pass = adaptive_passed_.load(kRlx);
  if (const auto* slot = ActiveSlot<ThreadSampleSlot, kThreadSampleSlots>()) {
    p += slot->probed;
    pass += slot->passed;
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

void RuntimeFilterGroup::FlushSampleDelta(
    uint64_t dp, uint64_t dpass, ThreadSampleSlot& slot) const noexcept {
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

void RuntimeFilterGroup::FlushSampleSlot(
    ThreadSampleSlot& slot) const noexcept {
  const uint32_t dp = std::exchange(slot.probed, 0);
  const uint32_t dpass = std::exchange(slot.passed, 0);
  if (dp == 0) {
    return;
  }
  FlushSampleDelta(dp, dpass, slot);
}

void RuntimeFilterGroup::RecordSampleRejectedBatchSlow(
    uint64_t n) const noexcept {
  const uint64_t gid = bypass_group_id_.load(kAcq);
  if (gid == 0) [[unlikely]] {
    return;
  }
  auto& slot =
      ThreadSlots<ThreadSampleSlot,
                  kThreadSampleSlots>()[gid & (kThreadSampleSlots - 1)];
  if (slot.group_id != gid) [[unlikely]] {
    InitSampleSlot(slot, gid);
  }
  if (slot.probed < slot.next_flush && n < slot.next_flush - slot.probed) {
    slot.probed += static_cast<uint32_t>(n);
    return;
  }
  const uint64_t dp = static_cast<uint64_t>(std::exchange(slot.probed, 0)) + n;
  const uint64_t dpass = std::exchange(slot.passed, 0);
  FlushSampleDelta(dp, dpass, slot);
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
  if (string_blocked_bloom_ != nullptr) {
    bytes += string_blocked_bloom_->MemoryBytes();
  }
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
    out = string_blocked_bloom_ != nullptr ? "string_blocked_bloom"
          : string_use_bloom_              ? "string_bloom"
                                           : "string_exact";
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
    parts.push_back(std::make_unique<MinMaxRuntimeFilter>(lo_, hi_, 0));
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
  SortUniqueKeys(distinct);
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

bool RuntimeFilterBuilder::CanUseDenseBitmap(int64_t lo, int64_t hi,
                                             size_t key_count,
                                             size_t* words_out) noexcept {
  return tinylamb::CanUseDenseBitmap(lo, hi, key_count, words_out);
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterBuilder::FromKeys(
    const std::vector<int64_t>& keys, size_t max_exact_keys) {
  RuntimeFilterBuilder builder;
  builder.Observe(keys);
  return builder.Build(false, max_exact_keys);
}

std::shared_ptr<const RuntimeFilterGroup>
RuntimeFilterGroup::FromBlockedBloomString(
    std::unique_ptr<BlockedBloomRuntimeFilter> bloom, bool case_insensitive,
    size_t distinct_keys) {
  if (bloom == nullptr || bloom->disabled() || bloom->Blocks().empty()) {
    return nullptr;
  }
  auto grp = std::make_shared<RuntimeFilterGroup>();
  grp->has_string_filter_ = true;
  grp->string_case_insensitive_ = case_insensitive;
  grp->string_distinct_keys_ = distinct_keys;
  grp->string_blocked_bloom_ = std::move(bloom);
  return grp;
}

bool RuntimeFilterGroup::RejectString(std::string_view key) const noexcept {
  if (reject_all_) [[unlikely]] {
    return true;
  }
  if (!has_string_filter_) {
    return false;
  }
  if (string_blocked_bloom_ != nullptr) {
    return string_blocked_bloom_->RejectHash(
        BlockedBloomRuntimeFilter::HashBytesKey(key, string_case_insensitive_));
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
    auto grp = std::make_shared<RuntimeFilterGroup>();
    grp->has_string_filter_ = true;
    grp->string_case_insensitive_ = case_insensitive_;
    grp->string_distinct_keys_ = keys_.size();
    grp->string_exact_ = keys_;
    return grp;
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
  auto grp = std::make_shared<RuntimeFilterGroup>();
  grp->has_string_filter_ = true;
  grp->string_use_bloom_ = true;
  grp->string_case_insensitive_ = case_insensitive_;
  grp->string_distinct_keys_ = keys_.size();
  grp->string_bloom_bits_ = std::move(words);
  grp->string_bloom_mask_ = bits - 1;
  return grp;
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
