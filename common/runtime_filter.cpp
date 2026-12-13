/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/runtime_filter.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <mutex>
#include <utility>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/string_util.hpp"

namespace tinylamb {

const char* RuntimeFilterKindName(RuntimeFilterKind kind) {
  switch (kind) {
    case RuntimeFilterKind::kExactSet:
      return "exact_set";
    case RuntimeFilterKind::kMinMax:
      return "min_max";
    case RuntimeFilterKind::kBloom:
      return "bloom";
    case RuntimeFilterKind::kRejectAll:
      return "reject_all";
    case RuntimeFilterKind::kDynamicFlat:
      return "dynamic_flat";
  }
  return "unknown";
}

ExactSetRuntimeFilter::ExactSetRuntimeFilter(
    std::vector<int64_t> sorted_distinct_keys, bool already_sorted_unique,
    bool skip_hash_table)
    : keys_(std::move(sorted_distinct_keys)) {
  if (!already_sorted_unique) {
    // Sorts (and dedupes) rather than trusting the caller: a set that is not
    // sorted turns binary_search into "reject everything", which would silently
    // drop join matches.
    std::ranges::sort(keys_);
    const auto last = std::ranges::unique(keys_);
    keys_.erase(last.begin(), last.end());
  }
  if (skip_hash_table || keys_.empty()) {
    return;
  }
  const size_t max_slots = std::bit_floor(table_.max_size());
  if (keys_.size() > std::numeric_limits<uint32_t>::max() ||
      keys_.size() > max_slots / 2 || max_slots < 16) {
    return;
  }
  // Linear probing at <= 50% load: expected ~1.5 probes for a hit and ~2.5
  // for a miss (the common Reject() path), even with a good hash.
  const size_t slots = std::bit_ceil(std::max(size_t{16}, keys_.size() * 2));
  table_.assign(slots, 0);
  table_mask_ = slots - 1;
  for (size_t i = 0; i < keys_.size(); ++i) {
    auto z = static_cast<uint64_t>(keys_[i]);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    z ^= z >> 31;
    size_t slot = z & table_mask_;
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
  // splitmix64 finalizer: probe keys arrive in data order, so the low bits
  // of the raw key must not decide the slot.
  auto z = static_cast<uint64_t>(key);
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  z ^= z >> 31;
  size_t slot = z & table_mask_;
  while (true) {
    const uint32_t index = table_[slot];
    if (index == 0) {
      return true;
    }
    if (keys_[index - 1] == key) {
      return false;
    }
    slot = (slot + 1) & table_mask_;
  }
}

MinMaxRuntimeFilter::MinMaxRuntimeFilter(int64_t lo, int64_t hi,
                                         size_t distinct_keys)
    : lo_(lo), hi_(hi), distinct_keys_(distinct_keys) {
  // An inverted enclosure would reject every key, including the build keys
  // themselves.  Clamp instead: soundness must never depend on the caller
  // passing lo <= hi.
  if (hi_ < lo_) {
    if (distinct_keys_ == 0) {
      // No build keys: the inverted enclosure is the empty-domain sentinel,
      // so reject every probe key (never widen it to the full INT64 range).
      lo_ = 1;
      hi_ = 0;  // key < 1 || 0 < key holds for every key
    } else {
      // Build keys exist, so rejecting everything would drop real matches:
      // treat the bounds as merely swapped.
      std::swap(lo_, hi_);
    }
  }
}

uint64_t BloomRuntimeFilter::Hash(int64_t key, unsigned probe) {
  // One splitmix64 finalizer per key; probe k > 0 advances the state by an
  // key-dependent odd stride, so keys colliding at the first position need
  // not collide at the second. Reject still pays for a single mix and inlines
  // the formula -- keep the two in sync.
  auto z = static_cast<uint64_t>(key);
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  z ^= z >> 31;
  return z + ((std::rotl(z, 32) | 1U) * probe);
}

size_t BloomRuntimeFilter::BitsForKeys(size_t distinct_keys) {
  size_t want = distinct_keys > std::numeric_limits<size_t>::max() / 10
                    ? std::numeric_limits<size_t>::max()
                    : distinct_keys * 10;
  want = std::max<size_t>(want, 512);
  constexpr uint64_t kMaxBloomBits =
      sizeof(size_t) >= 8 ? (uint64_t{1} << 34) : (uint64_t{1} << 30);
  size_t bits = 512;
  while (bits < want && static_cast<uint64_t>(bits) < kMaxBloomBits) {
    bits <<= 1U;
  }
  return bits;
}

BloomRuntimeFilter::BloomRuntimeFilter(std::vector<uint64_t> bits,
                                       size_t bit_count, size_t distinct_keys,
                                       size_t nominal_bit_count)
    : bits_(std::move(bits)),
      bits_view_(bits_),
      bit_count_(bit_count),
      distinct_keys_(distinct_keys),
      nominal_bit_count_(nominal_bit_count),
      mask_(bit_count - 1) {
  // A power-of-two bit count that the word vector actually covers is an
  // invariant of BitsForKeys. A non-conforming caller must not turn every
  // lookup into an out-of-bounds bit, and repairing by zeroing the bits would
  // reject every build key, so the only sound repair is to stop pruning.
  if (bit_count_ == 0 || (bit_count_ & (bit_count_ - 1)) != 0 ||
      bits_view_.size() * 64 < bit_count_) {
    bits_.clear();
    bits_.shrink_to_fit();
    bits_view_ = {};
    bit_count_ = 0;
    nominal_bit_count_ = 0;
    mask_ = 0;
    disabled_ = true;
  }
}

BloomRuntimeFilter::BloomRuntimeFilter(std::span<const uint64_t> borrowed_bits,
                                       size_t bit_count, size_t distinct_keys,
                                       size_t nominal_bit_count)
    : bits_view_(borrowed_bits),
      bit_count_(bit_count),
      distinct_keys_(distinct_keys),
      nominal_bit_count_(nominal_bit_count),
      mask_(bit_count - 1) {
  if (bit_count_ == 0 || (bit_count_ & (bit_count_ - 1)) != 0 ||
      bits_view_.size() * 64 < bit_count_) {
    bits_view_ = {};
    bit_count_ = 0;
    nominal_bit_count_ = 0;
    mask_ = 0;
    disabled_ = true;
  }
}

bool BloomRuntimeFilter::Reject(int64_t key) const {
  if (disabled_) [[unlikely]] {
    return false;
  }
  // Inlined Hash(): both bit addresses derive from one mix, so the two probe
  // loads issue in parallel instead of serializing on a second splitmix.
  auto z = static_cast<uint64_t>(key);
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  z ^= z >> 31;
  const size_t bit0 = static_cast<size_t>(z) & mask_;
  const size_t bit1 = static_cast<size_t>(z + (std::rotl(z, 32) | 1U)) & mask_;
  if ((bits_view_[bit0 >> 6] & (uint64_t{1} << (bit0 & 63))) == 0) {
    return true;
  }
  if ((bits_view_[bit1 >> 6] & (uint64_t{1} << (bit1 & 63))) == 0) {
    return true;
  }
  return false;
}

size_t BlockedBloomRuntimeFilter::WordsForKeys(size_t distinct_keys) {
  // Target ~12 bits/key (3 bits per 64-bit register block -> ~1.1% FPR),
  // rounded up to a power-of-two word count, minimum 8 words (512 bits).
  const size_t want_bits =
      distinct_keys > std::numeric_limits<size_t>::max() / 12
          ? std::numeric_limits<size_t>::max()
          : std::max<size_t>(512, distinct_keys * 12);
  const size_t want_words = (want_bits + 63) / 64;
  constexpr size_t kMaxWords =
      sizeof(size_t) >= 8 ? (size_t{1} << 28) : (size_t{1} << 24);
  size_t words = 8;
  while (words < want_words && words < kMaxWords) {
    words <<= 1U;
  }
  return words;
}

BlockedBloomRuntimeFilter::BlockedBloomRuntimeFilter(
    std::vector<uint64_t> blocks, size_t distinct_keys)
    : blocks_(std::move(blocks)),
      block_mask_(blocks_.empty() ? 0 : blocks_.size() - 1),
      distinct_keys_(distinct_keys) {
  if (blocks_.empty() || (blocks_.size() & (blocks_.size() - 1)) != 0) {
    blocks_.clear();
    blocks_.shrink_to_fit();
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

RuntimeFilterGroup::RuntimeFilterGroup(
    std::vector<std::unique_ptr<RuntimeFilter>> parts,
    const std::vector<int64_t>* sorted_distinct_keys)
    : parts_(std::move(parts)) {
  std::erase(parts_, nullptr);
  size_t non_minmax_parts = 0;
  const BlockedBloomRuntimeFilter* single_blocked = nullptr;
  const DynamicFlatRuntimeFilter* single_dff = nullptr;
  for (const auto& part : parts_) {
    switch (part->Kind()) {
      case RuntimeFilterKind::kRejectAll:
        reject_all_ = true;
        ++non_minmax_parts;
        break;
      case RuntimeFilterKind::kMinMax: {
        const auto& mm = dynamic_cast<const MinMaxRuntimeFilter&>(
            *part);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
        if (!has_bounds_) {
          has_bounds_ = true;
          lo_ = mm.Lo();
          hi_ = mm.Hi();
        } else {
          lo_ = std::max(lo_, mm.Lo());
          hi_ = std::min(hi_, mm.Hi());
        }
        break;
      }
      case RuntimeFilterKind::kExactSet: {
        ++non_minmax_parts;
        const auto& exact = dynamic_cast<const ExactSetRuntimeFilter&>(
            *part);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
        const auto& keys = exact.Keys();
        if ((exact_keys_ == nullptr) || keys.size() < exact_keys_->size()) {
          exact_keys_ = &keys;
        }
        if (keys.empty()) {
          reject_all_ = true;
        } else if (!has_bounds_) {
          has_bounds_ = true;
          lo_ = keys.front();
          hi_ = keys.back();
        } else {
          lo_ = std::max(lo_, keys.front());
          hi_ = std::min(hi_, keys.back());
        }
        break;
      }
      case RuntimeFilterKind::kBloom: {
        ++non_minmax_parts;
        if (const auto* bb =
                dynamic_cast<const BlockedBloomRuntimeFilter*>(part.get());
            bb != nullptr && !bb->disabled() && !bb->Blocks().empty()) {
          single_blocked = bb;
        }
        break;
      }
      case RuntimeFilterKind::kDynamicFlat: {
        ++non_minmax_parts;
        if (const auto* df =
                dynamic_cast<const DynamicFlatRuntimeFilter*>(part.get());
            df != nullptr && df->RawFilter() != nullptr) {
          single_dff = df;
        }
        break;
      }
    }
  }
  if (!reject_all_ && non_minmax_parts == 1 && single_blocked != nullptr) {
    blocked_bloom_words_ = single_blocked->Blocks().data();
    blocked_bloom_mask_ = single_blocked->BlockMask();
    blocked_bloom_only_ = true;
  } else if (!reject_all_ && non_minmax_parts == 1 && single_dff != nullptr) {
    dynamic_flat_filter_ = single_dff->RawFilter();
  }
  if (has_bounds_ && lo_ > hi_) {
    reject_all_ = true;
    return;
  }
  const std::vector<int64_t>* candidate_keys =
      sorted_distinct_keys != nullptr ? sorted_distinct_keys : exact_keys_;
  if (!reject_all_ && candidate_keys != nullptr && !candidate_keys->empty()) {
    if (!has_bounds_) {
      has_bounds_ = true;
      lo_ = candidate_keys->front();
      hi_ = candidate_keys->back();
    }
    if (lo_ <= hi_) {
      const uint64_t span =
          static_cast<uint64_t>(hi_) - static_cast<uint64_t>(lo_);
      const size_t max_dense_bytes =
          std::max<size_t>(4096, candidate_keys->size() * 128);
      if (span <= kMaxDenseSpan &&
          ((span >> 6) + 1) <= max_dense_bytes / sizeof(uint64_t)) {
        const auto words = static_cast<size_t>((span >> 6) + 1);
        dense_bits_.assign(words, 0);
        // dense_bits_ replaces the parts_ scan in Reject()/RejectRange(), so
        // every set bit must be justified by the parts' conjunction: a key a
        // part rejects keeps a clear bit even when the caller-supplied key
        // list contains it. Skipping the check (the old single_part heuristic)
        // is only sound when the parts provably accept every candidate, which
        // the constructor cannot know for arbitrary part sets.
        for (const int64_t k : *candidate_keys) {
          if (k < lo_ || k > hi_) {
            continue;
          }
          bool keep = true;
          for (const auto& part : parts_) {
            if (part->Reject(k)) {
              keep = false;
              break;
            }
          }
          if (!keep) {
            continue;
          }
          const uint64_t off =
              static_cast<uint64_t>(k) - static_cast<uint64_t>(lo_);
          dense_bits_[off >> 6] |= uint64_t{1} << (off & 63);
        }
        has_dense_bits_ = true;
      }
    }
  }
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
  std::erase(parts_, nullptr);
  for (const auto& part : parts_) {
    if (part->Kind() == RuntimeFilterKind::kRejectAll) {
      reject_all_ = true;
    }
    if (part->Kind() == RuntimeFilterKind::kExactSet) {
      const auto& exact = dynamic_cast<const ExactSetRuntimeFilter&>(
          *part);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
      const auto& keys = exact.Keys();
      if ((exact_keys_ == nullptr) || keys.size() < exact_keys_->size()) {
        exact_keys_ = &keys;
      }
    }
  }
  if (!has_dense_bits_ || reject_all_) {
    has_dense_bits_ = false;
    std::vector<uint64_t>().swap(dense_bits_);
  }
}

RuntimeFilterGroup::~RuntimeFilterGroup() {
  if (telemetry_rejected_sink_ != nullptr) {
    const uint64_t final_rejected =
        rejected_rows_.load(std::memory_order_relaxed);
    uint64_t cur = telemetry_rejected_sink_->load(std::memory_order_relaxed);
    while (cur < final_rejected &&
           !telemetry_rejected_sink_->compare_exchange_weak(
               cur, final_rejected, std::memory_order_release,
               std::memory_order_relaxed)) {
    }
  }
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
  for (const std::unique_ptr<RuntimeFilter>& part : parts_) {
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
  for (const std::unique_ptr<RuntimeFilter>& part : parts_) {
    bytes += part->MemoryBytes();
  }
  return bytes;
}

std::string RuntimeFilterGroup::Describe() const {
  if (has_string_filter_) {
    std::string out = string_use_bloom_ ? "string_bloom" : "string_exact";
    if (string_case_insensitive_) {
      out += "(ci)";
    }
    out += " keys=" + std::to_string(DistinctKeys()) +
           " bytes=" + std::to_string(MemoryBytes());
    return out;
  }
  if (parts_.empty()) {
    return "none";
  }
  std::vector<std::string> names;
  names.reserve(parts_.size());
  for (const std::unique_ptr<RuntimeFilter>& part : parts_) {
    names.emplace_back(RuntimeFilterKindName(part->Kind()));
  }
  std::sort(names.begin(), names.end());
  std::string out;
  for (size_t i = 0; i < names.size(); ++i) {
    if (i != 0) {
      out.push_back('+');
    }
    out.append(names[i]);
  }
  out.append(" keys=");
  out.append(std::to_string(DistinctKeys()));
  out.append(" bytes=");
  out.append(std::to_string(MemoryBytes()));
  return out;
}

void RuntimeFilterBuilder::MaybeInitOverflowDff() {
  if (overflow_dff_ != nullptr || overflow_dff_saturated_) {
    return;
  }
  size_t max_dff_bytes = DynamicFlatFilter::kDefaultMaxMemoryBytes;
  const size_t proc_limit = ProcessMemoryBudget::Global().Limit();
  if (proc_limit > 0) {
    max_dff_bytes = std::min<size_t>(max_dff_bytes, proc_limit / 32);
  }
  if (max_dff_bytes < 4096) {
    overflow_dff_saturated_ = true;
    return;
  }
  overflow_dff_ = std::make_shared<DynamicFlatFilter>(
      std::max<size_t>(max_tracked_keys_, 4096), max_dff_bytes,
      /*deduplicate=*/true);
  for (const int64_t prev : keys_) {
    overflow_dff_->Insert(static_cast<uint64_t>(prev));
    if (overflow_dff_->Saturated()) {
      overflow_dff_saturated_ = true;
      overflow_dff_.reset();
      return;
    }
  }
}

void RuntimeFilterBuilder::Observe(int64_t key) {
  if (observations_ < std::numeric_limits<size_t>::max()) {
    ++observations_;
  }
  if (!has_key_) {
    has_key_ = true;
    lo_ = key;
    hi_ = key;
  } else {
    lo_ = std::min(lo_, key);
    hi_ = std::max(hi_, key);
  }
  if (overflowed_ || keys_.size() >= max_tracked_keys_) {
    overflowed_ = true;
    if (enable_dynamic_flat_on_overflow_ && !overflow_dff_saturated_) {
      MaybeInitOverflowDff();
      if (overflow_dff_ != nullptr) {
        overflow_dff_->Insert(static_cast<uint64_t>(key));
        if (overflow_dff_->Saturated()) {
          overflow_dff_saturated_ = true;
          overflow_dff_.reset();
        }
      }
    }
    if (!keys_.empty()) {
      keys_.clear();
      keys_.shrink_to_fit();
    }
    return;
  }
  // The key set is only ever read (deduped, sorted) at Build() time, so
  // append here keeps Observe O(1) and avoids a hash table per join.
  keys_.push_back(key);
}

void RuntimeFilterBuilder::Observe(std::span<const int64_t> keys) {
  if (keys.empty()) {
    return;
  }
  observations_ +=
      std::min(keys.size(), std::numeric_limits<size_t>::max() - observations_);
  int64_t low = keys.front(), high = keys.front();
  for (int64_t key : keys) {
    low = std::min(low, key);
    high = std::max(high, key);
  }
  lo_ = has_key_ ? std::min(lo_, low) : low;
  hi_ = has_key_ ? std::max(hi_, high) : high;
  has_key_ = true;
  if (overflowed_ || keys.size() > max_tracked_keys_ - keys_.size()) {
    overflowed_ = true;
    if (enable_dynamic_flat_on_overflow_ && !overflow_dff_saturated_) {
      MaybeInitOverflowDff();
      if (overflow_dff_ != nullptr) {
        for (const int64_t k : keys) {
          overflow_dff_->Insert(static_cast<uint64_t>(k));
          if (overflow_dff_->Saturated()) {
            overflow_dff_saturated_ = true;
            overflow_dff_.reset();
            break;
          }
        }
      }
    }
    std::vector<int64_t>().swap(keys_);
    return;
  }
  keys_.insert(keys_.end(), keys.begin(), keys.end());
}

void RuntimeFilterBuilder::ObserveNull() {
  if (observations_ < std::numeric_limits<size_t>::max()) {
    ++observations_;
  }
  saw_null_ = true;
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterBuilder::Build(
    bool allow_reject_all, size_t max_exact_keys) const {
  if (observations_ == 0 || !has_key_) {
    // Either nothing was observed at all, or every observed build key was
    // NULL: no probe row can match an equi-join.
    if (!allow_reject_all) {
      return nullptr;
    }
    std::vector<std::unique_ptr<RuntimeFilter>> reject_all;
    reject_all.push_back(std::make_unique<RejectAllRuntimeFilter>());
    return std::make_shared<const RuntimeFilterGroup>(std::move(reject_all));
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
  if (lo_ <= hi_) {
    const uint64_t span =
        static_cast<uint64_t>(hi_) - static_cast<uint64_t>(lo_);
    const size_t max_dense_bytes = std::max<size_t>(4096, keys_.size() * 128);
    if (span <= RuntimeFilterGroup::kMaxDenseSpan && keys_.size() > 64 &&
        ((span >> 6) + 1) <= max_dense_bytes / sizeof(uint64_t)) {
      const auto words = static_cast<size_t>((span >> 6) + 1);
      std::vector<uint64_t> dense_bits(words, 0);
      size_t distinct_count = 0;
      const auto base_u = static_cast<uint64_t>(lo_);
      for (const int64_t key : keys_) {
        if (key < lo_ || key > hi_) {
          continue;
        }
        const uint64_t off = static_cast<uint64_t>(key) - base_u;
        const uint64_t mask = uint64_t{1} << (off & 63);
        uint64_t& word = dense_bits[off >> 6];
        if ((word & mask) == 0) {
          word |= mask;
          ++distinct_count;
        }
      }
      if (distinct_count <= max_exact_keys) {
        std::vector<int64_t> distinct;
        distinct.reserve(distinct_count);
        for (size_t w = 0; w < words; ++w) {
          uint64_t bits = dense_bits[w];
          const uint64_t word_base = base_u + (static_cast<uint64_t>(w) << 6);
          while (bits != 0) {
            const auto bit = static_cast<uint64_t>(std::countr_zero(bits));
            distinct.push_back(static_cast<int64_t>(word_base + bit));
            bits &= bits - 1;
          }
        }
        parts.push_back(std::make_unique<ExactSetRuntimeFilter>(
            std::move(distinct), /*already_sorted_unique=*/true,
            /*skip_hash_table=*/true));
        return std::make_shared<const RuntimeFilterGroup>(
            std::move(parts), std::move(dense_bits), lo_, hi_);
      }
      // The dense span overflowed into the MinMax+stub-Bloom fallback: the
      // stub rejects nothing (all bits set) and owns only 64 bytes, so it
      // reports its resident footprint -- not the nominal size a real Bloom
      // for these keys would have taken.
      parts.push_back(
          std::make_unique<MinMaxRuntimeFilter>(lo_, hi_, distinct_count));
      parts.push_back(std::make_unique<BloomRuntimeFilter>(
          std::vector<uint64_t>(8, ~uint64_t{0}), 512, distinct_count));
      return std::make_shared<const RuntimeFilterGroup>(
          std::move(parts), std::move(dense_bits), lo_, hi_);
    }
  }
  // Large key sets (>1M observations and above the exact-set cap): build the
  // MinMax + Bloom filter directly in O(N) without paying O(N log N) sort +
  // copy. Duplicate keys simply set the same Bloom bits, preserving soundness.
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
  // `distinct` is sorted, so the enclosure is its first/last element.
  const int64_t lo = distinct.front();
  const int64_t hi = distinct.back();

  if (distinct.size() <= max_exact_keys) {
    parts.push_back(std::make_unique<ExactSetRuntimeFilter>(
        std::move(distinct), /*already_sorted_unique=*/true));
    return std::make_shared<const RuntimeFilterGroup>(std::move(parts));
  }
  parts.push_back(
      std::make_unique<MinMaxRuntimeFilter>(lo, hi, distinct.size()));
  parts.push_back(
      BlockedBloomRuntimeFilter::BuildFromKeys(distinct, distinct.size()));
  return std::make_shared<const RuntimeFilterGroup>(std::move(parts),
                                                    &distinct);
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterBuilder::FromKeys(
    const std::vector<int64_t>& keys, size_t max_exact_keys) {
  RuntimeFilterBuilder builder;
  for (const int64_t key : keys) {
    builder.Observe(key);
  }
  return builder.Build(false, max_exact_keys);
}

namespace {

std::string FoldStringKey(std::string_view key, bool case_insensitive) {
  if (!case_insensitive) {
    return std::string(key);
  }
  return AsciiToLower(key);
}

// Single-pass 64-bit word hash for string Bloom filters (with optional SWAR
// ASCII case folding). Both probe bit positions derive from this single mix,
// avoiding two separate byte-by-byte FNV-1a passes per key.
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
    w ^= w >> 47;
    w *= kMul;
    h ^= w;
    h *= kMul;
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
    h ^= tail;
    h *= kMul;
  }
  h ^= h >> 47;
  h *= kMul;
  h ^= h >> 47;
  return h;
}

struct StoredPushdownEntry {
  std::string table_name;
  std::vector<slot_t> columns;
  bool is_string{false};
  bool is_composite{false};
  size_t distinct_keys{0};
  // Weak reference plus a tiny 8-byte atomic sink so the telemetry registry
  // never keeps multi-MiB RuntimeFilterGroup bitmaps/Blooms alive after query
  // completion.
  std::weak_ptr<const RuntimeFilterGroup> group;
  std::shared_ptr<std::atomic<uint64_t>> final_rejected_rows;
};

struct PushdownRegistry {
  // Disabled by default in production so scans pay zero mutex overhead and
  // retain zero entries; enabled on demand by
  // ResetRuntimeFilterPushdownTelemetry() in tests.
  std::atomic<bool> enabled{false};
  std::mutex mu;
  std::vector<StoredPushdownEntry> entries;
};

PushdownRegistry& GetPushdownRegistry() {
  static PushdownRegistry reg;
  return reg;
}

}  // namespace

bool RuntimeFilterGroup::RejectString(std::string_view key) const noexcept {
  if (reject_all_) [[unlikely]] {
    return true;
  }
  if (!has_string_filter_) {
    return false;
  }
  if (string_use_bloom_) {
    const uint64_t h = HashStringBase(key, string_case_insensitive_);
    const uint64_t stride = std::rotl(h, 32) | 1U;
    for (unsigned probe = 0; probe < BloomRuntimeFilter::kHashProbes; ++probe) {
      const size_t bit =
          static_cast<size_t>(h + (stride * probe)) & string_bloom_mask_;
      if ((string_bloom_bits_[bit >> 6] & (uint64_t{1} << (bit & 63))) == 0) {
        return true;
      }
    }
    return false;
  }
  try {
    const std::string folded = FoldStringKey(key, string_case_insensitive_);
    return !string_exact_.contains(folded);
  } catch (...) {
    return false;
  }
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterGroup::FromStringExact(
    std::unordered_set<std::string> exact, bool case_insensitive) {
  auto grp = std::make_shared<RuntimeFilterGroup>();
  grp->has_string_filter_ = true;
  grp->string_case_insensitive_ = case_insensitive;
  grp->string_use_bloom_ = false;
  grp->string_distinct_keys_ = exact.size();
  grp->string_exact_ = std::move(exact);
  return grp;
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterGroup::FromStringBloom(
    std::vector<uint64_t> bits, size_t bit_count, size_t distinct_keys,
    bool case_insensitive) {
  auto grp = std::make_shared<RuntimeFilterGroup>();
  // Match BloomRuntimeFilter's invariant: `bit_count` must be a non-zero power
  // of two fully covered by `bits`. On non-conforming input, disable string
  // pruning rather than allowing RejectString to read past
  // `string_bloom_bits_`.
  const size_t required_words =
      (bit_count >> 6) + static_cast<size_t>((bit_count & 63) != 0);
  if (bit_count == 0 || (bit_count & (bit_count - 1)) != 0 ||
      bits.size() < required_words) {
    grp->has_string_filter_ = false;
    grp->string_use_bloom_ = false;
    grp->string_case_insensitive_ = case_insensitive;
    grp->string_distinct_keys_ = 0;
    grp->string_bloom_mask_ = 0;
    return grp;
  }
  grp->has_string_filter_ = true;
  grp->string_case_insensitive_ = case_insensitive;
  grp->string_use_bloom_ = true;
  grp->string_distinct_keys_ = distinct_keys;
  grp->string_bloom_bits_ = std::move(bits);
  grp->string_bloom_mask_ = bit_count - 1;
  return grp;
}

void StringRuntimeFilterBuilder::Observe(std::string_view key) {
  if (observations_ < std::numeric_limits<size_t>::max()) {
    ++observations_;
  }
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
  if (observations_ < std::numeric_limits<size_t>::max()) {
    ++observations_;
  }
  saw_null_ = true;
}

std::shared_ptr<const RuntimeFilterGroup> StringRuntimeFilterBuilder::Build(
    bool allow_reject_all) const {
  if (overflowed_) {
    return nullptr;
  }
  if (keys_.empty()) {
    if (!allow_reject_all) {
      return nullptr;
    }
    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    parts.push_back(std::make_unique<RejectAllRuntimeFilter>());
    return std::make_shared<const RuntimeFilterGroup>(std::move(parts));
  }
  if (keys_.size() <= kMaxExactStringKeys) {
    return RuntimeFilterGroup::FromStringExact(keys_, case_insensitive_);
  }
  const size_t bits = BloomRuntimeFilter::BitsForKeys(keys_.size());
  std::vector<uint64_t> words(bits / 64, 0);
  for (const std::string& k : keys_) {
    // Keys in `keys_` are already folded according to `case_insensitive_`.
    const uint64_t h = HashStringBase(k, false);
    const uint64_t stride = std::rotl(h, 32) | 1U;
    for (unsigned probe = 0; probe < BloomRuntimeFilter::kHashProbes; ++probe) {
      const size_t bit = static_cast<size_t>(h + (stride * probe)) & (bits - 1);
      words[bit >> 6] |= (uint64_t{1} << (bit & 63));
    }
  }
  return RuntimeFilterGroup::FromStringBloom(std::move(words), bits,
                                             keys_.size(), case_insensitive_);
}

void RecordRuntimeFilterPushdown(
    std::string table_name, std::vector<slot_t> columns, bool is_string,
    bool is_composite, std::shared_ptr<const RuntimeFilterGroup> group) {
  auto& reg = GetPushdownRegistry();
  if (!reg.enabled.load(std::memory_order_acquire) || !group) {
    return;
  }
  std::scoped_lock lk(reg.mu);
  if (!reg.enabled.load(std::memory_order_relaxed)) {
    return;
  }
  if (group->telemetry_rejected_sink_ == nullptr) {
    group->telemetry_rejected_sink_ =
        std::make_shared<std::atomic<uint64_t>>(group->RejectedRows());
    group->telemetry_rejected_ptr_.store(group->telemetry_rejected_sink_.get(),
                                         std::memory_order_release);
  }
  if (reg.entries.size() >= 256) {
    reg.entries.erase(reg.entries.begin());
  }
  reg.entries.push_back(StoredPushdownEntry{
      .table_name = std::move(table_name),
      .columns = std::move(columns),
      .is_string = is_string,
      .is_composite = is_composite,
      .distinct_keys = group->DistinctKeys(),
      .group = group,
      .final_rejected_rows = group->telemetry_rejected_sink_,
  });
}

std::vector<RuntimeFilterPushdownRecord> GetRuntimeFilterPushdownTelemetry() {
  auto& reg = GetPushdownRegistry();
  std::scoped_lock lk(reg.mu);
  std::vector<RuntimeFilterPushdownRecord> out;
  out.reserve(reg.entries.size());
  for (const auto& e : reg.entries) {
    uint64_t rejected = 0;
    if (const auto live = e.group.lock()) {
      rejected = live->RejectedRows();
    } else if (e.final_rejected_rows != nullptr) {
      rejected = e.final_rejected_rows->load(std::memory_order_acquire);
    }
    out.push_back(RuntimeFilterPushdownRecord{
        .table_name = e.table_name,
        .columns = e.columns,
        .is_string = e.is_string,
        .is_composite = e.is_composite,
        .distinct_keys = e.distinct_keys,
        .rejected_rows = rejected,
    });
  }
  return out;
}

void ResetRuntimeFilterPushdownTelemetry() {
  auto& reg = GetPushdownRegistry();
  std::scoped_lock lk(reg.mu);
  reg.entries.clear();
  reg.enabled.store(true, std::memory_order_release);
}

void DisableRuntimeFilterPushdownTelemetry() {
  auto& reg = GetPushdownRegistry();
  std::scoped_lock lk(reg.mu);
  reg.enabled.store(false, std::memory_order_release);
  reg.entries.clear();
}

}  // namespace tinylamb
