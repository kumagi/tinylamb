/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/runtime_filter.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstring>
#include <limits>
#include <mutex>
#include <new>
#include <shared_mutex>
#include <stdexcept>
#include <utility>

#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/string_util.hpp"

namespace tinylamb {

namespace runtime_filter_detail {

FilterMemoryCharge::FilterMemoryCharge(QueryMemoryGrant* grant,
                                       bool allow_auto_grow) noexcept
    : grant_(grant),
      alive_(grant != nullptr
                 ? grant->LifetimeToken()
                 : std::weak_ptr<const QueryMemoryGrant::LifetimeAnchor>{}),
      allow_auto_grow_(allow_auto_grow) {}

FilterMemoryCharge::FilterMemoryCharge(FilterMemoryCharge&& other) noexcept
    : grant_(std::exchange(other.grant_, nullptr)),
      alive_(std::move(other.alive_)),
      global_(std::move(other.global_)),
      held_bytes_(std::exchange(other.held_bytes_, 0)),
      allow_auto_grow_(std::exchange(other.allow_auto_grow_, true)) {}

FilterMemoryCharge& FilterMemoryCharge::operator=(
    FilterMemoryCharge&& other) noexcept {
  if (this != &other) {
    ReleaseAll();
    grant_ = std::exchange(other.grant_, nullptr);
    alive_ = std::move(other.alive_);
    global_ = std::move(other.global_);
    held_bytes_ = std::exchange(other.held_bytes_, 0);
    allow_auto_grow_ = std::exchange(other.allow_auto_grow_, true);
  }
  return *this;
}

bool FilterMemoryCharge::Reserve(size_t bytes) noexcept {
  if (bytes == 0) {
    return true;
  }
  if (bytes > std::numeric_limits<size_t>::max() - held_bytes_) {
    return false;
  }
  if (grant_ == nullptr) {
    if (!global_.TryAdd(bytes)) {
      return false;
    }
    held_bytes_ += bytes;
    return true;
  }
  const auto anchor = alive_.lock();
  if (!anchor) {
    return false;
  }
  try {
    std::shared_lock<std::shared_mutex> lk(anchor->mu);
    if (!anchor->alive) {
      return false;
    }
    if (!grant_->Unlimited()) {
      const size_t granted = grant_->GrantedBytes();
      const size_t used = grant_->UsedBytes();
      const size_t avail = granted > used ? (granted - used) : 0;
      if (bytes > avail) {
        if (allow_auto_grow_ && grant_->AllowAutoGrow() &&
            !grant_->SpillRequested() &&
            !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
            ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0) {
          // Pre-grow the exact deficit so TryConsume does not record a
          // spurious grant_denial when growth succeeds.
          (void)grant_->TryGrow(bytes - avail);
        } else {
          return false;
        }
      }
    }
    if (!grant_->TryConsume(bytes)) {
      return false;
    }
    held_bytes_ += bytes;
    return true;
  } catch (...) {
    return false;
  }
}

void FilterMemoryCharge::Release(size_t bytes) noexcept {
  const size_t n = std::min(bytes, held_bytes_);
  if (n == 0) {
    return;
  }
  held_bytes_ -= n;
  if (grant_ == nullptr) {
    global_.Release(n);
    return;
  }
  if (const auto anchor = alive_.lock()) {
    try {
      std::shared_lock<std::shared_mutex> lk(anchor->mu);
      if (anchor->alive) {
        grant_->ReleaseConsumed(n);
      }
    } catch (...) {
    }
  }
}

void FilterMemoryCharge::ReleaseAll() noexcept { Release(held_bytes_); }

FilterMemoryCharge FilterMemoryCharge::SpawnChild(
    bool allow_auto_grow) const noexcept {
  FilterMemoryCharge child;
  child.grant_ = grant_;
  child.alive_ = alive_;
  child.allow_auto_grow_ = allow_auto_grow;
  return child;
}

size_t FilterMemoryCharge::TransferTo(FilterMemoryCharge& dst,
                                      size_t bytes) noexcept {
  const size_t n = std::min(bytes, held_bytes_);
  if (n == 0 || this == &dst || grant_ != dst.grant_ ||
      n > std::numeric_limits<size_t>::max() - dst.held_bytes_) {
    return 0;
  }
  if (grant_ == nullptr) {
    const size_t moved = global_.TransferTo(dst.global_, n);
    held_bytes_ -= moved;
    dst.held_bytes_ += moved;
    return moved;
  }
  if (alive_.owner_before(dst.alive_) || dst.alive_.owner_before(alive_)) {
    return 0;
  }
  held_bytes_ -= n;
  dst.held_bytes_ += n;
  return n;
}

}  // namespace runtime_filter_detail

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

void SortUniqueKeysParallel(
    std::vector<int64_t>& keys,
    const runtime_filter_detail::FilterMemoryCharge& account) {
  constexpr size_t kMinParallelKeys = 65536;
  constexpr size_t kKeysPerWorker = 32768;
  const size_t n = keys.size();
  if (n < kMinParallelKeys) {
    SortUniqueKeys(keys);
    return;
  }
  const size_t workers = ParallelWorkerCount(n / kKeysPerWorker);
  if (workers <= 1) {
    SortUniqueKeys(keys);
    return;
  }
  struct Run {
    size_t begin{0};
    size_t end{0};
  };
  std::vector<Run> runs;
  try {
    runs.resize(workers);
  } catch (const std::bad_alloc&) {
    SortUniqueKeys(keys);
    return;
  }
  const size_t stride = (n / workers) + (n % workers != 0 ? 1U : 0U);
  for (size_t w = 0; w < workers; ++w) {
    const size_t beg = std::min(n, w * stride);
    runs[w] = {beg, std::min(n, beg + stride)};
  }
  const Status sort_st = RunParallelTasks(workers, [&](size_t w) {
    const size_t beg = runs[w].begin;
    const size_t end = runs[w].end;
    if (beg >= end) {
      return;
    }
    int64_t* first = keys.data() + beg;
    int64_t* last = keys.data() + end;
    std::sort(first, last);
    runs[w].end = beg + static_cast<size_t>(std::unique(first, last) - first);
  });
  if (!sort_st.ok()) {
    SortUniqueKeys(keys);
    return;
  }
  std::erase_if(runs, [](const Run& r) { return r.begin >= r.end; });
  if (runs.empty()) {
    keys.clear();
    return;
  }
  size_t total = 0;
  for (Run& r : runs) {
    const size_t len = r.end - r.begin;
    if (r.begin != total) {
      std::memmove(keys.data() + total, keys.data() + r.begin,
                   len * sizeof(int64_t));
    }
    r.begin = total;
    r.end = total + len;
    total += len;
  }
  keys.resize(total);
  if (runs.size() == 1) {
    return;
  }
  // Use budgeted scratch for O(log W) parallel pairwise merge+unique; fall
  // back to in-place merging when scratch cannot be reserved or allocated.
  const size_t scratch_bytes = MulSat(total, sizeof(int64_t));
  runtime_filter_detail::FilterMemoryCharge scratch_charge =
      account.SpawnChild(/*allow_auto_grow=*/false);
  std::vector<int64_t> tmp;
  bool have_tmp = false;
  if (scratch_bytes < std::numeric_limits<size_t>::max() &&
      scratch_charge.Reserve(scratch_bytes)) {
    try {
      tmp.resize(total);
      have_tmp = true;
    } catch (const std::bad_alloc&) {
      std::vector<int64_t>().swap(tmp);
      scratch_charge.ReleaseAll();
    }
  }
  if (have_tmp) {
    std::vector<int64_t>* src = &keys;
    std::vector<int64_t>* dst = &tmp;
    bool merge_ok = true;
    try {
      while (runs.size() > 1) {
        const size_t pairs = (runs.size() + 1U) / 2U;
        std::vector<Run> next_runs(pairs);
        const Status merge_st = RunParallelTasks(pairs, [&](size_t p) {
          const Run& a = runs[p * 2U];
          const size_t out_beg = a.begin;
          if ((p * 2U) + 1U >= runs.size()) {
            const size_t len = a.end - a.begin;
            std::memcpy(dst->data() + out_beg, src->data() + a.begin,
                        len * sizeof(int64_t));
            next_runs[p] = {out_beg, out_beg + len};
            return;
          }
          const Run& b = runs[(p * 2U) + 1U];
          int64_t* out_first = dst->data() + out_beg;
          int64_t* out_end =
              std::merge(src->data() + a.begin, src->data() + a.end,
                         src->data() + b.begin, src->data() + b.end, out_first);
          out_end = std::unique(out_first, out_end);
          next_runs[p] = {out_beg,
                          out_beg + static_cast<size_t>(out_end - out_first)};
        });
        if (!merge_st.ok()) {
          merge_ok = false;
          break;
        }
        runs = std::move(next_runs);
        std::swap(src, dst);
      }
    } catch (const std::bad_alloc&) {
      merge_ok = false;
    }
    if (merge_ok) {
      const size_t final_len = runs[0].end;
      if (src == &tmp && final_len > 0) {
        std::memcpy(keys.data(), tmp.data(), final_len * sizeof(int64_t));
      }
      keys.resize(final_len);
      std::vector<int64_t>().swap(tmp);
      scratch_charge.ReleaseAll();
      return;
    }
    // Compact surviving runs back into `keys` before freeing `tmp`.
    size_t restored = 0;
    for (const Run& r : runs) {
      const size_t len = r.end - r.begin;
      if (src == &tmp) {
        std::memcpy(keys.data() + restored, tmp.data() + r.begin,
                    len * sizeof(int64_t));
      } else if (r.begin != restored) {
        std::memmove(keys.data() + restored, keys.data() + r.begin,
                     len * sizeof(int64_t));
      }
      restored += len;
    }
    keys.resize(restored);
    std::vector<int64_t>().swap(tmp);
    scratch_charge.ReleaseAll();
    SortUniqueKeys(keys);
    return;
  }
  while (runs.size() > 1) {
    size_t out_i = 0;
    for (size_t i = 0; i + 1 < runs.size(); i += 2) {
      const Run& a = runs[i];
      const Run& b = runs[i + 1];
      std::inplace_merge(keys.data() + a.begin, keys.data() + a.end,
                         keys.data() + b.end);
      runs[out_i++] = {a.begin, b.end};
    }
    if ((runs.size() & 1U) != 0U) {
      runs[out_i++] = runs.back();
    }
    runs.resize(out_i);
  }
  const auto last = std::ranges::unique(keys);
  keys.erase(last.begin(), last.end());
}

size_t CountSetBitsParallel(std::span<const uint64_t> words) noexcept {
  constexpr size_t kMinParallelWords = 16384;
  constexpr size_t kWordsPerWorker = 8192;
  const size_t n = words.size();
  if (n >= kMinParallelWords) {
    const size_t workers = ParallelWorkerCount(n / kWordsPerWorker);
    if (workers >= 2) {
      try {
        struct alignas(64) CountSlot {
          size_t value{0};
        };
        std::vector<CountSlot> counts(workers);
        const size_t stride = (n / workers) + (n % workers != 0 ? 1U : 0U);
        const Status st = RunParallelTasks(workers, [&](size_t w) {
          const size_t beg = std::min(n, w * stride);
          const size_t end = std::min(n, beg + stride);
          size_t local = 0;
          for (size_t i = beg; i < end; ++i) {
            local += static_cast<size_t>(std::popcount(words[i]));
          }
          counts[w].value = local;
        });
        if (st.ok()) {
          size_t total = 0;
          for (const CountSlot& c : counts) {
            total += c.value;
          }
          return total;
        }
      } catch (const std::bad_alloc&) {
      }
    }
  }
  size_t total = 0;
  for (const uint64_t w : words) {
    total += static_cast<size_t>(std::popcount(w));
  }
  return total;
}

double EstimatedBloomFprForBytes(size_t distinct_keys, size_t bytes,
                                 bool split_block) noexcept {
  if (bytes == 0 || distinct_keys == 0) {
    return 0.0;
  }
  const double total_bits = static_cast<double>(MulSat(bytes, size_t{8}));
  const double probes = split_block ? 8.0 : 3.0;
  const double fill =
      -std::expm1((-probes * static_cast<double>(distinct_keys)) / total_bits);
  if (split_block) {
    const double f2 = fill * fill;
    const double f4 = f2 * f2;
    return f4 * f4;
  }
  return fill * fill * fill;
}

std::unique_ptr<BlockedBloomRuntimeFilter> TryCreateBudgetedBloom(
    size_t expected_keys, size_t max_bytes,
    const runtime_filter_detail::FilterMemoryCharge& account,
    bool allow_auto_grow, bool split_block,
    size_t min_distinct_for_fpr = 0) noexcept {
  const size_t min_bytes = split_block
                               ? BlockedBloomRuntimeFilter::kSplitBlockBytes
                               : sizeof(uint64_t);
  size_t try_bytes = BlockedBloomRuntimeFilter::BoundedBytesForKeys(
      expected_keys, max_bytes, split_block);
  while (try_bytes >= min_bytes) {
    if (min_distinct_for_fpr > 0 &&
        EstimatedBloomFprForBytes(min_distinct_for_fpr, try_bytes,
                                  split_block) >
            BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr) {
      return nullptr;
    }
    if (auto bb = BlockedBloomRuntimeFilter::CreateBudgetedWithCharge(
            expected_keys, try_bytes, account.SpawnChild(allow_auto_grow),
            split_block)) {
      return bb;
    }
    if (try_bytes == min_bytes) {
      break;
    }
    try_bytes /= 2U;
  }
  return nullptr;
}

void InsertKeysIntoBlockedBloom(
    std::span<const int64_t> keys, BlockedBloomRuntimeFilter& bloom,
    const runtime_filter_detail::FilterMemoryCharge& account,
    size_t distinct_count_to_add) noexcept {
  const auto dst_span = bloom.MutableBlocks();
  if (keys.empty() || dst_span.empty()) {
    return;
  }
  uint64_t* dst = dst_span.data();
  const uint64_t block_mask = bloom.BlockMask();
  const bool split_block = bloom.IsSplitBlock();
  const size_t block_words =
      split_block ? BlockedBloomRuntimeFilter::kSplitBlockWords : size_t{1};
  const size_t num_blocks = static_cast<size_t>(block_mask) + 1U;
  // Require at least 8 uint64_t words (64-byte cache line) per partition so
  // disjoint partition writers never share cache lines or touch atomics.
  const size_t total_lines = (num_blocks * block_words) / 8U;
  constexpr size_t kMinParallelKeys = 65536;
  constexpr size_t kKeysPerWorker = 32768;
  constexpr size_t kBatch = 16384;
  const size_t dop = keys.size() >= kMinParallelKeys
                         ? ParallelWorkerCount(keys.size() / kKeysPerWorker)
                         : 1U;
  const size_t num_parts = (dop >= 2U && total_lines >= 2U)
                               ? std::bit_floor(std::min(dop, total_lines))
                               : 1U;
  bool done_parallel = false;
  if (num_parts >= 2U) {
    const size_t pp1 = num_parts + 1U;
    const size_t counts_bytes =
        MulSat(MulSat(num_parts, pp1), sizeof(uint32_t));
    const size_t cursor_bytes =
        MulSat(MulSat(num_parts, num_parts), sizeof(uint32_t));
    const size_t buf_bytes =
        MulSat(MulSat(num_parts, kBatch), sizeof(uint64_t));
    constexpr size_t kMaxSz = std::numeric_limits<size_t>::max();
    const size_t meta_bytes = counts_bytes > kMaxSz - cursor_bytes
                                  ? kMaxSz
                                  : counts_bytes + cursor_bytes;
    const size_t need =
        meta_bytes > kMaxSz - buf_bytes ? kMaxSz : meta_bytes + buf_bytes;
    runtime_filter_detail::FilterMemoryCharge scratch_charge =
        account.SpawnChild(/*allow_auto_grow=*/false);
    std::vector<uint32_t> counts;
    std::vector<uint32_t> cursor;
    std::vector<uint64_t> buf;
    if (need < kMaxSz && scratch_charge.Reserve(need)) {
      bool alloc_ok = false;
      try {
        counts.assign(num_parts * pp1, 0U);
        cursor.resize(num_parts * num_parts);
        buf.resize(num_parts * kBatch);
        alloc_ok = true;
      } catch (const std::bad_alloc&) {
        std::vector<uint32_t>().swap(counts);
        std::vector<uint32_t>().swap(cursor);
        std::vector<uint64_t>().swap(buf);
        scratch_charge.ReleaseAll();
      }
      if (alloc_ok) {
        const unsigned part_shift = static_cast<unsigned>(
            std::countr_zero(num_blocks) - std::countr_zero(num_parts));
        const size_t stride = (keys.size() / num_parts) +
                              (keys.size() % num_parts != 0 ? 1U : 0U);
        done_parallel = true;
        for (size_t off = 0; off < stride; off += kBatch) {
          const Status p1 = RunParallelTasks(num_parts, [&](size_t s) {
            const size_t sbeg = std::min(keys.size(), (s * stride) + off);
            const size_t send =
                std::min({keys.size(), (s + 1U) * stride, sbeg + kBatch});
            const size_t take = send - sbeg;
            uint32_t* cnt = counts.data() + (s * pp1);
            std::fill(cnt, cnt + pp1, 0U);
            if (take == 0) {
              return;
            }
            const int64_t* src = keys.data() + sbeg;
            for (size_t j = 0; j < take; ++j) {
              const uint64_t h = BlockedBloomRuntimeFilter::MixKey(src[j]);
              const size_t p =
                  static_cast<size_t>(((h >> 32U) & block_mask) >> part_shift);
              ++cnt[p + 1U];
            }
            uint32_t* cur = cursor.data() + (s * num_parts);
            for (size_t p = 0; p < num_parts; ++p) {
              cur[p] = cnt[p];
              cnt[p + 1U] += cnt[p];
            }
            uint64_t* sbuf = buf.data() + (s * kBatch);
            for (size_t j = 0; j < take; ++j) {
              const uint64_t h = BlockedBloomRuntimeFilter::MixKey(src[j]);
              const size_t p =
                  static_cast<size_t>(((h >> 32U) & block_mask) >> part_shift);
              sbuf[cur[p]++] = h;
            }
          });
          if (!p1.ok()) {
            done_parallel = false;
            break;
          }
          const Status p2 = RunParallelTasks(num_parts, [&](size_t p) {
            for (size_t s = 0; s < num_parts; ++s) {
              const uint32_t* cnt = counts.data() + (s * pp1);
              const uint64_t* sbuf = buf.data() + (s * kBatch);
              const uint32_t beg = cnt[p];
              const uint32_t end = cnt[p + 1U];
              for (uint32_t j = beg; j < end; ++j) {
                BlockedBloomRuntimeFilter::InsertHashIntoBlocks(
                    dst, block_mask, split_block, sbuf[j]);
              }
            }
          });
          if (!p2.ok()) {
            done_parallel = false;
            break;
          }
        }
        std::vector<uint32_t>().swap(counts);
        std::vector<uint32_t>().swap(cursor);
        std::vector<uint64_t>().swap(buf);
        scratch_charge.ReleaseAll();
      }
    }
  }
  if (!done_parallel) {
    // Bloom bit insertion is idempotent, so finishing serially on a parallel
    // fallback preserves every key cleanly.
    for (const int64_t k : keys) {
      BlockedBloomRuntimeFilter::InsertHashIntoBlocks(
          dst, block_mask, split_block, BlockedBloomRuntimeFilter::MixKey(k));
    }
  }
  bloom.AddDistinctKeys(distinct_count_to_add);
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
                                runtime_filter_detail::FilterMemoryCharge{}) {}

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
    runtime_filter_detail::FilterMemoryCharge charge)
    : charge_(std::move(charge)),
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
  charge_.ReleaseAll();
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
                                          bool split_block,
                                          bool allow_auto_grow) {
  return CreateBudgetedWithCharge(
      expected_keys, max_bytes,
      runtime_filter_detail::FilterMemoryCharge(grant, allow_auto_grow),
      split_block);
}

std::unique_ptr<BlockedBloomRuntimeFilter>
BlockedBloomRuntimeFilter::CreateBudgetedWithCharge(
    size_t expected_keys, size_t max_bytes,
    runtime_filter_detail::FilterMemoryCharge charge, bool split_block) {
  const size_t alloc_bytes =
      BoundedBytesForKeys(expected_keys, max_bytes, split_block);
  if (alloc_bytes == 0 || !charge.Reserve(alloc_bytes)) {
    return nullptr;
  }
  std::vector<uint64_t> blocks;
  try {
    blocks.assign(alloc_bytes / sizeof(uint64_t), 0ULL);
    return std::unique_ptr<BlockedBloomRuntimeFilter>(
        new BlockedBloomRuntimeFilter(std::move(blocks), 0, split_block,
                                      std::move(charge)));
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
    std::vector<uint64_t> prebuilt_dense_bits, int64_t lo, int64_t hi,
    runtime_filter_detail::FilterMemoryCharge dense_charge)
    : parts_(std::move(parts)),
      dense_charge_(std::move(dense_charge)),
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
    dense_charge_.ReleaseAll();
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

RuntimeFilterBuilder::RuntimeFilterBuilder(
    size_t max_tracked_keys, RuntimeFilterBudgetConfig budget) noexcept
    : charge_(budget.grant, budget.allow_auto_grow),
      max_tracked_keys_(max_tracked_keys),
      max_tracked_bytes_(budget.max_tracked_bytes),
      bloom_max_bytes_(budget.bloom_max_bytes),
      expected_keys_(budget.expected_keys),
      budget_configured_(budget.grant != nullptr ||
                         budget.bloom_max_bytes > 0 ||
                         budget.max_tracked_bytes > 0) {}

RuntimeFilterBuilder::RuntimeFilterBuilder(
    RuntimeFilterBuilder&& other) noexcept
    : charge_(std::move(other.charge_)),
      max_tracked_keys_(std::exchange(other.max_tracked_keys_, 0)),
      max_tracked_bytes_(std::exchange(other.max_tracked_bytes_, 0)),
      bloom_max_bytes_(std::exchange(other.bloom_max_bytes_, 0)),
      expected_keys_(std::exchange(other.expected_keys_, 0)),
      compacted_floor_(std::exchange(other.compacted_floor_, 0)),
      keys_(std::move(other.keys_)),
      bloom_(std::move(other.bloom_)),
      observations_(std::exchange(other.observations_, 0)),
      saw_null_(std::exchange(other.saw_null_, false)),
      overflowed_(std::exchange(other.overflowed_, false)),
      has_key_(std::exchange(other.has_key_, false)),
      budget_configured_(std::exchange(other.budget_configured_, false)),
      consumed_(std::exchange(other.consumed_, false)),
      lo_(std::exchange(other.lo_, 0)),
      hi_(std::exchange(other.hi_, 0)) {}

RuntimeFilterBuilder& RuntimeFilterBuilder::operator=(
    RuntimeFilterBuilder&& other) noexcept {
  if (this != &other) {
    // Free owned buffers before releasing the previous charge.
    bloom_.reset();
    ReleaseKeys();
    charge_ = std::move(other.charge_);
    max_tracked_keys_ = std::exchange(other.max_tracked_keys_, 0);
    max_tracked_bytes_ = std::exchange(other.max_tracked_bytes_, 0);
    bloom_max_bytes_ = std::exchange(other.bloom_max_bytes_, 0);
    expected_keys_ = std::exchange(other.expected_keys_, 0);
    compacted_floor_ = std::exchange(other.compacted_floor_, 0);
    keys_ = std::move(other.keys_);
    bloom_ = std::move(other.bloom_);
    observations_ = std::exchange(other.observations_, 0);
    saw_null_ = std::exchange(other.saw_null_, false);
    overflowed_ = std::exchange(other.overflowed_, false);
    has_key_ = std::exchange(other.has_key_, false);
    budget_configured_ = std::exchange(other.budget_configured_, false);
    consumed_ = std::exchange(other.consumed_, false);
    lo_ = std::exchange(other.lo_, 0);
    hi_ = std::exchange(other.hi_, 0);
  }
  return *this;
}

RuntimeFilterBuilder::~RuntimeFilterBuilder() noexcept {
  bloom_.reset();
  ReleaseKeys();
}

size_t RuntimeFilterBuilder::KeyCapacityLimit() const noexcept {
  size_t limit = std::min(max_tracked_keys_,
                          std::numeric_limits<size_t>::max() / sizeof(int64_t));
  if (max_tracked_bytes_ > 0) {
    limit = std::min(limit, max_tracked_bytes_ / sizeof(int64_t));
  }
  return limit;
}

void RuntimeFilterBuilder::ReleaseKeys() noexcept {
  std::vector<int64_t>().swap(keys_);
  charge_.ReleaseAll();
}

bool RuntimeFilterBuilder::TryGrowKeys(size_t want, size_t cap_limit) noexcept {
  const size_t old_cap = keys_.capacity();
  if (old_cap >= cap_limit) {
    return false;
  }
  const size_t clamped_want = std::min(want, cap_limit);
  if (clamped_want <= old_cap) {
    return true;
  }
  size_t target = clamped_want;
  if (old_cap == 0) {
    target = std::min(cap_limit, std::max<size_t>(target, 256));
  } else {
    const size_t doubled =
        old_cap > cap_limit / 2U ? cap_limit : (old_cap * 2U);
    target = std::max(target, doubled);
  }
  const size_t old_bytes = charge_.HeldBytes();
  while (target > old_cap) {
    const size_t new_bytes = MulSat(target, sizeof(int64_t));
    const size_t add_bytes =
        new_bytes > old_bytes ? (new_bytes - old_bytes) : 0;
    if (new_bytes < std::numeric_limits<size_t>::max() &&
        charge_.Reserve(add_bytes)) {
      try {
        keys_.reserve(target);
      } catch (const std::bad_alloc&) {
        charge_.Release(add_bytes);
        if (!budget_configured_) {
          return false;
        }
        const size_t step = target - old_cap;
        if (step <= 1) {
          return false;
        }
        target = old_cap + (step / 2U);
        continue;
      } catch (const std::length_error&) {
        charge_.Release(add_bytes);
        return false;
      }
      const size_t actual_bytes = MulSat(keys_.capacity(), sizeof(int64_t));
      if (actual_bytes > charge_.HeldBytes()) {
        if (!charge_.Reserve(actual_bytes - charge_.HeldBytes())) {
          // Force immediate demotion so uncharged rounding capacity is not
          // retained across further Observe() calls.
          compacted_floor_ = keys_.size();
          return false;
        }
      }
      return true;
    }
    if (!budget_configured_) {
      return false;
    }
    const size_t step = target - old_cap;
    if (step <= 1) {
      return false;
    }
    target = old_cap + (step / 2U);
  }
  return false;
}

void RuntimeFilterBuilder::DemoteToBloomOrMinMax(
    std::span<const int64_t> pending) noexcept {
  overflowed_ = true;
  compacted_floor_ = 0;
  std::vector<int64_t> drained;
  drained.swap(keys_);
  if (bloom_max_bytes_ == 0 || bloom_ != nullptr) {
    std::vector<int64_t>().swap(drained);
    charge_.ReleaseAll();
    if (bloom_ != nullptr) {
      for (const int64_t k : pending) {
        bloom_->Insert(k);
      }
    }
    return;
  }
  const size_t bloom_expected = expected_keys_ > 0
                                    ? std::max(expected_keys_, observations_)
                                    : std::numeric_limits<size_t>::max();
  // Allocate the Bloom while `drained` remains charged so `drained` is never
  // resident without a reservation (free-before-release). If insufficient
  // budget remains, free `drained` before releasing and fall back to MinMax.
  // `split_block=false` enables RuntimeFilterGroup's inline branchless fast
  // path for INT64/DATE keys.
  auto bb = TryCreateBudgetedBloom(bloom_expected, bloom_max_bytes_, charge_,
                                   charge_.AllowAutoGrow(),
                                   /*split_block=*/false);
  if (bb != nullptr) {
    InsertKeysIntoBlockedBloom(drained, *bb, charge_, drained.size());
    for (const int64_t k : pending) {
      bb->Insert(k);
    }
    bloom_ = std::move(bb);
  }
  std::vector<int64_t>().swap(drained);
  charge_.ReleaseAll();
}

std::shared_ptr<const RuntimeFilterGroup>
RuntimeFilterBuilder::MakeFallbackMinMax() const noexcept {
  if (!has_key_) {
    return nullptr;
  }
  try {
    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    parts.push_back(std::make_unique<MinMaxRuntimeFilter>(lo_, hi_, 0));
    return std::make_shared<const RuntimeFilterGroup>(std::move(parts));
  } catch (const std::bad_alloc&) {
    return nullptr;
  }
}

void RuntimeFilterBuilder::Reserve(size_t count) noexcept {
  if (overflowed_ || consumed_ || count == 0) {
    return;
  }
  if (budget_configured_ && expected_keys_ == 0) {
    expected_keys_ = count;
  }
  const size_t cap_limit = KeyCapacityLimit();
  const size_t want = std::min(count, cap_limit);
  if (want > keys_.capacity()) {
    (void)TryGrowKeys(want, cap_limit);
  }
}

void RuntimeFilterBuilder::Observe(int64_t key) noexcept {
  Observe(std::span<const int64_t>(&key, 1));
}

void RuntimeFilterBuilder::Observe(std::span<const int64_t> keys) noexcept {
  if (keys.empty() || consumed_) {
    return;
  }
  IncSat(observations_, keys.size());
  const auto [low_it, high_it] = std::minmax_element(keys.begin(), keys.end());
  lo_ = has_key_ ? std::min(lo_, *low_it) : *low_it;
  hi_ = has_key_ ? std::max(hi_, *high_it) : *high_it;
  has_key_ = true;
  if (overflowed_) {
    if (bloom_ != nullptr) {
      if (keys.size() >= 65536) {
        InsertKeysIntoBlockedBloom(keys, *bloom_, charge_, keys.size());
      } else {
        for (const int64_t k : keys) {
          bloom_->Insert(k);
        }
      }
    }
    return;
  }
  const size_t cap_limit = KeyCapacityLimit();
  if (cap_limit == 0) {
    DemoteToBloomOrMinMax(keys);
    return;
  }
  while (!keys.empty()) {
    if (keys_.size() < keys_.capacity() && keys_.size() < cap_limit) {
      const size_t room =
          std::min(keys_.capacity() - keys_.size(), cap_limit - keys_.size());
      const size_t take = std::min(keys.size(), room);
      keys_.insert(keys_.end(), keys.data(), keys.data() + take);
      keys = keys.subspan(take);
      continue;
    }
    const size_t room_to_limit =
        cap_limit > keys_.size() ? (cap_limit - keys_.size()) : 0;
    const size_t want = keys_.size() + std::min(keys.size(), room_to_limit);
    if (keys_.capacity() < cap_limit && TryGrowKeys(want, cap_limit)) {
      continue;
    }
    // Under budgeted mode, compact duplicates before demoting so skewed
    // streams stay exact/dense without inflating staging memory.
    if (budget_configured_ && keys_.size() > compacted_floor_) {
      const size_t before = keys_.size();
      SortUniqueKeysParallel(keys_, charge_);
      if (keys_.size() <= before - std::max<size_t>(1, before / 4U) &&
          keys_.size() < keys_.capacity() && keys_.size() < cap_limit) {
        compacted_floor_ = keys_.size();
        continue;
      }
    }
    DemoteToBloomOrMinMax(keys);
    return;
  }
}

void RuntimeFilterBuilder::ObserveNull() noexcept {
  IncSat(observations_, 1);
  saw_null_ = true;
}

std::shared_ptr<const RuntimeFilterGroup> RuntimeFilterBuilder::Build(
    bool allow_reject_all, size_t max_exact_keys) {
  try {
    if (observations_ == 0 || !has_key_) {
      return allow_reject_all ? MakeRejectAllGroup() : nullptr;
    }
    if (consumed_) {
      return MakeFallbackMinMax();
    }
    const bool keep_keys = !budget_configured_ && bloom_ == nullptr;
    if (!keep_keys) {
      consumed_ = true;
    }
    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    if (overflowed_) {
      if (bloom_ != nullptr) {
        const size_t set_bits = CountSetBitsParallel(bloom_->Blocks());
        if (bloom_->FinalizeWithSetBitsOrDisable(
                set_bits, BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr)) {
          const size_t est = bloom_->DistinctKeys();
          parts.push_back(std::make_unique<MinMaxRuntimeFilter>(lo_, hi_, est));
          parts.push_back(std::move(bloom_));
          return std::make_shared<const RuntimeFilterGroup>(std::move(parts));
        }
        bloom_.reset();
      }
      return MakeFallbackMinMax();
    }
    if (size_t words = 0; keys_.size() > 64 &&
                          CanUseDenseBitmap(lo_, hi_, keys_.size(), &words)) {
      const size_t dense_bytes = MulSat(words, sizeof(uint64_t));
      if (dense_bytes < std::numeric_limits<size_t>::max()) {
        // Declared before `dense_bits` so unwinding frees memory before
        // releasing the reservation.
        runtime_filter_detail::FilterMemoryCharge dense_charge =
            charge_.SpawnChild(charge_.AllowAutoGrow());
        std::vector<uint64_t> dense_bits;
        auto make_dense_group = [&](size_t distinct_count) {
          if (distinct_count <= max_exact_keys) {
            std::vector<int64_t> distinct;
            distinct.reserve(distinct_count);
            const auto base_u = static_cast<uint64_t>(lo_);
            for (size_t w = 0; w < words; ++w) {
              const uint64_t word_base =
                  base_u + (static_cast<uint64_t>(w) << 6);
              for (uint64_t bits = dense_bits[w]; bits != 0; bits &= bits - 1) {
                distinct.push_back(
                    static_cast<int64_t>(word_base + std::countr_zero(bits)));
              }
            }
            parts.push_back(std::make_unique<ExactSetRuntimeFilter>(
                std::move(distinct), true, true));
          } else {
            parts.push_back(std::make_unique<MinMaxRuntimeFilter>(
                lo_, hi_, distinct_count));
            parts.push_back(std::make_unique<BloomRuntimeFilter>(
                std::vector<uint64_t>(8, ~uint64_t{0}), 512, distinct_count));
          }
          return std::make_shared<const RuntimeFilterGroup>(
              std::move(parts), std::move(dense_bits), lo_, hi_,
              std::move(dense_charge));
        };
        if (dense_charge.Reserve(dense_bytes)) {
          bool dense_ok = false;
          try {
            dense_bits.assign(words, 0);
            dense_ok = true;
          } catch (const std::bad_alloc&) {
            std::vector<uint64_t>().swap(dense_bits);
            dense_charge.ReleaseAll();
          }
          if (dense_ok) {
            size_t distinct_count = 0;
            for (const int64_t key : keys_) {
              if (key >= lo_ && key <= hi_ &&
                  SetDenseBit(dense_bits, lo_, key)) {
                ++distinct_count;
              }
            }
            if (!keep_keys) {
              ReleaseKeys();
            }
            return make_dense_group(distinct_count);
          }
        } else if (!keep_keys && words <= 64U) {
          // Stage tiny bitmaps (<= 512 B) on the stack so `keys_` is freed and
          // released before reserving/allocating `dense_bits` under tight
          // grants, with zero uncharged heap overlap.
          std::array<uint64_t, 64> staged{};
          size_t distinct_count = 0;
          for (const int64_t key : keys_) {
            if (key >= lo_ && key <= hi_) {
              const uint64_t off =
                  static_cast<uint64_t>(key) - static_cast<uint64_t>(lo_);
              const size_t wi = static_cast<size_t>(off >> 6U);
              const uint64_t bit = uint64_t{1} << (off & 63U);
              if ((staged[wi] & bit) == 0U) {
                staged[wi] |= bit;
                ++distinct_count;
              }
            }
          }
          ReleaseKeys();
          if (!dense_charge.Reserve(dense_bytes)) {
            return MakeFallbackMinMax();
          }
          try {
            dense_bits.assign(
                staged.begin(),
                staged.begin() + static_cast<std::ptrdiff_t>(words));
          } catch (const std::bad_alloc&) {
            std::vector<uint64_t>().swap(dense_bits);
            dense_charge.ReleaseAll();
            return MakeFallbackMinMax();
          }
          return make_dense_group(distinct_count);
        }
      }
    }
    auto build_bloom_group = [&](size_t distinct_count,
                                 size_t min_distinct_for_fpr,
                                 bool pass_small_cands)
        -> std::shared_ptr<const RuntimeFilterGroup> {
      const size_t max_bytes =
          bloom_max_bytes_ > 0
              ? bloom_max_bytes_
              : BlockedBloomRuntimeFilter::WordsForKeys(distinct_count) *
                    sizeof(uint64_t);
      std::vector<int64_t> drained;
      if (!keep_keys) {
        drained.swap(keys_);
      }
      const std::vector<int64_t>& src = keep_keys ? keys_ : drained;
      auto release_drained = [&]() noexcept {
        if (!keep_keys) {
          std::vector<int64_t>().swap(drained);
          charge_.ReleaseAll();
        }
      };
      auto bb = TryCreateBudgetedBloom(
          distinct_count, max_bytes, charge_, charge_.AllowAutoGrow(),
          /*split_block=*/false, min_distinct_for_fpr);
      if (bb == nullptr) {
        release_drained();
        return MakeFallbackMinMax();
      }
      InsertKeysIntoBlockedBloom(src, *bb, charge_, distinct_count);
      const size_t set_bits = CountSetBitsParallel(bb->Blocks());
      if (!bb->FinalizeWithSetBitsOrDisable(
              set_bits, BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr)) {
        release_drained();
        return MakeFallbackMinMax();
      }
      parts.push_back(
          std::make_unique<MinMaxRuntimeFilter>(lo_, hi_, distinct_count));
      parts.push_back(std::move(bb));
      auto grp = std::make_shared<const RuntimeFilterGroup>(
          std::move(parts),
          (pass_small_cands && src.size() <= 64) ? &src : nullptr);
      release_drained();
      return grp;
    };
    if (keys_.size() > 1000000 && keys_.size() > max_exact_keys) {
      return build_bloom_group(keys_.size(), /*min_distinct_for_fpr=*/0,
                               /*pass_small_cands=*/false);
    }
    SortUniqueKeysParallel(keys_, charge_);
    const size_t distinct_count = keys_.size();
    if (distinct_count <= max_exact_keys) {
      std::vector<int64_t> distinct =
          (!keep_keys && keys_.capacity() <= MulSat(distinct_count, size_t{2}))
              ? std::move(keys_)
              : std::vector<int64_t>(keys_.begin(), keys_.end());
      if (!keep_keys) {
        ReleaseKeys();
      }
      parts.push_back(
          std::make_unique<ExactSetRuntimeFilter>(std::move(distinct), true));
      return std::make_shared<const RuntimeFilterGroup>(std::move(parts));
    }
    return build_bloom_group(distinct_count, distinct_count,
                             /*pass_small_cands=*/true);
  } catch (const std::bad_alloc&) {
    if (consumed_) {
      bloom_.reset();
      ReleaseKeys();
    }
    return MakeFallbackMinMax();
  } catch (const std::length_error&) {
    if (consumed_) {
      bloom_.reset();
      ReleaseKeys();
    }
    return MakeFallbackMinMax();
  }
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

StringRuntimeFilterBuilder::StringRuntimeFilterBuilder(
    bool case_insensitive, RuntimeFilterBudgetConfig budget) noexcept
    : charge_(budget.grant, budget.allow_auto_grow),
      bloom_max_bytes_(budget.bloom_max_bytes),
      expected_keys_(budget.expected_keys),
      max_tracked_bytes_(budget.max_tracked_bytes),
      case_insensitive_(case_insensitive),
      budget_configured_(budget.grant != nullptr ||
                         budget.bloom_max_bytes > 0 ||
                         budget.max_tracked_bytes > 0) {}

StringRuntimeFilterBuilder::StringRuntimeFilterBuilder(
    StringRuntimeFilterBuilder&& other) noexcept
    : charge_(std::move(other.charge_)),
      bloom_max_bytes_(std::exchange(other.bloom_max_bytes_, 0)),
      expected_keys_(std::exchange(other.expected_keys_, 0)),
      max_tracked_bytes_(std::exchange(other.max_tracked_bytes_, 0)),
      case_insensitive_(std::exchange(other.case_insensitive_, false)),
      saw_null_(std::exchange(other.saw_null_, false)),
      overflowed_(std::exchange(other.overflowed_, false)),
      budget_configured_(std::exchange(other.budget_configured_, false)),
      consumed_(std::exchange(other.consumed_, false)),
      observations_(std::exchange(other.observations_, 0)),
      keys_(std::move(other.keys_)),
      bloom_(std::move(other.bloom_)) {}

StringRuntimeFilterBuilder& StringRuntimeFilterBuilder::operator=(
    StringRuntimeFilterBuilder&& other) noexcept {
  if (this != &other) {
    bloom_.reset();
    ReleaseExactKeys();
    charge_ = std::move(other.charge_);
    bloom_max_bytes_ = std::exchange(other.bloom_max_bytes_, 0);
    expected_keys_ = std::exchange(other.expected_keys_, 0);
    max_tracked_bytes_ = std::exchange(other.max_tracked_bytes_, 0);
    case_insensitive_ = std::exchange(other.case_insensitive_, false);
    saw_null_ = std::exchange(other.saw_null_, false);
    overflowed_ = std::exchange(other.overflowed_, false);
    budget_configured_ = std::exchange(other.budget_configured_, false);
    consumed_ = std::exchange(other.consumed_, false);
    observations_ = std::exchange(other.observations_, 0);
    keys_ = std::move(other.keys_);
    bloom_ = std::move(other.bloom_);
  }
  return *this;
}

StringRuntimeFilterBuilder::~StringRuntimeFilterBuilder() noexcept {
  bloom_.reset();
  ReleaseExactKeys();
}

void StringRuntimeFilterBuilder::ReleaseExactKeys() noexcept {
  std::unordered_set<std::string>().swap(keys_);
  charge_.ReleaseAll();
}

void StringRuntimeFilterBuilder::DemoteToBloomOrDrop(
    std::string_view pending) noexcept {
  overflowed_ = true;
  std::unordered_set<std::string> drained;
  drained.swap(keys_);
  if (bloom_max_bytes_ == 0 || bloom_ != nullptr) {
    std::unordered_set<std::string>().swap(drained);
    charge_.ReleaseAll();
    if (bloom_ != nullptr) {
      bloom_->InsertHash(
          BlockedBloomRuntimeFilter::HashBytesKey(pending, case_insensitive_));
    }
    return;
  }
  const size_t min_distinct = drained.size() + 1U;
  const size_t expected = expected_keys_ > 0
                              ? std::max(expected_keys_, observations_)
                              : std::numeric_limits<size_t>::max();
  auto bb = TryCreateBudgetedBloom(expected, bloom_max_bytes_, charge_,
                                   charge_.AllowAutoGrow(),
                                   /*split_block=*/true, min_distinct);
  if (bb != nullptr) {
    for (const std::string& k : drained) {
      // `drained` already stores ASCII-folded strings when `case_insensitive_`.
      bb->InsertHash(BlockedBloomRuntimeFilter::HashBytesKey(
          k, /*case_insensitive=*/false));
    }
    bb->InsertHash(
        BlockedBloomRuntimeFilter::HashBytesKey(pending, case_insensitive_));
    bloom_ = std::move(bb);
  }
  std::unordered_set<std::string>().swap(drained);
  charge_.ReleaseAll();
}

void StringRuntimeFilterBuilder::Observe(std::string_view key) noexcept {
  if (consumed_) {
    return;
  }
  IncSat(observations_, 1);
  if (overflowed_) {
    if (bloom_ != nullptr) {
      bloom_->InsertHash(
          BlockedBloomRuntimeFilter::HashBytesKey(key, case_insensitive_));
    }
    return;
  }
  try {
    std::string folded = FoldStringKey(key, case_insensitive_);
    if (keys_.contains(folded)) {
      return;
    }
    // When a Bloom budget is configured, demote right past kMaxExactStringKeys
    // instead of buffering 65K strings only to discard the set in Build().
    const size_t exact_cap = (budget_configured_ && bloom_max_bytes_ > 0)
                                 ? kMaxExactStringKeys
                                 : kMaxTrackedStringKeys;
    constexpr size_t kNodeOverhead = 48;
    const size_t cap = folded.capacity();
    const size_t entry_bytes =
        cap > std::numeric_limits<size_t>::max() - kNodeOverhead
            ? std::numeric_limits<size_t>::max()
            : kNodeOverhead + cap;
    if (keys_.size() >= exact_cap ||
        entry_bytes == std::numeric_limits<size_t>::max() ||
        (max_tracked_bytes_ > 0 &&
         (entry_bytes > max_tracked_bytes_ ||
          charge_.HeldBytes() > max_tracked_bytes_ - entry_bytes)) ||
        !charge_.Reserve(entry_bytes)) {
      DemoteToBloomOrDrop(key);
      return;
    }
    const auto [it, inserted] = keys_.insert(std::move(folded));
    (void)it;
    if (!inserted) {
      charge_.Release(entry_bytes);
    }
  } catch (const std::bad_alloc&) {
    DemoteToBloomOrDrop(key);
  } catch (const std::length_error&) {
    DemoteToBloomOrDrop(key);
  }
}

void StringRuntimeFilterBuilder::ObserveNull() noexcept {
  IncSat(observations_, 1);
  saw_null_ = true;
}

std::shared_ptr<const RuntimeFilterGroup> StringRuntimeFilterBuilder::Build(
    bool allow_reject_all) {
  try {
    if (consumed_) {
      return nullptr;
    }
    if (bloom_ != nullptr) {
      consumed_ = true;
      const size_t set_bits = CountSetBitsParallel(bloom_->Blocks());
      if (!bloom_->FinalizeWithSetBitsOrDisable(
              set_bits, BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr)) {
        bloom_.reset();
        return nullptr;
      }
      const size_t distinct_est = bloom_->DistinctKeys();
      return RuntimeFilterGroup::FromBlockedBloomString(
          std::move(bloom_), case_insensitive_, distinct_est);
    }
    const bool keep_keys = !budget_configured_ && bloom_ == nullptr;
    if (overflowed_) {
      if (!keep_keys) {
        consumed_ = true;
      }
      return nullptr;
    }
    if (keys_.empty()) {
      return allow_reject_all ? MakeRejectAllGroup() : nullptr;
    }
    if (!keep_keys) {
      consumed_ = true;
    }
    if (keys_.size() <= kMaxExactStringKeys) {
      if (!keep_keys) {
        auto grp = std::make_shared<RuntimeFilterGroup>();
        grp->has_string_filter_ = true;
        grp->string_case_insensitive_ = case_insensitive_;
        grp->string_distinct_keys_ = keys_.size();
        grp->string_charge_ = charge_.SpawnChild(charge_.AllowAutoGrow());
        grp->string_exact_ = std::move(keys_);
        (void)charge_.TransferTo(grp->string_charge_, charge_.HeldBytes());
        ReleaseExactKeys();
        return grp;
      }
      // Declared before `copy` so unwinding frees memory before release.
      auto copy_charge = charge_.SpawnChild(charge_.AllowAutoGrow());
      if (!copy_charge.Reserve(charge_.HeldBytes())) {
        return nullptr;
      }
      std::unordered_set<std::string> copy(keys_);
      auto grp = std::make_shared<RuntimeFilterGroup>();
      grp->has_string_filter_ = true;
      grp->string_case_insensitive_ = case_insensitive_;
      grp->string_distinct_keys_ = copy.size();
      grp->string_charge_ = std::move(copy_charge);
      grp->string_exact_ = std::move(copy);
      return grp;
    }
    const size_t bits = BloomRuntimeFilter::BitsForKeys(keys_.size());
    const size_t word_count = bits / 64U;
    const size_t word_bytes = MulSat(word_count, sizeof(uint64_t));
    if (word_count == 0 || word_bytes == std::numeric_limits<size_t>::max()) {
      if (!keep_keys) {
        ReleaseExactKeys();
      }
      return nullptr;
    }
    // Declared before `words` so unwinding frees memory before release.
    auto bloom_charge = charge_.SpawnChild(charge_.AllowAutoGrow());
    if (!bloom_charge.Reserve(word_bytes)) {
      if (!keep_keys) {
        ReleaseExactKeys();
      }
      return nullptr;
    }
    std::vector<uint64_t> words(word_count, 0);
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
    grp->string_charge_ = std::move(bloom_charge);
    grp->string_bloom_bits_ = std::move(words);
    grp->string_bloom_mask_ = bits - 1;
    if (!keep_keys) {
      ReleaseExactKeys();
    }
    return grp;
  } catch (const std::bad_alloc&) {
    if (consumed_) {
      bloom_.reset();
      ReleaseExactKeys();
    }
    return nullptr;
  } catch (const std::length_error&) {
    if (consumed_) {
      bloom_.reset();
      ReleaseExactKeys();
    }
    return nullptr;
  }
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
