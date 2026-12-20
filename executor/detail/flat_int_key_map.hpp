/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_FLAT_INT_KEY_MAP_HPP
#define TINYLAMB_EXECUTOR_DETAIL_FLAT_INT_KEY_MAP_HPP

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/hash.hpp"

namespace tinylamb::relational_detail {

// Open-addressing int64 -> T table. Hash-slot iteration order.
// Unsigned integral T uses 16-byte {key, value} slots with max() sentinel;
// other T uses 24-byte {key, value, used}. TryEmplace marks slot occupied
// provisionally so callers must immediately overwrite the returned value.
template <typename T>
class FlatIntKeyMap {
 public:
  T* TryEmplace(int64_t key, bool* inserted = nullptr) {
    if ((size_ + 1) * 10 > Capacity() * 7) {
      if (const T* existing = Find(key); existing != nullptr) {
        if (inserted != nullptr) {
          *inserted = false;
        }
        return const_cast<T*>(existing);
      }
      Grow();
    }
    size_t slot = SlotOf(key);
    while (Occupied(slots_[slot])) {
      if (slots_[slot].key == key) {
        if (inserted != nullptr) {
          *inserted = false;
        }
        return &slots_[slot].value;
      }
      slot = (slot + 1) & mask_;
    }
    slots_[slot].key = key;
    MarkOccupied(slots_[slot]);
    ++size_;
    if (inserted != nullptr) {
      *inserted = true;
    }
    return &slots_[slot].value;
  }

  template <typename Charge>
  [[nodiscard]] T* TryEmplaceCharged(int64_t key, Charge& charge,
                                     bool* inserted = nullptr) {
    if ((size_ + 1) * 10 > Capacity() * 7) {
      if (const T* existing = Find(key); existing != nullptr) {
        if (inserted != nullptr) {
          *inserted = false;
        }
        return const_cast<T*>(existing);
      }
      const size_t next = NextCapacity();
      if (next <= Capacity() || next > slots_.max_size() ||
          !charge.TryAdd(next * sizeof(Slot))) {
        return nullptr;
      }
      const size_t old_bytes = slots_.capacity() * sizeof(Slot);
      try {
        GrowTo(next);
      } catch (...) {
        charge.Release(next * sizeof(Slot));
        throw;
      }
      charge.Release(old_bytes);
    }
    return TryEmplace(key, inserted);
  }

  // Distinct aggregation owns the reservation alongside this map, including
  // when an aggregate is moved to another worker during merge.
  template <typename Charge>
  [[nodiscard]] bool TryInsertCharged(int64_t key, Charge& charge) {
    return TryEmplaceCharged(key, charge) != nullptr;
  }

  [[nodiscard]] size_t Size() const noexcept { return size_; }
  [[nodiscard]] bool Empty() const noexcept { return size_ == 0; }
  [[nodiscard]] size_t AllocatedBytes() const noexcept {
    return slots_.capacity() * sizeof(Slot);
  }

  // Warms the slot for a key whose TryEmplace happens a few rows later (the
  // caller's filter work covers most of the line-fill latency).
  void Prefetch(int64_t key) const {
    if (slots_.empty()) {
      return;
    }
    __builtin_prefetch(&slots_[SlotOf(key)]);
  }

  // Read-only probe: never inserts, never grows.  nullptr when the key is
  // absent.
  [[nodiscard]] const T* Find(int64_t key) const {
    if (slots_.empty()) {
      return nullptr;
    }
    size_t slot = SlotOf(key);
    while (Occupied(slots_[slot])) {
      if (slots_[slot].key == key) {
        return &slots_[slot].value;
      }
      slot = (slot + 1) & mask_;
    }
    return nullptr;
  }

  [[nodiscard]] T* FindMutable(int64_t key) {
    return const_cast<T*>(static_cast<const FlatIntKeyMap*>(this)->Find(key));
  }

  template <typename Fn>
  void ForEach(Fn&& fn) {
    // slots_.size() == Capacity() whenever the map has grown at least once;
    // a never-grown map has no slots and visits nothing.
    for (size_t slot = 0; slot < slots_.size(); ++slot) {
      if (Occupied(slots_[slot])) {
        fn(slots_[slot].key, slots_[slot].value);
      }
    }
  }

  void Reserve(size_t expected) {
    if (expected == 0) {
      return;
    }
    const size_t min_cap = (expected * 10 + 6) / 7;
    size_t next = Capacity() < 16 ? 16 : Capacity();
    while (next < min_cap) {
      next *= 2;
    }
    if (next > Capacity()) {
      GrowTo(next);
    }
  }

  void Clear() {
    if constexpr (kCompact) {
      if (!slots_.empty()) {
        // EmptySlot() value-initializes the whole Slot (key included) before
        // setting the "empty" value, so this resets keys as well — no stale
        // key from a previous occupancy survives Clear().
        std::fill(slots_.begin(), slots_.end(), EmptySlot());
      }
    } else {
      for (Slot& slot : slots_) {
        slot.used = 0;
        slot.value = T{};
      }
    }
    size_ = 0;
  }

 private:
  static constexpr bool kCompact =
      std::is_integral_v<T> && std::is_unsigned_v<T>;

  struct EmptyTag {};
  struct Slot {
    int64_t key{0};
    T value{};
    [[no_unique_address]] std::conditional_t<kCompact, EmptyTag, uint8_t>
        used{};
  };

  [[nodiscard]] static bool Occupied(const Slot& slot) {
    if constexpr (kCompact) {
      return slot.value != std::numeric_limits<T>::max();
    } else {
      return slot.used != 0;
    }
  }
  static void MarkOccupied(Slot& slot) {
    if constexpr (kCompact) {
      slot.value = T{};  // provisional occupied; caller overwrites
    } else {
      slot.used = 1;
    }
  }
  [[nodiscard]] static Slot EmptySlot() {
    Slot slot{};
    if constexpr (kCompact) {
      slot.value = std::numeric_limits<T>::max();
    }
    return slot;
  }

  [[nodiscard]] size_t Capacity() const { return mask_ + 1; }
  [[nodiscard]] static size_t SlotOfWithMask(int64_t key,
                                             size_t mask) noexcept {
    return static_cast<size_t>(SplitMix64(static_cast<uint64_t>(key))) & mask;
  }
  [[nodiscard]] size_t SlotOf(int64_t key) const {
    return SlotOfWithMask(key, mask_);
  }
  [[nodiscard]] size_t NextCapacity() const {
    return Capacity() < 16 ? 16 : Capacity() * 4;  // x4 keeps rehash ~1.33x
  }
  void Grow() { GrowTo(NextCapacity()); }
  void GrowTo(size_t next) {
    std::vector<Slot> new_slots;
    if constexpr (kCompact) {
      new_slots.resize(next, EmptySlot());
    } else {
      new_slots.resize(next);  // T may be non-copyable: value-init only
    }
    const size_t new_mask = next - 1;
    size_t new_size = 0;
    for (Slot& old : slots_) {
      if (!Occupied(old)) {
        continue;
      }
      size_t probe = SlotOfWithMask(old.key, new_mask);
      while (Occupied(new_slots[probe])) {
        probe = (probe + 1) & new_mask;
      }
      new_slots[probe].key = old.key;
      new_slots[probe].value = std::move(old.value);
      if constexpr (!kCompact) {
        new_slots[probe].used = 1;
      }
      ++new_size;
    }
    slots_ = std::move(new_slots);
    mask_ = new_mask;
    size_ = new_size;
  }

  std::vector<Slot> slots_;
  size_t size_ = 0;
  size_t mask_ = 0;
};

// Open-addressing / dense-bitmap set over int64 payloads (build-once, probe).
class FlatIntSet {
 public:
  static constexpr uint64_t kMaxDenseSpan = 134'217'727ULL;

  [[nodiscard]] static size_t ReservationBytes(size_t members) {
    return sizeof(FlatIntSet) + (CapacityFor(members) * sizeof(Slot));
  }

  void Reserve(size_t members) {
    dense_overflow_.store(false, std::memory_order_relaxed);
    dense_mode_ = false;
    dense_bits_.clear();
    slots_.assign(CapacityFor(members), Slot{});
    mask_ = slots_.size() - 1;
    size_.store(0, std::memory_order_relaxed);
    ResetBounds();
  }

  bool TryReserveDense(int64_t min_key, int64_t max_key) {
    if (min_key > max_key) {
      return false;
    }
    const uint64_t span =
        static_cast<uint64_t>(max_key) - static_cast<uint64_t>(min_key);
    if (span > kMaxDenseSpan) {
      return false;
    }
    InitDenseState(
        min_key, max_key,
        std::vector<uint64_t>(static_cast<size_t>((span >> 6) + 1), 0ULL));
    size_.store(0, std::memory_order_relaxed);
    ResetBounds();
    return true;
  }

  // Lean proof: lean/TinylambOpt/Execution/VectorizedJoinAndPruning.lean
  //   (dense_compact_membership_eq)
  bool TryCompactToDense() {
    if (dense_mode_ || !has_bounds_.load(std::memory_order_relaxed)) {
      return dense_mode_;
    }
    const int64_t min_k = min_key_.load(std::memory_order_relaxed);
    const int64_t max_k = max_key_.load(std::memory_order_relaxed);
    if (min_k > max_k) {
      return false;
    }
    const uint64_t span =
        static_cast<uint64_t>(max_k) - static_cast<uint64_t>(min_k);
    if (span > kMaxDenseSpan) {
      return false;
    }
    const auto words = static_cast<size_t>((span >> 6) + 1);
    if (words * sizeof(uint64_t) >
        std::max<size_t>(slots_.size() * sizeof(Slot), size_t{2} << 20)) {
      return false;
    }
    std::vector<uint64_t> bits(words, 0ULL);
    for (const Slot& slot : slots_) {
      if (slot.used != 0) {
        const uint64_t off =
            static_cast<uint64_t>(slot.key) - static_cast<uint64_t>(min_k);
        bits[off >> 6] |= uint64_t{1} << (off & 63);
      }
    }
    InitDenseState(min_k, max_k, std::move(bits));
    slots_.shrink_to_fit();
    return true;
  }

  [[nodiscard]] bool IsDenseMode() const noexcept { return dense_mode_; }
  [[nodiscard]] int64_t DenseMin() const noexcept { return dense_min_; }
  [[nodiscard]] int64_t DenseMax() const noexcept { return dense_max_; }
  [[nodiscard]] size_t DenseWordCount() const noexcept {
    return dense_bits_.size();
  }

  // Lean proof: lean/TinylambOpt/Execution/VectorizedJoinAndPruning.lean
  //   (parallel_bitset_or_eq_union)
  void MergeDenseWordsAtomic(const uint64_t* local_words,
                             size_t count) noexcept {
    const size_t n = std::min(count, dense_bits_.size());
    for (size_t i = 0; i < n; ++i) {
      if (local_words[i] != 0) {
        std::atomic_ref<uint64_t>(dense_bits_[i])
            .fetch_or(local_words[i], std::memory_order_relaxed);
      }
    }
  }

  // A failed dense build must be discarded before publishing a predicate.
  [[nodiscard]] bool DenseOverflowed() const noexcept {
    return dense_overflow_.load(std::memory_order_relaxed);
  }

  // A worker-local accumulator amortizes atomic updates for nearby keys.
  // Writers may overlap arbitrarily; publication still waits for all writers
  // to be destroyed, then calls FinalizeDenseBounds().
  class DenseWriter {
   public:
    explicit DenseWriter(FlatIntSet& set) : set_(set) {}
    DenseWriter(const DenseWriter&) = delete;
    DenseWriter& operator=(const DenseWriter&) = delete;
    DenseWriter(DenseWriter&&) = delete;
    DenseWriter& operator=(DenseWriter&&) = delete;
    ~DenseWriter() { Flush(); }

    void Insert(int64_t key) noexcept {
      if (!set_.dense_mode_ || key < set_.dense_min_ || key > set_.dense_max_) {
        set_.dense_overflow_.store(true, std::memory_order_relaxed);
        return;
      }
      const uint64_t offset =
          static_cast<uint64_t>(key) - static_cast<uint64_t>(set_.dense_min_);
      const auto word = static_cast<size_t>(offset >> 6);
      if (word != word_) {
        Flush();
        word_ = word;
      }
      bits_ |= uint64_t{1} << (offset & 63);
    }

   private:
    void Flush() noexcept {
      if (bits_ == 0) {
        return;
      }
      std::atomic_ref<uint64_t>(set_.dense_bits_[word_])
          .fetch_or(bits_, std::memory_order_relaxed);
      bits_ = 0;
    }
    FlatIntSet& set_;
    size_t word_{0};
    uint64_t bits_{0};
  };

  // Bulk build only. Like DenseWriter, this publishes bits without maintaining
  // size or bounds. Join all writers and call FinalizeDenseBounds before reads.
  void InsertDenseAtomic(int64_t key) noexcept {
    if (!dense_mode_ || key < dense_min_ || key > dense_max_) {
      dense_overflow_.store(true, std::memory_order_relaxed);
      return;
    }
    const uint64_t off =
        static_cast<uint64_t>(key) - static_cast<uint64_t>(dense_min_);
    const uint64_t bit_mask = uint64_t{1} << (off & 63);
    uint64_t& word = dense_bits_[off >> 6];
    if ((std::atomic_ref<uint64_t>(word).load(std::memory_order_relaxed) &
         bit_mask) == 0) {
      std::atomic_ref<uint64_t>(word).fetch_or(bit_mask,
                                               std::memory_order_relaxed);
    }
  }

  void FinalizeDenseBounds() noexcept {
    size_t count = 0;
    bool have_bounds = false;
    int64_t lo = 0;
    int64_t hi = 0;
    for (size_t w = 0; w < dense_bits_.size(); ++w) {
      const uint64_t word = dense_bits_[w];
      if (word == 0) {
        continue;
      }
      count += static_cast<size_t>(__builtin_popcountll(word));
      const int64_t lo_k =
          dense_min_ +
          static_cast<int64_t>((static_cast<uint64_t>(w) << 6) +
                               static_cast<uint64_t>(__builtin_ctzll(word)));
      const int64_t hi_k =
          dense_min_ + static_cast<int64_t>(
                           (static_cast<uint64_t>(w) << 6) +
                           static_cast<uint64_t>(63 - __builtin_clzll(word)));
      if (!have_bounds) {
        have_bounds = true;
        lo = lo_k;
        hi = hi_k;
      } else {
        hi = hi_k;
      }
    }
    size_.store(count, std::memory_order_relaxed);
    if (have_bounds) {
      min_key_.store(lo, std::memory_order_relaxed);
      max_key_.store(hi, std::memory_order_relaxed);
    }
    has_bounds_.store(have_bounds, std::memory_order_relaxed);
  }

  void Insert(int64_t key) {
    if (dense_mode_ && (key < dense_min_ || key > dense_max_)) {
      dense_overflow_.store(true, std::memory_order_relaxed);
      return;
    }
    if (!dense_mode_ && Size() + 1 >= slots_.size()) [[unlikely]] {
      // Keep at least one unused slot so unsuccessful probes terminate, even
      // if the caller skipped Reserve or underestimated the member count.
      std::vector<Slot> next(CapacityFor(Size() + 1));
      slots_.swap(next);
      mask_ = slots_.size() - 1;
      for (const Slot& old : next) {
        if (old.used != 0) {
          size_t slot = SlotOf(old.key);
          while (slots_[slot].used != 0) {
            slot = (slot + 1) & mask_;
          }
          slots_[slot] = old;
        }
      }
    }
    // Publish bounds via atomic RMW so concurrent dense writers converge.
    AtomicUpdateBound<std::less<>>(min_key_, key);
    AtomicUpdateBound<std::greater<>>(max_key_, key);
    has_bounds_.store(true, std::memory_order_relaxed);
    if (dense_mode_) {
      const uint64_t off =
          static_cast<uint64_t>(key) - static_cast<uint64_t>(dense_min_);
      const uint64_t bit_mask = uint64_t{1} << (off & 63);
      uint64_t& word = dense_bits_[off >> 6];
      if ((std::atomic_ref<uint64_t>(word).fetch_or(bit_mask,
                                                    std::memory_order_relaxed) &
           bit_mask) == 0) {
        size_.fetch_add(1, std::memory_order_relaxed);
      }
      return;
    }
    size_t slot = SlotOf(key);
    for (;;) {
      std::atomic_ref<uint8_t> state(slots_[slot].used);
      uint8_t s = state.load(std::memory_order_acquire);
      if (s == 0) {
        uint8_t expected = 0;
        if (state.compare_exchange_strong(expected, 1,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
          slots_[slot].key = key;
          state.store(2, std::memory_order_release);
          size_.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        s = expected;
      }
      while (s == 1) {
        s = state.load(std::memory_order_acquire);
      }
      if (slots_[slot].key == key) {
        return;
      }
      slot = (slot + 1) & mask_;
    }
  }

  [[nodiscard]] bool Contains(int64_t key) const noexcept {
    if (!has_bounds_.load(std::memory_order_relaxed) ||
        key < min_key_.load(std::memory_order_relaxed) ||
        key > max_key_.load(std::memory_order_relaxed)) {
      return false;
    }
    if (dense_mode_) {
      const uint64_t off =
          static_cast<uint64_t>(key) - static_cast<uint64_t>(dense_min_);
      return (dense_bits_[off >> 6] & (uint64_t{1} << (off & 63))) != 0;
    }
    size_t slot = SlotOf(key);
    while (slots_[slot].used != 0) {
      if (slots_[slot].key == key) {
        return true;
      }
      slot = (slot + 1) & mask_;
    }
    return false;
  }

  [[nodiscard]] bool ContainsAnyInRange(int64_t lo, int64_t hi) const noexcept {
    const int64_t min_k = min_key_.load(std::memory_order_relaxed);
    const int64_t max_k = max_key_.load(std::memory_order_relaxed);
    if (!has_bounds_.load(std::memory_order_relaxed) || lo > hi || hi < min_k ||
        lo > max_k) {
      return false;
    }
    const int64_t clamped_lo = lo > min_k ? lo : min_k;
    const int64_t clamped_hi = hi < max_k ? hi : max_k;
    if (clamped_lo > clamped_hi) {
      return false;
    }
    if (dense_mode_) {
      const uint64_t off_lo =
          static_cast<uint64_t>(clamped_lo) - static_cast<uint64_t>(dense_min_);
      const uint64_t off_hi =
          static_cast<uint64_t>(clamped_hi) - static_cast<uint64_t>(dense_min_);
      const auto word_lo = static_cast<size_t>(off_lo >> 6);
      const auto word_hi = static_cast<size_t>(off_hi >> 6);
      if (word_hi - word_lo > 4096) {
        return true;
      }
      const uint64_t low_mask = ~uint64_t{0} << (off_lo & 63);
      const uint64_t high_mask = (~uint64_t{0}) >> (63 - (off_hi & 63));
      if (word_lo == word_hi) {
        return (dense_bits_[word_lo] & low_mask & high_mask) != 0;
      }
      if ((dense_bits_[word_lo] & low_mask) != 0) {
        return true;
      }
      for (size_t w = word_lo + 1; w < word_hi; ++w) {
        if (dense_bits_[w] != 0) {
          return true;
        }
      }
      return (dense_bits_[word_hi] & high_mask) != 0;
    }
    // Lean proof: lean/TinylambOpt/Execution/VectorizedJoinAndPruning.lean
    //   (range_check_conservative_sound)
    if (lo <= min_k && hi >= max_k) {
      return true;
    }
    const uint64_t width =
        static_cast<uint64_t>(clamped_hi) - static_cast<uint64_t>(clamped_lo);
    if (width <= 64ULL) {
      for (uint64_t off = 0; off <= width; ++off) {
        const auto k =
            static_cast<int64_t>(static_cast<uint64_t>(clamped_lo) + off);
        if (Contains(k)) {
          return true;
        }
      }
      return false;
    }
    if (slots_.size() > 1024) {
      return true;
    }
    for (const Slot& slot : slots_) {  // NOLINT(readability-use-anyofallof)
      if (slot.used != 0 && slot.key >= clamped_lo && slot.key <= clamped_hi) {
        return true;
      }
    }
    return false;
  }

  [[nodiscard]] bool Empty() const noexcept {
    return size_.load(std::memory_order_relaxed) == 0;
  }
  [[nodiscard]] size_t Size() const noexcept {
    return size_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] bool HasBounds() const noexcept {
    return has_bounds_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] int64_t MinKey() const noexcept {
    return min_key_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] int64_t MaxKey() const noexcept {
    return max_key_.load(std::memory_order_relaxed);
  }

  // Visits every distinct member.  Build-once contract: the set is frozen
  // while this runs.
  template <typename Fn>
  void ForEach(Fn&& fn) const {
    if (dense_mode_) {
      for (size_t w = 0; w < dense_bits_.size(); ++w) {
        uint64_t word = dense_bits_[w];
        while (word != 0) {
          const auto bit = static_cast<unsigned>(__builtin_ctzll(word));
          const int64_t key =
              dense_min_ +
              static_cast<int64_t>((static_cast<uint64_t>(w) << 6) + bit);
          fn(key);
          word &= word - 1;
        }
      }
      return;
    }
    for (const Slot& slot : slots_) {
      if (slot.used != 0) {
        fn(slot.key);
      }
    }
  }

 private:
  struct Slot {
    int64_t key;
    uint8_t used;
  };

  static size_t CapacityFor(size_t members) {
    size_t capacity = 16;
    while ((members + 1) * 10 > capacity * 7) {
      capacity *= 4;
    }
    return capacity;
  }

  [[nodiscard]] size_t SlotOf(int64_t key) const {
    return static_cast<size_t>(SplitMix64(static_cast<uint64_t>(key))) & mask_;
  }

  void InitDenseState(int64_t min_k, int64_t max_k,
                      std::vector<uint64_t> bits) noexcept {
    slots_.clear();
    mask_ = 0;
    dense_bits_ = std::move(bits);
    dense_min_ = min_k;
    dense_max_ = max_k;
    dense_mode_ = true;
    dense_overflow_.store(false, std::memory_order_relaxed);
  }
  void ResetBounds() noexcept {
    min_key_.store(std::numeric_limits<int64_t>::max(),
                   std::memory_order_relaxed);
    max_key_.store(std::numeric_limits<int64_t>::min(),
                   std::memory_order_relaxed);
    has_bounds_.store(false, std::memory_order_relaxed);
  }
  template <typename Comp>
  static void AtomicUpdateBound(std::atomic<int64_t>& target,
                                int64_t key) noexcept {
    int64_t cur = target.load(std::memory_order_relaxed);
    while (Comp{}(key, cur) &&
           !target.compare_exchange_weak(cur, key, std::memory_order_relaxed,
                                         std::memory_order_relaxed)) {
    }
  }

  std::vector<Slot> slots_;
  std::vector<uint64_t> dense_bits_;
  std::atomic<int64_t> min_key_{std::numeric_limits<int64_t>::max()};
  std::atomic<int64_t> max_key_{std::numeric_limits<int64_t>::min()};
  int64_t dense_min_ = 0;
  int64_t dense_max_ = 0;
  std::atomic<size_t> size_{0};
  size_t mask_ = 0;
  std::atomic<bool> dense_overflow_{false};
  bool dense_mode_ = false;
  std::atomic<bool> has_bounds_{false};
};

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_FLAT_INT_KEY_MAP_HPP
