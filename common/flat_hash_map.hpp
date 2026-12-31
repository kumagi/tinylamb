#pragma once

#include <algorithm>
#include <bit>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include "common/hash.hpp"

namespace tinylamb {
namespace detail {

template <typename K>
struct DefaultFlatHash {
  uint64_t operator()(const K& key) const noexcept {
    if constexpr (std::is_integral_v<K> || std::is_enum_v<K>) {
      return SplitMix64Finalizer(static_cast<uint64_t>(key));
    } else if constexpr (std::is_pointer_v<K>) {
      return SplitMix64Finalizer(
          static_cast<uint64_t>(reinterpret_cast<std::uintptr_t>(key)));
    } else if constexpr (std::is_same_v<K, std::string> ||
                         std::is_same_v<K, std::string_view>) {
      return HashBytes64(std::string_view(key));
    } else {
      return static_cast<uint64_t>(std::hash<K>{}(key));
    }
  }
};

template <typename H, typename E>
concept TransparentPair = requires {
  typename H::is_transparent;
  typename E::is_transparent;
};

}  // namespace detail

// Open-addressing hash map: 1-byte H2 tags, linear probing, max 75% load.
// Insertions and rehashes invalidate pointers, references, and iterators.
template <typename Key, typename Value,
          typename Hash = detail::DefaultFlatHash<Key>,
          typename KeyEqual = std::equal_to<Key>>
class FlatHashMap {
 public:
  using key_type = Key;
  using mapped_type = Value;
  using value_type = std::pair<const Key, Value>;
  using size_type = std::size_t;
  using difference_type = std::ptrdiff_t;
  using hasher = Hash;
  using key_equal = KeyEqual;
  using reference = value_type&;
  using const_reference = const value_type&;
  using pointer = value_type*;
  using const_pointer = const value_type*;

 private:
  static constexpr uint8_t kEmpty = 0x00, kTombstone = 0x01;
  static constexpr size_type kMinCapacity = 16;
  static constexpr size_type kNpos = std::numeric_limits<size_type>::max();

  static constexpr bool IsOccupied(uint8_t tag) noexcept {
    return (tag & 0x80U) != 0;
  }
  static constexpr uint8_t H2(uint64_t h) noexcept {
    return static_cast<uint8_t>((h >> 57) | 0x80U);
  }
  union Slot {
    Slot() noexcept {}
    Slot(const Slot&) = delete;
    Slot& operator=(const Slot&) = delete;
    Slot(Slot&&) = delete;
    Slot& operator=(Slot&&) = delete;
    ~Slot() {}
    value_type kv;
  };

  template <bool IsConst>
  class IteratorImpl {
   public:
    using iterator_category = std::forward_iterator_tag;
    using iterator_concept = std::forward_iterator_tag;
    using value_type = FlatHashMap::value_type;
    using difference_type = std::ptrdiff_t;
    using pointer = std::conditional_t<IsConst, const value_type*, value_type*>;
    using reference =
        std::conditional_t<IsConst, const value_type&, value_type&>;

    IteratorImpl() noexcept = default;
    template <bool WasConst>
      requires(IsConst && !WasConst)
    IteratorImpl(const IteratorImpl<WasConst>& o) noexcept
        : map_(o.map_), idx_(o.idx_) {}

    reference operator*() const noexcept { return map_->slots_[idx_].kv; }
    pointer operator->() const noexcept { return &map_->slots_[idx_].kv; }
    IteratorImpl& operator++() noexcept {
      ++idx_;
      SkipEmpty();
      return *this;
    }
    IteratorImpl operator++(int) noexcept {
      auto tmp = *this;
      ++(*this);
      return tmp;
    }
    friend bool operator==(const IteratorImpl& a,
                           const IteratorImpl& b) noexcept {
      return a.map_ == b.map_ && a.idx_ == b.idx_;
    }

   private:
    friend class FlatHashMap;
    using MapPtr =
        std::conditional_t<IsConst, const FlatHashMap*, FlatHashMap*>;
    IteratorImpl(MapPtr map, size_type idx) noexcept : map_(map), idx_(idx) {
      SkipEmpty();
    }
    void SkipEmpty() noexcept {
      while (map_ != nullptr && idx_ < map_->capacity_ &&
             !IsOccupied(map_->ctrl_[idx_])) {
        ++idx_;
      }
    }
    MapPtr map_{nullptr};
    size_type idx_{0};
  };

 public:
  using iterator = IteratorImpl<false>;
  using const_iterator = IteratorImpl<true>;

  FlatHashMap() = default;
  explicit FlatHashMap(size_type initial_capacity, Hash hash = Hash(),
                       KeyEqual equal = KeyEqual())
      : hash_(std::move(hash)), equal_(std::move(equal)) {
    reserve(initial_capacity);
  }
  FlatHashMap(std::initializer_list<value_type> init,
              size_type initial_capacity = 0, Hash hash = Hash(),
              KeyEqual equal = KeyEqual())
      : hash_(std::move(hash)), equal_(std::move(equal)) {
    RollbackGuard rollback([this]() noexcept { DestroyOccupied(); });
    reserve(std::max(initial_capacity, init.size()));
    for (const auto& item : init) {
      emplace(item.first, item.second);
    }
    rollback.Release();
  }
  FlatHashMap(const FlatHashMap& o) : hash_(o.hash_), equal_(o.equal_) {
    if (o.size_ == 0) {
      return;
    }
    RollbackGuard rollback([this]() noexcept { DestroyOccupied(); });
    RehashTo(CapacityForCount(o.size_));
    for (size_type i = 0; i < o.capacity_; ++i) {
      if (IsOccupied(o.ctrl_[i])) {
        PlaceUnique(ctrl_.get(), slots_.get(), capacity_ - 1,
                    o.slots_[i].kv.first, o.slots_[i].kv.second);
      }
    }
    size_ = o.size_;
    rollback.Release();
  }
  FlatHashMap(FlatHashMap&& o) noexcept
      : ctrl_(std::move(o.ctrl_)),
        slots_(std::move(o.slots_)),
        capacity_(std::exchange(o.capacity_, 0)),
        size_(std::exchange(o.size_, 0)),
        tombstones_(std::exchange(o.tombstones_, 0)),
        hash_(std::move(o.hash_)),
        equal_(std::move(o.equal_)) {}
  FlatHashMap& operator=(const FlatHashMap& o) {
    if (this != &o) {
      FlatHashMap tmp(o);
      swap(tmp);
    }
    return *this;
  }
  FlatHashMap& operator=(FlatHashMap&& o) noexcept {
    if (this != &o) {
      FlatHashMap tmp(std::move(o));
      swap(tmp);
    }
    return *this;
  }
  ~FlatHashMap() { DestroyOccupied(); }

  void swap(FlatHashMap& o) noexcept {
    using std::swap;
    swap(ctrl_, o.ctrl_);
    swap(slots_, o.slots_);
    swap(capacity_, o.capacity_);
    swap(size_, o.size_);
    swap(tombstones_, o.tombstones_);
    swap(hash_, o.hash_);
    swap(equal_, o.equal_);
  }

  iterator begin() noexcept { return iterator(this, 0); }
  iterator end() noexcept { return iterator(this, capacity_); }
  [[nodiscard]] const_iterator begin() const noexcept {
    return const_iterator(this, 0);
  }
  [[nodiscard]] const_iterator end() const noexcept {
    return const_iterator(this, capacity_);
  }
  [[nodiscard]] const_iterator cbegin() const noexcept { return begin(); }
  [[nodiscard]] const_iterator cend() const noexcept { return end(); }

  [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
  [[nodiscard]] size_type size() const noexcept { return size_; }
  [[nodiscard]] size_type capacity() const noexcept { return capacity_; }
  [[nodiscard]] size_type MemoryBytes() const noexcept {
    return capacity_ * (sizeof(uint8_t) + sizeof(Slot));
  }

  void clear() noexcept {
    if (capacity_ != 0) {
      DestroyOccupied();
      std::fill_n(ctrl_.get(), capacity_, kEmpty);
      size_ = tombstones_ = 0;
    }
  }
  void reserve(size_type count) {
    if (count > 0) {
      if (const size_type want = CapacityForCount(count); want > capacity_) {
        RehashTo(want);
      }
    }
  }
  void shrink_to_fit() {
    if (size_ == 0) {
      DestroyOccupied();
      ctrl_.reset();
      slots_.reset();
      capacity_ = size_ = tombstones_ = 0;
    } else if (const size_type min_cap = CapacityForCount(size_);
               min_cap < capacity_ || tombstones_ > 0) {
      RehashTo(min_cap);
    }
  }

  iterator find(const key_type& key) noexcept { return FindIter(this, key); }
  [[nodiscard]] const_iterator find(const key_type& key) const noexcept {
    return FindIter(this, key);
  }
  template <typename K>
    requires detail::TransparentPair<Hash, KeyEqual>
  iterator find(const K& key) noexcept {
    return FindIter(this, key);
  }
  template <typename K>
    requires detail::TransparentPair<Hash, KeyEqual>
  [[nodiscard]] const_iterator find(const K& key) const noexcept {
    return FindIter(this, key);
  }

  [[nodiscard]] bool contains(const key_type& key) const noexcept {
    return FindSlot(key) != kNpos;
  }
  template <typename K>
    requires detail::TransparentPair<Hash, KeyEqual>
  [[nodiscard]] bool contains(const K& key) const noexcept {
    return FindSlot(key) != kNpos;
  }
  [[nodiscard]] size_type count(const key_type& key) const noexcept {
    return contains(key) ? 1 : 0;
  }

  mapped_type& at(const key_type& key) {
    return const_cast<mapped_type&>(std::as_const(*this).at(key));
  }
  [[nodiscard]] const mapped_type& at(const key_type& key) const {
    const size_type idx = FindSlot(key);
    if (idx == kNpos) {
      throw std::out_of_range("FlatHashMap::at: key not found");
    }
    return slots_[idx].kv.second;
  }

  mapped_type& operator[](const key_type& key) {
    return try_emplace(key).first->second;
  }
  mapped_type& operator[](key_type&& key) {
    return try_emplace(std::move(key)).first->second;
  }

  template <typename... Args>
  std::pair<iterator, bool> try_emplace(const key_type& key, Args&&... args) {
    return TryEmplaceImpl(key, std::forward<Args>(args)...);
  }
  template <typename... Args>
  std::pair<iterator, bool> try_emplace(key_type&& key, Args&&... args) {
    return TryEmplaceImpl(std::move(key), std::forward<Args>(args)...);
  }
  std::pair<iterator, bool> insert(const value_type& kv) {
    return try_emplace(kv.first, kv.second);
  }
  std::pair<iterator, bool> insert(value_type&& kv) {
    return try_emplace(std::move(const_cast<Key&>(kv.first)),
                       std::move(kv.second));
  }
  template <typename K, typename V>
  std::pair<iterator, bool> emplace(K&& key, V&& value) {
    return try_emplace(std::forward<K>(key), std::forward<V>(value));
  }
  template <typename P>
  std::pair<iterator, bool> emplace(P&& pair_arg) {
    return try_emplace(std::forward<P>(pair_arg).first,
                       std::forward<P>(pair_arg).second);
  }
  template <typename M>
  std::pair<iterator, bool> insert_or_assign(const key_type& key, M&& obj) {
    return InsertOrAssignImpl(key, std::forward<M>(obj));
  }
  template <typename M>
  std::pair<iterator, bool> insert_or_assign(key_type&& key, M&& obj) {
    return InsertOrAssignImpl(std::move(key), std::forward<M>(obj));
  }

  iterator erase(const_iterator pos) noexcept {
    const size_type idx = pos.idx_;
    if (idx < capacity_ && IsOccupied(ctrl_[idx])) {
      EraseSlot(idx);
      return iterator(this, idx + 1);
    }
    return end();
  }
  iterator erase(iterator pos) noexcept { return erase(const_iterator(pos)); }
  size_type erase(const key_type& key) noexcept { return EraseKey(key); }
  template <typename K>
    requires detail::TransparentPair<Hash, KeyEqual>
  size_type erase(const K& key) noexcept {
    return EraseKey(key);
  }

  friend bool operator==(const FlatHashMap& a, const FlatHashMap& b) {
    if (a.size_ != b.size_) {
      return false;
    }
    return std::ranges::all_of(a, [&b](const auto& kv) {
      const auto it = b.find(kv.first);
      return it != b.end() && it->second == kv.second;
    });
  }

 private:
  static size_type CapacityForCount(size_type count) noexcept {
    constexpr size_type kMaxCap = size_type{1} << (sizeof(size_type) * 8 - 1);
    if (count > (kMaxCap / 4) * 3) {
      return kMaxCap;
    }
    return std::bit_ceil(std::max(kMinCapacity, (count * 4 + 2) / 3));
  }

  template <typename Self, typename K>
  static auto FindIter(Self* self, const K& key) noexcept {
    const size_type idx = self->FindSlot(key);
    using Iter =
        std::conditional_t<std::is_const_v<Self>, const_iterator, iterator>;
    return idx == kNpos ? self->end() : Iter(self, idx);
  }

  template <typename K, typename M>
  std::pair<iterator, bool> InsertOrAssignImpl(K&& key, M&& obj) {
    auto [it, inserted] =
        try_emplace(std::forward<K>(key), std::forward<M>(obj));
    if (!inserted) {
      it->second = std::forward<M>(obj);
    }
    return {it, inserted};
  }

  void EraseSlot(size_type idx) noexcept {
    std::destroy_at(&slots_[idx].kv);
    ctrl_[idx] = kTombstone;
    --size_;
    ++tombstones_;
  }
  template <typename K>
  size_type EraseKey(const K& key) noexcept {
    const size_type idx = FindSlot(key);
    if (idx == kNpos) {
      return 0;
    }
    EraseSlot(idx);
    return 1;
  }

  template <typename K>
  [[nodiscard]] size_type FindSlot(const K& key) const noexcept {
    if (size_ == 0 || capacity_ == 0) {
      return kNpos;
    }
    const auto h = static_cast<uint64_t>(hash_(key));
    const uint8_t tag = H2(h);
    const size_type mask = capacity_ - 1;
    size_type idx = static_cast<size_type>(h) & mask;
    for (size_type probes = 0; probes < capacity_; ++probes) {
      const uint8_t ctrl = ctrl_[idx];
      if (ctrl == tag && equal_(slots_[idx].kv.first, key)) {
        return idx;
      }
      if (ctrl == kEmpty) {
        return kNpos;
      }
      idx = (idx + 1) & mask;
    }
    return kNpos;
  }

  template <typename K, typename V>
  void PlaceUnique(uint8_t* ctrl, Slot* slots, size_type mask, K&& key,
                   V&& val) const {
    const auto h = static_cast<uint64_t>(hash_(key));
    size_type idx = static_cast<size_type>(h) & mask;
    while (ctrl[idx] != kEmpty) {
      idx = (idx + 1) & mask;
    }
    std::construct_at(&slots[idx].kv, std::forward<K>(key),
                      std::forward<V>(val));
    ctrl[idx] = H2(h);
  }

  // Throwing-move but copyable entries are relocated by copy so that a failed
  // rehash leaves the table untouched (strong guarantee).
  static constexpr bool kRehashByCopy =
      !(std::is_nothrow_move_constructible_v<Key> &&
        std::is_nothrow_move_constructible_v<Value>) &&
      std::is_copy_constructible_v<Key> && std::is_copy_constructible_v<Value>;

  void RehashTo(size_type new_cap) {
    // NOLINTNEXTLINE(modernize-avoid-c-arrays)
    auto new_ctrl = std::make_unique<uint8_t[]>(new_cap);
    std::fill_n(new_ctrl.get(), new_cap, kEmpty);
    // NOLINTNEXTLINE(modernize-avoid-c-arrays)
    auto new_slots = std::make_unique<Slot[]>(new_cap);
    const size_type new_mask = new_cap - 1;
    if constexpr (kRehashByCopy) {
      RollbackGuard rollback([&]() noexcept {
        DestroyOccupiedIn(new_ctrl.get(), new_slots.get(), new_cap);
      });
      for (size_type i = 0; i < capacity_; ++i) {
        if (IsOccupied(ctrl_[i])) {
          const auto& old_kv = slots_[i].kv;
          PlaceUnique(new_ctrl.get(), new_slots.get(), new_mask, old_kv.first,
                      old_kv.second);
        }
      }
      rollback.Release();
      DestroyOccupied();
    } else {
      size_type moved = 0;
      RollbackGuard rollback([&]() noexcept {
        DestroyOccupiedIn(new_ctrl.get(), new_slots.get(), new_cap);
        size_ -= moved;
        tombstones_ += moved;
      });
      for (size_type i = 0; i < capacity_; ++i) {
        if (!IsOccupied(ctrl_[i])) {
          continue;
        }
        auto& old_kv = slots_[i].kv;
        const auto h = static_cast<uint64_t>(hash_(old_kv.first));
        size_type idx = static_cast<size_type>(h) & new_mask;
        while (new_ctrl[idx] != kEmpty) {
          idx = (idx + 1) & new_mask;
        }
        // Once the move starts, the source key may already be moved-from, so
        // retire the old slot whether or not construction succeeds.
        RollbackGuard retire_old([&]() noexcept {
          std::destroy_at(&old_kv);
          ctrl_[i] = kTombstone;
          ++moved;
        });
        std::construct_at(&new_slots[idx].kv,
                          std::move(const_cast<Key&>(old_kv.first)),
                          std::move(old_kv.second));
        new_ctrl[idx] = H2(h);
      }
      rollback.Release();
    }
    ctrl_ = std::move(new_ctrl);
    slots_ = std::move(new_slots);
    capacity_ = new_cap;
    tombstones_ = 0;
  }

  template <typename K, typename... Args>
  std::pair<iterator, bool> TryEmplaceImpl(K&& key, Args&&... args) {
    if (capacity_ == 0) {
      RehashTo(kMinCapacity);
    } else if ((size_ + tombstones_ + 1) * 4 > capacity_ * 3) {
      RehashTo((size_ * 2 >= capacity_) ? capacity_ * 2 : capacity_);
    }
    const auto h = static_cast<uint64_t>(hash_(key));
    const uint8_t tag = H2(h);
    const size_type mask = capacity_ - 1;
    size_type idx = static_cast<size_type>(h) & mask;
    size_type first_tomb = kNpos;
    for (;;) {
      const uint8_t ctrl = ctrl_[idx];
      if (ctrl == tag && equal_(slots_[idx].kv.first, key)) {
        return {iterator(this, idx), false};
      }
      if (ctrl == kTombstone && first_tomb == kNpos) {
        first_tomb = idx;
      } else if (ctrl == kEmpty) {
        const size_type dst = first_tomb != kNpos ? first_tomb : idx;
        std::construct_at(&slots_[dst].kv, std::piecewise_construct,
                          std::forward_as_tuple(std::forward<K>(key)),
                          std::forward_as_tuple(std::forward<Args>(args)...));
        if (ctrl_[dst] == kTombstone) {
          --tombstones_;
        }
        ctrl_[dst] = tag;
        ++size_;
        return {iterator(this, dst), true};
      }
      idx = (idx + 1) & mask;
    }
  }

  template <class Fn>
  struct RollbackGuard {
    explicit RollbackGuard(Fn fn) noexcept : fn_(std::move(fn)) {}
    RollbackGuard(const RollbackGuard&) = delete;
    RollbackGuard& operator=(const RollbackGuard&) = delete;
    ~RollbackGuard() noexcept {
      if (active_) {
        fn_();
      }
    }
    void Release() noexcept { active_ = false; }

   private:
    Fn fn_;
    bool active_{true};
  };

  static void DestroyOccupiedIn(const uint8_t* ctrl, Slot* slots,
                                size_type cap) noexcept {
    for (size_type i = 0; i < cap; ++i) {
      if (IsOccupied(ctrl[i])) {
        std::destroy_at(&slots[i].kv);
      }
    }
  }

  void DestroyOccupied() noexcept {
    DestroyOccupiedIn(ctrl_.get(), slots_.get(), capacity_);
  }

  std::unique_ptr<uint8_t[]> ctrl_;  // NOLINT(modernize-avoid-c-arrays)
  std::unique_ptr<Slot[]> slots_;    // NOLINT(modernize-avoid-c-arrays)
  size_type capacity_{0};
  size_type size_{0};
  size_type tombstones_{0};
  [[no_unique_address]] Hash hash_;
  [[no_unique_address]] KeyEqual equal_;
};

}  // namespace tinylamb
