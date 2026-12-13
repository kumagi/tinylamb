#pragma once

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
      return Fnv1a64(std::string_view(key));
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

// Open-addressing hash map with 1-byte H2 metadata tags and linear probing.
// Memory layout: ctrl_[cap] + slots_[cap], max load 75% (occupied +
// tombstones). Note: insertions and rehashes invalidate pointers, references,
// and iterators.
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
  static constexpr uint8_t kEmpty = 0x00;
  static constexpr uint8_t kTombstone = 0x01;
  static constexpr size_type kMinCapacity = 16;
  static constexpr size_type kNpos = std::numeric_limits<size_type>::max();

  static constexpr bool IsOccupied(uint8_t tag) noexcept {
    return (tag & 0x80U) != 0;
  }

  static constexpr uint8_t H2(uint64_t h) noexcept {
    return static_cast<uint8_t>((h >> 57) | 0x80U);
  }

  // Raw uninitialized slot union so `const Key` pairs can live in-place
  // without reinterpret_cast or std::launder.
  union Slot {
    Slot() noexcept {}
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

    // Allow implicit conversion from iterator to const_iterator.
    template <bool WasConst>
      requires(IsConst && !WasConst)
    IteratorImpl(const IteratorImpl<WasConst>& other) noexcept
        : map_(other.map_), idx_(other.idx_) {}

    reference operator*() const noexcept { return map_->slots_[idx_].kv; }
    pointer operator->() const noexcept { return &map_->slots_[idx_].kv; }

    IteratorImpl& operator++() noexcept {
      ++idx_;
      SkipEmpty();
      return *this;
    }

    IteratorImpl operator++(int) noexcept {
      IteratorImpl tmp = *this;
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
      if (map_ == nullptr) {
        return;
      }
      while (idx_ < map_->capacity_ && !IsOccupied(map_->ctrl_[idx_])) {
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
    if (initial_capacity > 0) {
      reserve(initial_capacity);
    }
  }

  FlatHashMap(std::initializer_list<value_type> init,
              size_type initial_capacity = 0, Hash hash = Hash(),
              KeyEqual equal = KeyEqual())
      : hash_(std::move(hash)), equal_(std::move(equal)) {
    reserve(std::max(initial_capacity, init.size()));
    for (const auto& item : init) {
      emplace(item.first, item.second);
    }
  }

  FlatHashMap(const FlatHashMap& other)
      : hash_(other.hash_), equal_(other.equal_) {
    if (other.size_ == 0) {
      return;
    }
    RehashTo(CapacityForCount(other.size_));
    for (size_type i = 0; i < other.capacity_; ++i) {
      if (IsOccupied(other.ctrl_[i])) {
        const auto& kv = other.slots_[i].kv;
        InsertUniqueUnchecked(kv.first, kv.second);
      }
    }
  }

  FlatHashMap(FlatHashMap&& other) noexcept
      : ctrl_(std::move(other.ctrl_)),
        slots_(std::move(other.slots_)),
        capacity_(other.capacity_),
        size_(other.size_),
        tombstones_(other.tombstones_),
        hash_(std::move(other.hash_)),
        equal_(std::move(other.equal_)) {
    other.capacity_ = 0;
    other.size_ = 0;
    other.tombstones_ = 0;
  }

  FlatHashMap& operator=(const FlatHashMap& other) {
    if (this == &other) {
      return *this;
    }
    FlatHashMap tmp(other);
    swap(tmp);
    return *this;
  }

  FlatHashMap& operator=(FlatHashMap&& other) noexcept {
    if (this == &other) {
      return *this;
    }
    DestroyOccupied();
    ctrl_ = std::move(other.ctrl_);
    slots_ = std::move(other.slots_);
    capacity_ = other.capacity_;
    size_ = other.size_;
    tombstones_ = other.tombstones_;
    hash_ = std::move(other.hash_);
    equal_ = std::move(other.equal_);
    other.capacity_ = 0;
    other.size_ = 0;
    other.tombstones_ = 0;
    return *this;
  }

  ~FlatHashMap() { DestroyOccupied(); }

  void swap(FlatHashMap& other) noexcept {
    using std::swap;
    swap(ctrl_, other.ctrl_);
    swap(slots_, other.slots_);
    swap(capacity_, other.capacity_);
    swap(size_, other.size_);
    swap(tombstones_, other.tombstones_);
    swap(hash_, other.hash_);
    swap(equal_, other.equal_);
  }

  iterator begin() noexcept { return iterator(this, 0); }
  iterator end() noexcept { return iterator(this, capacity_); }
  const_iterator begin() const noexcept { return const_iterator(this, 0); }
  const_iterator end() const noexcept {
    return const_iterator(this, capacity_);
  }
  const_iterator cbegin() const noexcept { return begin(); }
  const_iterator cend() const noexcept { return end(); }

  [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
  [[nodiscard]] size_type size() const noexcept { return size_; }
  [[nodiscard]] size_type capacity() const noexcept { return capacity_; }

  [[nodiscard]] size_type MemoryBytes() const noexcept {
    if (capacity_ == 0) {
      return 0;
    }
    return capacity_ * (sizeof(uint8_t) + sizeof(Slot));
  }

  void clear() noexcept {
    if (capacity_ == 0) {
      return;
    }
    DestroyOccupied();
    std::fill_n(ctrl_.get(), capacity_, kEmpty);
    size_ = 0;
    tombstones_ = 0;
  }

  void reserve(size_type count) {
    if (count == 0) {
      return;
    }
    const size_type want = CapacityForCount(count);
    if (want > capacity_) {
      RehashTo(want);
    }
  }

  void shrink_to_fit() {
    if (size_ == 0) {
      DestroyOccupied();
      ctrl_.reset();
      slots_.reset();
      capacity_ = 0;
      tombstones_ = 0;
      return;
    }
    const size_type min_cap = CapacityForCount(size_);
    if (min_cap < capacity_ || tombstones_ > 0) {
      RehashTo(min_cap);
    }
  }

  iterator find(const key_type& key) noexcept {
    const size_type idx = FindSlot(key);
    return idx == kNpos ? end() : iterator(this, idx);
  }

  const_iterator find(const key_type& key) const noexcept {
    const size_type idx = FindSlot(key);
    return idx == kNpos ? end() : const_iterator(this, idx);
  }

  template <typename K>
    requires detail::TransparentPair<Hash, KeyEqual>
  iterator find(const K& key) noexcept {
    const size_type idx = FindSlot(key);
    return idx == kNpos ? end() : iterator(this, idx);
  }

  template <typename K>
    requires detail::TransparentPair<Hash, KeyEqual>
  const_iterator find(const K& key) const noexcept {
    const size_type idx = FindSlot(key);
    return idx == kNpos ? end() : const_iterator(this, idx);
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
    const size_type idx = FindSlot(key);
    if (idx == kNpos) {
      throw std::out_of_range("FlatHashMap::at: key not found");
    }
    return slots_[idx].kv.second;
  }

  const mapped_type& at(const key_type& key) const {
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
    auto [it, inserted] = try_emplace(key, std::forward<M>(obj));
    if (!inserted) {
      it->second = std::forward<M>(obj);
    }
    return {it, inserted};
  }

  template <typename M>
  std::pair<iterator, bool> insert_or_assign(key_type&& key, M&& obj) {
    auto [it, inserted] = try_emplace(std::move(key), std::forward<M>(obj));
    if (!inserted) {
      it->second = std::forward<M>(obj);
    }
    return {it, inserted};
  }

  iterator erase(const_iterator pos) noexcept {
    const size_type idx = pos.idx_;
    if (idx < capacity_ && IsOccupied(ctrl_[idx])) {
      std::destroy_at(&slots_[idx].kv);
      ctrl_[idx] = kTombstone;
      --size_;
      ++tombstones_;
      return iterator(this, idx + 1);
    }
    return end();
  }

  iterator erase(iterator pos) noexcept { return erase(const_iterator(pos)); }

  size_type erase(const key_type& key) noexcept {
    const size_type idx = FindSlot(key);
    if (idx == kNpos) {
      return 0;
    }
    std::destroy_at(&slots_[idx].kv);
    ctrl_[idx] = kTombstone;
    --size_;
    ++tombstones_;
    return 1;
  }

  template <typename K>
    requires detail::TransparentPair<Hash, KeyEqual>
  size_type erase(const K& key) noexcept {
    const size_type idx = FindSlot(key);
    if (idx == kNpos) {
      return 0;
    }
    std::destroy_at(&slots_[idx].kv);
    ctrl_[idx] = kTombstone;
    --size_;
    ++tombstones_;
    return 1;
  }

  friend bool operator==(const FlatHashMap& a, const FlatHashMap& b) {
    if (a.size_ != b.size_) {
      return false;
    }
    for (const auto& [k, v] : a) {
      const auto it = b.find(k);
      if (it == b.end() || !(it->second == v)) {
        return false;
      }
    }
    return true;
  }

 private:
  static size_type CapacityForCount(size_type count) noexcept {
    // Choose smallest power-of-2 capacity >= kMinCapacity with count <= 75%.
    constexpr size_type kMaxCap = size_type{1} << (sizeof(size_type) * 8 - 1);
    if (count > (kMaxCap / 4) * 3) {
      return kMaxCap;
    }
    const size_type min_slots = (count * 4 + 2) / 3;
    return std::bit_ceil(std::max(kMinCapacity, min_slots));
  }

  template <typename K>
  size_type FindSlot(const K& key) const noexcept {
    if (size_ == 0 || capacity_ == 0) {
      return kNpos;
    }
    const uint64_t h = static_cast<uint64_t>(hash_(key));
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

  void MaybeGrowForInsert() {
    if (capacity_ == 0) {
      RehashTo(kMinCapacity);
      return;
    }
    // Keep at least 25% empty slots so probing always terminates on kEmpty.
    if ((size_ + tombstones_ + 1) * 4 > capacity_ * 3) {
      const size_type next_cap =
          (size_ * 2 >= capacity_) ? capacity_ * 2 : capacity_;
      RehashTo(next_cap);
    }
  }

  void RehashTo(size_type new_cap) {
    auto new_ctrl = std::make_unique<uint8_t[]>(new_cap);
    std::fill_n(new_ctrl.get(), new_cap, kEmpty);
    auto new_slots = std::make_unique<Slot[]>(new_cap);

    const size_type new_mask = new_cap - 1;
    for (size_type i = 0; i < capacity_; ++i) {
      if (!IsOccupied(ctrl_[i])) {
        continue;
      }
      auto& old_kv = slots_[i].kv;
      const uint64_t h = static_cast<uint64_t>(hash_(old_kv.first));
      const uint8_t tag = H2(h);
      size_type idx = static_cast<size_type>(h) & new_mask;
      while (new_ctrl[idx] != kEmpty) {
        idx = (idx + 1) & new_mask;
      }
      std::construct_at(&new_slots[idx].kv,
                        std::move(const_cast<Key&>(old_kv.first)),
                        std::move(old_kv.second));
      new_ctrl[idx] = tag;
      std::destroy_at(&old_kv);
    }

    ctrl_ = std::move(new_ctrl);
    slots_ = std::move(new_slots);
    capacity_ = new_cap;
    tombstones_ = 0;
  }

  template <typename K, typename... Args>
  std::pair<iterator, bool> TryEmplaceImpl(K&& key, Args&&... args) {
    MaybeGrowForInsert();
    const uint64_t h = static_cast<uint64_t>(hash_(key));
    const uint8_t tag = H2(h);
    const size_type mask = capacity_ - 1;
    size_type idx = static_cast<size_type>(h) & mask;
    size_type first_tombstone = kNpos;
    for (;;) {
      const uint8_t ctrl = ctrl_[idx];
      if (ctrl == tag && equal_(slots_[idx].kv.first, key)) {
        return {iterator(this, idx), false};
      }
      if (ctrl == kTombstone && first_tombstone == kNpos) {
        first_tombstone = idx;
      } else if (ctrl == kEmpty) {
        const size_type dst = first_tombstone != kNpos ? first_tombstone : idx;
        const bool was_tomb = (ctrl_[dst] == kTombstone);
        std::construct_at(&slots_[dst].kv, std::piecewise_construct,
                          std::forward_as_tuple(std::forward<K>(key)),
                          std::forward_as_tuple(std::forward<Args>(args)...));
        if (was_tomb) {
          --tombstones_;
        }
        ctrl_[dst] = tag;
        ++size_;
        return {iterator(this, dst), true};
      }
      idx = (idx + 1) & mask;
    }
  }

  template <typename K, typename V>
  void InsertUniqueUnchecked(K&& key, V&& value) {
    const uint64_t h = static_cast<uint64_t>(hash_(key));
    const uint8_t tag = H2(h);
    const size_type mask = capacity_ - 1;
    size_type idx = static_cast<size_type>(h) & mask;
    while (ctrl_[idx] != kEmpty) {
      idx = (idx + 1) & mask;
    }
    std::construct_at(&slots_[idx].kv, std::forward<K>(key),
                      std::forward<V>(value));
    ctrl_[idx] = tag;
    ++size_;
  }

  void DestroyOccupied() noexcept {
    for (size_type i = 0; i < capacity_; ++i) {
      if (IsOccupied(ctrl_[i])) {
        std::destroy_at(&slots_[i].kv);
      }
    }
  }

  std::unique_ptr<uint8_t[]> ctrl_;
  std::unique_ptr<Slot[]> slots_;
  size_type capacity_{0};
  size_type size_{0};
  size_type tombstones_{0};
  [[no_unique_address]] Hash hash_;
  [[no_unique_address]] KeyEqual equal_;
};

}  // namespace tinylamb
