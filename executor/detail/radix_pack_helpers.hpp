/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_RADIX_PACK_HELPERS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_RADIX_PACK_HELPERS_HPP

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

namespace tinylamb::relational_detail {

// Lossless bijection packing binary-collation strings of byte length <= 7
// into a single uint64_t (big-endian zero-padded bytes in bits [63..8] and byte
// length in bits [7..0]). UINT64_MAX (low byte 0xFF) is never produced and can
// safely serve as an empty hash-table sentinel.
inline std::optional<uint64_t> PackShortString7(std::string_view s) noexcept {
  if (s.size() > 7) {
    return std::nullopt;
  }
  auto word = static_cast<uint64_t>(s.size());
  for (size_t i = 0; i < s.size(); ++i) {
    word |= static_cast<uint64_t>(static_cast<uint8_t>(s[i]))
            << ((7U - i) * 8U);
  }
  return word;
}

// Order-preserving (ASC) / order-reversing (DESC) unsigned encoding of signed
// int64_t keys over the full [INT64_MIN, INT64_MAX] range.
constexpr uint64_t EncodeSignedInt64ForRadix(int64_t v,
                                             bool ascending) noexcept {
  const uint64_t u = static_cast<uint64_t>(v) ^ (uint64_t{1} << 63);
  return ascending ? u : ~u;
}

// Stable base-256 LSB radix sort on uint64_t sort keys, skipping byte passes
// whose XOR difference mask across all items is zero.
template <typename T, typename KeyFn>
void StableRadixSortByUint64Key(std::vector<T>& items, KeyFn&& key_fn) {
  const size_t n = items.size();
  if (n < 2) {
    return;
  }
  const uint64_t first_k = key_fn(items[0]);
  uint64_t diff_mask = 0;
  for (size_t i = 1; i < n; ++i) {
    diff_mask |= (key_fn(items[i]) ^ first_k);
  }
  if (diff_mask == 0) {
    return;
  }
  std::vector<T> scratch(n);
  std::array<size_t, 256> counts{};
  for (unsigned shift = 0; shift < 64; shift += 8) {
    if (((diff_mask >> shift) & 0xFFU) == 0) {
      continue;
    }
    counts.fill(0);
    for (size_t i = 0; i < n; ++i) {
      ++counts[(key_fn(items[i]) >> shift) & 0xFFU];
    }
    size_t sum = 0;
    for (size_t b = 0; b < 256; ++b) {
      const size_t c = counts[b];
      counts[b] = sum;
      sum += c;
    }
    for (size_t i = 0; i < n; ++i) {
      const auto byte =
          static_cast<uint8_t>((key_fn(items[i]) >> shift) & 0xFFU);
      scratch[counts[byte]++] = std::move(items[i]);
    }
    items.swap(scratch);
  }
}

template <typename T, typename KeyFn, typename TieCmp>
inline void StableRadixSortByUint64KeyAndTieBreak(std::vector<T>& items,
                                                  KeyFn&& key_fn,
                                                  TieCmp&& tie_cmp) {
  StableRadixSortByUint64Key(items, key_fn);
  const size_t n = items.size();
  for (size_t i = 0; i < n;) {
    const uint64_t k = key_fn(items[i]);
    size_t j = i + 1;
    while (j < n && key_fn(items[j]) == k) {
      ++j;
    }
    if (j - i > 1) {
      std::sort(items.begin() + static_cast<std::ptrdiff_t>(i),
                items.begin() + static_cast<std::ptrdiff_t>(j), tie_cmp);
    }
    i = j;
  }
}

template <typename KeyAtFn, typename TieCmp>
inline void RadixSortIndicesByUint64Key(std::vector<size_t>& indices,
                                        KeyAtFn&& key_at, TieCmp&& tie_cmp) {
  std::vector<std::pair<uint64_t, size_t>> keyed;
  keyed.reserve(indices.size());
  for (const size_t idx : indices) {
    keyed.emplace_back(key_at(idx), idx);
  }
  StableRadixSortByUint64KeyAndTieBreak(
      keyed,
      [](const std::pair<uint64_t, size_t>& p) noexcept { return p.first; },
      [&](const std::pair<uint64_t, size_t>& a,
          const std::pair<uint64_t, size_t>& b) {
        return tie_cmp(a.second, b.second);
      });
  for (size_t i = 0; i < indices.size(); ++i) {
    indices[i] = keyed[i].second;
  }
}

template <typename T, typename NullFn, typename IntFn>
inline bool TryStableRadixSortNullableInt64(std::vector<T>& items,
                                            bool ascending, bool nulls_first,
                                            NullFn&& is_null_fn,
                                            IntFn&& int_fn) {
  bool any_null = false;
  for (const auto& item : items) {
    if (is_null_fn(item)) {
      any_null = true;
      break;
    }
  }
  if (any_null) {
    for (const auto& item : items) {
      if (!is_null_fn(item)) {
        const int64_t v = int_fn(item);
        if (v == std::numeric_limits<int64_t>::min() ||
            v == std::numeric_limits<int64_t>::max()) {
          return false;
        }
      }
    }
  }
  const uint64_t null_key = nulls_first ? 0ULL : ~uint64_t{0};
  StableRadixSortByUint64Key(items, [&](const T& item) noexcept {
    if (any_null && is_null_fn(item)) {
      return null_key;
    }
    const uint64_t enc = EncodeSignedInt64ForRadix(int_fn(item), true);
    return ascending ? enc : ~enc;
  });
  return true;
}

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_RADIX_PACK_HELPERS_HPP
