/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/parachute_filter.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <utility>

namespace tinylamb::relational_detail {

ParachuteBinSpec ParachuteBinSpec::EquiWidth(int64_t min_val, int64_t max_val,
                                             ParachuteBitWidth width) {
  ParachuteBinSpec spec;
  spec.width = width;
  const auto num_bins = static_cast<size_t>(width);
  if (num_bins <= 1 || max_val <= min_val) {
    return spec;
  }
  spec.boundaries.reserve(num_bins - 1);
  // Compute boundaries using __int128 to avoid signed overflow.
  const __int128_t span =
      static_cast<__int128_t>(max_val) - static_cast<__int128_t>(min_val);
  for (size_t i = 1; i < num_bins; ++i) {
    const auto bound =
        static_cast<int64_t>(static_cast<__int128_t>(min_val) +
                             ((span * static_cast<__int128_t>(i)) /
                              static_cast<__int128_t>(num_bins)));
    if (spec.boundaries.empty() || bound > spec.boundaries.back()) {
      spec.boundaries.push_back(bound);
    }
  }
  return spec;
}

ParachuteBinSpec ParachuteBinSpec::EquiDepth(std::vector<int64_t> sample,
                                             ParachuteBitWidth width) {
  ParachuteBinSpec spec;
  spec.width = width;
  const auto num_bins = static_cast<size_t>(width);
  if (num_bins <= 1 || sample.empty()) {
    return spec;
  }
  std::ranges::sort(sample);
  spec.boundaries.reserve(num_bins - 1);
  for (size_t i = 1; i < num_bins; ++i) {
    const size_t idx = (sample.size() * i) / num_bins;
    const int64_t bound = sample[std::min(idx, sample.size() - 1)];
    if (spec.boundaries.empty() || bound > spec.boundaries.back()) {
      spec.boundaries.push_back(bound);
    }
  }
  return spec;
}

uint16_t ParachuteBinSpec::ValueToBit(int64_t value) const noexcept {
  const size_t max_bins = std::clamp<size_t>(static_cast<size_t>(width), 1, 16);
  const size_t n = std::min(boundaries.size(), max_bins - 1);
  size_t bin = 0;
  while (bin < n && value > boundaries[bin]) {
    ++bin;
  }
  return static_cast<uint16_t>(uint16_t{1} << bin);
}

uint16_t ParachuteBinSpec::TranslateRange(
    std::optional<int64_t> lo, std::optional<int64_t> hi) const noexcept {
  if (lo.has_value() && hi.has_value() && *lo > *hi) {
    return 0;
  }
  const size_t max_bins = std::clamp<size_t>(static_cast<size_t>(width), 1, 16);
  const size_t n = std::min(boundaries.size(), max_bins - 1);
  size_t first_bin = 0;
  if (lo.has_value()) {
    while (first_bin < n && *lo > boundaries[first_bin]) {
      ++first_bin;
    }
  }
  size_t last_bin = n;
  if (hi.has_value()) {
    last_bin = 0;
    while (last_bin < n && *hi > boundaries[last_bin]) {
      ++last_bin;
    }
  }
  uint16_t mask = 0;
  for (size_t b = first_bin; b <= last_bin; ++b) {
    mask =
        static_cast<uint16_t>(mask | static_cast<uint16_t>(uint16_t{1} << b));
  }
  return mask;
}

uint16_t ParachuteBinSpec::TranslateEquals(int64_t value) const noexcept {
  return ValueToBit(value);
}

uint16_t ParachuteBinSpec::TranslateIn(
    std::span<const int64_t> values) const noexcept {
  uint16_t mask = 0;
  for (const int64_t v : values) {
    mask = static_cast<uint16_t>(mask | ValueToBit(v));
  }
  return mask;
}

ParachuteFingerprintColumn::ParachuteFingerprintColumn(ParachuteBinSpec spec)
    : spec_(std::move(spec)) {}

namespace {
uint16_t KeyBit(int64_t key, size_t byte) noexcept {
  return static_cast<uint16_t>(
      1U << ((static_cast<uint64_t>(key) >> (byte * 8)) & 15U));
}
}  // namespace

void ParachuteKeyMask::Observe(int64_t pk) noexcept {
  for (size_t i = 0; i < masks.size(); ++i) {
    masks[i] |= KeyBit(pk, i);
  }
}

uint16_t ParachuteFingerprintColumn::PrepareKeys(
    std::span<const int64_t> keys, const ParachuteKeyMask& allowed) {
  constexpr size_t sample = 32;
  if (keys.size() < sample || spec_.width != ParachuteBitWidth::kBits16) {
    return 0;
  }
  size_t best = sample / 2;
  size_t chosen = 0;
  for (size_t i = 0; i < allowed.masks.size(); ++i) {
    const auto mask = allowed.masks[i];
    if (mask == 0 || mask == 0xffff) {
      continue;
    }
    size_t hits = 0;
    for (size_t j = 0; j < sample; ++j) {
      hits += static_cast<size_t>(
          (KeyBit(keys[j * (keys.size() / sample)], i) & mask) != 0);
    }
    if (hits < best) {
      best = hits;
      chosen = i;
      if (best == 0) {
        break;
      }
    }
  }
  if (best == sample / 2) {
    return 0;
  }
  row_count_ = keys.size();
  bits16_.resize(row_count_);
  for (size_t r = 0; r < row_count_; ++r) {
    bits16_[r] = KeyBit(keys[r], chosen);
  }
  return allowed.masks[chosen];
}

void ParachuteFingerprintColumn::BuildFromForeignKeys(
    std::span<const int64_t> fk_keys, std::span<const uint8_t> fk_nulls,
    const std::unordered_map<int64_t, int64_t>& pk_to_attr) {
  row_count_ = fk_keys.size();
  const bool has_nulls = !fk_nulls.empty();
  if (spec_.width == ParachuteBitWidth::kBits8) {
    bits16_.clear();
    bits8_.assign(row_count_, 0);
    for (size_t i = 0; i < row_count_; ++i) {
      if (has_nulls && fk_nulls[i] != 0) {
        continue;
      }
      if (const auto it = pk_to_attr.find(fk_keys[i]); it != pk_to_attr.end()) {
        bits8_[i] = static_cast<uint8_t>(spec_.ValueToBit(it->second));
      }
    }
  } else {
    bits8_.clear();
    bits16_.assign(row_count_, 0);
    for (size_t i = 0; i < row_count_; ++i) {
      if (has_nulls && fk_nulls[i] != 0) {
        continue;
      }
      if (const auto it = pk_to_attr.find(fk_keys[i]); it != pk_to_attr.end()) {
        bits16_[i] = spec_.ValueToBit(it->second);
      }
    }
  }
}

void ParachuteFingerprintColumn::FilterRows(
    uint16_t query_mask, std::vector<uint32_t>* out_selection) const {
  out_selection->clear();
  if (query_mask == 0 || row_count_ == 0) {
    return;
  }
  if (spec_.width == ParachuteBitWidth::kBits8) {
    const auto m = static_cast<uint8_t>(query_mask & 0xFFU);
    const uint8_t* data = bits8_.data();
    for (size_t i = 0; i < row_count_; ++i) {
      if ((data[i] & m) != 0) {
        out_selection->push_back(static_cast<uint32_t>(i));
      }
    }
  } else {
    const uint16_t* data = bits16_.data();
    for (size_t i = 0; i < row_count_; ++i) {
      if ((data[i] & query_mask) != 0) {
        out_selection->push_back(static_cast<uint32_t>(i));
      }
    }
  }
}

void ParachuteFilterPairSinglePass(const ParachuteFingerprintColumn& col_a,
                                   uint16_t mask_a,
                                   const ParachuteFingerprintColumn& col_b,
                                   uint16_t mask_b,
                                   std::vector<uint32_t>* out_selection,
                                   std::span<const int64_t> backward_key_col,
                                   RuntimeFilterBuilder* backward_rf) {
  out_selection->clear();
  const size_t n = std::min(col_a.RowCount(), col_b.RowCount());
  if (n == 0 || mask_a == 0 || mask_b == 0) {
    return;
  }
  const bool emit_rf = backward_rf != nullptr && backward_key_col.size() >= n;

  if (col_a.Width() == ParachuteBitWidth::kBits16 &&
      col_b.Width() == ParachuteBitWidth::kBits16) {
    const uint16_t* a = col_a.Data16().data();
    const uint16_t* b = col_b.Data16().data();
    if (emit_rf) {
      for (size_t i = 0; i < n; ++i) {
        if (((a[i] & mask_a) != 0) && ((b[i] & mask_b) != 0)) {
          out_selection->push_back(static_cast<uint32_t>(i));
          backward_rf->Observe(backward_key_col[i]);
        }
      }
    } else {
      for (size_t i = 0; i < n; ++i) {
        if (((a[i] & mask_a) != 0) && ((b[i] & mask_b) != 0)) {
          out_selection->push_back(static_cast<uint32_t>(i));
        }
      }
    }
    return;
  }

  if (col_a.Width() == ParachuteBitWidth::kBits8 &&
      col_b.Width() == ParachuteBitWidth::kBits8) {
    const auto ma = static_cast<uint8_t>(mask_a & 0xFFU);
    const auto mb = static_cast<uint8_t>(mask_b & 0xFFU);
    const uint8_t* a = col_a.Data8().data();
    const uint8_t* b = col_b.Data8().data();
    if (emit_rf) {
      for (size_t i = 0; i < n; ++i) {
        if (((a[i] & ma) != 0) && ((b[i] & mb) != 0)) {
          out_selection->push_back(static_cast<uint32_t>(i));
          backward_rf->Observe(backward_key_col[i]);
        }
      }
    } else {
      for (size_t i = 0; i < n; ++i) {
        if (((a[i] & ma) != 0) && ((b[i] & mb) != 0)) {
          out_selection->push_back(static_cast<uint32_t>(i));
        }
      }
    }
    return;
  }

  // Mixed 8-bit / 16-bit fallback.
  for (size_t i = 0; i < n; ++i) {
    const uint16_t va = (col_a.Width() == ParachuteBitWidth::kBits8)
                            ? col_a.Data8()[i]
                            : col_a.Data16()[i];
    const uint16_t vb = (col_b.Width() == ParachuteBitWidth::kBits8)
                            ? col_b.Data8()[i]
                            : col_b.Data16()[i];
    if (((va & mask_a) != 0) && ((vb & mask_b) != 0)) {
      out_selection->push_back(static_cast<uint32_t>(i));
      if (emit_rf) {
        backward_rf->Observe(backward_key_col[i]);
      }
    }
  }
}

void ParachuteFilterMultiSinglePass(
    std::span<const ParachuteFingerprintColumn* const> cols,
    std::span<const uint16_t> masks, std::vector<uint32_t>* out_selection) {
  out_selection->clear();
  if (cols.empty() || cols.size() != masks.size()) {
    return;
  }
  if (cols.size() == 1) {
    cols[0]->FilterRows(masks[0], out_selection);
    return;
  }
  if (cols.size() == 2) {
    ParachuteFilterPairSinglePass(*cols[0], masks[0], *cols[1], masks[1],
                                  out_selection);
    return;
  }
  size_t n = cols[0]->RowCount();
  for (size_t c = 0; c < cols.size(); ++c) {
    if (masks[c] == 0) {
      return;
    }
    n = std::min(n, cols[c]->RowCount());
  }
  for (size_t i = 0; i < n; ++i) {
    bool pass = true;
    for (size_t c = 0; c < cols.size(); ++c) {
      const uint16_t v = (cols[c]->Width() == ParachuteBitWidth::kBits8)
                             ? cols[c]->Data8()[i]
                             : cols[c]->Data16()[i];
      if ((v & masks[c]) == 0) {
        pass = false;
        break;
      }
    }
    if (pass) {
      out_selection->push_back(static_cast<uint32_t>(i));
    }
  }
}

}  // namespace tinylamb::relational_detail
