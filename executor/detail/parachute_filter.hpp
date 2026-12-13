/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PARACHUTE_FILTER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PARACHUTE_FILTER_HPP

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/runtime_filter.hpp"

namespace tinylamb::relational_detail {

// PVLDB 2025 "Parachute: Single-Pass Bi-Directional Information Passing"
// (Stoian et al.):
// Precomputes compact b-bit (8- or 16-bit) join-induced fingerprint columns on
// the foreign-key (fact) table encoding attribute value buckets of referenced
// primary-key (dimension) tables. At query time, selective dimension predicates
// translate in O(1) to bitmasks; a single scan over the fact table prunes
// non-matching rows before decoding payload columns or probing join hash tables
// while maintaining zero false negatives.

enum class ParachuteBitWidth : uint8_t {
  kBits8 = 8,
  kBits16 = 16,
};

struct ParachuteBinSpec {
  ParachuteBitWidth width{ParachuteBitWidth::kBits16};
  // Sorted upper bounds for equi-depth / equi-width numeric bins.
  // Bin k covers (boundaries[k-1], boundaries[k]] (with bin 0 covering
  // (-inf, boundaries[0]] and the last bin covering (boundaries.back(), +inf)).
  // Number of bins = boundaries.size() + 1 <= static_cast<size_t>(width).
  std::vector<int64_t> boundaries;

  [[nodiscard]] size_t NumBins() const noexcept {
    const size_t max_bins =
        std::clamp<size_t>(static_cast<size_t>(width), 1, 16);
    return std::min(boundaries.size() + 1, max_bins);
  }

  // Build evenly-spaced equi-width bin boundaries across [min_val, max_val].
  static ParachuteBinSpec EquiWidth(int64_t min_val, int64_t max_val,
                                    ParachuteBitWidth width);

  // Build approximate equi-depth bin boundaries from a sample of PK values.
  static ParachuteBinSpec EquiDepth(std::vector<int64_t> sample,
                                    ParachuteBitWidth width);

  // Map a single attribute value to its 1-hot bitmask (1u << bin_idx).
  [[nodiscard]] uint16_t ValueToBit(int64_t value) const noexcept;

  // Soundly translate a range predicate [lo, hi] (inclusive, optional bounds)
  // into a query bitmask covering every bin that overlaps [lo, hi].
  [[nodiscard]] uint16_t TranslateRange(
      std::optional<int64_t> lo, std::optional<int64_t> hi) const noexcept;

  // Soundly translate an equality predicate (col = val).
  [[nodiscard]] uint16_t TranslateEquals(int64_t value) const noexcept;

  // Soundly translate an IN predicate (col IN (...)).
  [[nodiscard]] uint16_t TranslateIn(
      std::span<const int64_t> values) const noexcept;
};

// When the attribute is the PK itself we can fingerprint FK bits directly,
// without a lookup. Each group of four bits gives a candidate 16-bin
// partition. The filtered dimension supplies the allowed bins.
struct ParachuteKeyMask {
  std::array<uint16_t, 8> masks{};
  void Observe(int64_t pk) noexcept;
};

class ParachuteFingerprintColumn {
 public:
  ParachuteFingerprintColumn() = default;
  explicit ParachuteFingerprintColumn(ParachuteBinSpec spec);

  // Returns zero to bypass pruning when the sample is not selective.
  [[nodiscard]] uint16_t PrepareKeys(std::span<const int64_t> keys,
                                     const ParachuteKeyMask& allowed);

  // Build the FK-side fingerprint column from FK keys and a PK->attribute map.
  // Rows with NULL FK (null_flags[i] != 0) or unmatched PK receive bitmask 0
  // (safely pruned by any inner-join predicate).
  void BuildFromForeignKeys(
      std::span<const int64_t> fk_keys, std::span<const uint8_t> fk_nulls,
      const std::unordered_map<int64_t, int64_t>& pk_to_attr);

  [[nodiscard]] ParachuteBitWidth Width() const noexcept { return spec_.width; }
  [[nodiscard]] size_t RowCount() const noexcept { return row_count_; }
  [[nodiscard]] const ParachuteBinSpec& Spec() const noexcept { return spec_; }
  [[nodiscard]] size_t MemoryBytes() const noexcept {
    return (bits8_.size() * sizeof(uint8_t)) +
           (bits16_.size() * sizeof(uint16_t));
  }

  [[nodiscard]] const std::vector<uint8_t>& Data8() const noexcept {
    return bits8_;
  }
  [[nodiscard]] const std::vector<uint16_t>& Data16() const noexcept {
    return bits16_;
  }

  // Single-pass filter over this fingerprint column. Appends surviving row
  // indices to `out_selection`.
  void FilterRows(uint16_t query_mask,
                  std::vector<uint32_t>* out_selection) const;

 private:
  ParachuteBinSpec spec_;
  size_t row_count_{0};
  std::vector<uint8_t> bits8_;
  std::vector<uint16_t> bits16_;
};

// Single-pass conjunctive Parachute filter across two 16-bit fingerprint
// columns (e.g., two star-schema dimensions filtered simultaneously),
// optionally populating a backward RuntimeFilterBuilder for a third join key in
// the exact same scan pass.
void ParachuteFilterPairSinglePass(
    const ParachuteFingerprintColumn& col_a, uint16_t mask_a,
    const ParachuteFingerprintColumn& col_b, uint16_t mask_b,
    std::vector<uint32_t>* out_selection,
    std::span<const int64_t> backward_key_col = {},
    RuntimeFilterBuilder* backward_rf = nullptr);

// General single-pass conjunctive Parachute filter across N fingerprint
// columns.
void ParachuteFilterMultiSinglePass(
    std::span<const ParachuteFingerprintColumn* const> cols,
    std::span<const uint16_t> masks, std::vector<uint32_t>* out_selection);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_PARACHUTE_FILTER_HPP
