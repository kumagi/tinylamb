/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PAX_CHUNK_HPP
#define TINYLAMB_PAX_CHUNK_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "common/value_type.hpp"

namespace tinylamb {

class PaxChunk final {
 public:
  static constexpr size_t kRowGroupSize = 1024;

  enum class Scheme : uint8_t {
    kPlain = 0,
    kConst = 1,
    kRle = 2,
    kForBp = 3,
    kDict = 4,
    kDeltaFp = 5,
    kBitWeave = 6,
    kFsst = 7,
    kAlp = 8,
    kOpDict = 9,
    kChimp128 = 10,
  };
};

struct PaxNativeSubRegion {
  PaxChunk::Scheme scheme{PaxChunk::Scheme::kPlain};
  uint32_t param{0};
  uint32_t row_count{0};
  std::vector<char> bytes;
};

struct PaxNativeBlock {
  ValueType type{ValueType::kNull};
  uint32_t total_rows{0};
  std::vector<PaxNativeSubRegion> subs;

  [[nodiscard]] size_t EncodedBytes() const noexcept {
    size_t total = 0;
    for (const auto& s : subs) {
      total += s.bytes.size();
    }
    return total;
  }

  [[nodiscard]] PaxChunk::Scheme DominantScheme() const noexcept {
    return subs.empty() ? PaxChunk::Scheme::kPlain : subs.front().scheme;
  }
};

inline constexpr size_t kPaxSchemeCount =
    static_cast<size_t>(PaxChunk::Scheme::kChimp128) + 1;

struct PaxColumnSchemeHint {
  bool valid{false};
  PaxChunk::Scheme scheme{PaxChunk::Scheme::kPlain};
  uint32_t blocks_since_probe{0};
};

[[nodiscard]] PaxNativeBlock EncodePaxNativeNumericBlock(
    ValueType type, bool is_unsigned, std::span<const int64_t> values,
    std::span<const uint8_t> nulls, PaxColumnSchemeHint* hint = nullptr);

[[nodiscard]] PaxNativeBlock EncodePaxNativeVarcharBlock(
    std::span<const uint8_t> bytes, std::span<const uint32_t> ends,
    std::span<const uint8_t> nulls, uint32_t n,
    PaxColumnSchemeHint* hint = nullptr);

[[nodiscard]] bool SerializePaxNativeBlock(const PaxNativeBlock& block,
                                           std::vector<uint8_t>* out);

[[nodiscard]] bool DeserializePaxNativeBlock(std::span<const uint8_t> raw,
                                             PaxNativeBlock* out);

// A borrowed INT64 subregion. Rows start at start_row within the block.
// Add unsigned deltas to base modulo 2^64. Plain and BitWeave are MSB-first,
// ForBp stores whole little-endian bytes, and constants have no payload.
struct PaxPackedView {
  std::span<const uint8_t> deltas;
  uint32_t start_row;
  uint32_t row_count;
  int64_t base;
  uint8_t bits;
  bool msb_first;
  // When present, deltas are MSB-first codes into unaligned BE64 entries.
  // Check each code against dictionary.size() / 8 before looking it up.
  std::span<const uint8_t> dictionary{};
  // RLE has no deltas. Each record is a BE64 value and a BE32 length.
  // Copy the view before iterating to preserve the original run cursor.
  std::span<const uint8_t> runs{};
  [[nodiscard]] bool NextRun(int64_t* value, uint32_t* count) noexcept;
};

[[nodiscard]] std::optional<PaxPackedView> FindPaxPackedView(
    std::span<const uint8_t> raw, uint32_t row) noexcept;

[[nodiscard]] bool DecodePaxNativeNumericBlock(const PaxNativeBlock& block,
                                               uint32_t expected_rows,
                                               int64_t* dst);

[[nodiscard]] bool DecodePaxNativeNumericBytes(std::span<const uint8_t> raw,
                                               uint32_t expected_rows,
                                               int64_t* dst);

[[nodiscard]] bool GatherPaxNativeNumericBytes(
    std::span<const uint8_t> raw, uint32_t expected_rows,
    std::span<const uint32_t> rows, int64_t* dst,
    uint64_t* point_rows_out = nullptr, uint64_t* block_rows_out = nullptr);

[[nodiscard]] bool DecodePaxNativeVarcharBlock(const PaxNativeBlock& block,
                                               const uint8_t* nulls,
                                               uint32_t expected_rows,
                                               std::vector<uint8_t>* bytes_out,
                                               std::vector<uint32_t>* ends_out,
                                               bool lengths_only = false);

[[nodiscard]] bool DecodePaxNativeVarcharBytes(
    std::span<const uint8_t> raw, const uint8_t* nulls, uint32_t expected_rows,
    std::vector<uint8_t>* bytes_out, std::vector<uint32_t>* ends_out,
    bool lengths_only = false, std::span<const uint32_t> selected_rows = {},
    bool* selected_rows_applied = nullptr);

[[nodiscard]] bool IsPaxSchemeFastRandomAccess(
    PaxChunk::Scheme scheme) noexcept;

[[nodiscard]] bool IsPaxSubRegionFastRandomAccess(const char* region,
                                                  size_t region_len,
                                                  PaxChunk::Scheme scheme,
                                                  uint32_t n,
                                                  uint32_t alive) noexcept;

[[nodiscard]] bool GatherPaxSubRegionNumeric(
    const char* region, size_t region_len, PaxChunk::Scheme scheme,
    uint32_t param, uint32_t n, std::span<const uint32_t> row_indices,
    int64_t* dst);

[[nodiscard]] std::array<uint64_t, kPaxSchemeCount>
GetPaxNativeSchemeHistogram() noexcept;

void ResetPaxNativeSchemeHistogram() noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_PAX_CHUNK_HPP
