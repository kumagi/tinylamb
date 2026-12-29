/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PAX_CHUNK_HPP
#define TINYLAMB_PAX_CHUNK_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

#include "common/platform/int128_conversion.hpp"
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
inline constexpr uint8_t kPaxNativeWireVersion = 2;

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

[[nodiscard]] bool DeserializePaxNativeBlockForTest(
    std::span<const uint8_t> raw, PaxNativeBlock* out);

// A borrowed INT64 subregion. Rows start at start_row within the block.
// Add unsigned deltas to base modulo 2^64. In PaxNative wire v2, Plain,
// BitWeave, and ForBp tails (< 1024 rows) are LSB-first little-endian
// (`msb_first == false`); full 1024-row ForBp subregions are FastLanes
// 1024-value LE tiles (`fastlanes == true`, `deltas.size() == 128 * bits`);
// constants have no payload.
struct PaxPackedView {
  std::span<const uint8_t> deltas;
  uint32_t start_row;
  uint32_t row_count;
  int64_t base;
  uint8_t bits;
  bool msb_first;
  // When present, deltas are LSB-first LE codes into unaligned LE64 entries.
  // Check each code against dictionary.size() / 8 before looking it up.
  std::span<const uint8_t> dictionary{};
  // RLE has no deltas. Each record is a BE64 value and a BE32 length.
  // Copy the view before iterating to preserve the original run cursor.
  std::span<const uint8_t> runs{};
  // True iff `deltas` is a single 1024-value FastLanes LE tile (implies
  // !msb_first && dictionary.empty() && runs.empty() && row_count == 1024 &&
  // bits in [1, 64] && deltas.size() == 128 * bits).
  bool fastlanes{false};
  [[nodiscard]] bool NextRun(int64_t* value, uint32_t* count) noexcept;
};

[[nodiscard]] std::optional<PaxPackedView> FindPaxPackedView(
    std::span<const uint8_t> raw, uint32_t row) noexcept;

// Validated directory of packed INT64 subregions inside a serialized
// PaxNative wire v2 block. Build once per pinned/active block via
// BuildPaxPackedIndex(raw, &index); lookups never re-walk or re-validate the
// directory (O(1) with a sequential cursor, O(log S) otherwise).
struct PaxPackedIndex {
  uint32_t total_rows{0};
  bool valid{false};
  std::vector<PaxPackedView> views;

  void Reset() noexcept {
    total_rows = 0;
    valid = false;
    views.clear();
  }

  [[nodiscard]] std::optional<PaxPackedView> Find(
      uint32_t row, size_t* cursor = nullptr) const noexcept;
};

// Strictly validates the entire PaxNative wire v2 INT64 block directory and
// populates `out` with its packed subregions in ascending start_row order.
// Returns false (and resets `out`) on any corrupt/truncated/invalid block or
// allocation failure (setting `*oom_out = true` on allocation failure).
[[nodiscard]] bool BuildPaxPackedIndex(std::span<const uint8_t> raw,
                                       PaxPackedIndex* out,
                                       bool* oom_out = nullptr) noexcept;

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

// Comparison operator for C3 sub-region predicate pushdown (kept in Layer 5
// with no upward dependency on expression/).
enum class PaxPredOp : uint8_t {
  kEq = 0,
  kNe = 1,
  kLt = 2,
  kLe = 3,
  kGt = 4,
  kGe = 5,
};

// C3: exact empty-string predicate pushdown for FSST (non-canonical coding:
// only proven compressed length == 0 is evaluated without decoding).
[[nodiscard]] bool EvalPaxSubRegionEmptyVarchar(
    const char* region, size_t region_len, PaxChunk::Scheme scheme, uint32_t n,
    std::vector<uint8_t>* is_empty_out);

// C3: integer predicate pushdown over kConst, kRle (1x per run), kForBp
// (overflow-free Int128 bounds short-circuit), and kDict/kOpDict (1x per entry,
// rejects out-of-range codes).
[[nodiscard]] bool EvalPaxSubRegionIntPred(
    const char* region, size_t region_len, PaxChunk::Scheme scheme,
    uint32_t param, uint32_t n, bool is_unsigned, PaxPredOp op, int64_t target,
    std::vector<uint8_t>* match_out, uint64_t* eval_units_out = nullptr);

// C3: inclusive integer BETWEEN pushdown (`lo <= x && x <= hi`) over kConst,
// kRle (1x per run), kForBp (overflow-free Int128 bounds short-circuit and
// unsigned delta range test), and kDict/kOpDict (1x per entry via
// ApplyPaxDictFunctor16 for <= 16 entries, rejects out-of-range codes).
// Returns false for unsupported schemes or invalid/truncated regions.
// Sub-regions carry no NULL bitmap; callers apply NULL masking (3VL) and any
// [overlap_begin, overlap_end) slice, matching EvalPaxSubRegionIntPred.
[[nodiscard]] bool EvalPaxSubRegionIntBetween(
    const char* region, size_t region_len, PaxChunk::Scheme scheme,
    uint32_t param, uint32_t n, bool is_unsigned, int64_t lo, int64_t hi,
    std::vector<uint8_t>* match_out, uint64_t* eval_units_out = nullptr);

// C3: ALP binary64 predicate pushdown (LN-15): evaluates inner scheme under
// IEEE-754 semantics and individually re-evaluates every exception patch.
[[nodiscard]] bool EvalPaxSubRegionAlpDoublePred(
    const char* region, size_t region_len, uint32_t n, PaxPredOp op,
    double target, std::vector<uint8_t>* match_out,
    uint32_t* exc_checked_out = nullptr);

// C4: fused byte-valued LUT functor over a <= 16-entry numeric dictionary
// (AVX2 pshufb / NEON tbl1 symmetric shuffle with scalar tail). Rejects
// out-of-range codes and surfaces entry_errors only on referenced entries.
[[nodiscard]] bool ApplyPaxDictFunctor16(const char* region, size_t region_len,
                                         uint32_t n,
                                         std::span<const uint8_t> entry_values,
                                         std::span<const uint8_t> entry_errors,
                                         uint8_t* out_values,
                                         uint8_t* out_errors);

// C5: AllVisible sub-region summary. Never populates `has_exact_int_sum` for
// DOUBLE/ALP (callers must preserve ExactF64Sum rounding).
struct PaxSubRegionSummary {
  uint64_t row_count{0};
  bool has_int_min_max{false};
  int64_t int_min{0};
  int64_t int_max{0};
  bool has_exact_int_sum{false};
  platform::Int128 int_sum{0};
  bool has_dbl_min_max{false};
  bool has_nan{false};
  double dbl_min{0.0};
  double dbl_max{0.0};
};

[[nodiscard]] std::optional<PaxSubRegionSummary>
SummarizePaxSubRegionAllVisible(const char* region, size_t region_len,
                                PaxChunk::Scheme scheme, uint32_t param,
                                uint32_t n, ValueType type, bool is_unsigned,
                                bool all_visible, bool pred_holds_all);

// C7: builds a src_code -> dst_code remap table (UINT32_MAX when unmatched).
// Sets *injective_out to false on any many-to-one mapping (e.g. und:ci fold).
inline constexpr uint32_t kPaxDictCodeMiss = UINT32_MAX;
[[nodiscard]] bool BuildPaxDictCodeRemap(
    std::span<const std::string_view> src_entries,
    std::span<const std::string_view> dst_entries, bool case_insensitive,
    std::vector<uint32_t>* remap_out, bool* injective_out);

}  // namespace tinylamb

#endif  // TINYLAMB_PAX_CHUNK_HPP
