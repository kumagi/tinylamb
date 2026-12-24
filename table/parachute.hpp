/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_TABLE_PARACHUTE_HPP
#define TINYLAMB_TABLE_PARACHUTE_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/flat_hash_map.hpp"
#include "common/memory_budget.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"

namespace tinylamb {

// SIGMOD'25 Parachute payload ("PCH1" magic; authoritative version is
// kParachuteVersion = 2) stored under TLCS v5 optional aux tag
// `TlcsFile::kAuxTagParachute` ("PRCH", flags=0). All multi-byte fields are
// little-endian. Unknown/unmatched rows carry code 255 and always pass through,
// guaranteeing zero false negatives under MVCC deltas or missing parent rows.
inline constexpr uint32_t kParachuteMagic = 0x31484350U;  // "PCH1"
inline constexpr uint32_t kParachuteVersion = 2U;
inline constexpr uint32_t kMaxParachuteEntries = 32U;
inline constexpr size_t kMaxParachuteAttrsPerFk = 8U;
inline constexpr size_t kMaxParachutePayloadBytes = size_t{64} << 20;  // 64 MiB
inline constexpr uint8_t kParachuteCodeNull = 254U;
inline constexpr uint8_t kParachuteCodeUnknown = 255U;
inline constexpr size_t kParachuteBlockBloomMaxNdv = 16U;

enum class ParachuteEncoding : uint8_t {
  kExactU8 = 0,     // Exact bijection onto 0..253 when (max - min) <= 253.
  kOrderBinU8 = 1,  // Monotone equi-width 254-bin map onto 0..253.
};

enum ParachuteSummaryFlags : uint8_t {
  kParachuteHasNonNull = 1U << 0,
  kParachuteHasNull = 1U << 1,
  kParachuteHasUnknown = 1U << 2,
  kParachuteBloomValid = 1U << 3,
  kParachuteHasNullFk = 1U << 4,
};

struct ParachuteAttrSpec {
  slot_t parent_attr_col{0};
  bool is_unsigned{false};
};

struct ParachuteAttrValue {
  int64_t value{0};
  bool is_null{false};
};

// Preloaded parent-table (pk -> attribute values) snapshot for one ENFORCED,
// single-column, non-self-referencing integer/date/time FK.
struct ParachuteFkGroup {
  slot_t child_fk_col{0};
  slot_t parent_pk_col{0};
  page_id_t parent_first_pid{0};
  uint64_t parent_layout_generation{0};
  bool fk_is_unsigned{false};
  bool pk_is_unsigned{false};
  std::vector<ParachuteAttrSpec> attrs;
  // Maps raw parent PK bits -> index into `attr_rows` (stride = attrs.size()).
  FlatHashMap<int64_t, uint32_t> pk_to_row;
  std::vector<ParachuteAttrValue> attr_rows;

  // Inserts one parent row. Returns false on empty attrs, duplicate PK,
  // oversized table, or allocation failure.
  [[nodiscard]] bool AddParentRow(
      int64_t pk_raw, std::span<const ParachuteAttrValue> values) noexcept;
};

struct ParachuteEntry {
  slot_t child_fk_col{0};
  slot_t parent_pk_col{0};
  slot_t parent_attr_col{0};
  ParachuteEncoding encoding{ParachuteEncoding::kOrderBinU8};
  bool is_unsigned{false};
  bool fk_is_unsigned{false};
  bool has_row_codes{false};
  page_id_t parent_first_pid{0};
  uint64_t parent_layout_generation{0};
  int64_t global_min{0};
  int64_t global_max{0};
  uint8_t global_flags{0};
  uint64_t total_rows{0};
  std::vector<int64_t> block_min;
  std::vector<int64_t> block_max;
  std::vector<uint8_t> block_flags;
  std::vector<uint64_t> block_bloom64;
  std::vector<uint8_t> row_codes;

  [[nodiscard]] uint8_t EncodeValue(int64_t raw) const noexcept;
  [[nodiscard]] uint8_t EncodeNullable(int64_t raw,
                                       bool is_null) const noexcept;
};

enum class ParachutePredKind : uint8_t {
  kCompare = 0,
  kIsNull = 1,
  kIsNotNull = 2,
};

struct ParachutePredicate {
  ParachutePredKind kind{ParachutePredKind::kCompare};
  BinaryOperation op{BinaryOperation::kEquals};
  int64_t value{0};
  bool is_unsigned{false};
};

// Precompiled single-entry filter (256-bit code allow-mask + block predicates).
struct ParachuteCompiledFilter {
  std::array<uint64_t, 4> allow_codes{UINT64_MAX, UINT64_MAX, UINT64_MAX,
                                      UINT64_MAX};
  std::vector<ParachutePredicate> predicates;
  bool impossible{false};

  // On allocation failure returns an all-allow fail-closed filter.
  [[nodiscard]] static ParachuteCompiledFilter Compile(
      const ParachuteEntry& entry,
      std::span<const ParachutePredicate> preds) noexcept;

  [[nodiscard]] bool MayMatchBlock(const ParachuteEntry& entry,
                                   uint32_t block_idx) const noexcept;
  [[nodiscard]] bool MayMatchCode(uint8_t code) const noexcept {
    return ((allow_codes[code >> 6U] >> (code & 63U)) & uint64_t{1}) != 0U;
  }
};

struct ParachuteIndex {
  uint32_t block_count{0};
  std::vector<ParachuteEntry> entries;

  [[nodiscard]] const ParachuteEntry* FindEntry(
      slot_t child_fk_col, page_id_t parent_first_pid, slot_t parent_pk_col,
      slot_t parent_attr_col) const noexcept;
};

// Single-pass compaction collector fed by `WriteTlcsTempFile` once per flushed
// block. Safe and zero-cost when no FK groups are registered. Memory for
// per-row codes and serialization scratch is charged under `kColumnar`; on
// budget pressure it drops `row_codes` while retaining block summaries.
class ParachuteCollector {
 public:
  explicit ParachuteCollector(uint64_t estimated_rows = 0);

  // Registers one enforced FK group before BeginBlock(). Returns false if the
  // group is invalid, empty of attrs, mismatches FK/PK signedness, duplicates
  // an existing entry, arrives after BeginBlock(), or exceeds
  // `kMaxParachuteEntries`.
  [[nodiscard]] bool AddFkGroup(ParachuteFkGroup group);

  [[nodiscard]] bool Empty() const noexcept { return groups_.empty(); }
  [[nodiscard]] bool NeedsChildColumn(slot_t col) const noexcept;
  [[nodiscard]] uint32_t BlockCount() const noexcept { return block_count_; }

  void BeginBlock(uint32_t row_count) noexcept;
  void ObserveBlockColumn(slot_t child_fk_col, std::span<const int64_t> vals,
                          std::span<const uint8_t> nulls,
                          uint32_t row_count) noexcept;
  void EndBlock() noexcept;

  // Serializes the collected PCH1 payload without copying entry arrays;
  // retries without `row_codes` if the full payload exceeds 64 MiB or the
  // `kColumnar` charge fails. Returns std::nullopt if empty, mid-block,
  // failed, or still over budget.
  [[nodiscard]] std::optional<std::vector<uint8_t>> Finish() const noexcept;

 private:
  struct EntryState {
    size_t group_idx{0};
    size_t attr_idx{0};
    ParachuteEntry entry;
    bool cur_observed{false};
    uint8_t cur_flags{0};
    int64_t cur_min{0};
    int64_t cur_max{0};
    uint64_t cur_bloom{0};
    std::array<int64_t, kParachuteBlockBloomMaxNdv> cur_ndv_vals{};
    size_t cur_ndv_count{0};
    bool cur_ndv_overflow{false};
  };

  void DropRowCodes() noexcept;

  uint64_t estimated_rows_{0};
  uint64_t total_rows_{0};
  uint32_t block_count_{0};
  uint32_t cur_block_rows_{0};
  bool in_block_{false};
  bool keep_row_codes_{true};
  bool failed_{false};
  ProcessMemoryCharge row_codes_charge_{MemoryPoolKind::kColumnar};
  std::vector<ParachuteFkGroup> groups_;
  std::vector<EntryState> entries_;
};

[[nodiscard]] bool IsParachuteSupportedType(ValueType type) noexcept;
[[nodiscard]] StatusOr<std::vector<uint8_t>> EncodeParachuteIndex(
    const ParachuteIndex& index);
[[nodiscard]] StatusOr<ParachuteIndex> DecodeParachuteIndex(
    std::span<const uint8_t> bytes, uint32_t expected_block_count,
    uint64_t expected_total_rows);

// Filters `[row_offset, row_offset + row_count)` against all `(entry, filter)`
// pairs. Always clears `out_keep` and writes surviving block-local ordinals
// `0..row_count-1` (empty means 0 matches). Returns false on null `out_keep`,
// missing/out-of-range row codes, or allocation failure (fail-closed).
[[nodiscard]] bool FilterParachuteBlockRows(
    std::span<const std::pair<const ParachuteEntry*,
                              const ParachuteCompiledFilter*>> filters,
    uint64_t row_offset, uint32_t row_count, std::vector<uint32_t>* out_keep);

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_PARACHUTE_HPP
