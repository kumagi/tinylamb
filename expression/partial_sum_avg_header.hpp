/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_PARTIAL_SUM_AVG_HEADER_HPP
#define TINYLAMB_EXPRESSION_PARTIAL_SUM_AVG_HEADER_HPP

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string_view>

#include "common/platform/int128_conversion.hpp"
#include "common/status_or.hpp"
#include "type/value.hpp"

namespace tinylamb {

// Fixed 25-byte prefix written by AggregateAccumulator::SerializePartialState
// for SUM/AVG (`count`, `int_total`, `flags`), followed by an optional
// ExactF64Sum / NUMERIC tail.
struct PartialSumAvgHeader {
  static constexpr size_t kByteSize =
      sizeof(int64_t) + sizeof(platform::Int128) + sizeof(uint8_t);
  static constexpr uint8_t kFlagUint64 = 1U;
  static constexpr uint8_t kFlagDouble = 2U;
  static constexpr uint8_t kFlagInfiniteInput = 4U;
  static constexpr uint8_t kFlagNumeric = 8U;
  static constexpr uint8_t kFlagHasExact = 16U;
  static constexpr uint8_t kFlagWideNumeric = 32U;

  int64_t count{0};
  platform::Int128 int_total{0};
  uint8_t flags{0};
  std::string_view tail;
};

[[nodiscard]] inline bool TryDecodePartialSumAvgHeader(
    std::string_view sv, PartialSumAvgHeader* out) noexcept {
  if (sv.size() < PartialSumAvgHeader::kByteSize) {
    return false;
  }
  std::memcpy(&out->count, sv.data(), sizeof(out->count));
  std::memcpy(&out->int_total, sv.data() + sizeof(out->count),
              sizeof(out->int_total));
  out->flags =
      static_cast<uint8_t>(sv[sizeof(out->count) + sizeof(out->int_total)]);
  out->tail = sv.substr(PartialSumAvgHeader::kByteSize);
  return out->count >= 0 && out->flags < 64U;
}

inline void EncodePartialSumAvgHeader(char* dst, int64_t count,
                                      platform::Int128 int_total,
                                      uint8_t flags) noexcept {
  std::memcpy(dst, &count, sizeof(count));
  std::memcpy(dst + sizeof(count), &int_total, sizeof(int_total));
  dst[sizeof(count) + sizeof(int_total)] = static_cast<char>(flags);
}

[[nodiscard]] inline bool IsValidSignedInt64Partial(
    const PartialSumAvgHeader& hdr) noexcept {
  return hdr.flags == 0U && hdr.tail.empty() &&
         hdr.int_total >=
             platform::Int128{std::numeric_limits<int64_t>::min()} *
                 hdr.count &&
         hdr.int_total <=
             platform::Int128{std::numeric_limits<int64_t>::max()} * hdr.count;
}

[[nodiscard]] inline bool IsValidUint64Partial(
    const PartialSumAvgHeader& hdr) noexcept {
  return hdr.flags == PartialSumAvgHeader::kFlagUint64 && hdr.tail.empty() &&
         hdr.int_total >= 0 &&
         hdr.int_total <=
             platform::Int128{std::numeric_limits<uint64_t>::max()} * hdr.count;
}

// Validates and scales a serialized PartialAggMode SUM/AVG blob by a
// non-negative multiplicity `weight`. Returns SQL NULL for `weight == 0` or
// `count == 0`, `kIsInfinity` on count/int128 overflow, `kInvalidArgument` on
// negative weight or 384-bit NUMERIC overflow, `kCorrupt` on malformed input,
// and `kMemoryLimitExceeded` if ExactF64Sum wide allocation fails.
[[nodiscard]] StatusOr<Value> ScalePartialSumAvgBlob(std::string_view blob,
                                                     int64_t weight);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_PARTIAL_SUM_AVG_HEADER_HPP
