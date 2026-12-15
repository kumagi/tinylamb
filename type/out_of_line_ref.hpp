/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_OUT_OF_LINE_REF_HPP
#define TINYLAMB_OUT_OF_LINE_REF_HPP

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <string>
#include <string_view>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/status_or.hpp"

namespace tinylamb {

// 128-bit identifier for an out-of-line BYTES/VARCHAR value in the blob store.
struct OutOfLineValueId {
  static constexpr size_t kByteSize = 16;

  std::array<uint8_t, kByteSize> bytes{};

  [[nodiscard]] bool IsZero() const noexcept {
    return std::ranges::all_of(bytes, [](uint8_t byte) { return byte == 0; });
  }
  [[nodiscard]] std::string ToRawBytes() const {
    return {reinterpret_cast<const char*>(bytes.data()), kByteSize};
  }
  [[nodiscard]] static bool FromRawBytes(std::string_view raw,
                                         OutOfLineValueId* out) noexcept {
    if (raw.size() != kByteSize || out == nullptr) {
      return false;
    }
    std::memcpy(out->bytes.data(), raw.data(), raw.size());
    return true;
  }
  [[nodiscard]] std::string ToHex() const {
    static constexpr std::string_view kHex = "0123456789abcdef";
    std::string out(kByteSize * 2, '0');
    for (size_t i = 0; i < kByteSize; ++i) {
      out[i * 2] = kHex[(bytes[i] >> 4) & 0x0F];
      out[(i * 2) + 1] = kHex[bytes[i] & 0x0F];
    }
    return out;
  }

  bool operator==(const OutOfLineValueId&) const = default;
  auto operator<=>(const OutOfLineValueId&) const = default;
};

struct OutOfLineValueIdHash {
  size_t operator()(const OutOfLineValueId& id) const noexcept {
    uint64_t lo = 0, hi = 0;
    std::memcpy(&lo, id.bytes.data(), sizeof(lo));
    std::memcpy(&hi, id.bytes.data() + sizeof(lo), sizeof(hi));
    return static_cast<size_t>(SplitMix64Finalizer(
        lo ^ (hi * 0x9e3779b97f4a7c15ULL + 0x517cc1b727220a95ULL)));
  }
};

// Wire format (26B): [column: u16][id: 16B][logical_length: u64].
struct OutOfLineRef {
  static constexpr size_t kWireBytes =
      sizeof(slot_t) + OutOfLineValueId::kByteSize + sizeof(uint64_t);

  slot_t column{0};
  OutOfLineValueId id{};
  uint64_t logical_length{0};

  bool operator==(const OutOfLineRef&) const = default;
};

// 0x8000 is unambiguous as the extended-row sentinel because valid schemas have
// >= 1 column (and a 0-column row has no NULL bitmap).
inline constexpr slot_t kRowNullBitmapFlag = slot_t{1} << 15;
inline constexpr slot_t kRowColumnCountMask =
    static_cast<slot_t>(~kRowNullBitmapFlag);
inline constexpr slot_t kRowExtHeaderSentinel = kRowNullBitmapFlag;
inline constexpr uint8_t kRowOutOfLineFormatVersion = 1;
static_assert(kRowNullBitmapFlag == 0x8000);
static_assert(kRowColumnCountMask == 0x7FFF);
static_assert(kRowExtHeaderSentinel == 0x8000);
static_assert((kRowExtHeaderSentinel & kRowColumnCountMask) == 0);

inline constexpr size_t kOutOfLineInlineMaxBytes =
    std::numeric_limits<bin_size_t>::max();
inline constexpr size_t kMaxOutOfLineValueBytes = size_t{64} << 20;
inline constexpr uint32_t kOutOfLineDefaultChunkBytes = 16384;

// Abstract read-only resolver so type/ stays independent of page/transaction.
class OutOfLineResolver {
 public:
  virtual ~OutOfLineResolver() = default;
  [[nodiscard]] virtual StatusOr<std::string> ReadFull(
      const OutOfLineValueId& id, uint64_t expected_length) const = 0;
  [[nodiscard]] virtual StatusOr<std::string> ReadRange(
      const OutOfLineValueId& id, uint64_t expected_length, uint64_t offset,
      uint64_t count) const = 0;

 protected:
  OutOfLineResolver() = default;
  OutOfLineResolver(const OutOfLineResolver&) = default;
  OutOfLineResolver& operator=(const OutOfLineResolver&) = default;
  OutOfLineResolver(OutOfLineResolver&&) = default;
  OutOfLineResolver& operator=(OutOfLineResolver&&) = default;
};

}  // namespace tinylamb

#endif  // TINYLAMB_OUT_OF_LINE_REF_HPP
