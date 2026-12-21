/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_SERDES_HPP
#define TINYLAMB_SERDES_HPP

#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string_view>

#include "common/constants.hpp"
#include "common/value_type.hpp"

namespace tinylamb {

// Ordered big-endian fixed-width codecs kept inline for row scan hot paths.
template <typename UInt>
constexpr UInt ByteSwapUnsigned(UInt v) noexcept {
#if defined(__GNUC__) || defined(__clang__)
  if constexpr (sizeof(UInt) == 2) {
    return __builtin_bswap16(v);
  } else if constexpr (sizeof(UInt) == 4) {
    return __builtin_bswap32(v);
  } else {
    return __builtin_bswap64(v);
  }
#else
  if constexpr (sizeof(UInt) == 2) {
    return static_cast<UInt>(v << 8U | v >> 8U);
  } else if constexpr (sizeof(UInt) == 4) {
    return (v << 24U) | (v << 8U & 0xFF0000U) | (v >> 8U & 0xFF00U) |
           (v >> 24U);
  } else {
    return (static_cast<uint64_t>(ByteSwapUnsigned(static_cast<uint32_t>(v)))
            << 32U) |
           ByteSwapUnsigned(static_cast<uint32_t>(v >> 32U));
  }
#endif
}

constexpr uint16_t TINYLAMB_BSWAP16(uint16_t v) noexcept {
  return ByteSwapUnsigned(v);
}
constexpr uint32_t TINYLAMB_BSWAP32(uint32_t v) noexcept {
  return ByteSwapUnsigned(v);
}
constexpr uint64_t TINYLAMB_BSWAP64(uint64_t v) noexcept {
  return ByteSwapUnsigned(v);
}

template <typename UInt>
inline size_t SerializeBe(char* pos, UInt value) noexcept {
  const UInt flipped = ByteSwapUnsigned(value);
  std::memcpy(pos, &flipped, sizeof(flipped));
  return sizeof(flipped);
}

template <typename UInt>
inline size_t DeserializeBe(const char* pos, UInt* out) noexcept {
  UInt flipped = 0;
  std::memcpy(&flipped, pos, sizeof(flipped));
  *out = ByteSwapUnsigned(flipped);
  return sizeof(flipped);
}

inline size_t SerializeU16(char* pos, uint16_t v) {
  return SerializeBe(pos, v);
}
inline size_t SerializeU32(char* pos, uint32_t v) {
  return SerializeBe(pos, v);
}
inline size_t SerializeU64(char* pos, uint64_t v) {
  return SerializeBe(pos, v);
}
inline size_t DeserializeU16(const char* pos, uint16_t* out) {
  return DeserializeBe(pos, out);
}
inline size_t DeserializeU32(const char* pos, uint32_t* out) {
  return DeserializeBe(pos, out);
}
inline size_t DeserializeU64(const char* pos, uint64_t* out) {
  return DeserializeBe(pos, out);
}

// Contract: `pos` holds at least SerializeSize(bin) writable bytes.
size_t SerializeStringView(char* pos, std::string_view bin);
inline size_t SerializeSlot(char* pos, slot_t slot) {
  return SerializeU16(pos, slot);
}
inline size_t SerializePID(char* pos, page_id_t pid) {
  return SerializeU64(pos, pid);
}
inline size_t SerializeSize(std::string_view bin) {
  return sizeof(bin_size_t) + bin.size();
}
inline size_t SerializeNull(char* pos) {
  *pos = '\0';
  return 1;
}
inline size_t SerializeInteger(char* pos, int64_t i) {
  return SerializeU64(pos, std::bit_cast<uint64_t>(i));
}
inline size_t SerializeDouble(char* pos, double d) {
  return SerializeU64(pos, std::bit_cast<uint64_t>(d));
}

// Unchecked (trusts stored length) vs bounds-checked (returns 0 on truncated).
inline size_t DeserializeStringView(const char* pos, std::string_view* out) {
  bin_size_t len = 0;
  DeserializeU16(pos, &len);
  *out = {pos + sizeof(len), len};
  return sizeof(len) + len;
}
size_t DeserializeStringView(const char* pos, const char* end,
                             std::string_view* out);
inline size_t DeserializeSlot(const char* pos, slot_t* out) {
  return DeserializeU16(pos, out);
}
inline size_t DeserializePID(const char* pos, page_id_t* out) {
  return DeserializeU64(pos, out);
}
inline size_t DeserializeInteger(const char* pos, int64_t* out) {
  uint64_t bits = 0;
  const size_t n = DeserializeU64(pos, &bits);
  *out = std::bit_cast<int64_t>(bits);
  return n;
}
inline size_t DeserializeDouble(const char* pos, double* out) {
  uint64_t bits = 0;
  const size_t n = DeserializeU64(pos, &bits);
  *out = std::bit_cast<double>(bits);
  return n;
}

constexpr size_t FixedSerializedSize(ValueType type) {
  switch (type) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
    case ValueType::kDouble:
      return sizeof(int64_t);
    default:
      return 0;
  }
}

}  // namespace tinylamb

#endif  // TINYLAMB_SERDES_HPP
