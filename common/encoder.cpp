/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "encoder.hpp"

#include <array>
#include <cstdint>
#include <functional>
#include <limits>
#include <string_view>

#include "common/serdes.hpp"
#include "constants.hpp"

namespace tinylamb {

template <typename T, size_t (*Fn)(char*, T)>
Encoder& Encoder::WriteScalar(T val) {
  std::array<char, sizeof(T)> bytes{};
  Fn(bytes.data(), val);
  Write(bytes.data(), bytes.size());
  return *this;
}

Encoder& Encoder::operator<<(std::string_view sv) {
  if (format_error_ != nullptr) {
    return *this;
  }
  if (sv.size() > std::numeric_limits<bin_size_t>::max()) {
    format_error_ = "string too long to encode";
    return *this;
  }
  // Snapshot aliased views into the destination buffer before append
  // reallocates.
  std::string snapshot;
  if (bytes_ != nullptr && !sv.empty()) {
    const char* begin = bytes_->data();
    const char* end = begin + bytes_->capacity();
    const std::less<> less;
    if (!less(sv.data(), begin) && less(sv.data(), end)) {
      snapshot.assign(sv);
      sv = snapshot;
    }
  }
  std::array<char, sizeof(bin_size_t)> prefix{};
  SerializeU16(prefix.data(), static_cast<bin_size_t>(sv.size()));
  Write(prefix.data(), prefix.size());
  if (!sv.empty()) {
    Write(sv.data(), sv.size());
  }
  return *this;
}

Encoder& Encoder::operator<<(uint8_t u8) {
  Write(reinterpret_cast<const char*>(&u8), sizeof(u8));
  return *this;
}
Encoder& Encoder::operator<<(uint32_t u32) {
  return WriteScalar<uint32_t, SerializeU32>(u32);
}
Encoder& Encoder::operator<<(slot_t slot) {
  return WriteScalar<slot_t, SerializeSlot>(slot);
}
Encoder& Encoder::operator<<(int64_t i64) {
  return WriteScalar<int64_t, SerializeInteger>(i64);
}
Encoder& Encoder::operator<<(uint64_t u64) {
  return WriteScalar<uint64_t, SerializeU64>(u64);
}
Encoder& Encoder::operator<<(double d) {
  return WriteScalar<double, SerializeDouble>(d);
}
Encoder& Encoder::operator<<(ValueType v) {
  return *this << static_cast<uint8_t>(v);
}
Encoder& Encoder::operator<<(bool v) {
  return *this << static_cast<uint8_t>(v ? 1 : 0);
}

}  // namespace tinylamb
