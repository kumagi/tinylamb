/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "decoder.hpp"

#include <array>
#include <cstdint>
#include <ios>
#include <new>
#include <stdexcept>
#include <string>

#include "common/constants.hpp"
#include "common/serdes.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
Decoder& Decoder::operator>>(std::string& str) {
  bin_size_t size = 0;
  std::array<char, sizeof(size)> prefix{};
  is_->read(prefix.data(), prefix.size());
  DeserializeU16(prefix.data(), &size);
  // A failed/corrupt length prefix must not resize with garbage; mirror the
  // vector overload and leave the string empty with failbit set.
  if (!*is_) {
    str.clear();
    return *this;
  }
  try {
    str.resize(size);
  } catch (const std::bad_alloc&) {
    str.clear();
    is_->setstate(std::ios::failbit);
    return *this;
  } catch (const std::length_error&) {
    str.clear();
    is_->setstate(std::ios::failbit);
    return *this;
  }
  if (size > 0) {
    is_->read(str.data(), size);
    // A truncated stream must not silently yield a zero-padded string.
    if (is_->gcount() != static_cast<std::streamsize>(size)) {
      str.clear();
      is_->setstate(std::ios::failbit);
    }
  }
  return *this;
}

Decoder& Decoder::operator>>(uint8_t& u8) {
  is_->read(reinterpret_cast<char*>(&u8), sizeof(u8));
  if (is_->gcount() != static_cast<std::streamsize>(sizeof(u8))) {
    u8 = 0;
    is_->setstate(std::ios::failbit);
  }
  return *this;
}

Decoder& Decoder::operator>>(uint32_t& u32) {
  std::array<char, sizeof(u32)> bytes{};
  is_->read(bytes.data(), bytes.size());
  if (is_->gcount() != static_cast<std::streamsize>(bytes.size())) {
    u32 = 0;
    is_->setstate(std::ios::failbit);
    return *this;
  }
  DeserializeU32(bytes.data(), &u32);
  return *this;
}

Decoder& Decoder::operator>>(slot_t& slot) {
  std::array<char, sizeof(slot)> bytes{};
  is_->read(bytes.data(), bytes.size());
  if (is_->gcount() != static_cast<std::streamsize>(bytes.size())) {
    slot = 0;
    is_->setstate(std::ios::failbit);
    return *this;
  }
  DeserializeSlot(bytes.data(), &slot);
  return *this;
}

Decoder& Decoder::operator>>(int64_t& i64) {
  std::array<char, sizeof(i64)> bytes{};
  is_->read(bytes.data(), bytes.size());
  if (is_->gcount() != static_cast<std::streamsize>(bytes.size())) {
    i64 = 0;
    is_->setstate(std::ios::failbit);
    return *this;
  }
  DeserializeInteger(bytes.data(), &i64);
  return *this;
}

Decoder& Decoder::operator>>(uint64_t& u64) {
  std::array<char, sizeof(u64)> bytes{};
  is_->read(bytes.data(), bytes.size());
  if (is_->gcount() != static_cast<std::streamsize>(bytes.size())) {
    u64 = 0;
    is_->setstate(std::ios::failbit);
    return *this;
  }
  DeserializeU64(bytes.data(), &u64);
  return *this;
}

Decoder& Decoder::operator>>(double& d) {
  std::array<char, sizeof(d)> bytes{};
  is_->read(bytes.data(), bytes.size());
  if (is_->gcount() != static_cast<std::streamsize>(bytes.size())) {
    d = 0.0;
    is_->setstate(std::ios::failbit);
    return *this;
  }
  DeserializeDouble(bytes.data(), &d);
  return *this;
}

Decoder& Decoder::operator>>(ValueType& v) {
  // Reject out-of-range discriminants at the decode boundary instead of
  // materializing an invalid enum value that later switches must handle.
  uint8_t raw = 0;
  is_->read(reinterpret_cast<char*>(&raw), sizeof(raw));
  if (is_->gcount() != static_cast<std::streamsize>(sizeof(raw)) ||
      raw > static_cast<uint8_t>(ValueType::kNumeric)) {
    v = ValueType::kNull;
    is_->setstate(std::ios::failbit);
    return *this;
  }
  v = static_cast<ValueType>(raw);
  return *this;
}

Decoder& Decoder::operator>>(bool& v) {
  // Reject non-canonical bool bytes at the decode boundary: Encoder only emits
  // 0x00 / 0x01, and reading arbitrary raw bytes as bool would be UB.
  uint8_t raw = 0;
  is_->read(reinterpret_cast<char*>(&raw), sizeof(raw));
  if (is_->gcount() != static_cast<std::streamsize>(sizeof(raw)) || raw > 1) {
    v = false;
    is_->setstate(std::ios::failbit);
    return *this;
  }
  v = raw != 0;
  return *this;
}
}  // namespace tinylamb
