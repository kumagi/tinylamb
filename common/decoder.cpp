/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "decoder.hpp"

#include <array>
#include <cstdint>
#include <ios>
#include <new>
#include <stdexcept>
#include <string>

#include "common/constants.hpp"
#include "common/serdes.hpp"

namespace tinylamb {

template <typename T, size_t (*Fn)(const char*, T*)>
Decoder& Decoder::ReadScalar(T& val) {
  std::array<char, sizeof(T)> bytes{};
  is_->read(bytes.data(), bytes.size());
  if (is_->gcount() != static_cast<std::streamsize>(bytes.size())) {
    val = T{};
    Fail();
    return *this;
  }
  Fn(bytes.data(), &val);
  return *this;
}

Decoder& Decoder::operator>>(std::string& str) {
  bin_size_t size = 0;
  std::array<char, sizeof(size)> prefix{};
  is_->read(prefix.data(), prefix.size());
  DeserializeU16(prefix.data(), &size);
  if (!*is_) {
    str.clear();
    return *this;
  }
  try {
    str.resize(size);
  } catch (const std::bad_alloc&) {
    str.clear();
    Fail();
    return *this;
  } catch (const std::length_error&) {
    str.clear();
    Fail();
    return *this;
  }
  if (size > 0) {
    is_->read(str.data(), size);
    if (is_->gcount() != static_cast<std::streamsize>(size)) {
      str.clear();
      Fail();
    }
  }
  return *this;
}

Decoder& Decoder::operator>>(uint8_t& u8) {
  is_->read(reinterpret_cast<char*>(&u8), sizeof(u8));
  if (is_->gcount() != static_cast<std::streamsize>(sizeof(u8))) {
    u8 = 0;
    Fail();
  }
  return *this;
}

Decoder& Decoder::operator>>(uint32_t& u32) {
  return ReadScalar<uint32_t, DeserializeU32>(u32);
}
Decoder& Decoder::operator>>(slot_t& slot) {
  return ReadScalar<slot_t, DeserializeSlot>(slot);
}
Decoder& Decoder::operator>>(int64_t& i64) {
  return ReadScalar<int64_t, DeserializeInteger>(i64);
}
Decoder& Decoder::operator>>(uint64_t& u64) {
  return ReadScalar<uint64_t, DeserializeU64>(u64);
}
Decoder& Decoder::operator>>(double& d) {
  return ReadScalar<double, DeserializeDouble>(d);
}

Decoder& Decoder::operator>>(ValueType& v) {
  uint8_t raw = 0;
  *this >> raw;
  if (Failed() || raw > static_cast<uint8_t>(ValueType::kNumeric)) {
    v = ValueType::kNull;
    Fail();
    return *this;
  }
  v = static_cast<ValueType>(raw);
  return *this;
}

Decoder& Decoder::operator>>(bool& v) {
  uint8_t raw = 0;
  *this >> raw;
  if (Failed() || raw > 1) {
    v = false;
    Fail();
    return *this;
  }
  v = raw != 0;
  return *this;
}

}  // namespace tinylamb
