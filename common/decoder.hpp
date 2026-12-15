/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_DECODER_HPP
#define TINYLAMB_DECODER_HPP

#include <cstdint>
#include <ios>
#include <istream>
#include <new>
#include <stdexcept>
#include <streambuf>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exception_status.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"

namespace tinylamb {

class Decoder {
 public:
  explicit Decoder(std::istream& is) : is_(&is) {}
  Decoder& operator>>(std::string& str);
  Decoder& operator>>(uint8_t& u8);
  Decoder& operator>>(uint32_t& u32);
  Decoder& operator>>(slot_t& slot);
  Decoder& operator>>(int64_t& i64);
  Decoder& operator>>(uint64_t& u64);
  Decoder& operator>>(double& d);
  Decoder& operator>>(ValueType& v);
  Decoder& operator>>(bool& v);

  template <typename T>
  Decoder& operator>>(std::vector<T>& vec) {
    return ReadVector(vec, kMaxSerializedVectorElements);
  }

  template <typename T>
  Decoder& ReadVector(std::vector<T>& vec, uint64_t max_elements) {
    uint64_t size = 0;
    *this >> size;
    vec.clear();
    if (size > kMaxSerializedVectorElements || size > max_elements) {
      Fail();
      return *this;
    }
    try {
      vec.resize(static_cast<size_t>(size));
      for (uint64_t i = 0; i < size; ++i) {
        if constexpr (std::is_same_v<T, bool>) {
          bool elem = false;
          *this >> elem;
          vec[i] = elem;
        } else {
          *this >> vec[i];
        }
      }
    } catch (const std::bad_alloc&) {
      vec.clear();
      Fail();
    } catch (const std::length_error&) {
      vec.clear();
      Fail();
    }
    return *this;
  }

  template <typename T, typename U>
  Decoder& operator>>(std::pair<T, U>& p) {
    return *this >> p.first >> p.second;
  }

  void Fail() { is_->setstate(std::ios::failbit); }
  [[nodiscard]] bool Failed() const { return is_->fail(); }
  [[nodiscard]] bool AtEnd() {
    return !is_->fail() && is_->peek() == std::char_traits<char>::eof();
  }

 private:
  template <typename T, size_t (*Fn)(const char*, T*)>
  Decoder& ReadScalar(T& val);

  std::istream* is_;
};

namespace detail {

// Non-owning get area over caller-owned bytes for zero-copy Decode().
class StringViewBuffer final : public std::streambuf {
 public:
  explicit StringViewBuffer(std::string_view src) {
    if (!src.empty()) {
      auto* data = const_cast<char*>(
          src.data());  // NOLINT(cppcoreguidelines-pro-type-const-cast)
      setg(data, data, data + src.size());
    }
  }
};

}  // namespace detail

template <typename T>
StatusOr<T> Decode(std::string_view src) {
  try {
    detail::StringViewBuffer buffer(src);
    std::istream is(&buffer);
    Decoder dec(is);
    T ret;
    dec >> ret;
    if (!is || buffer.sgetc() != std::char_traits<char>::eof()) {
      return StatusError(StatusCode::kCorrupt,
                         "Decode failed: truncated or corrupt input");
    }
    return ret;
  } catch (...) {
    return StatusFromCurrentException("Decode failed");
  }
}

}  // namespace tinylamb

#endif  // TINYLAMB_DECODER_HPP
