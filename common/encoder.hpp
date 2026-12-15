/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_ENCODER_HPP
#define TINYLAMB_ENCODER_HPP

#include <cstddef>
#include <cstdint>
#include <new>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"

namespace tinylamb {

class Encoder {
 public:
  explicit Encoder(std::ostream& os) : os_(&os) {}
  explicit Encoder(std::string& bytes) : bytes_(&bytes) {}
  Encoder& operator<<(std::string_view sv);
  Encoder& operator<<(uint8_t u8);
  Encoder& operator<<(uint32_t u32);
  Encoder& operator<<(slot_t slot);
  Encoder& operator<<(int64_t i64);
  Encoder& operator<<(uint64_t u64);
  Encoder& operator<<(double d);
  Encoder& operator<<(ValueType v);
  Encoder& operator<<(bool v);

  void SetFormatError(const char* msg) noexcept {
    if (format_error_ == nullptr) {
      format_error_ = msg;
    }
  }
  [[nodiscard]] Status GetStatus() const {
    if (format_error_ != nullptr) {
      return StatusError(StatusCode::kTooBigData, format_error_);
    }
    if (stream_failed_ || (os_ != nullptr && os_->fail())) {
      return StatusError(StatusCode::kIOError, "encoder output stream failed");
    }
    return Status::kSuccess;
  }

  template <typename T>
  Encoder& operator<<(const std::vector<T>& vec) {
    if (format_error_ != nullptr || stream_failed_) {
      return *this;
    }
    const uint64_t size = vec.size();
    if (size > kMaxSerializedVectorElements) {
      format_error_ = "too many vector elements to encode";
      return *this;
    }
    *this << size;
    for (const auto& elm : vec) {
      *this << elm;
      if (format_error_ != nullptr || stream_failed_) {
        break;
      }
    }
    return *this;
  }

  template <typename T, typename U>
  Encoder& operator<<(const std::pair<T, U>& p) {
    return *this << p.first << p.second;
  }

 private:
  template <typename T, size_t (*Fn)(char*, T)>
  Encoder& WriteScalar(T val);

  void Write(const char* data, size_t size) {
    if (format_error_ != nullptr || stream_failed_) {
      return;
    }
    if (bytes_ != nullptr) {
      bytes_->append(data, size);
    } else if (os_->fail() ||
               !os_->write(data, static_cast<std::streamsize>(size))) {
      stream_failed_ = true;
    }
  }

  std::ostream* os_{nullptr};
  std::string* bytes_{nullptr};
  const char* format_error_{nullptr};
  bool stream_failed_{false};
};

template <typename T>
StatusOr<std::string> TryEncode(const T& src) {
  try {
    std::string bytes;
    Encoder enc(bytes);
    enc << src;
    RETURN_IF_FAIL(enc.GetStatus());
    return bytes;
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "TryEncode allocation failed");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kTooBigData,
                       "TryEncode output exceeds maximum string length");
  }
}

template <typename T>
std::string Encode(const T& src) {
  return TryEncode(src).MoveValue();
}

}  // namespace tinylamb

#endif  // TINYLAMB_ENCODER_HPP
