/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_BYTE_STREAM_HPP
#define TINYLAMB_BYTE_STREAM_HPP

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace tinylamb {

// Bounded byte reader over a libFuzzer buffer: scalar reads past end yield 0;
// Bytes() returns only available bytes.
class ByteStream {
 public:
  ByteStream(const uint8_t* data, size_t size) : data_(data), size_(size) {}

  [[nodiscard]] bool Remaining() const { return pos_ < size_; }
  [[nodiscard]] size_t Consumed() const { return pos_; }

  uint8_t U8() { return pos_ < size_ ? data_[pos_++] : 0; }
  uint16_t U16() { return ReadLe<uint16_t>(); }
  uint32_t U32() { return ReadLe<uint32_t>(); }
  uint64_t U64() { return ReadLe<uint64_t>(); }

  size_t Varint() {
    size_t result = 0, shift = 0;
    constexpr size_t kBits = sizeof(size_t) * 8;
    for (int i = 0; i < 10; ++i) {
      const uint8_t b = U8();
      if (shift < kBits) {
        const size_t rem = kBits - shift;
        const uint64_t mask = rem >= 7 ? 0x7fULL : ((uint64_t{1} << rem) - 1);
        result |=
            static_cast<size_t>((static_cast<uint64_t>(b) & mask) << shift);
      }
      if ((b & 0x80) == 0) {
        break;
      }
      shift += 7;
    }
    return result;
  }

  size_t Pick(size_t bound) { return bound <= 1 ? 0 : Varint() % bound; }

  std::string_view Bytes(size_t max_len) {
    const size_t avail = size_ - pos_;
    const size_t take = avail < max_len ? avail : max_len;
    if (take == 0) {
      return {};
    }
    std::string_view result(reinterpret_cast<const char*>(data_ + pos_), take);
    pos_ += take;
    return result;
  }

 private:
  template <typename UInt>
  UInt ReadLe() {
    UInt v = 0;
    for (size_t i = 0; i < sizeof(UInt); ++i) {
      v |= static_cast<UInt>(U8()) << (i * 8);
    }
    return v;
  }

  const uint8_t* data_;
  size_t size_;
  size_t pos_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_BYTE_STREAM_HPP
