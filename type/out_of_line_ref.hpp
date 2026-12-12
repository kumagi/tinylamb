/**
 * Copyright 2026 KUMAZAKI Hiroki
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
#include "common/status_or.hpp"

namespace tinylamb {

// Immutable 128-bit identifier for an out-of-line BYTES/VARCHAR value stored
// in the DB's chunked blob store. No file offset, segment ID, or generation
// number is embedded in the ID; physical placement is resolved via the store's
// generation directory.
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
    std::memcpy(out->bytes.data(), raw.data(), kByteSize);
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
    uint64_t lo = 0;
    uint64_t hi = 0;
    std::memcpy(&lo, id.bytes.data(), sizeof(lo));
    std::memcpy(&hi, id.bytes.data() + sizeof(lo), sizeof(hi));
    // Mix both 64-bit halves (SplitMix64 finalizer).
    uint64_t h = lo ^ (hi * 0x9e3779b97f4a7c15ULL + 0x517cc1b727220a95ULL);
    h ^= h >> 30;
    h *= 0xbf58476d1ce4e5b9ULL;
    h ^= h >> 27;
    h *= 0x94d049bb133111ebULL;
    h ^= h >> 31;
    return static_cast<size_t>(h);
  }
};

// One entry in a row image's out-of-line reference table.
// On-disk wire format (26 bytes, big-endian integers):
//   [column: u16][id: 16B][logical_length: u64]
struct OutOfLineRef {
  static constexpr size_t kWireBytes =
      sizeof(slot_t) + OutOfLineValueId::kByteSize + sizeof(uint64_t);

  slot_t column{0};
  OutOfLineValueId id{};
  uint64_t logical_length{0};

  bool operator==(const OutOfLineRef&) const = default;
};

// Row format extension constants.
//
// Normative invariant for kRowExtHeaderSentinel (0x8000):
//   Inline v1 row header (2B BE slot_t):
//     bit 15 (0x8000): kRowNullBitmapFlag (null bitmap present).
//     bits 0..14 (0x7FFF): column_count in [0, 32767].
//   Valid table schemas require 1 <= column_count < 0x8000 (32,767 max
//   columns, i.e., column_count <= kRowColumnCountMask). Because a 0-column
//   row can never contain a NULL column, the header word
//   (kRowNullBitmapFlag | 0) == 0x8000 never occurs in any v1 inline row
//   image (an empty 0-column inline row encodes as 0x0000).
//   Therefore 0x8000 is unambiguously reserved as the versioned extended-row
//   header sentinel:
//     [0x8000: u16][ext_version: u8 = 1][encoded_count: u16][optional nullmap]
//     [ref_count: u16][ref_count * OutOfLineRef][inline payloads...]
inline constexpr slot_t kRowNullBitmapFlag = slot_t{1} << 15;
inline constexpr slot_t kRowColumnCountMask =
    static_cast<slot_t>(~kRowNullBitmapFlag);
inline constexpr slot_t kRowExtHeaderSentinel = kRowNullBitmapFlag;
inline constexpr uint8_t kRowOutOfLineFormatVersion = 1;
static_assert(kRowNullBitmapFlag == 0x8000);
static_assert(kRowColumnCountMask == 0x7FFF);
static_assert(kRowExtHeaderSentinel == 0x8000);
static_assert((kRowExtHeaderSentinel & kRowColumnCountMask) == 0);

// Inline 16-bit length prefix ceiling (65,535 bytes).
inline constexpr size_t kOutOfLineInlineMaxBytes =
    std::numeric_limits<bin_size_t>::max();
// Initial single-value logical ceiling for out-of-line BYTES/VARCHAR (64 MiB).
inline constexpr size_t kMaxOutOfLineValueBytes = size_t{64} << 20;
// Default chunk target size (16 KiB).
inline constexpr uint32_t kOutOfLineDefaultChunkBytes = 16384;

// Abstract read-only resolver passed down into Row deserializers so type/
// stays independent of page/ and transaction/ (preserving the layer DAG).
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
