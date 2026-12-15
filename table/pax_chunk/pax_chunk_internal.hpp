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

#ifndef TINYLAMB_PAX_CHUNK_INTERNAL_HPP
#define TINYLAMB_PAX_CHUNK_INTERNAL_HPP

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#if defined(__AVX2__) || defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#endif
#if defined(__ARM_NEON) || defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "common/constants.hpp"
#include "common/crc32c.hpp"
#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/status_or.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/sorted_run/sorted_run.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace pax_detail {

#if defined(__GNUC__) || defined(__clang__)
#define TINYLAMB_ALWAYS_INLINE inline __attribute__((always_inline))
#else
#define TINYLAMB_ALWAYS_INLINE inline
#endif

TINYLAMB_ALWAYS_INLINE char* BufTail(std::vector<char>& buf, size_t n) {
  const size_t old = buf.size();
  const size_t max_size = buf.max_size();
  if (n > max_size - old) {
    throw std::length_error("PAX output buffer exceeds its maximum size");
  }
  const size_t new_size = old + n;
  if (new_size > buf.capacity()) {
    const size_t spare = std::min((old >> 1) + 16, max_size - new_size);
    buf.reserve(new_size + spare);
  }
  if (n <= 8) {
    // Avoid memset PLT call overhead on 2-8 byte header writes.
    for (size_t i = 0; i < n; ++i) {
      buf.push_back(static_cast<char>(0));
    }
  } else {
    buf.resize(new_size);
  }
  return buf.data() + old;
}

TINYLAMB_ALWAYS_INLINE void AppendBE32(std::vector<char>& buf, uint32_t v) {
  const uint32_t be = htobe32(v);
  std::memcpy(BufTail(buf, sizeof(be)), &be, sizeof(be));
}

TINYLAMB_ALWAYS_INLINE void AppendBE16(std::vector<char>& buf, uint16_t v) {
  const uint16_t be = htobe16(v);
  std::memcpy(BufTail(buf, sizeof(be)), &be, sizeof(be));
}

TINYLAMB_ALWAYS_INLINE void AppendBE64(std::vector<char>& buf, uint64_t v) {
  const uint64_t be = htobe64(v);
  std::memcpy(BufTail(buf, sizeof(be)), &be, sizeof(be));
}

TINYLAMB_ALWAYS_INLINE void AppendI64(std::vector<char>& buf, int64_t v) {
  AppendBE64(buf, static_cast<uint64_t>(v));
}

inline uint32_t ReadBE32(const char* p) {
  uint32_t v{};
  std::memcpy(&v, p, sizeof(uint32_t));
  return be32toh(v);
}

inline uint16_t ReadBE16(const char* p) {
  uint16_t v{};
  std::memcpy(&v, p, sizeof(uint16_t));
  return be16toh(v);
}

inline uint64_t ReadBE64(const char* p) {
  if (p == nullptr) {
    return 0;
  }
  uint64_t v{};
  std::memcpy(&v, p, sizeof(uint64_t));
  return be64toh(v);
}

// Caller must verify width <= 8 and available bytes cover the offset.
inline uint64_t ReadForByteOffset(const char* p, uint32_t width,
                                  bool can_read_word) {
  if (can_read_word) {
    uint64_t raw = 0;
    std::memcpy(&raw, p, sizeof(raw));
    return le64toh(raw) & (width == 8 ? ~0ULL : ((1ULL << (8U * width)) - 1));
  }
  uint64_t offset = 0;
  for (uint32_t byte = 0; byte < width; ++byte) {
    offset |= static_cast<uint64_t>(static_cast<uint8_t>(p[byte]))
              << (byte * 8U);
  }
  return offset;
}

inline int BitsNeeded(uint64_t maxv) { return std::bit_width(maxv); }

inline void AppendPackBits(std::vector<char>& out,
                           const std::vector<uint64_t>& vals, int w) {
  if (w <= 0 || w > 64 || vals.empty()) {
    return;
  }
  const auto width = static_cast<uint32_t>(w);
  size_t total_bits = 0;
  if (__builtin_mul_overflow(vals.size(), static_cast<size_t>(width),
                             &total_bits)) {
    throw std::length_error("PAX packed bit count exceeds size_t");
  }
  const uint64_t mask = width == 64 ? ~0ULL : ((1ULL << width) - 1);
  uint64_t acc = 0;
  uint32_t fill = 0;
  char* base = BufTail(out, (total_bits + 7) / 8);
  for (uint64_t value : vals) {
    const uint64_t v = value & mask;
    if (fill + width <= 64) {
      acc |= v << (64 - fill - width);
      fill += width;
    } else {
      const uint32_t room = 64 - fill;
      if (room != 0 && room < width) {
        acc |= v >> (width - room);
      }
      const uint64_t be = htobe64(acc);
      std::memcpy(base, &be, sizeof(be));
      base += sizeof(be);
      fill = width - room;
      acc = (fill != 0) ? (v << (64 - fill)) : 0;
    }
  }
  for (uint32_t b = 0; b < (fill + 7) / 8; ++b) {
    *base++ = static_cast<char>((acc >> (56 - 8 * b)) & 0xFFU);
  }
}

inline uint64_t UnpackBitAt(const char* base, uint64_t bit_off, int w) {
  if (w <= 0) {
    return 0;
  }
  if (w <= 57) {
    const uint64_t sh = bit_off & 7;
    const char* p = base + (bit_off >> 3);
    const uint64_t need = (sh + static_cast<uint64_t>(w) + 7) / 8;
    uint64_t win = 0;
    for (uint64_t i = 0; i < need; ++i) {
      win = (win << 8) | static_cast<uint8_t>(p[i]);
    }
    return (win >> (need * 8 - sh - static_cast<uint64_t>(w))) &
           ((static_cast<uint64_t>(1) << w) - 1);
  }
  uint64_t v = 0;
  for (int b = 0; b < w; ++b) {
    const uint64_t bit = bit_off + static_cast<uint64_t>(b);
    v = (v << 1) |
        ((static_cast<uint8_t>(base[bit >> 3]) >> (7 - (bit & 7))) & 1ULL);
  }
  return v;
}

constexpr uint32_t kDeltaCheckpointEvery = 128;
constexpr size_t kMaxModeKeys = 4096;
constexpr size_t kMaxIdxDistinct = 64;

inline uint64_t XorMix64(uint64_t h) { return Fmix64(h); }
inline uint64_t XorHash64(int64_t v, uint32_t seed) {
  return XorMix64(static_cast<uint64_t>(v) +
                  (static_cast<uint64_t>(seed) * 0x9E3779B97F4A7C15ULL));
}
inline uint64_t XorRotL(uint64_t x, int r) {
  return (x << r) | (x >> (64 - r));
}
inline bool XorCellMatches(const XorCell& cell, int64_t value) noexcept {
  const size_t m = cell.table.size();
  const uint64_t h = XorHash64(value, cell.seed);
  return m != 0 && static_cast<uint8_t>(cell.table[h % m] ^
                                        cell.table[XorRotL(h, 21) % m] ^
                                        cell.table[XorRotL(h, 42) % m]) ==
                       static_cast<uint8_t>(h & 0xFFU);
}

class FastMod64 {
 public:
  explicit FastMod64(uint64_t m)
      : divisor_(m), reciprocal_(m <= 1 ? 0 : (~0ULL / m)) {}
  uint32_t operator()(uint64_t n) const {
    if (divisor_ <= 1) {
      return 0;
    }
    const auto q = static_cast<uint64_t>(
        (static_cast<platform::UInt128>(reciprocal_) * n) >> 64);
    const uint64_t r = n - (q * divisor_);
    return static_cast<uint32_t>(r >= divisor_ ? r - divisor_ : r);
  }

 private:
  uint64_t divisor_, reciprocal_;
};

class FlatMapI64 {
 public:
  explicit FlatMapI64(size_t max_entries = 64) : max_entries_(max_entries) {}
  ~FlatMapI64() = default;
  FlatMapI64(const FlatMapI64&) = delete;
  FlatMapI64& operator=(const FlatMapI64&) = delete;
  FlatMapI64(FlatMapI64&&) = default;
  FlatMapI64& operator=(FlatMapI64&&) = default;

  uint64_t* Find(uint64_t k) { return FindPrehashed(k, XorMix64(k)); }
  uint64_t* Find(int64_t k) { return Find(static_cast<uint64_t>(k)); }
  [[nodiscard]] const uint64_t* Find(uint64_t k) const {
    return ProbeVal(k, XorMix64(k));
  }
  [[nodiscard]] const uint64_t* Find(int64_t k) const {
    return Find(static_cast<uint64_t>(k));
  }
  uint64_t* FindPrehashed(uint64_t k, uint64_t h) {
    return const_cast<uint64_t*>(ProbeVal(k, h));
  }
  void InsertNew(uint64_t k, uint64_t v) {
    EnsureSlots();
    const size_t i = Probe(used_, slots_, k, XorMix64(k));
    used_[i] = 1;
    slots_[i] = {.key = k, .val = v};
    ++count_;
  }
  void InsertNew(int64_t k, uint64_t v) {
    InsertNew(static_cast<uint64_t>(k), v);
  }
  uint64_t* UpsertSlotPrehashed(uint64_t k, uint64_t h) {
    if (used_.empty() || (count_ + 1) * 2 > used_.size()) {
      Grow();
    }
    const size_t i = Probe(used_, slots_, k, h);
    if (used_[i] == 0) {
      used_[i] = 1;
      slots_[i] = {.key = k, .val = 0};
      ++count_;
    }
    return &slots_[i].val;
  }
  uint64_t* UpsertSlot(uint64_t k) {
    return UpsertSlotPrehashed(k, XorMix64(k));
  }
  [[nodiscard]] size_t size() const { return count_; }
  void Reset() {
    count_ = 0;
    std::ranges::fill(used_, uint8_t{0});
  }
  void ResetFor(size_t max_entries) {
    if (const size_t want = CapFor(max_entries); used_.size() < want) {
      count_ = 0;
      slots_.resize(want);
      used_.assign(want, 0);
    } else {
      Reset();
    }
  }
  void EnsureSlots() {
    if (used_.empty()) {
      ResetFor(max_entries_);
    }
  }
  template <class Fn>
  void ForEach(Fn&& fn) const {
    for (size_t i = 0; i < used_.size(); ++i) {
      if (used_[i] != 0) {
        fn(slots_[i].key, slots_[i].val);
      }
    }
  }

 private:
  struct Slot {
    uint64_t key = 0, val = 0;
  };
  static size_t CapFor(size_t n) {
    return std::bit_ceil(std::max<size_t>(16, (n + 1) * 2));
  }
  static size_t Probe(const std::vector<uint8_t>& u, const std::vector<Slot>& s,
                      uint64_t k, uint64_t h) {
    const size_t mask = u.size() - 1;
    size_t i = h & mask;
    while (u[i] != 0 && s[i].key != k) {
      i = (i + 1) & mask;
    }
    return i;
  }
  [[nodiscard]] const uint64_t* ProbeVal(uint64_t k, uint64_t h) const {
    if (used_.empty()) {
      return nullptr;
    }
    const size_t i = Probe(used_, slots_, k, h);
    return used_[i] != 0 ? &slots_[i].val : nullptr;
  }
  void Grow() {
    const size_t next = used_.empty() ? CapFor(512) : used_.size() * 2;
    std::vector<Slot> ns(next);
    std::vector<uint8_t> nu(next, 0);
    for (size_t i = 0; i < used_.size(); ++i) {
      if (used_[i] != 0) {
        const size_t j = Probe(nu, ns, slots_[i].key, XorMix64(slots_[i].key));
        nu[j] = 1;
        ns[j] = slots_[i];
      }
    }
    slots_ = std::move(ns);
    used_ = std::move(nu);
  }
  std::vector<Slot> slots_;
  std::vector<uint8_t> used_;
  size_t max_entries_ = 0, count_ = 0;
};

using Scheme = PaxChunk::Scheme;
constexpr size_t kNoEncodeBudget = SIZE_MAX;

struct BitWriter {
  std::vector<char> buf;
  uint64_t acc{0};
  int cnt{0};
  void put1(int bit) {
    acc = (acc << 1) | (bit & 1);
    if (++cnt == 64) {
      for (int i = 7; i >= 0; --i) {
        buf.push_back(static_cast<char>((acc >> (i * 8)) & 0xFF));
      }
      acc = 0;
      cnt = 0;
    }
  }
  void put(uint64_t v, int w) {
    for (int i = w - 1; i >= 0; --i) {
      put1(static_cast<int>((v >> i) & 1));
    }
  }
  void finish() {
    // Pad to the next byte boundary (not 64-bit) to avoid 7-byte tails.
    while (cnt % 8 != 0) {
      put1(0);
    }
    for (int k = cnt / 8; k >= 1; --k) {
      buf.push_back(static_cast<char>((acc >> ((k - 1) * 8)) & 0xFF));
    }
    acc = 0;
    cnt = 0;
  }
};

inline uint64_t ReadBitsSlow(const uint8_t* p, size_t bytes, uint64_t& pos,
                             int w) {
  uint64_t v = 0;
  while (w > 0) {
    const uint64_t byte = pos >> 3;
    if (p == nullptr || byte >= bytes) {
      return v;
    }
    const int avail = 8 - static_cast<int>(pos & 7),
              take = w < avail ? w : avail;
    v = (v << take) | ((static_cast<uint64_t>(p[byte]) >> (avail - take)) &
                       ((uint64_t{1} << take) - 1));
    pos += static_cast<unsigned>(take);
    w -= take;
  }
  return v;
}

struct WordBitReader {
  const uint8_t *p{nullptr}, *end{nullptr};
  uint64_t bitpos{0};
  WordBitReader() = default;
  WordBitReader(const char* base, const char* e)
      : p(reinterpret_cast<const uint8_t*>(base)),
        end(reinterpret_cast<const uint8_t*>(e)) {}
  __attribute__((always_inline)) uint64_t get(int w) {
    if (w <= 0) {
      return 0;
    }
    const uint64_t byte = bitpos >> 3;
    const int sh = static_cast<int>(bitpos & 7);
    const size_t bytes =
        (p != nullptr && end >= p) ? static_cast<size_t>(end - p) : 0;
    if (__builtin_expect(static_cast<long>(sh + w <= 64 && byte <= bytes &&
                                           bytes - byte >= 8),
                         1) != 0) {
      uint64_t word{};
      std::memcpy(&word, p + byte, sizeof(word));
      bitpos += static_cast<unsigned>(w);
      return (be64toh(word) >> (64 - sh - w)) &
             ((w >= 64) ? ~uint64_t{0} : ((uint64_t{1} << w) - 1));
    }
    return ReadBitsSlow(p, bytes, bitpos, w);
  }
};

constexpr uint32_t kChimp128BlockRows = 128;
constexpr uint32_t kChimp128MaxBlocks = PaxChunk::kRowGroupSize / 128;
constexpr size_t kChimp128BlockMetadataBytes = 38;
struct Chimp128Block {
  const char* stream{nullptr};
  uint32_t rows{0};
  uint32_t code_bits{0};
  uint64_t first{0};
  uint64_t minimum{0};
  uint64_t maximum{0};
  uint64_t sum{0};
  bool numeric_metadata{false};
};
struct Chimp128Region {
  std::array<Chimp128Block, kChimp128MaxBlocks> blocks{};
  uint32_t n{0};
  uint32_t block_count{0};
  size_t encoded_size{0};
};
struct EncodedCol {
  std::vector<char> buf;
  Scheme scheme{Scheme::kPlain};
  uint32_t param{0};
};

struct RgColumnProfile {
  ValueType type = ValueType::kNull;
  bool is_i64 = false;
  bool is_double = false;
  bool mono = true;
  bool has_null = false;
  bool postings_big = false;
  bool typed_clean = true;
  std::vector<int64_t> vals;
  std::vector<uint64_t> ubits;
  int64_t emin = INT64_MAX, emax = INT64_MIN;
  FlatMapI64 distinct{PaxChunk::kRowGroupSize};
  std::vector<uint8_t> null_bmp;
  uint64_t count = 0;
  int64_t sum = 0;
  bool sum_overflow = false;
  int64_t mn = INT64_MAX, mx = INT64_MIN;
  uint64_t bloom = 0;
  uint64_t null_count = 0;
  int64_t cmin = INT64_MAX, cmax = INT64_MIN;
  std::array<uint8_t, 64> hll = {};
  struct PostingsCsr {
    std::array<int64_t, kMaxIdxDistinct> keys = {};
    std::array<uint32_t, kMaxIdxDistinct + 1> offsets = {};
    std::vector<uint16_t> rows;
    size_t key_count = 0;
    void Clear() { key_count = 0; }
  };
  PostingsCsr postings;
  FlatMapI64 xorset{PaxChunk::kRowGroupSize};

  void Reset() {
    type = ValueType::kNull;
    is_i64 = is_double = has_null = postings_big = sum_overflow = false;
    mono = typed_clean = true;
    emin = mn = cmin = INT64_MAX;
    emax = mx = cmax = INT64_MIN;
    distinct.Reset();
    xorset.Reset();
    null_bmp.clear();
    count = bloom = null_count = 0;
    sum = 0;
    hll.fill(0);
    postings.Clear();
  }
};

struct ModeFrontEntry {
  int64_t key = 0;
  uint64_t count = 0;
  uint64_t synced = 0;
  uint64_t hash = 0;
  uint32_t in_fm = 0;
};
constexpr size_t kModeFrontBits = 10;
constexpr size_t kModeFrontSize = size_t{1} << kModeFrontBits;

struct RgCells {
  std::vector<std::vector<uint64_t>> payload;
  std::vector<std::vector<uint8_t>> types;
  size_t n = 0;
};
struct AdaptiveEnv {
  bool force_plain;
  bool no_new_schemes;
  bool no_inv_idx;
  const char* forced_scheme;
};

template <typename Op, typename T>
inline bool EvalCompareOp(Op op, const T& lhs, const T& rhs) {
  switch (op) {
    case Op::kEq:
      return lhs == rhs;
    case Op::kLe:
      return lhs <= rhs;
    case Op::kLt:
      return lhs < rhs;
    case Op::kGe:
      return lhs >= rhs;
    case Op::kGt:
      return lhs > rhs;
  }
  return false;
}

inline bool TestMsbBit(const uint8_t* bmp, uint32_t row) noexcept {
  return ((static_cast<unsigned>(bmp[row >> 3]) >> (7U - (row & 7U))) & 1U) !=
         0;
}

inline void SetLsbBit(uint64_t* bits, uint32_t row) noexcept {
  bits[row >> 6] |= uint64_t{1} << (row & 63U);
}

inline uint64_t BitsPopcountRange(const uint64_t* bits, uint32_t start,
                                  uint32_t end) noexcept {
  if (start >= end) {
    return 0;
  }
  uint64_t cnt = 0;
  uint32_t i = start;
  if ((i & 63U) != 0) {
    const uint32_t head_end = std::min(end, (i | 63U) + 1U);
    uint64_t w = bits[i >> 6] >> (i & 63U);
    const uint32_t nb = head_end - i;
    if (nb < 64U) {
      w &= (uint64_t{1} << nb) - 1ULL;
    }
    cnt += static_cast<uint64_t>(std::popcount(w));
    i = head_end;
  }
  while (i + 64 <= end) {
    cnt += static_cast<uint64_t>(std::popcount(bits[i >> 6]));
    i += 64;
  }
  if (i < end) {
    cnt += static_cast<uint64_t>(
        std::popcount(bits[i >> 6] & ((uint64_t{1} << (end - i)) - 1ULL)));
  }
  return cnt;
}

inline uint64_t PopcountWords(const uint64_t* words, size_t nwords) noexcept {
  uint64_t total = 0;
  for (size_t i = 0; i < nwords; ++i) {
    total += static_cast<uint64_t>(std::popcount(words[i]));
  }
  return total;
}

inline bool FooterArraysValid(const PaxChunk::Footer& f) noexcept {
  const size_t cells = static_cast<size_t>(f.row_group_count) * f.column_count;
  return f.row_counts.size() >= f.row_group_count &&
         f.column_offsets.size() >= cells &&
         f.encodings.size() >= f.column_offsets.size() &&
         f.params.size() >= f.column_offsets.size();
}

inline size_t ChunkDataEnd(const PaxChunk::Footer& f,
                           const std::vector<char>& data) noexcept {
  return data.size() > static_cast<size_t>(f.footer_size) + 4
             ? data.size() - f.footer_size - 4
             : 0;
}

TINYLAMB_ALWAYS_INLINE bool ResolveCellRegionSpan(
    const PaxChunk::Footer& f, size_t off_idx, size_t data_end,
    const std::vector<char>& data, const char** region_out,
    const char** region_end_out) noexcept {
  if (off_idx >= f.column_offsets.size() || off_idx >= f.encodings.size() ||
      off_idx >= f.params.size()) {
    return false;
  }
  const size_t off = f.column_offsets[off_idx];
  if (off > data_end) {
    return false;
  }
  const char* region = data.data() + off;
  const char* region_end = nullptr;
  if (off_idx + 1 < f.column_offsets.size() &&
      f.column_offsets[off_idx + 1] <= data_end) {
    const size_t succ = f.column_offsets[off_idx + 1];
    region_end = (succ > off) ? data.data() + succ : region;
  } else {
    region_end = (data_end > 0) ? data.data() + data_end : region;
  }
  *region_out = region;
  *region_end_out = region_end;
  return true;
}

class I64RgBuf {
 public:
  explicit I64RgBuf(uint32_t rc)
      : use_heap_(rc > PaxChunk::kRowGroupSize), heap_(use_heap_ ? rc : 0) {}
  int64_t* data() noexcept { return use_heap_ ? heap_.data() : stack_.data(); }
  [[nodiscard]] const int64_t* data() const noexcept {
    return use_heap_ ? heap_.data() : stack_.data();
  }

 private:
  bool use_heap_;
  std::array<int64_t, PaxChunk::kRowGroupSize> stack_{};
  std::vector<int64_t> heap_;
};

inline bool FitsInI64(platform::Int128 v) noexcept {
  return v >= static_cast<platform::Int128>(
                  std::numeric_limits<int64_t>::min()) &&
         v <=
             static_cast<platform::Int128>(std::numeric_limits<int64_t>::max());
}

inline bool CheckedAddI128(platform::Int128 lhs, platform::Int128 rhs,
                           platform::Int128* out) noexcept {
  constexpr platform::Int128 kMin =
      std::numeric_limits<platform::Int128>::min();
  constexpr platform::Int128 kMax =
      std::numeric_limits<platform::Int128>::max();
  if ((rhs > 0 && lhs > kMax - rhs) || (rhs < 0 && lhs < kMin - rhs)) {
    return false;
  }
  *out = lhs + rhs;
  return true;
}

inline bool CheckedMulI128(platform::Int128 lhs, platform::Int128 rhs,
                           platform::Int128* out) noexcept {
  constexpr platform::Int128 kMin =
      std::numeric_limits<platform::Int128>::min();
  constexpr platform::Int128 kMax =
      std::numeric_limits<platform::Int128>::max();
  if (lhs == 0 || rhs == 0) {
    *out = 0;
    return true;
  }
  if ((lhs > 0 && rhs > 0 && lhs > kMax / rhs) ||
      (lhs > 0 && rhs < 0 && rhs < kMin / lhs) ||
      (lhs < 0 && rhs > 0 && lhs < kMin / rhs) ||
      (lhs < 0 && rhs < 0 && lhs < kMax / rhs)) {
    return false;
  }
  *out = lhs * rhs;
  return true;
}

struct ParsedDictHeader {
  uint16_t ncodes = 0;
  int cw = 0;
  const char* codes = nullptr;
  const char* dict = nullptr;
  [[nodiscard]] int64_t ValueAt(uint64_t code) const {
    return code < ncodes ? static_cast<int64_t>(ReadBE64(dict + (code * 8)))
                         : 0;
  }
};

inline bool ParseDictHeader(const char* region, const char* region_end,
                            uint32_t n, size_t entry_bytes,
                            ParsedDictHeader* out) noexcept {
  if (region == nullptr || region_end == nullptr || region_end <= region ||
      static_cast<size_t>(region_end - region) < 2) {
    return false;
  }
  const uint16_t ncodes = ReadBE16(region);
  if (ncodes == 0) {
    return false;
  }
  const int cw = BitsNeeded(ncodes - 1U);
  const size_t code_bytes =
      ((static_cast<size_t>(n) * static_cast<size_t>(cw)) + 7U) / 8U;
  if (static_cast<size_t>(region_end - (region + 2)) < code_bytes) {
    return false;
  }
  const char* dict = region + 2 + code_bytes;
  if (entry_bytes > 0 && static_cast<size_t>(region_end - dict) <
                             static_cast<size_t>(ncodes) * entry_bytes) {
    return false;
  }
  *out = {.ncodes = ncodes, .cw = cw, .codes = region + 2, .dict = dict};
  return true;
}

inline bool ReadVarcharDictEntries(const char* dict, const char* region_end,
                                   uint16_t ncodes,
                                   std::vector<std::string_view>* out) {
  out->clear();
  out->reserve(ncodes);
  const char* d = dict;
  for (uint16_t c = 0; c < ncodes; ++c) {
    if (d + 4 > region_end) {
      return false;
    }
    const uint32_t len = ReadBE32(d);
    d += 4;
    if (std::cmp_less(region_end - d, len)) {
      return false;
    }
    out->emplace_back(d, len);
    d += len;
  }
  return true;
}

struct ParsedFsstRegion {
  uint16_t symbol_count{0};
  uint32_t stream_len{0};
  std::array<std::string_view, 256> symbols{};
  const char* offsets{nullptr};
  const char* stream{nullptr};
};

inline bool ParseFsstRegionHeader(const char* region, const char* region_end,
                                  uint32_t n, uint16_t max_nsym,
                                  ParsedFsstRegion* out) noexcept {
  if (region == nullptr || region_end == nullptr || region_end < region ||
      static_cast<size_t>(region_end - region) < 6U) {
    return false;
  }
  out->symbol_count = ReadBE16(region);
  out->stream_len = ReadBE32(region + 2);
  if (out->symbol_count > max_nsym) {
    return false;
  }
  const char* cursor = region + 6;
  for (uint16_t s = 0; s < out->symbol_count; ++s) {
    if (cursor >= region_end) {
      return false;
    }
    const auto slen = static_cast<uint8_t>(*cursor++);
    if (std::cmp_less(region_end - cursor, slen)) {
      return false;
    }
    out->symbols[s] = std::string_view(cursor, slen);
    cursor += slen;
  }
  const size_t table_bytes = static_cast<size_t>(n) * 4U;
  if (static_cast<size_t>(region_end - cursor) < table_bytes ||
      static_cast<size_t>(region_end - cursor) - table_bytes <
          out->stream_len) {
    return false;
  }
  out->offsets = cursor;
  out->stream = cursor + table_bytes;
  return true;
}

inline bool DecodeFsstStreamSlice(const char* stream, uint32_t begin,
                                  uint32_t end, uint16_t nsym,
                                  const std::array<std::string_view, 256>& syms,
                                  size_t max_len, bool strict_escape,
                                  bool strict_codes, std::string* out,
                                  bool* too_long = nullptr) {
  out->clear();
  if (too_long != nullptr) {
    *too_long = false;
  }
  const auto* cp = reinterpret_cast<const uint8_t*>(stream + begin);
  const auto* cend = reinterpret_cast<const uint8_t*>(stream + end);
  while (cp < cend) {
    const uint8_t code = *cp++;
    std::string_view sv;
    char ch = 0;
    if (code == 0U) {
      if (cp >= cend) {
        return !strict_escape;
      }
      ch = static_cast<char>(*cp++);
      sv = {&ch, 1};
    } else if (code <= nsym) {
      sv = syms[code - 1U];
    } else if (strict_codes) {
      return false;
    } else {
      continue;
    }
    if (out->size() + sv.size() > max_len) {
      if (too_long != nullptr) {
        *too_long = true;
      }
      return true;
    }
    out->append(sv);
  }
  return true;
}

struct ParsedAlpHeader {
  int exp = 0;
  Scheme backend = Scheme::kPlain;
  uint32_t nexc = 0;
  const char* exc = nullptr;
  const char* inner = nullptr;
  size_t inner_len = 0;
  uint32_t inner_param = 0;
};

inline bool ParseAlpHeader(const char* region, size_t len, uint32_t n,
                           ParsedAlpHeader* out,
                           bool parse_rle_param = false) noexcept {
  if (region == nullptr || len < 4U) {
    return false;
  }
  const int exp = static_cast<uint8_t>(region[0]);
  const auto backend = static_cast<Scheme>(static_cast<uint8_t>(region[1]));
  const uint32_t nexc = ReadBE16(region + 2);
  const size_t exc_bytes = static_cast<size_t>(nexc) * 10U;
  if (exp > 18 || nexc > n || len < 4U + exc_bytes) {
    return false;
  }
  const char* inner = region + 4 + exc_bytes;
  const size_t inner_len = len - 4U - exc_bytes;
  uint32_t inner_param = 0;
  if (parse_rle_param && backend == Scheme::kRle) {
    if (inner_len < 4U) {
      return false;
    }
    inner_param = ReadBE32(inner);
  }
  *out = {.exp = exp,
          .backend = backend,
          .nexc = nexc,
          .exc = region + 4,
          .inner = inner,
          .inner_len = inner_len,
          .inner_param = inner_param};
  return true;
}

TINYLAMB_ALWAYS_INLINE int64_t AlpDecodeMantissa(int64_t m,
                                                 double factor) noexcept {
  const double v = static_cast<double>(m) / factor;
  uint64_t b = 0;
  std::memcpy(&b, &v, sizeof(b));
  return static_cast<int64_t>(b);
}

inline bool ValidateAlpInner(const ParsedAlpHeader& alp, uint32_t n,
                             uint32_t* inner_param_out = nullptr) noexcept {
  const char* inner = alp.inner;
  const char* inner_end = inner + alp.inner_len;
  uint32_t prm = 0;
  bool ok = false;
  if (alp.backend == Scheme::kConst) {
    ok = alp.inner_len >= 8U;
  } else if (alp.backend == Scheme::kBitWeave && alp.inner_len >= 9U) {
    const uint32_t w = static_cast<uint8_t>(inner[8]);
    ok = w > 0 && w <= 64 &&
         alp.inner_len >= 9U + (((static_cast<size_t>(n) * w) + 7U) / 8U);
  } else if (alp.backend == Scheme::kRle && alp.inner_len >= 4U) {
    prm = ReadBE32(inner);
    ok = prm > 0 && prm <= n &&
         alp.inner_len >= 4U + (static_cast<size_t>(prm) * 12U);
  } else if (alp.backend == Scheme::kDict) {
    ParsedDictHeader d;
    ok = ParseDictHeader(inner, inner_end, n, 8U, &d);
  }
  if (ok && inner_param_out != nullptr) {
    *inner_param_out = prm;
  }
  return ok;
}

inline bool ReadFsstRowSpan(const char* offsets, uint32_t stream_len,
                            uint32_t n, uint32_t idx, uint32_t* begin_out,
                            uint32_t* end_out) noexcept {
  const uint32_t b = ReadBE32(offsets + (static_cast<size_t>(idx) * 4U));
  const uint32_t e =
      (idx + 1U < n) ? ReadBE32(offsets + (static_cast<size_t>(idx + 1U) * 4U))
                     : stream_len;
  if (b > e || e > stream_len) {
    return false;
  }
  *begin_out = b;
  *end_out = e;
  return true;
}

template <typename Fn>
inline bool WalkRleRuns(const char* region, const char* reg_end, uint32_t runs,
                        uint32_t rc, Fn&& fn, uint32_t* pos_out = nullptr) {
  if (region == nullptr || reg_end == nullptr || reg_end < region ||
      static_cast<size_t>(reg_end - region) < 4U ||
      static_cast<size_t>(runs) >
          (static_cast<size_t>(reg_end - region) - 4U) / 12U) {
    return false;
  }
  uint32_t pos = 0;
  const char* q = region + 4;
  for (uint32_t r = 0; r < runs && pos < rc; ++r) {
    const auto v = static_cast<int64_t>(ReadBE64(q));
    const uint64_t next = static_cast<uint64_t>(pos) + ReadBE32(q + 8);
    const uint32_t end = (next > rc) ? rc : static_cast<uint32_t>(next);
    fn(v, pos, end);
    pos = end;
    q += 12;
  }
  if (pos_out != nullptr) {
    *pos_out = pos;
  }
  return true;
}

inline bool DictPassByteExpandable(uint32_t cw) {
  return cw == 1 || cw == 2 || cw == 4;
}

template <typename Fn>
inline void DictByteSelectedFold(const uint8_t* src, uint32_t n, uint32_t cw,
                                 uint16_t ncodes, const uint64_t* sel_bits,
                                 Fn&& emit) {
  const uint32_t pb = 8U / cw, mask = (1U << cw) - 1U;
  for (uint32_t base = 0; base < n; base += 64) {
    const uint32_t take = std::min<uint32_t>(n - base, 64);
    const uint64_t sel_word = sel_bits[base >> 6];
    for (uint32_t j = 0; j < take; ++j) {
      if (((sel_word >> j) & 1ULL) == 0) {
        continue;
      }
      const uint32_t code = (static_cast<uint32_t>(src[(base + j) / pb]) >>
                             (8U - cw * ((j % pb) + 1U))) &
                            mask;
      emit(base + j, code < ncodes ? code : static_cast<uint32_t>(ncodes));
    }
  }
}

template <typename Fn>
void DictSelectedCodeFold(const char* region, uint32_t n, uint32_t cw,
                          uint16_t ncodes, const uint64_t* sel_bits, Fn emit) {
  if (DictPassByteExpandable(cw)) {
    DictByteSelectedFold(reinterpret_cast<const uint8_t*>(region) + 2, n, cw,
                         ncodes, sel_bits, emit);
    return;
  }
  WordBitReader br(region + 2, region + 2 +
                                   static_cast<ptrdiff_t>(
                                       (static_cast<size_t>(n) * cw + 7) / 8));
  for (uint32_t base = 0; base < n; base += 64) {
    const uint32_t take = std::min<uint32_t>(n - base, 64);
    const uint64_t sel_word = sel_bits[base >> 6];
    for (uint32_t j = 0; j < take; ++j) {
      const auto code = static_cast<uint32_t>(br.get(static_cast<int>(cw)));
      if (((sel_word >> j) & 1ULL) != 0) {
        emit(base + j, code < ncodes ? code : static_cast<uint32_t>(ncodes));
      }
    }
  }
}

template <uint32_t kPerByte>
inline void DictSelectedCodeHistogramRun(const uint8_t* src, uint32_t n,
                                         uint16_t ncodes,
                                         const uint64_t* sel_bits,
                                         uint64_t* freq) {
  DictByteSelectedFold(src, n, 8U / kPerByte, ncodes, sel_bits,
                       [&](uint32_t, uint32_t code) { ++freq[code]; });
}

uint64_t EncodeZigZag64(uint64_t value);
uint64_t DecodeZigZag64(uint64_t value);
uint8_t ReverseByte(uint8_t value);
size_t CountRuns(const std::vector<int64_t>& vals);
uint64_t HistogramBin(int64_t v, int64_t mn, int64_t mx, uint64_t B);
double Chimp128Double(uint64_t bits);
uint64_t Chimp128Bits(double value);
uint64_t Chimp128CanonicalBits(double value);
void ComputeChimp128BlockMetadata(const uint64_t* rows, uint32_t count,
                                  uint64_t* min_out, uint64_t* max_out,
                                  uint64_t* sum_bits_out, bool* has_numeric_out,
                                  bool* numeric_meta_out);
bool ParseChimp128Region(const char* region, uint32_t n, uint32_t param,
                         const char* end, Chimp128Region* out);
bool DecodeChimp128Block(const Chimp128Block& block, uint64_t* output);
bool Chimp128MetadataMatches(const Chimp128Region& region);
double AlpFactorOf(int exp);
bool InnerSchemeOk(uint8_t s);
int64_t Int64AtPlain(const char* r, uint32_t unused0, uint32_t unused1,
                     uint32_t idx, const char* region_end);
int64_t Int64AtConst(const char* r, uint32_t unused0, uint32_t unused1,
                     uint32_t unused2, const char* region_end);
int64_t Int64AtForBp(const char* r, uint32_t param, uint32_t unused1,
                     uint32_t idx, const char* region_end);
int64_t Int64AtBitWeave(const char* r, uint32_t unused0, uint32_t unused1,
                        uint32_t idx, const char* region_end);
int64_t Int64AtFast(const char* r, Scheme s, uint32_t param, uint32_t n,
                    uint32_t idx, const char* region_end);
int64_t Int64RegionAt(const char* r, Scheme s, uint32_t param, uint32_t n,
                      uint32_t idx, const char* region_end);
bool CellIsNull(const PaxChunk::Footer& f, uint32_t g, uint32_t c,
                uint32_t local);
bool RgColHasNull(const PaxChunk::Footer& f, uint32_t g, uint32_t c);
const uint8_t* RgColNullBits(const PaxChunk::Footer& f, uint32_t g, uint32_t c,
                             bool* truncated = nullptr);
const char* RegionEndAt(const PaxChunk::Footer& f, uint32_t g, uint32_t col,
                        const std::vector<char>& data);
bool DecodeInnerI64All(const char* r, uint8_t scheme, uint32_t param,
                       uint32_t cnt, const char* end, int64_t* out);
bool DecodeCascadeI64All(const char* region, Scheme s, uint32_t param,
                         uint32_t n, const char* region_end, int64_t* out);
void DecodeInt64RegionFast(const char* region, const char* region_end, Scheme s,
                           uint32_t prm, uint32_t rc, int64_t* out);
const char* RegionStartAt(const PaxChunk::Footer& f, uint32_t g, uint32_t col,
                          const std::vector<char>& data, size_t need_bytes);
uint64_t SelPopcountRange(const PaxSelectionVector& sel, uint32_t start,
                          uint32_t end);
uint64_t SelNonNullCount(const PaxSelectionVector& sel, const uint8_t* nulls,
                         uint32_t start, uint32_t end);
Value VarcharRegionAtFsstFallback(const char* r, uint32_t n, uint32_t idx,
                                  const char* region_end);
Value VarcharRegionAt(const char* r, Scheme s, uint32_t param, uint32_t n,
                      uint32_t idx, const char* region_end,
                      const FsstDecodeView* fsst_view = nullptr);
bool RegionLowerBound(const char* r, Scheme s, uint32_t param, uint32_t n,
                      int64_t key, uint32_t* pos, const char* region_end);
bool ForcePlain();
EncodedCol EncConstI64(int64_t v);
EncodedCol EncRleI64(const std::vector<int64_t>& vals,
                     size_t budget = kNoEncodeBudget);
EncodedCol EncForBA(const std::vector<int64_t>& vals,
                    size_t budget = kNoEncodeBudget);
EncodedCol EncDictI64(const std::vector<int64_t>& vals,
                      size_t budget = kNoEncodeBudget, int known_distinct = 0);
EncodedCol EncOpDictI64(const std::vector<int64_t>& vals,
                        size_t budget = kNoEncodeBudget,
                        int known_distinct = 0);
EncodedCol EncDeltaFp(const std::vector<int64_t>& vals,
                      size_t budget = kNoEncodeBudget);
EncodedCol EncOpDictStr(const std::vector<std::string_view>& sv);
EncodedCol EncFsstStr(const std::vector<std::string_view>& sv);
EncodedCol EncBitWeaveI64(const std::vector<int64_t>& vals,
                          size_t budget = kNoEncodeBudget);
EncodedCol EncChimp128F64(const std::vector<uint64_t>& bits);
EncodedCol EncAlpF64(const std::vector<uint64_t>& bits);
void BuildCellsInto(const SortedRun::Entry& e, const std::vector<char>& blob,
                    const Schema& sc, const std::vector<ValueType>& col_types,
                    size_t row_idx, RgCells* out);
void ProfileRowGroup(std::span<const Row> group_rows, const Schema& sc,
                     std::vector<RgColumnProfile>& prof,
                     std::vector<FlatMapI64>& col_freq,
                     std::vector<int64_t>& col_mode_val,
                     std::vector<uint64_t>& col_mode_cnt,
                     std::vector<int64_t>& pgm_keys, bool& pgm_usable,
                     const RgCells* cells,
                     std::vector<std::vector<ModeFrontEntry>>& mode_front);
double SchemeDecodeCostInternal(PaxChunk::Scheme s);
EncodedCol EncodeColumnAdaptive(slot_t col_idx, const Schema& sc,
                                std::span<const Row> rows,
                                const RgColumnProfile& prof,
                                const AdaptiveEnv& env,
                                const RgCells* cells = nullptr);

}  // namespace pax_detail

using namespace pax_detail;

inline bool IsSignedInt64PushdownColumn(const Schema& sc, slot_t column) {
  if (column >= sc.ColumnCount()) {
    return false;
  }
  const Column& c = sc.GetColumn(column);
  return c.Type() == ValueType::kInt64 && !c.IsUnsigned();
}

void OpDictWindowForValue(const char* region, uint32_t n, uint32_t param,
                          PaxChunk::CompareOp op, int64_t lit, uint64_t* lo,
                          uint64_t* span, bool* clamp_pass);

[[nodiscard]] bool TryAccumulateScaledSum(int64_t coefficient,
                                          platform::Int128 subtotal,
                                          platform::Int128* total);

}  // namespace tinylamb

#endif  // TINYLAMB_PAX_CHUNK_INTERNAL_HPP
