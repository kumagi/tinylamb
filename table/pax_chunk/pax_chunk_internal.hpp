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

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <iostream>
#include <limits>
#include <memory>
#include <ostream>
#include <queue>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "table/pax_chunk/pax_chunk.hpp"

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
#include "table/sorted_run/sorted_run.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

#ifndef TINYLAMB_PAX_CHUNK_INTERNAL_HPP
#define TINYLAMB_PAX_CHUNK_INTERNAL_HPP

namespace tinylamb {
namespace pax_detail {

// The big-endian append helpers below are two stores each; leaving them
// out of line cost one call per encoded field, which the encoder profile
// attributed to AppendI64 rather than to the scheme that was running.
#if defined(__GNUC__) || defined(__clang__)
#define TINYLAMB_ALWAYS_INLINE inline __attribute__((always_inline))
#else
#define TINYLAMB_ALWAYS_INLINE inline
#endif

// Grow `buf` by `n` bytes and return a writable pointer to the new tail.
// One capacity check for the whole append; the caller then stores its payload
// directly. The previous byte-at-a-time push_back loop paid vector's
// per-element bookkeeping (capacity load + _M_finish bump + placement-new)
// eight times per 8-byte field, which the encoder profile attributed to
// stl_vector.h push_back rather than to the encoder itself.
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
    // Small appends (the AppendBE* header writes, n a compile-time
    // constant): straight-line push_backs instead of resize(old + n) --
    // resize routes a memset PLT call for the 2-8 value-init bytes
    // (~190 ir per append on the encoder trial loops), and the caller
    // overwrites every byte anyway.
    for (size_t i = 0; i < n; ++i) {
      buf.push_back(static_cast<char>(0));
    }
  } else {
    // Bulk planes (AppendPackBits appends whole bit-planes): one memset
    // beats per-byte stores by orders of magnitude.
    buf.resize(new_size);
  }
  return buf.data() + old;
}

// Encode a 4-byte big-endian uint32 into the buffer.
TINYLAMB_ALWAYS_INLINE void AppendBE32(std::vector<char>& buf, uint32_t v) {
  const uint32_t be = htobe32(v);
  std::memcpy(BufTail(buf, sizeof(be)), &be, sizeof(be));
}

// Encode a 2-byte big-endian uint16.
TINYLAMB_ALWAYS_INLINE void AppendBE16(std::vector<char>& buf, uint16_t v) {
  const uint16_t be = htobe16(v);
  std::memcpy(BufTail(buf, sizeof(be)), &be, sizeof(be));
}

// Encode a 8-byte big-endian uint64.
TINYLAMB_ALWAYS_INLINE void AppendBE64(std::vector<char>& buf, uint64_t v) {
  const uint64_t be = htobe64(v);
  std::memcpy(BufTail(buf, sizeof(be)), &be, sizeof(be));
}

inline uint32_t ReadBE32(const char* p) {
  uint32_t v{};
  memcpy(&v, p, sizeof(uint32_t));
  return be32toh(v);
}

inline uint16_t ReadBE16(const char* p) {
  uint16_t v{};
  memcpy(&v, p, sizeof(uint16_t));
  return be16toh(v);
}

inline uint64_t ReadBE64(const char* p) {
  if (p == nullptr) {
    return 0;
  }
  uint64_t v{};
  memcpy(&v, p, sizeof(uint64_t));
  return be64toh(v);
}

// The caller has checked that width is at most eight and that the
// available bytes cover the offset.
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

inline int BitsNeeded(uint64_t maxv) {
  int w = 0;
  while (maxv != 0) {
    ++w;
    maxv >>= 1;
  }
  return w;
}

// Append the MSB-first bit stream of `vals` at `w` bits per value to `out`.
// Writing straight into the caller's region (instead of returning a fresh
// vector that the caller then copies in) removes one heap allocation and one
// full memcpy per packed region -- the adaptive selector packs a region for
// nearly every candidate on every row group of every column.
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
  // Same MSB-first bit stream as the old __int128 shift register, but the
  // accumulator lives in one u64 kept left-aligned so a full word flushes
  // with a single bswap store instead of one shift+mask store per byte.
  const uint64_t mask = width == 64 ? ~0ULL : ((1ULL << width) - 1);
  uint64_t acc = 0;  // `fill` bits of stream, MSB-aligned
  uint32_t fill = 0;
  char* base = BufTail(out, (total_bits / 8) + (total_bits % 8 != 0 ? 1 : 0));
  for (uint64_t value : vals) {
    const uint64_t v = value & mask;
    if (fill + width <= 64) {
      acc |= v << (64 - fill - width);
      fill += width;
      continue;
    }
    // Word boundary: fill the top `room` bits, flush 8 bytes, keep the
    // leftover bits of this value as the new left-aligned accumulator.
    const uint32_t room = 64 - fill;
    acc |= (room != 0 && room < width) ? (v >> (width - room)) : 0;
    const uint64_t be = htobe64(acc);
    std::memcpy(base, &be, sizeof(be));
    base += sizeof(be);
    const uint32_t rem = width - room;
    acc = (rem != 0) ? (v << (64 - rem)) : 0;
    fill = rem;
  }
  // Tail: up to 7 bits (or a whole w==64 word) left in the accumulator.
  const uint32_t tail_bytes = (fill + 7) / 8;
  for (uint32_t b = 0; b < tail_bytes; ++b) {
    *base++ =
        static_cast<char>(static_cast<uint8_t>((acc >> (56 - 8 * b)) & 0xFFU));
  }
}

inline uint64_t UnpackBitAt(const char* base, uint64_t bit_off, int w) {
  if (w <= 0) {
    return 0;
  }
  // Byte-window fast path: assemble only the bytes the value occupies
  // (never touching a byte the bit-at-a-time loop would not have read, so
  // tail regions stay safe) and extract with one shift. This sits on the
  // per-row BitWeave/DICT/Elias-Fano-low decode paths, where the old loop
  // issued one checked byte load per bit.
  if (w <= 57) {
    const uint64_t sh = bit_off & 7;
    const char* p = base + (bit_off >> 3);
    const uint64_t need = (sh + static_cast<uint64_t>(w) + 7) / 8;
    uint64_t window = 0;
    for (uint64_t i = 0; i < need; ++i) {
      window = (window << 8) | static_cast<uint8_t>(p[i]);
    }
    return (window >> (need * 8 - sh - static_cast<uint64_t>(w))) &
           ((static_cast<uint64_t>(1) << w) - 1);
  }
  uint64_t v = 0;
  for (int b = 0; b < w; ++b) {
    const uint64_t bit = bit_off + static_cast<uint64_t>(b);
    v = (v << 1) |
        static_cast<uint64_t>(
            (static_cast<uint8_t>(base[bit >> 3]) >> (7 - (bit & 7))) & 1);
  }
  return v;
}
constexpr uint32_t kDeltaCheckpointEvery = 128;
constexpr size_t kMaxModeKeys = 4096;
constexpr size_t kMaxIdxDistinct = 64;
// Splitmix64 finalizer shared by the profiler (bloom/HLL), the Xor cell
// builder, and every Xor reader (reimplemented in the WASM module; keep the
// constants in lockstep).
inline uint64_t XorMix64(uint64_t h) { return Fmix64(h); }
inline uint64_t XorHash64(int64_t v, uint32_t seed) {
  return XorMix64(static_cast<uint64_t>(v) +
                  (static_cast<uint64_t>(seed) * 0x9E3779B97F4A7C15ULL));
}
inline uint64_t XorRotL(uint64_t x, int r) {
  return (x << r) | (x >> (64 - r));
}

class FastMod64 {
 public:
  explicit FastMod64(uint64_t m)
      : divisor_(m), reciprocal_(m <= 1 ? 0 : (~0ULL / m)) {}
  uint32_t operator()(uint64_t n) const {
    if (divisor_ <= 1) {
      return 0;
    }
    const auto quotient = static_cast<uint64_t>(
        (static_cast<platform::UInt128>(reciprocal_) * n) >> 64);
    uint64_t remainder = n - (quotient * divisor_);
    if (remainder >= divisor_) {
      remainder -= divisor_;
    }
    return static_cast<uint32_t>(remainder);
  }

 private:
  uint64_t divisor_;
  uint64_t reciprocal_;
};
class FlatMapI64 {
 public:
  explicit FlatMapI64(size_t max_entries) : max_entries_(max_entries) {}
  ~FlatMapI64() = default;
  FlatMapI64(const FlatMapI64&) = delete;
  FlatMapI64& operator=(const FlatMapI64&) = delete;
  FlatMapI64(FlatMapI64&&) = default;
  FlatMapI64& operator=(FlatMapI64&&) = default;

  // Returns the stored value address, or nullptr when absent. Both key
  // signednesses are accepted (callers mix int64 values and uint64 bit
  // patterns); the cast is explicit so -Wsign-conversion stays quiet.
  uint64_t* Find(int64_t key) { return FindU(static_cast<uint64_t>(key)); }
  uint64_t* Find(uint64_t key) { return FindU(key); }
  [[nodiscard]] const uint64_t* Find(int64_t key) const {
    return FindU(static_cast<uint64_t>(key));
  }
  [[nodiscard]] const uint64_t* Find(uint64_t key) const { return FindU(key); }
  // Inserts key->val. Caller guarantees the key is absent (the encoder
  // pattern is Find() first); a violated contract overwrites one slot.
  void InsertNew(int64_t key, uint64_t val) {
    InsertNewU(static_cast<uint64_t>(key), val);
  }
  void InsertNew(uint64_t key, uint64_t val) { InsertNewU(key, val); }
  // One-probe counting upsert: returns the value slot for `key`, inserting
  // the key with value 0 when absent. Halves the hash work of the
  // Find()+InsertNew() pair on counters (FSST symbol mining, profile xor
  // sets). Grows the table at the 50% load factor, so unlike max_entries_
  // construction this path never saturates the probe space.
  uint64_t* UpsertSlot(uint64_t key) {
    if (used_.empty() || (count_ + 1) * 2 > used_.size()) {
      GrowForUpsert();
    }
    const size_t i = ProbeU(key);
    if (used_[i] == 0) {
      used_[i] = 1;
      slots_[i].key = key;
      slots_[i].val = 0;
      ++count_;
    }
    return &slots_[i].val;
  }
  // Prehashed variants: the caller already computed XorMix64(key) for its own
  // bookkeeping (the profile sweep feeds the same mix into the bloom bit, the
  // mode front and the HLL), so the map probe takes it instead of recomputing
  // the 2-multiply mix chain once or twice more per cell. `h` must be exactly
  // XorMix64(key); GrowForUpsert still rehashes with its own hashes.
  uint64_t* UpsertSlotPrehashed(uint64_t key, uint64_t h) {
    if (used_.empty() || (count_ + 1) * 2 > used_.size()) {
      GrowForUpsert();
    }
    const size_t i = ProbeUH(key, h);
    if (used_[i] == 0) {
      used_[i] = 1;
      slots_[i].key = key;
      slots_[i].val = 0;
      ++count_;
    }
    return &slots_[i].val;
  }
  uint64_t* FindPrehashed(uint64_t key, uint64_t h) {
    if (used_.empty()) {
      return nullptr;
    }
    const size_t i = ProbeUH(key, h);
    return used_[i] != 0 ? &slots_[i].val : nullptr;
  }
  [[nodiscard]] size_t size() const { return count_; }
  // Drop every entry but keep the slot storage. The row-group profiler reuses
  // one FlatMapI64 per (column, chunk) instead of reallocating a fresh table
  // for each of the ~row_count/1024 groups, so the per-build malloc/free and
  // zero-fill traffic (two 96 KiB tables per int64 column) disappears.
  void Reset() {
    count_ = 0;
    if (!used_.empty()) {
      std::memset(used_.data(), 0, used_.size());
    }
  }
  // Reset plus a capacity contract: after this, inserting up to max_entries
  // distinct keys cannot exceed the 50% load factor (the same guarantee the
  // (max_entries) constructor gives), while the slot storage is reused
  // across calls -- the per-attempt encoders stop paying a 32 KiB
  // allocation pair plus a used_-bitmap zero fill on every row group.
  void ResetFor(size_t max_entries) {
    count_ = 0;
    const size_t want = CapacityFor(max_entries);
    if (used_.size() < want) {
      slots_.resize(want);
      used_.assign(want, 0);
      return;
    }
    if (!used_.empty()) {
      std::memset(used_.data(), 0, used_.size());
    }
  }
  // Slots are materialised on the first insert: a map that is only ever
  // Find()-ed (or never used at all) costs no 64 KiB table.
  void EnsureSlots() {
    if (!used_.empty()) {
      return;
    }
    const size_t cap = CapacityFor(max_entries_);
    slots_.resize(cap);
    used_.assign(cap, 0);
  }
  template <class Fn>
  void ForEach(Fn&& fn) const {
    if (used_.empty()) {
      return;
    }
    // Forward once into a reference binding (a bind is not a move) and
    // invoke through it: calling std::forward<Fn>(fn) per iteration would
    // move an rvalue callable on the first slot and then use it again.
    auto&& fn_ref = std::forward<Fn>(fn);
    // Hoisted locals: the naive member walk re-loaded used_.data() and
    // used_.size() through `this` on EVERY iteration (the callback may
    // mutate a vector, so the compiler could not prove `this` stable), and
    // that two-load dependent chain was the hottest cycle block of the whole
    // chunk builder at 1024-distinct cells. Slots are visited in the same
    // ascending order as before, so every ForEach consumer sees the exact
    // same sequence.
    const uint8_t* const used = used_.data();
    const size_t n = used_.size();
    const Slot* const slots = slots_.data();
    for (size_t i = 0; i < n; ++i) {
      if (used[i] != 0) {
        fn_ref(slots[i].key, slots[i].val);
      }
    }
  }

 private:
  // 16-byte slot: the occupancy flag lives in a parallel byte array instead of
  // a third struct member, which padded the slot to 24 bytes and tripled the
  // bytes Reset() has to touch. `used_` is also what keeps the probe loop's
  // hot data (key) in one cache line.
  struct Slot {
    uint64_t key = 0;
    uint64_t val = 0;
  };
  uint64_t* FindU(uint64_t key) {
    if (used_.empty()) {
      return nullptr;
    }
    const size_t i = ProbeU(key);
    return used_[i] != 0 ? &slots_[i].val : nullptr;
  }
  [[nodiscard]] const uint64_t* FindU(uint64_t key) const {
    if (used_.empty()) {
      return nullptr;
    }
    const size_t i = ProbeU(key);
    return used_[i] != 0 ? &slots_[i].val : nullptr;
  }
  void InsertNewU(uint64_t key, uint64_t val) {
    EnsureSlots();
    const size_t i = ProbeU(key);
    used_[i] = 1;
    slots_[i].key = key;
    slots_[i].val = val;
    ++count_;
  }
  static size_t CapacityFor(size_t max_entries) {
    size_t cap = 16;
    while (cap < (max_entries + 1) * 2) {
      cap <<= 1;
    }
    return cap;
  }
  // Rehash into a table twice the size (fresh tables start at 1 Ki slots:
  // 16 KiB of hot data instead of the multi-megabyte worst-case sizing the
  // constructor's max_entries forces, which is what made big counting maps
  // cache-hostile). Frequencies are copied verbatim, so counters are exact.
  void GrowForUpsert() {
    const size_t next = used_.empty() ? CapacityFor(512) : used_.size() * 2;
    std::vector<Slot> ns(next);
    std::vector<uint8_t> nu(next, 0);
    const size_t mask = next - 1;
    for (size_t i = 0; i < used_.size(); ++i) {
      if (used_[i] == 0) {
        continue;
      }
      size_t j = XorMix64(slots_[i].key) & mask;
      while (nu[j] != 0) {
        j = (j + 1) & mask;
      }
      nu[j] = 1;
      ns[j] = slots_[i];
    }
    slots_ = std::move(ns);
    used_ = std::move(nu);
  }
  [[nodiscard]] size_t slots_size() const { return used_.size(); }
  size_t ProbeU(uint64_t key) {
    const uint8_t* used = used_.data();
    const Slot* base = slots_.data();
    const size_t mask = used_.size() - 1;
    size_t i = XorMix64(key) & mask;
    while (used[i] != 0 && base[i].key != key) {
      i = (i + 1) & mask;
    }
    return i;
  }
  // ProbeU with the caller's XorMix64(key) already in hand.
  size_t ProbeUH(uint64_t key, uint64_t h) {
    const uint8_t* used = used_.data();
    const Slot* base = slots_.data();
    const size_t mask = used_.size() - 1;
    size_t i = h & mask;
    while (used[i] != 0 && base[i].key != key) {
      i = (i + 1) & mask;
    }
    return i;
  }
  [[nodiscard]] size_t ProbeU(uint64_t key) const {
    const uint8_t* used = used_.data();
    const Slot* base = slots_.data();
    const size_t mask = used_.size() - 1;
    size_t i = XorMix64(key) & mask;
    while (used[i] != 0 && base[i].key != key) {
      i = (i + 1) & mask;
    }
    return i;
  }
  // Reuse slot capacity across row groups. Only occupied slots are inspected;
  // Reset clears the occupancy bytes without rewriting every key/value.
  std::vector<Slot> slots_;
  std::vector<uint8_t> used_;
  size_t max_entries_ = 0;
  size_t count_ = 0;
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
        buf.push_back((char)((acc >> (i * 8)) & 0xFF));
      }
      acc = 0;
      cnt = 0;
    }
  }
  void put(uint64_t v, int w) {
    for (int i = w - 1; i >= 0; --i) {
      put1((int)((v >> i) & 1));
    }
  }
  void finish() {
    // Pad to the next BYTE boundary (not 64): driving cnt to a full 64-bit
    // flush here would bloat every Gorilla stream that is not a multiple of
    // 64 bits by up to 7 bytes. Pad to 8-bit alignment instead so the
    // stream ends at the first byte boundary.
    while (cnt % 8 != 0) {
      put1(0);
    }
    // cnt is now a multiple of 8 in [0, 64): flush the remaining bytes
    // (MSB-first), not just full 64-bit groups.
    for (int k = cnt / 8; k >= 1; --k) {
      buf.push_back((char)((acc >> ((k - 1) * 8)) & 0xFF));
    }
    acc = 0;
    cnt = 0;
  }
};
struct BitReader {
  const char* p;
  // One past the last readable byte; nullptr keeps the legacy unbounded
  // behavior. Hostile streams (unvalidated regions) must not walk off the
  // end of the chunk buffer: reads past `end` yield 0 bits, which every
  // consumer decodes as benign data and the QMAX/width caps keep finite.
  const char* end{nullptr};
  uint64_t bitbuf{0};
  int bits{0};
  BitReader(const char* ptr, const char* e = nullptr) : p(ptr), end(e) {}
  int get1() {
    if (bits == 0) {
      if (p == nullptr || (end != nullptr && p >= end)) {
        return 0;
      }
      bitbuf = static_cast<uint8_t>(*p++);
      bits = 8;
    }
    int b = static_cast<int>((bitbuf >> (bits - 1)) & 1);
    --bits;
    return b;
  }
  uint64_t get(int w) {
    uint64_t v = 0;
    for (int i = 0; i < w; ++i) {
      v = (v << 1) | static_cast<uint64_t>(get1());
    }
    return v;
  }
};
struct WordBitReader {
  const uint8_t* p;
  const uint8_t* end;
  uint64_t bitpos{0};  // absolute bit offset of the next unconsumed stream bit
  WordBitReader() : p(nullptr), end(nullptr) {}
  WordBitReader(const char* base, const char* e)
      : p(reinterpret_cast<const uint8_t*>(base)),
        end(reinterpret_cast<const uint8_t*>(e)) {}
  __attribute__((always_inline)) uint64_t get(int w) {
    if (w <= 0) {
      return 0;
    }
    const uint64_t byte = bitpos >> 3;
    const int sh = static_cast<int>(bitpos & 7);
    // Fast path: the whole field fits in one aligned window fully inside
    // [p, end) -- the shape of every steady-state decode loop.
    if (__builtin_expect(static_cast<long>(sh + w <= 64 && p + byte + 8 <= end),
                         1) != 0) {
      uint64_t word{};
      std::memcpy(&word, p + byte, sizeof(word));
      const int drop = 64 - sh - w;
      bitpos += static_cast<unsigned>(w);
      return (be64toh(word) >> drop) &
             ((w >= 64) ? ~static_cast<uint64_t>(0)
                        : ((static_cast<uint64_t>(1) << w) - 1));
    }
    return get_slow(w);
  }
  // Byte-at-a-time fallback; returns the same values the historical
  // refill/serve loop returned, including end-of-stream truncation.
  uint64_t get_slow(int w) {
    uint64_t v = 0;
    while (w > 0) {
      const uint64_t byte = bitpos >> 3;
      if (p + byte >= end) {
        return v;  // zero bits past the physical end
      }
      const int avail = 8 - static_cast<int>(bitpos & 7);
      const int take = (w < avail) ? w : avail;
      v = (v << take) | ((static_cast<uint64_t>(p[byte]) >> (avail - take)) &
                         ((static_cast<uint64_t>(1) << take) - 1));
      bitpos += static_cast<unsigned>(take);
      w -= take;
    }
    return v;
  }
  int get1() {
    const uint64_t byte = bitpos >> 3;
    if (p + byte + 8 <= end) {
      uint64_t word{};
      std::memcpy(&word, p + byte, sizeof(word));
      const uint64_t v = (be64toh(word) >> (63 - (bitpos & 7))) & 1ULL;
      ++bitpos;
      return static_cast<int>(v);
    }
    return static_cast<int>(get_slow(1));
  }
};
struct CachedBitReader {
  const uint8_t* p{nullptr};
  uint64_t limit{0};
  uint64_t bytes{0};
  uint64_t pos{0};
  uint64_t cache_start{0};
  uint64_t cache_end{0};
  uint64_t cache{0};

  CachedBitReader(const char* base, uint64_t bits)
      : p(reinterpret_cast<const uint8_t*>(base)),
        limit(bits),
        bytes((bits + 7) / 8) {}

  __attribute__((always_inline)) bool refill() {
    const uint64_t byte = pos >> 3;
    if (byte >= bytes) {
      return false;
    }
    const uint64_t available = bytes - byte;
    uint64_t word = 0;
    const size_t load = available < 8 ? available : 8;
    std::memcpy(&word, p + byte, load);
    const int sh = static_cast<int>(pos & 7);
    cache = be64toh(word);
    cache_start = pos - static_cast<uint64_t>(sh);
    const uint64_t held = load * 8;
    const uint64_t remaining = limit - cache_start;
    cache_end = cache_start + (held < remaining ? held : remaining);
    return true;
  }

  __attribute__((always_inline)) uint64_t get(int w) {
    if (w <= 0) {
      return 0;
    }
    if (static_cast<uint64_t>(w) > limit - pos) {
      return 0;
    }
    if (pos + static_cast<uint64_t>(w) > cache_end) {
      if (!refill()) {
        return 0;
      }
      if (w > 64 - static_cast<int>(pos - cache_start)) {
        return get_slow(w);
      }
    }
    const int drop = 64 - static_cast<int>(pos - cache_start) - w;
    const uint64_t value = cache >> drop;
    pos += static_cast<uint64_t>(w);
    return w >= 64 ? value : value & ((static_cast<uint64_t>(1) << w) - 1);
  }

  uint64_t get_slow(int w) {
    uint64_t value = 0;
    while (w > 0) {
      const uint64_t byte = pos >> 3;
      if (byte >= bytes) {
        return value;
      }
      const int available = 8 - static_cast<int>(pos & 7);
      const int take = w < available ? w : available;
      value = (value << take) |
              ((static_cast<uint64_t>(p[byte]) >> (available - take)) &
               ((static_cast<uint64_t>(1) << take) - 1));
      pos += static_cast<uint64_t>(take);
      w -= take;
    }
    return value;
  }

  __attribute__((always_inline)) int get1() {
    if (pos >= limit) {
      return 0;
    }
    if (pos + 1 > cache_end && !refill()) {
      return 0;
    }
    const uint64_t value = cache >> (63 - static_cast<int>(pos - cache_start));
    ++pos;
    return static_cast<int>(value & 1U);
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
TINYLAMB_ALWAYS_INLINE void AppendI64(std::vector<char>& buf, int64_t v) {
  AppendBE64(buf, static_cast<uint64_t>(v));
}
struct RgColumnProfile {
  ValueType type = ValueType::kNull;
  bool is_i64 = false;
  bool is_double = false;
  bool mono = true;
  bool has_null = false;
  bool postings_big = false;
  // Key-column cell hygiene: false once a non-null, non-int64 cell appears
  // (the historical hash-index loop throws on such cells; the fused array
  // loop runs only while this stays true).
  bool typed_clean = true;
  // Encode domain (numeric columns): cell raw, null -> 0.
  std::vector<int64_t> vals;
  std::vector<uint64_t> ubits;
  int64_t emin = INT64_MAX, emax = INT64_MIN;
  FlatMapI64 distinct{PaxChunk::kRowGroupSize};
  // Null bitmap (all columns), MSB-first.
  std::vector<uint8_t> null_bmp;
  // Stats domain accumulators.
  uint64_t count = 0;
  int64_t sum = 0;
  // Set once `sum` left the int64 domain while serializing this row group:
  // `sum` itself then holds a wrapped value and every metadata fold built
  // from it must be refused instead of published (the row-level SUM path
  // raises "integer overflow in SUM").
  bool sum_overflow = false;
  int64_t mn = INT64_MAX, mx = INT64_MIN;
  uint64_t bloom = 0;
  uint64_t null_count = 0;
  int64_t cmin = INT64_MAX, cmax = INT64_MIN;
  std::array<uint8_t, 64> hll = {};
  // Inverted postings (int64 columns), CSR over the <= kMaxIdxDistinct key
  // set: row ids per key in one flat array with per-key offsets. The
  // historical per-key unordered_map paid a hash-bucket walk per CELL and a
  // node+vector pair per distinct key per row group; the CSR fills both from
  // one row sweep (counts already live in `xorset`).
  struct PostingsCsr {
    std::array<int64_t, kMaxIdxDistinct> keys = {};
    std::array<uint32_t, kMaxIdxDistinct + 1> offsets = {};
    std::vector<uint16_t> rows;
    size_t key_count = 0;
    void Clear() { key_count = 0; }
  };
  PostingsCsr postings;
  // Xor key set (int64 columns).
  FlatMapI64 xorset{PaxChunk::kRowGroupSize};

  // Restore the just-constructed state in place. BuildFromSortedRun keeps one
  // profile vector for the whole chunk and calls this per row group, so the
  // two flat hash tables and the value vectors are allocated once instead of
  // once per group.
  void Reset() {
    type = ValueType::kNull;
    is_i64 = false;
    is_double = false;
    // vals/ubits deliberately keep their storage AND size: the sweep sizes
    // them to the row-group width and rewrites every slot, so resize() after
    // the first group is a no-op instead of an 8 KiB zero-fill per column
    // per group (a fresh RG would otherwise re-zero through resize's
    // value-initialization on every group after the clear).
    emin = INT64_MAX;
    emax = INT64_MIN;
    mono = true;
    distinct.Reset();
    null_bmp.clear();
    has_null = false;
    count = 0;
    sum = 0;
    sum_overflow = false;
    mn = INT64_MAX;
    mx = INT64_MIN;
    bloom = 0;
    null_count = 0;
    cmin = INT64_MAX;
    cmax = INT64_MIN;
    hll.fill(0);
    // The inverted-index builder copies each postings run out into the
    // footer cell, so the key count must drop too: a stale key range from
    // the previous row group would publish a value this group never had.
    // rows keeps its capacity (rewritten in full by the next CSR pass).
    postings.Clear();
    postings_big = false;
    xorset.Reset();
    typed_clean = true;
  }
};
struct ModeFrontEntry {
  int64_t key = 0;
  uint64_t count = 0;   // authoritative total for `key` while cached
  uint64_t synced = 0;  // portion of `count` already reflected in the map
  uint64_t hash = 0;    // XorMix64(key): the eviction fold's probe reuses it
  uint32_t in_fm = 0;   // 0: the key was never inserted (map was at its cap)
};
constexpr size_t kModeFrontBits = 10;  // 1024 entries x 24B per column
constexpr size_t kModeFrontSize = size_t{1} << kModeFrontBits;
struct RgCells {
  std::vector<std::vector<uint64_t>> payload;  // [col][row] raw cell word
  std::vector<std::vector<uint8_t>> types;     // [col][row] ValueType byte
  size_t n = 0;  // live rows of the row group being built
};
struct AdaptiveEnv {
  bool force_plain;
  bool no_new_schemes;
  bool no_inv_idx;
  const char* forced_scheme;  // null when TINYLAMB_FORCE_SCHEME is unset
};
inline bool DictPassByteExpandable(uint32_t cw) {
  return cw == 1 || cw == 2 || cw == 4;
}
template <typename Fn>
void DictSelectedCodeFold(const char* region, uint32_t n, uint32_t cw,
                          uint16_t ncodes, const uint64_t* sel_bits, Fn emit) {
  if (DictPassByteExpandable(cw)) {
    // Generic (runtime per_byte) on purpose: see the note on
    // DictSelectedCodeHistogramRun for why the MIN/MAX fold is not
    // specialised the way the SUM histogram is.
    const uint32_t per_byte = 8U / cw;
    const uint32_t code_mask = (1U << cw) - 1U;
    const uint8_t* src = reinterpret_cast<const uint8_t*>(region) + 2;
    for (uint32_t base = 0; base < n; base += 64) {
      const uint32_t take = (n - base) < 64 ? (n - base) : 64;
      const uint64_t sel_word = sel_bits[base >> 6];
      for (uint32_t j = 0; j < take; ++j) {
        if (((sel_word >> j) & 1ULL) == 0) {
          continue;
        }
        // 64 is a multiple of every per_byte in {1,2,4,8}, so a full block
        // never straddles a byte. The final block may: the last byte is
        // shared by its few remaining codes, and the same shift expression
        // yields the partial final slice without reading past the region.
        const uint32_t byte = src[(base / per_byte) + (j / per_byte)];
        const uint32_t code =
            (byte >> (8U - cw * ((j % per_byte) + 1U))) & code_mask;
        emit(base + j, code < ncodes ? code : static_cast<uint32_t>(ncodes));
      }
    }
    return;
  }
  WordBitReader br(region + 2, region + 2 +
                                   static_cast<ptrdiff_t>(
                                       (static_cast<size_t>(n) * cw + 7) / 8));
  for (uint32_t base = 0; base < n; base += 64) {
    const uint32_t take = (n - base) < 64 ? (n - base) : 64;
    const uint64_t sel_word = sel_bits[base >> 6];
    for (uint32_t j = 0; j < take; ++j) {
      const auto code = static_cast<uint32_t>(br.get(static_cast<int>(cw)));
      if (((sel_word >> j) & 1ULL) == 0) {
        continue;
      }
      emit(base + j, code < ncodes ? code : static_cast<uint32_t>(ncodes));
    }
  }
}

template <uint32_t kPerByte>
inline void DictSelectedCodeHistogramRun(const uint8_t* src, uint32_t n,
                                         uint16_t ncodes,
                                         const uint64_t* sel_bits,
                                         uint64_t* freq) {
  constexpr uint32_t kCw = 8U / kPerByte;
  constexpr uint32_t kCodeMask = (1U << kCw) - 1U;
  for (uint32_t base = 0; base < n; base += 64) {
    const uint32_t take = (n - base) < 64 ? (n - base) : 64;
    const uint64_t sel_word = sel_bits[base >> 6];
    for (uint32_t j = 0; j < take; ++j) {
      if (((sel_word >> j) & 1ULL) == 0) {
        continue;
      }
      const uint32_t byte = src[(base + j) / kPerByte];
      const uint32_t code =
          (byte >> (8U - kCw * ((j % kPerByte) + 1U))) & kCodeMask;
      ++freq[code < ncodes ? code : static_cast<uint32_t>(ncodes)];
    }
  }
}

uint64_t EncodeZigZag64(uint64_t value);
uint64_t DecodeZigZag64(uint64_t value);
uint8_t ReverseByte(uint8_t value);
size_t CountRuns(const std::vector<int64_t>& vals);
uint64_t HistogramBin(int64_t v, int64_t mn, int64_t mx, uint64_t B);
double Chimp128Double(uint64_t bits);
uint64_t Chimp128Bits(double value);
uint64_t Chimp128CanonicalBits(double value);
bool ParseChimp128Region(const char* region, uint32_t n, uint32_t param,
                         const char* end, Chimp128Region* out);
bool DecodeChimp128Block(const Chimp128Block& block, uint64_t* output);
bool Chimp128MetadataMatches(const Chimp128Region& region);
double AlpFactorOf(int exp);
bool InnerSchemeOk(uint8_t s);
int64_t Int64AtPlain(const char* r, uint32_t /*unused*/, uint32_t /*unused*/,
                     uint32_t idx, const char* region_end);
int64_t Int64AtConst(const char* r, uint32_t /*unused*/, uint32_t /*unused*/,
                     uint32_t /*unused*/, const char* region_end);
int64_t Int64AtForBp(const char* r, uint32_t param, uint32_t /*unused*/,
                     uint32_t idx, const char* region_end);
int64_t Int64AtBitWeave(const char* r, uint32_t /*unused*/, uint32_t /*unused*/,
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

// The decode-and-fold pushdown kernels below treat a kInt64 column as a
// *signed* domain: raw cells are read back as int64 and accumulated in
// platform::Int128. A UINT64 column occupies those same cells as the bit-cast
// unsigned value, and its ground truth is unsigned (AggregateAccumulator sums
// in uint128 with an "uint64 overflow in SUM" error and orders MIN/MAX
// unsigned), so `2^63 + 5` would decode negative and silently invert zone-map
// pruning, kEq end-bounds and MIN/MAX. A kernel whose column this refuses must
// decline and let the caller fall back to the row path.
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

// Adds coefficient * subtotal if both the product and result fit in signed
// 128 bits. On overflow, returns false and leaves *total unchanged.
[[nodiscard]] bool TryAccumulateScaledSum(int64_t coefficient,
                                          platform::Int128 subtotal,
                                          platform::Int128* total);

}  // namespace tinylamb

#endif  // TINYLAMB_PAX_CHUNK_INTERNAL_HPP
