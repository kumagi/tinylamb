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

#ifndef TINYLAMB_CRC32C_HPP
#define TINYLAMB_CRC32C_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <span>
#include <vector>

#include "common/platform/process.hpp"

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#elif defined(__aarch64__)
#include <arm_acle.h>
#if defined(__linux__)
#include <asm/hwcap.h>
#include <sys/auxv.h>
#elif defined(__APPLE__)
#include <sys/sysctl.h>
#endif
#endif

namespace tinylamb {

namespace detail {

[[nodiscard]] inline const std::array<std::array<uint32_t, 256>, 8>&
Crc32CSlicingTables() noexcept {
  static const auto tables = [] {
    std::array<std::array<uint32_t, 256>, 8> t{};
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int bit = 0; bit < 8; ++bit) {
        c = (c >> 1) ^ (0x82f63b78U & (-(c & 1U)));
      }
      t[0][i] = c;
    }
    for (size_t slice = 1; slice < 8; ++slice) {
      for (uint32_t i = 0; i < 256; ++i) {
        const uint32_t prev = t[slice - 1][i];
        t[slice][i] = (prev >> 8) ^ t[0][prev & 0xffU];
      }
    }
    return t;
  }();
  return tables;
}

[[nodiscard]] inline uint32_t Crc32CRawSoftware(uint32_t crc,
                                                std::span<const uint8_t> data) {
  const auto& t = Crc32CSlicingTables();
  const uint8_t* p = data.data();
  size_t n = data.size();
  while (n >= 8) {
    crc = t[7][(crc ^ p[0]) & 0xffU] ^ t[6][((crc >> 8) ^ p[1]) & 0xffU] ^
          t[5][((crc >> 16) ^ p[2]) & 0xffU] ^
          t[4][((crc >> 24) ^ p[3]) & 0xffU] ^ t[3][p[4]] ^ t[2][p[5]] ^
          t[1][p[6]] ^ t[0][p[7]];
    p += 8;
    n -= 8;
  }
  while (n-- > 0) {
    crc = (crc >> 8) ^ t[0][(crc ^ *p++) & 0xffU];
  }
  return crc;
}

#if defined(__x86_64__) || defined(__i386__)
[[gnu::target("sse4.2")]] [[nodiscard]] uint32_t Crc32CRawHardware(
    uint32_t crc, std::span<const uint8_t> data);

// The crc32 register is GF(2)-linear in its input bits, so a register advanced
// by k zero bytes is a linear image: adv(r, k) = XOR over set bits j of r of
// adv(e_j, k). Columns are derived at runtime from the crc32 chain itself (no
// external constant tables), which keeps this provably equivalent to the
// chained instruction sequence.
struct AdvanceMatrix {
  std::array<uint32_t, 32> col;
};

// Chained (no lane dispatch) form; also the seed for the advance powers.
[[gnu::target("sse4.2")]] [[nodiscard]] inline uint32_t
Crc32CRawHardwareChained(uint32_t crc, const uint8_t* p, size_t n) {
  size_t i = 0;
#ifdef __x86_64__
  for (; i + 8 <= n; i += 8) {
    uint64_t chunk = 0;
    std::memcpy(&chunk, p + i, sizeof(chunk));
    crc = static_cast<uint32_t>(_mm_crc32_u64(crc, chunk));
  }
#endif
  for (; i + 4 <= n; i += 4) {
    uint32_t chunk = 0;
    std::memcpy(&chunk, p + i, sizeof(chunk));
    crc = _mm_crc32_u32(crc, chunk);
  }
  for (; i < n; ++i) {
    crc = _mm_crc32_u8(crc, p[i]);
  }
  return crc;
}

[[nodiscard]] inline uint32_t ApplyAdvanceMatrix(const AdvanceMatrix& m,
                                                 uint32_t r) {
  uint32_t out = 0;
  while (r != 0) {
    const auto j = static_cast<unsigned>(__builtin_ctz(r));
    out ^= m.col[j];
    r &= r - 1;
  }
  return out;
}

// Advance-by-k matrices as powers of two: adv(a + b) == adv(a) o adv(b), so
// P[i] = P[i-1] squared covers any k with at most popcount(k) applies and no
// per-size state (page checksum spans vary per page fill; a size-keyed cache
// rebuilt 32-chain CRCs per unseen span and stormed on diverse fills).
[[nodiscard]] inline const std::array<AdvanceMatrix, 64>& AdvancePowers() {
  static const std::array<AdvanceMatrix, 64> powers = [] {
    std::vector<uint8_t> one_zero(1, 0);
    std::array<AdvanceMatrix, 64> p{};
    for (uint32_t j = 0; j < 32; ++j) {
      p[0].col[j] =
          Crc32CRawHardwareChained(1U << j, one_zero.data(), one_zero.size());
    }
    for (size_t i = 1; i < p.size(); ++i) {
      for (uint32_t j = 0; j < 32; ++j) {
        p[i].col[j] = ApplyAdvanceMatrix(p[i - 1], p[i - 1].col[j]);
      }
    }
    return p;
  }();
  return powers;
}

// Byte-indexed expansion of a composed advance matrix: one 256-entry table
// per register byte turns ApplyAdvanceMatrix's popcount(reg) XOR chain into
// four loads and three XORs.  Built lazily per (composed) advance distance
// and kept in a 16-slot round-robin cache — page checksums reuse a
// fixed set of distances (32 KiB spans), so the cache hit rate is ~100%
// there; diverse record-sized spans rebuild an entry (a few thousand XORs)
// and fall back to the same behavior as the matrix walk.
struct AdvanceByteTable {
  size_t bytes{0};
  std::array<std::array<uint32_t, 256>, 4> byte_col{};
};

[[nodiscard]] inline AdvanceMatrix ComposeAdvanceMatrix(size_t bytes) {
  const auto& powers = AdvancePowers();
  AdvanceMatrix composed{};
  bool first = true;
  while (bytes != 0) {
    const AdvanceMatrix& m =
        powers[static_cast<size_t>(__builtin_ctzll(bytes))];
    if (first) {
      composed = m;
      first = false;
    } else {
      AdvanceMatrix next{};
      for (uint32_t j = 0; j < 32; ++j) {
        next.col[j] = ApplyAdvanceMatrix(composed, m.col[j]);
      }
      composed = next;
    }
    bytes &= bytes - 1;
  }
  return composed;
}

[[nodiscard]] inline uint32_t ApplyByteAdvance(const AdvanceByteTable& table,
                                               uint32_t r) {
  return table.byte_col[0][r & 0xffU] ^ table.byte_col[1][(r >> 8) & 0xffU] ^
         table.byte_col[2][(r >> 16) & 0xffU] ^ table.byte_col[3][r >> 24];
}

[[nodiscard]] inline const AdvanceByteTable& AdvanceByteTableFor(size_t bytes) {
  // 16 slots: an 8-lane page CRC reuses one distance across 8 lanes, so a
  // 4-slot cache would thrash on every invocation.
  static thread_local std::array<AdvanceByteTable, 16> slots{};
  static thread_local size_t next = 0;
  for (const AdvanceByteTable& slot : slots) {
    if (slot.bytes == bytes) {
      return slot;
    }
  }
  AdvanceByteTable& slot = slots[next];
  next = (next + 1) & 15U;
  const AdvanceMatrix composed = ComposeAdvanceMatrix(bytes);
  for (size_t b = 0; b < 4; ++b) {
    // byte_col[b][v] = XOR of composed.col[b*8+bit] over the set bits of v:
    // build it incrementally from v & (v-1) (drop lowest set bit).
    slot.byte_col[b][0] = 0;
    for (uint32_t v = 1; v < 256; ++v) {
      const auto low = static_cast<unsigned>(__builtin_ctz(v));
      slot.byte_col[b][v] =
          slot.byte_col[b][v & (v - 1)] ^ composed.col[(b * 8) + low];
    }
  }
  slot.bytes = bytes;
  return slot;
}

// Combining independent register states of consecutive slices (linearity):
// R(A || B, s) == adv(R(A, s), 8|B|) ^ R(B, 0), and R(M, s) ==
// R(M, 0) ^ adv(s, 8|M|). Running eight crc32 chains over disjoint slices
// hides the 3-cycle latency of the crc32 instruction and lifts throughput
// on page-sized buffers (the crc32_u64 retire slot saturates four chains).
[[gnu::target("sse4.2")]] [[nodiscard]] inline uint32_t Crc32CRawHardwareLanes(
    uint32_t crc, const uint8_t* p, size_t n) {
  const size_t lane = (n / 8) & ~size_t(7);
  if (lane == 0) {
    return Crc32CRawHardware(crc, std::span<const uint8_t>(p, n));
  }
  const uint8_t* p0 = p;
  const uint8_t* p1 = p0 + lane;
  const uint8_t* p2 = p1 + lane;
  const uint8_t* p3 = p2 + lane;
  const uint8_t* p4 = p3 + lane;
  const uint8_t* p5 = p4 + lane;
  const uint8_t* p6 = p5 + lane;
  const uint8_t* p7 = p6 + lane;
  uint32_t r0 = crc;
  uint32_t r1 = 0;
  uint32_t r2 = 0;
  uint32_t r3 = 0;
  uint32_t r4 = 0;
  uint32_t r5 = 0;
  uint32_t r6 = 0;
  uint32_t r7 = 0;
#ifdef __x86_64__
  for (size_t i = 0; i < lane; i += 8) {
    uint64_t v0 = 0;
    uint64_t v1 = 0;
    uint64_t v2 = 0;
    uint64_t v3 = 0;
    uint64_t v4 = 0;
    uint64_t v5 = 0;
    uint64_t v6 = 0;
    uint64_t v7 = 0;
    std::memcpy(&v0, p0 + i, 8);
    std::memcpy(&v1, p1 + i, 8);
    std::memcpy(&v2, p2 + i, 8);
    std::memcpy(&v3, p3 + i, 8);
    std::memcpy(&v4, p4 + i, 8);
    std::memcpy(&v5, p5 + i, 8);
    std::memcpy(&v6, p6 + i, 8);
    std::memcpy(&v7, p7 + i, 8);
    r0 = static_cast<uint32_t>(_mm_crc32_u64(r0, v0));
    r1 = static_cast<uint32_t>(_mm_crc32_u64(r1, v1));
    r2 = static_cast<uint32_t>(_mm_crc32_u64(r2, v2));
    r3 = static_cast<uint32_t>(_mm_crc32_u64(r3, v3));
    r4 = static_cast<uint32_t>(_mm_crc32_u64(r4, v4));
    r5 = static_cast<uint32_t>(_mm_crc32_u64(r5, v5));
    r6 = static_cast<uint32_t>(_mm_crc32_u64(r6, v6));
    r7 = static_cast<uint32_t>(_mm_crc32_u64(r7, v7));
  }
#else
  for (size_t i = 0; i < lane; i += 4) {
    uint32_t v0 = 0;
    uint32_t v1 = 0;
    uint32_t v2 = 0;
    uint32_t v3 = 0;
    uint32_t v4 = 0;
    uint32_t v5 = 0;
    uint32_t v6 = 0;
    uint32_t v7 = 0;
    std::memcpy(&v0, p0 + i, 4);
    std::memcpy(&v1, p1 + i, 4);
    std::memcpy(&v2, p2 + i, 4);
    std::memcpy(&v3, p3 + i, 4);
    std::memcpy(&v4, p4 + i, 4);
    std::memcpy(&v5, p5 + i, 4);
    std::memcpy(&v6, p6 + i, 4);
    std::memcpy(&v7, p7 + i, 4);
    r0 = _mm_crc32_u32(r0, v0);
    r1 = _mm_crc32_u32(r1, v1);
    r2 = _mm_crc32_u32(r2, v2);
    r3 = _mm_crc32_u32(r3, v3);
    r4 = _mm_crc32_u32(r4, v4);
    r5 = _mm_crc32_u32(r5, v5);
    r6 = _mm_crc32_u32(r6, v6);
    r7 = _mm_crc32_u32(r7, v7);
  }
#endif
  // Fold all 8 equal-length lanes sequentially using one advance table for
  // `lane` bytes, so 64 consecutive sizes share a single cache entry instead of
  // thrashing 8 slots per distinct buffer length.
  const AdvanceByteTable& adv = AdvanceByteTableFor(lane);
  uint32_t out = ApplyByteAdvance(adv, r0) ^ r1;
  out = ApplyByteAdvance(adv, out) ^ r2;
  out = ApplyByteAdvance(adv, out) ^ r3;
  out = ApplyByteAdvance(adv, out) ^ r4;
  out = ApplyByteAdvance(adv, out) ^ r5;
  out = ApplyByteAdvance(adv, out) ^ r6;
  out = ApplyByteAdvance(adv, out) ^ r7;
  const size_t covered = 8 * lane;
  return Crc32CRawHardwareChained(out, p + covered, n - covered);
}

// Castagnoli CRC-32C (reflected poly 0x82F63B78) via the SSE4.2 crc32
// instructions. The crc32 u64/u32 instructions use the same reflected CRC-32C
// polynomial and bit order, so feeding them 0xffffffff and NOT-xoring the
// result is exactly equivalent to the software loop above. The target
// attribute lets this compile in translation units built without -msse4.2;
// the compiler will not inline a target mismatch, but a static call is still
// far cheaper than the 32k+ cycle bit loop for a 32 KiB page.
[[gnu::target("sse4.2")]] [[nodiscard]] inline uint32_t Crc32CRawHardware(
    uint32_t crc, std::span<const uint8_t> data) {
  // A/B hatch: presence of TINYLAMB_DISABLE_CRC_LANES (any value, even =0)
  // restores the plain chained loop.
  static const bool lanes_disabled =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_CRC_LANES") != nullptr;
  // Below 2 KiB, direct chained _mm_crc32_u64 avoids table-build thrashing on
  // diverse row/WAL record sizes while remaining sub-microsecond.
  if (data.size() >= 2048 && !lanes_disabled) {
    return Crc32CRawHardwareLanes(crc, data.data(), data.size());
  }
  const uint8_t* p = data.data();
  const uint8_t* const end = data.data() + data.size();
#ifdef __x86_64__
  // Process 8-byte chunks first (unaligned is fine; crc32 doesn't require
  // alignment).
  while (reinterpret_cast<uintptr_t>(p) + 8 <=
         reinterpret_cast<uintptr_t>(end)) {
    uint64_t chunk = 0;
    __builtin_memcpy(&chunk, p, sizeof(chunk));
    crc = static_cast<uint32_t>(_mm_crc32_u64(crc, chunk));
    p += 8;
  }
#endif
  // Tail: 4-byte then 1-byte steps.
  while (reinterpret_cast<uintptr_t>(p) + 4 <=
         reinterpret_cast<uintptr_t>(end)) {
    uint32_t chunk = 0;
    __builtin_memcpy(&chunk, p, sizeof(chunk));
    crc = _mm_crc32_u32(crc, chunk);
    p += 4;
  }
  while (p < end) {
    crc = _mm_crc32_u8(crc, *p);
    ++p;
  }
  return crc;
}
#elif defined(__aarch64__)
[[gnu::target("+crc")]] [[nodiscard]] inline uint32_t Crc32CRawHardware(
    uint32_t crc, std::span<const uint8_t> data) {
  const uint8_t* p = data.data();
  const uint8_t* const end = data.data() + data.size();
  while (reinterpret_cast<uintptr_t>(p) + 8 <=
         reinterpret_cast<uintptr_t>(end)) {
    uint64_t chunk = 0;
    __builtin_memcpy(&chunk, p, sizeof(chunk));
    crc = __crc32cd(crc, chunk);
    p += 8;
  }
  while (reinterpret_cast<uintptr_t>(p) + 4 <=
         reinterpret_cast<uintptr_t>(end)) {
    uint32_t chunk = 0;
    __builtin_memcpy(&chunk, p, sizeof(chunk));
    crc = __crc32cw(crc, chunk);
    p += 4;
  }
  while (p < end) {
    crc = __crc32cb(crc, *p);
    ++p;
  }
  return crc;
}
#else
[[nodiscard]] inline uint32_t Crc32CRawHardware(uint32_t crc,
                                                std::span<const uint8_t> data) {
  return Crc32CRawSoftware(crc, data);
}
#endif

[[nodiscard]] inline bool HasHardwareCrc32() noexcept {
#if defined(__x86_64__) || defined(__i386__)
#if defined(__GNUC__) || defined(__clang__)
  static const bool supported = __builtin_cpu_supports("sse4.2");
  return supported;
#else
  return true;
#endif
#elif defined(__aarch64__) && defined(__linux__) && defined(HWCAP_CRC32)
  static const bool supported = (getauxval(AT_HWCAP) & HWCAP_CRC32) != 0;
  return supported;
#elif defined(__aarch64__) && defined(__APPLE__)
  static const bool supported = [] {
#if defined(__ARM_FEATURE_CRC32)
    return true;
#else
    int val = 0;
    size_t size = sizeof(val);
    return sysctlbyname("hw.optional.armv8_crc32", &val, &size, nullptr, 0) ==
               0 &&
           val != 0;
#endif
  }();
  return supported;
#else
  return false;
#endif
}

}  // namespace detail

// Castagnoli CRC-32C (reflected poly 0x82F63B78). Uses the hardware crc32
// instruction on x86-64 (SSE4.2) with a software bit-by-bit fallback.
// Known vector: Crc32C("123456789") == 0xe3069283.

[[nodiscard]] inline uint32_t Crc32C(std::span<const uint8_t> data) {
  const uint32_t raw = detail::HasHardwareCrc32()
                           ? detail::Crc32CRawHardware(0xffffffffU, data)
                           : detail::Crc32CRawSoftware(0xffffffffU, data);
  return raw ^ 0xffffffffU;
}

[[nodiscard]] inline uint32_t Crc32C(const void* data, size_t length) {
  return Crc32C(
      std::span<const uint8_t>(static_cast<const uint8_t*>(data), length));
}

// Incremental form: continue an unfinished computation. `raw` is the state
// before the final xor; begin with 0xffffffffu and finalize with
// `raw ^ 0xffffffffu`.
[[nodiscard]] inline uint32_t Crc32CExtend(uint32_t raw, const void* data,
                                           size_t length) {
  const std::span<const uint8_t> span(static_cast<const uint8_t*>(data),
                                      length);
  return detail::HasHardwareCrc32() ? detail::Crc32CRawHardware(raw, span)
                                    : detail::Crc32CRawSoftware(raw, span);
}

// PAX chunk checksum accumulator. Finalize/Crc32cOf intentionally
// return the unfinished register (initial 0xffffffff, no final xor), unlike
// Crc32C above. This convention is part of the PAX chunk wire format.
class Crc32c final {
 public:
  Crc32c() = default;

  void Update(const void* data, size_t len) {
    // No bytes means the register is still the unfinished 0xffffffff seed.
    // Skipping the extend keeps Crc32cOf(empty) == 0xffffffff per the PAX
    // wire-format convention.
    if (len == 0) {
      return;
    }
    value_ = Crc32CExtend(value_, data, len);
  }
  [[nodiscard]] uint32_t Finalize() const { return value_; }

 private:
  uint32_t value_{0xFFFFFFFFU};
};

[[nodiscard]] inline uint32_t Crc32cOf(const void* data, size_t len) {
  Crc32c c;
  c.Update(data, len);
  return c.Finalize();
}

[[nodiscard]] inline uint32_t Crc32cOf(const std::vector<char>& v) {
  return Crc32cOf(v.data(), v.size());
}

}  // namespace tinylamb

#endif  // TINYLAMB_CRC32C_HPP
