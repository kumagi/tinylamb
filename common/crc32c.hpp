/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_CRC32C_HPP
#define TINYLAMB_CRC32C_HPP

#include <array>
#include <cstddef>
#include <cstdint>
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

struct AdvanceMatrix {
  std::array<uint32_t, 32> col;
};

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
    out ^= m.col[static_cast<unsigned>(__builtin_ctz(r))];
    r &= r - 1;
  }
  return out;
}

// GF(2)-linear advance-by-2^i matrices so any lane length combines in O(1).
[[nodiscard]] inline const std::array<AdvanceMatrix, 64>& AdvancePowers() {
  static const std::array<AdvanceMatrix, 64> powers = [] {
    const uint8_t zero = 0;
    std::array<AdvanceMatrix, 64> p{};
    for (uint32_t j = 0; j < 32; ++j) {
      p[0].col[j] = Crc32CRawHardwareChained(1U << j, &zero, 1);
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

[[nodiscard]] inline uint32_t ApplyByteAdvance(const AdvanceByteTable& t,
                                               uint32_t r) {
  return t.byte_col[0][r & 0xffU] ^ t.byte_col[1][(r >> 8) & 0xffU] ^
         t.byte_col[2][(r >> 16) & 0xffU] ^ t.byte_col[3][r >> 24];
}

[[nodiscard]] inline const AdvanceByteTable& AdvanceByteTableFor(size_t bytes) {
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

[[gnu::target("sse4.2")]] [[nodiscard]] inline uint32_t Crc32CRawHardwareLanes(
    uint32_t crc, const uint8_t* p, size_t n) {
  const size_t lane = (n / 8) & ~size_t{7};
  if (lane == 0) {
    return Crc32CRawHardwareChained(crc, p, n);
  }
  std::array<uint32_t, 8> r{crc, 0, 0, 0, 0, 0, 0, 0};
#ifdef __x86_64__
  using Chunk = uint64_t;
#else
  using Chunk = uint32_t;
#endif
  for (size_t i = 0; i < lane; i += sizeof(Chunk)) {
    for (size_t l = 0; l < 8; ++l) {
      Chunk v = 0;
      std::memcpy(&v, p + (l * lane) + i, sizeof(Chunk));
      if constexpr (sizeof(Chunk) == 8) {
        r[l] = static_cast<uint32_t>(_mm_crc32_u64(r[l], v));
      } else {
        r[l] = _mm_crc32_u32(r[l], v);
      }
    }
  }
  const AdvanceByteTable& adv = AdvanceByteTableFor(lane);
  uint32_t out = r[0];
  for (size_t l = 1; l < 8; ++l) {
    out = ApplyByteAdvance(adv, out) ^ r[l];
  }
  return Crc32CRawHardwareChained(out, p + (8 * lane), n - (8 * lane));
}

[[gnu::target("sse4.2")]] [[nodiscard]] inline uint32_t Crc32CRawHardware(
    uint32_t crc, std::span<const uint8_t> data) {
  static const bool lanes_disabled =
      platform::EnvTruthy("TINYLAMB_DISABLE_CRC_LANES");
  if (data.size() >= 2048 && !lanes_disabled) {
    return Crc32CRawHardwareLanes(crc, data.data(), data.size());
  }
  return Crc32CRawHardwareChained(crc, data.data(), data.size());
}
#elif defined(__aarch64__)
[[gnu::target("+crc")]] [[nodiscard]] inline uint32_t Crc32CRawHardware(
    uint32_t crc, std::span<const uint8_t> data) {
  const uint8_t* p = data.data();
  const size_t n = data.size();
  size_t i = 0;
  for (; i + 8 <= n; i += 8) {
    uint64_t chunk = 0;
    std::memcpy(&chunk, p + i, sizeof(chunk));
    crc = __crc32cd(crc, chunk);
  }
  for (; i + 4 <= n; i += 4) {
    uint32_t chunk = 0;
    std::memcpy(&chunk, p + i, sizeof(chunk));
    crc = __crc32cw(crc, chunk);
  }
  for (; i < n; ++i) {
    crc = __crc32cb(crc, p[i]);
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

[[nodiscard]] inline uint32_t Crc32CExtend(uint32_t raw, const void* data,
                                           size_t length) {
  const std::span<const uint8_t> span(static_cast<const uint8_t*>(data),
                                      length);
  return detail::HasHardwareCrc32() ? detail::Crc32CRawHardware(raw, span)
                                    : detail::Crc32CRawSoftware(raw, span);
}

[[nodiscard]] inline uint32_t Crc32C(std::span<const uint8_t> data) {
  return Crc32CExtend(0xffffffffU, data.data(), data.size()) ^ 0xffffffffU;
}

[[nodiscard]] inline uint32_t Crc32C(const void* data, size_t length) {
  return Crc32C(
      std::span<const uint8_t>(static_cast<const uint8_t*>(data), length));
}

// PAX chunk checksum accumulator (unfinished register, no final xor).
class Crc32c final {
 public:
  void Update(const void* data, size_t len) {
    if (len > 0) {
      value_ = Crc32CExtend(value_, data, len);
    }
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
