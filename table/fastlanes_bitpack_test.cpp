/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/fastlanes_bitpack.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include "common/test_util.hpp"
#include "table/tlcs_compression.hpp"

namespace tinylamb {
namespace {

TEST(FastLanesBitpackTest, InvalidGatherDoesNotReadTile) {
  EXPECT_EQ(fastlanes::UnpackOneFromTile1024(nullptr, 0, 0), 0U);
  EXPECT_EQ(fastlanes::UnpackOneFromTile1024(nullptr, 64, 0), 0U);
  EXPECT_EQ(fastlanes::UnpackOneFromTile1024(nullptr, 65, 0), 0U);
  EXPECT_EQ(fastlanes::UnpackOneFromTile1024(nullptr, 1, fastlanes::kTileSize),
            0U);
  const std::array<uint8_t, 2> tiny = {0xFFU, 0xFFU};
  EXPECT_EQ(fastlanes::UnpackOneFromTile1024(tiny.data(), 65, 0), 0U);
  EXPECT_EQ(fastlanes::UnpackOneLeBits(nullptr, 8, 5, 0), 0U);
  EXPECT_EQ(fastlanes::UnpackOneLeBits(tiny.data(), tiny.size(), 0, 0), 0U);
  EXPECT_EQ(fastlanes::UnpackOneLeBits(tiny.data(), tiny.size(), 65, 0), 0U);
  EXPECT_EQ(fastlanes::UnpackOneLeBits(tiny.data(), tiny.size(), 9, 1), 0U);
}

TEST(FastLanesBitpackTest, AllBitWidths1To64SimdMatchesScalarAndGather) {
  auto rng = SeededTestRng<std::mt19937_64>(0xFA571A4E5ULL);
  std::array<uint64_t, fastlanes::kTileSize> deltas{};
  std::array<int64_t, fastlanes::kTileSize> simd_out{};
  std::array<int64_t, fastlanes::kTileSize> scalar_out{};

  for (unsigned bw = 1U; bw <= 64U; ++bw) {
    const uint64_t mask =
        (bw == 64U) ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1ULL);
    for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
      deltas[i] = (i == 0) ? 0ULL : ((i == 1) ? mask : (rng() & mask));
    }
    std::vector<uint8_t> packed(fastlanes::TileByteSize(bw), 0xA5U);
    fastlanes::PackTile1024U64(deltas.data(), bw, packed.data());

    if (bw == 32U || bw == 64U) {
      const size_t elem_bytes = bw / 8U;
      for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
        uint64_t le = 0;
        for (size_t b = 0; b < elem_bytes; ++b) {
          le |= static_cast<uint64_t>(packed[(i * elem_bytes) + b]) << (b * 8U);
        }
        ASSERT_EQ(le, deltas[i]) << "bw=" << bw << " i=" << i;
      }
    }

    for (const uint64_t base_u :
         {uint64_t{0}, static_cast<uint64_t>(int64_t{-1000000}),
          static_cast<uint64_t>(std::numeric_limits<int64_t>::min()),
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max())}) {
      for (const uint64_t stride :
           {uint64_t{0}, uint64_t{1}, uint64_t{7}, (uint64_t{1} << 33U) | 5U}) {
        fastlanes::UnpackTile1024ForI64(packed.data(), bw, base_u, stride,
                                        simd_out.data());
        fastlanes::UnpackTile1024ForI64Scalar(packed.data(), bw, base_u, stride,
                                              scalar_out.data());
        for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
          const auto expected =
              static_cast<int64_t>(base_u + (deltas[i] * stride));
          ASSERT_EQ(simd_out[i], expected)
              << "bw=" << bw << " base=" << base_u << " stride=" << stride
              << " i=" << i;
          ASSERT_EQ(scalar_out[i], expected)
              << "bw=" << bw << " base=" << base_u << " stride=" << stride
              << " i=" << i;
        }
      }
    }
    for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
      ASSERT_EQ(fastlanes::UnpackOneFromTile1024(packed.data(), bw, i),
                deltas[i])
          << "gather bw=" << bw << " i=" << i;
    }
  }
}

TEST(FastLanesBitpackTest, DispatchedUnpackHandlesInvalidWidthsAndUnaligned) {
  std::array<int64_t, fastlanes::kTileSize + 1U> simd_buf{};
  std::array<int64_t, fastlanes::kTileSize + 1U> scalar_buf{};
  simd_buf.fill(0x123456789ABCDEFLL);
  scalar_buf.fill(0x123456789ABCDEFLL);

  fastlanes::UnpackTile1024ForI64(nullptr, 0U, 99ULL, 1ULL, simd_buf.data());
  fastlanes::UnpackTile1024ForI64(nullptr, 65U, 99ULL, 1ULL, simd_buf.data());
  fastlanes::UnpackTile1024ForI64Scalar(nullptr, 0U, 99ULL, 1ULL,
                                        scalar_buf.data());
  fastlanes::UnpackTile1024ForI64Scalar(nullptr, 65U, 99ULL, 1ULL,
                                        scalar_buf.data());
  EXPECT_EQ(simd_buf, scalar_buf);

  std::array<uint64_t, fastlanes::kTileSize> deltas{};
  for (uint32_t bw : {1U, 7U, 13U, 31U, 32U, 33U, 49U, 63U, 64U}) {
    const uint64_t mask =
        (bw == 64U) ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1ULL);
    for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
      const uint64_t pat = (i % 4U == 0U)   ? 0ULL
                           : (i % 4U == 1U) ? 0x5555555555555555ULL
                           : (i % 4U == 2U) ? 0xAAAAAAAAAAAAAAAAULL
                                            : (uint64_t{1} << (i % bw));
      deltas[i] = pat & mask;
    }
    std::vector<uint8_t> packed(fastlanes::TileByteSize(bw) + 3U, 0xEEU);
    fastlanes::PackTile1024U64(deltas.data(), bw, packed.data() + 3U);

    fastlanes::UnpackTile1024ForI64(packed.data() + 3U, bw, 42ULL, 3ULL,
                                    simd_buf.data() + 1U);
    fastlanes::UnpackTile1024ForI64Scalar(packed.data() + 3U, bw, 42ULL, 3ULL,
                                          scalar_buf.data() + 1U);
    ASSERT_EQ(simd_buf, scalar_buf) << "bw=" << bw;
  }
}

TEST(FastLanesBitpackTest, SequentialLeBitsAllWidthsAndLengthsRoundTrip) {
  auto rng = SeededTestRng<std::mt19937_64>(0x1EB175ULL);
  constexpr std::array<uint32_t, 9> kCounts = {1U,  2U,    7U,    31U,  32U,
                                               33U, 1023U, 1024U, 1025U};
  std::vector<uint64_t> src;
  std::vector<uint8_t> packed;
  std::vector<int64_t> out;

  for (unsigned bw = 1U; bw <= 64U; ++bw) {
    const uint64_t mask =
        (bw == 64U) ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1ULL);
    for (const uint32_t n : kCounts) {
      src.resize(n);
      for (uint32_t i = 0; i < n; ++i) {
        src[i] = (i == 0) ? 0ULL : ((i + 1U == n) ? mask : (rng() & mask));
      }
      const size_t nbytes = fastlanes::PackedByteSize(n, bw);
      packed.assign(nbytes + 1U, 0xCCU);
      fastlanes::PackLeBitsU64(src.data(), n, bw, packed.data());
      ASSERT_EQ(packed[nbytes], 0xCCU) << "bw=" << bw << " n=" << n;

      const unsigned used_tail_bits =
          static_cast<unsigned>((static_cast<size_t>(n) * bw) & 7U);
      if (used_tail_bits != 0U) {
        const auto tail_mask = static_cast<uint8_t>(0xFFU << used_tail_bits);
        EXPECT_EQ(packed[nbytes - 1U] & tail_mask, 0U)
            << "bw=" << bw << " n=" << n;
      }

      std::vector<uint8_t> exact(
          packed.begin(), packed.begin() + static_cast<ptrdiff_t>(nbytes));
      out.resize(n);
      const uint64_t base_u =
          (bw == 64U)
              ? static_cast<uint64_t>(std::numeric_limits<int64_t>::min())
              : static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
      for (const uint64_t stride : {uint64_t{1}, uint64_t{5}}) {
        fastlanes::UnpackLeBitsForI64(exact.data(), n, bw, base_u, stride,
                                      out.data());
        for (uint32_t i = 0; i < n; ++i) {
          ASSERT_EQ(out[i], static_cast<int64_t>(base_u + (src[i] * stride)))
              << "bw=" << bw << " n=" << n << " stride=" << stride
              << " i=" << i;
        }
      }
      for (uint32_t i = 0; i < n; ++i) {
        ASSERT_EQ(fastlanes::UnpackOneLeBits(exact.data(), nbytes, bw, i),
                  src[i])
            << "bw=" << bw << " n=" << n << " i=" << i;
      }
    }
  }
}

TEST(FastLanesBitpackTest, TlcsRoundTripPartialAndMultiTileBlocks) {
  auto rng = SeededTestRng<std::mt19937_64>(42);
  for (uint32_t n : {16U, 63U, 1023U, 1024U, 1025U, 2048U, 3077U}) {
    std::vector<int64_t> vals(n);
    const int64_t base = -50000;
    int64_t mn = std::numeric_limits<int64_t>::max();
    int64_t mx = std::numeric_limits<int64_t>::min();
    for (uint32_t i = 0; i < n; ++i) {
      vals[i] = base + static_cast<int64_t>((rng() % 5000U) * 3U);
      mn = std::min(mn, vals[i]);
      mx = std::max(mx, vals[i]);
    }
    std::vector<uint8_t> encoded;
    ASSERT_TRUE(tlcs_compression::TryEncodeBitPackedFor(
        vals, nullptr, n, mn, mx, static_cast<uint64_t>(n) * 8U, &encoded))
        << "n=" << n;
    EXPECT_GE(encoded[0], 1U) << "n=" << n;
    EXPECT_LE(encoded[0], 63U) << "n=" << n;

    std::vector<int64_t> decoded(n, 0);
    ASSERT_TRUE(
        tlcs_compression::DecodeBitPackedFor(encoded, n, mn, decoded.data()))
        << "n=" << n;
    EXPECT_EQ(decoded, vals) << "n=" << n;

    // Verify O(1) GatherBitPackedFor across tile boundaries and tail.
    std::vector<uint32_t> probe_rows = {0, n / 2, n - 1};
    if (n > 1024U) {
      probe_rows.push_back(1023);
      probe_rows.push_back(1024);
    }
    std::vector<int64_t> gathered(probe_rows.size(), 0);
    ASSERT_TRUE(tlcs_compression::GatherBitPackedFor(encoded, n, mn, probe_rows,
                                                     gathered.data()));
    for (size_t i = 0; i < probe_rows.size(); ++i) {
      EXPECT_EQ(gathered[i], vals[probe_rows[i]])
          << "n=" << n << " row=" << probe_rows[i];
    }
  }
}

TEST(FastLanesBitpackTest, DecodeThroughputMicrobenchmark) {
  // 1M rows (~1000 tiles) at bw=13 bits (typical TPC-DS key/date width).
  constexpr uint32_t kRows = 1024U * 1024U;
  std::vector<int64_t> src(kRows);
  for (uint32_t i = 0; i < kRows; ++i) {
    src[i] = 2450000 + static_cast<int64_t>((i * 2654435761U) & 8191U);
  }
  const int64_t mn = 2450000;
  const int64_t mx = 2450000 + 8191;

  std::vector<uint8_t> fl_enc;
  ASSERT_TRUE(tlcs_compression::TryEncodeBitPackedFor(
      src, nullptr, kRows, mn, mx, static_cast<uint64_t>(kRows) * 8U, &fl_enc));
  ASSERT_EQ(fl_enc[0], 13U);

  std::vector<int64_t> dst(kRows, 0);
  ASSERT_TRUE(
      tlcs_compression::DecodeBitPackedFor(fl_enc, kRows, mn, dst.data()));
  ASSERT_EQ(dst, src);

  constexpr uint32_t kTiles = kRows / fastlanes::kTileSize;
  const size_t tb = fastlanes::TileByteSize(13U);
  const auto base_u = static_cast<uint64_t>(mn);
  auto decode_scalar = [&]() {
    for (uint32_t t = 0; t < kTiles; ++t) {
      fastlanes::UnpackTile1024ForI64Scalar(
          fl_enc.data() + 9U + (static_cast<size_t>(t) * tb), 13U, base_u, 1ULL,
          dst.data() + (static_cast<size_t>(t) * fastlanes::kTileSize));
    }
  };
  decode_scalar();
  ASSERT_EQ(dst, src);

  constexpr int kIters = 20;
  auto t0 = std::chrono::steady_clock::now();
  for (int it = 0; it < kIters; ++it) {
    ASSERT_TRUE(
        tlcs_compression::DecodeBitPackedFor(fl_enc, kRows, mn, dst.data()));
  }
  auto t1 = std::chrono::steady_clock::now();
  for (int it = 0; it < kIters; ++it) {
    decode_scalar();
  }
  auto t2 = std::chrono::steady_clock::now();

  const double fl_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count() / kIters;
  const double sc_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count() / kIters;
  const double fl_gbs = (static_cast<double>(kRows) * 8.0) / (fl_ms * 1e6);
  const double sc_gbs = (static_cast<double>(kRows) * 8.0) / (sc_ms * 1e6);
  std::cout << "[FastLanes Microbench 1M rows bw=13] FastLanes=" << fl_ms
            << "ms (" << fl_gbs << " GB/s) vs Scalar=" << sc_ms << "ms ("
            << sc_gbs << " GB/s)\n";
}

}  // namespace
}  // namespace tinylamb
