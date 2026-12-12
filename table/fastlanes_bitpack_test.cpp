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

#include "common/platform/process.hpp"
#include "table/tlcs_compression.hpp"

namespace tinylamb {
namespace {

class ScopedDisableFastLanes {
 public:
  ScopedDisableFastLanes() {
    const char* prev =
        ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_FASTLANES");
    if (prev != nullptr) {
      had_prev_ = true;
      prev_ = prev;
    }
    ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_FASTLANES", "1", 1);
  }
  ~ScopedDisableFastLanes() {
    if (had_prev_) {
      ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_FASTLANES", prev_.c_str(),
                                   1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_FASTLANES");
    }
  }

 private:
  bool had_prev_{false};
  std::string prev_;
};

TEST(FastLanesBitpackTest, InvalidGatherDoesNotReadTile) {
  EXPECT_EQ(fastlanes::UnpackOneFromTile1024(nullptr, 0, 0), 0U);
  EXPECT_EQ(fastlanes::UnpackOneFromTile1024(nullptr, 64, 0), 0U);
  EXPECT_EQ(fastlanes::UnpackOneFromTile1024(nullptr, 1, fastlanes::kTileSize),
            0U);
}

TEST(FastLanesBitpackTest, AllBitWidths1To63NeonMatchesScalarAndGather) {
  std::mt19937_64 rng(0xFA571A4E5ULL);
  std::array<uint64_t, fastlanes::kTileSize> deltas{};
  std::array<int64_t, fastlanes::kTileSize> neon_out{};
  std::array<int64_t, fastlanes::kTileSize> scalar_out{};

  for (unsigned bw = 1U; bw <= 63U; ++bw) {
    const uint64_t mask = (uint64_t{1} << bw) - 1ULL;
    for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
      deltas[i] = (i == 0) ? 0ULL
                           : ((i == 1) ? mask : (rng() & mask));
    }
    std::vector<uint8_t> packed(fastlanes::TileByteSize(bw), 0);
    fastlanes::PackTile1024U64(deltas.data(), bw, packed.data());

    // Test both unit stride and non-unit stride with negative signed base.
    for (const uint64_t stride : {uint64_t{1}, uint64_t{7}}) {
      const uint64_t base_u = static_cast<uint64_t>(int64_t{-1000000});
      fastlanes::UnpackTile1024ForI64(packed.data(), bw, base_u, stride,
                                      neon_out.data());
      fastlanes::UnpackTile1024ForI64Scalar(packed.data(), bw, base_u, stride,
                                            scalar_out.data());
      for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
        const auto expected =
            static_cast<int64_t>(base_u + deltas[i] * stride);
        ASSERT_EQ(neon_out[i], expected) << "bw=" << bw << " stride=" << stride
                                         << " i=" << i;
        ASSERT_EQ(scalar_out[i], expected)
            << "bw=" << bw << " stride=" << stride << " i=" << i;
        ASSERT_EQ(fastlanes::UnpackOneFromTile1024(packed.data(), bw, i),
                  deltas[i])
            << "gather bw=" << bw << " i=" << i;
      }
    }
  }
}

TEST(FastLanesBitpackTest, TlcsRoundTripPartialAndMultiTileBlocks) {
  std::mt19937_64 rng(42);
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
    if (n >= fastlanes::kTileSize) {
      EXPECT_NE(encoded[0] & fastlanes::kHeaderFastLanesFlag, 0U)
          << "Expected FastLanes flag for n=" << n;
    }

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
    ASSERT_TRUE(tlcs_compression::GatherBitPackedFor(
        encoded, n, mn, probe_rows, gathered.data()));
    for (size_t i = 0; i < probe_rows.size(); ++i) {
      EXPECT_EQ(gathered[i], vals[probe_rows[i]])
          << "n=" << n << " row=" << probe_rows[i];
    }
  }
}

TEST(FastLanesBitpackTest, SimdRangeFilterMatchesScalar) {
  std::mt19937_64 rng(777);
  std::array<uint64_t, fastlanes::kTileSize> deltas{};
  for (unsigned bw : {1U, 5U, 11U, 13U, 16U, 21U, 32U}) {
    const uint64_t mask = (bw == 32U) ? 0xFFFFFFFFULL : ((1ULL << bw) - 1ULL);
    for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
      deltas[i] = rng() & mask;
    }
    std::vector<uint8_t> packed(fastlanes::TileByteSize(bw), 0);
    fastlanes::PackTile1024U64(deltas.data(), bw, packed.data());

    const auto ulo = static_cast<uint32_t>(mask / 4U);
    const auto uhi = static_cast<uint32_t>((mask * 3U) / 4U);
    std::array<uint32_t, fastlanes::kTileSize> out_rows{};
    const size_t got_n = fastlanes::FilterRangeTile1024U32(
        packed.data(), bw, ulo, uhi, 10000U, out_rows.data());

    std::vector<uint32_t> expected;
    for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
      if (deltas[i] >= ulo && deltas[i] <= uhi) {
        expected.push_back(10000U + i);
      }
    }
    ASSERT_EQ(got_n, expected.size()) << "bw=" << bw;
    for (size_t i = 0; i < got_n; ++i) {
      EXPECT_EQ(out_rows[i], expected[i]) << "bw=" << bw << " i=" << i;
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

  std::vector<uint8_t> legacy_enc;
  {
    ScopedDisableFastLanes disable;
    ASSERT_TRUE(tlcs_compression::TryEncodeBitPackedFor(
        src, nullptr, kRows, mn, mx, static_cast<uint64_t>(kRows) * 8U,
        &legacy_enc));
  }
  EXPECT_EQ(fl_enc.size(), legacy_enc.size());

  std::vector<int64_t> dst(kRows, 0);
  // Warmup
  ASSERT_TRUE(tlcs_compression::DecodeBitPackedFor(fl_enc, kRows, mn, dst.data()));
  ASSERT_EQ(dst, src);
  ASSERT_TRUE(
      tlcs_compression::DecodeBitPackedFor(legacy_enc, kRows, mn, dst.data()));
  ASSERT_EQ(dst, src);

  constexpr int kIters = 20;
  auto t0 = std::chrono::steady_clock::now();
  for (int it = 0; it < kIters; ++it) {
    ASSERT_TRUE(
        tlcs_compression::DecodeBitPackedFor(fl_enc, kRows, mn, dst.data()));
  }
  auto t1 = std::chrono::steady_clock::now();
  for (int it = 0; it < kIters; ++it) {
    ASSERT_TRUE(
        tlcs_compression::DecodeBitPackedFor(legacy_enc, kRows, mn, dst.data()));
  }
  auto t2 = std::chrono::steady_clock::now();

  const double fl_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count() / kIters;
  const double leg_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count() / kIters;
  const double fl_gbs = (static_cast<double>(kRows) * 8.0) / (fl_ms * 1e6);
  const double leg_gbs = (static_cast<double>(kRows) * 8.0) / (leg_ms * 1e6);
  std::cout << "[FastLanes Microbench 1M rows bw=13] FastLanes NEON=" << fl_ms
            << "ms (" << fl_gbs << " GB/s) vs Legacy Scalar=" << leg_ms
            << "ms (" << leg_gbs << " GB/s) -> " << (leg_ms / fl_ms)
            << "x speedup\n";
}

}  // namespace
}  // namespace tinylamb
