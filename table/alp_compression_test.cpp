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

#include "table/alp_compression.hpp"

#include <gtest/gtest.h>

#ifdef TINYLAMB_HAS_ZSTD
#include <zstd.h>
#endif

#include <bit>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <numbers>
#include <random>
#include <vector>

namespace tinylamb::alp {
namespace {

void VerifyBitExact(const std::vector<double>& expected,
                    const std::vector<double>& actual) {
  ASSERT_EQ(actual.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    ASSERT_EQ(std::bit_cast<uint64_t>(actual[i]),
              std::bit_cast<uint64_t>(expected[i]))
        << "Mismatch at index " << i;
  }
}

TEST(AlpCompressionTest, BitExactEdgeCasesAndFallback) {
  std::vector<double> vals;
  vals.reserve(2500);
  for (int i = 0; i < 2048; ++i) {
    vals.push_back(static_cast<double>((i % 500) - 250) / 100.0);
  }
  // Inject IEEE-754 corner cases: -0.0, +0.0, NaN, +Inf, -Inf, subnormal.
  vals[0] = -0.0;
  vals[1] = +0.0;
  vals[2] = std::numeric_limits<double>::quiet_NaN();
  vals[3] = std::numeric_limits<double>::infinity();
  vals[4] = -std::numeric_limits<double>::infinity();
  vals[5] = std::numeric_limits<double>::denorm_min();
  vals[6] = std::numbers::pi;

  // Add a partial tail tile (< 1024).
  for (int i = 0; i < 333; ++i) {
    vals.push_back(static_cast<double>(i) * 0.25);
  }

  std::vector<uint8_t> compressed;
  const EncodeStats stats = EncodeDoubles(vals, &compressed);
  EXPECT_LT(stats.compressed_bytes, stats.raw_bytes / 3);
  EXPECT_GE(stats.alp_tiles, 3U);

  std::vector<double> decoded;
  ASSERT_TRUE(DecodeDoubles(compressed, &decoded));
  VerifyBitExact(vals, decoded);

  // Random incompressible doubles should fall back cleanly and remain bit-exact.

  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(99);
  std::vector<double> random_vals(2048);
  for (double& v : random_vals) {
    v = std::bit_cast<double>(rng());
  }
  std::vector<uint8_t> rand_comp;
  const EncodeStats rand_stats = EncodeDoubles(random_vals, &rand_comp);
  EXPECT_EQ(rand_stats.raw_tiles, 2U);
  std::vector<double> rand_dec;
  ASSERT_TRUE(DecodeDoubles(rand_comp, &rand_dec));
  VerifyBitExact(random_vals, rand_dec);
}

TEST(AlpCompressionTest, MicrobenchmarkCompressionRatioAndDecodeSpeed) {
  constexpr size_t kNumValues = 262144;  // 2 MiB raw doubles (256 tiles)
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20250601ULL);

  struct Dataset {
    const char* name;
    std::vector<double> data;
  };

  std::vector<Dataset> datasets;

  // 1. TPC-H l_extendedprice-like 2-decimal currency values.
  {
    std::vector<double> d(kNumValues);
    for (size_t i = 0; i < kNumValues; ++i) {
      d[i] = static_cast<double>(10000 + (rng() % 9000000)) / 100.0;
    }
    datasets.push_back({"tpch_price_2dec", std::move(d)});
  }
  // 2. TPC-H l_discount / l_tax-like 2-decimal small rates (0.00..0.10).
  {
    std::vector<double> d(kNumValues);
    for (size_t i = 0; i < kNumValues; ++i) {
      d[i] = static_cast<double>(rng() % 11) / 100.0;
    }
    datasets.push_back({"tpch_discount", std::move(d)});
  }
  // 3. Sensor telemetry (3-decimal readings + 1% NaN/outlier exceptions).
  {
    std::vector<double> d(kNumValues);
    for (size_t i = 0; i < kNumValues; ++i) {
      if ((rng() % 100) == 0) {
        d[i] = std::numeric_limits<double>::quiet_NaN();
      } else {
        d[i] = 20.0 + (static_cast<double>(rng() % 6000) / 1000.0);
      }
    }
    datasets.push_back({"sensor_3dec_1pct_exc", std::move(d)});
  }

  for (const Dataset& ds : datasets) {
    const size_t raw_bytes = ds.data.size() * sizeof(double);

    std::vector<uint8_t> alp_buf;
    auto a0 = std::chrono::steady_clock::now();
    const EncodeStats stats = EncodeDoubles(ds.data, &alp_buf);
    auto a1 = std::chrono::steady_clock::now();

    std::vector<double> alp_dec;
    constexpr int kDecodeIters = 10;
    auto d0 = std::chrono::steady_clock::now();
    for (int it = 0; it < kDecodeIters; ++it) {
      ASSERT_TRUE(DecodeDoubles(alp_buf, &alp_dec));
    }
    auto d1 = std::chrono::steady_clock::now();
    VerifyBitExact(ds.data, alp_dec);

    const double alp_enc_ms =
        std::chrono::duration<double, std::milli>(a1 - a0).count();
    const double alp_dec_ms =
        std::chrono::duration<double, std::milli>(d1 - d0).count() /
        kDecodeIters;
    const double alp_ratio =
        static_cast<double>(raw_bytes) /
        static_cast<double>(stats.compressed_bytes);
    const double alp_dec_gbs =
        (static_cast<double>(raw_bytes) / 1e9) / (alp_dec_ms / 1e3);

#ifdef TINYLAMB_HAS_ZSTD
    std::vector<uint8_t> zstd_buf(ZSTD_compressBound(raw_bytes));
    auto z0 = std::chrono::steady_clock::now();
    const size_t zstd_sz =
        ZSTD_compress(zstd_buf.data(), zstd_buf.size(), ds.data.data(),
                      raw_bytes, 1);
    auto z1 = std::chrono::steady_clock::now();
    ASSERT_FALSE(ZSTD_isError(zstd_sz));

    std::vector<double> zstd_dec(kNumValues);
    auto zd0 = std::chrono::steady_clock::now();
    for (int it = 0; it < kDecodeIters; ++it) {
      const size_t out_sz = ZSTD_decompress(zstd_dec.data(), raw_bytes,
                                            zstd_buf.data(), zstd_sz);
      ASSERT_EQ(out_sz, raw_bytes);
    }
    auto zd1 = std::chrono::steady_clock::now();
    const double zstd_enc_ms =
        std::chrono::duration<double, std::milli>(z1 - z0).count();
    const double zstd_dec_ms =
        std::chrono::duration<double, std::milli>(zd1 - zd0).count() /
        kDecodeIters;
    const double zstd_ratio =
        static_cast<double>(raw_bytes) / static_cast<double>(zstd_sz);
    const double zstd_dec_gbs =
        (static_cast<double>(raw_bytes) / 1e9) / (zstd_dec_ms / 1e3);

    std::printf(
        "[AlpBench] %-20s raw=%zu KB | "
        "Zstd-1: %zu KB (%.2fx), enc=%.2f ms, dec=%.2f ms (%.2f GB/s) | "
        "ALP: %zu KB (%.2fx), enc=%.2f ms, dec=%.2f ms (%.2f GB/s) | "
        "ALP vs Zstd: ratio=%.2fx, dec=%.2fx faster\n",
        ds.name, raw_bytes / 1024, zstd_sz / 1024, zstd_ratio, zstd_enc_ms,
        zstd_dec_ms, zstd_dec_gbs, stats.compressed_bytes / 1024, alp_ratio,
        alp_enc_ms, alp_dec_ms, alp_dec_gbs, alp_ratio / zstd_ratio,
        zstd_dec_ms / alp_dec_ms);
    EXPECT_LT(alp_dec_ms, zstd_dec_ms);
#else
    std::printf(
        "[AlpBench] %-20s raw=%zu KB | ALP: %zu KB (%.2fx), enc=%.2f ms, "
        "dec=%.2f ms (%.2f GB/s)\n",
        ds.name, raw_bytes / 1024, stats.compressed_bytes / 1024, alp_ratio,
        alp_enc_ms, alp_dec_ms, alp_dec_gbs);
#endif
    EXPECT_GT(alp_ratio, 2.0);
  }
}

}  // namespace
}  // namespace tinylamb::alp
