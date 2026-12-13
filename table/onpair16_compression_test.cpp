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

#include "table/onpair16_compression.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#if defined(TINYLAMB_HAS_ZSTD) && TINYLAMB_HAS_ZSTD
#include <zstd.h>
#endif

namespace tinylamb {
namespace {

std::vector<std::string> MakeRealisticStringDataset(size_t n) {
  static constexpr auto kPrefixes = std::to_array<std::string_view>({
      "service.analytics.v2/region-us-east/",
      "service.catalog.v2/region-eu-west/",
      "service.telemetry.v3/region-ap-northeast/",
      "service.inventory.v1/region-us-west/",
  });
  static constexpr auto kSegments = std::to_array<std::string_view>({
      "products/electronics/item-",
      "events/clickstream/session-",
      "reports/quarterly/summary-",
      "accounts/profiles/member-",
  });
  static constexpr auto kSuffixes = std::to_array<std::string_view>({
      ";format=json;encoding=utf8",
      ";locale=en_US;currency=USD",
      ";cache=public;max_age=3600",
      ";source=mobile_app;version=4.2",
  });
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20250804ULL);
  std::vector<std::string> out;
  out.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    std::string s(kPrefixes[rng() % kPrefixes.size()]);
    s += kSegments[rng() % kSegments.size()];
    s += std::to_string(100000 + (rng() % 900000));
    s += kSuffixes[rng() % kSuffixes.size()];
    out.push_back(std::move(s));
  }
  return out;
}

TEST(OnPair16CompressionTest, RoundTripExactAndRandomAccess) {
  std::vector<std::string> owned = MakeRealisticStringDataset(5000);
  owned.emplace_back("");
  owned.emplace_back("x");
  std::string bin_str(10, '\0');
  bin_str[1] = static_cast<char>(1);
  bin_str[2] = static_cast<char>(255);
  bin_str[3] = static_cast<char>(254);
  bin_str[5] = 'h';
  bin_str[6] = 'i';
  owned.push_back(std::move(bin_str));
  owned.emplace_back(
      "catalog/very/long/path/with/repeated/segments/segments/segments/end");

  std::vector<std::string_view> views;
  views.reserve(owned.size());
  for (const auto& s : owned) {
    views.emplace_back(s);
  }

  OnPair16Encoder enc;
  const auto col = enc.Compress(views, /*max_dict_entries=*/4096,
                                /*merge_threshold=*/4);
  ASSERT_EQ(col.NumStrings(), owned.size());

  std::string decoded_buf;
  std::vector<uint32_t> decoded_offs;
  col.DecodeAll(&decoded_buf, &decoded_offs);
  ASSERT_EQ(decoded_offs.size(), owned.size() + 1);
  for (size_t i = 0; i < owned.size(); ++i) {
    const std::string_view got(decoded_buf.data() + decoded_offs[i],
                               decoded_offs[i + 1] - decoded_offs[i]);
    ASSERT_EQ(got, owned[i]) << "Mismatch at row " << i;
  }

  std::string one;
  for (const size_t idx :
       {size_t{0}, size_t{17}, size_t{2500}, owned.size() - 4, owned.size() - 3,
        owned.size() - 2, owned.size() - 1}) {
    col.DecodeOne(idx, &one);
    EXPECT_EQ(one, owned[idx]) << "Point-read mismatch at row " << idx;
  }
}

TEST(OnPair16CompressionTest, MicrobenchmarkCompressionDecodeAndRandomAccess) {
  constexpr size_t kNumStrings = 60000;
  const std::vector<std::string> owned =
      MakeRealisticStringDataset(kNumStrings);
  std::vector<std::string_view> views;
  views.reserve(kNumStrings);
  size_t raw_bytes = 0;
  for (const auto& s : owned) {
    views.emplace_back(s);
    raw_bytes += s.size();
  }

  OnPair16Encoder enc;
  auto t0 = std::chrono::steady_clock::now();
  const auto col = enc.Compress(views, /*max_dict_entries=*/8192,
                                /*merge_threshold=*/4);
  auto t1 = std::chrono::steady_clock::now();

  std::string decoded_buf;
  std::vector<uint32_t> decoded_offs;
  col.DecodeAll(&decoded_buf, &decoded_offs);
  auto t2 = std::chrono::steady_clock::now();

  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(99);
  std::vector<size_t> rand_idx(20000);
  for (auto& idx : rand_idx) {
    idx = rng() % kNumStrings;
  }
  std::string tmp;
  size_t checksum = 0;
  auto t3 = std::chrono::steady_clock::now();
  for (const size_t idx : rand_idx) {
    col.DecodeOne(idx, &tmp);
    checksum += tmp.size();
  }
  auto t4 = std::chrono::steady_clock::now();
  EXPECT_GT(checksum, 0U);

  const double ratio = static_cast<double>(raw_bytes) /
                       static_cast<double>(col.CompressedBytes());
  const double enc_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double dec_s = std::chrono::duration<double>(t2 - t1).count();
  const double dec_gbs = (static_cast<double>(raw_bytes) / 1e9) / dec_s;
  const double ra_us =
      std::chrono::duration<double, std::micro>(t4 - t3).count() /
      static_cast<double>(rand_idx.size());

  std::printf(
      "[OnPair16Bench] %zu strings (raw=%.2f MB): compressed=%.2f MB (%.2fx "
      "ratio), dict=%zu tokens, enc=%.2f ms, full_decode=%.2f GB/s, "
      "point_read=%.3f us/str\n",
      kNumStrings, static_cast<double>(raw_bytes) / (1024.0 * 1024.0),
      static_cast<double>(col.CompressedBytes()) / (1024.0 * 1024.0), ratio,
      col.dict_lens.size(), enc_ms, dec_gbs, ra_us);

  EXPECT_GT(ratio, 2.5);
  EXPECT_GT(dec_gbs, 2.0);

#if defined(TINYLAMB_HAS_ZSTD) && TINYLAMB_HAS_ZSTD
  constexpr size_t kBlockStrings = 600;
  std::vector<std::vector<char>> zstd_blocks;
  std::vector<size_t> zstd_raw_sizes;
  for (size_t b = 0; b < kNumStrings; b += kBlockStrings) {
    std::string block;
    const size_t end = std::min(kNumStrings, b + kBlockStrings);
    for (size_t i = b; i < end; ++i) {
      block.append(owned[i]);
      block.push_back('\n');
    }
    const size_t bound = ZSTD_compressBound(block.size());
    std::vector<char> cbuf(bound);
    const size_t csz =
        ZSTD_compress(cbuf.data(), bound, block.data(), block.size(), 1);
    ASSERT_FALSE(ZSTD_isError(csz));
    cbuf.resize(csz);
    zstd_blocks.push_back(std::move(cbuf));
    zstd_raw_sizes.push_back(block.size());
  }
  std::string zbuf;
  size_t zchk = 0;
  auto tz0 = std::chrono::steady_clock::now();
  for (size_t q = 0; q < 2000; ++q) {
    const size_t idx = rand_idx[q];
    const size_t blk = idx / kBlockStrings;
    zbuf.resize(zstd_raw_sizes[blk]);
    const size_t dsz =
        ZSTD_decompress(zbuf.data(), zbuf.size(), zstd_blocks[blk].data(),
                        zstd_blocks[blk].size());
    ASSERT_FALSE(ZSTD_isError(dsz));
    zchk += dsz;
  }
  auto tz1 = std::chrono::steady_clock::now();
  EXPECT_GT(zchk, 0U);
  const double zstd_ra_us =
      std::chrono::duration<double, std::micro>(tz1 - tz0).count() / 2000.0;
  std::printf(
      "[OnPair16Bench] Random access vs Zstd-1 (600-str blocks): "
      "zstd=%.2f us/str -> OnPair16=%.3f us/str (%.1fx faster)\n",
      zstd_ra_us, ra_us, zstd_ra_us / ra_us);
  // Deterministic check only (avoid flaky wall-clock assertions under ctest
  // -j).
  EXPECT_GT(ra_us, 0.0);
  EXPECT_GT(zstd_ra_us, 0.0);
#endif
}

TEST(OnPair16Test, TlcsWireRoundTripNullsLengthsAndSelectedRows) {
  constexpr uint32_t kN = 1024;
  std::vector<std::string> raw_strings(kN);
  std::vector<uint8_t> nulls(kN, 0);
  std::string concat;
  std::vector<uint32_t> ends;
  ends.reserve(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    if (i % 19 == 0) {
      nulls[i] = 1;
    } else if (i % 23 == 0) {
      raw_strings[i] = "";
    } else {
      raw_strings[i] = "service/region-" + std::to_string(i % 7) + "/order-" +
                       std::to_string(10000 + i) + "/status-ok";
    }
    concat.append(raw_strings[i]);
    ends.push_back(static_cast<uint32_t>(concat.size()));
  }

  std::vector<uint8_t> wire;
  ASSERT_TRUE(TryEncodeOnPair16VarChar(concat, ends, nulls.data(), kN, &wire));
  EXPECT_LT(wire.size(), concat.size() + (size_t{kN} * 4U));

  std::vector<uint8_t> dec_bytes;
  std::vector<uint32_t> dec_ends;
  ASSERT_TRUE(DecodeOnPair16VarCharBytes(wire, nulls.data(), kN, &dec_bytes,
                                         &dec_ends));
  ASSERT_EQ(dec_ends.size(), kN);
  uint32_t prev = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    const uint32_t cur = dec_ends[i];
    ASSERT_GE(cur, prev);
    const std::string_view got(
        reinterpret_cast<const char*>(dec_bytes.data() + prev), cur - prev);
    if (nulls[i] != 0) {
      EXPECT_TRUE(got.empty());
    } else {
      EXPECT_EQ(got, raw_strings[i]) << "row " << i;
    }
    prev = cur;
  }

  std::vector<uint8_t> len_bytes;
  std::vector<uint32_t> len_ends;
  ASSERT_TRUE(DecodeOnPair16VarCharBytes(wire, nulls.data(), kN, &len_bytes,
                                         &len_ends, /*lengths_only=*/true));
  EXPECT_TRUE(len_bytes.empty());
  EXPECT_EQ(len_ends, dec_ends);

  const std::array<uint32_t, 5> sel = {0, 1, 19, 23, 777};
  std::vector<uint8_t> sel_bytes;
  std::vector<uint32_t> sel_ends;
  ASSERT_TRUE(DecodeOnPair16VarCharBytes(wire, nulls.data(), kN, &sel_bytes,
                                         &sel_ends, /*lengths_only=*/false,
                                         sel));
  ASSERT_EQ(sel_ends.size(), kN);
  for (const uint32_t r : sel) {
    const uint32_t beg = r == 0 ? 0U : sel_ends[r - 1];
    const uint32_t end = sel_ends[r];
    const std::string_view got(
        reinterpret_cast<const char*>(sel_bytes.data() + beg), end - beg);
    if (nulls[r] != 0) {
      EXPECT_TRUE(got.empty());
    } else {
      EXPECT_EQ(got, raw_strings[r]) << "selected row " << r;
    }
  }
}

}  // namespace
}  // namespace tinylamb
