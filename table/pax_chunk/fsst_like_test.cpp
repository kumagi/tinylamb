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

#include "table/pax_chunk/fsst_like.hpp"

#include <array>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "common/test_util.hpp"
#include "gtest/gtest.h"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {
namespace {

std::vector<std::string> BuildLogPathDataset(size_t n) {
  static constexpr std::array kServices{
      "api-gateway",  "cdn-edge",   "shop-frontend", "metrics-ingest",
      "auth-service", "static-cdn", "search-index",  "billing-core",
  };
  static constexpr std::array kPaths{
      "/v1/users/",  "/v2/orders/",   "/v2/checkout/",    "/v1/items/",
      "/v3/events/", "/v2/sessions/", "/v1/healthcheck/", "/v2/invoices/",
  };
  static constexpr std::array kExts{
      ".json", ".html", ".csv", ".parquet", ".pb", ".txt",
  };
  std::vector<std::string> rows;
  rows.reserve(n);
  auto rng = SeededTestRng<std::mt19937_64>(42);
  for (size_t i = 0; i < n; ++i) {
    const char* svc = kServices[rng() % 8];
    const char* path = kPaths[rng() % 8];
    const char* ext = kExts[rng() % 6];
    const uint64_t id = rng() % 1000000;
    std::string s;
    s.reserve(64);
    s.append((i % 5 == 0) ? "GET " : "POST ");
    s.append(svc);
    s.append(path);
    s.append("id_");
    s.append(std::to_string(id));
    s.append(ext);
    rows.push_back(std::move(s));
  }
  return rows;
}

uint64_t BaselineFsstDecompressAndLike(const char* region, uint32_t n,
                                       const char* region_end,
                                       std::string_view pattern) {
  uint64_t count = 0;
  for (uint32_t i = 0; i < n; ++i) {
    const Value v =
        pax_detail::VarcharRegionAtFsstFallback(region, n, i, region_end);
    if (PlainLikeMatch(v.value.varchar_value, pattern)) {
      ++count;
    }
  }
  return count;
}

TEST(FsstLikeTest, ExactParityAcrossPatternsAndEdgeCases) {
  std::vector<std::string> rows = BuildLogPathDataset(1024);
  rows[0] = "";
  rows[1] = "%_\\literal";
  rows[2] = "POST shop-frontend/v2/checkout/id_999999.json";
  std::string bin_row = "bin";
  bin_row.push_back('\0');
  bin_row.push_back(static_cast<char>(0xFF));
  bin_row.push_back(static_cast<char>(0x7F));
  bin_row.append("_checkout_end");
  rows[3] = std::move(bin_row);
  rows[4] = "aaaaabbbbbccccc";

  std::vector<std::string_view> views;
  views.reserve(rows.size());
  for (const auto& s : rows) {
    views.emplace_back(s);
  }

  const pax_detail::EncodedCol enc = pax_detail::EncFsstStr(views);
  ASSERT_EQ(enc.scheme, PaxChunk::Scheme::kFsst);
  const char* region = enc.buf.data();
  const char* region_end = region + enc.buf.size();
  const auto n = static_cast<uint32_t>(rows.size());

  const std::vector<std::string> patterns = {
      "%",
      "%%",
      "",
      "%checkout%",
      "POST %",
      "GET api-gateway/%",
      "%.parquet",
      "%shop-frontend%checkout%.json",
      "%_999999%",
      "POST ___-edge/%",
      R"(\%%\_%\\literal)",
      "aaaaabbbbbccccc",
      "%nonexistent_needle_xyz%",
      "%v2/orders/id_1%",
      "____",
  };

  for (const auto& pat : patterns) {
    const FsstLikePattern compiled(pat);
    ASSERT_TRUE(compiled.IsCompiled()) << "pattern=" << pat;
    FsstLikeRegionMatcher matcher;
    ASSERT_TRUE(matcher.Bind(compiled, region, n, region_end));
    ASSERT_TRUE(matcher.UsesCompressedDfa());

    uint64_t expected = 0;
    const PaxSelectionVector sel = matcher.MatchSelection();
    for (uint32_t i = 0; i < n; ++i) {
      const bool ref = PlainLikeMatch(rows[i], pat);
      const bool got_row = matcher.MatchRow(i);
      const bool got_sel = ((sel.bits[i >> 6] >> (i & 63U)) & 1ULL) != 0;
      ASSERT_EQ(got_row, ref) << "pattern=" << pat << " row=" << i;
      ASSERT_EQ(got_sel, ref) << "pattern=" << pat << " row=" << i;
      if (ref) {
        ++expected;
      }
    }
    EXPECT_EQ(matcher.CountMatches(), expected) << "pattern=" << pat;
    EXPECT_EQ(sel.count, expected) << "pattern=" << pat;
    EXPECT_EQ(BaselineFsstDecompressAndLike(region, n, region_end, pat),
              expected)
        << "pattern=" << pat;
  }
}

TEST(FsstLikeTest, MicrobenchmarkCompressedVsDecompress) {
  constexpr size_t kGroups = 128;
  constexpr uint32_t kRowsPerGroup = 1024;
  constexpr size_t kTotalRows = kGroups * kRowsPerGroup;

  const std::vector<std::string> all_rows = BuildLogPathDataset(kTotalRows);
  std::vector<pax_detail::EncodedCol> encoded_groups;
  encoded_groups.reserve(kGroups);
  size_t raw_bytes = 0;
  size_t comp_bytes = 0;
  for (size_t g = 0; g < kGroups; ++g) {
    std::vector<std::string_view> views;
    views.reserve(kRowsPerGroup);
    for (uint32_t i = 0; i < kRowsPerGroup; ++i) {
      const auto& s = all_rows[(g * kRowsPerGroup) + i];
      raw_bytes += s.size();
      views.emplace_back(s);
    }
    encoded_groups.push_back(pax_detail::EncFsstStr(views));
    ASSERT_EQ(encoded_groups.back().scheme, PaxChunk::Scheme::kFsst);
    comp_bytes += encoded_groups.back().buf.size();
  }

  const std::vector<std::string> bench_patterns = {
      "%checkout%",
      "POST shop-frontend/%",
      "%v2/orders/%.json",
  };

  for (const auto& pat : bench_patterns) {
    auto run_baseline = [&]() -> uint64_t {
      uint64_t total = 0;
      std::string buf;
      buf.reserve(128);
      for (const auto& enc : encoded_groups) {
        const char* r = enc.buf.data();
        const uint16_t nsym = pax_detail::ReadBE16(r);
        const uint32_t tsl = pax_detail::ReadBE32(r + 2);
        std::array<std::string_view, 256> syms{};
        size_t pos = 6;
        for (uint16_t c = 0; c < nsym; ++c) {
          const auto slen = static_cast<uint8_t>(r[pos++]);
          syms[c] = std::string_view(r + pos, slen);
          pos += slen;
        }
        const char* otable = r + pos;
        const char* stream = otable + (static_cast<size_t>(kRowsPerGroup) * 4);
        uint32_t code_off = pax_detail::ReadBE32(otable);
        for (uint32_t i = 0; i < kRowsPerGroup; ++i) {
          const uint32_t next_off =
              (i + 1 < kRowsPerGroup)
                  ? pax_detail::ReadBE32(otable +
                                         (static_cast<size_t>(i + 1) * 4))
                  : tsl;
          buf.clear();
          const auto* cp = reinterpret_cast<const uint8_t*>(stream + code_off);
          const auto* end = reinterpret_cast<const uint8_t*>(stream + next_off);
          while (cp < end) {
            const uint8_t code = *cp++;
            if (code == 0) {
              if (cp >= end) {
                break;
              }
              buf.push_back(static_cast<char>(*cp++));
            } else if (code <= nsym) {
              buf.append(syms[code - 1].data(), syms[code - 1].size());
            }
          }
          if (PlainLikeMatch(buf, pat)) {
            ++total;
          }
          code_off = next_off;
        }
      }
      return total;
    };

    auto run_fsst_like = [&]() -> uint64_t {
      const FsstLikePattern compiled(pat);
      FsstLikeRegionMatcher matcher;
      uint64_t total = 0;
      for (const auto& enc : encoded_groups) {
        const char* r = enc.buf.data();
        if (matcher.Bind(compiled, r, kRowsPerGroup, r + enc.buf.size())) {
          total += matcher.CountMatches();
        }
      }
      return total;
    };

    const uint64_t base_hits = run_baseline();
    const uint64_t opt_hits = run_fsst_like();
    ASSERT_EQ(opt_hits, base_hits) << "pattern=" << pat;

    constexpr int kIters = 5;
    auto t0 = std::chrono::steady_clock::now();
    uint64_t sink1 = 0;
    for (int it = 0; it < kIters; ++it) {
      sink1 += run_baseline();
    }
    auto t1 = std::chrono::steady_clock::now();

    auto t2 = std::chrono::steady_clock::now();
    uint64_t sink2 = 0;
    for (int it = 0; it < kIters; ++it) {
      sink2 += run_fsst_like();
    }
    auto t3 = std::chrono::steady_clock::now();
    ASSERT_EQ(sink1, sink2);

    const double base_ms =
        std::chrono::duration<double, std::milli>(t1 - t0).count() / kIters;
    const double opt_ms =
        std::chrono::duration<double, std::milli>(t3 - t2).count() / kIters;
    std::cout << "[BENCH FsstLike] pattern=\"" << pat
              << "\" rows=" << kTotalRows << " raw=" << (raw_bytes / 1024)
              << "KB fsst=" << (comp_bytes / 1024) << "KB hits=" << opt_hits
              << " baseline=" << base_ms << "ms compressed=" << opt_ms
              << "ms speedup=" << (base_ms / opt_ms) << "x\n";
  }
}

TEST(FsstLikeTest, UnderscoreMatchesSingleUtf8CodepointConsistently) {
  const std::string umlaut_row =
      "a\xC3\xA9"
      "b";
  const std::string euro_row =
      "a\xE2\x82\xAC"
      "b";

  EXPECT_TRUE(PlainLikeMatch(umlaut_row, "a_b"));
  EXPECT_FALSE(PlainLikeMatch(umlaut_row, "a__b"));
  EXPECT_TRUE(PlainLikeMatch(euro_row, "a_b"));
  EXPECT_FALSE(PlainLikeMatch(euro_row, "a__b"));

  const FsstLikePattern one_under("a_b");
  const FsstLikePattern two_under("a__b");
  EXPECT_TRUE(one_under.MatchPlain(umlaut_row));
  EXPECT_FALSE(two_under.MatchPlain(umlaut_row));
  EXPECT_TRUE(one_under.MatchPlain(euro_row));
  EXPECT_FALSE(two_under.MatchPlain(euro_row));

  std::vector<std::string> rows;
  rows.reserve(64);
  for (int i = 0; i < 16; ++i) {
    rows.push_back(umlaut_row);
    rows.push_back(euro_row);
    rows.emplace_back("axb");
    rows.emplace_back("axxb");
  }
  std::vector<std::string_view> views(rows.begin(), rows.end());
  const pax_detail::EncodedCol enc = pax_detail::EncFsstStr(views);
  ASSERT_EQ(enc.scheme, PaxChunk::Scheme::kFsst);

  for (const auto& pat : {one_under, two_under}) {
    FsstLikeRegionMatcher matcher;
    ASSERT_TRUE(matcher.Bind(pat, enc.buf.data(),
                             static_cast<uint32_t>(rows.size()),
                             enc.buf.data() + enc.buf.size()));
    std::vector<uint8_t> mask(rows.size(), 0);
    ASSERT_TRUE(matcher.MatchMask(mask));
    uint64_t expected = 0;
    for (uint32_t i = 0; i < rows.size(); ++i) {
      const bool ref = PlainLikeMatch(rows[i], pat.RawPattern());
      EXPECT_EQ(matcher.MatchRow(i), ref) << "row=" << i;
      EXPECT_EQ(mask[i] != 0, ref) << "row=" << i;
      if (ref) {
        ++expected;
      }
    }
    EXPECT_EQ(matcher.CountMatches(), expected);
    EXPECT_EQ(matcher.MatchSelection().count, expected);
  }
}

TEST(FsstLikeTest, SmallGroupBelowThresholdSkipsDfaAndMatchesPlain) {
  constexpr uint32_t kSubRows = 16;
  std::vector<std::string> rows = BuildLogPathDataset(48);
  std::vector<std::string_view> sub_views(rows.begin(),
                                          rows.begin() + kSubRows);
  const pax_detail::EncodedCol enc = pax_detail::EncFsstStr(sub_views);
  ASSERT_EQ(enc.scheme, PaxChunk::Scheme::kFsst);

  const FsstLikePattern pat("%checkout%");
  FsstLikeRegionMatcher matcher;
  ASSERT_TRUE(matcher.Bind(pat, enc.buf.data(), kSubRows,
                           enc.buf.data() + enc.buf.size()));

  EXPECT_FALSE(matcher.UsesCompressedDfa());
  uint64_t expected = 0;
  for (uint32_t i = 0; i < kSubRows; ++i) {
    if (PlainLikeMatch(rows[i], pat.RawPattern())) {
      ++expected;
    }
  }
  EXPECT_EQ(matcher.CountMatches(), expected);
  EXPECT_EQ(matcher.MatchSelection().count, expected);
}

}  // namespace
}  // namespace tinylamb
