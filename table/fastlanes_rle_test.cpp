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

#include "table/fastlanes_rle.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/sql_engine.hpp"
#include "table/fastlanes_for.hpp"
#include "table/tlcs_file.hpp"

namespace tinylamb {
namespace {

// Classic (value, run_length) scalar RLE baseline for head-to-head comparison.
struct ClassicRle {
  std::vector<int64_t> vals;
  std::vector<uint32_t> lengths;
};

ClassicRle EncodeClassicRle(const std::vector<int64_t>& data) {
  ClassicRle rle;
  if (data.empty()) {
    return rle;
  }
  int64_t cur = data[0];
  uint32_t len = 1;
  for (size_t i = 1; i < data.size(); ++i) {
    if (data[i] == cur) {
      ++len;
    } else {
      rle.vals.push_back(cur);
      rle.lengths.push_back(len);
      cur = data[i];
      len = 1;
    }
  }
  rle.vals.push_back(cur);
  rle.lengths.push_back(len);
  return rle;
}

void DecodeClassicRle(const ClassicRle& rle, int64_t* out) {
  size_t pos = 0;
  for (size_t r = 0; r < rle.vals.size(); ++r) {
    const int64_t v = rle.vals[r];
    const uint32_t len = rle.lengths[r];
    for (uint32_t j = 0; j < len; ++j) {
      out[pos++] = v;
    }
  }
}

TEST(FastLanesRleTest, RoundTripAllIndexBitWidthsAndNulls) {
  for (size_t runs_per_tile :
       {1U, 2U, 4U, 8U, 16U, 32U, 64U, 128U, 256U, 512U}) {
    const size_t n = 2500;
    std::vector<int64_t> src(n);
    std::vector<uint8_t> nulls(n, 0);
    for (size_t i = 0; i < n; ++i) {
      const size_t in_tile = i % kFastLanesRleTileSize;
      const size_t run = (in_tile * runs_per_tile) / kFastLanesRleTileSize;
      src[i] = -500000 + static_cast<int64_t>(run) * 1009;
      if (i % 17 == 0) {
        nulls[i] = 1;
      }
    }

    std::vector<uint8_t> encoded;
    ASSERT_TRUE(TryEncodeFastLanesRleInt64(src.data(), nulls.data(), n,
                                           &encoded, /*force=*/true));

    std::vector<int64_t> decoded;
    std::vector<uint8_t> dec_nulls;
    ASSERT_TRUE(DecodeFastLanesRleInt64(encoded, n, &decoded, &dec_nulls));
    EXPECT_EQ(decoded, src);
    EXPECT_EQ(dec_nulls, nulls);

    const std::vector<uint32_t> gather_rows = {0, 1, 17, 511, 1023, 1024, 1500,
                                               2499};
    std::vector<int64_t> g_vals;
    std::vector<uint8_t> g_nulls;
    ASSERT_TRUE(
        DecodeFastLanesRleInt64(encoded, n, &g_vals, &g_nulls, gather_rows));
    ASSERT_EQ(g_vals.size(), gather_rows.size());
    for (size_t i = 0; i < gather_rows.size(); ++i) {
      EXPECT_EQ(g_vals[i], src[gather_rows[i]]);
      EXPECT_EQ(g_nulls[i], nulls[gather_rows[i]]);
    }
  }
}

TEST(FastLanesRleTest, RejectsCorruptAndUnsortedInputs) {
  std::vector<int64_t> unsorted(2048);
  for (size_t i = 0; i < unsorted.size(); ++i) {
    unsorted[i] = static_cast<int64_t>(i * 37);
  }
  std::vector<uint8_t> encoded;
  EXPECT_FALSE(TryEncodeFastLanesRleInt64(unsorted.data(), nullptr,
                                          unsorted.size(), &encoded,
                                          /*force=*/false));

  std::vector<int64_t> sorted(2048, 42);
  ASSERT_TRUE(
      TryEncodeFastLanesRleInt64(sorted.data(), nullptr, sorted.size(), &encoded));
  std::vector<int64_t> out;
  std::vector<uint8_t> nulls;
  encoded[0] = 'X';
  EXPECT_FALSE(DecodeFastLanesRleInt64(encoded, sorted.size(), &out, &nulls));
}

TEST(FastLanesRleTest, CompressionAndDecodeBenchmarkVsClassicRleAndFor) {
  // Realistic OLAP clustered 64-bit ID / timestamp column: 65,536 rows with
  // variable run lengths (1..7, avg ~4) and wide non-linear 64-bit values.
  constexpr size_t kRows = 65536;
  constexpr size_t kIters = 200;
  std::vector<int64_t> data(kRows);
  std::mt19937_64 rng(20250911ULL);
  size_t pos = 0;
  while (pos < kRows) {
    const size_t rlen = 1 + static_cast<size_t>(rng() % 7);
    const int64_t val =
        static_cast<int64_t>((rng() & 0x3FFFFFFFULL) + 1000000000LL);
    const size_t end = std::min(kRows, pos + rlen);
    for (size_t i = pos; i < end; ++i) {
      data[i] = val;
    }
    pos = end;
  }

  std::vector<uint8_t> fls_rle;
  ASSERT_TRUE(TryEncodeFastLanesRleInt64(data.data(), nullptr, kRows, &fls_rle));

  std::vector<uint8_t> fls_for;
  ASSERT_TRUE(TryEncodeFastLanesForInt64(data.data(), nullptr, kRows, &fls_for));

  const ClassicRle classic = EncodeClassicRle(data);
  const size_t classic_bytes =
      classic.vals.size() * sizeof(int64_t) +
      classic.lengths.size() * sizeof(uint32_t);

  std::vector<int64_t> out(kRows);
  volatile int64_t sink = 0;

  // 1. Classic scalar RLE full decode (branch-misprediction-bound on variable
  // run lengths).
  const auto t0 = std::chrono::steady_clock::now();
  for (size_t it = 0; it < kIters; ++it) {
    DecodeClassicRle(classic, out.data());
    sink += out[it & 1023];
  }
  const auto t1 = std::chrono::steady_clock::now();

  // 2. FastLanes-RLE branchless gather full decode.
  const auto t2 = std::chrono::steady_clock::now();
  for (size_t it = 0; it < kIters; ++it) {
    ASSERT_TRUE(DecodeFastLanesRleInt64Direct(fls_rle, kRows, out.data()));
    sink += out[it & 1023];
  }
  const auto t3 = std::chrono::steady_clock::now();

  // 3. O(1) random-access gather (512 random rows) vs full decode + gather.
  std::vector<uint32_t> rand_rows(512);
  std::mt19937 rng32(12345);
  std::uniform_int_distribution<uint32_t> dist(0, kRows - 1);
  for (auto& r : rand_rows) {
    r = dist(rng32);
  }
  std::vector<int64_t> g_out;
  const auto t4 = std::chrono::steady_clock::now();
  for (size_t it = 0; it < kIters; ++it) {
    DecodeClassicRle(classic, out.data());
    int64_t s = 0;
    for (uint32_t r : rand_rows) {
      s += out[r];
    }
    sink += s;
  }
  const auto t5 = std::chrono::steady_clock::now();

  const auto t6 = std::chrono::steady_clock::now();
  for (size_t it = 0; it < kIters; ++it) {
    ASSERT_TRUE(
        DecodeFastLanesRleInt64(fls_rle, kRows, &g_out, nullptr, rand_rows));
    sink += g_out[0];
  }
  const auto t7 = std::chrono::steady_clock::now();

  const double classic_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double fls_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();
  const double gather_classic_ms =
      std::chrono::duration<double, std::milli>(t5 - t4).count();
  const double gather_fls_ms =
      std::chrono::duration<double, std::milli>(t7 - t6).count();

  std::fprintf(
      stderr,
      "[FastLanes-RLE Size] raw=%zu B, FastLanes-FOR=%zu B, Classic-RLE=%zu B, "
      "FastLanes-RLE=%zu B (%.2fx smaller than FOR)\n"
      "[FastLanes-RLE Full Decode (var runs 1..7)] Classic-RLE=%.2f ms, "
      "FastLanes-RLE=%.2f ms (%.2fx)\n"
      "[FastLanes-RLE O(1) Gather 512/65536] Classic-RLE=%.2f ms, "
      "FastLanes-RLE=%.2f ms (%.2fx)\n",
      kRows * sizeof(int64_t), fls_for.size(), classic_bytes, fls_rle.size(),
      static_cast<double>(fls_for.size()) / static_cast<double>(fls_rle.size()),
      classic_ms, fls_ms, classic_ms / std::max(fls_ms, 1e-6),
      gather_classic_ms, gather_fls_ms,
      gather_classic_ms / std::max(gather_fls_ms, 1e-6));

  EXPECT_NE(sink, 0);
  EXPECT_LT(fls_rle.size(), fls_for.size());
  EXPECT_GT(classic_ms / std::max(fls_ms, 1e-6), 1.2);
  EXPECT_GT(gather_classic_ms / std::max(gather_fls_ms, 1e-6), 10.0);
}

TEST(FastLanesRleTest, TlcsEndToEndCompactionScanAndPointRead) {
  auto db = Database::Create("flr_tlcs_" + RandomString()).MoveValue();
  SqlEngine engine(*db);
  constexpr int64_t kRows = 8192;
  std::vector<int64_t> expected_day(kRows);
  std::vector<int64_t> expected_bucket(kRows);
  {
    TransactionContext ctx = db->BeginContext();
    Schema schema("events", {Column("id", ValueType::kInt64),
                             Column("epoch_day", ValueType::kInt64),
                             Column("bucket_id", ValueType::kInt64)});
    ASSERT_TRUE(db->CreateTable(ctx, schema).HasValue());
    Table tbl = db->GetTable(ctx, "events").MoveValue();
    std::mt19937_64 rng(777);
    int64_t cur_day = 0;
    int64_t cur_bucket = 0;
    for (int64_t i = 0; i < kRows; ++i) {
      if (i % 16 == 0) {
        cur_day = static_cast<int64_t>((rng() & 0x3FFFFFFFFFLL) + 1000000LL);
      }
      if (i % 8 == 0) {
        cur_bucket = static_cast<int64_t>((rng() & 0x3FFFFFFFFFLL) + 5000000LL);
      }
      expected_day[static_cast<size_t>(i)] = cur_day;
      expected_bucket[static_cast<size_t>(i)] = cur_bucket;
      const Value bucket = (i % 29 == 0) ? Value() : Value(cur_bucket);
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(cur_day), bucket}))
              .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  ResetFastLanesRleStats();
  ::setenv("TINYLAMB_FORCE_SCHEME", "FASTLANES_RLE", 1);
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "events"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  ::unsetenv("TINYLAMB_FORCE_SCHEME");

  // Verify TLCS encoded columns with kFastLanesRle = 17.
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    Table tbl = db->GetTable(ctx, "events").MoveValue();
    auto tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    ASSERT_GT(tlcs->BlockCount(), 0U);
    bool saw_fls_rle = false;
    for (uint32_t g = 0; g < tlcs->DirGroupCount(); ++g) {
      auto dg = tlcs->GetDirGroup(g);
      ASSERT_TRUE(dg.HasValue());
      for (const auto& blk : dg.Value()->blocks) {
        for (const auto& cm : blk.columns) {
          if (cm.encoding == TlcsColumnEncoding::kFastLanesRle) {
            saw_fls_rle = true;
          }
        }
      }
    }
    EXPECT_TRUE(saw_fls_rle);
    EXPECT_GT(FastLanesRleEncodedBlocks(), 0U);
  }

  // Verify full scan aggregation and selective point reads via SQL.
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    auto r1 = engine.Execute(
        ctx,
        "SELECT COUNT(*), SUM(epoch_day), COUNT(bucket_id), SUM(bucket_id) "
        "FROM events");
    ASSERT_TRUE(r1.HasValue());
    auto rows1 = r1.Value().Collect();
    ASSERT_EQ(rows1.size(), 1U);
    int64_t exp_day_sum = 0;
    int64_t exp_b_cnt = 0;
    int64_t exp_b_sum = 0;
    for (int64_t i = 0; i < kRows; ++i) {
      exp_day_sum += expected_day[static_cast<size_t>(i)];
      if (i % 29 != 0) {
        ++exp_b_cnt;
        exp_b_sum += expected_bucket[static_cast<size_t>(i)];
      }
    }
    EXPECT_EQ(rows1[0][0].value.int_value, kRows);
    EXPECT_EQ(rows1[0][1].value.int_value, exp_day_sum);
    EXPECT_EQ(rows1[0][2].value.int_value, exp_b_cnt);
    EXPECT_EQ(rows1[0][3].value.int_value, exp_b_sum);
    EXPECT_GT(FastLanesRleDecodedBlocks(), 0U);

    auto r2 = engine.Execute(
        ctx,
        "SELECT id, epoch_day, bucket_id FROM events "
        "WHERE id IN (0, 29, 1024, 4097, 8191) ORDER BY id");
    ASSERT_TRUE(r2.HasValue());
    auto rows2 = r2.Value().Collect();
    ASSERT_EQ(rows2.size(), 5U);
    for (const auto& r : rows2) {
      const size_t id = static_cast<size_t>(r[0].value.int_value);
      EXPECT_EQ(r[1].value.int_value, expected_day[id]);
      if (id % 29 == 0) {
        EXPECT_TRUE(r[2].IsNull());
      } else {
        EXPECT_EQ(r[2].value.int_value, expected_bucket[id]);
      }
    }
  }
}

}  // namespace
}  // namespace tinylamb
