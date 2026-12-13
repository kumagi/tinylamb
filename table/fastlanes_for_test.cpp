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

#include "table/fastlanes_for.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <random>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/sql_engine.hpp"
#include "table/tlcs_file.hpp"

namespace tinylamb {
namespace {

TEST(FastLanesForTest, EmptyPayloadRoundTrips) {
  std::vector<uint8_t> encoded;
  std::vector<int64_t> values{42};
  std::vector<uint8_t> nulls{1};

  ASSERT_TRUE(TryEncodeFastLanesForInt64(nullptr, nullptr, 0, &encoded));
  ASSERT_TRUE(DecodeFastLanesForInt64(encoded, 0, &values, &nulls));

  EXPECT_TRUE(values.empty());
  EXPECT_TRUE(nulls.empty());
}

TEST(FastLanesForTest, RoundTripNullsSelectedRowsAndCompressedFilter) {
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20250501ULL);
  constexpr size_t kRows = 3500;
  std::vector<int64_t> vals(kRows);
  std::vector<uint8_t> nulls(kRows, 0);
  for (size_t i = 0; i < kRows; ++i) {
    if (i % 19 == 0) {
      nulls[i] = 1;
      vals[i] = 0;
    } else if (i < 1024) {
      vals[i] = -50000 + static_cast<int64_t>(rng() % 500);
    } else if (i < 2048) {
      vals[i] = 1000000;  // bw == 0 constant vector
    } else {
      vals[i] = 10000 + static_cast<int64_t>(rng() % 100000);
    }
  }

  std::vector<uint8_t> encoded;
  ASSERT_TRUE(
      TryEncodeFastLanesForInt64(vals.data(), nulls.data(), kRows, &encoded));
  EXPECT_LT(encoded.size(), kRows * sizeof(int64_t) / 2);

  std::vector<int64_t> decoded;
  std::vector<uint8_t> dec_nulls;
  ASSERT_TRUE(DecodeFastLanesForInt64(encoded, kRows, &decoded, &dec_nulls));
  ASSERT_EQ(decoded.size(), kRows);
  ASSERT_EQ(dec_nulls.size(), kRows);
  for (size_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(dec_nulls[i], nulls[i]) << "row=" << i;
    if (nulls[i] == 0) {
      EXPECT_EQ(decoded[i], vals[i]) << "row=" << i;
    }
  }

  // Selective random-access decode across vectors.
  const std::vector<uint32_t> sel = {0, 19, 42, 1023, 1024, 1500, 2048, 3499};
  std::vector<int64_t> sel_vals;
  std::vector<uint8_t> sel_nulls;
  ASSERT_TRUE(
      DecodeFastLanesForInt64(encoded, kRows, &sel_vals, &sel_nulls, sel));
  ASSERT_EQ(sel_vals.size(), sel.size());
  for (size_t i = 0; i < sel.size(); ++i) {
    const uint32_t r = sel[i];
    EXPECT_EQ(sel_nulls[i], nulls[r]);
    if (nulls[r] == 0) {
      EXPECT_EQ(sel_vals[i], vals[r]);
    }
  }

  // Compressed-domain range filter parity.
  const int64_t lo = 20000;
  const int64_t hi = 45000;
  std::vector<uint32_t> fls_matches;
  ASSERT_TRUE(
      FilterBetweenFastLanesForInt64(encoded, kRows, lo, hi, &fls_matches));
  std::vector<uint32_t> expected_matches;
  for (size_t i = 0; i < kRows; ++i) {
    if (nulls[i] == 0 && vals[i] >= lo && vals[i] <= hi) {
      expected_matches.push_back(static_cast<uint32_t>(i));
    }
  }
  EXPECT_EQ(fls_matches, expected_matches);
}

TEST(FastLanesForTest, MicrobenchmarkTransposedNeonVsSequentialUnpack) {
  // PVLDB'25 FastLanes benchmark: 1,048,576 int64 values (1024 vectors of 1024)
  // with 13-bit deltas (non-byte-aligned bit-width).
  constexpr size_t kRows = size_t{1024} * 1024;
  constexpr int64_t kBase = 1700000000LL;
  constexpr uint8_t kBw = 13;
  // NOLINTNEXTLINE(cert-msc32-c,cert-msc51-cpp): repeatable test data.
  std::mt19937_64 rng(20250911ULL);
  std::vector<int64_t> vals(kRows);
  std::vector<uint32_t> deltas(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    deltas[i] = static_cast<uint32_t>(rng() & ((1U << kBw) - 1U));
    vals[i] = kBase + static_cast<int64_t>(deltas[i]);
  }

  std::vector<uint32_t> seq_packed;
  PackSequentialFor32(deltas.data(), kRows, kBw, &seq_packed);

  std::vector<uint8_t> fls_encoded;
  ASSERT_TRUE(
      TryEncodeFastLanesForInt64(vals.data(), nullptr, kRows, &fls_encoded));

  std::vector<int64_t> seq_out(kRows);
  std::vector<int64_t> fls_out;
  std::vector<uint8_t> fls_nulls;

  constexpr int kIters = 15;
  auto t0 = std::chrono::steady_clock::now();
  for (int it = 0; it < kIters; ++it) {
    UnpackSequentialFor32(seq_packed.data(), kRows, kBw, kBase, seq_out.data());
  }
  auto t1 = std::chrono::steady_clock::now();
  for (int it = 0; it < kIters; ++it) {
    ASSERT_TRUE(
        DecodeFastLanesForInt64(fls_encoded, kRows, &fls_out, &fls_nulls));
  }
  auto t2 = std::chrono::steady_clock::now();

  ASSERT_EQ(fls_out, seq_out);
  ASSERT_EQ(fls_out, vals);

  const double seq_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count() / kIters;
  const double fls_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count() / kIters;
  const double gvals_per_sec =
      (static_cast<double>(kRows) / (fls_ms * 1e-3)) / 1e9;
  const double compression_ratio =
      static_cast<double>(kRows * sizeof(int64_t)) /
      static_cast<double>(fls_encoded.size());
  std::printf(
      "[FastLanesForBench] 1M int64 (bw=13): seq=%.2f ms -> fls16=%.2f ms "
      "(%.2fx, %.2f Gvals/s, ratio=%.2fx)\n",
      seq_ms, fls_ms, seq_ms / fls_ms, gvals_per_sec, compression_ratio);

  // Verify deterministic compression gain without flaky wall-clock assertions.
  EXPECT_GT(compression_ratio, 3.0);
}

TEST(FastLanesForTest, TlcsEndToEndCompactionScanAndPointRead) {
  auto db = Database::Create("fls_tlcs_" + RandomString()).MoveValue();
  SqlEngine engine(*db);
  {
    TransactionContext ctx = db->BeginContext();
    Schema schema("metrics", {Column("id", ValueType::kInt64),
                              Column("ts", ValueType::kInt64),
                              Column("val", ValueType::kInt64)});
    ASSERT_TRUE(db->CreateTable(ctx, schema).HasValue());
    Table tbl = db->GetTable(ctx, "metrics").MoveValue();
    for (int64_t i = 0; i < 4096; ++i) {
      Value v =
          (i % 23 == 0) ? Value() : Value(((i / 1024) * 100000) + (i % 97));
      ASSERT_TRUE(tbl.Insert(ctx.txn_,
                             Row({Value(i), Value(1700000000LL + (i * 3)), v}))
                      .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  {
    const ScopedEnvVar force_scheme("TINYLAMB_FORCE_SCHEME", "FASTLANES_FOR");
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "metrics"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  // Verify TLCS actually encoded columns with kFastLanesFor = 16.
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    Table tbl = db->GetTable(ctx, "metrics").MoveValue();
    auto tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    ASSERT_GT(tlcs->BlockCount(), 0U);
    bool saw_fastlanes = false;
    for (uint32_t g = 0; g < tlcs->DirGroupCount(); ++g) {
      auto dg = tlcs->GetDirGroup(g);
      ASSERT_TRUE(dg.HasValue());
      for (const auto& blk : dg.Value()->blocks) {
        for (const auto& cm : blk.columns) {
          if (cm.encoding == TlcsColumnEncoding::kFastLanesFor) {
            saw_fastlanes = true;
          }
        }
      }
    }
    EXPECT_TRUE(saw_fastlanes);
  }

  // Verify full scan aggregation and selective point reads via SQL.
  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    auto r1 = engine.Execute(
        ctx, "SELECT COUNT(*), COUNT(val), SUM(val) FROM metrics");
    ASSERT_TRUE(r1.HasValue());
    auto rows1 = r1.Value().Collect();
    ASSERT_EQ(rows1.size(), 1U);
    int64_t exp_cnt = 0;
    int64_t exp_sum = 0;
    for (int64_t i = 0; i < 4096; ++i) {
      if (i % 23 != 0) {
        ++exp_cnt;
        exp_sum += ((i / 1024) * 100000) + (i % 97);
      }
    }
    EXPECT_EQ(rows1[0][0].value.int_value, 4096);
    EXPECT_EQ(rows1[0][1].value.int_value, exp_cnt);
    EXPECT_EQ(rows1[0][2].value.int_value, exp_sum);

    auto r2 = engine.Execute(ctx,
                             "SELECT id, ts, val FROM metrics WHERE id IN (0, "
                             "23, 1500, 4095) ORDER BY id");
    ASSERT_TRUE(r2.HasValue());
    auto rows2 = r2.Value().Collect();
    ASSERT_EQ(rows2.size(), 4U);
    EXPECT_EQ(rows2[0][0].value.int_value, 0);
    EXPECT_TRUE(rows2[0][2].IsNull());
    EXPECT_EQ(rows2[1][0].value.int_value, 23);
    EXPECT_TRUE(rows2[1][2].IsNull());
    EXPECT_EQ(rows2[2][0].value.int_value, 1500);
    EXPECT_EQ(rows2[2][2].value.int_value,
              ((1500 / 1024) * 100000) + (1500 % 97));
    EXPECT_EQ(rows2[3][0].value.int_value, 4095);
    EXPECT_EQ(rows2[3][2].value.int_value,
              ((4095 / 1024) * 100000) + (4095 % 97));
  }
}

}  // namespace
}  // namespace tinylamb
