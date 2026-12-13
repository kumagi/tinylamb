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

#include "table/fastlanes_delta.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <vector>

#include "common/random_string.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/sql_engine.hpp"
#include "table/fastlanes_for.hpp"
#include "table/tlcs_file.hpp"

namespace tinylamb {
namespace {

// Classic single-lane scalar delta encoding (serial loop-carried dependency)
// for head-to-head decode speed comparison.
struct ClassicScalarDelta {
  int64_t base{0};
  int64_t min_delta{0};
  uint8_t bw{0};
  size_t count{0};
  std::vector<uint64_t> words;

  void Encode(const std::vector<int64_t>& v) {
    count = v.size();
    base = v[0];
    int64_t mn = v[1] - v[0];
    int64_t mx = mn;
    for (size_t i = 1; i < count; ++i) {
      const int64_t d = v[i] - v[i - 1];
      if (d < mn) mn = d;
      if (d > mx) mx = d;
    }
    min_delta = mn;
    const uint64_t range =
        static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
    bw = range == 0 ? 0 : static_cast<uint8_t>(64 - std::countl_zero(range));
    const size_t n = count - 1;
    words.assign((n * bw + 63U) / 64U, 0);
    for (size_t i = 0; i < n; ++i) {
      const uint64_t u =
          static_cast<uint64_t>(v[i + 1] - v[i]) - static_cast<uint64_t>(mn);
      const size_t bp = i * bw;
      const size_t w = bp >> 6;
      const unsigned sh = static_cast<unsigned>(bp & 63U);
      words[w] |= (u << sh);
      if (sh + bw > 64U) {
        words[w + 1] |= (u >> (64U - sh));
      }
    }
  }

  void Decode(int64_t* out) const noexcept {
    uint64_t acc = static_cast<uint64_t>(base);
    out[0] = static_cast<int64_t>(acc);
    const uint64_t mask = bw == 64 ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1U);
    const uint64_t md = static_cast<uint64_t>(min_delta);
    const size_t n = count - 1;
    for (size_t i = 0; i < n; ++i) {
      const size_t bp = i * bw;
      const size_t w = bp >> 6;
      const unsigned sh = static_cast<unsigned>(bp & 63U);
      uint64_t d = (words[w] >> sh) & mask;
      if (sh + bw > 64U) {
        d |= (words[w + 1] << (64U - sh)) & mask;
      }
      acc += md + d;
      out[i + 1] = static_cast<int64_t>(acc);
    }
  }
};

TEST(FastLanesDeltaTest, RoundTripMonotonicSignedNullsAndGather) {
  std::mt19937_64 rng(20260701);
  // 2500 rows: 2 full 1024-row tiles + 452-row tail tile.
  constexpr size_t kN = 2500;
  std::vector<int64_t> values(kN);
  std::vector<uint8_t> nulls(kN, 0);
  int64_t cur = 1'700'000'000'000LL;  // epoch ms
  for (size_t i = 0; i < kN; ++i) {
    if (i % 13 == 0) {
      nulls[i] = 1;
      values[i] = -999999999LL;  // garbage under NULL
    } else {
      cur += static_cast<int64_t>(rng() % 11) - 3;  // signed deltas in [-3, +7]
      values[i] = cur;
    }
  }

  std::vector<uint8_t> encoded;
  ASSERT_TRUE(
      TryEncodeFastLanesDeltaInt64(values.data(), nulls.data(), kN, &encoded));
  EXPECT_LT(encoded.size(), kN * sizeof(int64_t) / 4);

  std::vector<int64_t> decoded;
  std::vector<uint8_t> decoded_nulls;
  ASSERT_TRUE(
      DecodeFastLanesDeltaInt64(encoded, kN, &decoded, &decoded_nulls));
  ASSERT_EQ(decoded.size(), kN);
  ASSERT_EQ(decoded_nulls.size(), kN);
  for (size_t i = 0; i < kN; ++i) {
    EXPECT_EQ(decoded_nulls[i], nulls[i]) << "row=" << i;
    if (nulls[i] == 0) {
      EXPECT_EQ(decoded[i], values[i]) << "row=" << i;
    }
  }

  // Random-access gather across full tiles and tail tile.
  std::vector<uint32_t> gather_rows = {0, 1, 63, 64, 511, 1023, 1024, 1500,
                                       2047, 2048, 2499};
  std::vector<int64_t> gathered;
  std::vector<uint8_t> gathered_nulls;
  ASSERT_TRUE(DecodeFastLanesDeltaInt64(encoded, kN, &gathered,
                                        &gathered_nulls, gather_rows));
  ASSERT_EQ(gathered.size(), gather_rows.size());
  for (size_t i = 0; i < gather_rows.size(); ++i) {
    const uint32_t r = gather_rows[i];
    EXPECT_EQ(gathered_nulls[i], nulls[r]) << "r=" << r;
    if (nulls[r] == 0) {
      EXPECT_EQ(gathered[i], values[r]) << "r=" << r;
    }
  }
}

TEST(FastLanesDeltaTest, ConstantStrideZeroBitWidth) {
  constexpr size_t kN = 4096;
  std::vector<int64_t> values(kN);
  for (size_t i = 0; i < kN; ++i) {
    values[i] = 1000000LL + static_cast<int64_t>(i) * 5;
  }
  std::vector<uint8_t> encoded;
  ASSERT_TRUE(
      TryEncodeFastLanesDeltaInt64(values.data(), nullptr, kN, &encoded));
  // 4 tiles x ~138 B header = ~580 B vs 32,768 B raw (>50x compression).
  EXPECT_LT(encoded.size(), 800U);

  std::vector<int64_t> decoded(kN);
  ASSERT_TRUE(
      DecodeFastLanesDeltaInt64Direct(encoded, kN, decoded.data(), nullptr));
  EXPECT_EQ(decoded, values);
}

TEST(FastLanesDeltaTest, BenchmarkVsFastLanesForAndClassicScalarDelta) {
  constexpr size_t kN = 65536;  // 64 tiles of 1024 rows
  std::mt19937_64 rng(42);
  std::vector<int64_t> timestamps(kN);
  int64_t ts = 1'700'000'000'000LL;
  for (size_t i = 0; i < kN; ++i) {
    ts += static_cast<int64_t>(rng() % 8);  // 3-bit deltas, monotonic drift
    timestamps[i] = ts;
  }

  std::vector<uint8_t> fls_delta_buf;
  ASSERT_TRUE(TryEncodeFastLanesDeltaInt64(timestamps.data(), nullptr, kN,
                                           &fls_delta_buf));

  std::vector<uint8_t> fls_for_buf;
  ASSERT_TRUE(TryEncodeFastLanesForInt64(timestamps.data(), nullptr, kN,
                                         &fls_for_buf));

  ClassicScalarDelta scalar_delta;
  scalar_delta.Encode(timestamps);

  constexpr int kIters = 100;
  std::vector<int64_t> out(kN);

  const auto t0 = std::chrono::steady_clock::now();
  int64_t sink1 = 0;
  for (int it = 0; it < kIters; ++it) {
    scalar_delta.Decode(out.data());
    sink1 += out[it & 1023];
  }
  const auto t1 = std::chrono::steady_clock::now();
  const double scalar_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();

  const auto t2 = std::chrono::steady_clock::now();
  int64_t sink2 = 0;
  for (int it = 0; it < kIters; ++it) {
    ASSERT_TRUE(
        DecodeFastLanesDeltaInt64Direct(fls_delta_buf, kN, out.data()));
    sink2 += out[it & 1023];
  }
  const auto t3 = std::chrono::steady_clock::now();
  const double fls_ms =
      std::chrono::duration<double, std::milli>(t3 - t2).count();
  EXPECT_EQ(sink1, sink2);

  // Random-access gather benchmark: 512 random rows out of 65,536.
  std::vector<uint32_t> gather_rows(512);
  for (size_t i = 0; i < gather_rows.size(); ++i) {
    gather_rows[i] = static_cast<uint32_t>((i * 127 + 13) % kN);
  }
  std::vector<int64_t> gathered;
  const auto tg0 = std::chrono::steady_clock::now();
  for (int it = 0; it < kIters; ++it) {
    ASSERT_TRUE(DecodeFastLanesDeltaInt64(fls_delta_buf, kN, &gathered, nullptr,
                                          gather_rows));
  }
  const auto tg1 = std::chrono::steady_clock::now();
  const double gather_ms =
      std::chrono::duration<double, std::milli>(tg1 - tg0).count();

  std::fprintf(
      stderr,
      "[FastLanes-Delta (65536 int64 timestamps)] Size: FLS-Delta=%zu B vs "
      "FLS-FOR=%zu B (%.2fx smaller) | Full Decode (100x): Scalar-Delta=%.2f "
      "ms -> FLS-Delta=%.2f ms (%.2fx speedup) | Gather 512/65536 (100x): "
      "%.2f ms (%.2fx faster than full scalar)\n",
      fls_delta_buf.size(), fls_for_buf.size(),
      static_cast<double>(fls_for_buf.size()) /
          static_cast<double>(fls_delta_buf.size()),
      scalar_ms, fls_ms, scalar_ms / std::max(fls_ms, 1e-6), gather_ms,
      scalar_ms / std::max(gather_ms, 1e-6));

  EXPECT_LT(fls_delta_buf.size(), fls_for_buf.size() / 2);
  EXPECT_LT(fls_ms, scalar_ms);
}

TEST(FastLanesDeltaTest, EndToEndTlcsCompactionAndSqlParity) {
  auto db = Database::Create("fls_delta_e2e_" + RandomString()).MoveValue();
  SqlEngine engine(*db);

  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_TRUE(
        engine
            .Execute(ctx,
                     "CREATE TABLE events (id BIGINT, ts BIGINT, val BIGINT)")
            .HasValue());
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  constexpr int64_t kRows = 8192;
  int64_t expected_sum_ts = 0;
  {
    TransactionContext ctx = db->BeginContext();
    Table tbl = db->GetTable(ctx, "events").MoveValue();
    int64_t ts = 1'700'000'000LL;
    for (int64_t i = 0; i < kRows; ++i) {
      ts += (i % 5) + 1;
      expected_sum_ts += ts;
      ASSERT_TRUE(
          tbl.Insert(ctx.txn_, Row({Value(i), Value(ts), Value(i * 3)}))
              .HasValue());
    }
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }

  ResetFastLanesDeltaStats();
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_EQ(db->CompactTableToTlcs(ctx, "events"), Status::kSuccess);
    ASSERT_EQ(ctx.txn_.PreCommit(), Status::kSuccess);
  }
  EXPECT_GT(FastLanesDeltaEncodedBlocks(), 0U);

  {
    TransactionContext ctx = db->BeginReadOnlyContext();
    Table tbl = db->GetTable(ctx, "events").MoveValue();
    auto tlcs = tbl.GetBackingTlcsStore();
    ASSERT_NE(tlcs, nullptr);
    bool saw_fls_delta = false;
    for (uint32_t g = 0; g < tlcs->DirGroupCount(); ++g) {
      auto dg = tlcs->GetDirGroup(g);
      ASSERT_TRUE(dg.HasValue());
      for (const auto& blk : dg.Value()->blocks) {
        for (const auto& cm : blk.columns) {
          if (cm.encoding == TlcsColumnEncoding::kFastLanesDelta) {
            saw_fls_delta = true;
          }
        }
      }
    }
    EXPECT_TRUE(saw_fls_delta);

    auto r1 = engine.Execute(ctx, "SELECT COUNT(*), SUM(ts) FROM events");
    ASSERT_TRUE(r1.HasValue());
    auto rows1 = r1.Value().Collect();
    ASSERT_EQ(rows1.size(), 1U);
    EXPECT_EQ(rows1[0][0].value.int_value, kRows);
    EXPECT_EQ(rows1[0][1].value.int_value, expected_sum_ts);
    EXPECT_GT(FastLanesDeltaDecodedBlocks(), 0U);

    auto r2 = engine.Execute(ctx, "SELECT ts FROM events WHERE id = 1500");
    ASSERT_TRUE(r2.HasValue());
    auto rows2 = r2.Value().Collect();
    ASSERT_EQ(rows2.size(), 1U);
    EXPECT_GT(rows2[0][0].value.int_value, 1'700'000'000LL);
  }
}

}  // namespace
}  // namespace tinylamb
