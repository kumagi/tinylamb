/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/pax_jit.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include "common/platform/endian.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/sorted_run/sorted_run.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

SortedRun MakeSortedRun(const std::vector<Row>& rows, const Schema& sc) {
  std::vector<char> blob;
  std::vector<SortedRun::Entry> index;
  index.reserve(rows.size());
  std::vector<char> row_buf;
  for (const Row& r : rows) {
    const std::string key = r.EncodeKeyMemcomparableFormat(sc);
    const auto key_off = static_cast<uint32_t>(blob.size());
    const uint32_t be_len = htobe32(static_cast<uint32_t>(key.size()));
    const size_t old_sz = blob.size();
    blob.resize(old_sz + sizeof(be_len) + key.size());
    std::memcpy(blob.data() + old_sz, &be_len, sizeof(be_len));
    std::memcpy(blob.data() + old_sz + sizeof(be_len), key.data(), key.size());

    const auto row_off = static_cast<uint32_t>(blob.size());
    row_buf.resize(r.Size());
    r.Serialize(row_buf.data());
    blob.insert(blob.end(), row_buf.begin(), row_buf.end());
    index.emplace_back(key_off, row_off, false);
  }
  return SortedRun(std::move(blob), std::move(index), 1);
}

Schema MakeLineitemLikeSchema() {
  std::vector<Column> cols;
  cols.emplace_back(ColumnName("l_orderkey"), ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  cols.emplace_back(ColumnName("l_quantity"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_extendedprice"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_discount"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_tax"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_shipdate"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_returnflag"), ValueType::kVarChar);
  cols.emplace_back(ColumnName("l_linestatus"), ValueType::kVarChar);
  cols.emplace_back(ColumnName("l_const_flag"), ValueType::kInt64);
  return Schema("lineitem_test", std::move(cols), 0, 1);
}

std::vector<Row> GenerateRows(size_t n) {
  static constexpr const char* kFlags[3] = {"A", "N", "R"};
  static constexpr const char* kStatus[2] = {"F", "O"};
  std::vector<Row> rows;
  rows.reserve(n);
  uint64_t rng = 0x123456789abcdef0ULL;
  for (size_t i = 0; i < n; ++i) {
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    const int64_t orderkey = static_cast<int64_t>(i / 4 + 1);
    const int64_t qty = static_cast<int64_t>((rng % 50) + 1) * 100;
    const int64_t ext = static_cast<int64_t>((rng >> 8) % 9000000) + 100000;
    const int64_t disc = static_cast<int64_t>((rng >> 24) % 11);
    const int64_t tax = static_cast<int64_t>((rng >> 32) % 9);
    const int64_t shipdate = 8000 + static_cast<int64_t>((rng >> 40) % 2500);
    std::string rf = kFlags[(rng >> 52) % 3];
    std::string ls = kStatus[(rng >> 56) % 2];
    rows.emplace_back(
        std::vector<Value>{Value(orderkey), Value(qty), Value(ext), Value(disc),
                           Value(tax), Value(shipdate), Value(std::move(rf)),
                           Value(std::move(ls)), Value(int64_t{42})});
  }
  return rows;
}

TEST(PaxCompressedJitTest, SingleColumnFilterCountSumMatchesScalar) {
  const Schema sc = MakeLineitemLikeSchema();
  const auto rows = GenerateRows(2500);
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  const std::vector<PaxIntRangePred> preds = {
      {.col = 0, .has_lo = true, .lo = 100, .has_hi = true, .hi = 450},
      {.col = 1,
       .has_lo = false,
       .has_hi = true,
       .hi_inclusive = false,
       .hi = 2400},
      {.col = 2,
       .has_lo = true,
       .lo_inclusive = false,
       .lo = 5000000,
       .has_hi = false},
      {.col = 3, .has_lo = true, .lo = 5, .has_hi = true, .hi = 7},
      {.col = 5,
       .has_lo = true,
       .lo = 8766,
       .has_hi = true,
       .hi_inclusive = false,
       .hi = 9131},
      {.col = 8, .has_lo = true, .lo = 42, .has_hi = true, .hi = 42},
      {.col = 8, .has_lo = true, .lo = 99, .has_hi = true, .hi = 99},
  };

  for (const auto& pred : preds) {
    uint64_t expected_cnt = 0;
    __int128 expected_sum = 0;
    for (const Row& r : rows) {
      const int64_t v = r[pred.col].value.int_value;
      const bool lo_ok =
          !pred.has_lo || (pred.lo_inclusive ? v >= pred.lo : v > pred.lo);
      const bool hi_ok =
          !pred.has_hi || (pred.hi_inclusive ? v <= pred.hi : v < pred.hi);
      if (lo_ok && hi_ok) {
        ++expected_cnt;
        expected_sum += v;
      }
    }

    const auto got = PaxCompressedJit::FilterCountSumColumn(chunk, pred);

    EXPECT_EQ(got.count, expected_cnt) << "col=" << pred.col;
    EXPECT_EQ(got.sum, expected_sum) << "col=" << pred.col;
    if (PaxCompressedJit::IsAvailable()) {
      EXPECT_EQ(got.stats.rgs_fallback, 0U) << "col=" << pred.col;
    }
  }
}

TEST(PaxCompressedJitTest, VarcharOpDictInFilterMatchesScalar) {
  const Schema sc = MakeLineitemLikeSchema();
  const auto rows = GenerateRows(2500);
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  uint64_t expected = 0;
  for (const Row& r : rows) {
    if (r[6].value.varchar_value == "A" || r[6].value.varchar_value == "R") {
      ++expected;
    }
  }

  const auto got = PaxCompressedJit::FilterCountVarcharIn(
      chunk, PaxVarcharInPred{.col = 6, .values = {"A", "R"}});

  EXPECT_EQ(got.count, expected);
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(got.stats.rgs_fallback, 0U);
  }
}

TEST(PaxCompressedJitTest, FusedFilterAggregateQ6AndQ14MatchScalar) {
  const Schema sc = MakeLineitemLikeSchema();
  const auto rows = GenerateRows(2500);
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  const std::vector<PaxIntRangePred> q6_preds = {
      {.col = 5,
       .has_lo = true,
       .lo = 8766,
       .has_hi = true,
       .hi_inclusive = false,
       .hi = 9131},
      {.col = 3, .has_lo = true, .lo = 5, .has_hi = true, .hi = 7},
      {.col = 1,
       .has_lo = false,
       .has_hi = true,
       .hi_inclusive = false,
       .hi = 2400},
  };
  const std::vector<AggTerm> q6_terms = {{.coeff = 1, .cols = {2, 3}}};
  const std::vector<AggTerm> q14_terms = {
      {.coeff = 100, .cols = {2}},
      {.coeff = -1, .cols = {2, 3}},
  };

  uint64_t exp_q6_cnt = 0;
  __int128 exp_q6_sum = 0;
  __int128 exp_q14_sum = 0;
  for (const Row& r : rows) {
    const int64_t sd = r[5].value.int_value;
    const int64_t disc = r[3].value.int_value;
    const int64_t qty = r[1].value.int_value;
    const int64_t ext = r[2].value.int_value;
    if (sd >= 8766 && sd < 9131 && disc >= 5 && disc <= 7 && qty < 2400) {
      ++exp_q6_cnt;
      exp_q6_sum += static_cast<__int128>(ext) * disc;
      exp_q14_sum += static_cast<__int128>(ext) * (100 - disc);
    }
  }

  const auto got_q6 =
      PaxCompressedJit::FusedFilterAggregate(chunk, q6_preds, {}, q6_terms);
  const auto got_q14 =
      PaxCompressedJit::FusedFilterAggregate(chunk, q6_preds, {}, q14_terms);

  EXPECT_EQ(got_q6.count, exp_q6_cnt);
  EXPECT_EQ(got_q6.sum, exp_q6_sum);
  EXPECT_EQ(got_q14.count, exp_q6_cnt);
  EXPECT_EQ(got_q14.sum, exp_q14_sum);
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(got_q6.stats.rgs_fallback, 0U);
    EXPECT_EQ(got_q14.stats.rgs_fallback, 0U);
  }
}

TEST(PaxCompressedJitTest, FusedTpchQ1MatchesScalar) {
  const Schema sc = MakeLineitemLikeSchema();
  const auto rows = GenerateRows(2500);
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  constexpr int64_t kShipdateLimit = 10200;
  std::map<std::pair<std::string, std::string>, PaxJitQ1Group> expected;
  for (const Row& r : rows) {
    if (r[5].value.int_value > kShipdateLimit) {
      continue;
    }
    const std::string rf(r[6].value.varchar_value);
    const std::string ls(r[7].value.varchar_value);
    auto& g = expected[{rf, ls}];
    g.returnflag = rf;
    g.linestatus = ls;
    const __int128 qty = r[1].value.int_value;
    const __int128 ext = r[2].value.int_value;
    const __int128 disc = r[3].value.int_value;
    const __int128 tax = r[4].value.int_value;
    g.sum_qty += qty;
    g.sum_base_price += ext;
    g.sum_disc_price += ext * (100 - disc);
    g.sum_charge += ext * (100 - disc) * (100 + tax);
    g.sum_disc += disc;
    ++g.count_order;
  }

  const auto got =
      PaxCompressedJit::FusedTpchQ1(chunk, 5, kShipdateLimit, 6, 7, 1, 2, 3, 4);

  ASSERT_EQ(got.groups.size(), expected.size());
  for (const auto& g : got.groups) {
    const auto it = expected.find({g.returnflag, g.linestatus});
    ASSERT_NE(it, expected.end());
    EXPECT_EQ(g.count_order, it->second.count_order);
    EXPECT_EQ(g.sum_qty, it->second.sum_qty);
    EXPECT_EQ(g.sum_base_price, it->second.sum_base_price);
    EXPECT_EQ(g.sum_disc_price, it->second.sum_disc_price);
    EXPECT_EQ(g.sum_charge, it->second.sum_charge);
    EXPECT_EQ(g.sum_disc, it->second.sum_disc);
  }
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(got.stats.rgs_fallback, 0U);
  }
}

TEST(PaxCompressedJitTest, AlpDoubleFilterAndTpchQ1ParallelMatchScalar) {
  std::vector<Column> cols;
  cols.emplace_back(ColumnName("__rowid"), ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  cols.emplace_back(ColumnName("l_quantity"), ValueType::kDouble);
  cols.emplace_back(ColumnName("l_extendedprice"), ValueType::kDouble);
  cols.emplace_back(ColumnName("l_discount"), ValueType::kDouble);
  cols.emplace_back(ColumnName("l_tax"), ValueType::kDouble);
  cols.emplace_back(ColumnName("l_shipdate"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_returnflag"), ValueType::kVarChar);
  cols.emplace_back(ColumnName("l_linestatus"), ValueType::kVarChar);
  const Schema sc("lineitem_dbl_test", std::move(cols), 0, 1);

  static constexpr const char* kFlags[3] = {"A", "N", "R"};
  static constexpr const char* kStatus[2] = {"F", "O"};
  std::vector<Row> rows;
  constexpr size_t kN = 20000;
  rows.reserve(kN);
  uint64_t rng = 0xabcdef123456789ULL;
  for (size_t i = 0; i < kN; ++i) {
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    const double qty = static_cast<double>((rng % 50) + 1);
    const double ext =
        static_cast<double>(((rng >> 8) % 9000000) + 100000) / 100.0;
    const double disc = static_cast<double>((rng >> 24) % 11) / 100.0;
    const double tax = static_cast<double>((rng >> 32) % 9) / 100.0;
    const int64_t sd = 8000 + static_cast<int64_t>((rng >> 40) % 2500);
    std::string rf = kFlags[(rng >> 52) % 3];
    std::string ls = kStatus[(rng >> 56) % 2];
    rows.emplace_back(std::vector<Value>{
        Value(static_cast<int64_t>(i)), Value(qty), Value(ext), Value(disc),
        Value(tax), Value(sd), Value(std::move(rf)), Value(std::move(ls))});
  }
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  const std::vector<PaxIntRangePred> q6_ip = {
      {.col = 5,
       .has_lo = true,
       .lo = 8766,
       .has_hi = true,
       .hi_inclusive = false,
       .hi = 9131},
  };
  const std::vector<PaxDoubleRangePred> q6_dp = {
      {.col = 3,
       .has_lo = true,
       .lo = 0.08 - 0.01,
       .has_hi = true,
       .hi = 0.08 + 0.01},
      {.col = 1,
       .has_lo = false,
       .has_hi = true,
       .hi_inclusive = false,
       .hi = 25.0},
  };
  const PaxDoubleAggSpec q6_agg{
      .shape = PaxDoubleAggShape::kMulTwoCols, .col0 = 2, .col1 = 3};

  uint64_t exp_q6_cnt = 0;
  double exp_q6_sum = 0.0;
  std::map<std::pair<std::string, std::string>, PaxJitQ1DoubleGroup> exp_q1;
  constexpr int64_t kQ1Limit = 10200;
  for (const Row& r : rows) {
    const double qty = r[1].value.double_value;
    const double ext = r[2].value.double_value;
    const double disc = r[3].value.double_value;
    const double tax = r[4].value.double_value;
    const int64_t sd = r[5].value.int_value;
    if (sd >= 8766 && sd < 9131 && disc >= (0.08 - 0.01) &&
        disc <= (0.08 + 0.01) && qty < 25.0) {
      ++exp_q6_cnt;
      exp_q6_sum += ext * disc;
    }
    if (sd <= kQ1Limit) {
      std::string rf(r[6].value.varchar_value);
      std::string ls(r[7].value.varchar_value);
      auto& g = exp_q1[{rf, ls}];
      g.returnflag = rf;
      g.linestatus = ls;
      g.sum_qty += qty;
      g.sum_base_price += ext;
      g.sum_disc_price += ext * (1.0 - disc);
      g.sum_charge += ext * (1.0 - disc) * (1.0 + tax);
      g.sum_disc += disc;
      ++g.count_order;
    }
  }

  const auto got_q6 = PaxCompressedJit::FusedDoubleFilterAggregate(
      chunk, q6_ip, q6_dp, {}, q6_agg, /*threads=*/4);
  const auto got_q1 = PaxCompressedJit::FusedTpchQ1Double(
      chunk, 5, kQ1Limit, 6, 7, 1, 2, 3, 4, /*threads=*/4);

  EXPECT_EQ(got_q6.count, exp_q6_cnt);
  EXPECT_NEAR(got_q6.sum, exp_q6_sum, std::abs(exp_q6_sum) * 1e-11 + 1e-7);
  ASSERT_EQ(got_q1.groups.size(), exp_q1.size());
  for (const auto& g : got_q1.groups) {
    const auto& e = exp_q1.at({g.returnflag, g.linestatus});
    EXPECT_EQ(g.count_order, e.count_order);
    EXPECT_NEAR(g.sum_qty, e.sum_qty, std::abs(e.sum_qty) * 1e-11 + 1e-7);
    EXPECT_NEAR(g.sum_base_price, e.sum_base_price,
                std::abs(e.sum_base_price) * 1e-11 + 1e-7);
    EXPECT_NEAR(g.sum_disc_price, e.sum_disc_price,
                std::abs(e.sum_disc_price) * 1e-11 + 1e-7);
    EXPECT_NEAR(g.sum_charge, e.sum_charge,
                std::abs(e.sum_charge) * 1e-11 + 1e-7);
    EXPECT_NEAR(g.sum_disc, e.sum_disc, std::abs(e.sum_disc) * 1e-11 + 1e-7);
  }
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(got_q6.stats.rgs_fallback, 0U);
    EXPECT_EQ(got_q1.stats.rgs_fallback, 0U);
  }
}

TEST(PaxCompressedJitTest, FilterRowIndicesMatchesScalarInParallel) {
  std::vector<Column> cols;
  cols.emplace_back(ColumnName("__rowid"), ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  cols.emplace_back(ColumnName("l_quantity"), ValueType::kDouble);
  cols.emplace_back(ColumnName("l_shipdate"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_shipmode"), ValueType::kVarChar);
  cols.emplace_back(ColumnName("l_shipinstruct"), ValueType::kVarChar);
  const Schema sc("lineitem_prefilter_test", std::move(cols), 0, 1);

  static constexpr const char* kModes[7] = {"REG AIR", "AIR",  "RAIL", "SHIP",
                                            "TRUCK",   "MAIL", "FOB"};
  static constexpr const char* kInstr[4] = {"DELIVER IN PERSON", "COLLECT COD",
                                            "NONE", "TAKE BACK RETURN"};
  std::vector<Row> rows;
  constexpr size_t kN = 20000;
  rows.reserve(kN);
  uint64_t rng = 0xfeedfacecafebeefULL;
  for (size_t i = 0; i < kN; ++i) {
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    const double qty = static_cast<double>((rng % 50) + 1);
    const int64_t sd = 8000 + static_cast<int64_t>((rng >> 16) % 2500);
    std::string mode = kModes[(rng >> 32) % 7];
    std::string instr = kInstr[(rng >> 40) % 4];
    rows.emplace_back(std::vector<Value>{
        Value(static_cast<int64_t>(i)), Value(qty), Value(sd),
        Value(std::move(mode)), Value(std::move(instr))});
  }
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  std::vector<uint32_t> expected;
  for (size_t i = 0; i < kN; ++i) {
    const double qty = rows[i][1].value.double_value;
    const int64_t sd = rows[i][2].value.int_value;
    const std::string_view mode = rows[i][3].value.varchar_value;
    const std::string_view instr = rows[i][4].value.varchar_value;
    if (qty >= 1.0 && qty <= 30.0 && sd >= 8500 && sd <= 9500 &&
        (mode == "AIR" || mode == "REG AIR") && instr == "DELIVER IN PERSON") {
      expected.push_back(static_cast<uint32_t>(i));
    }
  }

  const std::vector<PaxIntRangePred> ip = {
      {.col = 2, .has_lo = true, .lo = 8500, .has_hi = true, .hi = 9500}};
  const std::vector<PaxDoubleRangePred> dp = {
      {.col = 1, .has_lo = true, .lo = 1.0, .has_hi = true, .hi = 30.0}};
  const std::vector<PaxVarcharInPred> sp = {
      {.col = 3, .values = {"AIR", "REG AIR"}},
      {.col = 4, .values = {"DELIVER IN PERSON"}}};

  const auto got =
      PaxCompressedJit::FilterRowIndices(chunk, ip, dp, sp, /*threads=*/4);

  EXPECT_EQ(got.row_indices, expected);
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(got.stats.rgs_fallback, 0U);
  }
}

TEST(PaxCompressedJitTest, All68SchemesDirectCompressedJitParity) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM ORC JIT not enabled";
  }

  constexpr uint32_t kN = 512;
  std::vector<int64_t> mono(kN);
  std::vector<int64_t> runs(kN);
  std::vector<int64_t> two_val(kN);
  std::vector<int64_t> skewed(kN);
  std::vector<int64_t> lanes(kN);
  std::vector<int64_t> sparse_vals(kN, 0);
  std::vector<uint8_t> sparse_nulls(kN, 1);
  for (uint32_t i = 0; i < kN; ++i) {
    mono[i] = 1000 + static_cast<int64_t>(i) * 3;
    runs[i] = 50 + static_cast<int64_t>(i / 16) * 7;
    two_val[i] = (i % 5 == 0) ? 10 : 20;
    skewed[i] = (i % 17 == 0) ? (200 + static_cast<int64_t>(i % 7)) : 42;
    lanes[i] = (i % 2 == 0) ? (100 + static_cast<int64_t>(i / 2) * 5)
                            : (5000 + static_cast<int64_t>(i / 2) * 11);
    if (i % 12 == 0) {
      sparse_vals[i] = 100 + static_cast<int64_t>(i);
      sparse_nulls[i] = 0;
    }
  }
  const std::vector<int64_t> const_vals(kN, 777);

  auto check_int_scheme =
      [&](const char* name, const std::vector<int64_t>& vals,
          std::span<const uint8_t> nulls, int64_t lo, int64_t hi) {
        setenv("TINYLAMB_FORCE_SCHEME", name, 1);
        const PaxNativeBlock blk =
            EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, nulls);
        unsetenv("TINYLAMB_FORCE_SCHEME");
        ASSERT_EQ(blk.subs.size(), 1U) << "scheme=" << name;

        uint64_t exp_cnt = 0;
        __int128 exp_sum = 0;
        for (uint32_t i = 0; i < vals.size(); ++i) {
          const int64_t v = (!nulls.empty() && nulls[i] != 0) ? 0 : vals[i];
          if (v >= lo && v <= hi) {
            ++exp_cnt;
            exp_sum += static_cast<__int128>(v);
          }
        }

        const PaxIntRangePred pred{
            .col = 0, .has_lo = true, .lo = lo, .has_hi = true, .hi = hi};
        const auto res = PaxCompressedJit::FilterCountSumBlock(blk, pred);
        EXPECT_EQ(res.count, exp_cnt) << "scheme=" << name;
        EXPECT_EQ(res.sum, exp_sum) << "scheme=" << name;
        EXPECT_EQ(res.stats.rgs_fallback, 0U) << "scheme=" << name;

        alignas(64) std::array<uint64_t, 16> mask{};
        PaxJitStats mst;
        const uint32_t alive = PaxCompressedJit::FilterMaskSubRegion(
            blk.subs[0], pred, /*and_mode=*/false, mask.data(), &mst);
        EXPECT_EQ(alive, exp_cnt) << "mask scheme=" << name;
        EXPECT_EQ(mst.rgs_fallback, 0U) << "mask scheme=" << name;
      };

  for (const char* name :
       {"PLAIN",     "FORBP",     "DICT",        "DELTAFP",       "BITWEAVE",
        "ELIASFANO", "WAVELET",   "DELTAFOR",    "DELTABITWEAVE", "BYTESLICE",
        "PFOR",      "DDRICE",    "DELTAVARINT", "OPDICT",        "RLEDICT",
        "RLEX",      "DICTX",     "ARITH",       "ANSFOR",        "OPRLE",
        "PBITS",     "INTERP",    "RLEBP",       "DELTAPFOR",     "WAVELETR",
        "QPP",       "BP128",     "RLE8",        "RLEDELTA",      "PLA",
        "SIMPLE8B",  "RLEIDX",    "STREAMVBYTE", "HUFFDICT",      "D2PFOR",
        "SIMDFOR",   "DELTASIMD", "S4",          "MOD",           "TILEDICT",
        "SORTDICT",  "POSTINGS",  "FASTPFOR",    "DELTAFASTPFOR"}) {
    check_int_scheme(name, mono, {}, 1200, 2000);
  }
  check_int_scheme("CONST", const_vals, {}, 700, 800);
  check_int_scheme("RLE", runs, {}, 60, 150);
  check_int_scheme("BITMAP", two_val, {}, 10, 15);
  check_int_scheme("WAH", two_val, {}, 15, 25);
  check_int_scheme("FREQ", skewed, {}, 40, 205);
  check_int_scheme("TOPK", skewed, {}, 40, 205);
  check_int_scheme("LANES", lanes, {}, 150, 5500);
  check_int_scheme("SPARSE", sparse_vals, sparse_nulls, 100, 500);

  std::vector<int64_t> dbl_bits(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    const double d = static_cast<double>(100 + (i % 97)) / 10.0;
    std::memcpy(&dbl_bits[i], &d, sizeof(d));
  }
  for (const char* name :
       {"PLAIN", "XORFOR", "GORILLA", "CHIMP", "ALP", "XORFORC", "GORILLAC",
        "CHIMPC", "CHIMP128", "ALPRDTANS", "PATAS", "SFOR", "EXPFOR"}) {
    setenv("TINYLAMB_FORCE_SCHEME", name, 1);
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl_bits, {});
    unsetenv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "dbl scheme=" << name;

    uint64_t exp_cnt = 0;
    double exp_sum = 0.0;
    for (uint32_t i = 0; i < kN; ++i) {
      double d = 0.0;
      std::memcpy(&d, &dbl_bits[i], sizeof(d));
      if (d >= 12.0 && d <= 16.5) {
        ++exp_cnt;
        exp_sum += d;
      }
    }
    const PaxDoubleRangePred dpred{.col = 0,
                                   .has_lo = true,
                                   .lo_inclusive = true,
                                   .lo = 12.0,
                                   .has_hi = true,
                                   .hi_inclusive = true,
                                   .hi = 16.5};
    const auto res = PaxCompressedJit::FilterCountSumDoubleBlock(blk, dpred);
    EXPECT_EQ(res.count, exp_cnt) << "dbl scheme=" << name;
    EXPECT_NEAR(res.sum, exp_sum, 1e-9) << "dbl scheme=" << name;
    EXPECT_EQ(res.stats.rgs_fallback, 0U) << "dbl scheme=" << name;

    alignas(64) std::array<uint64_t, 16> mask{};
    PaxJitStats mst;
    const uint32_t alive = PaxCompressedJit::FilterMaskDoubleSubRegion(
        blk.subs[0], dpred, /*and_mode=*/false, mask.data(), &mst);
    EXPECT_EQ(alive, exp_cnt) << "dbl mask scheme=" << name;
    EXPECT_EQ(mst.rgs_fallback, 0U) << "dbl mask scheme=" << name;
  }

  std::vector<uint8_t> vc_bytes;
  std::vector<uint32_t> vc_ends;
  vc_ends.reserve(kN);
  std::vector<std::string> vc_strs;
  vc_strs.reserve(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    std::string s = "https://example.org/order_" +
                    std::to_string(1000 + (i % 120)) + "/item";
    vc_strs.push_back(s);
    vc_bytes.insert(vc_bytes.end(), reinterpret_cast<const uint8_t*>(s.data()),
                    reinterpret_cast<const uint8_t*>(s.data()) + s.size());
    vc_ends.push_back(static_cast<uint32_t>(vc_bytes.size()));
  }
  const PaxVarcharInPred spred{
      .col = 0,
      .values = {"https://example.org/order_1005/item",
                 "https://example.org/order_1042/item"}};
  uint64_t exp_vc_cnt = 0;
  for (const auto& s : vc_strs) {
    if (s == spred.values[0] || s == spred.values[1]) {
      ++exp_vc_cnt;
    }
  }
  for (const char* name : {"PLAIN", "DICT", "OPDICT", "FSST", "FRONTCODE",
                           "DICTX", "TEMPLATE", "DSTREAM"}) {
    setenv("TINYLAMB_FORCE_SCHEME", name, 1);
    const PaxNativeBlock blk =
        EncodePaxNativeVarcharBlock(vc_bytes, vc_ends, {}, kN);
    unsetenv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "vc scheme=" << name;

    const auto res = PaxCompressedJit::FilterCountVarcharInBlock(blk, spred);
    EXPECT_EQ(res.count, exp_vc_cnt) << "vc scheme=" << name;
    EXPECT_EQ(res.stats.rgs_fallback, 0U) << "vc scheme=" << name;
  }
}

}  // namespace
}  // namespace tinylamb
