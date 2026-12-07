/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/pax_jit.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <format>
#include <map>
#include <numbers>
#include <string>
#include <string_view>
#include <tuple>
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

void SetTestEnv(const char* name, const char* value) {
  setenv(name, value, 1);  // NOLINT(concurrency-mt-unsafe) test-only env toggle
}

void UnsetTestEnv(const char* name) {
  unsetenv(name);  // NOLINT(concurrency-mt-unsafe) test-only env toggle
}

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
  return {std::move(blob), std::move(index), 1};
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
  return {"lineitem_test", std::move(cols), 0, 1};
}

std::vector<Row> GenerateRows(size_t n) {
  static constexpr std::array<const char*, 3> kFlags = {"A", "N", "R"};
  static constexpr std::array<const char*, 2> kStatus = {"F", "O"};
  std::vector<Row> rows;
  rows.reserve(n);
  uint64_t rng = 0x123456789abcdef0ULL;
  for (size_t i = 0; i < n; ++i) {
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    const auto orderkey = static_cast<int64_t>((i / 4) + 1);
    const int64_t qty = static_cast<int64_t>((rng % 50) + 1) * 100;
    const int64_t ext = static_cast<int64_t>((rng >> 8) % 9000000) + 100000;
    const auto disc = static_cast<int64_t>((rng >> 24) % 11);
    const auto tax = static_cast<int64_t>((rng >> 32) % 9);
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

  static constexpr std::array<const char*, 3> kFlags = {"A", "N", "R"};
  static constexpr std::array<const char*, 2> kStatus = {"F", "O"};
  std::vector<Row> rows;
  constexpr size_t kN = 20000;
  rows.reserve(kN);
  uint64_t rng = 0xabcdef123456789ULL;
  for (size_t i = 0; i < kN; ++i) {
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    const auto qty = static_cast<double>((rng % 50) + 1);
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
  EXPECT_NEAR(got_q6.sum, exp_q6_sum, (std::abs(exp_q6_sum) * 1e-11) + 1e-7);
  ASSERT_EQ(got_q1.groups.size(), exp_q1.size());
  for (const auto& g : got_q1.groups) {
    const auto& e = exp_q1.at({g.returnflag, g.linestatus});
    EXPECT_EQ(g.count_order, e.count_order);
    EXPECT_NEAR(g.sum_qty, e.sum_qty, (std::abs(e.sum_qty) * 1e-11) + 1e-7);
    EXPECT_NEAR(g.sum_base_price, e.sum_base_price,
                (std::abs(e.sum_base_price) * 1e-11) + 1e-7);
    EXPECT_NEAR(g.sum_disc_price, e.sum_disc_price,
                (std::abs(e.sum_disc_price) * 1e-11) + 1e-7);
    EXPECT_NEAR(g.sum_charge, e.sum_charge,
                (std::abs(e.sum_charge) * 1e-11) + 1e-7);
    EXPECT_NEAR(g.sum_disc, e.sum_disc, (std::abs(e.sum_disc) * 1e-11) + 1e-7);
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

  static constexpr std::array<const char*, 7> kModes = {
      "REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"};
  static constexpr std::array<const char*, 4> kInstr = {
      "DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN"};
  std::vector<Row> rows;
  constexpr size_t kN = 20000;
  rows.reserve(kN);
  uint64_t rng = 0xfeedfacecafebeefULL;
  for (size_t i = 0; i < kN; ++i) {
    rng ^= rng << 13;
    rng ^= rng >> 7;
    rng ^= rng << 17;
    const auto qty = static_cast<double>((rng % 50) + 1);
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
  std::vector<int64_t> pla_vals(kN);
  std::vector<int64_t> mod_vals(kN);
  std::vector<int64_t> sparse_vals(kN, 0);
  std::vector<uint8_t> sparse_nulls(kN, 1);
  for (uint32_t i = 0; i < kN; ++i) {
    mono[i] = 1000 + (static_cast<int64_t>(i) * 3);
    runs[i] = 50 + (static_cast<int64_t>(i / 16) * 7);
    two_val[i] = (i % 5 == 0) ? 10 : 20;
    skewed[i] = (i % 17 == 0) ? (200 + static_cast<int64_t>(i % 7)) : 42;
    lanes[i] = (i % 2 == 0) ? (100 + (static_cast<int64_t>(i / 2) * 5))
                            : (5000 + (static_cast<int64_t>(i / 2) * 11));
    pla_vals[i] = (i < kN / 2)
                      ? (100 + (static_cast<int64_t>(i) * 3))
                      : (4000 + (static_cast<int64_t>(i - (kN / 2)) * 11));
    mod_vals[i] = (7 + (static_cast<int64_t>(i) * 11)) % 53;
    if (i % 12 == 0) {
      sparse_vals[i] = 100 + static_cast<int64_t>(i);
      sparse_nulls[i] = 0;
    }
  }
  const std::vector<int64_t> const_vals(kN, 777);

  std::array<bool, kPaxSchemeCount> covered_ids{};

  auto check_int_scheme = [&](const char* name,
                              PaxChunk::Scheme expected_scheme,
                              const std::vector<int64_t>& vals,
                              std::span<const uint8_t> nulls, int64_t lo,
                              int64_t hi) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", name);
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, nulls);
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "scheme=" << name;
    EXPECT_EQ(blk.subs[0].scheme, expected_scheme)
        << "forced scheme=" << name
        << " actually stored id=" << static_cast<int>(blk.subs[0].scheme);
    covered_ids[static_cast<size_t>(blk.subs[0].scheme)] = true;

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
    const bool expect_direct_int =
        expected_scheme == PaxChunk::Scheme::kConst ||
        expected_scheme == PaxChunk::Scheme::kPlain ||
        expected_scheme == PaxChunk::Scheme::kForBp ||
        expected_scheme == PaxChunk::Scheme::kBitWeave ||
        expected_scheme == PaxChunk::Scheme::kRle ||
        expected_scheme == PaxChunk::Scheme::kBitmap;
    if (expect_direct_int && expected_scheme != PaxChunk::Scheme::kRle) {
      EXPECT_GT(res.stats.rgs_jit_direct_compressed, 0U) << "scheme=" << name;
      EXPECT_EQ(res.stats.rgs_jit_decompressed, 0U) << "scheme=" << name;
    } else {
      EXPECT_GT(res.stats.rgs_jit_direct_compressed +
                    res.stats.rgs_jit_decompressed +
                    res.stats.rgs_pruned_empty + res.stats.rgs_pruned_full,
                0U)
          << "scheme=" << name;
    }

    alignas(64) std::array<uint64_t, 16> mask{};
    PaxJitStats mst;
    const uint32_t alive = PaxCompressedJit::FilterMaskSubRegion(
        blk.subs[0], pred, /*and_mode=*/false, mask.data(), &mst);
    EXPECT_EQ(alive, exp_cnt) << "mask scheme=" << name;
    EXPECT_EQ(mst.rgs_fallback, 0U) << "mask scheme=" << name;
    if (expect_direct_int && expected_scheme != PaxChunk::Scheme::kRle) {
      EXPECT_GT(mst.rgs_jit_direct_compressed, 0U) << "mask scheme=" << name;
      EXPECT_EQ(mst.rgs_jit_decompressed, 0U) << "mask scheme=" << name;
    }
  };

  const std::vector<std::pair<const char*, PaxChunk::Scheme>> mono_schemes = {
      {"PLAIN", PaxChunk::Scheme::kPlain},
      {"FORBP", PaxChunk::Scheme::kForBp},
      {"DICT", PaxChunk::Scheme::kDict},
      {"DELTAFP", PaxChunk::Scheme::kDeltaFp},
      {"BITWEAVE", PaxChunk::Scheme::kBitWeave},
      {"ELIASFANO", PaxChunk::Scheme::kEliasFano},
      {"WAVELET", PaxChunk::Scheme::kWavelet},
      {"DELTAFOR", PaxChunk::Scheme::kDeltaFor},
      {"DELTABITWEAVE", PaxChunk::Scheme::kDeltaBitweave},
      {"BYTESLICE", PaxChunk::Scheme::kByteSlice},
      {"PFOR", PaxChunk::Scheme::kPfor},
      {"DDRICE", PaxChunk::Scheme::kDdRice},
      {"DELTAVARINT", PaxChunk::Scheme::kDeltaVarint},
      {"OPDICT", PaxChunk::Scheme::kOpDict},
      {"RLEDICT", PaxChunk::Scheme::kRleDict},
      {"RLEX", PaxChunk::Scheme::kRleX},
      {"DICTX", PaxChunk::Scheme::kDictX},
      {"ARITH", PaxChunk::Scheme::kArith},
      {"ANSFOR", PaxChunk::Scheme::kAnsFor},
      {"PBITS", PaxChunk::Scheme::kPBitS},
      {"INTERP", PaxChunk::Scheme::kInterp},
      {"DELTAPFOR", PaxChunk::Scheme::kDeltaPfor},
      {"WAVELETR", PaxChunk::Scheme::kWaveletR},
      {"QPP", PaxChunk::Scheme::kQpp},
      {"BP128", PaxChunk::Scheme::kBp128},
      {"RLE8", PaxChunk::Scheme::kRle8},
      {"RLEDELTA", PaxChunk::Scheme::kRleDelta},
      {"SIMPLE8B", PaxChunk::Scheme::kSimple8b},
      {"RLEIDX", PaxChunk::Scheme::kRleIdx},
      {"STREAMVBYTE", PaxChunk::Scheme::kStreamVByte},
      {"HUFFDICT", PaxChunk::Scheme::kHuffDict},
      {"D2PFOR", PaxChunk::Scheme::kD2Pfor},
      {"SIMDFOR", PaxChunk::Scheme::kSimdFor},
      {"DELTASIMD", PaxChunk::Scheme::kDeltaSimd},
      {"S4", PaxChunk::Scheme::kS4},
      {"TILEDICT", PaxChunk::Scheme::kTileDict},
      {"SORTDICT", PaxChunk::Scheme::kSortDict},
      {"FASTPFOR", PaxChunk::Scheme::kFastPfor},
      {"DELTAFASTPFOR", PaxChunk::Scheme::kDeltaFastPfor},
  };
  for (const auto& [name, scheme] : mono_schemes) {
    check_int_scheme(name, scheme, mono, {}, 1200, 2000);
  }
  check_int_scheme("CONST", PaxChunk::Scheme::kConst, const_vals, {}, 700, 800);
  check_int_scheme("RLE", PaxChunk::Scheme::kRle, runs, {}, 60, 150);
  check_int_scheme("OPRLE", PaxChunk::Scheme::kOpRle, runs, {}, 60, 150);
  check_int_scheme("RLEBP", PaxChunk::Scheme::kRleBp, runs, {}, 60, 150);
  check_int_scheme("PLA", PaxChunk::Scheme::kPla, pla_vals, {}, 200, 5000);
  check_int_scheme("MOD", PaxChunk::Scheme::kMod, mod_vals, {}, 10, 35);
  check_int_scheme("POSTINGS", PaxChunk::Scheme::kPostings, skewed, {}, 40,
                   205);
  check_int_scheme("BITMAP", PaxChunk::Scheme::kBitmap, two_val, {}, 10, 15);
  check_int_scheme("WAH", PaxChunk::Scheme::kWah, two_val, {}, 15, 25);
  check_int_scheme("FREQ", PaxChunk::Scheme::kFreq, skewed, {}, 40, 205);
  check_int_scheme("TOPK", PaxChunk::Scheme::kTopk, skewed, {}, 40, 205);
  check_int_scheme("LANES", PaxChunk::Scheme::kLane, lanes, {}, 150, 5500);
  check_int_scheme("SPARSE", PaxChunk::Scheme::kSparse, sparse_vals,
                   sparse_nulls, 100, 500);

  std::vector<int64_t> dbl_bits(kN);
  std::vector<int64_t> sfor_dbl_bits(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    const double d = static_cast<double>(100 + (i % 97)) / 10.0;
    std::memcpy(&dbl_bits[i], &d, sizeof(d));
    const uint32_t bucket = (i / 64U) * 64U;
    const double sd = 1024.0 + static_cast<double>(bucket) +
                      (static_cast<double>(i % 64) * 0.0001);
    std::memcpy(&sfor_dbl_bits[i], &sd, sizeof(sd));
  }
  const std::vector<std::pair<const char*, PaxChunk::Scheme>> dbl_schemes = {
      {"PLAIN", PaxChunk::Scheme::kPlain},
      {"XORFOR", PaxChunk::Scheme::kXorFor},
      {"GORILLA", PaxChunk::Scheme::kGorilla},
      {"CHIMP", PaxChunk::Scheme::kChimp},
      {"ALP", PaxChunk::Scheme::kAlp},
      {"XORFORC", PaxChunk::Scheme::kXorForC},
      {"GORILLAC", PaxChunk::Scheme::kGorillaC},
      {"CHIMPC", PaxChunk::Scheme::kChimpC},
      {"CHIMP128", PaxChunk::Scheme::kChimp128},
      {"ALPRDTANS", PaxChunk::Scheme::kAlpRdTans},
      {"PATAS", PaxChunk::Scheme::kPatas},
      {"SFOR", PaxChunk::Scheme::kSfor},
      {"EXPFOR", PaxChunk::Scheme::kExpFor},
  };
  for (const auto& [name, scheme] : dbl_schemes) {
    const auto& use_bits =
        (scheme == PaxChunk::Scheme::kSfor) ? sfor_dbl_bits : dbl_bits;
    const double dlo = (scheme == PaxChunk::Scheme::kSfor) ? 1080.0 : 12.0;
    const double dhi = (scheme == PaxChunk::Scheme::kSfor) ? 1300.0 : 16.5;
    SetTestEnv("TINYLAMB_FORCE_SCHEME", name);
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kDouble, false, use_bits, {});
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "dbl scheme=" << name;
    EXPECT_EQ(blk.subs[0].scheme, scheme)
        << "forced dbl scheme=" << name
        << " actually stored id=" << static_cast<int>(blk.subs[0].scheme);
    covered_ids[static_cast<size_t>(blk.subs[0].scheme)] = true;

    uint64_t exp_cnt = 0;
    double exp_sum = 0.0;
    for (uint32_t i = 0; i < kN; ++i) {
      double d = 0.0;
      std::memcpy(&d, &use_bits[i], sizeof(d));
      if (d >= dlo && d <= dhi) {
        ++exp_cnt;
        exp_sum += d;
      }
    }
    const PaxDoubleRangePred dpred{.col = 0,
                                   .has_lo = true,
                                   .lo_inclusive = true,
                                   .lo = dlo,
                                   .has_hi = true,
                                   .hi_inclusive = true,
                                   .hi = dhi};
    const auto res = PaxCompressedJit::FilterCountSumDoubleBlock(blk, dpred);
    EXPECT_EQ(res.count, exp_cnt) << "dbl scheme=" << name;
    EXPECT_NEAR(res.sum, exp_sum, 1e-9) << "dbl scheme=" << name;
    EXPECT_EQ(res.stats.rgs_fallback, 0U) << "dbl scheme=" << name;
    if (scheme == PaxChunk::Scheme::kChimp128 ||
        scheme == PaxChunk::Scheme::kAlpRdTans ||
        scheme == PaxChunk::Scheme::kPatas) {
      EXPECT_GT(res.stats.rgs_jit_direct_compressed, 0U)
          << "dbl scheme=" << name;
      EXPECT_EQ(res.stats.rgs_jit_decompressed, 0U) << "dbl scheme=" << name;
    } else {
      EXPECT_GT(
          res.stats.rgs_jit_direct_compressed + res.stats.rgs_jit_decompressed,
          0U)
          << "dbl scheme=" << name;
    }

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
  const std::vector<std::pair<const char*, PaxChunk::Scheme>> vc_schemes = {
      {"PLAIN", PaxChunk::Scheme::kPlain},
      {"DICT", PaxChunk::Scheme::kDict},
      {"OPDICT", PaxChunk::Scheme::kOpDict},
      {"FSST", PaxChunk::Scheme::kFsst},
      {"FRONTCODE", PaxChunk::Scheme::kFrontCode},
      {"DICTX", PaxChunk::Scheme::kDictX},
      {"TEMPLATE", PaxChunk::Scheme::kTemplate},
      {"DSTREAM", PaxChunk::Scheme::kDStream},
  };
  for (const auto& [name, scheme] : vc_schemes) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", name);
    const PaxNativeBlock blk =
        EncodePaxNativeVarcharBlock(vc_bytes, vc_ends, {}, kN);
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "vc scheme=" << name;
    EXPECT_EQ(blk.subs[0].scheme, scheme)
        << "forced vc scheme=" << name
        << " actually stored id=" << static_cast<int>(blk.subs[0].scheme);
    covered_ids[static_cast<size_t>(blk.subs[0].scheme)] = true;

    const auto res = PaxCompressedJit::FilterCountVarcharInBlock(blk, spred);
    EXPECT_EQ(res.count, exp_vc_cnt) << "vc scheme=" << name;
    EXPECT_EQ(res.stats.rgs_fallback, 0U) << "vc scheme=" << name;
  }

  for (size_t id = 0; id < kPaxSchemeCount; ++id) {
    EXPECT_TRUE(covered_ids[id])
        << "Missing real-ID coverage for scheme " << id;
  }
}

TEST(PaxCompressedJitTest, DenseBitsetAndRangeAndSparseGatherNativeBlock) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM ORC JIT not available";
  }
  constexpr uint32_t kN = 4096;  // 2 sub-regions
  std::vector<int64_t> vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    vals[i] = 2450815 + static_cast<int64_t>((i / 17) % 180);
  }
  constexpr int64_t kLo = 2450820;
  constexpr uint64_t kSpan = 160;
  std::array<uint64_t, 3> rf_bits{0, 0, 0};
  for (uint64_t off = 0; off < kSpan; ++off) {
    if ((off % 5) == 0 || (off % 11) == 0) {
      rf_bits[off >> 6] |= (uint64_t{1} << (off & 63));
    }
  }
  const PaxDenseBitsetPred rf_pred{
      .lo = kLo, .span = kSpan, .bits = rf_bits.data()};
  const PaxIntRangePred rng_pred{.col = 0,
                                 .has_lo = true,
                                 .lo_inclusive = true,
                                 .lo = 2450850,
                                 .has_hi = true,
                                 .hi_inclusive = true,
                                 .hi = 2450940};

  constexpr uint32_t kWords = (kN + 63) / 64;
  std::array<uint64_t, kWords> exp_rf{};
  std::array<uint64_t, kWords> exp_both{};
  uint32_t exp_rf_cnt = 0;
  uint32_t exp_both_cnt = 0;
  std::vector<uint32_t> sparse_rows;
  for (uint32_t i = 0; i < kN; ++i) {
    const uint64_t off =
        static_cast<uint64_t>(vals[i]) - static_cast<uint64_t>(kLo);
    const bool hit_rf =
        off < kSpan && ((rf_bits[off >> 6] >> (off & 63)) & 1ULL) != 0;
    const bool hit_rng = vals[i] >= rng_pred.lo && vals[i] <= rng_pred.hi;
    if (hit_rf) {
      exp_rf[i >> 6] |= (1ULL << (i & 63));
      ++exp_rf_cnt;
    }
    if (hit_rf && hit_rng) {
      exp_both[i >> 6] |= (1ULL << (i & 63));
      ++exp_both_cnt;
      if ((i % 3) == 0) {
        sparse_rows.push_back(i);
      }
    }
  }

  for (const char* name : {"BITWEAVE", "FOR_BP", "RLE_BP", "FREQ", "ARITH",
                           "LANE", "RLE_DELTA", "PLAIN"}) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", name);
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw)) << "scheme=" << name;

    std::array<uint64_t, kWords> mask{};
    uint32_t alive = 0;
    PaxJitStats st;
    ASSERT_TRUE(PaxCompressedJit::FilterDenseBitsetNativeBlock(
        raw, kN, rf_pred, false, mask.data(), &alive, &st))
        << "scheme=" << name;
    EXPECT_EQ(alive, exp_rf_cnt) << "scheme=" << name;
    EXPECT_EQ(mask, exp_rf) << "scheme=" << name;
    EXPECT_EQ(st.rgs_fallback, 0U) << "scheme=" << name;

    uint32_t alive2 = 0;
    ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
        raw, kN, rng_pred, true, mask.data(), &alive2, &st))
        << "scheme=" << name;
    EXPECT_EQ(alive2, exp_both_cnt) << "scheme=" << name;
    EXPECT_EQ(mask, exp_both) << "scheme=" << name;
    EXPECT_EQ(st.rgs_fallback, 0U) << "scheme=" << name;

    // Also verify AND-mode DenseBitset after Range.
    std::array<uint64_t, kWords> mask_rev{};
    uint32_t alive_r1 = 0;
    uint32_t alive_r2 = 0;
    ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
        raw, kN, rng_pred, false, mask_rev.data(), &alive_r1))
        << "scheme=" << name;
    ASSERT_TRUE(PaxCompressedJit::FilterDenseBitsetNativeBlock(
        raw, kN, rf_pred, true, mask_rev.data(), &alive_r2))
        << "scheme=" << name;
    EXPECT_EQ(alive_r2, exp_both_cnt) << "scheme=" << name;
    EXPECT_EQ(mask_rev, exp_both) << "scheme=" << name;

    // Verify sparse compressed-domain gather parity.
    std::vector<int64_t> gathered(sparse_rows.size(), 0);
    ASSERT_TRUE(
        GatherPaxNativeNumericBytes(raw, kN, sparse_rows, gathered.data()))
        << "scheme=" << name;
    for (size_t j = 0; j < sparse_rows.size(); ++j) {
      EXPECT_EQ(gathered[j], vals[sparse_rows[j]])
          << "scheme=" << name << " j=" << j;
    }
  }

  // Also verify ALP DOUBLE sparse gather parity (39.1% of TPC-DS blocks).
  std::vector<int64_t> dbl_bits(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    const double d = static_cast<double>(100 + (i % 5000)) * 0.01;
    std::memcpy(&dbl_bits[i], &d, sizeof(double));
  }
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "ALP");
  const PaxNativeBlock alp_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  std::vector<uint8_t> alp_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(alp_blk, &alp_raw));
  std::vector<int64_t> alp_gathered(sparse_rows.size(), 0);
  ASSERT_TRUE(GatherPaxNativeNumericBytes(alp_raw, kN, sparse_rows,
                                          alp_gathered.data()));
  for (size_t j = 0; j < sparse_rows.size(); ++j) {
    EXPECT_EQ(alp_gathered[j], dbl_bits[sparse_rows[j]]) << "ALP j=" << j;
  }
}

TEST(PaxCompressedJitTest, FusedStar4Dim4AggMatchesScalar) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM ORC JIT unavailable";
  }

  constexpr uint32_t kN = 8192;
  constexpr uint32_t kGroups = 64;
  std::vector<int64_t> fk0(kN), fk1(kN), fk2(kN), fk3(kN);
  std::vector<int64_t> agg_i(kN), agg_d1(kN), agg_d2(kN), agg_d3(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    fk0[i] = 2451545 + static_cast<int64_t>(i / 128);  // sorted RLE-friendly
    fk1[i] = 1 + static_cast<int64_t>((i * 2654435761U) % 20000);
    fk2[i] = 1 + static_cast<int64_t>(i % 500);
    fk3[i] = 1 + static_cast<int64_t>((i * 37) % 1000);
    agg_i[i] = 1 + static_cast<int64_t>(i % 100);
    const double d1 = static_cast<double>(100 + (i % 5000)) * 0.01;
    const double d2 = static_cast<double>(50 + (i % 3000)) * 0.01;
    const double d3 = static_cast<double>(25 + (i % 2000)) * 0.01;
    std::memcpy(&agg_d1[i], &d1, sizeof(double));
    std::memcpy(&agg_d2[i], &d2, sizeof(double));
    std::memcpy(&agg_d3[i], &d3, sizeof(double));
  }

  auto encode_col = [&](const char* scheme, ValueType vt,
                        const std::vector<int64_t>& vals) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", scheme);
    PaxNativeBlock blk = EncodePaxNativeNumericBlock(vt, false, vals, {});
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    std::vector<uint8_t> raw;
    EXPECT_TRUE(SerializePaxNativeBlock(blk, &raw));
    return raw;
  };
  const std::vector<uint8_t> raw_fk0 =
      encode_col("RLE_BP", ValueType::kInt64, fk0);
  const std::vector<uint8_t> raw_fk1 =
      encode_col("BITWEAVE", ValueType::kInt64, fk1);
  const std::vector<uint8_t> raw_fk2 =
      encode_col("BITWEAVE", ValueType::kInt64, fk2);
  const std::vector<uint8_t> raw_fk3 =
      encode_col("BITWEAVE", ValueType::kInt64, fk3);
  const std::vector<uint8_t> raw_a0 =
      encode_col("BITWEAVE", ValueType::kInt64, agg_i);
  const std::vector<uint8_t> raw_a1 =
      encode_col("ALP", ValueType::kDouble, agg_d1);
  const std::vector<uint8_t> raw_a2 =
      encode_col("ALP", ValueType::kDouble, agg_d2);
  const std::vector<uint8_t> raw_a3 =
      encode_col("ALP", ValueType::kDouble, agg_d3);

  constexpr int64_t kMin0 = 2451545;
  constexpr uint64_t kSpan0 = 64;
  std::vector<uint64_t> bits0((kSpan0 + 63) / 64, 0ULL);
  for (uint64_t o = 0; o < kSpan0; o += 3) {
    bits0[o >> 6] |= 1ULL << (o & 63);
  }

  constexpr int64_t kMin1 = 1;
  constexpr uint64_t kSpan1 = 20000;
  std::vector<uint64_t> bits1((kSpan1 + 63) / 64, 0ULL);
  for (uint64_t o = 0; o < kSpan1; o += 7) {
    bits1[o >> 6] |= 1ULL << (o & 63);
  }

  constexpr int64_t kMin2 = 1;
  constexpr uint64_t kSpan2 = 500;
  std::vector<uint64_t> bits2((kSpan2 + 63) / 64, 0ULL);
  for (uint64_t o = 0; o < kSpan2; o += 2) {
    bits2[o >> 6] |= 1ULL << (o & 63);
  }

  constexpr int64_t kMin3 = 1;
  constexpr uint64_t kSpan3 = 1000;
  std::vector<uint32_t> lut3(kSpan3,
                             PaxCompressedJit::Star2DimAggSpec::kAbsentSlot);
  for (uint64_t o = 0; o < kSpan3; ++o) {
    lut3[o] = static_cast<uint32_t>(o % kGroups);
  }

  auto make_ref = [](const std::vector<uint8_t>& raw) {
    PaxCompressedJit::CompressedColRef r;
    r.kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
    r.raw_bytes = raw;
    return r;
  };
  PaxCompressedJit::Star2DimAggSpec spec;
  spec.fk0 = make_ref(raw_fk0);
  spec.min0 = kMin0;
  spec.span0 = kSpan0;
  spec.bits0 = bits0.data();
  spec.fk1 = make_ref(raw_fk1);
  spec.min1 = kMin1;
  spec.span1 = kSpan1;
  spec.bits1 = bits1.data();
  spec.num_extra_dims = 2;
  spec.extra_dims[0] = {.fk = make_ref(raw_fk2),
                        .min_pk = kMin2,
                        .span = kSpan2,
                        .lut = nullptr,
                        .bits = bits2.data()};
  spec.extra_dims[1] = {.fk = make_ref(raw_fk3),
                        .min_pk = kMin3,
                        .span = kSpan3,
                        .lut = lut3.data(),
                        .bits = nullptr};
  spec.num_aggs = 4;
  spec.agg_kind = {2, 3, 3, 3};
  spec.agg_cols = {make_ref(raw_a0), make_ref(raw_a1), make_ref(raw_a2),
                   make_ref(raw_a3)};
  spec.dense_groups = kGroups;

  std::vector<uint8_t> seen(kGroups, 0);
  std::array<std::vector<uint64_t>, 4> cnt;
  std::vector<__int128> sum_i(kGroups, 0), pos_i(kGroups, 0), neg_i(kGroups, 0);
  std::array<std::vector<double>, 4> sum_d;
  PaxCompressedJit::Star2DimAggState st;
  st.seen = seen.data();
  for (size_t a = 0; a < 4; ++a) {
    cnt[a].assign(kGroups, 0);
    st.cnt[a] = cnt[a].data();
    if (a == 0) {
      st.sum_i[a] = sum_i.data();
      st.pos_i[a] = pos_i.data();
      st.neg_i[a] = neg_i.data();
    } else {
      sum_d[a].assign(kGroups, 0.0);
      st.sum_d[a] = sum_d[a].data();
    }
  }

  ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, spec, &st));

  std::vector<uint64_t> exp_cnt(kGroups, 0);
  std::vector<int64_t> exp_si(kGroups, 0);
  std::array<std::vector<double>, 3> exp_sd;
  for (auto& v : exp_sd) {
    v.assign(kGroups, 0.0);
  }
  uint64_t exp_matched = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    const auto o0 = static_cast<uint64_t>(fk0[i] - kMin0);
    const auto o1 = static_cast<uint64_t>(fk1[i] - kMin1);
    const auto o2 = static_cast<uint64_t>(fk2[i] - kMin2);
    const auto o3 = static_cast<uint64_t>(fk3[i] - kMin3);
    if (o0 >= kSpan0 || ((bits0[o0 >> 6] >> (o0 & 63)) & 1ULL) == 0ULL) {
      continue;
    }
    if (o1 >= kSpan1 || ((bits1[o1 >> 6] >> (o1 & 63)) & 1ULL) == 0ULL) {
      continue;
    }
    if (o2 >= kSpan2 || ((bits2[o2 >> 6] >> (o2 & 63)) & 1ULL) == 0ULL) {
      continue;
    }
    if (o3 >= kSpan3) {
      continue;
    }
    const uint32_t g = lut3[o3];
    ++exp_matched;
    ++exp_cnt[g];
    exp_si[g] += agg_i[i];
    double d1 = 0.0, d2 = 0.0, d3 = 0.0;
    std::memcpy(&d1, &agg_d1[i], sizeof(double));
    std::memcpy(&d2, &agg_d2[i], sizeof(double));
    std::memcpy(&d3, &agg_d3[i], sizeof(double));
    exp_sd[0][g] += d1;
    exp_sd[1][g] += d2;
    exp_sd[2][g] += d3;
  }
  EXPECT_EQ(st.matched_rows, exp_matched);
  EXPECT_GT(exp_matched, 0ULL);
  for (uint32_t g = 0; g < kGroups; ++g) {
    EXPECT_EQ(seen[g], exp_cnt[g] > 0 ? 1U : 0U) << "g=" << g;
    EXPECT_EQ(cnt[0][g], exp_cnt[g]) << "g=" << g;
    EXPECT_EQ(static_cast<int64_t>(sum_i[g]), exp_si[g]) << "g=" << g;
    for (size_t k = 0; k < 3; ++k) {
      EXPECT_EQ(cnt[k + 1][g], exp_cnt[g]) << "g=" << g << " k=" << k;
      EXPECT_NEAR(sum_d[k + 1][g], exp_sd[k][g], 1e-6)
          << "g=" << g << " k=" << k;
    }
  }
}

TEST(PaxCompressedJitTest, GroupedVarCharContainsCountDStreamAndDict) {
  constexpr uint32_t kN = 4096;
  std::vector<uint8_t> bytes;
  std::vector<uint32_t> ends;
  ends.reserve(kN);
  std::unordered_map<std::string, uint64_t> exp;
  for (uint32_t i = 0; i < kN; ++i) {
    const std::string s =
        "https://shop.example.org/cat_" + std::to_string(i % 60) + "/item_" +
        std::to_string(i % 500) + "?ref=s" + std::to_string(i % 15);
    bytes.insert(bytes.end(), s.begin(), s.end());
    ends.push_back(static_cast<uint32_t>(bytes.size()));
    if (s.find("cat_1") != std::string::npos) {
      ++exp[s];
    }
  }
  const PaxNativeBlock blk = EncodePaxNativeVarcharBlock(bytes, ends, {}, kN);
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));
  auto dfa = PaxCompressedJit::CompiledContainsDfa::Compile("cat_1");
  ASSERT_TRUE(dfa.has_value());
  if (!dfa.has_value()) {
    return;
  }

  std::unordered_map<std::string, uint64_t> got;
  auto emit_cb = [](void* ctx, std::string_view key, uint64_t cnt) {
    auto* m = static_cast<std::unordered_map<std::string, uint64_t>*>(ctx);
    (*m)[std::string(key)] += cnt;
  };
  ASSERT_TRUE(PaxCompressedJit::GroupedVarCharContainsCountBlock(
      raw, {}, false, kN, *dfa, &got, emit_cb));

  EXPECT_EQ(got, exp);
  EXPECT_GT(got.size(), 0U);

  auto dfa_wc = PaxCompressedJit::CompiledContainsDfa::Compile("cat_1", true);
  ASSERT_TRUE(dfa_wc.has_value());
  if (!dfa_wc.has_value()) {
    return;
  }
  std::unordered_map<std::string, uint64_t> got_wc;
  ASSERT_TRUE(PaxCompressedJit::GroupedVarCharContainsCountBlock(
      raw, {}, false, kN, *dfa_wc, &got_wc, emit_cb));
  EXPECT_EQ(got_wc, exp);
}

TEST(PaxCompressedJitTest, FusedTemplateTwoKeyDoubleAggMatchesScalar) {
  constexpr uint32_t kN = 4096;
  constexpr uint32_t kDict0 = 5;
  std::vector<uint8_t> k0_codes(kN);
  std::vector<uint8_t> k1_bytes;
  std::vector<uint32_t> k1_ends;
  k1_ends.reserve(kN);
  std::vector<int64_t> seq_vals(kN);
  std::vector<int64_t> bid_bits(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    k0_codes[i] = static_cast<uint8_t>(i % kDict0);
    const uint32_t sym_id = (i * 7) % 200;
    const std::string sv = std::format("SYM_{:03}", sym_id);
    k1_bytes.insert(k1_bytes.end(), sv.begin(), sv.end());
    k1_ends.push_back(static_cast<uint32_t>(k1_bytes.size()));
    seq_vals[i] = 100000 + static_cast<int64_t>(i);
    const double d = static_cast<double>(10000 + (i % 5000)) * 0.01;
    std::memcpy(&bid_bits[i], &d, sizeof(double));
  }

  const PaxNativeBlock k1_blk =
      EncodePaxNativeVarcharBlock(k1_bytes, k1_ends, {}, kN);
  std::vector<uint8_t> k1_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(k1_blk, &k1_raw));

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "ARITH");
  const PaxNativeBlock seq_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, seq_vals, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "ALP");
  const PaxNativeBlock bid_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, bid_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  std::vector<uint8_t> seq_raw, bid_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(seq_blk, &seq_raw));
  ASSERT_TRUE(SerializePaxNativeBlock(bid_blk, &bid_raw));

  PaxCompressedJit::TemplateTwoKeyAggSpec spec;
  spec.k0_bytes = k0_codes;
  spec.k0_dict_size = kDict0;
  spec.k1_bytes = k1_raw;
  spec.has_filter = true;
  spec.filter_col.kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
  spec.filter_col.raw_bytes = seq_raw;
  spec.filter_lo = 100500;
  spec.filter_hi = 103499;
  spec.agg_col.kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
  spec.agg_col.raw_bytes = bid_raw;

  PaxCompressedJit::TemplateTwoKeyAggState st;
  ASSERT_TRUE(
      PaxCompressedJit::FusedTemplateTwoKeyDoubleAggBlock(kN, spec, &st));

  ASSERT_TRUE(st.skeleton_initialized);
  EXPECT_EQ(st.lit0, "SYM_");
  EXPECT_EQ(st.lit1, "");
  EXPECT_EQ(st.width, 3U);
  EXPECT_EQ(st.matched_rows, 3000ULL);
  std::vector<uint64_t> exp_cnt(size_t{kDict0} * 1000, 0);
  std::vector<double> exp_sum(size_t{kDict0} * 1000, 0.0);
  for (uint32_t i = 0; i < kN; ++i) {
    if (seq_vals[i] < 100500 || seq_vals[i] > 103499) {
      continue;
    }
    const size_t gid =
        (static_cast<size_t>(k0_codes[i]) * 1000) + ((i * 7) % 200);
    double d = 0.0;
    std::memcpy(&d, &bid_bits[i], sizeof(double));
    ++exp_cnt[gid];
    exp_sum[gid] += d;
  }
  for (size_t g = 0; g < exp_cnt.size(); ++g) {
    EXPECT_EQ(st.cnt[g], exp_cnt[g]) << "g=" << g;
    EXPECT_NEAR(st.sum_d[g], exp_sum[g], 1e-6) << "g=" << g;
  }

  // Also test Key 0 encoded as `kPaxNativeVarChar` (as in 67-native TLCS).
  std::array<const char*, kDict0> kVenues = {"NYSE", "NASDAQ", "BATS", "IEX",
                                             "ARCA"};
  std::vector<uint8_t> k0_str_bytes;
  std::vector<uint32_t> k0_str_ends;
  k0_str_ends.reserve(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    const std::string_view sv(kVenues[k0_codes[i]]);
    k0_str_bytes.insert(k0_str_bytes.end(), sv.begin(), sv.end());
    k0_str_ends.push_back(static_cast<uint32_t>(k0_str_bytes.size()));
  }
  const PaxNativeBlock k0_blk =
      EncodePaxNativeVarcharBlock(k0_str_bytes, k0_str_ends, {}, kN);
  std::vector<uint8_t> k0_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(k0_blk, &k0_raw));
  EXPECT_EQ(PaxCompressedJit::PeekFirstSubRegionScheme(k1_raw, kN),
            PaxChunk::Scheme::kTemplate);

  PaxCompressedJit::TemplateTwoKeyAggSpec spec_native = spec;
  spec_native.k0_bytes = k0_raw;
  spec_native.k0_is_pax_native = true;
  spec_native.k0_dict_size = 0;
  PaxCompressedJit::TemplateTwoKeyAggState st_native;
  ASSERT_TRUE(PaxCompressedJit::FusedTemplateTwoKeyDoubleAggBlock(
      kN, spec_native, &st_native));

  ASSERT_EQ(st_native.dict0_strings.size(), kDict0);
  EXPECT_EQ(st_native.matched_rows, 3000ULL);
  for (size_t c0 = 0; c0 < st_native.dict0_strings.size(); ++c0) {
    size_t orig_c0 = kDict0;
    for (size_t k = 0; k < kDict0; ++k) {
      if (st_native.dict0_strings[c0] == kVenues[k]) {
        orig_c0 = k;
      }
    }
    ASSERT_LT(orig_c0, kDict0);
    for (size_t v1 = 0; v1 < 1000; ++v1) {
      const size_t got_g = (c0 * 1000) + v1;
      const size_t exp_g = (orig_c0 * 1000) + v1;
      EXPECT_EQ(st_native.cnt[got_g], exp_cnt[exp_g]);
      EXPECT_NEAR(st_native.sum_d[got_g], exp_sum[exp_g], 1e-6);
    }
  }
}

TEST(PaxCompressedJitTest, FusedTemplateSingleKeyAggMatchesScalar) {
  constexpr uint32_t kN = 4096;
  std::vector<uint8_t> k0_bytes;
  std::vector<uint32_t> k0_ends;
  k0_ends.reserve(kN);
  std::vector<int64_t> rev_vals(kN);
  std::vector<uint64_t> exp_cnt(2001, 0);
  std::vector<int64_t> exp_sum(2001, 0);
  for (uint32_t i = 0; i < kN; ++i) {
    const uint32_t pid = 1U + ((i * 13U) % 2000U);
    const std::string sv = "page-" + std::to_string(pid);
    k0_bytes.insert(k0_bytes.end(), sv.begin(), sv.end());
    k0_ends.push_back(static_cast<uint32_t>(k0_bytes.size()));
    rev_vals[i] = static_cast<int64_t>(10 + (i % 500));
    ++exp_cnt[pid];
    exp_sum[pid] += rev_vals[i];
  }

  const PaxNativeBlock k0_blk =
      EncodePaxNativeVarcharBlock(k0_bytes, k0_ends, {}, kN);
  const PaxNativeBlock rev_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, rev_vals, {});
  std::vector<uint8_t> k0_raw, rev_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(k0_blk, &k0_raw));
  ASSERT_TRUE(SerializePaxNativeBlock(rev_blk, &rev_raw));
  const auto k0_scheme = PaxCompressedJit::PeekFirstSubRegionScheme(k0_raw, kN);
  ASSERT_TRUE(k0_scheme == PaxChunk::Scheme::kTemplate ||
              k0_scheme == PaxChunk::Scheme::kDStream);

  PaxCompressedJit::TemplateSingleKeyAggSpec spec;
  spec.k0_bytes = k0_raw;
  spec.agg_kind =
      PaxCompressedJit::TemplateSingleKeyAggSpec::AggKind::kSumInt64;
  spec.agg_col.kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
  spec.agg_col.raw_bytes = rev_raw;

  PaxCompressedJit::TemplateSingleKeyAggState st;
  ASSERT_TRUE(PaxCompressedJit::FusedTemplateSingleKeyAggBlock(kN, spec, &st));

  ASSERT_TRUE(st.skeleton_initialized);
  EXPECT_EQ(st.lit0, "page-");
  EXPECT_EQ(st.lit1, "");
  EXPECT_EQ(st.width, 0U);
  EXPECT_EQ(st.matched_rows, kN);
  ASSERT_EQ(st.cnt.size(), 2001U);
  for (size_t pid = 0; pid <= 2000; ++pid) {
    EXPECT_EQ(st.cnt[pid], exp_cnt[pid]) << "pid=" << pid;
    EXPECT_EQ(st.sum_i64[pid], exp_sum[pid]) << "pid=" << pid;
  }
}

TEST(PaxCompressedJitTest, FusedTemplateAggOneSidedArithFilterDoesNotTruncate) {
  constexpr uint32_t kN = 4096;
  constexpr uint32_t kDict0 = 2;
  std::vector<uint8_t> k0_codes(kN);
  std::vector<uint8_t> k1_bytes;
  std::vector<uint32_t> k1_ends;
  k1_ends.reserve(kN);
  std::vector<int64_t> seq_vals(kN);
  std::vector<int64_t> val_bits(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    k0_codes[i] = static_cast<uint8_t>(i % kDict0);
    const std::string sv = std::format("SYM_{:03}", (i * 7U) % 200U);
    k1_bytes.insert(k1_bytes.end(), sv.begin(), sv.end());
    k1_ends.push_back(static_cast<uint32_t>(k1_bytes.size()));
    seq_vals[i] = static_cast<int64_t>(i);
    const double d = static_cast<double>(10000 + (i % 5000)) * 0.01;
    std::memcpy(&val_bits[i], &d, sizeof(double));
  }

  const PaxNativeBlock k1_blk =
      EncodePaxNativeVarcharBlock(k1_bytes, k1_ends, {}, kN);
  std::vector<uint8_t> k1_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(k1_blk, &k1_raw));

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "ARITH");
  const PaxNativeBlock seq_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, seq_vals, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "ALP");
  const PaxNativeBlock val_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, val_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  std::vector<uint8_t> seq_raw, val_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(seq_blk, &seq_raw));
  ASSERT_TRUE(SerializePaxNativeBlock(val_blk, &val_raw));

  PaxCompressedJit::TemplateTwoKeyAggSpec two_spec;
  two_spec.k0_bytes = k0_codes;
  two_spec.k0_dict_size = kDict0;
  two_spec.k1_bytes = k1_raw;
  two_spec.has_filter = true;
  two_spec.filter_col.kind =
      PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
  two_spec.filter_col.raw_bytes = seq_raw;
  two_spec.filter_lo = 0;
  two_spec.filter_hi = std::numeric_limits<int64_t>::max();
  two_spec.agg_col.kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
  two_spec.agg_col.raw_bytes = val_raw;

  PaxCompressedJit::TemplateTwoKeyAggState two_st;
  ASSERT_TRUE(PaxCompressedJit::FusedTemplateTwoKeyDoubleAggBlock(kN, two_spec,
                                                                  &two_st));

  EXPECT_EQ(two_st.matched_rows, kN);

  PaxCompressedJit::TemplateTwoKeyAggSpec nullable_spec = two_spec;
  nullable_spec.agg_col.has_null = true;
  PaxCompressedJit::TemplateTwoKeyAggState nullable_st;
  EXPECT_FALSE(PaxCompressedJit::FusedTemplateTwoKeyDoubleAggBlock(
      kN, nullable_spec, &nullable_st));

  PaxCompressedJit::TemplateSingleKeyAggSpec one_spec;
  one_spec.k0_bytes = k1_raw;
  one_spec.agg_kind =
      PaxCompressedJit::TemplateSingleKeyAggSpec::AggKind::kSumDouble;
  one_spec.has_filter = true;
  one_spec.filter_col.kind =
      PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
  one_spec.filter_col.raw_bytes = seq_raw;
  one_spec.filter_lo = 0;
  one_spec.filter_hi = std::numeric_limits<int64_t>::max();
  one_spec.agg_col.kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
  one_spec.agg_col.raw_bytes = val_raw;

  PaxCompressedJit::TemplateSingleKeyAggState one_st;
  ASSERT_TRUE(
      PaxCompressedJit::FusedTemplateSingleKeyAggBlock(kN, one_spec, &one_st));
  ASSERT_TRUE(
      PaxCompressedJit::FusedTemplateSingleKeyAggBlock(kN, one_spec, &one_st));

  EXPECT_EQ(one_st.matched_rows, 2ULL * kN);
}

TEST(PaxCompressedJitTest, FusedTemplateSingleKeyAlpLargeMantissaDoesNotWrap) {
  constexpr uint32_t kN = 8192;
  std::vector<uint8_t> k0_bytes;
  std::vector<uint32_t> k0_ends;
  k0_ends.reserve(kN);
  std::vector<int64_t> val_bits(kN);
  double expected_sum = 0.0;
  uint64_t expected_cnt = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    const uint32_t pid = 1U + ((i * 7U) % 200U);
    const std::string sv = std::format("SYM_{:03}", pid);
    k0_bytes.insert(k0_bytes.end(), sv.begin(), sv.end());
    k0_ends.push_back(static_cast<uint32_t>(k0_bytes.size()));
    const double d = 2.0e15 + static_cast<double>((i % 4U) * 4U);
    if (pid == 1U) {
      expected_sum += d;
      ++expected_cnt;
    }
    std::memcpy(&val_bits[i], &d, sizeof(double));
  }

  const PaxNativeBlock k0_blk =
      EncodePaxNativeVarcharBlock(k0_bytes, k0_ends, {}, kN);
  std::vector<uint8_t> k0_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(k0_blk, &k0_raw));

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "ALP");
  const PaxNativeBlock val_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, val_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  std::vector<uint8_t> val_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(val_blk, &val_raw));

  PaxCompressedJit::TemplateSingleKeyAggSpec spec;
  spec.k0_bytes = k0_raw;
  spec.agg_kind =
      PaxCompressedJit::TemplateSingleKeyAggSpec::AggKind::kSumDouble;
  spec.agg_col.kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
  spec.agg_col.raw_bytes = val_raw;

  PaxCompressedJit::TemplateSingleKeyAggState st;
  ASSERT_TRUE(PaxCompressedJit::FusedTemplateSingleKeyAggBlock(kN, spec, &st));

  ASSERT_GT(st.sum_d.size(), 1U);
  EXPECT_EQ(st.cnt[1], expected_cnt);
  EXPECT_GT(st.sum_d[1], 0.0);
  EXPECT_NEAR(st.sum_d[1], expected_sum, expected_sum * 1e-12);
}

TEST(PaxCompressedJitTest, FusedStar2DimAggKForEmptyRangeMatchesZeroRows) {
  constexpr uint32_t kN = 16;
  constexpr uint32_t kGroups = 4;
  std::vector<uint8_t> fk0_bytes(kN, 0);
  std::vector<uint8_t> fk1_bytes(kN, 0);
  std::vector<uint8_t> agg_bytes(size_t{kN} * 2U, 0);
  for (uint32_t i = 0; i < kN; ++i) {
    const auto d = static_cast<uint16_t>(i * 10U);
    std::memcpy(agg_bytes.data() + (static_cast<size_t>(i) * 2U), &d, 2U);
  }
  std::vector<uint32_t> lut0(2, 0U);
  std::vector<uint32_t> lut1(2, 0U);

  PaxCompressedJit::Star2DimAggSpec spec;
  spec.fk0.kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
  spec.fk0.for_width = 1;
  spec.fk0.raw_bytes = fk0_bytes;
  spec.min0 = 0;
  spec.span0 = lut0.size();
  spec.lut0 = lut0.data();
  spec.fk1.kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
  spec.fk1.for_width = 1;
  spec.fk1.raw_bytes = fk1_bytes;
  spec.min1 = 0;
  spec.span1 = lut1.size();
  spec.lut1 = lut1.data();
  spec.has_local_range = true;
  spec.local_range_same_as_agg0 = true;
  spec.local_lo = 100;
  spec.local_hi = 50;
  spec.num_aggs = 1;
  spec.agg_kind[0] = 2;
  spec.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
  spec.agg_cols[0].for_width = 2;
  spec.agg_cols[0].raw_bytes = agg_bytes;
  spec.dense_groups = kGroups;

  std::vector<uint8_t> seen(kGroups, 0);
  std::vector<uint64_t> cnt0(kGroups, 0);
  std::vector<__int128> sum0(kGroups, 0), pos0(kGroups, 0), neg0(kGroups, 0);
  PaxCompressedJit::Star2DimAggState st;
  st.seen = seen.data();
  st.cnt[0] = cnt0.data();
  st.sum_i[0] = sum0.data();
  st.pos_i[0] = pos0.data();
  st.neg_i[0] = neg0.data();

  ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, spec, &st));

  EXPECT_EQ(st.matched_rows, 0ULL);
  for (uint32_t g = 0; g < kGroups; ++g) {
    EXPECT_EQ(seen[g], 0U);
    EXPECT_EQ(cnt0[g], 0ULL);
    EXPECT_EQ(static_cast<int64_t>(sum0[g]), 0);
  }
}

TEST(PaxCompressedJitTest, FusedStar2DimAggKForRejectsMalformedFkBuffers) {
  constexpr uint32_t kN = 8;
  constexpr uint32_t kGroups = 2;
  std::vector<uint8_t> fk_ok(kN, 0);
  std::vector<uint8_t> fk_short(kN - 1, 0);
  std::vector<uint8_t> fk_bad_width(size_t{kN} * 3U, 0);
  std::vector<uint8_t> agg_bytes(size_t{kN} * 2U, 0);
  std::vector<uint32_t> lut0(2, 0U);
  std::vector<uint32_t> lut1(2, 0U);
  constexpr std::array<int64_t, 1> dict_entries{0};

  auto make_base_spec = [&]() {
    PaxCompressedJit::Star2DimAggSpec spec;
    spec.fk0.kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
    spec.fk0.for_width = 1;
    spec.fk0.raw_bytes = fk_ok;
    spec.min0 = 0;
    spec.span0 = lut0.size();
    spec.lut0 = lut0.data();
    spec.fk1.kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
    spec.fk1.for_width = 1;
    spec.fk1.raw_bytes = fk_ok;
    spec.min1 = 0;
    spec.span1 = lut1.size();
    spec.lut1 = lut1.data();
    spec.has_local_range = true;
    spec.local_range_same_as_agg0 = true;
    spec.local_lo = 0;
    spec.local_hi = 100;
    spec.num_aggs = 1;
    spec.agg_kind[0] = 2;
    spec.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
    spec.agg_cols[0].for_width = 2;
    spec.agg_cols[0].raw_bytes = agg_bytes;
    spec.dense_groups = kGroups;
    return spec;
  };

  std::vector<uint8_t> seen(kGroups, 0);
  std::vector<uint64_t> cnt0(kGroups, 0);
  std::vector<__int128> sum0(kGroups, 0), pos0(kGroups, 0), neg0(kGroups, 0);
  PaxCompressedJit::Star2DimAggState st;
  st.seen = seen.data();
  st.cnt[0] = cnt0.data();
  st.sum_i[0] = sum0.data();
  st.pos_i[0] = pos0.data();
  st.neg_i[0] = neg0.data();

  auto spec_trunc_for = make_base_spec();
  spec_trunc_for.fk0.for_width = 2;
  spec_trunc_for.fk0.raw_bytes = fk_ok;

  auto spec_bad_width = make_base_spec();
  spec_bad_width.fk1.for_width = 3;
  spec_bad_width.fk1.raw_bytes = fk_bad_width;

  auto spec_trunc_nd = make_base_spec();
  spec_trunc_nd.fk0.kind =
      PaxCompressedJit::CompressedColRef::Kind::kNarrowDict;
  spec_trunc_nd.fk0.dict_entries = dict_entries.data();
  spec_trunc_nd.fk0.dict_size = 1;
  spec_trunc_nd.fk0.raw_bytes = fk_short;

  auto spec_bad_kind = make_base_spec();
  // NOLINTBEGIN(clang-analyzer-optin.core.EnumCastOutOfRange) testing invalid
  // enum rejection
  spec_bad_kind.fk1.kind =
      static_cast<PaxCompressedJit::CompressedColRef::Kind>(99);
  // NOLINTEND(clang-analyzer-optin.core.EnumCastOutOfRange)

  EXPECT_FALSE(
      PaxCompressedJit::FusedStar2DimAggBlock(kN, spec_trunc_for, &st));
  EXPECT_FALSE(
      PaxCompressedJit::FusedStar2DimAggBlock(kN, spec_bad_width, &st));
  EXPECT_FALSE(PaxCompressedJit::FusedStar2DimAggBlock(kN, spec_trunc_nd, &st));
  EXPECT_FALSE(PaxCompressedJit::FusedStar2DimAggBlock(kN, spec_bad_kind, &st));
}

TEST(PaxCompressedJitTest,
     GroupedVarCharContainsCountDStreamHandlesExceptionsAndRejectsTruncated) {
  auto dfa = PaxCompressedJit::CompiledContainsDfa::Compile("needle");
  ASSERT_TRUE(dfa.has_value());
  if (!dfa.has_value()) {
    return;
  }
  auto emit_cb = [](void* ctx, std::string_view key, uint64_t cnt) {
    auto* m = static_cast<std::unordered_map<std::string, uint64_t>*>(ctx);
    (*m)[std::string(key)] += cnt;
  };

  auto build_dstream_block = [](uint32_t nrows, uint32_t nexc, uint8_t bmp_byte,
                                std::string_view exc_payload) {
    std::string region;
    region.push_back(static_cast<char>(1));  // nsym = 1
    region.push_back(static_cast<char>(2));  // sym[0].len = 2
    region.append("ab");
    const uint32_t nconf = nrows - nexc;
    const auto ndir = static_cast<uint16_t>((nconf + 15U) / 16U);
    region.push_back(static_cast<char>((ndir >> 8) & 0xFF));
    region.push_back(static_cast<char>(ndir & 0xFF));
    const uint32_t stream_len = nconf * 2U;
    region.push_back(static_cast<char>((stream_len >> 24) & 0xFF));
    region.push_back(static_cast<char>((stream_len >> 16) & 0xFF));
    region.push_back(static_cast<char>((stream_len >> 8) & 0xFF));
    region.push_back(static_cast<char>(stream_len & 0xFF));
    for (uint16_t d = 0; d < ndir; ++d) {
      region.append(4, '\0');
    }
    for (uint32_t r = 0; r < nconf; ++r) {
      region.push_back(static_cast<char>(1));
      region.push_back(static_cast<char>(1));
    }
    region.push_back(static_cast<char>(bmp_byte));
    region.append(exc_payload);

    PaxNativeBlock blk;
    blk.type = ValueType::kVarChar;
    blk.total_rows = nrows;
    blk.subs.push_back(PaxNativeSubRegion{
        .scheme = PaxChunk::Scheme::kDStream,
        .param = nexc,
        .row_count = nrows,
        .bytes = {region.begin(), region.end()},
    });
    std::vector<uint8_t> raw;
    EXPECT_TRUE(SerializePaxNativeBlock(blk, &raw));
    return raw;
  };

  std::string valid_exc;
  const std::string_view match_str = "xx_needle_yy";
  const auto mlen = static_cast<uint32_t>(match_str.size());
  valid_exc.push_back(static_cast<char>((mlen >> 24) & 0xFF));
  valid_exc.push_back(static_cast<char>((mlen >> 16) & 0xFF));
  valid_exc.push_back(static_cast<char>((mlen >> 8) & 0xFF));
  valid_exc.push_back(static_cast<char>(mlen & 0xFF));
  valid_exc.append(match_str);
  const std::vector<uint8_t> valid_raw =
      build_dstream_block(2, 1, 0x40, valid_exc);

  const std::vector<uint8_t> malformed_raw =
      build_dstream_block(2, 1, 0x00, valid_exc);

  std::unordered_map<std::string, uint64_t> got_valid;
  const bool ok_valid = PaxCompressedJit::GroupedVarCharContainsCountBlock(
      valid_raw, {}, false, 2, *dfa, &got_valid, emit_cb);
  std::unordered_map<std::string, uint64_t> got_bad;
  const bool ok_bad = PaxCompressedJit::GroupedVarCharContainsCountBlock(
      malformed_raw, {}, false, 2, *dfa, &got_bad, emit_cb);

  EXPECT_TRUE(ok_valid);
  EXPECT_EQ(got_valid.size(), 1U);
  EXPECT_EQ(got_valid[std::string(match_str)], 1ULL);
  EXPECT_FALSE(ok_bad);
}

TEST(PaxCompressedJitTest,
     DecompressionTelemetryDistinguishesDirectVsDecompressed) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM ORC JIT not enabled";
  }

  constexpr uint32_t kN = 512;
  std::vector<int64_t> mono(kN);
  std::vector<int64_t> small_dict(kN);
  std::vector<int64_t> alp_dbl_bits(kN);
  std::vector<uint8_t> str_bytes;
  std::vector<uint32_t> str_ends;
  for (uint32_t i = 0; i < kN; ++i) {
    mono[i] = 1000 + (static_cast<int64_t>(i) * 3);
    small_dict[i] = 10 + static_cast<int64_t>(i % 8);
    const double d = static_cast<double>(100 + (i % 50)) / 100.0;
    int64_t bits = 0;
    std::memcpy(&bits, &d, sizeof(bits));
    alp_dbl_bits[i] = bits;
    const std::string s = "prefix_item_" + std::to_string(i % 100);
    str_bytes.insert(str_bytes.end(), s.begin(), s.end());
    str_ends.push_back(static_cast<uint32_t>(str_bytes.size()));
  }

  PaxCompressedJit::ResetDecompressionTelemetry();

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "BITWEAVE");
  const PaxNativeBlock bw_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, mono, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "SIMPLE8B");
  const PaxNativeBlock s8_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, mono, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "DICT");
  const PaxNativeBlock dict_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, small_dict, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "FSST");
  const PaxNativeBlock fsst_blk =
      EncodePaxNativeVarcharBlock(str_bytes, str_ends, {}, kN);
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "ALP");
  const PaxNativeBlock alp_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, alp_dbl_bits, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "PLAIN");
  const PaxNativeBlock plain_dbl_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, alp_dbl_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");

  ASSERT_EQ(bw_blk.subs.size(), 1U);
  ASSERT_EQ(bw_blk.subs[0].scheme, PaxChunk::Scheme::kBitWeave);
  ASSERT_EQ(s8_blk.subs.size(), 1U);
  ASSERT_EQ(s8_blk.subs[0].scheme, PaxChunk::Scheme::kSimple8b);
  ASSERT_EQ(dict_blk.subs.size(), 1U);
  ASSERT_EQ(dict_blk.subs[0].scheme, PaxChunk::Scheme::kDict);
  ASSERT_EQ(fsst_blk.subs.size(), 1U);
  ASSERT_EQ(fsst_blk.subs[0].scheme, PaxChunk::Scheme::kFsst);
  ASSERT_EQ(alp_blk.subs.size(), 1U);
  ASSERT_EQ(alp_blk.subs[0].scheme, PaxChunk::Scheme::kAlp);
  ASSERT_EQ(plain_dbl_blk.subs.size(), 1U);
  ASSERT_EQ(plain_dbl_blk.subs[0].scheme, PaxChunk::Scheme::kPlain);

  const PaxIntRangePred int_pred{
      .col = 0, .has_lo = true, .lo = 1200, .has_hi = true, .hi = 2000};
  const auto bw_res = PaxCompressedJit::FilterCountSumBlock(bw_blk, int_pred);
  const auto s8_res = PaxCompressedJit::FilterCountSumBlock(s8_blk, int_pred);

  EXPECT_EQ(bw_res.count, s8_res.count);
  EXPECT_EQ(bw_res.sum, s8_res.sum);
  EXPECT_EQ(bw_res.stats.rgs_jit_direct_compressed, 1U);
  EXPECT_EQ(bw_res.stats.rgs_jit_decompressed, 0U);
  EXPECT_EQ(bw_res.stats.decompressed_rows, 0U);
  EXPECT_EQ(s8_res.stats.rgs_fallback, 0U);
  EXPECT_EQ(s8_res.stats.rgs_jit_direct_compressed, 0U);
  EXPECT_EQ(s8_res.stats.rgs_jit_decompressed, 1U);
  EXPECT_EQ(s8_res.stats.decompressed_rows, kN);
  EXPECT_EQ(s8_res.stats.decompressed_bytes, kN * sizeof(int64_t));

  alignas(64) std::array<uint64_t, 16> mask{};
  PaxJitStats dict_st;
  const PaxIntRangePred dict_pred{
      .col = 0, .has_lo = true, .lo = 12, .has_hi = true, .hi = 15};
  (void)PaxCompressedJit::FilterMaskSubRegion(dict_blk.subs[0], dict_pred,
                                              false, mask.data(), &dict_st);
  EXPECT_EQ(dict_st.rgs_jit_direct_compressed, 1U);
  EXPECT_EQ(dict_st.rgs_jit_decompressed, 0U);
  EXPECT_EQ(dict_st.decompressed_rows, 0U);

  PaxJitStats fsst_st;
  const PaxVarcharInPred str_pred{.col = 0, .values = {"prefix_item_7"}};
  (void)PaxCompressedJit::FilterMaskVarcharSubRegion(
      fsst_blk.subs[0], str_pred, false, mask.data(), &fsst_st);
  EXPECT_EQ(fsst_st.rgs_fallback, 0U);
  EXPECT_EQ(fsst_st.rgs_jit_direct_compressed, 0U);
  EXPECT_EQ(fsst_st.rgs_jit_decompressed, 1U);
  EXPECT_EQ(fsst_st.decompressed_rows, kN);
  EXPECT_GT(fsst_st.decompressed_bytes, 0U);

  // FusedDoubleFilterAggregateNativeGrid: ALP direct-compressed vs PLAIN decode
  const std::array<uint32_t, 1> block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 2> alp_cols = {{
      {.raw_bytes = {}, .owned_block = &bw_blk},
      {.raw_bytes = {}, .owned_block = &alp_blk},
  }};
  const PaxNativeGrid alp_grid{.block_count = 1,
                               .col_count = 2,
                               .block_rows = block_rows.data(),
                               .cols = alp_cols.data()};
  const std::array<PaxNativeColBlockRef, 2> plain_cols = {{
      {.raw_bytes = {}, .owned_block = &bw_blk},
      {.raw_bytes = {}, .owned_block = &plain_dbl_blk},
  }};
  const PaxNativeGrid plain_grid{.block_count = 1,
                                 .col_count = 2,
                                 .block_rows = block_rows.data(),
                                 .cols = plain_cols.data()};
  const PaxDoubleAggSpec agg_spec{.shape = PaxDoubleAggShape::kSingleCol,
                                  .col0 = 1};
  const std::array<PaxIntRangePred, 1> ipreds = {int_pred};

  const auto alp_agg = PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
      alp_grid, ipreds, {}, {}, agg_spec, 1);
  const auto plain_agg = PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
      plain_grid, ipreds, {}, {}, agg_spec, 1);

  EXPECT_EQ(alp_agg.count, plain_agg.count);
  EXPECT_NEAR(alp_agg.sum, plain_agg.sum, 1e-6);
  EXPECT_EQ(alp_agg.stats.decompressed_rows, 0U);
  EXPECT_GE(alp_agg.stats.rgs_jit_direct_compressed, 2U);
  EXPECT_EQ(plain_agg.stats.rgs_jit_decompressed, 1U);
  EXPECT_EQ(plain_agg.stats.decompressed_rows, kN);
  EXPECT_EQ(plain_agg.stats.decompressed_bytes, kN * sizeof(double));

  const auto tel = PaxCompressedJit::GetDecompressionTelemetry();
  EXPECT_GT(tel.totals.direct_compressed_rgs, 0U);
  EXPECT_GT(tel.totals.decompressed_jit_rgs, 0U);
  EXPECT_EQ(tel.totals.fallback_rgs, 0U);
  EXPECT_EQ(
      tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kSimple8b)]
                      [static_cast<size_t>(PaxJitOpKind::kFilterCountSumInt)]
                          .decompressed_jit_rgs,
      1U);
  EXPECT_EQ(
      tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kBitWeave)]
                      [static_cast<size_t>(PaxJitOpKind::kFilterCountSumInt)]
                          .direct_compressed_rgs,
      1U);
}

TEST(PaxCompressedJitTest,
     VarcharInDecompressedBytesMatchesDecodedLengthAcrossSchemes) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }

  constexpr uint32_t kN = 256;
  std::vector<uint8_t> str_bytes;
  std::vector<uint32_t> str_ends;
  str_ends.reserve(kN);
  uint64_t expected_decoded_bytes = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    const std::string s =
        "https://example.org/catalog/item_prefix_" + std::to_string(i);
    expected_decoded_bytes += s.size();
    str_bytes.insert(str_bytes.end(), s.begin(), s.end());
    str_ends.push_back(static_cast<uint32_t>(str_bytes.size()));
  }

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "PLAIN");
  const PaxNativeBlock plain_blk =
      EncodePaxNativeVarcharBlock(str_bytes, str_ends, {}, kN);
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "FSST");
  const PaxNativeBlock fsst_blk =
      EncodePaxNativeVarcharBlock(str_bytes, str_ends, {}, kN);
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");

  ASSERT_EQ(plain_blk.subs.size(), 1U);
  ASSERT_EQ(fsst_blk.subs.size(), 1U);
  ASSERT_EQ(plain_blk.subs[0].scheme, PaxChunk::Scheme::kPlain);
  ASSERT_EQ(fsst_blk.subs[0].scheme, PaxChunk::Scheme::kFsst);
  ASSERT_NE(plain_blk.subs[0].bytes.size(), fsst_blk.subs[0].bytes.size());

  const PaxVarcharInPred pred{
      .col = 0,
      .values = {"https://example.org/catalog/item_prefix_7",
                 "https://example.org/catalog/item_prefix_42"}};
  alignas(64) std::array<uint64_t, 16> mask_plain{};
  alignas(64) std::array<uint64_t, 16> mask_fsst{};
  PaxJitStats plain_st;
  PaxJitStats fsst_st;

  const uint32_t alive_plain = PaxCompressedJit::FilterMaskVarcharSubRegion(
      plain_blk.subs[0], pred, false, mask_plain.data(), &plain_st);
  const uint32_t alive_fsst = PaxCompressedJit::FilterMaskVarcharSubRegion(
      fsst_blk.subs[0], pred, false, mask_fsst.data(), &fsst_st);

  EXPECT_EQ(alive_plain, 2U);
  EXPECT_EQ(alive_fsst, 2U);
  EXPECT_EQ(plain_st.decompressed_rows, kN);
  EXPECT_EQ(fsst_st.decompressed_rows, kN);
  EXPECT_EQ(plain_st.decompressed_bytes, expected_decoded_bytes);
  // kFsst's direct IN matcher early-exits once a string exceeds max_needle_len,
  // so it decodes no more than the full column length.
  EXPECT_GT(fsst_st.decompressed_bytes, 0U);
  EXPECT_LE(fsst_st.decompressed_bytes, expected_decoded_bytes);
}

TEST(PaxCompressedJitTest,
     MultiColDoubleAggAttributesEachColumnToOwnSchemeWithoutInflatingOpCount) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }

  constexpr uint32_t kN = 256;
  std::vector<int64_t> keys(kN);
  std::vector<int64_t> dbl0_bits(kN);
  std::vector<int64_t> dbl1_bits(kN);
  double expected_sum = 0.0;
  uint64_t expected_count = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    keys[i] = static_cast<int64_t>(i);
    const double d0 = 1.125 + (static_cast<double>(i) * 0.25);
    const double d1 = 2.5 + (static_cast<double>(i % 13) * 0.125);
    std::memcpy(&dbl0_bits[i], &d0, sizeof(double));
    std::memcpy(&dbl1_bits[i], &d1, sizeof(double));
    if (keys[i] >= 10 && keys[i] < 200) {
      expected_sum += d0 * d1;
      ++expected_count;
    }
  }

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "BITWEAVE");
  const PaxNativeBlock key_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, keys, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "PLAIN");
  const PaxNativeBlock dbl0_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl0_bits, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "CHIMP");
  const PaxNativeBlock dbl1_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl1_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");

  ASSERT_EQ(dbl0_blk.subs.size(), 1U);
  ASSERT_EQ(dbl1_blk.subs.size(), 1U);
  ASSERT_EQ(dbl0_blk.subs[0].scheme, PaxChunk::Scheme::kPlain);
  ASSERT_EQ(dbl1_blk.subs[0].scheme, PaxChunk::Scheme::kChimp);

  const std::array<uint32_t, 1> block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 3> cols = {{
      {.raw_bytes = {}, .owned_block = &key_blk},
      {.raw_bytes = {}, .owned_block = &dbl0_blk},
      {.raw_bytes = {}, .owned_block = &dbl1_blk},
  }};
  const PaxNativeGrid grid{.block_count = 1,
                           .col_count = 3,
                           .block_rows = block_rows.data(),
                           .cols = cols.data()};
  const std::array<PaxIntRangePred, 1> ipreds = {PaxIntRangePred{
      .col = 0, .has_lo = true, .lo = 10, .has_hi = true, .hi = 199}};
  const PaxDoubleAggSpec agg_spec{
      .shape = PaxDoubleAggShape::kMulTwoCols, .col0 = 1, .col1 = 2};

  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto res = PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
      grid, ipreds, {}, {}, agg_spec, 1);
  const auto tel = PaxCompressedJit::GetDecompressionTelemetry();

  EXPECT_EQ(res.count, expected_count);
  EXPECT_NEAR(res.sum, expected_sum, 1e-6);
  EXPECT_EQ(res.stats.rgs_jit_decompressed, 1U);
  EXPECT_EQ(res.stats.decompressed_rows, 2U * kN);
  EXPECT_EQ(res.stats.decompressed_bytes, size_t{2} * kN * sizeof(double));

  const auto& plain_op =
      tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kPlain)]
                      [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)];
  const auto& chimp_op =
      tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kChimp)]
                      [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)];
  EXPECT_EQ(plain_op.decompressed_jit_rgs, 1U);
  EXPECT_EQ(plain_op.decompressed_rows, kN);
  EXPECT_EQ(plain_op.decompressed_bytes, kN * sizeof(double));
  EXPECT_EQ(chimp_op.decompressed_jit_rgs, 0U);
  EXPECT_EQ(chimp_op.decompressed_rows, kN);
  EXPECT_EQ(chimp_op.decompressed_bytes, kN * sizeof(double));
}

TEST(PaxCompressedJitTest, PaxChunkGenericIntMaskMatchesBlockApiTelemetry) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }

  constexpr uint32_t kN = 256;
  std::vector<int64_t> vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    vals[i] = static_cast<int64_t>((i * 73) % 500);
  }

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "SIMPLE8B");
  const PaxNativeBlock native_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});

  Schema schema("t",
                {Column(ColumnName("pk"), ValueType::kInt64,
                        Constraint(Constraint::kPrimaryKey)),
                 Column(ColumnName("v"), ValueType::kInt64)},
                0, 1);
  std::vector<Row> rows;
  rows.reserve(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    rows.emplace_back(
        std::vector<Value>{Value(static_cast<int64_t>(i)), Value(vals[i])});
  }
  auto chunk_or =
      PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, schema), schema);
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  ASSERT_EQ(native_blk.subs.size(), 1U);
  ASSERT_EQ(native_blk.subs[0].scheme, PaxChunk::Scheme::kSimple8b);

  const PaxIntRangePred pred{
      .col = 1, .has_lo = true, .lo = 100, .has_hi = true, .hi = 250};
  const std::array<PaxIntRangePred, 1> preds = {pred};

  const std::array<uint32_t, 1> block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 2> cols = {{
      {},
      {.raw_bytes = {}, .owned_block = &native_blk},
  }};
  const PaxNativeGrid grid{.block_count = 1,
                           .col_count = 2,
                           .block_rows = block_rows.data(),
                           .cols = cols.data()};

  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto grid_res =
      PaxCompressedJit::FilterRowIndicesNativeGrid(grid, preds, {}, {}, 1);
  const auto grid_tel = PaxCompressedJit::GetDecompressionTelemetry();

  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto chunk_res =
      PaxCompressedJit::FilterRowIndices(chunk, preds, {}, {}, 1);
  const auto chunk_tel = PaxCompressedJit::GetDecompressionTelemetry();

  EXPECT_EQ(chunk_res.row_indices, grid_res.row_indices);
  EXPECT_EQ(chunk_res.stats.rgs_jit_decompressed,
            grid_res.stats.rgs_jit_decompressed);
  EXPECT_EQ(chunk_res.stats.decompressed_rows,
            grid_res.stats.decompressed_rows);
  EXPECT_EQ(chunk_res.stats.decompressed_bytes,
            grid_res.stats.decompressed_bytes);
  EXPECT_EQ(chunk_res.stats.decompressed_rows, kN);
  EXPECT_EQ(chunk_res.stats.decompressed_bytes, kN * sizeof(int64_t));

  const auto& grid_op =
      grid_tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kSimple8b)]
                           [static_cast<size_t>(PaxJitOpKind::kFilterIntMask)];
  const auto& chunk_op =
      chunk_tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kSimple8b)]
                            [static_cast<size_t>(PaxJitOpKind::kFilterIntMask)];
  EXPECT_EQ(chunk_op.decompressed_jit_rgs, grid_op.decompressed_jit_rgs);
  EXPECT_EQ(chunk_op.decompressed_rows, grid_op.decompressed_rows);
  EXPECT_EQ(chunk_op.decompressed_bytes, grid_op.decompressed_bytes);
}

TEST(PaxCompressedJitTest,
     FusedDoubleAggSparseGatherVsBatchBySchemeAndSelectivity) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }

  constexpr uint32_t kN = 256;
  std::vector<int64_t> keys(kN);
  std::vector<int64_t> dbl_bits(kN);
  std::vector<double> dbls(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    keys[i] = static_cast<int64_t>(i);
    dbls[i] = std::numbers::pi + (static_cast<double>(i) * 0.37);
    std::memcpy(&dbl_bits[i], &dbls[i], sizeof(double));
  }

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "BITWEAVE");
  const PaxNativeBlock key_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, keys, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "PLAIN");
  const PaxNativeBlock plain_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl_bits, {});
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "CHIMP");
  const PaxNativeBlock chimp_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");

  ASSERT_EQ(plain_blk.subs.size(), 1U);
  ASSERT_EQ(chimp_blk.subs.size(), 1U);
  ASSERT_EQ(plain_blk.subs[0].scheme, PaxChunk::Scheme::kPlain);
  ASSERT_EQ(chimp_blk.subs[0].scheme, PaxChunk::Scheme::kChimp);

  const std::array<uint32_t, 1> block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 2> plain_cols = {{
      {.raw_bytes = {}, .owned_block = &key_blk},
      {.raw_bytes = {}, .owned_block = &plain_blk},
  }};
  const std::array<PaxNativeColBlockRef, 2> chimp_cols = {{
      {.raw_bytes = {}, .owned_block = &key_blk},
      {.raw_bytes = {}, .owned_block = &chimp_blk},
  }};
  const PaxNativeGrid plain_grid{.block_count = 1,
                                 .col_count = 2,
                                 .block_rows = block_rows.data(),
                                 .cols = plain_cols.data()};
  const PaxNativeGrid chimp_grid{.block_count = 1,
                                 .col_count = 2,
                                 .block_rows = block_rows.data(),
                                 .cols = chimp_cols.data()};
  const PaxDoubleAggSpec agg_spec{.shape = PaxDoubleAggShape::kSingleCol,
                                  .col0 = 1};

  for (const uint32_t alive : {1U, 8U, 63U, 64U, 128U, kN}) {
    double expected_sum = 0.0;
    for (uint32_t i = 0; i < alive; ++i) {
      expected_sum += dbls[i];
    }
    const std::array<PaxIntRangePred, 1> ipreds = {
        PaxIntRangePred{.col = 0,
                        .has_lo = true,
                        .lo = 0,
                        .has_hi = true,
                        .hi = static_cast<int64_t>(alive) - 1}};

    const auto plain_res =
        PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
            plain_grid, ipreds, {}, {}, agg_spec, 1);
    const auto chimp_res =
        PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
            chimp_grid, ipreds, {}, {}, agg_spec, 1);

    EXPECT_EQ(plain_res.count, alive) << "alive=" << alive;
    EXPECT_EQ(chimp_res.count, alive) << "alive=" << alive;
    EXPECT_NEAR(plain_res.sum, expected_sum, 1e-6) << "alive=" << alive;
    EXPECT_NEAR(chimp_res.sum, expected_sum, 1e-6) << "alive=" << alive;

    const uint64_t expected_plain_rows = (alive * 4 < kN) ? alive : kN;
    EXPECT_EQ(plain_res.stats.decompressed_rows, expected_plain_rows)
        << "alive=" << alive;
    EXPECT_EQ(plain_res.stats.decompressed_bytes,
              expected_plain_rows * sizeof(double))
        << "alive=" << alive;
    EXPECT_EQ(chimp_res.stats.decompressed_rows, kN) << "alive=" << alive;
    EXPECT_EQ(chimp_res.stats.decompressed_bytes, kN * sizeof(double))
        << "alive=" << alive;
  }
}

TEST(PaxCompressedJitTest, PaxChunkAndNativeBlockDecompressionTelemetryParity) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }

  constexpr uint32_t kN = 256;
  std::vector<int64_t> ivals(kN);
  std::vector<int64_t> d0_bits(kN);
  std::vector<int64_t> d1_bits(kN);
  std::vector<Row> rows;
  rows.reserve(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    ivals[i] = static_cast<int64_t>((i * 53) % 400);
    const double d0 = 1.5 + (static_cast<double>(i) * 0.25);
    const double d1 = 2.0 + (static_cast<double>(i % 19) * 0.125);
    std::memcpy(&d0_bits[i], &d0, sizeof(double));
    std::memcpy(&d1_bits[i], &d1, sizeof(double));
    rows.emplace_back(std::vector<Value>{
        Value(static_cast<int64_t>(i)), Value(ivals[i]), Value(d0), Value(d1)});
  }

  Schema schema("t",
                {Column(ColumnName("pk"), ValueType::kInt64,
                        Constraint(Constraint::kPrimaryKey)),
                 Column(ColumnName("k"), ValueType::kInt64),
                 Column(ColumnName("d0"), ValueType::kDouble),
                 Column(ColumnName("d1"), ValueType::kDouble)},
                0, 1);

  // 1) Universal INT64 FilterCountSum: PaxChunk vs Block API parity.
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "SIMPLE8B");
  const PaxNativeBlock s8_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, ivals, {});
  auto s8_chunk_or =
      PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, schema), schema);
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  ASSERT_TRUE(s8_chunk_or.HasValue());
  const PaxChunk s8_chunk = s8_chunk_or.MoveValue();

  const PaxIntRangePred ipred{
      .col = 1, .has_lo = true, .lo = 50, .has_hi = true, .hi = 200};
  const PaxIntRangePred blk_ipred{
      .col = 0, .has_lo = true, .lo = 50, .has_hi = true, .hi = 200};

  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto blk_sum = PaxCompressedJit::FilterCountSumBlock(s8_blk, blk_ipred);
  const auto blk_tel = PaxCompressedJit::GetDecompressionTelemetry();

  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto chk_sum = PaxCompressedJit::FilterCountSumColumn(s8_chunk, ipred);
  const auto chk_tel = PaxCompressedJit::GetDecompressionTelemetry();

  EXPECT_EQ(chk_sum.count, blk_sum.count);
  EXPECT_EQ(chk_sum.sum, blk_sum.sum);
  EXPECT_EQ(chk_sum.stats.rgs_jit_executed, blk_sum.stats.rgs_jit_executed);
  EXPECT_EQ(chk_sum.stats.rgs_jit_decompressed,
            blk_sum.stats.rgs_jit_decompressed);
  EXPECT_EQ(chk_sum.stats.decompressed_rows, kN);
  EXPECT_EQ(chk_sum.stats.decompressed_bytes, kN * sizeof(int64_t));
  EXPECT_EQ(
      chk_tel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kSimple8b)]
                       [static_cast<size_t>(PaxJitOpKind::kFilterCountSumInt)]
          .decompressed_bytes,
      blk_tel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kSimple8b)]
                       [static_cast<size_t>(PaxJitOpKind::kFilterCountSumInt)]
          .decompressed_bytes);

  // 2) Universal DOUBLE predicate mask + 3) Multi-column DOUBLE aggregate.
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "CHIMP");
  const PaxNativeBlock chimp_d0 =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, d0_bits, {});
  const PaxNativeBlock chimp_d1 =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, d1_bits, {});
  auto chimp_chunk_or =
      PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, schema), schema);
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  ASSERT_TRUE(chimp_chunk_or.HasValue());
  const PaxChunk chimp_chunk = chimp_chunk_or.MoveValue();

  const std::array<PaxDoubleRangePred, 1> dpreds = {
      PaxDoubleRangePred{.col = 2,
                         .has_lo = true,
                         .lo_inclusive = true,
                         .lo = 10.0,
                         .has_hi = true,
                         .hi_inclusive = true,
                         .hi = 40.0}};
  const std::array<uint32_t, 1> block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 4> grid_cols = {{
      {},
      {.raw_bytes = {}, .owned_block = &s8_blk},
      {.raw_bytes = {}, .owned_block = &chimp_d0},
      {.raw_bytes = {}, .owned_block = &chimp_d1},
  }};
  const PaxNativeGrid grid{.block_count = 1,
                           .col_count = 4,
                           .block_rows = block_rows.data(),
                           .cols = grid_cols.data()};

  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto g_dmask =
      PaxCompressedJit::FilterRowIndicesNativeGrid(grid, {}, dpreds, {}, 1);
  const auto g_dtel = PaxCompressedJit::GetDecompressionTelemetry();

  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto c_dmask =
      PaxCompressedJit::FilterRowIndices(chimp_chunk, {}, dpreds, {}, 1);
  const auto c_dtel = PaxCompressedJit::GetDecompressionTelemetry();

  EXPECT_EQ(c_dmask.row_indices, g_dmask.row_indices);
  EXPECT_EQ(c_dmask.stats.decompressed_rows, kN);
  EXPECT_EQ(c_dmask.stats.decompressed_bytes, kN * sizeof(double));
  EXPECT_EQ(
      c_dtel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kChimp)]
                       [static_cast<size_t>(PaxJitOpKind::kFilterDoubleMask)]
          .decompressed_bytes,
      g_dtel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kChimp)]
                       [static_cast<size_t>(PaxJitOpKind::kFilterDoubleMask)]
          .decompressed_bytes);

  const PaxDoubleAggSpec agg_spec{
      .shape = PaxDoubleAggShape::kMulTwoCols, .col0 = 2, .col1 = 3};
  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto c_agg = PaxCompressedJit::FusedDoubleFilterAggregate(
      chimp_chunk, {}, dpreds, {}, agg_spec, 1);
  const auto c_agg_tel = PaxCompressedJit::GetDecompressionTelemetry();
  EXPECT_GT(c_agg.count, 0U);
  EXPECT_EQ(c_agg.stats.rgs_fallback, 1U);
  EXPECT_EQ(
      c_agg_tel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kChimp)]
                       [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)]
          .decompressed_rows,
      2U * kN);
  EXPECT_EQ(
      c_agg_tel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kChimp)]
                       [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)]
          .decompressed_bytes,
      size_t{2} * kN * sizeof(double));
}

TEST(PaxCompressedJitTest,
     PaxChunkMultiColFallbackAttributesDistinctSchemesAndOrderInvariance) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }

  constexpr uint32_t kN = 128;
  const Schema schema("t_mixed", {Column("pk", ValueType::kInt64),
                                  Column("k", ValueType::kInt64),
                                  Column("d_noisy", ValueType::kDouble),
                                  Column("d_const", ValueType::kDouble)});
  std::vector<Row> rows;
  rows.reserve(kN);
  double expected_sum = 0.0;
  for (uint32_t i = 0; i < kN; ++i) {
    // High-precision non-decimal values force a non-ALP floating-point scheme
    // (Chimp/Patas/Fpc/Plain), while `d_const` encodes as `kConst`.
    const double d_noisy =
        1.23456789012345 + (static_cast<double>(i) * 0.31415926535);
    const double d_const = 2.5;
    if (i < 64) {
      expected_sum += d_noisy * d_const;
    }
    rows.emplace_back(std::vector<Value>{Value(static_cast<int64_t>(i)),
                                         Value(static_cast<int64_t>(i)),
                                         Value(d_noisy), Value(d_const)});
  }

  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  auto chunk_or =
      PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, schema), schema);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  const auto s_noisy =
      static_cast<PaxChunk::Scheme>(chunk.GetFooter().encodings[2]);
  const auto s_const =
      static_cast<PaxChunk::Scheme>(chunk.GetFooter().encodings[3]);
  ASSERT_NE(s_noisy, s_const);
  ASSERT_EQ(s_const, PaxChunk::Scheme::kConst);

  const std::array<PaxIntRangePred, 1> ipreds = {PaxIntRangePred{
      .col = 1, .has_lo = true, .lo = 0, .has_hi = true, .hi = 63}};

  for (const auto [col0, col1] :
       std::array<std::pair<slot_t, slot_t>, 2>{{{2, 3}, {3, 2}}}) {
    const PaxDoubleAggSpec spec{
        .shape = PaxDoubleAggShape::kMulTwoCols, .col0 = col0, .col1 = col1};
    PaxCompressedJit::ResetDecompressionTelemetry();
    const auto res = PaxCompressedJit::FusedDoubleFilterAggregate(
        chunk, ipreds, {}, {}, spec, 1);
    const auto tel = PaxCompressedJit::GetDecompressionTelemetry();

    EXPECT_EQ(res.count, 64U);
    EXPECT_NEAR(res.sum, expected_sum, 1e-6);
    EXPECT_EQ(res.stats.rgs_fallback, 1U);
    EXPECT_EQ(tel.totals.fallback_rgs, 1U);

    const auto& noisy_cnt =
        tel.by_scheme_op[static_cast<size_t>(s_noisy)]
                        [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)];
    const auto& const_cnt =
        tel.by_scheme_op[static_cast<size_t>(s_const)]
                        [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)];
    EXPECT_EQ(noisy_cnt.decompressed_rows, kN);
    EXPECT_EQ(noisy_cnt.decompressed_bytes, kN * sizeof(double));
    EXPECT_EQ(const_cnt.decompressed_rows, kN);
    EXPECT_EQ(const_cnt.decompressed_bytes, kN * sizeof(double));
  }
}

namespace {

PaxNativeBlock MakeSyntheticAlpBlock(
    uint32_t n, uint8_t exp, PaxChunk::Scheme inner_backend,
    const std::vector<char>& inner_payload,
    const std::vector<std::pair<uint16_t, double>>& exceptions) {
  std::vector<char> raw;
  raw.reserve(4 + (exceptions.size() * 10) + inner_payload.size());
  raw.push_back(static_cast<char>(exp));
  raw.push_back(static_cast<char>(static_cast<uint8_t>(inner_backend)));
  const auto nexc = static_cast<uint16_t>(exceptions.size());
  raw.push_back(static_cast<char>((nexc >> 8) & 0xFF));
  raw.push_back(static_cast<char>(nexc & 0xFF));
  for (const auto& [pos, val] : exceptions) {
    raw.push_back(static_cast<char>((pos >> 8) & 0xFF));
    raw.push_back(static_cast<char>(pos & 0xFF));
    uint64_t bits = 0;
    std::memcpy(&bits, &val, sizeof(bits));
    for (int sh = 56; sh >= 0; sh -= 8) {
      raw.push_back(static_cast<char>((bits >> sh) & 0xFF));
    }
  }
  raw.insert(raw.end(), inner_payload.begin(), inner_payload.end());

  PaxNativeBlock blk;
  blk.type = ValueType::kDouble;
  blk.total_rows = n;
  blk.subs.push_back(PaxNativeSubRegion{
      .scheme = PaxChunk::Scheme::kAlp,
      .param = 0,
      .row_count = n,
      .bytes = std::move(raw),
  });
  return blk;
}

std::vector<char> EncodeInnerMantissas(const std::vector<int64_t>& mantissas,
                                       const char* force_scheme,
                                       PaxChunk::Scheme expected_scheme) {
  SetTestEnv("TINYLAMB_FORCE_SCHEME", force_scheme);
  const PaxNativeBlock blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, mantissas, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  EXPECT_EQ(blk.subs.size(), 1U);
  EXPECT_EQ(blk.subs[0].scheme, expected_scheme);
  return blk.subs[0].bytes;
}

}  // namespace

TEST(PaxCompressedJitTest, AlpGatherMatchesFullDecodeOnDuplicateAndOutOfOrder) {
  constexpr uint32_t kN = 8;
  const std::vector<int64_t> const_mantissas(kN, 2);
  const std::vector<char> const_inner =
      EncodeInnerMantissas(const_mantissas, "CONST", PaxChunk::Scheme::kConst);
  const std::vector<std::pair<uint16_t, double>> excs = {{1, 3.5}, {5, -7.25}};
  const PaxNativeBlock alp_const =
      MakeSyntheticAlpBlock(kN, 0, PaxChunk::Scheme::kConst, const_inner, excs);

  const std::vector<int64_t> bw_mantissas = {10, 20, 30, 40, 50, 60, 70, 80};
  const std::vector<char> bw_inner = EncodeInnerMantissas(
      bw_mantissas, "BITWEAVE", PaxChunk::Scheme::kBitWeave);
  const PaxNativeBlock alp_bw =
      MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kBitWeave, bw_inner, excs);

  const std::vector<std::vector<uint32_t>> index_patterns = {
      {1, 1},
      {1, 1, 1, 5, 5},
      {0, 0, 2, 2, 7, 7},
      {5, 1, 1, 0, 5, 5, 2, 2, 1, 7, 0},
      {7, 6, 5, 4, 3, 2, 1, 0},
  };

  for (const PaxNativeBlock* blk : {&alp_const, &alp_bw}) {
    const auto& bytes = blk->subs[0].bytes;
    std::vector<int64_t> full_decoded(kN, 0);
    ASSERT_TRUE(DecodePaxSubRegionNumeric(bytes.data(), bytes.size(),
                                          PaxChunk::Scheme::kAlp, 0, kN,
                                          full_decoded.data()));

    for (const auto& indices : index_patterns) {
      std::vector<int64_t> gathered(indices.size(), 0);
      ASSERT_TRUE(GatherPaxSubRegionNumeric(bytes.data(), bytes.size(),
                                            PaxChunk::Scheme::kAlp, 0, kN,
                                            indices, gathered.data()));
      for (size_t i = 0; i < indices.size(); ++i) {
        EXPECT_EQ(gathered[i], full_decoded[indices[i]])
            << "mismatch at pos " << i << " row " << indices[i];
      }
    }
  }
}

TEST(PaxCompressedJitTest, AlpSparseGatherRespectsExceptionsAndInnerBackend) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }

  constexpr uint32_t kN = 1024;
  std::vector<int64_t> keys(kN);
  std::vector<int64_t> const_mantissas(kN, 125);
  std::vector<int64_t> dict_mantissas(kN);
  std::vector<int64_t> bw_mantissas(kN);
  std::vector<int64_t> rle_mantissas(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    keys[i] = static_cast<int64_t>(i);
    dict_mantissas[i] = 1000 + static_cast<int64_t>(i % 12);
    bw_mantissas[i] = 1000 + static_cast<int64_t>((i * 37) % 1000);
    rle_mantissas[i] = (i < 512) ? 100 : 200;
  }

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "BITWEAVE");
  const PaxNativeBlock key_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, keys, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");

  const std::vector<char> const_inner =
      EncodeInnerMantissas(const_mantissas, "CONST", PaxChunk::Scheme::kConst);
  const std::vector<char> dict_inner =
      EncodeInnerMantissas(dict_mantissas, "DICT", PaxChunk::Scheme::kDict);
  const std::vector<char> bw_inner = EncodeInnerMantissas(
      bw_mantissas, "BITWEAVE", PaxChunk::Scheme::kBitWeave);
  const std::vector<char> rle_inner =
      EncodeInnerMantissas(rle_mantissas, "RLE", PaxChunk::Scheme::kRle);

  auto make_excs = [](uint32_t count) {
    std::vector<std::pair<uint16_t, double>> excs;
    excs.reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
      const auto pos =
          static_cast<uint16_t>((static_cast<uint64_t>(i) * kN) / count);
      excs.emplace_back(pos, std::numbers::pi + static_cast<double>(i));
    }
    return excs;
  };

  struct Case {
    const char* name;
    PaxNativeBlock blk;
    uint32_t alive;
    bool expect_fast_gather;
    uint32_t expect_decompressed_rows;
  };
  std::vector<Case> cases;
  cases.push_back({"const_alive8_nexc256_gathers",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kConst,
                                         const_inner, make_excs(256)),
                   8, true, 8});
  cases.push_back({"const_alive246_nexc8_batches",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kConst,
                                         const_inner, make_excs(8)),
                   246, false, kN});
  cases.push_back({"dict_alive344_nexc8_gathers",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kDict,
                                         dict_inner, make_excs(8)),
                   344, true, 344});
  cases.push_back({"dict_alive380_nexc8_batches",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kDict,
                                         dict_inner, make_excs(8)),
                   380, false, kN});
  cases.push_back({"dict_alive455_nexc256_gathers",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kDict,
                                         dict_inner, make_excs(256)),
                   455, true, 455});
  cases.push_back({"dict_alive500_nexc256_batches",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kDict,
                                         dict_inner, make_excs(256)),
                   500, false, kN});
  cases.push_back({"bw_alive8_nexc256_gathers",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kBitWeave,
                                         bw_inner, make_excs(256)),
                   8, true, 8});
  cases.push_back({"bw_alive380_nexc8_gathers",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kBitWeave,
                                         bw_inner, make_excs(8)),
                   380, true, 380});
  cases.push_back({"bw_alive420_nexc8_batches",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kBitWeave,
                                         bw_inner, make_excs(8)),
                   420, false, kN});
  cases.push_back({"bw_alive500_nexc256_gathers",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kBitWeave,
                                         bw_inner, make_excs(256)),
                   500, true, 500});
  cases.push_back({"bw_alive550_nexc256_batches",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kBitWeave,
                                         bw_inner, make_excs(256)),
                   550, false, kN});
  cases.push_back({"rle_alive8_nexc1_batches",
                   MakeSyntheticAlpBlock(kN, 1, PaxChunk::Scheme::kRle,
                                         rle_inner, make_excs(1)),
                   8, false, kN});

  const PaxDoubleAggSpec agg_spec{.shape = PaxDoubleAggShape::kSingleCol,
                                  .col0 = 1};

  for (const auto& tc : cases) {
    SCOPED_TRACE(tc.name);
    const auto& bytes = tc.blk.subs[0].bytes;
    EXPECT_EQ(
        IsPaxSubRegionFastRandomAccess(bytes.data(), bytes.size(),
                                       PaxChunk::Scheme::kAlp, kN, tc.alive),
        tc.expect_fast_gather);

    std::vector<int64_t> ref_bits(kN, 0);
    ASSERT_TRUE(DecodePaxSubRegionNumeric(bytes.data(), bytes.size(),
                                          PaxChunk::Scheme::kAlp, 0, kN,
                                          ref_bits.data()));
    double expected_sum = 0.0;
    for (uint32_t i = 0; i < tc.alive; ++i) {
      double d = 0.0;
      std::memcpy(&d, &ref_bits[i], sizeof(double));
      expected_sum += d;
    }

    const std::array<PaxIntRangePred, 1> ipreds = {PaxIntRangePred{
        .col = 0, .has_lo = true, .lo = 0, .has_hi = true, .hi = tc.alive - 1}};
    const std::array<uint32_t, 1> block_rows = {kN};
    const std::array<PaxNativeColBlockRef, 2> cols = {{
        {.raw_bytes = {}, .owned_block = &key_blk},
        {.raw_bytes = {}, .owned_block = &tc.blk},
    }};
    const PaxNativeGrid grid{.block_count = 1,
                             .col_count = 2,
                             .block_rows = block_rows.data(),
                             .cols = cols.data()};
    const auto res = PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
        grid, ipreds, {}, {}, agg_spec, 1);

    EXPECT_EQ(res.count, tc.alive);
    EXPECT_NEAR(res.sum, expected_sum, 1e-6);
    EXPECT_EQ(res.stats.decompressed_rows, tc.expect_decompressed_rows);
    EXPECT_EQ(res.stats.decompressed_bytes,
              tc.expect_decompressed_rows * sizeof(double));
  }
}

TEST(PaxCompressedJitTest, NativeGridZoneMapAllPassFirstPredCountStar) {
  constexpr uint32_t kN = 512;
  std::vector<int64_t> ids(kN);
  std::vector<int64_t> ks(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    ids[i] = static_cast<int64_t>(i);
    ks[i] = static_cast<int64_t>(i);
  }
  const PaxNativeBlock id_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, ids, {});
  const PaxNativeBlock k_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, ks, {});
  const std::array<uint32_t, 1> block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 2> cols = {{
      {.raw_bytes = {},
       .owned_block = &id_blk,
       .has_null = false,
       .has_min_max = true,
       .min_int = 0,
       .max_int = static_cast<int64_t>(kN - 1)},
      {.raw_bytes = {},
       .owned_block = &k_blk,
       .has_null = false,
       .has_min_max = true,
       .min_int = 0,
       .max_int = static_cast<int64_t>(kN - 1)},
  }};
  const PaxNativeGrid grid{.block_count = 1,
                           .col_count = 2,
                           .block_rows = block_rows.data(),
                           .cols = cols.data()};
  const std::array<PaxIntRangePred, 2> ipreds = {
      PaxIntRangePred{.col = 0, .has_lo = true, .lo = 0, .has_hi = false},
      PaxIntRangePred{.col = 1, .has_lo = false, .has_hi = true, .hi = 199},
  };
  const PaxDoubleAggSpec agg_spec{.shape = PaxDoubleAggShape::kCountStar};

  const auto agg_res = PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
      grid, ipreds, {}, {}, agg_spec, 1);
  const auto rows_res =
      PaxCompressedJit::FilterRowIndicesNativeGrid(grid, ipreds, {}, {}, 1);

  EXPECT_EQ(agg_res.count, 200U);
  EXPECT_EQ(agg_res.stats.rgs_fallback, 0U);
  EXPECT_EQ(rows_res.row_indices.size(), 200U);
  EXPECT_EQ(rows_res.stats.rgs_fallback, 0U);
}

TEST(PaxCompressedJitTest, ForBpWideByteWidths5To7DirectJit) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM ORC JIT not enabled";
  }

  constexpr uint32_t kN = 129;
  const std::array<uint32_t, 3> bpvs = {5, 6, 7};
  for (uint32_t bpv : bpvs) {
    const int64_t span = int64_t{1} << (8 * (bpv - 1) + 2);
    std::vector<int64_t> vals(kN);
    for (uint32_t i = 0; i < kN; ++i) {
      vals[i] = 1000 + (static_cast<int64_t>(i % 7) * (span / 6));
    }
    SetTestEnv("TINYLAMB_FORCE_SCHEME", "FORBP");
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "bpv=" << bpv;
    ASSERT_EQ(blk.subs[0].scheme, PaxChunk::Scheme::kForBp) << "bpv=" << bpv;
    ASSERT_EQ(blk.subs[0].param, bpv) << "bpv=" << bpv;

    const int64_t lo = 1000 + (span / 6);
    const int64_t hi = 1000 + (4 * (span / 6));
    uint64_t exp_cnt = 0;
    __int128 exp_sum = 0;
    for (int64_t v : vals) {
      if (v >= lo && v <= hi) {
        ++exp_cnt;
        exp_sum += static_cast<__int128>(v);
      }
    }
    const PaxIntRangePred pred{
        .col = 0, .has_lo = true, .lo = lo, .has_hi = true, .hi = hi};

    const auto res = PaxCompressedJit::FilterCountSumBlock(blk, pred);
    alignas(64) std::array<uint64_t, 16> mask{};
    PaxJitStats mst;
    const uint32_t alive = PaxCompressedJit::FilterMaskSubRegion(
        blk.subs[0], pred, /*and_mode=*/false, mask.data(), &mst);

    EXPECT_EQ(res.count, exp_cnt) << "bpv=" << bpv;
    EXPECT_EQ(res.sum, exp_sum) << "bpv=" << bpv;
    EXPECT_EQ(res.stats.rgs_fallback, 0U) << "bpv=" << bpv;
    EXPECT_EQ(res.stats.rgs_jit_direct_compressed, 1U) << "bpv=" << bpv;
    EXPECT_EQ(res.stats.rgs_jit_decompressed, 0U) << "bpv=" << bpv;
    EXPECT_EQ(alive, exp_cnt) << "bpv=" << bpv;
    EXPECT_EQ(mst.rgs_fallback, 0U) << "bpv=" << bpv;
    EXPECT_EQ(mst.rgs_jit_direct_compressed, 1U) << "bpv=" << bpv;
    EXPECT_EQ(mst.rgs_jit_decompressed, 0U) << "bpv=" << bpv;
    EXPECT_NE(res.stats.FormatSummary().find("direct_compressed=1"),
              std::string::npos);
  }
}

TEST(PaxCompressedJitTest, PaxJitQueryScopeAggregatesAcrossCallsAndNesting) {
  constexpr uint32_t kN = 128;
  std::vector<int64_t> vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    vals[i] = 100 + static_cast<int64_t>(i);
  }
  const PaxNativeBlock blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});
  const PaxIntRangePred pred{
      .col = 0, .has_lo = true, .lo = 110, .has_hi = true, .hi = 150};

  PaxJitStats outer_stats;
  PaxJitStats inner_stats;
  {
    PaxJitQueryScope outer(&outer_stats);
    PaxJitQueryScope dup_outer(&outer_stats);
    const auto r1 = PaxCompressedJit::FilterCountSumBlock(blk, pred);
    EXPECT_EQ(r1.count, 41U);
    {
      PaxJitQueryScope inner(&inner_stats);
      const auto r2 = PaxCompressedJit::FilterCountSumBlock(blk, pred);
      EXPECT_EQ(r2.count, 41U);
    }
  }

  EXPECT_EQ(PaxJitQueryScope::Current(), nullptr);
  EXPECT_EQ(outer_stats.rgs_total, 2U);
  EXPECT_EQ(inner_stats.rgs_total, 1U);
  EXPECT_NE(outer_stats.FormatSummary().find("rgs_total=2"), std::string::npos);
}

TEST(PaxCompressedJitTest,
     FilterCountSumBlockDirectArmsCoverArithBp128FastPforDictAndAlp) {
  constexpr uint32_t kN = 512;
  std::vector<int64_t> mono(kN);
  std::vector<int64_t> small_dict(kN);
  std::vector<int64_t> lanes(kN);
  std::vector<int64_t> dbl_const_bits(kN);
  std::vector<int64_t> dbl_alp_bits(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    mono[i] = 1000 + (static_cast<int64_t>(i) * 3);
    small_dict[i] = 10 + (static_cast<int64_t>(i % 12) * 5);
    lanes[i] = (i % 2 == 0) ? (100 + (static_cast<int64_t>(i / 2) * 5))
                            : (5000 + (static_cast<int64_t>(i / 2) * 11));
    const double dc = 42.5;
    std::memcpy(&dbl_const_bits[i], &dc, sizeof(dc));
    const double da = 10.0 + (static_cast<double>(i % 32) * 0.25);
    std::memcpy(&dbl_alp_bits[i], &da, sizeof(da));
  }

  auto check_direct_int = [&](const char* name, PaxChunk::Scheme expected,
                              const std::vector<int64_t>& vals, int64_t lo,
                              int64_t hi, bool require_llvm) {
    if (require_llvm && !PaxCompressedJit::IsAvailable()) {
      return;
    }
    SetTestEnv("TINYLAMB_FORCE_SCHEME", name);
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "scheme=" << name;
    ASSERT_EQ(blk.subs[0].scheme, expected) << "scheme=" << name;

    uint64_t exp_cnt = 0;
    __int128 exp_sum = 0;
    for (int64_t v : vals) {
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
    EXPECT_EQ(res.stats.rgs_jit_direct_compressed, 1U) << "scheme=" << name;
    EXPECT_EQ(res.stats.rgs_jit_decompressed, 0U) << "scheme=" << name;
    EXPECT_EQ(res.stats.rgs_fallback, 0U) << "scheme=" << name;
  };

  check_direct_int("ARITH", PaxChunk::Scheme::kArith, mono, 1200, 2000, false);
  check_direct_int("BP128", PaxChunk::Scheme::kBp128, mono, 1200, 2000, false);
  check_direct_int("FASTPFOR", PaxChunk::Scheme::kFastPfor, mono, 1200, 2000,
                   false);
  check_direct_int("DELTAFASTPFOR", PaxChunk::Scheme::kDeltaFastPfor, mono,
                   1200, 2000, false);
  check_direct_int("DICT", PaxChunk::Scheme::kDict, small_dict, 20, 50, true);
  check_direct_int("OPDICT", PaxChunk::Scheme::kOpDict, small_dict, 20, 50,
                   true);
  check_direct_int("ELIASFANO", PaxChunk::Scheme::kEliasFano, mono, 1200, 2000,
                   true);
  check_direct_int("LANE", PaxChunk::Scheme::kLane, lanes, 200, 5500, true);

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "CONST");
  const PaxNativeBlock const_dbl_blk = EncodePaxNativeNumericBlock(
      ValueType::kDouble, false, dbl_const_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  ASSERT_EQ(const_dbl_blk.subs.size(), 1U);
  ASSERT_EQ(const_dbl_blk.subs[0].scheme, PaxChunk::Scheme::kConst);
  const PaxDoubleRangePred const_dpred{.col = 0,
                                       .has_lo = true,
                                       .lo_inclusive = true,
                                       .lo = 40.0,
                                       .has_hi = true,
                                       .hi_inclusive = true,
                                       .hi = 45.0};

  const auto const_dres =
      PaxCompressedJit::FilterCountSumDoubleBlock(const_dbl_blk, const_dpred);

  EXPECT_EQ(const_dres.count, kN);
  EXPECT_NEAR(const_dres.sum, 42.5 * static_cast<double>(kN), 1e-9);
  EXPECT_EQ(const_dres.stats.rgs_jit_direct_compressed, 1U);
  EXPECT_EQ(const_dres.stats.rgs_jit_decompressed, 0U);
  EXPECT_EQ(const_dres.stats.rgs_fallback, 0U);

  if (PaxCompressedJit::IsAvailable()) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", "ALP");
    const PaxNativeBlock alp_dbl_blk = EncodePaxNativeNumericBlock(
        ValueType::kDouble, false, dbl_alp_bits, {});
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(alp_dbl_blk.subs.size(), 1U);
    ASSERT_EQ(alp_dbl_blk.subs[0].scheme, PaxChunk::Scheme::kAlp);
    const PaxDoubleRangePred alp_dpred{.col = 0,
                                       .has_lo = true,
                                       .lo_inclusive = true,
                                       .lo = 12.0,
                                       .has_hi = true,
                                       .hi_inclusive = true,
                                       .hi = 15.5};
    uint64_t exp_cnt = 0;
    double exp_sum = 0.0;
    for (uint32_t i = 0; i < kN; ++i) {
      double d = 0.0;
      std::memcpy(&d, &dbl_alp_bits[i], sizeof(d));
      if (d >= 12.0 && d <= 15.5) {
        ++exp_cnt;
        exp_sum += d;
      }
    }

    const auto alp_dres =
        PaxCompressedJit::FilterCountSumDoubleBlock(alp_dbl_blk, alp_dpred);

    EXPECT_EQ(alp_dres.count, exp_cnt);
    EXPECT_NEAR(alp_dres.sum, exp_sum, 1e-9);
    EXPECT_EQ(alp_dres.stats.rgs_jit_direct_compressed, 1U);
    EXPECT_EQ(alp_dres.stats.rgs_jit_decompressed, 0U);
    EXPECT_EQ(alp_dres.stats.rgs_fallback, 0U);
  }
}

TEST(PaxCompressedJitTest,
     NativeGridReusesDecodedBufferWhenPredicateAndAggShareColumn) {
  constexpr uint32_t kN = 256;
  std::vector<int64_t> d_bits(kN);
  double exp_sum = 0.0;
  uint64_t exp_cnt = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    const double v = 0.01 + (static_cast<double>(i % 10) * 0.01);
    std::memcpy(&d_bits[i], &v, sizeof(v));
    if (v >= 0.03 && v <= 0.07) {
      ++exp_cnt;
      exp_sum += v;
    }
  }
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "PLAIN");
  const PaxNativeBlock blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, d_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  ASSERT_EQ(blk.subs.size(), 1U);
  ASSERT_EQ(blk.subs[0].scheme, PaxChunk::Scheme::kPlain);

  const uint32_t block_rows = kN;
  const PaxNativeColBlockRef col_ref{.raw_bytes = {}, .owned_block = &blk};
  const PaxNativeGrid grid{.block_count = 1,
                           .col_count = 1,
                           .block_rows = &block_rows,
                           .cols = &col_ref};
  const std::array<PaxDoubleRangePred, 1> dbl_preds = {
      PaxDoubleRangePred{.col = 0,
                         .has_lo = true,
                         .lo_inclusive = true,
                         .lo = 0.03,
                         .has_hi = true,
                         .hi_inclusive = true,
                         .hi = 0.07}};
  const PaxDoubleAggSpec agg{.shape = PaxDoubleAggShape::kSingleCol, .col0 = 0};

  const auto res = PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
      grid, {}, dbl_preds, {}, agg, /*threads=*/1);

  EXPECT_EQ(res.count, exp_cnt);
  EXPECT_NEAR(res.sum, exp_sum, 1e-9);
  EXPECT_EQ(res.stats.decompressed_rows, kN);
}

TEST(PaxCompressedJitTest, GatherNumericAndMatchVarcharInSparseFastPaths) {
  constexpr uint32_t kN = 128;
  std::vector<int64_t> dict_vals(kN);
  std::vector<int64_t> bmp_vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    dict_vals[i] = 100 + (static_cast<int64_t>(i % 8) * 10);
    bmp_vals[i] = (i % 3 == 0) ? 7 : 99;
  }
  const std::array<uint32_t, 5> rows = {0, 5, 19, 64, 127};

  for (const auto& [name, scheme, vals] :
       std::vector<std::tuple<const char*, PaxChunk::Scheme,
                              const std::vector<int64_t>*>>{
           {"FORBP", PaxChunk::Scheme::kForBp, &dict_vals},
           {"BITWEAVE", PaxChunk::Scheme::kBitWeave, &dict_vals},
           {"DICT", PaxChunk::Scheme::kDict, &dict_vals},
           {"BITMAP", PaxChunk::Scheme::kBitmap, &bmp_vals},
       }) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", name);
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, *vals, {});
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "scheme=" << name;
    ASSERT_EQ(blk.subs[0].scheme, scheme) << "scheme=" << name;

    std::array<int64_t, 5> got{};
    const bool ok = GatherPaxSubRegionNumeric(
        reinterpret_cast<const char*>(blk.subs[0].bytes.data()),
        blk.subs[0].bytes.size(), blk.subs[0].scheme, blk.subs[0].param, kN,
        rows, got.data());

    ASSERT_TRUE(ok) << "scheme=" << name;
    for (size_t j = 0; j < rows.size(); ++j) {
      EXPECT_EQ(got[j], (*vals)[rows[j]]) << "scheme=" << name << " j=" << j;
    }
  }

  std::vector<uint8_t> vc_bytes;
  std::vector<uint32_t> vc_ends;
  vc_ends.reserve(kN);
  const std::array<std::string_view, 4> pool = {"alpha", "beta", "gamma",
                                                "delta"};
  for (uint32_t i = 0; i < kN; ++i) {
    const std::string_view sv = pool[i % pool.size()];
    vc_bytes.insert(vc_bytes.end(), sv.begin(), sv.end());
    vc_ends.push_back(static_cast<uint32_t>(vc_bytes.size()));
  }
  const std::array<std::string, 2> needles = {"alpha", "gamma"};

  for (const auto& [name, scheme] :
       std::vector<std::pair<const char*, PaxChunk::Scheme>>{
           {"PLAIN", PaxChunk::Scheme::kPlain},
           {"DICT", PaxChunk::Scheme::kDict},
           {"OPDICT", PaxChunk::Scheme::kOpDict},
       }) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", name);
    const PaxNativeBlock blk =
        EncodePaxNativeVarcharBlock(vc_bytes, vc_ends, {}, kN);
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "vc scheme=" << name;
    ASSERT_EQ(blk.subs[0].scheme, scheme) << "vc scheme=" << name;

    std::array<uint64_t, 2> mask = {0x5555555555555555ULL,
                                    0x000000000000000FULL};
    uint32_t alive = 0;
    const bool ok = MatchPaxSubRegionVarcharIn(
        reinterpret_cast<const char*>(blk.subs[0].bytes.data()),
        blk.subs[0].bytes.size(), blk.subs[0].scheme, blk.subs[0].param, kN,
        needles.data(), needles.size(), /*and_mode=*/true, mask.data(), &alive);

    ASSERT_TRUE(ok) << "vc scheme=" << name;
    EXPECT_EQ(alive, 34U) << "vc scheme=" << name;
  }
}

TEST(PaxCompressedJitTest, NullableColumnsMatchScalarEvaluation) {
  std::vector<Column> cols;
  cols.emplace_back(ColumnName("id"), ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  cols.emplace_back(ColumnName("ival"), ValueType::kInt64);
  cols.emplace_back(ColumnName("dval"), ValueType::kDouble);
  cols.emplace_back(ColumnName("sval"), ValueType::kVarChar);
  const Schema sc("nullable_pax_jit", std::move(cols), 0, 1);

  constexpr size_t kRows = 2100;
  static constexpr std::array<const char*, 5> kStrPool = {"", "alpha", "beta",
                                                          "gamma", "delta"};
  std::vector<Row> rows;
  rows.reserve(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    const auto id = static_cast<int64_t>(i + 1);
    const Value ival =
        (i % 3 == 0) ? Value() : Value(static_cast<int64_t>(i % 201) - 100);
    const Value dval =
        (i % 5 == 0)
            ? Value()
            : Value(static_cast<double>(static_cast<int64_t>(i % 41) - 20) *
                    0.5);
    const Value sval = (i % 4 == 0)
                           ? Value()
                           : Value(std::string(kStrPool[i % kStrPool.size()]));
    rows.emplace_back(std::vector<Value>{Value(id), ival, dval, sval});
  }

  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  const PaxIntRangePred int_pred{
      .col = 1, .has_lo = true, .lo = -25, .has_hi = true, .hi = 25};
  uint64_t exp_int_cnt = 0;
  __int128 exp_int_sum = 0;
  for (const Row& r : rows) {
    const Value& v = r[1];
    if (!v.IsNull() && v.value.int_value >= -25 && v.value.int_value <= 25) {
      ++exp_int_cnt;
      exp_int_sum += static_cast<__int128>(v.value.int_value);
    }
  }

  const auto int_res = PaxCompressedJit::FilterCountSumColumn(chunk, int_pred);

  EXPECT_EQ(int_res.count, exp_int_cnt);
  EXPECT_EQ(int_res.sum, exp_int_sum);
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(int_res.stats.rgs_fallback, 0U);
  }

  const PaxVarcharInPred str_pred{.col = 3, .values = {"", "alpha", "gamma"}};
  uint64_t exp_str_cnt = 0;
  for (const Row& r : rows) {
    const Value& v = r[3];
    if (!v.IsNull() &&
        (v.value.varchar_value.empty() || v.value.varchar_value == "alpha" ||
         v.value.varchar_value == "gamma")) {
      ++exp_str_cnt;
    }
  }

  const auto str_res = PaxCompressedJit::FilterCountVarcharIn(chunk, str_pred);

  EXPECT_EQ(str_res.count, exp_str_cnt);
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(str_res.stats.rgs_fallback, 0U);
  }

  const PaxDoubleRangePred dbl_pred{
      .col = 2, .has_lo = true, .lo = -2.0, .has_hi = true, .hi = 2.0};
  std::vector<uint32_t> exp_rows;
  for (size_t i = 0; i < rows.size(); ++i) {
    const Value& iv = rows[i][1];
    const Value& dv = rows[i][2];
    const Value& sv = rows[i][3];
    if (iv.IsNull() || iv.value.int_value < -25 || iv.value.int_value > 25) {
      continue;
    }
    if (dv.IsNull() || dv.value.double_value < -2.0 ||
        dv.value.double_value > 2.0) {
      continue;
    }
    if (sv.IsNull() ||
        !(sv.value.varchar_value.empty() || sv.value.varchar_value == "alpha" ||
          sv.value.varchar_value == "gamma")) {
      continue;
    }
    exp_rows.push_back(static_cast<uint32_t>(i));
  }

  const std::array<PaxIntRangePred, 1> ipreds = {int_pred};
  const std::array<PaxDoubleRangePred, 1> dpreds = {dbl_pred};
  const std::array<PaxVarcharInPred, 1> spreds = {str_pred};
  const auto filt_res =
      PaxCompressedJit::FilterRowIndices(chunk, ipreds, dpreds, spreds, 1);

  EXPECT_EQ(filt_res.row_indices, exp_rows);
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(filt_res.stats.rgs_fallback, 0U);
  }
}

TEST(PaxCompressedJitTest, MatchVarcharInDirectZeroFullDecodeParity) {
  constexpr uint32_t kN = 192;
  std::vector<std::string> strings;
  strings.reserve(kN);
  std::vector<uint8_t> vc_bytes;
  std::vector<uint32_t> vc_ends;
  vc_ends.reserve(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    std::string s;
    if (i == 17U) {
      s = "special-exc";
    } else if (i == 133U) {
      s = "";
    } else {
      s = std::format("order-{}-us", 1000 + static_cast<int>(i % 128U));
    }
    strings.push_back(s);
    vc_bytes.insert(vc_bytes.end(), s.begin(), s.end());
    vc_ends.push_back(static_cast<uint32_t>(vc_bytes.size()));
  }

  const std::vector<std::string> hit_needles = {
      "order-1000-us", "order-1005-us", "special-exc", "", "missing-value"};
  const std::vector<std::string> miss_needles = {"no-such-a", "no-such-b"};

  auto eval_scalar = [&](const std::vector<std::string>& needles, bool and_mode,
                         const std::array<uint64_t, 3>& init_mask) {
    std::array<uint64_t, 3> out = {0, 0, 0};
    uint32_t cnt = 0;
    for (uint32_t i = 0; i < kN; ++i) {
      const uint32_t wi = i >> 6U;
      const uint64_t bit = uint64_t{1} << (i & 63U);
      if (and_mode && (init_mask[wi] & bit) == 0U) {
        continue;
      }
      for (const auto& needle : needles) {
        if (strings[i] == needle) {
          out[wi] |= bit;
          ++cnt;
          break;
        }
      }
    }
    return std::pair{out, cnt};
  };

  const std::array<uint64_t, 3> sparse_init = {
      0x0002000100000021ULL, 0x0000000000000000ULL, 0x0000000000000021ULL};
  const auto [exp_full_mask, exp_full_cnt] =
      eval_scalar(hit_needles, /*and_mode=*/false, sparse_init);
  const auto [exp_and_mask, exp_and_cnt] =
      eval_scalar(hit_needles, /*and_mode=*/true, sparse_init);

  for (const auto& [name, scheme] :
       std::vector<std::pair<const char*, PaxChunk::Scheme>>{
           {"FRONTCODE", PaxChunk::Scheme::kFrontCode},
           {"FSST", PaxChunk::Scheme::kFsst},
           {"DICTX", PaxChunk::Scheme::kDictX},
           {"TEMPLATE", PaxChunk::Scheme::kTemplate},
           {"DSTREAM", PaxChunk::Scheme::kDStream},
       }) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", name);
    const PaxNativeBlock blk =
        EncodePaxNativeVarcharBlock(vc_bytes, vc_ends, {}, kN);
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "scheme=" << name;
    ASSERT_EQ(blk.subs[0].scheme, scheme) << "scheme=" << name;

    std::array<uint64_t, 3> full_mask = {~0ULL, ~0ULL, ~0ULL};
    uint32_t full_alive = 0;
    ASSERT_TRUE(MatchPaxSubRegionVarcharIn(
        reinterpret_cast<const char*>(blk.subs[0].bytes.data()),
        blk.subs[0].bytes.size(), blk.subs[0].scheme, blk.subs[0].param, kN,
        hit_needles.data(), hit_needles.size(), /*and_mode=*/false,
        full_mask.data(), &full_alive))
        << "scheme=" << name;

    EXPECT_EQ(full_alive, exp_full_cnt) << "scheme=" << name;
    EXPECT_EQ(full_mask, exp_full_mask) << "scheme=" << name;

    std::array<uint64_t, 3> and_mask = sparse_init;
    uint32_t and_alive = 0;
    ASSERT_TRUE(MatchPaxSubRegionVarcharIn(
        reinterpret_cast<const char*>(blk.subs[0].bytes.data()),
        blk.subs[0].bytes.size(), blk.subs[0].scheme, blk.subs[0].param, kN,
        hit_needles.data(), hit_needles.size(), /*and_mode=*/true,
        and_mask.data(), &and_alive))
        << "scheme=" << name;

    EXPECT_EQ(and_alive, exp_and_cnt) << "scheme=" << name;
    EXPECT_EQ(and_mask, exp_and_mask) << "scheme=" << name;

    std::array<uint64_t, 3> miss_mask = {~0ULL, ~0ULL, ~0ULL};
    uint32_t miss_alive = 123;
    ASSERT_TRUE(MatchPaxSubRegionVarcharIn(
        reinterpret_cast<const char*>(blk.subs[0].bytes.data()),
        blk.subs[0].bytes.size(), blk.subs[0].scheme, blk.subs[0].param, kN,
        miss_needles.data(), miss_needles.size(), /*and_mode=*/false,
        miss_mask.data(), &miss_alive))
        << "scheme=" << name;

    EXPECT_EQ(miss_alive, 0U) << "scheme=" << name;
    EXPECT_EQ(miss_mask, (std::array<uint64_t, 3>{0, 0, 0}))
        << "scheme=" << name;
  }
}

TEST(PaxCompressedJitTest, VectorizedPlainAndForBpTailLengthsMatchScalar) {
  const Schema sc = MakeLineitemLikeSchema();
  for (const size_t n : {1U, 2U, 3U, 4U, 5U, 7U, 63U, 64U, 65U, 67U, 131U}) {
    const auto rows = GenerateRows(n);
    for (const char* scheme_name : {"PLAIN", "FORBP"}) {
      SetTestEnv("TINYLAMB_FORCE_SCHEME", scheme_name);
      auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
      UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
      ASSERT_TRUE(chunk_or.HasValue())
          << "n=" << n << " scheme=" << scheme_name;
      const PaxChunk chunk = chunk_or.MoveValue();

      const PaxIntRangePred pred{.col = 2,
                                 .has_lo = true,
                                 .lo = 2000000,
                                 .has_hi = true,
                                 .hi = 7000000};
      uint64_t expected_cnt = 0;
      __int128 expected_sum = 0;
      for (const Row& r : rows) {
        const int64_t v = r[2].value.int_value;
        if (v >= pred.lo && v <= pred.hi) {
          ++expected_cnt;
          expected_sum += v;
        }
      }

      const auto got = PaxCompressedJit::FilterCountSumColumn(chunk, pred);

      EXPECT_EQ(got.count, expected_cnt)
          << "n=" << n << " scheme=" << scheme_name;
      EXPECT_EQ(got.sum, expected_sum)
          << "n=" << n << " scheme=" << scheme_name;
    }
  }
}

TEST(PaxCompressedJitTest, Dict64AndEliasFanoFilterCountSumExactInt128) {
  constexpr uint32_t kN = 1024;
  std::vector<int64_t> dict_vals(kN);
  __int128 expected_dict_sum = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    dict_vals[i] = (i % 2 == 0) ? std::numeric_limits<int64_t>::max()
                                : (std::numeric_limits<int64_t>::max() - 1);
    expected_dict_sum += dict_vals[i];
  }
  const PaxNativeBlock dict_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, dict_vals, {});
  const PaxIntRangePred all_pred{.col = 0,
                                 .has_lo = true,
                                 .lo = std::numeric_limits<int64_t>::min(),
                                 .has_hi = true,
                                 .hi = std::numeric_limits<int64_t>::max()};

  const auto dict_res =
      PaxCompressedJit::FilterCountSumBlock(dict_blk, all_pred);

  EXPECT_EQ(dict_res.count, kN);
  EXPECT_EQ(dict_res.sum, expected_dict_sum);

  // Offsets whose sum exceeds UINT64_MAX (BitWeave / ForBp / EliasFano).
  std::vector<int64_t> big_off_vals(kN);
  __int128 expected_big_sum = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    big_off_vals[i] =
        (i == 0) ? int64_t{0} : ((int64_t{1} << 55) + static_cast<int64_t>(i));
    expected_big_sum += big_off_vals[i];
  }
  const PaxNativeBlock big_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, big_off_vals, {});

  const auto big_res = PaxCompressedJit::FilterCountSumBlock(big_blk, all_pred);

  EXPECT_EQ(big_res.count, kN);
  EXPECT_EQ(big_res.sum, expected_big_sum);
}

TEST(PaxCompressedJitTest, VarCharDict64AllPassNoShiftUb) {
  constexpr uint32_t kN = 128;
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  std::vector<Row> rows;
  rows.reserve(kN);
  std::vector<std::string> all_targets;
  all_targets.reserve(64);
  for (uint32_t i = 0; i < 64; ++i) {
    all_targets.push_back("v_" + std::to_string(i));
  }
  for (uint32_t i = 0; i < kN; ++i) {
    rows.push_back(Row({Value(static_cast<int64_t>(i)),
                        Value(std::string(all_targets[i % 64]))}));
  }
  auto chunk_or =
      PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, schema), schema);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();
  const PaxVarcharInPred pred{.col = 1, .values = all_targets};

  const auto res = PaxCompressedJit::FilterCountVarcharIn(chunk, pred);

  EXPECT_EQ(res.count, kN);
}

TEST(PaxCompressedJitTest, AlpMulConstMinusColMulConstPlusColFractionalConst) {
  constexpr uint32_t kN = 16;
  const Schema schema(
      "t", {Column("a", ValueType::kDouble), Column("b", ValueType::kDouble),
            Column("c", ValueType::kDouble)});
  std::vector<Row> rows;
  rows.reserve(kN);
  double expected = 0.0;
  for (uint32_t i = 0; i < kN; ++i) {
    const double a = 100.0;
    const double b = 0.0;
    const double c = 0.0;
    rows.push_back(Row({Value(a), Value(b), Value(c)}));
    expected += a * (1.005 - b) * (1.0 + c);
  }
  auto chunk_or =
      PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, schema), schema);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();
  const PaxDoubleAggSpec spec{
      .shape = PaxDoubleAggShape::kMulConstMinusColMulConstPlusCol,
      .col0 = 0,
      .col1 = 1,
      .col2 = 2,
      .k0 = 1.005,
      .k1 = 1.0};

  const auto res =
      PaxCompressedJit::FusedDoubleFilterAggregate(chunk, {}, {}, {}, spec);

  EXPECT_EQ(res.count, kN);
  EXPECT_NEAR(res.sum, expected, 1e-9);
}

TEST(PaxCompressedJitTest, GroupedVarCharContainsUtf8UnderscoreWildcard) {
  constexpr uint32_t kN = 256;
  const std::array<std::string, 4> vals = {
      "\xe2\x82\xac",  // "€" (1 code point, 3 bytes) -> must NOT match %__%
      "\xe2\x82\xac\xe2\x82\xac",  // "€€" (2 code points) -> must match %__%
      "ab",                        // 2 ASCII code points -> must match %__%
      "a",                         // 1 ASCII code point -> must NOT match %__%
  };
  std::vector<uint8_t> bytes;
  std::vector<uint32_t> ends;
  ends.reserve(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    const std::string& s = vals[i % vals.size()];
    bytes.insert(bytes.end(), s.begin(), s.end());
    ends.push_back(static_cast<uint32_t>(bytes.size()));
  }
  const PaxNativeBlock blk = EncodePaxNativeVarcharBlock(bytes, ends, {}, kN);
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));
  auto dfa = PaxCompressedJit::CompiledContainsDfa::Compile("__", true);
  ASSERT_TRUE(dfa.has_value());

  std::unordered_map<std::string, uint64_t> got;
  auto emit_cb = [](void* ctx, std::string_view key, uint64_t cnt) {
    auto* m = static_cast<std::unordered_map<std::string, uint64_t>*>(ctx);
    (*m)[std::string(key)] += cnt;
  };
  ASSERT_TRUE(PaxCompressedJit::GroupedVarCharContainsCountBlock(
      raw, {}, false, kN, *dfa, &got, emit_cb));

  EXPECT_EQ(got.count("\xe2\x82\xac"), 0U);
  EXPECT_EQ(got.count("a"), 0U);
  EXPECT_EQ(got["\xe2\x82\xac\xe2\x82\xac"], kN / 4U);
  EXPECT_EQ(got["ab"], kN / 4U);
}

TEST(PaxCompressedJitTest, EliasFanoMalformedHighMaxOverflowFallsBackSafely) {
  PaxNativeBlock blk;
  blk.type = ValueType::kInt64;
  blk.total_rows = 1024;
  PaxNativeSubRegion sub;
  sub.scheme = PaxChunk::Scheme::kEliasFano;
  sub.param = 0;
  sub.row_count = 1024;
  // 17-byte header: base=0, maxd=UINT64_MAX, l=0 + 512 zero bytes.
  sub.bytes.assign(17 + 512, 0);
  for (size_t i = 8; i < 16; ++i) {
    sub.bytes[i] = static_cast<char>(0xFFU);
  }
  blk.subs.push_back(std::move(sub));
  const PaxIntRangePred all_pred{.col = 0,
                                 .has_lo = true,
                                 .lo = std::numeric_limits<int64_t>::min(),
                                 .has_hi = true,
                                 .hi = std::numeric_limits<int64_t>::max()};

  // Must not OOB-read or crash when n + high_max overflows size_t.
  const auto res = PaxCompressedJit::FilterCountSumBlock(blk, all_pred);
  EXPECT_LE(res.count, 1024U);
}

TEST(PaxCompressedJitTest,
     FusedTpchQ1DoubleFallsBackWhenMantissaSumOverflowsInt64) {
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
  const Schema sc("lineitem_q1_overflow_test", std::move(cols), 0, 1);

  std::vector<Row> rows;
  constexpr size_t kN = 1024;
  rows.reserve(kN);
  for (size_t i = 0; i < kN; ++i) {
    // 1e16 is exact in IEEE-754 double and encodes as ALP mantissa 10^16;
    // summing 1024 rows exceeds INT64_MAX (~9.22e18) and must not wrap.
    const double ext = 10000000000000000.0 + static_cast<double>(i * 2U);
    rows.emplace_back(std::vector<Value>{
        Value(static_cast<int64_t>(i)), Value(1.0), Value(ext), Value(0.05),
        Value(0.02), Value(static_cast<int64_t>(9000)), Value("A"),
        Value("F")});
  }
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  const auto got = PaxCompressedJit::FusedTpchQ1Double(chunk, 5, 10200, 6, 7, 1,
                                                       2, 3, 4, /*threads=*/1);

  EXPECT_EQ(got.stats.rgs_jit_executed, 0U);
  EXPECT_EQ(got.stats.rgs_fallback, got.stats.rgs_total);
}

TEST(PaxCompressedJitTest, FusedTpchQ1FallsBackOnNullableRowGroups) {
  std::vector<Column> cols;
  cols.emplace_back(ColumnName("__rowid"), ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  cols.emplace_back(ColumnName("l_quantity"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_extendedprice"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_discount"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_tax"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_shipdate"), ValueType::kInt64);
  cols.emplace_back(ColumnName("l_returnflag"), ValueType::kVarChar);
  cols.emplace_back(ColumnName("l_linestatus"), ValueType::kVarChar);
  const Schema sc("lineitem_q1_null_test", std::move(cols), 0, 1);

  std::vector<Row> rows;
  constexpr size_t kN = 2048;
  rows.reserve(kN);
  for (size_t i = 0; i < kN; ++i) {
    // Row group 0 contains NULLs in returnflag and discount; row group 1 has
    // none. The NULL-bearing RG must fall back instead of aggregating as 0.
    const bool in_rg0_null = (i == 10);
    rows.emplace_back(std::vector<Value>{
        Value(static_cast<int64_t>(i)),
        Value(static_cast<int64_t>((i % 50) + 1)),
        Value(static_cast<int64_t>(100000 + (i % 10000))),
        in_rg0_null ? Value() : Value(static_cast<int64_t>(i % 11)),
        Value(static_cast<int64_t>(i % 9)), Value(static_cast<int64_t>(9000)),
        in_rg0_null ? Value() : Value(i % 2 == 0 ? "A" : "N"),
        Value(i % 3 == 0 ? "F" : "O")});
  }
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  const auto got =
      PaxCompressedJit::FusedTpchQ1(chunk, 5, 10200, 6, 7, 1, 2, 3, 4);

  EXPECT_GE(got.stats.rgs_fallback, 1U);
  uint64_t total_count = 0;
  for (const auto& g : got.groups) {
    total_count += g.count_order;
  }
  EXPECT_LE(total_count, kN - 1024U);
}

}  // namespace
}  // namespace tinylamb
