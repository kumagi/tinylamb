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
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/parallel_work.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/process.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/pax_jit_internal.hpp"
#include "table/pax_chunk/fsst_like.hpp"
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
  platform::SetEnv(name, value, 1);
}

void UnsetTestEnv(const char* name) { platform::UnsetEnv(name); }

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

TEST(PaxJitTest, FsstLikeFiltersWithoutExpandingRows) {
  constexpr uint32_t n = 1024;
  std::vector<uint8_t> bytes;
  std::vector<uint32_t> ends;
  for (uint32_t i = 0; i < n; ++i) {
    const auto text =
        "item_" + std::to_string(i) + (((i % 2) != 0U) ? "_blue" : "_green");
    bytes.insert(bytes.end(), text.begin(), text.end());
    ends.push_back(static_cast<uint32_t>(bytes.size()));
  }
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "FSST");
  const auto block = EncodePaxNativeVarcharBlock(bytes, ends, {}, n);
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  ASSERT_EQ(block.subs.at(0).scheme, PaxChunk::Scheme::kFsst);
  std::vector<uint8_t> serialized;
  ASSERT_TRUE(SerializePaxNativeBlock(block, &serialized));
  FsstLikePattern pattern("item\\_%blue");
  std::vector<uint8_t> mask;

  ASSERT_TRUE(PaxCompressedJit::MatchPaxNativeVarCharBlock(
      serialized, n, nullptr,
      [](const void*, std::string_view) {
        ADD_FAILURE() << "decoded FSST row";
        return false;
      },
      nullptr, &mask, &pattern));

  ASSERT_EQ(mask.size(), n);
  for (uint32_t i = 0; i < n; ++i) {
    EXPECT_EQ(mask[i], i % 2);
  }
}

TEST(PaxCompressedJitTest, Q1CacheDistinguishesDiscountAndTaxEncodings) {
  using enum pax_jit_detail::ColReadKind;
  using pax_jit_detail::Q1DoubleKey;

  // These two specializations collided under the former multiply-XOR key.
  const auto a = Q1DoubleKey(1, 2, kBitWeave, 1, kBitWeave, 1, kBitWeave, 1,
                             kConst, 0, false);
  const auto b = Q1DoubleKey(1, 2, kBitWeave, 1, kBitWeave, 1, kBitWeave, 5,
                             kBitWeave, 12, false);

  EXPECT_NE(a, b);
  EXPECT_NE(b, Q1DoubleKey(1, 2, kBitWeave, 1, kBitWeave, 1, kBitWeave, 5,
                           kBitWeave, 12, true));
}

TEST(PaxCompressedJitTest, SingleColumnFilterRowIndicesMatchesScalar) {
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
    std::vector<uint32_t> expected_rows;
    for (size_t i = 0; i < rows.size(); ++i) {
      const int64_t v = rows[i][pred.col].value.int_value;
      const bool lo_ok =
          !pred.has_lo || (pred.lo_inclusive ? v >= pred.lo : v > pred.lo);
      const bool hi_ok =
          !pred.has_hi || (pred.hi_inclusive ? v <= pred.hi : v < pred.hi);
      if (lo_ok && hi_ok) {
        expected_rows.push_back(static_cast<uint32_t>(i));
      }
    }

    const std::array<PaxIntRangePred, 1> single_pred = {pred};
    const auto got = PaxCompressedJit::FilterRowIndices(chunk, single_pred, {},
                                                        {}, /*threads=*/1);

    EXPECT_EQ(got.row_indices, expected_rows) << "col=" << pred.col;
    if (PaxCompressedJit::IsAvailable()) {
      EXPECT_EQ(got.stats.rgs_fallback, 0U) << "col=" << pred.col;
    }
  }
}

TEST(PaxCompressedJitTest, VarcharOpDictInFilterRowIndicesMatchesScalar) {
  const Schema sc = MakeLineitemLikeSchema();
  const auto rows = GenerateRows(2500);
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  std::vector<uint32_t> expected;
  for (size_t i = 0; i < rows.size(); ++i) {
    if (rows[i][6].value.varchar_value == "A" ||
        rows[i][6].value.varchar_value == "R") {
      expected.push_back(static_cast<uint32_t>(i));
    }
  }

  const std::array<PaxVarcharInPred, 1> str_preds = {
      PaxVarcharInPred{.col = 6, .values = {"A", "R"}}};
  const auto got =
      PaxCompressedJit::FilterRowIndices(chunk, {}, {}, str_preds, 1);

  EXPECT_EQ(got.row_indices, expected);
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(got.stats.rgs_fallback, 0U);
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
    const __int128_t qty = r[1].value.int_value;
    const __int128_t ext = r[2].value.int_value;
    const __int128_t disc = r[3].value.int_value;
    const __int128_t tax = r[4].value.int_value;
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

TEST(PaxCompressedJitTest, AllRetained36SchemesDirectCompressedJitParity) {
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
  const std::array<uint32_t, 1> block_rows = {kN};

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

    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw)) << "scheme=" << name;

    std::vector<uint32_t> exp_rows;
    for (uint32_t i = 0; i < vals.size(); ++i) {
      const int64_t v = (!nulls.empty() && nulls[i] != 0) ? 0 : vals[i];
      if (v >= lo && v <= hi) {
        exp_rows.push_back(i);
      }
    }

    const PaxIntRangePred pred{
        .col = 0, .has_lo = true, .lo = lo, .has_hi = true, .hi = hi};
    alignas(64) std::array<uint64_t, 16> mask{};
    uint32_t alive = 0;
    PaxJitStats mst;
    ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
        raw, kN, pred, /*and_mode=*/false, mask.data(), &alive, &mst))
        << "mask scheme=" << name;
    EXPECT_EQ(alive, exp_rows.size()) << "mask scheme=" << name;
    EXPECT_EQ(mst.rgs_fallback, 0U) << "mask scheme=" << name;

    const bool small_dict = [&]() {
      if (expected_scheme != PaxChunk::Scheme::kDict &&
          expected_scheme != PaxChunk::Scheme::kOpDict) {
        return false;
      }
      std::unordered_set<int64_t> uniq(vals.begin(), vals.end());
      return uniq.size() <= 64;
    }();
    const bool expect_direct_int =
        expected_scheme == PaxChunk::Scheme::kConst ||
        expected_scheme == PaxChunk::Scheme::kPlain ||
        expected_scheme == PaxChunk::Scheme::kForBp ||
        expected_scheme == PaxChunk::Scheme::kBitWeave || small_dict ||
        expected_scheme == PaxChunk::Scheme::kBitmap;
    const bool expect_structured_int =
        expected_scheme == PaxChunk::Scheme::kRleBp ||
        expected_scheme == PaxChunk::Scheme::kRleDelta ||
        expected_scheme == PaxChunk::Scheme::kFreq ||
        expected_scheme == PaxChunk::Scheme::kArith ||
        expected_scheme == PaxChunk::Scheme::kLane;
    if (expect_direct_int) {
      EXPECT_GT(mst.rgs_jit_direct_compressed, 0U) << "mask scheme=" << name;
      EXPECT_EQ(mst.rgs_jit_decompressed, 0U) << "mask scheme=" << name;
    } else if (expect_structured_int) {
      EXPECT_GT(mst.rgs_jit_executed, 0U) << "mask scheme=" << name;
      EXPECT_EQ(mst.rgs_jit_decompressed, 0U) << "mask scheme=" << name;
    } else {
      EXPECT_GT(mst.rgs_jit_direct_compressed + mst.rgs_jit_decompressed +
                    mst.rgs_pruned_empty + mst.rgs_pruned_full,
                0U)
          << "mask scheme=" << name;
    }

    const std::array<PaxNativeColBlockRef, 1> grid_cols = {{
        {.raw_bytes = raw, .owned_block = nullptr},
    }};
    const PaxNativeGrid grid{.block_count = 1,
                             .col_count = 1,
                             .block_rows = block_rows.data(),
                             .cols = grid_cols.data()};
    const std::array<PaxIntRangePred, 1> ipreds = {pred};
    const auto row_res =
        PaxCompressedJit::FilterRowIndicesNativeGrid(grid, ipreds, {}, {}, 1);
    EXPECT_EQ(row_res.row_indices, exp_rows) << "grid scheme=" << name;
    EXPECT_EQ(row_res.stats.rgs_fallback, 0U) << "grid scheme=" << name;
  };

  const std::vector<std::pair<const char*, PaxChunk::Scheme>> mono_schemes = {
      {"PLAIN", PaxChunk::Scheme::kPlain},
      {"FORBP", PaxChunk::Scheme::kForBp},
      {"DICT", PaxChunk::Scheme::kDict},
      {"DELTAFP", PaxChunk::Scheme::kDeltaFp},
      {"BITWEAVE", PaxChunk::Scheme::kBitWeave},
      {"ELIASFANO", PaxChunk::Scheme::kEliasFano},
      {"PFOR", PaxChunk::Scheme::kPfor},
      {"OPDICT", PaxChunk::Scheme::kOpDict},
      {"RLEDICT", PaxChunk::Scheme::kRleDict},
      {"DICTX", PaxChunk::Scheme::kDictX},
      {"ARITH", PaxChunk::Scheme::kArith},
      {"BP128", PaxChunk::Scheme::kBp128},
      {"RLEDELTA", PaxChunk::Scheme::kRleDelta},
      {"RLEIDX", PaxChunk::Scheme::kRleIdx},
      {"STREAMVBYTE", PaxChunk::Scheme::kStreamVByte},
      {"FASTPFOR", PaxChunk::Scheme::kFastPfor},
      {"DELTAFASTPFOR", PaxChunk::Scheme::kDeltaFastPfor},
  };
  for (const auto& [name, scheme] : mono_schemes) {
    check_int_scheme(name, scheme, mono, {}, 1200, 2000);
  }
  check_int_scheme("CONST", PaxChunk::Scheme::kConst, const_vals, {}, 700, 800);
  check_int_scheme("DICT", PaxChunk::Scheme::kDict, runs, {}, 60, 150);
  check_int_scheme("OPDICT", PaxChunk::Scheme::kOpDict, runs, {}, 60, 150);
  check_int_scheme("RLE", PaxChunk::Scheme::kRle, runs, {}, 60, 150);
  check_int_scheme("OPRLE", PaxChunk::Scheme::kOpRle, runs, {}, 60, 150);
  check_int_scheme("RLEBP", PaxChunk::Scheme::kRleBp, runs, {}, 60, 150);
  check_int_scheme("PLA", PaxChunk::Scheme::kPla, pla_vals, {}, 200, 5000);
  check_int_scheme("MOD", PaxChunk::Scheme::kMod, mod_vals, {}, 10, 35);
  check_int_scheme("BITMAP", PaxChunk::Scheme::kBitmap, two_val, {}, 10, 15);
  check_int_scheme("FREQ", PaxChunk::Scheme::kFreq, skewed, {}, 40, 205);
  check_int_scheme("TOPK", PaxChunk::Scheme::kTopk, skewed, {}, 40, 205);
  check_int_scheme("LANES", PaxChunk::Scheme::kLane, lanes, {}, 150, 5500);
  check_int_scheme("SPARSE", PaxChunk::Scheme::kSparse, sparse_vals,
                   sparse_nulls, 100, 500);

  std::vector<int64_t> dbl_bits(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    const double d = static_cast<double>(100 + (i % 97)) / 10.0;
    std::memcpy(&dbl_bits[i], &d, sizeof(d));
  }
  const std::vector<std::pair<const char*, PaxChunk::Scheme>> dbl_schemes = {
      {"PLAIN", PaxChunk::Scheme::kPlain},
      {"ALP", PaxChunk::Scheme::kAlp},
      {"CHIMP128", PaxChunk::Scheme::kChimp128},
      {"ALPRDTANS", PaxChunk::Scheme::kAlpRdTans},
      {"PATAS", PaxChunk::Scheme::kPatas},
  };
  for (const auto& [name, scheme] : dbl_schemes) {
    constexpr double kDlo = 12.0;
    constexpr double kDhi = 16.5;
    SetTestEnv("TINYLAMB_FORCE_SCHEME", name);
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl_bits, {});
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    ASSERT_EQ(blk.subs.size(), 1U) << "dbl scheme=" << name;
    EXPECT_EQ(blk.subs[0].scheme, scheme)
        << "forced dbl scheme=" << name
        << " actually stored id=" << static_cast<int>(blk.subs[0].scheme);
    covered_ids[static_cast<size_t>(blk.subs[0].scheme)] = true;

    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw)) << "dbl scheme=" << name;

    std::vector<uint32_t> exp_dbl_rows;
    double exp_sum = 0.0;
    for (uint32_t i = 0; i < kN; ++i) {
      double d = 0.0;
      std::memcpy(&d, &dbl_bits[i], sizeof(d));
      if (d >= kDlo && d <= kDhi) {
        exp_dbl_rows.push_back(i);
        exp_sum += d;
      }
    }
    const PaxDoubleRangePred dpred{.col = 0,
                                   .has_lo = true,
                                   .lo_inclusive = true,
                                   .lo = kDlo,
                                   .has_hi = true,
                                   .hi_inclusive = true,
                                   .hi = kDhi};
    const std::array<PaxDoubleRangePred, 1> dpreds = {dpred};
    const std::array<PaxNativeColBlockRef, 1> grid_cols = {{
        {.raw_bytes = raw, .owned_block = nullptr},
    }};
    const PaxNativeGrid grid{.block_count = 1,
                             .col_count = 1,
                             .block_rows = block_rows.data(),
                             .cols = grid_cols.data()};

    const auto row_res =
        PaxCompressedJit::FilterRowIndicesNativeGrid(grid, {}, dpreds, {}, 1);
    EXPECT_EQ(row_res.row_indices, exp_dbl_rows) << "dbl mask scheme=" << name;
    EXPECT_EQ(row_res.stats.rgs_fallback, 0U) << "dbl mask scheme=" << name;

    const PaxDoubleAggSpec agg_spec{.shape = PaxDoubleAggShape::kSingleCol,
                                    .col0 = 0};
    const auto agg_res = PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
        grid, {}, dpreds, {}, agg_spec, 1);
    EXPECT_EQ(agg_res.count, exp_dbl_rows.size()) << "dbl scheme=" << name;
    EXPECT_NEAR(agg_res.sum, exp_sum, 1e-9) << "dbl scheme=" << name;
    EXPECT_EQ(agg_res.stats.rgs_fallback, 0U) << "dbl scheme=" << name;
    if (scheme == PaxChunk::Scheme::kAlp) {
      EXPECT_GT(agg_res.stats.rgs_jit_direct_compressed, 0U)
          << "dbl scheme=" << name;
    } else {
      EXPECT_GT(agg_res.stats.rgs_jit_direct_compressed +
                    agg_res.stats.rgs_jit_decompressed,
                0U)
          << "dbl scheme=" << name;
    }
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
  std::vector<uint32_t> exp_vc_rows;
  for (uint32_t i = 0; i < vc_strs.size(); ++i) {
    if (vc_strs[i] == spred.values[0] || vc_strs[i] == spred.values[1]) {
      exp_vc_rows.push_back(i);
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

    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw)) << "vc scheme=" << name;

    alignas(64) std::array<uint64_t, 16> mask{};
    uint32_t alive = 0;
    PaxJitStats mst;
    ASSERT_TRUE(PaxCompressedJit::FilterBytesInNativeBlock(
        raw, kN, spred, /*and_mode=*/false, mask.data(), &alive, &mst))
        << "vc scheme=" << name;
    EXPECT_EQ(alive, exp_vc_rows.size()) << "vc scheme=" << name;
    EXPECT_EQ(mst.rgs_fallback, 0U) << "vc scheme=" << name;

    const std::array<PaxNativeColBlockRef, 1> grid_cols = {{
        {.raw_bytes = raw, .owned_block = nullptr},
    }};
    const PaxNativeGrid grid{.block_count = 1,
                             .col_count = 1,
                             .block_rows = block_rows.data(),
                             .cols = grid_cols.data()};
    const std::array<PaxVarcharInPred, 1> spreds = {spred};
    const auto row_res =
        PaxCompressedJit::FilterRowIndicesNativeGrid(grid, {}, {}, spreds, 1);
    EXPECT_EQ(row_res.row_indices, exp_vc_rows) << "vc grid scheme=" << name;
    EXPECT_EQ(row_res.stats.rgs_fallback, 0U) << "vc grid scheme=" << name;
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
  std::vector<__int128_t> sum_i(kGroups, 0), pos_i(kGroups, 0),
      neg_i(kGroups, 0);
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
  if (!(dfa.has_value())) {
    FAIL() << "Expected a value for dfa";
  }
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
  if (!(dfa_wc.has_value())) {
    FAIL() << "Expected a value for dfa_wc";
  }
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
  std::vector<__int128_t> sum0(kGroups, 0), pos0(kGroups, 0), neg0(kGroups, 0);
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
  std::vector<__int128_t> sum0(kGroups, 0), pos0(kGroups, 0), neg0(kGroups, 0);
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
  if (!(dfa.has_value())) {
    FAIL() << "Expected a value for dfa";
  }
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
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "DELTAFP");
  const PaxNativeBlock dfp_blk =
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
  ASSERT_EQ(dfp_blk.subs.size(), 1U);
  ASSERT_EQ(dfp_blk.subs[0].scheme, PaxChunk::Scheme::kDeltaFp);
  ASSERT_EQ(dict_blk.subs.size(), 1U);
  ASSERT_EQ(dict_blk.subs[0].scheme, PaxChunk::Scheme::kDict);
  ASSERT_EQ(fsst_blk.subs.size(), 1U);
  ASSERT_EQ(fsst_blk.subs[0].scheme, PaxChunk::Scheme::kFsst);
  ASSERT_EQ(alp_blk.subs.size(), 1U);
  ASSERT_EQ(alp_blk.subs[0].scheme, PaxChunk::Scheme::kAlp);
  ASSERT_EQ(plain_dbl_blk.subs.size(), 1U);
  ASSERT_EQ(plain_dbl_blk.subs[0].scheme, PaxChunk::Scheme::kPlain);

  std::vector<uint8_t> bw_raw;
  std::vector<uint8_t> dfp_raw;
  std::vector<uint8_t> dict_raw;
  std::vector<uint8_t> fsst_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(bw_blk, &bw_raw));
  ASSERT_TRUE(SerializePaxNativeBlock(dfp_blk, &dfp_raw));
  ASSERT_TRUE(SerializePaxNativeBlock(dict_blk, &dict_raw));
  ASSERT_TRUE(SerializePaxNativeBlock(fsst_blk, &fsst_raw));

  const PaxIntRangePred int_pred{
      .col = 0, .has_lo = true, .lo = 1200, .has_hi = true, .hi = 2000};
  alignas(64) std::array<uint64_t, 16> bw_mask{};
  alignas(64) std::array<uint64_t, 16> dfp_mask{};
  uint32_t bw_alive = 0;
  uint32_t dfp_alive = 0;
  PaxJitStats bw_st;
  PaxJitStats dfp_st;
  ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
      bw_raw, kN, int_pred, false, bw_mask.data(), &bw_alive, &bw_st));
  ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
      dfp_raw, kN, int_pred, false, dfp_mask.data(), &dfp_alive, &dfp_st));

  EXPECT_EQ(bw_alive, dfp_alive);
  EXPECT_EQ(bw_mask, dfp_mask);
  EXPECT_EQ(bw_st.rgs_jit_direct_compressed, 1U);
  EXPECT_EQ(bw_st.rgs_jit_decompressed, 0U);
  EXPECT_EQ(bw_st.decompressed_rows, 0U);
  EXPECT_EQ(dfp_st.rgs_fallback, 0U);
  EXPECT_EQ(dfp_st.rgs_jit_direct_compressed, 0U);
  EXPECT_EQ(dfp_st.rgs_jit_decompressed, 1U);
  EXPECT_EQ(dfp_st.decompressed_rows, kN);
  EXPECT_EQ(dfp_st.decompressed_bytes, kN * sizeof(int64_t));

  alignas(64) std::array<uint64_t, 16> mask{};
  PaxJitStats dict_st;
  uint32_t dict_alive = 0;
  const PaxIntRangePred dict_pred{
      .col = 0, .has_lo = true, .lo = 12, .has_hi = true, .hi = 15};
  ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
      dict_raw, kN, dict_pred, false, mask.data(), &dict_alive, &dict_st));
  EXPECT_EQ(dict_st.rgs_jit_direct_compressed, 1U);
  EXPECT_EQ(dict_st.rgs_jit_decompressed, 0U);
  EXPECT_EQ(dict_st.decompressed_rows, 0U);

  PaxJitStats fsst_st;
  uint32_t fsst_alive = 0;
  const PaxVarcharInPred str_pred{.col = 0, .values = {"prefix_item_7"}};
  ASSERT_TRUE(PaxCompressedJit::FilterBytesInNativeBlock(
      fsst_raw, kN, str_pred, false, mask.data(), &fsst_alive, &fsst_st));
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
  EXPECT_EQ(tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kDeltaFp)]
                            [static_cast<size_t>(PaxJitOpKind::kFilterIntMask)]
                                .decompressed_jit_rgs,
            1U);
  EXPECT_EQ(tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kBitWeave)]
                            [static_cast<size_t>(PaxJitOpKind::kFilterIntMask)]
                                .direct_compressed_rgs,
            3U);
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

  std::vector<uint8_t> plain_raw;
  std::vector<uint8_t> fsst_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(plain_blk, &plain_raw));
  ASSERT_TRUE(SerializePaxNativeBlock(fsst_blk, &fsst_raw));

  const PaxVarcharInPred pred{
      .col = 0,
      .values = {"https://example.org/catalog/item_prefix_7",
                 "https://example.org/catalog/item_prefix_42"}};
  alignas(64) std::array<uint64_t, 16> mask_plain{};
  alignas(64) std::array<uint64_t, 16> mask_fsst{};
  uint32_t alive_plain = 0;
  uint32_t alive_fsst = 0;
  PaxJitStats plain_st;
  PaxJitStats fsst_st;

  ASSERT_TRUE(PaxCompressedJit::FilterBytesInNativeBlock(
      plain_raw, kN, pred, false, mask_plain.data(), &alive_plain, &plain_st));
  ASSERT_TRUE(PaxCompressedJit::FilterBytesInNativeBlock(
      fsst_raw, kN, pred, false, mask_fsst.data(), &alive_fsst, &fsst_st));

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
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "PATAS");
  const PaxNativeBlock dbl1_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl1_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");

  ASSERT_EQ(dbl0_blk.subs.size(), 1U);
  ASSERT_EQ(dbl1_blk.subs.size(), 1U);
  ASSERT_EQ(dbl0_blk.subs[0].scheme, PaxChunk::Scheme::kPlain);
  ASSERT_EQ(dbl1_blk.subs[0].scheme, PaxChunk::Scheme::kPatas);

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
  const auto& patas_op =
      tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kPatas)]
                      [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)];
  EXPECT_EQ(plain_op.decompressed_jit_rgs, 1U);
  EXPECT_EQ(plain_op.decompressed_rows, kN);
  EXPECT_EQ(plain_op.decompressed_bytes, kN * sizeof(double));
  EXPECT_EQ(patas_op.decompressed_jit_rgs, 0U);
  EXPECT_EQ(patas_op.decompressed_rows, kN);
  EXPECT_EQ(patas_op.decompressed_bytes, kN * sizeof(double));
}

TEST(PaxCompressedJitTest, PaxChunkGenericIntMaskMatchesBlockApiTelemetry) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }

  constexpr uint32_t kN = 256;
  std::vector<int64_t> vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    vals[i] = static_cast<int64_t>((i / 2) * 3);
  }

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "DELTAFP");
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
  ASSERT_EQ(native_blk.subs[0].scheme, PaxChunk::Scheme::kDeltaFp);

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
      grid_tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kDeltaFp)]
                           [static_cast<size_t>(PaxJitOpKind::kFilterIntMask)];
  const auto& chunk_op =
      chunk_tel.by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kDeltaFp)]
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
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "PATAS");
  const PaxNativeBlock patas_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl_bits, {});
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");

  ASSERT_EQ(plain_blk.subs.size(), 1U);
  ASSERT_EQ(patas_blk.subs.size(), 1U);
  ASSERT_EQ(plain_blk.subs[0].scheme, PaxChunk::Scheme::kPlain);
  ASSERT_EQ(patas_blk.subs[0].scheme, PaxChunk::Scheme::kPatas);

  const std::array<uint32_t, 1> block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 2> plain_cols = {{
      {.raw_bytes = {}, .owned_block = &key_blk},
      {.raw_bytes = {}, .owned_block = &plain_blk},
  }};
  const std::array<PaxNativeColBlockRef, 2> patas_cols = {{
      {.raw_bytes = {}, .owned_block = &key_blk},
      {.raw_bytes = {}, .owned_block = &patas_blk},
  }};
  const PaxNativeGrid plain_grid{.block_count = 1,
                                 .col_count = 2,
                                 .block_rows = block_rows.data(),
                                 .cols = plain_cols.data()};
  const PaxNativeGrid patas_grid{.block_count = 1,
                                 .col_count = 2,
                                 .block_rows = block_rows.data(),
                                 .cols = patas_cols.data()};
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
    const auto patas_res =
        PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
            patas_grid, ipreds, {}, {}, agg_spec, 1);

    EXPECT_EQ(plain_res.count, alive) << "alive=" << alive;
    EXPECT_EQ(patas_res.count, alive) << "alive=" << alive;
    EXPECT_NEAR(plain_res.sum, expected_sum, 1e-6) << "alive=" << alive;
    EXPECT_NEAR(patas_res.sum, expected_sum, 1e-6) << "alive=" << alive;

    const uint64_t expected_plain_rows = (alive * 4 < kN) ? alive : kN;
    EXPECT_EQ(plain_res.stats.decompressed_rows, expected_plain_rows)
        << "alive=" << alive;
    EXPECT_EQ(plain_res.stats.decompressed_bytes,
              expected_plain_rows * sizeof(double))
        << "alive=" << alive;
    EXPECT_EQ(patas_res.stats.decompressed_rows, kN) << "alive=" << alive;
    EXPECT_EQ(patas_res.stats.decompressed_bytes, kN * sizeof(double))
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
    ivals[i] = static_cast<int64_t>((i / 2) * 2);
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

  // 1) Universal INT64 FilterRowIndices: PaxChunk vs NativeGrid telemetry
  // parity.
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "DELTAFP");
  const PaxNativeBlock dfp_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, ivals, {});
  auto dfp_chunk_or =
      PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, schema), schema);
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  ASSERT_TRUE(dfp_chunk_or.HasValue());
  const PaxChunk dfp_chunk = dfp_chunk_or.MoveValue();

  const PaxIntRangePred ipred{
      .col = 1, .has_lo = true, .lo = 50, .has_hi = true, .hi = 200};
  const std::array<PaxIntRangePred, 1> ipreds = {ipred};
  const std::array<uint32_t, 1> int_block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 2> int_grid_cols = {{
      {},
      {.raw_bytes = {}, .owned_block = &dfp_blk},
  }};
  const PaxNativeGrid int_grid{.block_count = 1,
                               .col_count = 2,
                               .block_rows = int_block_rows.data(),
                               .cols = int_grid_cols.data()};

  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto blk_rows_res =
      PaxCompressedJit::FilterRowIndicesNativeGrid(int_grid, ipreds, {}, {}, 1);
  const auto blk_tel = PaxCompressedJit::GetDecompressionTelemetry();

  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto chk_rows_res =
      PaxCompressedJit::FilterRowIndices(dfp_chunk, ipreds, {}, {}, 1);
  const auto chk_tel = PaxCompressedJit::GetDecompressionTelemetry();

  EXPECT_EQ(chk_rows_res.row_indices, blk_rows_res.row_indices);
  EXPECT_EQ(chk_rows_res.stats.rgs_jit_executed,
            blk_rows_res.stats.rgs_jit_executed);
  EXPECT_EQ(chk_rows_res.stats.rgs_jit_decompressed,
            blk_rows_res.stats.rgs_jit_decompressed);
  EXPECT_EQ(chk_rows_res.stats.decompressed_rows, kN);
  EXPECT_EQ(chk_rows_res.stats.decompressed_bytes, kN * sizeof(int64_t));
  EXPECT_EQ(chk_tel
                .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kDeltaFp)]
                             [static_cast<size_t>(PaxJitOpKind::kFilterIntMask)]
                .decompressed_bytes,
            blk_tel
                .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kDeltaFp)]
                             [static_cast<size_t>(PaxJitOpKind::kFilterIntMask)]
                .decompressed_bytes);

  // 2) Universal DOUBLE predicate mask + 3) Multi-column DOUBLE aggregate.
  SetTestEnv("TINYLAMB_FORCE_SCHEME", "PATAS");
  const PaxNativeBlock patas_d0 =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, d0_bits, {});
  const PaxNativeBlock patas_d1 =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, d1_bits, {});
  auto patas_chunk_or =
      PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, schema), schema);
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  ASSERT_TRUE(patas_chunk_or.HasValue());
  const PaxChunk patas_chunk = patas_chunk_or.MoveValue();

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
      {.raw_bytes = {}, .owned_block = &dfp_blk},
      {.raw_bytes = {}, .owned_block = &patas_d0},
      {.raw_bytes = {}, .owned_block = &patas_d1},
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
      PaxCompressedJit::FilterRowIndices(patas_chunk, {}, dpreds, {}, 1);
  const auto c_dtel = PaxCompressedJit::GetDecompressionTelemetry();

  EXPECT_EQ(c_dmask.row_indices, g_dmask.row_indices);
  EXPECT_EQ(c_dmask.stats.decompressed_rows, kN);
  EXPECT_EQ(c_dmask.stats.decompressed_bytes, kN * sizeof(double));
  EXPECT_EQ(
      c_dtel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kPatas)]
                       [static_cast<size_t>(PaxJitOpKind::kFilterDoubleMask)]
          .decompressed_bytes,
      g_dtel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kPatas)]
                       [static_cast<size_t>(PaxJitOpKind::kFilterDoubleMask)]
          .decompressed_bytes);

  const PaxDoubleAggSpec agg_spec{
      .shape = PaxDoubleAggShape::kMulTwoCols, .col0 = 2, .col1 = 3};
  PaxCompressedJit::ResetDecompressionTelemetry();
  const auto c_agg = PaxCompressedJit::FusedDoubleFilterAggregate(
      patas_chunk, {}, dpreds, {}, agg_spec, 1);
  const auto c_agg_tel = PaxCompressedJit::GetDecompressionTelemetry();
  EXPECT_GT(c_agg.count, 0U);
  EXPECT_EQ(c_agg.stats.rgs_fallback, 1U);
  EXPECT_EQ(
      c_agg_tel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kPatas)]
                       [static_cast<size_t>(PaxJitOpKind::kFusedDoubleAgg)]
          .decompressed_rows,
      2U * kN);
  EXPECT_EQ(
      c_agg_tel
          .by_scheme_op[static_cast<size_t>(PaxChunk::Scheme::kPatas)]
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
    for (int64_t v : vals) {
      if (v >= lo && v <= hi) {
        ++exp_cnt;
      }
    }
    const PaxIntRangePred pred{
        .col = 0, .has_lo = true, .lo = lo, .has_hi = true, .hi = hi};

    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw)) << "bpv=" << bpv;
    alignas(64) std::array<uint64_t, 16> mask{};
    uint32_t alive = 0;
    PaxJitStats mst;
    ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
        raw, kN, pred, /*and_mode=*/false, mask.data(), &alive, &mst))
        << "bpv=" << bpv;

    EXPECT_EQ(alive, exp_cnt) << "bpv=" << bpv;
    EXPECT_EQ(mst.rgs_fallback, 0U) << "bpv=" << bpv;
    EXPECT_EQ(mst.rgs_jit_direct_compressed, 1U) << "bpv=" << bpv;
    EXPECT_EQ(mst.rgs_jit_decompressed, 0U) << "bpv=" << bpv;
    EXPECT_NE(mst.FormatSummary().find("direct_compressed=1"),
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
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));
  const PaxIntRangePred pred{
      .col = 0, .has_lo = true, .lo = 110, .has_hi = true, .hi = 150};

  PaxJitStats outer_stats;
  PaxJitStats inner_stats;
  {
    PaxJitQueryScope outer(&outer_stats);
    PaxJitQueryScope dup_outer(&outer_stats);
    alignas(64) std::array<uint64_t, 2> mask1{};
    uint32_t alive1 = 0;
    ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
        raw, kN, pred, false, mask1.data(), &alive1, nullptr));
    EXPECT_EQ(alive1, 41U);
    {
      PaxJitQueryScope inner(&inner_stats);
      alignas(64) std::array<uint64_t, 2> mask2{};
      uint32_t alive2 = 0;
      ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
          raw, kN, pred, false, mask2.data(), &alive2, nullptr));
      EXPECT_EQ(alive2, 41U);
    }
  }

  EXPECT_EQ(PaxJitQueryScope::Current(), nullptr);
  EXPECT_EQ(outer_stats.rgs_total, 2U);
  EXPECT_EQ(inner_stats.rgs_total, 1U);
  EXPECT_NE(outer_stats.FormatSummary().find("rgs_total=2"), std::string::npos);
}

TEST(PaxCompressedJitTest,
     NativeBlockDirectMaskAndDoubleAggCoverDirectArmsAndAlp) {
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
    for (int64_t v : vals) {
      if (v >= lo && v <= hi) {
        ++exp_cnt;
      }
    }
    const PaxIntRangePred pred{
        .col = 0, .has_lo = true, .lo = lo, .has_hi = true, .hi = hi};

    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw)) << "scheme=" << name;
    alignas(64) std::array<uint64_t, 8> mask{};
    uint32_t alive = 0;
    PaxJitStats st;
    ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
        raw, kN, pred, /*and_mode=*/false, mask.data(), &alive, &st))
        << "scheme=" << name;

    EXPECT_EQ(alive, exp_cnt) << "scheme=" << name;
    EXPECT_EQ(st.rgs_fallback, 0U) << "scheme=" << name;
    if (expected == PaxChunk::Scheme::kArith ||
        expected == PaxChunk::Scheme::kLane) {
      EXPECT_GT(st.rgs_jit_executed, 0U) << "scheme=" << name;
      EXPECT_EQ(st.rgs_jit_decompressed, 0U) << "scheme=" << name;
    } else if (expected == PaxChunk::Scheme::kDict ||
               expected == PaxChunk::Scheme::kOpDict) {
      EXPECT_EQ(st.rgs_jit_direct_compressed, 1U) << "scheme=" << name;
      EXPECT_EQ(st.rgs_jit_decompressed, 0U) << "scheme=" << name;
    } else {
      EXPECT_EQ(st.rgs_jit_direct_compressed + st.rgs_jit_decompressed, 1U)
          << "scheme=" << name;
    }
  };

  check_direct_int("ARITH", PaxChunk::Scheme::kArith, mono, 1200, 2000, false);
  check_direct_int("BP128", PaxChunk::Scheme::kBp128, mono, 1200, 2000, true);
  check_direct_int("FASTPFOR", PaxChunk::Scheme::kFastPfor, mono, 1200, 2000,
                   true);
  check_direct_int("DELTAFASTPFOR", PaxChunk::Scheme::kDeltaFastPfor, mono,
                   1200, 2000, true);
  check_direct_int("DICT", PaxChunk::Scheme::kDict, small_dict, 20, 50, true);
  check_direct_int("OPDICT", PaxChunk::Scheme::kOpDict, small_dict, 20, 50,
                   true);
  check_direct_int("ELIASFANO", PaxChunk::Scheme::kEliasFano, mono, 1200, 2000,
                   true);
  check_direct_int("LANES", PaxChunk::Scheme::kLane, lanes, 200, 5500, false);

  const std::array<uint32_t, 1> block_rows = {kN};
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
  const std::array<PaxDoubleRangePred, 1> const_dpreds = {const_dpred};
  const std::array<PaxNativeColBlockRef, 1> const_cols = {{
      {.raw_bytes = {}, .owned_block = &const_dbl_blk},
  }};
  const PaxNativeGrid const_grid{.block_count = 1,
                                 .col_count = 1,
                                 .block_rows = block_rows.data(),
                                 .cols = const_cols.data()};
  const PaxDoubleAggSpec dbl_agg_spec{.shape = PaxDoubleAggShape::kSingleCol,
                                      .col0 = 0};

  const auto const_dres =
      PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
          const_grid, {}, const_dpreds, {}, dbl_agg_spec, 1);

  EXPECT_EQ(const_dres.count, kN);
  EXPECT_NEAR(const_dres.sum, 42.5 * static_cast<double>(kN), 1e-9);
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
    const std::array<PaxDoubleRangePred, 1> alp_dpreds = {alp_dpred};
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
    const std::array<PaxNativeColBlockRef, 1> alp_cols = {{
        {.raw_bytes = {}, .owned_block = &alp_dbl_blk},
    }};
    const PaxNativeGrid alp_grid{.block_count = 1,
                                 .col_count = 1,
                                 .block_rows = block_rows.data(),
                                 .cols = alp_cols.data()};

    const auto alp_dres =
        PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
            alp_grid, {}, alp_dpreds, {}, dbl_agg_spec, 1);

    EXPECT_EQ(alp_dres.count, exp_cnt);
    EXPECT_NEAR(alp_dres.sum, exp_sum, 1e-9);
    EXPECT_GE(alp_dres.stats.rgs_jit_direct_compressed, 1U);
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
  std::vector<uint32_t> exp_int_rows;
  for (size_t i = 0; i < rows.size(); ++i) {
    const Value& v = rows[i][1];
    if (!v.IsNull() && v.value.int_value >= -25 && v.value.int_value <= 25) {
      exp_int_rows.push_back(static_cast<uint32_t>(i));
    }
  }

  const std::array<PaxIntRangePred, 1> int_preds = {int_pred};
  const auto int_res =
      PaxCompressedJit::FilterRowIndices(chunk, int_preds, {}, {}, 1);

  EXPECT_EQ(int_res.row_indices, exp_int_rows);
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(int_res.stats.rgs_fallback, 0U);
  }

  const PaxVarcharInPred str_pred{.col = 3, .values = {"", "alpha", "gamma"}};
  std::vector<uint32_t> exp_str_rows;
  for (size_t i = 0; i < rows.size(); ++i) {
    const Value& v = rows[i][3];
    if (!v.IsNull() &&
        (v.value.varchar_value.empty() || v.value.varchar_value == "alpha" ||
         v.value.varchar_value == "gamma")) {
      exp_str_rows.push_back(static_cast<uint32_t>(i));
    }
  }

  const std::array<PaxVarcharInPred, 1> str_preds = {str_pred};
  const auto str_res =
      PaxCompressedJit::FilterRowIndices(chunk, {}, {}, str_preds, 1);

  EXPECT_EQ(str_res.row_indices, exp_str_rows);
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
      std::vector<uint32_t> expected_rows;
      for (size_t i = 0; i < rows.size(); ++i) {
        const int64_t v = rows[i][2].value.int_value;
        if (v >= pred.lo && v <= pred.hi) {
          expected_rows.push_back(static_cast<uint32_t>(i));
        }
      }

      const std::array<PaxIntRangePred, 1> preds = {pred};
      const auto got =
          PaxCompressedJit::FilterRowIndices(chunk, preds, {}, {}, 1);

      EXPECT_EQ(got.row_indices, expected_rows)
          << "n=" << n << " scheme=" << scheme_name;
    }
  }
}

TEST(PaxCompressedJitTest, Dict64AndEliasFanoFilterRangeExtremeValues) {
  constexpr uint32_t kN = 1024;
  std::vector<int64_t> dict_vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    dict_vals[i] = (i % 2 == 0) ? std::numeric_limits<int64_t>::max()
                                : (std::numeric_limits<int64_t>::max() - 1);
  }
  const PaxNativeBlock dict_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, dict_vals, {});
  const PaxIntRangePred all_pred{.col = 0,
                                 .has_lo = true,
                                 .lo = std::numeric_limits<int64_t>::min(),
                                 .has_hi = true,
                                 .hi = std::numeric_limits<int64_t>::max()};

  std::vector<uint8_t> dict_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(dict_blk, &dict_raw));
  alignas(64) std::array<uint64_t, 16> dict_mask{};
  uint32_t dict_alive = 0;
  ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
      dict_raw, kN, all_pred, false, dict_mask.data(), &dict_alive));
  EXPECT_EQ(dict_alive, kN);

  // Offsets whose span exceeds UINT64_MAX range risks (BitWeave / ForBp /
  // EliasFano).
  std::vector<int64_t> big_off_vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    big_off_vals[i] =
        (i == 0) ? int64_t{0} : ((int64_t{1} << 55) + static_cast<int64_t>(i));
  }
  const PaxNativeBlock big_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, big_off_vals, {});

  std::vector<uint8_t> big_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(big_blk, &big_raw));
  alignas(64) std::array<uint64_t, 16> big_mask{};
  uint32_t big_alive = 0;
  ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
      big_raw, kN, all_pred, false, big_mask.data(), &big_alive));
  EXPECT_EQ(big_alive, kN);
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
  const std::array<PaxVarcharInPred, 1> preds = {
      PaxVarcharInPred{.col = 1, .values = all_targets}};

  const auto res = PaxCompressedJit::FilterRowIndices(chunk, {}, {}, preds, 1);

  EXPECT_EQ(res.row_indices.size(), kN);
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
  if (!(dfa.has_value())) {
    FAIL() << "Expected a value for dfa";
  }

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

TEST(PaxCompressedJitTest,
     GroupedVarCharContainsCountBlockDoesNotPartialEmitOnFailure) {
  // Subregion 0: valid constant string matching "abc".
  // Subregion 1: malformed kDict subregion that fails validation.
  PaxNativeBlock blk;
  blk.type = ValueType::kVarChar;
  blk.total_rows = 4;

  PaxNativeSubRegion sub0;
  sub0.scheme = PaxChunk::Scheme::kConst;
  sub0.param = 0;
  sub0.row_count = 2;
  const std::string s0 = "xxabcxx";
  sub0.bytes.resize(4 + s0.size());
  const auto s0_len = static_cast<uint32_t>(s0.size());
  sub0.bytes[0] = static_cast<char>((s0_len >> 24U) & 0xFFU);
  sub0.bytes[1] = static_cast<char>((s0_len >> 16U) & 0xFFU);
  sub0.bytes[2] = static_cast<char>((s0_len >> 8U) & 0xFFU);
  sub0.bytes[3] = static_cast<char>(s0_len & 0xFFU);
  std::memcpy(sub0.bytes.data() + 4, s0.data(), s0.size());
  blk.subs.push_back(std::move(sub0));

  PaxNativeSubRegion sub1;
  sub1.scheme = PaxChunk::Scheme::kDict;
  sub1.param = 0;
  sub1.row_count = 2;
  sub1.bytes.assign(2, '\0');  // truncated/invalid dictionary payload
  blk.subs.push_back(std::move(sub1));

  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));
  auto dfa = PaxCompressedJit::CompiledContainsDfa::Compile("abc", false);
  if (!(dfa.has_value())) {
    FAIL() << "Expected a value for dfa";
  }

  size_t emit_calls = 0;
  auto emit_cb = [](void* ctx, std::string_view /*key*/, uint64_t /*cnt*/) {
    ++(*static_cast<size_t*>(ctx));
  };

  EXPECT_FALSE(PaxCompressedJit::GroupedVarCharContainsCountBlock(
      raw, {}, false, 4, *dfa, &emit_calls, emit_cb));
  EXPECT_EQ(emit_calls, 0U);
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
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));
  alignas(64) std::array<uint64_t, 16> mask{};
  uint32_t alive = 0;
  ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
      raw, 1024, all_pred, false, mask.data(), &alive));
  EXPECT_LE(alive, 1024U);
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

TEST(PaxCompressedJitTest, FusedDictDisjScalarAggB4ShapeAllValEncodings) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }
  constexpr uint32_t kN = 4096;
  constexpr uint32_t kSwDictSize = 2000;
  constexpr uint32_t kUsCode = 2;

  std::vector<uint8_t> cc_codes(kN);
  std::vector<uint16_t> sw_codes(kN);
  std::vector<uint64_t> sw_bits((kSwDictSize + 63) / 64, 0);
  // Every 4th dictionary word matches LIKE '%data%'.
  for (uint32_t c = 0; c < kSwDictSize; c += 4) {
    sw_bits[c >> 6] |= uint64_t{1} << (c & 63);
  }

  std::vector<int64_t> flat_vals(kN);
  std::vector<uint8_t> for8_vals(kN);
  std::vector<uint16_t> for16_vals(kN);
  std::vector<uint32_t> for32_vals(kN);
  constexpr int64_t kForBase = -500;

  uint64_t exp_cnt = 0;
  __int128_t exp_flat_sum = 0;
  __int128_t exp_for8_sum = 0;
  __int128_t exp_for16_sum = 0;
  __int128_t exp_for32_sum = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    cc_codes[i] = static_cast<uint8_t>(i % 5);
    sw_codes[i] = static_cast<uint16_t>((i * 37U) % kSwDictSize);
    flat_vals[i] = static_cast<int64_t>((i % 997) - 300);
    for8_vals[i] = static_cast<uint8_t>(i % 251);
    for16_vals[i] = static_cast<uint16_t>(i % 40000);
    for32_vals[i] = static_cast<uint32_t>(i * 1000U);

    const bool hit =
        (cc_codes[i] == kUsCode) ||
        (((sw_bits[sw_codes[i] >> 6] >> (sw_codes[i] & 63)) & 1ULL) != 0ULL);
    if (hit) {
      ++exp_cnt;
      exp_flat_sum += flat_vals[i];
      exp_for8_sum += kForBase + for8_vals[i];
      exp_for16_sum += kForBase + for16_vals[i];
      exp_for32_sum += kForBase + for32_vals[i];
    }
  }

  PaxCompressedJit::DictDisjScalarAggSpec spec{};
  spec.num_branches = 2;
  spec.branches[0].match_kind =
      PaxCompressedJit::DictDisjBranchRef::MatchKind::kEqCode;
  spec.branches[0].code_bytes = 1;
  spec.branches[0].eq_code = kUsCode;
  spec.branches[0].codes = cc_codes.data();

  spec.branches[1].match_kind =
      PaxCompressedJit::DictDisjBranchRef::MatchKind::kBitset;
  spec.branches[1].code_bytes = 2;
  spec.branches[1].dict_size = kSwDictSize;
  spec.branches[1].codes = reinterpret_cast<const uint8_t*>(sw_codes.data());
  spec.branches[1].bits = sw_bits.data();

  PaxCompressedJit::DictDisjScalarAggResult res{};

  // kNone (COUNT(*) only)
  spec.val_encoding =
      PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kNone;
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
  EXPECT_EQ(res.matched_rows, exp_cnt);
  EXPECT_EQ(res.non_null_values, 0U);
  EXPECT_EQ(res.sum, 0);

  // kFlatI64
  spec.val_encoding =
      PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kFlatI64;
  spec.val_ptr = reinterpret_cast<const uint8_t*>(flat_vals.data());
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
  EXPECT_EQ(res.matched_rows, exp_cnt);
  EXPECT_EQ(res.non_null_values, exp_cnt);
  EXPECT_EQ(res.sum, exp_flat_sum);

  // kForU8
  spec.val_encoding =
      PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kForU8;
  spec.val_base = kForBase;
  spec.val_ptr = for8_vals.data();
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
  EXPECT_EQ(res.matched_rows, exp_cnt);
  EXPECT_EQ(res.sum, exp_for8_sum);

  // kForU16
  spec.val_encoding =
      PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kForU16;
  spec.val_ptr = reinterpret_cast<const uint8_t*>(for16_vals.data());
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
  EXPECT_EQ(res.matched_rows, exp_cnt);
  EXPECT_EQ(res.sum, exp_for16_sum);

  // kForU32
  spec.val_encoding =
      PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kForU32;
  spec.val_ptr = reinterpret_cast<const uint8_t*>(for32_vals.data());
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
  EXPECT_EQ(res.matched_rows, exp_cnt);
  EXPECT_EQ(res.sum, exp_for32_sum);

  // kConstI64
  spec.val_encoding =
      PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kConstI64;
  spec.val_base = 42;
  spec.val_ptr = nullptr;
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
  EXPECT_EQ(res.matched_rows, exp_cnt);
  EXPECT_EQ(res.non_null_values, exp_cnt);
  EXPECT_EQ(res.sum, static_cast<__int128_t>(exp_cnt) * 42);
}

TEST(PaxCompressedJitTest, FusedDictDisjScalarAggNullsAndInt128Overflow) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }
  constexpr uint32_t kN = 1024;
  constexpr uint32_t kDictSize = 64;
  constexpr uint32_t kNullCode = kDictSize;  // intentionally >= dict_size

  std::vector<uint8_t> b0_codes(kN);
  std::vector<uint8_t> b0_nulls(kN, 0);
  std::vector<uint32_t> b1_codes(kN);
  std::vector<uint64_t> b1_bits(1, 0x0F0F0F0F0F0F0F0FULL);
  std::vector<int64_t> vals(kN);
  std::vector<uint8_t> val_nulls(kN, 0);

  uint64_t exp_cnt = 0;
  uint64_t exp_vcnt = 0;
  __int128_t exp_sum = 0;
  constexpr int64_t kHuge =
      1000000000000000000LL;  // 1e18 (1024 * 1e18 > INT64_MAX)
  for (uint32_t i = 0; i < kN; ++i) {
    b0_codes[i] = static_cast<uint8_t>(i % 4);
    b0_nulls[i] = (i % 7 == 0) ? 1 : 0;
    // Inject sentinel null_code (>= dict_size) to verify branchless bounds
    // safety.
    b1_codes[i] = (i % 5 == 0) ? kNullCode : (i % kDictSize);
    vals[i] = kHuge + static_cast<int64_t>(i);
    val_nulls[i] = (i % 11 == 0) ? 1 : 0;

    const bool hit0 = (b0_nulls[i] == 0) && (b0_codes[i] == 1);
    const bool hit1 = (b1_codes[i] < kDictSize) &&
                      (((b1_bits[0] >> b1_codes[i]) & 1ULL) != 0ULL);
    if (hit0 || hit1) {
      ++exp_cnt;
      if (val_nulls[i] == 0) {
        ++exp_vcnt;
        exp_sum += vals[i];
      }
    }
  }

  PaxCompressedJit::DictDisjScalarAggSpec spec{};
  spec.num_branches = 2;
  spec.branches[0].match_kind =
      PaxCompressedJit::DictDisjBranchRef::MatchKind::kEqCode;
  spec.branches[0].code_bytes = 1;
  spec.branches[0].eq_code = 1;
  spec.branches[0].codes = b0_codes.data();
  spec.branches[0].nulls = b0_nulls.data();

  spec.branches[1].match_kind =
      PaxCompressedJit::DictDisjBranchRef::MatchKind::kBitset;
  spec.branches[1].code_bytes = 4;
  spec.branches[1].has_null_code = true;
  spec.branches[1].null_code = kNullCode;
  spec.branches[1].dict_size = kDictSize;
  spec.branches[1].codes = reinterpret_cast<const uint8_t*>(b1_codes.data());
  spec.branches[1].bits = b1_bits.data();

  spec.val_encoding =
      PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kFlatI64;
  spec.val_ptr = reinterpret_cast<const uint8_t*>(vals.data());
  spec.val_nulls = val_nulls.data();
  spec.sum_needs_i128 = true;

  PaxCompressedJit::DictDisjScalarAggResult res{};
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
  EXPECT_EQ(res.matched_rows, exp_cnt);
  EXPECT_EQ(res.non_null_values, exp_vcnt);
  EXPECT_EQ(res.sum, exp_sum);

  // Zero-row and all-NULL-values edge cases.
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(0, spec, &res));
  EXPECT_EQ(res.matched_rows, 0U);
  EXPECT_EQ(res.non_null_values, 0U);
  EXPECT_EQ(res.sum, 0);

  std::vector<uint8_t> all_val_nulls(kN, 1);
  spec.val_nulls = all_val_nulls.data();
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
  EXPECT_EQ(res.matched_rows, exp_cnt);
  EXPECT_EQ(res.non_null_values, 0U);
  EXPECT_EQ(res.sum, 0);
}

TEST(PaxCompressedJitTest,
     FusedDictDisjScalarAggNarrowDictValAndPaxNativeVarChar) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  constexpr uint32_t kN = 4096;
  std::vector<uint8_t> str_bytes;
  std::vector<uint32_t> str_ends;
  str_ends.reserve(kN);
  std::vector<uint8_t> cc_codes(kN);
  std::vector<int64_t> val_dict = {10, 25, 50, 100, 144};
  std::vector<uint8_t> val_codes(kN);

  static constexpr std::array<const char*, 8> kWords = {
      "alpha_data_stream", "beta_search_term", "gamma_data_lake",
      "delta_query_plan",  "epsilon_index",    "zeta_metadata_hub",
      "eta_storage_node",  "theta_cache_line",
  };
  uint64_t exp_cnt = 0;
  __int128_t exp_sum = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    const std::string s =
        std::string(kWords[i % kWords.size()]) + "_" + std::to_string(i % 23);
    str_bytes.insert(str_bytes.end(), s.begin(), s.end());
    str_ends.push_back(static_cast<uint32_t>(str_bytes.size()));
    cc_codes[i] = static_cast<uint8_t>(i % 5);  // 2 == "US"
    val_codes[i] = static_cast<uint8_t>(i % val_dict.size());
    if (s.find("data") != std::string::npos || cc_codes[i] == 2) {
      ++exp_cnt;
      exp_sum += val_dict[val_codes[i]];
    }
  }

  PaxColumnSchemeHint dict_hint{};
  dict_hint.scheme = PaxChunk::Scheme::kDict;
  dict_hint.valid = true;
  const PaxNativeBlock blk =
      EncodePaxNativeVarcharBlock(str_bytes, str_ends, {}, kN, &dict_hint);
  std::vector<uint8_t> serialized;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &serialized));

  auto contains_data = [](const void*, std::string_view sv) -> bool {
    return sv.find("data") != std::string_view::npos;
  };
  const auto dfa = PaxCompressedJit::CompiledContainsDfa::Compile(
      "data", /*allow_underscore_wildcard=*/false);
  if (!(dfa.has_value())) {
    FAIL() << "Expected a value for dfa";
  }
  std::vector<uint8_t> mask;
  ASSERT_TRUE(PaxCompressedJit::MatchPaxNativeVarCharBlock(
      serialized, kN, nullptr, contains_data, &*dfa, &mask));

  PaxCompressedJit::DictDisjScalarAggSpec spec{};
  spec.num_branches = 2;
  spec.branches[0].match_kind =
      PaxCompressedJit::DictDisjBranchRef::MatchKind::kEqCode;
  spec.branches[0].code_bytes = 1;
  spec.branches[0].eq_code = 1;
  spec.branches[0].codes = mask.data();

  spec.branches[1].match_kind =
      PaxCompressedJit::DictDisjBranchRef::MatchKind::kEqCode;
  spec.branches[1].code_bytes = 1;
  spec.branches[1].eq_code = 2;
  spec.branches[1].codes = cc_codes.data();

  spec.val_encoding =
      PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kNarrowDictI64;
  spec.val_ptr = val_codes.data();
  spec.val_dict = val_dict.data();
  spec.val_dict_size = static_cast<uint32_t>(val_dict.size());

  PaxCompressedJit::DictDisjScalarAggResult res{};
  ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
  EXPECT_EQ(res.matched_rows, exp_cnt);
  EXPECT_EQ(res.non_null_values, exp_cnt);
  EXPECT_EQ(res.sum, exp_sum);
}

TEST(PaxCompressedJitTest,
     FusedDictDisjScalarAggSmallBitsetNeonPathsMatchScalar) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT not available";
  }
  constexpr uint32_t kN = 4097;
  constexpr uint32_t kUsCode = 2;
  std::vector<uint8_t> cc_codes(kN);
  std::vector<uint8_t> sw_codes_u8(kN);
  std::vector<uint16_t> sw_codes_u16(kN);
  std::vector<int64_t> flat_vals(kN);
  std::vector<uint8_t> for8_vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    cc_codes[i] = static_cast<uint8_t>(i % 5);
    // Include codes up to 255 to exercise out-of-bounds clamping for every
    // size.
    sw_codes_u8[i] = static_cast<uint8_t>((i * 29U) % 256U);
    sw_codes_u16[i] = static_cast<uint16_t>((i * 31U) % 260U);
    flat_vals[i] = static_cast<int64_t>((i % 997) - 300);
    for8_vals[i] = static_cast<uint8_t>(i % 251);
  }

  for (const uint32_t dict_size : {50U, 100U, 170U, 250U}) {
    const size_t nwords = (dict_size + 63U) / 64U;
    std::vector<uint64_t> bits(nwords, 0);
    for (uint32_t c = 0; c < dict_size; ++c) {
      if ((c * 7U + 3U) % 11U < 3U) {
        bits[c >> 6] |= uint64_t{1} << (c & 63);
      }
    }

    // 1) u8 codes + kForU8 (pure NEON-vectorizable, zero gathers)
    uint64_t exp_cnt = 0;
    __int128_t exp_for8 = 0;
    constexpr int64_t kBase = -100;
    for (uint32_t i = 0; i < kN; ++i) {
      const uint32_t c = sw_codes_u8[i];
      const bool sw_hit =
          (c < dict_size) && (((bits[c >> 6] >> (c & 63)) & 1ULL) != 0ULL);
      if (sw_hit || cc_codes[i] == kUsCode) {
        ++exp_cnt;
        exp_for8 += kBase + static_cast<int64_t>(for8_vals[i]);
      }
    }
    PaxCompressedJit::DictDisjScalarAggSpec spec{};
    spec.num_branches = 2;
    spec.branches[0].match_kind =
        PaxCompressedJit::DictDisjBranchRef::MatchKind::kEqCode;
    spec.branches[0].code_bytes = 1;
    spec.branches[0].eq_code = kUsCode;
    spec.branches[0].codes = cc_codes.data();
    spec.branches[1].match_kind =
        PaxCompressedJit::DictDisjBranchRef::MatchKind::kBitset;
    spec.branches[1].code_bytes = 1;
    spec.branches[1].dict_size = dict_size;
    spec.branches[1].codes = sw_codes_u8.data();
    spec.branches[1].bits = bits.data();
    spec.val_encoding =
        PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kForU8;
    spec.val_ptr = for8_vals.data();
    spec.val_base = kBase;

    PaxCompressedJit::DictDisjScalarAggResult res{};
    ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
    EXPECT_EQ(res.matched_rows, exp_cnt) << "dict_size=" << dict_size;
    EXPECT_EQ(res.non_null_values, exp_cnt) << "dict_size=" << dict_size;
    EXPECT_EQ(res.sum, exp_for8) << "dict_size=" << dict_size;

    // 2) u16 codes + kFlatI64
    uint64_t exp_cnt16 = 0;
    __int128_t exp_flat16 = 0;
    for (uint32_t i = 0; i < kN; ++i) {
      const uint32_t c = sw_codes_u16[i];
      const bool sw_hit =
          (c < dict_size) && (((bits[c >> 6] >> (c & 63)) & 1ULL) != 0ULL);
      if (sw_hit || cc_codes[i] == kUsCode) {
        ++exp_cnt16;
        exp_flat16 += flat_vals[i];
      }
    }
    spec.branches[1].code_bytes = 2;
    spec.branches[1].codes =
        reinterpret_cast<const uint8_t*>(sw_codes_u16.data());
    spec.val_encoding =
        PaxCompressedJit::DictDisjScalarAggSpec::ValEncoding::kFlatI64;
    spec.val_ptr = reinterpret_cast<const uint8_t*>(flat_vals.data());
    ASSERT_TRUE(PaxCompressedJit::FusedDictDisjScalarAggChunk(kN, spec, &res));
    EXPECT_EQ(res.matched_rows, exp_cnt16) << "dict_size=" << dict_size;
    EXPECT_EQ(res.sum, exp_flat16) << "dict_size=" << dict_size;
  }
}

TEST(PaxCompressedJitTest, FusedStarJoinAggB3ShapeFactRangeGkeyAnd3Dims) {
  constexpr uint32_t kN = 2500;
  constexpr uint32_t kRegions = 4;
  constexpr uint32_t kCats = 5;
  constexpr uint32_t kYears = 6;  // 2011..2016
  constexpr uint32_t kGroups = kRegions * kCats * kYears;
  constexpr uint32_t kAbsent = PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;

  // dim0: customer semi-join bitset (PK 100..599, ~45% pass)
  constexpr int64_t kCustMin = 100;
  constexpr uint64_t kCustSpan = 500;
  std::vector<uint64_t> cust_bits((kCustSpan + 63) / 64, 0);
  for (uint64_t i = 0; i < kCustSpan; ++i) {
    if ((i * 7 + 3) % 11 < 5) {
      cust_bits[i >> 6] |= (uint64_t{1} << (i & 63));
    }
  }

  // dim1: store.region LUT (PK 1..40, stride = kCats * kYears)
  constexpr int64_t kStoreMin = 1;
  constexpr uint64_t kStoreSpan = 40;
  std::vector<uint32_t> store_lut(kStoreSpan, kAbsent);
  for (uint64_t i = 0; i < kStoreSpan; ++i) {
    if (i % 7 != 0) {
      store_lut[i] = static_cast<uint32_t>((i % kRegions) * kCats * kYears);
    }
  }

  // dim2 (extra_dims[0]): item.category LUT (PK 10..209, stride = kYears)
  constexpr int64_t kItemMin = 10;
  constexpr uint64_t kItemSpan = 200;
  std::vector<uint32_t> item_lut(kItemSpan, kAbsent);
  for (uint64_t i = 0; i < kItemSpan; ++i) {
    if (i % 9 != 0) {
      item_lut[i] = static_cast<uint32_t>((i % kCats) * kYears);
    }
  }

  // Generate fact columns across > 2 PAX tiles.
  std::vector<uint16_t> cust_for(kN);
  std::vector<uint8_t> cust_nulls(kN, 0);
  std::vector<uint8_t> store_for(kN);
  std::vector<int64_t> item_flat(kN);
  std::vector<uint8_t> yr_for(kN);  // base 2010, values 2010..2019
  std::vector<uint8_t> yr_nulls(kN, 0);
  std::vector<int64_t> rev_flat(kN);
  std::vector<uint8_t> rev_nulls(kN, 0);
  std::vector<int64_t> rev_dict = {-250, 0, 100, 350, 750, 1200, 5000, -10};
  std::vector<uint8_t> rev_codes(kN);

  for (uint32_t i = 0; i < kN; ++i) {
    cust_for[i] = static_cast<uint16_t>((i * 13 + 5) % (kCustSpan + 30));
    if (i % 37 == 0) {
      cust_nulls[i] = 1;
    }
    store_for[i] = static_cast<uint8_t>((i * 5 + 1) % (kStoreSpan + 5));
    item_flat[i] =
        kItemMin + static_cast<int64_t>((i * 17 + 2) % (kItemSpan + 15)) - 5;
    yr_for[i] = static_cast<uint8_t>((i * 3 + 1) % 10);  // 2010..2019
    if (i % 41 == 0) {
      yr_nulls[i] = 1;
    }
    rev_codes[i] = static_cast<uint8_t>(i % rev_dict.size());
    rev_flat[i] = rev_dict[rev_codes[i]];
    if (i % 29 == 0) {
      rev_nulls[i] = 1;
    }
  }

  // Scalar reference.
  std::vector<uint8_t> exp_seen(kGroups, 0);
  std::vector<uint64_t> exp_cnt(kGroups, 0);
  std::vector<PaxCompressedJit::Star2DimAggState::Int128> exp_sum(kGroups, 0);
  std::vector<PaxCompressedJit::Star2DimAggState::Int128> exp_pos(kGroups, 0);
  std::vector<PaxCompressedJit::Star2DimAggState::Int128> exp_neg(kGroups, 0);
  uint64_t exp_matched = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    if (yr_nulls[i] != 0) {
      continue;
    }
    const int64_t yr = 2010 + yr_for[i];
    if (yr < 2011 || yr > 2016) {
      continue;
    }
    if (cust_nulls[i] != 0) {
      continue;
    }
    const int64_t cid = kCustMin + cust_for[i];
    const auto coff = static_cast<uint64_t>(cid - kCustMin);
    if (coff >= kCustSpan ||
        ((cust_bits[coff >> 6] >> (coff & 63)) & 1U) == 0) {
      continue;
    }
    const int64_t sid = kStoreMin + store_for[i];
    const auto soff = static_cast<uint64_t>(sid - kStoreMin);
    if (soff >= kStoreSpan || store_lut[soff] == kAbsent) {
      continue;
    }
    const auto ioff = static_cast<uint64_t>(item_flat[i] - kItemMin);
    if (ioff >= kItemSpan || item_lut[ioff] == kAbsent) {
      continue;
    }
    const uint32_t gid =
        store_lut[soff] + item_lut[ioff] + static_cast<uint32_t>(yr - 2011);
    ASSERT_LT(gid, kGroups);
    ++exp_matched;
    exp_seen[gid] = 1;
    if (rev_nulls[i] == 0) {
      ++exp_cnt[gid];
      exp_sum[gid] += rev_flat[i];
      if (rev_flat[i] >= 0) {
        exp_pos[gid] += rev_flat[i];
      } else {
        exp_neg[gid] += rev_flat[i];
      }
    }
  }
  ASSERT_GT(exp_matched, 100U);

  PaxCompressedJit::Star2DimAggSpec base_spec{};
  base_spec.fk0.kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
  base_spec.fk0.raw_bytes = std::span<const uint8_t>(
      reinterpret_cast<const uint8_t*>(cust_for.data()),
      cust_for.size() * sizeof(uint16_t));
  base_spec.fk0.nulls_bytes = cust_nulls;
  base_spec.fk0.for_base = kCustMin;
  base_spec.fk0.for_width = 2;
  base_spec.fk0.has_null = true;
  base_spec.min0 = kCustMin;
  base_spec.span0 = kCustSpan;
  base_spec.bits0 = cust_bits.data();

  base_spec.has_dim1 = true;
  base_spec.fk1.kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
  base_spec.fk1.raw_bytes = store_for;
  base_spec.fk1.for_base = kStoreMin;
  base_spec.fk1.for_width = 1;
  base_spec.min1 = kStoreMin;
  base_spec.span1 = kStoreSpan;
  base_spec.lut1 = store_lut.data();

  base_spec.num_extra_dims = 1;
  base_spec.extra_dims[0].fk.kind =
      PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
  base_spec.extra_dims[0].fk.raw_bytes = std::span<const uint8_t>(
      reinterpret_cast<const uint8_t*>(item_flat.data()),
      item_flat.size() * sizeof(int64_t));
  base_spec.extra_dims[0].min_pk = kItemMin;
  base_spec.extra_dims[0].span = kItemSpan;
  base_spec.extra_dims[0].lut = item_lut.data();

  base_spec.has_local_range = true;
  base_spec.local_range_col.kind =
      PaxCompressedJit::CompressedColRef::Kind::kFor;
  base_spec.local_range_col.raw_bytes = yr_for;
  base_spec.local_range_col.nulls_bytes = yr_nulls;
  base_spec.local_range_col.for_base = 2010;
  base_spec.local_range_col.for_width = 1;
  base_spec.local_range_col.has_null = true;
  base_spec.local_lo = 2011;
  base_spec.local_hi = 2016;

  base_spec.has_fact_gkey = true;
  base_spec.fact_gkey_same_as_local_range = true;
  base_spec.fact_gkey_min = 2011;
  base_spec.fact_gkey_span = kYears;
  base_spec.fact_gkey_stride = 1;

  base_spec.num_aggs = 1;
  base_spec.agg_kind[0] = 2;  // SUM(INT64)
  base_spec.dense_groups = kGroups;

  auto run_and_check = [&](const PaxCompressedJit::Star2DimAggSpec& sp,
                           const char* label) {
    std::vector<uint8_t> seen(kGroups, 0);
    std::vector<uint64_t> cnt(kGroups, 0);
    std::vector<PaxCompressedJit::Star2DimAggState::Int128> sum_i(kGroups, 0);
    std::vector<PaxCompressedJit::Star2DimAggState::Int128> pos_i(kGroups, 0);
    std::vector<PaxCompressedJit::Star2DimAggState::Int128> neg_i(kGroups, 0);
    PaxCompressedJit::Star2DimAggState st{};
    st.seen = seen.data();
    st.cnt[0] = cnt.data();
    st.sum_i[0] = sum_i.data();
    st.pos_i[0] = pos_i.data();
    st.neg_i[0] = neg_i.data();
    ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, sp, &st)) << label;
    EXPECT_EQ(st.matched_rows, exp_matched) << label;
    EXPECT_EQ(seen, exp_seen) << label;
    EXPECT_EQ(cnt, exp_cnt) << label;
    for (uint32_t g = 0; g < kGroups; ++g) {
      EXPECT_EQ(sum_i[g], exp_sum[g]) << label << " g=" << g;
      EXPECT_EQ(pos_i[g], exp_pos[g]) << label << " g=" << g;
      EXPECT_EQ(neg_i[g], exp_neg[g]) << label << " g=" << g;
    }
  };

  // Mode 1: kFlatI64 revenue.
  {
    auto sp = base_spec;
    sp.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
    sp.agg_cols[0].raw_bytes = std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>(rev_flat.data()),
        rev_flat.size() * sizeof(int64_t));
    sp.agg_cols[0].nulls_bytes = rev_nulls;
    sp.agg_cols[0].has_null = true;
    run_and_check(sp, "kFlatI64");
  }

  // Mode 2: kNarrowDict revenue.
  {
    auto sp = base_spec;
    sp.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kNarrowDict;
    sp.agg_cols[0].raw_bytes = rev_codes;
    sp.agg_cols[0].nulls_bytes = rev_nulls;
    sp.agg_cols[0].has_null = true;
    sp.agg_cols[0].dict_entries = rev_dict.data();
    sp.agg_cols[0].dict_size = static_cast<uint32_t>(rev_dict.size());
    run_and_check(sp, "kNarrowDict");
  }

  // Mode 3: kPaxNative revenue (multi-tile > 1024 rows).
  {
    const PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, rev_flat, {});
    std::vector<uint8_t> pax_raw;
    ASSERT_TRUE(SerializePaxNativeBlock(blk, &pax_raw));
    auto sp = base_spec;
    sp.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
    sp.agg_cols[0].raw_bytes = pax_raw;
    sp.agg_cols[0].nulls_bytes = rev_nulls;
    sp.agg_cols[0].has_null = true;
    run_and_check(sp, "kPaxNative");
  }

  // Empty range (local_lo > local_hi) -> 0 matched rows.
  {
    auto sp = base_spec;
    sp.local_lo = 2018;
    sp.local_hi = 2017;
    sp.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
    sp.agg_cols[0].raw_bytes = std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>(rev_flat.data()),
        rev_flat.size() * sizeof(int64_t));
    std::vector<uint8_t> seen(kGroups, 0);
    std::vector<uint64_t> cnt(kGroups, 0);
    std::vector<PaxCompressedJit::Star2DimAggState::Int128> sum_i(kGroups, 0);
    PaxCompressedJit::Star2DimAggState st{};
    st.seen = seen.data();
    st.cnt[0] = cnt.data();
    st.sum_i[0] = sum_i.data();
    ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, sp, &st));
    EXPECT_EQ(st.matched_rows, 0U);
  }
}

TEST(PaxCompressedJitTest, FusedStarJoinAggB5Shape1DimBitsetAndFactGkey) {
  constexpr uint32_t kN = 2300;
  constexpr int64_t kItemMin = 1000;
  constexpr uint64_t kItemSpan = 300;
  constexpr int64_t kYrMin = 2010;
  constexpr uint64_t kYrSpan = 10;

  // 1-bit semi-join bitset for item.price > 100.
  std::vector<uint64_t> item_bits((kItemSpan + 63) / 64, 0);
  for (uint64_t i = 0; i < kItemSpan; ++i) {
    if (i % 3 == 0) {
      item_bits[i >> 6] |= (uint64_t{1} << (i & 63));
    }
  }

  std::vector<int64_t> item_flat(kN);
  std::vector<uint8_t> item_nulls(kN, 0);
  std::vector<int64_t> yr_flat(kN);
  std::vector<uint8_t> yr_nulls(kN, 0);
  std::vector<int64_t> rev_flat(kN);
  std::vector<uint8_t> rev_nulls(kN, 0);

  for (uint32_t i = 0; i < kN; ++i) {
    item_flat[i] =
        kItemMin + static_cast<int64_t>((i * 11 + 4) % (kItemSpan + 20)) - 10;
    if (i % 53 == 0) {
      item_nulls[i] = 1;
    }
    // Include out-of-range years (2009 and 2020) to verify bounds check.
    yr_flat[i] = kYrMin - 1 + static_cast<int64_t>((i * 7 + 2) % (kYrSpan + 2));
    if (i % 43 == 0) {
      yr_nulls[i] = 1;
    }
    rev_flat[i] = static_cast<int64_t>((i * 31) % 10000) - 500;
    if (i % 31 == 0) {
      rev_nulls[i] = 1;
    }
  }

  std::vector<uint8_t> exp_seen(kYrSpan, 0);
  std::vector<uint64_t> exp_cnt_sum(kYrSpan, 0);
  std::vector<uint64_t> exp_cnt_star(kYrSpan, 0);
  std::vector<PaxCompressedJit::Star2DimAggState::Int128> exp_sum(kYrSpan, 0);
  uint64_t exp_matched = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    if (item_nulls[i] != 0) {
      continue;
    }
    const auto ioff = static_cast<uint64_t>(item_flat[i] - kItemMin);
    if (ioff >= kItemSpan ||
        ((item_bits[ioff >> 6] >> (ioff & 63)) & 1U) == 0) {
      continue;
    }
    if (yr_nulls[i] != 0) {
      continue;
    }
    const auto yoff = static_cast<uint64_t>(yr_flat[i] - kYrMin);
    if (yoff >= kYrSpan) {
      continue;
    }
    ++exp_matched;
    exp_seen[yoff] = 1;
    ++exp_cnt_star[yoff];
    if (rev_nulls[i] == 0) {
      ++exp_cnt_sum[yoff];
      exp_sum[yoff] += rev_flat[i];
    }
  }
  ASSERT_GT(exp_matched, 200U);

  PaxCompressedJit::Star2DimAggSpec base_spec{};
  base_spec.fk0.kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
  base_spec.fk0.raw_bytes = std::span<const uint8_t>(
      reinterpret_cast<const uint8_t*>(item_flat.data()),
      item_flat.size() * sizeof(int64_t));
  base_spec.fk0.nulls_bytes = item_nulls;
  base_spec.fk0.has_null = true;
  base_spec.min0 = kItemMin;
  base_spec.span0 = kItemSpan;
  base_spec.bits0 = item_bits.data();
  base_spec.has_dim1 = false;
  base_spec.num_extra_dims = 0;

  base_spec.has_local_range = false;
  base_spec.has_fact_gkey = true;
  base_spec.fact_gkey_same_as_local_range = false;
  base_spec.fact_gkey_min = kYrMin;
  base_spec.fact_gkey_span = kYrSpan;
  base_spec.fact_gkey_stride = 1;

  base_spec.num_aggs = 2;
  base_spec.agg_kind[0] = 2;  // SUM(INT64)
  base_spec.agg_kind[1] = 0;  // COUNT(*)
  base_spec.dense_groups = static_cast<uint32_t>(kYrSpan);

  auto run_and_check = [&](const PaxCompressedJit::Star2DimAggSpec& sp,
                           const char* label) {
    std::vector<uint8_t> seen(kYrSpan, 0);
    std::vector<uint64_t> cnt0(kYrSpan, 0);
    std::vector<uint64_t> cnt1(kYrSpan, 0);
    std::vector<PaxCompressedJit::Star2DimAggState::Int128> sum0(kYrSpan, 0);
    PaxCompressedJit::Star2DimAggState st{};
    st.seen = seen.data();
    st.cnt[0] = cnt0.data();
    st.sum_i[0] = sum0.data();
    st.cnt[1] = cnt1.data();
    ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, sp, &st)) << label;
    EXPECT_EQ(st.matched_rows, exp_matched) << label;
    EXPECT_EQ(seen, exp_seen) << label;
    EXPECT_EQ(cnt0, exp_cnt_sum) << label;
    EXPECT_EQ(cnt1, exp_cnt_star) << label;
    for (uint64_t g = 0; g < kYrSpan; ++g) {
      EXPECT_EQ(sum0[g], exp_sum[g]) << label << " g=" << g;
    }
  };

  // Mode 1: All kFlatI64 (zero-tile single call).
  {
    auto sp = base_spec;
    sp.fact_gkey_col.kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
    sp.fact_gkey_col.raw_bytes = std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>(yr_flat.data()),
        yr_flat.size() * sizeof(int64_t));
    sp.fact_gkey_col.nulls_bytes = yr_nulls;
    sp.fact_gkey_col.has_null = true;

    sp.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
    sp.agg_cols[0].raw_bytes = std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>(rev_flat.data()),
        rev_flat.size() * sizeof(int64_t));
    sp.agg_cols[0].nulls_bytes = rev_nulls;
    sp.agg_cols[0].has_null = true;
    run_and_check(sp, "kFlatI64");
  }

  // Mode 2: kPaxNative fact_gkey + kPaxNative revenue (multi-tile).
  {
    const PaxNativeBlock yr_blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, yr_flat, {});
    const PaxNativeBlock rev_blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, rev_flat, {});
    std::vector<uint8_t> yr_raw;
    std::vector<uint8_t> rev_raw;
    ASSERT_TRUE(SerializePaxNativeBlock(yr_blk, &yr_raw));
    ASSERT_TRUE(SerializePaxNativeBlock(rev_blk, &rev_raw));

    auto sp = base_spec;
    sp.fact_gkey_col.kind =
        PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
    sp.fact_gkey_col.raw_bytes = yr_raw;
    sp.fact_gkey_col.nulls_bytes = yr_nulls;
    sp.fact_gkey_col.has_null = true;

    sp.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kPaxNative;
    sp.agg_cols[0].raw_bytes = rev_raw;
    sp.agg_cols[0].nulls_bytes = rev_nulls;
    sp.agg_cols[0].has_null = true;
    run_and_check(sp, "kPaxNative");
  }

  // Mode 3: 0-match empty bitset.
  {
    std::vector<uint64_t> empty_bits((kItemSpan + 63) / 64, 0);
    auto sp = base_spec;
    sp.bits0 = empty_bits.data();
    sp.fact_gkey_col.kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
    sp.fact_gkey_col.raw_bytes = std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>(yr_flat.data()),
        yr_flat.size() * sizeof(int64_t));
    sp.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
    sp.agg_cols[0].raw_bytes = std::span<const uint8_t>(
        reinterpret_cast<const uint8_t*>(rev_flat.data()),
        rev_flat.size() * sizeof(int64_t));
    std::vector<uint8_t> seen(kYrSpan, 0);
    std::vector<uint64_t> cnt0(kYrSpan, 0);
    std::vector<uint64_t> cnt1(kYrSpan, 0);
    std::vector<PaxCompressedJit::Star2DimAggState::Int128> sum0(kYrSpan, 0);
    PaxCompressedJit::Star2DimAggState st{};
    st.seen = seen.data();
    st.cnt[0] = cnt0.data();
    st.sum_i[0] = sum0.data();
    st.cnt[1] = cnt1.data();
    ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, sp, &st));
    EXPECT_EQ(st.matched_rows, 0U);
    for (uint64_t g = 0; g < kYrSpan; ++g) {
      EXPECT_EQ(seen[g], 0U);
      EXPECT_EQ(cnt0[g], 0U);
      EXPECT_EQ(cnt1[g], 0U);
      EXPECT_EQ(sum0[g], 0);
    }
  }
}

TEST(PaxCompressedJitTest, FusedStarJoinAggNarrowDictLutAndNoAlias) {
  if (!PaxCompressedJit::IsAvailable()) {
    GTEST_SKIP() << "LLVM JIT unavailable";
  }
  constexpr uint32_t kN = 1024;
  constexpr uint32_t kAbsent = PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;

  // Dim 0 (bitset, kNarrowDict): customer IDs in [10, 10 + 40).
  constexpr int64_t kDim0Min = 10;
  constexpr uint64_t kDim0Span = 40;
  std::vector<int64_t> dim0_dict;
  for (int64_t v = 5; v < 55; ++v) {
    dim0_dict.push_back(v);
  }
  std::vector<uint64_t> dim0_bits(1, 0);
  for (uint64_t o = 0; o < kDim0Span; ++o) {
    if ((o % 3U) != 0U) {
      dim0_bits[o >> 6U] |= (1ULL << (o & 63U));
    }
  }

  // Dim 1 (LUT, kNarrowDict): store IDs in [1, 1 + 20) -> 4 regions * stride 6.
  constexpr int64_t kDim1Min = 1;
  constexpr uint64_t kDim1Span = 20;
  constexpr uint32_t kRegions = 4;
  constexpr uint32_t kYears = 6;
  constexpr uint32_t kGroups = kRegions * kYears;
  std::vector<int64_t> dim1_dict;
  dim1_dict.reserve(25);
  for (int64_t v = 0; v < 25; ++v) {
    dim1_dict.push_back(v);
  }
  std::vector<uint32_t> dim1_lut(kDim1Span, kAbsent);
  for (uint64_t o = 0; o < kDim1Span; ++o) {
    if ((o % 5U) != 4U) {
      dim1_lut[o] = static_cast<uint32_t>(o % kRegions) * kYears;
    }
  }

  // Local range + fact gkey (kNarrowDict): years 2010..2019, filter [2011,
  // 2016].
  std::vector<int64_t> yr_dict;
  for (int64_t y = 2010; y <= 2019; ++y) {
    yr_dict.push_back(y);
  }

  std::vector<uint8_t> d0_codes(kN);
  std::vector<uint8_t> d1_codes(kN);
  std::vector<uint8_t> yr_codes(kN);
  std::vector<uint8_t> yr_nulls(kN, 0);
  std::vector<int64_t> rev(kN);

  std::vector<uint8_t> exp_seen(kGroups, 0);
  std::vector<uint64_t> exp_cnt(kGroups, 0);
  std::vector<PaxCompressedJit::Star2DimAggState::Int128> exp_sum(kGroups, 0);
  uint64_t exp_matched = 0;

  for (uint32_t i = 0; i < kN; ++i) {
    d0_codes[i] = static_cast<uint8_t>((i * 7U + 3U) % dim0_dict.size());
    d1_codes[i] = static_cast<uint8_t>((i * 11U + 5U) % dim1_dict.size());
    yr_codes[i] = static_cast<uint8_t>((i * 3U + 1U) % yr_dict.size());
    if (i % 19U == 0U) {
      yr_nulls[i] = 1;
    }
    rev[i] = static_cast<int64_t>((i % 200U) - 50);

    if (yr_nulls[i] != 0) {
      continue;
    }
    const int64_t y = yr_dict[yr_codes[i]];
    if (y < 2011 || y > 2016) {
      continue;
    }
    const int64_t c_id = dim0_dict[d0_codes[i]];
    const uint64_t o0 =
        static_cast<uint64_t>(c_id) - static_cast<uint64_t>(kDim0Min);
    if (o0 >= kDim0Span || ((dim0_bits[o0 >> 6U] >> (o0 & 63U)) & 1ULL) == 0) {
      continue;
    }
    const int64_t s_id = dim1_dict[d1_codes[i]];
    const uint64_t o1 =
        static_cast<uint64_t>(s_id) - static_cast<uint64_t>(kDim1Min);
    if (o1 >= kDim1Span || dim1_lut[o1] == kAbsent) {
      continue;
    }
    const uint32_t gid = dim1_lut[o1] + static_cast<uint32_t>(y - 2011);
    ++exp_matched;
    exp_seen[gid] = 1;
    ++exp_cnt[gid];
    exp_sum[gid] += rev[i];
  }
  ASSERT_GT(exp_matched, 50U);

  auto make_ndict = [](const std::vector<uint8_t>& codes,
                       const std::vector<int64_t>& dict) {
    PaxCompressedJit::CompressedColRef r{};
    r.kind = PaxCompressedJit::CompressedColRef::Kind::kNarrowDict;
    r.raw_bytes = codes;
    r.dict_entries = dict.data();
    r.dict_size = static_cast<uint32_t>(dict.size());
    return r;
  };

  // Case 1: Fused local_range + fact_gkey_same_as_local_range + 2 dict dims.
  {
    PaxCompressedJit::Star2DimAggSpec sp{};
    sp.fk0 = make_ndict(d0_codes, dim0_dict);
    sp.min0 = kDim0Min;
    sp.span0 = kDim0Span;
    sp.bits0 = dim0_bits.data();

    sp.has_dim1 = true;
    sp.fk1 = make_ndict(d1_codes, dim1_dict);
    sp.min1 = kDim1Min;
    sp.span1 = kDim1Span;
    sp.lut1 = dim1_lut.data();

    sp.has_local_range = true;
    sp.local_range_col = make_ndict(yr_codes, yr_dict);
    sp.local_range_col.nulls_bytes = yr_nulls;
    sp.local_range_col.has_null = true;
    sp.local_lo = 2011;
    sp.local_hi = 2016;

    sp.has_fact_gkey = true;
    sp.fact_gkey_same_as_local_range = true;
    sp.fact_gkey_min = 2011;
    sp.fact_gkey_span = kYears;
    sp.fact_gkey_stride = 1;

    sp.num_aggs = 1;
    sp.agg_kind[0] = 2;
    sp.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
    sp.agg_cols[0].raw_bytes =
        std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(rev.data()),
                                 rev.size() * sizeof(int64_t));
    sp.dense_groups = kGroups;

    std::vector<uint8_t> seen(kGroups, 0);
    std::vector<uint64_t> cnt(kGroups, 0);
    std::vector<PaxCompressedJit::Star2DimAggState::Int128> sum_i(kGroups, 0);
    PaxCompressedJit::Star2DimAggState st{};
    st.seen = seen.data();
    st.cnt[0] = cnt.data();
    st.sum_i[0] = sum_i.data();

    ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, sp, &st));
    EXPECT_EQ(st.matched_rows, exp_matched);
    EXPECT_EQ(seen, exp_seen);
    EXPECT_EQ(cnt, exp_cnt);
    for (uint32_t g = 0; g < kGroups; ++g) {
      EXPECT_EQ(sum_i[g], exp_sum[g]) << "g=" << g;
    }
  }

  // Case 2: Separate kNarrowDict fact_gkey (B5 Compact shape) + local_range
  // dict pass-only LUT.
  {
    PaxCompressedJit::Star2DimAggSpec sp{};
    sp.fk0 = make_ndict(d0_codes, dim0_dict);
    sp.min0 = kDim0Min;
    sp.span0 = kDim0Span;
    sp.bits0 = dim0_bits.data();
    sp.has_dim1 = true;
    sp.fk1 = make_ndict(d1_codes, dim1_dict);
    sp.min1 = kDim1Min;
    sp.span1 = kDim1Span;
    sp.lut1 = dim1_lut.data();

    sp.has_local_range = true;
    sp.local_range_col = make_ndict(yr_codes, yr_dict);
    sp.local_range_col.nulls_bytes = yr_nulls;
    sp.local_range_col.has_null = true;
    sp.local_lo = 2011;
    sp.local_hi = 2016;

    sp.has_fact_gkey = true;
    sp.fact_gkey_same_as_local_range = false;
    sp.fact_gkey_col = make_ndict(yr_codes, yr_dict);
    sp.fact_gkey_col.nulls_bytes = yr_nulls;
    sp.fact_gkey_col.has_null = true;
    sp.fact_gkey_min = 2011;
    sp.fact_gkey_span = kYears;
    sp.fact_gkey_stride = 1;

    sp.num_aggs = 1;
    sp.agg_kind[0] = 2;
    sp.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
    sp.agg_cols[0].raw_bytes =
        std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(rev.data()),
                                 rev.size() * sizeof(int64_t));
    sp.dense_groups = kGroups;

    std::vector<uint8_t> seen(kGroups, 0);
    std::vector<uint64_t> cnt(kGroups, 0);
    std::vector<PaxCompressedJit::Star2DimAggState::Int128> sum_i(kGroups, 0);
    PaxCompressedJit::Star2DimAggState st{};
    st.seen = seen.data();
    st.cnt[0] = cnt.data();
    st.sum_i[0] = sum_i.data();

    ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, sp, &st));
    EXPECT_EQ(st.matched_rows, exp_matched);
    EXPECT_EQ(seen, exp_seen);
    EXPECT_EQ(cnt, exp_cnt);
    for (uint32_t g = 0; g < kGroups; ++g) {
      EXPECT_EQ(sum_i[g], exp_sum[g]) << "g=" << g;
    }
  }

  // Case 3: Empty-block early pruning when no dict entry matches range.
  {
    PaxCompressedJit::Star2DimAggSpec sp{};
    sp.fk0 = make_ndict(d0_codes, dim0_dict);
    sp.min0 = kDim0Min;
    sp.span0 = kDim0Span;
    sp.bits0 = dim0_bits.data();
    sp.has_dim1 = false;
    sp.has_local_range = true;
    sp.local_range_col = make_ndict(yr_codes, yr_dict);
    sp.local_lo = 2099;
    sp.local_hi = 2100;
    sp.num_aggs = 1;
    sp.agg_kind[0] = 0;
    sp.dense_groups = 1;
    uint64_t cnt = 0;
    PaxCompressedJit::Star2DimAggState st{};
    st.cnt[0] = &cnt;
    ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, sp, &st));
    EXPECT_EQ(st.matched_rows, 0U);
    EXPECT_EQ(cnt, 0U);
  }
}

TEST(PaxJitTest, DictGroupAggDirectChunkAllWidthsAndOptions) {
  constexpr uint32_t kN = 2051;  // exercises both main prefetch loop and tail
  std::vector<int64_t> vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    vals[i] = static_cast<int64_t>((i * 131U) % 2000U) - 700;
  }

  for (uint8_t cb : {uint8_t{1}, uint8_t{2}, uint8_t{4}}) {
    const uint32_t domain = (cb == 1) ? 120U : ((cb == 2) ? 5000U : 70000U);
    const uint32_t null_code = domain - 1U;
    std::vector<uint8_t> codes_u8(cb == 1 ? kN : 0);
    std::vector<uint16_t> codes_u16(cb == 2 ? kN : 0);
    std::vector<uint32_t> codes_u32(cb == 4 ? kN : 0);
    std::vector<uint32_t> raw_codes(kN);
    for (uint32_t i = 0; i < kN; ++i) {
      // Periodically inject out-of-range codes to test clamping to null_code.
      uint32_t c = (i % 37U == 0U) ? (null_code + 5U) : ((i * 997U) % domain);
      if (cb == 1 && c > 255U) {
        c = 255U;
      }
      raw_codes[i] = c;
      if (cb == 1) {
        codes_u8[i] = static_cast<uint8_t>(c);
      } else if (cb == 2) {
        codes_u16[i] = static_cast<uint16_t>(c);
      } else {
        codes_u32[i] = c;
      }
    }
    const uint8_t* code_ptr =
        (cb == 1)
            ? codes_u8.data()
            : ((cb == 2) ? reinterpret_cast<const uint8_t*>(codes_u16.data())
                         : reinterpret_cast<const uint8_t*>(codes_u32.data()));

    std::vector<uint8_t> allowed(domain, 1);
    for (uint32_t g = 0; g < domain; g += 3) {
      allowed[g] = 0;
    }
    allowed[null_code] = 0;

    for (bool has_val : {false, true}) {
      for (bool has_allowed : {false, true}) {
        for (bool emit_prefetch : {false, true}) {
          std::vector<PaxCompressedJit::DictGroupAggSlot> ref(domain);
          for (uint32_t i = 0; i < kN; ++i) {
            const uint32_t c = std::min(raw_codes[i], null_code);
            if (has_allowed && allowed[c] == 0) {
              continue;
            }
            ref[c].count += 1;
            if (has_val) {
              ref[c].sum += vals[i];
            }
          }

          std::vector<PaxCompressedJit::DictGroupAggSlot> got(domain);
          PaxCompressedJit::DictGroupAggSpec spec{};
          spec.code_bytes = cb;
          spec.has_val = has_val;
          spec.has_allowed = has_allowed;
          spec.emit_prefetch = emit_prefetch;
          spec.null_code = null_code;
          ASSERT_TRUE(PaxCompressedJit::DictGroupAggDirectChunk(
              kN, spec, code_ptr, has_val ? vals.data() : nullptr,
              has_allowed ? allowed.data() : nullptr, got.data()));

          for (uint32_t g = 0; g < domain; ++g) {
            ASSERT_EQ(got[g].count, ref[g].count)
                << "cb=" << static_cast<int>(cb) << " g=" << g;
            ASSERT_EQ(got[g].sum, ref[g].sum)
                << "cb=" << static_cast<int>(cb) << " g=" << g;
          }
        }
      }
    }
  }

  // Short chunk (< prefetch distance 16) edge case.
  {
    constexpr uint32_t kSmallN = 7;
    std::vector<uint16_t> c16 = {3, 1, 3, 99, 1, 0, 3};
    std::vector<int64_t> v = {10, 20, 30, 40, -5, 7, 1};
    std::vector<PaxCompressedJit::DictGroupAggSlot> got(11);
    PaxCompressedJit::DictGroupAggSpec spec{};
    spec.code_bytes = 2;
    spec.has_val = true;
    spec.has_allowed = false;
    spec.emit_prefetch = true;
    spec.null_code = 10;
    ASSERT_TRUE(PaxCompressedJit::DictGroupAggDirectChunk(
        kSmallN, spec, reinterpret_cast<const uint8_t*>(c16.data()), v.data(),
        nullptr, got.data()));
    EXPECT_EQ(got[0].count, 1U);
    EXPECT_EQ(got[0].sum, 7);
    EXPECT_EQ(got[1].count, 2U);
    EXPECT_EQ(got[1].sum, 15);
    EXPECT_EQ(got[3].count, 3U);
    EXPECT_EQ(got[3].sum, 41);
    EXPECT_EQ(got[10].count, 1U);  // 99 clamped to null_code=10
    EXPECT_EQ(got[10].sum, 40);
  }
}

TEST(PaxJitTest, DictRadixPartitionedGroupAggEndToEnd) {
  constexpr uint32_t kDomain = 100000;
  constexpr uint32_t kNullCode = kDomain - 1;
  constexpr uint32_t kN = 150000;
  constexpr uint32_t kPartBits = 6;  // 64 partitions
  constexpr uint32_t kNumParts = 1U << kPartBits;
  constexpr uint32_t kShift = 11;  // 64 * 2048 = 131072 >= 100000
  constexpr uint32_t kLocalDomain = 1U << kShift;

  std::vector<uint32_t> codes(kN);
  std::vector<int64_t> vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    // Mix hot keys + uniform spread + out-of-range clamp test.
    if (i % 1009U == 0U) {
      codes[i] = kNullCode + 123U;
    } else if (i % 7U == 0U) {
      codes[i] = (i * 17U) % 512U;
    } else {
      codes[i] = (i * 2654435761U) % kDomain;
    }
    vals[i] = static_cast<int64_t>((i * 4099U) % 10000U) - 2500;
  }

  std::vector<uint8_t> allowed(kDomain, 1);
  for (uint32_t g = 0; g < kDomain; g += 5) {
    allowed[g] = 0;
  }

  for (uint8_t local_cb : {uint8_t{2}, uint8_t{4}}) {
    for (bool has_val : {true, false}) {
      for (bool has_allowed : {false, true}) {
        PaxCompressedJit::DictGroupAggSpec spec{};
        spec.code_bytes = 4;
        spec.has_val = has_val;
        spec.has_allowed = has_allowed;
        spec.emit_prefetch = true;
        spec.null_code = kNullCode;
        spec.partition_bits = kPartBits;
        spec.partition_shift = kShift;
        spec.local_code_bytes = local_cb;

        // Pass 1a: Count
        std::vector<uint32_t> counts(kNumParts, 0);
        ASSERT_TRUE(PaxCompressedJit::DictRadixCountChunk(
            kN, spec, reinterpret_cast<const uint8_t*>(codes.data()),
            has_allowed ? allowed.data() : nullptr, counts.data()));

        std::vector<uint32_t> part_begin(kNumParts + 1, 0);
        for (uint32_t p = 0; p < kNumParts; ++p) {
          part_begin[p + 1] = part_begin[p] + counts[p];
        }
        const uint32_t total_kept = part_begin[kNumParts];

        // Pass 1b: Scatter
        std::vector<uint32_t> offsets(part_begin.begin(),
                                      part_begin.begin() + kNumParts);
        std::vector<uint8_t> scattered_codes(
            static_cast<size_t>(total_kept) * local_cb, 0);
        std::vector<int64_t> scattered_vals(has_val ? total_kept : 0, 0);
        ASSERT_TRUE(PaxCompressedJit::DictRadixScatterChunk(
            kN, spec, reinterpret_cast<const uint8_t*>(codes.data()),
            has_val ? vals.data() : nullptr,
            has_allowed ? allowed.data() : nullptr, offsets.data(),
            scattered_codes.data(), has_val ? scattered_vals.data() : nullptr));

        for (uint32_t p = 0; p < kNumParts; ++p) {
          ASSERT_EQ(offsets[p], part_begin[p + 1]);
        }

        // Pass 2: Partition-local non-atomic aggregation
        std::vector<PaxCompressedJit::DictGroupAggSlot> got(kDomain);
        std::vector<PaxCompressedJit::DictGroupAggSlot> local_table(
            kLocalDomain);
        for (uint32_t p = 0; p < kNumParts; ++p) {
          const uint32_t cnt = counts[p];
          if (cnt == 0) {
            continue;
          }
          std::fill(local_table.begin(), local_table.end(),
                    PaxCompressedJit::DictGroupAggSlot{});
          const uint32_t base = part_begin[p];
          ASSERT_TRUE(PaxCompressedJit::DictGroupAggPartitionChunk(
              cnt, spec,
              scattered_codes.data() + (static_cast<size_t>(base) * local_cb),
              has_val ? (scattered_vals.data() + base) : nullptr,
              local_table.data()));
          for (uint32_t lc = 0; lc < kLocalDomain; ++lc) {
            if (local_table[lc].count != 0) {
              const uint32_t gc = (p << kShift) | lc;
              ASSERT_LT(gc, kDomain);
              got[gc] = local_table[lc];
            }
          }
        }

        // Scalar reference verification
        std::vector<PaxCompressedJit::DictGroupAggSlot> ref(kDomain);
        for (uint32_t i = 0; i < kN; ++i) {
          const uint32_t c = std::min(codes[i], kNullCode);
          if (has_allowed && allowed[c] == 0) {
            continue;
          }
          ref[c].count += 1;
          if (has_val) {
            ref[c].sum += vals[i];
          }
        }

        for (uint32_t g = 0; g < kDomain; ++g) {
          ASSERT_EQ(got[g].count, ref[g].count)
              << "local_cb=" << static_cast<int>(local_cb)
              << " has_val=" << has_val << " has_allowed=" << has_allowed
              << " g=" << g;
          ASSERT_EQ(got[g].sum, ref[g].sum)
              << "local_cb=" << static_cast<int>(local_cb)
              << " has_val=" << has_val << " has_allowed=" << has_allowed
              << " g=" << g;
        }
      }
    }
  }
}

TEST(PaxCompressedJitTest, CollapsedProbeAggB2ShapeAndEncodings) {
  using Spec = PaxCompressedJit::CollapsedProbeAggSpec;
  using Args = PaxCompressedJit::CollapsedProbeAggArgs;
  using Slot = PaxCompressedJit::CollapsedProbeAggSlot;
  using CodeEnc = Spec::CodeEncoding;
  using ValEnc = Spec::ValEncoding;

  // Invalid specs must be rejected.
  {
    const std::array<uint8_t, 1> dummy_codes{0};
    const std::array<uint64_t, 1> dummy_weights{1};
    Slot dummy_slot{};
    Args dummy_args;
    dummy_args.join_codes = dummy_codes.data();
    dummy_args.dict_weights = dummy_weights.data();
    dummy_args.join_dict_n = 1;
    dummy_args.group_codes = dummy_codes.data();
    dummy_args.group_dict_n = 1;
    dummy_args.row_count = 1;
    dummy_args.slots = &dummy_slot;

    Spec bad_for;
    bad_for.val_enc = ValEnc::kForI64;
    bad_for.val_for_width = 3;
    bad_for.has_sum = true;
    EXPECT_FALSE(PaxCompressedJit::CollapsedProbeAggChunk(bad_for, dummy_args));

    Spec bad_none;
    bad_none.val_enc = ValEnc::kNone;
    bad_none.has_sum = true;
    EXPECT_FALSE(
        PaxCompressedJit::CollapsedProbeAggChunk(bad_none, dummy_args));

    Spec bad_pf;
    bad_pf.prefetch_dist = 512;
    EXPECT_FALSE(PaxCompressedJit::CollapsedProbeAggChunk(bad_pf, dummy_args));
  }

  // Test both B2-like chunk sizes (short < prefetch_dist and full > prefetch).
  for (const size_t kN : {size_t{0}, size_t{5}, size_t{257}}) {
    constexpr uint32_t kJoinDictN = 64;
    constexpr uint32_t kGroupDictN = 8;
    constexpr uint32_t kRemapGroups = 5;
    constexpr uint32_t kValDictN = 16;

    std::vector<uint64_t> dict_weights(kJoinDictN, 0);
    for (uint32_t c = 0; c < kJoinDictN; ++c) {
      // ~35% non-zero weights including multiplicities > 1.
      if (c % 3 == 0) {
        dict_weights[c] = (c % 5) + 1;
      }
    }

    std::vector<uint8_t> join_u8(kN);
    std::vector<uint32_t> join_u32(kN);
    std::vector<uint8_t> group_u8(kN);
    std::vector<uint32_t> group_u32(kN);
    std::vector<uint32_t> group_remap(kGroupDictN);
    for (uint32_t g = 0; g < kGroupDictN; ++g) {
      group_remap[g] = g % kRemapGroups;
    }

    std::vector<int64_t> val_flat(kN);
    std::vector<uint8_t> val_for1(kN);
    std::vector<uint16_t> val_for2(kN);
    std::vector<uint32_t> val_for4(kN);
    std::vector<int64_t> val_for8(kN);
    std::vector<uint8_t> val_dict_u8(kN);
    std::vector<uint32_t> val_dict_u32(kN);
    std::vector<int64_t> val_dict_ints(kValDictN);
    for (uint32_t d = 0; d < kValDictN; ++d) {
      val_dict_ints[d] = (d % 2 == 0) ? static_cast<int64_t>((d * 100) + 7)
                                      : -static_cast<int64_t>((d * 50) + 3);
    }

    constexpr int64_t kForBase = -1000;
    constexpr int64_t kConstVal = 42;
    for (size_t i = 0; i < kN; ++i) {
      const auto jc = static_cast<uint32_t>((i * 19U + 7U) % kJoinDictN);
      join_u8[i] = static_cast<uint8_t>(jc);
      join_u32[i] = jc;
      const auto gc = static_cast<uint32_t>((i * 5U + 1U) % kGroupDictN);
      group_u8[i] = static_cast<uint8_t>(gc);
      group_u32[i] = gc;

      val_flat[i] = (i % 4 == 0) ? -static_cast<int64_t>((i * 13) + 5)
                                 : static_cast<int64_t>((i * 17) + 1);
      val_for1[i] = static_cast<uint8_t>((i * 11U) & 0xFFU);
      val_for2[i] = static_cast<uint16_t>((i * 313U) & 0xFFFFU);
      val_for4[i] = static_cast<uint32_t>(i * 70001U);
      val_for8[i] = (i % 2 == 0) ? static_cast<int64_t>(i * 9999991LL)
                                 : -static_cast<int64_t>(i * 8888887LL);
      const auto vc = static_cast<uint32_t>((i * 3U + 2U) % kValDictN);
      val_dict_u8[i] = static_cast<uint8_t>(vc);
      val_dict_u32[i] = vc;
    }

    struct ValCase {
      ValEnc enc;
      uint8_t for_width;
      bool has_sum;
      bool track_agg_count;
    };
    const std::vector<ValCase> kValCases = {
        {ValEnc::kNone, 0, false, false},
        {ValEnc::kFlatI64, 0, true, true},
        {ValEnc::kForI64, 0, true, true},
        {ValEnc::kForI64, 1, true, true},
        {ValEnc::kForI64, 2, true, true},
        {ValEnc::kForI64, 4, true, true},
        {ValEnc::kForI64, 8, true, true},
        {ValEnc::kDictI64U8, 0, true, true},
        {ValEnc::kDictI64U32, 0, true, true},
        {ValEnc::kConstI64, 0, true, false},
    };

    for (CodeEnc j_enc : {CodeEnc::kU8Borrowed, CodeEnc::kU32Vec}) {
      for (bool use_remap : {false, true}) {
        for (uint32_t pf_dist : {uint32_t{0}, uint32_t{16}}) {
          for (const ValCase& vc : kValCases) {
            Spec spec;
            spec.join_code_enc = j_enc;
            spec.group_code_enc =
                use_remap ? CodeEnc::kU32Vec : CodeEnc::kU8Borrowed;
            spec.group_has_remap = use_remap;
            spec.val_enc = vc.enc;
            spec.val_for_width = vc.for_width;
            spec.has_count_star = true;
            spec.has_sum = vc.has_sum;
            spec.track_agg_count = vc.track_agg_count;
            spec.prefetch_dist = pf_dist;

            const uint32_t num_slots =
                (use_remap ? kRemapGroups : kGroupDictN) + 1;
            std::vector<Slot> got(num_slots);

            Args args;
            args.join_codes = (j_enc == CodeEnc::kU8Borrowed)
                                  ? static_cast<const void*>(join_u8.data())
                                  : static_cast<const void*>(join_u32.data());
            args.dict_weights = dict_weights.data();
            args.join_dict_n = kJoinDictN;
            args.group_codes = use_remap
                                   ? static_cast<const void*>(group_u32.data())
                                   : static_cast<const void*>(group_u8.data());
            args.group_remap = use_remap ? group_remap.data() : nullptr;
            args.group_dict_n = kGroupDictN;
            args.null_gid = num_slots - 1;
            args.row_count = kN;
            args.slots = got.data();

            switch (vc.enc) {
              case ValEnc::kNone:
                break;
              case ValEnc::kFlatI64:
                args.val_data = val_flat.data();
                break;
              case ValEnc::kForI64:
                args.val_for_base_or_const = kForBase;
                if (vc.for_width == 1) {
                  args.val_data = val_for1.data();
                }
                if (vc.for_width == 2) {
                  args.val_data = val_for2.data();
                }
                if (vc.for_width == 4) {
                  args.val_data = val_for4.data();
                }
                if (vc.for_width == 8) {
                  args.val_data = val_for8.data();
                }
                break;
              case ValEnc::kDictI64U8:
                args.val_data = val_dict_u8.data();
                args.val_dict_ints = val_dict_ints.data();
                args.val_dict_n = kValDictN;
                break;
              case ValEnc::kDictI64U32:
                args.val_data = val_dict_u32.data();
                args.val_dict_ints = val_dict_ints.data();
                args.val_dict_n = kValDictN;
                break;
              case ValEnc::kConstI64:
                args.val_for_base_or_const = kConstVal;
                break;
            }

            ASSERT_TRUE(PaxCompressedJit::CollapsedProbeAggChunk(spec, args));

            // Scalar reference.
            std::vector<Slot> ref(num_slots);
            for (size_t i = 0; i < kN; ++i) {
              const uint32_t jc = join_u32[i];
              const uint64_t w = dict_weights[jc];
              if (w == 0) {
                continue;
              }
              const uint32_t gid =
                  use_remap ? group_remap[group_u32[i]] : group_u8[i];
              ref[gid].count_star += w;
              if (vc.has_sum || vc.track_agg_count) {
                int64_t v = 0;
                switch (vc.enc) {
                  case ValEnc::kFlatI64:
                    v = val_flat[i];
                    break;
                  case ValEnc::kForI64:
                    if (vc.for_width == 0) {
                      v = kForBase;
                    }
                    if (vc.for_width == 1) {
                      v = kForBase + val_for1[i];
                    }
                    if (vc.for_width == 2) {
                      v = kForBase + val_for2[i];
                    }
                    if (vc.for_width == 4) {
                      v = kForBase + static_cast<int64_t>(val_for4[i]);
                    }
                    if (vc.for_width == 8) {
                      v = val_for8[i];
                    }
                    break;
                  case ValEnc::kDictI64U8:
                  case ValEnc::kDictI64U32:
                    v = val_dict_ints[val_dict_u32[i]];
                    break;
                  case ValEnc::kConstI64:
                    v = kConstVal;
                    break;
                  case ValEnc::kNone:
                    break;
                }
                if (vc.track_agg_count) {
                  ref[gid].agg_count += w;
                }
                if (vc.has_sum) {
                  __extension__ using I128 = __int128;
                  const I128 prod = static_cast<I128>(v) * static_cast<I128>(w);
                  ref[gid].sum_i128 += prod;
                  if (prod > 0) {
                    ref[gid].pos_i128 += prod;
                  } else if (prod < 0) {
                    ref[gid].neg_i128 += prod;
                  }
                }
              }
            }

            for (uint32_t g = 0; g < num_slots; ++g) {
              ASSERT_EQ(got[g].count_star, ref[g].count_star) << "g=" << g;
              ASSERT_EQ(got[g].agg_count, ref[g].agg_count) << "g=" << g;
              ASSERT_TRUE(got[g].sum_i128 == ref[g].sum_i128) << "g=" << g;
              ASSERT_TRUE(got[g].pos_i128 == ref[g].pos_i128) << "g=" << g;
              ASSERT_TRUE(got[g].neg_i128 == ref[g].neg_i128) << "g=" << g;
            }
          }
        }
      }
    }
  }
}

TEST(PaxCompressedJitTest, CollapsedProbeAggNullsAndOverflowSoundness) {
  using Spec = PaxCompressedJit::CollapsedProbeAggSpec;
  using Args = PaxCompressedJit::CollapsedProbeAggArgs;
  using Slot = PaxCompressedJit::CollapsedProbeAggSlot;
  using CodeEnc = Spec::CodeEncoding;
  using ValEnc = Spec::ValEncoding;

  // 1. Test u8 sentinel (0xFF), null bitmaps on join/group/value, and
  //    exact i128 overflow tracking (pos_i128 > INT64_MAX, neg_i128 < INT64_MIN
  //    while final sum_i128 cancels back into int64 range).
  {
    constexpr size_t kN = 40;
    constexpr uint32_t kJoinDictN = 8;
    constexpr uint32_t kGroupDictN = 4;
    constexpr uint32_t kNullGid = 4;

    std::vector<uint64_t> dict_weights = {0, 3, 2, 5, 0, 1, 4, 2};
    std::vector<uint8_t> join_u8(kN, 1);
    std::vector<uint8_t> join_nulls(kN, 0);
    std::vector<uint8_t> group_u8(kN, 0);
    std::vector<uint8_t> group_nulls(kN, 0);
    std::vector<int64_t> vals(kN, 0);
    std::vector<uint8_t> val_nulls(kN, 0);

    // Row 0: join NULL via bitmap -> must skip
    join_nulls[0] = 1;
    vals[0] = 123456;
    // Row 1: join NULL via 0xFF sentinel -> must skip
    join_u8[1] = 0xFFU;
    vals[1] = 123456;
    // Row 2: join weight == 0 -> must skip
    join_u8[2] = 0;
    vals[2] = INT64_MAX;
    // Row 3: group NULL via bitmap -> routed to null_gid, val non-null
    join_u8[3] = 2;  // weight = 2
    group_nulls[3] = 1;
    vals[3] = 100;
    // Row 4: group NULL via 0xFF sentinel -> routed to null_gid, val NULL
    join_u8[4] = 3;  // weight = 5
    group_u8[4] = 0xFFU;
    val_nulls[4] = 1;
    vals[4] = 999999;
    // Row 5: huge positive product -> exceeds INT64_MAX
    join_u8[5] = 1;  // weight = 3
    group_u8[5] = 1;
    vals[5] = INT64_MAX / 2;
    // Row 6: huge negative product -> below INT64_MIN, cancels row 5 partially
    join_u8[6] = 1;  // weight = 3
    group_u8[6] = 1;
    vals[6] = -(INT64_MAX / 2);
    // Rows 7..39: mixed normal rows + value NULLs
    for (size_t i = 7; i < kN; ++i) {
      join_u8[i] = static_cast<uint8_t>(i % kJoinDictN);
      group_u8[i] = static_cast<uint8_t>(i % kGroupDictN);
      val_nulls[i] = (i % 5 == 0) ? 1 : 0;
      vals[i] = (i % 2 == 0) ? static_cast<int64_t>(i * 10)
                             : -static_cast<int64_t>(i * 7);
    }

    Spec spec;
    spec.join_code_enc = CodeEnc::kU8Borrowed;
    spec.join_has_null = true;
    spec.join_has_null_bitmap = true;
    spec.group_code_enc = CodeEnc::kU8Borrowed;
    spec.group_has_null = true;
    spec.group_has_null_bitmap = true;
    spec.val_enc = ValEnc::kFlatI64;
    spec.val_has_null = true;
    spec.has_count_star = true;
    spec.has_sum = true;
    spec.track_agg_count = true;
    spec.prefetch_dist = 16;

    std::vector<Slot> got(kNullGid + 1);
    Args args;
    args.join_codes = join_u8.data();
    args.join_nulls = join_nulls.data();
    args.dict_weights = dict_weights.data();
    args.join_dict_n = kJoinDictN;
    args.group_codes = group_u8.data();
    args.group_nulls = group_nulls.data();
    args.group_dict_n = kGroupDictN;
    args.null_gid = kNullGid;
    args.val_data = vals.data();
    args.val_nulls = val_nulls.data();
    args.row_count = kN;
    args.slots = got.data();

    ASSERT_TRUE(PaxCompressedJit::CollapsedProbeAggChunk(spec, args));

    // Verify group 1 overflow tracking specifically:
    // Row 5 adds +3 * (INT64_MAX/2) > INT64_MAX to pos_i128;
    // Row 6 adds -3 * (INT64_MAX/2) < INT64_MIN to neg_i128.
    __extension__ using I128 = __int128;
    const I128 kI64Max = static_cast<I128>(INT64_MAX);
    const I128 kI64Min = static_cast<I128>(INT64_MIN);
    EXPECT_GT(got[1].pos_i128, kI64Max);
    EXPECT_LT(got[1].neg_i128, kI64Min);

    // Full scalar reference check across all slots.
    std::vector<Slot> ref(kNullGid + 1);
    for (size_t i = 0; i < kN; ++i) {
      if (join_nulls[i] != 0 || join_u8[i] == 0xFFU ||
          join_u8[i] >= kJoinDictN) {
        continue;
      }
      const uint64_t w = dict_weights[join_u8[i]];
      if (w == 0) {
        continue;
      }
      uint32_t gid = kNullGid;
      if (group_nulls[i] == 0 && group_u8[i] != 0xFFU &&
          group_u8[i] < kGroupDictN) {
        gid = group_u8[i];
      }
      ref[gid].count_star += w;
      if (val_nulls[i] == 0) {
        ref[gid].agg_count += w;
        const I128 prod = static_cast<I128>(vals[i]) * static_cast<I128>(w);
        ref[gid].sum_i128 += prod;
        if (prod > 0) {
          ref[gid].pos_i128 += prod;
        } else if (prod < 0) {
          ref[gid].neg_i128 += prod;
        }
      }
    }

    for (uint32_t g = 0; g <= kNullGid; ++g) {
      ASSERT_EQ(got[g].count_star, ref[g].count_star) << "g=" << g;
      ASSERT_EQ(got[g].agg_count, ref[g].agg_count) << "g=" << g;
      ASSERT_TRUE(got[g].sum_i128 == ref[g].sum_i128) << "g=" << g;
      ASSERT_TRUE(got[g].pos_i128 == ref[g].pos_i128) << "g=" << g;
      ASSERT_TRUE(got[g].neg_i128 == ref[g].neg_i128) << "g=" << g;
    }
  }

  // 2. Test u32 kNullDictCode (UINT32_MAX) on join, group (with remap), and
  //    dictionary-encoded value column.
  {
    constexpr size_t kN = 24;
    constexpr uint32_t kJoinDictN = 6;
    constexpr uint32_t kGroupDictN = 4;
    constexpr uint32_t kNullGid = 2;
    std::vector<uint64_t> dict_weights = {2, 0, 4, 1, 3, 5};
    std::vector<uint32_t> group_remap = {0, 1, 0, 1};
    std::vector<int64_t> val_dict = {-50, 25, 100};

    std::vector<uint32_t> join_u32(kN);
    std::vector<uint32_t> group_u32(kN);
    std::vector<uint32_t> val_u32(kN);
    for (size_t i = 0; i < kN; ++i) {
      join_u32[i] =
          (i % 6 == 0) ? UINT32_MAX : static_cast<uint32_t>(i % kJoinDictN);
      group_u32[i] =
          (i % 5 == 0) ? UINT32_MAX : static_cast<uint32_t>(i % kGroupDictN);
      val_u32[i] = (i % 4 == 0) ? UINT32_MAX
                                : static_cast<uint32_t>(i % val_dict.size());
    }

    Spec spec;
    spec.join_code_enc = CodeEnc::kU32Vec;
    spec.join_has_null = true;
    spec.group_code_enc = CodeEnc::kU32Vec;
    spec.group_has_null = true;
    spec.group_has_remap = true;
    spec.val_enc = ValEnc::kDictI64U32;
    spec.val_has_null = true;
    spec.has_count_star = true;
    spec.has_sum = true;
    spec.track_agg_count = true;
    spec.prefetch_dist = 8;

    std::vector<Slot> got(kNullGid + 1);
    Args args;
    args.join_codes = join_u32.data();
    args.dict_weights = dict_weights.data();
    args.join_dict_n = kJoinDictN;
    args.group_codes = group_u32.data();
    args.group_remap = group_remap.data();
    args.group_dict_n = kGroupDictN;
    args.null_gid = kNullGid;
    args.val_data = val_u32.data();
    args.val_dict_ints = val_dict.data();
    args.val_dict_n = static_cast<uint32_t>(val_dict.size());
    args.row_count = kN;
    args.slots = got.data();

    ASSERT_TRUE(PaxCompressedJit::CollapsedProbeAggChunk(spec, args));

    std::vector<Slot> ref(kNullGid + 1);
    for (size_t i = 0; i < kN; ++i) {
      if (join_u32[i] >= kJoinDictN) {
        continue;
      }
      const uint64_t w = dict_weights[join_u32[i]];
      if (w == 0) {
        continue;
      }
      const uint32_t gid =
          (group_u32[i] < kGroupDictN) ? group_remap[group_u32[i]] : kNullGid;
      ref[gid].count_star += w;
      if (val_u32[i] < val_dict.size()) {
        ref[gid].agg_count += w;
        __extension__ using I128 = __int128;
        const I128 prod =
            static_cast<I128>(val_dict[val_u32[i]]) * static_cast<I128>(w);
        ref[gid].sum_i128 += prod;
        if (prod > 0) {
          ref[gid].pos_i128 += prod;
        }
        if (prod < 0) {
          ref[gid].neg_i128 += prod;
        }
      }
    }

    for (uint32_t g = 0; g <= kNullGid; ++g) {
      ASSERT_EQ(got[g].count_star, ref[g].count_star) << "g=" << g;
      ASSERT_EQ(got[g].agg_count, ref[g].agg_count) << "g=" << g;
      ASSERT_TRUE(got[g].sum_i128 == ref[g].sum_i128) << "g=" << g;
      ASSERT_TRUE(got[g].pos_i128 == ref[g].pos_i128) << "g=" << g;
      ASSERT_TRUE(got[g].neg_i128 == ref[g].neg_i128) << "g=" << g;
    }
  }
}

TEST(PaxCompressedJitTest, ProjectRangeToOffsetOverflowNearInt64Max) {
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  const std::vector<int64_t> vals = {kMax - 2, kMax, kMax - 1, kMax - 2};
  PaxNativeBlock blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});
  ASSERT_EQ(blk.subs.size(), 1U);

  PaxIntRangePred pred{};
  pred.has_lo = true;
  pred.lo_inclusive = true;
  pred.lo = kMax - 2;
  pred.has_hi = true;
  pred.hi_inclusive = true;
  pred.hi = kMax;
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));
  std::array<uint64_t, 1> mask{};
  uint32_t alive = 0;
  PaxJitStats stats{};

  ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
      raw, 4, pred, /*and_mode=*/false, mask.data(), &alive, &stats));

  EXPECT_EQ(alive, 4U);
  EXPECT_EQ(mask[0], 0xFULL);
}

TEST(PaxCompressedJitTest, DenseBitsetAndModeIgnoresPaddingBits) {
  constexpr uint32_t kN = 70;
  std::vector<int64_t> vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    vals[i] = static_cast<int64_t>(i);
  }
  std::vector<uint64_t> rf_bits(2, 0);
  uint32_t expected_alive = 0;
  for (uint32_t i = 0; i < kN; i += 10) {
    rf_bits[i >> 6] |= (uint64_t{1} << (i & 63));
    ++expected_alive;
  }
  PaxDenseBitsetPred pred{};
  pred.lo = 0;
  pred.span = kN;
  pred.bits = rf_bits.data();

  for (const char* scheme : {"PLAIN", "FORBP", "BITWEAVE"}) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", scheme);
    PaxNativeBlock blk =
        EncodePaxNativeNumericBlock(ValueType::kInt64, false, vals, {});
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw)) << scheme;

    std::vector<uint64_t> mask = {~0ULL, ~0ULL};
    uint32_t alive = 0;
    PaxJitStats stats{};
    ASSERT_TRUE(PaxCompressedJit::FilterDenseBitsetNativeBlock(
        raw, kN, pred, /*and_mode=*/true, mask.data(), &alive, &stats))
        << scheme;

    EXPECT_EQ(alive, expected_alive) << scheme;
    EXPECT_EQ(mask[1] & ~((uint64_t{1} << (kN - 64)) - 1ULL), 0ULL) << scheme;
  }
}

TEST(PaxCompressedJitTest, UniversalIntMaskClearsStaleMaskOnDecodeFailure) {
  PaxNativeBlock blk{};
  blk.type = ValueType::kInt64;
  blk.total_rows = 32;
  PaxNativeSubRegion sub{};
  sub.scheme = PaxChunk::Scheme::kPlain;
  sub.row_count = 32;
  sub.bytes.assign(16, '\0');  // Truncated: needs 32 * 8 = 256 bytes.
  blk.subs.push_back(std::move(sub));
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));

  PaxIntRangePred pred{};
  pred.has_lo = true;
  pred.lo_inclusive = true;
  pred.lo = 0;
  pred.has_hi = true;
  pred.hi_inclusive = true;
  pred.hi = 100;
  std::array<uint64_t, 1> mask{0xDEADBEEFCAFEF00DULL};
  uint32_t alive = 32;
  PaxJitStats stats{};

  ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
      raw, 32, pred, /*and_mode=*/false, mask.data(), &alive, &stats));

  EXPECT_EQ(alive, 0U);
  EXPECT_EQ(mask[0], 0ULL);
}

TEST(PaxCompressedJitTest, FilterRangeNativeBlockBitmapOver1024Rows) {
  constexpr uint32_t kN = 2048;
  PaxNativeBlock blk{};
  blk.type = ValueType::kInt64;
  blk.total_rows = kN;
  PaxNativeSubRegion sub{};
  sub.scheme = PaxChunk::Scheme::kBitmap;
  sub.row_count = kN;
  sub.bytes.resize(16 + (kN / 8), static_cast<char>(0xFFU));
  auto write_be64 = [](char* p, uint64_t v) {
    for (int i = 7; i >= 0; --i) {
      p[7 - i] = static_cast<char>((v >> (i * 8)) & 0xFFU);
    }
  };
  write_be64(sub.bytes.data(), 10ULL);
  write_be64(sub.bytes.data() + 8, 0ULL);
  blk.subs.push_back(std::move(sub));
  std::vector<uint8_t> raw;
  ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw));

  PaxIntRangePred pred{};
  pred.has_lo = true;
  pred.lo_inclusive = true;
  pred.lo = 10;
  pred.has_hi = true;
  pred.hi_inclusive = true;
  pred.hi = 10;
  alignas(64) std::array<uint64_t, 32> mask{};
  uint32_t alive = 0;

  ASSERT_TRUE(PaxCompressedJit::FilterRangeNativeBlock(
      raw, kN, pred, /*and_mode=*/false, mask.data(), &alive));

  EXPECT_EQ(alive, kN);
}

TEST(PaxCompressedJitTest, CollapsedProbeAgg64FastPathAndInBounds) {
  using Spec = PaxCompressedJit::CollapsedProbeAggSpec;
  using Args = PaxCompressedJit::CollapsedProbeAggArgs;
  using Slot64 = PaxCompressedJit::CollapsedProbeAggSlot64;
  using CodeEnc = Spec::CodeEncoding;
  using ValEnc = Spec::ValEncoding;

  constexpr size_t kN = 129;
  constexpr uint32_t kJoinDictN = 32;
  constexpr uint32_t kGroupDictN = 6;
  constexpr uint32_t kRemapGroups = 4;
  constexpr uint32_t kValDictN = 8;

  std::vector<uint64_t> dict_weights(kJoinDictN, 0);
  for (uint32_t c = 0; c < kJoinDictN; ++c) {
    if (c % 2 == 0) {
      dict_weights[c] = (c % 4) + 1;
    }
  }

  std::vector<uint8_t> join_u8(kN);
  std::vector<uint32_t> join_u32(kN);
  std::vector<uint8_t> group_u8(kN);
  std::vector<uint32_t> group_u32(kN);
  std::vector<uint32_t> group_remap(kGroupDictN);
  for (uint32_t g = 0; g < kGroupDictN; ++g) {
    group_remap[g] = g % kRemapGroups;
  }

  std::vector<int64_t> val_flat(kN);
  std::vector<uint8_t> val_for1(kN);
  std::vector<uint16_t> val_for2(kN);
  std::vector<uint32_t> val_for4(kN);
  std::vector<int64_t> val_for8(kN);
  std::vector<uint32_t> val_dict_u32(kN);
  std::vector<int64_t> val_dict_ints = {-120, -15, 0, 25, 80, 150, 300, -5};
  constexpr int64_t kForBase = -500;
  constexpr int64_t kConstVal = 77;

  for (size_t i = 0; i < kN; ++i) {
    const auto jc = static_cast<uint32_t>((i * 11U + 3U) % kJoinDictN);
    join_u8[i] = static_cast<uint8_t>(jc);
    join_u32[i] = jc;
    const auto gc = static_cast<uint32_t>((i * 7U + 1U) % kGroupDictN);
    group_u8[i] = static_cast<uint8_t>(gc);
    group_u32[i] = gc;
    val_flat[i] = (i % 3 == 0) ? -static_cast<int64_t>((i * 9) + 1)
                               : static_cast<int64_t>((i * 13) + 2);
    val_for1[i] = static_cast<uint8_t>(i * 3U);
    val_for2[i] = static_cast<uint16_t>(i * 257U);
    val_for4[i] = static_cast<uint32_t>(i * 10007U);
    val_for8[i] = (i % 2 == 0) ? static_cast<int64_t>(i * 12345LL)
                               : -static_cast<int64_t>(i * 54321LL);
    val_dict_u32[i] = static_cast<uint32_t>(i % kValDictN);
  }

  // Missing slots64 when sum_needs_i128 == false must be rejected.
  {
    Spec spec;
    spec.sum_needs_i128 = false;
    spec.has_count_star = true;
    spec.has_sum = true;
    spec.val_enc = ValEnc::kFlatI64;
    Args args;
    args.join_codes = join_u32.data();
    args.dict_weights = dict_weights.data();
    args.join_dict_n = kJoinDictN;
    args.group_codes = group_u8.data();
    args.group_dict_n = kGroupDictN;
    args.null_gid = kGroupDictN;
    args.val_data = val_flat.data();
    args.row_count = kN;
    args.slots64 = nullptr;
    EXPECT_FALSE(PaxCompressedJit::CollapsedProbeAggChunk(spec, args));
  }

  struct ValCase {
    ValEnc enc;
    uint8_t for_width;
  };
  const std::vector<ValCase> kValCases = {
      {ValEnc::kFlatI64, 0},    {ValEnc::kForI64, 0},   {ValEnc::kForI64, 1},
      {ValEnc::kForI64, 2},     {ValEnc::kForI64, 4},   {ValEnc::kForI64, 8},
      {ValEnc::kDictI64U32, 0}, {ValEnc::kConstI64, 0},
  };

  for (CodeEnc j_enc : {CodeEnc::kU8Borrowed, CodeEnc::kU32Vec}) {
    for (bool use_remap : {false, true}) {
      for (bool track_ac : {false, true}) {
        for (const ValCase& vc : kValCases) {
          Spec spec;
          spec.join_code_enc = j_enc;
          spec.group_code_enc =
              use_remap ? CodeEnc::kU32Vec : CodeEnc::kU8Borrowed;
          spec.group_has_remap = use_remap;
          spec.assume_join_codes_in_bounds = true;
          spec.assume_group_codes_in_bounds = true;
          spec.val_enc = vc.enc;
          spec.val_for_width = vc.for_width;
          spec.has_count_star = true;
          spec.has_sum = true;
          spec.track_agg_count = track_ac;
          spec.sum_needs_i128 = false;
          spec.prefetch_dist = 16;

          const uint32_t num_slots =
              (use_remap ? kRemapGroups : kGroupDictN) + 1;
          std::vector<Slot64> got(num_slots);

          Args args;
          args.join_codes = (j_enc == CodeEnc::kU8Borrowed)
                                ? static_cast<const void*>(join_u8.data())
                                : static_cast<const void*>(join_u32.data());
          args.dict_weights = dict_weights.data();
          args.join_dict_n = kJoinDictN;
          args.group_codes = use_remap
                                 ? static_cast<const void*>(group_u32.data())
                                 : static_cast<const void*>(group_u8.data());
          args.group_remap = use_remap ? group_remap.data() : nullptr;
          args.group_dict_n = kGroupDictN;
          args.null_gid = num_slots - 1;
          args.row_count = kN;
          args.slots64 = got.data();

          switch (vc.enc) {
            case ValEnc::kFlatI64:
              args.val_data = val_flat.data();
              break;
            case ValEnc::kForI64:
              args.val_for_base_or_const = kForBase;
              if (vc.for_width == 1) {
                args.val_data = val_for1.data();
              }
              if (vc.for_width == 2) {
                args.val_data = val_for2.data();
              }
              if (vc.for_width == 4) {
                args.val_data = val_for4.data();
              }
              if (vc.for_width == 8) {
                args.val_data = val_for8.data();
              }
              break;
            case ValEnc::kDictI64U32:
              args.val_data = val_dict_u32.data();
              args.val_dict_ints = val_dict_ints.data();
              args.val_dict_n = kValDictN;
              break;
            case ValEnc::kConstI64:
              args.val_for_base_or_const = kConstVal;
              break;
            default:
              break;
          }

          ASSERT_TRUE(PaxCompressedJit::CollapsedProbeAggChunk(spec, args));

          std::vector<Slot64> ref(num_slots);
          for (size_t i = 0; i < kN; ++i) {
            const uint64_t w = dict_weights[join_u32[i]];
            if (w == 0) {
              continue;
            }
            const uint32_t gid =
                use_remap ? group_remap[group_u32[i]] : group_u8[i];
            ref[gid].count_star += w;
            if (track_ac) {
              ref[gid].agg_count += w;
            }
            int64_t v = 0;
            switch (vc.enc) {
              case ValEnc::kFlatI64:
                v = val_flat[i];
                break;
              case ValEnc::kForI64:
                if (vc.for_width == 0) {
                  v = kForBase;
                }
                if (vc.for_width == 1) {
                  v = kForBase + val_for1[i];
                }
                if (vc.for_width == 2) {
                  v = kForBase + val_for2[i];
                }
                if (vc.for_width == 4) {
                  v = kForBase + static_cast<int64_t>(val_for4[i]);
                }
                if (vc.for_width == 8) {
                  v = val_for8[i];
                }
                break;
              case ValEnc::kDictI64U32:
                v = val_dict_ints[val_dict_u32[i]];
                break;
              case ValEnc::kConstI64:
                v = kConstVal;
                break;
              default:
                break;
            }
            ref[gid].sum_i64 += v * static_cast<int64_t>(w);
          }

          for (uint32_t g = 0; g < num_slots; ++g) {
            ASSERT_EQ(got[g].count_star, ref[g].count_star) << "g=" << g;
            ASSERT_EQ(got[g].sum_i64, ref[g].sum_i64) << "g=" << g;
            ASSERT_EQ(got[g].agg_count, ref[g].agg_count) << "g=" << g;
            ASSERT_EQ(got[g].reserved, 0U) << "g=" << g;
          }
        }
      }
    }
  }

  // Verify in-loop `sum_check_bound` guard: passes when all matched values have
  // |v| <= sum_abs_lim, and trips `*out_overflow = 1` on out-of-range values
  // (including INT64_MIN) without requiring a separate pre-scan.
  {
    Spec spec;
    spec.join_code_enc = CodeEnc::kU32Vec;
    spec.assume_join_codes_in_bounds = true;
    spec.group_code_enc = CodeEnc::kU8Borrowed;
    spec.assume_group_codes_in_bounds = true;
    spec.val_enc = ValEnc::kFlatI64;
    spec.has_count_star = true;
    spec.has_sum = true;
    spec.track_agg_count = false;
    spec.sum_needs_i128 = false;
    spec.sum_check_bound = true;
    spec.prefetch_dist = 16;

    std::vector<Slot64> slots_ok(kGroupDictN);
    uint8_t ovf_ok = 0;
    Args args;
    args.join_codes = join_u32.data();
    args.dict_weights = dict_weights.data();
    args.join_dict_n = kJoinDictN;
    args.group_codes = group_u8.data();
    args.group_dict_n = kGroupDictN;
    args.val_data = val_flat.data();
    args.row_count = kN;
    args.slots64 = slots_ok.data();
    args.sum_abs_lim = 1000000ULL;
    args.out_overflow = &ovf_ok;
    ASSERT_TRUE(PaxCompressedJit::CollapsedProbeAggChunk(spec, args));
    EXPECT_EQ(ovf_ok, 0U);

    std::vector<int64_t> bad_vals = val_flat;
    bad_vals[20] = std::numeric_limits<int64_t>::min();
    // Ensure row 20 has non-zero join weight so the bound guard is reached.
    std::vector<uint32_t> bad_join = join_u32;
    bad_join[20] = 0;  // dict_weights[0] == 1
    std::vector<Slot64> slots_bad(kGroupDictN);
    uint8_t ovf_bad = 0;
    args.join_codes = bad_join.data();
    args.val_data = bad_vals.data();
    args.slots64 = slots_bad.data();
    args.out_overflow = &ovf_bad;
    ASSERT_TRUE(PaxCompressedJit::CollapsedProbeAggChunk(spec, args));
    EXPECT_EQ(ovf_bad, 1U);
  }
}

TEST(PaxCompressedJitTest,
     FusedStar2DimAggCntSumI64AosMatchesI128AndElidesSeen) {
  constexpr uint32_t kN = 512;
  constexpr uint32_t kDim0Span = 4;
  constexpr uint32_t kDim1Span = 3;
  constexpr uint32_t kGroups = kDim0Span * kDim1Span;
  constexpr uint32_t kAbsent = PaxCompressedJit::Star2DimAggSpec::kAbsentSlot;

  // Dim 0 (narrow dict, 1 absent entry) and Dim 1 (kFor u8, 1 absent entry).
  std::vector<int64_t> fk0_dict = {10, 11, 12, 13, 99};
  std::vector<uint8_t> fk0_codes(kN);
  std::vector<uint8_t> fk1_u8(kN);
  std::vector<int64_t> agg_vals(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    fk0_codes[i] = static_cast<uint8_t>(i % 5U);
    fk1_u8[i] = static_cast<uint8_t>((i * 3U) % 4U);  // 0..3; 3 -> absent
    // Mix positive, zero, and negative values.
    agg_vals[i] = (static_cast<int64_t>(i % 17U) - 8) * 1000;
  }

  std::vector<uint32_t> lut0 = {0, 3, 6, 9};
  std::vector<uint32_t> lut1 = {0, 1, 2, kAbsent};

  PaxCompressedJit::Star2DimAggSpec spec{};
  spec.fk0.kind = PaxCompressedJit::CompressedColRef::Kind::kNarrowDict;
  spec.fk0.raw_bytes = fk0_codes;
  spec.fk0.dict_entries = fk0_dict.data();
  spec.fk0.dict_size = fk0_dict.size();
  spec.min0 = 10;
  spec.span0 = kDim0Span;
  spec.lut0 = lut0.data();

  spec.has_dim1 = true;
  spec.fk1.kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
  spec.fk1.for_base = 100;
  spec.fk1.for_width = 1;
  spec.fk1.raw_bytes = fk1_u8;
  spec.min1 = 100;
  spec.span1 = 4;
  spec.lut1 = lut1.data();

  spec.num_aggs = 1;
  spec.agg_kind[0] = 2;  // SUM/AVG(INT64)
  spec.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFlatI64;
  spec.agg_cols[0].raw_bytes = std::span<const uint8_t>(
      reinterpret_cast<const uint8_t*>(agg_vals.data()),
      agg_vals.size() * sizeof(int64_t));
  spec.dense_groups = kGroups;

  // Reference via i128 SoA + seen.
  std::vector<uint8_t> ref_seen(kGroups, 0);
  std::vector<uint64_t> ref_cnt(kGroups, 0);
  std::vector<PaxCompressedJit::Star2DimAggState::Int128> ref_sum(kGroups, 0);
  std::vector<PaxCompressedJit::Star2DimAggState::Int128> ref_pos(kGroups, 0);
  std::vector<PaxCompressedJit::Star2DimAggState::Int128> ref_neg(kGroups, 0);
  PaxCompressedJit::Star2DimAggState ref_st{};
  ref_st.seen = ref_seen.data();
  ref_st.cnt[0] = ref_cnt.data();
  ref_st.sum_i[0] = ref_sum.data();
  ref_st.pos_i[0] = ref_pos.data();
  ref_st.neg_i[0] = ref_neg.data();
  ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, spec, &ref_st));

  // AoS 64-bit fast path with seen == nullptr (JIT path via kFlatI64).
  std::vector<PaxCompressedJit::Star2DimAggState::CntSumI64> aos(kGroups);
  PaxCompressedJit::Star2DimAggState aos_st{};
  aos_st.seen = nullptr;
  aos_st.cnt_sum_i64[0] = aos.data();
  ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, spec, &aos_st));

  EXPECT_EQ(aos_st.matched_rows, ref_st.matched_rows);
  EXPECT_GT(aos_st.matched_rows, 0U);
  for (uint32_t g = 0; g < kGroups; ++g) {
    EXPECT_EQ(aos[g].cnt, ref_cnt[g]) << "group " << g;
    EXPECT_EQ(aos[g].cnt != 0U, ref_seen[g] != 0U) << "group " << g;
    EXPECT_EQ(
        static_cast<PaxCompressedJit::Star2DimAggState::Int128>(aos[g].sum),
        ref_sum[g])
        << "group " << g;
  }

  // Also verify non-JIT C++ compressed path (kFor agg column, no kFlatI64).
  std::vector<uint16_t> agg_for_u16(kN);
  constexpr int64_t kForBase = -8000;
  for (uint32_t i = 0; i < kN; ++i) {
    agg_for_u16[i] = static_cast<uint16_t>(agg_vals[i] - kForBase);
  }
  spec.agg_cols[0].kind = PaxCompressedJit::CompressedColRef::Kind::kFor;
  spec.agg_cols[0].for_base = kForBase;
  spec.agg_cols[0].for_width = 2;
  spec.agg_cols[0].raw_bytes = std::span<const uint8_t>(
      reinterpret_cast<const uint8_t*>(agg_for_u16.data()),
      agg_for_u16.size() * sizeof(uint16_t));

  std::vector<PaxCompressedJit::Star2DimAggState::CntSumI64> aos_cpp(kGroups);
  PaxCompressedJit::Star2DimAggState aos_cpp_st{};
  aos_cpp_st.seen = nullptr;
  aos_cpp_st.cnt_sum_i64[0] = aos_cpp.data();
  ASSERT_TRUE(PaxCompressedJit::FusedStar2DimAggBlock(kN, spec, &aos_cpp_st));
  EXPECT_EQ(aos_cpp_st.matched_rows, ref_st.matched_rows);
  for (uint32_t g = 0; g < kGroups; ++g) {
    EXPECT_EQ(aos_cpp[g].cnt, ref_cnt[g]) << "cpp group " << g;
    EXPECT_EQ(
        static_cast<PaxCompressedJit::Star2DimAggState::Int128>(aos_cpp[g].sum),
        ref_sum[g])
        << "cpp group " << g;
  }
}

TEST(PaxCompressedJitTest, FusedQ1AndMonoAggI128OverflowFallbackMatchesScalar) {
  // Large extendedprice (~2e15) keeps the 24-bit FOR+BP delta range while
  // forcing `sum_disc_price`, `sum_charge`, and Q6 `SUM(ext * disc)` to exceed
  // INT64_MAX over 1024-row row groups, exercising the i128 fallback path +
  // hoisted safe_n fast/tail loops.
  const Schema sc = MakeLineitemLikeSchema();
  auto rows = GenerateRows(2100);
  constexpr int64_t kHugeBase = 2'000'000'000'000'000LL;
  for (auto& row : rows) {
    row[2].value.int_value += kHugeBase;
  }
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  // 1) TPC-H Q1 with i128 overflow fallback (both all_inside and sparse RGs).
  constexpr int64_t kShipdateLimit = 10200;
  std::map<std::pair<std::string, std::string>, PaxJitQ1Group> exp_q1;
  for (const Row& r : rows) {
    if (r[5].value.int_value > kShipdateLimit) {
      continue;
    }
    const std::string rf(r[6].value.varchar_value);
    const std::string ls(r[7].value.varchar_value);
    auto& g = exp_q1[{rf, ls}];
    const __int128_t qty = r[1].value.int_value;
    const __int128_t ext = r[2].value.int_value;
    const __int128_t disc = r[3].value.int_value;
    const __int128_t tax = r[4].value.int_value;
    g.sum_qty += qty;
    g.sum_base_price += ext;
    g.sum_disc_price += ext * (100 - disc);
    g.sum_charge += ext * (100 - disc) * (100 + tax);
    g.sum_disc += disc;
    ++g.count_order;
  }
  const auto got_q1 =
      PaxCompressedJit::FusedTpchQ1(chunk, 5, kShipdateLimit, 6, 7, 1, 2, 3, 4);
  ASSERT_EQ(got_q1.groups.size(), exp_q1.size());
  for (const auto& g : got_q1.groups) {
    const auto it = exp_q1.find({g.returnflag, g.linestatus});
    ASSERT_NE(it, exp_q1.end());
    EXPECT_EQ(g.count_order, it->second.count_order);
    EXPECT_EQ(g.sum_qty, it->second.sum_qty);
    EXPECT_EQ(g.sum_base_price, it->second.sum_base_price);
    EXPECT_EQ(g.sum_disc_price, it->second.sum_disc_price);
    EXPECT_EQ(g.sum_charge, it->second.sum_charge);
    EXPECT_EQ(g.sum_disc, it->second.sum_disc);
  }
  if (PaxCompressedJit::IsAvailable()) {
    EXPECT_EQ(got_q1.stats.rgs_fallback, 0U);
  }
}

TEST(PaxCompressedJitTest,
     ParallelTaskFailuresPropagateStatusWithoutPartialResults) {
  std::vector<Column> cols;
  cols.emplace_back(ColumnName("__rowid"), ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  cols.emplace_back(ColumnName("qty"), ValueType::kDouble);
  cols.emplace_back(ColumnName("ext"), ValueType::kDouble);
  cols.emplace_back(ColumnName("disc"), ValueType::kDouble);
  cols.emplace_back(ColumnName("tax"), ValueType::kDouble);
  cols.emplace_back(ColumnName("shipdate"), ValueType::kInt64);
  cols.emplace_back(ColumnName("rf"), ValueType::kVarChar);
  cols.emplace_back(ColumnName("ls"), ValueType::kVarChar);
  const Schema sc("jit03_err_test", std::move(cols), 0, 1);

  constexpr uint32_t kN = 2048;
  std::vector<Row> rows;
  rows.reserve(kN);
  std::vector<int64_t> int_col(kN);
  std::vector<int64_t> dbl_bits(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    const double ext = 100.0 + static_cast<double>(i % 50);
    int_col[i] = static_cast<int64_t>(9000 + (i % 100));
    std::memcpy(&dbl_bits[i], &ext, sizeof(ext));
    rows.emplace_back(std::vector<Value>{
        Value(static_cast<int64_t>(i)), Value(1.0), Value(ext), Value(0.05),
        Value(0.02), Value(int_col[i]), Value("A"), Value("F")});
  }
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();

  const PaxNativeBlock int_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, int_col, {});
  const PaxNativeBlock dbl_blk =
      EncodePaxNativeNumericBlock(ValueType::kDouble, false, dbl_bits, {});
  const std::array<uint32_t, 1> block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 2> grid_cols = {{
      {.raw_bytes = {}, .owned_block = &int_blk},
      {.raw_bytes = {}, .owned_block = &dbl_blk},
  }};
  const PaxNativeGrid grid{.block_count = 1,
                           .col_count = 2,
                           .block_rows = block_rows.data(),
                           .cols = grid_cols.data()};

  const std::array<PaxIntRangePred, 1> ipreds = {
      {{.col = 5, .has_lo = true, .lo = 9000, .has_hi = true, .hi = 9100}}};
  const std::array<PaxIntRangePred, 1> grid_ipreds = {
      {{.col = 0, .has_lo = true, .lo = 9000, .has_hi = true, .hi = 9100}}};
  const PaxDoubleAggSpec chunk_agg{.shape = PaxDoubleAggShape::kSingleCol,
                                   .col0 = 2};
  const PaxDoubleAggSpec grid_agg{.shape = PaxDoubleAggShape::kSingleCol,
                                  .col0 = 1};

  struct ClearGuard {
    ~ClearGuard() {
      PaxCompressedJit::SetInjectParallelFailureForTest(StatusCode::kSuccess);
    }
  } clear_guard;

  PaxCompressedJit::SetInjectParallelFailureForTest(
      StatusCode::kMemoryLimitExceeded);

  const auto r1 = PaxCompressedJit::FusedDoubleFilterAggregate(
      chunk, ipreds, {}, {}, chunk_agg, /*threads=*/2);
  const auto r2 = PaxCompressedJit::FusedTpchQ1Double(chunk, 5, 9100, 6, 7, 1,
                                                      2, 3, 4, /*threads=*/2);
  const auto r3 =
      PaxCompressedJit::FilterRowIndices(chunk, ipreds, {}, {}, /*threads=*/2);
  const auto r4 = PaxCompressedJit::FusedDoubleFilterAggregateNativeGrid(
      grid, grid_ipreds, {}, {}, grid_agg, /*threads=*/2);
  const auto r5 = PaxCompressedJit::FilterRowIndicesNativeGrid(
      grid, grid_ipreds, {}, {}, /*threads=*/2);

  EXPECT_EQ(r1.status.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(r1.count, 0U);
  EXPECT_DOUBLE_EQ(r1.sum, 0.0);

  EXPECT_EQ(r2.status.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_TRUE(r2.groups.empty());
  EXPECT_GT(r2.stats.rgs_fallback, 0U);

  EXPECT_EQ(r3.status.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_TRUE(r3.row_indices.empty());

  EXPECT_EQ(r4.status.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(r4.count, 0U);
  EXPECT_DOUBLE_EQ(r4.sum, 0.0);

  EXPECT_EQ(r5.status.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_TRUE(r5.row_indices.empty());
}

TEST(PaxCompressedJitTest, SharedLlvmConcurrentEvictionAndDynamicMorselParity) {
  std::vector<Column> cols;
  cols.emplace_back(ColumnName("__rowid"), ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  cols.emplace_back(ColumnName("qty"), ValueType::kDouble);
  cols.emplace_back(ColumnName("ext"), ValueType::kDouble);
  cols.emplace_back(ColumnName("disc"), ValueType::kDouble);
  cols.emplace_back(ColumnName("tax"), ValueType::kDouble);
  cols.emplace_back(ColumnName("shipdate"), ValueType::kInt64);
  cols.emplace_back(ColumnName("rf"), ValueType::kVarChar);
  cols.emplace_back(ColumnName("ls"), ValueType::kVarChar);
  const Schema sc("jit06_morsel_test", std::move(cols), 0, 1);

  constexpr uint32_t kN = 32U * PaxChunk::kRowGroupSize;
  std::vector<Row> rows;
  rows.reserve(kN);
  for (uint32_t i = 0; i < kN; ++i) {
    const uint32_t rg = i / PaxChunk::kRowGroupSize;
    const int64_t shipdate =
        (rg % 3 == 0) ? 1000 : static_cast<int64_t>(9000 + (i % 50));
    const double ext = 10.0 + static_cast<double>(i % 25);
    rows.emplace_back(std::vector<Value>{
        Value(static_cast<int64_t>(i)), Value(2.0), Value(ext), Value(0.05),
        Value(0.02), Value(shipdate), Value(i % 2 == 0 ? "A" : "N"),
        Value(i % 3 == 0 ? "F" : "O")});
  }
  auto chunk_or = PaxChunk::BuildFromSortedRun(MakeSortedRun(rows, sc), sc);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = chunk_or.MoveValue();
  const std::array<PaxIntRangePred, 1> ipreds = {
      {{.col = 5, .has_lo = true, .lo = 9000, .has_hi = true, .hi = 9030}}};
  const PaxDoubleAggSpec agg{.shape = PaxDoubleAggShape::kSingleCol, .col0 = 2};

  const auto ref_agg = PaxCompressedJit::FusedDoubleFilterAggregate(
      chunk, ipreds, {}, {}, agg, 1);
  const auto ref_rows =
      PaxCompressedJit::FilterRowIndices(chunk, ipreds, {}, {}, 1);
  const auto ref_q1 =
      PaxCompressedJit::FusedTpchQ1Double(chunk, 5, 9030, 6, 7, 1, 2, 3, 4, 1);
  const auto par_agg = PaxCompressedJit::FusedDoubleFilterAggregate(
      chunk, ipreds, {}, {}, agg, 4);
  const auto par_rows =
      PaxCompressedJit::FilterRowIndices(chunk, ipreds, {}, {}, 4);
  const auto par_q1 =
      PaxCompressedJit::FusedTpchQ1Double(chunk, 5, 9030, 6, 7, 1, 2, 3, 4, 4);
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  const auto post_evict_agg = PaxCompressedJit::FusedDoubleFilterAggregate(
      chunk, ipreds, {}, {}, agg, 4);
  const auto post_evict_rows =
      PaxCompressedJit::FilterRowIndices(chunk, ipreds, {}, {}, 4);

  EXPECT_TRUE(par_agg.status.ok());
  EXPECT_EQ(par_agg.count, ref_agg.count);
  EXPECT_NEAR(par_agg.sum, ref_agg.sum, 1e-6);
  EXPECT_TRUE(par_rows.status.ok());
  EXPECT_EQ(par_rows.row_indices, ref_rows.row_indices);
  EXPECT_TRUE(
      std::is_sorted(par_rows.row_indices.begin(), par_rows.row_indices.end()));
  EXPECT_TRUE(par_q1.status.ok());
  ASSERT_EQ(par_q1.groups.size(), ref_q1.groups.size());
  for (size_t i = 0; i < ref_q1.groups.size(); ++i) {
    EXPECT_EQ(par_q1.groups[i].returnflag, ref_q1.groups[i].returnflag);
    EXPECT_EQ(par_q1.groups[i].linestatus, ref_q1.groups[i].linestatus);
    EXPECT_EQ(par_q1.groups[i].count_order, ref_q1.groups[i].count_order);
    EXPECT_NEAR(par_q1.groups[i].sum_base_price,
                ref_q1.groups[i].sum_base_price, 1e-6);
  }
  EXPECT_TRUE(post_evict_agg.status.ok());
  EXPECT_EQ(post_evict_agg.count, ref_agg.count);
  EXPECT_NEAR(post_evict_agg.sum, ref_agg.sum, 1e-6);
  EXPECT_EQ(post_evict_rows.row_indices, ref_rows.row_indices);
}

TEST(PaxCompressedJitTest, SupportsColumnTypeHandlesScalarAndCompositeTypes) {
  EXPECT_TRUE(PaxCompressedJit::SupportsColumnType(ValueType::kInt64));
  EXPECT_TRUE(PaxCompressedJit::SupportsColumnType(ValueType::kDate));
  EXPECT_TRUE(PaxCompressedJit::SupportsColumnType(ValueType::kDouble));
  EXPECT_TRUE(PaxCompressedJit::SupportsColumnType(ValueType::kVarChar));
  EXPECT_TRUE(PaxCompressedJit::SupportsColumnType(ValueType::kBytes));

  EXPECT_FALSE(PaxCompressedJit::SupportsColumnType(ValueType::kStruct));
  EXPECT_FALSE(PaxCompressedJit::SupportsColumnType(ValueType::kArray));
  EXPECT_FALSE(PaxCompressedJit::SupportsColumnType(ValueType::kNumeric));
  EXPECT_FALSE(PaxCompressedJit::SupportsColumnType(ValueType::kNull));
}

TEST(PaxCompressedJitTest, FilterBytesInNativeBlockBinaryExactAcrossSchemes) {
  constexpr uint32_t kN = 128;
  const std::string target(std::string_view("ab\0cd\xff", 6));
  const std::string same_prefix(std::string_view("ab\0ce\xff", 6));
  const std::string shorter(std::string_view("ab\0", 3));
  std::vector<uint8_t> bytes;
  std::vector<uint32_t> ends;
  std::vector<uint8_t> const_bytes;
  std::vector<uint32_t> const_ends;
  uint32_t expected_hits = 0;

  for (uint32_t i = 0; i < kN; ++i) {
    const std::string& val =
        (i % 5 == 0) ? target : ((i % 2 == 0) ? same_prefix : shorter);
    if (i % 5 == 0) {
      ++expected_hits;
    }
    bytes.insert(bytes.end(), val.begin(), val.end());
    ends.push_back(static_cast<uint32_t>(bytes.size()));

    const_bytes.insert(const_bytes.end(), target.begin(), target.end());
    const_ends.push_back(static_cast<uint32_t>(const_bytes.size()));
  }

  for (const char* scheme : {"PLAIN", "DICT", "OPDICT"}) {
    SetTestEnv("TINYLAMB_FORCE_SCHEME", scheme);
    PaxNativeBlock blk = EncodePaxNativeVarcharBlock(bytes, ends, {}, kN);
    UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
    blk.type = ValueType::kBytes;
    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(blk, &raw)) << scheme;

    const PaxVarcharInPred pred{.col = 0, .values = {target}};
    alignas(64) std::array<uint64_t, 2> mask{};
    uint32_t alive = 0;
    PaxJitStats stats{};
    ASSERT_TRUE(PaxCompressedJit::FilterBytesInNativeBlock(
        raw, kN, pred, /*and_mode=*/false, mask.data(), &alive, &stats))
        << scheme;

    EXPECT_EQ(alive, expected_hits) << scheme;
    EXPECT_EQ(stats.rgs_fallback, 0U) << scheme;

    std::array<uint64_t, 2> and_mask = {0x0000000000000021ULL, 0ULL};
    uint32_t and_alive = 0;
    ASSERT_TRUE(PaxCompressedJit::FilterBytesInNativeBlock(
        raw, kN, pred, /*and_mode=*/true, and_mask.data(), &and_alive))
        << scheme;

    EXPECT_EQ(and_alive, 2U) << scheme;
    EXPECT_EQ(and_mask[0], 0x0000000000000021ULL) << scheme;
  }

  SetTestEnv("TINYLAMB_FORCE_SCHEME", "CONST");
  PaxNativeBlock const_blk =
      EncodePaxNativeVarcharBlock(const_bytes, const_ends, {}, kN);
  UnsetTestEnv("TINYLAMB_FORCE_SCHEME");
  const_blk.type = ValueType::kBytes;
  std::vector<uint8_t> const_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(const_blk, &const_raw));
  alignas(64) std::array<uint64_t, 2> const_mask{};
  uint32_t const_alive = 0;

  ASSERT_TRUE(PaxCompressedJit::FilterBytesInNativeBlock(
      const_raw, kN, PaxVarcharInPred{.col = 0, .values = {target}}, false,
      const_mask.data(), &const_alive));
  EXPECT_EQ(const_alive, kN);

  ASSERT_TRUE(PaxCompressedJit::FilterBytesInNativeBlock(
      const_raw, kN, PaxVarcharInPred{.col = 0, .values = {same_prefix}}, false,
      const_mask.data(), &const_alive));
  EXPECT_EQ(const_alive, 0U);
}

TEST(PaxCompressedJitTest, CompositeTypesFailClosedInNativeBlockJit) {
  constexpr uint32_t kN = 16;
  std::vector<int64_t> ivals(kN, 42);
  PaxNativeBlock int_blk =
      EncodePaxNativeNumericBlock(ValueType::kInt64, false, ivals, {});
  std::vector<uint8_t> int_raw;
  ASSERT_TRUE(SerializePaxNativeBlock(int_blk, &int_raw));

  std::vector<uint8_t> struct_raw = int_raw;
  struct_raw[1] = static_cast<uint8_t>(ValueType::kStruct);
  std::vector<uint8_t> array_raw = int_raw;
  array_raw[1] = static_cast<uint8_t>(ValueType::kArray);

  std::array<uint64_t, 1> mask{};
  uint32_t alive = 0;
  const PaxIntRangePred ipred{
      .col = 0, .has_lo = true, .lo = 0, .has_hi = true, .hi = 100};
  const PaxVarcharInPred spred{.col = 0, .values = {"x"}};
  std::array<uint64_t, 1> bs_bits{1ULL};
  const PaxDenseBitsetPred dpred{.lo = 0, .span = 64, .bits = bs_bits.data()};

  EXPECT_FALSE(PaxCompressedJit::FilterBytesInNativeBlock(
      int_raw, kN, spred, false, mask.data(), &alive));
  EXPECT_FALSE(PaxCompressedJit::FilterBytesInNativeBlock(
      struct_raw, kN, spred, false, mask.data(), &alive));
  EXPECT_FALSE(PaxCompressedJit::FilterBytesInNativeBlock(
      array_raw, kN, spred, false, mask.data(), &alive));
  EXPECT_FALSE(PaxCompressedJit::FilterRangeNativeBlock(
      struct_raw, kN, ipred, false, mask.data(), &alive));
  EXPECT_FALSE(PaxCompressedJit::FilterDenseBitsetNativeBlock(
      array_raw, kN, dpred, false, mask.data(), &alive));

  std::vector<uint8_t> byte_mask;
  EXPECT_FALSE(PaxCompressedJit::MatchPaxNativeVarCharBlock(
      struct_raw, kN, nullptr,
      [](const void*, std::string_view) { return true; }, nullptr, &byte_mask));
  EXPECT_FALSE(PaxCompressedJit::MatchPaxNativeVarCharBlock(
      int_raw, kN, nullptr, [](const void*, std::string_view) { return true; },
      nullptr, &byte_mask));

  const std::array<uint32_t, 1> block_rows = {kN};
  const std::array<PaxNativeColBlockRef, 1> grid_cols = {{
      {.raw_bytes = struct_raw, .owned_block = nullptr},
  }};
  const PaxNativeGrid grid{.block_count = 1,
                           .col_count = 1,
                           .block_rows = block_rows.data(),
                           .cols = grid_cols.data()};
  const std::array<PaxIntRangePred, 1> ipreds = {ipred};
  const auto grid_res =
      PaxCompressedJit::FilterRowIndicesNativeGrid(grid, ipreds, {}, {}, 1);
  EXPECT_GE(grid_res.stats.rgs_fallback, 1U);
  EXPECT_TRUE(grid_res.row_indices.empty());
}

}  // namespace
}  // namespace tinylamb
