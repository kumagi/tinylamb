/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "table/parachute.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <vector>

#include "gtest/gtest.h"

namespace tinylamb {
namespace {

TEST(ParachuteTest, ExactU8RoundTripBlockBloomAndRowFilter) {
  ParachuteFkGroup g;
  g.child_fk_col = 1;
  g.parent_pk_col = 0;
  g.parent_first_pid = 42;
  g.parent_layout_generation = 7;
  g.attrs = {{.parent_attr_col = 1, .is_unsigned = false}};
  for (int64_t pk = 0; pk < 200; ++pk) {
    const ParachuteAttrValue av{.value = pk % 20, .is_null = false};
    ASSERT_TRUE(g.AddParentRow(pk, {&av, 1}));
  }
  ASSERT_FALSE(g.AddParentRow(0, std::vector<ParachuteAttrValue>{{1, false}}));

  ParachuteCollector col(100);
  ASSERT_TRUE(col.AddFkGroup(std::move(g)));
  EXPECT_TRUE(col.NeedsChildColumn(1));
  EXPECT_FALSE(col.NeedsChildColumn(0));

  std::vector<int64_t> b0_vals = {1, 3, 21, 23};
  col.BeginBlock(4);
  col.ObserveBlockColumn(1, b0_vals, {}, 4);
  col.EndBlock();
  std::vector<int64_t> b1_vals = {0, 999, 5, 20};
  std::vector<uint8_t> b1_nulls = {0, 0, 1, 0};
  col.BeginBlock(4);
  col.ObserveBlockColumn(1, b1_vals, b1_nulls, 4);
  col.EndBlock();

  const auto payload = col.Finish();
  ASSERT_TRUE(payload.has_value());
  ASSIGN_OR_ASSERT_FAIL(ParachuteIndex, idx,
                        DecodeParachuteIndex(*payload, 2, 8));
  ASSERT_EQ(idx.entries.size(), 1U);
  const ParachuteEntry* e = idx.FindEntry(1, 42, 0, 1);
  ASSERT_NE(e, nullptr);
  EXPECT_EQ(e->encoding, ParachuteEncoding::kExactU8);
  EXPECT_TRUE(e->has_row_codes);
  EXPECT_FALSE(e->fk_is_unsigned);

  const ParachutePredicate eq0{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kEquals,
      .value = 0,
      .is_unsigned = false,
  };
  const auto f0 = ParachuteCompiledFilter::Compile(*e, {&eq0, 1});
  EXPECT_FALSE(f0.MayMatchBlock(*e, 0));
  EXPECT_TRUE(f0.MayMatchBlock(*e, 1));

  // Bloom catches in-range absent value `2` in block 0 ([1, 3], ndv=2).
  const ParachutePredicate eq2{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kEquals,
      .value = 2,
      .is_unsigned = false,
  };
  const auto f2 = ParachuteCompiledFilter::Compile(*e, {&eq2, 1});
  EXPECT_FALSE(f2.MayMatchBlock(*e, 0));
  EXPECT_TRUE(f2.MayMatchBlock(*e, 1));

  std::vector<uint32_t> keep;
  ASSERT_TRUE(
      FilterParachuteBlockRows(std::array{std::pair{e, &f0}}, 4, 4, &keep));
  EXPECT_EQ(keep, (std::vector<uint32_t>{0, 1, 2, 3}));

  const ParachutePredicate neq3{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kNotEquals,
      .value = 3,
      .is_unsigned = false,
  };
  const auto fneq = ParachuteCompiledFilter::Compile(*e, {&neq3, 1});
  ASSERT_TRUE(
      FilterParachuteBlockRows(std::array{std::pair{e, &fneq}}, 0, 4, &keep));
  EXPECT_EQ(keep, (std::vector<uint32_t>{0, 2}));

  // Out-of-domain equality marks `impossible` and skips blocks without unknown.
  const ParachutePredicate eq999{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kEquals,
      .value = 999,
      .is_unsigned = false,
  };
  const auto fimp = ParachuteCompiledFilter::Compile(*e, {&eq999, 1});
  EXPECT_TRUE(fimp.impossible);
  EXPECT_FALSE(fimp.MayMatchBlock(*e, 0));
  EXPECT_TRUE(fimp.MayMatchBlock(*e, 1));  // block 1 has unknown rows
}

TEST(ParachuteTest, OrderBinU8SignedUnsignedDateAndOverflowSafety) {
  ParachuteFkGroup g;
  g.child_fk_col = 0;
  g.parent_pk_col = 0;
  g.parent_first_pid = 10;
  g.parent_layout_generation = 2;
  g.fk_is_unsigned = true;
  g.pk_is_unsigned = true;
  g.attrs = {{.parent_attr_col = 1, .is_unsigned = false},
             {.parent_attr_col = 2, .is_unsigned = true},
             {.parent_attr_col = 3, .is_unsigned = false}};
  const int64_t svals[] = {std::numeric_limits<int64_t>::min(), -1000, 0, 1000,
                           std::numeric_limits<int64_t>::max()};
  const uint64_t uvals[] = {0, 1, 1000, uint64_t{1} << 63U, UINT64_MAX};
  const int64_t dvals[] = {-719162, -1, 0, 19000, 2932896};
  for (int64_t i = 0; i < 5; ++i) {
    const std::array<ParachuteAttrValue, 3> av{{
        {.value = svals[i], .is_null = false},
        {.value = static_cast<int64_t>(uvals[i]), .is_null = false},
        {.value = dvals[i], .is_null = false},
    }};
    ASSERT_TRUE(g.AddParentRow(i, av));
  }

  ParachuteCollector col(5);
  ASSERT_TRUE(col.AddFkGroup(std::move(g)));
  col.BeginBlock(5);
  col.ObserveBlockColumn(0, std::vector<int64_t>{0, 1, 2, 3, 4}, {}, 5);
  col.EndBlock();
  const auto payload = col.Finish();
  ASSERT_TRUE(payload.has_value());
  ASSIGN_OR_ASSERT_FAIL(ParachuteIndex, idx,
                        DecodeParachuteIndex(*payload, 1, 5));
  ASSERT_EQ(idx.entries.size(), 3U);
  const ParachuteEntry& es = idx.entries[0];
  const ParachuteEntry& eu = idx.entries[1];
  const ParachuteEntry& ed = idx.entries[2];
  EXPECT_EQ(es.encoding, ParachuteEncoding::kOrderBinU8);
  EXPECT_TRUE(es.fk_is_unsigned);
  EXPECT_EQ(eu.encoding, ParachuteEncoding::kOrderBinU8);
  EXPECT_EQ(ed.encoding, ParachuteEncoding::kOrderBinU8);

  // OrderBinU8 kNotEquals must never reject rows sharing a bin.
  const ParachutePredicate neq0{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kNotEquals,
      .value = 0,
      .is_unsigned = false,
  };
  const auto fneq = ParachuteCompiledFilter::Compile(es, {&neq0, 1});
  std::vector<uint32_t> keep;
  ASSERT_TRUE(
      FilterParachuteBlockRows(std::array{std::pair{&es, &fneq}}, 0, 5, &keep));
  EXPECT_EQ(keep, (std::vector<uint32_t>{0, 1, 2, 3, 4}));

  // Signed/unsigned mismatch fails closed.
  const ParachutePredicate bad_sign{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kLessThan,
      .value = 0,
      .is_unsigned = true,
  };
  const auto fbad = ParachuteCompiledFilter::Compile(es, {&bad_sign, 1});
  ASSERT_TRUE(
      FilterParachuteBlockRows(std::array{std::pair{&es, &fbad}}, 0, 5, &keep));
  EXPECT_EQ(keep, (std::vector<uint32_t>{0, 1, 2, 3, 4}));

  // Under OrderBinU8, `0` and `1000` share the same bin as target `0`, so
  // `< 0` keeps them conservatively while rejecting `INT64_MAX`.
  const ParachutePredicate lt0{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kLessThan,
      .value = 0,
      .is_unsigned = false,
  };
  const auto flt = ParachuteCompiledFilter::Compile(es, {&lt0, 1});
  ASSERT_TRUE(
      FilterParachuteBlockRows(std::array{std::pair{&es, &flt}}, 0, 5, &keep));
  EXPECT_GE(keep.size(), 2U);
  EXPECT_EQ(keep[0], 0U);
  EXPECT_EQ(keep[1], 1U);
  EXPECT_EQ(std::find(keep.begin(), keep.end(), 4U), keep.end());

  // Unsigned `>= UINT64_MAX` keeps UINT64_MAX and rejects 0.
  const ParachutePredicate ge_umax{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kGreaterThanEquals,
      .value = static_cast<int64_t>(UINT64_MAX),
      .is_unsigned = true,
  };
  const auto fumax = ParachuteCompiledFilter::Compile(eu, {&ge_umax, 1});
  ASSERT_TRUE(FilterParachuteBlockRows(std::array{std::pair{&eu, &fumax}}, 0, 5,
                                       &keep));
  EXPECT_NE(std::find(keep.begin(), keep.end(), 4U), keep.end());
  EXPECT_EQ(std::find(keep.begin(), keep.end(), 0U), keep.end());

  // DATE lower bound `-719162` is preserved under signed `kLessThan`.
  const ParachutePredicate lt_epoch{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kLessThan,
      .value = -719161,
      .is_unsigned = false,
  };
  const auto fdate = ParachuteCompiledFilter::Compile(ed, {&lt_epoch, 1});
  ASSERT_TRUE(FilterParachuteBlockRows(std::array{std::pair{&ed, &fdate}}, 0, 5,
                                       &keep));
  EXPECT_NE(std::find(keep.begin(), keep.end(), 0U), keep.end());
  EXPECT_EQ(std::find(keep.begin(), keep.end(), 4U), keep.end());
}

TEST(ParachuteTest, NullHandlingAndNonStrictOpsFailClosed) {
  ParachuteFkGroup g;
  g.child_fk_col = 0;
  g.parent_pk_col = 0;
  g.parent_first_pid = 9;
  g.parent_layout_generation = 1;
  g.attrs = {{.parent_attr_col = 1, .is_unsigned = true}};
  const ParachuteAttrValue rows[] = {
      {.value = 0, .is_null = true},
      {.value = 10, .is_null = false},
      {.value = 15, .is_null = false},
  };
  ASSERT_TRUE(g.AddParentRow(1, {&rows[0], 1}));
  ASSERT_TRUE(g.AddParentRow(2, {&rows[1], 1}));
  ASSERT_TRUE(g.AddParentRow(3, {&rows[2], 1}));

  ParachuteCollector col(3);
  ASSERT_TRUE(col.AddFkGroup(std::move(g)));
  col.BeginBlock(3);
  col.ObserveBlockColumn(0, std::vector<int64_t>{1, 2, 3}, {}, 3);
  col.EndBlock();
  const auto payload = col.Finish();
  ASSERT_TRUE(payload.has_value());
  ASSIGN_OR_ASSERT_FAIL(ParachuteIndex, idx,
                        DecodeParachuteIndex(*payload, 1, 3));
  const ParachuteEntry& e = idx.entries[0];

  const ParachutePredicate is_null{.kind = ParachutePredKind::kIsNull};
  const auto fnull = ParachuteCompiledFilter::Compile(e, {&is_null, 1});
  std::vector<uint32_t> keep;
  ASSERT_TRUE(
      FilterParachuteBlockRows(std::array{std::pair{&e, &fnull}}, 0, 3, &keep));
  EXPECT_EQ(keep, (std::vector<uint32_t>{0}));

  const ParachutePredicate is_nn{.kind = ParachutePredKind::kIsNotNull};
  const auto fnn = ParachuteCompiledFilter::Compile(e, {&is_nn, 1});
  ASSERT_TRUE(
      FilterParachuteBlockRows(std::array{std::pair{&e, &fnn}}, 0, 3, &keep));
  EXPECT_EQ(keep, (std::vector<uint32_t>{1, 2}));

  // Non-strict ops must never reject NULL rows.
  for (BinaryOperation op : {BinaryOperation::kIsDistinctFrom,
                             BinaryOperation::kIsNotDistinctFrom}) {
    const ParachutePredicate p{
        .kind = ParachutePredKind::kCompare,
        .op = op,
        .value = 10,
        .is_unsigned = true,
    };
    const auto fp = ParachuteCompiledFilter::Compile(e, {&p, 1});
    EXPECT_TRUE(fp.MayMatchBlock(e, 0));
    ASSERT_TRUE(
        FilterParachuteBlockRows(std::array{std::pair{&e, &fp}}, 0, 3, &keep));
    EXPECT_EQ(keep, (std::vector<uint32_t>{0, 1, 2}));
  }
}

TEST(ParachuteTest, CollectorGuardsAndCorruptPayloadValidation) {
  // Reject mismatched FK/PK signedness.
  ParachuteFkGroup bad_sign;
  bad_sign.child_fk_col = 0;
  bad_sign.parent_pk_col = 0;
  bad_sign.parent_first_pid = 5;
  bad_sign.parent_layout_generation = 1;
  bad_sign.fk_is_unsigned = true;
  bad_sign.pk_is_unsigned = false;
  bad_sign.attrs = {{.parent_attr_col = 1, .is_unsigned = false}};
  ParachuteCollector col_bad(4);
  EXPECT_FALSE(col_bad.AddFkGroup(std::move(bad_sign)));

  // Reject empty attrs on AddParentRow.
  ParachuteFkGroup empty_attrs;
  EXPECT_FALSE(empty_attrs.AddParentRow(1, {}));

  // Valid group: verify truncated nulls, duplicate ObserveBlockColumn,
  // AddFkGroup after BeginBlock, and unobserved block safety.
  ParachuteFkGroup g;
  g.child_fk_col = 0;
  g.parent_pk_col = 0;
  g.parent_first_pid = 5;
  g.parent_layout_generation = 1;
  g.attrs = {{.parent_attr_col = 1, .is_unsigned = false}};
  const ParachuteAttrValue v0{.value = 10, .is_null = false};
  ASSERT_TRUE(g.AddParentRow(1, {&v0, 1}));

  ParachuteCollector col(6);
  ASSERT_TRUE(col.AddFkGroup(std::move(g)));

  // Block 0: truncated non-empty nulls span marks block unknown.
  col.BeginBlock(2);
  ParachuteFkGroup late;
  late.child_fk_col = 2;
  late.parent_pk_col = 0;
  late.parent_first_pid = 6;
  late.parent_layout_generation = 1;
  late.attrs = {{.parent_attr_col = 1, .is_unsigned = false}};
  EXPECT_FALSE(col.AddFkGroup(std::move(late)));
  col.ObserveBlockColumn(0, std::vector<int64_t>{1, 1}, std::vector<uint8_t>{0},
                         2);
  col.EndBlock();

  // Block 1: duplicate ObserveBlockColumn marks block unknown without desync.
  col.BeginBlock(2);
  col.ObserveBlockColumn(0, std::vector<int64_t>{1, 1}, {}, 2);
  col.ObserveBlockColumn(0, std::vector<int64_t>{1, 1}, {}, 2);
  col.EndBlock();

  // Block 2: unobserved FK column marks block unknown and pads row_codes.
  col.BeginBlock(2);
  col.EndBlock();

  const auto payload = col.Finish();
  ASSERT_TRUE(payload.has_value());
  ASSIGN_OR_ASSERT_FAIL(ParachuteIndex, idx,
                        DecodeParachuteIndex(*payload, 3, 6));
  ASSERT_EQ(idx.entries.size(), 1U);
  for (uint32_t b = 0; b < 3; ++b) {
    EXPECT_NE(idx.entries[0].block_flags[b] & kParachuteHasUnknown, 0U);
    EXPECT_EQ(idx.entries[0].block_flags[b] & kParachuteBloomValid, 0U);
  }
  EXPECT_EQ(idx.entries[0].row_codes.size(), 6U);
  for (uint8_t c : idx.entries[0].row_codes) {
    EXPECT_EQ(c, kParachuteCodeUnknown);
  }

  // Corrupt payload cases: truncated, trailing byte, reserved global flag,
  // non-zero pad, block_min > block_max, bloom_valid + has_unknown,
  // kExactU8 span > 253.
  std::vector<uint8_t> trunc = *payload;
  trunc.pop_back();
  EXPECT_EQ(DecodeParachuteIndex(trunc, 3, 6).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  std::vector<uint8_t> trailing = *payload;
  trailing.push_back(0);
  EXPECT_EQ(DecodeParachuteIndex(trailing, 3, 6).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  std::vector<uint8_t> bad_flag = *payload;
  bad_flag[16 + 40] = 0x80U;  // global_flags reserved bit
  EXPECT_EQ(DecodeParachuteIndex(bad_flag, 3, 6).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  std::vector<uint8_t> bad_pad = *payload;
  bad_pad[16 + 43] = 1U;  // pad[0]
  EXPECT_EQ(DecodeParachuteIndex(bad_pad, 3, 6).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  ParachuteIndex bad_blk = idx;
  bad_blk.entries[0].block_flags[0] |= kParachuteHasNonNull;
  bad_blk.entries[0].block_min[0] = 20;
  bad_blk.entries[0].block_max[0] = 10;
  EXPECT_EQ(EncodeParachuteIndex(bad_blk).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  ParachuteIndex bad_bloom = idx;
  bad_bloom.entries[0].block_flags[0] |= kParachuteBloomValid;
  EXPECT_EQ(EncodeParachuteIndex(bad_bloom).GetStatus().GetCode(),
            StatusCode::kCorrupt);

  ParachuteIndex bad_span = idx;
  bad_span.entries[0].encoding = ParachuteEncoding::kExactU8;
  bad_span.entries[0].global_min = 0;
  bad_span.entries[0].global_max = 300;
  EXPECT_EQ(EncodeParachuteIndex(bad_span).GetStatus().GetCode(),
            StatusCode::kCorrupt);
}

TEST(ParachuteTest, AllNullStrictCompareIsImpossibleAndNotEqualsIgnoresNulls) {
  ParachuteFkGroup null_only;
  null_only.child_fk_col = 0;
  null_only.parent_pk_col = 0;
  null_only.parent_first_pid = 11;
  null_only.parent_layout_generation = 1;
  null_only.attrs = {{.parent_attr_col = 1, .is_unsigned = false}};
  const ParachuteAttrValue null_attr{.value = 0, .is_null = true};
  ASSERT_TRUE(null_only.AddParentRow(1, {&null_attr, 1}));

  ParachuteCollector null_col(2);
  ASSERT_TRUE(null_col.AddFkGroup(std::move(null_only)));
  null_col.BeginBlock(2);
  null_col.ObserveBlockColumn(0, std::vector<int64_t>{1, 1}, {}, 2);
  null_col.EndBlock();
  const auto null_payload = null_col.Finish();
  ASSERT_TRUE(null_payload.has_value());
  ASSIGN_OR_ASSERT_FAIL(ParachuteIndex, null_idx,
                        DecodeParachuteIndex(*null_payload, 1, 2));
  const ParachuteEntry& null_entry = null_idx.entries[0];

  ParachuteFkGroup mixed;
  mixed.child_fk_col = 0;
  mixed.parent_pk_col = 0;
  mixed.parent_first_pid = 12;
  mixed.parent_layout_generation = 1;
  mixed.attrs = {{.parent_attr_col = 1, .is_unsigned = false}};
  const ParachuteAttrValue mixed_vals[] = {
      {.value = 0, .is_null = true},
      {.value = 10, .is_null = false},
  };
  ASSERT_TRUE(mixed.AddParentRow(1, {&mixed_vals[0], 1}));
  ASSERT_TRUE(mixed.AddParentRow(2, {&mixed_vals[1], 1}));

  ParachuteCollector mixed_col(2);
  ASSERT_TRUE(mixed_col.AddFkGroup(std::move(mixed)));
  mixed_col.BeginBlock(2);
  mixed_col.ObserveBlockColumn(0, std::vector<int64_t>{1, 2}, {}, 2);
  mixed_col.EndBlock();
  const auto mixed_payload = mixed_col.Finish();
  ASSERT_TRUE(mixed_payload.has_value());
  ASSIGN_OR_ASSERT_FAIL(ParachuteIndex, mixed_idx,
                        DecodeParachuteIndex(*mixed_payload, 1, 2));
  const ParachuteEntry& mixed_entry = mixed_idx.entries[0];

  const ParachutePredicate eq10{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kEquals,
      .value = 10,
      .is_unsigned = false,
  };
  const ParachutePredicate neq10{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kNotEquals,
      .value = 10,
      .is_unsigned = false,
  };
  const auto null_eq = ParachuteCompiledFilter::Compile(null_entry, {&eq10, 1});
  const auto null_neq =
      ParachuteCompiledFilter::Compile(null_entry, {&neq10, 1});
  const auto mixed_neq =
      ParachuteCompiledFilter::Compile(mixed_entry, {&neq10, 1});

  EXPECT_TRUE(null_eq.impossible);
  EXPECT_TRUE(null_neq.impossible);
  EXPECT_FALSE(null_eq.MayMatchBlock(null_entry, 0));
  EXPECT_FALSE(null_neq.MayMatchBlock(null_entry, 0));
  EXPECT_FALSE(mixed_neq.MayMatchBlock(mixed_entry, 0));
}

TEST(ParachuteTest, PrchV2SeparatesNullFkFromUnknownAndRejectsV1) {
  ParachuteFkGroup g;
  g.child_fk_col = 0;
  g.parent_pk_col = 0;
  g.parent_first_pid = 21;
  g.parent_layout_generation = 1;
  g.attrs = {{.parent_attr_col = 1, .is_unsigned = false}};
  const ParachuteAttrValue v10{.value = 10, .is_null = false};
  ASSERT_TRUE(g.AddParentRow(1, {&v10, 1}));

  ParachuteCollector col(4);
  ASSERT_TRUE(col.AddFkGroup(std::move(g)));
  col.BeginBlock(2);
  col.ObserveBlockColumn(0, std::vector<int64_t>{1, 0},
                         std::vector<uint8_t>{0, 1}, 2);
  col.EndBlock();
  col.BeginBlock(2);
  col.ObserveBlockColumn(0, std::vector<int64_t>{0, 0},
                         std::vector<uint8_t>{1, 1}, 2);
  col.EndBlock();
  const auto payload = col.Finish();
  ASSERT_TRUE(payload.has_value());
  ASSIGN_OR_ASSERT_FAIL(ParachuteIndex, idx,
                        DecodeParachuteIndex(*payload, 2, 4));
  const ParachuteEntry& entry = idx.entries[0];
  std::vector<uint8_t> v1_payload = *payload;
  v1_payload[4] = 1U;
  v1_payload[5] = 0U;
  v1_payload[6] = 0U;
  v1_payload[7] = 0U;

  const ParachutePredicate eq99{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kEquals,
      .value = 99,
      .is_unsigned = false,
  };
  const ParachutePredicate eq10{
      .kind = ParachutePredKind::kCompare,
      .op = BinaryOperation::kEquals,
      .value = 10,
      .is_unsigned = false,
  };
  const auto f_eq99 = ParachuteCompiledFilter::Compile(entry, {&eq99, 1});
  const auto f_eq10 = ParachuteCompiledFilter::Compile(entry, {&eq10, 1});
  std::vector<uint32_t> keep;
  const std::pair<const ParachuteEntry*, const ParachuteCompiledFilter*>
      row_filter{&entry, &f_eq99};
  const bool row_ok = FilterParachuteBlockRows({&row_filter, 1}, 0, 2, &keep);

  EXPECT_EQ(DecodeParachuteIndex(v1_payload, 2, 4).GetStatus().GetCode(),
            StatusCode::kCorrupt);
  EXPECT_NE(entry.global_flags & kParachuteHasNullFk, 0U);
  EXPECT_EQ(entry.global_flags & kParachuteHasUnknown, 0U);
  EXPECT_NE(entry.block_flags[0] & kParachuteHasNullFk, 0U);
  EXPECT_EQ(entry.block_flags[0] & kParachuteHasUnknown, 0U);
  EXPECT_NE(entry.block_flags[0] & kParachuteBloomValid, 0U);
  EXPECT_NE(entry.block_flags[1] & kParachuteHasNullFk, 0U);
  EXPECT_EQ(entry.block_flags[1] & kParachuteHasNonNull, 0U);
  EXPECT_FALSE(f_eq99.MayMatchBlock(entry, 0));
  EXPECT_TRUE(f_eq10.MayMatchBlock(entry, 0));
  EXPECT_FALSE(f_eq10.MayMatchBlock(entry, 1));
  EXPECT_EQ(entry.row_codes[1], kParachuteCodeUnknown);
  EXPECT_TRUE(row_ok);
  EXPECT_EQ(keep, (std::vector<uint32_t>{1}));
}

}  // namespace
}  // namespace tinylamb
