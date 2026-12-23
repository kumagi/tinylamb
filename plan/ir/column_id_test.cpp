/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/ir/column_id.hpp"

#include <cstddef>
#include <stdexcept>
#include <vector>

#include "gtest/gtest.h"

namespace tinylamb::plan_ir {
namespace {

TEST(ColumnIdTest, RelBitSetInlineFastPathAndShrink) {
  RelBitSet a;
  a.Set(0);
  a.Set(5);
  a.Set(63);

  EXPECT_TRUE(a.IsInlineForTest());
  EXPECT_EQ(a.MinBit(), 0U);
  EXPECT_EQ(a.MaxBit(), 63U);
  EXPECT_EQ(a.PopCount(), 3U);

  std::vector<size_t> bits;
  a.ForEachBit([&](size_t b) { bits.push_back(b); });
  EXPECT_EQ(bits, (std::vector<size_t>{0, 5, 63}));

  RelBitSet b = a;
  b.Set(130);
  EXPECT_FALSE(b.IsInlineForTest());
  EXPECT_EQ(b.MinBit(), 0U);
  EXPECT_EQ(b.MaxBit(), 130U);
  EXPECT_TRUE(a.Intersects(b));
  EXPECT_TRUE(a.IsSubsetOf(b));
  EXPECT_FALSE(b.IsSubsetOf(a));

  const RelBitSet diff = b.Difference(a);
  EXPECT_EQ(diff.PopCount(), 1U);
  EXPECT_TRUE(diff.Test(130));
  EXPECT_TRUE(diff.Disjoint(a));
  EXPECT_FALSE(diff.Intersects(a));

  // Intersecting/differencing back into <= 64 releases heap storage.
  const RelBitSet inter = b.Intersect(a);
  EXPECT_TRUE(inter.IsInlineForTest());
  EXPECT_EQ(inter, a);

  RelBitSet c = b;
  c.Reset(130);
  EXPECT_TRUE(c.IsInlineForTest());
  EXPECT_EQ(c, a);
  EXPECT_EQ(c.Hash(), a.Hash());

  RelBitSet d = b;
  d.AndNot(RelBitSet::Single(130));
  EXPECT_TRUE(d.IsInlineForTest());
  EXPECT_EQ(d, a);

  // Union with an all-zero-high-word set returns inline.
  const RelBitSet u = a.Union(RelBitSet::Single(10));
  EXPECT_TRUE(u.IsInlineForTest());
  EXPECT_EQ(u.PopCount(), 4U);
}

TEST(ColumnIdTest, RelBitSetMultiWordIterationAndDifference) {
  RelBitSet bs;
  for (size_t b : {0U, 1U, 63U, 64U, 65U, 127U, 192U}) {
    bs.Set(b);
  }
  EXPECT_EQ(bs.PopCount(), 7U);
  EXPECT_EQ(bs.MinBit(), 0U);
  EXPECT_EQ(bs.MaxBit(), 192U);

  RelBitSet low;
  for (size_t b : {0U, 1U, 63U}) {
    low.Set(b);
  }
  const RelBitSet hi = bs.Difference(low);
  EXPECT_FALSE(hi.Test(0));
  EXPECT_FALSE(hi.Test(63));
  EXPECT_EQ(hi.MinBit(), 64U);
  EXPECT_EQ(hi.MaxBit(), 192U);

  std::vector<size_t> seen;
  hi.ForEachBit([&](size_t b) { seen.push_back(b); });
  EXPECT_EQ(seen, (std::vector<size_t>{64, 65, 127, 192}));

  const RelBitSet cleared = hi.Difference(hi);
  EXPECT_TRUE(cleared.Empty());
  EXPECT_TRUE(cleared.IsInlineForTest());
  EXPECT_EQ(cleared.MinBit(), std::nullopt);
  EXPECT_EQ(cleared.MaxBit(), std::nullopt);
}

TEST(ColumnIdTest, ColumnRegistryHandlesSelfJoinsDottedAliasesAndSynthetics) {
  ColumnRegistry reg;
  const TableOccId t1 = reg.RegisterTable("orders", "o1");
  const TableOccId t2 = reg.RegisterTable("orders", "o2");
  const TableOccId dotted1 = reg.RegisterTable("raw", "a.b");
  const TableOccId dotted2 = reg.RegisterTable("raw", "a");

  EXPECT_NE(t1, t2);
  EXPECT_EQ(reg.TableCount(), 4U);
  EXPECT_EQ(reg.FindTableByAlias("O1"), t1);
  EXPECT_EQ(reg.FindTableByAlias("o2"), t2);
  EXPECT_EQ(reg.FindTableByAlias("missing"), std::nullopt);

  const ColumnId o1_id = reg.RegisterColumn(t1, "id");
  const ColumnId o1_id_dup = reg.RegisterColumn(t1, "ID");
  const ColumnId o2_id = reg.RegisterColumn(t2, "id");
  const ColumnId o1_only = reg.RegisterColumn(t1, "total");
  const ColumnId dot_c = reg.RegisterColumn(dotted1, "c");
  const ColumnId dot_bc = reg.RegisterColumn(dotted2, "b.c");
  const ColumnId syn1 = reg.RegisterSynthetic("$pre_agg_0");
  const ColumnId syn2 = reg.RegisterSynthetic("$pre_agg_0");

  EXPECT_EQ(o1_id, o1_id_dup);
  EXPECT_NE(o1_id, o2_id);
  EXPECT_NE(dot_c, dot_bc);
  EXPECT_NE(syn1, syn2);
  EXPECT_EQ(reg.FindColumn(t1, "id"), o1_id);
  EXPECT_EQ(reg.FindColumn(t2, "id"), o2_id);
  EXPECT_EQ(reg.FindColumn("o1", "id"), o1_id);
  EXPECT_EQ(reg.FindColumn("o2", "id"), o2_id);
  EXPECT_EQ(reg.FindColumn("", "id"), std::nullopt);  // ambiguous
  EXPECT_EQ(reg.FindColumn("", "total"), o1_only);
  EXPECT_EQ(reg.FindColumn(ColumnName("a.b", "c")), dot_c);
  EXPECT_EQ(reg.FindColumn(ColumnName("a", "b.c")), dot_bc);
  EXPECT_EQ(reg.ToColumnName(o1_id), ColumnName("o1", "id"));
  EXPECT_EQ(reg.LookupColumn(syn1)->table_occ, TableOccId::Invalid());
  EXPECT_EQ(reg.LookupColumn(ColumnId::Invalid()), nullptr);
  EXPECT_EQ(reg.LookupTable(TableOccId::Invalid()), nullptr);
  EXPECT_THROW((void)reg.RegisterColumn(TableOccId::Invalid(), "x"),
               std::out_of_range);

  // Duplicate alias marks FindTableByAlias ambiguous.
  (void)reg.RegisterTable("orders", "o1");
  EXPECT_EQ(reg.FindTableByAlias("o1"), std::nullopt);

  reg.Clear();
  EXPECT_EQ(reg.TableCount(), 0U);
  EXPECT_EQ(reg.ColumnCount(), 0U);
}

TEST(ColumnIdTest, IdBitSetOrWithAndColumnMeta) {
  IdBitSet a;
  a.Set(1);
  a.Set(63);
  IdBitSet b;
  b.Set(1);
  IdBitSet c;
  c.Set(2);
  IdBitSet hi;
  hi.Set(129);
  IdBitSet empty;

  EXPECT_FALSE(a.OrWith(empty));
  EXPECT_FALSE(a.OrWith(b));
  EXPECT_TRUE(a.IsInlineForTest());
  EXPECT_TRUE(a.OrWith(c));
  EXPECT_TRUE(a.IsInlineForTest());
  EXPECT_TRUE(a.Test(2));
  EXPECT_TRUE(a.OrWith(hi));
  EXPECT_FALSE(a.IsInlineForTest());
  EXPECT_FALSE(a.OrWith(hi));
  EXPECT_FALSE(a.OrWith(c));
  EXPECT_TRUE(a.OrWith(IdBitSet::Single(7)));
  EXPECT_EQ(a.PopCount(), 5U);
  EXPECT_NE(a.Hash(), b.Hash());

  Column ucol("u", ValueType::kInt64);
  ucol.SetUnsigned(true);
  Column scol("s", ValueType::kVarChar);
  scol.SetCollation(2);
  Column ncol("n", ValueType::kNumeric);
  ncol.SetNumericParameters(12, 4);

  ColumnRegistry reg;
  const TableOccId t = reg.RegisterTable("items", "i");
  const ColumnId u_id = reg.RegisterColumn(t, "u");
  EXPECT_EQ(reg.LookupColumn(u_id)->meta.type, ValueType::kNull);
  EXPECT_EQ(reg.RegisterColumn(t, "U", "i", ColumnMeta::FromColumn(ucol)),
            u_id);
  EXPECT_EQ(reg.RegisterColumn(t, "u"), u_id);
  const ColumnId s_id =
      reg.RegisterColumn(t, "s", "i", ColumnMeta::FromColumn(scol));
  const ColumnId n_id =
      reg.RegisterSynthetic("$n", "", ColumnMeta::FromColumn(ncol));

  EXPECT_EQ(reg.LookupColumn(u_id)->meta.type, ValueType::kInt64);
  EXPECT_TRUE(reg.LookupColumn(u_id)->meta.is_unsigned);
  EXPECT_EQ(reg.LookupColumn(s_id)->meta.collation, 2U);
  EXPECT_EQ(reg.LookupColumn(n_id)->meta.numeric_scale, 4U);
  EXPECT_EQ(reg.LookupColumn(n_id)->meta.numeric_precision, 12U);
  EXPECT_EQ(reg.LookupColumn(n_id)->meta.numeric_kind,
            DeclaredNumericKind::kNumeric);

  // Full Column domain round-trip via ColumnMeta::FromColumn / ToColumn.
  Column i32("i32", ValueType::kInt64);
  i32.SetIntegerBits(32);
  Column bcol("flag", ValueType::kInt64);
  bcol.SetBool(true);
  Column f32("f32", ValueType::kDouble);
  f32.SetDeclaredNumericKind(DeclaredNumericKind::kFloat32);
  Column bignum("bn", ValueType::kNumeric);
  bignum.SetDeclaredNumericKind(DeclaredNumericKind::kBigNumeric);
  bignum.SetNumericParameters(50, 18);
  Column str16("s16", ValueType::kVarChar);
  str16.SetMaxLength(16);
  str16.SetCollation(2);
  Column vec8("v8", ValueType::kBytes);
  vec8.SetVectorDimension(8);
  Column st_col("st", ValueType::kStruct);
  ASSERT_EQ(st_col.SetNestedColumns({i32, bcol}), Status::kSuccess);
  Column arr_col("arr", ValueType::kArray);
  ASSERT_EQ(arr_col.SetNestedColumns({Column("", ValueType::kStruct)}),
            Status::kSuccess);
  ASSERT_EQ(arr_col.SetNestedColumns({st_col.Projected(ColumnName("", ""))}),
            Status::kSuccess);

  for (const Column& src :
       {ucol, ncol, i32, bcol, f32, bignum, str16, vec8, st_col, arr_col}) {
    const ColumnMeta m1 = ColumnMeta::FromColumn(src);
    const Column rt = m1.ToColumn(src.Name());
    const ColumnMeta m2 = ColumnMeta::FromColumn(rt);

    EXPECT_EQ(rt, src.Projected(src.Name()));
    EXPECT_EQ(m1, m2);
  }
}

}  // namespace
}  // namespace tinylamb::plan_ir
