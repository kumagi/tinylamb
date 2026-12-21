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

  EXPECT_TRUE(a.IsInline());
  EXPECT_EQ(a.MinBit(), 0U);
  EXPECT_EQ(a.MaxBit(), 63U);
  EXPECT_EQ(a.PopCount(), 3U);

  std::vector<size_t> bits;
  a.ForEachBit([&](size_t b) { bits.push_back(b); });
  EXPECT_EQ(bits, (std::vector<size_t>{0, 5, 63}));

  RelBitSet b = a;
  b.Set(130);
  EXPECT_FALSE(b.IsInline());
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
  EXPECT_TRUE(inter.IsInline());
  EXPECT_EQ(inter, a);

  RelBitSet c = b;
  c.Reset(130);
  EXPECT_TRUE(c.IsInline());
  EXPECT_EQ(c, a);
  EXPECT_EQ(c.Hash(), a.Hash());

  RelBitSet d = b;
  d.AndNot(RelBitSet::Single(130));
  EXPECT_TRUE(d.IsInline());
  EXPECT_EQ(d, a);

  // Union with an all-zero-high-word set returns inline.
  const RelBitSet u = a.Union(RelBitSet::Single(10));
  EXPECT_TRUE(u.IsInline());
  EXPECT_EQ(u.PopCount(), 4U);
}

TEST(ColumnIdTest, RelBitSetClearBelowAndMultiWordIteration) {
  RelBitSet bs;
  for (size_t b : {0U, 1U, 63U, 64U, 65U, 127U, 192U}) {
    bs.Set(b);
  }

  bs.ClearBelow(0);
  EXPECT_EQ(bs.PopCount(), 7U);

  bs.ClearBelow(64);
  EXPECT_FALSE(bs.Test(0));
  EXPECT_FALSE(bs.Test(63));
  EXPECT_EQ(bs.MinBit(), 64U);
  EXPECT_EQ(bs.MaxBit(), 192U);

  std::vector<size_t> seen;
  bs.ForEachBit([&](size_t b) { seen.push_back(b); });
  EXPECT_EQ(seen, (std::vector<size_t>{64, 65, 127, 192}));

  bs.ClearBelow(66);
  EXPECT_EQ(bs.MinBit(), 127U);

  bs.ClearBelow(1000);
  EXPECT_TRUE(bs.Empty());
  EXPECT_TRUE(bs.IsInline());
  EXPECT_EQ(bs.MinBit(), std::nullopt);
  EXPECT_EQ(bs.MaxBit(), std::nullopt);

  // Inline ClearBelow at boundary 64 avoids shift UB.
  RelBitSet inl = RelBitSet::Single(63);
  inl.ClearBelow(63);
  EXPECT_EQ(inl.MinBit(), 63U);
  inl.ClearBelow(64);
  EXPECT_TRUE(inl.Empty());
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

}  // namespace
}  // namespace tinylamb::plan_ir
