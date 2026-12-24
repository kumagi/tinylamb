/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/tile_view.hpp"

#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/incarnation.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/endian.hpp"
#include "common/query_grant.hpp"
#include "expression/data_chunk.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

struct BudgetResetGuard {
  ProcessMemoryBudget& budget;
  explicit BudgetResetGuard(size_t limit_bytes)
      : budget(ProcessMemoryBudget::Global()) {
    budget.ResetForTest(limit_bytes, /*storage_limit_bytes=*/0,
                        /*columnar_limit_bytes=*/0,
                        /*check_rss_pressure=*/false);
  }
  BudgetResetGuard(const BudgetResetGuard&) = delete;
  BudgetResetGuard& operator=(const BudgetResetGuard&) = delete;
  ~BudgetResetGuard() { budget.ResetForTest(0); }
};

TileColumnView MakeTestRle(ValueType logical_type, PhysType phys_type,
                           const void* run_values, const uint32_t* run_ends,
                           const uint64_t* run_null_bm, uint32_t run_count,
                           uint32_t phys_rows, uint64_t run_id,
                           TileArena& arena) {
  uint32_t null_total = 0;
  uint32_t prev = 0;
  for (uint32_t i = 0; i < run_count; ++i) {
    if (run_null_bm != nullptr &&
        ((run_null_bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL) {
      null_total += run_ends[i] - prev;
    }
    prev = run_ends[i];
  }
  const uint64_t* row_null_bm = nullptr;
  if (null_total == phys_rows && phys_rows > 0) {
    auto all_ones = arena.AllocAllOnesBitmap(phys_rows);
    EXPECT_TRUE(all_ones.HasValue());
    row_null_bm = all_ones.Value();
  } else if (null_total > 0) {
    auto bm_res = arena.AllocNullBitmap(phys_rows, true);
    EXPECT_TRUE(bm_res.HasValue());
    uint64_t* bm = bm_res.Value();
    uint32_t start = 0;
    for (uint32_t i = 0; i < run_count; ++i) {
      if (run_null_bm != nullptr &&
          ((run_null_bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL) {
        for (uint32_t r = start; r < run_ends[i]; ++r) {
          bm[r >> 6U] |= uint64_t{1} << (r & 63U);
        }
      }
      start = run_ends[i];
    }
    row_null_bm = bm;
  }
  TileColumnView col;
  col.data = run_values;
  col.null_bm = row_null_bm;
  col.phys_rows = phys_rows;
  col.null_count = null_total;
  col.logical_type = logical_type;
  col.phys_type = phys_type;
  col.encoding = TileEncoding::kRle;
  col.repr = ReprFacts{
      .alignment = run_values != nullptr ? uint32_t{alignof(int64_t)} : 1U};
  col.meta.rle = TileRleMeta{
      .run_ends = run_ends,
      .run_null_bm = null_total > 0 ? run_null_bm : nullptr,
      .run_count = run_count,
      .run_id = run_id,
  };
  return col;
}

void ExpectAlignedAndZeroTail(const void* ptr, size_t payload_bytes) {
  ASSERT_NE(ptr, nullptr);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % kTileAlignBytes, 0U);
  const auto* tail = static_cast<const uint8_t*>(ptr) + payload_bytes;
  for (size_t i = 0; i < kTileTailPadBytes; ++i) {
    EXPECT_EQ(tail[i], 0U) << "non-zero tail byte at offset " << i;
  }
}

std::vector<uint8_t> PackBitsLe(const std::vector<uint64_t>& vals, uint8_t bw) {
  if (bw == 0 || vals.empty()) return {};
  const size_t total_bits = vals.size() * bw;
  std::vector<uint8_t> out((total_bits + 7U) / 8U, 0);
  for (size_t i = 0; i < vals.size(); ++i) {
    const uint64_t v = vals[i];
    for (uint8_t b = 0; b < bw; ++b) {
      if (((v >> b) & 1ULL) != 0ULL) {
        const size_t pos = i * bw + b;
        out[pos >> 3U] |= static_cast<uint8_t>(1U << (pos & 7U));
      }
    }
  }
  return out;
}

std::vector<uint8_t> PackBitsMsb(const std::vector<uint64_t>& vals,
                                 uint8_t bw) {
  if (bw == 0 || vals.empty()) return {};
  const size_t total_bits = vals.size() * bw;
  std::vector<uint8_t> out((total_bits + 7U) / 8U, 0);
  for (size_t i = 0; i < vals.size(); ++i) {
    const uint64_t v = vals[i];
    for (uint8_t b = 0; b < bw; ++b) {
      const uint8_t src_bit = static_cast<uint8_t>(bw - 1U - b);
      if (((v >> src_bit) & 1ULL) != 0ULL) {
        const size_t pos = i * bw + b;
        out[pos >> 3U] |= static_cast<uint8_t>(1U << (7U - (pos & 7U)));
      }
    }
  }
  return out;
}

void ExpectValueBitExact(const Value& actual, const Value& expected) {
  ASSERT_EQ(actual.type, expected.type);
  ASSERT_EQ(actual.Collation(), expected.Collation());
  if (expected.IsNull()) {
    EXPECT_TRUE(actual.IsNull());
    return;
  }
  if (expected.type == ValueType::kDouble) {
    EXPECT_EQ(std::bit_cast<uint64_t>(actual.AsDouble()),
              std::bit_cast<uint64_t>(expected.AsDouble()));
    return;
  }
  if (expected.type == ValueType::kNumeric) {
    const Numeric128 a = actual.AsNumeric();
    const Numeric128 e = expected.AsNumeric();
    EXPECT_EQ(a.Scale(), e.Scale());
    EXPECT_EQ(a.RawHi(), e.RawHi());
    EXPECT_EQ(a.RawLo(), e.RawLo());
    return;
  }
  if (expected.type == ValueType::kVarChar ||
      expected.type == ValueType::kBytes) {
    EXPECT_EQ(actual.RawBytesView(), expected.RawBytesView());
    return;
  }
  EXPECT_EQ(actual, expected);
}

TEST(TileViewTest, ArenaAlignmentTailPaddingAndOverflow) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 1024);

  ASSIGN_OR_ASSERT_FAIL(void*, empty_ptr, arena.AllocPadded(0));
  ASSIGN_OR_ASSERT_FAIL(const char*, odd, arena.StoreBytes("abc"));
  ASSIGN_OR_ASSERT_FAIL(int64_t*, ints, arena.AllocTypedPadded<int64_t>(13));
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, zeroed,
                        arena.AllocTypedPadded<uint8_t>(19, true));
  ASSIGN_OR_ASSERT_FAIL(StringSlice, short_s, arena.StoreSlice("hello"));
  const std::string long_text = "this-string-exceeds-twelve-inline-bytes";
  ASSIGN_OR_ASSERT_FAIL(StringSlice, long_s, arena.StoreSlice(long_text));
  ASSIGN_OR_ASSERT_FAIL(const char*, empty_bytes, arena.StoreBytes(""));
  const auto overflow =
      arena.AllocTypedPadded<int64_t>((SIZE_MAX / sizeof(int64_t)) + 1U);
  const auto pad_overflow = arena.AllocPadded(SIZE_MAX - 8U);

  EXPECT_EQ(empty_ptr, nullptr);
  EXPECT_EQ(std::string_view(odd, 3), "abc");
  ExpectAlignedAndZeroTail(ints, 13U * sizeof(int64_t));
  ExpectAlignedAndZeroTail(zeroed, 19U);
  for (size_t i = 0; i < 19U; ++i) {
    EXPECT_EQ(zeroed[i], 0U);
  }
  EXPECT_TRUE(short_s.IsInlined());
  EXPECT_TRUE(short_s.IsZeroPadded());
  EXPECT_EQ(short_s.View(), "hello");
  EXPECT_FALSE(long_s.IsInlined());
  EXPECT_EQ(long_s.View(), long_text);
  EXPECT_EQ(std::string_view(empty_bytes), "");
  EXPECT_EQ(overflow.GetStatus().GetCode(), StatusCode::kTooBigData);
  EXPECT_EQ(pad_overflow.GetStatus().GetCode(), StatusCode::kTooBigData);
}

TEST(TileViewTest, ArenaGrantDenialFallbackAndExternalBilling) {
  BudgetResetGuard guard(size_t{64} << 10);
  QueryMemoryCoordinator coord(&guard.budget);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(1024, 1024, 50));
  TileArena billed(&grant, TileArenaBilling::kGrantOrGlobal, 16384);
  TileArena external(&grant, TileArenaBilling::kExternallyAccounted, 1024);

  // 16 KiB initial slab exceeds the 1024 B grant; falls back to exact min_cap
  // (64 payload + 64 tail pad = 128 B).
  ASSIGN_OR_ASSERT_FAIL(void*, small, billed.AllocPadded(64));
  const auto denied = billed.AllocPadded(2048);
  ASSIGN_OR_ASSERT_FAIL(void*, ext_buf, external.AllocPadded(4096));

  ExpectAlignedAndZeroTail(small, 64);
  EXPECT_EQ(billed.ChargedBytes(), 128U);
  EXPECT_EQ(grant.UsedBytes(), 128U);
  EXPECT_EQ(denied.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(billed.ChargedBytes(), 128U);
  ExpectAlignedAndZeroTail(ext_buf, 4096);
  EXPECT_EQ(external.ChargedBytes(), 0U);
  EXPECT_EQ(external.Billing(), TileArenaBilling::kExternallyAccounted);
  EXPECT_EQ(grant.UsedBytes(), 128U);
}

TEST(TileViewTest, ArenaMarkRewindResetAndNonTrivialDtors) {
  BudgetResetGuard guard(size_t{2} << 20);
  QueryMemoryCoordinator coord(&guard.budget);
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      coord.AcquireGrant(size_t{1} << 20, size_t{1} << 20, 50));
  TileArena arena(&grant, TileArenaBilling::kGrantOrGlobal, 1024);
  ASSIGN_OR_ASSERT_FAIL(void*, first, arena.AllocPadded(64));
  ASSERT_NE(first, nullptr);
  const size_t base_charged = arena.ChargedBytes();
  const TileArena::Watermark wm = arena.Mark();

  ASSIGN_OR_ASSERT_FAIL(Value*, vals, arena.AllocValues(4));
  vals[0] = Value(std::string(128, 'x'));
  vals[1] =
      Value::Array({Value(int64_t{1}), Value(std::string(64, 'y'))}, "STRING");
  ASSIGN_OR_ASSERT_FAIL(ZoneMap*, zms, arena.AllocZoneMaps(2));
  zms[0].AddString(std::string(96, 'z'));
  ASSIGN_OR_ASSERT_FAIL(void*, big, arena.AllocPadded(4096));
  ASSERT_NE(big, nullptr);
  EXPECT_GT(arena.CapacityBytes(), base_charged);
  EXPECT_GT(arena.ChargedBytes(), base_charged);

  arena.Rewind(wm);

  EXPECT_EQ(arena.CapacityBytes(), 1024U);
  EXPECT_EQ(arena.ChargedBytes(), base_charged);
  EXPECT_EQ(grant.UsedBytes(), base_charged);
  EXPECT_EQ(arena.Mark(), wm);

  ASSIGN_OR_ASSERT_FAIL(void*, second, arena.AllocPadded(8192));
  ASSERT_NE(second, nullptr);
  arena.Reset();
  EXPECT_EQ(arena.UsedBytes(), 0U);
  // MB-6: Reset retains a single high-water slab (1024 + 8192+ rounded to
  // 16384 <= kMaxRetainedSlabBytes) rather than shrinking back to slabs_[0].
  EXPECT_EQ(arena.CapacityBytes(), 16384U);

  TileArena moved(std::move(arena));
  EXPECT_EQ(arena.CapacityBytes(), 0U);
  EXPECT_EQ(moved.ChargedBytes(), 16384U);
  moved.ReleaseAll();
  EXPECT_EQ(grant.UsedBytes(), 0U);

  // Oversized first slab (> 256 KiB) is dropped on Reset().
  ASSIGN_OR_ASSERT_FAIL(void*, huge, moved.AllocPadded(size_t{300} << 10));
  ASSERT_NE(huge, nullptr);
  moved.Reset();
  EXPECT_EQ(moved.CapacityBytes(), 0U);
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(TileViewTest, ArenaFreezeToPinAndLateDropAfterGrantDestroyed) {
  BudgetResetGuard guard(size_t{1} << 20);
  QueryMemoryCoordinator coord(&guard.budget);
  BufferPin late_pin;
  const int64_t* late_data = nullptr;

  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(65536, 65536, 50));
    TileArena arena(&grant, TileArenaBilling::kGrantOrGlobal, 1024);

    ASSIGN_OR_ASSERT_FAIL(BufferPin, empty_pin, arena.FreezeToPin());
    EXPECT_FALSE(static_cast<bool>(empty_pin));

    ASSIGN_OR_ASSERT_FAIL(int64_t*, buf, arena.AllocTypedPadded<int64_t>(4));
    buf[0] = 42;
    buf[3] = -99;
    ASSIGN_OR_ASSERT_FAIL(Value*, vals, arena.AllocValues(1));
    vals[0] = Value(std::string(80, 'p'));
    const size_t frozen_bytes = arena.ChargedBytes();
    ASSERT_GT(frozen_bytes, 0U);

    ASSIGN_OR_ASSERT_FAIL(BufferPin, pin1, arena.FreezeToPin());
    BufferPin pin2 = pin1;
    arena.Reset();

    EXPECT_EQ(arena.CapacityBytes(), 0U);
    EXPECT_EQ(arena.ChargedBytes(), 0U);
    EXPECT_EQ(grant.UsedBytes(), frozen_bytes);
    EXPECT_EQ(buf[0], 42);
    EXPECT_EQ(buf[3], -99);
    EXPECT_EQ(vals[0].AsStringView(), std::string(80, 'p'));

    pin1.Reset();
    EXPECT_EQ(grant.UsedBytes(), frozen_bytes);
    pin2.Reset();
    EXPECT_EQ(grant.UsedBytes(), 0U);

    ASSIGN_OR_ASSERT_FAIL(int64_t*, buf2, arena.AllocTypedPadded<int64_t>(2));
    buf2[0] = 777;
    late_data = buf2;
    ASSIGN_OR_ASSERT_FAIL(BufferPin, lp, arena.FreezeToPin());
    late_pin = std::move(lp);
  }

  EXPECT_EQ(late_data[0], 777);
  late_pin.Reset();
  EXPECT_FALSE(static_cast<bool>(late_pin));
}

TEST(TileViewTest, ConstNullAndConstValueAllSizes) {
  for (uint32_t rows : std::array<uint32_t, 5>{0, 17, 64, 1024, 1100}) {
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 1024);

    ASSIGN_OR_ASSERT_FAIL(
        TileColumnView, col,
        TileColumnView::MakeConstNull(ValueType::kInt64,
                                      PhysType{.kind = PhysTypeKind::kI64},
                                      rows, arena, 7));

    EXPECT_TRUE(col.Valid()) << "rows=" << rows;
    EXPECT_EQ(col.encoding, TileEncoding::kConst);
    EXPECT_TRUE(col.const_is_null);
    EXPECT_EQ(col.data, nullptr);
    EXPECT_EQ(col.null_count, rows);
    EXPECT_EQ(col.null_bm == nullptr, rows == 0);
    EXPECT_EQ(col.repr.alias_set, 7U);
    if (rows == 0 || rows == kDefaultVectorSize) {
      EXPECT_EQ(arena.CapacityBytes(), 0U) << "rows=" << rows;
    }
    if (rows > 0) {
      ExpectAlignedAndZeroTail(col.null_bm,
                               TileNullWords(rows) * sizeof(uint64_t));
      EXPECT_TRUE(col.IsAllNull());
      EXPECT_TRUE(col.IsNullPhysical(0));
      EXPECT_TRUE(col.IsNullPhysical(rows - 1U));
      EXPECT_TRUE(col.ValueAtPhysical(rows - 1U).IsNull());
    }
  }

  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 4096);
  const std::vector<Value> samples = {
      Value{},
      Value(int64_t{-12345}),
      Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned(),
      Value(-0.0),
      Value(std::numeric_limits<double>::quiet_NaN()),
      Value::DateFromDays(-719162),
      Value::TimeFromNanos(123456789LL),
      Value::Timestamp(TimestampValue{-10, 500, 0}),
      Value::Datetime(TimestampValue{1700000000, 42, 0}),
      Value::Interval(IntervalValue{2, -3, 999}),
      Value::Numeric(Decimal64ToNumeric(12345, 2)),
      Value::Numeric(Numeric128::FromRaw(1, 5, 4)),
      Value::Numeric(Numeric128::FromRaw(0, 123456789ULL, 12)),
      Value(std::string("short")),
      Value(std::string("long-collated-string-value"))
          .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive)),
      Value::Bytes(std::string("\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09"
                               "\x0a\x0b\x0c\x0d",
                               14)),
      Value(std::string("{\"a\":1}")).WithJson(),
      Value::VectorFromPayload(std::string(16, '\x2a')),
      Value::Array({Value(int64_t{10}), Value{}}, "INT64"),
      Value::Struct({{"k", Value(std::string("v"))}}),
  };

  for (const Value& v : samples) {
    ASSIGN_OR_ASSERT_FAIL(TileColumnView, col,
                          TileColumnView::MakeConstValue(v, 5, arena));
    ASSERT_TRUE(col.Valid());
    EXPECT_EQ(col.null_bm == nullptr, col.null_count == 0);
    ExpectValueBitExact(col.ValueAtPhysical(0), v);
    ExpectValueBitExact(col.ValueAtPhysical(4), v);
  }
}

TEST(TileViewTest, RleEncodingWithAndWithoutNullRuns) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 4096);
  const std::array<int64_t, 3> run_vals = {10, 20, 30};
  const std::array<uint32_t, 3> run_ends = {10, 80, 100};
  const uint64_t zero_run_nulls = 0;
  const uint64_t mid_run_null = 0b010ULL;
  const uint64_t all_run_null = 0b111ULL;
  const PhysType i64{.kind = PhysTypeKind::kI64};

  const TileColumnView no_null =
      MakeTestRle(ValueType::kInt64, i64, run_vals.data(), run_ends.data(),
                  &zero_run_nulls, 3, 100, 11, arena);
  const TileColumnView with_null =
      MakeTestRle(ValueType::kInt64, i64, run_vals.data(), run_ends.data(),
                  &mid_run_null, 3, 100, 12, arena);
  const TileColumnView all_null =
      MakeTestRle(ValueType::kInt64, i64, nullptr, run_ends.data(),
                  &all_run_null, 3, 100, 13, arena);
  const TileColumnView empty_rle = MakeTestRle(
      ValueType::kInt64, i64, nullptr, nullptr, nullptr, 0, 0, 14, arena);
  const std::array<uint32_t, 2> bad_ends = {50, 50};
  const TileColumnView bad =
      MakeTestRle(ValueType::kInt64, i64, run_vals.data(), bad_ends.data(),
                  nullptr, 2, 100, 15, arena);

  EXPECT_TRUE(no_null.Valid());
  EXPECT_EQ(no_null.null_bm, nullptr);
  EXPECT_EQ(no_null.meta.rle.run_null_bm, nullptr);
  EXPECT_EQ(no_null.null_count, 0U);
  EXPECT_EQ(no_null.ValueAtPhysical(9).AsInt64(), 10);
  EXPECT_EQ(no_null.ValueAtPhysical(10).AsInt64(), 20);
  EXPECT_EQ(no_null.ValueAtPhysical(99).AsInt64(), 30);

  EXPECT_TRUE(with_null.Valid());
  EXPECT_EQ(with_null.null_count, 70U);
  EXPECT_FALSE(with_null.IsNullPhysical(9));
  EXPECT_TRUE(with_null.IsNullPhysical(10));
  EXPECT_TRUE(with_null.IsNullPhysical(63));
  EXPECT_TRUE(with_null.IsNullPhysical(64));
  EXPECT_TRUE(with_null.IsNullPhysical(79));
  EXPECT_FALSE(with_null.IsNullPhysical(80));
  EXPECT_EQ(with_null.ValueAtPhysical(80).AsInt64(), 30);

  EXPECT_TRUE(all_null.Valid());
  EXPECT_TRUE(all_null.IsAllNull());
  EXPECT_TRUE(empty_rle.Valid());
  EXPECT_FALSE(bad.Valid());
}

TEST(TileViewTest, ForBpEncodingLeAndMsbFirst) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 4096);
  const std::vector<uint64_t> deltas5 = {0, 1, 31, 17, 5, 29, 3, 12};
  const std::vector<uint64_t> deltas64 = {0ULL, UINT64_MAX,
                                          0x0123456789ABCDEFULL, 1ULL << 63};

  for (bool msb : {false, true}) {
    const auto packed5 = msb ? PackBitsMsb(deltas5, 5) : PackBitsLe(deltas5, 5);
    TileColumnView c5;
    c5.data = packed5.data();
    c5.phys_rows = 5;
    c5.logical_type = ValueType::kInt64;
    c5.phys_type = PhysType{.kind = PhysTypeKind::kI64};
    c5.encoding = TileEncoding::kForBp;
    c5.meta.for_bp = TileForBpMeta{
        .base = -100,
        .first_row = 2,
        .packed_bytes = static_cast<uint32_t>(packed5.size()),
        .bit_width = 5,
        .msb_first = msb,
    };

    ASSERT_TRUE(c5.Valid());
    for (uint32_t i = 0; i < 5; ++i) {
      EXPECT_EQ(c5.ForBpValueAt(i), -100 + static_cast<int64_t>(deltas5[i + 2]))
          << "msb=" << msb << " i=" << i;
    }

    const auto packed64 =
        msb ? PackBitsMsb(deltas64, 64) : PackBitsLe(deltas64, 64);
    TileColumnView c64;
    c64.data = packed64.data();
    c64.phys_rows = 4;
    c64.logical_type = ValueType::kInt64;
    c64.phys_type = PhysType{.kind = PhysTypeKind::kI64};
    c64.encoding = TileEncoding::kForBp;
    c64.meta.for_bp = TileForBpMeta{
        .base = INT64_MIN,
        .first_row = 0,
        .packed_bytes = static_cast<uint32_t>(packed64.size()),
        .bit_width = 64,
        .msb_first = msb,
    };

    ASSERT_TRUE(c64.Valid());
    EXPECT_EQ(c64.ForBpValueAt(0), INT64_MIN);
    EXPECT_EQ(c64.ForBpValueAt(1), INT64_MAX);
    EXPECT_EQ(c64.ForBpValueAt(3), 0);

    ASSIGN_OR_ASSERT_FAIL(TileColumnView, flat,
                          TileView::FlattenColumn(c5, nullptr, 5, arena));
    ASSERT_TRUE(flat.Valid());
    EXPECT_EQ(flat.encoding, TileEncoding::kFlat);
    EXPECT_EQ(flat.ValueAtPhysical(0).AsInt64(), -69);

    c5.meta.for_bp.packed_bytes = 1;
    EXPECT_FALSE(c5.Valid());
    c5.meta.for_bp.packed_bytes = UINT32_MAX;
    c5.meta.for_bp.first_row = UINT32_MAX;
    c5.meta.for_bp.bit_width = 64;
    EXPECT_FALSE(c5.Valid());
  }

  TileColumnView c0;
  c0.phys_rows = 3;
  c0.logical_type = ValueType::kNumeric;
  c0.phys_type = PhysType{.kind = PhysTypeKind::kDec64, .scale = 2};
  c0.encoding = TileEncoding::kForBp;
  c0.meta.for_bp = TileForBpMeta{.base = 4250, .bit_width = 0};
  ASSERT_TRUE(c0.Valid());
  ExpectValueBitExact(c0.ValueAtPhysical(2),
                      Value::Numeric(Decimal64ToNumeric(4250, 2)));
}

TEST(TileViewTest, DictEncodingU8U16U32AndValidation) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 4096);
  const std::array<int64_t, 3> dict = {100, 200, 300};
  const std::array<uint8_t, 4> codes8 = {2, 0, 1, 2};
  const std::array<uint16_t, 4> codes16 = {2, 0, 1, 2};
  const std::array<uint32_t, 4> codes32 = {2, 0, 1, 2};
  const uint64_t null_bm = 0b0010ULL;

  auto check = [&](const void* codes, uint8_t cb) {
    TileColumnView col;
    col.data = codes;
    col.null_bm = &null_bm;
    col.phys_rows = 4;
    col.null_count = 1;
    col.logical_type = ValueType::kInt64;
    col.phys_type = PhysType{.kind = PhysTypeKind::kI64};
    col.encoding = TileEncoding::kDict;
    col.meta.dict = TileDictMeta{
        .values = dict.data(),
        .dict_size = 3,
        .code_bytes = cb,
        .ordered = true,
        .dict_id = 1,
        .gen = 1,
    };

    ASSERT_TRUE(col.Valid());
    EXPECT_EQ(col.ValueAtPhysical(0).AsInt64(), 300);
    EXPECT_TRUE(col.ValueAtPhysical(1).IsNull());
    EXPECT_EQ(col.ValueAtPhysical(2).AsInt64(), 200);
    ASSIGN_OR_ASSERT_FAIL(TileColumnView, flat,
                          TileView::FlattenColumn(col, nullptr, 4, arena));
    ASSERT_TRUE(flat.Valid());
    EXPECT_EQ(flat.null_count, 1U);
    EXPECT_EQ(flat.ValueAtPhysical(3).AsInt64(), 300);
  };

  check(codes8.data(), 1);
  check(codes16.data(), 2);
  check(codes32.data(), 4);

  const std::array<uint8_t, 2> bad_codes = {0, 3};
  TileColumnView bad;
  bad.data = bad_codes.data();
  bad.phys_rows = 2;
  bad.logical_type = ValueType::kInt64;
  bad.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  bad.encoding = TileEncoding::kDict;
  bad.meta.dict =
      TileDictMeta{.values = dict.data(), .dict_size = 3, .code_bytes = 1};
  EXPECT_FALSE(bad.Valid());
}

TEST(TileViewTest, RowRefEncodingU32U64AndRejectedAtBoundary) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 4096);
  const std::array<uint32_t, 2> refs32 = {7, 99};
  const std::array<uint64_t, 2> refs64 = {1ULL << 40, 5};

  TileColumnView c32;
  c32.data = refs32.data();
  c32.phys_rows = 2;
  c32.phys_type = {.kind = PhysTypeKind::kRowRef,
                   .is_unsigned = true,
                   .byte_width = 4,
                   .aux = 3};
  c32.encoding = TileEncoding::kRowRef;
  c32.meta.row_ref = TileRowRefMeta{.owner_id = 3, .ref_bytes = 4};

  TileColumnView c64;
  c64.data = refs64.data();
  c64.phys_rows = 2;
  c64.phys_type = {.kind = PhysTypeKind::kRowRef,
                   .is_unsigned = true,
                   .byte_width = 8,
                   .aux = 4};
  c64.encoding = TileEncoding::kRowRef;
  c64.meta.row_ref = TileRowRefMeta{.owner_id = 4, .ref_bytes = 8};

  TileView tile;
  tile.SetColumns(2, {c32, c64});
  DataChunk out;

  EXPECT_TRUE(tile.Valid());
  EXPECT_EQ(static_cast<const uint32_t*>(c32.data)[1], 99U);
  EXPECT_EQ(static_cast<const uint64_t*>(c64.data)[0], 1ULL << 40);
  EXPECT_EQ(
      TileView::FlattenColumn(c32, nullptr, 2, arena).GetStatus().GetCode(),
      StatusCode::kInvalidArgument);
  EXPECT_EQ(MaterializeTileToDataChunk(tile, &out).GetCode(),
            StatusCode::kInvalidArgument);
}

TEST(TileViewTest, ColumnWriterCommitShortTailPadScrubAndAbort) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 4096);
  const TileArena::Watermark before = arena.Mark();

  ASSIGN_OR_ASSERT_FAIL(TileColumnWriter, aborted,
                        TileColumnWriter::BeginFlat(
                            arena, ValueType::kInt64,
                            PhysType{.kind = PhysTypeKind::kI64}, 64, true));
  aborted.Abort();
  aborted.Abort();
  EXPECT_FALSE(aborted.Active());
  EXPECT_EQ(arena.Mark(), before);

  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, sw,
      TileColumnWriter::BeginFlat(arena, ValueType::kVarChar,
                                  PhysType{.kind = PhysTypeKind::kSlice16}, 16,
                                  true, {.zero_null_bitmap = false}));
  std::memset(sw.Data(), 0xAA, 16U * sizeof(StringSlice));
  sw.DataAs<StringSlice>()[0] = StringSlice::MakeInline("ok");
  sw.DataAs<StringSlice>()[2] = StringSlice::MakeInline("hi");
  // Set row 1 NULL plus dirty trailing bits >= 3.
  sw.NullBitmap()[0] = 0b1111'1010ULL;

  const TileColumnView col = sw.Commit(3);

  ASSERT_TRUE(col.Valid());
  EXPECT_GE(col.repr.alignment, kTileAlignBytes);
  EXPECT_GE(col.repr.tail_padding_bytes, kTileTailPadBytes);
  EXPECT_EQ(col.null_count, 1U);
  EXPECT_EQ(col.null_bm[0], 0b010ULL);
  const auto* slices = col.As<StringSlice>();
  EXPECT_TRUE(slices[1].IsZeroPadded());
  EXPECT_EQ(slices[1].length, 0U);
  ExpectAlignedAndZeroTail(col.data, 3U * sizeof(StringSlice));
  ExpectAlignedAndZeroTail(col.null_bm, sizeof(uint64_t));

  // All-zero null bitmap collapses to nullptr.
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, iw,
      TileColumnWriter::BeginFlat(arena, ValueType::kInt64,
                                  PhysType{.kind = PhysTypeKind::kI64}, 4, true,
                                  {.zero_null_bitmap = true}));
  iw.DataAs<int64_t>()[0] = 5;
  iw.NullBitmap()[0] = 0b1000ULL;  // beyond actual_rows = 1
  const TileColumnView non_null = iw.Commit(1);
  EXPECT_TRUE(non_null.Valid());
  EXPECT_EQ(non_null.null_bm, nullptr);
  EXPECT_EQ(non_null.null_count, 0U);
}

TEST(TileViewTest, ZeroColumnTileSliceProjectAndSelection) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 4096);
  TileView zero_col;
  zero_col.SetColumns(7, {});
  DataChunk dc;

  ASSERT_TRUE(zero_col.Valid());
  EXPECT_EQ(zero_col.ColumnCount(), 0U);
  EXPECT_EQ(zero_col.Size(), 7U);
  ASSERT_EQ(MaterializeTileToDataChunk(zero_col, &dc), Status::kSuccess);
  EXPECT_EQ(dc.ColumnCount(), 0U);
  EXPECT_EQ(dc.Size(), 7U);
  TileView zero_back;
  ASSERT_EQ(TileViewFromDataChunk(dc, arena, &zero_back), Status::kSuccess);
  EXPECT_EQ(zero_back.ColumnCount(), 0U);
  EXPECT_EQ(zero_back.Size(), 7U);

  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, c0,
      TileColumnView::MakeConstValue(Value(int64_t{1}), 5, arena));
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, c1,
      TileColumnView::MakeConstValue(Value(int64_t{2}), 5, arena));
  ZoneMap zm0;
  zm0.AddIntRange(1, 1, 5);
  ZoneMap zm_partial;
  zm_partial.AddIntRange(2, 2, 3);
  TileView tv;
  tv.SetColumns(5, {c0, c1});
  tv.SetZoneMaps({&zm0, &zm_partial});
  auto shared = std::make_shared<int>(9);
  tv.AddPin(BufferPin::Wrap(shared));
  tv.AddPin(BufferPin::Wrap(shared));

  EXPECT_EQ(tv.Pins().size(), 1U);
  EXPECT_EQ(tv.ZoneMapAt(0), &zm0);
  EXPECT_EQ(tv.ZoneMapAt(1), nullptr);

  const std::array<size_t, 2> order = {1, 0};
  tv.ProjectSlotsInPlace(order);
  EXPECT_EQ(tv.ValueAt(0, 0).AsInt64(), 2);
  EXPECT_EQ(tv.ZoneMapAt(1), &zm0);
  tv.SetColumn(1, c0);
  EXPECT_EQ(tv.ZoneMapAt(1), nullptr);

  ASSERT_EQ(tv.SliceInPlace(1, 3, arena), Status::kSuccess);
  EXPECT_EQ(tv.Size(), 3U);
  EXPECT_EQ(tv.MapRow(0), 1U);
  ASSERT_EQ(tv.SliceInPlace(1, 1, arena), Status::kSuccess);
  EXPECT_EQ(tv.Size(), 1U);
  EXPECT_EQ(tv.MapRow(0), 2U);
  EXPECT_EQ(tv.SliceInPlace(2, 1, arena).GetCode(),
            StatusCode::kInvalidArgument);
  ASSERT_EQ(tv.SliceInPlace(0, 0, arena), Status::kSuccess);
  EXPECT_TRUE(tv.HasSelection());
  EXPECT_EQ(tv.Size(), 0U);
  EXPECT_TRUE(tv.Valid());
}

TEST(TileViewTest, GatherIntoAndCompactIntoWithNullRowIndex) {
  TileArena src_arena(nullptr, TileArenaBilling::kExternallyAccounted, 4096);
  TileArena dst_arena(nullptr, TileArenaBilling::kExternallyAccounted, 4096);
  ASSIGN_OR_ASSERT_FAIL(TileColumnWriter, iw,
                        TileColumnWriter::BeginFlat(
                            src_arena, ValueType::kInt64,
                            PhysType{.kind = PhysTypeKind::kI64}, 4, false));
  for (int64_t i = 0; i < 4; ++i) iw.DataAs<int64_t>()[i] = (i + 1) * 10;
  TileColumnView ci = iw.Commit(4);

  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, sw,
      TileColumnWriter::BeginFlat(src_arena, ValueType::kVarChar,
                                  PhysType{.kind = PhysTypeKind::kSlice16}, 4,
                                  false));
  for (uint32_t i = 0; i < 4; ++i) {
    ASSIGN_OR_ASSERT_FAIL(
        StringSlice, s,
        src_arena.StoreSlice("payload-row-number-" + std::to_string(i)));
    sw.DataAs<StringSlice>()[i] = s;
  }
  TileColumnView cs = sw.Commit(4);

  ASSIGN_OR_ASSERT_FAIL(RowPosition*, pos,
                        src_arena.AllocTypedPadded<RowPosition>(4));
  for (uint32_t i = 0; i < 4; ++i) {
    pos[i] = RowPosition(100 + i, static_cast<slot_t>(i));
  }

  ASSIGN_OR_ASSERT_FAIL(BufferPin, src_pin, src_arena.FreezeToPin());
  const std::array<uint32_t, 2> inner_sel = {3, 1};
  TileView src;
  src.SetColumns(4, {ci, cs});
  src.SetPositions(pos);
  src.SetSelection(inner_sel.data(), 2);
  src.AddPin(src_pin);

  const std::array<uint32_t, 3> gather_rows = {1, kNullRowIndex, 0};
  const std::array<size_t, 1> slots = {1};
  TileView borrowed;
  TileView owned;
  ASSERT_EQ(TileView::GatherInto(src, gather_rows, dst_arena, &borrowed, slots,
                                 /*copy_strings=*/false),
            Status::kSuccess);
  ASSERT_EQ(TileView::GatherInto(src, gather_rows, dst_arena, &owned, {},
                                 /*copy_strings=*/true),
            Status::kSuccess);
  src.Reset();
  src_pin.Reset();

  ASSERT_TRUE(borrowed.Valid());
  EXPECT_EQ(borrowed.Pins().size(), 1U);
  EXPECT_EQ(borrowed.ColumnCount(), 1U);
  EXPECT_EQ(borrowed.ValueAt(0, 0).AsStringView(), "payload-row-number-1");
  EXPECT_TRUE(borrowed.IsNull(0, 1));
  EXPECT_EQ(borrowed.ValueAt(0, 2).AsStringView(), "payload-row-number-3");
  EXPECT_EQ(borrowed.PositionAt(0), RowPosition(101, 1));
  EXPECT_FALSE(borrowed.PositionAt(1).IsValid());
  EXPECT_EQ(borrowed.PositionAt(2), RowPosition(103, 3));

  borrowed.Reset();
  ASSERT_TRUE(owned.Valid());
  EXPECT_TRUE(owned.Pins().empty());
  EXPECT_EQ(owned.ValueAt(0, 0).AsInt64(), 20);
  EXPECT_TRUE(owned.IsNull(0, 1));
  EXPECT_EQ(owned.ValueAt(1, 2).AsStringView(), "payload-row-number-3");

  // Non-null kConst with kNullRowIndex in selection must emit NULL at that row.
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, cc,
      TileColumnView::MakeConstValue(Value(int64_t{99}), 2, dst_arena));
  const std::array<uint32_t, 3> null_sel = {0, kNullRowIndex, 1};
  TileView ctv;
  ctv.SetColumns(2, {cc});
  ctv.SetSelection(null_sel.data(), 3);
  DataChunk cdc;
  ASSERT_EQ(MaterializeTileToDataChunk(ctv, &cdc), Status::kSuccess);
  ASSERT_EQ(cdc.Size(), 3U);
  EXPECT_EQ(cdc.ColumnAt(0).ValueAt(0).AsInt64(), 99);
  EXPECT_TRUE(cdc.ColumnAt(0).IsNull(1));
  EXPECT_EQ(cdc.ColumnAt(0).ValueAt(2).AsInt64(), 99);
}

TEST(TileViewTest, DataChunkRoundTripAllTypesLossless) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 8192);
  TileView tile;
  std::vector<std::vector<Value>> expected_cols;
  Schema schema("t", {
                         Column("c_i64", ValueType::kInt64),
                         Column("c_u64", ValueType::kInt64),
                         Column("c_f64", ValueType::kDouble),
                         Column("c_date", ValueType::kDate),
                         Column("c_time", ValueType::kTime),
                         Column("c_ts", ValueType::kTimestamp),
                         Column("c_dt", ValueType::kDatetime),
                         Column("c_iv", ValueType::kInterval),
                         Column("c_d64", ValueType::kNumeric),
                         Column("c_d128", ValueType::kNumeric),
                         Column("c_dmix", ValueType::kNumeric),
                         Column("c_str", ValueType::kVarChar),
                         Column("c_ci", ValueType::kVarChar),
                         Column("c_bytes", ValueType::kBytes),
                         Column("c_dict", ValueType::kVarChar),
                         Column("c_json", ValueType::kVarChar),
                         Column("c_vec", ValueType::kBytes),
                         Column("c_arr", ValueType::kArray),
                         Column("c_struct", ValueType::kStruct),
                         Column("c_mixc", ValueType::kVarChar),
                         Column("c_het", ValueType::kInt64),
                         Column("c_const", ValueType::kVarChar),
                         Column("c_cnull", ValueType::kNull),
                     });

  {
    std::vector<ColumnVector> cols;
    auto push_vals = [&](ValueType vt, bool is_u, std::vector<Value> vs) {
      ColumnVector cv(vt, vs.size());
      if (is_u) cv.SetUnsigned(true);
      for (const Value& v : vs) cv.Append(v);
      cols.push_back(std::move(cv));
      expected_cols.push_back(std::move(vs));
    };

    push_vals(ValueType::kInt64, false,
              {Value(INT64_MIN), Value{}, Value(INT64_MAX)});
    push_vals(
        ValueType::kInt64, true,
        {Value(int64_t{0}).WithUnsigned(),
         Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned(), Value{}});
    push_vals(ValueType::kDouble, false,
              {Value(-0.0), Value(std::numeric_limits<double>::quiet_NaN()),
               Value(std::numeric_limits<double>::infinity())});
    push_vals(ValueType::kDate, false,
              {Value::DateFromDays(-719162), Value{}, Value::DateFromDays(0)});
    push_vals(ValueType::kTime, false,
              {Value::TimeFromNanos(0), Value::TimeFromNanos(kTimeMaxNanos),
               Value{}});
    push_vals(ValueType::kTimestamp, false,
              {Value::Timestamp(TimestampValue{-5, 123, 0}), Value{},
               Value::Timestamp(TimestampValue{1000, 999999999, 0})});
    push_vals(ValueType::kDatetime, false,
              {Value{}, Value::Datetime(TimestampValue{42, 7, 0}),
               Value::Datetime(TimestampValue{0, 0, 0})});
    push_vals(ValueType::kInterval, false,
              {Value::Interval(IntervalValue{1, 2, 3}), Value{},
               Value::Interval(IntervalValue{-4, 5, -6})});
    push_vals(ValueType::kNumeric, false,
              {Value::Numeric(Decimal64ToNumeric(1234, 2)), Value{},
               Value::Numeric(Decimal64ToNumeric(-99, 2))});
    push_vals(ValueType::kNumeric, false,
              {Value::Numeric(Numeric128::FromRaw(2, 7, 3)),
               Value::Numeric(Numeric128::FromRaw(-2, 9, 3)), Value{}});
    push_vals(ValueType::kNumeric, false,
              {Value::Numeric(Decimal64ToNumeric(10, 1)),
               Value::Numeric(Numeric128::FromRaw(0, 10, 12)), Value{}});
    push_vals(ValueType::kVarChar, false,
              {Value(std::string("tiny")), Value{},
               Value(std::string("a-much-longer-heap-allocated-string"))});
    const auto ci_tag = static_cast<uint8_t>(Collation::kCaseInsensitive);
    push_vals(
        ValueType::kVarChar, false,
        {Value(std::string("AbC")).WithCollation(ci_tag), Value{},
         Value(std::string("LongCaseInsensitive")).WithCollation(ci_tag)});
    push_vals(ValueType::kBytes, false,
              {Value::Bytes(std::string("\x00\xff", 2)),
               Value::Bytes(std::string(20, '\x7f')), Value{}});

    auto dict = std::make_shared<const std::vector<std::string>>(
        std::vector<std::string>{"short", "dictionary-entry-longer-than-12B"});
    const std::array<uint8_t, 3> dcodes = {1, 0xFFU, 0};
    const std::array<uint8_t, 3> dnulls = {0, 1, 0};
    ColumnVector dcv(ValueType::kVarChar, 3);
    dcv.AppendDictCodeBatch(dict, dcodes.data(), dnulls.data(), 3);
    cols.push_back(std::move(dcv));
    expected_cols.push_back({Value(std::string((*dict)[1])), Value{},
                             Value(std::string((*dict)[0]))});

    push_vals(ValueType::kVarChar, false,
              {Value(std::string("{\"x\":true}")).WithJson(), Value{},
               Value(std::string("[1,2,3]")).WithJson()});
    push_vals(ValueType::kBytes, false,
              {Value::VectorFromPayload(std::string(8, '\x11')), Value{},
               Value::VectorFromPayload(std::string(16, '\x22'))});
    push_vals(ValueType::kArray, false,
              {Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64"),
               Value{}, Value::Array({}, "INT64")});
    push_vals(ValueType::kStruct, false,
              {Value::Struct({{"a", Value(int64_t{7})}}), Value{},
               Value::Struct({{"a", Value{}}})});
    push_vals(ValueType::kVarChar, false,
              {Value(std::string("bin"))
                   .WithCollation(static_cast<uint8_t>(Collation::kBinary)),
               Value(std::string("ci")).WithCollation(ci_tag), Value{}});
    push_vals(ValueType::kInt64, false,
              {Value(int64_t{5}), Value(std::string("oops-str")), Value{}});

    ColumnVector c_const;
    c_const.SetConstant(Value(std::string("constant-long-string-value")), 3);
    cols.push_back(std::move(c_const));
    expected_cols.push_back(std::vector<Value>(
        3, Value(std::string("constant-long-string-value"))));

    ColumnVector c_cnull;
    c_cnull.SetConstant(Value{}, 3);
    cols.push_back(std::move(c_cnull));
    expected_cols.push_back(std::vector<Value>(3, Value{}));

    DataChunk src;
    src.AdoptColumns(std::move(cols), 3, nullptr, /*populate_zone_maps=*/true);
    src.SetPositionAt(0, RowPosition(10, 0));
    src.SetPositionAt(1, RowPosition(10, 1));
    src.SetPositionAt(2, RowPosition(10, 2));

    ASSERT_EQ(TileViewFromDataChunk(src, arena, &tile), Status::kSuccess);
    EXPECT_EQ(tile.Col(14).encoding, TileEncoding::kDict);
    EXPECT_EQ(tile.Col(14).DictCodeAt(1), 0U);
    EXPECT_EQ(tile.Col(21).encoding, TileEncoding::kConst);
    EXPECT_EQ(tile.Col(22).encoding, TileEncoding::kConst);
    EXPECT_NE(tile.ZoneMapAt(0), nullptr);
    // `src` and `dict` are destroyed here; `tile` must remain fully valid.
  }

  ASSERT_TRUE(tile.Valid());
  DataChunk dst;
  ASSERT_EQ(MaterializeTileToDataChunk(tile, &dst, &schema,
                                       /*populate_zone_maps=*/true),
            Status::kSuccess);
  ASSERT_EQ(dst.ColumnCount(), expected_cols.size());
  ASSERT_EQ(dst.Size(), 3U);
  for (size_t c = 0; c < expected_cols.size(); ++c) {
    for (size_t r = 0; r < 3; ++r) {
      SCOPED_TRACE("col=" + std::to_string(c) + " row=" + std::to_string(r));
      ExpectValueBitExact(dst.ColumnAt(c).ValueAt(r), expected_cols[c][r]);
    }
  }
  EXPECT_EQ(dst.PositionAt(0), RowPosition(10, 0));
  EXPECT_EQ(dst.PositionAt(2), RowPosition(10, 2));
  EXPECT_TRUE(dst.ZoneMapAt(0).Initialized());

  // Verify named schema preservation on a homogeneous chunk + selection modes.
  Schema named("s", {Column("alpha", ValueType::kInt64),
                     Column("beta", ValueType::kVarChar)});
  Schema wrong_names("s", {Column("gamma", ValueType::kInt64),
                           Column("beta", ValueType::kVarChar)});
  DataChunk small(named, 3);
  small.Append(Row{Value(int64_t{1}), Value(std::string("one-long-string-1"))});
  small.Append(Row{Value(int64_t{2}), Value(std::string("two-long-string-2"))});
  small.Append(Row{Value(int64_t{3}), Value(std::string("three-long-str-3"))});
  const std::array<uint32_t, 2> sel = {2, 0};
  small.SetSelection(sel);

  TileView compacted;
  TileFromChunkOptions opts;
  opts.preserve_selection = false;
  ASSERT_EQ(TileViewFromDataChunk(small, arena, &compacted, opts),
            Status::kSuccess);
  EXPECT_FALSE(compacted.HasSelection());
  EXPECT_EQ(compacted.Size(), 2U);

  DataChunk named_out;
  ASSERT_EQ(MaterializeTileToDataChunk(compacted, &named_out, &named),
            Status::kSuccess);
  EXPECT_TRUE(named_out.HasNamedLayout(named));
  EXPECT_FALSE(named_out.HasNamedLayout(wrong_names));
  EXPECT_EQ(named_out.ColumnAt(0).ValueAt(0).AsInt64(), 3);
  EXPECT_EQ(named_out.ColumnAt(1).ValueAt(1).AsStringView(),
            "one-long-string-1");

  // Empty selection on DataChunk must stay 0 rows (not revert to phys_rows).
  small.SetSelection({});
  TileView empty_sel;
  ASSERT_EQ(TileViewFromDataChunk(small, arena, &empty_sel), Status::kSuccess);
  EXPECT_TRUE(empty_sel.HasSelection());
  EXPECT_EQ(empty_sel.Size(), 0U);
  EXPECT_EQ(empty_sel.PhysicalSize(), 3U);
}

TEST(TileViewTest, TileViewFromDataChunkRewindsArenaOnGrantFailure) {
  BudgetResetGuard guard(size_t{64} << 10);
  QueryMemoryCoordinator coord(&guard.budget);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(512, 512, 50));
  TileArena arena(&grant, TileArenaBilling::kGrantOrGlobal, 256);
  DataChunk src(std::vector<ValueType>{ValueType::kInt64, ValueType::kInt64},
                32);
  for (int64_t i = 0; i < 32; ++i) {
    src.Append(Row{Value(i), Value(i * 2)});
  }
  const TileArena::Watermark wm = arena.Mark();
  TileView out;

  const Status s = TileViewFromDataChunk(src, arena, &out);

  EXPECT_EQ(s.GetCode(), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(arena.Mark(), wm);
  EXPECT_EQ(grant.UsedBytes(), 0U);
  EXPECT_EQ(out.ColumnCount(), 0U);
}

TEST(TileViewTest, ZoneMapNullRowIndexRleBitmapMismatchAndNarrowForBp) {
  TileArena arena;
  const PhysType i64{.kind = PhysTypeKind::kI64};

  // 1. ZoneMapAt must suppress NullCount()==0 when selection has kNullRowIndex.
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, c0,
      TileColumnView::MakeConstValue(Value(int64_t{5}), 4, arena));
  ZoneMap zm_nn;
  zm_nn.AddIntRange(5, 5, 4);
  ZoneMap zm_nullable;
  zm_nullable.AddIntRange(5, 5, 3);
  zm_nullable.AddNull();
  TileView tv;
  tv.SetColumns(4, {c0, c0});
  tv.SetZoneMaps({&zm_nn, &zm_nullable});
  const std::array<uint32_t, 2> sel_ok = {0, 3};
  const std::array<uint32_t, 2> sel_null_ext = {1, kNullRowIndex};

  tv.SetSelection(sel_ok.data(), static_cast<uint32_t>(sel_ok.size()));
  EXPECT_EQ(tv.ZoneMapAt(0), &zm_nn);
  EXPECT_EQ(tv.ZoneMapAt(1), &zm_nullable);
  tv.SetSelection(sel_null_ext.data(),
                  static_cast<uint32_t>(sel_null_ext.size()));
  EXPECT_EQ(tv.ZoneMapAt(0), nullptr);
  EXPECT_EQ(tv.ZoneMapAt(1), &zm_nullable);
  tv.ClearSelection();
  EXPECT_EQ(tv.ZoneMapAt(0), &zm_nn);

  // 2. kRle Valid() rejects null_bm with matching popcount but wrong positions
  // (both single-word and cross-word null runs).
  alignas(64) const std::array<int64_t, 2> rv2 = {10, 20};
  const std::array<uint32_t, 2> re2 = {2, 4};
  const uint64_t rn2 = 0b01ULL;  // run 0 [0, 2) is NULL
  TileColumnView rle_small = MakeTestRle(ValueType::kInt64, i64, rv2.data(),
                                         re2.data(), &rn2, 2, 4, 21, arena);
  ASSERT_TRUE(rle_small.Valid());
  alignas(64) const uint64_t swapped_bm = 0b1100ULL;
  rle_small.null_bm = &swapped_bm;
  EXPECT_FALSE(rle_small.Valid());

  alignas(64) const std::array<int64_t, 3> rv3 = {1, 2, 3};
  const std::array<uint32_t, 3> re3 = {60, 130, 140};
  const uint64_t rn3 = 0b010ULL;  // run 1 [60, 130) spans 3 uint64_t words
  TileColumnView rle_wide = MakeTestRle(ValueType::kInt64, i64, rv3.data(),
                                        re3.data(), &rn3, 3, 140, 22, arena);
  ASSERT_TRUE(rle_wide.Valid());
  alignas(64) std::array<uint64_t, 3> wide_bm = {
      rle_wide.null_bm[0], rle_wide.null_bm[1], rle_wide.null_bm[2]};
  // Move one NULL bit from inside the middle word (row 70) to row 0.
  wide_bm[1] &= ~(uint64_t{1} << 6U);
  wide_bm[0] |= uint64_t{1};
  rle_wide.null_bm = wide_bm.data();
  EXPECT_FALSE(rle_wide.Valid());

  // 3. kForBp caps bit_width <= ElementBytes() * 8 and narrows base + delta
  // consistently with FlattenColumn (including bw == 0 and signed/unsigned).
  alignas(64) const std::array<uint8_t, 8> packed = {100, 0, 0, 0, 0, 0, 0, 0};
  for (const auto [kind, bad_bw] :
       std::array<std::pair<PhysTypeKind, uint8_t>, 3>{
           {{PhysTypeKind::kI8, 9},
            {PhysTypeKind::kI16, 17},
            {PhysTypeKind::kI32, 33}}}) {
    TileColumnView bad;
    bad.data = packed.data();
    bad.phys_rows = 1;
    bad.logical_type = ValueType::kInt64;
    bad.phys_type = PhysType{.kind = kind};
    bad.encoding = TileEncoding::kForBp;
    bad.meta.for_bp = TileForBpMeta{
        .base = 0, .first_row = 0, .packed_bytes = 8, .bit_width = bad_bw};
    EXPECT_FALSE(bad.Valid()) << static_cast<int>(bad_bw);
  }

  for (const bool is_unsigned : {false, true}) {
    TileColumnView c8;
    c8.data = packed.data();
    c8.phys_rows = 1;
    c8.logical_type = ValueType::kInt64;
    c8.phys_type =
        PhysType{.kind = PhysTypeKind::kI8, .is_unsigned = is_unsigned};
    c8.encoding = TileEncoding::kForBp;
    c8.meta.for_bp = TileForBpMeta{
        .base = 100, .first_row = 0, .packed_bytes = 8, .bit_width = 8};
    ASSERT_TRUE(c8.Valid());
    const int64_t want = is_unsigned ? 200 : -56;
    EXPECT_EQ(c8.ForBpValueAt(0), want);
    ASSIGN_OR_ASSERT_FAIL(TileColumnView, flat8,
                          TileView::FlattenColumn(c8, nullptr, 1, arena));
    EXPECT_EQ(c8.ValueAtPhysical(0), flat8.ValueAtPhysical(0));

    c8.meta.for_bp = TileForBpMeta{
        .base = 200, .first_row = 0, .packed_bytes = 0, .bit_width = 0};
    c8.data = nullptr;
    ASSERT_TRUE(c8.Valid());
    EXPECT_EQ(c8.ForBpValueAt(0), want);
  }

  TileColumnView c16;
  c16.data = packed.data();
  c16.phys_rows = 1;
  c16.logical_type = ValueType::kInt64;
  c16.phys_type = PhysType{.kind = PhysTypeKind::kI16};
  c16.encoding = TileEncoding::kForBp;
  c16.meta.for_bp = TileForBpMeta{
      .base = 32700, .first_row = 0, .packed_bytes = 8, .bit_width = 8};
  ASSERT_TRUE(c16.Valid());
  EXPECT_EQ(c16.ForBpValueAt(0), -32736);
  ASSIGN_OR_ASSERT_FAIL(TileColumnView, flat16,
                        TileView::FlattenColumn(c16, nullptr, 1, arena));
  EXPECT_EQ(c16.ValueAtPhysical(0), flat16.ValueAtPhysical(0));

  // 4. kRowRef Valid() checks phys_type (byte_width, aux) against meta.row_ref.
  const uint32_t ref_val = 7;
  TileColumnView rr;
  rr.data = &ref_val;
  rr.phys_rows = 1;
  rr.phys_type = {.kind = PhysTypeKind::kRowRef,
                  .is_unsigned = true,
                  .byte_width = 4,
                  .aux = 9};
  rr.encoding = TileEncoding::kRowRef;
  rr.meta.row_ref = TileRowRefMeta{.owner_id = 9, .ref_bytes = 4};
  EXPECT_TRUE(rr.Valid());
  rr.meta.row_ref.owner_id = 10;
  EXPECT_FALSE(rr.Valid());
  rr.meta.row_ref = TileRowRefMeta{.owner_id = 9, .ref_bytes = 8};
  EXPECT_FALSE(rr.Valid());
}

TEST(TileViewTest, DictNullCodesNormalizedToZero) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  auto dict = std::make_shared<const std::vector<std::string>>(
      std::vector<std::string>{"only-entry"});
  const std::array<uint8_t, 3> codes = {0xFFU, 0, 0xFFU};
  const std::array<uint8_t, 3> nulls = {1, 0, 1};
  ColumnVector cv(ValueType::kVarChar, 3);
  cv.AppendDictCodeBatch(dict, codes.data(), nulls.data(), 3);
  DataChunk chunk;
  std::vector<ColumnVector> cols;
  cols.push_back(std::move(cv));
  chunk.AdoptColumns(std::move(cols), 3, nullptr);

  TileView tile;
  ASSERT_EQ(TileViewFromDataChunk(chunk, arena, &tile), Status::kSuccess);

  ASSERT_TRUE(tile.Valid());
  ASSERT_EQ(tile.ColumnCount(), 1U);
  const TileColumnView& col = tile.Col(0);
  EXPECT_EQ(col.encoding, TileEncoding::kDict);
  EXPECT_EQ(col.null_count, 2U);
  EXPECT_EQ(col.DictCodeAt(0), 0U);
  EXPECT_EQ(col.DictCodeAt(1), 0U);
  EXPECT_EQ(col.DictCodeAt(2), 0U);
  EXPECT_TRUE(col.IsNullPhysical(0));
  EXPECT_FALSE(col.IsNullPhysical(1));
  EXPECT_TRUE(col.IsNullPhysical(2));
  EXPECT_EQ(col.ValueAtPhysical(1).AsStringView(), "only-entry");

  // All-NULL dict batch with sentinel 0xFF codes also normalizes cleanly.
  const std::array<uint8_t, 3> all_bad_codes = {0xFFU, 0xFFU, 0xFFU};
  const std::array<uint8_t, 3> all_nulls = {1, 1, 1};
  ColumnVector all_null_cv(ValueType::kVarChar, 3);
  all_null_cv.AppendDictCodeBatch(dict, all_bad_codes.data(), all_nulls.data(),
                                  3);
  DataChunk all_null_chunk;
  std::vector<ColumnVector> all_null_cols;
  all_null_cols.push_back(std::move(all_null_cv));
  all_null_chunk.AdoptColumns(std::move(all_null_cols), 3, nullptr);

  TileView all_null_tile;
  ASSERT_EQ(TileViewFromDataChunk(all_null_chunk, arena, &all_null_tile),
            Status::kSuccess);

  ASSERT_TRUE(all_null_tile.Valid());
  ASSERT_EQ(all_null_tile.ColumnCount(), 1U);
  const TileColumnView& acol = all_null_tile.Col(0);
  EXPECT_EQ(acol.null_count, 3U);
  for (uint32_t r = 0; r < 3; ++r) {
    EXPECT_TRUE(acol.IsNullPhysical(r));
    if (acol.encoding == TileEncoding::kDict) {
      EXPECT_EQ(acol.DictCodeAt(r), 0U);
    }
  }
}

TEST(TileViewTest, DictMetadataPropagatesAcrossChunkAndTileView) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  auto dict = std::make_shared<const std::vector<std::string>>(
      std::vector<std::string>{"alpha", "beta", "gamma"});
  const std::array<uint8_t, 3> codes = {0, 1, 2};
  const uint64_t expected_id = NextTileDictId();
  constexpr uint64_t kExpectedGen = 7;

  ColumnVector cv(ValueType::kVarChar, 3);
  cv.AppendDictCodeBatch(dict, codes.data(), nullptr, 3, nullptr, expected_id,
                         kExpectedGen, /*dict_ordered=*/true);
  DataChunk cv_chunk;
  const UnifiedVectorFormat cv_uvf = cv.ToUnifiedFormat(&cv_chunk);
  EXPECT_EQ(cv_uvf.dict_id, expected_id);
  EXPECT_EQ(cv_uvf.dict_gen, kExpectedGen);
  EXPECT_TRUE(cv_uvf.dict_ordered);

  ColumnVector copy_cv(ValueType::kVarChar, 3);
  copy_cv.AppendSlice(cv, 0, 3);
  DataChunk copy_chunk;
  const UnifiedVectorFormat copy_uvf = copy_cv.ToUnifiedFormat(&copy_chunk);
  EXPECT_EQ(copy_uvf.dict_id, expected_id);
  EXPECT_EQ(copy_uvf.dict_gen, kExpectedGen);
  EXPECT_TRUE(copy_uvf.dict_ordered);

  DataChunk chunk;
  std::vector<ColumnVector> cols;
  cols.push_back(std::move(copy_cv));
  chunk.AdoptColumns(std::move(cols), 3, nullptr);
  const UnifiedVectorFormat uvf = chunk.ColumnAt(0).ToUnifiedFormat(&chunk);
  EXPECT_EQ(uvf.dict_id, expected_id);
  EXPECT_EQ(uvf.dict_gen, kExpectedGen);
  EXPECT_TRUE(uvf.dict_ordered);

  TileView tile;
  ASSERT_EQ(TileViewFromDataChunk(chunk, arena, &tile), Status::kSuccess);
  ASSERT_EQ(tile.ColumnCount(), 1U);
  const TileColumnView& col = tile.Col(0);
  EXPECT_EQ(col.encoding, TileEncoding::kDict);
  EXPECT_EQ(col.meta.dict.dict_id, expected_id);
  EXPECT_EQ(col.meta.dict.gen, kExpectedGen);
  EXPECT_TRUE(col.meta.dict.ordered);

  ColumnVector direct_cv(ValueType::kVarChar, 3);
  direct_cv.AppendDictCodeBatch(dict, codes.data(), nullptr, 3, nullptr,
                                expected_id, kExpectedGen,
                                /*dict_ordered=*/true);
  direct_cv.Reset();
  {
    auto dw = direct_cv.BeginDirectWrite(ValueType::kVarChar, 3);
    (void)dw;
    direct_cv.CommitDirectWrite(0, false);
  }
  DataChunk direct_chunk;
  const UnifiedVectorFormat direct_uvf =
      direct_cv.ToUnifiedFormat(&direct_chunk);
  EXPECT_EQ(direct_uvf.dict_id, 0U);
  EXPECT_EQ(direct_uvf.dict_gen, 0U);
  EXPECT_FALSE(direct_uvf.dict_ordered);

  ColumnVector ci_cv(ValueType::kVarChar, 3);
  ASSERT_TRUE(ci_cv.RebindEmptyType(ValueType::kVarChar, false,
                                    Collation::kCaseInsensitive));
  DataChunk ci_chunk;
  const UnifiedVectorFormat ci_uvf = ci_cv.ToUnifiedFormat(&ci_chunk);
  EXPECT_EQ(ci_uvf.dict_id, 0U);
  EXPECT_EQ(ci_uvf.dict_gen, 0U);
  EXPECT_FALSE(ci_uvf.dict_ordered);
  ci_cv.Reset();
  EXPECT_EQ(ci_cv.ToUnifiedFormat(&ci_chunk).dict_id, 0U);
}

TEST(TileViewTest, GatherAndCompactPreserveDictAndPins) {
  auto make_dict_col = [&](TileArena& arena, uint8_t code_bytes,
                           uint64_t dict_id, uint64_t gen,
                           bool ordered) -> TileColumnView {
    const std::array<std::string, 3> strs = {"long_dictionary_alpha_0001",
                                             "long_dictionary_beta_0002",
                                             "long_dictionary_gamma_0003"};
    auto slices = arena.AllocTypedPadded<StringSlice>(3, false).Value();
    for (uint32_t i = 0; i < 3; ++i) {
      slices[i] = arena.StoreSlice(strs[i]).Value();
    }
    void* raw_codes = arena.AllocPadded(4U * code_bytes, false).Value();
    const std::array<uint32_t, 4> codes = {0, 2, 0, 1};
    for (uint32_t i = 0; i < 4; ++i) {
      if (code_bytes == 1) {
        static_cast<uint8_t*>(raw_codes)[i] = static_cast<uint8_t>(codes[i]);
      } else if (code_bytes == 2) {
        static_cast<uint16_t*>(raw_codes)[i] = static_cast<uint16_t>(codes[i]);
      } else {
        static_cast<uint32_t*>(raw_codes)[i] = codes[i];
      }
    }
    uint64_t* bm = arena.AllocNullBitmap(4, true).Value();
    bm[0] |= (uint64_t{1} << 2U);

    TileColumnView cv;
    cv.logical_type = ValueType::kVarChar;
    cv.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
    cv.encoding = TileEncoding::kDict;
    cv.data = raw_codes;
    cv.null_bm = bm;
    cv.phys_rows = 4;
    cv.null_count = 1;
    cv.repr = ReprFacts{
        .alignment = static_cast<uint32_t>(kTileAlignBytes),
        .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
        .slice_zero_padded = true,
    };
    cv.meta.dict = TileDictMeta{
        .values = slices,
        .dict_size = 3,
        .code_bytes = code_bytes,
        .ordered = ordered,
        .dict_id = dict_id,
        .gen = gen,
    };
    return cv;
  };

  for (uint8_t cb : {uint8_t{1}, uint8_t{2}, uint8_t{4}}) {
    TileArena src_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    auto pin_token = std::make_shared<int>(42);
    const uint64_t id = NextTileDictId();
    TileView src;
    src.SetColumns(4, {make_dict_col(src_arena, cb, id, 3, true)});
    src.AddPin(BufferPin::Wrap(pin_token));

    const std::array<uint32_t, 4> rows = {3, 2, kNullRowIndex, 0};
    TileArena borrow_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView borrowed;
    ASSERT_EQ(TileView::GatherInto(src, rows, borrow_arena, &borrowed, {},
                                   /*copy_strings=*/false,
                                   /*preserve_dict=*/true),
              Status::kSuccess);
    EXPECT_EQ(borrowed.Col(0).encoding, TileEncoding::kDict);
    EXPECT_EQ(borrowed.Col(0).meta.dict.code_bytes, cb);
    EXPECT_EQ(borrowed.Col(0).meta.dict.dict_id, id);
    EXPECT_EQ(borrowed.Col(0).meta.dict.gen, 3U);
    EXPECT_TRUE(borrowed.Col(0).meta.dict.ordered);
    EXPECT_EQ(borrowed.Col(0).meta.dict.values, src.Col(0).meta.dict.values);
    EXPECT_EQ(borrowed.Pins().size(), 1U);
    EXPECT_EQ(borrowed.ValueAt(0, 0), Value("long_dictionary_beta_0002"));
    EXPECT_TRUE(borrowed.IsNull(0, 1));
    EXPECT_TRUE(borrowed.IsNull(0, 2));
    EXPECT_EQ(borrowed.ValueAt(0, 3), Value("long_dictionary_alpha_0001"));

    TileArena copy_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView copied;
    ASSERT_EQ(TileView::GatherInto(src, rows, copy_arena, &copied, {},
                                   /*copy_strings=*/true,
                                   /*preserve_dict=*/true),
              Status::kSuccess);
    src_arena.Reset();
    EXPECT_EQ(copied.Col(0).encoding, TileEncoding::kDict);
    EXPECT_EQ(copied.Col(0).meta.dict.code_bytes, cb);
    EXPECT_EQ(copied.Col(0).meta.dict.dict_id, id);
    EXPECT_TRUE(copied.Col(0).repr.slice_zero_padded);
    EXPECT_TRUE(copied.Pins().empty());
    EXPECT_EQ(copied.ValueAt(0, 0), Value("long_dictionary_beta_0002"));
    EXPECT_TRUE(copied.IsNull(0, 1));
    EXPECT_TRUE(copied.IsNull(0, 2));
    EXPECT_EQ(copied.ValueAt(0, 3), Value("long_dictionary_alpha_0001"));

    TileArena compact_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView src2;
    src2.SetColumns(4, {make_dict_col(src_arena, cb, id, 5, false)});
    const std::array<uint32_t, 2> sel = {1, 2};
    src2.SetSelection(sel.data(), 2);
    TileView compacted;
    ASSERT_EQ(src2.CompactInto(compact_arena, &compacted,
                               /*copy_strings=*/true, /*preserve_dict=*/true),
              Status::kSuccess);
    src_arena.Reset();
    EXPECT_EQ(compacted.Col(0).encoding, TileEncoding::kDict);
    EXPECT_EQ(compacted.Col(0).meta.dict.code_bytes, cb);
    EXPECT_EQ(compacted.ValueAt(0, 0), Value("long_dictionary_gamma_0003"));
    EXPECT_TRUE(compacted.IsNull(0, 1));
  }
}

TEST(TileViewTest, ForBpFastLanesAndStride) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, 65536);
  auto pack_fl = [](std::span<const uint64_t, fastlanes::kTileSize> deltas,
                    uint8_t bw) -> std::vector<uint8_t> {
    std::vector<uint8_t> buf(fastlanes::TileByteSize(bw), 0);
    if (bw == 64U) {
      for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
        const uint64_t le = htole64(deltas[i]);
        std::memcpy(buf.data() + (i * 8U), &le, sizeof(le));
      }
    } else {
      fastlanes::PackTile1024U64(deltas.data(), bw, buf.data());
    }
    return buf;
  };

  for (const uint8_t bw :
       {uint8_t{1}, uint8_t{5}, uint8_t{8}, uint8_t{12}, uint8_t{31},
        uint8_t{32}, uint8_t{33}, uint8_t{40}, uint8_t{63}, uint8_t{64}}) {
    const uint64_t mask =
        bw == 64U ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1ULL);
    std::array<uint64_t, fastlanes::kTileSize> deltas{};
    for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
      deltas[i] = ((uint64_t{i} * 0x9e3779b97f4a7c15ULL) ^ (i << 3)) & mask;
    }
    const auto buf = pack_fl(deltas, bw);
    const uint64_t stride = (bw <= 12U) ? 7ULL : 1ULL;
    const int64_t base = (bw == 64U) ? INT64_MIN : -250;
    const uint32_t first = 37;
    const uint32_t rows = 64;

    TileColumnView col;
    col.data = buf.data();
    col.phys_rows = rows;
    col.logical_type = ValueType::kInt64;
    col.phys_type = PhysType{.kind = PhysTypeKind::kI64};
    col.encoding = TileEncoding::kForBp;
    col.meta.for_bp = TileForBpMeta{
        .base = base,
        .first_row = first,
        .packed_bytes = static_cast<uint32_t>(buf.size()),
        .bit_width = bw,
        .fastlanes = true,
        .stride = stride,
    };

    ASSERT_TRUE(col.Valid()) << "bw=" << int(bw);
    for (uint32_t r = 0; r < rows; ++r) {
      const auto want = static_cast<int64_t>(static_cast<uint64_t>(base) +
                                             (deltas[first + r] * stride));
      EXPECT_EQ(col.ForBpValueAt(r), want) << "bw=" << int(bw) << " r=" << r;
    }

    if (bw == 12U) {
      ASSIGN_OR_ASSERT_FAIL(TileColumnView, flat,
                            TileView::FlattenColumn(col, nullptr, rows, arena));
      ASSERT_TRUE(flat.Valid());
      EXPECT_EQ(flat.encoding, TileEncoding::kFlat);
      for (uint32_t r = 0; r < rows; ++r) {
        const auto want = static_cast<int64_t>(static_cast<uint64_t>(base) +
                                               (deltas[first + r] * stride));
        EXPECT_EQ(flat.ValueAtPhysical(r).AsInt64(), want);
      }
    }
  }

  // Validation rejections for FastLanes / stride invariants.
  std::vector<uint8_t> tile8(fastlanes::TileByteSize(8), 0);
  TileColumnView bad;
  bad.data = tile8.data();
  bad.phys_rows = 16;
  bad.logical_type = ValueType::kInt64;
  bad.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  bad.encoding = TileEncoding::kForBp;
  bad.meta.for_bp = TileForBpMeta{
      .packed_bytes = static_cast<uint32_t>(tile8.size()),
      .bit_width = 8,
      .fastlanes = true,
  };
  ASSERT_TRUE(bad.Valid());

  auto check_bad = [&](auto mutate) {
    TileColumnView c = bad;
    mutate(c);
    EXPECT_FALSE(c.Valid());
  };
  check_bad([](TileColumnView& c) { c.meta.for_bp.msb_first = true; });
  check_bad([](TileColumnView& c) { c.meta.for_bp.bit_width = 0; });
  check_bad([](TileColumnView& c) { c.meta.for_bp.stride = 0; });
  check_bad([](TileColumnView& c) { c.meta.for_bp.first_row = 1009; });
  check_bad([](TileColumnView& c) { c.meta.for_bp.packed_bytes -= 1U; });
  check_bad([](TileColumnView& c) {
    c.phys_rows = 0;
    c.meta.for_bp.first_row = 1025;
  });
}

TEST(TileViewTest, NextTileDictIdSharesGlobalNextDictionaryIdSpace) {
  const uint64_t a = NextDictionaryId();
  const uint64_t b = NextTileDictId();
  const uint64_t c = NextDictionaryId();
  const uint64_t d = NextTileDictId();

  EXPECT_GT(a, 0ULL);
  EXPECT_LT(a, b);
  EXPECT_LT(b, c);
  EXPECT_LT(c, d);
}

TEST(TileViewTest, TileArenaResetRetainsHighWaterSlabAcrossCycles) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{8} << 20, 0, 0, false);
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset{b};
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{2} << 20, size_t{2} << 20, 50));
  TileArena arena(&grant, TileArenaBilling::kGrantOrGlobal);
  // First cycle grows across multiple slabs up to ~200 KiB.
  for (int i = 0; i < 5; ++i) {
    ASSERT_TRUE(arena.AllocPadded(size_t{40} << 10).HasValue());
  }
  arena.Reset();
  const size_t cap_after_reset1 = arena.CapacityBytes();
  EXPECT_GE(cap_after_reset1, size_t{200} << 10);
  EXPECT_LE(cap_after_reset1, TileArena::kMaxRetainedSlabBytes);
  EXPECT_EQ(arena.ChargedBytes(), cap_after_reset1);
  const size_t allocs_after_reset1 = arena.SlabAllocCountForTest();

  // Subsequent cycles of the same size perform zero new slab allocations.
  for (int cycle = 0; cycle < 2; ++cycle) {
    for (int i = 0; i < 5; ++i) {
      ASSERT_TRUE(arena.AllocPadded(size_t{40} << 10).HasValue());
    }
    arena.Reset();
    EXPECT_EQ(arena.SlabAllocCountForTest(), allocs_after_reset1);
    EXPECT_EQ(arena.ChargedBytes(), cap_after_reset1);
  }
}

TEST(TileViewTest, WireArenaBillsOnlyOversizedSlabsAndCapsWideRows) {
  auto& b = ProcessMemoryBudget::Global();
  b.ResetForTest(/*limit_bytes=*/size_t{16} << 20, 0, 0, false);
  struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ProcessMemoryBudget& budget;
    ~ResetGuard() { budget.ResetForTest(0); }
  } reset{b};

  TileArena wire(nullptr, TileArenaBilling::kWire);
  ASSERT_TRUE(wire.AllocPadded(size_t{64} << 10).HasValue());
  EXPECT_EQ(wire.ChargedBytes(), 0U);
  EXPECT_EQ(b.QueryUsed(), 0U);

  ASSERT_TRUE(wire.AllocPadded(size_t{512} << 10).HasValue());
  EXPECT_GT(wire.ChargedBytes(), TileArena::kMaxRetainedSlabBytes);
  EXPECT_EQ(b.QueryUsed(), wire.ChargedBytes());

  wire.Reset();
  EXPECT_EQ(wire.ChargedBytes(), 0U);
  EXPECT_EQ(b.QueryUsed(), 0U);

  wire.RecordWireBatch(1024, size_t{64} << 20);
  EXPECT_EQ(wire.SuggestedWireRowCap(1024, size_t{4} << 20), 64U);
  // Subsequent batch right at cap_bytes must keep the throttled row cap rather
  // than snapping back up to max_rows (no sawtooth oscillation).
  wire.RecordWireBatch(64, size_t{4} << 20);
  EXPECT_EQ(wire.SuggestedWireRowCap(1024, size_t{4} << 20), 64U);
  wire.RecordWireBatch(1024, size_t{128} << 10);
  EXPECT_EQ(wire.SuggestedWireRowCap(1024, size_t{4} << 20), 1024U);
}

}  // namespace
}  // namespace tinylamb
