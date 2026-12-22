/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/exact_sum.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/query_grant.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"

namespace tinylamb {
namespace {

uint64_t Bits(double v) noexcept { return std::bit_cast<uint64_t>(v); }

uint32_t ReadPending(const ExactF64Sum& s) noexcept {
  uint32_t pending = 0;
  std::memcpy(&pending,
              reinterpret_cast<const char*>(&s) + ExactF64Sum::Layout::pending,
              sizeof(pending));
  return pending;
}

int8_t ReadBase(const ExactF64Sum& s) noexcept {
  int8_t base = 0;
  std::memcpy(&base,
              reinterpret_cast<const char*>(&s) + ExactF64Sum::Layout::base,
              sizeof(base));
  return base;
}

const void* ReadWide(const ExactF64Sum& s) noexcept {
  const void* wide = nullptr;
  std::memcpy(&wide,
              reinterpret_cast<const char*>(&s) + ExactF64Sum::Layout::wide,
              sizeof(wide));
  return wide;
}

struct RawState {
  std::array<int64_t, 5> digits{};
  const void* wide{nullptr};
  uint32_t pending{0};
  int8_t base{0};
  int8_t last{0};
  uint8_t flags{0};
  bool operator==(const RawState&) const noexcept = default;
};

RawState ReadRawState(const ExactF64Sum& s) noexcept {
  const auto* p = reinterpret_cast<const char*>(&s);
  RawState out;
  std::memcpy(out.digits.data(), p + ExactF64Sum::Layout::digits,
              sizeof(out.digits));
  std::memcpy(&out.wide, p + ExactF64Sum::Layout::wide, sizeof(out.wide));
  std::memcpy(&out.pending, p + ExactF64Sum::Layout::pending,
              sizeof(out.pending));
  std::memcpy(&out.base, p + ExactF64Sum::Layout::base, sizeof(out.base));
  std::memcpy(&out.last, p + ExactF64Sum::Layout::last, sizeof(out.last));
  std::memcpy(&out.flags, p + ExactF64Sum::Layout::flags, sizeof(out.flags));
  return out;
}

std::string Serialize(const ExactF64Sum& s) {
  std::string out;
  s.Append(&out);
  return out;
}

// Reference K5b 3-limb tile accumulator (AVX2/NEON-symmetric unsigned logical
// shifts, poison-free shift counts, uncommitted-tile replay on oow).
struct TileStats {
  size_t window_commits{0};
  size_t oow_replays{0};
};

Status AccumulateK5b(ExactF64Sum* dst, std::span<const double> values, int w0,
                     std::span<const uint8_t> keep = {},
                     TileStats* stats = nullptr) {
  constexpr size_t kTile = ExactF64Sum::kWindowMaxRows;
  const uint32_t exp_base = static_cast<uint32_t>(w0 * 32 + 1);
  for (size_t base = 0; base < values.size(); base += kTile) {
    const size_t end = std::min(values.size(), base + kTile);
    int64_t l0 = 0;
    int64_t l1 = 0;
    int64_t l2 = 0;
    bool seen = false;
    bool non_neg_zero = false;
    bool oow = false;
    for (size_t i = base; i < end; ++i) {
      const bool active = keep.empty() || keep[i] != 0;
      const uint64_t bits = Bits(values[i]);
      const auto exp = static_cast<uint32_t>((bits >> 52) & 0x7ffU);
      const uint32_t rel = exp - exp_base;
      const bool in_win = rel <= 63U;
      const bool is_zero = (bits & 0x7fffffffffffffffULL) == 0ULL;
      const bool is_hi = (rel & 32U) != 0U;
      const uint32_t off = rel & 31U;
      const uint64_t m =
          (bits & ((uint64_t{1} << 52) - 1ULL)) | (uint64_t{1} << 52);
      const auto u_low = static_cast<int64_t>((m << off) & 0xffffffffULL);
      const auto u_high = static_cast<int64_t>(m >> (32U - off));
      const bool neg = (bits >> 63) != 0ULL;
      const int64_t s_low = neg ? -u_low : u_low;
      const int64_t s_high = neg ? -u_high : u_high;
      const bool act_win = active && in_win;
      l0 += (act_win && !is_hi) ? s_low : 0;
      l1 += act_win ? (is_hi ? s_low : s_high) : 0;
      l2 += (act_win && is_hi) ? s_high : 0;
      seen = seen || active;
      non_neg_zero = non_neg_zero || (active && bits != 0x8000000000000000ULL);
      oow = oow || (active && !is_zero && !in_win);
    }
    if (oow) {
      if (stats != nullptr) {
        ++stats->oow_replays;
      }
      for (size_t i = base; i < end; ++i) {
        const uint64_t active = (keep.empty() || keep[i] != 0) ? 1U : 0U;
        if (ExactF64Sum::TryAddBits(dst, Bits(values[i]), active) == 0) {
          return Status::kMemoryLimitExceeded;
        }
      }
      continue;
    }
    const auto flags = static_cast<uint8_t>(
        (seen ? ExactF64Sum::kFlagSeen : 0U) |
        (non_neg_zero ? ExactF64Sum::kFlagNonNegativeZero : 0U));
    if (ExactF64Sum::TryAddWindow3(dst, w0, l0, l1, l2, flags) == 0) {
      return Status::kMemoryLimitExceeded;
    }
    if (stats != nullptr) {
      ++stats->window_commits;
    }
  }
  return Status::kSuccess;
}

ExactF64Sum ReferenceSum(std::span<const double> values,
                         std::span<const uint8_t> keep = {}) {
  ExactF64Sum ref;
  for (size_t i = 0; i < values.size(); ++i) {
    if (keep.empty() || keep[i] != 0) {
      ref.Add(values[i]);
    }
  }
  return ref;
}

TEST(ExactF64SumWindowTest, TileLengthsBitExactWithAndWithoutMask) {
  constexpr std::array<size_t, 9> kLengths{0,    1,    63,   64,  65,
                                           1023, 1024, 1025, 2049};
  std::mt19937_64 rng(0x5eedc0deULL);
  std::uniform_int_distribution<uint32_t> rel_dist(0, 63);
  constexpr uint64_t kFracMask = (uint64_t{1} << 52) - 1ULL;

  for (const size_t n : kLengths) {
    std::vector<double> vals(n);
    std::vector<uint8_t> keep(n, 1);
    for (size_t i = 0; i < n; ++i) {
      const uint64_t r = rng();
      if (i % 19 == 0) {
        vals[i] = (r & 1U) ? -0.0 : 0.0;
      } else {
        const uint64_t exp = 993ULL + rel_dist(rng);
        const uint64_t sign = (r & 1U) << 63;
        vals[i] = std::bit_cast<double>(sign | (exp << 52) | (r & kFracMask));
      }
      keep[i] = (i % 5 == 2) ? 0 : 1;
    }

    ExactF64Sum dense;
    TileStats dense_stats;
    ASSERT_SUCCESS(AccumulateK5b(&dense, vals, 31, {}, &dense_stats));
    EXPECT_EQ(dense_stats.oow_replays, 0U) << "n=" << n;
    EXPECT_EQ(dense_stats.window_commits, (n + 1023) / 1024) << "n=" << n;
    EXPECT_EQ(Bits(dense.Round()), Bits(ReferenceSum(vals).Round()))
        << "n=" << n;

    // Masked-out lanes may hold NaN/Inf/subnormals and must not trigger oow.
    std::vector<double> poisoned = vals;
    for (size_t i = 0; i < n; ++i) {
      if (keep[i] == 0) {
        poisoned[i] = (i & 1U) ? std::numeric_limits<double>::quiet_NaN()
                               : std::numeric_limits<double>::infinity();
      }
    }
    ExactF64Sum masked;
    TileStats masked_stats;
    ASSERT_SUCCESS(AccumulateK5b(&masked, poisoned, 31, keep, &masked_stats));
    EXPECT_EQ(masked_stats.oow_replays, 0U) << "n=" << n;
    EXPECT_EQ(Bits(masked.Round()), Bits(ReferenceSum(poisoned, keep).Round()))
        << "n=" << n;
  }
}

TEST(ExactF64SumWindowTest, EveryRelativeExponentAndWindowBase) {
  constexpr uint64_t kFracMask = (uint64_t{1} << 52) - 1ULL;
  constexpr std::array<uint64_t, 5> kFracs{0ULL, 1ULL, 0x5555555555555ULL,
                                           0xaaaaaaaaaaaaaULL, kFracMask};

  for (const int w0 :
       {ExactF64Sum::kMinWindowBase, 31, ExactF64Sum::kMaxWindowBase}) {
    std::vector<double> all;
    all.reserve(64 * kFracs.size() * 2);
    for (uint32_t rel = 0; rel < 64; ++rel) {
      const uint64_t exp = static_cast<uint64_t>(w0 * 32 + 1) + rel;
      for (const uint64_t frac : kFracs) {
        for (const uint64_t sign : {uint64_t{0}, uint64_t{1} << 63}) {
          const double v = std::bit_cast<double>(sign | (exp << 52) | frac);
          ExactF64Sum one;
          TileStats st;
          const std::array<double, 1> single{v};
          ASSERT_SUCCESS(AccumulateK5b(&one, single, w0, {}, &st));
          EXPECT_EQ(st.oow_replays, 0U);
          EXPECT_EQ(Bits(one.Round()), Bits(v))
              << "w0=" << w0 << " rel=" << rel;
          EXPECT_EQ(ReadWide(one), nullptr);
          all.push_back(v);
        }
      }
    }

    // Drop the last element so the combined tile does not trivially cancel.
    all.pop_back();
    ExactF64Sum sum;
    TileStats st;
    ASSERT_SUCCESS(AccumulateK5b(&sum, all, w0, {}, &st));
    EXPECT_EQ(st.oow_replays, 0U);
    EXPECT_EQ(st.window_commits, 1U);
    EXPECT_EQ(ReadWide(sum), nullptr);
    EXPECT_EQ(Bits(sum.Round()), Bits(ReferenceSum(all).Round()))
        << "w0=" << w0;

    const std::string encoded = Serialize(sum);
    std::string_view sv(encoded);
    ExactF64Sum restored;
    ASSERT_TRUE(restored.Read(&sv));
    EXPECT_TRUE(sv.empty());
    EXPECT_EQ(Bits(restored.Round()), Bits(sum.Round()));
  }
}

TEST(ExactF64SumWindowTest, Window31BoundariesAround2PowMinus30And2Pow34) {
  const double lo = std::ldexp(1.0, -30);
  const double below_lo = std::nextafter(lo, 0.0);
  const double above_lo = std::nextafter(lo, 1.0);
  const double mid = std::ldexp(1.0, 2);
  const double below_mid = std::nextafter(mid, 0.0);
  const double hi = std::ldexp(1.0, 34);
  const double below_hi = std::nextafter(hi, 0.0);
  const double above_hi =
      std::nextafter(hi, std::numeric_limits<double>::infinity());

  const struct Case {
    double v;
    bool in_window;
  } cases[] = {
      {below_lo, false}, {lo, true},       {above_lo, true}, {below_mid, true},
      {mid, true},       {below_hi, true}, {hi, false},      {above_hi, false},
  };

  for (const Case& c : cases) {
    for (const double sgn : {1.0, -1.0}) {
      const std::array<double, 1> arr{sgn * c.v};
      ExactF64Sum sum;
      TileStats st;
      ASSERT_SUCCESS(AccumulateK5b(&sum, arr, 31, {}, &st));
      EXPECT_EQ(st.window_commits, c.in_window ? 1U : 0U) << arr[0];
      EXPECT_EQ(st.oow_replays, c.in_window ? 0U : 1U) << arr[0];
      EXPECT_EQ(Bits(sum.Round()), Bits(arr[0]));
    }
  }

  // Span the entire inline window [2^-30, nextafter(2^34, 0)] with exact
  // cancellation of the top value preserving the bottom 2^-30 bit.
  const std::array<double, 3> span_vals{below_hi, lo, -below_hi};
  ExactF64Sum span_sum;
  TileStats span_st;
  ASSERT_SUCCESS(AccumulateK5b(&span_sum, span_vals, 31, {}, &span_st));
  EXPECT_EQ(span_st.oow_replays, 0U);
  EXPECT_EQ(ReadWide(span_sum), nullptr);
  EXPECT_EQ(Bits(span_sum.Round()), Bits(lo));
}

TEST(ExactF64SumWindowTest, SignedZerosExactCancellationAndSkipCover) {
  auto& budget = ProcessMemoryBudget::Global();
  QueryMemoryCoordinator coordinator(&budget);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(1U << 20));
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &grant);
  QueryMemoryGrant::LocalBatchCache blocker(&grant, 0);
  ASSERT_TRUE(blocker.Reserve(grant.GrantedBytes()));

  // Empty tile commits flags=0 without touching base_ or turning -0.0 to +0.0.
  ExactF64Sum empty;
  EXPECT_EQ(ExactF64Sum::TryAddWindow3(&empty, 31, 0, 0, 0, 0), 1U);
  EXPECT_EQ(ReadBase(empty), -1);
  EXPECT_EQ(Bits(empty.Round()), Bits(0.0));

  ExactF64Sum neg_zero;
  const std::array<double, 3> all_nz{-0.0, -0.0, -0.0};
  ASSERT_SUCCESS(AccumulateK5b(&neg_zero, all_nz, 31));
  EXPECT_EQ(ReadBase(neg_zero), -1);
  EXPECT_EQ(Bits(neg_zero.Round()), Bits(-0.0));
  EXPECT_EQ(ExactF64Sum::TryAddWindow3(&neg_zero, 31, 0, 0, 0, 0), 1U);
  EXPECT_EQ(Bits(neg_zero.Round()), Bits(-0.0));

  // Mixing +0.0 produces +0.0 and still skips Cover.
  const std::array<double, 1> pos_z{0.0};
  ASSERT_SUCCESS(AccumulateK5b(&neg_zero, pos_z, 31));
  EXPECT_EQ(ReadBase(neg_zero), -1);
  EXPECT_EQ(Bits(neg_zero.Round()), Bits(0.0));

  // Exact cancellation (+1.0 + -1.0) produces +0.0 and skips Cover, so a
  // later distant-exponent value (1e-20) stays inline under a 0-byte grant.
  ExactF64Sum cancelled;
  const std::array<double, 2> pair{1.0, -1.0};
  ASSERT_SUCCESS(AccumulateK5b(&cancelled, pair, 31));
  EXPECT_EQ(ReadBase(cancelled), -1);
  EXPECT_EQ(Bits(cancelled.Round()), Bits(0.0));

  // Merging a cancelled tile into an all-(-0.0) accumulator yields +0.0.
  ExactF64Sum nz_merge;
  ASSERT_SUCCESS(AccumulateK5b(&nz_merge, all_nz, 31));
  nz_merge.Merge(cancelled);
  EXPECT_EQ(Bits(nz_merge.Round()), Bits(0.0));

  // Serialize/deserialize preserves the +0.0 vs -0.0 distinction.
  const std::string enc = Serialize(cancelled);
  std::string_view sv(enc);
  ExactF64Sum restored;
  ASSERT_TRUE(restored.Read(&sv));
  EXPECT_EQ(Bits(restored.Round()), Bits(0.0));

  // Adding 1e-20 (k = 29, outside [31, 32]) succeeds with zero grant headroom.
  EXPECT_EQ(ExactF64Sum::TryAddBits(&cancelled, Bits(1e-20), 1), 1U);
  EXPECT_EQ(ReadWide(cancelled), nullptr);
  EXPECT_EQ(Bits(cancelled.Round()), Bits(1e-20));
  blocker.ReleaseAll();
}

TEST(ExactF64SumWindowTest, OutOfWindowSpecialValuesReplayWithoutDoubleAdd) {
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double neg_nan = std::bit_cast<double>(0xfff8000000000042ULL);
  const double pinf = std::numeric_limits<double>::infinity();
  const double ninf = -pinf;
  const double dmin = std::numeric_limits<double>::denorm_min();
  const double max_sub =
      std::nextafter(std::numeric_limits<double>::min(), 0.0);
  const double dmax = std::numeric_limits<double>::max();

  // Place an oow value at start, middle, and last slot of a 1024-row tile.
  for (const size_t pos : {size_t{0}, size_t{511}, size_t{1023}}) {
    for (const double special : {dmin, -dmin, max_sub, std::ldexp(1.0, 34),
                                 dmax, -dmax, pinf, ninf, qnan, neg_nan}) {
      std::vector<double> vals(1024, 1.25);
      vals[pos] = special;
      ExactF64Sum actual;
      TileStats st;
      ASSERT_SUCCESS(AccumulateK5b(&actual, vals, 31, {}, &st));
      const ExactF64Sum ref = ReferenceSum(vals);
      EXPECT_EQ(st.oow_replays, 1U);
      EXPECT_EQ(st.window_commits, 0U);
      EXPECT_EQ(actual.InfiniteInput(), ref.InfiniteInput());
      EXPECT_EQ(Bits(actual.Round()), Bits(ref.Round()))
          << "pos=" << pos << " special=" << special;
    }
  }

  // +Inf and -Inf in separate tiles combine to quiet NaN.
  std::vector<double> both_inf(1025, 1.0);
  both_inf[0] = pinf;
  both_inf[1024] = ninf;
  ExactF64Sum actual;
  ASSERT_SUCCESS(AccumulateK5b(&actual, both_inf, 31));
  EXPECT_TRUE(actual.InfiniteInput());
  EXPECT_EQ(Bits(actual.Round()), Bits(ReferenceSum(both_inf).Round()));
}

TEST(ExactF64SumWindowTest, Pending1023MaxMagnitudeDoesNotOverflow) {
  const double max_lo = std::nextafter(std::ldexp(1.0, 2), 0.0);   // rel=31
  const double max_hi = std::nextafter(std::ldexp(1.0, 34), 0.0);  // rel=63

  for (const double mag : {max_lo, max_hi}) {
    for (const double sgn : {1.0, -1.0}) {
      const double v = sgn * mag;
      ExactF64Sum actual;
      ExactF64Sum ref;
      for (int i = 0; i < 1023; ++i) {
        actual.Add(v);
        ref.Add(v);
      }
      ASSERT_EQ(ReadPending(actual), 1023U);

      // Full 1024-row same-sign tile: without pre-add Normalize(), limb sum
      // would reach ~2047 * 2^52 and overflow int64_t on negative/positive.
      const std::vector<double> tile(1024, v);
      TileStats st;
      ASSERT_SUCCESS(AccumulateK5b(&actual, tile, 31, {}, &st));
      for (const double x : tile) {
        ref.Add(x);
      }
      EXPECT_EQ(st.window_commits, 1U);
      EXPECT_EQ(ReadPending(actual), 0U);
      EXPECT_EQ(ReadWide(actual), nullptr);
      EXPECT_EQ(Bits(actual.Round()), Bits(ref.Round()));

      // Cancel all 2047 copies and verify exact 0.0 (proves no lost low/high
      // bits during carry propagation).
      for (int i = 0; i < 2047; ++i) {
        actual.Add(-v);
      }
      EXPECT_EQ(Bits(actual.Round()), Bits(0.0));
    }
  }

  // Inline shift-left: dst starts at single bin base_ = 32 (w0 + 1) with 1023
  // pending negative max_hi values, then TryAddWindow3 commits w0 = 31.
  ExactF64Sum shifted;
  ExactF64Sum shifted_ref;
  for (int i = 0; i < 1023; ++i) {
    shifted.Add(-max_hi);
    shifted_ref.Add(-max_hi);
  }
  ASSERT_EQ(ReadBase(shifted), 32);
  ASSERT_EQ(ReadPending(shifted), 1023U);
  std::vector<double> lo_tile(1024, -max_lo);
  ASSERT_SUCCESS(AccumulateK5b(&shifted, lo_tile, 31));
  for (const double x : lo_tile) {
    shifted_ref.Add(x);
  }
  EXPECT_EQ(ReadBase(shifted), 31);
  EXPECT_EQ(ReadWide(shifted), nullptr);
  EXPECT_EQ(Bits(shifted.Round()), Bits(shifted_ref.Round()));

  // Worst-case simultaneous max limbs (|l0| = 1024*(2^32-1),
  // |l1| = |l2| = 1024*(2^52-1)) on top of pending_ == 1023.
  constexpr int64_t kMaxL0 = 1024LL * ((int64_t{1} << 32) - 1);
  constexpr int64_t kMaxL12 = 1024LL * ((int64_t{1} << 52) - 1);
  constexpr uint8_t kFinite =
      ExactF64Sum::kFlagSeen | ExactF64Sum::kFlagNonNegativeZero;
  for (const int64_t sgn : {int64_t{1}, int64_t{-1}}) {
    ExactF64Sum ext;
    for (int i = 0; i < 1023; ++i) {
      ext.Add(static_cast<double>(sgn) * max_hi);
    }
    ASSERT_EQ(ExactF64Sum::TryAddWindow3(&ext, 31, sgn * kMaxL0, sgn * kMaxL12,
                                         sgn * kMaxL12, kFinite),
              1U);
    ASSERT_EQ(
        ExactF64Sum::TryAddWindow3(&ext, 31, -sgn * kMaxL0, -sgn * kMaxL12,
                                   -sgn * kMaxL12, kFinite),
        1U);
    for (int i = 0; i < 1023; ++i) {
      ext.Add(-static_cast<double>(sgn) * max_hi);
    }
    EXPECT_EQ(Bits(ext.Round()), Bits(0.0));
  }
}

TEST(ExactF64SumWindowTest, WideGrantDenialLeavesStateUntouchedAndRetries) {
  auto& budget = ProcessMemoryBudget::Global();
  QueryMemoryCoordinator coordinator(&budget);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(1U << 20));
  ASSERT_FALSE(grant.Unlimited());
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &grant);
  QueryMemoryGrant::LocalBatchCache blocker(&grant, 0);

  const double tiny = std::numeric_limits<double>::denorm_min();
  const double huge = std::ldexp(1.0, 400);
  for (const double seed : {tiny, huge}) {
    ExactF64Sum sum;
    ExactF64Sum ref;
    for (int i = 0; i < 1023; ++i) {
      sum.Add(seed);
      ref.Add(seed);
    }
    ASSERT_EQ(ReadPending(sum), 1023U);
    ASSERT_EQ(ReadWide(sum), nullptr);
    const std::string before_ser = Serialize(sum);
    const RawState before_raw = ReadRawState(sum);

    ASSERT_TRUE(blocker.Reserve(grant.GrantedBytes()));
    const std::array<double, 2> tile{1.5, -0.25};
    EXPECT_EQ(AccumulateK5b(&sum, tile, 31), Status::kMemoryLimitExceeded);

    // State must be completely unmodified on allocation failure (compare live
    // fields via Layout rather than trailing padding bytes).
    EXPECT_EQ(ReadRawState(sum), before_raw);
    EXPECT_EQ(Serialize(sum), before_ser);
    EXPECT_EQ(Bits(sum.Round()), Bits(ref.Round()));

    // An all-zero tile still succeeds without allocating Wide.
    EXPECT_EQ(
        ExactF64Sum::TryAddWindow3(&sum, 31, 0, 0, 0, ExactF64Sum::kFlagSeen),
        1U);
    EXPECT_EQ(ReadWide(sum), nullptr);

    blocker.ReleaseAll();
    ASSERT_SUCCESS(AccumulateK5b(&sum, tile, 31));
    ref.Add(tile[0]);
    ref.Add(tile[1]);
    EXPECT_NE(ReadWide(sum), nullptr);
    EXPECT_GT(grant.UsedBytes(), 0U);
    EXPECT_EQ(Bits(sum.Round()), Bits(ref.Round()));

    // Cancel the window tile to prove the original distant seed survived.
    sum.Add(-1.25);
    ref.Add(-1.25);
    EXPECT_EQ(Bits(sum.Round()), Bits(ref.Round()));
  }
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(ExactF64SumWindowTest, RandomPermutationsAndMultiShardMergeBitExact) {
  std::mt19937_64 rng(0x123456789abcdef0ULL);
  std::uniform_int_distribution<uint32_t> rel_dist(0, 63);
  constexpr uint64_t kFracMask = (uint64_t{1} << 52) - 1ULL;

  for (const bool include_oow : {false, true}) {
    std::vector<double> base;
    base.reserve(2600);
    // Inject cancelling large pairs plus tiny residues and signed zeros.
    for (int i = 0; i < 600; ++i) {
      const uint64_t r = rng();
      const uint64_t exp = 993ULL + rel_dist(rng);
      const double v = std::bit_cast<double>((exp << 52) | (r & kFracMask));
      base.push_back(v);
      base.push_back(-v);
    }
    for (int i = 0; i < 1200; ++i) {
      const uint64_t r = rng();
      const uint64_t exp = 993ULL + rel_dist(rng);
      const uint64_t sign = (r & 1U) << 63;
      base.push_back(
          std::bit_cast<double>(sign | (exp << 52) | (r & kFracMask)));
    }
    base.push_back(-0.0);
    base.push_back(0.0);
    base.push_back(std::ldexp(1.0, -30));
    base.push_back(std::nextafter(std::ldexp(1.0, 34), 0.0));
    if (include_oow) {
      base.push_back(std::numeric_limits<double>::denorm_min());
      base.push_back(std::ldexp(1.0, 100));
      base.push_back(-std::ldexp(1.0, 100));
      base.push_back(std::ldexp(1.0, -200));
    }

    const uint64_t expected = Bits(ReferenceSum(base).Round());
    for (int trial = 0; trial < 10; ++trial) {
      std::shuffle(base.begin(), base.end(), rng);

      ExactF64Sum single;
      ASSERT_SUCCESS(AccumulateK5b(&single, base, 31));
      EXPECT_EQ(Bits(single.Round()), expected)
          << "oow=" << include_oow << " trial=" << trial;

      constexpr size_t kShards = 4;
      std::array<ExactF64Sum, kShards> parts;
      std::array<Status, kShards> statuses{Status::kSuccess, Status::kSuccess,
                                           Status::kSuccess, Status::kSuccess};
      const size_t workers = ParallelWorkerCount(kShards);
      ASSERT_SUCCESS(RunParallelTasks(workers, [&](size_t w) {
        for (size_t s = w; s < kShards; s += workers) {
          const size_t lo = (base.size() * s) / kShards;
          const size_t hi = (base.size() * (s + 1)) / kShards;
          statuses[s] = AccumulateK5b(
              &parts[s], std::span<const double>(base).subspan(lo, hi - lo),
              31);
        }
      }));
      for (const Status& st : statuses) {
        ASSERT_SUCCESS(st);
      }

      ExactF64Sum fwd;
      ExactF64Sum rev;
      for (size_t s = 0; s < kShards; ++s) {
        fwd.Merge(parts[s]);
        rev.Merge(parts[kShards - 1 - s]);
      }
      EXPECT_EQ(Bits(fwd.Round()), expected);
      EXPECT_EQ(Bits(rev.Round()), expected);
    }
  }
}

TEST(ExactF64SumTest, SeenTracksEmptyNegativeZeroAndMerge) {
  ExactF64Sum empty;
  EXPECT_FALSE(empty.Seen());

  ExactF64Sum neg_zero;
  neg_zero.Add(-0.0);
  EXPECT_TRUE(neg_zero.Seen());

  empty.Merge(neg_zero);
  EXPECT_TRUE(empty.Seen());
  EXPECT_FALSE(empty.IsWide());
  EXPECT_EQ(Bits(empty.Round()), Bits(-0.0));

  empty.Add(1.0);
  EXPECT_FALSE(empty.IsWide());
  empty.Add(1e100);
  EXPECT_TRUE(empty.IsWide());
}

}  // namespace
}  // namespace tinylamb
