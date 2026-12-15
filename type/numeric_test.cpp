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

#include "type/numeric.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <string>
#include <unordered_set>
#include <vector>

#include "gtest/gtest.h"

namespace tinylamb {

namespace {

Numeric128 MustParse(std::string_view text,
                     uint8_t precision = Numeric128::kDefaultPrecision,
                     uint8_t scale = Numeric128::kDefaultScale) {
  auto res = Numeric128::Parse(text, precision, scale);
  EXPECT_TRUE(res.HasValue())
      << "Failed to parse '" << text << "': " << res.GetStatus().GetMessage();
  return res.Value();
}

std::string BytesFromHex(std::string_view hex) {
  std::string out;
  auto nibble = [](char c) -> uint8_t {
    if (c >= '0' && c <= '9') {
      return static_cast<uint8_t>(c - '0');
    }
    if (c >= 'a' && c <= 'f') {
      return static_cast<uint8_t>(c - 'a' + 10);
    }
    return static_cast<uint8_t>(c - 'A' + 10);
  };
  for (size_t i = 0; i < hex.size();) {
    if (hex[i] == ' ') {
      ++i;
      continue;
    }
    const uint8_t hi = nibble(hex[i]);
    const uint8_t lo = nibble(hex[i + 1]);
    out.push_back(static_cast<char>((hi << 4) | lo));
    i += 2;
  }
  return out;
}

}  // namespace

TEST(Numeric128Test, ExactLargeDigitParseAndRoundTrip) {
  const auto n21 = Numeric128::Parse("123456789012345678901.0", 38, 0);
  const auto max38 =
      Numeric128::Parse("99999999999999999999999999999999999999.0", 38, 0);
  const auto neg_max38 =
      Numeric128::Parse("-99999999999999999999999999999999999999", 38, 0);
  const auto overflow38 =
      Numeric128::Parse("99999999999999999999999999999999999999.5", 38, 0);

  ASSERT_TRUE(n21.HasValue());
  EXPECT_EQ(n21.Value().ToString(), "123456789012345678901");
  ASSERT_TRUE(max38.HasValue());
  EXPECT_EQ(max38.Value().ToString(), "99999999999999999999999999999999999999");
  ASSERT_TRUE(neg_max38.HasValue());
  EXPECT_EQ(neg_max38.Value().ToString(),
            "-99999999999999999999999999999999999999");
  ASSERT_FALSE(overflow38.HasValue());
  EXPECT_EQ(overflow38.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(overflow38.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_NE(overflow38.GetStatus().GetMessage().find(
                "99999999999999999999999999999999999999.5"),
            std::string::npos);
}

TEST(Numeric128Test, HalfAwayFromZeroDecimalRounding) {
  const auto r1 = MustParse("1.005", 10, 2);
  const auto r2 = MustParse("-1.005", 10, 2);
  const auto r3 = MustParse("2.675", 10, 2);
  const auto r4 = MustParse("0.615", 10, 2);
  const auto r5 = MustParse("-2.675", 10, 2);
  const auto r6 = MustParse("1.0049999999", 10, 2);
  const auto r7 = MustParse("-0.004", 10, 2);

  EXPECT_EQ(r1.ToString(), "1.01");
  EXPECT_EQ(r2.ToString(), "-1.01");
  EXPECT_EQ(r3.ToString(), "2.68");
  EXPECT_EQ(r4.ToString(), "0.62");
  EXPECT_EQ(r5.ToString(), "-2.68");
  EXPECT_EQ(r6.ToString(), "1");
  EXPECT_EQ(r7.ToString(), "0");
  EXPECT_FALSE(r7.IsNegative());
}

TEST(Numeric128Test, BareNumericImplicitScaleNine) {
  const auto v1 = MustParse("1.123456789012345678");
  const auto v2 = MustParse("1.1234567895");
  const auto v3 = MustParse("-1.1234567895");
  const auto sci = MustParse("  +1.25e-2  ");

  EXPECT_EQ(v1.Scale(), 9);
  EXPECT_EQ(v1.ToString(), "1.123456789");
  EXPECT_EQ(v2.ToString(), "1.12345679");
  EXPECT_EQ(v3.ToString(), "-1.12345679");
  EXPECT_EQ(sci.ToString(), "0.0125");
}

TEST(Numeric128Test, ParseRejectsInvalidSyntaxAndOutOfRange) {
  EXPECT_FALSE(Numeric128::Parse("").HasValue());
  EXPECT_FALSE(Numeric128::Parse("   ").HasValue());
  EXPECT_FALSE(Numeric128::Parse(".").HasValue());
  EXPECT_FALSE(Numeric128::Parse("+").HasValue());
  EXPECT_FALSE(Numeric128::Parse("-").HasValue());
  EXPECT_FALSE(Numeric128::Parse("1.2.3").HasValue());
  EXPECT_FALSE(Numeric128::Parse("1e").HasValue());
  EXPECT_FALSE(Numeric128::Parse("NaN").HasValue());
  EXPECT_FALSE(Numeric128::Parse("Infinity").HasValue());
  EXPECT_FALSE(Numeric128::Parse("123abc").HasValue());

  const auto oob = Numeric128::Parse("99.999", 4, 2);
  EXPECT_FALSE(oob.HasValue());
  EXPECT_EQ(oob.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  const auto huge_exp = Numeric128::Parse("1e1000000000");
  EXPECT_FALSE(huge_exp.HasValue());
  EXPECT_EQ(huge_exp.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  const auto zero_huge_exp = Numeric128::Parse("0e1000000000");
  ASSERT_TRUE(zero_huge_exp.HasValue());
  EXPECT_TRUE(zero_huge_exp.Value().IsZero());

  const auto tiny_exp = Numeric128::Parse("1e-1000000000");
  ASSERT_TRUE(tiny_exp.HasValue());
  EXPECT_TRUE(tiny_exp.Value().IsZero());
}

TEST(Numeric128Test, ExactComparisonBeyondFloat53Precision) {
  const auto num_f53 = MustParse("9007199254740992.0", 38, 1);
  const auto num_f53_plus_1 = MustParse("9007199254740993", 38, 0);
  const int64_t i64_plus_1 = 9007199254740993LL;

  EXPECT_NE(num_f53.CompareWithInt64(i64_plus_1), 0);
  EXPECT_LT(num_f53.CompareWithInt64(i64_plus_1), 0);
  EXPECT_EQ(num_f53_plus_1.CompareWithInt64(i64_plus_1), 0);
  EXPECT_GT(num_f53_plus_1.CompareWithDouble(9007199254740992.0), 0);
  EXPECT_EQ(num_f53.CompareWithDouble(9007199254740992.0), 0);

  // IEEE-754 double(0.1) is slightly greater than exact decimal 0.1.
  const auto dec_point_one = MustParse("0.1", 10, 1);
  EXPECT_LT(dec_point_one.CompareWithDouble(0.1), 0);
  EXPECT_EQ(MustParse("0.5", 10, 1).CompareWithDouble(0.5), 0);
  EXPECT_LT(
      dec_point_one.CompareWithDouble(std::numeric_limits<double>::infinity()),
      0);
  EXPECT_GT(
      dec_point_one.CompareWithDouble(-std::numeric_limits<double>::infinity()),
      0);
  EXPECT_GT(
      dec_point_one.CompareWithDouble(std::numeric_limits<double>::quiet_NaN()),
      0);
  EXPECT_GT(dec_point_one.CompareWithDouble(
                -std::numeric_limits<double>::quiet_NaN()),
            0);
  EXPECT_GT(MustParse("-0.1", 10, 1)
                .CompareWithDouble(std::numeric_limits<double>::quiet_NaN()),
            0);
}

TEST(Numeric128Test, ExactArithmeticAndOverflow) {
  const auto a = MustParse("0.1", 10, 2);
  const auto b = MustParse("0.2", 10, 2);
  const auto sum = Numeric128::Add(a, b);

  ASSERT_TRUE(sum.HasValue());
  EXPECT_EQ(sum.Value(), MustParse("0.3", 10, 2));
  EXPECT_EQ(sum.Value().ToString(), "0.3");

  const auto big = MustParse("50000000000000000000000000000.0");
  const auto three = Numeric128::FromInt64(3);
  const auto overflow_mul = Numeric128::Multiply(big, three);

  ASSERT_FALSE(overflow_mul.HasValue());
  EXPECT_EQ(overflow_mul.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(overflow_mul.GetStatus().GetCode(), StatusCode::kIsInfinity);

  // 256-bit intermediate product: 10^20 * 10^-9 = 10^11 (must not falsely
  // overflow 128-bit before scaling down).
  const auto lhs_256 = MustParse("100000000000000000000", 38, 9);
  const auto rhs_256 = MustParse("0.000000001", 38, 9);
  const auto prod_256 = Numeric128::Multiply(lhs_256, rhs_256);

  ASSERT_TRUE(prod_256.HasValue());
  EXPECT_EQ(prod_256.Value().ToString(), "100000000000");

  const auto div_res =
      Numeric128::Divide(Numeric128::FromInt64(1), Numeric128::FromInt64(3));
  ASSERT_TRUE(div_res.HasValue());
  EXPECT_EQ(div_res.Value().ToString(), "0.333333333");

  const auto div_round =
      Numeric128::Divide(Numeric128::FromInt64(2), Numeric128::FromInt64(3));
  ASSERT_TRUE(div_round.HasValue());
  EXPECT_EQ(div_round.Value().ToString(), "0.666666667");

  const auto div_zero =
      Numeric128::Divide(Numeric128::FromInt64(1), Numeric128::Zero(9));
  ASSERT_FALSE(div_zero.HasValue());
  EXPECT_EQ(div_zero.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(Numeric128Test, UnaryAndRoundingFunctions) {
  const auto pos = MustParse("123.456", 10, 3);
  const auto neg = MustParse("-123.456", 10, 3);
  const auto exact_neg = MustParse("-5.00", 10, 2);

  EXPECT_EQ(pos.Negate().Value().ToString(), "-123.456");
  EXPECT_EQ(neg.Abs().Value().ToString(), "123.456");
  EXPECT_EQ(pos.Floor().Value().ToString(), "123");
  EXPECT_EQ(neg.Floor().Value().ToString(), "-124");
  EXPECT_EQ(exact_neg.Floor().Value().ToString(), "-5");
  EXPECT_EQ(pos.Ceil().Value().ToString(), "124");
  EXPECT_EQ(neg.Ceil().Value().ToString(), "-123");
  EXPECT_EQ(exact_neg.Ceil().Value().ToString(), "-5");
  EXPECT_EQ(pos.Trunc(0).Value().ToString(), "123");
  EXPECT_EQ(neg.Trunc(0).Value().ToString(), "-123");
  EXPECT_EQ(pos.Trunc(2).Value().ToString(), "123.45");
  EXPECT_EQ(pos.Trunc(-1).Value().ToString(), "120");
  EXPECT_EQ(pos.Round(2).Value().ToString(), "123.46");
  EXPECT_EQ(neg.Round(2).Value().ToString(), "-123.46");
  EXPECT_EQ(MustParse("125", 10, 0).Round(-1).Value().ToString(), "130");
  EXPECT_EQ(MustParse("-125", 10, 0).Round(-1).Value().ToString(), "-130");
}

TEST(Numeric128Test, ConversionsAndRescale) {
  EXPECT_FALSE(Numeric128::FromDouble(std::numeric_limits<double>::quiet_NaN())
                   .HasValue());
  EXPECT_FALSE(Numeric128::FromDouble(std::numeric_limits<double>::infinity())
                   .HasValue());
  EXPECT_FALSE(Numeric128::FromDouble(-std::numeric_limits<double>::infinity())
                   .HasValue());

  const auto from_d = Numeric128::FromDouble(1.5, 10, 2);
  ASSERT_TRUE(from_d.HasValue());
  EXPECT_EQ(from_d.Value().ToString(), "1.5");
  EXPECT_DOUBLE_EQ(from_d.Value().ToDouble(), 1.5);

  const auto rescaled = MustParse("1.005", 10, 3).Rescale(10, 2);
  ASSERT_TRUE(rescaled.HasValue());
  EXPECT_EQ(rescaled.Value().ToString(), "1.01");
  EXPECT_EQ(rescaled.Value().Scale(), 2);

  EXPECT_EQ(MustParse("2.5", 10, 1).TryToInt64().Value(), 3);
  EXPECT_EQ(MustParse("-2.5", 10, 1).TryToInt64().Value(), -3);
  EXPECT_EQ(Numeric128::FromInt64(std::numeric_limits<int64_t>::min())
                .TryToInt64()
                .Value(),
            std::numeric_limits<int64_t>::min());
  EXPECT_EQ(Numeric128::FromInt64(std::numeric_limits<int64_t>::max())
                .TryToInt64()
                .Value(),
            std::numeric_limits<int64_t>::max());
  EXPECT_FALSE(MustParse("9223372036854775808", 38, 0).TryToInt64().HasValue());
  EXPECT_FALSE(
      MustParse("-9223372036854775809", 38, 0).TryToInt64().HasValue());
}

TEST(Numeric128Test, CompareHashAndMemcomparableAcrossScales) {
  const auto one_s0 = MustParse("1", 10, 0);
  const auto one_s1 = MustParse("1.0", 10, 1);
  const auto one_s2 = MustParse("1.00", 10, 2);
  const auto one_s9 = MustParse("1.000000000", 38, 9);

  EXPECT_EQ(one_s0, one_s1);
  EXPECT_EQ(one_s1, one_s2);
  EXPECT_EQ(one_s2, one_s9);
  EXPECT_EQ(one_s0.Hash(), one_s1.Hash());
  EXPECT_EQ(one_s1.Hash(), one_s2.Hash());
  EXPECT_EQ(one_s2.Hash(), one_s9.Hash());

  std::string m0, m1, m2, m9;
  one_s0.AppendMemcomparable(&m0);
  one_s1.AppendMemcomparable(&m1);
  one_s2.AppendMemcomparable(&m2);
  one_s9.AppendMemcomparable(&m9);
  EXPECT_EQ(m0, m1);
  EXPECT_EQ(m1, m2);
  EXPECT_EQ(m2, m9);

  const std::vector<Numeric128> ordered = {
      MustParse("-99999999999999999999999999999999999999", 38, 0),
      MustParse("-100", 10, 2),
      MustParse("-10", 10, 0),
      MustParse("-1.23", 10, 2),
      MustParse("-1.201", 10, 3),
      MustParse("-1.2", 10, 1),
      MustParse("-1", 10, 0),
      MustParse("-0.1", 10, 1),
      MustParse("-0.000000001", 38, 9),
      Numeric128::Zero(0),
      MustParse("0.000000001", 38, 9),
      MustParse("0.1", 10, 1),
      MustParse("1", 10, 0),
      MustParse("1.2", 10, 1),
      MustParse("1.201", 10, 3),
      MustParse("1.23", 10, 2),
      MustParse("10", 10, 0),
      MustParse("100", 10, 2),
      MustParse("99999999999999999999999999999999999999", 38, 0),
  };

  for (size_t i = 0; i < ordered.size(); ++i) {
    std::string ki;
    ordered[i].AppendMemcomparable(&ki);
    for (size_t j = i + 1; j < ordered.size(); ++j) {
      std::string kj;
      ordered[j].AppendMemcomparable(&kj);
      EXPECT_LT(ordered[i], ordered[j]);
      EXPECT_LT(ki, kj) << "Memcomparable order failed for " << ordered[i]
                        << " vs " << ordered[j];
    }
  }
}

TEST(Numeric128Test, SerializeDeserializeRoundTrip) {
  const std::vector<Numeric128> samples = {
      Numeric128::Zero(0),
      Numeric128::Zero(9),
      MustParse("1.5", 10, 1),
      MustParse("-12345.6789", 20, 4),
      MustParse("99999999999999999999999999999999999999", 38, 0),
      MustParse("-99999999999999999999999999999999999999", 38, 0),
  };

  for (const auto& v : samples) {
    std::string buf;
    v.Serialize(&buf);
    ASSERT_EQ(buf.size(), Numeric128::kSerializedSize);
    const auto decoded = Numeric128::TryDeserialize(buf);
    ASSERT_TRUE(decoded.HasValue());
    EXPECT_EQ(decoded.Value(), v);
    EXPECT_EQ(decoded.Value().Scale(), v.Scale());
  }

  EXPECT_FALSE(Numeric128::TryDeserialize("short").HasValue());
}

TEST(Numeric128Test, PgBinaryWireFormatRoundTrip) {
  const auto one_point_five = MustParse("1.5", 10, 1);
  const std::string wire = one_point_five.ToPgBinary();
  const std::string expected_wire =
      BytesFromHex("00 02 00 00 00 00 00 01 00 01 13 88");

  EXPECT_EQ(wire, expected_wire);

  const std::vector<Numeric128> samples = {
      Numeric128::Zero(0),
      Numeric128::Zero(4),
      one_point_five,
      MustParse("-1.5", 10, 1),
      MustParse("-12345.6789", 20, 4),
      MustParse("0.00005", 10, 5),
      MustParse("100000000", 20, 0),
      MustParse("99999999999999999999999999999999999999", 38, 0),
      MustParse("-99999999999999999999999999999999999999", 38, 0),
  };

  for (const auto& v : samples) {
    const std::string encoded = v.ToPgBinary();
    const auto decoded = Numeric128::FromPgBinary(encoded);
    ASSERT_TRUE(decoded.HasValue()) << "Failed PG binary round-trip for " << v;
    EXPECT_EQ(decoded.Value(), v);
    EXPECT_EQ(decoded.Value().Scale(), v.Scale());
  }

  // Reject NaN (sign = 0xC000) and truncated buffers.
  const std::string pg_nan = BytesFromHex("00 00 00 00 C0 00 00 00");
  EXPECT_FALSE(Numeric128::FromPgBinary(pg_nan).HasValue());
  EXPECT_FALSE(Numeric128::FromPgBinary("short").HasValue());
}

TEST(Numeric128Test, IntDivAndModAvoidIntermediateRounding) {
  const auto near_three = MustParse("2.999999999");
  const auto neg_near_three = MustParse("-2.999999999");
  const auto three = MustParse("3");
  const auto ten = MustParse("10");
  const auto neg_ten = MustParse("-10");
  const auto neg_three = MustParse("-3");

  const auto pos_div = Numeric128::IntDiv(near_three, three);
  const auto pos_mod = Numeric128::Mod(near_three, three);
  const auto neg_div = Numeric128::IntDiv(neg_near_three, three);
  const auto neg_mod = Numeric128::Mod(neg_near_three, three);
  const auto pos_neg_div = Numeric128::IntDiv(ten, neg_three);
  const auto pos_neg_mod = Numeric128::Mod(ten, neg_three);
  const auto neg_neg_div = Numeric128::IntDiv(neg_ten, neg_three);
  const auto neg_neg_mod = Numeric128::Mod(neg_ten, neg_three);

  ASSERT_TRUE(pos_div.HasValue());
  EXPECT_EQ(pos_div.Value(), Numeric128::Zero(0));
  ASSERT_TRUE(pos_mod.HasValue());
  EXPECT_EQ(pos_mod.Value(), near_three);

  ASSERT_TRUE(neg_div.HasValue());
  EXPECT_EQ(neg_div.Value(), Numeric128::Zero(0));
  ASSERT_TRUE(neg_mod.HasValue());
  EXPECT_EQ(neg_mod.Value(), neg_near_three);

  ASSERT_TRUE(pos_neg_div.HasValue());
  EXPECT_EQ(pos_neg_div.Value(), Numeric128::FromInt64(-3));
  ASSERT_TRUE(pos_neg_mod.HasValue());
  EXPECT_EQ(pos_neg_mod.Value(), Numeric128::FromInt64(1));

  ASSERT_TRUE(neg_neg_div.HasValue());
  EXPECT_EQ(neg_neg_div.Value(), Numeric128::FromInt64(3));
  ASSERT_TRUE(neg_neg_mod.HasValue());
  EXPECT_EQ(neg_neg_mod.Value(), Numeric128::FromInt64(-1));

  EXPECT_FALSE(Numeric128::IntDiv(ten, Numeric128::Zero(9)).HasValue());
  EXPECT_FALSE(Numeric128::Mod(ten, Numeric128::Zero(9)).HasValue());

  const auto huge = MustParse("100000000000000000000000000000", 38, 0);
  const auto tiny = MustParse("0.000000001");
  EXPECT_FALSE(Numeric128::IntDiv(huge, tiny).HasValue());
  const auto huge_mod = Numeric128::Mod(huge, tiny);
  ASSERT_TRUE(huge_mod.HasValue());
  EXPECT_TRUE(huge_mod.Value().IsZero());
}

TEST(Numeric128Test, MultiplyPreservesSumScaleUpToMaxScale) {
  const auto tiny = MustParse("0.000000001");
  const auto large_a = MustParse("100000000000000000000", 38, 9);
  const auto large_b = MustParse("100000", 38, 9);

  const auto tiny_sq = Numeric128::Multiply(tiny, tiny);
  const auto large_prod = Numeric128::Multiply(large_a, large_b);

  ASSERT_TRUE(tiny_sq.HasValue());
  EXPECT_EQ(tiny_sq.Value().Scale(), 18U);
  EXPECT_EQ(tiny_sq.Value().ToString(), "0.000000000000000001");

  ASSERT_TRUE(large_prod.HasValue());
  EXPECT_EQ(large_prod.Value().ToString(), "10000000000000000000000000");

  const auto one = Numeric128::FromInt64(1);
  const auto high_scale_divisor = MustParse("0.0000000001", 38, 10);
  const auto div_res = Numeric128::Divide(one, high_scale_divisor);
  ASSERT_TRUE(div_res.HasValue());
  EXPECT_EQ(div_res.Value().Scale(), 10U);
  EXPECT_EQ(div_res.Value().ToString(), "10000000000");
}

TEST(Numeric128Test, PgTextPreservesDeclaredScale) {
  const auto zero_s5 = Numeric128::Zero(5);
  const auto zero_s0 = Numeric128::Zero(0);
  const auto rounded_ten =
      MustParse("9.9999999999999999999999999999999999999", 38, 9);
  const auto point_three_s2 = MustParse("0.3", 10, 2);
  const auto neg_five_s3 = Numeric128::FromInt64(-5, 3);
  const auto int_val = Numeric128::FromInt64(42, 0);

  EXPECT_EQ(zero_s5.ToPgText(), "0.00000");
  EXPECT_EQ(zero_s0.ToPgText(), "0");
  EXPECT_EQ(rounded_ten.ToPgText(), "10.000000000");
  EXPECT_EQ(point_three_s2.ToPgText(), "0.30");
  EXPECT_EQ(neg_five_s3.ToPgText(), "-5.000");
  EXPECT_EQ(int_val.ToPgText(), "42");

  // GoogleSQL canonical ToString remains minimal without trailing zeros.
  EXPECT_EQ(zero_s5.ToString(), "0");
  EXPECT_EQ(rounded_ten.ToString(), "10");
  EXPECT_EQ(point_three_s2.ToString(), "0.3");
}

}  // namespace tinylamb
