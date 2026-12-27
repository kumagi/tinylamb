/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "type/collation.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cmath>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "type/interval.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

Value Ci(std::string text) {
  return Value(std::move(text))
      .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
}

Value Bin(std::string text) {
  return Value(std::move(text))
      .WithCollation(static_cast<uint8_t>(Collation::kBinary));
}

}  // namespace

// ----------------------------------------------------------------- the tag ---

TEST(CollationTest, TagRoundTripsThroughValue) {
  EXPECT_EQ(CollationOf(Value("plain")), Collation::kNone);
  EXPECT_EQ(CollationOf(Bin("b")), Collation::kBinary);
  EXPECT_EQ(CollationOf(Ci("c")), Collation::kCaseInsensitive);
  // Tag 3 is the unsigned marker, not a collation, and an unknown tag
  // degrades to the engine default rather than to a bogus collator.
  EXPECT_TRUE(Value(static_cast<int64_t>(1)).WithUnsigned().IsUnsigned());
  EXPECT_EQ(CollationOf(Value(static_cast<int64_t>(1)).WithUnsigned()),
            Collation::kNone);
  EXPECT_EQ(CollationOf(static_cast<uint8_t>(9)), Collation::kNone);
}

TEST(CollationTest, NamesRoundTripAndSpecResolution) {
  EXPECT_EQ(CollationName(Collation::kNone), "");
  EXPECT_EQ(CollationName(Collation::kBinary), "binary");
  EXPECT_EQ(CollationName(Collation::kCaseInsensitive), "und:ci");
  EXPECT_EQ(CollationFromName(""), Collation::kNone);
  EXPECT_EQ(CollationFromName("binary"), Collation::kBinary);
  EXPECT_EQ(CollationFromName("BINARY"), Collation::kBinary);
  // Every non-binary spec folds: the engine has no locale collation, so an
  // unrecognized language name behaves as case-insensitive rather than
  // silently reordering text under a rule it does not implement.
  EXPECT_EQ(CollationFromName("und:ci"), Collation::kCaseInsensitive);
  EXPECT_EQ(CollationFromName("en_US"), Collation::kCaseInsensitive);
  EXPECT_EQ(CollationFromName("czech"), Collation::kCaseInsensitive);
}

TEST(CollationTest, CollationOfSpecRejectsUnsupportedSpecs) {
  // Only 'binary' and 'und:ci' are valid collation spec names.
  EXPECT_EQ(CollationOfSpec("binary"),
            std::optional<Collation>(Collation::kBinary));
  EXPECT_EQ(CollationOfSpec("BINARY"),
            std::optional<Collation>(Collation::kBinary));
  EXPECT_EQ(CollationOfSpec("und:ci"),
            std::optional<Collation>(Collation::kCaseInsensitive));
  EXPECT_EQ(CollationOfSpec("UND:CI"),
            std::optional<Collation>(Collation::kCaseInsensitive));
  // Unknown names, typos and the empty string are unsupported.
  EXPECT_EQ(CollationOfSpec("und"), std::optional<Collation>());
  EXPECT_EQ(CollationOfSpec("und:cs"), std::optional<Collation>());
  EXPECT_EQ(CollationOfSpec("und-cl"), std::optional<Collation>());
  EXPECT_EQ(CollationOfSpec("en_US"), std::optional<Collation>());
  EXPECT_EQ(CollationOfSpec("bogus"), std::optional<Collation>());
  EXPECT_EQ(CollationOfSpec(""), std::optional<Collation>());
  EXPECT_EQ(CollationOfSpec("   "), std::optional<Collation>());
}

TEST(CollationTest, ResolveCollationFoldsWhenEitherSideAsks) {
  EXPECT_EQ(ResolveCollation(Collation::kNone, Collation::kNone),
            Collation::kNone);
  EXPECT_EQ(ResolveCollation(Collation::kBinary, Collation::kNone),
            Collation::kBinary);
  // A case-insensitive side wins over an explicit binary side, matching the
  // `=` predicate (expression/binary_expression.cpp) so filtering and
  // ordering never disagree about peers.
  EXPECT_EQ(ResolveCollation(Collation::kCaseInsensitive, Collation::kBinary),
            Collation::kCaseInsensitive);
  EXPECT_EQ(ResolveCollation(Bin("x"), Ci("x")), Collation::kCaseInsensitive);
  EXPECT_EQ(ResolveCollation(Value("x"), Ci("x")), Collation::kCaseInsensitive);
  EXPECT_EQ(ResolveCollation(Value("x"), Value("y")), Collation::kNone);
}

// ------------------------------------------------------------------- fold ----

TEST(CollationTest, FoldIsAsciiOnlySoUtf8StaysByteOrdered) {
  EXPECT_EQ(FoldCaseForCollation("AbC-1"), "abc-1");
  EXPECT_EQ(FoldCaseForCollation(""), "");
  // Non-ASCII bytes are untouched: a multi-byte code point never contains a
  // byte in 'A'..'Z' in a well-formed UTF-8 sequence, so folding cannot
  // corrupt it and the UTF-8 byte order survives.
  const std::string greek = "\xD0\x93\xD1\x80";  // "Гр"
  const std::string latin1 = "\xC3\x89";         // "É"
  EXPECT_EQ(FoldCaseForCollation(greek), greek);
  EXPECT_EQ(FoldCaseForCollation(latin1), latin1);
  // Folding cannot reach those bytes, so the text is unchanged; only the
  // collator tag is added.
  const Value folded_greek =
      ApplyCollation(Value(std::string(greek)), Collation::kCaseInsensitive);
  EXPECT_EQ(folded_greek.value.varchar_value, greek);
  EXPECT_EQ(CollationOf(folded_greek), Collation::kCaseInsensitive);
  // A non-string or a binary collation is returned unchanged.
  EXPECT_EQ(ApplyCollation(Value(7), Collation::kCaseInsensitive), Value(7));
  EXPECT_EQ(ApplyCollation(Value("Keep"), Collation::kBinary), Bin("Keep"));
}

TEST(CollationTest, ApplyCollationKeepsTheTagForDownstreamChecks) {
  const Value folded = ApplyCollation(Ci("ABC"), Collation::kCaseInsensitive);
  EXPECT_EQ(folded.type, ValueType::kVarChar);
  EXPECT_EQ(folded.value.varchar_value, "abc");
  EXPECT_EQ(CollationOf(folded), Collation::kCaseInsensitive);
  // A value with no tag of its own gains one, so the folded text still
  // reports a collator to LIKE validation and grouping.
  const Value tagged =
      ApplyCollation(Value("ABC"), Collation::kCaseInsensitive);
  EXPECT_EQ(CollationOf(tagged), Collation::kCaseInsensitive);
}

// ------------------------------------------------------------- comparison ----

TEST(CollationTest, BinaryOrderIsUtf8ByteOrderAndUnchanged) {
  // 'B' (0x42) before 'a' (0x61) under the engine default.
  EXPECT_LT(CompareWithCollation(Value("B"), Value("a")), 0);
  EXPECT_LT(CompareForOrderBy(Value("B"), Value("a")), 0);
  EXPECT_GT(CompareWithCollation(Bin("a"), Bin("B")), 0);
  // An explicit binary collator on one side resolves for the whole
  // comparison, so the untagged side is compared byte-wise against it.
  EXPECT_LT(CompareWithCollation(Bin("B"), Value("a")), 0);
  EXPECT_LT(CompareWithCollation(Value("B"), Bin("a")), 0);
}

TEST(CollationTest, CaseInsensitiveOrderIsCaseAndAccentBlindWithinAscii) {
  EXPECT_EQ(CompareWithCollation(Ci("abc"), Ci("ABC")), 0);
  EXPECT_EQ(CompareWithCollation(Ci("AbC"), Ci("aBc")), 0);
  EXPECT_LT(CompareWithCollation(Ci("a"), Ci("B")), 0);
  EXPECT_GT(CompareWithCollation(Ci("B"), Ci("a")), 0);
  // A collator on either side governs the whole comparison.
  EXPECT_EQ(CompareWithCollation(Ci("abc"), Value("ABC")), 0);
  EXPECT_EQ(CompareWithCollation(Value("abc"), Ci("ABC")), 0);
  // Case-insensitive order is NOT binary order: this is exactly why an
  // ORDER BY under one collation may not be replaced by the other.
  // CompareForOrderBy is the binary comparison and ignores the tag.
  EXPECT_GT(CompareForOrderBy(Ci("a"), Ci("B")), 0);
  EXPECT_LT(CompareWithCollation(Ci("a"), Ci("B")), 0);
}

TEST(CollationTest, NonAsciiAndIntervalTextKeepTheirExistingOrder) {
  const Value greek = Value(std::string("\xD0\x93"));  // "Г"
  const Value latin = Value(std::string("\xC5"));      // first byte of "Å"
  const Value ascii_upper = Value("Z");                // 0x5A
  // The fold cannot reach these bytes, so every collator produces the same
  // (byte) order as CompareForOrderBy.
  for (const Collation collation :
       {Collation::kNone, Collation::kBinary, Collation::kCaseInsensitive}) {
    const int expected = CompareForOrderBy(ascii_upper, greek);
    EXPECT_EQ(CompareWithCollation(ApplyCollation(ascii_upper, collation),
                                   ApplyCollation(greek, collation)),
              expected);
    EXPECT_EQ(CompareWithCollation(ApplyCollation(greek, collation),
                                   ApplyCollation(latin, collation)),
              CompareForOrderBy(greek, latin));
  }
  // Interval-shaped text sorts byte-wise (as ORDER BY always has), and a
  // case-insensitive key only folds the case of that rendering.
  const Value year = Value("1 YEAR 2 MONTHS");
  const Value months = Value("12 MONTHS");
  EXPECT_LT(CompareWithCollation(year, months), 0);
  EXPECT_LT(CompareWithCollation(Ci("1 year 2 months"), Ci("12 months")), 0);
  // A collator on a non-VARCHAR value changes nothing.
  EXPECT_EQ(CompareWithCollation(Value(static_cast<int64_t>(1)).WithUnsigned(),
                                 Value(static_cast<int64_t>(-1))),
            CompareForOrderBy(Value(static_cast<int64_t>(1)).WithUnsigned(),
                              Value(static_cast<int64_t>(-1))));
}

TEST(CollationTest, CollatedEnumStringsFallBackToByteOrder) {
  EXPECT_LT(CompareWithCollation(Value("TESTENUM0"), Value("TESTENUMNEGATIVE")),
            0);

  constexpr std::array<std::pair<std::string_view, int>, 5> kTestEnums{{
      {"TESTENUMNEGATIVE", 0},
      {"TESTENUM0", 1},
      {"TESTENUM1", 2},
      {"TESTENUM2", 3},
      {"TESTENUM2147483647", 4},
  }};
  const ScopedComplianceEnumRanks enum_scope(kTestEnums);

  EXPECT_LT(CompareWithCollation(Value("TESTENUMNEGATIVE"), Value("TESTENUM0")),
            0);
  // Once folded, the same member in another case is a peer: the fixed
  // ranking no longer applies and plain folded byte order takes over.
  EXPECT_EQ(CompareWithCollation(Ci("TESTENUM0"), Ci("testenum0")), 0);
  EXPECT_LT(CompareWithCollation(Ci("TESTENUM0"), Ci("testenum1")), 0);
}

TEST(CollationTest, CompareWithCollationIsATotalOrder) {
  std::vector<Value> values{Value(),    Value(1),   Value(-3),
                            Value(2.5), Value("a"), Value("B"),
                            Ci("b"),    Value(""),  Value::Date("2026-01-01")};
  for (const Value& a : values) {
    for (const Value& b : values) {
      const int ab = CompareWithCollation(a, b);
      EXPECT_EQ(ab, -CompareWithCollation(b, a));
      EXPECT_EQ(ab == 0, CompareWithCollation(b, a) == 0);
    }
  }
  // Total order also requires transitivity -- within one collation.  The
  // collation is resolved per pair, so a set that mixes a case-insensitive
  // value with binary ones is not a single ordering domain ("B" == ci "b"
  // and ci "b" > "a" while "B" < "a"); SQL never compares such a set under
  // one ORDER BY key, so only the binary-collation values are chained here.
  std::vector<Value> binary_values;
  binary_values.reserve(values.size());
  for (const Value& v : values) {
    if (CollationOf(v) != Collation::kCaseInsensitive) {
      binary_values.push_back(v);
    }
  }
  for (const Value& a : binary_values) {
    for (const Value& b : binary_values) {
      if (CompareWithCollation(a, b) > 0) {
        continue;
      }
      for (const Value& c : binary_values) {
        if (CompareWithCollation(b, c) > 0) {
          continue;
        }
        EXPECT_LE(CompareWithCollation(a, c), 0);
      }
    }
  }
}

TEST(CollationTest, InclusiveComparisonAcceptsCaseInsensitivePeers) {
  const Value upper = Ci("A");
  const Value lower("a");
  EXPECT_FALSE(upper < lower);
  EXPECT_FALSE(upper > lower);
  EXPECT_TRUE(upper <= lower);
  EXPECT_TRUE(upper >= lower);
  EXPECT_TRUE(lower <= upper);
  EXPECT_TRUE(lower >= upper);
  EXPECT_NE(upper, lower);
}

TEST(CollationTest, EqualUnderCollationKeepsValueEqualitySemantics) {
  EXPECT_TRUE(EqualUnderCollation(Ci("abc"), Ci("ABC")));
  EXPECT_TRUE(EqualUnderCollation(Ci("abc"), Value("ABC")));
  EXPECT_FALSE(EqualUnderCollation(Ci("abc"), Ci("abd")));
  EXPECT_FALSE(EqualUnderCollation(Value("abc"), Value("ABC")));
  // NULL is equal to NULL and to nothing else.
  EXPECT_TRUE(EqualUnderCollation(Value(), Value()));
  EXPECT_FALSE(EqualUnderCollation(Value(), Value("a")));
  // NaN, -0.0 and interval equivalence keep Value's semantics.
  const Value nan = Value(std::numeric_limits<double>::quiet_NaN());
  EXPECT_TRUE(EqualUnderCollation(nan, nan));
  EXPECT_TRUE(EqualUnderCollation(Value(0.0), Value(-0.0)));
  EXPECT_TRUE(EqualUnderCollation(
      Value::Interval(IntervalValue::Parse("2014-1 0 0:0:0")),
      Value::Interval(IntervalValue::Parse("2013-13 0 0:0:0"))));
  // ... and a case-insensitive interval pair folds like any other text.
  EXPECT_TRUE(EqualUnderCollation(Ci("1 Year"), Ci("1 year")));
}

// ------------------------------------------------------- SortKeyOrder --------

TEST(CollationTest, SortKeyOrderPlacesNullsPerTheResolvedDefault) {
  const SortKeyOrder asc{true};
  EXPECT_TRUE(asc.NullsFirst());
  EXPECT_EQ(asc.Compare(Value(), Value("a")), -1);
  EXPECT_EQ(asc.Compare(Value(), Value()), 0);
  const SortKeyOrder desc{false};
  EXPECT_FALSE(desc.NullsFirst());
  EXPECT_EQ(desc.Compare(Value(), Value("a")), 1);
  // An explicit request overrides the ASC/DESC-derived default.
  const SortKeyOrder asc_nulls_last{true, false};
  EXPECT_EQ(asc_nulls_last.Compare(Value(), Value("a")), 1);
  const SortKeyOrder desc_nulls_first{false, true};
  EXPECT_EQ(desc_nulls_first.Compare(Value(), Value("a")), -1);
}

TEST(CollationTest, SortKeyOrderDescendsNonNullOperandsExactly) {
  const SortKeyOrder asc{true, true, Collation::kCaseInsensitive};
  const SortKeyOrder desc{false, true, Collation::kCaseInsensitive};
  const std::vector<Value> values{Value("a"), Value("B"), Ci("c"), Ci("A")};
  for (const Value& a : values) {
    for (const Value& b : values) {
      EXPECT_EQ(asc.Compare(a, b), -desc.Compare(a, b));
    }
  }
  // NULL placement is independent of the direction (NULLS FIRST stays first
  // under DESC unless the query asked otherwise), so the reversal above
  // deliberately does not extend to NULL.
  EXPECT_EQ(asc.Compare(Value(), Value("a")), -1);
  EXPECT_EQ(desc.Compare(Value(), Value("a")), -1);
  const SortKeyOrder desc_nulls_last{false, false, Collation::kNone};
  EXPECT_EQ(desc_nulls_last.Compare(Value(), Value("a")), 1);
}

TEST(CollationTest, SortKeyOrderResolvesKeyAndValueCollationsTogether) {
  // A bare key with the collator on the key...
  const SortKeyOrder from_key{true, std::nullopt, Collation::kCaseInsensitive};
  EXPECT_LT(from_key.Compare(Value("a"), Value("B")), 0);
  // ... and the same key with the collator only on the value agree.
  const SortKeyOrder from_value{true};
  EXPECT_EQ(from_value.Compare(Ci("a"), Ci("B")),
            from_key.Compare(Value("a"), Value("B")));
  SortKeyOrder binary{true, std::nullopt, Collation::kBinary};
  EXPECT_LT(binary.Compare(Value("B"), Value("a")), 0);
  EXPECT_EQ(binary.Observe(Value("B")), Status::kSuccess);
  EXPECT_EQ(binary.Observe(Ci("b")), Status::kInvalidArgument);
  SortKeyOrder dynamic{true};
  EXPECT_EQ(dynamic.Observe(Value()), Status::kSuccess);
  EXPECT_EQ(dynamic.Observe(Ci("b")), Status::kSuccess);
  EXPECT_EQ(dynamic.Observe(Value("B")), Status::kInvalidArgument);
  EXPECT_LT(dynamic.Compare(Value("B"), Value("a")), 0);
  EXPECT_LT(dynamic.Compare(Value("a"), Ci("b")), 0);
  EXPECT_LT(dynamic.Compare(Value("B"), Ci("b")), 0);
}

TEST(CollationTest, MakeSortKeyOrderMatchesAnyKeyShape) {
  // Any sort key struct exposing (ascending, nulls_first, collation) builds
  // the same contract, so SortExecutor::Key, TopNExecutor::Key and the plan
  // key structs cannot diverge on the NULL default or the direction.
  struct SortKeyLike {
    bool ascending{true};
    std::optional<bool> nulls_first{std::nullopt};
    Collation collation{Collation::kNone};
  };
  const SortKeyLike key{.ascending = false,
                        .nulls_first = std::nullopt,
                        .collation = Collation::kCaseInsensitive};
  const SortKeyOrder order = MakeSortKeyOrder(key);
  EXPECT_FALSE(order.Ascending());
  EXPECT_FALSE(order.NullsFirst());
  EXPECT_EQ(order.KeyCollation(), Collation::kCaseInsensitive);
  // DESC: the fold still applies, only the direction is mirrored.
  EXPECT_GT(order.Compare(Ci("a"), Ci("B")), 0);
  EXPECT_LT(order.Compare(Ci("B"), Ci("a")), 0);
}

TEST(CollationTest, IntervalIgnoresCaseInsensitiveCollationFolding) {
  const Value interval = Value::Interval({14, 0, 0});

  const Value applied = ApplyCollation(interval, Collation::kCaseInsensitive);
  const bool equal_to_ci_text =
      EqualUnderCollation(interval, Ci("1 year 2 months"));

  EXPECT_TRUE(applied.IsInterval());
  EXPECT_EQ(applied.Collation(), 0);
  EXPECT_EQ(applied, interval);
  EXPECT_FALSE(equal_to_ci_text);
  EXPECT_TRUE(EqualUnderCollation(interval, interval));
}

TEST(CollationTest, JsonIgnoresCaseInsensitiveCollationFolding) {
  const Value json_upper = Value(R"({"Key":"Val"})").WithJson();
  const Value json_lower = Value(R"({"key":"val"})").WithJson();

  const Value applied = ApplyCollation(json_upper, Collation::kCaseInsensitive);
  const int cmp_ci = CompareUnderCollation(json_upper, json_lower,
                                           Collation::kCaseInsensitive);
  const bool eq_ci_vs_ci_plain =
      EqualUnderCollation(json_upper, Ci(R"({"key":"val"})"));
  SortKeyOrder order(true, true, Collation::kCaseInsensitive);
  const Status obs_st = order.Observe(json_upper);

  EXPECT_TRUE(applied.IsJson());
  EXPECT_EQ(applied.AsStringView(), R"({"Key":"Val"})");
  EXPECT_EQ(cmp_ci, CompareForOrderBy(json_upper, json_lower));
  EXPECT_NE(cmp_ci, 0);
  EXPECT_FALSE(eq_ci_vs_ci_plain);
  EXPECT_TRUE(EqualUnderCollation(json_upper, json_upper));
  EXPECT_EQ(obs_st, Status::kSuccess);
}

TEST(CollationTest, NestedOrderIsAStrictWeakOrderingForMixedCollations) {
  const auto s = [](Value v) { return Value::Struct({{"c", std::move(v)}}); };
  const auto a = [](std::vector<Value> v) {
    return Value::Array(std::move(v), "STRING");
  };
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const std::vector<std::vector<Value>> domains = {
      {Value(), s(Value()), s(Value("B")), s(Value("b")), s(Value("a")),
       s(Value("A")), s(Ci("b")), s(Ci("B")), s(Ci("a")), s(Bin("b")),
       s(Bin("B")), s(Value("")), s(Ci("ab")), s(Value("aB"))},
      {a({}), a({Value("B")}), a({Ci("b")}), a({Value("a")}), a({Ci("A")}),
       a({Value("B"), Value("a")}), a({Ci("B"), Value("A")}),
       a({Value(), Ci("x")}), a({Ci("b"), Ci("A")})},
      {s(Value(nan)), s(Value(-nan)), s(Value(0.0)), s(Value(-0.0)),
       s(Value(-1.5)), s(Value())},
      {s(s(Value("B"))), s(s(Ci("b"))), s(s(Value("a"))), s(a({Ci("B")})),
       s(a({Value("b")})), s(a({Value("A")}))},
      {s(Value(R"({"K":1})").WithJson()), s(Ci(R"({"k":1})")),
       s(Value(R"({"k":1})").WithJson()), s(Value("x"))}};
  const SortKeyOrder asc{true}, desc{false};
  for (const std::vector<Value>& values : domains) {
    for (const Value& x : values) {
      EXPECT_EQ(CompareWithCollation(x, x), 0) << x;
      for (const Value& y : values) {
        const int xy = CompareWithCollation(x, y);
        EXPECT_EQ(xy, -CompareWithCollation(y, x)) << x << " " << y;
        EXPECT_EQ(EqualUnderCollation(x, y), xy == 0) << x << " " << y;
        if (!x.IsNull() && !y.IsNull()) {
          EXPECT_EQ(asc.Compare(x, y), xy) << x << " " << y;
          EXPECT_EQ(desc.Compare(x, y), -xy) << x << " " << y;
        }
        for (const Value& z : values) {
          const int yz = CompareWithCollation(y, z);
          if (xy <= 0 && yz <= 0) {
            const int xz = CompareWithCollation(x, z);
            EXPECT_LE(xz, 0) << x << " " << y << " " << z;
            EXPECT_EQ(xz == 0, xy == 0 && yz == 0) << x << " " << y << " " << z;
          }
        }
      }
    }
  }
}

TEST(CollationTest, FixedCollationOrdersMixedScalarsTransitively) {
  const std::vector<Value> values{
      Value(),         Value("B"),
      Ci("b"),         Value("a"),
      Bin("A"),        Ci("A"),
      Bin("b"),        Value(""),
      Value("[b"),     Value(R"({"K":1})").WithJson(),
      Ci(R"({"k":1})")};
  for (const Collation coll :
       {Collation::kNone, Collation::kBinary, Collation::kCaseInsensitive}) {
    const SortKeyOrder order{true, true, coll};
    for (const Value& x : values) {
      for (const Value& y : values) {
        const int xy = CompareUnderCollation(x, y, coll);
        const int oxy = order.Compare(x, y);
        EXPECT_EQ(xy, -CompareUnderCollation(y, x, coll)) << x << " " << y;
        for (const Value& z : values) {
          if (xy <= 0 && CompareUnderCollation(y, z, coll) <= 0) {
            EXPECT_LE(CompareUnderCollation(x, z, coll), 0)
                << x << " " << y << " " << z;
          }
          if (oxy <= 0 && order.Compare(y, z) <= 0) {
            EXPECT_LE(order.Compare(x, z), 0) << x << " " << y << " " << z;
          }
        }
      }
    }
  }
}

TEST(CollationTest, EqualUnderCollationRecursesIntoContainers) {
  const auto s = [](Value v) { return Value::Struct({{"c", std::move(v)}}); };
  const auto arr = [](std::vector<Value> v) {
    return Value::Array(std::move(v), "STRING");
  };
  const Value nan(std::numeric_limits<double>::quiet_NaN());

  EXPECT_TRUE(EqualUnderCollation(s(Ci("a")), s(Ci("A"))));
  EXPECT_TRUE(EqualUnderCollation(s(s(Ci("a"))), s(s(Ci("A")))));
  EXPECT_TRUE(
      EqualUnderCollation(arr({Ci("a"), Value()}), arr({Ci("A"), Value()})));
  EXPECT_TRUE(EqualUnderCollation(s(nan), s(nan)));
  EXPECT_TRUE(EqualUnderCollation(s(Value(0.0)), s(Value(-0.0))));
  EXPECT_TRUE(EqualUnderCollation(s(Value()), s(Value())));
  EXPECT_FALSE(EqualUnderCollation(s(Value("a")), s(Value("A"))));
  EXPECT_FALSE(EqualUnderCollation(s(Bin("a")), s(Bin("A"))));
  EXPECT_FALSE(EqualUnderCollation(s(Value()), Value()));
  EXPECT_FALSE(EqualUnderCollation(arr({Ci("a")}), arr({Ci("a"), Ci("b")})));
  EXPECT_FALSE(EqualUnderCollation(arr({}), Value::Array({}, "INT64")));
}

TEST(CollationTest, SortKeyOrderTracksOneCollationDomainPerNestedPosition) {
  const auto pair = [](Value x, Value y) {
    return Value::Struct({{"x", std::move(x)}, {"y", std::move(y)}});
  };
  const auto arr = [](std::vector<Value> v) {
    return Value::Array(std::move(v), "STRING");
  };

  // Fields own separate domains; NULL fields and containers are neutral.
  SortKeyOrder fields{true};
  EXPECT_EQ(fields.Observe(pair(Ci("a"), Value("b"))), Status::kSuccess);
  EXPECT_EQ(fields.Observe(Value()), Status::kSuccess);
  EXPECT_EQ(fields.Observe(pair(Value(), Bin("B"))), Status::kSuccess);
  EXPECT_EQ(fields.Observe(pair(Ci("A"), Value("c"))), Status::kSuccess);
  EXPECT_EQ(fields.Observe(pair(Value("a"), Value("c"))),
            Status::kInvalidArgument);

  SortKeyOrder elements{true};
  EXPECT_EQ(elements.Observe(arr({})), Status::kSuccess);
  EXPECT_EQ(elements.Observe(arr({Ci("a"), Value(), Ci("b")})),
            Status::kSuccess);
  EXPECT_EQ(elements.Observe(arr({Ci("a"), Value("b")})),
            Status::kInvalidArgument);

  SortKeyOrder deep{true};
  EXPECT_EQ(deep.Observe(pair(arr({Value("a")}), Value(1))), Status::kSuccess);
  EXPECT_EQ(deep.Observe(pair(arr({Ci("a")}), Value(1))),
            Status::kInvalidArgument);
}

TEST(CollationTest, SortKeyOrderMergeCombinesAndRejectsDomainsSymmetrically) {
  auto make_with = [](Collation key, const std::vector<Value>& vals) {
    SortKeyOrder order{true, std::nullopt, key};
    for (const Value& v : vals) {
      EXPECT_EQ(order.Observe(v), Status::kSuccess);
    }
    return order;
  };
  auto check_pair = [&](const SortKeyOrder& a, const SortKeyOrder& b,
                        Status expected) {
    SortKeyOrder ab = a;
    SortKeyOrder ba = b;
    EXPECT_EQ(ab.Merge(b), expected);
    EXPECT_EQ(ba.Merge(a), expected);
  };

  const SortKeyOrder empty{true};
  const SortKeyOrder nulls = make_with(Collation::kNone, {Value()});
  const SortKeyOrder untagged = make_with(Collation::kNone, {Value("a")});
  const SortKeyOrder bin_dyn = make_with(Collation::kNone, {Bin("a")});
  const SortKeyOrder ci_dyn = make_with(Collation::kNone, {Ci("a")});
  const SortKeyOrder key_bin_empty{true, std::nullopt, Collation::kBinary};
  const SortKeyOrder key_bin = make_with(Collation::kBinary, {Bin("a")});
  const SortKeyOrder key_bin_untagged =
      make_with(Collation::kBinary, {Value("a")});
  const SortKeyOrder key_ci_empty{true, std::nullopt,
                                  Collation::kCaseInsensitive};
  const SortKeyOrder key_ci = make_with(Collation::kCaseInsensitive, {Ci("a")});
  const SortKeyOrder key_ci_untagged =
      make_with(Collation::kCaseInsensitive, {Value("a")});

  check_pair(empty, nulls, Status::kSuccess);
  check_pair(empty, bin_dyn, Status::kSuccess);
  check_pair(empty, ci_dyn, Status::kSuccess);
  check_pair(nulls, ci_dyn, Status::kSuccess);
  check_pair(untagged, bin_dyn, Status::kSuccess);
  check_pair(key_bin, key_bin_untagged, Status::kSuccess);
  check_pair(key_ci, key_ci_untagged, Status::kSuccess);
  check_pair(bin_dyn, bin_dyn, Status::kSuccess);
  check_pair(ci_dyn, ci_dyn, Status::kSuccess);

  check_pair(bin_dyn, ci_dyn, Status::kInvalidArgument);
  check_pair(untagged, ci_dyn, Status::kInvalidArgument);
  check_pair(key_bin_empty, key_ci_empty, Status::kInvalidArgument);
  check_pair(key_bin_empty, ci_dyn, Status::kInvalidArgument);
  check_pair(key_ci_empty, bin_dyn, Status::kInvalidArgument);

  SortKeyOrder self = ci_dyn;
  EXPECT_EQ(self.Merge(self), Status::kSuccess);

  // Merge propagates into an empty dynamic order so later conflicts still fail.
  SortKeyOrder merged_dyn{true};
  EXPECT_EQ(merged_dyn.Merge(ci_dyn), Status::kSuccess);
  EXPECT_EQ(merged_dyn.Merge(bin_dyn), Status::kInvalidArgument);

  // Nested STRUCT fields and ARRAY elements merge positionally.
  const auto pair = [](Value x, Value y) {
    return Value::Struct({{"x", std::move(x)}, {"y", std::move(y)}});
  };
  const auto arr = [](std::vector<Value> v) {
    return Value::Array(std::move(v), "STRING");
  };
  const SortKeyOrder s_left =
      make_with(Collation::kNone, {pair(Ci("a"), Value())});
  const SortKeyOrder s_right_ok =
      make_with(Collation::kNone, {pair(Value(), Bin("b"))});
  const SortKeyOrder s_right_bad =
      make_with(Collation::kNone, {pair(Value("a"), Value())});
  check_pair(s_left, s_right_ok, Status::kSuccess);
  check_pair(s_left, s_right_bad, Status::kInvalidArgument);

  SortKeyOrder s_merged = s_left;
  EXPECT_EQ(s_merged.Merge(s_right_ok), Status::kSuccess);
  EXPECT_EQ(s_merged.Observe(pair(Ci("A"), Bin("B"))), Status::kSuccess);
  EXPECT_EQ(s_merged.Observe(pair(Ci("A"), Ci("b"))), Status::kInvalidArgument);

  const SortKeyOrder a_ci = make_with(Collation::kNone, {arr({Ci("a")})});
  const SortKeyOrder a_bin = make_with(Collation::kNone, {arr({Value("b")})});
  const SortKeyOrder a_empty = make_with(Collation::kNone, {arr({})});
  check_pair(a_ci, a_empty, Status::kSuccess);
  check_pair(a_ci, a_bin, Status::kInvalidArgument);

  const SortKeyOrder d_ci =
      make_with(Collation::kNone, {pair(arr({Ci("a")}), Value(1))});
  const SortKeyOrder d_bin =
      make_with(Collation::kNone, {pair(arr({Bin("a")}), Value(1))});
  check_pair(d_ci, d_bin, Status::kInvalidArgument);
}

}  // namespace tinylamb
