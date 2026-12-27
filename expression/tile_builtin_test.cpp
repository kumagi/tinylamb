/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/tile_builtin.hpp"

#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "common/statement_deadline.hpp"
#include "common/value_type.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/exact_sum.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/partial_sum_avg_header.hpp"
#include "gtest/gtest.h"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

class StubEvalContext final : public EvaluationContext {
 public:
  StatusOr<std::vector<Value>> RunSubquery(const SelectStatement&,
                                           const Row*) override {
    return Status(StatusCode::kNotImplemented);
  }
  const AggregateResultMap* CurrentAggregates() const override {
    return nullptr;
  }
  Status GetOrAddFunction(std::string_view, int) override {
    return Status::kSuccess;
  }
};

constexpr size_t Words(uint32_t count) noexcept {
  return (static_cast<size_t>(count) + 63U) / 64U;
}

bool Bit(const std::vector<uint64_t>& bm, uint32_t r) {
  return ((bm[r / 64U] >> (r % 64U)) & 1U) != 0U;
}

void ExpectValuesEqualExact(const Value& actual, const Value& expected) {
  ASSERT_EQ(actual.type, expected.type)
      << "actual=" << actual << " expected=" << expected;
  EXPECT_EQ(actual.IsUnsigned(), expected.IsUnsigned());
  EXPECT_EQ(actual.IsJson(), expected.IsJson());
  EXPECT_EQ(actual.Collation(), expected.Collation());
  if (expected.type == ValueType::kDouble &&
      std::isnan(expected.value.double_value)) {
    EXPECT_TRUE(std::isnan(actual.value.double_value));
    return;
  }
  EXPECT_EQ(actual, expected);
  if (expected.type == ValueType::kNumeric) {
    EXPECT_EQ(actual.AsNumeric().RawHi(), expected.AsNumeric().RawHi());
    EXPECT_EQ(actual.AsNumeric().RawLo(), expected.AsNumeric().RawLo());
    EXPECT_EQ(actual.AsNumeric().Scale(), expected.AsNumeric().Scale());
  }
}

void ExpectTileMatchesAstValues(ScalarFunctionId id,
                                const std::vector<std::vector<Value>>& rows,
                                EvaluationContext* eval_ctx = nullptr,
                                const TileBuiltinSpec* spec = nullptr,
                                uint64_t expected_err_mask = 0U) {
  const uint32_t n = static_cast<uint32_t>(rows.size());
  const uint32_t arity = n > 0 ? static_cast<uint32_t>(rows[0].size()) : 0U;
  std::vector<std::vector<Value>> cols(arity, std::vector<Value>(n));
  std::vector<TileColView> views(arity);
  for (uint32_t a = 0; a < arity; ++a) {
    for (uint32_t r = 0; r < n; ++r) {
      cols[a][r] = rows[r][a];
    }
    views[a] = TileColView{.data = cols[a].data(),
                           .null_bitmap = nullptr,
                           .type = ValueType::kNull,
                           .encoding = TileColEncoding::kValue};
  }
  std::vector<Value> out_vals(n, Value(int64_t{-999}));
  std::vector<uint64_t> out_nulls(Words(n), ~uint64_t{0});
  std::vector<uint64_t> err_mask(Words(n), ~uint64_t{0});
  TileColOut out{.data = out_vals.data(),
                 .null_bitmap = out_nulls.data(),
                 .type = ValueType::kNull,
                 .encoding = TileColEncoding::kValue};
  LambStageArena arena;
  Status first_err;

  const uint32_t rc = TinylambCallBuiltinTileWithSpec(
      id, spec, views.empty() ? nullptr : views.data(), arity, nullptr, n, &out,
      err_mask.data(), &arena, eval_ctx, &first_err);

  ASSERT_EQ(rc, kTileBuiltinOk)
      << "id=" << static_cast<uint16_t>(id)
      << " status=" << ToString(TileResultToStatusCode(rc)) << " "
      << first_err.GetMessage();
  const std::string fn_name((spec != nullptr && spec->function_name != nullptr)
                                ? std::string_view(spec->function_name)
                                : ScalarFunctionName(id));
  const Schema empty_schema;
  const Row empty_row;
  bool saw_first = false;
  for (uint32_t r = 0; r < n; ++r) {
    std::vector<Expression> expr_args;
    expr_args.reserve(arity);
    for (uint32_t a = 0; a < arity; ++a) {
      expr_args.push_back(ConstantValueExp(rows[r][a]));
    }
    FunctionCallExpression call(fn_name, std::move(expr_args));
    StatusOr<Value> ast =
        eval_ctx != nullptr
            ? call.TryEvaluate(empty_row, empty_schema, *eval_ctx)
            : call.TryEvaluate(empty_row, empty_schema);
    if (!ast.HasValue()) {
      EXPECT_TRUE(((expected_err_mask >> r) & 1U) != 0U)
          << "unexpected AST error for " << fn_name << " row=" << r << ": "
          << ast.GetStatus().GetMessage();
      EXPECT_TRUE(Bit(err_mask, r)) << fn_name << " row=" << r;
      EXPECT_TRUE(Bit(out_nulls, r)) << fn_name << " row=" << r;
      EXPECT_TRUE(out_vals[r].IsNull()) << fn_name << " row=" << r;
      if (!saw_first) {
        saw_first = true;
        EXPECT_EQ(first_err.GetCode(), ast.GetStatus().GetCode());
      }
    } else {
      EXPECT_FALSE(((expected_err_mask >> r) & 1U) != 0U)
          << "expected AST error for " << fn_name << " row=" << r;
      EXPECT_FALSE(Bit(err_mask, r)) << fn_name << " row=" << r;
      if (ast.Value().IsNull()) {
        EXPECT_TRUE(Bit(out_nulls, r)) << fn_name << " row=" << r;
        EXPECT_TRUE(out_vals[r].IsNull()) << fn_name << " row=" << r;
      } else {
        EXPECT_FALSE(Bit(out_nulls, r)) << fn_name << " row=" << r;
        ExpectValuesEqualExact(out_vals[r], ast.Value());
      }
    }
  }
}

TEST(TileBuiltinTest, RegistryCoversAll286DeclaredIdsAndRejectsMissingSpecs) {
  using enum ScalarFunctionId;

  EXPECT_EQ(TileBuiltinRegistry::kTotalDeclaredCount, 287U);
  EXPECT_EQ(TileBuiltinRegistry::Entries().size(), 287U);
  EXPECT_FALSE(SupportsTileBuiltin(kUnknown));
  EXPECT_EQ(DescribeTileBuiltin(kUnknown).kind, TileBuiltinKind::kUnsupported);
  EXPECT_FALSE(SupportsTileBuiltin(static_cast<ScalarFunctionId>(9999)));

  const std::array<ScalarFunctionId, 7> dedicated{
      kCoalesce, kIf, kIferror, kIfnull, kIserror, kNullif, kNulliferror};
  uint64_t err = 0;
  TileColOut null_out{.encoding = TileColEncoding::kNull};
  for (ScalarFunctionId id : dedicated) {
    EXPECT_FALSE(SupportsTileBuiltin(id));
    EXPECT_EQ(DescribeTileBuiltin(id).kind, TileBuiltinKind::kDedicatedControl);
    EXPECT_EQ(
        TileResultToStatusCode(TinylambCallBuiltinTile(
            id, nullptr, 0, nullptr, 1, &null_out, &err, nullptr, nullptr)),
        StatusCode::kInvalidArgument);
  }

  for (const TileBuiltinInfo& entry : TileBuiltinRegistry::Entries()) {
    if (entry.kind == TileBuiltinKind::kDirect) {
      ASSERT_FALSE(entry.canonical_name.empty())
          << static_cast<uint16_t>(entry.id);
      EXPECT_EQ(LookupScalarFunctionId(entry.canonical_name), entry.id)
          << entry.canonical_name;
    } else if (TileBuiltinRequiresSpec(entry.id)) {
      EXPECT_EQ(TileResultToStatusCode(
                    TinylambCallBuiltinTile(entry.id, nullptr, 0, nullptr, 1,
                                            &null_out, &err, nullptr, nullptr)),
                StatusCode::kInvalidArgument)
          << static_cast<uint16_t>(entry.id);
    }
  }
  EXPECT_TRUE(DescribeTileBuiltin(kInternalBetween).short_circuits_rhs);
  EXPECT_FALSE(DescribeTileBuiltin(kAbs).short_circuits_rhs);

  // Every one of the 152 remaining ScalarFunctionIds inventoried in
  // docs/ir/78-verification.md §7 must be supported by the tile ABI.
  const std::array<std::string_view, 150> named_150{
      // Internal & protobuf (19).
      "$proto_enum_guard",
      "$proto_field_guard",
      "$proto_repeated_guard",
      "__between",
      "__bool_tag__",
      "__cast_vector",
      "__get_extension",
      "__get_field_safe",
      "__pipe_concat",
      "__proto_new",
      "__proto_set",
      "__quantified__",
      "__row_struct",
      "__safe_cast_vector",
      "__struct_json__",
      "__struct_set",
      "__value_table_proto",
      "__value_table_proto_existing",
      "__value_table_value",
      // Array, position & vector (20).
      "array_concat",
      "array_element_offset",
      "array_element_ordinal",
      "array_element_safe_offset",
      "array_element_safe_ordinal",
      "array_first",
      "array_includes",
      "array_includes_all",
      "array_includes_any",
      "array_is_distinct",
      "array_last",
      "array_length",
      "array_reverse",
      "array_slice",
      "array_to_string",
      "cosine_distance",
      "element",
      "euclidean_distance",
      "offset",
      "ordinal",
      // JSON & lax conversions (25).
      "json_array",
      "json_array_length",
      "json_exists",
      "json_extract",
      "json_extract_array",
      "json_extract_scalar",
      "json_extract_string_array",
      "json_insert",
      "json_keys",
      "json_object",
      "json_query",
      "json_query_array",
      "json_remove",
      "json_replace",
      "json_set",
      "json_type",
      "json_value",
      "json_value_array",
      "lax_bool",
      "lax_float64",
      "lax_int64",
      "lax_string",
      "parse_json",
      "to_json",
      "to_json_string",
      // Temporal, date & interval (46 named + 2 dynamic EXTRACT below = 48).
      "current_date",
      "current_datetime",
      "current_time",
      "current_timestamp",
      "date",
      "date_add",
      "date_bucket",
      "date_sub",
      "datetime",
      "datetime_add",
      "datetime_bucket",
      "datetime_diff",
      "datetime_sub",
      "datetime_trunc",
      "extract_date",
      "extract_datetime",
      "extract_time",
      "format_date",
      "format_datetime",
      "format_time",
      "format_timestamp",
      "generate_date_array",
      "generate_timestamp_array",
      "justify_days",
      "justify_hours",
      "justify_interval",
      "make_interval",
      "parse_date",
      "parse_datetime",
      "parse_time",
      "parse_timestamp",
      "time",
      "time_add",
      "time_diff",
      "time_sub",
      "time_trunc",
      "timestamp",
      "timestamp_add",
      "timestamp_bucket",
      "timestamp_diff",
      "timestamp_sub",
      "timestamp_trunc",
      "unix_micros",
      "unix_millis",
      "unix_seconds",
      "week",
      // Regex (3).
      "byte_regexp_extract_all",
      "regexp_extract_all",
      "regexp_extract_groups",
      // Context, RNG & explicit error (5).
      "current_user",
      "error",
      "rand",
      "session_user",
      "user",
      // Remaining string, conversion & misc (32).
      "bit_cast_to_int64",
      "bit_cast_to_uint64",
      "bool",
      "chr",
      "code_points_to_bytes",
      "code_points_to_string",
      "collate",
      "edit_distance",
      "farm_fingerprint",
      "float64",
      "format",
      "generate_array",
      "generate_series",
      "generate_uuid",
      "get_field",
      "hll_count.extract",
      "initcap",
      "int64",
      "md5",
      "normalize",
      "normalize_and_casefold",
      "pi",
      "search_substring",
      "sha1",
      "sha256",
      "sha512",
      "soundex",
      "split",
      "split_substr",
      "string",
      "to_code_points",
      "translate",
  };
  std::set<ScalarFunctionId> seen;
  for (std::string_view name : named_150) {
    const ScalarFunctionId id = LookupScalarFunctionId(name);
    ASSERT_NE(id, kUnknown) << name;
    EXPECT_TRUE(SupportsTileBuiltin(id)) << name;
    EXPECT_TRUE(seen.insert(id).second) << "duplicate " << name;
  }
  EXPECT_TRUE(SupportsTileBuiltin(kExtractWeekWithParam));
  EXPECT_TRUE(SupportsTileBuiltin(kExtractOther));
  EXPECT_TRUE(seen.insert(kExtractWeekWithParam).second);
  EXPECT_TRUE(seen.insert(kExtractOther).second);
  EXPECT_EQ(seen.size(), 152U);
}

TEST(TileBuiltinTest, InactiveMaskSkipsReadsAndErrorsAcrossEdgeLengths) {
  for (uint32_t count : {0U, 1U, 63U, 64U, 65U, 127U, 128U, 129U}) {
    SCOPED_TRACE(count);
    const size_t words = Words(count);
    // Pre-fill active_mask with dirty trailing bits beyond `count`.
    std::vector<uint64_t> active(words, 0U);
    if (words > 0 && (count % 64U) != 0U) {
      active.back() = ~((uint64_t{1} << (count % 64U)) - 1U);
    }
    const uint64_t valid_tail = (words == 0 || (count % 64U) == 0U)
                                    ? ~uint64_t{0}
                                    : ((uint64_t{1} << (count % 64U)) - 1U);

    // 1. ERROR() with null input pointers must neither dereference nor fail.
    TileColView null_ptr_arg{.data = nullptr,
                             .null_bitmap = nullptr,
                             .type = ValueType::kVarChar,
                             .encoding = TileColEncoding::kStringSlice};
    std::vector<int64_t> out_i64(count, 0x12345678LL);
    std::vector<uint64_t> out_nulls(words, 0xAAAAAAAAAAAAAAAAULL);
    std::vector<uint64_t> err_mask(words, 0xAAAAAAAAAAAAAAAAULL);
    TileColOut out{
        .data = out_i64.empty() ? nullptr : out_i64.data(),
        .null_bitmap = out_nulls.empty() ? nullptr : out_nulls.data(),
        .type = ValueType::kInt64,
        .encoding = TileColEncoding::kInt64};

    const uint32_t rc_err = TinylambCallBuiltinTile(
        ScalarFunctionId::kError, &null_ptr_arg, 1,
        active.empty() ? nullptr : active.data(), count, &out,
        err_mask.empty() ? nullptr : err_mask.data(), nullptr, nullptr);

    EXPECT_EQ(rc_err, kTileBuiltinOk);
    for (size_t w = 0; w < words; ++w) {
      const uint64_t expected_null =
          (w + 1 == words) ? valid_tail : ~uint64_t{0};
      EXPECT_EQ(err_mask[w], 0U);
      EXPECT_EQ(out_nulls[w], expected_null);
    }
    for (uint32_t r = 0; r < count; ++r) {
      EXPECT_EQ(out_i64[r], 0);
    }

    // 2. Malformed constant interval literal is never parsed when all inactive.
    TileBuiltinSpec bad_iv{.interval_unit = "day",
                           .interval_raw_amount = "not-an-interval"};
    TileColView null_date{.data = nullptr,
                          .null_bitmap = nullptr,
                          .type = ValueType::kDate,
                          .encoding = TileColEncoding::kInt64};
    std::vector<int64_t> out_dates(count, 42);
    TileColOut date_out{
        .data = out_dates.empty() ? nullptr : out_dates.data(),
        .null_bitmap = out_nulls.empty() ? nullptr : out_nulls.data(),
        .type = ValueType::kDate,
        .encoding = TileColEncoding::kInt64};
    EXPECT_EQ(TinylambCallBuiltinTileWithSpec(
                  ScalarFunctionId::kDateAdd, &bad_iv, &null_date, 1,
                  active.empty() ? nullptr : active.data(), count, &date_out,
                  err_mask.empty() ? nullptr : err_mask.data(), nullptr,
                  nullptr, nullptr),
              kTileBuiltinOk);

    // 3. Mixed active/inactive: active 10/2 succeeds, inactive 1/0 skipped.
    std::vector<int64_t> num(count, 1), den(count, 0);
    std::vector<uint64_t> mixed(words, 0U);
    for (uint32_t r = 0; r < count; ++r) {
      if (r == 0 || r == 62 || r == 63 || r == 64 || r == count - 1) {
        mixed[r / 64U] |= uint64_t{1} << (r % 64U);
        num[r] = 10 * static_cast<int64_t>(r + 1);
        den[r] = 2;
      }
    }
    if (words > 0 && (count % 64U) != 0U) {
      mixed.back() |= ~valid_tail;
    }
    std::array<TileColView, 2> div_args{
        TileColView{.data = num.data(),
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64},
        TileColView{.data = den.data(),
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64},
    };
    out_i64.assign(count, -777);
    out_nulls.assign(words, ~uint64_t{0});
    err_mask.assign(words, ~uint64_t{0});

    EXPECT_EQ(
        TinylambCallBuiltinTile(
            ScalarFunctionId::kDiv, div_args.data(), 2,
            mixed.empty() ? nullptr : mixed.data(), count, &out,
            err_mask.empty() ? nullptr : err_mask.data(), nullptr, nullptr),
        kTileBuiltinOk);
    for (size_t w = 0; w < words; ++w) {
      EXPECT_EQ(err_mask[w], 0U);
      const uint64_t mask = (w + 1 == words) ? valid_tail : ~uint64_t{0};
      EXPECT_EQ(out_nulls[w] & ~mask, 0U);
    }
    for (uint32_t r = 0; r < count; ++r) {
      if (Bit(mixed, r)) {
        EXPECT_FALSE(Bit(out_nulls, r));
        EXPECT_EQ(out_i64[r], 5 * static_cast<int64_t>(r + 1));
      } else {
        EXPECT_TRUE(Bit(out_nulls, r));
        EXPECT_EQ(out_i64[r], 0);
      }
    }
  }
}

TEST(TileBuiltinTest, InactiveVolatileBuiltinsDoNotAllocateOrPopulate) {
  constexpr uint32_t kCount = 65;
  const size_t kWords = Words(kCount);
  std::vector<double> rand_vals(kCount, 999.0);
  std::vector<uint64_t> out_nulls(kWords, ~uint64_t{0});
  std::vector<uint64_t> err_mask(kWords, ~uint64_t{0});
  TileColOut rand_out{.data = rand_vals.data(),
                      .null_bitmap = out_nulls.data(),
                      .type = ValueType::kDouble,
                      .encoding = TileColEncoding::kDouble};
  std::vector<uint64_t> active{uint64_t{0b10101}, uint64_t{1}};

  ASSERT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kRand, nullptr, 0,
                                    active.data(), kCount, &rand_out,
                                    err_mask.data(), nullptr, nullptr),
            kTileBuiltinOk);

  size_t populated = 0;
  for (uint32_t r = 0; r < kCount; ++r) {
    if (r == 0 || r == 2 || r == 4 || r == 64) {
      EXPECT_FALSE(Bit(out_nulls, r));
      EXPECT_GE(rand_vals[r], 0.0);
      EXPECT_LT(rand_vals[r], 1.0);
      ++populated;
    } else {
      EXPECT_TRUE(Bit(out_nulls, r));
      EXPECT_EQ(rand_vals[r], 0.0);
    }
  }
  EXPECT_EQ(populated, 4U);
  EXPECT_EQ(out_nulls[1] & ~uint64_t{1}, 0U);
  EXPECT_EQ(err_mask[0], 0U);
  EXPECT_EQ(err_mask[1], 0U);

  // GENERATE_UUID emits a 36B non-inline string; with active_mask == 0, both
  // arena == nullptr and a tight 16B limited grant succeed with zero bytes
  // used.
  std::vector<StringSlice> uuids(kCount);
  std::vector<uint64_t> all_zero{0U, 0U};
  TileColOut uuid_out{.data = uuids.data(),
                      .null_bitmap = out_nulls.data(),
                      .type = ValueType::kVarChar,
                      .encoding = TileColEncoding::kStringSlice};

  EXPECT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kGenerateUuid, nullptr, 0,
                                    all_zero.data(), kCount, &uuid_out,
                                    err_mask.data(), nullptr, nullptr),
            kTileBuiltinOk);

  QueryMemoryCoordinator coord(nullptr);
  auto tiny_or = coord.AcquireGrant(16);
  ASSERT_TRUE(tiny_or.HasValue());
  QueryMemoryGrant tiny_grant = tiny_or.MoveValue();
  ASSERT_FALSE(tiny_grant.Unlimited());
  LambStageArena arena(&tiny_grant);

  EXPECT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kGenerateUuid, nullptr, 0,
                                    all_zero.data(), kCount, &uuid_out,
                                    err_mask.data(), &arena, nullptr),
            kTileBuiltinOk);
  EXPECT_EQ(tiny_grant.UsedBytes(), 0U);
  EXPECT_EQ(arena.GetStatus(), Status::kSuccess);
}

TEST(TileBuiltinTest,
     SqlErrorsPopulateErrMaskWhileFatalErrorsAbortImmediately) {
  // 1. SQL errors on rows 1 and 3; rows 0, 2 succeed; row 4 inactive.
  std::array<int64_t, 5> num{20, 1, 30, 5, 9};
  std::array<int64_t, 5> den{4, 0, 6, 0, 0};
  std::array<TileColView, 2> args{
      TileColView{.data = num.data(),
                  .type = ValueType::kInt64,
                  .encoding = TileColEncoding::kInt64},
      TileColView{.data = den.data(),
                  .type = ValueType::kInt64,
                  .encoding = TileColEncoding::kInt64},
  };
  uint64_t active = 0b01111ULL;
  std::array<int64_t, 5> out_vals{-1, -1, -1, -1, -1};
  uint64_t out_nulls = ~uint64_t{0}, err_mask = ~uint64_t{0};
  TileColOut out{.data = out_vals.data(),
                 .null_bitmap = &out_nulls,
                 .type = ValueType::kInt64,
                 .encoding = TileColEncoding::kInt64};
  Status first_err;

  const uint32_t rc = TinylambCallBuiltinTileWithSpec(
      ScalarFunctionId::kDiv, nullptr, args.data(), 2, &active, 5, &out,
      &err_mask, nullptr, nullptr, &first_err);

  EXPECT_EQ(rc, kTileBuiltinOk);
  EXPECT_EQ(err_mask, 0b01010ULL);
  EXPECT_EQ(out_nulls, 0b11010ULL);
  EXPECT_EQ(out_vals[0], 5);
  EXPECT_EQ(out_vals[1], 0);
  EXPECT_EQ(out_vals[2], 5);
  EXPECT_EQ(out_vals[3], 0);
  EXPECT_EQ(out_vals[4], 0);
  EXPECT_FALSE(first_err.ok());

  // 2. Fatal OOM in LambStageArena (not folded into err_mask).
  QueryMemoryCoordinator coord(nullptr);
  auto tight_or = coord.AcquireGrant(16);
  ASSERT_TRUE(tight_or.HasValue());
  QueryMemoryGrant tight = tight_or.MoveValue();
  LambStageArena tight_arena(&tight);
  StringSlice pat = StringSlice::MakeInline("abcd");
  int64_t rep = 1024;
  std::array<TileColView, 2> rep_args{
      TileColView{.data = &pat,
                  .type = ValueType::kVarChar,
                  .encoding = TileColEncoding::kStringSlice},
      TileColView{.data = &rep,
                  .type = ValueType::kInt64,
                  .encoding = TileColEncoding::kInt64},
  };
  StringSlice rep_out_slice = StringSlice::MakeInline("dirty");
  uint64_t rep_null = 0, rep_err = ~uint64_t{0};
  TileColOut rep_out{.data = &rep_out_slice,
                     .null_bitmap = &rep_null,
                     .type = ValueType::kVarChar,
                     .encoding = TileColEncoding::kStringSlice};
  Status oom_status;

  const uint32_t oom_rc = TinylambCallBuiltinTileWithSpec(
      ScalarFunctionId::kRepeat, nullptr, rep_args.data(), 2, nullptr, 1,
      &rep_out, &rep_err, &tight_arena, nullptr, &oom_status);

  EXPECT_EQ(TileResultToStatusCode(oom_rc), StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(rep_err, 0U);
  EXPECT_EQ(tight_arena.GetStatus().GetCode(),
            StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(oom_status.GetCode(), StatusCode::kMemoryLimitExceeded);

  // 3. Fatal kCorrupt on out-of-range kTime / kTimestamp / kDecimal64.
  int64_t bad_time = kTimeMaxNanos + 1;
  TileColView bad_time_view{.data = &bad_time,
                            .type = ValueType::kTime,
                            .encoding = TileColEncoding::kInt64};
  int64_t dummy_i = 0;
  uint64_t dummy_null = 0, dummy_err = ~uint64_t{0};
  TileColOut dummy_out{.data = &dummy_i,
                       .null_bitmap = &dummy_null,
                       .type = ValueType::kInt64,
                       .encoding = TileColEncoding::kInt64};
  EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                ScalarFunctionId::kExtractHour, &bad_time_view, 1, nullptr, 1,
                &dummy_out, &dummy_err, nullptr, nullptr)),
            StatusCode::kCorrupt);
  EXPECT_EQ(dummy_err, 0U);

  TimestampValue bad_ts{0, 1'000'000'000, 0};
  TileColView bad_ts_view{.data = &bad_ts,
                          .type = ValueType::kTimestamp,
                          .encoding = TileColEncoding::kTimestamp};
  EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                ScalarFunctionId::kUnixSeconds, &bad_ts_view, 1, nullptr, 1,
                &dummy_out, &dummy_err, nullptr, nullptr)),
            StatusCode::kCorrupt);
  EXPECT_EQ(dummy_err, 0U);

  int64_t bad_dec64 = kDecimal64MaxUnscaled + 1;
  TileColView bad_dec_view{.data = &bad_dec64,
                           .type = ValueType::kNumeric,
                           .encoding = TileColEncoding::kDecimal64,
                           .decimal_scale = 2};
  EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                ScalarFunctionId::kSign, &bad_dec_view, 1, nullptr, 1,
                &dummy_out, &dummy_err, nullptr, nullptr)),
            StatusCode::kCorrupt);
  EXPECT_EQ(dummy_err, 0U);

  // 4. Fatal kQueryCanceled via thread cancel flag (and eval_ctx restored).
  StubEvalContext eval_ctx;
  double dummy_d = 0.0;
  TileColOut dbl_out{.data = &dummy_d,
                     .null_bitmap = &dummy_null,
                     .type = ValueType::kDouble,
                     .encoding = TileColEncoding::kDouble};
  std::atomic<bool> cancel_flag{true};
  {
    ScopedStatementDeadline deadline(0, &cancel_flag);
    uint64_t c_err = 0;
    EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                  ScalarFunctionId::kPi, nullptr, 0, nullptr, 1, &dbl_out,
                  &c_err, nullptr, &eval_ctx)),
              StatusCode::kQueryCanceled);
  }
  EXPECT_EQ(ActiveThreadEvaluationContext(), nullptr);

  // 5. Missing arena is fatal for >12B string output, allowed for <=12B inline.
  int64_t short_rep = 2;
  rep_args[1].data = &short_rep;
  EXPECT_EQ(
      TinylambCallBuiltinTile(ScalarFunctionId::kRepeat, rep_args.data(), 2,
                              nullptr, 1, &rep_out, &rep_err, nullptr, nullptr),
      kTileBuiltinOk);
  EXPECT_EQ(rep_out_slice.View(), "abcdabcd");

  rep_args[1].data = &rep;
  EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                ScalarFunctionId::kRepeat, rep_args.data(), 2, nullptr, 1,
                &rep_out, &rep_err, nullptr, nullptr)),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(rep_err, 0U);

  // 6. Output signedness mismatch fails closed (never folded into err_mask).
  int64_t one = 1;
  TileColView one_view{.data = &one,
                       .type = ValueType::kInt64,
                       .encoding = TileColEncoding::kInt64};
  EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                ScalarFunctionId::kBitCastToUint64, &one_view, 1, nullptr, 1,
                &dummy_out, &dummy_err, nullptr, nullptr)),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(dummy_err, 0U);

  // 7. Mismatched spec->function_name cannot spoof another builtin ID.
  TileBuiltinSpec spoof{.function_name = "error"};
  EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTileWithSpec(
                ScalarFunctionId::kExtractWeekWithParam, &spoof, nullptr, 0,
                nullptr, 1, &dummy_out, &dummy_err, nullptr, nullptr, nullptr)),
            StatusCode::kInvalidArgument);

  // 8. kNull output encoding rejects non-NULL results without setting err_mask.
  TileColOut null_only_out{.encoding = TileColEncoding::kNull};
  dummy_err = ~uint64_t{0};
  EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                ScalarFunctionId::kAbs, &one_view, 1, nullptr, 1,
                &null_only_out, &dummy_err, nullptr, nullptr)),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(dummy_err, 0U);

  // 9. Bool-tag and collation mismatches fail closed without setting err_mask.
  dummy_err = ~uint64_t{0};
  EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                ScalarFunctionId::kInternalBoolTag, &one_view, 1, nullptr, 1,
                &dummy_out, &dummy_err, nullptr, nullptr)),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(dummy_err, 0U);
  TileColOut bool_tag_out = dummy_out;
  bool_tag_out.flags = kTileColFlagBoolTag;
  EXPECT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kInternalBoolTag,
                                    &one_view, 1, nullptr, 1, &bool_tag_out,
                                    &dummy_err, nullptr, nullptr),
            kTileBuiltinOk);

  StringSlice ab = StringSlice::MakeInline("Ab");
  StringSlice ci = StringSlice::MakeInline("und:ci");
  std::array<TileColView, 2> col_args{
      TileColView{.data = &ab,
                  .type = ValueType::kVarChar,
                  .encoding = TileColEncoding::kStringSlice},
      TileColView{.data = &ci,
                  .type = ValueType::kVarChar,
                  .encoding = TileColEncoding::kStringSlice},
  };
  StringSlice col_res{};
  TileColOut plain_str{.data = &col_res,
                       .null_bitmap = &dummy_null,
                       .type = ValueType::kVarChar,
                       .encoding = TileColEncoding::kStringSlice};
  dummy_err = ~uint64_t{0};
  EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                ScalarFunctionId::kCollate, col_args.data(), 2, nullptr, 1,
                &plain_str, &dummy_err, nullptr, nullptr)),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(dummy_err, 0U);
  plain_str.collation = static_cast<uint8_t>(Collation::kCaseInsensitive);
  EXPECT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kCollate, col_args.data(),
                                    2, nullptr, 1, &plain_str, &dummy_err,
                                    nullptr, nullptr),
            kTileBuiltinOk);
  EXPECT_EQ(col_res.View(), "Ab");
}

TEST(TileBuiltinTest, NativeEncodingsConstantBroadcastAndAllNullMatchAst) {
  LambStageArena arena;

  // 1. kDecimal64 and kDecimal128 inputs + kNumeric128 / kDecimal64 outputs.
  {
    std::array<int64_t, 3> d64{-125, 0, 350};
    uint64_t in_null = 0b010ULL;
    TileColView view{.data = d64.data(),
                     .null_bitmap = &in_null,
                     .type = ValueType::kNumeric,
                     .encoding = TileColEncoding::kDecimal64,
                     .decimal_scale = 2};
    std::array<int64_t, 3> out_d64{-9, -9, -9};
    uint64_t out_null = 0, err = 0;
    TileColOut out{.data = out_d64.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kNumeric,
                   .encoding = TileColEncoding::kDecimal64,
                   .decimal_scale = 2};

    ASSERT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kAbs, &view, 1, nullptr,
                                      3, &out, &err, &arena, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(err, 0U);
    EXPECT_EQ(out_null, 0b010ULL);
    EXPECT_EQ(out_d64[0], 125);
    EXPECT_EQ(out_d64[1], 0);
    EXPECT_EQ(out_d64[2], 350);

    auto wide_or = Numeric128::Parse("-12345678901234567890.1234", 38, 4);
    ASSERT_TRUE(wide_or.HasValue());
    const Decimal128Bits bits = Decimal128Bits::FromNumeric(wide_or.Value());
    TileColView wview{.data = &bits,
                      .type = ValueType::kNumeric,
                      .encoding = TileColEncoding::kDecimal128,
                      .decimal_scale = 4};
    Numeric128 out_num{};
    TileColOut wout{.data = &out_num,
                    .null_bitmap = &out_null,
                    .type = ValueType::kNumeric,
                    .encoding = TileColEncoding::kNumeric128};
    ASSERT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kAbs, &wview, 1,
                                      nullptr, 1, &wout, &err, &arena, nullptr),
              kTileBuiltinOk);
    auto ast = ExecuteFunction("abs", {Value::Numeric(wide_or.Value())});
    ASSERT_TRUE(ast.HasValue());
    EXPECT_EQ(out_num, ast.Value().AsNumeric());
    EXPECT_EQ(out_num.Scale(), 4U);

    Decimal128Bits out_d128{};
    TileColOut d128_out{.data = &out_d128,
                        .null_bitmap = &out_null,
                        .type = ValueType::kNumeric,
                        .encoding = TileColEncoding::kDecimal128,
                        .decimal_scale = 4};
    ASSERT_EQ(
        TinylambCallBuiltinTile(ScalarFunctionId::kAbs, &wview, 1, nullptr, 1,
                                &d128_out, &err, &arena, nullptr),
        kTileBuiltinOk);
    EXPECT_EQ(out_d128.ToNumeric(4), ast.Value().AsNumeric());
  }

  // 2. Uncommitted all-NULL column (data == nullptr) + constant broadcast.
  {
    uint64_t all_null = 0b11ULL;
    TileColView uncomm{.data = nullptr,
                       .null_bitmap = &all_null,
                       .type = ValueType::kVarChar,
                       .encoding = TileColEncoding::kStringSlice};
    std::array<int64_t, 2> lens{99, 99};
    uint64_t out_null = 0, err = 0;
    TileColOut out{.data = lens.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kLength, &uncomm, 1,
                                      nullptr, 2, &out, &err, &arena, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(out_null, 0b11ULL);
    EXPECT_EQ(lens[0], 0);
    EXPECT_EQ(lens[1], 0);

    std::array<StringSlice, 2> inputs{StringSlice::MakeInline("alpha"),
                                      StringSlice::MakeInline("beta")};
    const std::string sep_str = "-const-suffix-long";
    StringSlice sep = StringSlice::MakePointer(
        sep_str.data(), static_cast<uint32_t>(sep_str.size()));
    std::array<TileColView, 2> cargs{
        TileColView{.data = inputs.data(),
                    .type = ValueType::kVarChar,
                    .encoding = TileColEncoding::kStringSlice},
        TileColView{.data = &sep,
                    .type = ValueType::kVarChar,
                    .encoding = TileColEncoding::kStringSlice,
                    .flags = kTileColFlagConstant},
    };
    std::array<StringSlice, 2> res{};
    TileColOut cout{.data = res.data(),
                    .null_bitmap = &out_null,
                    .type = ValueType::kVarChar,
                    .encoding = TileColEncoding::kStringSlice};
    ASSERT_EQ(
        TinylambCallBuiltinTile(ScalarFunctionId::kConcat, cargs.data(), 2,
                                nullptr, 2, &cout, &err, &arena, nullptr),
        kTileBuiltinOk);
    EXPECT_EQ(res[0].View(), "alpha-const-suffix-long");
    EXPECT_EQ(res[1].View(), "beta-const-suffix-long");
  }

  // 3. U3 native temporal encodings: kTimestamp, kDatetime, kTime, kInterval.
  {
    std::array<TimestampValue, 2> ts{TimestampValue{1'700'000'000, 123'000, 0},
                                     TimestampValue{}};
    uint64_t ts_null = 0b10ULL;
    TileColView ts_view{.data = ts.data(),
                        .null_bitmap = &ts_null,
                        .type = ValueType::kTimestamp,
                        .encoding = TileColEncoding::kTimestamp};
    std::array<int64_t, 2> micros{0, 0};
    uint64_t out_null = 0, err = 0;
    TileColOut m_out{.data = micros.data(),
                     .null_bitmap = &out_null,
                     .type = ValueType::kInt64,
                     .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(
        TinylambCallBuiltinTile(ScalarFunctionId::kUnixMicros, &ts_view, 1,
                                nullptr, 2, &m_out, &err, &arena, nullptr),
        kTileBuiltinOk);
    EXPECT_EQ(out_null, 0b10ULL);
    EXPECT_EQ(micros[0], 1'700'000'000'000'123LL);

    std::array<IntervalValue, 1> iv{IntervalValue{0, 35, 0}};
    TileColView iv_view{.data = iv.data(),
                        .type = ValueType::kInterval,
                        .encoding = TileColEncoding::kInterval};
    std::array<IntervalValue, 1> iv_res{};
    TileColOut iv_out{.data = iv_res.data(),
                      .null_bitmap = &out_null,
                      .type = ValueType::kInterval,
                      .encoding = TileColEncoding::kInterval};
    ASSERT_EQ(
        TinylambCallBuiltinTile(ScalarFunctionId::kJustifyDays, &iv_view, 1,
                                nullptr, 1, &iv_out, &err, &arena, nullptr),
        kTileBuiltinOk);
    auto ast = ExecuteFunction("justify_days", {Value::Interval(iv[0])});
    ASSERT_TRUE(ast.HasValue());
    EXPECT_EQ(iv_res[0], ast.Value().AsInterval());

    // kTime input -> kStringSlice output.
    int64_t tm = 3'661'000'000'000LL;  // 01:01:01
    StringSlice fmt = StringSlice::MakeInline("%H:%M:%S");
    std::array<TileColView, 2> targs{
        TileColView{.data = &fmt,
                    .type = ValueType::kVarChar,
                    .encoding = TileColEncoding::kStringSlice},
        TileColView{.data = &tm,
                    .type = ValueType::kTime,
                    .encoding = TileColEncoding::kInt64},
    };
    StringSlice tfmt_out{};
    TileColOut tout{.data = &tfmt_out,
                    .null_bitmap = &out_null,
                    .type = ValueType::kVarChar,
                    .encoding = TileColEncoding::kStringSlice};
    ASSERT_EQ(
        TinylambCallBuiltinTile(ScalarFunctionId::kFormatTime, targs.data(), 2,
                                nullptr, 1, &tout, &err, &arena, nullptr),
        kTileBuiltinOk);
    EXPECT_EQ(tfmt_out.View(), "01:01:01");

    // kTimestamp and kDatetime output encodings.
    TimestampValue ts_out_val{};
    TileColOut ts_out{.data = &ts_out_val,
                      .null_bitmap = &out_null,
                      .type = ValueType::kTimestamp,
                      .encoding = TileColEncoding::kTimestamp};
    StringSlice unit_day = StringSlice::MakeInline("DAY");
    std::array<TileColView, 2> trunc_args{
        TileColView{.data = &ts[0],
                    .type = ValueType::kTimestamp,
                    .encoding = TileColEncoding::kTimestamp},
        TileColView{.data = &unit_day,
                    .type = ValueType::kVarChar,
                    .encoding = TileColEncoding::kStringSlice,
                    .flags = kTileColFlagConstant},
    };
    ASSERT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kTimestampTrunc,
                                      trunc_args.data(), 2, nullptr, 1, &ts_out,
                                      &err, &arena, nullptr),
              kTileBuiltinOk);
    auto ts_ast = ExecuteFunction("timestamp_trunc",
                                  {Value::Timestamp(ts[0]), Value("DAY")});
    ASSERT_TRUE(ts_ast.HasValue());
    EXPECT_EQ(ts_out_val, ts_ast.Value().AsTimestamp());

    TimestampValue dt_out_val{};
    TileColOut dt_out{.data = &dt_out_val,
                      .null_bitmap = &out_null,
                      .type = ValueType::kDatetime,
                      .encoding = TileColEncoding::kTimestamp};
    ASSERT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kExtractDatetime,
                                      &trunc_args[0], 1, nullptr, 1, &dt_out,
                                      &err, &arena, nullptr),
              kTileBuiltinOk);
    auto dt_ast =
        ExecuteFunction("extract_datetime", {Value::Timestamp(ts[0])});
    ASSERT_TRUE(dt_ast.HasValue());
    EXPECT_EQ(dt_out_val, dt_ast.Value().AsDatetime());
  }

  // 4. UINT64 and JSON output flags + BYTES (with embedded NUL).
  {
    int64_t x = -1;
    TileColView xv{.data = &x,
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64};
    int64_t u = 0;
    uint64_t out_null = 0, err = 0;
    TileColOut uout{.data = &u,
                    .null_bitmap = &out_null,
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64,
                    .flags = kTileColFlagUnsigned};
    ASSERT_EQ(
        TinylambCallBuiltinTile(ScalarFunctionId::kBitCastToUint64, &xv, 1,
                                nullptr, 1, &uout, &err, &arena, nullptr),
        kTileBuiltinOk);
    EXPECT_EQ(u, -1);

    StringSlice jtxt = StringSlice::MakeInline("{\"k\":1}");
    TileColView jv{.data = &jtxt,
                   .type = ValueType::kVarChar,
                   .encoding = TileColEncoding::kStringSlice};
    StringSlice jres{};
    TileColOut jout{.data = &jres,
                    .null_bitmap = &out_null,
                    .type = ValueType::kVarChar,
                    .encoding = TileColEncoding::kStringSlice,
                    .flags = kTileColFlagJson};
    ASSERT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kParseJson, &jv, 1,
                                      nullptr, 1, &jout, &err, &arena, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(jres.View(), "{\"k\":1}");

    const std::string raw_bytes("a\0b", 3);
    StringSlice bv_slice = StringSlice::MakeInline(raw_bytes);
    TileColView bv{.data = &bv_slice,
                   .type = ValueType::kBytes,
                   .encoding = TileColEncoding::kStringSlice};
    StringSlice sha_out{};
    TileColOut bout{.data = &sha_out,
                    .null_bitmap = &out_null,
                    .type = ValueType::kBytes,
                    .encoding = TileColEncoding::kStringSlice};
    ASSERT_EQ(TinylambCallBuiltinTile(ScalarFunctionId::kSha256, &bv, 1,
                                      nullptr, 1, &bout, &err, &arena, nullptr),
              kTileBuiltinOk);
    auto ast = ExecuteFunction("sha256", {Value::Bytes(raw_bytes)});
    ASSERT_TRUE(ast.HasValue());
    EXPECT_EQ(sha_out.View(),
              std::string_view(ast.Value().value.varchar_value));
  }
}

TEST(TileBuiltinTest, SpecBuiltinsAndRemaining152CategoriesMatchAst) {
  using enum ScalarFunctionId;
  LambStageArena arena;
  StubEvalContext eval_ctx;

  // Dynamic EXTRACT (kNeedsFunctionName, case-insensitive normalization).
  {
    const Value d = Value::DateFromDays(19'723);  // 2024-01-01 (Monday)
    for (const char* spelling :
         {"extract_week(monday)", "EXTRACT_WEEK(MONDAY)"}) {
      TileBuiltinSpec spec{.function_name = spelling};
      ExpectTileMatchesAstValues(kExtractWeekWithParam, {{d}, {Value{}}},
                                 &eval_ctx, &spec);
    }
  }

  // Temporal interval functions (kNeedsIntervalArg).
  {
    const std::array<int64_t, 3> days{19'723, 0, 19'753};
    const uint64_t d_null = 0b010ULL;
    TileColView d_view{.data = days.data(),
                       .null_bitmap = &d_null,
                       .type = ValueType::kDate,
                       .encoding = TileColEncoding::kInt64};
    std::array<int64_t, 3> res{0, 0, 0};
    uint64_t out_null = 0, err = 0;
    TileColOut out{.data = res.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kDate,
                   .encoding = TileColEncoding::kInt64};

    // Constant interval amount.
    TileBuiltinSpec const_spec{.interval_unit = "month",
                               .interval_amount = 1,
                               .flags = kTileSpecConstInterval};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(kDateAdd, &const_spec, &d_view, 1,
                                              nullptr, 3, &out, &err, &arena,
                                              &eval_ctx, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(err, 0U);
    EXPECT_EQ(out_null, 0b010ULL);
    for (size_t r : {size_t{0}, size_t{2}}) {
      FunctionCallExpression call(
          "date_add", {ConstantValueExp(Value::DateFromDays(days[r])),
                       std::make_shared<IntervalExpression>(1, "month")});
      auto ast = call.TryEvaluate(Row{}, Schema{});
      ASSERT_TRUE(ast.HasValue());
      EXPECT_EQ(res[r], ast.Value().AsDateDays());
    }

    // Dynamic per-row INT64 amount (including NULL amount).
    std::array<int64_t, 3> amts{5, 1, 0};
    uint64_t amt_null = 0b100ULL;
    std::array<TileColView, 2> dyn_args{
        d_view,
        TileColView{.data = amts.data(),
                    .null_bitmap = &amt_null,
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64},
    };
    TileBuiltinSpec dyn_spec{.interval_unit = "day"};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(
                  kDateSub, &dyn_spec, dyn_args.data(), 2, nullptr, 3, &out,
                  &err, &arena, nullptr, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(out_null, 0b110ULL);
    EXPECT_EQ(res[0], days[0] - 5);

    // 3-arg DATE_BUCKET with constant interval width and explicit origin.
    int64_t origin = 19'723;
    std::array<TileColView, 2> bargs{
        d_view,
        TileColView{.data = &origin,
                    .type = ValueType::kDate,
                    .encoding = TileColEncoding::kInt64,
                    .flags = kTileColFlagConstant},
    };
    TileBuiltinSpec bspec{.interval_unit = "day",
                          .interval_amount = 7,
                          .flags = kTileSpecConstInterval};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(kDateBucket, &bspec, bargs.data(),
                                              2, nullptr, 3, &out, &err, &arena,
                                              nullptr, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(out_null, 0b010ULL);
    FunctionCallExpression bcall(
        "date_bucket", {ConstantValueExp(Value::DateFromDays(days[2])),
                        std::make_shared<IntervalExpression>(7, "day"),
                        ConstantValueExp(Value::DateFromDays(origin))});
    auto bast = bcall.TryEvaluate(Row{}, Schema{});
    ASSERT_TRUE(bast.HasValue());
    EXPECT_EQ(res[2], bast.Value().AsDateDays());

    // TIME_ADD with dynamic NULL amount and invalid unit still matches AST.
    int64_t t_val = 3'600'000'000'000LL;
    uint64_t null_amt = 1ULL;
    std::array<TileColView, 2> t_args{
        TileColView{.data = &t_val,
                    .type = ValueType::kTime,
                    .encoding = TileColEncoding::kInt64},
        TileColView{.data = nullptr,
                    .null_bitmap = &null_amt,
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64},
    };
    int64_t t_res = -1;
    uint64_t t_null = 0, t_err = 0;
    TileColOut t_out{.data = &t_res,
                     .null_bitmap = &t_null,
                     .type = ValueType::kTime,
                     .encoding = TileColEncoding::kInt64};
    TileBuiltinSpec bad_unit{.interval_unit = "century"};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(
                  kTimeAdd, &bad_unit, t_args.data(), 2, nullptr, 1, &t_out,
                  &t_err, &arena, &eval_ctx, nullptr),
              kTileBuiltinOk);
    FunctionCallExpression tcall(
        "time_add", {ConstantValueExp(Value::TimeFromNanos(t_val)),
                     FunctionCallExp("make_interval",
                                     {ConstantValueExp(Value{}),
                                      ConstantValueExp(Value("century"))})});
    auto tast = tcall.TryEvaluate(Row{}, Schema{}, eval_ctx);
    EXPECT_FALSE(tast.HasValue());
    EXPECT_EQ(t_err, 1U);
    EXPECT_EQ(t_null, 1U);

    // Dynamic valid TIME_ADD delegates through make_interval(amt, unit).
    int64_t two_hours = 2;
    t_args[1] = TileColView{.data = &two_hours,
                            .type = ValueType::kInt64,
                            .encoding = TileColEncoding::kInt64};
    TileBuiltinSpec hour_unit{.interval_unit = "hour"};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(
                  kTimeAdd, &hour_unit, t_args.data(), 2, nullptr, 1, &t_out,
                  &t_err, &arena, &eval_ctx, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(t_err, 0U);
    EXPECT_EQ(t_null, 0U);
    EXPECT_EQ(t_res, t_val + 2 * 3'600'000'000'000LL);
  }

  // Row struct (kNeedsRowSchema).
  {
    const Schema rschema("t", {Column("a", ValueType::kInt64),
                               Column("b", ValueType::kVarChar)});
    std::array<int64_t, 2> a_vals{10, 20};
    std::array<StringSlice, 2> b_vals{StringSlice::MakeInline("hi"),
                                      StringSlice::MakeInline("bye")};
    std::array<TileColView, 2> rcols{
        TileColView{.data = a_vals.data(),
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64},
        TileColView{.data = b_vals.data(),
                    .type = ValueType::kVarChar,
                    .encoding = TileColEncoding::kStringSlice},
    };
    StringSlice alias = StringSlice::MakeInline("t");
    TileColView alias_view{.data = &alias,
                           .type = ValueType::kVarChar,
                           .encoding = TileColEncoding::kStringSlice,
                           .flags = kTileColFlagConstant};
    std::array<Value, 2> out_structs{};
    uint64_t out_null = 0, err = 0;
    TileColOut out{.data = out_structs.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kStruct,
                   .encoding = TileColEncoding::kValue};
    TileBuiltinSpec spec{.row_schema = &rschema, .row_cols = rcols.data()};

    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(kInternalRowStruct, &spec,
                                              &alias_view, 1, nullptr, 2, &out,
                                              &err, &arena, &eval_ctx, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(out_null, 0U);
    EXPECT_EQ(err, 0U);
    FunctionCallExpression rcall("__row_struct",
                                 {ConstantValueExp(Value("t"))});
    for (size_t r = 0; r < 2; ++r) {
      auto ast = rcall.TryEvaluate(
          Row({Value(a_vals[r]), Value(std::string(b_vals[r].View()))}),
          rschema, eval_ctx);
      ASSERT_TRUE(ast.HasValue());
      ExpectValuesEqualExact(out_structs[r], ast.Value());
    }
  }

  // Representative parity sweep across all 7 remaining §7 categories.
  const Value arr =
      Value::Array({Value(int64_t{3}), Value(int64_t{1})}, "INT64");
  const Value arr2 = Value::Array({Value(int64_t{2})}, "INT64");
  const Value jdoc = Value(R"({"a":42,"b":"ok"})").WithJson();
  const Value st = Value::Struct({{"x", Value(int64_t{7})}});
  const Value d = Value::DateFromDays(19'723);
  const Value ts = Value::Timestamp({1'700'000'000, 500'000, 0});
  const Value dt = Value::Datetime({1'700'000'000, 0, 0});
  const Value tm = Value::TimeFromNanos(3'600'000'000'000LL);

  // Internal/proto.
  ExpectTileMatchesAstValues(
      kInternalBetween,
      {{Value(int64_t{5}), Value(int64_t{1}), Value(int64_t{10})},
       {Value(int64_t{0}), Value(int64_t{1}), Value(int64_t{10})},
       {Value{}, Value(int64_t{1}), Value(int64_t{10})}});
  ExpectTileMatchesAstValues(kInternalBoolTag,
                             {{Value(int64_t{2})}, {Value(int64_t{0})}});
  ExpectTileMatchesAstValues(
      kInternalPipeConcat,
      {{Value::Array({Value("a"), Value("b")}, "STRING"), Value("-")}});
  ExpectTileMatchesAstValues(kInternalStructJson,
                             {{Value("k"), Value(int64_t{9})}});
  ExpectTileMatchesAstValues(kInternalGetFieldSafe,
                             {{st, Value("x")}, {Value{}, Value("x")}});
  ExpectTileMatchesAstValues(kInternalStructSet,
                             {{jdoc, Value("a"), Value(int64_t{99})}});

  // Array, position & vector.
  ExpectTileMatchesAstValues(kArrayLength, {{arr}, {Value{}}});
  ExpectTileMatchesAstValues(kArrayReverse, {{arr}});
  ExpectTileMatchesAstValues(kArrayConcat, {{arr, arr2}});
  ExpectTileMatchesAstValues(kArrayFirst, {{arr}});
  ExpectTileMatchesAstValues(kArrayLast, {{arr}});
  ExpectTileMatchesAstValues(kArrayIncludes, {{arr, Value(int64_t{1})}});
  ExpectTileMatchesAstValues(kArrayIsDistinct, {{arr}});
  ExpectTileMatchesAstValues(kArrayElementOffset, {{arr, Value(int64_t{0})}});
  ExpectTileMatchesAstValues(kArrayElementSafeOffset,
                             {{arr, Value(int64_t{9})}});
  ExpectTileMatchesAstValues(
      kArrayToString,
      {{Value::Array({Value("a"), Value("b")}, "STRING"), Value(",")}});
  const Value da1 = Value::Array({Value(1.0), Value(0.0)}, "DOUBLE");
  const Value da2 = Value::Array({Value(0.0), Value(1.0)}, "DOUBLE");
  auto v1 = ExecuteFunction("__cast_vector", {da1, Value(int64_t{2})});
  auto v2 = ExecuteFunction("__cast_vector", {da2, Value(int64_t{2})});
  ASSERT_TRUE(v1.HasValue() && v2.HasValue());
  ExpectTileMatchesAstValues(kCosineDistance, {{v1.Value(), v2.Value()}});
  ExpectTileMatchesAstValues(kEuclideanDistance, {{da1, da2}});

  // JSON & lax conversions.
  ExpectTileMatchesAstValues(kParseJson, {{Value(R"({"x":1})")}, {Value{"{"}}},
                             nullptr, nullptr, 0b10ULL);
  ExpectTileMatchesAstValues(kToJson, {{Value(int64_t{7})}});
  ExpectTileMatchesAstValues(kToJsonString, {{jdoc}});
  ExpectTileMatchesAstValues(kJsonType, {{jdoc}});
  ExpectTileMatchesAstValues(kJsonValue, {{jdoc, Value("$.b")}});
  ExpectTileMatchesAstValues(kJsonExtractScalar, {{jdoc, Value("$.a")}});
  ExpectTileMatchesAstValues(kJsonExists, {{jdoc, Value("$.a")}});
  ExpectTileMatchesAstValues(kJsonKeys, {{jdoc}});
  ExpectTileMatchesAstValues(kJsonArray, {{Value(int64_t{1}), Value("a")}});
  ExpectTileMatchesAstValues(kJsonObject, {{Value("k"), Value(int64_t{2})}});
  ExpectTileMatchesAstValues(kLaxInt64, {{Value("42")}, {Value("nope")}});
  ExpectTileMatchesAstValues(kLaxFloat64, {{Value("3.5")}});
  ExpectTileMatchesAstValues(kLaxBool, {{Value("true")}});
  ExpectTileMatchesAstValues(kLaxString, {{Value(int64_t{12})}});

  // Temporal & interval (incl. eval_ctx for CURRENT_* / DATE_TRUNC / *_DIFF).
  ExpectTileMatchesAstValues(kExtractDate, {{ts}}, &eval_ctx);
  ExpectTileMatchesAstValues(kExtractDatetime, {{ts}}, &eval_ctx);
  ExpectTileMatchesAstValues(kExtractTime, {{dt}}, &eval_ctx);
  ExpectTileMatchesAstValues(kDateTrunc, {{d, Value("MONTH")}}, &eval_ctx);
  ExpectTileMatchesAstValues(kDatetimeDiff, {{dt, dt, Value("SECOND")}},
                             &eval_ctx);
  ExpectTileMatchesAstValues(kTimeDiff, {{tm, tm, Value("SECOND")}}, &eval_ctx);
  ExpectTileMatchesAstValues(kUnixSeconds, {{ts}});
  ExpectTileMatchesAstValues(kUnixMillis, {{ts}});
  ExpectTileMatchesAstValues(kUnixMicros, {{ts}});
  ExpectTileMatchesAstValues(kFormatDate, {{Value("%Y-%m-%d"), d}});
  ExpectTileMatchesAstValues(kParseDate,
                             {{Value("%Y-%m-%d"), Value("2024-02-29")}});
  ExpectTileMatchesAstValues(kMakeInterval,
                             {{Value(int64_t{1}), Value("DAY")}});
  ExpectTileMatchesAstValues(
      kJustifyInterval,
      {{Value::Interval(IntervalValue{0, 0, 90'000'000'000'000LL})}});

  // Regex (3 remaining IDs).
  ExpectTileMatchesAstValues(kRegexpExtractAll,
                             {{Value("a1b22"), Value("[0-9]+")}});
  ExpectTileMatchesAstValues(kByteRegexpExtractAll,
                             {{Value::Bytes("a1b22"), Value::Bytes("[0-9]+")}});
  ExpectTileMatchesAstValues(
      kRegexpExtractGroups,
      {{Value("ab-12"), Value("(?P<a>[a-z]+)-(?P<b>[0-9]+)")}});

  // Context & error (pass eval_ctx and confirm restoration).
  ExpectTileMatchesAstValues(kUser, {{}}, &eval_ctx);
  ExpectTileMatchesAstValues(kSessionUser, {{}}, &eval_ctx);
  ExpectTileMatchesAstValues(kCurrentUser, {{}}, &eval_ctx);
  ExpectTileMatchesAstValues(kError, {{Value("boom")}}, nullptr, nullptr,
                             0b1ULL);
  {
    std::array<Value, 1> out_v{};
    uint64_t out_null = 0, err = 0;
    TileColOut out{.data = out_v.data(),
                   .null_bitmap = &out_null,
                   .encoding = TileColEncoding::kValue};
    for (ScalarFunctionId cid :
         {kCurrentDate, kCurrentDatetime, kCurrentTime, kCurrentTimestamp}) {
      EXPECT_EQ(TinylambCallBuiltinTile(cid, nullptr, 0, nullptr, 1, &out, &err,
                                        &arena, &eval_ctx),
                kTileBuiltinOk);
      EXPECT_EQ(err, 0U);
      EXPECT_EQ(out_null, 0U);
      EXPECT_FALSE(out_v[0].IsNull());
    }
  }
  EXPECT_EQ(ActiveThreadEvaluationContext(), nullptr);

  // Remaining string, conversion & misc.
  ExpectTileMatchesAstValues(kChr, {{Value(int64_t{65})}});
  ExpectTileMatchesAstValues(kToCodePoints, {{Value("AZ")}});
  ExpectTileMatchesAstValues(
      kCodePointsToString,
      {{Value::Array({Value(int64_t{65}), Value(int64_t{66})}, "INT64")}});
  ExpectTileMatchesAstValues(kCollate, {{Value("Ab"), Value("und:ci")}});
  ExpectTileMatchesAstValues(kEditDistance,
                             {{Value("kitten"), Value("sitting")}});
  ExpectTileMatchesAstValues(kFarmFingerprint, {{Value("hello")}});
  ExpectTileMatchesAstValues(kFormat,
                             {{Value("%s=%d"), Value("x"), Value(int64_t{3})}});
  ExpectTileMatchesAstValues(kGenerateArray,
                             {{Value(int64_t{1}), Value(int64_t{3})}});
  ExpectTileMatchesAstValues(kGetField, {{st, Value("x")}});
  ExpectTileMatchesAstValues(kInitcap, {{Value("hello world")}});
  ExpectTileMatchesAstValues(kMd5, {{Value("abc")}});
  ExpectTileMatchesAstValues(kSha1, {{Value("abc")}});
  ExpectTileMatchesAstValues(kSha256, {{Value("abc")}});
  ExpectTileMatchesAstValues(kSha512, {{Value("abc")}});
  ExpectTileMatchesAstValues(kPi, {{}});
  ExpectTileMatchesAstValues(kSoundex, {{Value("Robert")}});
  ExpectTileMatchesAstValues(kSplit, {{Value("a,b,c"), Value(",")}});
  ExpectTileMatchesAstValues(kSplitSubstr,
                             {{Value("a,b,c"), Value(","), Value(int64_t{2})}});
  ExpectTileMatchesAstValues(kTranslate,
                             {{Value("abc"), Value("ac"), Value("13")}});
  ExpectTileMatchesAstValues(kInt64, {{Value("123").WithJson()}});
  ExpectTileMatchesAstValues(kFloat64, {{Value("1.25").WithJson()}});
  ExpectTileMatchesAstValues(kBool, {{Value("true").WithJson()}});
  ExpectTileMatchesAstValues(kString, {{d}});
}

TEST(TileBuiltinTest, TypedInt64AndDateKernelsMatchAstAcrossMultiWordTiles) {
  using enum ScalarFunctionId;
  LambStageArena arena;
  constexpr uint32_t kRows = 130;
  std::vector<int64_t> col_a(kRows);
  std::vector<int64_t> col_b(kRows);
  std::vector<uint64_t> null_a(Words(kRows), 0ULL);
  std::vector<uint64_t> null_b(Words(kRows), 0ULL);
  std::vector<uint64_t> active(Words(kRows), ~uint64_t{0});
  for (uint32_t r = 0; r < kRows; ++r) {
    col_a[r] = static_cast<int64_t>(r) - 65;
    col_b[r] = static_cast<int64_t>((r % 7U) + 1U);
  }
  col_a[70] = std::numeric_limits<int64_t>::min();
  col_b[70] = -1;
  col_b[71] = 0;
  col_b[72] = -3;
  col_b[73] = 64;
  col_a[74] = std::numeric_limits<int64_t>::max();
  col_b[74] = 10;
  null_a[1] |= uint64_t{1} << 11U;     // row 75
  null_b[1] |= uint64_t{1} << 12U;     // row 76
  active[1] &= ~(uint64_t{1} << 13U);  // row 77 inactive
  col_a[77] = std::numeric_limits<int64_t>::min();
  col_b[77] = 0;

  auto check_unary = [&](ScalarFunctionId id, const std::vector<int64_t>& in,
                         const std::vector<uint64_t>& in_null,
                         ValueType in_type, ValueType out_type,
                         uint32_t in_flags = 0U, uint32_t out_flags = 0U) {
    TileColView v{.data = in.data(),
                  .null_bitmap = in_null.data(),
                  .type = in_type,
                  .encoding = TileColEncoding::kInt64,
                  .flags = in_flags};
    std::vector<int64_t> out_data(kRows, -777);
    std::vector<uint64_t> out_null(Words(kRows), ~uint64_t{0});
    std::vector<uint64_t> err(Words(kRows), ~uint64_t{0});
    TileColOut out{.data = out_data.data(),
                   .null_bitmap = out_null.data(),
                   .type = out_type,
                   .encoding = TileColEncoding::kInt64,
                   .flags = out_flags};
    Status first_err;

    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(id, nullptr, &v, 1, active.data(),
                                              kRows, &out, err.data(), &arena,
                                              nullptr, &first_err),
              kTileBuiltinOk);

    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < kRows; ++r) {
      if (!Bit(active, r)) {
        EXPECT_FALSE(Bit(err, r)) << fn << " row=" << r;
        EXPECT_TRUE(Bit(out_null, r)) << fn << " row=" << r;
        EXPECT_EQ(out_data[r], 0) << fn << " row=" << r;
        continue;
      }
      Value arg;
      if (!Bit(in_null, r)) {
        if (in_type == ValueType::kDate) {
          arg = Value::DateFromDays(in[r]);
        } else {
          arg = Value(in[r]);
          if ((in_flags & kTileColFlagUnsigned) != 0U) arg.SetUnsigned();
        }
      }
      auto ast = ExecuteFunction(fn, {arg});
      if (!ast.HasValue()) {
        EXPECT_TRUE(Bit(err, r)) << fn << " row=" << r;
        EXPECT_TRUE(Bit(out_null, r)) << fn << " row=" << r;
        EXPECT_EQ(out_data[r], 0) << fn << " row=" << r;
      } else if (ast.Value().IsNull()) {
        EXPECT_FALSE(Bit(err, r)) << fn << " row=" << r;
        EXPECT_TRUE(Bit(out_null, r)) << fn << " row=" << r;
        EXPECT_EQ(out_data[r], 0) << fn << " row=" << r;
      } else {
        EXPECT_FALSE(Bit(err, r)) << fn << " row=" << r;
        EXPECT_FALSE(Bit(out_null, r)) << fn << " row=" << r;
        const int64_t exp = out_type == ValueType::kDate
                                ? ast.Value().AsDateDays()
                                : ast.Value().value.int_value;
        EXPECT_EQ(out_data[r], exp) << fn << " row=" << r;
      }
    }
  };

  for (ScalarFunctionId id :
       {kAbs, kSign, kBitCount, kCeil, kFloor, kRound, kTrunc, kSafeNegate}) {
    check_unary(id, col_a, null_a, ValueType::kInt64, ValueType::kInt64);
  }
  check_unary(kAbs, col_a, null_a, ValueType::kInt64, ValueType::kInt64,
              kTileColFlagUnsigned, kTileColFlagUnsigned);
  check_unary(kSign, col_a, null_a, ValueType::kInt64, ValueType::kInt64,
              kTileColFlagUnsigned, 0U);
  check_unary(kBitCount, col_a, null_a, ValueType::kInt64, ValueType::kInt64,
              kTileColFlagUnsigned, 0U);
  check_unary(kUnixDate, col_b, null_b, ValueType::kDate, ValueType::kInt64);
  check_unary(kDateFromUnixDate, col_a, null_a, ValueType::kInt64,
              ValueType::kDate);

  auto check_binary = [&](ScalarFunctionId id, bool const_rhs) {
    std::array<TileColView, 2> views{
        TileColView{.data = col_a.data(),
                    .null_bitmap = null_a.data(),
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64},
        TileColView{.data = col_b.data(),
                    .null_bitmap = null_b.data(),
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64,
                    .flags = const_rhs ? kTileColFlagConstant : 0U},
    };
    std::vector<int64_t> out_data(kRows, -777);
    std::vector<uint64_t> out_null(Words(kRows), ~uint64_t{0});
    std::vector<uint64_t> err(Words(kRows), ~uint64_t{0});
    TileColOut out{.data = out_data.data(),
                   .null_bitmap = out_null.data(),
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64};

    ASSERT_EQ(TinylambCallBuiltinTile(id, views.data(), 2, active.data(), kRows,
                                      &out, err.data(), &arena, nullptr),
              kTileBuiltinOk);

    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < kRows; ++r) {
      if (!Bit(active, r)) {
        EXPECT_TRUE(Bit(out_null, r)) << fn << " row=" << r;
        EXPECT_EQ(out_data[r], 0) << fn << " row=" << r;
        continue;
      }
      const uint32_t bi = const_rhs ? 0U : r;
      const Value va = Bit(null_a, r) ? Value{} : Value(col_a[r]);
      const Value vb = Bit(null_b, bi) ? Value{} : Value(col_b[bi]);
      auto ast = ExecuteFunction(fn, {va, vb});
      if (!ast.HasValue()) {
        EXPECT_TRUE(Bit(err, r)) << fn << " row=" << r;
        EXPECT_TRUE(Bit(out_null, r)) << fn << " row=" << r;
        EXPECT_EQ(out_data[r], 0) << fn << " row=" << r;
      } else if (ast.Value().IsNull()) {
        EXPECT_FALSE(Bit(err, r)) << fn << " row=" << r;
        EXPECT_TRUE(Bit(out_null, r)) << fn << " row=" << r;
        EXPECT_EQ(out_data[r], 0) << fn << " row=" << r;
      } else {
        EXPECT_FALSE(Bit(err, r)) << fn << " row=" << r;
        EXPECT_FALSE(Bit(out_null, r)) << fn << " row=" << r;
        EXPECT_EQ(out_data[r], ast.Value().value.int_value)
            << fn << " row=" << r;
      }
    }
  };

  for (ScalarFunctionId id :
       {kDiv, kMod, kInternalBitAnd, kInternalBitOr, kInternalBitXor,
        kInternalShiftLeft, kInternalShiftRight, kSafeAdd, kSafeSubtract,
        kSafeMultiply, kRound, kTrunc}) {
    check_binary(id, false);
    check_binary(id, true);
  }
}

TEST(TileBuiltinTest, TypedDoubleAndTimestampKernelsMatchAst) {
  using enum ScalarFunctionId;
  LambStageArena arena;
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  std::vector<double> d0 = {-0.0,   0.0,    -1.5,  2.5,   1e308, -1.0,
                            0.5,    -2.0,   qnan,  inf,   -inf,  800.0,
                            -1e308, 123.45, 0.005, -2.675};
  std::vector<double> d1 = {0.0, 2.0, 0.5,  -1.0, 1e308, 0.5,  2.0,  3.0,
                            1.0, inf, -2.0, 1.0,  1e308, 10.0, -0.0, 2.0};
  std::vector<int64_t> digits = {0, 1, 2, -1, 3, 0, 2, 0,
                                 1, 2, 0, 0,  2, 1, 2, 2};
  const uint32_t n = static_cast<uint32_t>(d0.size());
  uint64_t null0 = uint64_t{1} << 15U;
  uint64_t active = (~uint64_t{0}) & ~(uint64_t{1} << 14U);

  TileColView v0{.data = d0.data(),
                 .null_bitmap = &null0,
                 .type = ValueType::kDouble,
                 .encoding = TileColEncoding::kDouble};
  TileColView v1{.data = d1.data(),
                 .type = ValueType::kDouble,
                 .encoding = TileColEncoding::kDouble};
  TileColView vd{.data = digits.data(),
                 .type = ValueType::kInt64,
                 .encoding = TileColEncoding::kInt64};

  auto check_double_eq = [&](double actual, double expected, const char* fn,
                             uint32_t r) {
    if (std::isnan(expected)) {
      EXPECT_TRUE(std::isnan(actual)) << fn << " row=" << r;
    } else {
      EXPECT_EQ(std::bit_cast<uint64_t>(actual),
                std::bit_cast<uint64_t>(expected))
          << fn << " row=" << r << " actual=" << actual
          << " expected=" << expected;
    }
  };

  for (ScalarFunctionId id :
       {kAbs,  kSign, kCeil, kFloor, kSafeNegate, kRound, kTrunc,   kSqrt,
        kCbrt, kLn,   kLog,  kLog10, kExp,        kCosh,  kSinh,    kSin,
        kCos,  kTan,  kAtan, kTanh,  kAsin,       kAcos,  kRadians, kDegrees}) {
    std::vector<double> out_d(n, -99.0);
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_d.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kDouble,
                   .encoding = TileColEncoding::kDouble};

    ASSERT_EQ(TinylambCallBuiltinTile(id, &v0, 1, &active, n, &out, &err,
                                      &arena, nullptr),
              kTileBuiltinOk);

    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < n; ++r) {
      if (((active >> r) & 1U) == 0U) {
        EXPECT_NE((out_null >> r) & 1U, 0U) << fn << " row=" << r;
        continue;
      }
      const Value arg = ((null0 >> r) & 1U) != 0U ? Value{} : Value(d0[r]);
      auto ast = ExecuteFunction(fn, {arg});
      if (!ast.HasValue()) {
        EXPECT_NE((err >> r) & 1U, 0U) << fn << " row=" << r;
        EXPECT_NE((out_null >> r) & 1U, 0U) << fn << " row=" << r;
      } else if (ast.Value().IsNull()) {
        EXPECT_EQ((err >> r) & 1U, 0U) << fn << " row=" << r;
        EXPECT_NE((out_null >> r) & 1U, 0U) << fn << " row=" << r;
      } else {
        EXPECT_EQ((err >> r) & 1U, 0U) << fn << " row=" << r;
        EXPECT_EQ((out_null >> r) & 1U, 0U) << fn << " row=" << r;
        check_double_eq(out_d[r], ast.Value().value.double_value, fn.c_str(),
                        r);
      }
    }
  }

  for (ScalarFunctionId id : {kIsNan, kIsInf}) {
    std::vector<int64_t> out_i(n, -1);
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_i.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64};

    ASSERT_EQ(TinylambCallBuiltinTile(id, &v0, 1, &active, n, &out, &err,
                                      &arena, nullptr),
              kTileBuiltinOk);

    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < n; ++r) {
      if (((active >> r) & 1U) == 0U || ((null0 >> r) & 1U) != 0U) {
        EXPECT_NE((out_null >> r) & 1U, 0U);
        continue;
      }
      auto ast = ExecuteFunction(fn, {Value(d0[r])});
      ASSERT_TRUE(ast.HasValue());
      EXPECT_EQ(out_i[r], ast.Value().value.int_value) << fn << " row=" << r;
    }
  }

  for (ScalarFunctionId id : {kIeeeDivide, kSafeDivide, kSafeAdd, kSafeSubtract,
                              kSafeMultiply, kPow, kAtan2}) {
    std::array<TileColView, 2> views{v0, v1};
    std::vector<double> out_d(n, -99.0);
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_d.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kDouble,
                   .encoding = TileColEncoding::kDouble};

    ASSERT_EQ(TinylambCallBuiltinTile(id, views.data(), 2, &active, n, &out,
                                      &err, &arena, nullptr),
              kTileBuiltinOk);

    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < n; ++r) {
      if (((active >> r) & 1U) == 0U) {
        EXPECT_NE((out_null >> r) & 1U, 0U);
        continue;
      }
      const Value a0 = ((null0 >> r) & 1U) != 0U ? Value{} : Value(d0[r]);
      auto ast = ExecuteFunction(fn, {a0, Value(d1[r])});
      if (!ast.HasValue()) {
        EXPECT_NE((err >> r) & 1U, 0U) << fn << " row=" << r;
        EXPECT_NE((out_null >> r) & 1U, 0U) << fn << " row=" << r;
      } else if (ast.Value().IsNull()) {
        EXPECT_EQ((err >> r) & 1U, 0U) << fn << " row=" << r;
        EXPECT_NE((out_null >> r) & 1U, 0U) << fn << " row=" << r;
      } else {
        EXPECT_EQ((err >> r) & 1U, 0U) << fn << " row=" << r;
        EXPECT_EQ((out_null >> r) & 1U, 0U) << fn << " row=" << r;
        check_double_eq(out_d[r], ast.Value().value.double_value, fn.c_str(),
                        r);
      }
    }
  }

  for (ScalarFunctionId id : {kRound, kTrunc}) {
    std::array<TileColView, 2> views{v0, vd};
    std::vector<double> out_d(n, -99.0);
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_d.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kDouble,
                   .encoding = TileColEncoding::kDouble};

    ASSERT_EQ(TinylambCallBuiltinTile(id, views.data(), 2, &active, n, &out,
                                      &err, &arena, nullptr),
              kTileBuiltinOk);

    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < n; ++r) {
      if (((active >> r) & 1U) == 0U) continue;
      const Value a0 = ((null0 >> r) & 1U) != 0U ? Value{} : Value(d0[r]);
      auto ast = ExecuteFunction(fn, {a0, Value(digits[r])});
      if (!ast.HasValue()) {
        EXPECT_NE((err >> r) & 1U, 0U);
      } else if (ast.Value().IsNull()) {
        EXPECT_NE((out_null >> r) & 1U, 0U);
      } else {
        check_double_eq(out_d[r], ast.Value().value.double_value, fn.c_str(),
                        r);
      }
    }
  }

  // Pre-epoch negative timestamps with sub-second nanos + invalid timestamp.
  std::array<TimestampValue, 3> ts{
      TimestampValue{-1, 500'000'000, 0},
      TimestampValue{1'700'000'000, 999'999'999, 0},
      TimestampValue{0, 1'000'000'000, 0},  // invalid nanos
  };
  TileColView ts_view{.data = ts.data(),
                      .type = ValueType::kTimestamp,
                      .encoding = TileColEncoding::kTimestamp};
  std::array<int64_t, 3> ts_out{};
  uint64_t out_null = 0;
  uint64_t err = 0;
  TileColOut out_i{.data = ts_out.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64};
  for (ScalarFunctionId id : {kUnixSeconds, kUnixMillis, kUnixMicros}) {
    ASSERT_EQ(TinylambCallBuiltinTile(id, &ts_view, 1, nullptr, 2, &out_i, &err,
                                      &arena, nullptr),
              kTileBuiltinOk);
    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < 2; ++r) {
      auto ast = ExecuteFunction(fn, {Value::Timestamp(ts[r])});
      ASSERT_TRUE(ast.HasValue());
      EXPECT_EQ(ts_out[r], ast.Value().value.int_value) << fn << " row=" << r;
    }
    EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                  id, &ts_view, 1, nullptr, 3, &out_i, &err, &arena, nullptr)),
              StatusCode::kCorrupt);
  }
}

TEST(TileBuiltinTest, TypedStringKernelsAndHoistedFallbacksMatchAst) {
  using enum ScalarFunctionId;
  LambStageArena arena;
  const std::vector<std::string> s0_bufs = {
      "  Hello World!  ",
      "short",
      "caf\xC3\xA9",
      "prefix_\xE6\x97\xA5\xE6\x9C\xAC_long_utf8_string",
      "",
      "MiXeD_LoNg_AsCiI_1234567890",
  };
  const std::vector<std::string> s1_bufs = {"  He",         "rt", "f\xC3\xA9",
                                            "\xE6\x97\xA5", "",   "MiXeD"};
  const std::vector<int64_t> starts = {3, 2, 1, 8, 1, -4};
  const std::vector<int64_t> lens = {5, 3, 2, 2, 0, -1};
  const uint32_t n = static_cast<uint32_t>(s0_bufs.size());
  std::vector<StringSlice> s0(n);
  std::vector<StringSlice> s1(n);
  for (uint32_t i = 0; i < n; ++i) {
    s0[i] =
        s0_bufs[i].size() <= StringSlice::kInlineLimit
            ? StringSlice::MakeInline(s0_bufs[i])
            : StringSlice::MakePointer(
                  s0_bufs[i].data(), static_cast<uint32_t>(s0_bufs[i].size()));
    s1[i] =
        s1_bufs[i].size() <= StringSlice::kInlineLimit
            ? StringSlice::MakeInline(s1_bufs[i])
            : StringSlice::MakePointer(
                  s1_bufs[i].data(), static_cast<uint32_t>(s1_bufs[i].size()));
  }

  TileColView v0{.data = s0.data(),
                 .type = ValueType::kVarChar,
                 .encoding = TileColEncoding::kStringSlice};
  TileColView v1{.data = s1.data(),
                 .type = ValueType::kVarChar,
                 .encoding = TileColEncoding::kStringSlice};
  TileColView vst{.data = starts.data(),
                  .type = ValueType::kInt64,
                  .encoding = TileColEncoding::kInt64};
  TileColView vln{.data = lens.data(),
                  .type = ValueType::kInt64,
                  .encoding = TileColEncoding::kInt64};

  // Unary STRING -> INT64 (incl. ASCII non-ASCII error).
  for (ScalarFunctionId id : {kByteLength, kLength, kAscii}) {
    std::vector<int64_t> out_i(n, -1);
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_i.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(TinylambCallBuiltinTile(id, &v0, 1, nullptr, n, &out, &err,
                                      &arena, nullptr),
              kTileBuiltinOk);
    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < n; ++r) {
      auto ast = ExecuteFunction(fn, {Value(std::string(s0_bufs[r]))});
      if (!ast.HasValue()) {
        EXPECT_NE((err >> r) & 1U, 0U) << fn << " row=" << r;
      } else {
        EXPECT_EQ((err >> r) & 1U, 0U);
        EXPECT_EQ(out_i[r], ast.Value().value.int_value) << fn << " row=" << r;
      }
    }
  }

  // Unary STRING -> STRING (UPPER/LOWER ASCII + non-ASCII + TRIM/LTRIM/RTRIM).
  for (ScalarFunctionId id : {kUpper, kLower, kTrim, kLtrim, kRtrim}) {
    std::vector<StringSlice> out_s(n);
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_s.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kVarChar,
                   .encoding = TileColEncoding::kStringSlice};
    ASSERT_EQ(TinylambCallBuiltinTile(id, &v0, 1, nullptr, n, &out, &err,
                                      &arena, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(err, 0U);
    EXPECT_EQ(out_null, 0U);
    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < n; ++r) {
      auto ast = ExecuteFunction(fn, {Value(std::string(s0_bufs[r]))});
      ASSERT_TRUE(ast.HasValue());
      EXPECT_EQ(out_s[r].View(), ast.Value().value.varchar_value)
          << fn << " row=" << r;
    }
  }

  // Non-inline UPPER without arena must fail closed with kInvalidArgument.
  {
    StringSlice out_s{};
    uint64_t out_null = 0;
    uint64_t err = 0;
    TileColView big{.data = &s0[5],
                    .type = ValueType::kVarChar,
                    .encoding = TileColEncoding::kStringSlice};
    TileColOut out{.data = &out_s,
                   .null_bitmap = &out_null,
                   .type = ValueType::kVarChar,
                   .encoding = TileColEncoding::kStringSlice};
    EXPECT_EQ(TileResultToStatusCode(TinylambCallBuiltinTile(
                  kUpper, &big, 1, nullptr, 1, &out, &err, nullptr, nullptr)),
              StatusCode::kInvalidArgument);
  }

  // Binary STRING -> INT64 (STARTS_WITH, ENDS_WITH, STRPOS).
  for (ScalarFunctionId id : {kStartsWith, kEndsWith, kStrpos}) {
    std::array<TileColView, 2> views{v0, v1};
    std::vector<int64_t> out_i(n, -1);
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_i.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(TinylambCallBuiltinTile(id, views.data(), 2, nullptr, n, &out,
                                      &err, &arena, nullptr),
              kTileBuiltinOk);
    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < n; ++r) {
      auto ast = ExecuteFunction(
          fn, {Value(std::string(s0_bufs[r])), Value(std::string(s1_bufs[r]))});
      ASSERT_TRUE(ast.HasValue());
      EXPECT_EQ(out_i[r], ast.Value().value.int_value) << fn << " row=" << r;
    }
  }

  // SUBSTR 3-arg (incl. negative length error on row 5) and LEFT/RIGHT.
  {
    std::array<TileColView, 3> sub_views{v0, vst, vln};
    std::vector<StringSlice> out_s(n);
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_s.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kVarChar,
                   .encoding = TileColEncoding::kStringSlice};
    ASSERT_EQ(TinylambCallBuiltinTile(kSubstr, sub_views.data(), 3, nullptr, n,
                                      &out, &err, &arena, nullptr),
              kTileBuiltinOk);
    for (uint32_t r = 0; r < n; ++r) {
      auto ast = ExecuteFunction("substr", {Value(std::string(s0_bufs[r])),
                                            Value(starts[r]), Value(lens[r])});
      if (!ast.HasValue()) {
        EXPECT_NE((err >> r) & 1U, 0U) << "row=" << r;
        EXPECT_NE((out_null >> r) & 1U, 0U) << "row=" << r;
      } else {
        EXPECT_EQ((err >> r) & 1U, 0U) << "row=" << r;
        EXPECT_EQ(out_s[r].View(), ast.Value().value.varchar_value)
            << "row=" << r;
      }
    }
  }

  // 3-arg CONCAT with constant middle separator and NULL propagation.
  {
    StringSlice sep = StringSlice::MakeInline("::");
    uint64_t null1 = uint64_t{1} << 2U;
    TileColView v1_n = v1;
    v1_n.null_bitmap = &null1;
    TileColView vsep{.data = &sep,
                     .type = ValueType::kVarChar,
                     .encoding = TileColEncoding::kStringSlice,
                     .flags = kTileColFlagConstant};
    std::array<TileColView, 3> cviews{v0, vsep, v1_n};
    std::vector<StringSlice> out_s(n);
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_s.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kVarChar,
                   .encoding = TileColEncoding::kStringSlice};
    ASSERT_EQ(TinylambCallBuiltinTile(kConcat, cviews.data(), 3, nullptr, n,
                                      &out, &err, &arena, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(err, 0U);
    EXPECT_EQ(out_null, null1);
    for (uint32_t r = 0; r < n; ++r) {
      if (r == 2U) {
        EXPECT_EQ(out_s[r].length, 0U);
        continue;
      }
      EXPECT_EQ(out_s[r].View(), s0_bufs[r] + "::" + s1_bufs[r]);
    }
  }

  // Hoisted AST fallbacks over multi-row tiles: dynamic DATE_ADD (repeated &
  // varying amounts) and dynamic TIME_ADD.
  {
    StubEvalContext eval_ctx;
    std::array<int64_t, 4> days{19'723, 19'724, 19'725, 19'726};
    std::array<int64_t, 4> amts{5, 5, 10, 5};
    uint64_t dnull = 0b0100ULL;
    std::array<TileColView, 2> dviews{
        TileColView{.data = days.data(),
                    .null_bitmap = &dnull,
                    .type = ValueType::kDate,
                    .encoding = TileColEncoding::kInt64},
        TileColView{.data = amts.data(),
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64},
    };
    TileBuiltinSpec dspec{.interval_unit = "day"};
    std::array<int64_t, 4> out_days{};
    uint64_t out_null = 0;
    uint64_t err = 0;
    TileColOut dout{.data = out_days.data(),
                    .null_bitmap = &out_null,
                    .type = ValueType::kDate,
                    .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(kDateAdd, &dspec, dviews.data(),
                                              2, nullptr, 4, &dout, &err,
                                              &arena, &eval_ctx, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(err, 0U);
    EXPECT_EQ(out_null, 0b0100ULL);
    EXPECT_EQ(out_days[0], 19'728);
    EXPECT_EQ(out_days[1], 19'729);
    EXPECT_EQ(out_days[3], 19'731);

    std::array<int64_t, 3> times{0, 3'600'000'000'000LL, 7'200'000'000'000LL};
    std::array<int64_t, 3> t_amts{1, 2, 3};
    std::array<TileColView, 2> tviews{
        TileColView{.data = times.data(),
                    .type = ValueType::kTime,
                    .encoding = TileColEncoding::kInt64},
        TileColView{.data = t_amts.data(),
                    .type = ValueType::kInt64,
                    .encoding = TileColEncoding::kInt64},
    };
    TileBuiltinSpec tspec{.interval_unit = "hour"};
    std::array<int64_t, 3> out_times{};
    TileColOut tout{.data = out_times.data(),
                    .null_bitmap = &out_null,
                    .type = ValueType::kTime,
                    .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(kTimeAdd, &tspec, tviews.data(),
                                              2, nullptr, 3, &tout, &err,
                                              &arena, &eval_ctx, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(err, 0U);
    EXPECT_EQ(out_times[0], 3'600'000'000'000LL);
    EXPECT_EQ(out_times[1], 10'800'000'000'000LL);
    EXPECT_EQ(out_times[2], 18'000'000'000'000LL);
  }
}

TEST(TileBuiltinTest, TypedUint64AndTimestampIntervalExtractMatchAst) {
  using enum ScalarFunctionId;
  LambStageArena arena;

  // 1. UINT64 binary (DIV, MOD, SAFE_{ADD,SUBTRACT,MULTIPLY}, bitwise, shifts)
  //    + unary SAFE_NEGATE + 3-way GREATEST/LEAST.
  constexpr uint32_t kN = 6;
  const uint64_t umax = std::numeric_limits<uint64_t>::max();
  std::array<int64_t, kN> ua = {
      0,
      1,
      static_cast<int64_t>(umax),
      static_cast<int64_t>(uint64_t{1} << 63U),
      42,
      static_cast<int64_t>(umax - 10ULL),
  };
  std::array<int64_t, kN> ub = {
      0, 2, 1, static_cast<int64_t>(uint64_t{1} << 62U), 5, 20};
  std::array<int64_t, kN> uc = {10, 0,   static_cast<int64_t>(umax - 1ULL),
                                7,  100, 3};
  uint64_t null_a = uint64_t{1} << 5U;
  auto uview = [](const int64_t* p, const uint64_t* nb) {
    return TileColView{.data = p,
                       .null_bitmap = nb,
                       .type = ValueType::kInt64,
                       .encoding = TileColEncoding::kInt64,
                       .flags = kTileColFlagUnsigned};
  };
  const TileColView va = uview(ua.data(), &null_a);
  const TileColView vb = uview(ub.data(), nullptr);
  const TileColView vc = uview(uc.data(), nullptr);

  auto check_u64 = [&](ScalarFunctionId id, std::span<const TileColView> args) {
    std::array<int64_t, kN> dst{};
    uint64_t out_n = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = dst.data(),
                   .null_bitmap = &out_n,
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64,
                   .flags = kTileColFlagUnsigned};
    ASSERT_EQ(TinylambCallBuiltinTile(id, args.data(),
                                      static_cast<uint32_t>(args.size()),
                                      nullptr, kN, &out, &err, &arena, nullptr),
              kTileBuiltinOk);
    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < kN; ++r) {
      std::vector<Value> av;
      for (const auto& a : args) {
        if (a.null_bitmap != nullptr && ((a.null_bitmap[0] >> r) & 1ULL) != 0) {
          av.emplace_back();
        } else {
          av.push_back(
              Value(static_cast<const int64_t*>(a.data)[r]).WithUnsigned());
        }
      }
      auto ast = ExecuteFunction(fn, av);
      if (!ast.HasValue()) {
        EXPECT_NE((err >> r) & 1ULL, 0ULL) << fn << " row=" << r;
      } else if (ast.Value().IsNull()) {
        EXPECT_EQ((err >> r) & 1ULL, 0ULL) << fn << " row=" << r;
        EXPECT_NE((out_n >> r) & 1ULL, 0ULL) << fn << " row=" << r;
      } else {
        EXPECT_EQ((err >> r) & 1ULL, 0ULL) << fn << " row=" << r;
        EXPECT_EQ((out_n >> r) & 1ULL, 0ULL) << fn << " row=" << r;
        EXPECT_EQ(dst[r], ast.Value().value.int_value) << fn << " row=" << r;
      }
    }
  };
  check_u64(kSafeNegate, std::span(&va, 1));
  const std::array<TileColView, 2> pair_u = {va, vb};
  for (ScalarFunctionId id :
       {kDiv, kMod, kSafeAdd, kSafeSubtract, kSafeMultiply, kInternalBitAnd,
        kInternalBitOr, kInternalBitXor, kInternalShiftLeft,
        kInternalShiftRight}) {
    check_u64(id, pair_u);
  }
  const std::array<TileColView, 3> tri_u = {va, vb, vc};
  check_u64(kGreatest, tri_u);
  check_u64(kLeast, tri_u);

  // 1b. UINT64 << INT64 and UINT64 >> INT64 (including negative shift error,
  //     unmasked shift >= 64 -> 0 on non-zero lhs, and NULL shift).
  {
    std::array<int64_t, kN> sh_amt = {0, 64, -1, 63, 7, 1};
    uint64_t sh_null = uint64_t{1} << 4U;
    const TileColView vsh{.data = sh_amt.data(),
                          .null_bitmap = &sh_null,
                          .type = ValueType::kInt64,
                          .encoding = TileColEncoding::kInt64};
    const std::array<TileColView, 2> shift_args = {va, vsh};
    for (ScalarFunctionId id : {kInternalShiftLeft, kInternalShiftRight}) {
      std::array<int64_t, kN> dst{};
      uint64_t out_n = ~uint64_t{0};
      uint64_t err = ~uint64_t{0};
      TileColOut out{.data = dst.data(),
                     .null_bitmap = &out_n,
                     .type = ValueType::kInt64,
                     .encoding = TileColEncoding::kInt64,
                     .flags = kTileColFlagUnsigned};
      ASSERT_EQ(TinylambCallBuiltinTile(id, shift_args.data(), 2, nullptr, kN,
                                        &out, &err, &arena, nullptr),
                kTileBuiltinOk);
      EXPECT_NE((err >> 2U) & 1ULL, 0ULL);  // negative shift -1 at row 2
      const std::string fn(ScalarFunctionName(id));
      for (uint32_t r = 0; r < kN; ++r) {
        const Value lhs =
            ((null_a >> r) & 1ULL) != 0 ? Value{} : Value(ua[r]).WithUnsigned();
        const Value rhs =
            ((sh_null >> r) & 1ULL) != 0 ? Value{} : Value(sh_amt[r]);
        auto ast = ExecuteFunction(fn, {lhs, rhs});
        if (!ast.HasValue()) {
          EXPECT_NE((err >> r) & 1ULL, 0ULL) << fn << " row=" << r;
        } else if (ast.Value().IsNull()) {
          EXPECT_EQ((err >> r) & 1ULL, 0ULL) << fn << " row=" << r;
          EXPECT_NE((out_n >> r) & 1ULL, 0ULL) << fn << " row=" << r;
        } else {
          EXPECT_EQ((err >> r) & 1ULL, 0ULL) << fn << " row=" << r;
          EXPECT_EQ((out_n >> r) & 1ULL, 0ULL) << fn << " row=" << r;
          EXPECT_EQ(dst[r], ast.Value().value.int_value) << fn << " row=" << r;
        }
      }
    }
  }

  // 2. TIMESTAMP & DATETIME EXTRACT (all 16 int parts + DATE + TIME) & INTERVAL
  //    EXTRACT (all 9 int parts) match AST ExecuteFunction bit-for-bit.
  const std::array<TimestampValue, 5> ts = {{
      {.seconds = -86401, .nanos = 999'123'456},
      {.seconds = 0, .nanos = 0},
      {.seconds = 1709251199, .nanos = 500'250'125},  // 2024-02-29 23:59:59
      {.seconds = -62135596800LL, .nanos = 1},        // 0001-01-01 00:00:00
      {.seconds = 950'000'000'000LL, .nanos = 789'012'345},
  }};
  uint64_t ts_null = uint64_t{1} << 4U;
  for (ValueType temporal_ty : {ValueType::kTimestamp, ValueType::kDatetime}) {
    const TileColView vts{.data = ts.data(),
                          .null_bitmap = &ts_null,
                          .type = temporal_ty,
                          .encoding = TileColEncoding::kTimestamp};
    for (ScalarFunctionId id :
         {kExtractYear, kExtractMonth, kExtractDay, kExtractQuarter,
          kExtractDayofyear, kExtractDayofweek, kExtractWeekday, kExtractWeek,
          kExtractIsoyear, kExtractIsoweek, kExtractHour, kExtractMinute,
          kExtractSecond, kExtractMillisecond, kExtractMicrosecond,
          kExtractNanosecond, kExtractDate, kExtractTime}) {
      std::array<int64_t, 5> dst{};
      uint64_t out_n = 0, err = 0;
      const ValueType out_t = id == kExtractDate   ? ValueType::kDate
                              : id == kExtractTime ? ValueType::kTime
                                                   : ValueType::kInt64;
      TileColOut out{.data = dst.data(),
                     .null_bitmap = &out_n,
                     .type = out_t,
                     .encoding = TileColEncoding::kInt64};
      ASSERT_EQ(TinylambCallBuiltinTile(id, &vts, 1, nullptr, 5, &out, &err,
                                        &arena, nullptr),
                kTileBuiltinOk);
      EXPECT_EQ(err, 0ULL);
      EXPECT_EQ(out_n, ts_null);
      const std::string fn(ScalarFunctionName(id));
      for (uint32_t r = 0; r < 4; ++r) {
        const Value arg = temporal_ty == ValueType::kDatetime
                              ? Value::Datetime(ts[r])
                              : Value::Timestamp(ts[r]);
        auto ast = ExecuteFunction(fn, {arg});
        ASSERT_TRUE(ast.HasValue()) << fn << " row=" << r;
        EXPECT_EQ(dst[r], ast.Value().value.int_value) << fn << " row=" << r;
      }
    }
  }

  const std::array<IntervalValue, 3> ivs = {{
      {.months = 27, .days = -5, .nanos = 45'296'789'123'456LL},
      {.months = -14, .days = 10, .nanos = -3'661'005'006'007LL},
      {.months = 0, .days = 0, .nanos = 0},
  }};
  const TileColView viv{.data = ivs.data(),
                        .type = ValueType::kInterval,
                        .encoding = TileColEncoding::kInterval};
  for (ScalarFunctionId id :
       {kExtractYear, kExtractMonth, kExtractDay, kExtractHour, kExtractMinute,
        kExtractSecond, kExtractMillisecond, kExtractMicrosecond,
        kExtractNanosecond}) {
    std::array<int64_t, 3> dst{};
    uint64_t out_n = 0, err = 0;
    TileColOut out{.data = dst.data(),
                   .null_bitmap = &out_n,
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(TinylambCallBuiltinTile(id, &viv, 1, nullptr, 3, &out, &err,
                                      &arena, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(err, 0ULL);
    const std::string fn(ScalarFunctionName(id));
    for (uint32_t r = 0; r < 3; ++r) {
      auto ast = ExecuteFunction(fn, {Value::Interval(ivs[r])});
      ASSERT_TRUE(ast.HasValue()) << fn << " row=" << r;
      EXPECT_EQ(dst[r], ast.Value().value.int_value) << fn << " row=" << r;
    }
  }
}

TEST(TileBuiltinTest, ScalePartialSumMatchesAstAcrossTypedTileAndArena) {
  auto make_int = [](int64_t count, platform::Int128 total, uint8_t flags) {
    std::string buf(PartialSumAvgHeader::kByteSize, '\0');
    EncodePartialSumAvgHeader(buf.data(), count, total, flags);
    return buf;
  };
  ExactF64Sum nz;
  nz.Add(-0.0);
  std::string dbl_buf(PartialSumAvgHeader::kByteSize, '\0');
  EncodePartialSumAvgHeader(
      dbl_buf.data(), 1, 0,
      PartialSumAvgHeader::kFlagDouble | PartialSumAvgHeader::kFlagHasExact);
  nz.Append(&dbl_buf);

  const std::array<std::string, 8> blobs = {
      make_int(1, INT64_MAX, 0),
      make_int(1, INT64_MIN, 0),
      make_int(1, UINT64_MAX, PartialSumAvgHeader::kFlagUint64),
      make_int(2, 10, 0),
      make_int(0, 0, 0),
      dbl_buf,
      make_int(INT64_MAX / 2 + 1, 0, 0),
      make_int(1, 5, 0),
  };
  const std::array<int64_t, 8> weights = {3, 1, 4, 0, 5, 7, 2, -1};
  LambStageArena arena;
  std::array<StringSlice, 8> in_slices{};
  for (size_t i = 0; i < blobs.size(); ++i) {
    const StringSlice* s = arena.Borrow(blobs[i]);
    ASSERT_NE(s, nullptr);
    in_slices[i] = *s;
  }
  const std::array<TileColView, 2> args = {
      TileColView{.data = in_slices.data(),
                  .type = ValueType::kBytes,
                  .encoding = TileColEncoding::kStringSlice},
      TileColView{.data = weights.data(),
                  .type = ValueType::kInt64,
                  .encoding = TileColEncoding::kInt64},
  };
  std::array<StringSlice, 8> dst{};
  uint64_t out_null = ~uint64_t{0};
  uint64_t err_mask = ~uint64_t{0};
  TileColOut out{.data = dst.data(),
                 .null_bitmap = &out_null,
                 .type = ValueType::kBytes,
                 .encoding = TileColEncoding::kStringSlice};
  Status first_err;

  const uint32_t rc = TinylambCallBuiltinTileWithSpec(
      ScalarFunctionId::kInternalScalePartialSum, nullptr, args.data(), 2,
      nullptr, 8, &out, &err_mask, &arena, nullptr, &first_err);

  ASSERT_EQ(rc, kTileBuiltinOk);
  EXPECT_EQ(err_mask, (uint64_t{1} << 6) | (uint64_t{1} << 7));
  EXPECT_EQ(first_err.GetCode(), StatusCode::kIsInfinity);
  for (uint32_t r = 0; r < 8; ++r) {
    const auto ast = ExecuteFunction(
        "__scale_partial_sum", {Value::Bytes(blobs[r]), Value(weights[r])});
    const auto tr = arena.TextResult(ScalarFunctionId::kInternalScalePartialSum,
                                     /*bytes=*/true, blobs[r], std::nullopt,
                                     weights[r], std::nullopt, std::nullopt);
    if (!ast.HasValue()) {
      EXPECT_TRUE(((err_mask >> r) & 1U) != 0U) << r;
      EXPECT_TRUE(((out_null >> r) & 1U) != 0U) << r;
      EXPECT_EQ(tr.GetStatus().GetCode(), ast.GetStatus().GetCode()) << r;
    } else if (ast.Value().IsNull()) {
      EXPECT_TRUE(((out_null >> r) & 1U) != 0U) << r;
      ASSERT_TRUE(tr.HasValue()) << r;
      EXPECT_EQ(tr.Value(), nullptr) << r;
    } else {
      EXPECT_EQ((out_null >> r) & 1U, 0U) << r;
      EXPECT_EQ(dst[r].View(), ast.Value().value.varchar_value) << r;
      ASSERT_TRUE(tr.HasValue()) << r;
      ASSERT_NE(tr.Value(), nullptr) << r;
      EXPECT_EQ(tr.Value()->View(), ast.Value().value.varchar_value) << r;
    }
  }
}

}  // namespace
}  // namespace tinylamb
