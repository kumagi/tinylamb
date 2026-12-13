/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/fragment/fragment.hpp"

#include <gtest/gtest.h>

#include <limits>
#include <optional>
#include <vector>

#include "table/fuzz/fuzz_chunk_common.hpp"
#include "table/memtable/memtable.hpp"

namespace tinylamb {
namespace {
class FragmentAuditTest : public ::testing::Test {
 protected:
  Schema schema_{"audit",
                 {Column(ColumnName{"", "id"}, ValueType::kInt64),
                  Column(ColumnName{"", "v"}, ValueType::kInt64),
                  Column(ColumnName{"", "s"}, ValueType::kVarChar)}};
  std::vector<Row> rows_{Row({Value(1), Value(), Value()}),
                         Row({Value(2), Value(0), Value("zero")}),
                         Row({Value(3), Value(5), Value("five")}),
                         Row({Value(std::numeric_limits<int64_t>::max()),
                              Value(5), Value("last")})};
  SortedRun run_ = fuzz::MakeRun(rows_, schema_);
  PaxChunk chunk_ = PaxChunk::BuildFromSortedRun(run_, schema_).MoveValue();
  std::vector<std::pair<std::string, RowEntry>> mem_;
  void SetUp() override {
    MemTable table(schema_);
    for (const Row& row : rows_) {
      ASSERT_EQ(table.Put(row), Status::kSuccess);
    }
    mem_ = table.Snapshot();
  }
  std::vector<ArtifactRef> Artifacts() {
    return {{.kind = ArtifactRef::Kind::kChunk,
             .chunk = &chunk_,
             .schema = &schema_},
            {.kind = ArtifactRef::Kind::kRun, .run = &run_, .schema = &schema_},
            {.kind = ArtifactRef::Kind::kMemSnapshot,
             .mem_rows = &mem_,
             .schema = &schema_}};
  }
};

TEST(FragmentDomainAuditTest, UnsignedArtifactsDeclineSignedOnlyPushdown) {
  Column key("id", ValueType::kInt64);
  key.SetUnsigned(true);
  Schema schema("unsigned_audit", {key, Column("v", ValueType::kInt64)});
  const std::vector<Row> rows{Row({Value(1).WithUnsigned(), Value(10)}),
                              Row({Value(-1).WithUnsigned(), Value(20)})};
  const auto run = fuzz::MakeRun(rows, schema);
  const auto chunk = PaxChunk::BuildFromSortedRun(run, schema).MoveValue();
  MemTable table(schema);
  for (const Row& row : rows) {
    ASSERT_EQ(table.Put(row), Status::kSuccess);
  }
  const auto memory = table.Snapshot();
  const std::vector<ArtifactRef> artifacts{
      {.kind = ArtifactRef::Kind::kChunk, .chunk = &chunk, .schema = &schema},
      {.kind = ArtifactRef::Kind::kRun, .run = &run, .schema = &schema},
      {.kind = ArtifactRef::Kind::kMemSnapshot,
       .mem_rows = &memory,
       .schema = &schema}};
  for (const auto& artifact : artifacts) {
    for (AccessMode access :
         {AccessMode::kFilterScan, AccessMode::kPoint, AccessMode::kKeyRange}) {
      Fragment fragment;
      fragment.access = access;
      fragment.point_key = 1;
      fragment.range_lo = 1;
      for (Runtime runtime : {Runtime::kNative, Runtime::kWasm}) {
        auto result = Execute(runtime, {artifact}, fragment, schema);
        ASSERT_TRUE(result.HasValue());
        EXPECT_TRUE(result.Value().rejected);
        EXPECT_EQ(result.Value().status, Status::kNotImplemented);
        EXPECT_EQ(Estimate(runtime, {artifact}, fragment).coverage,
                  Coverage::kNone);
      }
    }
  }
}

TEST(FragmentTombstoneAuditTest, NonInt64KeyTombstoneIsRejectedNotEmitted) {
  Schema sc("varchar_key",
            {Column(ColumnName{"", "k"}, ValueType::kVarChar,
                    Constraint{Constraint::kPrimaryKey}),
             Column(ColumnName{"", "v"}, ValueType::kInt64)},
            0, 0);
  MemTable mt(sc);
  mt.SetGlobalVersionMode(true);
  const Row live({Value("a"), Value(int64_t{1})});
  ASSERT_EQ(mt.Put(live), Status::kSuccess);
  ASSERT_EQ(mt.Delete(live.EncodeKeyMemcomparableFormat(sc)), Status::kSuccess);
  const auto snap = mt.Snapshot();
  const ArtifactRef ref{.kind = ArtifactRef::Kind::kMemSnapshot,
                        .mem_rows = &snap,
                        .schema = &sc};
  Fragment fragment;

  // A non-int64 key cannot tell which older live rows the tombstone hides, so
  // the fragment must be rejected (executor runs the residual path) instead
  // of returning the tombstone or a garbage value as a proved live row.
  auto result = Execute(Runtime::kNative, {ref}, fragment, sc);
  ASSERT_TRUE(result.HasValue());
  EXPECT_TRUE(result.Value().rejected);
  EXPECT_EQ(result.Value().status, Status::kNotImplemented);
  EXPECT_EQ(result.Value().coverage, Coverage::kNone);
  EXPECT_FALSE(
      MaterializeKeyValue(Runtime::kNative, {ref}, fragment, sc, 1).HasValue());
}

TEST_F(FragmentAuditTest, NoneAggregatePreservesSelectionAndLimit) {
  Fragment fragment;
  fragment.aggregate = Aggregate{};
  fragment.limit_rows = 2;
  for (const auto& artifact : Artifacts()) {
    const auto estimate = Estimate(Runtime::kNative, {artifact}, fragment);
    const auto result =
        Execute(Runtime::kNative, {artifact}, fragment, schema_);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    ASSERT_FALSE(result.Value().rejected);
    EXPECT_EQ(result.Value().output_kind, OutputKind::kSelection);
    EXPECT_EQ(result.Value().output_rows, estimate.output_rows);
    EXPECT_EQ(result.Value().selection_count, 2U);
  }
}

TEST_F(FragmentAuditTest, NonIntegerAggregateColumnDeclinesPushdown) {
  for (const auto& artifact : Artifacts()) {
    for (const auto kind :
         {AggregateKind::kCountCol, AggregateKind::kSum, AggregateKind::kMin,
          AggregateKind::kMax, AggregateKind::kApproxCountDistinct}) {
      Fragment fragment;
      fragment.aggregate = Aggregate{.kind = kind, .col = 2};
      auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(result.Value().status, Status::kNotImplemented);
      EXPECT_EQ(result.Value().coverage, Coverage::kNone);
    }
  }
}

TEST_F(FragmentAuditTest, NullComparisonsAgreeAcrossArtifacts) {
  for (const auto& artifact : Artifacts()) {
    for (bool in : {false, true}) {
      Fragment fragment;
      fragment.conjuncts.push_back(
          {.kind = in ? ConjunctKind::kIn : ConjunctKind::kCompare,
           .col = 1,
           .op = CompareOp::kEq,
           .int64_literal = 0,
           .bytes_literal = {},
           .in_literals = {0},
           .bytes_literal_hi = {}});
      fragment.projection = {0};
      auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(result.Value().rows_proved_pass, 1U);
      EXPECT_EQ(result.Value().projected_values, (std::vector<int64_t>{2}));
    }
  }
}

TEST_F(FragmentAuditTest, NonIntegerNullPredicateIsEvaluatedOrResidual) {
  Fragment fragment;
  fragment.conjuncts.push_back({.kind = ConjunctKind::kIsNull,
                                .col = 2,
                                .bytes_literal = {},
                                .in_literals = {},
                                .bytes_literal_hi = {}});
  for (const auto& artifact : Artifacts()) {
    auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value().coverage, Coverage::kPartial);
    EXPECT_EQ(result.Value().residual_conjuncts, std::vector<size_t>({0}));
  }
}

TEST_F(FragmentAuditTest, ClosedRangesIncludeUpperBoundAndUnboundedMaximum) {
  for (const auto& artifact : Artifacts()) {
    Fragment fragment;
    fragment.access = AccessMode::kKeyRange;
    fragment.range_lo = 2;
    fragment.range_hi = 3;
    auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value().rows_proved_pass, 2U);
    fragment.range_hi.reset();
    result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value().rows_proved_pass, 3U);
  }
}

TEST_F(FragmentAuditTest, NullKeyNeverSatisfiesKeyRange) {
  // A NULL key cell decodes as raw 0 inside the chunk kernels, but a NULL
  // key never satisfies a range: the run path drops the kNull-tagged key
  // blob before its range window and the memtable path fails
  // MemcomparableInt64Key on it. The chunk path must agree.
  const Schema schema("null_keys",
                      {Column(ColumnName{"", "k"}, ValueType::kInt64),
                       Column(ColumnName{"", "v"}, ValueType::kInt64)});
  // Sorted order puts the NULL key (the bare kNull tag) ahead of every
  // memcomparable int64 key.
  const std::vector<Row> rows{Row({Value(), Value(99)}),
                              Row({Value(3), Value(1)}),
                              Row({Value(10), Value(2)})};
  const SortedRun run = fuzz::MakeRun(rows, schema);
  const PaxChunk chunk = PaxChunk::BuildFromSortedRun(run, schema).MoveValue();
  // MemTable::Put rejects NULL keys, so the snapshot pairs are built by
  // hand: the key blob is the bare kNull tag and the entry holds the row.
  std::vector<std::pair<std::string, RowEntry>> mem;
  mem.reserve(rows.size());
  for (const Row& row : rows) {
    mem.emplace_back(row.EncodeKeyMemcomparableFormat(schema), RowEntry(row));
  }
  const std::vector<ArtifactRef> artifacts{
      {.kind = ArtifactRef::Kind::kChunk, .chunk = &chunk, .schema = &schema},
      {.kind = ArtifactRef::Kind::kRun, .run = &run, .schema = &schema},
      {.kind = ArtifactRef::Kind::kMemSnapshot,
       .mem_rows = &mem,
       .schema = &schema}};
  for (const auto& artifact : artifacts) {
    Fragment fragment;
    fragment.access = AccessMode::kKeyRange;
    // The decoded-0 NULL cell falls inside this interval; only key 3 does.
    fragment.range_lo = -5;
    fragment.range_hi = 5;
    auto result = Execute(Runtime::kNative, {artifact}, fragment, schema);
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value().rows_proved_pass, 1U)
        << "artifact kind " << static_cast<int>(artifact.kind);
    // An interval that excludes 0 agrees on every artifact as well.
    fragment.range_lo = 4;
    fragment.range_hi = 8;
    result = Execute(Runtime::kNative, {artifact}, fragment, schema);
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value().rows_proved_pass, 0U)
        << "artifact kind " << static_cast<int>(artifact.kind);
  }
}

TEST_F(FragmentAuditTest, PointAccessReturnsOnlyRequestedKey) {
  for (const auto& artifact : Artifacts()) {
    Fragment fragment;
    fragment.access = AccessMode::kPoint;
    fragment.point_key = 2;
    auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value().rows_proved_pass, 1U);
  }
}

TEST_F(FragmentAuditTest, DistinctAggregateDoesNotCountDuplicatesOrNull) {
  for (const auto& artifact : Artifacts()) {
    Fragment fragment;
    fragment.aggregate = Aggregate{
        .kind = AggregateKind::kApproxCountDistinct, .col = 1, .terms = {}};
    auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value().scalar_count, 2U);
  }
}

TEST_F(FragmentAuditTest, TopKPreservesRowIdentity) {
  Fragment fragment;
  fragment.top_k = TopKSpec{.col = 0, .k = 3, .descending = true};
  auto artifacts = Artifacts();
  for (const auto& artifact : artifacts) {
    auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
    ASSERT_TRUE(result.HasValue());
    ASSERT_EQ(result.Value().top_k.size(), 3U);
    EXPECT_EQ(result.Value().top_k[0].row, 3U);
    EXPECT_EQ(result.Value().top_k[1].row, 2U);
    EXPECT_EQ(result.Value().top_k[2].row, 1U);
  }
  fragment.top_k->col = 2;
  auto result = Execute(Runtime::kNative, {artifacts[1]}, fragment, schema_);
  ASSERT_TRUE(result.HasValue());
  EXPECT_TRUE(result.Value().rejected);
}
TEST_F(FragmentAuditTest, SumRejectsSignedOverflow) {
  const Schema schema("sums", {Column(ColumnName{"", "k"}, ValueType::kInt64),
                               Column(ColumnName{"", "v"}, ValueType::kInt64)});
  std::vector<Row> rows{Row({Value(1), Value(INT64_MAX)}),
                        Row({Value(2), Value(INT64_MAX)})};
  SortedRun run = fuzz::MakeRun(rows, schema);
  auto chunk = PaxChunk::BuildFromSortedRun(run, schema);
  ASSERT_TRUE(chunk.HasValue());
  MemTable table(schema);
  for (const auto& row : rows) {
    ASSERT_EQ(table.Put(row), Status::kSuccess);
  }
  const auto snapshot = table.Snapshot();
  const std::vector<ArtifactRef> artifacts{
      {.kind = ArtifactRef::Kind::kChunk,
       .chunk = &chunk.Value(),
       .schema = &schema},
      {.kind = ArtifactRef::Kind::kRun, .run = &run, .schema = &schema},
      {.kind = ArtifactRef::Kind::kMemSnapshot,
       .mem_rows = &snapshot,
       .schema = &schema}};
  for (const auto& artifact : artifacts) {
    Fragment fragment;
    fragment.aggregate = Aggregate{
        .kind = AggregateKind::kSum, .col = 1, .coeff = 2, .terms = {}};
    EXPECT_EQ(
        Execute(Runtime::kNative, {artifact}, fragment, schema).GetStatus(),
        Status::kIsInfinity);
    fragment.aggregate->terms = {{.coeff = 2, .cols = {1, 1, 1, 1}}};
    EXPECT_EQ(
        Execute(Runtime::kNative, {artifact}, fragment, schema).GetStatus(),
        Status::kIsInfinity);
  }
}

TEST_F(FragmentAuditTest, GroupAggregateHonorsAccessMultiplierAndGeneration) {
  auto artifact = Artifacts()[0];
  Fragment fragment;
  fragment.group_cols = {1};
  fragment.aggregate =
      Aggregate{.kind = AggregateKind::kSum, .col = 0, .coeff = 2, .terms = {}};
  fragment.access = AccessMode::kPoint;
  fragment.point_key = 3;
  auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
  ASSERT_TRUE(result.HasValue());
  ASSERT_EQ(result.Value().groups.size(), 1U);
  EXPECT_EQ(result.Value().groups[0].sum, 6);
  fragment.access = AccessMode::kFilterScan;
  fragment.read_version = 1;
  artifact.generation = 2;
  result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
  ASSERT_TRUE(result.HasValue());
  EXPECT_TRUE(result.Value().groups.empty());
}

TEST_F(FragmentAuditTest, GroupSumSkipsNullSummandsOnEveryArtifactKind) {
  // rows_ has v NULL for id 1: the single-chunk artifact goes through the
  // GroupBySumColumns kernel while the run/mem artifacts take the generic
  // AccumulateRow path -- both must agree that the id=1 group exists with
  // count == 0 (the "SUM is NULL" contract) instead of counting the row.
  for (const auto& artifact : Artifacts()) {
    Fragment fragment;
    fragment.group_cols = {0};
    fragment.aggregate =
        Aggregate{.kind = AggregateKind::kSum, .col = 1, .terms = {}};
    auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
    ASSERT_TRUE(result.HasValue());
    const std::vector<GroupOutput>& groups = result.Value().groups;
    ASSERT_EQ(groups.size(), 4U);
    for (const GroupOutput& group : groups) {
      ASSERT_EQ(group.key.size(), 1U);
      if (group.key[0] == 1) {
        EXPECT_EQ(group.count, 0U) << "a NULL summand still forms the group";
        EXPECT_EQ(group.sum, 0);
      } else if (group.key[0] == 2) {
        EXPECT_EQ(group.count, 1U);
        EXPECT_EQ(group.sum, 0);
      } else {
        EXPECT_EQ(group.count, 1U);
        EXPECT_EQ(group.sum, 5);
      }
    }
  }
}

// T3108: the empty string is a real bound (SQL byte-order minimum), not
// "unbounded".  `col < ''` must reject every non-null row on all three
// artifacts, while a flagged lo='' stays permissive and a plain
// [lo, hi) range keeps filtering exactly.
TEST_F(FragmentAuditTest, EmptyStringVarcharRangeBoundIsHonored) {
  auto range_conjunct = [](bool lo_set, const char* lo, bool hi_set,
                           const char* hi) {
    return Conjunct{.kind = ConjunctKind::kVarcharRange,
                    .col = 2,
                    .bytes_literal = lo,
                    .in_literals = {},
                    .bytes_literal_hi = hi,
                    .bytes_lo_set = lo_set,
                    .bytes_hi_set = hi_set};
  };
  struct Case {
    Conjunct conjunct;
    size_t expected_pass;
  };
  const std::vector<Case> cases{
      // s values: NULL, "zero", "five", "last".  hi='' => nothing is
      // strictly below it (old code read the empty hi as unbounded and
      // passed all three non-null rows).
      {range_conjunct(false, "", true, ""), 0},
      // lo='' is permissive either way, but must now flow as a real bound.
      {range_conjunct(true, "", false, ""), 3},
      // Ordinary inclusive/exclusive bounds still prune.
      {range_conjunct(true, "a", true, "g"), 1},
      // Unset flags ignore the strings entirely.
      {range_conjunct(false, "", false, ""), 3},
  };
  for (const Case& case_ : cases) {
    for (const auto& artifact : Artifacts()) {
      Fragment fragment;
      fragment.conjuncts.push_back(case_.conjunct);
      auto result = Execute(Runtime::kNative, {artifact}, fragment, schema_);
      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(result.Value().coverage, Coverage::kFull);
      EXPECT_EQ(result.Value().rows_proved_pass, case_.expected_pass)
          << "artifact kind " << static_cast<int>(artifact.kind);
    }
  }
}

TEST_F(FragmentAuditTest, MaterializeKeyValueDeclinesUnsupportedConjuncts) {
  Fragment fragment;
  fragment.conjuncts.push_back({.kind = ConjunctKind::kCompare,
                                .col = 0,
                                .op = CompareOp::kEq,
                                .literal_kind = LiteralKind::kDoubleBits,
                                .int64_literal = 0,
                                .bytes_literal = {},
                                .in_literals = {},
                                .bytes_literal_hi = {}});

  for (const auto& artifact : Artifacts()) {
    auto exec = Execute(Runtime::kNative, {artifact}, fragment, schema_);
    auto kv =
        MaterializeKeyValue(Runtime::kNative, {artifact}, fragment, schema_, 1);

    ASSERT_TRUE(exec.HasValue());
    EXPECT_EQ(exec.Value().coverage, Coverage::kPartial);
    EXPECT_EQ(exec.Value().residual_conjuncts, std::vector<size_t>({0}));
    EXPECT_FALSE(kv.HasValue());
    EXPECT_EQ(kv.GetStatus(), Status::kNotImplemented);
  }
}

TEST_F(FragmentAuditTest,
       QuoteClassifiesOpDictRleDictAndInterpAsCompressedScan) {
  const Schema sc("q", {Column("k", ValueType::kInt64)});
  Conjunct c;
  c.kind = ConjunctKind::kCompare;
  c.col = 0;
  c.op = CompareOp::kEq;
  c.int64_literal = 5;

  for (const PaxChunk::Scheme scheme :
       {PaxChunk::Scheme::kOpDict, PaxChunk::Scheme::kRleDict,
        PaxChunk::Scheme::kInterp}) {
    PaxChunk::Footer footer;
    footer.row_group_count = 1;
    footer.column_count = 1;
    footer.row_counts = {4};
    footer.column_offsets = {0};
    footer.encodings = {static_cast<uint8_t>(scheme)};
    footer.params = {1};
    PaxChunk chunk(std::vector<char>(16, 0), std::move(footer));
    ArtifactRef art;
    art.kind = ArtifactRef::Kind::kChunk;
    art.chunk = &chunk;
    art.schema = &sc;

    const std::vector<ConjunctQuote> quotes =
        Quote(Runtime::kNative, {art}, {c});

    ASSERT_EQ(quotes.size(), 1U);
    EXPECT_EQ(quotes[0].klass, QuoteClass::kCompressedScan);
  }
}

TEST_F(FragmentAuditTest, TopKFastPathUsesArtifactSchema) {
  const Schema art_schema("t", {Column("s", ValueType::kVarChar)});
  const Schema frag_schema("t", {Column("k", ValueType::kInt64)});
  const SortedRun run = fuzz::MakeRun(
      {Row({Value("alpha")}), Row({Value("beta")}), Row({Value("gamma")})},
      art_schema);
  auto built = PaxChunk::BuildFromSortedRun(run, art_schema, false);
  ASSERT_TRUE(built.HasValue());
  const PaxChunk chunk = std::move(built.Value());
  ArtifactRef art;
  art.kind = ArtifactRef::Kind::kChunk;
  art.chunk = &chunk;
  art.schema = &art_schema;
  Fragment fragment;
  fragment.top_k = TopKSpec{.col = 0, .k = 2, .descending = true};

  auto result = Execute(Runtime::kNative, {art}, fragment, frag_schema);

  ASSERT_TRUE(result.HasValue());
  EXPECT_TRUE(result.Value().top_k.empty());
}

TEST_F(FragmentAuditTest,
       RejectsUnsupportedAggregateOrResidualCombinedWithTerminalOp) {
  auto artifacts = Artifacts();
  Fragment wasm_distinct;
  wasm_distinct.aggregate = Aggregate{
      .kind = AggregateKind::kApproxCountDistinct, .col = 1, .terms = {}};

  const CostReport est =
      Estimate(Runtime::kWasm, {artifacts[0]}, wasm_distinct);
  const StatusOr<ExecResult> exec =
      Execute(Runtime::kWasm, {artifacts[0]}, wasm_distinct, schema_);

  EXPECT_EQ(est.coverage, Coverage::kNone);
  ASSERT_TRUE(exec.HasValue());
  EXPECT_TRUE(exec.Value().rejected);
  EXPECT_EQ(exec.Value().coverage, Coverage::kNone);
  EXPECT_EQ(exec.Value().status.GetCode(), StatusCode::kNotImplemented);

  Fragment residual_limit;
  residual_limit.conjuncts.push_back({.kind = ConjunctKind::kCompare,
                                      .col = 0,
                                      .op = CompareOp::kEq,
                                      .literal_kind = LiteralKind::kDoubleBits,
                                      .int64_literal = 0,
                                      .bytes_literal = {},
                                      .in_literals = {},
                                      .bytes_literal_hi = {}});
  residual_limit.limit_rows = 2;

  EXPECT_EQ(Estimate(Runtime::kNative, {artifacts[0]}, residual_limit).coverage,
            Coverage::kNone);
  const StatusOr<ExecResult> res_exec =
      Execute(Runtime::kNative, {artifacts[0]}, residual_limit, schema_);
  ASSERT_TRUE(res_exec.HasValue());
  EXPECT_TRUE(res_exec.Value().rejected);
  EXPECT_EQ(res_exec.Value().coverage, Coverage::kNone);
}

TEST_F(FragmentAuditTest,
       RejectsNullGroupKeysTopKOrProjectionAndCorruptRunsInsteadOfDropping) {
  auto artifacts = Artifacts();

  Fragment null_group;
  null_group.group_cols = {1};
  null_group.aggregate =
      Aggregate{.kind = AggregateKind::kCountStar, .col = 0, .terms = {}};
  const StatusOr<ExecResult> g_res =
      Execute(Runtime::kNative, {artifacts[0]}, null_group, schema_);
  ASSERT_TRUE(g_res.HasValue());
  EXPECT_TRUE(g_res.Value().rejected);

  Fragment null_topk;
  null_topk.top_k = TopKSpec{.col = 1, .k = 2, .descending = true};
  const StatusOr<ExecResult> t_res =
      Execute(Runtime::kNative, {artifacts[0]}, null_topk, schema_);
  ASSERT_TRUE(t_res.HasValue());
  EXPECT_TRUE(t_res.Value().rejected);

  Fragment null_proj;
  null_proj.projection = {1};
  const StatusOr<ExecResult> p_res =
      Execute(Runtime::kNative, {artifacts[0]}, null_proj, schema_);
  ASSERT_TRUE(p_res.HasValue());
  EXPECT_TRUE(p_res.Value().rejected);

  const SortedRun bad_run({0, 0, 0, 10}, {SortedRun::Entry(0, 0, false)}, 1);
  ArtifactRef bad_art{.kind = ArtifactRef::Kind::kRun,
                      .run = &bad_run,
                      .generation = 1,
                      .schema = &schema_};
  Fragment scan_frag;
  const StatusOr<ExecResult> bad_exec =
      Execute(Runtime::kNative, {bad_art}, scan_frag, schema_);
  const StatusOr<KeyValueRows> bad_kv =
      MaterializeKeyValue(Runtime::kNative, {bad_art}, scan_frag, schema_, 1);

  ASSERT_TRUE(bad_exec.HasValue());
  EXPECT_TRUE(bad_exec.Value().rejected);
  EXPECT_EQ(bad_exec.Value().status.GetCode(), StatusCode::kCorruption);
  EXPECT_FALSE(bad_kv.HasValue());
  EXPECT_EQ(bad_kv.GetStatus().GetCode(), StatusCode::kCorruption);
}

TEST_F(FragmentAuditTest,
       QuoteAndDedupHonorLiteralKindNonModeStatsAndArtifactGeneration) {
  PaxChunk::Footer footer;
  footer.row_group_count = 1;
  footer.column_count = 3;
  footer.row_counts = {4};
  footer.column_offsets = {0, 8, 16, 24};
  footer.encodings = {0, 0, 0};
  footer.params = {0, 0, 0};
  footer.ext_stats_present = true;
  footer.col_mins = {1, 0, 0};
  footer.col_maxs = {10, 5, 0};
  footer.col_modes = {5, 5, 0};
  PaxChunk chunk(std::vector<char>(32, 0), std::move(footer));
  ArtifactRef art{
      .kind = ArtifactRef::Kind::kChunk, .chunk = &chunk, .schema = &schema_};

  Conjunct str_eq{.kind = ConjunctKind::kCompare,
                  .col = 2,
                  .op = CompareOp::kEq,
                  .literal_kind = LiteralKind::kBytes,
                  .int64_literal = 0,
                  .bytes_literal = "zero",
                  .in_literals = {},
                  .bytes_literal_hi = {}};
  Conjunct mode_eq{.kind = ConjunctKind::kCompare,
                   .col = 0,
                   .op = CompareOp::kEq,
                   .literal_kind = LiteralKind::kInt64,
                   .int64_literal = 5,
                   .bytes_literal = {},
                   .in_literals = {},
                   .bytes_literal_hi = {}};
  const std::vector<ConjunctQuote> quotes =
      Quote(Runtime::kNative, {art}, {str_eq, mode_eq});

  ASSERT_EQ(quotes.size(), 2U);
  EXPECT_NE(quotes[0].klass, QuoteClass::kMetadata);
  EXPECT_NE(quotes[1].klass, QuoteClass::kMetadata);

  const SortedRun old_run =
      fuzz::MakeRun({Row({Value(1), Value(10), Value("old")})}, schema_, 1);
  const SortedRun new_run =
      fuzz::MakeRun({Row({Value(1), Value(99), Value("new")})}, schema_, 1);
  const std::vector<ArtifactRef> gen_arts{{.kind = ArtifactRef::Kind::kRun,
                                           .run = &old_run,
                                           .generation = 1,
                                           .schema = &schema_},
                                          {.kind = ArtifactRef::Kind::kRun,
                                           .run = &new_run,
                                           .generation = 2,
                                           .schema = &schema_}};
  Fragment agg_frag;
  agg_frag.aggregate =
      Aggregate{.kind = AggregateKind::kSum, .col = 1, .terms = {}};

  const StatusOr<ExecResult> res =
      Execute(Runtime::kNative, gen_arts, agg_frag, schema_);

  ASSERT_TRUE(res.HasValue());
  EXPECT_EQ(res.Value().scalar_value, 99);
}

TEST_F(FragmentAuditTest, EstimateAndMultiColumnProjectionCoverArtifactKinds) {
  auto artifacts = Artifacts();
  Fragment range_proj;
  range_proj.access = AccessMode::kKeyRange;
  range_proj.range_lo = 2;
  range_proj.range_hi = 3;
  range_proj.projection = {0, 1};
  range_proj.limit_rows = 1;

  const CostReport est_all = Estimate(Runtime::kNative, artifacts, range_proj);
  const StatusOr<ExecResult> exec =
      Execute(Runtime::kNative, {artifacts[0]}, range_proj, schema_);

  EXPECT_EQ(est_all.coverage, Coverage::kFull);
  EXPECT_EQ(est_all.output_rows, 1U);
  ASSERT_TRUE(exec.HasValue());
  EXPECT_EQ(exec.Value().projected_width, 2U);
  EXPECT_EQ(exec.Value().output_rows, 1U);

  Fragment point_frag;
  point_frag.access = AccessMode::kPoint;
  point_frag.point_key = 3;
  point_frag.top_k = TopKSpec{.col = 0, .k = 1, .descending = false};
  const CostReport point_est =
      Estimate(Runtime::kNative, artifacts, point_frag);
  EXPECT_EQ(point_est.coverage, Coverage::kFull);
  EXPECT_EQ(point_est.output_kind, OutputKind::kTopK);
}

TEST_F(FragmentAuditTest,
       CoversComparisonsVarcharRangesNullChecksAggregatesAndEstimate) {
  auto artifacts = Artifacts();
  ASSERT_EQ(artifacts.size(), 3U);

  const Schema mixed(
      "m", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  const std::vector<Row> rows{
      Row({Value(1), Value(10), Value("alpha")}),
      Row({Value(2), Value(), Value("beta")}),
      Row({Value(3), Value(30), Value("prefix_x")}),
      Row({Value(4), Value(40), Value()}),
  };
  const SortedRun run = fuzz::MakeRun(rows, mixed, 1);
  auto chunk_or = PaxChunk::BuildFromSortedRun(run, mixed, false);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk chunk = std::move(chunk_or.Value());
  MemTable memtable(mixed);
  for (const auto& row : rows) {
    ASSERT_EQ(memtable.Put(row), Status::kSuccess);
  }
  auto mem_rows = memtable.Snapshot();
  for (size_t i = 0; i < mem_rows.size(); ++i) {
    mem_rows[i].second.version = static_cast<txn_id_t>(i + 1);
  }
  const std::vector<ArtifactRef> mixed_arts{
      {.kind = ArtifactRef::Kind::kChunk, .chunk = &chunk, .schema = &mixed},
      {.kind = ArtifactRef::Kind::kRun, .run = &run, .schema = &mixed},
      {.kind = ArtifactRef::Kind::kMemSnapshot,
       .mem_rows = &mem_rows,
       .schema = &mixed},
  };

  for (const CompareOp op : {CompareOp::kEq, CompareOp::kNe, CompareOp::kLt,
                             CompareOp::kLe, CompareOp::kGt, CompareOp::kGe}) {
    Fragment int_cmp;
    Conjunct c;
    c.kind = ConjunctKind::kCompare;
    c.col = 1;
    c.op = op;
    c.literal_kind = LiteralKind::kInt64;
    c.int64_literal = 30;
    int_cmp.conjuncts.push_back(std::move(c));
    Aggregate agg;
    agg.kind = AggregateKind::kCountCol;
    agg.col = 1;
    int_cmp.aggregate = std::move(agg);
    const CostReport rep = Estimate(Runtime::kNative, mixed_arts, int_cmp);
    EXPECT_EQ(rep.coverage, Coverage::kFull);
    for (const ArtifactRef& art : mixed_arts) {
      const StatusOr<ExecResult> res =
          Execute(Runtime::kNative, {art}, int_cmp, mixed);
      ASSERT_TRUE(res.HasValue()) << res.GetStatus();
      EXPECT_EQ(res.Value().coverage, Coverage::kFull);
    }
  }

  for (const CompareOp op :
       {CompareOp::kEq, CompareOp::kNe, CompareOp::kLt, CompareOp::kLe,
        CompareOp::kGt, CompareOp::kGe, CompareOp::kPrefix}) {
    Fragment str_cmp;
    Conjunct c;
    c.kind = ConjunctKind::kCompare;
    c.col = 2;
    c.op = op;
    c.literal_kind = LiteralKind::kBytes;
    c.bytes_literal = "prefix";
    str_cmp.conjuncts.push_back(std::move(c));
    Aggregate agg;
    agg.kind = AggregateKind::kCountStar;
    str_cmp.aggregate = std::move(agg);
    for (const ArtifactRef& art : mixed_arts) {
      const StatusOr<ExecResult> res =
          Execute(Runtime::kNative, {art}, str_cmp, mixed);
      ASSERT_TRUE(res.HasValue());
      EXPECT_EQ(res.Value().coverage, Coverage::kFull);
    }
  }

  Fragment extreme_bounds;
  {
    Conjunct c1;
    c1.kind = ConjunctKind::kCompare;
    c1.col = 1;
    c1.op = CompareOp::kLt;
    c1.literal_kind = LiteralKind::kInt64;
    c1.int64_literal = std::numeric_limits<int64_t>::min();
    extreme_bounds.conjuncts.push_back(std::move(c1));
    Conjunct c2;
    c2.kind = ConjunctKind::kCompare;
    c2.col = 1;
    c2.op = CompareOp::kGt;
    c2.literal_kind = LiteralKind::kInt64;
    c2.int64_literal = std::numeric_limits<int64_t>::max();
    extreme_bounds.conjuncts.push_back(std::move(c2));
    Conjunct c3;
    c3.kind = ConjunctKind::kIn;
    c3.col = 1;
    c3.literal_kind = LiteralKind::kInt64;
    extreme_bounds.conjuncts.push_back(std::move(c3));
  }
  {
    Aggregate agg;
    agg.kind = AggregateKind::kCountStar;
    extreme_bounds.aggregate = std::move(agg);
  }
  for (const ArtifactRef& art : mixed_arts) {
    const StatusOr<ExecResult> empty_res =
        Execute(Runtime::kNative, {art}, extreme_bounds, mixed);
    ASSERT_TRUE(empty_res.HasValue());
    EXPECT_EQ(empty_res.Value().scalar_value, 0);
  }

  Fragment null_agg;
  {
    Conjunct c;
    c.kind = ConjunctKind::kIsNull;
    c.col = 1;
    c.negated = false;
    null_agg.conjuncts.push_back(std::move(c));
    Aggregate agg;
    agg.kind = AggregateKind::kCountStar;
    null_agg.aggregate = std::move(agg);
  }
  for (const ArtifactRef& art : mixed_arts) {
    const StatusOr<ExecResult> res =
        Execute(Runtime::kNative, {art}, null_agg, mixed);
    ASSERT_TRUE(res.HasValue());
    EXPECT_EQ(res.Value().scalar_count, 1U);
  }

  Fragment not_null_min;
  {
    Conjunct c;
    c.kind = ConjunctKind::kIsNull;
    c.col = 1;
    c.negated = true;
    not_null_min.conjuncts.push_back(std::move(c));
    Aggregate agg;
    agg.kind = AggregateKind::kMin;
    agg.col = 1;
    not_null_min.aggregate = std::move(agg);
  }
  for (const ArtifactRef& art : mixed_arts) {
    const StatusOr<ExecResult> res =
        Execute(Runtime::kNative, {art}, not_null_min, mixed);
    ASSERT_TRUE(res.HasValue());
    EXPECT_EQ(res.Value().scalar_value, 10);
  }

  Fragment max_frag;
  {
    Aggregate agg;
    agg.kind = AggregateKind::kMax;
    agg.col = 1;
    max_frag.aggregate = std::move(agg);
  }
  Fragment acd_frag;
  {
    Aggregate agg;
    agg.kind = AggregateKind::kApproxCountDistinct;
    agg.col = 1;
    acd_frag.aggregate = std::move(agg);
  }
  Fragment kv_frag;
  kv_frag.access = AccessMode::kKeyRange;
  kv_frag.range_lo = 1;
  kv_frag.range_hi = 3;
  kv_frag.projection = {0, 1};
  for (const ArtifactRef& art : mixed_arts) {
    EXPECT_EQ(
        Execute(Runtime::kNative, {art}, max_frag, mixed).Value().scalar_value,
        40);
    EXPECT_GE(
        Execute(Runtime::kNative, {art}, acd_frag, mixed).Value().scalar_count,
        1U);
    const auto kv =
        MaterializeKeyValue(Runtime::kNative, {art}, kv_frag, mixed, 1);
    ASSERT_TRUE(kv.HasValue());
    EXPECT_EQ(kv.Value().keys.size(), 3U);
  }

  Fragment mvcc_bound;
  mvcc_bound.read_version = 2;
  {
    Aggregate agg;
    agg.kind = AggregateKind::kCountStar;
    mvcc_bound.aggregate = std::move(agg);
  }
  const CostReport mvcc_est =
      Estimate(Runtime::kNative, mixed_arts, mvcc_bound);
  EXPECT_EQ(mvcc_est.coverage, Coverage::kNone);
}

TEST(FragmentCompositeAuditTest,
     RejectsNewerChunkShadowingOlderRunToPreventTombstoneResurrection) {
  const Schema sc("chunk_tombstone", {Column("k", ValueType::kInt64),
                                      Column("v", ValueType::kInt64)});
  const SortedRun old_run = fuzz::MakeRun({Row({Value(1), Value(100)})}, sc, 1);
  MemTable mt(sc);
  mt.SetGlobalVersionMode(true);
  const Row r1({Value(1), Value(100)});
  ASSERT_EQ(mt.Put(r1), Status::kSuccess);
  ASSERT_EQ(mt.Delete(r1.EncodeKeyMemcomparableFormat(sc)), Status::kSuccess);
  std::vector<char> blob;
  std::vector<uint32_t> key_offs;
  std::vector<uint32_t> row_offs;
  std::vector<uint8_t> deleted;
  size_t gen = 0;
  ASSERT_EQ(mt.Sync(&blob, &key_offs, &row_offs, &gen, &deleted),
            Status::kSuccess);
  std::vector<SortedRun::Entry> entries;
  entries.reserve(key_offs.size());
  for (size_t i = 0; i < key_offs.size(); ++i) {
    entries.emplace_back(key_offs[i], row_offs[i], deleted[i] != 0);
  }
  const SortedRun tomb_run(std::move(blob), std::move(entries), 2);
  auto chunk_or = PaxChunk::BuildFromSortedRun(tomb_run, sc, false);
  ASSERT_TRUE(chunk_or.HasValue());
  const PaxChunk tomb_chunk = std::move(chunk_or.Value());

  const ArtifactSet mixed{
      {.kind = ArtifactRef::Kind::kRun,
       .run = &old_run,
       .generation = 5,
       .schema = &sc},
      {.kind = ArtifactRef::Kind::kChunk,
       .chunk = &tomb_chunk,
       .generation = 10,
       .schema = &sc},
  };
  Fragment frag;
  frag.aggregate = Aggregate{.kind = AggregateKind::kCountStar, .col = 0};

  const CostReport est = Estimate(Runtime::kNative, mixed, frag);
  const StatusOr<ExecResult> exec = Execute(Runtime::kNative, mixed, frag, sc);

  EXPECT_EQ(est.coverage, Coverage::kNone);
  ASSERT_TRUE(exec.HasValue());
  EXPECT_TRUE(exec.Value().rejected);
  EXPECT_EQ(exec.Value().coverage, Coverage::kNone);
  EXPECT_EQ(exec.Value().status.GetCode(), StatusCode::kNotImplemented);
}

TEST(FragmentCompositeAuditTest,
     EqualGenerationTombstoneWinsRegardlessOfArtifactOrder) {
  const Schema sc("eq_gen", {Column("k", ValueType::kInt64),
                             Column("v", ValueType::kInt64)});
  const Row r1({Value(1), Value(100)});
  const SortedRun live_run = fuzz::MakeRun({r1}, sc, 1);
  MemTable mt(sc);
  mt.SetGlobalVersionMode(true);
  ASSERT_EQ(mt.Put(r1), Status::kSuccess);
  ASSERT_EQ(mt.Delete(r1.EncodeKeyMemcomparableFormat(sc)), Status::kSuccess);
  const auto mem_snap = mt.Snapshot();

  const ArtifactRef run_ref{.kind = ArtifactRef::Kind::kRun,
                            .run = &live_run,
                            .generation = 5,
                            .schema = &sc};
  const ArtifactRef mem_ref{.kind = ArtifactRef::Kind::kMemSnapshot,
                            .mem_rows = &mem_snap,
                            .generation = 5,
                            .schema = &sc};
  Fragment frag;
  frag.aggregate = Aggregate{.kind = AggregateKind::kCountStar, .col = 0};

  const StatusOr<ExecResult> run_first =
      Execute(Runtime::kNative, {run_ref, mem_ref}, frag, sc);
  const StatusOr<ExecResult> mem_first =
      Execute(Runtime::kNative, {mem_ref, run_ref}, frag, sc);

  ASSERT_TRUE(run_first.HasValue());
  ASSERT_TRUE(mem_first.HasValue());
  EXPECT_FALSE(run_first.Value().rejected);
  EXPECT_FALSE(mem_first.Value().rejected);
  EXPECT_EQ(run_first.Value().scalar_value, 0);
  EXPECT_EQ(mem_first.Value().scalar_value, 0);
}

TEST(FragmentCompositeAuditTest,
     RejectsUnboundedMemSnapshotWithEntriesNewerThanReadVersion) {
  const Schema sc("mvcc_mem", {Column("k", ValueType::kInt64),
                               Column("v", ValueType::kInt64)});
  MemTable mt(sc);
  mt.SetGlobalVersionMode(true);
  ASSERT_EQ(mt.Put(Row({Value(1), Value(100)})), Status::kSuccess);
  const auto bounded_snap = mt.Snapshot(mt.Snapshot().front().second.version);
  const uint64_t v1 = bounded_snap.front().second.version;
  ASSERT_EQ(mt.Put(Row({Value(1), Value(200)})), Status::kSuccess);
  const auto unbounded_snap = mt.Snapshot();

  Fragment frag;
  frag.read_version = v1;
  frag.aggregate = Aggregate{.kind = AggregateKind::kSum, .col = 1};

  const ArtifactRef unbounded_ref{.kind = ArtifactRef::Kind::kMemSnapshot,
                                  .mem_rows = &unbounded_snap,
                                  .generation = 0,
                                  .schema = &sc};
  const ArtifactRef bounded_ref{.kind = ArtifactRef::Kind::kMemSnapshot,
                                .mem_rows = &bounded_snap,
                                .generation = 0,
                                .schema = &sc};

  const StatusOr<ExecResult> bad =
      Execute(Runtime::kNative, {unbounded_ref}, frag, sc);
  const StatusOr<ExecResult> good =
      Execute(Runtime::kNative, {bounded_ref}, frag, sc);

  ASSERT_TRUE(bad.HasValue());
  EXPECT_TRUE(bad.Value().rejected);
  EXPECT_EQ(bad.Value().coverage, Coverage::kNone);
  ASSERT_TRUE(good.HasValue());
  EXPECT_FALSE(good.Value().rejected);
  EXPECT_EQ(good.Value().coverage, Coverage::kFull);
  EXPECT_EQ(good.Value().scalar_value, 100);
}

TEST(FragmentCompositeAuditTest,
     CollatedVarcharConjunctIsResidualNotEvaluatedByteOrder) {
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(1);
  const Schema sc("ci_frag", {Column("k", ValueType::kInt64), ci_col});
  const SortedRun run = fuzz::MakeRun({Row({Value(1), Value("ABC")})}, sc);
  const PaxChunk chunk = PaxChunk::BuildFromSortedRun(run, sc).MoveValue();
  const ArtifactRef ref{.kind = ArtifactRef::Kind::kChunk,
                        .chunk = &chunk,
                        .generation = 0,
                        .schema = &sc};
  Fragment frag;
  Conjunct c;
  c.kind = ConjunctKind::kCompare;
  c.col = 1;
  c.op = CompareOp::kEq;
  c.literal_kind = LiteralKind::kBytes;
  c.bytes_literal = "abc";
  frag.conjuncts.push_back(std::move(c));

  const StatusOr<ExecResult> res = Execute(Runtime::kNative, {ref}, frag, sc);

  ASSERT_TRUE(res.HasValue());
  EXPECT_EQ(res.Value().coverage, Coverage::kPartial);
  EXPECT_EQ(res.Value().rows_unknown, 1U);
}

TEST(FragmentCompositeAuditTest,
     GroupByFastPathDetectsIntermediateOverflowCancellation) {
  const Schema sc("gb_ovf", {Column("g", ValueType::kInt64),
                             Column("v", ValueType::kInt64)});
  const SortedRun run = fuzz::MakeRun(
      {Row({Value(1), Value(std::numeric_limits<int64_t>::max())}),
       Row({Value(1), Value(1)}), Row({Value(1), Value(-1)})},
      sc);
  const PaxChunk chunk = PaxChunk::BuildFromSortedRun(run, sc).MoveValue();
  const ArtifactRef ref{.kind = ArtifactRef::Kind::kChunk,
                        .chunk = &chunk,
                        .generation = 0,
                        .schema = &sc};
  Fragment frag;
  frag.group_cols = {0};
  frag.aggregate = Aggregate{.kind = AggregateKind::kSum, .col = 1};

  const StatusOr<ExecResult> res = Execute(Runtime::kNative, {ref}, frag, sc);

  EXPECT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kIsInfinity);
}

TEST(FragmentCompositeAuditTest,
     MultiArtifactNonInt64KeyRejectsInsteadOfClaimingFullCoverage) {
  const Schema sc("vk_tbl", {Column("k", ValueType::kVarChar),
                             Column("v", ValueType::kInt64)});
  const SortedRun r1 = fuzz::MakeRun({Row({Value("a"), Value(10)})}, sc, 1);
  const SortedRun r2 = fuzz::MakeRun({Row({Value("a"), Value(20)})}, sc, 2);
  const ArtifactRef a1{.kind = ArtifactRef::Kind::kRun,
                       .run = &r1,
                       .generation = 1,
                       .schema = &sc};
  const ArtifactRef a2{.kind = ArtifactRef::Kind::kRun,
                       .run = &r2,
                       .generation = 2,
                       .schema = &sc};
  Fragment frag;
  frag.aggregate = Aggregate{.kind = AggregateKind::kCountStar, .col = 0};

  const CostReport est = Estimate(Runtime::kNative, {a1, a2}, frag);
  const StatusOr<ExecResult> res =
      Execute(Runtime::kNative, {a1, a2}, frag, sc);

  EXPECT_EQ(est.coverage, Coverage::kNone);
  ASSERT_TRUE(res.HasValue());
  EXPECT_TRUE(res.Value().rejected);
  EXPECT_EQ(res.Value().coverage, Coverage::kNone);
}

TEST(FragmentCompositeAuditTest, TopKFastPathRejectsCorruptChunk) {
  const Schema sc("topk_bad", {Column("k", ValueType::kInt64),
                               Column("v", ValueType::kInt64)});
  const SortedRun run = fuzz::MakeRun(
      {Row({Value(1), Value(10)}), Row({Value(2), Value(20)})}, sc);
  PaxChunk chunk = PaxChunk::BuildFromSortedRun(run, sc).MoveValue();
  // Corrupt the value column's offset so TryDecodeInt64ColumnRg fails.
  const_cast<PaxChunk::Footer&>(chunk.GetFooter()).column_offsets[1] =
      static_cast<uint32_t>(chunk.Data().size() + 64U);
  const ArtifactRef ref{.kind = ArtifactRef::Kind::kChunk,
                        .chunk = &chunk,
                        .generation = 0,
                        .schema = &sc};
  Fragment frag;
  frag.top_k = TopKSpec{.col = 1, .k = 1, .descending = false};

  const StatusOr<ExecResult> res = Execute(Runtime::kNative, {ref}, frag, sc);

  ASSERT_TRUE(res.HasValue());
  EXPECT_TRUE(res.Value().rejected);
  EXPECT_EQ(res.Value().coverage, Coverage::kNone);
  EXPECT_EQ(res.Value().status.GetCode(), StatusCode::kCorruption);
}

}  // namespace
TEST(FragmentTest, ScanChunkClampsHandCraftedRowGroupCountWithoutThrowing) {
  const Schema sc("frag_clamp", {Column("k", ValueType::kInt64)});
  PaxChunk::Footer bad_footer;
  bad_footer.row_group_count = 0xFFFFFFFFU;
  bad_footer.column_count = 1;
  bad_footer.key_column_index = 0;
  bad_footer.key_column_type = static_cast<uint8_t>(ValueType::kInt64);
  PaxChunk chunk({}, std::move(bad_footer));

  const ArtifactRef ref{.kind = ArtifactRef::Kind::kChunk,
                        .chunk = &chunk,
                        .generation = 0,
                        .schema = &sc};
  Fragment frag;
  frag.access = AccessMode::kFilterScan;

  const StatusOr<ExecResult> res = Execute(Runtime::kNative, {ref}, frag, sc);

  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
}

TEST(FragmentTest, MaterializeKeyValueDeclinesNullKeyRows) {
  const Schema sc("kv_null_key", {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kInt64)});
  std::vector<std::pair<std::string, RowEntry>> mem;
  mem.emplace_back("k0", RowEntry(Row({Value(), Value(int64_t{7})})));
  mem.emplace_back("k1", RowEntry(Row({Value(int64_t{0}), Value(int64_t{8})})));
  const ArtifactRef ref{.kind = ArtifactRef::Kind::kMemSnapshot,
                        .mem_rows = &mem,
                        .generation = 1,
                        .schema = &sc};
  Fragment frag;
  frag.access = AccessMode::kFilterScan;

  const StatusOr<KeyValueRows> res =
      MaterializeKeyValue(Runtime::kNative, {ref}, frag, sc, 1);

  EXPECT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kNotImplemented);
}

}  // namespace tinylamb
