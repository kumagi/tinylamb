/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_ooc_fuzzer.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <limits>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "gtest/gtest.h"
#include "ooc_regression_files.hpp"
#include "query/plan_cache.hpp"
#include "query/scoped_db_fuzzer_util.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_ooc_fuzzer_query_gen.hpp"
#include "type/row.hpp"

namespace tinylamb {
namespace {

TEST(SqlOocFuzzer, NonReproducingVerifyMarkerIsFiltered) {
  // OocFuzzTry's "replay held" marker used to lack the "flaky" substring, so
  // a non-reproducing finding was persisted as a green regression and aborted
  // the worker instead of being skipped.
  EXPECT_NE(kOocNonReproducingVerify.find(kFlakyVerifyMarker),
            std::string_view::npos);
  // Never delete a pre-existing file just because its name collides with a
  // generated one: pick a name that is free for both the .test and its report,
  // and clean up whatever the emitter actually created on scope exit (the
  // filter may regress and start writing the pair).
  std::string fname;
  std::string stem;
  for (int attempt = 0; attempt < 100; ++attempt) {
    const std::string candidate =
        "sql_ooc_fuzz-repro-nondet-" + RandomString(12) + ".test";
    const std::string candidate_stem =
        candidate.substr(0, candidate.size() - 5);
    if (!std::filesystem::exists(candidate) &&
        !std::filesystem::exists(candidate_stem + ".report.txt")) {
      fname = candidate;
      stem = candidate_stem;
      break;
    }
  }
  ASSERT_FALSE(fname.empty());
  struct Cleanup {  // NOLINT(cppcoreguidelines-special-member-functions):
                    // scope-owned cleanup.
    std::string fname;
    std::string stem;
    ~Cleanup() {
      std::error_code ec;
      std::filesystem::remove(fname, ec);
      std::filesystem::remove(stem + ".report.txt", ec);
    }
  } cleanup{.fname = fname, .stem = stem};
  EmitFuzzFinding("sql_ooc_fuzz", 42, fname, "-- tinylamb-ooc-test v1\n",
                  "non-reproducing failure", kOocNonReproducingVerify);
  EXPECT_FALSE(std::filesystem::exists(fname));
  EXPECT_FALSE(std::filesystem::exists(stem + ".report.txt"));
}

TEST(OocRngTest, PickHandlesFullWidthAndHighestInt64Intervals) {
  constexpr int64_t low = std::numeric_limits<int64_t>::min();
  constexpr int64_t high = std::numeric_limits<int64_t>::max();
  OocRng baseline(nullptr, 0, 42);
  OocRng rng(nullptr, 0, 42);
  EXPECT_EQ(
      rng.Pick(low, high),
      static_cast<int64_t>(static_cast<uint64_t>(low) + baseline.Next64()));
  EXPECT_EQ(rng.Pick(high - 1, high), high - 1 + (baseline.Next32() % 2));
}

TEST(OocRngTest, PadJoinsBoundBothInputsEvenForOneDistinctValue) {
  const std::vector<OocGenTable> tables{{.name = "t",
                                         .rows = 6000,
                                         .key_lo = 1,
                                         .key_hi = 6000,
                                         .groups = 1,
                                         .v_mod = 1}};
  OocRng rng(nullptr, 0, 98123);
  int found = 0;
  for (int i = 0; i < 10000 && found < 20; ++i) {
    const auto query = GenerateOocQuery(rng, tables, 2000);
    if (!query.shape.starts_with("join_pad")) {
      continue;
    }
    ++found;
    const auto first = query.sql.find(" BETWEEN ");
    ASSERT_NE(first, std::string::npos) << query.sql;
    EXPECT_NE(query.sql.find(" BETWEEN ", first + 1), std::string::npos)
        << query.sql;
  }
  EXPECT_EQ(found, 20);
}

TEST(OocRngTest, EmptyChoicesRaiseAndSingletonReturnsMember) {
  OocRng rng(nullptr, 0, 42);
  EXPECT_THROW(rng.OneOf(std::vector<int>{}), std::out_of_range);
  const std::vector<int> one{7};
  EXPECT_EQ(&rng.OneOf(one), &one.front());
}

TEST(OocRngTest, GeneratesNumericCollatedAndLateralShapes) {
  const std::vector<OocGenTable> tables{{.name = "t0",
                                         .rows = 600,
                                         .key_lo = 1,
                                         .key_hi = 600,
                                         .groups = 12,
                                         .v_mod = 50},
                                        {.name = "t1",
                                         .rows = 400,
                                         .key_lo = 1,
                                         .key_hi = 400,
                                         .groups = 8,
                                         .v_mod = 40}};
  OocRng rng(nullptr, 0, 0xC0DE2026ULL);
  bool saw_numeric = false;
  bool saw_collated = false;
  bool saw_lateral = false;
  bool saw_grouping_sets = false;

  for (int i = 0; i < 400; ++i) {
    const auto q = GenerateOocQuery(rng, tables, 2000);
    if (q.shape.starts_with("numeric_")) {
      saw_numeric = true;
      if (q.shape.starts_with("numeric_grouping_sets")) {
        saw_grouping_sets = true;
      }
    } else if (q.shape.starts_with("collated_")) {
      saw_collated = true;
    } else if (q.shape.starts_with("lateral_")) {
      saw_lateral = true;
    }
  }

  EXPECT_TRUE(saw_numeric);
  EXPECT_TRUE(saw_collated);
  EXPECT_TRUE(saw_lateral);
  EXPECT_TRUE(saw_grouping_sets);
}

bool Verbose() {
  return ::tinylamb::platform::GetEnv("TINYLAMB_OOC_FUZZ_VERBOSE") != nullptr;
}

int FlavorIndex(const std::string& name) {
  const std::vector<std::string> names = OocFlavorNames();
  const auto it = std::ranges::find(names, name);
  return it == names.end() ? -1 : static_cast<int>(it - names.begin());
}

// Each gtest case is its own ctest unit (60 s cap, also in Debug and ASan),
// so each shard runs a single seeded session to stay well below the timeout
// even if one expensive query overshoots the nominal per-session budget.
constexpr uint64_t kSeedsPerShard = 1;
constexpr double kSecondsPerSession = 7.0;
// A sweep runs all of its failure points before the session clock is checked.
constexpr int64_t kUnitSweepPoints = 16;

// `-- failure:` header in the form scripts/ooc_fuzz.py files findings under
// ("<signature> :: <report on one line>"), so `ooc_fuzz.py replay` can tell
// STILL-FAILS from CHANGED for a trace a gtest shard wrote.
std::string FailureHeader(const std::string& signature,
                          const std::string& report) {
  std::string line = signature + " :: " + report;
  std::ranges::replace(line, '\n', ' ');
  return line.substr(0, 600);
}

std::string TracePath(uint64_t seed) {
  return "sql_ooc_fuzz-seed-" + std::to_string(seed) + ".test";
}

constexpr double kDefaultOpWatchdogTimeout = 45.0;

// Returns the configured watchdog deadline in seconds, or 0 when the watchdog
// is disabled.  Invalid or negative values fall back to the default; zero is
// a valid, documented "disabled" value and must not be discarded as if it
// were a parse failure.
double ParseOpWatchdogTimeout(const char* env) {
  if (env == nullptr) {
    return kDefaultOpWatchdogTimeout;
  }
  char* end = nullptr;
  const double parsed = std::strtod(env, &end);
  if (end != env && *end == '\0' && std::isfinite(parsed) && parsed >= 0.0) {
    return parsed;
  }
  return kDefaultOpWatchdogTimeout;
}

TEST(SqlOocFuzzer, ZeroOpTimeoutDisablesWatchdog) {
  // The docs promise that TINYLAMB_OOC_FUZZ_OP_TIMEOUT=0 turns the watchdog
  // off.  A `parsed > 0.0` guard used to swallow that value and leave the
  // 45-second watchdog armed, which failed slow hosts with a spurious hang
  // report instead of letting the session finish.
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout("0"), 0.0);
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout("0.0"), 0.0);
  // Positive values and the default still work; invalid input is not
  // mistaken for a disable request.
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout(nullptr), kDefaultOpWatchdogTimeout);
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout("7.5"), 7.5);
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout("45"), 45.0);
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout("-1"), kDefaultOpWatchdogTimeout);
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout("nan"), kDefaultOpWatchdogTimeout);
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout("inf"), kDefaultOpWatchdogTimeout);
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout("oops"), kDefaultOpWatchdogTimeout);
  EXPECT_DOUBLE_EQ(ParseOpWatchdogTimeout("3x"), kDefaultOpWatchdogTimeout);
}

// A session op that never returns would otherwise end as a bare ctest
// timeout with no trace.  The watchdog keeps the ops executed so far and,
// when one of them runs past the limit, writes the trace, names the op and
// fails the test process (TINYLAMB_OOC_FUZZ_OP_TIMEOUT seconds, default 45:
// below the 60 s cap of a ctest unit; 0 disables it).
class OpWatchdog {
 public:
  explicit OpWatchdog(uint64_t seed) : seed_(seed) {
    timeout_ = ParseOpWatchdogTimeout(
        ::tinylamb::platform::GetEnv("TINYLAMB_OOC_FUZZ_OP_TIMEOUT"));
    if (timeout_ > 0) {
      // Poll well below the deadline; a fixed 100 ms tick is coarser than a
      // short configured timeout and mis-measures the hang boundary.
      const double poll_ms = std::min(100.0, timeout_ * 1000.0 / 4.0);
      poll_ = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::duration<double, std::milli>(std::max(1.0, poll_ms)));
      thread_ = std::thread([this]() { Run(); });
    }
  }
  OpWatchdog(const OpWatchdog&) = delete;
  OpWatchdog& operator=(const OpWatchdog&) = delete;
  OpWatchdog(OpWatchdog&&) = delete;
  OpWatchdog& operator=(OpWatchdog&&) = delete;
  ~OpWatchdog() {
    stop_.store(true, std::memory_order_release);
    if (thread_.joinable()) {
      thread_.join();
    }
  }

  void SetProfile(const OocProfile& profile) {
    std::scoped_lock lock(mu_);
    trace_.profile = profile;
  }
  void Tick(const std::string& op) {
    std::scoped_lock lock(mu_);
    trace_.ops.push_back(op);
    started_ = std::chrono::steady_clock::now();
    armed_ = true;
  }
  // The production watchdog has a Disarm; this test one must too.  Once the
  // session (including its commit/crash/reopen/full-dump epilogue) is over,
  // slow report/cleanup work is not a hung op and must not be reported as one.
  void Disarm() {
    std::scoped_lock lock(mu_);
    armed_ = false;
  }

 private:
  void Run() {
    while (!stop_.load(std::memory_order_acquire)) {
      std::this_thread::sleep_for(poll_);
      std::scoped_lock lock(mu_);
      if (!armed_ || std::chrono::duration<double>(
                         std::chrono::steady_clock::now() - started_)
                             .count() < timeout_) {
        continue;
      }
      const std::string& op = trace_.ops.back();
      const std::string signature = "hang / " + op.substr(0, op.find(' '));
      const std::string report = "op ran longer than " +
                                 std::to_string(static_cast<int>(timeout_)) +
                                 " s (hang or livelock): " + op.substr(0, 400);
      {
        std::ofstream out(TracePath(seed_));
        out << SerializeOocTest(seed_, trace_,
                                FailureHeader(signature, report));
        if (!out) {
          std::cerr << "failed to write trace " << TracePath(seed_) << "\n";
        }
      }
      std::cerr << "failing seed=" << seed_ << " (trace attempted at "
                << TracePath(seed_) << ")\n"
                << report << "\n"
                << std::flush;
      std::_Exit(1);
    }
  }

  uint64_t seed_;
  double timeout_{0};
  std::chrono::milliseconds poll_{std::chrono::milliseconds(100)};
  std::mutex mu_;
  OocTrace trace_;
  std::chrono::steady_clock::time_point started_;
  bool armed_{false};
  std::atomic<bool> stop_{false};
  std::thread thread_;
};

// Runs `count` seeded sessions of one flavour (-1 = drawn from the seed) and
// returns the merged statistics; a failing seed leaves its trace behind.
OocStats RunSeeds(uint64_t first, uint64_t count, OocRunOptions options,
                  bool* any_pool_capped = nullptr) {
  options.verbose = Verbose();
  if (options.budget_seconds <= 0) {
    options.budget_seconds = kSecondsPerSession;
  }
  OocStats total;
  for (uint64_t seed = first; seed < first + count; ++seed) {
    OocStats stats;
    OocTrace trace;
    OpWatchdog watchdog(seed);
    options.on_profile = [&](const OocProfile& p) {
      if (any_pool_capped != nullptr && p.pool_bytes > 0) {
        *any_pool_capped = true;
      }
      watchdog.SetProfile(p);
    };
    options.on_op = [&](const std::string& op) { watchdog.Tick(op); };
    const std::string report =
        RunOocSession(nullptr, 0, seed, options, &stats, &trace);
    watchdog.Disarm();
    if (!report.empty()) {
      {
        std::ofstream out(TracePath(seed));
        out << SerializeOocTest(
            seed, trace, FailureHeader(OocFailureSignature(report), report));
        if (!out) {
          ADD_FAILURE() << "failed to write trace " << TracePath(seed);
        }
      }
      ADD_FAILURE() << "failing seed=" << seed << " (trace written to "
                    << TracePath(seed) << ")\n"
                    << report;
      break;
    }
    total.Merge(stats);
  }
  return total;
}

void RunShard(uint64_t shard) {
  const char* only =
      ::tinylamb::platform::GetEnv("TINYLAMB_OOC_FUZZ_ONLY_SEED");
  if (only != nullptr) {
    if (shard != 0) {
      GTEST_SKIP() << "single-seed run handled by shard 0";
    }
    char* end = nullptr;
    errno = 0;
    const unsigned long long parsed = std::strtoull(only, &end, 10);
    if (errno != 0 || end == only || *end != '\0') {
      GTEST_SKIP() << "invalid TINYLAMB_OOC_FUZZ_ONLY_SEED";
    }
    RunSeeds(parsed, 1, {});
    return;
  }
  bool any_pool_capped = false;
  // The session clock is checked between operations. Bound the input so
  // a single generated window query also fits the unit-test budget.
  const OocStats total = RunSeeds(
      shard * kSeedsPerShard, kSeedsPerShard,
      {.max_rows_per_table = 3000, .max_sweep_points = kUnitSweepPoints},
      &any_pool_capped);
  if (::testing::Test::HasFailure()) {
    return;
  }
  EXPECT_GT(total.checks, 0) << "no checks ran; harness is broken";
  EXPECT_GT(total.commits, 0) << "no commits ran; harness is broken";
  EXPECT_GT(total.crashes, 0) << "epilogue crash never ran";
  EXPECT_GT(total.rows_inserted, 0) << "no data was loaded";
  if (any_pool_capped) {
    EXPECT_GT(total.evicted_pages, 0U)
        << "no page was ever evicted: the shrunken pool is not biting";
  }
}

}  // namespace

TEST(SqlOocFuzzer, SeededSessionsShard0) { RunShard(0); }
TEST(SqlOocFuzzer, SeededSessionsShard1) { RunShard(1); }
TEST(SqlOocFuzzer, SeededSessionsShard2) { RunShard(2); }
TEST(SqlOocFuzzer, SeededSessionsShard3) { RunShard(3); }
TEST(SqlOocFuzzer, SeededSessionsShard4) { RunShard(4); }
TEST(SqlOocFuzzer, SeededSessionsShard5) { RunShard(5); }
TEST(SqlOocFuzzer, SeededSessionsShard6) { RunShard(6); }
TEST(SqlOocFuzzer, SeededSessionsShard7) { RunShard(7); }
TEST(SqlOocFuzzer, SeededSessionsShard8) { RunShard(8); }
TEST(SqlOocFuzzer, SeededSessionsShard9) { RunShard(9); }
TEST(SqlOocFuzzer, SeededSessionsShard10) { RunShard(10); }
TEST(SqlOocFuzzer, SeededSessionsShard11) { RunShard(11); }
TEST(SqlOocFuzzer, SeededSessionsShard12) { RunShard(12); }
TEST(SqlOocFuzzer, SeededSessionsShard13) { RunShard(13); }
TEST(SqlOocFuzzer, SeededSessionsShard14) { RunShard(14); }
TEST(SqlOocFuzzer, SeededSessionsShard15) { RunShard(15); }
TEST(SqlOocFuzzer, SeededSessionsShard16) { RunShard(16); }
TEST(SqlOocFuzzer, SeededSessionsShard17) { RunShard(17); }
TEST(SqlOocFuzzer, SeededSessionsShard18) { RunShard(18); }
TEST(SqlOocFuzzer, SeededSessionsShard19) { RunShard(19); }
TEST(SqlOocFuzzer, SeededSessionsShard20) { RunShard(20); }
TEST(SqlOocFuzzer, SeededSessionsShard21) { RunShard(21); }
TEST(SqlOocFuzzer, SeededSessionsShard22) { RunShard(22); }
TEST(SqlOocFuzzer, SeededSessionsShard23) { RunShard(23); }

// The inject flavour must reach failure points and see them fire.
TEST(SqlOocFuzzer, InjectFlavorSweepsFailurePoints) {
  const OocStats total = RunSeeds(
      2000, 2,
      {.max_sweep_points = kUnitSweepPoints, .flavor = FlavorIndex("inject")});
  if (::testing::Test::HasFailure()) {
    return;
  }
  EXPECT_GT(total.sweeps, 0) << "no sweep ran";
  EXPECT_GT(total.sweep_fired, 0) << "no injected failure ever fired";
}

// The huge-transaction flavour must push uncommitted pages out of the pool.
class OocBigTxnTest : public ::testing::TestWithParam<uint64_t> {};

TEST_P(OocBigTxnTest, BigTxnFlavorSpillsUncommittedPages) {
  const OocStats total = RunSeeds(GetParam(), 1,
                                  {.max_rows_per_table = 3000,
                                   .max_sweep_points = kUnitSweepPoints,
                                   .flavor = FlavorIndex("bigtxn")});
  if (::testing::Test::HasFailure()) {
    return;
  }
  EXPECT_GT(total.uncommitted_spill_evictions, 0U)
      << "no uncommitted page was ever evicted to the private spill area";
}

INSTANTIATE_TEST_SUITE_P(SeedShards, OocBigTxnTest,
                         ::testing::Values(uint64_t{3000}, uint64_t{3001}));

// The textual trace is the replay contract: it must round-trip exactly.
TEST(SqlOocFuzzer, TraceRoundTrips) {
  OocTrace trace;
  trace.profile.pool_bytes = 65536;
  trace.profile.op_memory_bytes = 262144;
  trace.profile.always_spill = true;
  trace.profile.force_relational = true;
  trace.ops = {"create t0 5 10 100",
               "ins_bulk t0 1 50 7",
               "commit",
               "q ord=1 heavy=0 take=3 nv=2 vs=9 ex=1 snap=0 :: SELECT k FROM "
               "t0 ORDER BY k LIMIT 5",
               "sweep mem 20 :: check full t0",
               "check full t0"};
  const std::string text = SerializeOocTest(42, trace, "summary");
  uint64_t seed = 0;
  OocTrace parsed;
  std::string summary;
  ASSERT_TRUE(ParseOocTest(text, &seed, &parsed, &summary));
  EXPECT_EQ(seed, 42U);
  EXPECT_EQ(parsed, trace);
  EXPECT_EQ(summary, "summary");
}

TEST(SqlOocFuzzer, SignaturesBucketTheSameBugTogether) {
  EXPECT_EQ(OocFailureSignature(
                "op 12 `check full t3`: check full(t3) mismatch: SELECT k "
                "FROM t3\n  expected 5 rows, engine returned 4\n"),
            OocFailureSignature("check full(t0) mismatch: SELECT k FROM t0\n"));
  EXPECT_EQ(OocFailureSignature(
                "INSERT SELECT failed unexpectedly: INSERT INTO t1 ...\n"
                "  stream: Conflicts: insert failed on table t1\n"),
            "INSERT SELECT failed unexpectedly | stream: Conflicts");
  EXPECT_EQ(OocFailureSignature(
                "sweep mem `upd t0 all 0 0 1 0 vset 9 0 none 0 0` with failure "
                "#7: post-post-failure abort count(t0) mismatch: SELECT 1\n"),
            "sweep mem / post-post-failure abort count(t#) mismatch");
  EXPECT_NE(OocFailureSignature("crash recovery failed to reopen\n"),
            OocFailureSignature("clean reopen failed\n"));
}

// The minimizer must cut a long failing trace down to the ops the failure
// needs (`selftest` reports a fake finding once a table holds enough rows).
TEST(SqlOocFuzzer, MinimizerKeepsOnlyWhatTheFailureNeeds) {
  OocTrace trace;
  trace.profile.pool_bytes = 64 << 10;
  trace.profile.op_memory_bytes = 64 << 10;
  trace.profile.always_spill = true;
  trace.ops = {
      "create t0 5 10 40",
      "create t1 3 10 40",
      "ins_bulk t1 1 60 3",
      "commit",
      "ins_bulk t0 1 30 1",
      "check full t1",
      "upd t1 all 0 0 1 0 vset 9 0 none 0 0",
      "ins_bulk t0 31 55 2",
      "evict 0",
      "checkpoint",
      "check agg t0",
      "ins_bulk t0 56 80 4",
      "commit",
      "selftest t0 70",
      "check full t0",
      "crash",
  };
  const std::string report = ReplayOocTrace(trace, Verbose());
  ASSERT_NE(report.find("selftest threshold reached"), std::string::npos)
      << report;
  std::string final_report;
  size_t watched_ops = 0;
  const OocTrace minimized =
      MinimizeOocTrace(trace, report, /*budget_seconds=*/40, &final_report,
                       [&](const std::string&) { ++watched_ops; });
  // The CLI's --op-timeout watchdog hooks into this callback; minimization
  // replays many candidates, so it must see ops from those replays too.
  EXPECT_GT(watched_ops, 0U);
  EXPECT_NE(final_report.find("selftest threshold reached"), std::string::npos);
  // create t0, three inserts (30 + 25 + 25 >= 70 needs all of them), selftest.
  EXPECT_EQ(minimized.ops.size(), 5U) << SerializeOocTest(0, minimized, "");
  EXPECT_EQ(minimized.profile, OocProfile{});
}

TEST(SqlOocFuzzer, TempCapDuringRecoveryPreservesCommittedOutOfLineRows) {
  OocTrace trace;
  trace.profile.always_spill = true;
  trace.ops = {"create t0 58 32359 4704",
               "ins_bulk t0 17 129 695",
               "knob temp 2691072",
               "commit",
               "crash",
               "knob temp 0",
               "check full t0",
               "crash",
               "check full t0"};
  OocStats stats;

  const auto error = ReplayOocTrace(trace, Verbose(), &stats);

  ASSERT_TRUE(error.empty()) << error;
  EXPECT_EQ(stats.crashes, 2);
  EXPECT_EQ(stats.tolerated_failures, 1);
}

// A hand-written trace touching every op kind: guards the interpreter
// itself (a malformed-op regression would otherwise only show up as a
// fuzzer "finding").
TEST(SqlOocFuzzer, HandWrittenTraceHolds) {
  OocTrace trace;
  trace.profile.pool_bytes = 32 << 10;
  trace.profile.op_memory_bytes = 64 << 10;
  trace.profile.always_spill = true;
  trace.ops = {
      "create t0 7 50 900",
      "create t1 3 4000 3000",
      "create t2 1 2 3 2 2 1",
      "index t0 ix0 uk",
      "ins_bulk t0 1 400 11",
      "ins_values t0 401 410 3",
      "ins_bulk t1 1 120 5",
      "ins_bulk t2 1 300 4",
      "commit",
      "index t1 ix1 g",
      "index t0 ix2 tk",
      "check full t0",
      "check scan t1",
      "check full t2",
      "evict 0",
      "upd t0 range 10 200 1 0 pad 1500 3 vadd 5 0",
      "upd t1 grp 1 0 1 0 gmod 4 0 tag 2 0",
      "evict 0",
      "check range t0 1 500 40 3",
      "checkpoint",
      "snap open ro",
      "del t0 rmod 1 300 3 1",
      "check agg t0",
      "snap check t0",
      "q ord=0 heavy=0 take=-1 nv=1 vs=1 ex=0 snap=1 :: SELECT k, v FROM t0",
      "commit",
      "snap check t0",
      "snap close",
      "ins_copy t1 t0 1 100 1000",
      "ins_dup t0 5",
      "check window t0",
      "check strag t1",
      "check distinct t0",
      "check aggk t1",
      "check sortpad t1 20",
      "check point t0 7",
      "check grp t1 2",
      "check tag t0 2 10",
      "check joink t0 t1",
      "check joing t0 t1",
      "check leftk t0 t1",
      "check setop t0 t1 0",
      "check setop t0 t1 1",
      "check setop t0 t1 2",
      "check topn t0 25 3",
      "check winrows t2",
      "check distrows t0",
      "check joinrows t0 t1",
      "check fullk t0 t2",
      "q ord=1 heavy=0 take=-1 nv=3 vs=7 ex=1 snap=0 :: SELECT a.g, COUNT(*), "
      "SUM(b.v) FROM t0 a JOIN t2 b ON a.k = b.k GROUP BY a.g ORDER BY a.g",
      "q ord=1 heavy=0 take=4 nv=2 vs=8 ex=0 snap=0 :: SELECT k, v FROM t0 "
      "ORDER BY v DESC, k LIMIT 50",
      "q ord=0 heavy=0 take=5 nv=1 vs=3 ex=1 snap=0 :: SELECT k, ROW_NUMBER() "
      "OVER (PARTITION BY g ORDER BY k) FROM t0",
      "sweep mem 40 :: check joinrows t0 t1",
      "sweep io 20 :: q ord=0 heavy=0 take=-1 nv=1 vs=5 ex=0 snap=0 :: SELECT "
      "DISTINCT g, t FROM t0",
      "sweep mem 30 :: upd t0 range 1 50 1 0 vadd 1 0 none 0 0",
      "knob pool 16384",
      "knob spill 0",
      "knob opmem 0",
      "knob route 1",
      "check count t0",
      "knob route 0",
      "inject mem 3",
      "upd t0 all 0 0 1 0 vset 9 0 none 0 0",
      "abort",
      "analyze t0",
      "commit",
      "compact t1",
      "upd t1 range 1 50 1 0 vadd 1 0 none 0 0",
      "check full t1",
      "crash",
      "check full t0",
      "check full t1",
      "ins_bulk t0 2000 2300 9",
      "commit",
      "reopen",
      "check full t0",
      "drop t1",
      "commit",
      "crash",
      "check full t0",
  };
  OocStats stats;
  EXPECT_EQ(ReplayOocTrace(trace, Verbose(), &stats), "");
  EXPECT_GT(stats.evictions, 0);
  EXPECT_GT(stats.evicted_pages, 0U);
  EXPECT_GT(stats.diff_variants, 0);
  EXPECT_GT(stats.sweep_points, 0);
}

TEST(SqlOocFuzzer, SweepQueryBypassesPlanAndTemplateCachesViaFlags) {
  OocTrace trace;
  trace.profile = {.pool_bytes = 1048576,
                   .columnar_bytes = 65536,
                   .op_memory_bytes = 65536,
                   .always_spill = true,
                   .temp_limit_bytes = 0,
                   .force_relational = true};
  trace.ops = {
      "create t0 46 252 137",
      "ins_bulk t0 1 617 122",
      "commit",
      "sweep mem 64 :: q ord=0 heavy=0 take=11 nv=3 vs=170591679 ex=0 snap=0 "
      ":: SELECT DISTINCT SUBSTR(pad, 1, 2) AS c1, SUBSTR(pad, 1, 15) AS c2 "
      "FROM t0",
  };
  const uint64_t plan_hits_before =
      PlanCacheStats().hits.load(std::memory_order_relaxed);
  const uint64_t template_hits_before =
      PlanCacheStats().template_hits.load(std::memory_order_relaxed);

  OocStats stats;
  const std::string report = ReplayOocTrace(trace, Verbose(), &stats);

  // Tier C0 vectorized projection evaluates SUBSTR in contiguous TileArena
  // batches, so the 617-row query needs fewer than 64 memory-budget checks.
  // The sweep loop increments sweep_points for the trailing non-firing probe
  // before breaking, so either it hits the cap (64/64) or stops at
  // sweep_points == sweep_fired + 1.
  EXPECT_EQ(report, "");
  EXPECT_EQ(stats.sweeps, 1);
  EXPECT_GE(stats.sweep_fired, 10);
  EXPECT_LE(stats.sweep_fired, 64);
  EXPECT_EQ(stats.sweep_points,
            stats.sweep_fired == 64 ? 64 : stats.sweep_fired + 1);
  EXPECT_EQ(PlanCacheStats().hits.load(std::memory_order_relaxed),
            plan_hits_before);
  EXPECT_EQ(PlanCacheStats().template_hits.load(std::memory_order_relaxed),
            template_hits_before);
}

// Every committed regression file must keep holding.
namespace {
std::vector<std::string> RegressionFileNames() {
  const char* dir = platform::GetEnv("TINYLAMB_OOC_REGRESSION_DIR");
  if (dir == nullptr ||
      std::filesystem::path(dir).lexically_normal() == kOocCorpus) {
    return {std::begin(kOocRegressionFiles), std::end(kOocRegressionFiles)};
  }
  // Direct gtest runs can point at an independent corpus. Keep the committed
  // manifest for CTest so a missing file fails its own case.
  std::vector<std::string> names;
  std::error_code ec;
  std::filesystem::directory_iterator it(dir, ec);
  const std::filesystem::directory_iterator end;
  for (; !ec && it != end; it.increment(ec)) {
    if (it->path().extension() == ".test") {
      names.push_back(it->path().filename().string());
    }
  }
  if (ec || names.empty()) {
    return {""};
  }
  std::ranges::sort(names);
  return names;
}
}  // namespace

TEST(SqlOocFuzzer, SweepReportsPerPointProgressWithoutPollutingOnOp) {
  OocTrace trace;
  trace.ops = {
      "create t0 3 10 20",
      "commit",
      "sweep mem 4 :: ins_bulk t0 1 8 5",
  };
  OocRunOptions options;
  options.verbose = Verbose();
  std::vector<std::string> seen_ops;
  size_t progress_calls = 0;
  options.on_op = [&](const std::string& op) { seen_ops.push_back(op); };
  options.on_progress = [&](const std::string&) { ++progress_calls; };
  OocStats stats;

  const std::string report = ReplayOocTrace(trace, options, &stats);

  ASSERT_TRUE(report.empty()) << report;
  EXPECT_EQ(seen_ops.size(), 3U);
  EXPECT_EQ(progress_calls, 4U);
  EXPECT_EQ(stats.sweep_points, 4);
}

class OocCommittedRegressionTest
    : public ::testing::TestWithParam<std::string> {};

TEST_P(OocCommittedRegressionTest, ReplayCommittedRegressionFiles) {
  const char* dir = ::tinylamb::platform::GetEnv("TINYLAMB_OOC_REGRESSION_DIR");
  if (dir == nullptr) {
    GTEST_SKIP() << "set TINYLAMB_OOC_REGRESSION_DIR to replay .test files";
  }
  ASSERT_FALSE(GetParam().empty()) << "no readable .test files in " << dir;
  const std::filesystem::path path = std::filesystem::path(dir) / GetParam();
  std::ifstream file(path);
  ASSERT_TRUE(file.is_open()) << path;
  const std::string text((std::istreambuf_iterator<char>(file)),
                         std::istreambuf_iterator<char>());
  uint64_t seed = 0;
  OocTrace trace;
  std::string summary;
  ASSERT_TRUE(ParseOocTest(text, &seed, &trace, &summary)) << path;
  EXPECT_EQ(ReplayOocTrace(trace, Verbose()), "") << path << ": " << summary;
}

INSTANTIATE_TEST_SUITE_P(RegressionShards, OocCommittedRegressionTest,
                         ::testing::ValuesIn(RegressionFileNames()));

namespace {

class ScopedOocKnobs {
 public:
  ScopedOocKnobs(bool always_spill, size_t op_memory_bytes,
                 const char* query_memory_bytes)
      : prev_always_spill_(ProcessMemoryBudget::Global().AlwaysSpillEnabled()),
        prev_op_memory_(ProcessMemoryBudget::Global().OpMemoryOverrideBytes()),
        query_mem_guard_("TINYLAMB_QUERY_MEMORY_BYTES", query_memory_bytes) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(always_spill);
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(op_memory_bytes);
  }
  ScopedOocKnobs(const ScopedOocKnobs&) = delete;
  ScopedOocKnobs& operator=(const ScopedOocKnobs&) = delete;
  ~ScopedOocKnobs() {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_always_spill_);
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(prev_op_memory_);
  }

 private:
  bool prev_always_spill_{false};
  size_t prev_op_memory_{0};
  ScopedEnvVar query_mem_guard_;
};

::testing::AssertionResult RunOocStmt(Database& db, const std::string& sql) {
  SqlEngine engine(db);
  TransactionContext ctx = db.BeginContext();
  StatusOr<QueryResult> res = engine.Execute(ctx, sql);
  if (!res.HasValue()) {
    return ::testing::AssertionFailure() << engine.LastError() << "\n" << sql;
  }
  res.Value().Drain();
  if (res.Value().GetStatus() != Status::kSuccess) {
    return ::testing::AssertionFailure()
           << res.Value().GetStatus().GetMessage() << "\n"
           << sql;
  }
  const Status st = ctx.txn_.PreCommit();
  if (st != Status::kSuccess) {
    return ::testing::AssertionFailure()
           << "PreCommit failed: " << ToString(st) << "\n"
           << sql;
  }
  return ::testing::AssertionSuccess();
}

::testing::AssertionResult CollectOocRows(Database& db, const std::string& sql,
                                          std::vector<std::string>* out) {
  out->clear();
  SqlEngine engine(db);
  TransactionContext ctx = db.BeginReadOnlyContext();
  StatusOr<QueryResult> res = engine.Execute(ctx, sql);
  if (!res.HasValue()) {
    return ::testing::AssertionFailure() << engine.LastError() << "\n" << sql;
  }
  Row row;
  while (res.Value().Next(&row)) {
    out->push_back(row.ToString());
    row = Row();
  }
  if (res.Value().GetStatus() != Status::kSuccess) {
    return ::testing::AssertionFailure()
           << res.Value().GetStatus().GetMessage() << "\n"
           << sql;
  }
  const Status st = ctx.txn_.PreCommit();
  if (st != Status::kSuccess) {
    return ::testing::AssertionFailure()
           << "PreCommit failed: " << ToString(st);
  }
  std::sort(out->begin(), out->end());
  return ::testing::AssertionSuccess();
}

uint64_t MaxSpillBytesInExplain(const std::vector<std::string>& lines) {
  uint64_t max_spill = 0;
  constexpr std::string_view kKey = "spill_bytes=";
  for (const std::string& line : lines) {
    size_t pos = 0;
    while ((pos = line.find(kKey, pos)) != std::string::npos) {
      pos += kKey.size();
      char* end = nullptr;
      errno = 0;
      const unsigned long long val =
          std::strtoull(line.c_str() + pos, &end, 10);
      if (errno == 0 && end != line.c_str() + pos) {
        max_spill = std::max<uint64_t>(max_spill, val);
      }
    }
  }
  return max_spill;
}

}  // namespace

TEST(SqlOocFuzzer, NumericCollateHighCardAggAndLateralUnderTightGrant) {
  ScopedDb sdb("sql_ooc_ncd");
  ASSERT_TRUE(static_cast<bool>(sdb));
  Database& db = *sdb;
  ASSERT_TRUE(RunOocStmt(
      db,
      "CREATE TABLE ooc_t (u INT64, g INT64, sub_g INT64, num NUMERIC(18, 2), "
      "ci STRING COLLATE 'und:ci', dict_s STRING, pad STRING);"));
  ASSERT_TRUE(
      RunOocStmt(db,
                 "CREATE TABLE ooc_r (k INT64, ci STRING COLLATE 'und:ci', "
                 "amt NUMERIC(18, 2));"));
  const std::vector<std::string> ci_vals = {"Alpha", "alpha", "Beta",
                                            "beta",  "Gamma", "NULL"};
  const std::vector<std::string> dict_vals = {"d0", "d1", "d2", "d3", "NULL"};
  constexpr int kRows = 1200;
  std::ostringstream ins_t;
  ins_t << "INSERT INTO ooc_t VALUES ";
  for (int i = 0; i < kRows; ++i) {
    if (i > 0) ins_t << ", ";
    const std::string& ci = ci_vals[i % ci_vals.size()];
    const std::string& ds = dict_vals[(i / 3) % dict_vals.size()];
    const std::string num = (i % 13 == 0)
                                ? "NULL"
                                : std::to_string((i % 200) - 100) + "." +
                                      ((i % 100) < 10 ? "0" : "") +
                                      std::to_string(i % 100);
    ins_t << "(" << i << ", " << i << ", " << (i % 4) << ", " << num << ", "
          << (ci == "NULL" ? "NULL" : "'" + ci + "'") << ", "
          << (ds == "NULL" ? "NULL" : "'" + ds + "'") << ", 'p" << (i % 5)
          << "_padding_payload_bytes')";
  }
  ins_t << ";";
  ASSERT_TRUE(RunOocStmt(db, ins_t.str()));
  std::ostringstream ins_r;
  ins_r << "INSERT INTO ooc_r VALUES ";
  for (int i = 0; i < 60; ++i) {
    if (i > 0) ins_r << ", ";
    const std::string& ci = ci_vals[i % ci_vals.size()];
    ins_r << "(" << i << ", " << (ci == "NULL" ? "NULL" : "'" + ci + "'")
          << ", " << ((i * 7) % 50) << "." << ((i % 10) * 10) << ")";
  }
  ins_r << ";";
  ASSERT_TRUE(RunOocStmt(db, ins_r.str()));
  {
    TransactionContext cctx = db.BeginContext();
    ASSERT_EQ(db.CompactTableToTlcs(cctx, "ooc_t", /*write_checkpoint=*/false,
                                    /*refresh_statistics=*/false),
              Status::kSuccess);
    ASSERT_EQ(db.CompactTableToTlcs(cctx, "ooc_r", /*write_checkpoint=*/false,
                                    /*refresh_statistics=*/false),
              Status::kSuccess);
    ASSERT_EQ(cctx.txn_.PreCommit(), Status::kSuccess);
  }
  ASSERT_TRUE(RunOocStmt(db, "ANALYZE TABLE ooc_t;"));
  ASSERT_TRUE(RunOocStmt(db, "ANALYZE TABLE ooc_r;"));

  const std::vector<std::string> queries = {
      "SELECT g, ci, dict_s, COUNT(*), SUM(num) FROM ooc_t "
      "GROUP BY g, ci, dict_s;",
      "SELECT dict_s, sub_g, SUM(num) FROM ooc_t "
      "GROUP BY ROLLUP (dict_s, sub_g);",
      "SELECT dict_s, sub_g, SUM(num) FROM ooc_t "
      "GROUP BY CUBE (dict_s, sub_g);",
      "SELECT dict_s, sub_g, SUM(num) FROM ooc_t "
      "GROUP BY GROUPING SETS ((dict_s), (sub_g), ());",
      "SELECT t.u, l.top_amt FROM ooc_t t, "
      "LATERAL (SELECT r.amt AS top_amt FROM ooc_r r "
      "WHERE r.ci = t.ci ORDER BY r.amt DESC LIMIT 1) l WHERE t.u < 200;",
  };
  std::vector<std::vector<std::string>> relaxed(queries.size());
  {
    ScopedOocKnobs guard(/*always_spill=*/false, /*op_memory_bytes=*/0, "0");
    for (size_t i = 0; i < queries.size(); ++i) {
      ASSERT_TRUE(CollectOocRows(db, queries[i], &relaxed[i])) << queries[i];
    }
  }

  std::vector<std::vector<std::string>> tight(queries.size());
  std::vector<std::string> explain_lines;
  const std::string mv_def =
      "SELECT ci, dict_s, COUNT(*) AS cnt, SUM(num) AS total "
      "FROM ooc_t GROUP BY ci, dict_s";
  const std::string mv_base_cmp =
      "SELECT LOWER(ci), dict_s, COUNT(*), SUM(num) "
      "FROM ooc_t GROUP BY ci, dict_s;";
  const std::string mv_read_cmp =
      "SELECT LOWER(ci), dict_s, cnt, total FROM ooc_mv;";
  std::vector<std::string> mv_expected;
  std::vector<std::string> mv_actual;
  {
    ScopedOocKnobs guard(/*always_spill=*/true, /*op_memory_bytes=*/65536,
                         "4194304");
    for (size_t i = 0; i < queries.size(); ++i) {
      ASSERT_TRUE(CollectOocRows(db, queries[i], &tight[i])) << queries[i];
    }
    ASSERT_TRUE(
        CollectOocRows(db, "EXPLAIN ANALYZE " + queries[0], &explain_lines));
    ASSERT_TRUE(
        RunOocStmt(db, "CREATE MATERIALIZED VIEW ooc_mv AS " + mv_def + ";"));
    ASSERT_TRUE(RunOocStmt(
        db,
        "INSERT INTO ooc_t VALUES (1200, 1200, 1, 9.75, 'alpha', 'd1', 'x');"));
    ASSERT_TRUE(CollectOocRows(db, mv_base_cmp, &mv_expected));
    ASSERT_TRUE(RunOocStmt(db, "REFRESH MATERIALIZED VIEW ooc_mv;"));
    ASSERT_TRUE(CollectOocRows(db, mv_read_cmp, &mv_actual));
  }

  for (size_t i = 0; i < queries.size(); ++i) {
    EXPECT_EQ(tight[i], relaxed[i]) << "query " << i << ": " << queries[i];
  }
  EXPECT_GT(MaxSpillBytesInExplain(explain_lines), 0U)
      << "high-card agg did not spill under tight grant + always_spill";
  EXPECT_EQ(mv_actual, mv_expected);
  EXPECT_EQ(ProcessMemoryBudget::Global().QueryUsed(), 0U);
}

}  // namespace tinylamb
