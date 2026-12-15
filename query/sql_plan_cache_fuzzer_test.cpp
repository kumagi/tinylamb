/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_plan_cache_fuzzer.hpp"

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <limits>
#include <random>
#include <string>
#include <utility>

#include "common/platform/process.hpp"
#include "gtest/gtest.h"

namespace tinylamb {
namespace {

bool TryParseCustomFuzzIters(uint32_t* out) {
  const char* scale = ::tinylamb::platform::GetEnv("TINYLAMB_FUZZ_ITERS");
  if (scale == nullptr) {
    return false;
  }
  char* end = nullptr;
  errno = 0;
  const long parsed = std::strtol(scale, &end, 10);
  if (errno == 0 && end != scale && *end == '\0' && parsed > 0 &&
      parsed <= std::numeric_limits<int>::max()) {
    *out = static_cast<uint32_t>(parsed);
    return true;
  }
  return false;
}

void RunPlanCacheSeedRange(uint32_t begin_seed, uint32_t end_seed) {
  int compared = 0;
  for (uint32_t seed = begin_seed; seed < end_seed; ++seed) {
    std::mt19937 rng(seed);
    PlanCacheFuzzStats stats;
    std::string report = RunPlanCacheIteration(rng, false, &stats);
    ASSERT_EQ(report, "") << "failing seed=" << seed << "\n" << report;
    compared += stats.queries_compared;
  }
  const int expected_min = static_cast<int>(end_seed - begin_seed) * 4;
  EXPECT_GT(compared, expected_min) << "differential barely ran";
}

}  // namespace

TEST(SqlPlanCacheFuzzer, SeededPhasesAgree) {
  uint32_t end_seed = 8;
  uint32_t custom_iters = 0;
  if (TryParseCustomFuzzIters(&custom_iters)) {
    end_seed = custom_iters;
  }
  ASSERT_NO_FATAL_FAILURE(RunPlanCacheSeedRange(0, end_seed));
}

TEST(SqlPlanCacheFuzzer, SeededPhasesAgreeShard1) {
  uint32_t custom_iters = 0;
  if (TryParseCustomFuzzIters(&custom_iters)) {
    return;
  }
  ASSERT_NO_FATAL_FAILURE(RunPlanCacheSeedRange(8, 16));
}

TEST(SqlPlanCacheFuzzer, SeededPhasesAgreeShard2) {
  uint32_t custom_iters = 0;
  if (TryParseCustomFuzzIters(&custom_iters)) {
    return;
  }
  ASSERT_NO_FATAL_FAILURE(RunPlanCacheSeedRange(16, 24));
}

TEST(SqlPlanCacheFuzzer, SeededPhasesAgreeShard3) {
  uint32_t custom_iters = 0;
  if (TryParseCustomFuzzIters(&custom_iters)) {
    return;
  }
  ASSERT_NO_FATAL_FAILURE(RunPlanCacheSeedRange(24, 32));
}

TEST(SqlPlanCacheFuzzer, ReplayCommittedRegressionFiles) {
  const char* dir =
      ::tinylamb::platform::GetEnv("TINYLAMB_PLANCACHE_REGRESSION_DIR");
  if (dir == nullptr) {
    GTEST_SKIP() << "skipped";
  }
  std::vector<std::string> paths;
  std::error_code ec;
  std::filesystem::directory_iterator entry(dir, ec);
  ASSERT_FALSE(ec) << "cannot enumerate regression directory " << dir << ": "
                   << ec.message();
  const std::filesystem::directory_iterator end;
  for (; entry != end; entry.increment(ec)) {
    ASSERT_FALSE(ec) << "cannot continue enumerating regression directory "
                     << dir << ": " << ec.message();
    if (entry->path().extension() == ".test") {
      paths.push_back(entry->path().string());
    }
  }
  ASSERT_FALSE(ec) << "cannot finish enumerating regression directory " << dir
                   << ": " << ec.message();
  std::sort(paths.begin(), paths.end());
  EXPECT_FALSE(paths.empty()) << "no .test files in " << dir;
  for (const std::string& path : paths) {
    std::ifstream file(path);
    std::string text((std::istreambuf_iterator<char>(file)),
                     std::istreambuf_iterator<char>());
    ASSERT_TRUE(file.good()) << path;
    uint64_t seed = 0;
    PlanCacheTrace trace;
    std::string summary;
    ASSERT_TRUE(ParsePlanCacheTest(text, &seed, &trace, &summary))
        << "malformed regression file: " << path;
    EXPECT_EQ(ReplayPlanCacheTrace(trace, false), "")
        << "regression " << path << " still reproduces:\n"
        << summary;
  }
}

TEST(SqlPlanCacheFuzzer, TestFileRoundTrip) {
  PlanCacheTrace trace;
  trace.setup = {
      "CREATE TABLE t (u INT64, k INT64, a INT64);",
      "INSERT INTO t VALUES (0, 1, 10);",
      "INSERT INTO t VALUES (1, 2, NULL);",
  };
  trace.queries = {"SELECT u FROM t WHERE u < 5;",
                   "SELECT u, a FROM t WHERE k = 1;"};
  trace.mutations = {"UPDATE t SET a = 7 WHERE u = 1;"};
  trace.expected = {{"|0|,", "|1|,"}, {"|0|,|10|,"}};

  const std::string text =
      SerializePlanCacheTest(7, trace, "synthetic for pipeline test");
  uint64_t seed = 0;
  PlanCacheTrace parsed;
  std::string summary;
  ASSERT_TRUE(ParsePlanCacheTest(text, &seed, &parsed, &summary)) << text;
  EXPECT_EQ(seed, 7U);
  EXPECT_EQ(parsed, trace);
  EXPECT_EQ(ReplayPlanCacheTrace(parsed), "") << "honest trace mismatched";

  // A broken expectation must be detected, otherwise the replay oracle is
  // self-satisfying and cannot guard committed .test regressions.
  PlanCacheTrace tampered = parsed;
  ASSERT_FALSE(tampered.expected.empty());
  ASSERT_FALSE(tampered.expected[0].empty());
  tampered.expected[0][0] = "|99999|,";
  EXPECT_NE(ReplayPlanCacheTrace(tampered), "")
      << "tampered expectation was not detected";

  // Moving a row between queries keeps the flattened bag identical, so only a
  // per-query comparison catches cross-query misattribution.
  PlanCacheTrace swapped = parsed;
  swapped.expected = {{"|0|,"}, {"|0|,|10|,", "|1|,"}};
  EXPECT_NE(ReplayPlanCacheTrace(swapped), "")
      << "cross-query row shift was not detected";
}

}  // namespace tinylamb
