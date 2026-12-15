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

// Deterministic seed-corpus replay suite for the retained table/fuzz/ storage
// harnesses (row_codec, memcmp). Generates the structured seed corpus in-memory
// and drives each harness entry point directly under ctest.

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "common/platform/process.hpp"
#include "gtest/gtest.h"
#include "table/fuzz/helpers_fuzzer_util.hpp"

namespace tinylamb::fuzz {

namespace {

// This replay harness is single-threaded; the process environment is global
// here by design. Mirror region_scheme_fuzzer.cpp's ScopedForcedScheme: the
// getenv/setenv/unsetenv calls are annotated for that deliberate choice.
class ScopedForceScheme {
 public:
  explicit ScopedForceScheme(const char* value) {
    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    if (const char* old =
            ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_SCHEME")) {
      previous_ = old;
    }
    ::tinylamb::platform::SetEnv("TINYLAMB_FORCE_SCHEME", value,
                                 1);  // NOLINT(concurrency-mt-unsafe)
  }
  ~ScopedForceScheme() {
    if (previous_) {
      // NOLINTNEXTLINE(concurrency-mt-unsafe)
      ::tinylamb::platform::SetEnv("TINYLAMB_FORCE_SCHEME", previous_->c_str(),
                                   1);
    } else {
      ::tinylamb::platform::UnsetEnv(
          "TINYLAMB_FORCE_SCHEME");  // NOLINT(concurrency-mt-unsafe)
    }
  }
  ScopedForceScheme(const ScopedForceScheme&) = delete;
  ScopedForceScheme& operator=(const ScopedForceScheme&) = delete;
  ScopedForceScheme(ScopedForceScheme&&) = delete;
  ScopedForceScheme& operator=(ScopedForceScheme&&) = delete;

 private:
  std::optional<std::string> previous_;
};

std::vector<std::vector<uint8_t>> MakeRowCodecSeeds() {
  std::vector<std::vector<uint8_t>> payloads = {
      {},
      {0x00},
      {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F},
      {0x01, 0x80, 0, 0, 0, 0, 0, 0, 0},
      {0x02, 0x03, 'a', 'b', 'c'},
      {0x02, 0xFF, 0xFF},
      {0x03, 0, 0, 0, 0, 0, 0, 0, 0xF0},
      {0x02, 0x00},
  };
  std::vector<std::vector<uint8_t>> seeds;
  for (uint8_t seed_byte = 0; seed_byte < 16; ++seed_byte) {
    for (uint8_t mode = 0; mode < 4; ++mode) {
      for (const auto& payload : payloads) {
        // A 2-byte {seed, mode=0} input hits no fuzzer branch at all;
        // skip it so the corpus only contains meaningful cases.
        if (mode == 0 && payload.empty()) {
          continue;
        }
        std::vector<uint8_t> seed{seed_byte, mode};
        seed.insert(seed.end(), payload.begin(), payload.end());
        seeds.push_back(std::move(seed));
      }
    }
  }
  return seeds;
}

TEST(PaxStorageFuzzerTest, RowCodecSeeds) {
  for (const auto& seed : MakeRowCodecSeeds()) {
    EXPECT_EQ(0, FuzzRowCodecOneInput(seed.data(), seed.size()));
  }
}

TEST(PaxStorageFuzzerTest, MemcmpSeeds) {
  for (const auto& seed : MakeRowCodecSeeds()) {
    EXPECT_EQ(0, FuzzMemcmpOneInput(seed.data(), seed.size()));
  }
  // Regression for crash-701fd9e9961b2a5720972128439912684e2205b3:
  // kMemcomparableInterval (0x07) with all-zero 8-byte nanos/months payload
  // decodes to INT64_MIN; IntervalValue::TryToString -> TryParse must round-
  // trip INT64_MIN components without overflowing positive int64_t before
  // applying the leading minus sign.
  std::vector<uint8_t> interval_int64_min_repro(91, 0x00);
  const std::vector<uint8_t> prefix = {
      0x00, 0x00, 0x03, 0xff, 0xff, 0x49, 0x33, 0x32, 0x00, 0x00, 0x00, 0x07,
      0x02, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02};
  for (size_t i = 0; i < prefix.size(); ++i) {
    interval_int64_min_repro[i] = prefix[i];
  }
  EXPECT_EQ(0, FuzzMemcmpOneInput(interval_int64_min_repro.data(),
                                  interval_int64_min_repro.size()));

  // Also test all-zero months, days, and nanos (all three = INT64_MIN).
  std::vector<uint8_t> all_int64_min_interval(25, 0x00);
  all_int64_min_interval[0] = 0x07;
  EXPECT_EQ(0, FuzzMemcmpOneInput(all_int64_min_interval.data(),
                                  all_int64_min_interval.size()));
}

TEST(PaxStorageFuzzerTest, ForceSchemeRestoresPreviousValue) {
  ScopedForceScheme outer("ORIGINAL");
  {
    ScopedForceScheme inner("TEMPORARY");
    EXPECT_STREQ(::tinylamb::platform::GetEnv("TINYLAMB_FORCE_SCHEME"),
                 "TEMPORARY");
  }
  EXPECT_STREQ(::tinylamb::platform::GetEnv("TINYLAMB_FORCE_SCHEME"),
               "ORIGINAL");
}

}  // namespace
}  // namespace tinylamb::fuzz
