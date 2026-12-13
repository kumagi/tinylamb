/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>

#include "common/platform/process.hpp"
#include "plan/plan_quality_fuzzer.hpp"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  tinylamb::quality::Input input{};
  std::copy_n(data, std::min(input.size(), size), input.begin());
  auto report = tinylamb::quality::Check(input);
  if (report.drift > 1 &&
      tinylamb::platform::GetEnv("TINYLAMB_PLAN_FUZZ_STRICT")) {
    report = tinylamb::quality::Check(input, true);
    report.failure = report.variant + " changed plan score or rows";
  }
  if (!report.failure.empty()) {
    std::fprintf(stderr, "plan_quality_fuzz --case %s\n%s\n%s\n",
                 tinylamb::quality::Hex(input).c_str(), report.failure.c_str(),
                 report.trace.c_str());
    std::abort();
  }
  return 0;
}
