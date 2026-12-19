// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <cstdlib>
#include <iostream>

#include "cloud/flock/flock_oracle_fuzzer.hpp"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  const auto status = tinylamb::flock::oracle::Run({data, size});
  if (!status.ok()) {
    std::cerr << tinylamb::ToString(status) << std::endl;
    std::abort();
  }
  return 0;
}
