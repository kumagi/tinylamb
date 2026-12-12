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

#include "common/kll_sketch.hpp"

#include <atomic>
#include <cstdlib>
#include <string_view>

namespace tinylamb {
namespace {

std::atomic<uint64_t> g_kll_queries_executed{0};

}  // namespace

bool KllQuantilesEnabled() noexcept {
  const char* env = std::getenv("TINYLAMB_DISABLE_KLL_QUANTILES");
  return env == nullptr || std::string_view(env) != "1";
}

uint64_t KllQuantilesQueriesExecuted() noexcept {
  return g_kll_queries_executed.load(std::memory_order_relaxed);
}

void RecordKllQuantilesQuery() noexcept {
  g_kll_queries_executed.fetch_add(1, std::memory_order_relaxed);
}

void ResetKllQuantilesStats() noexcept {
  g_kll_queries_executed.store(0, std::memory_order_relaxed);
}

}  // namespace tinylamb
