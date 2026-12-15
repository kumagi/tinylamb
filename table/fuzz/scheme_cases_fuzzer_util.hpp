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

#ifndef TINYLAMB_TABLE_FUZZ_SCHEME_CASES_HPP
#define TINYLAMB_TABLE_FUZZ_SCHEME_CASES_HPP

// Forced-scheme cases used by region_scheme_fuzzer.cpp and the in-memory
// corpus replay in pax_storage_fuzzer_test.cpp.
#include <array>
#include <cstddef>
#include <cstdint>

#include "common/constants.hpp"
#include "table/pax_chunk/pax_chunk.hpp"

namespace tinylamb::fuzz {

// Each case forces one scheme and tells the harness which column of
// MakeStorageSchema() the force lands on.
struct SchemeCase {
  const char* name;
  PaxChunk::Scheme expected;
  slot_t col;
  std::array<uint8_t, 4> shapes{};
  uint8_t nshapes;
};

// Every scheme family whose region has a non-trivial internal layout (a header
// of counts/offsets/bitoffs, an exception list, a checkpoint table, an inner
// region, or a bitstream).
inline constexpr auto kSchemeCases = std::to_array<SchemeCase>({
    {.name = "ALP",
     .expected = PaxChunk::Scheme::kAlp,
     .col = 3,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "RLE",
     .expected = PaxChunk::Scheme::kRle,
     .col = 4,
     .shapes = {0, 2, 4, 6},
     .nshapes = 4},
    {.name = "FORBP",
     .expected = PaxChunk::Scheme::kForBp,
     .col = 1,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "DELTAFP",
     .expected = PaxChunk::Scheme::kDeltaFp,
     .col = 0,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "DICT",
     .expected = PaxChunk::Scheme::kDict,
     .col = 4,
     .shapes = {0, 2, 4, 6},
     .nshapes = 4},
    {.name = "OPDICT",
     .expected = PaxChunk::Scheme::kOpDict,
     .col = 4,
     .shapes = {0, 2, 4, 6},
     .nshapes = 4},
    {.name = "BITWEAVE",
     .expected = PaxChunk::Scheme::kBitWeave,
     .col = 1,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "CHIMP128",
     .expected = PaxChunk::Scheme::kChimp128,
     .col = 3,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
});

inline constexpr size_t kSchemeCaseCount = kSchemeCases.size();

}  // namespace tinylamb::fuzz

#endif  // TINYLAMB_TABLE_FUZZ_SCHEME_CASES_HPP
