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
    {.name = "ARITH",
     .expected = PaxChunk::Scheme::kArith,
     .col = 0,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "SPARSE",
     .expected = PaxChunk::Scheme::kSparse,
     .col = 1,
     .shapes = {4, 12, 5, 13},
     .nshapes = 4},
    {.name = "OPRLE",
     .expected = PaxChunk::Scheme::kOpRle,
     .col = 4,
     .shapes = {0, 2, 4, 6},
     .nshapes = 4},
    {.name = "PLA",
     .expected = PaxChunk::Scheme::kPla,
     .col = 1,
     .shapes = {4, 5, 12, 13},
     .nshapes = 4},
    {.name = "RLEIDX",
     .expected = PaxChunk::Scheme::kRleIdx,
     .col = 0,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "ELIASFANO",
     .expected = PaxChunk::Scheme::kEliasFano,
     .col = 0,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "RLEBP",
     .expected = PaxChunk::Scheme::kRleBp,
     .col = 4,
     .shapes = {0, 2, 4, 6},
     .nshapes = 4},
    {.name = "BITMAP",
     .expected = PaxChunk::Scheme::kBitmap,
     .col = 4,
     .shapes = {2, 3, 6, 7},
     .nshapes = 4},
    {.name = "FREQ",
     .expected = PaxChunk::Scheme::kFreq,
     .col = 4,
     .shapes = {2, 0, 4, 6},
     .nshapes = 4},
    {.name = "DICTX",
     .expected = PaxChunk::Scheme::kDictX,
     .col = 4,
     .shapes = {0, 2, 4, 6},
     .nshapes = 4},
    {.name = "ALP",
     .expected = PaxChunk::Scheme::kAlp,
     .col = 3,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "BP128",
     .expected = PaxChunk::Scheme::kBp128,
     .col = 1,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "RLEDELTA",
     .expected = PaxChunk::Scheme::kRleDelta,
     .col = 0,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "PATAS",
     .expected = PaxChunk::Scheme::kPatas,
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
    {.name = "PFOR",
     .expected = PaxChunk::Scheme::kPfor,
     .col = 1,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "RLEDICT",
     .expected = PaxChunk::Scheme::kRleDict,
     .col = 4,
     .shapes = {0, 2, 4, 6},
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
    {.name = "STREAMVBYTE",
     .expected = PaxChunk::Scheme::kStreamVByte,
     .col = 1,
     .shapes = {0, 1, 2, 4},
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
    {.name = "ALPRDTANS",
     .expected = PaxChunk::Scheme::kAlpRdTans,
     .col = 3,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "TOPK",
     .expected = PaxChunk::Scheme::kTopk,
     .col = 1,
     .shapes = {16, 20, 24, 28},
     .nshapes = 4},
    {.name = "MOD",
     .expected = PaxChunk::Scheme::kMod,
     .col = 1,
     .shapes = {32, 36, 40, 44},
     .nshapes = 4},
    {.name = "LANES",
     .expected = PaxChunk::Scheme::kLane,
     .col = 0,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "TEMPLATE",
     .expected = PaxChunk::Scheme::kTemplate,
     .col = 2,
     .shapes = {0, 4, 8, 12},
     .nshapes = 4},
    {.name = "DSTREAM",
     .expected = PaxChunk::Scheme::kDStream,
     .col = 2,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "FASTPFOR",
     .expected = PaxChunk::Scheme::kFastPfor,
     .col = 1,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
    {.name = "DELTAFASTPFOR",
     .expected = PaxChunk::Scheme::kDeltaFastPfor,
     .col = 0,
     .shapes = {0, 1, 2, 4},
     .nshapes = 4},
});

inline constexpr size_t kSchemeCaseCount = kSchemeCases.size();

}  // namespace tinylamb::fuzz

#endif  // TINYLAMB_TABLE_FUZZ_SCHEME_CASES_HPP
