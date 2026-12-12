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

#ifndef TINYLAMB_TABLE_FASTLANES_FOR_HPP
#define TINYLAMB_TABLE_FASTLANES_FOR_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace tinylamb {

// The FastLanes File Format (Azim Afroozeh, Peter Boncz — PVLDB 2025).
//
// 1024-value unified 16-lane transposed bit-packed Frame-of-Reference (FOR)
// integer encoding ("FLS4" wire format):
// - Each 1024-value vector stores a per-vector int64 base, bit-width bw in
//   [0..32], and 16-lane interleaved packed 32-bit words (128 * bw bytes, zero
//   padding waste).
// - Every unpack step processes 16 independent lanes in parallel with uniform
//   shift/mask (ARM64 NEON uint32x4_t x 4 or auto-vectorized scalar), yielding
//   branchless bulk decompression and compressed-domain range filtering.

inline constexpr size_t kFastLanesVectorSize = 1024;
inline constexpr size_t kFastLanesLanes = 16;

// Encodes `values` (with optional `nulls` byte array: 1 = NULL, 0 = non-NULL)
// into the FLS4 wire format. Returns false if any 1024-value vector has a
// non-null value range exceeding uint32_t max (caller falls back to 64-bit
// encoding).
[[nodiscard]] bool TryEncodeFastLanesForInt64(const int64_t* values,
                                              const uint8_t* nulls,
                                              size_t count,
                                              std::vector<uint8_t>* out);

// Decodes an FLS4 wire buffer into `values_out` and `nulls_out` (0/1 bytes).
// When `selected_rows` is non-empty, decodes only the requested sorted row
// indices (skipping untouched 1024-value vectors completely).
[[nodiscard]] bool DecodeFastLanesForInt64(
    std::span<const uint8_t> encoded, size_t expected_rows,
    std::vector<int64_t>* values_out, std::vector<uint8_t>* nulls_out,
    std::span<const uint32_t> selected_rows = {});

// Evaluates `lo <= value <= hi` (excluding NULLs) directly in the compressed
// FLS4 domain without materializing int64_t output, appending matching row
// indices into `matches_out`.
[[nodiscard]] bool FilterBetweenFastLanesForInt64(
    std::span<const uint8_t> encoded, size_t expected_rows, int64_t lo,
    int64_t hi, std::vector<uint32_t>* matches_out);

// Scalar baseline sequential bit-packed FOR (for microbenchmark comparison).
void PackSequentialFor32(const uint32_t* deltas, size_t count, uint8_t bw,
                         std::vector<uint32_t>* out);
void UnpackSequentialFor32(const uint32_t* packed, size_t count, uint8_t bw,
                           int64_t base, int64_t* out);

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_FASTLANES_FOR_HPP
