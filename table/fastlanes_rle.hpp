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

#ifndef TINYLAMB_TABLE_FASTLANES_RLE_HPP
#define TINYLAMB_TABLE_FASTLANES_RLE_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace tinylamb {

// PVLDB'23 / PVLDB'25 FastLanes Two-Vector RLE encoding for INT64/DATE columns
// (Afroozeh & Boncz, "The FastLanes File Format", PVLDB 18(11): 4629-4643).
//
// Each 1024-value tile stores:
//   - `rle_vals`: unique consecutive run values, FOR bit-packed at `val_bw`.
//   - `rle_idxs`: 1024 run indices (0..num_runs-1), bit-packed at `idx_bw`
//     (0..10 bits/row).
//
// Advantages over classical (value, run_length) RLE:
//   1. Branchless, data-parallel decoding: unpack `rle_idxs` -> gather
//      `out[i] = rle_vals[idxs[i]]` with zero data-dependent branches.
//   2. O(1) random access: tile offset table + fixed-width `idx_bw` bits
//      allow reading any row without decoding preceding runs or tiles.
inline constexpr size_t kFastLanesRleTileSize = 1024;

// Encodes `count` int64_t values (with optional `nulls` byte-flag array where
// non-zero means NULL) into FastLanes-RLE wire format.
// Returns false if `count == 0`, if the data does not benefit from RLE
// (unless `force` is true), or on invalid input.
[[nodiscard]] bool TryEncodeFastLanesRleInt64(const int64_t* values,
                                              const uint8_t* nulls,
                                              size_t count,
                                              std::vector<uint8_t>* out,
                                              bool force = false);

// Full-block decode directly into caller-allocated `out_values` (size >=
// expected_count). Optionally populates `out_nulls` if non-null.
[[nodiscard]] bool DecodeFastLanesRleInt64Direct(
    std::span<const uint8_t> encoded, size_t expected_count,
    int64_t* out_values, std::vector<uint8_t>* out_nulls = nullptr);

// Decodes either all `expected_count` values (when `gather_rows` is empty)
// or O(1)-per-row random-access gathers the specified row indices.
[[nodiscard]] bool DecodeFastLanesRleInt64(
    std::span<const uint8_t> encoded, size_t expected_count,
    std::vector<int64_t>* out_values, std::vector<uint8_t>* out_nulls,
    std::span<const uint32_t> gather_rows = {});

// Observability & opt-out control (`TINYLAMB_DISABLE_FASTLANES_RLE=1`).
[[nodiscard]] bool FastLanesRleEnabled() noexcept;
[[nodiscard]] uint64_t FastLanesRleEncodedBlocks() noexcept;
[[nodiscard]] uint64_t FastLanesRleDecodedBlocks() noexcept;
void ResetFastLanesRleStats() noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_FASTLANES_RLE_HPP
