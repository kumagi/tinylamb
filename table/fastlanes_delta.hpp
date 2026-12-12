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

#ifndef TINYLAMB_TABLE_FASTLANES_DELTA_HPP
#define TINYLAMB_TABLE_FASTLANES_DELTA_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace tinylamb {

// ADMS@VLDB'24 / FastLanes 16-Lane Transposed Parallel Delta encoding for
// INT64/DATE columns ("Can Delta Compete with Frame-of-Reference for
// Lightweight Integer Compression?", ADMS@VLDB 2024; Afroozeh & Boncz,
// PVLDB'23/'25 FastLanes).
//
// Each 1024-value tile is partitioned into 16 independent 64-element lanes
// (lane l owns rows [l*64 .. l*64+63]). Adjacent deltas within each lane are
// biased by `min_delta` and bit-packed in lane-interleaved word-major order
// (`words[w * 16 + l]`). Because every step `s` shares the exact same word
// index and bit shift across all 16 lanes, unpacking and prefix-summing
// (`acc[l] += min_delta + unpacked[l]`) execute 16-wide with zero cross-lane
// carry dependencies and auto-vectorize cleanly to NEON/AVX2.
inline constexpr size_t kFastLanesDeltaTileSize = 1024;
inline constexpr size_t kFastLanesDeltaLanes = 16;
inline constexpr size_t kFastLanesDeltaLaneLen = 64;

// Encodes `count` int64_t values (with optional `nulls` byte-flag array where
// non-zero means NULL) into FastLanes-Delta wire format.
// Returns false if `count == 0`, if the data does not benefit from Delta
// encoding (unless `force` is true), or on invalid input.
[[nodiscard]] bool TryEncodeFastLanesDeltaInt64(const int64_t* values,
                                                const uint8_t* nulls,
                                                size_t count,
                                                std::vector<uint8_t>* out,
                                                bool force = false);

// Full-block decode directly into caller-allocated `out_values` (size >=
// expected_count). Optionally populates `out_nulls` if non-null.
[[nodiscard]] bool DecodeFastLanesDeltaInt64Direct(
    std::span<const uint8_t> encoded, size_t expected_count,
    int64_t* out_values, std::vector<uint8_t>* out_nulls = nullptr);

// Decodes either all `expected_count` values (when `gather_rows` is empty)
// or O(1)-lane-bounded gathers the specified row indices.
[[nodiscard]] bool DecodeFastLanesDeltaInt64(
    std::span<const uint8_t> encoded, size_t expected_count,
    std::vector<int64_t>* out_values, std::vector<uint8_t>* out_nulls,
    std::span<const uint32_t> gather_rows = {});

// Observability & opt-out control (`TINYLAMB_DISABLE_FASTLANES_DELTA=1`).
[[nodiscard]] bool FastLanesDeltaEnabled() noexcept;
[[nodiscard]] uint64_t FastLanesDeltaEncodedBlocks() noexcept;
[[nodiscard]] uint64_t FastLanesDeltaDecodedBlocks() noexcept;
void ResetFastLanesDeltaStats() noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_FASTLANES_DELTA_HPP
