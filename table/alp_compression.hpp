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

#ifndef TINYLAMB_TABLE_ALP_COMPRESSION_HPP
#define TINYLAMB_TABLE_ALP_COMPRESSION_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace tinylamb::alp {

// ALP: Adaptive Lossless Floating-Point Compression
// (Afroozeh, Kuffó, Boncz — SIGMOD 2024 Best Artifact / FastLanes PVLDB 2025).
//
// Exploits the observation that real-world IEEE-754 doubles are typically
// decimal numbers converted to binary:
// - Samples each 1024-value FastLanes tile to pick optimal decimal scaling
//   parameters (exponent e, factor f) minimizing packed bits + exceptions.
// - Encodes scaled integers with Frame-of-Reference + FastLanes transposed
//   bit-packing (`fastlanes::PackTile1024U64` / `UnpackTile1024ForI64`).
// - Stores un-encodable values (-0.0, NaN, Inf, high-precision outliers) as
//   sparse (position, raw_bits) exception patches for 100% bit-exact lossless
//   round-trip, falling back to raw storage if a tile is incompressible.

struct EncodeStats {
  size_t raw_bytes{0};
  size_t compressed_bytes{0};
  size_t alp_tiles{0};
  size_t raw_tiles{0};
  size_t total_exceptions{0};
};

// Compresses `values` into `dst` (appends to `dst` after clearing it).
// Guarantees bit-exact IEEE-754 lossless reconstruction for every double.
EncodeStats EncodeDoubles(std::span<const double> values,
                          std::vector<uint8_t>* dst);

// Convenience overload accepting raw IEEE-754 double bit patterns stored in
// `int64_t` (as used by TLCS / LSTable numeric column buffers).
EncodeStats EncodeDoubleBits(std::span<const int64_t> bits,
                             std::vector<uint8_t>* dst);

// Decompresses a buffer produced by `EncodeDoubles` into `out`.
// Returns false if the compressed buffer is truncated or malformed.
[[nodiscard]] bool DecodeDoubles(std::span<const uint8_t> src,
                                 std::vector<double>* out);

// Zero-allocation decode directly into a caller-provided `int64_t` buffer
// holding IEEE-754 double bit patterns. Verifies that the stream contains
// exactly `expected_count` values.
[[nodiscard]] bool DecodeDoubleBits(std::span<const uint8_t> src,
                                    size_t expected_count, int64_t* dst);

}  // namespace tinylamb::alp

#endif  // TINYLAMB_TABLE_ALP_COMPRESSION_HPP
