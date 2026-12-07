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

#ifndef TINYLAMB_TYPE_VECTOR_HPP
#define TINYLAMB_TYPE_VECTOR_HPP

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/status_or.hpp"

namespace tinylamb {

// Compatibility target from docs/vector.md: 1..16,000 IEEE-754 binary32 dims
// (up to 64,002 bytes payload, routed via OutOfLineStore when over page
// budget).
inline constexpr uint16_t kMaxVectorDimension = 16000;
inline constexpr uint8_t kVectorCollationTag = 5;

// Exact payload byte length for a `dim`-dimensional VECTOR:
//   [dim: u16 LE][dim * binary32 bits: u32 LE]
[[nodiscard]] constexpr size_t VectorPayloadBytes(uint16_t dim) noexcept {
  return sizeof(uint16_t) + (static_cast<size_t>(dim) * sizeof(uint32_t));
}

// Encodes finite FP32 elements into canonical little-endian payload bytes,
// preserving signed zero (-0.0f) and subnormals bit-for-bit.
[[nodiscard]] Status EncodeVectorPayload(std::span<const float> elems,
                                         std::string* out);

// Validates `raw` and extracts its declared dimension without copying elements.
[[nodiscard]] Status PeekVectorDimension(std::string_view raw,
                                         uint16_t* out_dim);

// Validates `raw` and decodes all finite FP32 elements.
[[nodiscard]] Status DecodeVectorPayload(std::string_view raw,
                                         uint16_t* out_dim,
                                         std::vector<float>* out_elems);

// Parses pgvector bracket text format `[1.0, 2.0, ...]`.
// Rejects empty vectors, NULL, non-finite values, overflow to Inf, trailing
// garbage, and dimension mismatches when `expected_dim` is set.
[[nodiscard]] Status ParseVectorText(std::string_view text,
                                     std::optional<uint16_t> expected_dim,
                                     std::string* out_payload);

// Formats a canonical vector payload as pgvector text `[1,2,3]`.
[[nodiscard]] StatusOr<std::string> FormatVectorText(std::string_view payload);

// Encodes a canonical vector payload into pgvector binary wire format:
//   [int16 dim BE][int16 unused=0 BE][float4[dim] BE]
[[nodiscard]] Status EncodeVectorPgBinary(std::string_view payload,
                                          std::string* out);

// Decodes pgvector binary wire format into a canonical vector payload.
// Rejects non-zero unused field, invalid dim, truncated/trailing bytes,
// non-finite elements, and dimension mismatch.
[[nodiscard]] Status DecodeVectorPgBinary(std::string_view wire,
                                          std::optional<uint16_t> expected_dim,
                                          std::string* out_payload);

// Reference pgvector-compatible cosine distance (`vector_cosine_distance`):
//   - Accumulates dot product and squared norms in float.
//   - Returns NaN if either vector has zero norm.
//   - Clamps similarity to [-1.0, 1.0] and returns `1.0 - sim` as FLOAT64.
//   - Rejects dimension mismatch or malformed payloads with kInvalidArgument /
//     kCorrupt.
[[nodiscard]] StatusOr<double> VectorCosineDistance(std::string_view a_payload,
                                                    std::string_view b_payload);
[[nodiscard]] StatusOr<double> VectorCosineDistanceRaw(
    std::span<const float> a, std::span<const float> b);

// --- Reversible FP32 upper/lower 16-bit split & certified interval pruning ---

struct SplitVectorScanStats {
  uint64_t rows_scanned{0};
  uint64_t null_or_zero_rows{0};
  uint64_t decided_by_hi_only{0};
  uint64_t accepted_by_hi_only{0};
  uint64_t rejected_by_hi_only{0};
  uint64_t reconstructed_rows{0};
  uint64_t hi_bytes_read{0};
  uint64_t lo_bytes_read{0};
};

// Reversible PAX/TLCS column block splitting each IEEE-754 binary32 into:
//   - `hi_stream`: upper 16 bits (BF16)
//   - `lo_stream`: lower 16 bits (omitted when all zero)
// Concatenating `(uint32_t(hi) << 16) | lo` restores every bit verbatim.
// Per-row certified norm interval and error bound `E >= ||v - h||` enable
// Cauchy-Schwarz interval pruning without touching `lo_stream`.
struct SplitVectorBlock {
  uint16_t dim{0};
  uint32_t row_count{0};
  bool lo_all_zero{true};
  std::vector<uint8_t> nulls;
  std::vector<uint8_t> is_zero;
  std::vector<uint16_t> hi_stream;  // row_count * dim
  std::vector<uint16_t>
      lo_stream;                  // empty if lo_all_zero, else row_count * dim
  std::vector<double> norm_lo;    // lower bound on ||v||
  std::vector<double> norm_hi;    // upper bound on ||v||
  std::vector<double> err_bound;  // upper bound E >= ||v - h||

  [[nodiscard]] static StatusOr<SplitVectorBlock> Build(
      uint16_t dim,
      const std::vector<std::optional<std::string_view>>& payloads);

  // Bit-exact reconstruction of row `row_idx` into canonical vector payload.
  [[nodiscard]] Status ReconstructRow(uint32_t row_idx,
                                      std::string* out_payload) const;

  // Computes certified cosine distance interval `[out_lo, out_hi]` using ONLY
  // `hi_stream`, `norm_lo`, `norm_hi`, `err_bound` (never reads `lo_stream`).
  // Returns false if the denominator cannot be safely bounded (caller must
  // reconstruct and run the exact reference kernel).
  [[nodiscard]] bool CosineDistanceInterval(uint32_t row_idx,
                                            std::span<const float> q,
                                            double q_norm, double* out_lo,
                                            double* out_hi) const;

  // Exact range filter `COSINE_DISTANCE(v, q) <= threshold` (or `< threshold`
  // when `strict_less == true`):
  //   - Accepts rows strictly inside threshold without reading `lo_stream`.
  //   - Rejects rows strictly outside threshold without reading `lo_stream`.
  //   - Reconstructs and evaluates exact reference kernel ONLY for boundary
  //     rows or unsafe intervals.
  [[nodiscard]] Status FilterRange(std::span<const float> q, double threshold,
                                   std::vector<uint32_t>* matched_rows,
                                   SplitVectorScanStats* stats = nullptr,
                                   bool strict_less = false) const;

  // Persists this split block and its per-row opaque `(page_id, slot)` keys to
  // `path`, laying out `hi_stream` and metadata before `lo_stream` so readers
  // can scan `hi_stream` without loading `lo_stream` and `pread` only boundary
  // rows from `lo_stream`.
  [[nodiscard]] Status WriteToFile(
      const std::string& path,
      const std::vector<std::pair<uint64_t, uint32_t>>& row_keys,
      uint64_t checkpoint_lsn = 0) const;
};

// On-disk reader for a persisted SplitVectorBlock file (`WriteToFile`).
// Loads metadata and `hi_stream` into memory, keeping `lo_stream` on disk and
// reading individual boundary rows via `pread` only when needed.
class SplitVectorFileReader {
 public:
  static constexpr uint32_t kFormatMagic = 0x4C505356U;  // "VSPL"
  static constexpr uint32_t kFormatVersion = 2;

  SplitVectorFileReader() = default;
  ~SplitVectorFileReader();
  SplitVectorFileReader(const SplitVectorFileReader&) = delete;
  SplitVectorFileReader& operator=(const SplitVectorFileReader&) = delete;
  SplitVectorFileReader(SplitVectorFileReader&& other) noexcept;
  SplitVectorFileReader& operator=(SplitVectorFileReader&& other) noexcept;

  [[nodiscard]] static StatusOr<SplitVectorFileReader> Open(
      const std::string& path);
  [[nodiscard]] static StatusOr<uint64_t> ReadCheckpointLSN(
      const std::string& path);

  [[nodiscard]] uint16_t Dimension() const noexcept { return block_.dim; }
  [[nodiscard]] uint32_t RowCount() const noexcept { return block_.row_count; }
  [[nodiscard]] uint64_t CheckpointLSN() const noexcept {
    return checkpoint_lsn_;
  }
  [[nodiscard]] uint64_t LoStreamTotalBytes() const noexcept {
    return block_.lo_all_zero ? 0ULL
                              : static_cast<uint64_t>(block_.row_count) *
                                    block_.dim * sizeof(uint16_t);
  }
  [[nodiscard]] const std::vector<std::pair<uint64_t, uint32_t>>& RowKeys()
      const noexcept {
    return row_keys_;
  }

  // Evaluates `COSINE_DISTANCE(v, q) <= threshold` (or `< threshold` if
  // `strict_less`), reading `lo_stream` from disk ONLY for boundary/unsafe
  // rows and reporting exact disk bytes read in `stats->lo_bytes_read`.
  [[nodiscard]] Status FilterRange(
      std::span<const float> q, double threshold, bool strict_less,
      std::vector<std::pair<uint64_t, uint32_t>>* matched_keys,
      SplitVectorScanStats* stats = nullptr) const;

 private:
  [[nodiscard]] Status ReconstructRowFromDisk(uint32_t row_idx,
                                              std::string* out_payload,
                                              uint64_t* bytes_read) const;

  int fd_{-1};
  uint64_t lo_offset_{0};
  uint64_t checkpoint_lsn_{0};
  SplitVectorBlock block_;
  std::vector<std::pair<uint64_t, uint32_t>> row_keys_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TYPE_VECTOR_HPP
