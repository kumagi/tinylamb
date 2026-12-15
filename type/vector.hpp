/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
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

inline constexpr uint16_t kMaxVectorDimension = 16000;
inline constexpr uint8_t kVectorCollationTag = 5;

// Canonical payload: [dim: u16 LE][dim * binary32 bits: u32 LE].
[[nodiscard]] constexpr size_t VectorPayloadBytes(uint16_t dim) noexcept {
  return sizeof(uint16_t) + (static_cast<size_t>(dim) * sizeof(uint32_t));
}

[[nodiscard]] Status EncodeVectorPayload(std::span<const float> elems,
                                         std::string* out);
[[nodiscard]] Status PeekVectorDimension(std::string_view raw,
                                         uint16_t* out_dim);
[[nodiscard]] Status DecodeVectorPayload(std::string_view raw,
                                         uint16_t* out_dim,
                                         std::vector<float>* out_elems);
[[nodiscard]] Status ParseVectorText(std::string_view text,
                                     std::optional<uint16_t> expected_dim,
                                     std::string* out_payload);
[[nodiscard]] StatusOr<std::string> FormatVectorText(std::string_view payload);
// pgvector binary wire: [int16 dim BE][int16 unused=0 BE][float4[dim] BE].
[[nodiscard]] Status EncodeVectorPgBinary(std::string_view payload,
                                          std::string* out);
[[nodiscard]] Status DecodeVectorPgBinary(std::string_view wire,
                                          std::optional<uint16_t> expected_dim,
                                          std::string* out_payload);
[[nodiscard]] StatusOr<double> VectorCosineDistance(std::string_view a_payload,
                                                    std::string_view b_payload);
[[nodiscard]] StatusOr<double> VectorCosineDistanceRaw(
    std::span<const float> a, std::span<const float> b);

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

// Reversible FP32 upper/lower 16-bit split for Cauchy-Schwarz interval pruning.
struct SplitVectorBlock {
  uint16_t dim{0};
  uint32_t row_count{0};
  bool lo_all_zero{true};
  std::vector<uint8_t> nulls;
  std::vector<uint8_t> is_zero;
  std::vector<uint16_t> hi_stream;  // row_count * dim
  std::vector<uint16_t> lo_stream;  // empty if lo_all_zero, else row_count*dim
  std::vector<double> norm_lo;
  std::vector<double> norm_hi;
  std::vector<double> err_bound;  // E >= ||v - h||

  [[nodiscard]] static StatusOr<SplitVectorBlock> Build(
      uint16_t dim,
      const std::vector<std::optional<std::string_view>>& payloads);
  [[nodiscard]] Status ReconstructRow(uint32_t row_idx,
                                      std::string* out_payload) const;
  [[nodiscard]] bool CosineDistanceInterval(uint32_t row_idx,
                                            std::span<const float> q,
                                            double q_norm, double* out_lo,
                                            double* out_hi) const;
  [[nodiscard]] Status FilterRange(std::span<const float> q, double threshold,
                                   std::vector<uint32_t>* matched_rows,
                                   SplitVectorScanStats* stats = nullptr,
                                   bool strict_less = false) const;
  [[nodiscard]] Status WriteToFile(
      const std::string& path,
      const std::vector<std::pair<uint64_t, uint32_t>>& row_keys,
      uint64_t checkpoint_lsn = 0) const;
};

// On-disk reader keeping lo_stream on disk and pread-ing only boundary rows.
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
