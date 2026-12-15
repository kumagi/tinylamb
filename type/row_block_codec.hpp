/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TYPE_ROW_BLOCK_CODEC_HPP
#define TINYLAMB_TYPE_ROW_BLOCK_CODEC_HPP

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

// Optional memory budget for spill decoding (0 disables explicit cap).
struct RowDecodeLimits {
  size_t max_memory_bytes{0};
};

[[nodiscard]] size_t EstimateValueMemoryBytes(const Value& val) noexcept;
[[nodiscard]] size_t EstimateRowMemoryBytes(const Row& row) noexcept;

[[nodiscard]] Status EncodeSpillValue(
    const Value& val, std::string* dst,
    int max_depth = static_cast<int>(Value::kMaxArrayNestingDepth));

[[nodiscard]] StatusOr<Value> DecodeSpillValue(
    std::string_view* src,
    int max_depth = static_cast<int>(Value::kMaxArrayNestingDepth),
    RowDecodeLimits limits = {});

[[nodiscard]] Status EncodeSpillRow(const Row& row, std::string* dst);

[[nodiscard]] StatusOr<Row> DecodeSpillRow(std::string_view* src,
                                           RowDecodeLimits limits = {});

// Framed block: [uint32_t row_count][uint32_t payload_bytes][rows...].
[[nodiscard]] Status EncodeRowBlock(std::span<const Row> rows,
                                    std::string* dst);

[[nodiscard]] Status DecodeRowBlock(std::string_view* src,
                                    std::vector<Row>* rows_out,
                                    RowDecodeLimits limits = {});

// Streaming cursor over an EncodeRowBlock frame (frame must outlive cursor).
class RowBlockCursor {
 public:
  [[nodiscard]] Status Open(std::string_view frame);
  [[nodiscard]] StatusOr<bool> Next(Row& out, RowDecodeLimits limits = {});

 private:
  uint32_t remaining_{0};
  std::string_view payload_;
};

[[nodiscard]] Status WriteRowBlock(SpillSegmentWriter* writer,
                                   std::span<const Row> rows,
                                   std::string* scratch_buffer = nullptr);

[[nodiscard]] StatusOr<bool> ReadRowBlock(SpillSegmentReader* reader,
                                          std::vector<Row>* rows_out,
                                          std::string* scratch_buffer = nullptr,
                                          RowDecodeLimits limits = {});

// Streaming row-by-row decoder from SpillSegmentReader without staging blocks.
class RowBlockStreamReader {
 public:
  explicit RowBlockStreamReader(SpillSegmentReader* reader,
                                RowDecodeLimits limits = {}) noexcept;

  void Reset() noexcept;
  [[nodiscard]] StatusOr<bool> NextRow(Row* row_out);

 private:
  SpillSegmentReader* reader_{nullptr};
  RowDecodeLimits limits_{};
  uint32_t block_rows_remaining_{0};
  uint64_t block_bytes_remaining_{0};
  bool in_block_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_TYPE_ROW_BLOCK_CODEC_HPP
