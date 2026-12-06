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

// Optional memory budget enforced during spill row decoding.
// Structurally invalid or truncated inputs always report `StatusCode::kCorrupt`;
// structurally valid inputs that exceed `max_memory_bytes` (or trigger
// `std::bad_alloc`) report `StatusCode::kMemoryLimitExceeded`.
struct RowDecodeLimits {
  // Maximum estimated in-memory bytes allowed for one decode call (or one row
  // decoded by `RowBlockStreamReader::NextRow`). `0` disables the explicit cap
  // while still bounding upfront vector reserves and catching `std::bad_alloc`.
  size_t max_memory_bytes{0};
};

// Estimates the in-memory footprint (bytes) of `val`, including heap-owned
// string/array payloads.
[[nodiscard]] size_t EstimateValueMemoryBytes(const Value& val) noexcept;

// Estimates the in-memory footprint (bytes) of `row`, including outer struct,
// `values_` vector storage, and nested Value payloads.
[[nodiscard]] size_t EstimateRowMemoryBytes(const Row& row) noexcept;

// Appends a self-describing, length-safe binary representation of `val` onto
// `dst` (supports arbitrary string lengths > 64 KiB,
// unsigned/interval/collation tags, NULLs, dates, doubles, and arrays).
// The depth limit must match Value::kMaxArrayNestingDepth so a value that can
// be spilled is also accepted by the row-page / memcomparable persist paths.
[[nodiscard]] Status EncodeSpillValue(
    const Value& val, std::string* dst,
    int max_depth = static_cast<int>(Value::kMaxArrayNestingDepth));

// Decodes one Value from `src`, advancing `src` past the consumed bytes.
// Uses the same depth contract as EncodeSpillValue.
[[nodiscard]] StatusOr<Value> DecodeSpillValue(
    std::string_view* src,
    int max_depth = static_cast<int>(Value::kMaxArrayNestingDepth),
    RowDecodeLimits limits = {});

// Appends one self-describing Row onto `dst` (does not depend on 16-bit
// VARCHAR prefixes or external Schema).
[[nodiscard]] Status EncodeSpillRow(const Row& row, std::string* dst);

// Decodes one Row from `src`, advancing `src` past the consumed bytes.
[[nodiscard]] StatusOr<Row> DecodeSpillRow(std::string_view* src,
                                           RowDecodeLimits limits = {});

// Encodes `rows` into a single framed block appended to `dst`:
//   [uint32_t row_count][uint32_t payload_bytes][row_0 ... row_k]
[[nodiscard]] Status EncodeRowBlock(std::span<const Row> rows,
                                    std::string* dst);

// Decodes one framed block emitted by `EncodeRowBlock` from `src`, advancing
// `src` past the block and appending decoded rows to `rows_out`.
[[nodiscard]] Status DecodeRowBlock(std::string_view* src,
                                    std::vector<Row>* rows_out,
                                    RowDecodeLimits limits = {});

// Pull rows from one complete EncodeRowBlock frame without materializing a
// vector<Row>. The frame must outlive the cursor. Next reuses out's value
// buffer and applies the optional decode budget to each row independently.
class RowBlockCursor {
 public:
  [[nodiscard]] Status Open(std::string_view frame);
  [[nodiscard]] StatusOr<bool> Next(Row& out, RowDecodeLimits limits = {});

 private:
  uint32_t remaining_{0};
  std::string_view payload_;
};

// Streams a framed Row block into `SpillSegmentWriter`. If supplied, the
// scratch buffer is cleared and reused for the encoded block. Otherwise the
// function uses a local buffer.
[[nodiscard]] Status WriteRowBlock(SpillSegmentWriter* writer,
                                   std::span<const Row> rows,
                                   std::string* scratch_buffer = nullptr);

// Reads the next framed Row block from `SpillSegmentReader`, streaming directly
// from `reader`'s bounded read-ahead buffer without staging a full raw copy of
// the block payload in memory.
// Returns `true` if a block was read (appended into `rows_out`), or `false`
// cleanly on EOF when `reader->Eof()` is true before reading the block header.
// If supplied, `scratch_buffer` is always left empty (cleared). On any error,
// `rows_out` is unchanged.
[[nodiscard]] StatusOr<bool> ReadRowBlock(SpillSegmentReader* reader,
                                          std::vector<Row>* rows_out,
                                          std::string* scratch_buffer = nullptr,
                                          RowDecodeLimits limits = {});

// Streaming row-by-row decoder over framed blocks written by `WriteRowBlock`.
// Decodes directly from `SpillSegmentReader`'s bounded read-ahead buffer
// without materializing whole block payloads or `std::vector<Row>` batches in
// memory. At most one decoded `Row` is held in flight per `NextRow` call.
class RowBlockStreamReader {
 public:
  explicit RowBlockStreamReader(SpillSegmentReader* reader,
                                RowDecodeLimits limits = {}) noexcept;

  // Resets block-framing state (for example after `reader->Seek(...)`).
  void Reset() noexcept;

  // Decodes the next Row across block boundaries into `row_out`.
  // Returns `true` if a row was produced, `false` on clean EOF, or a Status
  // error (`kCorrupt` on malformed/truncated data, `kMemoryLimitExceeded` on
  // budget/allocation failure). On error or EOF, `row_out` is left unchanged.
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
