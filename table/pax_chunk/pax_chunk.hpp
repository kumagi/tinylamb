/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PAX_CHUNK_HPP
#define TINYLAMB_PAX_CHUNK_HPP

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <ostream>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "table/sorted_run/sorted_run.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

struct InvertedPosting {
  int64_t value = 0;
  std::vector<uint16_t> rows;
};

struct InvertedCell {
  uint32_t group = 0;
  slot_t column = 0;
  std::vector<InvertedPosting> postings;
};

struct XorCell {
  uint32_t group = 0;
  slot_t column = 0;
  uint32_t seed = 0;
  std::vector<uint8_t> table;
};

struct PgmSegment {
  int64_t key = 0;
  uint64_t pos = 0;
  double slope = 0.0;
};

struct FsstDecodeMeta {
  uint32_t symbol_index = 0, offset_table = 0, stream = 0, stream_len = 0;
  uint16_t symbol_count = 0, row_count = 0;
  bool valid = false;
};

struct FsstDecodeView {
  const FsstDecodeMeta* meta = nullptr;
  const uint32_t* symbol_offsets = nullptr;
  const uint8_t* symbol_lengths = nullptr;
};

class PaxChunk final {
 public:
  static constexpr size_t kRowGroupSize = 1024;

  enum class Scheme : uint8_t {
    kPlain = 0,
    kConst = 1,
    kRle = 2,
    kForBp = 3,
    kDict = 4,
    kDeltaFp = 5,
    kBitWeave = 6,
    kFsst = 7,
    kAlp = 8,
    kOpDict = 9,
    kChimp128 = 10,
  };

  struct Footer {
    static constexpr int kHistBins = 16;

    uint64_t schema_version{0}, generation{0}, null_uniform_stride{0};
    uint32_t format_version{1}, crc_data{0}, crc_footer{0}, row_group_count{0},
        hash_idx_log2{0}, null_uniform_groups{0}, pgm_eps{0}, footer_size{0};
    uint16_t column_count{0}, key_column_index{0};
    uint8_t key_column_type{0};
    bool zone_map_present{false}, col_stats_present{false},
        all_zm_present{false}, bloom_present{false}, hll_present{false},
        rg_sums_present{false}, hash_idx_present{false}, null_present{false},
        null_summary_valid{false}, null_any{false}, ext_stats_present{false},
        inv_idx_present{false}, xor_present{false}, pgm_present{false};
    std::vector<uint32_t> column_offsets, params, hash_rows;
    std::vector<uint16_t> row_counts;
    std::vector<int64_t> group_min_keys, group_max_keys, col_sums,
        all_zone_mins, all_zone_maxs, rg_sums, hash_keys, col_mins, col_maxs,
        col_modes;
    std::vector<uint64_t> col_counts, rg_blooms, col_nulls, col_mode_counts,
        col_hists;
    std::vector<uint8_t> encodings, col_sum_valid, hll_sketches, null_bitmaps;
    std::vector<InvertedCell> inv_index;
    std::vector<XorCell> xor_cells;
    std::vector<PgmSegment> pgm_segments;
  };

  [[nodiscard]] Status HashLookup(int64_t key_value,
                                  size_t* row_index_out) const;

  enum class CompareOp { kEq, kLe, kLt, kGe, kGt };
  [[nodiscard]] static StatusOr<uint32_t> ByteSliceNullAwareCount(
      const char* region, Scheme s, uint32_t param, uint32_t n,
      const uint8_t* null_bmp, CompareOp op, int64_t lit,
      const char* region_end = nullptr);

  PaxChunk() = default;
  PaxChunk(std::vector<char> data, Footer footer)
      : data_(std::move(data)), footer_(std::move(footer)) {
    BuildRowCountPrefix();
    BuildNullBitmapSummary();
    BuildFsstDirs();
  }
  PaxChunk(const PaxChunk&) = default;
  PaxChunk(PaxChunk&&) = default;
  PaxChunk& operator=(const PaxChunk&) = default;
  PaxChunk& operator=(PaxChunk&&) = default;
  ~PaxChunk() = default;

  [[nodiscard]] const std::vector<char>& Data() const { return data_; }

  [[nodiscard]] static std::vector<char> CompressRegion(std::string_view in);
  [[nodiscard]] static std::vector<char> DecompressRegion(
      std::string_view in, size_t uncompressed_size);
  [[nodiscard]] static StatusOr<std::vector<char>> DecompressRegionExact(
      std::string_view in, size_t uncompressed_size);
  [[nodiscard]] size_t UncompressedRegionSize() const {
    const size_t footer = footer_.footer_size;
    if (data_.size() <= 4 || data_.size() - 4 <= footer) {
      return 0;
    }
    return data_.size() - footer - 4;
  }
  [[nodiscard]] const Footer& GetFooter() const { return footer_; }
  [[nodiscard]] FsstDecodeView FsstViewAt(size_t off_idx) const {
    FsstDecodeView view;
    if (fsst_meta_index_.size() < 2 || off_idx > fsst_meta_index_.size() - 2) {
      return view;
    }
    const uint32_t begin = fsst_meta_index_[off_idx];
    const uint32_t end = fsst_meta_index_[off_idx + 1];
    if (begin == end || begin >= fsst_meta_.size()) {
      return view;
    }
    const FsstDecodeMeta& meta = fsst_meta_[begin];
    if (!meta.valid) {
      return view;
    }
    view.meta = &meta;
    if (meta.symbol_count != 0 &&
        static_cast<size_t>(meta.symbol_index) + meta.symbol_count <=
            fsst_symbol_offsets_.size() &&
        static_cast<size_t>(meta.symbol_index) + meta.symbol_count <=
            fsst_symbol_lengths_.size()) {
      view.symbol_offsets = fsst_symbol_offsets_.data() + meta.symbol_index;
      view.symbol_lengths = fsst_symbol_lengths_.data() + meta.symbol_index;
    }
    return view;
  }
  [[nodiscard]] uint64_t Generation() const { return footer_.generation; }
  [[nodiscard]] size_t TotalRowCount() const {
    if (!rg_prefix_.empty()) {
      return static_cast<size_t>(rg_prefix_.back());
    }
    const size_t ngroups = footer_.row_counts.size() < footer_.row_group_count
                               ? footer_.row_counts.size()
                               : footer_.row_group_count;
    size_t total = 0;
    for (size_t g = 0; g < ngroups; ++g) {
      total += footer_.row_counts[g];
    }
    return total;
  }
  [[nodiscard]] StatusOr<Row> ReadRow(size_t global_row_index,
                                      const Schema& sc) const;
  Status ReadRowInto(size_t global_row_index, const Schema& sc,
                     Row* row_out) const;

  struct VarcharGroupCache {
    struct SeqCol {
      uint8_t kind = 0;
      bool is_double = false, has_null_bits = false;
      const uint8_t* null_bits = nullptr;
      const int64_t* vals = nullptr;
      uint32_t span = 0, prm = 0;
      const char *region = nullptr, *region_end = nullptr;
      Scheme scheme{};
      FsstDecodeView fsst;
    };
    uint32_t group = static_cast<uint32_t>(-1), rows_seen = 0,
             seq_group = static_cast<uint32_t>(-1);
    bool valid = false, projection_active = false, seq_ready = false,
         seq_fill_pending = false, seq_int_filled = false;
    uint16_t seq_rc = 0;
    size_t seq_lo = 0, seq_hi = 0;
    std::array<uint64_t, 16> column_mask{};
    std::vector<uint64_t> wide_column_mask;
    std::vector<std::vector<std::string>> by_col;
    std::vector<std::vector<int64_t>> int_by_col;
    std::vector<SeqCol> seq_cols;

    void SelectColumns(std::span<const slot_t> columns) {
      column_mask.fill(0);
      wide_column_mask.clear();
      projection_active = true;
      for (slot_t column : columns) {
        if (column < column_mask.size() * 64U) {
          column_mask[column / 64U] |= uint64_t{1} << (column % 64U);
        } else {
          const size_t word = (column / 64U) - column_mask.size();
          if (word >= wide_column_mask.size()) {
            wide_column_mask.resize(word + 1);
          }
          wide_column_mask[word] |= uint64_t{1} << (column % 64U);
        }
      }
    }

    [[nodiscard]] bool IsColumnSelected(slot_t column) const {
      if (!projection_active) {
        return true;
      }
      const size_t word = column / 64U;
      const uint64_t bit = uint64_t{1} << (column % 64U);
      if (word < column_mask.size()) {
        return (column_mask[word] & bit) != 0;
      }
      const size_t wide_word = word - column_mask.size();
      return wide_word < wide_column_mask.size() &&
             (wide_column_mask[wide_word] & bit) != 0;
    }
  };
  Status ReadRowIntoCached(size_t global_row_index, const Schema& sc,
                           VarcharGroupCache* cache, Row* row_out) const;
  [[nodiscard]] Status PointLookup(int64_t key_value, const Schema& sc,
                                   size_t* row_index_out) const;
  [[nodiscard]] StatusOr<Row> ReadRowByKey(int64_t key_value,
                                           const Schema& sc) const;
  [[nodiscard]] Status LowerBoundIndex(int64_t key_value, const Schema& sc,
                                       size_t* index_out) const;
  [[nodiscard]] StatusOr<Value> ReadColumnValue(size_t global_row_index,
                                                slot_t col_idx,
                                                const Schema& sc) const;

  void DecodeInt64ColumnRg(slot_t col, uint32_t g, int64_t* out) const;
  [[nodiscard]] bool IsCellNull(uint32_t g, slot_t c, uint32_t local) const;

  static StatusOr<PaxChunk> BuildFromSortedRun(const SortedRun& run,
                                               const Schema& sc,
                                               bool compress = false);
  [[nodiscard]] static Status ValidateChunkBytes(
      const std::vector<char>& bytes);
  [[nodiscard]] static StatusOr<PaxChunk> Deserialize(std::vector<char> bytes);
  friend std::ostream& operator<<(std::ostream& o, const PaxChunk& c);

 private:
  Status ReadRowIntoImpl(size_t global_row_index, const Schema& sc,
                         VarcharGroupCache* cache, Row* row_out) const;
  Status ResolveSeqCursors(uint32_t g, const Schema& sc,
                           VarcharGroupCache* cache) const;

  std::vector<char> data_;
  Footer footer_;
  void BuildRowCountPrefix();
  void BuildNullBitmapSummary();
  void BuildFsstDirs();
  [[nodiscard]] std::span<const int64_t> DecodedIntCell(slot_t col,
                                                        uint32_t group) const;
  int ResolveRowGroup(size_t global_row_index, uint32_t* g_out,
                      uint32_t* local_out) const;
  std::vector<uint64_t> rg_prefix_;
  std::vector<uint32_t> fsst_meta_index_, fsst_symbol_offsets_;
  std::vector<FsstDecodeMeta> fsst_meta_;
  std::vector<uint8_t> fsst_symbol_lengths_;
  struct DecodedCells {
    std::mutex mutex;
    size_t values{0};
    std::unordered_map<size_t, std::vector<int64_t>> cells;
  };
  std::shared_ptr<DecodedCells> decoded_cells_{
      std::make_shared<DecodedCells>()};
};

uint64_t PgmPredict(const PaxChunk::Footer& f, int64_t key, uint64_t total);

struct PaxNativeSubRegion {
  PaxChunk::Scheme scheme{PaxChunk::Scheme::kPlain};
  uint32_t param{0};
  uint32_t row_count{0};
  std::vector<char> bytes;
};

struct PaxNativeBlock {
  ValueType type{ValueType::kNull};
  uint32_t total_rows{0};
  std::vector<PaxNativeSubRegion> subs;

  [[nodiscard]] size_t EncodedBytes() const noexcept {
    size_t total = 0;
    for (const auto& s : subs) {
      total += s.bytes.size();
    }
    return total;
  }

  [[nodiscard]] PaxChunk::Scheme DominantScheme() const noexcept {
    return subs.empty() ? PaxChunk::Scheme::kPlain : subs.front().scheme;
  }
};

inline constexpr size_t kPaxSchemeCount =
    static_cast<size_t>(PaxChunk::Scheme::kChimp128) + 1;

struct PaxColumnSchemeHint {
  bool valid{false};
  PaxChunk::Scheme scheme{PaxChunk::Scheme::kPlain};
  uint32_t blocks_since_probe{0};
};

[[nodiscard]] PaxNativeBlock EncodePaxNativeNumericBlock(
    ValueType type, bool is_unsigned, std::span<const int64_t> values,
    std::span<const uint8_t> nulls, PaxColumnSchemeHint* hint = nullptr);

[[nodiscard]] PaxNativeBlock EncodePaxNativeVarcharBlock(
    std::span<const uint8_t> bytes, std::span<const uint32_t> ends,
    std::span<const uint8_t> nulls, uint32_t n,
    PaxColumnSchemeHint* hint = nullptr);

[[nodiscard]] bool SerializePaxNativeBlock(const PaxNativeBlock& block,
                                           std::vector<uint8_t>* out);

[[nodiscard]] bool DeserializePaxNativeBlock(std::span<const uint8_t> raw,
                                             PaxNativeBlock* out);

[[nodiscard]] bool DecodePaxNativeNumericBlock(const PaxNativeBlock& block,
                                               uint32_t expected_rows,
                                               int64_t* dst);

[[nodiscard]] bool DecodePaxNativeNumericBytes(std::span<const uint8_t> raw,
                                               uint32_t expected_rows,
                                               int64_t* dst);

[[nodiscard]] bool GatherPaxNativeNumericBytes(
    std::span<const uint8_t> raw, uint32_t expected_rows,
    std::span<const uint32_t> rows, int64_t* dst,
    uint64_t* point_rows_out = nullptr, uint64_t* block_rows_out = nullptr);

[[nodiscard]] bool DecodePaxNativeVarcharBlock(const PaxNativeBlock& block,
                                               const uint8_t* nulls,
                                               uint32_t expected_rows,
                                               std::vector<uint8_t>* bytes_out,
                                               std::vector<uint32_t>* ends_out,
                                               bool lengths_only = false);

[[nodiscard]] bool DecodePaxNativeVarcharBytes(
    std::span<const uint8_t> raw, const uint8_t* nulls, uint32_t expected_rows,
    std::vector<uint8_t>* bytes_out, std::vector<uint32_t>* ends_out,
    bool lengths_only = false, std::span<const uint32_t> selected_rows = {},
    bool* selected_rows_applied = nullptr);

[[nodiscard]] bool IsPaxSchemeFastRandomAccess(
    PaxChunk::Scheme scheme) noexcept;

[[nodiscard]] bool IsPaxSubRegionFastRandomAccess(const char* region,
                                                  size_t region_len,
                                                  PaxChunk::Scheme scheme,
                                                  uint32_t n,
                                                  uint32_t alive) noexcept;

[[nodiscard]] bool GatherPaxSubRegionNumeric(
    const char* region, size_t region_len, PaxChunk::Scheme scheme,
    uint32_t param, uint32_t n, std::span<const uint32_t> row_indices,
    int64_t* dst);

[[nodiscard]] std::array<uint64_t, kPaxSchemeCount>
GetPaxNativeSchemeHistogram() noexcept;

void ResetPaxNativeSchemeHistogram() noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_PAX_CHUNK_HPP
