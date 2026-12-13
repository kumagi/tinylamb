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

#include "table/fragment/fragment.hpp"

#include <algorithm>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstring>
#include <map>
#include <ranges>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "common/platform/endian.hpp"
#include "table/workload/workload.hpp"

namespace tinylamb {
namespace {

// ---------------------------------------------------------------------------
// Support rules
//
// A conjunct is either evaluated by the storage (the kernel exists for the
// runtime AND the column type) or it is residual. The rule lives in ONE
// place so Estimate() and Execute() cannot disagree about the coverage.
// ---------------------------------------------------------------------------

bool IsInt64Column(const Schema& sc, slot_t col) {
  return col < sc.ColumnCount() &&
         sc.GetColumn(col).Type() == ValueType::kInt64;
}

bool IsVarcharColumn(const Schema& sc, slot_t col) {
  if (col >= sc.ColumnCount()) {
    return false;
  }
  const Column& c = sc.GetColumn(col);
  return c.Type() == ValueType::kVarChar && c.GetCollation() == 0 &&
         !c.IsInterval();
}

// The literal domain must match the column's declared type. A decimal
// arrives already scaled into the integer domain by the caller, so an
// int64 column is the only numeric domain the IR accepts today.
//
// The RUNTIME enters through the capability bits: the varchar family needs
// the SELECTION kernels, and the WASM module has only the COUNT ones, so a
// varchar conjunct is residual there.
bool ConjunctSupported(Runtime runtime, const Schema& sc, const Conjunct& c) {
  if (c.kind == ConjunctKind::kCompare) {
    if (c.literal_kind == LiteralKind::kBytes) {
      return GetCapabilities(runtime).predicates_varchar &&
             IsVarcharColumn(sc, c.col);
    }
    // The PREFIX is a byte-domain operator: it never applies to an int64
    // column.
    if (c.op == CompareOp::kPrefix) {
      return false;
    }
    return c.literal_kind == LiteralKind::kInt64 && IsInt64Column(sc, c.col);
  }
  if (c.kind == ConjunctKind::kIn) {
    return !c.in_literals.empty() && IsInt64Column(sc, c.col);
  }
  if (c.kind == ConjunctKind::kVarcharRange) {
    return GetCapabilities(runtime).predicates_varchar &&
           IsVarcharColumn(sc, c.col);
  }
  if (c.kind == ConjunctKind::kIsNull) {
    // The common scan kernel currently materializes integer null maps only.
    return IsInt64Column(sc, c.col);
  }
  return false;
}

// The schemes whose region answers a predicate WITHOUT expanding the column
// (run folding, brackets, code windows, bit slices, wavelet rank). A conjunct
// on such a column is a CompressedScan; on any other scheme it is a
// DecodeScan (the values come back first, the comparison happens after).
bool SchemeHasCompressedDomainKernel(PaxChunk::Scheme s) {
  switch (s) {
    case PaxChunk::Scheme::kConst:
    case PaxChunk::Scheme::kRle:
    case PaxChunk::Scheme::kForBp:
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kDeltaFp:
    case PaxChunk::Scheme::kBitmap:
    case PaxChunk::Scheme::kBitWeave:
    case PaxChunk::Scheme::kEliasFano:
    case PaxChunk::Scheme::kWavelet:
    case PaxChunk::Scheme::kDeltaBitweave:
    case PaxChunk::Scheme::kPfor:
    case PaxChunk::Scheme::kDdRice:
    case PaxChunk::Scheme::kFreq:
    case PaxChunk::Scheme::kRleX:
    case PaxChunk::Scheme::kDictX:
    case PaxChunk::Scheme::kArith:
    case PaxChunk::Scheme::kSparse:
    case PaxChunk::Scheme::kOpDict:
    case PaxChunk::Scheme::kRleDict:
    case PaxChunk::Scheme::kOpRle:
    case PaxChunk::Scheme::kPBitS:
    case PaxChunk::Scheme::kRleBp:
    case PaxChunk::Scheme::kDeltaPfor:
    case PaxChunk::Scheme::kWaveletR:
    case PaxChunk::Scheme::kQpp:
    case PaxChunk::Scheme::kInterp:
    case PaxChunk::Scheme::kBp128:
    case PaxChunk::Scheme::kRle8:
    case PaxChunk::Scheme::kRleDelta:
    case PaxChunk::Scheme::kWah:
    case PaxChunk::Scheme::kPla:
    case PaxChunk::Scheme::kSimple8b:
    case PaxChunk::Scheme::kRleIdx:
    case PaxChunk::Scheme::kStreamVByte:
    case PaxChunk::Scheme::kHuffDict:
    case PaxChunk::Scheme::kSimdFor:
    case PaxChunk::Scheme::kD2Pfor:
    case PaxChunk::Scheme::kDeltaSimd:
    case PaxChunk::Scheme::kS4:
    case PaxChunk::Scheme::kTopk:
    case PaxChunk::Scheme::kSfor:
    case PaxChunk::Scheme::kMod:
    case PaxChunk::Scheme::kTileDict:
    case PaxChunk::Scheme::kSortDict:
    case PaxChunk::Scheme::kLane:
    case PaxChunk::Scheme::kPostings:
    case PaxChunk::Scheme::kFastPfor:
    case PaxChunk::Scheme::kDeltaFastPfor:
      return true;
    default:
      return false;
  }
}

// ---------------------------------------------------------------------------
// Comparison
// ---------------------------------------------------------------------------

// The chunk's varchar kernels take the StrScanOp enum; the IR uses the
// shared CompareOp. The mapping is total (the two enums carry the same
// operators).
StrScanOp ToStrScanOp(CompareOp op) {
  switch (op) {
    case CompareOp::kEq:
      return StrScanOp::kEq;
    case CompareOp::kNe:
      return StrScanOp::kNe;
    case CompareOp::kLt:
      return StrScanOp::kLt;
    case CompareOp::kLe:
      return StrScanOp::kLe;
    case CompareOp::kGt:
      return StrScanOp::kGt;
    case CompareOp::kGe:
      return StrScanOp::kGe;
    case CompareOp::kPrefix:
      return StrScanOp::kPrefix;
  }
  return StrScanOp::kEq;
}

bool CompareOpHolds(CompareOp op, int64_t value, int64_t literal) {
  switch (op) {
    case CompareOp::kEq:
      return value == literal;
    case CompareOp::kNe:
      return value != literal;
    case CompareOp::kLt:
      return value < literal;
    case CompareOp::kLe:
      return value <= literal;
    case CompareOp::kGt:
      return value > literal;
    case CompareOp::kGe:
      return value >= literal;
    case CompareOp::kPrefix:
      // The byte-prefix comparison has no int64 meaning; a conjunct that
      // reaches here is rejected by ConjunctSupported.
      return false;
  }
  return false;
}

bool InListHolds(const std::vector<int64_t>& lits, int64_t value) {
  return std::ranges::any_of(lits,
                             [value](int64_t lit) { return lit == value; });
}

// The string-domain comparison. The order is the unsigned-byte
// lexicographic one (std::string_view's), the same the varchar count
// kernels use.
bool CompareOpHolds(CompareOp op, std::string_view value,
                    std::string_view literal) {
  switch (op) {
    case CompareOp::kEq:
      return value == literal;
    case CompareOp::kNe:
      return value != literal;
    case CompareOp::kLt:
      return value < literal;
    case CompareOp::kLe:
      return value <= literal;
    case CompareOp::kGt:
      return value > literal;
    case CompareOp::kGe:
      return value >= literal;
    case CompareOp::kPrefix:
      // The PREFIX: the value starts with the literal (the value may be
      // longer). This is NOT the half-open range [literal, literal\0): a
      // value whose byte right after the prefix is 0x00 is a prefix match
      // but falls outside that range.
      return value.size() >= literal.size() && value.starts_with(literal);
  }
  return false;
}

// The half-open range [lo, hi) with either side unbounded. T3108: bounds are
// optionals so a bound spelled as the empty string (SQL's byte-order
// minimum: `col < ''` matches nothing, `col >= ''` matches everything) is
// honored instead of silently dissolving into "unbounded".
bool VarcharRangeHolds(std::string_view value,
                       std::optional<std::string_view> lo,
                       std::optional<std::string_view> hi) {
  if (lo.has_value() && value < *lo) {
    return false;
  }
  if (hi.has_value() && !(value < *hi)) {
    return false;
  }
  return true;
}

std::optional<std::string_view> VarcharRangeLoBound(const Conjunct& c) {
  return c.bytes_lo_set ? std::optional<std::string_view>(c.bytes_literal)
                        : std::nullopt;
}

std::optional<std::string_view> VarcharRangeHiBound(const Conjunct& c) {
  return c.bytes_hi_set ? std::optional<std::string_view>(c.bytes_literal_hi)
                        : std::nullopt;
}

// ---------------------------------------------------------------------------
// Row-group pruning
//
// A row group whose zone map PROVES that no value can satisfy the conjunct
// is discarded without decoding. "Proves" is the important word: the zone
// map covers non-null values only and a NULL decodes as raw 0, so a cell
// with nulls overlaps every range that contains 0.
// ---------------------------------------------------------------------------

// The value window a conjunct can possibly match. An empty window (lo > hi)
// means "no value can match".
bool ConjunctWindow(const Conjunct& c, int64_t* lo, int64_t* hi) {
  switch (c.kind) {
    case ConjunctKind::kCompare: {
      const int64_t lit = c.int64_literal;
      switch (c.op) {
        case CompareOp::kEq:
          *lo = lit;
          *hi = lit;
          return true;
        case CompareOp::kNe:
        case CompareOp::kPrefix:
          // A range cannot prove "not equal"; the byte-prefix comparison
          // has no int64 window (and an int64 conjunct with it is
          // rejected by ConjunctSupported).
          return false;
        case CompareOp::kLt:
          if (lit == INT64_MIN) {
            *lo = 1;
            *hi = 0;  // empty window
            return true;
          }
          *lo = INT64_MIN;
          *hi = lit - 1;
          return true;
        case CompareOp::kLe:
          *lo = INT64_MIN;
          *hi = lit;
          return true;
        case CompareOp::kGt:
          if (lit == INT64_MAX) {
            *lo = 1;
            *hi = 0;  // empty window
            return true;
          }
          *lo = lit + 1;
          *hi = INT64_MAX;
          return true;
        case CompareOp::kGe:
          *lo = lit;
          *hi = INT64_MAX;
          return true;
      }
      return false;
    }
    case ConjunctKind::kIn: {
      if (c.in_literals.empty()) {
        *lo = 1;
        *hi = 0;
        return true;
      }
      int64_t mn = c.in_literals[0];
      int64_t mx = c.in_literals[0];
      for (int64_t lit : c.in_literals) {
        mn = std::min(mn, lit);
        mx = std::max(mx, lit);
      }
      *lo = mn;
      *hi = mx;
      return true;
    }
    case ConjunctKind::kIsNull:
    case ConjunctKind::kVarcharRange:
      // A null bitmap (not a range) answers IS NULL, and the string domain
      // has no int64 zone map.
      return false;
  }
  return false;
}

// True when the row group provably holds no value satisfying the conjunct.
bool ChunkConjunctProvesEmpty(const PaxChunk& chunk, uint32_t g, slot_t col,
                              const Conjunct& c) {
  int64_t lo = 0;
  int64_t hi = 0;
  if (!ConjunctWindow(c, &lo, &hi)) {
    return false;
  }
  if (lo > hi) {
    return true;  // the window is empty: nothing can match
  }
  return !chunk.RGOverlapsCol(static_cast<int32_t>(g), col, lo, hi);
}

// ---------------------------------------------------------------------------
// Key helpers
// ---------------------------------------------------------------------------

// The int64 key value behind a memcomparable key blob. The encoding is
// [tag 1B][8B big-endian of (value ^ (1 << 63))]; anything else (a varchar
// key, a truncated blob) has no int64 value.
bool MemcomparableInt64Key(std::string_view key, int64_t* out) {
  if (key.size() != 9) {
    return false;
  }
  if (static_cast<uint8_t>(key[0]) != static_cast<uint8_t>(ValueType::kInt64)) {
    return false;
  }
  uint64_t loaded = 0;
  std::memcpy(&loaded, key.data() + 1, sizeof(loaded));
  *out = static_cast<int64_t>(be64toh(loaded) ^ (1ULL << 63));
  return true;
}

// The memcomparable form of an int64, for the run's binary search.
std::string MemcomparableInt64KeyOf(int64_t value) {
  std::string out(9, '\0');
  out[0] = static_cast<char>(ValueType::kInt64);
  const uint64_t be = htobe64(static_cast<uint64_t>(value) ^ (1ULL << 63));
  std::memcpy(out.data() + 1, &be, sizeof(be));
  return out;
}

// ---------------------------------------------------------------------------
// The scan
// ---------------------------------------------------------------------------

// One row that survived the filter. The values are the columns the fragment
// needs, in the order of the needed-column list.
struct SurvivingRow {
  int64_t key = 0;
  bool has_key = false;
  bool deleted = false;
  bool passed_filter = true;
  uint64_t generation = 0;
  uint64_t entry_version = 0;
  // LSM tier precedence for equal-generation tie-breaking:
  // kChunk (0) < kRun (1) < kMemSnapshot (2).
  uint8_t artifact_kind_rank = 0;
  // Where the row lives: the artifact index and the row index inside that
  // artifact. The selection bitmask is built over the concatenated row space
  // of the artifacts, in artifact order.
  uint32_t artifact_index = 0;
  uint64_t row_index = 0;
  // The row's values live in the scan state's FLAT buffer, at
  // [value_offset, value_offset + value_count). A per-row vector would
  // cost two heap allocations per surviving row, which dominates the scan
  // on a wide filter.
  uint32_t value_offset = 0;
  uint32_t value_count = 0;
};

const Aggregate* ActiveAggregate(const Fragment& frag) {
  return frag.aggregate && frag.aggregate->kind != AggregateKind::kNone
             ? &*frag.aggregate
             : nullptr;
}

// The columns the fragment has to read into the flat int64 decode buffer for
// its INTEGER kernels (key dedup, int64 filter, aggregate, GROUP BY, Top-K).
// This is only the int64 decode buffer, not the fragment's whole set of
// kernels: native varchar conjuncts use the chunk's VarcharFilterSelection /
// VarcharRangeSelection, which read the string cell directly (see
// varchar_eval in ScanArtifacts) and so never enter this buffer. A non-int64
// projection column is likewise left to the executor.
//
// Every column in this list must be an int64 column: the v1 kernels that use
// it (zone-map pruning, the compressed-domain counts, the group accumulation)
// all work on the integer domain.
std::vector<slot_t> NeededColumns(const Schema& sc, const Fragment& frag) {
  std::vector<slot_t> cols;
  const auto add = [&cols, &sc](slot_t c) {
    if (!IsInt64Column(sc, c)) {
      return;
    }
    if (std::find(cols.begin(), cols.end(), c) == cols.end()) {
      cols.push_back(c);
    }
  };
  add(sc.KeyColumnIndex());
  for (const Conjunct& c : frag.conjuncts) {
    add(c.col);
  }
  if (const auto* aggregate = ActiveAggregate(frag)) {
    const Aggregate& agg = *aggregate;
    switch (agg.kind) {
      case AggregateKind::kCountCol:
      case AggregateKind::kMin:
      case AggregateKind::kMax:
      case AggregateKind::kApproxCountDistinct:
        add(agg.col);
        break;
      case AggregateKind::kSum:
        if (agg.terms.empty()) {
          add(agg.col);
        } else {
          for (const AggTerm& t : agg.terms) {
            for (slot_t c : t.cols) {
              add(c);
            }
          }
        }
        break;
      case AggregateKind::kCountStar:
      case AggregateKind::kNone:
        break;
    }
  }
  for (slot_t c : frag.group_cols) {
    add(c);
  }
  if (frag.top_k.has_value()) {
    add(frag.top_k->col);
  }
  // The projection's int64 columns: the projected values come from the same
  // decode as the filter's, so a projection over an int64 column is free
  // (it rides the buffer the scan already filled). A non-int64 projection
  // column is left to the executor.
  for (slot_t c : frag.projection) {
    add(c);
  }
  return cols;
}

// The index of a column inside the needed-column list, or -1.
int NeededIndex(const std::vector<slot_t>& cols, slot_t c) {
  const auto it = std::find(cols.begin(), cols.end(), c);
  if (it == cols.end()) {
    return -1;
  }
  return static_cast<int>(it - cols.begin());
}

// The state the scan accumulates.
struct ScanState {
  std::vector<SurvivingRow> rows;
  // The flat value buffer: the surviving rows' needed-column values, row
  // after row, `value_count` entries per row.
  std::vector<int64_t> values;
  // The matching NULL flags (1 = the cell is NULL).
  std::vector<uint8_t> nulls;
  uint64_t rows_in = 0;
  uint64_t rows_proved_fail = 0;
  uint64_t rows_unknown = 0;
  uint64_t rows_decoded = 0;
  uint64_t bytes_touched = 0;
  bool decode_corrupt = false;
  // False when the key is not an int64: the LSM resolution cannot fold the
  // artifacts together, so duplicate_elimination stays NotAccounted.
  bool key_dedup_possible = true;
  // When scanning multiple artifacts with key dedup enabled, keep rows that
  // fail the filter until ResolveDuplicates so a newer-generation non-matching
  // row still shadows an older-generation matching row for the same key.
  bool defer_filter_for_dedup = false;

  // Appends one row's values to the flat buffer and returns its offset.
  uint32_t AppendValues(const int64_t* row_values, const uint8_t* row_nulls,
                        size_t count) {
    const auto offset = static_cast<uint32_t>(this->values.size());
    this->values.insert(this->values.end(), row_values, row_values + count);
    this->nulls.insert(this->nulls.end(), row_nulls, row_nulls + count);
    return offset;
  }
};

// The zone map of a row group's key column.
bool ChunkKeyRange(const PaxChunk& chunk, uint32_t g, int64_t* lo,
                   int64_t* hi) {
  const PaxChunk::Footer& f = chunk.GetFooter();
  if (!f.zone_map_present || g >= f.group_min_keys.size() ||
      g >= f.group_max_keys.size()) {
    return false;
  }
  *lo = f.group_min_keys[g];
  *hi = f.group_max_keys[g];
  return true;
}

// The byte size of the region of one (row group, column) cell. The regions
// are laid out back to back inside the chunk's data area.
uint64_t ChunkCellBytes(const PaxChunk& chunk, uint32_t g, slot_t col) {
  const PaxChunk::Footer& f = chunk.GetFooter();
  const size_t idx = (static_cast<size_t>(g) * f.column_count) + col;
  if (idx + 1 >= f.column_offsets.size()) {
    return 0;
  }
  const uint32_t begin = f.column_offsets[idx];
  const uint32_t end = f.column_offsets[idx + 1];
  if (end < begin) {
    return 0;
  }
  return static_cast<uint64_t>(end - begin);
}

// Scans one chunk artifact.
void ScanChunk(const PaxChunk& chunk, const Schema& sc, const Fragment& frag,
               const std::vector<Conjunct>& eval,
               const std::vector<Conjunct>& varchar_eval,
               const std::vector<slot_t>& needed, uint32_t artifact_index,
               uint64_t generation, ScanState* state) {
  const PaxChunk::Footer& footer = chunk.GetFooter();
  const uint32_t groups = static_cast<uint32_t>(
      std::min<size_t>(footer.row_group_count, footer.row_counts.size()));
  if (groups == 0) {
    return;
  }
  const slot_t key_col = sc.KeyColumnIndex();
  const int key_idx = NeededIndex(needed, key_col);

  // The row group window the access mode selects.
  std::vector<uint32_t> window;
  window.reserve(groups);
  for (uint32_t g = 0; g < groups; ++g) {
    if (g >= footer.row_counts.size()) {
      break;
    }
    if (frag.access == AccessMode::kKeyRange) {
      int64_t klo = 0;
      int64_t khi = 0;
      if (ChunkKeyRange(chunk, g, &klo, &khi)) {
        if (frag.range_lo.has_value() && khi < *frag.range_lo) {
          continue;
        }
        if (frag.range_hi.has_value() && *frag.range_hi < klo) {
          continue;
        }
      }
    }
    window.push_back(g);
  }

  // The point access resolves to a single row through the chunk's own index.
  std::optional<uint32_t> point_row;
  if (frag.access == AccessMode::kPoint && frag.point_key.has_value()) {
    size_t row = 0;
    if (chunk.PointLookup(*frag.point_key, sc, &row) == Status::kSuccess) {
      point_row = static_cast<uint32_t>(row);
    } else {
      return;  // no such key: the fragment matches nothing
    }
  }

  // The varchar conjuncts are answered by the chunk's own selection
  // kernels: the sorted Front-Code region answers them in the compressed
  // domain (two binary searches), the other schemes walk the region's
  // values. The masks are over the CHUNK's rows, the same index space the
  // per-row loop below uses.
  std::vector<PaxSelectionVector> varchar_masks;
  varchar_masks.reserve(varchar_eval.size());
  for (const Conjunct& c : varchar_eval) {
    if (c.kind == ConjunctKind::kVarcharRange) {
      const std::optional<std::string_view> lo = VarcharRangeLoBound(c);
      const std::optional<std::string_view> hi = VarcharRangeHiBound(c);
      varchar_masks.push_back(VarcharRangeSelection(chunk, c.col, lo, hi, &sc));
    } else {
      varchar_masks.push_back(VarcharFilterSelection(
          chunk, c.col, ToStrScanOp(c.op), c.bytes_literal, &sc));
    }
  }

  std::vector<int64_t> decoded;
  std::vector<int64_t> row_values;  // one surviving row's values
  std::vector<uint8_t> row_nulls;   // and its NULL flags
  std::vector<uint64_t> rg_base;    // the first global row of each group
  {
    uint64_t base = 0;
    rg_base.resize(groups);
    for (uint32_t g = 0; g < groups; ++g) {
      rg_base[g] = base;
      if (g < footer.row_counts.size()) {
        base += footer.row_counts[g];
      }
    }
  }

  for (uint32_t g : window) {
    const uint16_t rc = footer.row_counts[g];
    if (rc == 0) {
      continue;
    }
    if (point_row.has_value()) {
      // The point access touches exactly one row: skip the groups that do
      // not hold it.
      const uint64_t base = rg_base[g];
      if (*point_row < base || *point_row >= base + rc) {
        continue;
      }
    }
    state->rows_in += rc;

    // Zone-map pruning: a group that provably fails one conjunct is
    // discarded whole, unless defer_filter_for_dedup is active (where a
    // newer-generation non-matching row must still reach ResolveDuplicates
    // to shadow older-generation matching rows with the same key).
    bool group_empty = false;
    if (!state->defer_filter_for_dedup) {
      for (const Conjunct& c : eval) {
        if (c.kind == ConjunctKind::kIsNull) {
          continue;
        }
        if (!IsInt64Column(sc, c.col)) {
          continue;
        }
        if (ChunkConjunctProvesEmpty(chunk, g, c.col, c)) {
          group_empty = true;
          break;
        }
      }
    }
    if (group_empty) {
      state->rows_proved_fail += rc;
      continue;
    }

    // Decode the needed columns for this group.
    std::vector<std::vector<int64_t>> column_values(needed.size());
    std::vector<std::vector<uint8_t>> column_nulls(needed.size());
    bool decodable = true;
    for (size_t ci = 0; ci < needed.size(); ++ci) {
      const slot_t col = needed[ci];
      if (!IsInt64Column(sc, col)) {
        decodable = false;
        break;
      }
      column_values[ci].resize(rc);
      // DecodeInt64ColumnRg returns void and throws std::out_of_range on a
      // hostile footer/offset. The catch below is the error check: a failed
      // decode leaves the whole group to the residual path (rows_unknown)
      // instead of propagating a corrupt value, so no return value is being
      // discarded here.
      try {
        chunk.DecodeInt64ColumnRg(col, g, column_values[ci].data());
      } catch (const std::exception&) {
        state->decode_corrupt = true;
        decodable = false;
        break;
      }
      column_nulls[ci].assign(rc, 0);
      // The null bitmap of the cell is hoisted out of the row loop: the
      // per-cell accessor re-derives the bitmap's offset by walking every
      // preceding row group, so calling it per row is quadratic over a
      // chunk.
      bool null_truncated = false;
      const uint8_t* null_bits = chunk.CellNullBits(g, col, &null_truncated);
      if (null_truncated) {
        // Match CellIsNull's defensive contract: a truncated null bitmap is
        // treated as NULL rather than silently exposing raw 0.
        column_nulls[ci].assign(rc, 1);
      } else if (null_bits != nullptr) {
        for (uint16_t r = 0; r < rc; ++r) {
          if (((null_bits[r >> 3] >> (7 - (r & 7))) & 1) != 0) {
            column_nulls[ci][r] = 1;
          }
        }
      }
      state->bytes_touched += ChunkCellBytes(chunk, g, col);
    }
    if (!decodable) {
      // A non-int64 needed column (a string projection) is outside the
      // int64 kernel's reach: the group is left to the residual path.
      state->rows_unknown += rc;
      continue;
    }
    state->rows_decoded += rc;

    const uint64_t base = rg_base[g];
    // NULL string cells decode as "" inside the selection kernels; a SQL
    // comparison against NULL is UNKNOWN (row rejected), so consult the
    // varchar columns' null bitmaps alongside the masks.
    std::vector<const uint8_t*> varchar_null_bits(varchar_eval.size());
    std::vector<uint8_t> varchar_null_truncated(varchar_eval.size(), 0);
    for (size_t vi = 0; vi < varchar_eval.size(); ++vi) {
      bool truncated = false;
      varchar_null_bits[vi] =
          chunk.CellNullBits(g, varchar_eval[vi].col, &truncated);
      varchar_null_truncated[vi] = truncated ? 1 : 0;
    }
    for (uint16_t r = 0; r < rc; ++r) {
      const auto global_row = static_cast<uint32_t>(base + r);
      if (point_row.has_value() && global_row != *point_row) {
        continue;
      }
      // The key range is an ACCESS mode, not a conjunct: the zone map only
      // prunes the row groups that cannot hold a key in the range, so the
      // surviving groups still have to be filtered row by row.
      if (frag.access == AccessMode::kKeyRange && key_idx >= 0) {
        // key_idx comes from NeededIndex(needed, key_col): it is either -1 or
        // a valid index into `needed`, and both column_values and
        // column_nulls are sized to `needed`. Keep the bound explicit so a
        // malformed fragment can never turn into an out-of-bounds read.
        const auto ki = static_cast<size_t>(key_idx);
        if (ki >= column_nulls.size() || r >= column_nulls[ki].size()) {
          state->rows_unknown += 1;
          continue;
        }
        // NULL key cells decode as raw 0, but a NULL key never satisfies a
        // range: PointLookup skips NULL cells and the run/memtable paths
        // exclude the kNull-tagged key blob from the range window. Reject
        // it on the null bitmap before comparing the decoded value.
        if (column_nulls[ki][r] != 0) {
          state->rows_proved_fail += 1;
          continue;
        }
        const int64_t key_value = column_values[ki][r];
        if (frag.range_lo.has_value() && key_value < *frag.range_lo) {
          state->rows_proved_fail += 1;
          continue;
        }
        if (frag.range_hi.has_value() && *frag.range_hi < key_value) {
          state->rows_proved_fail += 1;
          continue;
        }
      }
      bool passes = true;
      // The varchar conjuncts: the mask answers them without decoding a
      // string into the fragment.
      for (size_t vi = 0; vi < varchar_masks.size(); ++vi) {
        const auto& mask = varchar_masks[vi];
        const uint64_t global = base + r;
        if (global >= mask.bits.size() * 64) {
          passes = false;
          break;
        }
        if (varchar_null_truncated[vi] != 0 ||
            (varchar_null_bits[vi] != nullptr &&
             ((varchar_null_bits[vi][r >> 3] >> (7 - (r & 7))) & 1) != 0)) {
          passes = false;
          break;
        }
        const bool marked =
            ((mask.bits[global >> 6] >> (global & 63)) & 1) != 0U;
        if (!marked) {
          passes = false;
          break;
        }
      }
      if (!passes && !state->defer_filter_for_dedup) {
        state->rows_proved_fail += 1;
        continue;
      }
      if (passes) {
        for (const Conjunct& c : eval) {
          if (c.kind == ConjunctKind::kIsNull) {
            const int ci = NeededIndex(needed, c.col);
            if (ci < 0) {
              continue;
            }
            const bool is_null = column_nulls[static_cast<size_t>(ci)][r] != 0;
            if (is_null ==
                c.negated) {  // IS NULL wants null, IS NOT NULL wants not
              passes = false;
              break;
            }
            continue;
          }
          const int ci = NeededIndex(needed, c.col);
          if (ci < 0) {
            continue;
          }
          if (column_nulls[static_cast<size_t>(ci)][r] != 0) {
            passes = false;
            break;
          }
          const int64_t value = column_values[static_cast<size_t>(ci)][r];
          bool holds = false;
          if (c.kind == ConjunctKind::kCompare) {
            holds = CompareOpHolds(c.op, value, c.int64_literal);
          } else {
            holds = InListHolds(c.in_literals, value);
          }
          if (!holds) {
            passes = false;
            break;
          }
        }
      }
      if (!passes && !state->defer_filter_for_dedup) {
        state->rows_proved_fail += 1;
        continue;
      }
      // The row's values go into the flat buffer, column after column.
      row_values.resize(needed.size());
      row_nulls.resize(needed.size());
      for (size_t ci = 0; ci < needed.size(); ++ci) {
        row_values[ci] = column_values[ci][r];
        row_nulls[ci] = column_nulls[ci][r];
      }
      SurvivingRow row;
      row.generation = generation;
      row.artifact_kind_rank = 0;
      row.artifact_index = artifact_index;
      row.row_index = global_row;
      row.passed_filter = passes;
      row.value_offset = state->AppendValues(row_values.data(),
                                             row_nulls.data(), needed.size());
      row.value_count = static_cast<uint32_t>(needed.size());
      if (key_idx >= 0 && row_nulls[static_cast<size_t>(key_idx)] == 0) {
        row.key = row_values[static_cast<size_t>(key_idx)];
        row.has_key = true;
      }
      state->rows.push_back(row);
    }
  }
}

// Scans a sorted run artifact. A run has no compressed-domain kernel: every
// row is decoded and compared, which is the DecodeScan tier.
void ScanRun(const SortedRun& run, const Schema& sc, const Fragment& frag,
             const std::vector<Conjunct>& eval,
             const std::vector<Conjunct>& varchar_eval,
             const std::vector<slot_t>& needed, uint32_t artifact_index,
             uint64_t generation, ScanState* state) {
  const slot_t key_col = sc.KeyColumnIndex();
  const int key_idx = NeededIndex(needed, key_col);
  std::vector<int64_t> row_values;  // one surviving row's values
  std::vector<uint8_t> row_nulls;   // and its NULL flags
  size_t begin = 0;
  size_t end = run.Size();
  if (frag.access == AccessMode::kKeyRange && IsInt64Column(sc, key_col)) {
    // The memcomparable encoding of an int64 is order preserving, so the
    // closed interval maps to a closed interval of the run's key space.
    const std::string lo_key =
        MemcomparableInt64KeyOf(frag.range_lo.value_or(INT64_MIN));
    begin = run.LowerBound(lo_key);
    // LowerBound returns the first entry >= lo_key; the upper bound is
    // exclusive in the run's key space, so search for hi_key + 1 when the
    // maximum is not the bound itself.
    end = (!frag.range_hi.has_value() || *frag.range_hi == INT64_MAX)
              ? run.Size()
              : run.LowerBound(MemcomparableInt64KeyOf(*frag.range_hi + 1));
  }
  if (frag.access == AccessMode::kPoint && frag.point_key.has_value()) {
    const int64_t pk = *frag.point_key;
    begin = run.LowerBound(MemcomparableInt64KeyOf(pk));
    end = pk == INT64_MAX ? run.Size()
                          : run.LowerBound(MemcomparableInt64KeyOf(pk + 1));
  }
  state->bytes_touched += run.Blob().size();
  Row decoded;
  for (size_t i = begin; i < end && i < run.Size(); ++i) {
    state->rows_in += 1;
    if (run.GetEntry(i).IsDeleted()) {
      // A tombstone hides the key group: it is not a surviving row, but it
      // still has to shadow the older layers.
      SurvivingRow row;
      row.deleted = true;
      row.generation = generation;
      row.artifact_kind_rank = 1;
      row.artifact_index = artifact_index;
      row.row_index = i;
      const std::string_view key = run.GetEntry(i).KeyView(run.Blob());
      if (MemcomparableInt64Key(key, &row.key)) {
        row.has_key = true;
      }
      state->rows.push_back(row);
      continue;
    }
    if (!run.GetEntry(i).BuildRowInto(run.Blob(), sc, &decoded)) {
      state->decode_corrupt = true;
      state->rows_unknown += 1;
      continue;
    }
    state->rows_decoded += 1;
    bool passes = true;
    // The varchar conjuncts first: they read the string cell directly.
    for (const Conjunct& c : varchar_eval) {
      if (c.col >= decoded.Count()) {
        passes = false;
        break;
      }
      const Value& v = decoded[c.col];
      if (v.IsNull()) {
        passes = false;  // NULL <op> 'x' is UNKNOWN: the row is rejected.
        break;
      }
      const std::string_view text = v.AsStringView();
      const bool hit = c.kind == ConjunctKind::kVarcharRange
                           ? VarcharRangeHolds(text, VarcharRangeLoBound(c),
                                               VarcharRangeHiBound(c))
                           : CompareOpHolds(c.op, text, c.bytes_literal);
      if (!hit) {
        passes = false;
        break;
      }
    }
    if (!passes && !state->defer_filter_for_dedup) {
      state->rows_proved_fail += 1;
      continue;
    }
    for (const Conjunct& c : eval) {
      if (!passes) {
        break;
      }
      if (c.col >= decoded.Count()) {
        passes = false;
        break;
      }
      const Value& v = decoded[c.col];
      if (c.kind == ConjunctKind::kIsNull) {
        if (v.IsNull() == c.negated) {
          passes = false;
          break;
        }
        continue;
      }
      if (!v.IsNull() && v.type == ValueType::kInt64) {
        const int64_t value = v.AsInt64();
        const bool holds = c.kind == ConjunctKind::kCompare
                               ? CompareOpHolds(c.op, value, c.int64_literal)
                               : InListHolds(c.in_literals, value);
        if (!holds) {
          passes = false;
          break;
        }
        continue;
      }
      // NULL and non-integer cells cannot satisfy an integer comparison.
      passes = false;
      break;
    }
    if (!passes && !state->defer_filter_for_dedup) {
      state->rows_proved_fail += 1;
      continue;
    }
    row_values.resize(needed.size());
    row_nulls.resize(needed.size());
    for (size_t ci = 0; ci < needed.size(); ++ci) {
      const slot_t col = needed[ci];
      if (col < decoded.Count() && decoded[col].type == ValueType::kInt64) {
        row_values[ci] = decoded[col].AsInt64();
        row_nulls[ci] = decoded[col].IsNull() ? 1 : 0;
      } else {
        row_values[ci] = 0;
        row_nulls[ci] = 1;
      }
    }
    SurvivingRow row;
    row.generation = generation;
    row.artifact_kind_rank = 1;
    row.artifact_index = artifact_index;
    row.row_index = i;
    row.passed_filter = passes;
    row.value_offset =
        state->AppendValues(row_values.data(), row_nulls.data(), needed.size());
    row.value_count = static_cast<uint32_t>(needed.size());
    if (key_idx >= 0 && std::cmp_less(key_idx, needed.size()) &&
        row_nulls[static_cast<size_t>(key_idx)] == 0) {
      row.key = row_values[static_cast<size_t>(key_idx)];
      row.has_key = true;
    }
    state->rows.push_back(row);
  }
}

// Scans a memtable snapshot artifact.
void ScanMemSnapshot(const std::vector<std::pair<std::string, RowEntry>>& rows,
                     const Schema& sc, const Fragment& frag,
                     const std::vector<Conjunct>& eval,
                     const std::vector<Conjunct>& varchar_eval,
                     const std::vector<slot_t>& needed, uint32_t artifact_index,
                     uint64_t generation, ScanState* state) {
  // `generation` is the snapshot's ArtifactRef.generation: the LSM
  // generation ResolveDuplicates compares (newest wins). Leaving the rows at
  // the default 0 made the memtable lose every key collision to older runs.
  const slot_t key_col = sc.KeyColumnIndex();
  const int key_idx = NeededIndex(needed, key_col);
  std::vector<int64_t> row_values;  // one surviving row's values
  std::vector<uint8_t> row_nulls;   // and its NULL flags
  for (size_t ri = 0; ri < rows.size(); ++ri) {
    const std::string& key = rows[ri].first;
    const RowEntry& entry = rows[ri].second;
    // MVCC visibility: entries written after the read version are invisible
    // (version 0 = unversioned = always visible).  Mirrors MemTable::
    // SnapshotShard's version filter so future writes don't leak into the
    // snapshot and tombstones don't hide still-visible older versions.
    if (entry.version != 0 && entry.version > frag.read_version) {
      continue;
    }
    if (frag.access != AccessMode::kFilterScan) {
      int64_t key_value = 0;
      if (!MemcomparableInt64Key(key, &key_value) ||
          (frag.access == AccessMode::kPoint && key_value != *frag.point_key) ||
          (frag.access == AccessMode::kKeyRange &&
           ((frag.range_lo && key_value < *frag.range_lo) ||
            (frag.range_hi && key_value > *frag.range_hi)))) {
        continue;
      }
    }
    state->rows_in += 1;
    if (entry.is_deleted) {
      SurvivingRow row;
      row.deleted = true;
      row.artifact_index = artifact_index;
      row.row_index = static_cast<uint64_t>(ri);
      row.generation = generation;
      row.entry_version = entry.version;
      row.artifact_kind_rank = 2;
      if (MemcomparableInt64Key(key, &row.key)) {
        row.has_key = true;
      }
      state->rows.push_back(row);
      continue;
    }
    const Row& decoded = entry.row;
    state->rows_decoded += 1;
    bool passes = true;
    for (const Conjunct& c : varchar_eval) {
      if (c.col >= decoded.Count()) {
        passes = false;
        break;
      }
      const Value& v = decoded[c.col];
      if (v.IsNull()) {
        passes = false;  // NULL <op> 'x' is UNKNOWN: the row is rejected.
        break;
      }
      const std::string_view text = v.AsStringView();
      const bool hit = c.kind == ConjunctKind::kVarcharRange
                           ? VarcharRangeHolds(text, VarcharRangeLoBound(c),
                                               VarcharRangeHiBound(c))
                           : CompareOpHolds(c.op, text, c.bytes_literal);
      if (!hit) {
        passes = false;
        break;
      }
    }
    if (!passes && !state->defer_filter_for_dedup) {
      state->rows_proved_fail += 1;
      continue;
    }
    for (const Conjunct& c : eval) {
      if (!passes) {
        break;
      }
      if (c.col >= decoded.Count()) {
        passes = false;
        break;
      }
      const Value& v = decoded[c.col];
      if (c.kind == ConjunctKind::kIsNull) {
        if (v.IsNull() == c.negated) {
          passes = false;
          break;
        }
        continue;
      }
      if (v.IsNull() || v.type != ValueType::kInt64) {
        passes = false;
        break;
      }
      const int64_t value = v.AsInt64();
      const bool holds = c.kind == ConjunctKind::kCompare
                             ? CompareOpHolds(c.op, value, c.int64_literal)
                             : InListHolds(c.in_literals, value);
      if (!holds) {
        passes = false;
        break;
      }
    }
    if (!passes && !state->defer_filter_for_dedup) {
      state->rows_proved_fail += 1;
      continue;
    }
    row_values.resize(needed.size());
    row_nulls.resize(needed.size());
    for (size_t ci = 0; ci < needed.size(); ++ci) {
      const slot_t col = needed[ci];
      if (col < decoded.Count() && decoded[col].type == ValueType::kInt64) {
        row_values[ci] = decoded[col].AsInt64();
        row_nulls[ci] = decoded[col].IsNull() ? 1 : 0;
      } else {
        row_values[ci] = 0;
        row_nulls[ci] = 1;
      }
    }
    SurvivingRow row;
    row.artifact_index = artifact_index;
    row.row_index = static_cast<uint64_t>(ri);
    row.generation = generation;
    row.entry_version = entry.version;
    row.artifact_kind_rank = 2;
    row.passed_filter = passes;
    row.value_offset =
        state->AppendValues(row_values.data(), row_nulls.data(), needed.size());
    row.value_count = static_cast<uint32_t>(needed.size());
    if (key_idx >= 0 && std::cmp_less(key_idx, needed.size()) &&
        row_nulls[static_cast<size_t>(key_idx)] == 0) {
      row.key = row_values[static_cast<size_t>(key_idx)];
      row.has_key = true;
    }
    state->rows.push_back(row);
  }
}

// Folds the artifacts together: the newest generation wins on a key, and a
// tombstone hides the whole key group. Returns the surviving rows.
std::vector<SurvivingRow> ResolveDuplicates(std::vector<SurvivingRow> rows,
                                            bool dedup_possible) {
  if (!dedup_possible) {
    // Without an int64 key we cannot tell which older live rows a tombstone
    // hides (callers reject the fragment in that case), but the tombstone is
    // never a surviving row in its own right.
    std::erase_if(rows, [](const SurvivingRow& r) {
      return r.deleted || !r.passed_filter;
    });
    return rows;
  }
  // The rows arrive artifact by artifact; the artifacts are not ordered by
  // generation, so pick the winner per key explicitly.
  std::unordered_map<int64_t, size_t> winner;
  std::vector<uint8_t> dropped(rows.size(), 0);
  for (size_t i = 0; i < rows.size(); ++i) {
    if (!rows[i].has_key) {
      continue;
    }
    const auto it = winner.find(rows[i].key);
    if (it == winner.end()) {
      winner.emplace(rows[i].key, i);
      continue;
    }
    const size_t prev = it->second;
    auto row_outranks = [](const SurvivingRow& a, const SurvivingRow& b) {
      if (a.generation != b.generation) {
        return a.generation > b.generation;
      }
      if (a.entry_version != b.entry_version) {
        return a.entry_version > b.entry_version;
      }
      if (a.artifact_kind_rank != b.artifact_kind_rank) {
        return a.artifact_kind_rank > b.artifact_kind_rank;
      }
      return a.deleted && !b.deleted;
    };
    if (row_outranks(rows[i], rows[prev])) {
      // A newer generation (or deterministic equal-generation tie-break:
      // higher entry_version, newer LSM tier, or tombstone over live) wins.
      dropped[prev] = 1;
      it->second = i;
    } else {
      dropped[i] = 1;
    }
  }
  std::vector<SurvivingRow> out;
  out.reserve(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    if (dropped[i] != 0) {
      continue;
    }
    if (rows[i].deleted || !rows[i].passed_filter) {
      continue;  // the tombstone or non-matching newest version hides the key
    }
    out.push_back(rows[i]);
  }
  return out;
}

// ---------------------------------------------------------------------------
// Aggregation
// ---------------------------------------------------------------------------

// The accumulator of one group (or of the whole fragment when there is no
// GROUP BY).
struct Accumulator {
  int64_t sum = 0;
  int64_t min_val = 0;
  int64_t max_val = 0;
  uint64_t count = 0;
  bool has_value = false;
  std::unordered_set<int64_t> distinct;
};

// The value and NULL lookups of a row: the needed-column INDEX of a column
// is resolved once (before the row loop) into `index_of`, and the value is
// read from the scan state's flat buffer.
struct RowReader {
  const std::vector<int64_t>* flat_values{nullptr};
  const std::vector<uint8_t>* flat_nulls{nullptr};
  // column slot -> position inside the needed-column list (-1 when the
  // column is not needed). Sized by the schema's column count.
  std::vector<int32_t> index_of;

  RowReader(const std::vector<int64_t>* values,
            const std::vector<uint8_t>* nulls, const std::vector<slot_t>* cols,
            uint32_t column_count)
      : flat_values(values), flat_nulls(nulls), index_of(column_count, -1) {
    for (size_t i = 0; i < cols->size(); ++i) {
      const slot_t col = (*cols)[i];
      if (col < column_count) {
        index_of[col] = static_cast<int32_t>(i);
      }
    }
  }

  [[nodiscard]] int IndexOf(slot_t col) const {
    return col < index_of.size() ? index_of[col] : -1;
  }

  [[nodiscard]] int64_t Value(const SurvivingRow& row, slot_t col) const {
    const int idx = IndexOf(col);
    if (idx < 0) {
      return 0;
    }
    return (*flat_values)[row.value_offset + static_cast<uint32_t>(idx)];
  }
  [[nodiscard]] bool IsNull(const SurvivingRow& row, slot_t col) const {
    const int idx = IndexOf(col);
    if (idx < 0) {
      return true;
    }
    return (*flat_nulls)[row.value_offset + static_cast<uint32_t>(idx)] != 0;
  }
};

Status AccumulateRow(const Aggregate& agg, const SurvivingRow& row,
                     const RowReader& reader, Accumulator* acc) {
  const auto value_of = [&](slot_t col) -> int64_t {
    return reader.Value(row, col);
  };
  const auto null_of = [&](slot_t col) -> bool {
    return reader.IsNull(row, col);
  };
  switch (agg.kind) {
    case AggregateKind::kCountStar:
      acc->count += 1;
      break;
    case AggregateKind::kCountCol:
      if (!null_of(agg.col)) {
        acc->count += 1;
      }
      break;
    case AggregateKind::kSum: {
      if (agg.terms.empty()) {
        if (null_of(agg.col)) {
          break;
        }
        int64_t product = 0;
        if (__builtin_mul_overflow(agg.coeff, value_of(agg.col), &product) ||
            __builtin_add_overflow(acc->sum, product, &acc->sum)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in SUM");
        }
        acc->count += 1;
        break;
      }
      // Under SQL 3-valued logic, a decomposed expression (e.g.
      // SUM(ext * (1 - disc)) -> {+1, ext} + {-1, ext, disc}) evaluates to
      // NULL as a whole whenever ANY referenced column in ANY term is NULL,
      // contributing nothing and not incrementing count.
      bool any_null = false;
      for (const AggTerm& term : agg.terms) {
        if (std::ranges::any_of(term.cols, null_of)) {
          any_null = true;
          break;
        }
      }
      if (any_null) {
        break;
      }
      int64_t row_sum = 0;
      for (const AggTerm& term : agg.terms) {
        int64_t product = term.coeff;
        for (slot_t col : term.cols) {
          if (__builtin_mul_overflow(product, value_of(col), &product)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow in SUM");
          }
        }
        if (__builtin_add_overflow(row_sum, product, &row_sum)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in SUM");
        }
      }
      if (__builtin_add_overflow(acc->sum, row_sum, &acc->sum)) {
        return StatusError(StatusCode::kIsInfinity, "integer overflow in SUM");
      }
      acc->count += 1;
      break;
    }
    case AggregateKind::kMin:
      if (null_of(agg.col)) {
        break;
      }
      if (!acc->has_value || value_of(agg.col) < acc->min_val) {
        acc->min_val = value_of(agg.col);
      }
      acc->has_value = true;
      acc->count += 1;
      break;
    case AggregateKind::kMax:
      if (null_of(agg.col)) {
        break;
      }
      if (!acc->has_value || value_of(agg.col) > acc->max_val) {
        acc->max_val = value_of(agg.col);
      }
      acc->has_value = true;
      acc->count += 1;
      break;
    case AggregateKind::kApproxCountDistinct:
      if (!null_of(agg.col)) {
        acc->distinct.insert(value_of(agg.col));
        acc->count = acc->distinct.size();
      }
      break;
    case AggregateKind::kNone:
      break;
  }
  return Status::kSuccess;
}

// The group key of a row: the values of the GROUP BY columns.
std::vector<int64_t> GroupKeyOf(const SurvivingRow& row,
                                const std::vector<slot_t>& group_cols,
                                const RowReader& reader) {
  std::vector<int64_t> key;
  key.reserve(group_cols.size());
  for (slot_t col : group_cols) {
    key.push_back(reader.Value(row, col));
  }
  return key;
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

// Returns kSuccess when the fragment is well formed, kNotImplemented when a
// part of it is outside the IR's contract (the executor then leaves it to
// the residual path), and kCorruption when the fragment is malformed.
Status ValidateFragment(const Schema& sc, const Fragment& frag) {
  // The current fragment IR carries signed literals/keys and its kernels
  // compare signed cells. UINT64 has a different memcomparable tag and order;
  // decline the pushdown until that domain can be represented end to end.
  for (size_t column = 0; column < sc.ColumnCount(); ++column) {
    if (sc.GetColumn(column).IsUnsigned()) {
      return Status::kNotImplemented;
    }
  }

  if (frag.top_k.has_value() && frag.limit_rows.has_value()) {
    return Status::kCorruption;  // the IR forbids both at once
  }
  if (frag.access == AccessMode::kPoint && !frag.point_key.has_value()) {
    return Status::kCorruption;
  }
  if (frag.access == AccessMode::kKeyRange) {
    if (frag.range_lo.has_value() && frag.range_hi.has_value() &&
        *frag.range_lo > *frag.range_hi) {
      return Status::kCorruption;
    }
  }
  for (const Conjunct& c : frag.conjuncts) {
    if (c.col >= sc.ColumnCount()) {
      return Status::kCorruption;
    }
    if (c.kind == ConjunctKind::kIn && c.in_literals.empty()) {
      return Status::kCorruption;
    }
  }
  // Projection and GROUP BY read through the int64 row decoder only
  // (NeededColumns skips other types and RowReader then reports 0/NULL),
  // so a VARCHAR/DOUBLE column here would fold every key to 0 / project 0
  // under coverage=kFull. Decline instead of answering wrongly.
  for (slot_t c : frag.projection) {
    if (c >= sc.ColumnCount()) {
      return Status::kCorruption;
    }
    if (!IsInt64Column(sc, c)) {
      return Status::kNotImplemented;
    }
  }
  for (slot_t c : frag.group_cols) {
    if (c >= sc.ColumnCount()) {
      return Status::kCorruption;
    }
    if (!IsInt64Column(sc, c)) {
      return Status::kNotImplemented;
    }
  }
  if (frag.top_k.has_value()) {
    if (frag.top_k->col >= sc.ColumnCount()) {
      return Status::kCorruption;
    }
    if (!IsInt64Column(sc, frag.top_k->col)) {
      return Status::kNotImplemented;
    }
  }
  if (frag.access != AccessMode::kFilterScan &&
      !IsInt64Column(sc, sc.KeyColumnIndex())) {
    return Status::kNotImplemented;
  }
  if (const auto* aggregate = ActiveAggregate(frag)) {
    const Aggregate& agg = *aggregate;
    // kSum reads agg.col only in its single-column form (terms empty); the
    // monomial columns of the terms form are checked below.
    const bool reads_col =
        agg.kind == AggregateKind::kCountCol ||
        agg.kind == AggregateKind::kMin || agg.kind == AggregateKind::kMax ||
        agg.kind == AggregateKind::kApproxCountDistinct ||
        (agg.kind == AggregateKind::kSum && agg.terms.empty());
    if (reads_col && agg.col >= sc.ColumnCount()) {
      return Status::kCorruption;
    }
    if (reads_col && !IsInt64Column(sc, agg.col)) {
      return Status::kNotImplemented;
    }
    for (const AggTerm& t : agg.terms) {
      for (slot_t c : t.cols) {
        if (c >= sc.ColumnCount()) {
          return Status::kCorruption;
        }
        if (!IsInt64Column(sc, c)) {
          return Status::kNotImplemented;
        }
      }
    }
  }
  return Status::kSuccess;
}

// The aggregate kinds this runtime can push down.
bool AggregateSupported(const Capabilities& caps, const Aggregate& agg) {
  switch (agg.kind) {
    case AggregateKind::kNone:
      return true;
    case AggregateKind::kCountStar:
      return caps.agg_count_star;
    case AggregateKind::kCountCol:
      return caps.agg_count_col;
    case AggregateKind::kSum:
      return caps.agg_sum;
    case AggregateKind::kMin:
      return caps.agg_min;
    case AggregateKind::kMax:
      return caps.agg_max;
    case AggregateKind::kApproxCountDistinct:
      return caps.agg_approx_count_distinct;
  }
  return false;
}

// The output shape a fragment produces.
OutputKind OutputKindOf(const Fragment& frag) {
  if (frag.top_k.has_value()) {
    return OutputKind::kTopK;
  }
  if (!frag.group_cols.empty()) {
    return OutputKind::kGroups;
  }
  if (ActiveAggregate(frag) != nullptr) {
    return OutputKind::kScalar;
  }
  if (!frag.projection.empty()) {
    return OutputKind::kProjectedBatch;
  }
  return OutputKind::kSelection;
}

// Validates composite-artifact and MVCC-snapshot invariants shared by
// Estimate(), Execute(), and MaterializeKeyValue().
// 1. PaxChunk does not store tombstones (BuildFromSortedRun skips deleted
//    entries), so a chunk at a strictly newer generation than another visible
//    artifact could silently resurrect rows deleted before chunk creation.
// 2. MemTable::Snapshot() collapses older_versions per key; if a kMemSnapshot
//    contains any entry with version > frag.read_version, it was not bounded
//    to frag.read_version and may already have discarded visible older
//    versions.
Status ValidateArtifacts(const ArtifactSet& artifacts, const Fragment& frag) {
  size_t visible_count = 0;
  uint64_t min_visible_gen = UINT64_MAX;
  bool has_chunk = false;
  uint64_t max_chunk_gen = 0;
  for (const ArtifactRef& a : artifacts) {
    const bool present =
        (a.kind == ArtifactRef::Kind::kChunk && a.chunk != nullptr) ||
        (a.kind == ArtifactRef::Kind::kRun && a.run != nullptr) ||
        (a.kind == ArtifactRef::Kind::kMemSnapshot && a.mem_rows != nullptr);
    if (!present || a.generation > frag.read_version) {
      continue;
    }
    ++visible_count;
    min_visible_gen = std::min(min_visible_gen, a.generation);
    if (a.kind == ArtifactRef::Kind::kChunk) {
      has_chunk = true;
      max_chunk_gen = std::max(max_chunk_gen, a.generation);
    } else if (a.kind == ArtifactRef::Kind::kMemSnapshot &&
               frag.read_version != UINT64_MAX) {
      for (const auto& kv : *a.mem_rows) {
        if (kv.second.version != 0 && kv.second.version > frag.read_version) {
          return StatusError(
              StatusCode::kNotImplemented,
              "kMemSnapshot contains entries newer than read_version; pass "
              "MemTable::Snapshot(read_version)");
        }
      }
    }
  }
  if (visible_count > 1 && has_chunk && max_chunk_gen > min_visible_gen) {
    return StatusError(
        StatusCode::kNotImplemented,
        "composite fragment cannot shadow older artifacts with a "
        "tombstone-free PaxChunk");
  }
  return Status::kSuccess;
}

// Scans every artifact into the scan state. The MVCC bound and the access
// mode are applied here; the filter and the LSM resolution follow.
void ScanArtifacts(const ArtifactSet& artifacts, const Fragment& frag,
                   const Schema& sc, const std::vector<Conjunct>& eval,
                   const std::vector<Conjunct>& varchar_eval,
                   const std::vector<slot_t>& needed, ScanState* state) {
  for (size_t ai = 0; ai < artifacts.size(); ++ai) {
    const ArtifactRef& a = artifacts[ai];
    if (a.generation > frag.read_version) {
      continue;  // MVCC bound
    }
    const auto artifact_index = static_cast<uint32_t>(ai);
    const Schema& art_sc = (a.schema != nullptr) ? *a.schema : sc;
    if (a.kind == ArtifactRef::Kind::kChunk && a.chunk != nullptr) {
      ScanChunk(*a.chunk, art_sc, frag, eval, varchar_eval, needed,
                artifact_index, a.generation, state);
    } else if (a.kind == ArtifactRef::Kind::kRun && a.run != nullptr) {
      ScanRun(*a.run, art_sc, frag, eval, varchar_eval, needed, artifact_index,
              a.generation, state);
    } else if (a.kind == ArtifactRef::Kind::kMemSnapshot &&
               a.mem_rows != nullptr) {
      ScanMemSnapshot(*a.mem_rows, art_sc, frag, eval, varchar_eval, needed,
                      artifact_index, a.generation, state);
    }
  }
}

}  // namespace

// ---------------------------------------------------------------------------
// The public entry points
// ---------------------------------------------------------------------------

Capabilities GetCapabilities(Runtime runtime) {
  Capabilities caps;
  caps.runtime = runtime;
  // The native library and the WASM module expose the same IR; the WASM
  // module's kernel coverage is narrower, so
  // the bits that depend on a WASM kernel are off for the WASM runtime.
  // The v1 IR's int64 predicates, aggregates and the single-column GROUP BY
  // all have a native kernel and are shared by both runtimes.
  caps.predicates_compare = true;
  caps.predicates_in = true;
  caps.predicates_is_null = true;
  // The varchar family needs the SELECTION kernels (the row ids, not just
  // the count). The native side has them; the WASM module has the COUNT
  // kernels only, so a varchar conjunct is residual there until the
  // selection export lands.
  caps.predicates_varchar = runtime == Runtime::kNative;
  caps.agg_count_star = true;
  caps.agg_count_col = true;
  caps.agg_sum = true;
  caps.agg_min = true;
  caps.agg_max = true;
  caps.agg_approx_count_distinct = runtime == Runtime::kNative;
  caps.group_by_single_column = true;
  caps.group_by_multi_column = true;
  caps.order_limit_single_column = true;
  caps.artifacts_chunk = true;
  caps.artifacts_run = true;
  caps.artifacts_memtable = true;
  return caps;
}

double Calibrate(Runtime runtime) {
  // The calibration is a fixed PLAIN microbenchmark: compare one int64
  // against one literal, N times. The result is the nanoseconds per cpu_unit
  // of THIS runtime, so the optimizer can compare a native fragment with a
  // WASM one in the same unit.
  static constexpr std::array<double, 2> kMeasured = {
      1.0,  // native (placeholder until the benchmark is wired)
      1.0,  // wasm
  };
  const size_t idx = runtime == Runtime::kNative ? 0 : 1;
  volatile uint64_t sink = 0;
  const auto start = std::chrono::steady_clock::now();
  std::array<int64_t, 1024> values{};
  for (size_t i = 0; i < values.size(); ++i) {
    values[i] = static_cast<int64_t>(i);
  }
  constexpr int kRounds = 20000;
  for (int r = 0; r < kRounds; ++r) {
    for (long value : values) {
      sink += static_cast<uint64_t>(value < 512);
    }
  }
  const auto end = std::chrono::steady_clock::now();
  const double elapsed_ns =
      std::chrono::duration<double, std::nano>(end - start).count();
  const double comparisons = static_cast<double>(kRounds) * 1024.0;
  if (comparisons <= 0) {
    return 1.0;
  }
  const double ns_per_comparison = elapsed_ns / comparisons;
  (void)sink;
  if (ns_per_comparison <= 0) {
    return 1.0;
  }
  // kMeasured holds the reference ns/cpu_unit of the runtime's reference
  // machine; the measured value is normalized onto it so the ratio is
  // stable across machines.
  return ns_per_comparison / kMeasured[idx];
}

std::vector<ConjunctQuote> Quote(Runtime runtime, const ArtifactSet& artifacts,
                                 const std::vector<Conjunct>& conjuncts) {
  std::vector<ConjunctQuote> quotes;
  quotes.reserve(conjuncts.size());
  const Schema* schema = nullptr;
  for (const ArtifactRef& a : artifacts) {
    if (a.schema != nullptr) {
      schema = a.schema;
      break;
    }
  }
  for (size_t i = 0; i < conjuncts.size(); ++i) {
    const Conjunct& c = conjuncts[i];
    ConjunctQuote q;
    q.index = i;
    q.klass = QuoteClass::kUnsupported;
    if (schema != nullptr && ConjunctSupported(runtime, *schema, c)) {
      // The classification walks the artifacts' footers: the cheapest
      // kernel that can answer the conjunct wins.
      bool is_index = false;
      bool is_metadata = false;
      bool is_compressed = false;
      double rows = 0;
      double bytes = 0;
      double per_row = 1.0;
      for (const ArtifactRef& a : artifacts) {
        if (a.kind != ArtifactRef::Kind::kChunk || a.chunk == nullptr) {
          // A run or a memtable snapshot has no index and no footer
          // statistics: it is always a DecodeScan.
          continue;
        }
        const PaxChunk& chunk = *a.chunk;
        const PaxChunk::Footer& footer = chunk.GetFooter();
        const slot_t key_col = schema->KeyColumnIndex();
        if (c.kind == ConjunctKind::kCompare && c.op == CompareOp::kEq &&
            c.col == key_col && footer.hash_idx_present) {
          is_index = true;
        }
        if (c.kind == ConjunctKind::kCompare && c.op == CompareOp::kEq &&
            FindInvertedCell(footer, 0, c.col) != nullptr) {
          is_index = true;
        }
        // A metadata answer: the extended statistics know the integer column's
        // minimum and maximum (strictly non-overlapping bounds can skip 100%).
        if (footer.ext_stats_present && c.kind == ConjunctKind::kCompare &&
            c.literal_kind == LiteralKind::kInt64) {
          if (c.col < footer.col_mins.size() &&
              c.col < footer.col_maxs.size()) {
            const int64_t mn = footer.col_mins[c.col];
            const int64_t mx = footer.col_maxs[c.col];
            if ((c.op == CompareOp::kLt && c.int64_literal <= mn) ||
                (c.op == CompareOp::kLe && c.int64_literal < mn) ||
                (c.op == CompareOp::kGt && c.int64_literal >= mx) ||
                (c.op == CompareOp::kGe && c.int64_literal > mx)) {
              is_metadata = true;
            }
          }
        }
        const uint32_t groups = footer.row_group_count;
        for (uint32_t g = 0; g < groups; ++g) {
          if (g >= footer.row_counts.size()) {
            break;
          }
          const uint16_t rc = footer.row_counts[g];
          if (rc == 0) {
            continue;
          }
          rows += rc;
          const size_t idx =
              (static_cast<size_t>(g) * footer.column_count) + c.col;
          if (idx < footer.encodings.size()) {
            const auto scheme =
                static_cast<PaxChunk::Scheme>(footer.encodings[idx]);
            if (SchemeHasCompressedDomainKernel(scheme)) {
              is_compressed = true;
            }
            per_row = std::min(per_row, PaxChunk::SchemeDecodeCost(scheme));
          }
          bytes += static_cast<double>(ChunkCellBytes(chunk, g, c.col));
        }
      }
      if (is_index) {
        q.klass = QuoteClass::kIndex;
        q.cpu_units_if_first = 4.0;
        q.bytes_if_first = 0.0;
        q.rg_skip_fraction = 1.0;
      } else if (is_metadata) {
        q.klass = QuoteClass::kMetadata;
        q.cpu_units_if_first = 2.0;
        q.bytes_if_first = 0.0;
        q.rg_skip_fraction = 1.0;
      } else if (is_compressed) {
        q.klass = QuoteClass::kCompressedScan;
        q.cpu_units_if_first = rows * per_row;
        q.bytes_if_first = bytes;
        q.rg_skip_fraction = 0.0;
      } else {
        q.klass = QuoteClass::kDecodeScan;
        q.cpu_units_if_first = rows * per_row;
        q.bytes_if_first = bytes;
        q.rg_skip_fraction = 0.0;
      }
    }
    quotes.push_back(q);
  }
  (void)runtime;
  return quotes;
}

CostReport Estimate(Runtime runtime, const ArtifactSet& artifacts,
                    const Fragment& fragment) {
  CostReport report;
  const Capabilities caps = GetCapabilities(runtime);
  report.output_kind = OutputKindOf(fragment);
  if (artifacts.empty()) {
    report.coverage = Coverage::kNone;
    return report;
  }
  // The classifier needs the schema, which the artifact set carries through
  // its per-artifact schema pointer. When the artifacts disagree, the
  // first schema wins (the caller is expected to pass a consistent set).
  const Schema* schema = nullptr;
  for (const ArtifactRef& a : artifacts) {
    if (a.schema != nullptr) {
      schema = a.schema;
      break;
    }
  }
  if (schema == nullptr) {
    // No schema: the estimate cannot classify the conjuncts, so it reports
    // the safe answer (nothing is pushed down).
    report.coverage = Coverage::kNone;
    return report;
  }
  const Schema& sc = *schema;
  // This is the shared gate with Execute(): ValidateFragment rejects the
  // fragments the int64 kernels cannot run (e.g. SUM/COUNT_COL over a
  // non-int64 column), and a rejected fragment must keep coverage kNone
  // instead of being priced as a full-coverage scan with limit_rows applied.
  if (ValidateFragment(sc, fragment) != Status::kSuccess ||
      ValidateArtifacts(artifacts, fragment) != Status::kSuccess) {
    report.coverage = Coverage::kNone;
    return report;
  }
  const std::vector<slot_t> needed = NeededColumns(sc, fragment);
  std::vector<size_t> residual;
  for (size_t i = 0; i < fragment.conjuncts.size(); ++i) {
    if (!ConjunctSupported(runtime, sc, fragment.conjuncts[i])) {
      residual.push_back(i);
    }
  }
  report.residual_conjuncts = residual;
  const Aggregate* aggregate = ActiveAggregate(fragment);
  const bool aggregate_pushed =
      aggregate == nullptr || AggregateSupported(caps, *aggregate);
  const bool group_pushed =
      fragment.group_cols.empty() ||
      (fragment.group_cols.size() == 1 ? caps.group_by_single_column
                                       : caps.group_by_multi_column);
  const bool order_limit_pushed =
      !fragment.top_k.has_value() || caps.order_limit_single_column;
  const bool has_terminal_op =
      aggregate != nullptr || !fragment.group_cols.empty() ||
      fragment.top_k.has_value() || fragment.limit_rows.has_value();
  if (!aggregate_pushed || !group_pushed || !order_limit_pushed ||
      (!residual.empty() && has_terminal_op)) {
    report.coverage = Coverage::kNone;
    return report;
  }

  const std::vector<Conjunct> eval = [&] {
    std::vector<Conjunct> out;
    for (size_t i = 0; i < fragment.conjuncts.size(); ++i) {
      if (std::find(residual.begin(), residual.end(), i) == residual.end()) {
        out.push_back(fragment.conjuncts[i]);
      }
    }
    return out;
  }();

  const bool defer_filter_for_dedup =
      IsInt64Column(sc, sc.KeyColumnIndex()) && artifacts.size() > 1;
  bool any_artifact = false;
  for (const ArtifactRef& a : artifacts) {
    // The same MVCC bound and presence gates ScanArtifacts applies: an
    // artifact newer than the read version or missing its payload is not
    // part of the effective set.
    const bool present =
        (a.kind == ArtifactRef::Kind::kChunk && a.chunk != nullptr) ||
        (a.kind == ArtifactRef::Kind::kRun && a.run != nullptr) ||
        (a.kind == ArtifactRef::Kind::kMemSnapshot && a.mem_rows != nullptr);
    if (!present || a.generation > fragment.read_version) {
      continue;
    }
    if (fragment.access == AccessMode::kPoint) {
      // A point probe resolves to the key's row group only (chunk
      // PointLookup, run LowerBound window, memtable key equality), so
      // Execute prices about one row per artifact. Degenerate the estimate
      // to that shape instead of pricing the whole-window scan.
      any_artifact = true;
      report.rows_in += 1;
      report.rows_unknown += 1;
      report.cpu_units += 4.0;  // index probe + one row compare
      continue;
    }
    if (a.kind == ArtifactRef::Kind::kChunk && a.chunk != nullptr) {
      any_artifact = true;
      const PaxChunk& chunk = *a.chunk;
      const PaxChunk::Footer& footer = chunk.GetFooter();
      const uint32_t groups = footer.row_group_count;
      for (uint32_t g = 0; g < groups; ++g) {
        if (g >= footer.row_counts.size()) {
          break;
        }
        const uint16_t rc = footer.row_counts[g];
        if (rc == 0) {
          continue;
        }
        if (fragment.access == AccessMode::kKeyRange) {
          int64_t klo = 0;
          int64_t khi = 0;
          if (ChunkKeyRange(chunk, g, &klo, &khi)) {
            if (fragment.range_lo.has_value() && khi < *fragment.range_lo) {
              continue;
            }
            if (fragment.range_hi.has_value() && *fragment.range_hi < klo) {
              continue;
            }
          }
        }
        report.rows_in += rc;
        bool group_empty = false;
        if (!defer_filter_for_dedup) {
          for (const Conjunct& c : eval) {
            if (c.kind == ConjunctKind::kIsNull) {
              continue;
            }
            if (!IsInt64Column(sc, c.col)) {
              continue;
            }
            if (ChunkConjunctProvesEmpty(chunk, g, c.col, c)) {
              group_empty = true;
              break;
            }
          }
        }
        if (group_empty) {
          report.rows_proved_fail += rc;
          continue;
        }
        report.rows_unknown += rc;
        for (slot_t col : needed) {
          report.bytes_touched += ChunkCellBytes(chunk, g, col);
        }
        // The CPU model: one unit per row compared, scaled by the scheme's
        // expansion cost, plus a fixed per-group dispatch cost.
        double per_row = 1.0;
        // Charge the decoder cost of the columns actually needed by the
        // predicate/projection, not always column 0's scheme (as Quote above
        // already does).
        for (slot_t col : needed) {
          const size_t idx =
              (static_cast<size_t>(g) * footer.column_count) + col;
          if (idx < footer.encodings.size()) {
            per_row += PaxChunk::SchemeDecodeCost(static_cast<PaxChunk::Scheme>(
                           footer.encodings[idx])) -
                       1.0;
          }
        }
        // NOLINTNEXTLINE(readability-use-std-min-max) explicit comparison
        if (per_row < 1.0) {
          per_row = 1.0;
        }
        report.cpu_units += static_cast<double>(rc) * per_row *
                            static_cast<double>(eval.size());
        report.cpu_units += 8.0;  // per-group dispatch
      }
    } else if (a.kind == ArtifactRef::Kind::kRun && a.run != nullptr) {
      any_artifact = true;
      report.rows_in += a.run->Size();
      report.rows_unknown += a.run->Size();
      report.bytes_touched += a.run->Blob().size();
      report.cpu_units +=
          static_cast<double>(a.run->Size()) * static_cast<double>(eval.size());
    } else if (a.kind == ArtifactRef::Kind::kMemSnapshot &&
               a.mem_rows != nullptr) {
      any_artifact = true;
      // ScanMemSnapshot applies the same per-entry MVCC bound: entries
      // written after the read version are invisible to the scan.
      uint64_t visible = 0;
      for (const auto& entry : *a.mem_rows) {
        if (entry.second.version == 0 ||
            entry.second.version <= fragment.read_version) {
          ++visible;
        }
      }
      report.rows_in += visible;
      report.rows_unknown += visible;
      report.cpu_units +=
          static_cast<double>(visible) * static_cast<double>(eval.size());
    }
  }
  if (!any_artifact) {
    // Every artifact was filtered out (generation bound or missing payload):
    // the effective artifact set is empty -- the same answer the
    // artifacts.empty() early return gives.
    report.coverage = Coverage::kNone;
    return report;
  }
  if (fragment.conjuncts.empty()) {
    // No conjuncts: every in-range row passes the (empty) filter trivially.
    // Zone-map pruning already moved the proved-fail rows out, and with an
    // empty eval set no group can be proved empty, so rows_proved_fail is 0
    // here and the survivors are proved pass rather than unknown.
    report.rows_proved_pass = report.rows_in;
    report.rows_unknown = 0;
  }
  if (!IsInt64Column(sc, sc.KeyColumnIndex()) && artifacts.size() > 1) {
    report.coverage = Coverage::kNone;
    report.duplicate_elimination = DuplicateElimination::kNotAccounted;
    return report;
  }
  if (residual.empty()) {
    report.coverage = Coverage::kFull;
    // Execute folds duplicates only when the key column decodes as int64
    // (ScanState::key_dedup_possible); mirror that gate here.
    report.duplicate_elimination = IsInt64Column(sc, sc.KeyColumnIndex())
                                       ? DuplicateElimination::kApplied
                                       : DuplicateElimination::kNotAccounted;
  } else {
    report.coverage = Coverage::kPartial;
    report.duplicate_elimination = DuplicateElimination::kNotAccounted;
  }
  // Rows reaching the output are bounded by surviving input rows, then shaped
  // by the fragment's OutputKind to match Execute's output width:
  // - kScalar always emits 1 aggregate row (regardless of input count or
  //   limit_rows).
  // - kTopK caps surviving rows at top_k->k.
  // - kGroups emits at most one group per surviving row, capped by limit_rows
  //   (an upper bound since exact group cardinality is not estimated here).
  // - kSelection / kProjectedBatch emit surviving rows, capped by limit_rows.
  const uint64_t surviving_rows = report.rows_proved_pass + report.rows_unknown;
  switch (report.output_kind) {
    case OutputKind::kScalar:
      report.output_rows = 1;
      break;
    case OutputKind::kTopK:
      report.output_rows =
          std::min(surviving_rows, static_cast<uint64_t>(fragment.top_k->k));
      break;
    case OutputKind::kGroups:
    case OutputKind::kProjectedBatch:
    case OutputKind::kRowBatch:
    case OutputKind::kSelection:
      report.output_rows = surviving_rows;
      if (fragment.limit_rows.has_value() &&
          report.output_rows > *fragment.limit_rows) {
        report.output_rows = *fragment.limit_rows;
      }
      break;
  }
  report.cardinality = Cardinality::kNotAccounted;
  report.output_bytes = report.output_rows * 8;
  (void)caps;
  return report;
}

StatusOr<ExecResult> Execute(Runtime runtime, const ArtifactSet& artifacts,
                             const Fragment& fragment, const Schema& schema) {
  ExecResult result;
  const Status valid = ValidateFragment(schema, fragment);
  if (valid != Status::kSuccess) {
    result.status = valid;
    result.rejected = true;
    result.coverage = Coverage::kNone;
    return result;
  }
  const Status art_valid = ValidateArtifacts(artifacts, fragment);
  if (art_valid != Status::kSuccess) {
    result.status = art_valid;
    result.rejected = true;
    result.coverage = Coverage::kNone;
    return result;
  }
  const Capabilities caps = GetCapabilities(runtime);
  result.output_kind = OutputKindOf(fragment);

  // Split the conjuncts into the ones the storage evaluates and the ones
  // that stay residual.
  std::vector<size_t> residual;
  std::vector<Conjunct> eval;
  std::vector<Conjunct> varchar_eval;
  for (size_t i = 0; i < fragment.conjuncts.size(); ++i) {
    const Conjunct& c = fragment.conjuncts[i];
    if (!ConjunctSupported(runtime, schema, c)) {
      residual.push_back(i);
      continue;
    }
    // The varchar conjuncts are answered by the chunk's selection kernels
    // (or by the decoded row on the run/memtable paths); the numeric ones
    // by the per-row-group decode.
    const bool is_varchar = c.kind == ConjunctKind::kVarcharRange ||
                            (c.kind == ConjunctKind::kCompare &&
                             c.literal_kind == LiteralKind::kBytes);
    if (is_varchar) {
      varchar_eval.push_back(c);
    } else {
      eval.push_back(c);
    }
  }
  result.residual_conjuncts = residual;

  // The aggregate, group-by, and top-k capabilities must be pushable, and
  // terminal operators cannot execute over un-evaluated residual conjuncts.
  const Aggregate* aggregate = ActiveAggregate(fragment);
  const bool aggregate_pushed =
      aggregate == nullptr || AggregateSupported(caps, *aggregate);
  const bool group_pushed =
      fragment.group_cols.empty() ||
      (fragment.group_cols.size() == 1 ? caps.group_by_single_column
                                       : caps.group_by_multi_column);
  const bool order_limit_pushed =
      !fragment.top_k.has_value() || caps.order_limit_single_column;
  const bool has_terminal_op =
      aggregate != nullptr || !fragment.group_cols.empty() ||
      fragment.top_k.has_value() || fragment.limit_rows.has_value();
  if (!aggregate_pushed || !group_pushed || !order_limit_pushed ||
      (!residual.empty() && has_terminal_op)) {
    result.rejected = true;
    result.coverage = Coverage::kNone;
    result.status = StatusError(
        StatusCode::kNotImplemented,
        "fragment operator unsupported or paired with residual conjuncts");
    return result;
  }

  auto chunk_col_has_null = [](const PaxChunk& chunk, slot_t col) -> bool {
    const PaxChunk::Footer& f = chunk.GetFooter();
    for (uint32_t g = 0; g < f.row_group_count; ++g) {
      bool truncated = false;
      const uint8_t* bits = chunk.CellNullBits(g, col, &truncated);
      if (truncated) {
        return true;
      }
      if (bits != nullptr && g < f.row_counts.size()) {
        const size_t bytes = (static_cast<size_t>(f.row_counts[g]) + 7U) / 8U;
        for (size_t i = 0; i < bytes; ++i) {
          if (bits[i] != 0) {
            return true;
          }
        }
      }
    }
    return false;
  };

  // The Top-K fast path: a single chunk, no filter, no aggregate and no
  // group by.
  if (fragment.top_k.has_value() && fragment.conjuncts.empty() &&
      fragment.access == AccessMode::kFilterScan && aggregate == nullptr &&
      fragment.group_cols.empty() && artifacts.size() == 1 &&
      artifacts[0].kind == ArtifactRef::Kind::kChunk &&
      artifacts[0].chunk != nullptr &&
      artifacts[0].generation <= fragment.read_version) {
    const TopKSpec& spec = *fragment.top_k;
    if (chunk_col_has_null(*artifacts[0].chunk, spec.col)) {
      result.rejected = true;
      result.coverage = Coverage::kNone;
      result.status = StatusError(
          StatusCode::kNotImplemented,
          "TopK fragment output cannot represent NULL ordering key");
      return result;
    }
    const Schema& art_sc =
        (artifacts[0].schema != nullptr) ? *artifacts[0].schema : schema;
    bool topk_ok = true;
    const std::vector<TopKEntry> entries =
        TopKColumn(*artifacts[0].chunk, spec.col, spec.k, spec.descending,
                   &art_sc, nullptr, &topk_ok);
    if (!topk_ok) {
      result.rejected = true;
      result.coverage = Coverage::kNone;
      result.status =
          StatusError(StatusCode::kCorruption,
                      "TopK fragment encountered corrupt column data");
      return result;
    }
    result.top_k = entries;
    result.output_rows = entries.size();
    result.coverage = Coverage::kFull;
    return result;
  }

  // The single-chunk GROUP BY fast path: runs before ScanArtifacts so it
  // avoids decoding the full chunk first.
  if (!fragment.group_cols.empty() && group_pushed &&
      !fragment.top_k.has_value() && fragment.conjuncts.empty() &&
      fragment.access == AccessMode::kFilterScan && artifacts.size() == 1 &&
      artifacts[0].kind == ArtifactRef::Kind::kChunk &&
      artifacts[0].chunk != nullptr &&
      artifacts[0].generation <= fragment.read_version &&
      aggregate != nullptr && aggregate->kind == AggregateKind::kSum &&
      aggregate->coeff == 1 && aggregate->terms.empty()) {
    for (slot_t gcol : fragment.group_cols) {
      if (chunk_col_has_null(*artifacts[0].chunk, gcol)) {
        result.rejected = true;
        result.coverage = Coverage::kNone;
        result.status = StatusError(
            StatusCode::kNotImplemented,
            "GROUP BY fragment output cannot represent NULL group keys");
        return result;
      }
    }
    const Schema& art_sc =
        (artifacts[0].schema != nullptr) ? *artifacts[0].schema : schema;
    ASSIGN_OR_RETURN(std::vector<GroupByEntryN>, entries,
                     GroupBySumColumns(*artifacts[0].chunk, fragment.group_cols,
                                       aggregate->col, &art_sc));
    for (const GroupByEntryN& e : entries) {
      GroupOutput out;
      out.key = e.key;
      out.sum = e.sum;
      out.count = e.count;
      result.groups.push_back(std::move(out));
    }
    if (fragment.limit_rows.has_value() &&
        result.groups.size() > *fragment.limit_rows) {
      result.groups.resize(*fragment.limit_rows);
    }
    result.output_rows = result.groups.size();
    result.scalar_count = result.groups.size();
    result.rows_proved_pass = artifacts[0].chunk->TotalRowCount();
    result.coverage = Coverage::kFull;
    return result;
  }

  const std::vector<slot_t> needed = NeededColumns(schema, fragment);
  ScanState state;
  state.key_dedup_possible = IsInt64Column(schema, schema.KeyColumnIndex());
  state.defer_filter_for_dedup =
      state.key_dedup_possible && artifacts.size() > 1;
  ScanArtifacts(artifacts, fragment, schema, eval, varchar_eval, needed,
                &state);
  if (state.decode_corrupt) {
    result.rejected = true;
    result.coverage = Coverage::kNone;
    result.status = StatusError(StatusCode::kCorruption,
                                "fragment scan encountered corrupt row data");
    return result;
  }
  // Without an int64 key, ResolveDuplicates cannot match updated versions or
  // tombstones across multiple artifacts. Serving both versions as a proved
  // full-coverage result would double-count updated rows; reject instead.
  if (!state.key_dedup_possible && artifacts.size() > 1) {
    result.rejected = true;
    result.coverage = Coverage::kNone;
    result.status = StatusError(
        StatusCode::kNotImplemented,
        "fragment multi-artifact deduplication requires an int64 key column");
    return result;
  }
  // A keyless row (NULL int64 key) also cannot participate in cross-artifact
  // duplicate resolution.
  if (state.key_dedup_possible && artifacts.size() > 1 &&
      std::any_of(state.rows.begin(), state.rows.end(),
                  [](const SurvivingRow& r) { return !r.has_key; })) {
    result.rejected = true;
    result.coverage = Coverage::kNone;
    result.status = StatusError(
        StatusCode::kNotImplemented,
        "fragment multi-artifact deduplication cannot resolve keyless rows");
    return result;
  }
  // A tombstone hides its whole key group. Without an int64 key the scan
  // state carries no comparable key for those rows, so we cannot know which
  // older live rows it shadows. Serving them (or the tombstone itself) as a
  // proved full-coverage result would count deleted rows as live; reject the
  // fragment so the executor runs the whole thing on the residual path.
  if (!state.key_dedup_possible &&
      std::any_of(state.rows.begin(), state.rows.end(),
                  [](const SurvivingRow& r) { return r.deleted; })) {
    result.rejected = true;
    result.coverage = Coverage::kNone;
    result.status = StatusError(
        StatusCode::kNotImplemented,
        "fragment tombstone resolution requires an int64 key column");
    return result;
  }

  // The LSM resolution: the newest generation wins, a tombstone hides the
  // key group. The rows the resolution removes are counted as proved-fail:
  // the storage PROVED they do not contribute to the output.
  const size_t scanned = state.rows.size();
  std::vector<SurvivingRow> rows =
      ResolveDuplicates(std::move(state.rows), state.key_dedup_possible);
  result.rows_proved_fail = state.rows_proved_fail + (scanned - rows.size());
  result.rows_decoded = state.rows_decoded;
  if (residual.empty()) {
    // The storage evaluated every conjunct: the surviving rows are proved.
    result.rows_proved_pass = rows.size();
    result.rows_unknown = state.rows_unknown;
  } else {
    // A residual conjunct was NOT evaluated, so the surviving rows are not
    // proved either: the executor applies the residual conjuncts to them.
    result.rows_proved_pass = 0;
    result.rows_unknown = state.rows_unknown + rows.size();
  }
  result.coverage = residual.empty() ? Coverage::kFull : Coverage::kPartial;

  // LIMIT applies to the OUTPUT rows: the surviving rows for a
  // selection/projection, and the output groups for a GROUP BY (below). It
  // must NOT truncate the rows feeding a scalar aggregate -- that would turn
  // COUNT(*) over the filter result into COUNT(first N rows) and disagree
  // with both the GROUP BY path and Estimate().
  if (fragment.limit_rows.has_value() && fragment.group_cols.empty() &&
      aggregate == nullptr && rows.size() > *fragment.limit_rows) {
    rows.resize(*fragment.limit_rows);
  }

  // The GROUP BY over multiple/residual-free filtered artifacts.
  if (!fragment.group_cols.empty() && group_pushed) {
    const RowReader reader(&state.values, &state.nulls, &needed,
                           schema.ColumnCount());
    std::map<std::vector<int64_t>, Accumulator> groups;
    for (const SurvivingRow& row : rows) {
      for (slot_t gcol : fragment.group_cols) {
        if (reader.IsNull(row, gcol)) {
          result.rejected = true;
          result.coverage = Coverage::kNone;
          result.status = StatusError(
              StatusCode::kNotImplemented,
              "GROUP BY fragment output cannot represent NULL group keys");
          return result;
        }
      }
      const std::vector<int64_t> key =
          GroupKeyOf(row, fragment.group_cols, reader);
      Accumulator& acc = groups[key];
      if (aggregate != nullptr) {
        RETURN_IF_FAIL(AccumulateRow(*aggregate, row, reader, &acc));
      } else {
        acc.count += 1;
      }
    }
    for (const auto& [key, acc] : groups) {
      GroupOutput out;
      out.key = key;
      out.sum = acc.sum;
      out.min_val = acc.min_val;
      out.max_val = acc.max_val;
      out.count = acc.count;
      result.groups.push_back(std::move(out));
    }
    if (fragment.limit_rows.has_value() &&
        result.groups.size() > *fragment.limit_rows) {
      result.groups.resize(*fragment.limit_rows);
    }
    result.output_rows = result.groups.size();
    result.scalar_count = result.groups.size();
    return result;
  }

  // The scalar aggregate.
  if (aggregate != nullptr && aggregate_pushed) {
    const RowReader reader(&state.values, &state.nulls, &needed,
                           schema.ColumnCount());
    Accumulator acc;
    for (const SurvivingRow& row : rows) {
      RETURN_IF_FAIL(AccumulateRow(*aggregate, row, reader, &acc));
    }
    result.scalar_value = acc.sum;
    result.scalar_count = acc.count;
    if (aggregate->kind == AggregateKind::kMin) {
      result.scalar_value = acc.min_val;
    } else if (aggregate->kind == AggregateKind::kMax) {
      result.scalar_value = acc.max_val;
    }
    result.output_rows = 1;
    return result;
  }

  // ORDER BY <col> LIMIT k.
  if (fragment.top_k.has_value()) {
    const TopKSpec& spec = *fragment.top_k;
    const RowReader reader(&state.values, &state.nulls, &needed,
                           schema.ColumnCount());
    std::vector<uint64_t> artifact_base(artifacts.size(), 0);
    uint64_t base = 0;
    for (size_t i = 0; i < artifacts.size(); ++i) {
      artifact_base[i] = base;
      const ArtifactRef& artifact = artifacts[i];
      if (artifact.kind == ArtifactRef::Kind::kChunk &&
          artifact.chunk != nullptr) {
        base += artifact.chunk->TotalRowCount();
      } else if (artifact.kind == ArtifactRef::Kind::kRun &&
                 artifact.run != nullptr) {
        base += artifact.run->Size();
      } else if (artifact.kind == ArtifactRef::Kind::kMemSnapshot &&
                 artifact.mem_rows != nullptr) {
        base += artifact.mem_rows->size();
      }
    }
    std::vector<TopKEntry> entries;
    entries.reserve(rows.size());
    for (const SurvivingRow& row : rows) {
      if (reader.IsNull(row, spec.col)) {
        result.rejected = true;
        result.coverage = Coverage::kNone;
        result.status = StatusError(
            StatusCode::kNotImplemented,
            "TopK fragment output cannot represent NULL ordering key");
        return result;
      }
      TopKEntry e;
      e.value = reader.Value(row, spec.col);
      e.row = artifact_base[row.artifact_index] + row.row_index;
      entries.push_back(e);
    }
    const bool desc = spec.descending;
    std::stable_sort(entries.begin(), entries.end(),
                     [desc](const TopKEntry& a, const TopKEntry& b) {
                       return desc ? a.value > b.value : a.value < b.value;
                     });
    if (entries.size() > spec.k) {
      entries.resize(spec.k);
    }
    result.top_k = std::move(entries);
    result.output_rows = result.top_k.size();
    return result;
  }

  // The projection.
  if (!fragment.projection.empty()) {
    result.projected_width = static_cast<uint32_t>(fragment.projection.size());
    const RowReader reader(&state.values, &state.nulls, &needed,
                           schema.ColumnCount());
    for (const auto& row : rows) {
      for (slot_t col : fragment.projection) {
        if (reader.IsNull(row, col)) {
          result.rejected = true;
          result.coverage = Coverage::kNone;
          result.projected_values.clear();
          result.status = StatusError(
              StatusCode::kNotImplemented,
              "projection fragment output cannot represent NULL values");
          return result;
        }
        result.projected_values.push_back(reader.Value(row, col));
      }
    }
    result.output_rows = rows.size();
    return result;
  }

  // The selection: count of the surviving rows.
  result.selection_count = rows.size();
  result.output_rows = rows.size();
  return result;
}

StatusOr<KeyValueRows> MaterializeKeyValue(Runtime runtime,
                                           const ArtifactSet& artifacts,
                                           const Fragment& fragment,
                                           const Schema& schema,
                                           slot_t value_col) {
  const Status valid = ValidateFragment(schema, fragment);
  if (valid != Status::kSuccess) {
    // Three-valued contract: kNotImplemented is a decline (the caller falls
    // back to the residual path), not corruption -- pass it through.
    return valid;
  }
  const Status art_valid = ValidateArtifacts(artifacts, fragment);
  if (art_valid != Status::kSuccess) {
    return art_valid;
  }
  const slot_t key_col = schema.KeyColumnIndex();
  if (!IsInt64Column(schema, key_col) || !IsInt64Column(schema, value_col)) {
    return Status::kNotImplemented;
  }
  std::vector<Conjunct> eval;
  std::vector<Conjunct> varchar_eval;
  for (const Conjunct& c : fragment.conjuncts) {
    if (!ConjunctSupported(runtime, schema, c)) {
      return StatusError(
          StatusCode::kNotImplemented,
          "MaterializeKeyValue cannot apply unsupported fragment conjunct");
    }
    const bool is_varchar = c.kind == ConjunctKind::kVarcharRange ||
                            (c.kind == ConjunctKind::kCompare &&
                             c.literal_kind == LiteralKind::kBytes);
    if (is_varchar) {
      varchar_eval.push_back(c);
    } else {
      eval.push_back(c);
    }
  }
  // The value column joins the needed set, so the scan decodes it. The
  // fragment itself is not modified: the value column is a MATERIALIZATION
  // request, not a filter column.
  std::vector<slot_t> needed = NeededColumns(schema, fragment);
  if (std::find(needed.begin(), needed.end(), value_col) == needed.end()) {
    needed.push_back(value_col);
  }
  ScanState state;
  state.key_dedup_possible = IsInt64Column(schema, key_col);
  state.defer_filter_for_dedup =
      state.key_dedup_possible && artifacts.size() > 1;
  ScanArtifacts(artifacts, fragment, schema, eval, varchar_eval, needed,
                &state);
  if (state.decode_corrupt) {
    return StatusError(StatusCode::kCorruption,
                       "MaterializeKeyValue encountered corrupt row data");
  }
  if (!state.key_dedup_possible &&
      std::any_of(state.rows.begin(), state.rows.end(),
                  [](const SurvivingRow& r) { return r.deleted; })) {
    return StatusError(
        StatusCode::kNotImplemented,
        "fragment tombstone resolution requires an int64 key column");
  }
  if (state.key_dedup_possible && artifacts.size() > 1 &&
      std::any_of(state.rows.begin(), state.rows.end(),
                  [](const SurvivingRow& r) { return !r.has_key; })) {
    return StatusError(
        StatusCode::kNotImplemented,
        "fragment multi-artifact deduplication cannot resolve keyless rows");
  }
  std::vector<SurvivingRow> rows =
      ResolveDuplicates(std::move(state.rows), state.key_dedup_possible);

  const int key_idx = NeededIndex(needed, key_col);
  const int value_idx = NeededIndex(needed, value_col);
  for (const SurvivingRow& row : rows) {
    const uint32_t base = row.value_offset;
    if (!row.has_key ||
        (key_idx >= 0 &&
         state.nulls[base + static_cast<uint32_t>(key_idx)] != 0)) {
      return StatusError(
          StatusCode::kNotImplemented,
          "MaterializeKeyValue cannot represent rows with NULL key");
    }
  }
  KeyValueRows out;
  out.keys.reserve(rows.size());
  out.values.reserve(rows.size());
  for (const SurvivingRow& row : rows) {
    const uint32_t base = row.value_offset;
    out.keys.push_back(
        key_idx < 0 ? 0 : state.values[base + static_cast<uint32_t>(key_idx)]);
    out.values.push_back(
        value_idx < 0 ? 0
                      : state.values[base + static_cast<uint32_t>(value_idx)]);
    out.nulls.push_back(
        value_idx < 0 ? 1
                      : state.nulls[base + static_cast<uint32_t>(value_idx)]);
    out.artifacts.push_back(row.artifact_index);
    out.rows.push_back(static_cast<uint32_t>(row.row_index));
  }
  (void)runtime;
  return out;
}

}  // namespace tinylamb
