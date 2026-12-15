/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "table/pax_chunk/pax_chunk.hpp"

#include <algorithm>
#include <iterator>
#include <ostream>

#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb {

// Lean proof: lean/TinylambOpt/ResearchProofs/DictPrefixMonotonicRange.lean

bool PaxChunk::IsCellNull(uint32_t g, slot_t c, uint32_t local) const {
  return CellIsNull(footer_, g, c, local);
}

uint64_t PgmPredict(const PaxChunk::Footer& f, int64_t key, uint64_t total) {
  if (!f.pgm_present || f.pgm_segments.empty() || total == 0) {
    return total;
  }
  const auto it = std::upper_bound(
      f.pgm_segments.begin(), f.pgm_segments.end(), key,
      [](int64_t k, const PgmSegment& s) { return k < s.key; });
  const PgmSegment& s = *(it == f.pgm_segments.begin() ? it : std::prev(it));
  const uint64_t dx =
      key >= s.key ? static_cast<uint64_t>(key) - static_cast<uint64_t>(s.key)
                   : 0ULL;
  const double pred =
      static_cast<double>(s.pos) + (s.slope * static_cast<double>(dx));
  if (!(pred >= 0.0)) {
    return 0;
  }
  return pred >= static_cast<double>(total) ? total - 1
                                            : static_cast<uint64_t>(pred);
}

std::ostream& operator<<(std::ostream& o, const PaxChunk& c) {
  return o << "PaxChunk{ data=" << c.data_.size()
           << " bytes, row_groups=" << c.footer_.row_group_count
           << " columns=" << c.footer_.column_count
           << " total_rows=" << c.TotalRowCount()
           << " schema_version=" << c.footer_.schema_version << " }";
}

}  // namespace tinylamb
