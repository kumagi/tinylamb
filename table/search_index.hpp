/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_SEARCH_INDEX_HPP
#define TINYLAMB_TABLE_SEARCH_INDEX_HPP

#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/status_or.hpp"
#include "page/row_position.hpp"

// Bigram posting index behind CREATE SEARCH INDEX (docs/FulltextSearch.md).
//   0x02 | gram bytes zero-padded to 8 | gram length | BE64 page | BE16 slot
// `0x03` entries are transactional tombstones retired by CompactSearchPostings.
namespace tinylamb {

class Index;
class Table;
class Transaction;
struct Row;

// Adds postings for `row` at `pos`; caller holds index write gate.
Status AddSearchPostings(Transaction& txn, const Index& index, const Row& row,
                         const RowPosition& pos);

// Writes tombstones for postings removed by DELETE or UPDATE; caller holds
// gate.
Status MarkSearchPostingsDeleted(Transaction& txn, const Index& index,
                                 const Row& old_row, const RowPosition& pos,
                                 const Row* replacement_row = nullptr);

struct SearchCompactionStats {
  size_t tombstones_scanned{0};
  size_t postings_deleted{0};
  size_t tombstones_deleted{0};
  size_t skipped_active_mvcc{0};
};

// Reclaims stale postings/tombstones for MVCC-clean pages. Must not hold
// PageRef latch or index write gate.
[[nodiscard]] StatusOr<SearchCompactionStats> CompactSearchPostings(
    Transaction& txn, const Table& table, const Index& index,
    size_t max_tombstones = 0);

[[nodiscard]] bool ShouldAutoCompactSearchIndex(page_id_t index_root) noexcept;

struct SearchCandidates {
  std::vector<RowPosition> positions;
  bool over_budget{false};
  size_t postings_read{0};
  size_t lists_total{0};
  size_t lists_read{0};
  std::shared_ptr<void> memory_guard;
};

// Candidate rows for SEARCH_SUBSTRING(column, query); empty terms match none.
[[nodiscard]] StatusOr<SearchCandidates> CollectSearchCandidates(
    Transaction& txn, const Index& index, std::string_view query,
    size_t posting_budget);

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_SEARCH_INDEX_HPP
