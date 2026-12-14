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
//
// Every row contributes, for each distinct bigram of its folded text (see
// common/fulltext_analyzer.hpp), one key with an empty value:
//
//   0x02 | gram bytes zero-padded to 8 | gram length | BE64 page | BE16 slot
//
// A gram is at most two 4-byte units, so the gram part is a fixed 10 bytes
// and the postings of one gram are contiguous and ordered by row position.
// All grams that begin with one unit share the prefix 0x02 | unit, which
// answers a one-character term with a single range scan.
//
// Postings are retained while older MVCC snapshots may still resolve the
// prior row version; DELETE and UPDATE write transactional tombstones under
// tag 0x03, and CompactSearchPostings physically deletes stale 0x02 postings
// and their 0x03 tombstones once no MVCC version chain remains on the page.
namespace tinylamb {

class Index;
class Table;
class Transaction;
struct Row;

[[nodiscard]] std::string SearchPostingKey(std::string_view gram,
                                           const RowPosition& pos);

// Adds every posting `row` needs at `pos`; postings that already exist are
// reused. The caller holds the index write gate (Table::IndexInsert).
Status AddSearchPostings(Transaction& txn, const Index& index, const Row& row,
                         const RowPosition& pos);

// Records transactional tombstones for postings removed from `pos` by DELETE
// (replacement_row == nullptr) or UPDATE (only grams in old_row absent from
// replacement_row). The caller holds the index write gate on `index.Root()`.
Status MarkSearchPostingsDeleted(Transaction& txn, const Index& index,
                                 const Row& old_row, const RowPosition& pos,
                                 const Row* replacement_row = nullptr);

struct SearchCompactionStats {
  size_t tombstones_scanned{0};
  size_t postings_deleted{0};
  size_t tombstones_deleted{0};
  size_t skipped_active_mvcc{0};
};

// Reclaims stale 0x02 postings and their 0x03 tombstones for pages with no
// remaining MVCC version chains, preserving any live postings if a slot was
// reused. `max_tombstones == 0` compacts all eligible tombstones. Must not be
// called while holding a PageRef latch or an index write gate.
[[nodiscard]] StatusOr<SearchCompactionStats> CompactSearchPostings(
    Transaction& txn, const Table& table, const Index& index,
    size_t max_tombstones = 0);

// Returns true once accumulated tombstones for `index_root` cross the
// incremental auto-compaction threshold (and resets the counter).
[[nodiscard]] bool ShouldAutoCompactSearchIndex(page_id_t index_root) noexcept;

struct SearchCandidates {
  // Ascending (page_id, slot). A superset of the visible matching rows.
  std::vector<RowPosition> positions;
  // Reading the postings would exceed the budget: evaluate by full scan.
  bool over_budget{false};
  size_t postings_read{0};
  // Posting lists the query has (distinct grams, plus one per one-unit
  // term) and how many of them were read, rarest first.
  size_t lists_total{0};
  size_t lists_read{0};
  // Retains ProcessMemoryBudget::Global() kStorage reservation for `positions`
  // until the returned SearchCandidates is destroyed.
  std::shared_ptr<void> memory_guard;
};

// Candidate rows for SEARCH_SUBSTRING(column, query). A query without terms
// yields no candidates (it matches nothing).
[[nodiscard]] StatusOr<SearchCandidates> CollectSearchCandidates(
    Transaction& txn, const Index& index, std::string_view query,
    size_t posting_budget);

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_SEARCH_INDEX_HPP
