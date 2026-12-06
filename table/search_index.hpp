/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_SEARCH_INDEX_HPP
#define TINYLAMB_TABLE_SEARCH_INDEX_HPP

#include <cstddef>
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
// Postings are never removed (DELETE, UPDATE, abort compensation and slot
// reuse all leave them): a stale posting is only a false-positive candidate,
// removed by re-evaluating SEARCH_SUBSTRING on the visible row, while a
// missing one could never be recovered.
namespace tinylamb {

class Index;
class Transaction;
struct Row;

[[nodiscard]] std::string SearchPostingKey(std::string_view gram,
                                           const RowPosition& pos);

// Adds every posting `row` needs at `pos`; postings that already exist are
// reused. The caller holds the index write gate (Table::IndexInsert).
Status AddSearchPostings(Transaction& txn, const Index& index, const Row& row,
                         const RowPosition& pos);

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
};

// Candidate rows for SEARCH_SUBSTRING(column, query). A query without terms
// yields no candidates (it matches nothing).
[[nodiscard]] StatusOr<SearchCandidates> CollectSearchCandidates(
    Transaction& txn, const Index& index, std::string_view query,
    size_t posting_budget);

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_SEARCH_INDEX_HPP
