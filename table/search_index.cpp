/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/search_index.hpp"

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <memory>
#include <span>
#include <utility>

#include "common/fulltext_analyzer.hpp"
#include "common/platform/process.hpp"
#include "index/index.hpp"
#include "index/lsm_index.hpp"
#include "page/page_lsm_store.hpp"
#include "page/page_manager.hpp"
#include "recovery/log_record.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

constexpr char kGramTag = '\x02';
constexpr size_t kGramBytes = 8;
constexpr size_t kGramPartBytes = 1 + kGramBytes + 1;
constexpr size_t kPositionBytes = sizeof(uint64_t) + sizeof(uint16_t);
// Lists are read in ascending order of their estimated length, and reading
// stops once the next list is kReadRatio times longer than the candidates
// left: a posting costs about 0.1 us to read, a candidate about 1 us to
// fetch and recheck, so a longer list cannot pay for itself any more.
// Unread lists only leave false positives, which the recheck removes.
constexpr size_t kReadRatio = 8;

std::string GramPart(std::string_view gram) {
  std::string part(kGramPartBytes, '\0');
  part[0] = kGramTag;
  std::copy(gram.begin(), gram.end(), part.begin() + 1);
  part[1 + kGramBytes] = static_cast<char>(gram.size());
  return part;
}

void AppendPosition(std::string* key, const RowPosition& pos) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    key->push_back(static_cast<char>((pos.page_id >> shift) & 0xFFU));
  }
  key->push_back(static_cast<char>((pos.slot >> 8) & 0xFFU));
  key->push_back(static_cast<char>(pos.slot & 0xFFU));
}

StatusOr<RowPosition> PositionOf(std::string_view key) {
  if (key.size() != kGramPartBytes + kPositionBytes) {
    return StatusError(StatusCode::kCorrupt, "malformed search posting key");
  }
  const std::string_view tail = key.substr(kGramPartBytes);
  uint64_t page = 0;
  for (size_t i = 0; i < sizeof(uint64_t); ++i) {
    page = (page << 8) | static_cast<unsigned char>(tail[i]);
  }
  const auto slot = static_cast<slot_t>(
      (static_cast<unsigned>(static_cast<unsigned char>(tail[8])) << 8) |
      static_cast<unsigned char>(tail[9]));
  return RowPosition(page, slot);
}

bool PositionLess(const RowPosition& a, const RowPosition& b) {
  return a.page_id != b.page_id ? a.page_id < b.page_id : a.slot < b.slot;
}

// Reads the positions of every posting in [begin, end]. Returns false when
// the budget ran out first.
StatusOr<bool> ReadPostings(Transaction& txn, const Index& index,
                            const std::string& begin, const std::string& end,
                            size_t budget, size_t* read,
                            std::vector<RowPosition>* out) {
  std::unique_ptr<LsmScanCursor> cursor =
      txn.GetPageManager()->OpenLsmScanCursor(index.Root(), begin, end, &txn);
  if (cursor == nullptr) {
    return StatusError(StatusCode::kIOError,
                       "search index cursor could not be opened");
  }
  std::pair<std::string, std::string> entry;
  while (cursor->Next(&entry)) {
    if (*read >= budget) {
      return false;
    }
    ++*read;
    ASSIGN_OR_RETURN(RowPosition, pos, PositionOf(entry.first));
    out->push_back(pos);
  }
  RETURN_IF_FAIL(cursor->status());
  return true;
}

std::vector<RowPosition> Intersect(const std::vector<RowPosition>& a,
                                   const std::vector<RowPosition>& b) {
  std::vector<RowPosition> result;
  std::ranges::set_intersection(a, b, std::back_inserter(result), PositionLess);
  return result;
}

// One posting list of a query: the postings of one gram, or of every gram
// that begins with one unit (a one-unit term). Every list must hold a row
// for the row to match, so any subset of the lists gives a superset.
struct PostingList {
  std::string begin;
  std::string end;
  // Gram-prefix lists are ordered by gram first, not by row position.
  bool unit_prefix{false};
  size_t estimate{0};
};

std::vector<PostingList> QueryLists(std::string_view query) {
  std::vector<PostingList> lists;
  for (const std::string& term : fulltext::SplitTerms(query)) {
    if (fulltext::UnitCount(term) == 1) {
      // Every occurrence of the unit starts some gram, including the
      // (unit, segment end) gram, so one prefix range covers them all.
      std::string begin = std::string(1, kGramTag) + term;
      std::string end =
          begin + std::string(kGramPartBytes + kPositionBytes, '\xFF');
      lists.push_back({.begin = std::move(begin),
                       .end = std::move(end),
                       .unit_prefix = true});
      continue;
    }
    for (const std::string& gram : fulltext::TermBigrams(term)) {
      const std::string part = GramPart(gram);
      lists.push_back({.begin = part + std::string(kPositionBytes, '\0'),
                       .end = part + std::string(kPositionBytes, '\xFF')});
    }
  }
  std::ranges::sort(lists, {}, &PostingList::begin);
  const auto duplicates = std::ranges::unique(lists, {}, &PostingList::begin);
  lists.erase(duplicates.begin(), duplicates.end());
  return lists;
}

}  // namespace

std::string SearchPostingKey(std::string_view gram, const RowPosition& pos) {
  std::string key = GramPart(gram);
  key.reserve(kGramPartBytes + kPositionBytes);
  AppendPosition(&key, pos);
  return key;
}

Status AddSearchPostings(Transaction& txn, const Index& index, const Row& row,
                         const RowPosition& pos) {
  if (index.sc_.key_.size() != 1 || index.sc_.key_[0] >= row.values_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "search index column out of range");
  }
  const Value& text = row[index.sc_.key_[0]];
  if (text.IsNull()) {
    return Status::kSuccess;
  }
  if (text.type != ValueType::kVarChar) {
    return StatusError(StatusCode::kInvalidArgument,
                       "search index requires a STRING column");
  }
  // One kLsmPutBatch WAL record per row (per kMaxLsmBatchKeys grams): the
  // keys share the row position as their suffix.
  std::string suffix;
  AppendPosition(&suffix, pos);
  std::vector<std::string> prefixes;
  for (const std::string& gram :
       fulltext::BodyBigrams(text.value.varchar_value)) {
    prefixes.push_back(GramPart(gram));
  }
  std::ranges::sort(prefixes);
  // A/B baseline (docs/FulltextSearch.md): one kLsmPut per posting.
  static const bool single_put =
      ::tinylamb::platform::GetEnv("TINYLAMB_SEARCH_INDEX_SINGLE_PUT") !=
      nullptr;
  if (single_put) {
    const LsmIndex tree(index.Root());
    for (const std::string& prefix : prefixes) {
      const Status status = tree.Insert(txn, prefix + suffix, "");
      if (status != Status::kSuccess && status != Status::kDuplicates) {
        return status;
      }
    }
    return Status::kSuccess;
  }
  PageManager* const pm = txn.GetPageManager();
  for (size_t begin = 0; begin < prefixes.size();
       begin += LogRecord::kMaxLsmBatchKeys) {
    const size_t end =
        std::min(prefixes.size(), begin + LogRecord::kMaxLsmBatchKeys);
    const auto selected = std::span(prefixes).subspan(begin, end - begin);
    const std::vector<std::string> chunk(selected.begin(), selected.end());
    RETURN_IF_FAIL(pm->LsmInsertBatch(txn, index.Root(), suffix, chunk));
  }
  return Status::kSuccess;
}

StatusOr<SearchCandidates> CollectSearchCandidates(Transaction& txn,
                                                   const Index& index,
                                                   std::string_view query,
                                                   size_t posting_budget) {
  SearchCandidates result;
  std::vector<PostingList> lists = QueryLists(query);
  result.lists_total = lists.size();
  if (lists.empty()) {
    return result;
  }
  // Zoekt-style choice (docs/FulltextSearch.md): the LSM block metadata
  // sizes every list before any posting is read, so the rarest lists go
  // first and the long ones are usually never read.
  const PageManager* pm = txn.GetPageManager();
  for (PostingList& list : lists) {
    list.estimate = pm->LsmEstimateRangeCount(index.Root(), list.begin,
                                              list.end, posting_budget + 1);
  }
  std::ranges::stable_sort(lists, {}, &PostingList::estimate);
  for (const PostingList& list : lists) {
    if (result.lists_read > 0 &&
        (result.positions.empty() ||
         list.estimate > kReadRatio * result.positions.size())) {
      break;  // the rest are longer still (sorted by estimate)
    }
    std::vector<RowPosition> positions;
    ASSIGN_OR_RETURN(
        bool, complete,
        ReadPostings(txn, index, list.begin, list.end, posting_budget,
                     &result.postings_read, &positions));
    if (!complete) {
      if (result.lists_read == 0) {
        result.over_budget = true;
        return result;
      }
      break;  // the candidates so far are still a superset
    }
    if (list.unit_prefix) {
      std::ranges::sort(positions, PositionLess);
      const auto duplicates = std::ranges::unique(positions);
      positions.erase(duplicates.begin(), duplicates.end());
    }
    const size_t before = result.positions.size();
    result.positions = result.lists_read == 0
                           ? std::move(positions)
                           : Intersect(result.positions, positions);
    ++result.lists_read;
    if (result.lists_read > 1 &&
        result.positions.size() * kReadRatio > before * (kReadRatio - 1)) {
      // This list removed under 1/kReadRatio of the candidates; the longer
      // ones left are rarely more selective (e.g. the grams of one common
      // word all occur together).
      break;
    }
  }
  return result;
}

}  // namespace tinylamb
