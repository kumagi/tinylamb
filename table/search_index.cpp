/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/search_index.hpp"

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <memory>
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
// Distinct grams intersected per multi-unit term; the rest of the term is
// confirmed by re-evaluating SEARCH_SUBSTRING on the candidate row.
constexpr size_t kMaxGramsPerTerm = 3;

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

// Grams to intersect for one multi-unit term: distinct, spread over the term.
std::vector<std::string> ChooseGrams(std::vector<std::string> grams) {
  std::vector<std::string> distinct;
  for (std::string& gram : grams) {
    if (std::ranges::find(distinct, gram) == distinct.end()) {
      distinct.push_back(std::move(gram));
    }
  }
  if (distinct.size() <= kMaxGramsPerTerm) {
    return distinct;
  }
  std::vector<std::string> chosen;
  for (size_t i = 0; i < kMaxGramsPerTerm; ++i) {
    chosen.push_back(
        distinct[i * (distinct.size() - 1) / (kMaxGramsPerTerm - 1)]);
  }
  return chosen;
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
    const std::vector<std::string> chunk(prefixes.begin() + begin,
                                         prefixes.begin() + end);
    RETURN_IF_FAIL(pm->LsmInsertBatch(txn, index.Root(), suffix, chunk));
  }
  return Status::kSuccess;
}

StatusOr<SearchCandidates> CollectSearchCandidates(Transaction& txn,
                                                   const Index& index,
                                                   std::string_view query,
                                                   size_t posting_budget) {
  SearchCandidates result;
  bool first = true;
  for (const std::string& term : fulltext::SplitTerms(query)) {
    std::vector<RowPosition> term_positions;
    if (fulltext::UnitCount(term) == 1) {
      // Every occurrence of the unit starts some gram, including the
      // (unit, segment end) gram, so one prefix range covers them all.
      const std::string begin = std::string(1, kGramTag) + term;
      const std::string end =
          begin + std::string(kGramPartBytes + kPositionBytes, '\xFF');
      ASSIGN_OR_RETURN(bool, complete,
                       ReadPostings(txn, index, begin, end, posting_budget,
                                    &result.postings_read, &term_positions));
      if (!complete) {
        result.over_budget = true;
        return result;
      }
      std::ranges::sort(term_positions, PositionLess);
      const auto duplicates = std::ranges::unique(term_positions);
      term_positions.erase(duplicates.begin(), duplicates.end());
    } else {
      bool first_gram = true;
      for (const std::string& gram : ChooseGrams(fulltext::TermBigrams(term))) {
        const std::string part = GramPart(gram);
        std::vector<RowPosition> gram_positions;
        ASSIGN_OR_RETURN(
            bool, complete,
            ReadPostings(txn, index, part + std::string(kPositionBytes, '\0'),
                         part + std::string(kPositionBytes, '\xFF'),
                         posting_budget, &result.postings_read,
                         &gram_positions));
        if (!complete) {
          result.over_budget = true;
          return result;
        }
        term_positions = first_gram ? std::move(gram_positions)
                                    : Intersect(term_positions, gram_positions);
        first_gram = false;
        if (term_positions.empty()) {
          break;
        }
      }
    }
    result.positions = first ? std::move(term_positions)
                             : Intersect(result.positions, term_positions);
    first = false;
    if (result.positions.empty()) {
      break;
    }
  }
  return result;
}

}  // namespace tinylamb
