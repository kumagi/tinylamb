/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/search_index.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <iterator>
#include <map>
#include <memory>
#include <span>
#include <unordered_set>
#include <utility>

#include "common/fulltext_analyzer.hpp"
#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "index/index.hpp"
#include "index/lsm_index.hpp"
#include "page/page_lsm_store.hpp"
#include "page/page_manager.hpp"
#include "recovery/log_record.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

constexpr char kGramTag = '\x02';
constexpr char kTombstoneTag = '\x03';
constexpr size_t kGramBytes = 8;
constexpr size_t kGramPartBytes = 1 + kGramBytes + 1;
constexpr size_t kPositionBytes = sizeof(uint64_t) + sizeof(uint16_t);
constexpr size_t kAutoCompactThreshold = 256;
constexpr size_t kStaleCounterShards = 64;

struct alignas(64) StaleCounterShard {
  std::atomic<size_t> pending{0};
};

std::array<StaleCounterShard, kStaleCounterShards>& StaleCounters() noexcept {
  static std::array<StaleCounterShard, kStaleCounterShards> shards;
  return shards;
}

size_t StaleCounterShardIndex(page_id_t index_root) noexcept {
  return static_cast<size_t>(SplitMix64(index_root)) &
         (kStaleCounterShards - 1);
}

// Lists are read in ascending order of their estimated length, and reading
// stops once the next list is kReadRatio times longer than the candidates
// left: a posting costs about 0.1 us to read, a candidate about 1 us to
// fetch and recheck, so a longer list cannot pay for itself any more.
// Unread lists only leave false positives, which the recheck removes.
constexpr size_t kReadRatio = 8;

std::string GramPart(std::string_view gram, char tag = kGramTag) {
  CHECK_MSG(gram.size() <= kGramBytes, "search index bigram exceeds 8 bytes");
  const size_t copy_len = std::min(gram.size(), kGramBytes);
  std::string part(kGramPartBytes, '\0');
  part[0] = tag;
  std::copy_n(gram.data(), copy_len, part.data() + 1);
  part[1 + kGramBytes] = static_cast<char>(copy_len);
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

bool TryGrowVectorBudgeted(std::vector<RowPosition>* vec,
                           ProcessMemoryCharge* charge,
                           size_t remaining_budget) {
  const size_t cur_size = vec->size();
  if (cur_size < vec->capacity()) {
    return true;
  }
  const size_t max_cap =
      remaining_budget > std::numeric_limits<size_t>::max() - cur_size
          ? std::numeric_limits<size_t>::max()
          : cur_size + remaining_budget;
  const size_t cur_cap = vec->capacity();
  size_t target_cap = cur_cap == 0 ? 64 : std::min(max_cap, cur_cap * 2);
  if (target_cap <= cur_size) {
    target_cap = std::min(max_cap, cur_size + 1);
  }
  if (target_cap <= cur_cap) {
    return false;
  }
  const size_t have_bytes = charge->Bytes();
  size_t want_bytes = target_cap * sizeof(RowPosition);
  if (want_bytes > have_bytes && !charge->TryAdd(want_bytes - have_bytes)) {
    if (target_cap > cur_size + 1) {
      target_cap = cur_size + 1;
      want_bytes = target_cap * sizeof(RowPosition);
      if (want_bytes > have_bytes && !charge->TryAdd(want_bytes - have_bytes)) {
        return false;
      }
    } else {
      return false;
    }
  }
  vec->reserve(target_cap);
  return true;
}

void SyncChargeDown(const std::vector<RowPosition>& vec,
                    ProcessMemoryCharge* charge) noexcept {
  const size_t actual_bytes = vec.capacity() * sizeof(RowPosition);
  const size_t have_bytes = charge->Bytes();
  if (have_bytes > actual_bytes) {
    charge->Release(have_bytes - actual_bytes);
  }
}

// Reads the positions of every posting in [begin, end]. Returns false when
// the posting or memory budget ran out first.
StatusOr<bool> ReadPostings(Transaction& txn, const Index& index,
                            const std::string& begin, const std::string& end,
                            size_t budget, size_t* read,
                            std::vector<RowPosition>* out,
                            ProcessMemoryCharge* charge) {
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
    if (!TryGrowVectorBudgeted(out, charge, budget - *read)) {
      return false;
    }
    ++*read;
    ASSIGN_OR_RETURN(RowPosition, pos, PositionOf(entry.first));
    out->push_back(pos);
  }
  RETURN_IF_FAIL(cursor->status());
  return true;
}

void IntersectInPlace(std::vector<RowPosition>* a,
                      const std::vector<RowPosition>& b) {
  size_t out = 0;
  size_t ia = 0;
  size_t ib = 0;
  while (ia < a->size() && ib < b.size()) {
    if (PositionLess((*a)[ia], b[ib])) {
      ++ia;
    } else if (PositionLess(b[ib], (*a)[ia])) {
      ++ib;
    } else {
      if (out != ia) {
        (*a)[out] = (*a)[ia];
      }
      ++out;
      ++ia;
      ++ib;
    }
  }
  a->resize(out);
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
  if (prefixes.size() <= LogRecord::kMaxLsmBatchKeys) {
    if (!prefixes.empty()) {
      RETURN_IF_FAIL(pm->LsmInsertBatch(txn, index.Root(), suffix, prefixes));
    }
    return Status::kSuccess;
  }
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

Status MarkSearchPostingsDeleted(Transaction& txn, const Index& index,
                                 const Row& old_row, const RowPosition& pos,
                                 const Row* replacement_row) {
  if (index.sc_.key_.size() != 1 ||
      index.sc_.key_[0] >= old_row.values_.size()) {
    return Status::kSuccess;
  }
  const slot_t col = index.sc_.key_[0];
  const Value& old_text = old_row[col];
  if (old_text.IsNull() || old_text.type != ValueType::kVarChar) {
    return Status::kSuccess;
  }
  std::vector<std::string> stale_grams =
      fulltext::BodyBigrams(old_text.value.varchar_value);
  if (stale_grams.empty()) {
    return Status::kSuccess;
  }
  if (replacement_row != nullptr && col < replacement_row->values_.size()) {
    const Value& new_text = (*replacement_row)[col];
    if (!new_text.IsNull() && new_text.type == ValueType::kVarChar) {
      std::vector<std::string> live_grams =
          fulltext::BodyBigrams(new_text.value.varchar_value);
      std::ranges::sort(live_grams);
      std::erase_if(stale_grams, [&](const std::string& g) {
        return std::ranges::binary_search(live_grams, g);
      });
    }
  }
  if (stale_grams.empty()) {
    return Status::kSuccess;
  }
  std::string suffix;
  AppendPosition(&suffix, pos);
  std::vector<std::string> prefixes;
  prefixes.reserve(stale_grams.size());
  for (const std::string& gram : stale_grams) {
    prefixes.push_back(GramPart(gram, kTombstoneTag));
  }
  std::ranges::sort(prefixes);
  prefixes.erase(std::ranges::unique(prefixes).begin(), prefixes.end());

  PageManager* const pm = txn.GetPageManager();
  if (prefixes.size() <= LogRecord::kMaxLsmBatchKeys) {
    RETURN_IF_FAIL(pm->LsmInsertBatch(txn, index.Root(), suffix, prefixes));
  } else {
    for (size_t begin = 0; begin < prefixes.size();
         begin += LogRecord::kMaxLsmBatchKeys) {
      const size_t end =
          std::min(prefixes.size(), begin + LogRecord::kMaxLsmBatchKeys);
      const auto selected = std::span(prefixes).subspan(begin, end - begin);
      const std::vector<std::string> chunk(selected.begin(), selected.end());
      RETURN_IF_FAIL(pm->LsmInsertBatch(txn, index.Root(), suffix, chunk));
    }
  }
  StaleCounters()[StaleCounterShardIndex(index.Root())].pending.fetch_add(
      prefixes.size(), std::memory_order_relaxed);
  return Status::kSuccess;
}

bool ShouldAutoCompactSearchIndex(page_id_t index_root) noexcept {
  auto& counter = StaleCounters()[StaleCounterShardIndex(index_root)].pending;
  size_t cur = counter.load(std::memory_order_relaxed);
  while (cur >= kAutoCompactThreshold) {
    if (counter.compare_exchange_weak(cur, 0, std::memory_order_relaxed)) {
      return true;
    }
  }
  return false;
}

StatusOr<SearchCompactionStats> CompactSearchPostings(Transaction& txn,
                                                      const Table& table,
                                                      const Index& index,
                                                      size_t max_tombstones) {
  SearchCompactionStats stats;
  if (txn.IsReadOnly() || txn.IsFailed() || index.sc_.key_.size() != 1) {
    return stats;
  }
  const slot_t col = index.sc_.key_[0];
  txn.SweepCommittedVersionChains();

  const std::string begin(1, kTombstoneTag);
  const std::string end =
      begin + std::string(kGramPartBytes + kPositionBytes, '\xFF');
  std::unique_ptr<LsmScanCursor> cursor =
      txn.GetPageManager()->OpenLsmScanCursor(index.Root(), begin, end, &txn);
  if (cursor == nullptr) {
    return StatusError(StatusCode::kIOError,
                       "search compaction cursor could not be opened");
  }
  struct PosLess {
    bool operator()(const RowPosition& a, const RowPosition& b) const noexcept {
      return PositionLess(a, b);
    }
  };
  std::map<RowPosition, std::vector<std::string>, PosLess> by_pos;
  std::pair<std::string, std::string> entry;
  while (cursor->Next(&entry)) {
    if (max_tombstones > 0 && stats.tombstones_scanned >= max_tombstones) {
      break;
    }
    ++stats.tombstones_scanned;
    ASSIGN_OR_RETURN(RowPosition, pos, PositionOf(entry.first));
    by_pos[pos].push_back(std::move(entry.first));
  }
  RETURN_IF_FAIL(cursor->status());
  cursor.reset();

  const LsmIndex lsm(index.Root());
  for (const auto& [pos, tomb_keys] : by_pos) {
    if (txn.HasPageVersionChains(pos.page_id)) {
      stats.skipped_active_mvcc += tomb_keys.size();
      continue;
    }
    const uint64_t layout_gen = table.LayoutGeneration();
    std::unordered_set<std::string> live_posting_keys;
    StatusOr<Row> live_or = table.Read(txn, pos);
    if (live_or.HasValue()) {
      const Row& live_row = live_or.Value();
      if (col < live_row.values_.size() && !live_row[col].IsNull() &&
          live_row[col].type == ValueType::kVarChar) {
        for (const std::string& gram :
             fulltext::BodyBigrams(live_row[col].value.varchar_value)) {
          live_posting_keys.insert(SearchPostingKey(gram, pos));
        }
      }
    } else if (live_or.GetStatus() != Status::kNotExists) {
      return live_or.GetStatus();
    }

    // Lock order (docs/lock_order.md): PageRef (released inside Table::Read)
    // before AcquireIndexWriteGuard (level 3) before HasPageVersionChains
    // (leaf). Re-check layout_gen and page version chains under the gate so a
    // concurrent DML cannot race between Table::Read and LsmDelete.
    auto index_write_guard = txn.AcquireIndexWriteGuard(index.Root());
    if (table.LayoutGeneration() != layout_gen ||
        txn.HasPageVersionChains(pos.page_id)) {
      stats.skipped_active_mvcc += tomb_keys.size();
      continue;
    }
    for (const std::string& tomb_key : tomb_keys) {
      std::string posting_key = tomb_key;
      posting_key[0] = kGramTag;
      if (!live_posting_keys.contains(posting_key)) {
        const Status ds = lsm.Delete(txn, posting_key);
        if (ds == Status::kSuccess) {
          ++stats.postings_deleted;
        } else if (ds != Status::kNotExists) {
          return ds;
        }
      }
      const Status ts = lsm.Delete(txn, tomb_key);
      if (ts == Status::kSuccess) {
        ++stats.tombstones_deleted;
      } else if (ts != Status::kNotExists) {
        return ts;
      }
    }
  }
  return stats;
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
  auto result_charge =
      std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kStorage);
  for (const PostingList& list : lists) {
    if (result.lists_read > 0 &&
        (result.positions.empty() ||
         list.estimate > kReadRatio * result.positions.size())) {
      break;  // the rest are longer still (sorted by estimate)
    }
    std::vector<RowPosition> positions;
    ProcessMemoryCharge list_charge(MemoryPoolKind::kStorage);
    ASSIGN_OR_RETURN(
        bool, complete,
        ReadPostings(txn, index, list.begin, list.end, posting_budget,
                     &result.postings_read, &positions, &list_charge));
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
    if (result.lists_read == 0) {
      result.positions = std::move(positions);
      list_charge.TransferTo(*result_charge, list_charge.Bytes());
    } else {
      IntersectInPlace(&result.positions, positions);
    }
    if (result.positions.capacity() > 64 &&
        result.positions.capacity() > result.positions.size() * 2) {
      result.positions.shrink_to_fit();
      SyncChargeDown(result.positions, result_charge.get());
    }
    ++result.lists_read;
    if (result.lists_read > 1 &&
        result.positions.size() * kReadRatio > before * (kReadRatio - 1)) {
      // This list removed under 1/kReadRatio of the candidates; the longer
      // ones left are rarely more selective (e.g. the grams of one common
      // word all occur together).
      break;
    }
  }
  result.memory_guard = std::move(result_charge);
  return result;
}

}  // namespace tinylamb
