/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/search_index.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <unordered_set>
#include <utility>

#include "common/fulltext_analyzer.hpp"
#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/endian.hpp"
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

constexpr char kGramTag = '\x02', kTombstoneTag = '\x03';
constexpr size_t kGramBytes = 8, kGramPartBytes = 1 + kGramBytes + 1;
constexpr size_t kPositionBytes = sizeof(uint64_t) + sizeof(uint16_t);
constexpr size_t kAutoCompactThreshold = 256, kStaleCounterShards = 64;
// Stop reading once the next list is kReadRatio x longer than remaining
// candidates (~0.1 us/posting vs ~1 us/recheck); recheck drops false positives.
constexpr size_t kReadRatio = 8;

struct alignas(64) StaleCounterShard {
  std::atomic<size_t> pending{0};
};

std::atomic<size_t>& StaleCounter(page_id_t index_root) noexcept {
  static std::array<StaleCounterShard, kStaleCounterShards> shards;
  return shards[static_cast<size_t>(SplitMix64(index_root)) &
                (kStaleCounterShards - 1)]
      .pending;
}

std::string GramPart(std::string_view gram, char tag = kGramTag) {
  CHECK_MSG(gram.size() <= kGramBytes, "search index bigram exceeds 8 bytes");
  const size_t n = std::min(gram.size(), kGramBytes);
  std::string part(kGramPartBytes, '\0');
  part[0] = tag;
  std::copy_n(gram.begin(), n, part.begin() + 1);
  part[1 + kGramBytes] = static_cast<char>(n);
  return part;
}

std::string EncodePosition(const RowPosition& pos) {
  const uint64_t be_page = htobe64(pos.page_id);
  const uint16_t be_slot = htobe16(pos.slot);
  std::string out(kPositionBytes, '\0');
  std::memcpy(out.data(), &be_page, sizeof(be_page));
  std::memcpy(out.data() + sizeof(be_page), &be_slot, sizeof(be_slot));
  return out;
}

StatusOr<RowPosition> PositionOf(std::string_view key) {
  if (key.size() != kGramPartBytes + kPositionBytes) {
    return StatusError(StatusCode::kCorrupt, "malformed search posting key");
  }
  uint64_t be_page = 0;
  uint16_t be_slot = 0;
  std::memcpy(&be_page, key.data() + kGramPartBytes, sizeof(be_page));
  std::memcpy(&be_slot, key.data() + kGramPartBytes + sizeof(be_page),
              sizeof(be_slot));
  return RowPosition(be64toh(be_page), static_cast<slot_t>(be16toh(be_slot)));
}

struct PosLess {
  bool operator()(const RowPosition& a, const RowPosition& b) const noexcept {
    return a.page_id != b.page_id ? a.page_id < b.page_id : a.slot < b.slot;
  }
};

std::optional<std::string_view> RowText(const Row& row, slot_t col) {
  if (col < row.values_.size() && !row[col].IsNull() &&
      row[col].type == ValueType::kVarChar) {
    return row[col].value.varchar_value;
  }
  return std::nullopt;
}

std::vector<std::string> MakeGramPrefixes(const std::vector<std::string>& grams,
                                          char tag, bool dedup) {
  std::vector<std::string> out;
  out.reserve(grams.size());
  for (const std::string& g : grams) {
    out.push_back(GramPart(g, tag));
  }
  std::ranges::sort(out);
  if (dedup) {
    out.erase(std::ranges::unique(out).begin(), out.end());
  }
  return out;
}

StatusOr<std::unique_ptr<LsmScanCursor>> OpenCursor(Transaction& txn,
                                                    page_id_t root,
                                                    const std::string& begin,
                                                    const std::string& end,
                                                    const char* err) {
  auto cursor = txn.GetPageManager()->OpenLsmScanCursor(root, begin, end, &txn);
  if (cursor == nullptr) {
    return StatusError(StatusCode::kIOError, err);
  }
  return cursor;
}

bool TryGrowVectorBudgeted(std::vector<RowPosition>* vec,
                           ProcessMemoryCharge* charge,
                           size_t remaining_budget) {
  const size_t sz = vec->size(), cap = vec->capacity();
  if (sz < cap) {
    return true;
  }
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  const size_t max_cap =
      remaining_budget > kMax - sz ? kMax : sz + remaining_budget;
  const size_t min_cap = std::min(max_cap, sz + 1);
  if (min_cap <= cap) {
    return false;
  }
  const size_t have = charge->Bytes();
  const auto try_cap = [&](size_t c) {
    const size_t want = c * sizeof(RowPosition);
    return want <= have || charge->TryAdd(want - have);
  };
  size_t target = cap == 0 ? std::min(max_cap, size_t{64})
                           : std::clamp(cap * 2, min_cap, max_cap);
  if (!try_cap(target)) {
    target = min_cap;
    if (!try_cap(target)) {
      return false;
    }
  }
  vec->reserve(target);
  return true;
}

Status InsertPrefixBatches(PageManager* pm, Transaction& txn, page_id_t root,
                           const std::string& suffix,
                           const std::vector<std::string>& prefixes) {
  constexpr size_t kBatch = LogRecord::kMaxLsmBatchKeys;
  if (prefixes.size() <= kBatch) {
    return prefixes.empty() ? Status::kSuccess
                            : pm->LsmInsertBatch(txn, root, suffix, prefixes);
  }
  for (size_t b = 0; b < prefixes.size(); b += kBatch) {
    const size_t e = std::min(prefixes.size(), b + kBatch);
    const std::vector<std::string> chunk(
        prefixes.begin() + static_cast<std::ptrdiff_t>(b),
        prefixes.begin() + static_cast<std::ptrdiff_t>(e));
    RETURN_IF_FAIL(pm->LsmInsertBatch(txn, root, suffix, chunk));
  }
  return Status::kSuccess;
}

StatusOr<bool> ReadPostings(Transaction& txn, const Index& index,
                            const std::string& begin, const std::string& end,
                            size_t budget, size_t* read,
                            std::vector<RowPosition>* out,
                            ProcessMemoryCharge* charge) {
  ASSIGN_OR_RETURN(std::unique_ptr<LsmScanCursor>, cursor,
                   OpenCursor(txn, index.Root(), begin, end,
                              "search index cursor could not be opened"));
  for (std::pair<std::string, std::string> entry; cursor->Next(&entry);) {
    if (*read >= budget ||
        !TryGrowVectorBudgeted(out, charge, budget - *read)) {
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
  size_t out = 0, ia = 0, ib = 0;
  while (ia < a->size() && ib < b.size()) {
    if (PosLess{}((*a)[ia], b[ib])) {
      ++ia;
    } else if (PosLess{}(b[ib], (*a)[ia])) {
      ++ib;
    } else {
      (*a)[out++] = (*a)[ia++];
      ++ib;
    }
  }
  a->resize(out);
}

struct PostingList {
  std::string begin;
  std::string end;
  bool unit_prefix{false};  // Ordered by gram first, not row position.
  size_t estimate{0};
};

std::vector<PostingList> QueryLists(std::string_view query) {
  std::vector<PostingList> lists;
  for (const std::string& term : fulltext::SplitTerms(query)) {
    if (fulltext::UnitCount(term) == 1) {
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
  lists.erase(std::ranges::unique(lists, {}, &PostingList::begin).begin(),
              lists.end());
  return lists;
}

std::string SearchPostingKey(std::string_view gram, const RowPosition& pos) {
  return GramPart(gram) + EncodePosition(pos);
}

}  // namespace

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
  const std::string suffix = EncodePosition(pos);
  const std::vector<std::string> prefixes = MakeGramPrefixes(
      fulltext::BodyBigrams(text.value.varchar_value), kGramTag, false);
  static const bool single_put =
      platform::EnvTruthy("TINYLAMB_SEARCH_INDEX_SINGLE_PUT");
  if (!single_put) {
    return InsertPrefixBatches(txn.GetPageManager(), txn, index.Root(), suffix,
                               prefixes);
  }
  const LsmIndex tree(index.Root());
  for (const std::string& prefix : prefixes) {
    const Status st = tree.Insert(txn, prefix + suffix, "");
    if (st != Status::kSuccess && st != Status::kDuplicates) {
      return st;
    }
  }
  return Status::kSuccess;
}

Status MarkSearchPostingsDeleted(Transaction& txn, const Index& index,
                                 const Row& old_row, const RowPosition& pos,
                                 const Row* replacement_row) {
  if (index.sc_.key_.size() != 1) {
    return Status::kSuccess;
  }
  const slot_t col = index.sc_.key_[0];
  const auto old_text = RowText(old_row, col);
  if (!old_text.has_value()) {
    return Status::kSuccess;
  }
  std::vector<std::string> stale = fulltext::BodyBigrams(*old_text);
  if (!stale.empty() && replacement_row != nullptr) {
    if (const auto new_text = RowText(*replacement_row, col);
        new_text.has_value()) {
      std::vector<std::string> live = fulltext::BodyBigrams(*new_text);
      std::ranges::sort(live);
      std::erase_if(stale, [&](const std::string& g) {
        return std::ranges::binary_search(live, g);
      });
    }
  }
  if (stale.empty()) {
    return Status::kSuccess;
  }
  const std::vector<std::string> prefixes =
      MakeGramPrefixes(stale, kTombstoneTag, true);
  RETURN_IF_FAIL(InsertPrefixBatches(txn.GetPageManager(), txn, index.Root(),
                                     EncodePosition(pos), prefixes));
  StaleCounter(index.Root())
      .fetch_add(prefixes.size(), std::memory_order_relaxed);
  return Status::kSuccess;
}

bool ShouldAutoCompactSearchIndex(page_id_t index_root) noexcept {
  auto& counter = StaleCounter(index_root);
  for (size_t cur = counter.load(std::memory_order_relaxed);
       cur >= kAutoCompactThreshold;) {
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
  ASSIGN_OR_RETURN(std::unique_ptr<LsmScanCursor>, cursor,
                   OpenCursor(txn, index.Root(), begin, end,
                              "search compaction cursor could not be opened"));
  std::map<RowPosition, std::vector<std::string>, PosLess> by_pos;
  for (std::pair<std::string, std::string> entry;
       (max_tombstones == 0 || stats.tombstones_scanned < max_tombstones) &&
       cursor->Next(&entry);) {
    ++stats.tombstones_scanned;
    ASSIGN_OR_RETURN(RowPosition, pos, PositionOf(entry.first));
    by_pos[pos].push_back(std::move(entry.first));
  }
  RETURN_IF_FAIL(cursor->status());
  cursor.reset();

  const LsmIndex lsm(index.Root());
  const auto del_key = [&](const std::string& key, size_t* count) -> Status {
    const Status st = lsm.Delete(txn, key);
    if (st == Status::kSuccess) {
      ++*count;
      return Status::kSuccess;
    }
    return st == Status::kNotExists ? Status::kSuccess : st;
  };
  for (const auto& [pos, tomb_keys] : by_pos) {
    if (txn.HasPageVersionChains(pos.page_id)) {
      stats.skipped_active_mvcc += tomb_keys.size();
      continue;
    }
    const uint64_t layout_gen = table.LayoutGeneration();
    std::unordered_set<std::string> live_keys;
    StatusOr<Row> live_or = table.Read(txn, pos, /*resolve_head=*/false);
    if (live_or.HasValue()) {
      if (const auto text = RowText(live_or.Value(), col); text.has_value()) {
        for (const std::string& gram : fulltext::BodyBigrams(*text)) {
          live_keys.insert(SearchPostingKey(gram, pos));
        }
      }
    } else if (live_or.GetStatus() != Status::kNotExists) {
      return live_or.GetStatus();
    }
    // Lock order (docs/lock_order.md): PageRef released in Table::Read before
    // AcquireIndexWriteGuard (level 3) before HasPageVersionChains (leaf).
    auto guard = txn.AcquireIndexWriteGuard(index.Root());
    if (table.LayoutGeneration() != layout_gen ||
        txn.HasPageVersionChains(pos.page_id)) {
      stats.skipped_active_mvcc += tomb_keys.size();
      continue;
    }
    for (const std::string& tomb_key : tomb_keys) {
      std::string posting_key = tomb_key;
      posting_key[0] = kGramTag;
      if (!live_keys.contains(posting_key)) {
        RETURN_IF_FAIL(del_key(posting_key, &stats.postings_deleted));
      }
      RETURN_IF_FAIL(del_key(tomb_key, &stats.tombstones_deleted));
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
  // Read rarest lists first using LSM block-metadata estimates.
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
      break;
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
      break;
    }
    if (list.unit_prefix) {
      std::ranges::sort(positions, PosLess{});
      positions.erase(std::ranges::unique(positions).begin(), positions.end());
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
      const size_t actual = result.positions.capacity() * sizeof(RowPosition);
      if (const size_t have = result_charge->Bytes(); have > actual) {
        result_charge->Release(have - actual);
      }
    }
    if (++result.lists_read > 1 &&
        result.positions.size() * kReadRatio > before * (kReadRatio - 1)) {
      break;
    }
  }
  result.memory_guard = std::move(result_charge);
  return result;
}

}  // namespace tinylamb
