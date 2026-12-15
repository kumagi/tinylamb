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

#include "table/memtable/memtable.hpp"

#include <algorithm>
#include <cstring>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exception_status.hpp"
#include "common/log_message.hpp"
#include "common/platform/endian.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/version.hpp"
#include "table/memtable/skiplist.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

MemTable::MemTable(const Schema& sc)
    : schema_(sc), shards_(static_cast<size_t>(kNumShards)) {
  key_idx_ = sc.KeyColumnIndex();
  key_type_ = key_idx_ < sc.ColumnCount() ? sc.GetColumn(key_idx_).Type()
                                          : ValueType::kNull;
  fixed_key_ =
      key_type_ == ValueType::kInt64 || key_type_ == ValueType::kDouble;
}

StatusOr<Row> MemTable::Get(std::string_view key) const try {
  Row row;
  Status st = Lookup(key, &row);
  if (st == Status::kSuccess) {
    return Row(std::move(row));
  }
  return st == Status::kDeleted ? Status::kNotExists : st;
} catch (...) {
  return StatusFromCurrentException("memtable get failed");
}

namespace {
// Word-order prefix fast path for 9-byte fixed-width memcomparable keys.
inline uint64_t LoadU64(std::string_view s) noexcept {
  uint64_t v = 0;
  std::memcpy(&v, s.data(), sizeof(v));
  return v;
}

inline bool MemKeyLess(std::string_view a, std::string_view b) {
  if (a.size() >= 8 && b.size() >= 8) {
    const uint64_t x = htobe64(LoadU64(a)), y = htobe64(LoadU64(b));
    if (x != y) {
      return x < y;
    }
  }
  return a < b;
}

inline bool MemKeyEq(std::string_view a, std::string_view b) {
  if (a.size() == 9 && b.size() == 9) {
    return LoadU64(a) == LoadU64(b) && a[8] == b[8];
  }
  return a == b;
}

template <typename... Vecs>
void ClearIfNonNull(Vecs*... vecs) noexcept {
  (..., [&] {
    if (vecs != nullptr) {
      vecs->clear();
    }
  }());
}

// Issue 2525: retain up to kMaxKeptVersionsPerKey prior versions (newest-first)
// on in-generation overwrites in global-version mode. Caller holds shard lock.
constexpr size_t kMaxKeptVersionsPerKey = 16;

void PushPriorVersions(SkipList& list, std::string_view key, RowEntry& fresh) {
  if (fresh.version == 0) {
    return;
  }
  list.VisitMutable(key, [&](RowEntry& prev) {
    const size_t keep =
        std::min(prev.older_versions.size(), kMaxKeptVersionsPerKey - 1);
    std::vector<RowEntry> chain;
    chain.reserve(1 + keep);
    std::vector<RowEntry> history = std::move(prev.older_versions);
    RowEntry stolen = std::move(prev);
    stolen.older_versions.clear();
    chain.push_back(std::move(stolen));
    for (size_t i = 0; i < keep; ++i) {
      chain.push_back(std::move(history[i]));
    }
    fresh.older_versions = std::move(chain);
  });
}

template <typename ShardT>
void UpsertVersioned(ShardT& s, std::string_view key, Row row, bool deleted,
                     bool global_ver) {
  std::scoped_lock lk(s.lock);
  RowEntry entry(std::move(row), deleted, global_ver ? NextGlobalVersion() : 0);
  PushPriorVersions(s.active, key, entry);
  s.active.Upsert(key, std::move(entry));
}

template <typename ShardT>
const RowEntry* FindInShardLocked(const ShardT& s, std::string_view key) {
  const RowEntry* e = s.active.Find(key);
  return (e == nullptr && s.draining) ? s.sealed.Find(key) : e;
}
}  // namespace

Status MemTable::Lookup(std::string_view key, Row* row_out) const try {
  if (row_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "MemTable::Lookup requires an output row");
  }
  const Shard& s = ShardFor(key);
  std::scoped_lock lk(s.lock);
  const RowEntry* e = FindInShardLocked(s, key);
  if (e == nullptr || e->is_deleted) {
    return e == nullptr ? Status::kNotExists : Status::kDeleted;
  }
  *row_out = e->row;
  return Status::kSuccess;
} catch (...) {
  return StatusFromCurrentException("memtable lookup failed");
}

// Merge-walk sealed (older) and active (newer) under shard lock, emitting the
// newest version <= max_visible_version (0 = always visible), incl. tombstones.
std::vector<std::pair<std::string, RowEntry>> MemTable::SnapshotShard(
    const Shard& s, uint64_t max_visible_version) {
  std::vector<std::pair<std::string, RowEntry>> out;
  out.reserve(s.active.Size() + s.sealed.Size());
  const auto visible_of =
      [max_visible_version](const RowEntry& head) -> const RowEntry* {
    const auto vis = [max_visible_version](const RowEntry& e) {
      return e.version == 0 || e.version <= max_visible_version;
    };
    if (vis(head)) {
      return &head;
    }
    const auto it = std::ranges::find_if(head.older_versions, vis);
    return it != head.older_versions.end() ? &*it : nullptr;
  };
  const auto advance_vis = [&](SkipList::ConstIterator& i) -> const RowEntry* {
    while (i.Valid()) {
      if (const RowEntry* v = visible_of(i.Entry()); v != nullptr) {
        return v;
      }
      i.Next();
    }
    return nullptr;
  };
  auto ai = s.active.Begin(), si = s.sealed.Begin();
  for (;;) {
    const RowEntry* av = advance_vis(ai);
    const RowEntry* sv = advance_vis(si);
    if (av == nullptr && sv == nullptr) {
      break;
    }
    const bool take_active =
        av != nullptr && (sv == nullptr || !MemKeyLess(si.Key(), ai.Key()));
    auto& it = take_active ? ai : si;
    auto& other = take_active ? si : ai;
    const RowEntry* vis = take_active ? av : sv;
    const bool dup = other.Valid() && MemKeyEq(other.Key(), it.Key());
    out.emplace_back(std::string(it.Key()),
                     RowEntry(vis->row, vis->is_deleted, vis->version));
    it.Next();
    if (dup) {
      other.Next();
    }
  }
  return out;
}

std::vector<std::pair<std::string, RowEntry>> MemTable::Snapshot(
    uint64_t max_visible_version) const {
  using Item = std::pair<std::string, RowEntry>;
  using Vec = std::vector<Item>;
  constexpr auto kShards = static_cast<size_t>(kNumShards);
  std::vector<Vec> per_shard(kShards);
  size_t total = 0;
  for (size_t i = 0; i < kShards; ++i) {
    std::scoped_lock lk(shards_[i].lock);
    per_shard[i] = SnapshotShard(shards_[i], max_visible_version);
    total += per_shard[i].size();
  }
  Vec out;
  out.reserve(total);
  using Cursor = std::pair<Item*, Item*>;
  std::vector<Cursor> cursors;
  cursors.reserve(kShards);
  for (auto& v : per_shard) {
    if (!v.empty()) {
      cursors.emplace_back(v.data(), v.data() + v.size());
    }
  }
  const auto key_gt = [](const Cursor& a, const Cursor& b) {
    return MemKeyLess(b.first->first, a.first->first);
  };
  std::make_heap(cursors.begin(), cursors.end(), key_gt);
  while (!cursors.empty()) {
    std::pop_heap(cursors.begin(), cursors.end(), key_gt);
    Cursor& cur = cursors.back();
    out.push_back(std::move(*cur.first++));
    if (cur.first != cur.second) {
      std::push_heap(cursors.begin(), cursors.end(), key_gt);
    } else {
      cursors.pop_back();
    }
  }
  return out;
}

bool MemTable::Contains(std::string_view key) const {
  const Shard& s = ShardFor(key);
  std::scoped_lock lk(s.lock);
  const RowEntry* e = FindInShardLocked(s, key);
  return e != nullptr && !e->is_deleted;
}

size_t MemTable::Size() const {
  size_t n = 0;
  for (const Shard& s : shards_) {
    std::scoped_lock lk(s.lock);
    n += s.active.Size() + s.sealed.Size();
  }
  return n;
}

Status MemTable::SyncIfRequested(bool sync) {
  if (!sync) {
    return Status::kSuccess;
  }
  // T4191: sync=true fires durability_fn_ and discards the generated Sync run.
  std::vector<char> blob;
  std::vector<uint32_t> kr;
  std::vector<uint32_t> rr;
  size_t gen = 0;
  return Sync(&blob, &kr, &rr, &gen);
}

Status MemTable::Put(const Row& r, bool sync) try {
  const slot_t kci = schema_.KeyColumnIndex();
  for (size_t vi = 0; vi < r.values_.size(); ++vi) {
    const Value& v = r.values_[vi];
    if ((v.type == ValueType::kVarChar || v.type == ValueType::kBytes) &&
        v.RawBytesView().size() > std::numeric_limits<bin_size_t>::max()) {
      return Status::kTooBigData;
    }
    if (v.type == ValueType::kNull && vi == kci) {
      return Status::kUnknownType;
    }
    switch (v.type) {
      case ValueType::kNull:
      case ValueType::kInt64:
      case ValueType::kVarChar:
      case ValueType::kDouble:
      case ValueType::kDate:
      case ValueType::kArray:
      case ValueType::kBytes:
      case ValueType::kStruct:
      case ValueType::kNumeric:
        break;
      default:
        return Status::kUnknownType;
    }
  }
  if (r.values_.size() >= 0x8000) {
    return Status::kTooBigData;
  }
  if (r.values_.size() != schema_.ColumnCount() || r.values_.size() <= kci) {
    return Status::kCorruption;
  }
  RETURN_IF_FAIL(r.CheckSerializable());
  std::array<char, 9> kbuf{};
  std::string kstr;
  std::string_view key;
  const Value& kv = r.values_[key_idx_];
  if (fixed_key_ &&
      (kv.type == ValueType::kInt64 || kv.type == ValueType::kDouble ||
       kv.type == ValueType::kDate)) {
    const size_t klen =
        kv.type != key_type_
            ? kv.EncodeMemcomparableFormatTo(kbuf.data())
            : (key_type_ == ValueType::kInt64
                   ? (kv.IsUnsigned() ? EncodeMemcomparableFormatUint64To(
                                            kbuf.data(), kv.value.int_value)
                                      : EncodeMemcomparableFormatIntegerTo(
                                            kbuf.data(), kv.value.int_value))
                   : EncodeMemcomparableFormatDoubleTo(kbuf.data(),
                                                       kv.value.double_value));
    key = std::string_view(kbuf.data(), klen);
  } else {
    kstr = r.EncodeKeyMemcomparableFormat(schema_);
    key = kstr;
  }
  UpsertVersioned(ShardFor(key), key, r, false, global_version_mode_);
  return SyncIfRequested(sync);
} catch (...) {
  return StatusFromCurrentException("memtable put failed");
}

Status MemTable::Delete(std::string_view key, bool sync) try {
  UpsertVersioned(ShardFor(key), key, Row{}, true, global_version_mode_);
  return SyncIfRequested(sync);
} catch (...) {
  return StatusFromCurrentException("memtable delete failed");
}

Status MemTable::Sync(std::vector<char>* blob_out,
                      std::vector<uint32_t>* key_run_out,
                      std::vector<uint32_t>* row_run_out,
                      size_t* generation_out,
                      std::vector<uint8_t>* deleted_out) try {
  if (blob_out == nullptr || key_run_out == nullptr || row_run_out == nullptr ||
      generation_out == nullptr) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "MemTable::Sync requires blob, key, row and generation outputs");
  }
  const auto clear_outputs = [&] {
    ClearIfNonNull(blob_out, key_run_out, row_run_out, deleted_out);
  };
  const std::thread::id self_tid = std::this_thread::get_id();
  if (sync_owner_thread_.load(std::memory_order_acquire) == self_tid) {
    clear_outputs();
    return StatusError(StatusCode::kConflicts,
                       "re-entrant MemTable::Sync from durability callback");
  }
  std::scoped_lock flush_lk(flush_mutex_);
  sync_owner_thread_.store(self_tid, std::memory_order_release);
  const ScopeExit owner_guard([this] {
    sync_owner_thread_.store(std::thread::id{}, std::memory_order_release);
  });

  // Phase 1: seal active lists under brief per-shard locks; keep any leftover
  // sealed data from a failed/kNoSpace Sync ahead of active.
  size_t pending = 0;
  for (Shard& s : shards_) {
    std::scoped_lock lk(s.lock);
    if (s.sealed.Empty() && !s.active.Empty()) {
      s.active.Swap(s.sealed);
      s.draining = true;
    }
    pending += s.sealed.Size();
  }
  clear_outputs();
  if (pending == 0) {
    *generation_out = generation_;
    return Status::kSuccess;
  }

  // Phase 2: 16-way heap merge of immutable sealed lists with shard locks free.
  std::vector<SkipList::ConstIterator> heap;
  heap.reserve(static_cast<size_t>(kNumShards));
  blob_out->reserve(pending * 64);
  key_run_out->reserve(pending);
  row_run_out->reserve(pending);
  const auto key_gt = [](const SkipList::ConstIterator& a,
                         const SkipList::ConstIterator& b) {
    return MemKeyLess(b.Key(), a.Key());
  };
  for (Shard& s : shards_) {
    if (!s.sealed.Empty()) {
      heap.push_back(s.sealed.Begin());
    }
  }
  std::make_heap(heap.begin(), heap.end(), key_gt);
  const size_t drain_budget =
      std::min(drain_budget_.load(std::memory_order_relaxed),
               size_t{std::numeric_limits<uint32_t>::max()});
  while (!heap.empty()) {
    std::pop_heap(heap.begin(), heap.end(), key_gt);
    auto& cur = heap.back();
    const std::string_view key = cur.Key();
    const RowEntry& entry = cur.Entry();
    const size_t row_size = entry.is_deleted ? 0 : entry.row.Size();
    const size_t row_bytes = entry.is_deleted ? 0 : row_size + sizeof(uint32_t);
    if (blob_out->size() + key.size() + 16 + row_bytes > drain_budget) {
      clear_outputs();
      return Status::kNoSpace;
    }
    const size_t key_start = blob_out->size();
    const auto key_off = static_cast<uint32_t>(key_start);
    const uint32_t be_len = htobe32(static_cast<uint32_t>(key.size()));
    const size_t row_start = key_start + sizeof(uint32_t) + key.size();
    blob_out->resize(row_start + row_size);
    std::memcpy(blob_out->data() + key_start, &be_len, sizeof(be_len));
    if (!key.empty()) {
      std::memcpy(blob_out->data() + key_start + sizeof(be_len), key.data(),
                  key.size());
    }
    if (!entry.is_deleted) {
      entry.row.Serialize(blob_out->data() + row_start);
    }
    key_run_out->push_back(key_off);
    row_run_out->push_back(entry.is_deleted ? key_off
                                            : static_cast<uint32_t>(row_start));
    if (deleted_out != nullptr) {
      deleted_out->push_back(entry.is_deleted ? 1 : 0);
    }
    cur.Next();
    if (cur.Valid()) {
      std::push_heap(heap.begin(), heap.end(), key_gt);
    } else {
      heap.pop_back();
    }
  }

  // Snapshot (fn, ctx) before invoking fn so it can re-register itself.
  DurabilityFn durability_fn = nullptr;
  void* durability_ctx = nullptr;
  {
    std::scoped_lock cb_lk(durability_mu_);
    durability_fn = durability_fn_;
    durability_ctx = durability_ctx_;
  }
  if (durability_fn != nullptr) {
    try {
      durability_fn(blob_out->data(), blob_out->size(), durability_ctx);
    } catch (const std::exception& e) {
      clear_outputs();
      return StatusError(
          StatusCode::kIOError,
          std::string("WAL durability hook failed: ") + e.what());
    } catch (...) {
      clear_outputs();
      return StatusError(StatusCode::kIOError, "WAL durability hook failed");
    }
  }
  // Phase 3: release drained arenas only after durability succeeded.
  for (Shard& s : shards_) {
    std::scoped_lock lk(s.lock);
    s.draining = false;
    s.sealed.Clear();
  }
  *generation_out = global_version_mode_ ? NextGlobalVersion() : generation_++;
  return Status::kSuccess;
} catch (...) {
  ClearIfNonNull(blob_out, key_run_out, row_run_out, deleted_out);
  return StatusFromCurrentException("memtable sync failed");
}

}  // namespace tinylamb
