/**
 * Copyright 2023 KUMAZAKI Hiroki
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

#include "transaction/transaction.hpp"

#include <array>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <new>
#include <queue>
#include <ranges>
#include <stdexcept>
#include <tuple>

#include "common/exception_status.hpp"
#include "common/platform/process.hpp"
#include "common/serdes.hpp"
#include "common/unwind_guard.hpp"
#include "page/page_manager.hpp"
#include "recovery/logger.hpp"

namespace tinylamb {

namespace {
using Clock = std::chrono::steady_clock;
using Ms = std::chrono::milliseconds;
using Ns = std::chrono::nanoseconds;
constexpr auto kRlx = std::memory_order_relaxed;
constexpr auto kAcq = std::memory_order_acquire;
constexpr auto kRel = std::memory_order_release;

template <typename T, typename U>
void AssignIf(T* out, U&& val) noexcept {
  if (out != nullptr) {
    *out = std::forward<U>(val);
  }
}

template <typename C>
void FreeContainer(C& c) noexcept {
  C().swap(c);
}

size_t SatSub(size_t a, size_t b) noexcept { return a > b ? a - b : 0; }

int64_t NowNs() noexcept {
  return std::chrono::duration_cast<Ns>(Clock::now().time_since_epoch())
      .count();
}

template <typename Fn>
bool TryNoexceptLog(const char* what, txn_id_t id, Fn&& fn) noexcept {
  try {
    fn();
    return true;
  } catch (const std::exception& e) {
    (void)std::fprintf(stderr, "tinylamb: %s failed (txn %llu): %s\n", what,
                       static_cast<unsigned long long>(id), e.what());
  } catch (...) {
    (void)std::fprintf(stderr, "tinylamb: %s failed (txn %llu): unknown\n",
                       what, static_cast<unsigned long long>(id));
  }
  return false;
}

template <typename Range>
Status WritePackedRowPositions(SpillSegmentWriter* writer, const Range& range,
                               uint64_t* bytes_written_out) {
  constexpr size_t kBatch = 512;
  std::array<char, kBatch * RowPosition::Size()> buf{};
  size_t n = 0;
  auto flush = [&]() -> Status {
    if (n == 0) {
      return Status::kSuccess;
    }
    const size_t bytes = n * RowPosition::Size();
    RETURN_IF_FAIL(writer->Write(buf.data(), bytes));
    if (bytes_written_out != nullptr) {
      *bytes_written_out += bytes;
    }
    n = 0;
    return Status::kSuccess;
  };
  for (const RowPosition& rp : range) {
    char* dst = buf.data() + (n * RowPosition::Size());
    SerializePID(dst, rp.page_id);
    SerializeSlot(dst + sizeof(rp.page_id), rp.slot);
    if (++n == kBatch) {
      RETURN_IF_FAIL(flush());
    }
  }
  return flush();
}

template <typename Fn>
bool ForEachLsmBatchPrefix(std::string_view packed, Fn&& fn,
                           uint32_t* count_out = nullptr) {
  if (packed.size() < sizeof(uint32_t)) {
    return false;
  }
  uint32_t count = 0;
  std::memcpy(&count, packed.data(), sizeof(count));
  if (count == 0 || count > LogRecord::kMaxLsmBatchKeys) {
    return false;
  }
  AssignIf(count_out, count);
  size_t off = sizeof(uint32_t);
  for (uint32_t i = 0; i < count; ++i) {
    if (off + sizeof(uint16_t) > packed.size()) {
      return false;
    }
    const auto len = static_cast<size_t>(
        static_cast<unsigned char>(packed[off]) |
        (static_cast<unsigned>(static_cast<unsigned char>(packed[off + 1]))
         << 8U));
    off += sizeof(uint16_t);
    if (off + len > packed.size() || !fn(i, packed.substr(off, len))) {
      return false;
    }
    off += len;
  }
  return off == packed.size();
}

template <typename Vec>
void DrainInlinePrefix(Vec& vec, size_t n, size_t cap) noexcept {
  if (n > 0 && vec.size() >= n) {
    vec.erase(vec.begin(), vec.begin() + static_cast<std::ptrdiff_t>(n));
    if (vec.empty() && vec.capacity() > cap * 2) {
      FreeContainer(vec);
    }
  }
}

void AbortWriter(std::unique_ptr<SpillSegmentWriter>& w) noexcept {
  if (w != nullptr) {
    w->Abort();  // NOLINT(bugprone-unused-return-value)
    w.reset();
  }
}

template <typename Fn>
Status CatchLogPrep(Fn&& fn) {
  try {
    fn();
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory preparing WAL log record");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "WAL log record exceeds maximum size");
  }
}

std::atomic<int64_t>& StatementTimeoutOverrideMs() noexcept {
  static std::atomic<int64_t> val{-1};
  return val;
}

Status CheckDeadlineNs(int64_t deadline) {
  if (deadline != 0 && NowNs() >= deadline) {
    return StatusError(StatusCode::kQueryCanceled,
                       "statement timeout exceeded");
  }
  return Status::kSuccess;
}

int64_t DeadlineFromMs(int64_t ms) noexcept {
  int64_t delta = 0;
  int64_t deadline = 0;
  if (ms <= 0) {
    return 0;
  }
  if (__builtin_mul_overflow(ms, INT64_C(1000000), &delta) || delta < 0 ||
      __builtin_add_overflow(NowNs(), delta, &deadline)) {
    return INT64_MAX;
  }
  return deadline;
}
}  // namespace

TransactionWriteSet::TransactionWriteSet() = default;
TransactionWriteSet::~TransactionWriteSet() { clear(); }

void TransactionWriteSet::MoveFrom(TransactionWriteSet&& o) noexcept {
  small_ = std::move(o.small_);
  spill_ = std::move(o.spill_);
  spill_tail_ = std::move(o.spill_tail_);
  spill_store_ = std::move(o.spill_store_);
  segment_writer_ = std::move(o.segment_writer_);
  spill_segment_id_ =
      std::exchange(o.spill_segment_id_, kInvalidSpillSegmentId);
  mem_charge_ = std::move(o.mem_charge_);
  total_count_ = std::exchange(o.total_count_, 0);
  spilled_ = std::exchange(o.spilled_, false);
  disk_spilled_ = std::exchange(o.disk_spilled_, false);
}

TransactionWriteSet::TransactionWriteSet(TransactionWriteSet&& o) noexcept {
  MoveFrom(std::move(o));
}

TransactionWriteSet& TransactionWriteSet::operator=(
    TransactionWriteSet&& o) noexcept {
  if (this != &o) {
    clear();
    MoveFrom(std::move(o));
  }
  return *this;
}

bool TransactionWriteSet::contains(const value_type& value) const {
  if (disk_spilled_) {
    return std::ranges::any_of(
        spill_tail_, [&value](const RowPosition& rp) { return rp == value; });
  }
  if (spilled_) {
    return spill_.contains(value);
  }
  const auto it = std::lower_bound(small_.begin(), small_.end(), value, Less{});
  return it != small_.end() && *it == value;
}

TransactionWriteSet::size_type TransactionWriteSet::erase_if(
    const std::function<bool(const RowPosition&)>& predicate) {
  size_type removed = 0;
  if (disk_spilled_) {
    removed = std::erase_if(spill_tail_, predicate);
  } else if (spilled_) {
    removed = std::erase_if(spill_, predicate);
    if (removed > 0) {
      mem_charge_.Release(removed * kEntryChargeBytes);
    }
  } else {
    removed = std::erase_if(small_, predicate);
  }
  total_count_ = SatSub(total_count_, removed);
  return removed;
}

Status TransactionWriteSet::FlushTailToWriter(uint64_t* spilled_bytes_out) {
  if (spill_tail_.empty() || segment_writer_ == nullptr) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(WritePackedRowPositions(segment_writer_.get(), spill_tail_,
                                         spilled_bytes_out));
  spill_tail_.clear();
  return Status::kSuccess;
}

bool TransactionWriteSet::TryInsert(const value_type& value,
                                    const std::shared_ptr<SpillStore>& store,
                                    size_t max_in_memory_entries,
                                    uint64_t* spilled_bytes_out,
                                    bool* initial_spill_out,
                                    Status* error_out) {
  AssignIf(spilled_bytes_out, uint64_t{0});
  AssignIf(initial_spill_out, false);
  AssignIf(error_out, Status::kSuccess);
  const auto fail = [&](Status st) {
    AssignIf(error_out, std::move(st));
    return false;
  };
  const auto no_store = [&] {
    return fail(StatusError(
        StatusCode::kMemoryLimitExceeded,
        "transaction write-set/version payload exceeds the query memory "
        "limit and no spill store is configured (pool=query)"));
  };
  const auto try_alloc = [&](auto&& fn, size_t release_on_fail = 0) {
    try {
      fn();
      return true;
    } catch (const std::bad_alloc&) {
      if (release_on_fail > 0) {
        mem_charge_.Release(release_on_fail);
      }
      return fail(Status::kMemoryLimitExceeded);
    }
  };
  if (disk_spilled_) {
    if (spill_tail_.size() >= kSpillTailCapacity) {
      if (const Status st = FlushTailToWriter(spilled_bytes_out); !st.ok()) {
        return fail(st);
      }
    }
    if (!try_alloc([&] { spill_tail_.push_back(value); })) {
      return false;
    }
    ++total_count_;
    return true;
  }
  auto to_disk = [&](const auto& entries) -> bool {
    if (store == nullptr) {
      return no_store();
    }
    // Reserve spill-buffer charge before mutating small_/spill_ so a failure
    // never strands write intents.
    ProcessMemoryCharge spill_charge(MemoryPoolKind::kTx, 0);
    if (!spill_charge.TryAdd(
            kSpillBufferBytes + (kSpillTailCapacity * RowPosition::Size()),
            false)) {
      return fail(
          StatusError(StatusCode::kMemoryLimitExceeded,
                      "cannot reserve transaction write-set spill buffer"));
    }
    std::vector<RowPosition> tail;
    if (!try_alloc([&] {
          tail.reserve(kSpillTailCapacity);
          segment_writer_ = std::make_unique<SpillSegmentWriter>(
              store.get(), kSpillBufferBytes);
        })) {
      segment_writer_.reset();
      return false;
    }
    if (const Status st = segment_writer_->EnsureOpen(); !st.ok()) {
      segment_writer_.reset();
      return fail(st);
    }
    spill_store_ = store;
    spill_segment_id_ = segment_writer_->SegmentId();
    uint64_t written = 0;
    if (const Status st =
            WritePackedRowPositions(segment_writer_.get(), entries, &written);
        !st.ok()) {
      AbortWriter(segment_writer_);
      spill_segment_id_ = kInvalidSpillSegmentId;
      spill_store_.reset();
      return fail(st);
    }
    FreeContainer(small_);
    FreeContainer(spill_);
    mem_charge_ = std::move(spill_charge);
    spilled_ = false;
    disk_spilled_ = true;
    AssignIf(initial_spill_out, true);
    if (spilled_bytes_out != nullptr) {
      *spilled_bytes_out += written;
    }
    tail.push_back(value);
    spill_tail_.swap(tail);
    ++total_count_;
    return true;
  };
  if (spilled_) {
    if (spill_.contains(value)) {
      return true;
    }
    const bool over = spill_.size() >= max_in_memory_entries;
    const bool charged = !over && mem_charge_.TryAdd(kEntryChargeBytes, false);
    if ((over || !charged) && store != nullptr) {
      return to_disk(spill_);
    }
    if (!charged) {
      return no_store();
    }
    if (!try_alloc([&] { spill_.insert(value); }, kEntryChargeBytes)) {
      return false;
    }
    ++total_count_;
    return true;
  }
  const auto pos =
      std::lower_bound(small_.begin(), small_.end(), value, Less{});
  if (pos != small_.end() && *pos == value) {
    return true;
  }
  if (small_.size() <
      std::min(kSmallCapacity, std::max<size_t>(1, max_in_memory_entries))) {
    if (!try_alloc([&] { small_.insert(pos, value); })) {
      return false;
    }
    ++total_count_;
    return true;
  }
  if (small_.size() >= max_in_memory_entries && store != nullptr) {
    return to_disk(small_);
  }
  const size_t need = (small_.size() + 1) * kEntryChargeBytes;
  if (!mem_charge_.TryAdd(need, false)) {
    return store != nullptr ? to_disk(small_) : no_store();
  }
  if (!try_alloc(
          [&] {
            std::unordered_set<RowPosition> next(small_.begin(), small_.end());
            next.insert(value);
            spill_.swap(next);
          },
          need)) {
    return false;
  }
  FreeContainer(small_);
  spilled_ = true;
  ++total_count_;
  return true;
}

TransactionWriteSet::size_type TransactionWriteSet::erase(
    const value_type& value) {
  size_type n = 0;
  if (disk_spilled_) {
    n = std::erase(spill_tail_, value);
  } else if (spilled_) {
    n = spill_.erase(value);
    if (n > 0 && total_count_ > 0) {
      mem_charge_.Release(kEntryChargeBytes);
    }
  } else if (const auto it =
                 std::lower_bound(small_.begin(), small_.end(), value, Less{});
             it != small_.end() && *it == value) {
    small_.erase(it);
    n = 1;
  }
  total_count_ = SatSub(total_count_, n);
  return n;
}

Status TransactionWriteSet::ForEach(
    const std::function<Status(const RowPosition&)>& fn) {
  auto visit = [&](const auto& range) -> Status {
    for (const RowPosition& rp : range) {
      RETURN_IF_FAIL(fn(rp));
    }
    return Status::kSuccess;
  };
  if (!disk_spilled_) {
    return spilled_ ? visit(spill_) : visit(small_);
  }
  RETURN_IF_FAIL(visit(spill_tail_));
  SpillSegmentId seg_id = spill_segment_id_;
  if (segment_writer_ != nullptr) {
    ASSIGN_OR_RETURN(SpillSegmentId, finished, segment_writer_->Finish(false));
    seg_id = spill_segment_id_ = finished;
    segment_writer_.reset();
  }
  FreeContainer(spill_tail_);
  if (seg_id != kInvalidSpillSegmentId && spill_store_ != nullptr) {
    const auto store = spill_store_;
    SpillSegmentReader reader(store.get(), seg_id, kSpillBufferBytes);
    RETURN_IF_FAIL(reader.Open());
    constexpr size_t kRec = RowPosition::Size();
    std::array<char, 513 * kRec> buf{};
    size_t carry = 0;
    while (!reader.Eof()) {
      ASSIGN_OR_RETURN(size_t, bytes,
                       reader.ReadUpTo(buf.data() + carry, 512 * kRec));
      if (bytes == 0) {
        break;
      }
      const size_t total = carry + bytes;
      const size_t consumed = (total / kRec) * kRec;
      for (size_t off = 0; off < consumed; off += kRec) {
        RowPosition rp;
        rp.Deserialize(buf.data() + off);
        RETURN_IF_FAIL(fn(rp));
      }
      carry = total - consumed;
      if (carry > 0) {
        std::memmove(buf.data(), buf.data() + consumed, carry);
      }
    }
    if (carry != 0) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated packed RowPosition in write-set spill");
    }
    store->DropSegment(seg_id);
    spill_segment_id_ = kInvalidSpillSegmentId;
  }
  clear();
  return Status::kSuccess;
}

void TransactionWriteSet::clear() {
  FreeContainer(small_);
  FreeContainer(spill_);
  FreeContainer(spill_tail_);
  AbortWriter(segment_writer_);
  if (spill_segment_id_ != kInvalidSpillSegmentId && spill_store_ != nullptr) {
    spill_store_->DropSegment(spill_segment_id_);
  }
  spill_segment_id_ = kInvalidSpillSegmentId;
  spill_store_.reset();
  mem_charge_.ReleaseAll();
  total_count_ = 0;
  spilled_ = false;
  disk_spilled_ = false;
}

bool Transaction::MatchPendingLsmWrite(const LogRecord& rec, page_id_t root,
                                       std::string_view key, std::string* value,
                                       bool* deleted) {
  if (rec.pid != root) {
    return false;
  }
  if (rec.key == key &&
      (rec.type == LogType::kLsmPut || rec.type == LogType::kLsmDelete)) {
    *deleted = rec.type == LogType::kLsmDelete;
    *value = *deleted ? std::string() : rec.redo_data;
    return true;
  }
  if (rec.LsmBatchContainsKey(key)) {
    *deleted = false;
    value->clear();
    return true;
  }
  return false;
}

bool Transaction::FindPendingLsmWrite(page_id_t root, std::string_view key,
                                      std::string* value, bool* deleted) const {
  {
    std::scoped_lock guard(chain_mu_);
    if (!wal_reread_mode_) {
      return std::ranges::any_of(
          std::views::reverse(staged_records_), [&](const LogRecord& r) {
            return MatchPendingLsmWrite(r, root, key, value, deleted);
          });
    }
  }
  return tm_ != nullptr &&
         tm_->FindPendingLsmWriteViaWal(*this, root, key, value, deleted);
}

Status Transaction::ForEachPendingLsmWrite(
    page_id_t root, std::string_view key,
    const std::function<void(const LogRecord&)>& fn) const {
  const std::array<std::string_view, 1> keys{key};
  return ForEachPendingLsmWritesBatch(
      root, keys, [&](size_t /*idx*/, const LogRecord& r) { fn(r); });
}

Status Transaction::ForEachPendingLsmWritesBatch(
    page_id_t root, std::span<const std::string_view> keys,
    const std::function<void(size_t, const LogRecord&)>& fn) const {
  if (keys.empty() || !fn) {
    return Status::kSuccess;
  }
  {
    std::scoped_lock guard(chain_mu_);
    if (!wal_reread_mode_) {
      if (!staged_records_.empty()) {
        PendingLsmKeyMatcher matcher(keys);
        for (const LogRecord& record : staged_records_) {
          matcher.DispatchRecord(root, record, fn);
        }
      }
      return Status::kSuccess;
    }
  }
  return tm_ != nullptr
             ? tm_->ForEachPendingLsmWritesBatchViaWal(*this, root, keys, fn)
             : Status::kSuccess;
}

Transaction::SpilledSegmentHandle::SpilledSegmentHandle(
    std::shared_ptr<SpillStore> s, SpillSegmentId id)
    : store(std::move(s)),
      store_alive(store != nullptr ? store->LifetimeToken()
                                   : SpillStore::LifetimeTokenHandle{}),
      segment_id(id) {}

Transaction::SpilledSegmentHandle::~SpilledSegmentHandle() {
  SpillStore::DropSegmentIfAlive(store.get(), store_alive, segment_id);
}

Transaction::PendingWalState::~PendingWalState() {
  AbortWriter(own_lsns_writer);
  lsm_runs.clear();
  mem_charge.ReleaseAll();
}

bool Transaction::HasPendingWalStateForTest() const noexcept {
  std::scoped_lock g(chain_mu_);
  return pending_wal_state_ != nullptr;
}

bool Transaction::IsPendingWalDegradedForTest() const noexcept {
  std::scoped_lock g(chain_mu_);
  return pending_wal_state_ != nullptr && pending_wal_state_->degraded;
}

size_t Transaction::PendingWalLsmRunsForTest() const noexcept {
  std::scoped_lock g(chain_mu_);
  return pending_wal_state_ != nullptr ? pending_wal_state_->lsm_runs.size()
                                       : 0;
}

namespace {
template <typename WalStateT>
void DegradePendingWalStateImpl(std::mutex& chain_mu, WalStateT* pws) noexcept {
  if (pws == nullptr) {
    return;
  }
  std::remove_reference_t<decltype(pws->lsm_runs)> dropped_runs;
  decltype(pws->own_lsns_writer) old_writer;
  {
    std::scoped_lock guard(chain_mu);
    pws->DegradeInline();
    dropped_runs = std::move(pws->lsm_runs);
    pws->lsm_runs.clear();
    old_writer = std::move(pws->own_lsns_writer);
  }
  dropped_runs.clear();
  AbortWriter(old_writer);
  pws->mem_charge.ReleaseAll();
}
}  // namespace

void Transaction::ForcePendingWalDegradedForTest() noexcept {
  DegradePendingWalStateImpl(chain_mu_, pending_wal_state_.get());
}

uint64_t Transaction::HashPendingLsmKey(page_id_t root,
                                        std::string_view key) noexcept {
  return SplitMix64(
      HashCombine64(SplitMix64(static_cast<uint64_t>(root)), Fnv1a64(key)));
}

uint64_t Transaction::HashPendingLsmSplitKey(page_id_t root,
                                             std::string_view prefix,
                                             std::string_view suffix) noexcept {
  return SplitMix64(HashCombine64(SplitMix64(static_cast<uint64_t>(root)),
                                  Fnv1a64(suffix, Fnv1a64(prefix))));
}

Transaction::PendingLsmKeyMatcher::PendingLsmKeyMatcher(
    std::span<const std::string_view> keys) {
  sorted_.reserve(keys.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    sorted_.push_back({keys[i], i});
    max_key_len_ = std::max(max_key_len_, keys[i].size());
  }
  std::ranges::sort(sorted_);
  if (sorted_.size() > 16) {
    use_map_ = true;
    map_.reserve(sorted_.size());
    const auto total = static_cast<uint32_t>(sorted_.size());
    for (uint32_t pos = 0; pos < total;) {
      uint32_t end = pos + 1;
      while (end < total && sorted_[end].key == sorted_[pos].key) {
        ++end;
      }
      map_.emplace(sorted_[pos].key, IndexRange{.begin = pos, .end = end});
      pos = end;
    }
  }
}

Transaction::PendingLsmKeyMatcher::IndexRange
Transaction::PendingLsmKeyMatcher::Lookup(std::string_view key) const noexcept {
  if (use_map_) {
    const auto it = map_.find(key);
    return it == map_.end() ? IndexRange{} : it->second;
  }
  const auto lo = std::lower_bound(
      sorted_.begin(), sorted_.end(), key,
      [](const KeyEntry& e, std::string_view t) { return e.key < t; });
  auto hi = lo;
  while (hi != sorted_.end() && hi->key == key) {
    ++hi;
  }
  return {.begin = static_cast<uint32_t>(lo - sorted_.begin()),
          .end = static_cast<uint32_t>(hi - sorted_.begin())};
}

void Transaction::PendingLsmKeyMatcher::DispatchRecord(
    page_id_t root, const LogRecord& record,
    const std::function<void(size_t, const LogRecord&)>& fn) {
  if (record.pid != root || sorted_.empty()) {
    return;
  }
  auto emit = [&](uint32_t begin, uint32_t end, const LogRecord& r) {
    for (uint32_t i = begin; i < end; ++i) {
      fn(sorted_[i].index, r);
    }
  };
  if (record.type == LogType::kLsmPut || record.type == LogType::kLsmDelete) {
    const IndexRange r = Lookup(record.key);
    emit(r.begin, r.end, record);
    return;
  }
  const std::string_view suffix = record.key;
  if (record.type != LogType::kLsmPutBatch || suffix.size() > max_key_len_) {
    return;
  }
  batch_prefixes_scratch_.clear();
  uint32_t count = 0;
  const bool single = sorted_.front().key == sorted_.back().key;
  if (single && !sorted_.front().key.ends_with(suffix)) {
    return;
  }
  const std::string_view wanted =
      single ? sorted_.front().key.substr(
                   0, sorted_.front().key.size() - suffix.size())
             : std::string_view{};
  bool single_hit = false;
  const bool ok = ForEachLsmBatchPrefix(
      record.redo_data,
      [&](uint32_t i, std::string_view prefix) {
        if (i == 0 && !single) {
          if ((sorted_.size() <= 64 || sorted_.size() * 4 < count) &&
              !std::ranges::any_of(sorted_, [&](const KeyEntry& e) {
                return e.key.ends_with(suffix);
              })) {
            return false;
          }
          batch_prefixes_scratch_.reserve(count);
        }
        scratch_.assign(prefix);
        scratch_.append(suffix);
        if (i > 0 && !(prev_scratch_ < scratch_)) {
          return false;
        }
        prev_scratch_.swap(scratch_);
        if (single) {
          single_hit = single_hit || prefix == wanted;
        } else {
          batch_prefixes_scratch_.push_back(prefix);
        }
        return true;
      },
      &count);
  if (!ok) {
    return;
  }
  auto emit_put = [&](std::string_view key, uint32_t b, uint32_t e) {
    if (b < e) {
      LogRecord put = LogRecord::LsmPutLogRecord(record.prev_lsn, record.owner,
                                                 root, key, {});
      put.record_lsn = record.record_lsn;
      emit(b, e, put);
    }
  };
  if (single) {
    if (single_hit) {
      emit_put(sorted_.front().key, 0, static_cast<uint32_t>(sorted_.size()));
    }
    return;
  }
  for (const std::string_view prefix : batch_prefixes_scratch_) {
    scratch_.assign(prefix);
    scratch_.append(suffix);
    const IndexRange r = Lookup(scratch_);
    emit_put(scratch_, r.begin, r.end);
  }
}

void Transaction::AppendRecordToPendingWalStateLocked(PendingWalState* pws,
                                                      const LogRecord& record,
                                                      lsn_t rec_lsn) {
  if (pws == nullptr || pws->degraded || !IsWalPayloadType(record.type)) {
    return;
  }
  pws->own_lsns_inline.push_back(rec_lsn);
  if (record.type == LogType::kLsmPut || record.type == LogType::kLsmDelete) {
    pws->lsm_inline.push_back(
        {HashPendingLsmKey(record.pid, record.key), rec_lsn});
  } else if (record.type == LogType::kLsmPutBatch) {
    const size_t prev = pws->lsm_inline.size();
    if (!ForEachLsmBatchPrefix(
            record.redo_data, [&](uint32_t, std::string_view prefix) {
              pws->lsm_inline.push_back(
                  {HashPendingLsmSplitKey(record.pid, prefix, record.key),
                   rec_lsn});
              return true;
            })) {
      pws->lsm_inline.resize(prev);
    }
  }
}

size_t Transaction::ComputePendingWalResidentBytesLocked(
    const PendingWalState& pws) noexcept {
  size_t bytes =
      (pws.own_lsns_inline.capacity() * sizeof(lsn_t)) +
      (pws.lsm_inline.capacity() * sizeof(PendingLsmSlot)) +
      (pws.own_lsns_writer != nullptr ? pws.spill_writer_buf_bytes : 0);
  for (const SpilledLsmRun& run : pws.lsm_runs) {
    bytes += run.block_max_hashes.capacity() * sizeof(uint64_t);
  }
  return bytes;
}

StatusOr<Transaction::SpilledLsmRun> Transaction::CompactPendingLsmRuns(
    const std::shared_ptr<SpillStore>& store,
    const std::vector<SpilledLsmRun>& runs,
    const std::vector<PendingLsmSlot>& sorted_tail, size_t writer_buf_bytes) {
  struct MergeItem {
    PendingLsmSlot slot;
    size_t src{0};
    bool operator>(const MergeItem& o) const noexcept { return slot > o.slot; }
  };
  const size_t rbuf = std::max<size_t>(
      sizeof(PendingLsmSlot) * 32,
      std::min<size_t>(4096, writer_buf_bytes) & ~(sizeof(PendingLsmSlot) - 1));
  std::vector<SpillSegmentReader> readers;
  std::vector<size_t> rem;
  readers.reserve(runs.size());
  rem.reserve(runs.size());
  std::priority_queue<MergeItem, std::vector<MergeItem>, std::greater<>> heap;
  for (size_t i = 0; i < runs.size(); ++i) {
    if (runs[i].segment == nullptr || runs[i].entry_count == 0) {
      readers.emplace_back(store.get(), kInvalidSpillSegmentId, rbuf);
      rem.push_back(0);
      continue;
    }
    readers.emplace_back(runs[i].segment->store.get(),
                         runs[i].segment->segment_id, rbuf);
    RETURN_IF_FAIL(readers.back().Open());
    if (readers.back().TotalSize() !=
        runs[i].entry_count * sizeof(PendingLsmSlot)) {
      return StatusError(StatusCode::kCorrupt,
                         "pending LSM spill run size mismatch");
    }
    PendingLsmSlot first{};
    RETURN_IF_FAIL(readers.back().ReadPod(&first));
    rem.push_back(runs[i].entry_count - 1);
    heap.push({first, i});
  }
  size_t tail_pos = 0;
  if (!sorted_tail.empty()) {
    heap.push({sorted_tail[0], runs.size()});
    tail_pos = 1;
  }
  SpilledLsmRun out;
  if (heap.empty()) {
    return out;
  }
  SpillSegmentWriter writer(store.get(), writer_buf_bytes);
  RETURN_IF_FAIL(writer.EnsureOpen());
  std::array<PendingLsmSlot, kPendingLsmBlockSlots> chunk{};
  size_t len = 0;
  bool has_prev = false;
  PendingLsmSlot prev{};
  auto flush_chunk = [&]() -> Status {
    if (len == 0) {
      return Status::kSuccess;
    }
    out.block_max_hashes.push_back(chunk[len - 1].hash64);
    RETURN_IF_FAIL(writer.Write(chunk.data(), len * sizeof(PendingLsmSlot)));
    len = 0;
    return Status::kSuccess;
  };
  while (!heap.empty()) {
    const MergeItem top = heap.top();
    heap.pop();
    if (!has_prev || top.slot != prev) {
      if (!has_prev) {
        out.min_hash = top.slot.hash64;
      }
      out.max_hash = top.slot.hash64;
      ++out.entry_count;
      chunk[len++] = top.slot;
      if (len == kPendingLsmBlockSlots) {
        RETURN_IF_FAIL(flush_chunk());
      }
      prev = top.slot;
      has_prev = true;
    }
    if (top.src == runs.size()) {
      if (tail_pos < sorted_tail.size()) {
        heap.push({sorted_tail[tail_pos++], runs.size()});
      }
    } else if (rem[top.src] > 0) {
      PendingLsmSlot next{};
      RETURN_IF_FAIL(readers[top.src].ReadPod(&next));
      --rem[top.src];
      heap.push({next, top.src});
    }
  }
  RETURN_IF_FAIL(flush_chunk());
  ASSIGN_OR_RETURN(SpillSegmentId, seg_id, writer.Finish(false));
  try {
    out.segment = std::make_shared<const SpilledSegmentHandle>(store, seg_id);
  } catch (const std::bad_alloc&) {
    store->DropSegment(seg_id);
    return Status::kMemoryLimitExceeded;
  }
  return out;
}

void Transaction::FlushPendingWalStateOutsideLock(
    bool need_own_flush, bool need_lsm_flush,
    size_t wanted_charge_bytes) noexcept {
  std::vector<SpilledLsmRun> existing_runs;
  auto degrade = [&]() noexcept {
    existing_runs.clear();
    DegradePendingWalStateImpl(chain_mu_, pending_wal_state_.get());
  };
  auto reconcile = [&](size_t target) noexcept {
    PendingWalState* pws = pending_wal_state_.get();
    if (pws == nullptr || pws->degraded) {
      return;
    }
    const size_t cur = pws->mem_charge.Bytes();
    if (target > cur) {
      if (!pws->mem_charge.TryAdd(target - cur, false)) {
        degrade();
      }
    } else if (target < cur) {
      pws->mem_charge.Release(cur - target);
    }
  };
  try {
    if (!need_own_flush && !need_lsm_flush) {
      reconcile(wanted_charge_bytes);
      return;
    }
    if (write_set_spill_store_ == nullptr && tm_ != nullptr) {
      write_set_spill_store_ = tm_->GetOrCreateWriteSetSpillStore();
    }
    const std::shared_ptr<SpillStore> store = write_set_spill_store_;
    if (store == nullptr) {
      degrade();
      return;
    }
    std::vector<lsn_t> own_flush;
    std::vector<PendingLsmSlot> lsm_flush;
    size_t orig_lsm = 0, wbuf = 512, own_cap = 64, lsm_cap = 128;
    bool need_compact = false;
    {
      std::scoped_lock guard(chain_mu_);
      PendingWalState* pws = pending_wal_state_.get();
      if (pws == nullptr || pws->degraded) {
        return;
      }
      wbuf = pws->spill_writer_buf_bytes;
      own_cap = pws->own_lsn_inline_cap;
      lsm_cap = pws->lsm_inline_cap;
      if (need_own_flush) {
        own_flush = pws->own_lsns_inline;
      }
      if (need_lsm_flush && !pws->lsm_inline.empty()) {
        lsm_flush = pws->lsm_inline;
        orig_lsm = lsm_flush.size();
        need_compact = pws->lsm_runs.size() + 1 >= kMaxPendingLsmRuns;
        if (need_compact) {
          existing_runs = pws->lsm_runs;
        }
      }
    }
    if (!own_flush.empty()) {
      PendingWalState* pws = pending_wal_state_.get();
      if (pws == nullptr) {
        return;
      }
      if (pws->own_lsns_writer == nullptr) {
        pws->own_lsns_writer =
            std::make_unique<SpillSegmentWriter>(store.get(), wbuf);
        if (!pws->own_lsns_writer->EnsureOpen().ok()) {
          degrade();
          return;
        }
      }
      if (!pws->own_lsns_writer
               ->Write(own_flush.data(), own_flush.size() * sizeof(lsn_t))
               .ok()) {
        degrade();
        return;
      }
    }
    SpilledLsmRun new_run;
    if (!lsm_flush.empty()) {
      std::sort(lsm_flush.begin(), lsm_flush.end());
      lsm_flush.erase(std::unique(lsm_flush.begin(), lsm_flush.end()),
                      lsm_flush.end());
      auto run_or =
          CompactPendingLsmRuns(store, existing_runs, lsm_flush, wbuf);
      if (!run_or.HasValue()) {
        degrade();
        return;
      }
      new_run = run_or.MoveValue();
    }
    std::vector<SpilledLsmRun> dropped_runs;
    size_t target = wanted_charge_bytes;
    {
      std::scoped_lock guard(chain_mu_);
      PendingWalState* pws = pending_wal_state_.get();
      if (pws == nullptr || pws->degraded) {
        return;
      }
      DrainInlinePrefix(pws->own_lsns_inline, own_flush.size(), own_cap);
      if (orig_lsm > 0 && pws->lsm_inline.size() >= orig_lsm) {
        DrainInlinePrefix(pws->lsm_inline, orig_lsm, lsm_cap);
        if (need_compact) {
          dropped_runs = std::move(pws->lsm_runs);
          pws->lsm_runs.clear();
        }
        if (new_run.entry_count > 0) {
          pws->lsm_runs.push_back(std::move(new_run));
        }
      }
      target = ComputePendingWalResidentBytesLocked(*pws);
    }
    dropped_runs.clear();
    existing_runs.clear();
    reconcile(target);
  } catch (...) {
    degrade();
  }
}

std::ostream& operator<<(std::ostream& o, const TransactionStatus& t) {
  static constexpr std::array<const char*, 4> kNames{"Unknown", "Running",
                                                     "Committed", "Aborted"};
  const auto idx = static_cast<size_t>(t);
  return o << (idx < kNames.size() ? kNames[idx] : "Unknown");
}

Transaction::~Transaction() noexcept {
  cancel_ptr_.store(nullptr, kRel);
  FinishRunningNoexcept();
}

Status Transaction::UnwindAbortWithoutRecoveryNoexcept(
    Status* undo_error_out) noexcept {
  TransactionManager* const mgr = tm_;
  MarkAbortStarted();
  Status undo_err = Status::kSuccess;
  auto step = [&](const char* name, bool capture, auto&& fn) noexcept {
    try {
      fn();
    } catch (...) {
      failed_.store(true, kRel);
      if (name != nullptr) {
        const Status st = StatusFromCurrentException(name);
        LOG(ERROR) << name << " threw without recovery (txn " << txn_id_
                   << "): " << st;
        if (capture && undo_err.ok()) {
          undo_err = st;
        }
      }
    }
  };
  step(nullptr, false, [&] { mgr->RemoveWaitForEdgesOf(txn_id_); });
  if (HasLogRecord() && mgr->page_manager_ != nullptr) {
    mgr->fail_stop_.store(true, kRel);
  }
  if (mgr->page_manager_ != nullptr && !staged_records_.empty()) {
    try {
      undo_err =
          mgr->page_manager_->ApplyTransactionAbort(txn_id_, staged_records_);
      if (!undo_err.ok()) {
        LOG(ERROR) << "transaction abort undo failed: " << undo_err;
        mgr->fail_stop_.store(true, kRel);
      }
    } catch (...) {
      undo_err = StatusError(StatusCode::kRuntimeError,
                             "abort undo threw without recovery");
      failed_.store(true, kRel);
      mgr->fail_stop_.store(true, kRel);
    }
  }
  TransactionManager::ClearTxnStagedWalState(*this);
  step("AbortVersions", true, [&] { mgr->AbortVersions(*this); });
  if (mgr->page_manager_ != nullptr) {
    step("AbortOutOfLineValues", false,
         [&] { mgr->page_manager_->AbortOutOfLineValues(txn_id_); });
  }
  status_.store(TransactionStatus::kAborted, kRel);
  step(nullptr, false, [&] { mgr->ForgetTransaction(*this); });
  AssignIf(undo_error_out, std::move(undo_err));
  return HasLogRecord() ? Status::kRuntimeError : Status::kSuccess;
}

void Transaction::FinishRunningNoexcept() noexcept {
  if (!IsFinished()) {
    if (tm_ != nullptr) {
      if (tm_->recovery_ != nullptr) {
        try {
          if (const Status st = tm_->Abort(*this); !st.ok()) {
            LOG(ERROR) << "automatic transaction abort failed: " << st;
          }
        } catch (...) {
          failed_.store(true, kRel);
        }
      }
      if (!IsFinished()) {
        std::ignore = UnwindAbortWithoutRecoveryNoexcept(nullptr);
      }
    } else {
      status_.store(TransactionStatus::kAborted, kRel);
    }
  }
  FinalizeFinishHooks();
}

void Transaction::AddFinishHook(std::shared_ptr<TransactionFinishHook> hook) {
  if (hook == nullptr) {
    return;
  }
  {
    std::scoped_lock lock(finish_hooks_mu_);
    if (!finish_hooks_finalized_.load(kRlx)) {
      finish_hooks_.push_back(std::move(hook));
      return;
    }
  }
  const TransactionStatus s = status_.load(kAcq);
  if (s == TransactionStatus::kCommitted || s == TransactionStatus::kAborted) {
    hook->OnTransactionFinished(s);
  }
}

void Transaction::FinalizeFinishHooks() noexcept {
  if (!IsFinished()) {
    return;
  }
  std::vector<std::shared_ptr<TransactionFinishHook>> hooks;
  {
    std::scoped_lock lock(finish_hooks_mu_);
    if (finish_hooks_finalized_.exchange(true, kRlx)) {
      return;
    }
    hooks.swap(finish_hooks_);
  }
  const TransactionStatus s = status_.load(kAcq);
  for (const auto& hook : hooks) {
    if (hook != nullptr) {
      TryNoexceptLog("transaction finish hook", txn_id_,
                     [&] { hook->OnTransactionFinished(s); });
    }
  }
}

Transaction::Transaction(txn_id_t txn_id, TransactionManager* tm,
                         bool read_only)
    : txn_id_(txn_id),
      shard_epoch_(NextShardEpoch()),
      tm_(tm),
      read_only_(read_only),
      status_(TransactionStatus::kRunning) {}

void Transaction::MoveStateFrom(Transaction&& o) noexcept {
  auto cp_rlx = [](auto& d, auto& s) { d.store(s.load(kRlx), kRlx); };
  auto cp_ar = [](auto& d, auto& s) { d.store(s.load(kAcq), kRel); };
  txn_id_ = o.txn_id_;
  snapshot_ts_ = o.snapshot_ts_;
  read_set_ = std::move(o.read_set_);
  write_set_spill_store_ = std::move(o.write_set_spill_store_);
  recycled_page_allocations_ = std::move(o.recycled_page_allocations_);
  mutated_index_roots_ = std::move(o.mutated_index_roots_);
  mutated_incarnations_ = std::move(o.mutated_incarnations_);
  layout_generation_checks_ = std::move(o.layout_generation_checks_);
  live_incarnation_checks_ = std::move(o.live_incarnation_checks_);
  index_undo_reservations_ = std::move(o.index_undo_reservations_);
  staged_records_ = std::move(o.staged_records_);
  wal_reread_mode_ = std::exchange(o.wal_reread_mode_, false);
  pending_wal_state_ = std::move(o.pending_wal_state_);
  staged_bytes_ = std::exchange(o.staged_bytes_, 0);
  staged_charge_ = std::move(o.staged_charge_);
  read_set_count_ = std::exchange(o.read_set_count_, 0);
  shard_epoch_ = NextShardEpoch();
  o.shard_epoch_ = 0;
  version_read_caches_ = std::move(o.version_read_caches_);
  serialization_scratch_ = std::move(o.serialization_scratch_);
  finish_hooks_ = std::move(o.finish_hooks_);
  tm_ = o.tm_;
  read_only_ = o.read_only_;
  cancel_state_ = std::move(o.cancel_state_);
  cancel_ptr_.store(cancel_state_.get(), kRel);
  o.cancel_ptr_.store(nullptr, kRel);
  intent_wait_failure_ = o.intent_wait_failure_;
  write_set_failure_status_ = std::move(o.write_set_failure_status_);
  cp_ar(write_epoch_, o.write_epoch_);
  cp_ar(finish_hooks_finalized_, o.finish_hooks_finalized_);
  cp_ar(failed_, o.failed_);
  cp_ar(durability_dependence_, o.durability_dependence_);
  cp_ar(wounded_, o.wounded_);
  cp_ar(canceled_, o.canceled_);
  cp_ar(abort_started_ns_, o.abort_started_ns_);
  cp_ar(catalog_dirty_, o.catalog_dirty_);
  cp_rlx(prev_lsn_, o.prev_lsn_);
  cp_rlx(first_lsn_, o.first_lsn_);
  cp_rlx(has_log_, o.has_log_);
  cp_rlx(prev_end_lsn_, o.prev_end_lsn_);
  cp_rlx(status_, o.status_);
  cp_rlx(statement_timeout_ms_, o.statement_timeout_ms_);
  cp_rlx(statement_deadline_ns_, o.statement_deadline_ns_);
  cp_rlx(debug_phase_, o.debug_phase_);
  cp_rlx(debug_tid_, o.debug_tid_);
  if (o.tm_ != nullptr) {
    o.tm_->MoveActiveTransaction(&o, this);
  }
  o.tm_ = nullptr;
  o.finish_hooks_.clear();
  o.finish_hooks_finalized_ = true;
  o.wounded_.store(false, kRel);
  if (o.canceled_.exchange(false, std::memory_order_acq_rel)) {
    Cancel();
  }
  o.abort_started_ns_.store(0, kRel);
  o.catalog_dirty_.store(false, kRel);
}

Transaction::Transaction(Transaction&& o) noexcept
    : read_state_mutex_(std::move(o.read_state_mutex_)),
      write_set_(std::move(o.write_set_)) {
  MoveStateFrom(std::move(o));
}

Transaction& Transaction::operator=(Transaction&& o) noexcept {
  if (this != &o) {
    cancel_ptr_.store(nullptr, kRel);
    cancel_state_.reset();
    FinishRunningNoexcept();
    read_state_mutex_ = std::move(o.read_state_mutex_);
    write_set_ = std::move(o.write_set_);
    MoveStateFrom(std::move(o));
  }
  return *this;
}

StatusOr<lsn_t> Transaction::PrepareCommitForDurableReply() {
  lsn_t target = 0;
  RETURN_IF_FAIL(PreCommitImpl(&target));
  return target;
}

Status Transaction::PreCommitImpl(lsn_t* external_durability_target) {
  if (IsFinished()) {
    return Status::kRuntimeError;
  }
  if (IsFailed()) {
    Status st = Status::kRuntimeError;
    try {
      st = Abort();
    } catch (...) {
      failed_.store(true, kRel);
    }
    FinishRunningNoexcept();
    return st.ok() ? Status::kRuntimeError : st;
  }
  if (tm_ == nullptr) {
    return Status::kRuntimeError;
  }
  Status res = tm_->PreCommit(*this, external_durability_target);
  if (!IsFinished()) {
    if (res.ok()) {
      status_ = TransactionStatus::kCommitted;
    } else {
      FinishRunningNoexcept();
    }
  }
  return res;
}

Status Transaction::Abort() {
  if (IsFinished()) {
    return Status::kSuccess;
  }
  if (tm_ == nullptr) {
    status_.store(TransactionStatus::kAborted, kRel);
    FinalizeFinishHooks();
    return Status::kRuntimeError;
  }
  if (tm_->recovery_ == nullptr) {
    Status undo_err = Status::kSuccess;
    const Status tail = UnwindAbortWithoutRecoveryNoexcept(&undo_err);
    FinalizeFinishHooks();
    return undo_err.ok() ? tail : undo_err;
  }
  return tm_->Abort(*this);
}

bool Transaction::AddReadSet(const RowPosition& rp) {
  if (IsFinished() || read_state_mutex_ == nullptr) {
    return false;
  }
  std::scoped_lock guard(*read_state_mutex_);
  ++read_set_count_;
  if (read_set_.size() < kMaxDiagnosticReadSetEntries) {
    read_set_.insert(rp);
  }
  return true;
}

bool Transaction::TryInsertWriteSet(const RowPosition& rp, Status* error_out) {
  std::shared_ptr<SpillStore> store;
  size_t threshold = TransactionManager::kDefaultWriteSetSpillEntries;
  if (tm_ != nullptr) {
    threshold = tm_->EffectiveWriteSetSpillThresholdEntries();
    if (!write_set_.IsDiskSpilled()) {
      if (write_set_spill_store_ == nullptr &&
          write_set_.size() >= std::min<size_t>(threshold, 64)) {
        write_set_spill_store_ = tm_->GetOrCreateWriteSetSpillStore();
      }
      store = write_set_spill_store_;
    }
  } else {
    threshold = detail::CapByTxPool(threshold, 16, size_t{320});
  }
  uint64_t spilled_bytes = 0;
  bool initial_spill = false;
  const bool ok = write_set_.TryInsert(rp, store, threshold, &spilled_bytes,
                                       &initial_spill, error_out);
  if (tm_ != nullptr && (initial_spill || spilled_bytes > 0)) {
    tm_->RecordWriteSetSpill(spilled_bytes, initial_spill);
  }
  return ok;
}

bool Transaction::AddWriteSetImpl(const RowPosition& rp, bool wait,
                                  std::optional<std::string_view> before) {
  write_set_failure_status_ = Status::kSuccess;
  if (IsFailed()) {
    RecordWriteSetFailure(Status::kRuntimeError);
    return false;
  }
  if (IsFinished() || read_only_ || tm_ == nullptr) {
    return false;
  }
  if (IsWounded()) {
    RecordIntentWaitFailure(IntentWaitFailure::kWounded);
    return false;
  }
  if (tm_->FailStopped()) {
    RecordIntentWaitFailure(IntentWaitFailure::kFailStopped);
    RecordWriteSetFailure(detail::FailStoppedError());
    return false;
  }
  if (HasWriteSet(rp)) {
    if (!before) {
      return true;
    }
    const bool ok = tm_->AcquireWriteIntent(*this, rp, wait, before);
    if (!ok) {
      MarkFailed();
    }
    return ok;
  }
  UnwindGuard rollback([this, &rp] { tm_->ReleaseWriteIntent(*this, rp); });
  if (!tm_->AcquireWriteIntent(*this, rp, wait, before)) {
    rollback.Disarm();
    return false;
  }
  Status err = Status::kSuccess;
  if (!TryInsertWriteSet(rp, &err)) {
    RecordWriteSetFailure(err.ok() ? Status::kMemoryLimitExceeded
                                   : std::move(err));
    return false;
  }
  rollback.Disarm();
  return true;
}

bool Transaction::WriteIntentUnavailable(const RowPosition& rp) const {
  if (IsFailed() || IsFinished() || read_only_ || tm_ == nullptr ||
      IsWounded() || tm_->FailStopped()) {
    return true;
  }
  return !HasWriteSet(rp) && tm_->HasForeignWriteIntent(*this, rp);
}

void Transaction::ReleaseWriteIntent(const RowPosition& rp) {
  if (tm_ == nullptr || tm_->ReleaseWriteIntent(*this, rp)) {
    write_set_.erase(rp);
  }
}

Transaction::VersionCacheShard& Transaction::ThreadShard() {
  static thread_local uint64_t owner_epoch = 0;
  static thread_local VersionCacheShard* shard = nullptr;
  if (shard_epoch_ != 0 && owner_epoch == shard_epoch_ && shard != nullptr) {
    return *shard;
  }
  std::scoped_lock guard(*read_state_mutex_);
  auto& entry = version_read_caches_[std::this_thread::get_id()];
  if (!entry) {
    entry = std::make_unique<VersionCacheShard>();
  }
  if (shard_epoch_ != 0) {
    owner_epoch = shard_epoch_;
    shard = entry.get();
  }
  return *entry;
}

uint64_t Transaction::NextShardEpoch() noexcept {
  static std::atomic<uint64_t> counter{1};
  return counter.fetch_add(1, kRlx);
}

StatusOr<std::string_view> Transaction::ReadVersion(
    const RowPosition& rp, std::optional<std::string_view> physical,
    bool resolve_head) {
  if (IsFinished()) {
    return StatusError(StatusCode::kRuntimeError,
                       "cannot read through a finished transaction");
  }
  if (tm_ != nullptr && tm_->FailStopped()) {
    return detail::FailStoppedError();
  }
  if (tm_ == nullptr || (physical && read_only_ && tm_->VersionShardIdle(rp))) {
    return physical ? StatusOr<std::string_view>(*physical)
                    : Status::kNotExists;
  }
  if (read_only_) {
    VersionCacheShard& shard = ThreadShard();
    std::scoped_lock lk(shard.mutex);
    if (const auto it = shard.entries.find(rp);
        it != shard.entries.end() && CacheEntryCurrent(it->second.epoch)) {
      return std::string_view(*it->second.value);
    }
  }
  // Sample write_epoch_ before querying manager to avoid stale cache insert.
  const uint64_t epoch_before = write_epoch_.load(kAcq);
  ASSIGN_OR_RETURN(std::optional<std::string>, served,
                   tm_->ReadVersion(*this, rp, physical, resolve_head));
  if (!served) {
    return physical ? StatusOr<std::string_view>(*physical)
                    : Status::kNotExists;
  }
  VersionCacheShard& shard = ThreadShard();
  std::scoped_lock lk(shard.mutex);
  constexpr size_t kMaxEntries = 4096, kMaxBytes = 1ULL << 20, kMinRetired = 16;
  auto retire_slot = [&](std::unique_ptr<std::string>& slot,
                         bool from_entries) {
    shard.retired.emplace_back(nullptr);
    const size_t n = slot->size();
    shard.retired.back() = std::move(slot);
    if (from_entries) {
      shard.entries_bytes = SatSub(shard.entries_bytes, n);
    }
    shard.retired_bytes += n;
  };
  auto trim_retired = [&]() {
    while (shard.retired.size() > kMaxEntries ||
           (shard.retired.size() > kMinRetired &&
            shard.retired_bytes > kMaxBytes)) {
      shard.retired_bytes =
          SatSub(shard.retired_bytes, shard.retired.front()->size());
      shard.retired.pop_front();
    }
  };
  const size_t new_bytes = served->size();
  std::unique_ptr<std::string> boxed;
  try {
    boxed = std::make_unique<std::string>(std::move(*served));
    if (!read_only_ || write_epoch_.load(kAcq) != epoch_before) {
      retire_slot(boxed, false);
      trim_retired();
      return std::string_view(*shard.retired.back());
    }
    auto it = shard.entries.find(rp);
    if (it != shard.entries.end()) {
      retire_slot(it->second.value, true);
      it->second.value = std::move(boxed);
      it->second.epoch = epoch_before;
    } else {
      it = shard.entries
               .emplace(rp, VersionCacheEntry{.epoch = epoch_before,
                                              .value = std::move(boxed)})
               .first;
    }
    shard.entries_bytes += new_bytes;
    while (shard.entries.size() > kMaxEntries ||
           (shard.entries.size() > 1 && shard.entries_bytes > kMaxBytes)) {
      auto victim = shard.entries.begin();
      if (victim == it) {
        ++victim;
      }
      try {
        retire_slot(victim->second.value, true);
      } catch (const std::bad_alloc&) {
        break;
      }
      shard.entries.erase(victim);
    }
    trim_retired();
    return std::string_view(*it->second.value);
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "version read cache allocation failed");
  }
}

Status Transaction::RegisterVersionWrite(
    const RowPosition& rp, std::optional<std::string_view> before,
    std::optional<std::string_view> after) {
  if (tm_ == nullptr || read_state_mutex_ == nullptr) {
    return Status::kSuccess;
  }
  std::scoped_lock guard(*read_state_mutex_);
  write_epoch_.fetch_add(1, kRel);
  return tm_->RegisterVersionWrite(*this, rp, before, after);
}

bool Transaction::CancelStagedVersion(const RowPosition& rp) {
  bool ok = false;
  if (!TryNoexceptLog("CancelStagedVersion", txn_id_, [&] {
        if (tm_ == nullptr) {
          write_set_.erase(rp);
          ok = true;
          return;
        }
        if (tm_->DropPendingVersion(*this, rp, true)) {
          InvalidateVersionReadCache();
          ok = true;
        }
      })) {
    return false;
  }
  return ok;
}

StatusOr<lsn_t> Transaction::AppendLog(const LogRecord& lr) {
  LogRecord record;
  RETURN_IF_FAIL(CatchLogPrep([&] { record = lr; }));
  return AppendLogImpl(std::move(record));
}

StatusOr<lsn_t> Transaction::AppendLogImpl(LogRecord&& record) {
  if (read_only_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "read-only transaction cannot append WAL");
  }
  if (IsFinished()) {
    return Status::kRuntimeError;
  }
  if (IsWounded()) {
    return Status::kConflicts;
  }
  if (IsFailed()) {
    return Status::kRuntimeError;
  }
  if (tm_ == nullptr || tm_->logger_ == nullptr) {
    return StatusError(StatusCode::kRuntimeError,
                       "transaction has no WAL logger");
  }
  if (tm_->FailStopped()) {
    return detail::FailStoppedError();
  }
  std::unique_lock<std::mutex> chain_guard(chain_mu_);
  if (IsFinished()) {
    return Status::kRuntimeError;
  }
  if (IsWounded()) {
    return Status::kConflicts;
  }
  DebugSetPhase("wal-append");
  const UnwindGuard clear_phase([&] { DebugSetPhase(nullptr); });
  RETURN_IF_FAIL(CatchLogPrep([&] {
    record.prev_lsn = prev_lsn_.load(kRlx);
    serialization_scratch_.clear();
    record.SerializeTo(serialization_scratch_);
  }));
  const size_t rec_bytes = serialization_scratch_.size();
  RETURN_IF_FAIL(tm_->logger_->CheckAppendSize(rec_bytes));
  const bool is_payload = IsWalPayloadType(record.type);
  const bool can_reread = tm_->CanWalReread();
  const size_t reread_limit = can_reread
                                  ? tm_->EffectiveWalRereadThresholdBytes()
                                  : std::numeric_limits<size_t>::max();
  bool staged = false;
  size_t newly_charged = 0;
  if (is_payload && !wal_reread_mode_) {
    if (rec_bytes <= reread_limit - std::min(staged_bytes_, reread_limit)) {
      const size_t need_total = staged_bytes_ + rec_bytes;
      const size_t held = staged_charge_.Bytes();
      bool charge_ok = need_total <= held;
      if (!charge_ok) {
        constexpr size_t kQuantum = size_t{64} << 10;
        const size_t headroom = SatSub(reread_limit, need_total);
        const size_t desired = need_total + std::min(kQuantum, headroom) - held;
        const size_t avail = ProcessMemoryBudget::Global().Available();
        const size_t batch =
            avail >= desired ? desired : std::max(need_total - held, avail);
        if (staged_charge_.TryAdd(batch, false)) {
          newly_charged = batch;
          charge_ok = true;
        }
      }
      if (charge_ok) {
        if (CatchLogPrep([&] {
              staged_records_.push_back(std::move(record));
              staged = true;
            }) != Status::kSuccess) {
          staged_charge_.Release(newly_charged);
          newly_charged = 0;
        }
      }
    }
    if (!staged && !can_reread) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "cannot stage transaction WAL record");
    }
  }
  UnwindGuard undo_staging([&] {
    if (staged) {
      staged_records_.pop_back();
      staged_charge_.Release(newly_charged);
    }
  });
  ASSIGN_OR_RETURN(lsn_t, start, tm_->logger_->AddLog(serialization_scratch_));
  prev_lsn_ = start;
  if (!has_log_.load(kRlx)) {
    first_lsn_.store(start, kRlx);
  }
  has_log_.store(true, kRel);
  prev_end_lsn_ = start + static_cast<lsn_t>(rec_bytes);
  bool need_own = false, need_lsm = false, need_charge = false;
  size_t wanted_charge = 0;
  if (staged) {
    staged_records_.back().record_lsn = start;
    staged_bytes_ += rec_bytes;
  } else if (is_payload) {
    auto run_reread = [&](const char* phase, auto&& fn) {
      try {
        fn();
      } catch (...) {
        LOG(WARN) << "pending WAL " << phase << " degraded for txn " << txn_id_
                  << ": " << StatusFromCurrentException("unknown");
        if (pending_wal_state_ != nullptr) {
          pending_wal_state_->DegradeInline();
        }
      }
    };
    if (!wal_reread_mode_) {
      wal_reread_mode_ = true;
      tm_->RecordWalRereadActivation();
      run_reread("activation", [&] {
        auto pws = std::make_unique<PendingWalState>();
        pws->own_lsn_inline_cap =
            std::clamp<size_t>(reread_limit / (4 * sizeof(lsn_t)), 64, 4096);
        pws->lsm_inline_cap = std::clamp<size_t>(
            reread_limit / (4 * sizeof(PendingLsmSlot)), 128, 8192);
        pws->spill_writer_buf_bytes =
            std::clamp<size_t>(reread_limit / 4, 512, 16384);
        pws->lsm_runs.reserve(kMaxPendingLsmRuns);
        for (LogRecord& sr : staged_records_) {
          AppendRecordToPendingWalStateLocked(pws.get(), sr, sr.record_lsn);
          FreeContainer(sr.key);
          FreeContainer(sr.redo_data);
          FreeContainer(sr.undo_data);
        }
        pending_wal_state_ = std::move(pws);
      });
      FreeContainer(staged_records_);
      staged_charge_.ReleaseAll();
      staged_bytes_ = 0;
    }
    if (PendingWalState* pws = pending_wal_state_.get();
        pws != nullptr && !pws->degraded) {
      run_reread("append", [&] {
        AppendRecordToPendingWalStateLocked(pws, record, start);
      });
      if (!pws->degraded) {
        need_own = pws->own_lsns_inline.size() >= pws->own_lsn_inline_cap;
        need_lsm = pws->lsm_inline.size() >= pws->lsm_inline_cap;
        wanted_charge = ComputePendingWalResidentBytesLocked(*pws);
        need_charge =
            need_own || need_lsm || wanted_charge > pws->mem_charge.Bytes();
      }
    }
  }
  undo_staging.Disarm();
  chain_guard.unlock();
  if (need_charge) {
    FlushPendingWalStateOutsideLock(need_own, need_lsm, wanted_charge);
  }
  return start;
}

OutOfLineStore* Transaction::OutOfLineStorePtr() const noexcept {
  PageManager* pm = tm_ != nullptr ? tm_->page_manager_ : nullptr;
  return pm != nullptr ? &pm->GetOutOfLineStore() : nullptr;
}

TxnOutOfLineResolver Transaction::MakeOutOfLineResolver() const {
  OutOfLineStore* store = OutOfLineStorePtr();
  return store == nullptr
             ? TxnOutOfLineResolver{nullptr, txn_id_, nullptr}
             : TxnOutOfLineResolver{store, txn_id_, store->AcquirePin()};
}

StatusOr<OutOfLineValueId> Transaction::WriteOutOfLineValue(
    std::string_view payload) {
  OutOfLineStore* store = OutOfLineStorePtr();
  if (store == nullptr) {
    return StatusError(StatusCode::kRuntimeError,
                       "out-of-line store unavailable");
  }
  if (tm_ == nullptr || tm_->logger_ == nullptr) {
    return StatusError(StatusCode::kRuntimeError,
                       "transaction logger unavailable for out-of-line write");
  }
  const uint32_t chunk_size = store->EffectiveChunkSize(
      std::min(Logger::kMaxRecordSize, tm_->logger_->SegmentSize()));
  uint32_t chunk_count = 0, whole_crc = 0;
  ASSIGN_OR_RETURN(OutOfLineValueId, id,
                   store->StagePendingValue(txn_id_, payload, chunk_size,
                                            &chunk_count, &whole_crc));
  const std::string raw_id = id.ToRawBytes();
  auto emit = [&](LogRecord&& lr) -> Status {
    const auto st = AppendLog(std::move(lr)).GetStatus();
    if (!st.ok()) {
      MarkFailed();
    }
    return st;
  };
  size_t pos = 0;
  for (uint32_t c = 0; c < chunk_count; ++c) {
    const size_t n = std::min<size_t>(chunk_size, payload.size() - pos);
    RETURN_IF_FAIL(emit(LogRecord::ValueChunkLogRecord(
        0, txn_id_, raw_id, c, payload.substr(pos, n))));
    store->RecordWalPayloadBytes(n);
    pos += n;
  }
  RETURN_IF_FAIL(emit(LogRecord::ValueSealLogRecord(
      0, txn_id_, raw_id, payload.size(), chunk_size, chunk_count, whole_crc)));
  return id;
}

StatusOr<lsn_t> Transaction::LsmPutBatchLog(
    page_id_t root, std::string_view suffix,
    const std::vector<std::string>& prefixes) {
  if (prefixes.size() > LogRecord::kMaxLsmBatchKeys) {
    return StatusError(StatusCode::kInvalidArgument,
                       "too many keys for one kLsmPutBatch record");
  }
  if (std::ranges::any_of(prefixes, [](const std::string& p) {
        return p.size() > LogRecord::kMaxLsmBatchPrefixBytes;
      })) {
    return StatusError(StatusCode::kInvalidArgument,
                       "prefix exceeds kLsmPutBatch 16-bit length limit");
  }
  return AppendLog(LogRecord::LsmPutBatchLogRecord(prev_lsn_, txn_id_, root,
                                                   suffix, prefixes));
}

void Transaction::NoteWaitForHolder(txn_id_t holder, RowPosition row) const {
  if (tm_ != nullptr && holder != 0 && holder != txn_id_ &&
      tm_->GetDeadlockPolicy() ==
          TransactionManager::DeadlockPolicy::kDeadlockDetect) {
    tm_->AddWaitForEdge(txn_id_, holder, row);
  }
}

void Transaction::ClearWaitForHolder() const {
  if (tm_ != nullptr &&
      tm_->GetDeadlockPolicy() ==
          TransactionManager::DeadlockPolicy::kDeadlockDetect) {
    tm_->RemoveWaitForEdge(txn_id_);
  }
}

Status Transaction::CommitWait() const {
  return tm_ == nullptr ? Status::kSuccess
                        : tm_->WaitForWalDurable(std::max(
                              PrevRecordEndLSN(), DurabilityDependence()));
}

void Transaction::SetDefaultStatementTimeoutForTest(Ms timeout) noexcept {
  StatementTimeoutOverrideMs().store(timeout.count(), kRel);
}

Ms Transaction::DefaultStatementTimeout() noexcept {
  if (const int64_t over = StatementTimeoutOverrideMs().load(kAcq); over >= 0) {
    return Ms(over);
  }
  static const int64_t kEnvMs = []() -> int64_t {
    const auto v = platform::ParseUnsignedSizeEnv(
        platform::GetEnv("TINYLAMB_STATEMENT_TIMEOUT_MS"));
    return v && *v <= static_cast<size_t>(std::numeric_limits<int64_t>::max())
               ? static_cast<int64_t>(*v)
               : 0;
  }();
  return Ms(kEnvMs);
}

void Transaction::SetStatementTimeout(Ms timeout) noexcept {
  statement_timeout_ms_.store(timeout.count(), kRel);
  statement_deadline_ns_.store(DeadlineFromMs(timeout.count()), kRel);
}

void Transaction::BeginStatementTimer() noexcept {
  statement_deadline_ns_.store(
      IsCanceled() ? 1 : DeadlineFromMs(StatementTimeout().count()), kRel);
}

Status Transaction::CheckStatementTimeout() const noexcept {
  if (IsCanceled()) {
    return StatusError(StatusCode::kQueryCanceled, "query canceled");
  }
  return CheckDeadlineNs(statement_deadline_ns_.load(kRlx));
}

std::shared_ptr<const std::atomic<bool>> Transaction::CancelSignal() noexcept {
  if (cancel_state_ == nullptr) {
    try {
      cancel_state_ = std::make_shared<std::atomic<bool>>(IsCanceled());
      cancel_ptr_.store(cancel_state_.get(), kRel);
      if (IsCanceled()) {
        cancel_state_->store(true, kRel);
      }
    } catch (const std::bad_alloc&) {
      return nullptr;
    }
  }
  return cancel_state_;
}

Status Transaction::CheckThreadStatementTimeout() noexcept {
  if (const auto* cancel = ::tinylamb::ThreadStatementCancelFlag();
      cancel != nullptr && cancel->load(kAcq)) {
    return StatusError(StatusCode::kQueryCanceled, "query canceled");
  }
  return CheckDeadlineNs(::tinylamb::ThreadStatementDeadlineNs());
}

void Transaction::Cancel() noexcept {
  canceled_.store(true, kRel);
  statement_deadline_ns_.store(1, kRel);
  if (std::atomic<bool>* sig = cancel_ptr_.load(kAcq); sig != nullptr) {
    sig->store(true, kRel);
  }
}

void Transaction::RecordPublishedCommitDurabilityDependence() const {
  if (tm_ != nullptr) {
    if (const lsn_t pub = tm_->LastPublishedCommitLsn(); pub != 0) {
      RecordDurabilityDependence(pub);
    }
  }
}

void Transaction::NoteMutatedTableIncarnation(
    const std::shared_ptr<TableIncarnation>& inc) {
  if (inc == nullptr ||
      std::ranges::any_of(mutated_incarnations_, [&](const auto& w) {
        return w.lock().get() == inc.get();
      })) {
    return;
  }
  mutated_incarnations_.emplace_back(inc);
}

void Transaction::AdvanceOwnLayoutGenerationCheck(
    const std::shared_ptr<TableIncarnation>& inc, uint64_t delta) {
  if (inc == nullptr) {
    return;
  }
  for (auto& check : layout_generation_checks_) {
    if (check.incarnation == inc) {
      check.expected_generation += delta;
    }
  }
}

void Transaction::BumpMutatedTableLayoutGenerations() noexcept {
  for (const auto& w : mutated_incarnations_) {
    if (auto inc = w.lock()) {
      inc->BumpLayoutGeneration();
    }
  }
  mutated_incarnations_.clear();
}

void Transaction::MarkIndexKeysChanged(
    page_id_t index_root, std::optional<std::string_view> encoded_key) {
  if (tm_ != nullptr && !encoded_key) {
    tm_->DisableIndexKeyTracking();
  }
  if (std::ranges::find(mutated_index_roots_, index_root) ==
      mutated_index_roots_.end()) {
    mutated_index_roots_.push_back(index_root);
    if (tm_ != nullptr) {
      tm_->MarkPendingIndexMutation(index_root);
    }
  }
  if (tm_ != nullptr && encoded_key) {
    tm_->TrackIndexKeyMutation(ID(), index_root, *encoded_key);
  }
}

void Transaction::MarkAbortStarted() noexcept {
  int64_t expected = 0;
  (void)abort_started_ns_.compare_exchange_strong(
      expected, std::max<int64_t>(1, NowNs()), std::memory_order_acq_rel, kAcq);
}

size_t Transaction::VersionReadCacheBytesForTest() {
  VersionCacheShard& shard = ThreadShard();
  std::scoped_lock lk(shard.mutex);
  return shard.entries_bytes + shard.retired_bytes;
}

std::ostream& operator<<(std::ostream& o, const Transaction& t) {
  return o << "Transaction(id=" << t.txn_id_ << ", status=" << t.status_
           << ", prev_lsn=" << t.prev_lsn_ << ", read_set=" << t.read_set_count_
           << ", write_set=" << t.write_set_.size() << ")";
}

}  // namespace tinylamb
