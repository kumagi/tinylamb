/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "transaction/transaction.hpp"

#include <array>
#include <cstdio>
#include <cstring>
#include <iostream>
#include <limits>
#include <new>
#include <queue>
#include <ranges>
#include <stdexcept>

#include "common/exception_status.hpp"
#include "common/hash.hpp"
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
using SC = StatusCode;
using TS = TransactionStatus;
using detail::kAcq;
using detail::kAcqRel;
using detail::kRel;
using detail::kRlx;

template <typename T, typename U>
void AssignIf(T* out, U&& val) noexcept {
  if (out != nullptr) {
    *out = std::forward<U>(val);
  }
}
template <typename C>
void FreeVec(C& c) noexcept {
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
Status WritePackedRowPositions(SpillSegmentWriter* w, const Range& range,
                               uint64_t* bytes_out) {
  constexpr size_t kBatch = 512, kSz = RowPosition::Size();
  std::array<char, kBatch * kSz> buf{};
  size_t n = 0;
  auto flush = [&]() -> Status {
    if (n == 0) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(w->Write(buf.data(), n * kSz));
    if (bytes_out != nullptr) {
      *bytes_out += n * kSz;
    }
    n = 0;
    return Status::kSuccess;
  };
  for (const RowPosition& rp : range) {
    char* d = buf.data() + (n * kSz);
    SerializePID(d, rp.page_id);
    SerializeSlot(d + sizeof(rp.page_id), rp.slot);
    if (++n == kBatch) {
      RETURN_IF_FAIL(flush());
    }
  }
  return flush();
}

template <typename Fn>
bool ForEachLsmBatchPrefix(std::string_view packed, Fn&& fn,
                           uint32_t* count_out = nullptr) {
  uint32_t count = 0;
  if (packed.size() < sizeof(count)) {
    return false;
  }
  std::memcpy(&count, packed.data(), sizeof(count));
  if (count == 0 || count > LogRecord::kMaxLsmBatchKeys) {
    return false;
  }
  AssignIf(count_out, count);
  size_t off = sizeof(count);
  for (uint32_t i = 0; i < count; ++i) {
    if (off + 2 > packed.size()) {
      return false;
    }
    const size_t len =
        static_cast<unsigned char>(packed[off]) |
        (static_cast<unsigned>(static_cast<unsigned char>(packed[off + 1]))
         << 8U);
    off += 2;
    if (off + len > packed.size() || !fn(i, packed.substr(off, len))) {
      return false;
    }
    off += len;
  }
  return off == packed.size();
}

template <typename Vec>
void DrainInlinePrefix(Vec& v, size_t n, size_t cap) noexcept {
  if (n > 0 && v.size() >= n) {
    v.erase(v.begin(), v.begin() + static_cast<std::ptrdiff_t>(n));
    if (v.empty() && v.capacity() > cap * 2) {
      FreeVec(v);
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
    return StatusError(SC::kMemoryLimitExceeded, "OOM preparing WAL record");
  } catch (const std::length_error&) {
    return StatusError(SC::kMemoryLimitExceeded, "WAL record too large");
  }
}

std::atomic<int64_t>& TimeoutOverrideMs() noexcept {
  static std::atomic<int64_t> val{-1};
  return val;
}
Status CheckDeadlineNs(int64_t dl) {
  return (dl != 0 && NowNs() >= dl)
             ? StatusError(SC::kQueryCanceled, "statement timeout exceeded")
             : Status::kSuccess;
}
int64_t DeadlineFromMs(int64_t ms) noexcept {
  int64_t d = 0, dl = 0;
  if (ms <= 0) {
    return 0;
  }
  return (__builtin_mul_overflow(ms, INT64_C(1000000), &d) || d < 0 ||
          __builtin_add_overflow(NowNs(), d, &dl))
             ? INT64_MAX
             : dl;
}

template <typename WalStateT>
void DegradePendingWalStateImpl(std::mutex& mu, WalStateT* pws) noexcept {
  if (pws == nullptr) {
    return;
  }
  decltype(pws->lsm_runs) dropped;
  decltype(pws->own_lsns_writer) w;
  {
    std::scoped_lock g(mu);
    pws->DegradeInline();
    dropped.swap(pws->lsm_runs);
    w = std::move(pws->own_lsns_writer);
  }
  AbortWriter(w);
  pws->mem_charge.ReleaseAll();
}

template <typename PwsT>
void AppendPendingWalRecord(PwsT* pws, const LogRecord& r, lsn_t lsn,
                            uint64_t (*hash_fn)(page_id_t, std::string_view)) {
  if (pws == nullptr || pws->degraded) {
    return;
  }
  pws->own_lsns_inline.push_back(lsn);
  if (r.type == LogType::kLsmPut || r.type == LogType::kLsmDelete) {
    pws->lsm_inline.push_back({hash_fn(r.pid, r.key), lsn});
  } else if (r.type == LogType::kLsmPutBatch) {
    const size_t prev = pws->lsm_inline.size();
    std::array<char, 256> stack_buf;
    std::string heap_buf;
    if (!ForEachLsmBatchPrefix(r.redo_data, [&](uint32_t, std::string_view p) {
          std::string_view full_key;
          const size_t total = p.size() + r.key.size();
          if (total <= stack_buf.size()) {
            if (!p.empty()) {
              std::memcpy(stack_buf.data(), p.data(), p.size());
            }
            if (!r.key.empty()) {
              std::memcpy(stack_buf.data() + p.size(), r.key.data(),
                          r.key.size());
            }
            full_key = std::string_view(stack_buf.data(), total);
          } else {
            heap_buf.assign(p);
            heap_buf.append(r.key);
            full_key = heap_buf;
          }
          pws->lsm_inline.push_back({hash_fn(r.pid, full_key), lsn});
          return true;
        })) {
      pws->lsm_inline.resize(prev);
    }
  }
}

template <typename PwsT, typename SlotT>
size_t PendingWalResidentBytes(const PwsT& pws) noexcept {
  size_t b = (pws.own_lsns_inline.capacity() * sizeof(lsn_t)) +
             (pws.lsm_inline.capacity() * sizeof(SlotT)) +
             (pws.own_lsns_writer != nullptr ? pws.spill_writer_buf_bytes : 0);
  for (const auto& r : pws.lsm_runs) {
    b += r.block_max_hashes.capacity() * sizeof(uint64_t);
  }
  return b;
}

template <typename RunT, typename SlotT, typename SegHandleT>
StatusOr<RunT> CompactPendingLsmRunsImpl(
    const std::shared_ptr<SpillStore>& store, const std::vector<RunT>& runs,
    const std::vector<SlotT>& tail, size_t wbuf, size_t block_slots) {
  struct Src {
    SpillSegmentReader rd;
    size_t rem{0};
  };
  struct Item {
    SlotT s;
    size_t src{0};
    bool operator>(const Item& o) const noexcept { return s > o.s; }
  };
  constexpr size_t kTail = std::numeric_limits<size_t>::max();
  const size_t rbuf = std::max<size_t>(
      sizeof(SlotT) * 32, std::min<size_t>(4096, wbuf) & ~(sizeof(SlotT) - 1));
  std::vector<Src> srcs;
  std::priority_queue<Item, std::vector<Item>, std::greater<>> heap;
  for (const auto& r : runs) {
    if (r.segment == nullptr || r.entry_count == 0) {
      continue;
    }
    srcs.push_back({{r.segment->store.get(), r.segment->segment_id, rbuf},
                    r.entry_count - 1});
    RETURN_IF_FAIL(srcs.back().rd.Open());
    if (srcs.back().rd.TotalSize() != r.entry_count * sizeof(SlotT)) {
      return StatusError(SC::kCorrupt, "pending LSM spill run size mismatch");
    }
    SlotT first{};
    RETURN_IF_FAIL(srcs.back().rd.ReadPod(&first));
    heap.push({first, srcs.size() - 1});
  }
  size_t tp = 0;
  if (!tail.empty()) {
    heap.push({tail[tp++], kTail});
  }
  RunT out;
  if (heap.empty()) {
    return out;
  }
  SpillSegmentWriter w(store.get(), wbuf);
  RETURN_IF_FAIL(w.EnsureOpen());
  bool has_prev = false;
  SlotT prev{};
  while (!heap.empty()) {
    const Item top = heap.top();
    heap.pop();
    if (!has_prev || top.s != prev) {
      out.min_hash = has_prev ? out.min_hash : top.s.hash64;
      out.max_hash = top.s.hash64;
      ++out.entry_count;
      RETURN_IF_FAIL(w.Write(&top.s, sizeof(SlotT)));
      if (out.entry_count % block_slots == 0) {
        out.block_max_hashes.push_back(top.s.hash64);
      }
      prev = top.s;
      has_prev = true;
    }
    if (top.src == kTail) {
      if (tp < tail.size()) {
        heap.push({tail[tp++], kTail});
      }
    } else if (srcs[top.src].rem > 0) {
      SlotT nxt{};
      RETURN_IF_FAIL(srcs[top.src].rd.ReadPod(&nxt));
      --srcs[top.src].rem;
      heap.push({nxt, top.src});
    }
  }
  if (out.entry_count % block_slots != 0) {
    out.block_max_hashes.push_back(out.max_hash);
  }
  ASSIGN_OR_RETURN(SpillSegmentId, sid, w.Finish(false));
  try {
    out.segment = std::make_shared<const SegHandleT>(store, sid);
  } catch (const std::bad_alloc&) {
    store->DropSegment(sid);
    return Status::kMemoryLimitExceeded;
  }
  return out;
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
  mem_charge_ = std::move(o.mem_charge_);
  spill_segment_id_ =
      std::exchange(o.spill_segment_id_, kInvalidSpillSegmentId);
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

bool TransactionWriteSet::contains(const value_type& v) const {
  if (disk_spilled_) {
    return std::ranges::any_of(spill_tail_,
                               [&](const RowPosition& rp) { return rp == v; });
  }
  if (spilled_) {
    return spill_.contains(v);
  }
  const auto it = std::lower_bound(small_.begin(), small_.end(), v, Less{});
  return it != small_.end() && *it == v;
}

TransactionWriteSet::size_type TransactionWriteSet::erase_if(
    const std::function<bool(const RowPosition&)>& pred) {
  size_type rem = 0;
  if (disk_spilled_) {
    rem = std::erase_if(spill_tail_, pred);
  } else if (spilled_) {
    rem = std::erase_if(spill_, pred);
    mem_charge_.Release(rem * kEntryChargeBytes);
  } else {
    rem = std::erase_if(small_, pred);
  }
  total_count_ = SatSub(total_count_, rem);
  return rem;
}

bool TransactionWriteSet::TryInsert(const value_type& value,
                                    const std::shared_ptr<SpillStore>& store,
                                    size_t max_entries, uint64_t* spilled_bytes,
                                    bool* initial_spill, Status* error_out) {
  AssignIf(spilled_bytes, uint64_t{0});
  AssignIf(initial_spill, false);
  AssignIf(error_out, Status::kSuccess);
  auto fail = [&](Status st) {
    AssignIf(error_out, std::move(st));
    return false;
  };
  try {
    if (disk_spilled_) {
      if (spill_tail_.size() >= kSpillTailCapacity &&
          segment_writer_ != nullptr) {
        if (Status st = WritePackedRowPositions(segment_writer_.get(),
                                                spill_tail_, spilled_bytes);
            !st.ok()) {
          return fail(st);
        }
        spill_tail_.clear();
      }
      spill_tail_.push_back(value);
      ++total_count_;
      return true;
    }
    if (spilled_) {
      if (spill_.contains(value)) {
        return true;
      }
      if (spill_.size() < max_entries &&
          mem_charge_.TryAdd(kEntryChargeBytes, false)) {
        UnwindGuard rel([&] { mem_charge_.Release(kEntryChargeBytes); });
        spill_.insert(value);
        rel.Disarm();
        ++total_count_;
        return true;
      }
    } else {
      const auto pos =
          std::lower_bound(small_.begin(), small_.end(), value, Less{});
      if (pos != small_.end() && *pos == value) {
        return true;
      }
      if (small_.size() <
          std::min(kSmallCapacity, std::max<size_t>(1, max_entries))) {
        small_.insert(pos, value);
        ++total_count_;
        return true;
      }
      const size_t need = (small_.size() + 1) * kEntryChargeBytes;
      if (small_.size() < max_entries && mem_charge_.TryAdd(need, false)) {
        UnwindGuard rel([&] { mem_charge_.Release(need); });
        std::unordered_set<RowPosition> next(small_.begin(), small_.end());
        next.insert(value);
        spill_.swap(next);
        rel.Disarm();
        FreeVec(small_);
        spilled_ = true;
        ++total_count_;
        return true;
      }
    }
    if (store == nullptr) {
      return fail(StatusError(
          SC::kMemoryLimitExceeded,
          "write-set exceeds limit without spill store (pool=query)"));
    }
    ProcessMemoryCharge charge(MemoryPoolKind::kTx, 0);
    if (!charge.TryAdd(
            kSpillBufferBytes + (kSpillTailCapacity * RowPosition::Size()),
            false)) {
      return fail(
          StatusError(SC::kMemoryLimitExceeded, "cannot reserve spill"));
    }
    auto w =
        std::make_unique<SpillSegmentWriter>(store.get(), kSpillBufferBytes);
    UnwindGuard abort_seg([&] { AbortWriter(w); });
    if (Status st = w->EnsureOpen(); !st.ok()) {
      return fail(st);
    }
    uint64_t written = 0;
    if (Status st = spilled_
                        ? WritePackedRowPositions(w.get(), spill_, &written)
                        : WritePackedRowPositions(w.get(), small_, &written);
        !st.ok()) {
      return fail(st);
    }
    spill_tail_.reserve(kSpillTailCapacity);
    abort_seg.Disarm();
    segment_writer_ = std::move(w);
    spill_store_ = store;
    spill_segment_id_ = segment_writer_->SegmentId();
    FreeVec(small_);
    FreeVec(spill_);
    mem_charge_ = std::move(charge);
    spilled_ = false;
    disk_spilled_ = true;
    AssignIf(initial_spill, true);
    if (spilled_bytes != nullptr) {
      *spilled_bytes += written;
    }
    spill_tail_.push_back(value);
    ++total_count_;
    return true;
  } catch (const std::bad_alloc&) {
    return fail(Status::kMemoryLimitExceeded);
  }
}

TransactionWriteSet::size_type TransactionWriteSet::erase(const value_type& v) {
  size_type n = 0;
  if (disk_spilled_) {
    n = std::erase(spill_tail_, v);
  } else if (spilled_) {
    n = spill_.erase(v);
    if (n > 0 && total_count_ > 0) {
      mem_charge_.Release(kEntryChargeBytes);
    }
  } else if (const auto it =
                 std::lower_bound(small_.begin(), small_.end(), v, Less{});
             it != small_.end() && *it == v) {
    small_.erase(it);
    n = 1;
  }
  total_count_ = SatSub(total_count_, n);
  return n;
}

Status TransactionWriteSet::ForEach(
    const std::function<Status(const RowPosition&)>& fn) {
  auto visit = [&](const auto& r) -> Status {
    for (const RowPosition& rp : r) {
      RETURN_IF_FAIL(fn(rp));
    }
    return Status::kSuccess;
  };
  if (!disk_spilled_) {
    return spilled_ ? visit(spill_) : visit(small_);
  }
  RETURN_IF_FAIL(visit(spill_tail_));
  SpillSegmentId seg = spill_segment_id_;
  if (segment_writer_ != nullptr) {
    ASSIGN_OR_RETURN(SpillSegmentId, fin, segment_writer_->Finish(false));
    seg = spill_segment_id_ = fin;
    segment_writer_.reset();
  }
  FreeVec(spill_tail_);
  if (seg != kInvalidSpillSegmentId && spill_store_ != nullptr) {
    SpillSegmentReader rd(spill_store_.get(), seg, kSpillBufferBytes);
    RETURN_IF_FAIL(rd.Open());
    constexpr size_t kRec = RowPosition::Size();
    if (rd.TotalSize() % kRec != 0) {
      return StatusError(SC::kCorrupt, "truncated write-set spill");
    }
    std::array<char, 512 * kRec> buf{};
    for (uint64_t rem = rd.TotalSize(); rem > 0;) {
      const size_t n = static_cast<size_t>(std::min<uint64_t>(rem, buf.size()));
      RETURN_IF_FAIL(rd.ReadExact(buf.data(), n));
      for (size_t off = 0; off < n; off += kRec) {
        RowPosition rp;
        rp.Deserialize(buf.data() + off);
        RETURN_IF_FAIL(fn(rp));
      }
      rem -= n;
    }
    spill_store_->DropSegment(seg);
    spill_segment_id_ = kInvalidSpillSegmentId;
  }
  clear();
  return Status::kSuccess;
}

void TransactionWriteSet::clear() {
  FreeVec(small_);
  FreeVec(spill_);
  FreeVec(spill_tail_);
  AbortWriter(segment_writer_);
  if (spill_segment_id_ != kInvalidSpillSegmentId && spill_store_ != nullptr) {
    spill_store_->DropSegment(spill_segment_id_);
  }
  spill_segment_id_ = kInvalidSpillSegmentId;
  spill_store_.reset();
  mem_charge_.ReleaseAll();
  total_count_ = 0;
  spilled_ = disk_spilled_ = false;
}

bool Transaction::MatchPendingLsmWrite(const LogRecord& r, page_id_t root,
                                       std::string_view key, std::string* val,
                                       bool* del) {
  if (r.pid != root) {
    return false;
  }
  if (r.key == key &&
      (r.type == LogType::kLsmPut || r.type == LogType::kLsmDelete)) {
    *del = r.type == LogType::kLsmDelete;
    *val = *del ? std::string() : r.redo_data;
    return true;
  }
  if (r.LsmBatchContainsKey(key)) {
    *del = false;
    val->clear();
    return true;
  }
  return false;
}

bool Transaction::FindPendingLsmWrite(page_id_t root, std::string_view key,
                                      std::string* val, bool* del) const {
  {
    std::scoped_lock g(chain_mu_);
    if (!wal_reread_mode_) {
      return std::ranges::any_of(
          std::views::reverse(staged_records_), [&](const LogRecord& r) {
            return MatchPendingLsmWrite(r, root, key, val, del);
          });
    }
  }
  return tm_ != nullptr &&
         tm_->FindPendingLsmWriteViaWal(*this, root, key, val, del);
}

Status Transaction::ForEachPendingLsmWrite(
    page_id_t root, std::string_view key,
    const std::function<void(const LogRecord&)>& fn) const {
  const std::array<std::string_view, 1> keys{key};
  return ForEachPendingLsmWritesBatch(
      root, keys, [&](size_t, const LogRecord& r) { fn(r); });
}

Status Transaction::ForEachPendingLsmWritesBatch(
    page_id_t root, std::span<const std::string_view> keys,
    const std::function<void(size_t, const LogRecord&)>& fn) const {
  if (keys.empty() || !fn) {
    return Status::kSuccess;
  }
  {
    std::scoped_lock g(chain_mu_);
    if (!wal_reread_mode_) {
      if (!staged_records_.empty()) {
        PendingLsmKeyMatcher m(keys);
        for (const LogRecord& r : staged_records_) {
          m.DispatchRecord(root, r, fn);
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
void Transaction::ForcePendingWalDegradedForTest() noexcept {
  DegradePendingWalStateImpl(chain_mu_, pending_wal_state_.get());
}
uint64_t Transaction::HashPendingLsmKey(page_id_t root,
                                        std::string_view key) noexcept {
  return SplitMix64(
      HashCombine64(SplitMix64(static_cast<uint64_t>(root)), HashBytes64(key)));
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
    const auto n = static_cast<uint32_t>(sorted_.size());
    for (uint32_t p = 0, e = 0; p < n; p = e) {
      e = p + 1;
      while (e < n && sorted_[e].key == sorted_[p].key) {
        ++e;
      }
      map_.emplace(sorted_[p].key, IndexRange{.begin = p, .end = e});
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
    page_id_t root, const LogRecord& r,
    const std::function<void(size_t, const LogRecord&)>& fn) {
  if (r.pid != root || sorted_.empty()) {
    return;
  }
  auto emit = [&](uint32_t b, uint32_t e, const LogRecord& rec) {
    for (uint32_t i = b; i < e; ++i) {
      fn(sorted_[i].index, rec);
    }
  };
  if (r.type == LogType::kLsmPut || r.type == LogType::kLsmDelete) {
    const IndexRange rg = Lookup(r.key);
    emit(rg.begin, rg.end, r);
    return;
  }
  const std::string_view sfx = r.key;
  if (r.type != LogType::kLsmPutBatch || sfx.size() > max_key_len_) {
    return;
  }
  batch_prefixes_scratch_.clear();
  uint32_t count = 0;
  const bool single = sorted_.front().key == sorted_.back().key;
  if (single && !sorted_.front().key.ends_with(sfx)) {
    return;
  }
  const std::string_view want =
      single ? sorted_.front().key.substr(
                   0, sorted_.front().key.size() - sfx.size())
             : std::string_view{};
  bool hit = false;
  auto step = [&](uint32_t i, std::string_view p) {
    if (i == 0 && !single) {
      if ((sorted_.size() <= 64 || sorted_.size() * 4 < count) &&
          !std::ranges::any_of(sorted_, [&](const KeyEntry& e) {
            return e.key.ends_with(sfx);
          })) {
        return false;
      }
      batch_prefixes_scratch_.reserve(count);
    }
    scratch_.assign(p).append(sfx);
    if (i > 0 && !(prev_scratch_ < scratch_)) {
      return false;
    }
    prev_scratch_.swap(scratch_);
    if (single) {
      hit = hit || p == want;
    } else {
      batch_prefixes_scratch_.push_back(p);
    }
    return true;
  };
  if (!ForEachLsmBatchPrefix(r.redo_data, step, &count)) {
    return;
  }
  auto emit_put = [&](std::string_view key, uint32_t b, uint32_t e) {
    if (b < e) {
      LogRecord put =
          LogRecord::LsmPutLogRecord(r.prev_lsn, r.owner, root, key, {});
      put.record_lsn = r.record_lsn;
      emit(b, e, put);
    }
  };
  if (single) {
    if (hit) {
      emit_put(sorted_.front().key, 0, static_cast<uint32_t>(sorted_.size()));
    }
    return;
  }
  for (std::string_view p : batch_prefixes_scratch_) {
    scratch_.assign(p).append(sfx);
    const IndexRange rg = Lookup(scratch_);
    emit_put(scratch_, rg.begin, rg.end);
  }
}

bool Transaction::TryFlushPendingWalState(bool need_own, bool need_lsm,
                                          size_t wanted) {
  PendingWalState* pws = pending_wal_state_.get();
  auto reconcile = [&](size_t tgt) {
    if (pws == nullptr || pws->degraded) {
      return true;
    }
    const size_t cur = pws->mem_charge.Bytes();
    if (tgt > cur) {
      return pws->mem_charge.TryAdd(tgt - cur, false);
    }
    pws->mem_charge.Release(cur - tgt);
    return true;
  };
  if (!need_own && !need_lsm) {
    return reconcile(wanted);
  }
  if (write_set_spill_store_ == nullptr && tm_ != nullptr) {
    write_set_spill_store_ = tm_->GetOrCreateWriteSetSpillStore();
  }
  const auto store = write_set_spill_store_;
  if (store == nullptr) {
    return false;
  }
  std::vector<lsn_t> own;
  std::vector<PendingLsmSlot> lsm;
  std::vector<SpilledLsmRun> existing, dropped;
  size_t orig_lsm = 0, wbuf = 512, own_cap = 64, lsm_cap = 128;
  bool compact = false;
  {
    std::scoped_lock g(chain_mu_);
    pws = pending_wal_state_.get();
    if (pws == nullptr || pws->degraded) {
      return true;
    }
    wbuf = pws->spill_writer_buf_bytes;
    own_cap = pws->own_lsn_inline_cap;
    lsm_cap = pws->lsm_inline_cap;
    if (need_own) {
      own = pws->own_lsns_inline;
    }
    if (need_lsm && !pws->lsm_inline.empty()) {
      lsm = pws->lsm_inline;
      orig_lsm = lsm.size();
      compact = pws->lsm_runs.size() + 1 >= kMaxPendingLsmRuns;
      if (compact) {
        existing = pws->lsm_runs;
      }
    }
  }
  if (!own.empty()) {
    if (pws->own_lsns_writer == nullptr) {
      pws->own_lsns_writer =
          std::make_unique<SpillSegmentWriter>(store.get(), wbuf);
      if (!pws->own_lsns_writer->EnsureOpen().ok()) {
        return false;
      }
    }
    if (!pws->own_lsns_writer->Write(own.data(), own.size() * sizeof(lsn_t))
             .ok()) {
      return false;
    }
  }
  SpilledLsmRun new_run;
  if (!lsm.empty()) {
    std::sort(lsm.begin(), lsm.end());
    lsm.erase(std::unique(lsm.begin(), lsm.end()), lsm.end());
    auto r = CompactPendingLsmRunsImpl<SpilledLsmRun, PendingLsmSlot,
                                       SpilledSegmentHandle>(
        store, existing, lsm, wbuf, kPendingLsmBlockSlots);
    if (!r.HasValue()) {
      return false;
    }
    new_run = r.MoveValue();
  }
  size_t tgt = wanted;
  {
    std::scoped_lock g(chain_mu_);
    pws = pending_wal_state_.get();
    if (pws == nullptr || pws->degraded) {
      return true;
    }
    DrainInlinePrefix(pws->own_lsns_inline, own.size(), own_cap);
    if (orig_lsm > 0 && pws->lsm_inline.size() >= orig_lsm) {
      DrainInlinePrefix(pws->lsm_inline, orig_lsm, lsm_cap);
      if (compact) {
        dropped.swap(pws->lsm_runs);
      }
      if (new_run.entry_count > 0) {
        pws->lsm_runs.push_back(std::move(new_run));
      }
    }
    tgt = PendingWalResidentBytes<PendingWalState, PendingLsmSlot>(*pws);
  }
  return reconcile(tgt);
}

void Transaction::FlushPendingWalStateOutsideLock(bool need_own, bool need_lsm,
                                                  size_t wanted) noexcept {
  bool ok = false;
  try {
    ok = TryFlushPendingWalState(need_own, need_lsm, wanted);
  } catch (...) {
    ok = false;
  }
  if (!ok) {
    DegradePendingWalStateImpl(chain_mu_, pending_wal_state_.get());
  }
}

std::ostream& operator<<(std::ostream& o, const TS& t) {
  static constexpr std::array<const char*, 4> kNames{"Unknown", "Running",
                                                     "Committed", "Aborted"};
  const auto i = static_cast<size_t>(t);
  return o << (i < kNames.size() ? kNames[i] : "Unknown");
}

Transaction::~Transaction() noexcept {
  cancel_ptr_.store(nullptr, kRel);
  FinishRunningNoexcept();
}

Status Transaction::UnwindAbortWithoutRecoveryNoexcept(
    Status* undo_error_out) noexcept {
  TransactionManager* const mgr = tm_;
  MarkAbortStarted();
  Status err = Status::kSuccess;
  auto step = [&](const char* name, bool capture, auto&& fn) noexcept {
    try {
      fn();
    } catch (...) {
      failed_.store(true, kRel);
      if (name != nullptr) {
        const Status st = StatusFromCurrentException(name);
        LOG(ERROR) << name << " threw without recovery (txn " << txn_id_
                   << "): " << st;
        if (capture && err.ok()) {
          err = st;
        }
      }
    }
  };
  step(nullptr, false, [&] { mgr->RemoveWaitForEdgesOf(txn_id_); });
  if (HasLogRecord() && mgr->page_manager_ != nullptr) {
    mgr->fail_stop_.store(true, kRel);
  }
  if (mgr->page_manager_ != nullptr && !staged_records_.empty()) {
    step("ApplyTransactionAbort", true, [&] {
      err = mgr->page_manager_->ApplyTransactionAbort(txn_id_, staged_records_);
      if (!err.ok()) {
        LOG(ERROR) << "transaction abort undo failed: " << err;
        mgr->fail_stop_.store(true, kRel);
      }
    });
    if (IsFailed()) {
      mgr->fail_stop_.store(true, kRel);
    }
  }
  TransactionManager::ClearTxnStagedWalState(*this);
  step("AbortVersions", true, [&] { mgr->AbortVersions(*this); });
  if (mgr->page_manager_ != nullptr) {
    step("AbortOutOfLineValues", false,
         [&] { mgr->page_manager_->AbortOutOfLineValues(txn_id_); });
  }
  status_.store(TS::kAborted, kRel);
  step(nullptr, false, [&] { mgr->ForgetTransaction(*this); });
  AssignIf(undo_error_out, std::move(err));
  return HasLogRecord() ? Status::kRuntimeError : Status::kSuccess;
}

void Transaction::FinishRunningNoexcept() noexcept {
  if (!IsFinished()) {
    if (tm_ != nullptr) {
      if (tm_->recovery_ != nullptr) {
        try {
          if (Status st = tm_->Abort(*this); !st.ok()) {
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
      status_.store(TS::kAborted, kRel);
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
  if (const TS s = status_.load(kAcq);
      s == TS::kCommitted || s == TS::kAborted) {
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
  const TS s = status_.load(kAcq);
  for (const auto& h : hooks) {
    if (h != nullptr) {
      TryNoexceptLog("transaction finish hook", txn_id_,
                     [&] { h->OnTransactionFinished(s); });
    }
  }
}

Transaction::Transaction(txn_id_t txn_id, TransactionManager* tm,
                         bool read_only)
    : txn_id_(txn_id),
      shard_epoch_(NextShardEpoch()),
      tm_(tm),
      read_only_(read_only),
      status_(TS::kRunning) {}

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
  pending_table_layout_meta_ = std::move(o.pending_table_layout_meta_);
  stats_dirty_tables_ = std::move(o.stats_dirty_tables_);
  stats_dirty_all_ = std::exchange(o.stats_dirty_all_, false);
  stats_only_ = std::exchange(o.stats_only_, false);
  layout_generation_checks_ = std::move(o.layout_generation_checks_);
  live_incarnation_checks_ = std::move(o.live_incarnation_checks_);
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
  cp_ar(stats_dirty_, o.stats_dirty_);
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
  if (o.canceled_.exchange(false, kAcqRel)) {
    Cancel();
  }
  o.abort_started_ns_.store(0, kRel);
  o.catalog_dirty_.store(false, kRel);
  o.stats_dirty_.store(false, kRel);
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
      status_ = TS::kCommitted;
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
    status_.store(TS::kAborted, kRel);
    FinalizeFinishHooks();
    return Status::kRuntimeError;
  }
  if (tm_->recovery_ == nullptr) {
    Status err = Status::kSuccess;
    const Status tail = UnwindAbortWithoutRecoveryNoexcept(&err);
    FinalizeFinishHooks();
    return err.ok() ? tail : err;
  }
  return tm_->Abort(*this);
}

bool Transaction::AddReadSet(const RowPosition& rp) {
  if (IsFinished() || read_state_mutex_ == nullptr) {
    return false;
  }
  std::scoped_lock g(*read_state_mutex_);
  ++read_set_count_;
  if (read_set_.size() < kMaxDiagnosticReadSetEntries) {
    read_set_.insert(rp);
  }
  return true;
}

bool Transaction::TryInsertWriteSet(const RowPosition& rp, Status* error_out) {
  std::shared_ptr<SpillStore> store;
  const size_t raw = tm_ != nullptr
                         ? tm_->write_set_spill_threshold_entries_.load(kAcq)
                         : TransactionManager::kDefaultWriteSetSpillEntries;
  const size_t thresh = detail::CapByTxPool(raw, 16, size_t{320});
  if (tm_ != nullptr && !write_set_.IsDiskSpilled()) {
    if (write_set_spill_store_ == nullptr &&
        write_set_.size() >= std::min<size_t>(thresh, 64)) {
      write_set_spill_store_ = tm_->GetOrCreateWriteSetSpillStore();
    }
    store = write_set_spill_store_;
  }
  uint64_t bytes = 0;
  bool init = false;
  const bool ok =
      write_set_.TryInsert(rp, store, thresh, &bytes, &init, error_out);
  if (tm_ != nullptr) {
    if (init) {
      tm_->write_set_spills_.fetch_add(1, kRlx);
    }
    if (bytes > 0) {
      tm_->write_set_spilled_bytes_.fetch_add(bytes, kRlx);
    }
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
  return IsFailed() || IsFinished() || read_only_ || tm_ == nullptr ||
         IsWounded() || tm_->FailStopped() ||
         (!HasWriteSet(rp) && tm_->HasForeignWriteIntent(*this, rp));
}

void Transaction::ReleaseWriteIntent(const RowPosition& rp) {
  if (tm_ == nullptr || tm_->ReleaseWriteIntent(*this, rp)) {
    write_set_.erase(rp);
  }
}

Transaction::VersionCacheShard& Transaction::ThreadShard() {
  static thread_local uint64_t owner_ep = 0;
  static thread_local VersionCacheShard* shard = nullptr;
  if (shard_epoch_ != 0 && owner_ep == shard_epoch_ && shard != nullptr) {
    return *shard;
  }
  std::scoped_lock g(*read_state_mutex_);
  auto& entry = version_read_caches_[std::this_thread::get_id()];
  if (!entry) {
    entry = std::make_unique<VersionCacheShard>();
  }
  if (shard_epoch_ != 0) {
    owner_ep = shard_epoch_;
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
    return StatusError(SC::kRuntimeError, "transaction already finished");
  }
  if (tm_ != nullptr && tm_->FailStopped()) {
    return detail::FailStoppedError();
  }
  if (tm_ == nullptr || (physical && read_only_ && tm_->VersionShardIdle(rp))) {
    return physical ? StatusOr<std::string_view>(*physical)
                    : Status::kNotExists;
  }
  if (read_only_) {
    VersionCacheShard& s = ThreadShard();
    std::scoped_lock lk(s.mutex);
    if (const auto it = s.entries.find(rp);
        it != s.entries.end() && it->second.epoch == write_epoch_.load(kAcq)) {
      return std::string_view(*it->second.value);
    }
  }
  // Sample write_epoch_ before querying manager to avoid stale cache insert.
  const uint64_t ep = write_epoch_.load(kAcq);
  ASSIGN_OR_RETURN(std::optional<std::string>, served,
                   tm_->ReadVersion(*this, rp, physical, resolve_head));
  if (!served) {
    return physical ? StatusOr<std::string_view>(*physical)
                    : Status::kNotExists;
  }
  VersionCacheShard& s = ThreadShard();
  std::scoped_lock lk(s.mutex);
  constexpr size_t kMaxN = 4096, kMaxB = 1ULL << 20, kMinRet = 16;
  auto retire = [&](std::unique_ptr<std::string>& slot, bool from_e) {
    const size_t n = slot->size();
    s.retired.push_back(std::move(slot));
    if (from_e) {
      s.entries_bytes = SatSub(s.entries_bytes, n);
    }
    s.retired_bytes += n;
  };
  auto trim = [&] {
    while (s.retired.size() > kMaxN ||
           (s.retired.size() > kMinRet && s.retired_bytes > kMaxB)) {
      s.retired_bytes = SatSub(s.retired_bytes, s.retired.front()->size());
      s.retired.pop_front();
    }
  };
  const size_t nb = served->size();
  try {
    auto boxed = std::make_unique<std::string>(std::move(*served));
    if (!read_only_ || write_epoch_.load(kAcq) != ep) {
      retire(boxed, false);
      trim();
      return std::string_view(*s.retired.back());
    }
    auto [it, ins] = s.entries.try_emplace(rp, ep, nullptr);
    if (!ins) {
      retire(it->second.value, true);
      it->second.epoch = ep;
    }
    it->second.value = std::move(boxed);
    s.entries_bytes += nb;
    while (s.entries.size() > kMaxN ||
           (s.entries.size() > 1 && s.entries_bytes > kMaxB)) {
      auto v = s.entries.begin();
      if (v == it) {
        ++v;
      }
      retire(v->second.value, true);
      s.entries.erase(v);
    }
    trim();
    return std::string_view(*it->second.value);
  } catch (const std::bad_alloc&) {
    return StatusError(SC::kMemoryLimitExceeded, "version cache OOM");
  }
}

Status Transaction::RegisterVersionWrite(
    const RowPosition& rp, std::optional<std::string_view> before,
    std::optional<std::string_view> after) {
  if (tm_ == nullptr || read_state_mutex_ == nullptr) {
    return Status::kSuccess;
  }
  std::scoped_lock g(*read_state_mutex_);
  write_epoch_.fetch_add(1, kRel);
  return tm_->RegisterVersionWrite(*this, rp, before, after);
}

bool Transaction::CancelStagedVersion(const RowPosition& rp) {
  bool ok = false;
  return TryNoexceptLog("CancelStagedVersion", txn_id_,
                        [&] {
                          if (tm_ == nullptr) {
                            write_set_.erase(rp);
                            ok = true;
                          } else if (tm_->DropPendingVersion(*this, rp, true)) {
                            InvalidateVersionReadCache();
                            ok = true;
                          }
                        }) &&
         ok;
}

StatusOr<lsn_t> Transaction::AppendLog(const LogRecord& lr) {
  LogRecord copy;
  RETURN_IF_FAIL(CatchLogPrep([&] { copy = lr; }));
  return AppendLog(std::move(copy));
}

StatusOr<lsn_t> Transaction::AppendLog(LogRecord&& record) {
  if (read_only_) {
    return StatusError(SC::kInvalidArgument,
                       "read-only transaction cannot append WAL");
  }
  if (IsFinished() || IsFailed()) {
    return Status::kRuntimeError;
  }
  if (IsWounded()) {
    return Status::kConflicts;
  }
  if (tm_ == nullptr || tm_->logger_ == nullptr) {
    return StatusError(SC::kRuntimeError, "transaction has no WAL logger");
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
  const bool can_reread = tm_->recovery_ != nullptr;
  const size_t reread_lim =
      can_reread
          ? detail::CapByTxPool(tm_->wal_reread_threshold_bytes_.load(kAcq),
                                size_t{4} << 10, 4)
          : std::numeric_limits<size_t>::max();
  bool staged = false;
  size_t newly_charged = 0;
  if (is_payload && !wal_reread_mode_) {
    if (rec_bytes <= reread_lim - std::min(staged_bytes_, reread_lim)) {
      const size_t need = staged_bytes_ + rec_bytes;
      const size_t held = staged_charge_.Bytes();
      bool charge_ok = need <= held;
      if (!charge_ok) {
        constexpr size_t kQuantum = size_t{64} << 10;
        const size_t want =
            need + std::min(kQuantum, SatSub(reread_lim, need)) - held;
        const size_t avail = ProcessMemoryBudget::Global().Available();
        const size_t batch =
            avail >= want ? want : std::max(need - held, avail);
        if (staged_charge_.TryAdd(batch, false)) {
          newly_charged = batch;
          charge_ok = true;
        }
      }
      if (charge_ok && CatchLogPrep([&] {
                         staged_records_.push_back(std::move(record));
                         staged = true;
                       }) != Status::kSuccess) {
        staged_charge_.Release(newly_charged);
        newly_charged = 0;
      }
    }
    if (!staged && !can_reread) {
      return StatusError(SC::kMemoryLimitExceeded,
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
  size_t wanted = 0;
  if (staged) {
    staged_records_.back().record_lsn = start;
    staged_bytes_ += rec_bytes;
  } else if (is_payload) {
    try {
      if (!wal_reread_mode_) {
        wal_reread_mode_ = true;
        tm_->wal_reread_activations_.fetch_add(1, kRlx);
        auto pws = std::make_unique<PendingWalState>();
        pws->own_lsn_inline_cap =
            std::clamp<size_t>(reread_lim / (4 * sizeof(lsn_t)), 64, 4096);
        pws->lsm_inline_cap = std::clamp<size_t>(
            reread_lim / (4 * sizeof(PendingLsmSlot)), 128, 8192);
        pws->spill_writer_buf_bytes =
            std::clamp<size_t>(reread_lim / 4, 512, 16384);
        pws->lsm_runs.reserve(kMaxPendingLsmRuns);
        for (LogRecord& sr : staged_records_) {
          if (IsWalPayloadType(sr.type)) {
            AppendPendingWalRecord(pws.get(), sr, sr.record_lsn,
                                   &HashPendingLsmKey);
          }
          FreeVec(sr.key);
          FreeVec(sr.redo_data);
          FreeVec(sr.undo_data);
        }
        pending_wal_state_ = std::move(pws);
      }
      if (PendingWalState* pws = pending_wal_state_.get();
          pws != nullptr && !pws->degraded) {
        AppendPendingWalRecord(pws, record, start, &HashPendingLsmKey);
        need_own = pws->own_lsns_inline.size() >= pws->own_lsn_inline_cap;
        need_lsm = pws->lsm_inline.size() >= pws->lsm_inline_cap;
        wanted = PendingWalResidentBytes<PendingWalState, PendingLsmSlot>(*pws);
        need_charge = need_own || need_lsm || wanted > pws->mem_charge.Bytes();
      }
    } catch (...) {
      LOG(WARN) << "pending WAL reread degraded (txn " << txn_id_
                << "): " << StatusFromCurrentException("unknown");
      if (pending_wal_state_ != nullptr) {
        pending_wal_state_->DegradeInline();
      }
    }
    FreeVec(staged_records_);
    staged_charge_.ReleaseAll();
    staged_bytes_ = 0;
  }
  undo_staging.Disarm();
  chain_guard.unlock();
  if (need_charge) {
    FlushPendingWalStateOutsideLock(need_own, need_lsm, wanted);
  }
  return start;
}

OutOfLineStore* Transaction::OutOfLineStorePtr() const noexcept {
  PageManager* pm = tm_ != nullptr ? tm_->page_manager_ : nullptr;
  return pm != nullptr ? &pm->GetOutOfLineStore() : nullptr;
}

TxnOutOfLineResolver Transaction::MakeOutOfLineResolver() const {
  OutOfLineStore* s = OutOfLineStorePtr();
  return s == nullptr ? TxnOutOfLineResolver{nullptr, txn_id_, nullptr}
                      : TxnOutOfLineResolver{s, txn_id_, s->AcquirePin()};
}

StatusOr<OutOfLineValueId> Transaction::WriteOutOfLineValue(
    std::string_view payload) {
  OutOfLineStore* store = OutOfLineStorePtr();
  if (store == nullptr || tm_ == nullptr || tm_->logger_ == nullptr) {
    return StatusError(SC::kRuntimeError, "out-of-line store/logger missing");
  }
  const uint32_t csz = store->EffectiveChunkSize(
      std::min(Logger::kMaxRecordSize, tm_->logger_->SegmentSize()));
  uint32_t chunks = 0, crc = 0;
  ASSIGN_OR_RETURN(
      OutOfLineValueId, id,
      store->StagePendingValue(txn_id_, payload, csz, &chunks, &crc));
  const std::string raw = id.ToRawBytes();
  auto emit = [&](LogRecord&& lr) -> Status {
    const Status st = AppendLog(std::move(lr)).GetStatus();
    if (!st.ok()) {
      MarkFailed();
    }
    return st;
  };
  size_t pos = 0;
  for (uint32_t c = 0; c < chunks; ++c) {
    const size_t n = std::min<size_t>(csz, payload.size() - pos);
    RETURN_IF_FAIL(emit(LogRecord::ValueChunkLogRecord(
        0, txn_id_, raw, c, payload.substr(pos, n))));
    store->RecordWalPayloadBytes(n);
    pos += n;
  }
  RETURN_IF_FAIL(emit(LogRecord::ValueSealLogRecord(
      0, txn_id_, raw, payload.size(), csz, chunks, crc)));
  return id;
}

StatusOr<lsn_t> Transaction::LsmPutBatchLog(
    page_id_t root, std::string_view suffix,
    const std::vector<std::string>& prefixes) {
  if (prefixes.size() > LogRecord::kMaxLsmBatchKeys) {
    return StatusError(SC::kInvalidArgument,
                       "too many keys for one kLsmPutBatch record");
  }
  if (std::ranges::any_of(prefixes, [](const std::string& p) {
        return p.size() > LogRecord::kMaxLsmBatchPrefixBytes;
      })) {
    return StatusError(SC::kInvalidArgument,
                       "prefix exceeds kLsmPutBatch 16-bit length limit");
  }
  return AppendLog(
      LogRecord::LsmPutBatchLogRecord(0, txn_id_, root, suffix, prefixes));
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
  TimeoutOverrideMs().store(timeout.count(), kRel);
}

Ms Transaction::DefaultStatementTimeout() noexcept {
  if (const int64_t over = TimeoutOverrideMs().load(kAcq); over >= 0) {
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
  return IsCanceled() ? StatusError(SC::kQueryCanceled, "query canceled")
                      : CheckDeadlineNs(statement_deadline_ns_.load(kRlx));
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
  if (const auto* c = ::tinylamb::ThreadStatementCancelFlag();
      c != nullptr && c->load(kAcq)) {
    return StatusError(SC::kQueryCanceled, "query canceled");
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
    if (const lsn_t pub = tm_->last_published_commit_lsn_.load(kAcq);
        pub != 0) {
      RecordDurabilityDependence(pub);
    }
  }
}

Transaction::PendingTableLayoutMeta&
Transaction::GetOrAddPendingTableLayoutMeta(page_id_t first_pid) {
  for (auto& entry : pending_table_layout_meta_) {
    if (entry.first_pid == first_pid) {
      return entry;
    }
  }
  pending_table_layout_meta_.push_back(
      PendingTableLayoutMeta{.first_pid = first_pid, .incarnation = {}});
  return pending_table_layout_meta_.back();
}

void Transaction::NoteMutatedTableIncarnation(
    const std::shared_ptr<TableIncarnation>& inc, page_id_t first_pid) {
  if (inc != nullptr &&
      std::ranges::none_of(mutated_incarnations_, [&](const auto& w) {
        return w.lock().get() == inc.get();
      })) {
    mutated_incarnations_.emplace_back(inc);
  }
  if (first_pid != 0 && first_pid != std::numeric_limits<page_id_t>::max()) {
    auto& entry = GetOrAddPendingTableLayoutMeta(first_pid);
    if (!entry.dropped) {
      entry.mutated = true;
      entry.mutated_after_stats_reset = true;
      if (inc != nullptr) {
        entry.incarnation = inc;
      }
    }
  }
}

void Transaction::NoteTableMutationDelta(page_id_t first_pid, uint64_t delta,
                                         uint64_t deleted_delta) {
  if (delta == 0 || first_pid == 0 ||
      first_pid == std::numeric_limits<page_id_t>::max()) {
    return;
  }
  auto& entry = GetOrAddPendingTableLayoutMeta(first_pid);
  if (entry.dropped) {
    return;
  }
  entry.mutated_after_stats_reset = true;
  const uint64_t clamped_del = std::min(deleted_delta, delta);
  entry.mutation_delta =
      entry.mutation_delta > std::numeric_limits<uint64_t>::max() - delta
          ? std::numeric_limits<uint64_t>::max()
          : entry.mutation_delta + delta;
  const uint64_t next_del =
      entry.deleted_mutation_delta >
              std::numeric_limits<uint64_t>::max() - clamped_del
          ? std::numeric_limits<uint64_t>::max()
          : entry.deleted_mutation_delta + clamped_del;
  entry.deleted_mutation_delta = std::min(next_del, entry.mutation_delta);
}

void Transaction::NoteTableStatsReset(
    page_id_t first_pid, const std::shared_ptr<TableIncarnation>& inc,
    uint64_t stats_gen, uint64_t initial_mutations,
    uint64_t initial_deleted_mutations) {
  if (first_pid == 0 || first_pid == std::numeric_limits<page_id_t>::max()) {
    return;
  }
  auto& entry = GetOrAddPendingTableLayoutMeta(first_pid);
  if (entry.dropped) {
    return;
  }
  entry.stats_reset = true;
  entry.mutated_after_stats_reset = false;
  entry.expected_pre_bump_gen = 0;
  entry.stats_gen = std::max(entry.stats_gen, stats_gen);
  entry.mutation_delta = initial_mutations;
  entry.deleted_mutation_delta =
      std::min(initial_deleted_mutations, initial_mutations);
  if (inc != nullptr) {
    entry.incarnation = inc;
  }
}

void Transaction::NoteTableCreated(page_id_t first_pid,
                                   const std::shared_ptr<TableIncarnation>& inc,
                                   bool unshared) {
  if (first_pid == 0 || first_pid == std::numeric_limits<page_id_t>::max()) {
    return;
  }
  auto& entry = GetOrAddPendingTableLayoutMeta(first_pid);
  entry = PendingTableLayoutMeta{
      .first_pid = first_pid,
      .incarnation = inc,
      .created = true,
      .created_unshared = unshared,
  };
}

void Transaction::ClearCreatedTableUnshared(
    const std::shared_ptr<TableIncarnation>& inc) noexcept {
  if (inc == nullptr) {
    return;
  }
  for (auto& entry : pending_table_layout_meta_) {
    if (entry.created_unshared && entry.incarnation.lock().get() == inc.get()) {
      entry.created_unshared = false;
    }
  }
}

void Transaction::NoteTableDropped(page_id_t first_pid) {
  if (first_pid == 0 || first_pid == std::numeric_limits<page_id_t>::max()) {
    return;
  }
  auto& entry = GetOrAddPendingTableLayoutMeta(first_pid);
  entry = PendingTableLayoutMeta{
      .first_pid = first_pid,
      .incarnation = {},
      .dropped = true,
  };
}

bool Transaction::CanPreBumpSameTxnStats(page_id_t first_pid,
                                         uint64_t analyzed_gen) const {
  if (first_pid == 0 || first_pid == std::numeric_limits<page_id_t>::max() ||
      analyzed_gen == 0 ||
      analyzed_gen > std::numeric_limits<uint64_t>::max() - 2 ||
      HasCommitsAfterSnapshot()) {
    return false;
  }
  const auto it = std::ranges::find(pending_table_layout_meta_, first_pid,
                                    &PendingTableLayoutMeta::first_pid);
  if (it == pending_table_layout_meta_.end()) {
    return false;
  }
  const PendingTableLayoutMeta& entry = *it;
  if (entry.dropped || entry.created || !entry.mutated || !entry.stats_reset ||
      entry.mutated_after_stats_reset || entry.mutation_delta != 0 ||
      entry.expected_pre_bump_gen != 0 || entry.stats_gen != analyzed_gen) {
    return false;
  }
  const std::shared_ptr<TableIncarnation> inc = entry.incarnation.lock();
  return inc != nullptr && !inc->RowsRewrittenInPlace() &&
         inc->LayoutGeneration() == analyzed_gen;
}

void Transaction::MarkStatsPreBumped(page_id_t first_pid,
                                     uint64_t analyzed_gen) {
  if (first_pid == 0 || first_pid == std::numeric_limits<page_id_t>::max() ||
      analyzed_gen == 0 ||
      analyzed_gen > std::numeric_limits<uint64_t>::max() - 2) {
    return;
  }
  const auto it = std::ranges::find(pending_table_layout_meta_, first_pid,
                                    &PendingTableLayoutMeta::first_pid);
  if (it != pending_table_layout_meta_.end() && !it->dropped && !it->created &&
      it->stats_reset && it->stats_gen == analyzed_gen) {
    it->expected_pre_bump_gen = analyzed_gen;
    it->stats_gen = analyzed_gen + 1;
  }
}

bool Transaction::HasDurableTableLayoutMeta() const noexcept {
  return std::ranges::any_of(pending_table_layout_meta_, [](const auto& e) {
    return e.first_pid != 0 &&
           (e.mutation_delta > 0 || e.stats_reset || e.created || e.dropped);
  });
}

bool Transaction::NeedsExclusiveLayoutCommit() const noexcept {
  return std::ranges::any_of(pending_table_layout_meta_, [](const auto& e) {
    return e.first_pid != 0 && (e.stats_reset || e.created || e.dropped);
  });
}

bool Transaction::IsStatsOnlyCommit() const noexcept {
  if (!stats_only_ || !IsStatsDirty() || IsCatalogDirty() ||
      !mutated_incarnations_.empty()) {
    return false;
  }
  return std::ranges::none_of(pending_table_layout_meta_,
                              [](const PendingTableLayoutMeta& e) {
                                return e.mutated || e.created || e.dropped;
                              });
}

void Transaction::MarkStatsDirty(std::string_view canonical_lower) {
  constexpr size_t kMaxTrackedStatsDirtyTables = 64;
  stats_dirty_.store(true, kRel);
  if (canonical_lower.empty()) {
    stats_dirty_all_ = true;
    stats_dirty_tables_.clear();
    return;
  }
  if (stats_dirty_all_) {
    return;
  }
  if (std::ranges::find(stats_dirty_tables_, canonical_lower) !=
      stats_dirty_tables_.end()) {
    return;
  }
  if (stats_dirty_tables_.size() >= kMaxTrackedStatsDirtyTables) {
    stats_dirty_all_ = true;
    stats_dirty_tables_.clear();
    return;
  }
  stats_dirty_tables_.emplace_back(canonical_lower);
}

void Transaction::AdvanceOwnLayoutGenerationCheck(
    const std::shared_ptr<TableIncarnation>& inc, uint64_t delta) {
  if (inc != nullptr) {
    for (auto& check : layout_generation_checks_) {
      if (check.incarnation == inc) {
        check.expected_generation += delta;
      }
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
    page_id_t root, std::optional<std::string_view> encoded_key) {
  if (tm_ != nullptr) {
    if (!encoded_key) {
      tm_->DisableIndexKeyTracking();
    }
    tm_->index_mutation_shards_[TransactionManager::IndexMutationShardIndex(
                                    root)]
        .epoch.fetch_add(1, kRel);
  }
  if (std::ranges::find(mutated_index_roots_, root) ==
      mutated_index_roots_.end()) {
    mutated_index_roots_.push_back(root);
    if (tm_ != nullptr) {
      tm_->index_mutation_shards_[TransactionManager::IndexMutationShardIndex(
                                      root)]
          .pending.fetch_add(1, kRel);
      tm_->pending_index_mutation_count_.fetch_add(1, kRel);
    }
  }
  if (tm_ != nullptr && encoded_key) {
    tm_->TrackIndexKeyMutation(ID(), root, *encoded_key);
  }
}

void Transaction::MarkAbortStarted() noexcept {
  int64_t expected = 0;
  (void)abort_started_ns_.compare_exchange_strong(
      expected, std::max<int64_t>(1, NowNs()), kAcqRel, kAcq);
}

size_t Transaction::VersionReadCacheBytesForTest() {
  VersionCacheShard& s = ThreadShard();
  std::scoped_lock lk(s.mutex);
  return s.entries_bytes + s.retired_bytes;
}

std::ostream& operator<<(std::ostream& o, const Transaction& t) {
  return o << "Transaction(id=" << t.txn_id_ << ", status=" << t.status_
           << ", prev_lsn=" << t.prev_lsn_ << ", read_set=" << t.read_set_count_
           << ", write_set=" << t.write_set_.size() << ")";
}

}  // namespace tinylamb
