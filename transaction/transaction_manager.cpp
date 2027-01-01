/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "transaction/transaction_manager.hpp"

#include <bitset>
#include <cstdio>
#include <cstring>
#include <exception>
#include <new>
#include <ranges>
#include <unordered_set>

#include "common/container_util.hpp"
#include "common/crc32c.hpp"
#include "common/exception_status.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "common/spill/spill_store.hpp"
#include "common/unwind_guard.hpp"
#include "page/page_manager.hpp"
#include "recovery/logger.hpp"
#include "recovery/recovery_manager.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {

namespace detail {
size_t CapByTxPool(size_t cap, size_t floor, size_t divisor) noexcept {
  const size_t pool =
      ProcessMemoryBudget::Global().EffectivePoolMaxBytes(MemoryPoolKind::kTx);
  return pool > 0 ? std::min(cap, std::max(floor, pool / divisor)) : cap;
}
}  // namespace detail

namespace {
using Clock = std::chrono::steady_clock;
using Ms = std::chrono::milliseconds;
using Ns = std::chrono::nanoseconds;
using SC = StatusCode;
using TS = TransactionStatus;
using DP = TransactionManager::DeadlockPolicy;
using F = Transaction::IntentWaitFailure;
using SharedULock = std::unique_lock<std::shared_mutex>;
using SharedSLock = std::shared_lock<std::shared_mutex>;
using detail::kAcq;
using detail::kAcqRel;
using detail::kRel;
using detail::kRlx;
constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
constexpr lsn_t kMaxLsn = std::numeric_limits<lsn_t>::max();
constexpr auto kTx = MemoryPoolKind::kTx;

uint64_t ElapsedNs(Clock::time_point t0) noexcept {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<Ns>(Clock::now() - t0).count());
}
int64_t NowMs() noexcept {
  return std::chrono::duration_cast<Ms>(Clock::now().time_since_epoch())
      .count();
}
void WakeCv(std::mutex& mu, std::condition_variable& cv) noexcept {
  {
    std::scoped_lock lk(mu);
  }
  cv.notify_all();
}
void StopWorker(std::atomic<bool>& stop, std::mutex& mu,
                std::condition_variable& cv, auto& w) noexcept {
  stop.store(true, kRel);
  WakeCv(mu, cv);
  if (w.joinable()) {
    w.join();
  }
}
size_t VersionSpillLimit(size_t raw) noexcept {
  return detail::CapByTxPool(raw, size_t{4} << 10, 4);
}
template <typename T>
T AtomicSatSub(std::atomic<T>& dst, T d, std::memory_order ok = kRlx) noexcept {
  T cur = dst.load(ok == kRlx ? kRlx : kAcq);
  while (cur > 0) {
    const T sub = std::min(cur, d);
    if (dst.compare_exchange_weak(cur, cur - sub, ok, kRlx)) {
      return sub;
    }
  }
  return 0;
}
template <typename T, typename Cmp = std::less<>>
void SortUnique(std::vector<T>& v, Cmp cmp = {}) {
  std::sort(v.begin(), v.end(), cmp);
  v.erase(std::unique(v.begin(), v.end()), v.end());
}
template <typename Fn>
void RunNoexceptOp(const char* op, txn_id_t id, const char* ctx,
                   Fn&& fn) noexcept {
  try {
    fn();
  } catch (const std::exception& e) {
    (void)std::fprintf(stderr, "tinylamb: %s failed during %s (txn %llu): %s\n",
                       op, ctx, static_cast<unsigned long long>(id), e.what());
  } catch (...) {
    (void)std::fprintf(stderr,
                       "tinylamb: %s failed during %s (txn %llu): unknown\n",
                       op, ctx, static_cast<unsigned long long>(id));
  }
}
bool RateLimitElapsed(std::atomic<int64_t>& last_ms,
                      int64_t interval) noexcept {
  const int64_t now = NowMs();
  int64_t prev = last_ms.load(kRlx);
  return (prev == 0 || now - prev >= interval) &&
         last_ms.compare_exchange_strong(prev, now == 0 ? 1 : now, kRlx);
}
bool ProgressResetDisabled() {
  thread_local uint64_t gen = 0;
  thread_local bool val = false;
  if (const uint64_t g = platform::EnvGeneration(); gen != g) [[unlikely]] {
    val = platform::EnvTruthy("TINYLAMB_INTENT_NO_PROGRESS_RESET");
    gen = g;
  }
  return val;
}
int64_t CachedSizeEnvOr(const char* name, uint64_t& gen, int64_t& cached,
                        int64_t dflt, bool allow_zero) {
  if (const uint64_t g = platform::EnvGeneration(); gen != g) [[unlikely]] {
    const auto v = platform::ParseUnsignedSizeEnv(platform::GetEnv(name));
    cached = (v && (*v > 0 || allow_zero) &&
              *v <= static_cast<size_t>(std::numeric_limits<int64_t>::max()))
                 ? static_cast<int64_t>(*v)
                 : dflt;
    gen = g;
  }
  return cached;
}
void ClampToStatement(const Transaction& txn, Clock::time_point* dl) noexcept {
  if (const int64_t sd = txn.StatementDeadlineNs(); sd != 0) {
    *dl = std::min(*dl, Clock::time_point(Ns(sd)));
  }
}
void LogWalError(const char* ctx, RecoveryManager::WalScanStep step, lsn_t lsn,
                 txn_id_t owner, lsn_t end = 0) {
  LOG(ERROR) << ctx
             << (step == RecoveryManager::WalScanStep::kCorrupt
                     ? " hit corrupt WAL record"
                     : " failed")
             << " at LSN " << lsn
             << (end != 0 ? " (end=" + std::to_string(end) + ")" : "")
             << " for txn " << owner;
}

template <typename Shard, typename SegVec, typename Fn>
void WithShard(Shard& shard, Fn&& fn) {
  SegVec drops;
  bool notify = false;
  {
    std::scoped_lock lk(shard.mutex);
    if constexpr (std::is_void_v<std::invoke_result_t<Fn&, Shard&, SegVec&>>) {
      fn(shard, drops);
    } else {
      notify = fn(shard, drops) && shard.waiter_count.load(kRlx) > 0;
    }
  }
  // TXN-06: release spilled segments outside shard.mutex.
  drops.clear();
  if (notify) {
    shard.write_intent_released.notify_all();
  }
}
template <typename Shards, typename SegVec, typename Fn>
void ForEachShard(Shards& shards, Fn&& fn, size_t begin = 0, size_t count = 0) {
  const size_t n = shards.size(), w = count == 0 ? n : count;
  for (size_t i = 0; i < w; ++i) {
    WithShard<std::remove_reference_t<decltype(shards[0])>, SegVec>(
        shards[(begin + i) % n], fn);
  }
}

thread_local std::vector<std::pair<const TransactionManager::IndexGate*,
                                   std::shared_ptr<std::atomic<uint32_t>>>>
    tls_read_gates;
std::shared_ptr<std::atomic<uint32_t>> FindTlsGate(
    const TransactionManager::IndexGate* g) noexcept {
  for (auto& e : tls_read_gates) {
    if (e.first == g) {
      return e.second;
    }
  }
  return nullptr;
}

template <size_t N, typename ShardsArray>
struct ShardNotifyBatcher {
  explicit ShardNotifyBatcher(ShardsArray& s) noexcept : shards(s) {}
  void Mark(size_t idx) noexcept {
    if (shards[idx].waiter_count.load(kRlx) != 0) {
      pending.set(idx);
      any = true;
    }
  }
  void MaybeFlush() {
    if (any && ++rows >= 256) [[unlikely]] {
      Flush();
    }
  }
  void Flush() {
    if (!any) {
      return;
    }
    for (size_t i = 0; i < N; ++i) {
      if (pending.test(i)) {
        shards[i].write_intent_released.notify_all();
      }
    }
    pending.reset();
    any = false;
    rows = 0;
  }
  ShardsArray& shards;
  std::bitset<N> pending;
  bool any{false};
  size_t rows{0};
};

class WaiterSlotGuard {
 public:
  WaiterSlotGuard(const std::atomic<size_t>& lim_ref,
                  std::atomic<size_t>& act_ref, bool acq) noexcept
      : active_(&act_ref) {
    if (!acq) {
      return;
    }
    const size_t lim = lim_ref.load(kAcq);
    if (lim == 0) {
      acquired_ = true;
      return;
    }
    for (size_t cur = active_->load(kRlx); cur < lim;) {
      if (active_->compare_exchange_weak(cur, cur + 1, kAcqRel, kRlx)) {
        acquired_ = counted_ = true;
        return;
      }
    }
  }
  WaiterSlotGuard(const WaiterSlotGuard&) = delete;
  WaiterSlotGuard& operator=(const WaiterSlotGuard&) = delete;
  WaiterSlotGuard(WaiterSlotGuard&&) = delete;
  WaiterSlotGuard& operator=(WaiterSlotGuard&&) = delete;
  ~WaiterSlotGuard() {
    if (counted_) {
      active_->fetch_sub(1, kRel);
    }
  }
  [[nodiscard]] bool Acquired() const noexcept { return acquired_; }

 private:
  std::atomic<size_t>* active_;
  bool acquired_{false}, counted_{false};
};

void DisableIndexHistory(auto& h, uint64_t ts) noexcept {
  h.precise = false;
  h.forgotten_through_ts = std::max(ts, h.forgotten_through_ts);
  h.pending.clear();
  h.committed.clear();
  h.pending_bytes = h.pending_keys = h.history_bytes = 0;
}
const auto* PendingLocked(const auto& shard, const RowPosition& rp) {
  const auto it = shard.versions.find(rp);
  if (it != shard.versions.end()) {
    const auto& opt = it->second.pending;
    if (opt.has_value()) {
      return &opt.value();
    }
  }
  return static_cast<decltype(&(*it->second.pending))>(nullptr);
}
const auto* FindVisibleVersion(const auto& chain, uint64_t ts) noexcept {
  for (const auto& v : std::ranges::reverse_view(chain.committed)) {
    if (v.begin_ts <= ts && ts < v.end_ts) {
      return &v;
    }
  }
  return static_cast<decltype(&chain.committed.front())>(nullptr);
}

StatusOr<std::optional<std::string>> ReadSpilledPayload(const auto& ref) {
  if (ref.segment == nullptr || ref.segment->store == nullptr) {
    return StatusError(SC::kCorrupt, "missing spill store for MVCC version");
  }
  if (ref.length > (64U << 20)) {
    return StatusError(SC::kCorrupt, "spilled MVCC version length invalid");
  }
  std::string out(ref.length, '\0');
  RETURN_IF_FAIL(ref.segment->store->Read(ref.segment->segment_id, ref.offset,
                                          out.data(), ref.length));
  if (Crc32cOf(out.data(), out.size()) != ref.crc32) {
    return StatusError(SC::kCorrupt, "CRC mismatch on spilled MVCC version");
  }
  return std::optional<std::string>(std::move(out));
}

bool ReadWalAt(Logger* logger, RecoveryManager* rec, lsn_t lsn, LogRecord* dst,
               size_t* n_out = nullptr) {
  auto ok = [&](size_t n) {
    if (n_out != nullptr) {
      *n_out = n;
    }
    return true;
  };
  try {
    if (logger != nullptr) {
      std::array<char, 8> hdr{};
      if (logger->TryCopyBuffered(lsn, hdr.data(), hdr.size())) {
        uint16_t magic = 0, ver = 0;
        uint32_t len = 0;
        std::memcpy(&magic, hdr.data(), 2);
        std::memcpy(&ver, hdr.data() + 2, 2);
        std::memcpy(&len, hdr.data() + 4, 4);
        if (magic == LogRecord::kLogRecordMagic &&
            ver == LogRecord::kCurrentVersion && len >= 30 &&
            len <= Logger::kMaxRecordSize) {
          std::string buf(len, '\0');
          if (logger->TryCopyBuffered(lsn, buf.data(), len) &&
              dst->Deserialize(buf.data(), len) == len) {
            return ok(len);
          }
        }
      }
    }
    if (rec != nullptr && rec->ReadLog(lsn, dst)) {
      return ok(dst->Size());
    }
  } catch (const std::exception&) {
    return false;
  }
  return false;
}

template <typename Visitor>
bool ReplayWalLsns(Logger* logger, RecoveryManager* rec,
                   std::atomic<uint64_t>& wb, std::span<const lsn_t> lsns,
                   lsn_t end_lsn, uint64_t txn_id, const char* ctx,
                   Visitor&& on_rec) {
  if (lsns.empty()) {
    return true;
  }
  if (rec != nullptr) {
    lsn_t failed = lsns.front();
    const auto step = rec->ReadWalRecordsAtLsns(
        lsns, end_lsn,
        [&](lsn_t l, LogRecord& r, size_t n) {
          wb.fetch_add(n, kRlx);
          return on_rec(l, r, n);
        },
        &failed, logger);
    if (step != RecoveryManager::WalScanStep::kRecord) {
      LogWalError(ctx, step, failed, txn_id);
      return false;
    }
    return true;
  }
  LogRecord r;
  for (const lsn_t l : lsns) {
    size_t n = 0;
    if (!ReadWalAt(logger, rec, l, &r, &n)) {
      return false;
    }
    wb.fetch_add(n, kRlx);
    if (!on_rec(l, r, n)) {
      break;
    }
  }
  return true;
}

template <typename StepFn>
void WalkWalBack(Logger* logger, RecoveryManager* rec, lsn_t cur, lsn_t first,
                 StepFn&& step) {
  if (rec != nullptr) {
    rec->WalkWalRecordsBackward(cur, step, logger);
    return;
  }
  LogRecord r;
  for (size_t n = 0; cur >= first && ReadWalAt(logger, rec, cur, &r, &n);) {
    const auto nxt = step(cur, r, n);
    if (!nxt) {
      break;
    }
    cur = *nxt;
  }
}

bool WalkWalFwd(Logger* logger, RecoveryManager* rec, std::atomic<uint64_t>& wb,
                txn_id_t owner, lsn_t first, lsn_t end,
                const std::function<void(lsn_t, LogRecord&)>& fn,
                const char* ctx) {
  try {
    if (first >= end) {
      return true;
    }
    if (rec != nullptr) {
      lsn_t failed = first;
      const auto step = rec->WalkWalRecordsForward(
          first, end,
          [&](lsn_t l, LogRecord& r, size_t n) {
            wb.fetch_add(n, kRlx);
            if (r.owner == owner) {
              fn(l, r);
            }
          },
          &failed, logger);
      if (step != RecoveryManager::WalScanStep::kRecord) {
        LogWalError(ctx, step, failed, owner, end);
        return false;
      }
      return true;
    }
    LogRecord r;
    for (lsn_t cur = first; cur < end;) {
      size_t n = 0;
      if (!ReadWalAt(logger, rec, cur, &r, &n) || n == 0 || n > kMaxLsn - cur) {
        return false;
      }
      wb.fetch_add(n, kRlx);
      if (r.owner == owner) {
        fn(cur, r);
      }
      cur += static_cast<lsn_t>(n);
    }
    return true;
  } catch (const std::exception&) {
    return false;
  }
}

template <typename SegHandle, typename Fn>
bool ReadSpilledLsns(const std::shared_ptr<SpillStore>& store,
                     std::unique_ptr<SpillSegmentWriter>& writer, size_t bbuf,
                     Fn&& on_span, const bool* wal_failed) {
  auto seg = writer->Finish(false);
  if (!seg.HasValue()) {
    writer->Abort();  // NOLINT(bugprone-unused-return-value)
    return false;
  }
  if (seg.Value() == kInvalidSpillSegmentId) {
    return true;
  }
  if (store == nullptr) {
    return false;
  }
  const SegHandle guard(store, seg.Value());
  SpillSegmentReader rd(store.get(), seg.Value(),
                        std::clamp<size_t>(bbuf, 512, 16384));
  if (!rd.Open().ok() || rd.TotalSize() % sizeof(lsn_t) != 0) {
    return false;
  }
  std::array<lsn_t, 512> chunk{};
  while (!rd.Eof()) {
    auto n_or = rd.ReadUpTo(chunk.data(), sizeof(chunk));
    if (!n_or.HasValue()) {
      return false;
    }
    const size_t n = n_or.Value() / sizeof(lsn_t);
    if (n == 0 || !on_span(std::span<const lsn_t>(chunk.data(), n)) ||
        *wal_failed) {
      break;
    }
  }
  return true;
}

template <typename SlotT>
bool CollectRunLsns(const auto& run, std::span<const uint64_t> hashes,
                    std::vector<SlotT>* buf, std::vector<lsn_t>* out,
                    size_t block_slots) {
  const auto& bmax = run.block_max_hashes;
  if (run.segment == nullptr || run.segment->store == nullptr ||
      run.entry_count == 0 || hashes.empty() || bmax.empty() ||
      hashes.back() < run.min_hash || hashes.front() > run.max_hash) {
    return true;
  }
  std::vector<std::pair<size_t, size_t>> spans;
  auto bit = bmax.begin();
  for (const uint64_t h : hashes) {
    if (h < run.min_hash) {
      continue;
    }
    if (h > run.max_hash) {
      break;
    }
    bit = std::lower_bound(bit, bmax.end(), h);
    if (bit == bmax.end()) {
      break;
    }
    const auto bf = static_cast<size_t>(bit - bmax.begin());
    const size_t bl =
        std::min(static_cast<size_t>(std::upper_bound(bit, bmax.end(), h) -
                                     bmax.begin()),
                 bmax.size() - 1);
    if (!spans.empty() && bf <= spans.back().second) {
      spans.back().second = std::max(spans.back().second, bl + 1);
    } else {
      spans.emplace_back(bf, bl + 1);
    }
  }
  size_t q = 0;
  for (const auto& [sb, se] : spans) {
    for (size_t b = sb; b < se && q < hashes.size(); b += 16) {
      const size_t s0 = b * block_slots;
      const size_t cnt =
          std::min(std::min(se, b + 16) * block_slots, run.entry_count) - s0;
      buf->resize(cnt);
      if (!run.segment->store
               ->Read(run.segment->segment_id,
                      static_cast<uint64_t>(s0) * sizeof(SlotT), buf->data(),
                      cnt * sizeof(SlotT))
               .ok()) {
        return false;
      }
      size_t s = 0;
      if (hashes.size() == 1) {
        s = static_cast<size_t>(
            std::lower_bound(
                buf->begin(), buf->end(), hashes[0],
                [](const SlotT& sl, uint64_t h) { return sl.hash64 < h; }) -
            buf->begin());
      }
      while (s < cnt && q < hashes.size()) {
        const uint64_t sh = (*buf)[s].hash64;
        if (sh < hashes[q]) {
          ++s;
        } else if (hashes[q] < sh) {
          ++q;
        } else {
          out->push_back((*buf)[s++].rec_lsn);
        }
      }
    }
  }
  return true;
}

struct LsmCandidates {
  bool indexed{false}, has_log{false};
  lsn_t first{0}, cur{0}, end{0};
  std::vector<lsn_t> lsns;
};
LsmCandidates CollectPendingLsmLsns(const Transaction& txn,
                                    std::span<const uint64_t> hashes, bool desc,
                                    std::mutex& mu, const auto* pws,
                                    size_t block_slots) {
  LsmCandidates out;
  bool use_idx = false;
  std::remove_const_t<decltype(pws->lsm_runs)> runs;
  {
    std::scoped_lock g(mu);
    out.cur = txn.PrevLSN();
    out.first = txn.FirstLSN();
    out.end = txn.PrevRecordEndLSN();
    out.has_log = txn.HasLogRecord();
    if (out.has_log && (!desc || out.cur >= out.first) && pws != nullptr &&
        !pws->degraded) {
      use_idx = true;
      for (const auto& sl : pws->lsm_inline) {
        if (hashes.size() == 1
                ? sl.hash64 == hashes[0]
                : std::binary_search(hashes.begin(), hashes.end(), sl.hash64)) {
          out.lsns.push_back(sl.rec_lsn);
        }
      }
      for (const auto& r : pws->lsm_runs) {
        if (hashes.back() >= r.min_hash && hashes.front() <= r.max_hash) {
          runs.push_back(r);
        }
      }
    }
  }
  if (!use_idx) {
    return out;
  }
  std::remove_const_t<decltype(pws->lsm_inline)> buf;
  for (const auto& r : runs) {
    if (!CollectRunLsns(r, hashes, &buf, &out.lsns, block_slots)) {
      out.lsns.clear();
      return out;
    }
  }
  if (desc) {
    SortUnique(out.lsns, std::greater<>{});
  } else {
    SortUnique(out.lsns);
  }
  out.indexed = true;
  return out;
}
}  // namespace

TransactionManager::VersionMapIter TransactionManager::EraseChainLocked(
    VersionShard& shard, VersionMapIter it, SegVec* drops) {
  ReleaseChainLocked(&it->second, drops);
  const RowPosition rp = it->first;
  auto next = shard.versions.erase(it);
  ForgetVersionChain(rp);
  return next;
}

TransactionManager::TransactionManager(PageManager* pm, Logger* l,
                                       RecoveryManager* r)
    : page_manager_(pm), logger_(l), recovery_(r) {
  static thread_local uint64_t g = 0;
  static thread_local int64_t lim = 5'000;
  write_intent_wait_limit_ms_.store(
      CachedSizeEnvOr("TINYLAMB_WRITE_INTENT_WAIT_MS", g, lim, 5'000, false),
      kRel);
  WireDurabilityWaiter();
  try {
    gc_worker_ = std::thread([this] { GcWorkerLoop(); });
  } catch (...) {
    gc_stop_.store(true, kRel);
    LOG(ERROR) << "failed to start GC worker: "
               << StatusFromCurrentException("unknown");
  }
  std::scoped_lock lk(deadlock_detector_mutex_);
  if (GetDeadlockPolicy() == DP::kDeadlockDetect) {
    StartDeadlockDetectorLocked(false);
  }
}

void TransactionManager::StartDeadlockDetectorLocked(bool warn_only) {
  if (deadlock_detector_.joinable()) {
    return;
  }
  deadlock_detector_stop_.store(false, kRel);
  try {
    deadlock_detector_ = std::thread([this] { DeadlockDetectorLoop(); });
  } catch (...) {
    LOG(ERROR) << (warn_only
                       ? "Deadlock detector start failed; using kWoundWait"
                       : "failed to start deadlock detector")
               << ": " << StatusFromCurrentException("unknown");
    deadlock_policy_.store(static_cast<uint8_t>(DP::kWoundWait), kRel);
  }
}

void TransactionManager::SetDeadlockPolicy(DeadlockPolicy policy) {
  std::scoped_lock lk(deadlock_detector_mutex_);
  deadlock_policy_.store(static_cast<uint8_t>(policy), kRel);
  if (policy == DP::kDeadlockDetect) {
    StartDeadlockDetectorLocked(true);
  } else {
    StopWorker(deadlock_detector_stop_, deadlock_detector_mu_,
               deadlock_detector_cv_, deadlock_detector_);
  }
}

bool TransactionManager::IsSimultaneousWaitCycle(
    const std::vector<WaitEdgeWindow>& windows) noexcept {
  if (windows.empty()) {
    return false;
  }
  uint64_t lo = windows[0].start, hi = windows[0].end;
  for (size_t i = 1; i < windows.size(); ++i) {
    lo = std::max(lo, windows[i].start);
    hi = std::min(hi, windows[i].end);
  }
  return lo <= hi;
}

std::ostream& operator<<(std::ostream& o, const TransactionManager& tm) {
  std::scoped_lock lk(tm.transaction_table_lock);
  return o << "TransactionManager(next_txn_id=" << tm.next_txn_id_.load()
           << ", active=" << tm.active_transactions_.size() << ")";
}

void TransactionManager::WireDurabilityWaiter() {
  if (page_manager_ != nullptr && logger_ != nullptr) {
    page_manager_->SetDurableWaiter(
        [this](lsn_t lsn) { return WaitForWalDurable(lsn); });
  }
}

TransactionManager::~TransactionManager() {
  StopWorker(gc_stop_, gc_mutex_, gc_cv_, gc_worker_);
  {
    std::scoped_lock lk(deadlock_detector_mutex_);
    StopWorker(deadlock_detector_stop_, deadlock_detector_mu_,
               deadlock_detector_cv_, deadlock_detector_);
  }
  if (page_manager_ != nullptr) {
    page_manager_->SetDurableWaiter({});
  }
  std::vector<std::vector<std::shared_ptr<TransactionFinishHook>>> hooks;
  {
    std::scoped_lock lk(transaction_table_lock);
    for (auto& [id, txn] : active_transactions_) {
      if (txn != nullptr) {
        txn->tm_ = nullptr;
        std::scoped_lock hlk(txn->finish_hooks_mu_);
        txn->finish_hooks_finalized_.store(true, kRel);
        if (!txn->finish_hooks_.empty()) {
          hooks.push_back(std::move(txn->finish_hooks_));
        }
      }
    }
  }
  hooks.clear();
  ResetActiveVersionSegmentIfIdle();
  for (VersionShard& s : version_shards_) {
    decltype(s.versions) dead;
    {
      std::scoped_lock lk(s.mutex);
      for (auto& [rp, c] : s.versions) {
        ReleaseChainLocked(&c, nullptr);
      }
      dead.swap(s.versions);
    }
  }
  if (const size_t rem = version_payload_kTx_charged_.exchange(0, kRlx);
      rem > 0) {
    ProcessMemoryBudget::Global().Release(kTx, rem);
  }
}

void TransactionManager::AddWaitForEdge(txn_id_t waiter, txn_id_t holder,
                                        RowPosition row) {
  {
    std::scoped_lock lk(wait_for_mu_);
    const uint64_t gen = wait_for_generation_.fetch_add(1, kRel) + 1;
    try {
      if (wait_for_edges_
              .insert_or_assign(
                  waiter,
                  WaitForEdge{.row = row, .holder = holder, .since_gen = gen})
              .second) {
        wait_for_edge_count_.fetch_add(1, kRlx);
      }
    } catch (const std::bad_alloc&) {
      return;
    }
  }
  WakeCv(deadlock_detector_mu_, deadlock_detector_cv_);
}

void TransactionManager::RemoveWaitForEdge(txn_id_t waiter) {
  std::scoped_lock lk(wait_for_mu_);
  if (wait_for_edges_.erase(waiter) != 0) {
    wait_for_edge_count_.fetch_sub(1, kRlx);
    wait_for_generation_.fetch_add(1, kRel);
  }
}

void TransactionManager::RemoveWaitForEdgesOf(txn_id_t holder) {
  if (wait_for_edge_count_.load(kRlx) == 0) {
    return;
  }
  std::scoped_lock lk(wait_for_mu_);
  size_t removed = 0;
  for (auto it = wait_for_edges_.begin(); it != wait_for_edges_.end();) {
    if (it->second.holder == holder || it->first == holder) {
      it = wait_for_edges_.erase(it);
      ++removed;
    } else {
      ++it;
    }
  }
  if (removed > 0) {
    wait_for_edge_count_.fetch_sub(static_cast<int64_t>(removed), kRlx);
    wait_for_generation_.fetch_add(1, kRel);
  }
}

void TransactionManager::DeadlockDetectorLoop() {
  uint64_t analyzed_gen = 0;
  struct Edge {
    txn_id_t holder{0};
    WaitEdgeWindow win{};
  };
  std::unordered_map<txn_id_t, Edge> g;
  std::unordered_map<txn_id_t, uint8_t> st;
  std::unordered_set<txn_id_t> wounded;
  std::vector<txn_id_t> path;
  std::vector<WaitEdgeWindow> wins;
  auto pending = [&] {
    return wait_for_edge_count_.load(kRlx) > 0 &&
           wait_for_generation_.load(kAcq) != analyzed_gen;
  };
  while (!deadlock_detector_stop_.load(kAcq)) {
    {
      std::unique_lock lk(deadlock_detector_mu_);
      deadlock_detector_cv_.wait_for(lk, Ms(25), [&] {
        return deadlock_detector_stop_.load(kAcq) || pending();
      });
    }
    if (deadlock_detector_stop_.load(kAcq)) {
      break;
    }
    if (GetDeadlockPolicy() != DP::kDeadlockDetect || !pending()) {
      continue;
    }
    const uint64_t next_gen = wait_for_generation_.load(kAcq);
    try {
      g.clear();
      {
        std::scoped_lock lk(wait_for_mu_);
        const uint64_t snap = wait_for_generation_.load(kAcq);
        g.reserve(wait_for_edges_.size());
        for (const auto& [w, e] : wait_for_edges_) {
          g.emplace(w, Edge{.holder = e.holder,
                            .win = {.start = e.since_gen, .end = snap}});
        }
      }
      st.clear();
      st.reserve(g.size());
      wounded.clear();
      for (const auto& [start, _] : g) {
        if (st.contains(start)) {
          continue;
        }
        path.clear();
        txn_id_t cur = start;
        bool cycle = false;
        for (size_t hop = 0; hop <= g.size(); ++hop) {
          const auto [sit, ins] = st.emplace(cur, uint8_t{1});
          if (!ins) {
            if (sit->second == 1) {
              if (auto dup = std::ranges::find(path, cur); dup != path.end()) {
                path.erase(path.begin(), dup);
                cycle = true;
              }
            }
            break;
          }
          path.push_back(cur);
          const auto it = g.find(cur);
          if (it == g.end()) {
            break;
          }
          cur = it->second.holder;
        }
        for (txn_id_t n : path) {
          st[n] = 2;
        }
        if (!cycle) {
          continue;
        }
        wins.clear();
        for (txn_id_t m : path) {
          if (const auto it = g.find(m); it != g.end()) {
            wins.push_back(it->second.win);
          }
        }
        if (IsSimultaneousWaitCycle(wins)) {
          const txn_id_t v = *std::ranges::max_element(path);
          if (wounded.insert(v).second) {
            // Release transaction_table_lock before waking shards/table tail.
            std::ignore = WoundActiveTxnAndNotifyShards(v, true);
          }
        }
      }
      analyzed_gen = next_gen;
    } catch (...) {
      LOG(WARN) << "DeadlockDetectorLoop failed: "
                << StatusFromCurrentException("unknown");
      std::this_thread::sleep_for(Ms(10));
    }
  }
}

void TransactionManager::GcWorkerLoop() {
  bool retained = false, has_fence = false;
  mvcc::GcSweepWakeupFence last_fence;
  while (!gc_stop_.load(kAcq)) {
    {
      std::unique_lock lk(gc_mutex_);
      gc_cv_.wait_for(lk, Ms(100), [&] {
        return gc_stop_.load(kAcq) ||
               commits_since_gc_.load(kRlx) >= kGcCommitThreshold;
      });
    }
    if (gc_stop_.load(kAcq)) {
      break;
    }
    const uint64_t commits = commits_since_gc_.exchange(0, kRlx);
    if (commits == 0 && !retained) {
      continue;
    }
    // Lean proof:
    // lean/TinylambOpt/Transactions/MvccGcWakeup.lean
    // (sound): when no new commits landed since the last full sweep (with no
    // pending writers), skip scanning all 256 shards if neither the oldest
    // active snapshot nor the WAL durability frontier crossed the wakeup fence.
    if (commits == 0 && has_fence) {
      const SnapshotHorizon h = CaptureSnapshotHorizon();
      if (!last_fence.MayReleaseAt(h.gc_horizon, h.durable_lsn)) {
        continue;
      }
    }
    mvcc::GcSweepWakeupFence next_fence;
    bool next_valid = false;
    try {
      GarbageCollectVersions(&next_fence, &next_valid);
      last_fence = next_fence;
      has_fence = next_valid;
    } catch (...) {
      LOG(WARN) << "GcWorkerLoop failed: "
                << StatusFromCurrentException("unknown");
      has_fence = false;
      retained = true;
      continue;
    }
    retained = std::ranges::any_of(page_chain_counts_, [](const auto& s) {
      return s.value.load(kRlx) != 0;
    });
  }
}

Transaction TransactionManager::Begin(bool read_only) {
  const txn_id_t id = next_txn_id_.fetch_add(1);
  if (id == 0) {
    fail_stop_.store(true, kRel);
    LOG(FATAL) << "Transaction id space exhausted: refusing to wrap around";
  }
  Transaction txn(id, this, read_only);
  {
    std::scoped_lock lk(transaction_table_lock);
    txn.snapshot_ts_ = stable_timestamp_.load(kAcq);
    txn.DebugSetTid(static_cast<int64_t>(
        std::hash<std::thread::id>{}(std::this_thread::get_id())));
    active_transactions_.emplace(id, &txn);
    active_snapshots_.emplace(id, txn.snapshot_ts_);
  }
  return txn;
}

Status TransactionManager::RunAbortUndo(Transaction& txn, const char* ctx,
                                        bool fs_err, bool fs_throw) noexcept {
  try {
    const Status st = ApplyTransactionAbortRecords(txn);
    if (!st.ok()) {
      LOG(ERROR) << ctx << " undo failed (txn " << txn.ID() << "): " << st;
      if (fs_err) {
        fail_stop_.store(true, kRel);
      }
    }
    return st;
  } catch (...) {
    const Status st = StatusFromCurrentException("abort undo threw");
    LOG(ERROR) << ctx << " undo threw (txn " << txn.ID() << "): " << st;
    if (fs_throw) {
      fail_stop_.store(true, kRel);
    }
    return st;
  }
}

Status TransactionManager::AppendTerminatorLogLocked(Transaction& txn,
                                                     LogRecord&& lr,
                                                     lsn_t* start_out,
                                                     lsn_t* end_out) {
  txn.serialization_scratch_.clear();
  lr.SerializeTo(txn.serialization_scratch_);
  ASSIGN_OR_RETURN(lsn_t, start, logger_->AddLog(txn.serialization_scratch_));
  txn.prev_lsn_ = start;
  const lsn_t end =
      start + static_cast<lsn_t>(txn.serialization_scratch_.size());
  if (start_out != nullptr) {
    *start_out = start;
  }
  if (end_out != nullptr) {
    *end_out = end;
  }
  return Status::kSuccess;
}

void TransactionManager::FinishTxnFailureNoexcept(Transaction& txn, TS status,
                                                  const char* ctx,
                                                  bool rel_edges,
                                                  bool abort_ool,
                                                  bool set_fs) noexcept {
  if (set_fs) {
    fail_stop_.store(true, kRel);
  }
  txn.SetStatus(status);
  if (rel_edges) {
    RunNoexceptOp("RemoveWaitForEdgesOf", txn.ID(), ctx,
                  [&] { RemoveWaitForEdgesOf(txn.ID()); });
  }
  RunNoexceptOp("AbortVersions", txn.ID(), ctx, [&] { AbortVersions(txn); });
  if (abort_ool && page_manager_ != nullptr) {
    RunNoexceptOp("AbortOutOfLineValues", txn.ID(), ctx,
                  [&] { page_manager_->AbortOutOfLineValues(txn.ID()); });
  }
  RunNoexceptOp("ForgetTransaction", txn.ID(), ctx,
                [&] { ForgetTransaction(txn); });
}

Status TransactionManager::PreCommit(Transaction& txn,
                                     lsn_t* external_durability_target) {
  if (external_durability_target != nullptr) {
    *external_durability_target = 0;
  }
  const UnwindGuard finish_hooks([&] { txn.FinalizeFinishHooks(); });
  if (txn.IsFinished()) {
    return Status::kRuntimeError;
  }
  if (txn.IsWounded()) {
    const Status st = Abort(txn);
    return st.ok() ? Status::kConflicts : st;
  }
  if (fail_stop_.load(kAcq)) {
    return detail::FailStoppedError();
  }
  SharedULock ddl;
  SharedSLock dml;
  if (!txn.layout_generation_checks_.empty() ||
      !txn.live_incarnation_checks_.empty() ||
      txn.NeedsExclusiveLayoutCommit()) {
    ddl = SharedULock(layout_commit_mu_);
  } else if (!txn.mutated_incarnations_.empty() ||
             !txn.pending_table_layout_meta_.empty()) {
    dml = SharedSLock(layout_commit_mu_);
  }
  auto unlock = [&] {
    ddl = {};
    dml = {};
  };
  auto layout_stale = [&] {
    return std::ranges::any_of(
        txn.layout_generation_checks_, [](const auto& c) {
          return c.incarnation != nullptr &&
                 c.incarnation->LayoutGeneration() != c.expected_generation;
        });
  };
  auto abort_layout = [&](const char* msg) {
    unlock();
    const Status st = Abort(txn);
    return st.ok() ? StatusError(SC::kConflicts, msg) : st;
  };
  if (layout_stale()) {
    return abort_layout("table modified before CREATE INDEX committed; retry");
  }
  if (std::ranges::any_of(txn.live_incarnation_checks_, [&](const auto& inc) {
        return inc != nullptr && !inc->IsLiveOrDroppedBy(txn.ID());
      })) {
    return abort_layout("table was dropped before DDL committed");
  }
  if (!txn.IsReadOnly()) {
    RemoveWaitForEdgesOf(txn.ID());
  }
  const bool needs_commit =
      !txn.IsReadOnly() && (txn.HasLogRecord() || !txn.write_set_.empty() ||
                            !txn.mutated_index_roots_.empty() ||
                            !txn.recycled_page_allocations_.empty() ||
                            txn.HasDurableTableLayoutMeta());
  lsn_t own_end = 0;
  if (needs_commit) {
    struct LoggedLayoutMeta {
      page_id_t first_pid{0};
      uint64_t layout_epoch{0};
      uint64_t mutation_delta{0};
      uint64_t deleted_mutation_delta{0};
      uint16_t flags{0};
      lsn_t lsn{0};
    };
    std::vector<LoggedLayoutMeta> logged_layout_meta;
    std::vector<std::shared_ptr<TableIncarnation>> skip_commit_bump;
    std::vector<std::pair<std::shared_ptr<TableIncarnation>, uint64_t>>
        extra_bump_incarnations;
    lsn_t commit_start = 0;
    bool conflict = false;
    Status append_st = Status::kSuccess;
    {
      std::scoped_lock cg(txn.chain_mu_);
      if (layout_stale()) {
        conflict = true;
      } else if (logger_ == nullptr) {
        append_st = StatusError(SC::kIOError, "no WAL configured for commit");
        txn.SetStatus(TS::kAborted);
      } else {
        if (!txn.pending_table_layout_meta_.empty()) {
          logged_layout_meta.reserve(txn.pending_table_layout_meta_.size());
          for (const auto& entry : txn.pending_table_layout_meta_) {
            if (entry.first_pid == 0) {
              continue;
            }
            uint16_t flags = 0;
            uint64_t epoch = 0;
            uint64_t delta = 0;
            uint64_t deleted_delta = 0;
            if (entry.dropped) {
              flags = LogRecord::kLayoutMetaDrop;
            } else {
              if (entry.created) {
                flags |= LogRecord::kLayoutMetaCreate;
              }
              if (entry.stats_reset) {
                flags |= LogRecord::kLayoutMetaResetMutations;
              }
              std::shared_ptr<TableIncarnation> inc = entry.incarnation.lock();
              const uint64_t cur_gen =
                  inc != nullptr ? inc->LayoutGeneration() : 1;
              // A table newly created in this transaction under a fresh name is
              // invisible to concurrent transactions until commit, so when a
              // same-txn ANALYZE already matches cur_gen (with no later
              // mutation or in-place rewrite), skip the redundant commit-time
              // bump so its analyzed LayoutGeneration (e.g. clustered-order
              // proof) survives commit and reopen.
              const bool keep_analyzed_gen =
                  entry.created && entry.created_unshared && entry.mutated &&
                  entry.stats_reset && !entry.mutated_after_stats_reset &&
                  entry.stats_gen != 0 && entry.mutation_delta == 0 &&
                  inc != nullptr && !inc->RowsRewrittenInPlace() &&
                  cur_gen == entry.stats_gen;
              if (entry.mutated && !keep_analyzed_gen) {
                flags |= LogRecord::kLayoutMetaMutate;
              }
              uint64_t post_gen =
                  (entry.mutated && !keep_analyzed_gen &&
                   cur_gen < std::numeric_limits<uint64_t>::max())
                      ? cur_gen + 1
                      : cur_gen;
              if (entry.expected_pre_bump_gen != 0) {
                const bool pre_bump_valid =
                    inc != nullptr && cur_gen == entry.expected_pre_bump_gen &&
                    !inc->RowsRewrittenInPlace() && entry.mutation_delta == 0 &&
                    !entry.mutated_after_stats_reset &&
                    !txn.HasCommitsAfterSnapshot();
                if (!pre_bump_valid) {
                  const uint64_t past_stats =
                      entry.stats_gen < std::numeric_limits<uint64_t>::max()
                          ? entry.stats_gen + 1
                          : std::numeric_limits<uint64_t>::max();
                  if (post_gen < past_stats) {
                    post_gen = past_stats;
                    if (inc != nullptr) {
                      extra_bump_incarnations.emplace_back(inc, past_stats);
                    }
                  }
                }
              }
              epoch = std::max({uint64_t{1}, post_gen, entry.stats_gen});
              delta = entry.mutation_delta;
              deleted_delta = std::min(entry.deleted_mutation_delta, delta);
              if (keep_analyzed_gen) {
                skip_commit_bump.push_back(std::move(inc));
              }
            }
            lsn_t meta_lsn = 0;
            append_st = AppendTerminatorLogLocked(
                txn,
                LogRecord::TableLayoutMetaLogRecord(
                    txn.prev_lsn_, txn.txn_id_, entry.first_pid, epoch, delta,
                    flags, deleted_delta),
                &meta_lsn, nullptr);
            if (!append_st.ok()) {
              break;
            }
            logged_layout_meta.push_back(LoggedLayoutMeta{
                .first_pid = entry.first_pid,
                .layout_epoch = epoch,
                .mutation_delta = delta,
                .deleted_mutation_delta = deleted_delta,
                .flags = flags,
                .lsn = meta_lsn,
            });
          }
        }
        if (append_st.ok()) {
          append_st = AppendTerminatorLogLocked(
              txn, LogRecord(txn.prev_lsn_, txn.txn_id_, LogType::kCommit),
              &commit_start, &own_end);
        }
        if (append_st.ok()) {
          txn.prev_end_lsn_ = own_end;
          txn.SetStatus(TS::kCommitted);
        } else {
          if (page_manager_ != nullptr) {
            fail_stop_.store(true, kRel);
          }
          txn.SetStatus(TS::kAborted);
        }
      }
    }
    if (conflict) {
      return abort_layout(
          "table modified before CREATE INDEX committed; retry");
    }
    if (!append_st.ok()) {
      unlock();
      txn.MarkAbortStarted();
      RemoveWaitForEdgesOf(txn.ID());
      std::ignore =
          RunAbortUndo(txn, "commit-failure", true, page_manager_ != nullptr);
      FinishTxnFailureNoexcept(txn, TS::kAborted, "precommit-append-failure",
                               false, true, false);
      return append_st;
    }
    try {
      for (page_id_t pid : txn.recycled_page_allocations_) {
        PurgePageVersions(pid, txn.ID());
      }
      txn.recycled_page_allocations_.clear();
      if (own_end != 0) {
        detail::AtomicFetchMax(last_published_commit_lsn_, own_end, kRel);
      }
      if (page_manager_ != nullptr) {
        page_manager_->CommitOutOfLineValues(txn.ID());
      }
      Status pub = ApplyTransactionCommitRecords(txn, commit_start, own_end);
      if (pub.ok()) {
        pub = CommitVersions(txn, own_end);
      }
      if (!pub.ok()) {
        LOG(ERROR) << "PreCommit failed mid-publication (txn " << txn.ID()
                   << "): " << pub;
        unlock();
        FinishTxnFailureNoexcept(txn, TS::kCommitted,
                                 "precommit-publish-failure", true, false,
                                 true);
        return pub;
      }
      if (!skip_commit_bump.empty()) {
        std::erase_if(txn.mutated_incarnations_, [&](const auto& w) {
          const auto locked = w.lock();
          return locked != nullptr &&
                 std::ranges::find(skip_commit_bump, locked) !=
                     skip_commit_bump.end();
        });
      }
      txn.BumpMutatedTableLayoutGenerations();
      for (const auto& [inc, target_gen] : extra_bump_incarnations) {
        while (inc->LayoutGeneration() < target_gen) {
          inc->BumpLayoutGeneration();
        }
      }
      if (page_manager_ != nullptr) {
        for (const LoggedLayoutMeta& m : logged_layout_meta) {
          page_manager_->ApplyTableLayoutMeta(
              m.first_pid, m.layout_epoch, m.mutation_delta, m.flags, m.lsn,
              own_end, /*is_replay=*/false, m.deleted_mutation_delta);
        }
      }
      txn.pending_table_layout_meta_.clear();
      unlock();
    } catch (...) {
      const Status err =
          StatusFromCurrentException("PreCommit failed mid-publication");
      LOG(ERROR) << "PreCommit failed mid-publication (txn " << txn.ID()
                 << "): " << err;
      FinishTxnFailureNoexcept(txn, TS::kCommitted, "precommit-exception", true,
                               true, true);
      return err;
    }
  } else {
    const bool cat_dirty = txn.IsCatalogDirty();
    const bool stats_dirty = txn.IsStatsDirty();
    if (cat_dirty || stats_dirty) {
      const uint64_t ts = AllocatePendingCommit(txn.IsStatsOnlyCommit());
      PublishCommit(ts);
      if (cat_dirty) {
        NotifyCatalogCommitted(ts);
      }
      if (stats_dirty) {
        NotifyStatsCommitted(ts, txn.StatsDirtyTables());
      }
    }
    txn.SetStatus(TS::kCommitted);
    unlock();
  }
  const UnwindGuard clear_phase([&] { txn.DebugSetPhase(nullptr); });
  const lsn_t sync_own =
      (needs_commit && synchronous_commit_.load()) ? own_end : 0;
  const lsn_t dep = txn.DurabilityDependence();
  if (external_durability_target != nullptr) {
    *external_durability_target = std::max(sync_own, dep);
    ForgetTransaction(txn);
    return Status::kSuccess;
  }
  Status durable = Status::kSuccess;
  if (sync_own != 0) {
    txn.DebugSetPhase("commit-durable-wait");
    const bool m = metrics_enabled_.load(kRlx);
    const auto t0 = m ? Clock::now() : Clock::time_point{};
    durable = WaitForWalDurable(sync_own);
    if (m) {
      wal_wait_count_.fetch_add(1, kRlx);
      wal_wait_ns_.fetch_add(ElapsedNs(t0), kRlx);
    }
  }
  if (durable.ok() && dep != 0) {
    txn.DebugSetPhase(needs_commit ? "dependency-durable-wait"
                                   : "ro-dependency-durable-wait");
    durable = WaitForWalDurable(dep);
  }
  if (!durable.ok()) {
    RemoveWaitForEdgesOf(txn.ID());
    if (!needs_commit && !txn.IsCatalogDirty() && !txn.IsStatsDirty()) {
      txn.SetStatus(TS::kAborted);
    }
  }
  ForgetTransaction(txn);
  return durable;
}

Status TransactionManager::Abort(Transaction& txn) {
  const UnwindGuard finish_hooks([&] { txn.FinalizeFinishHooks(); });
  if (txn.IsFinished()) {
    return Status::kSuccess;
  }
  const bool has_pm = page_manager_ != nullptr;
  if (fail_stop_.load(kAcq)) {
    txn.MarkAbortStarted();
    RemoveWaitForEdgesOf(txn.ID());
    if (!txn.IsReadOnly()) {
      std::ignore = RunAbortUndo(txn, "fail-stop", false, false);
    }
    FinishTxnFailureNoexcept(txn, TS::kAborted, "abort-fail-stop", false, true,
                             false);
    return detail::FailStoppedError();
  }
  if (txn.IsReadOnly()) {
    txn.SetStatus(TS::kAborted);
    RemoveWaitForEdgesOf(txn.ID());
    ForgetTransaction(txn);
    return Status::kSuccess;
  }
  txn.MarkAbortStarted();
  if (recovery_ == nullptr) {
    Status err = RunAbortUndo(txn, "abort-no-recovery", has_pm, has_pm);
    FinishTxnFailureNoexcept(txn, TS::kAborted, "abort-no-recovery", true, true,
                             false);
    if (!err.ok()) {
      return err;
    }
    if (txn.HasLogRecord()) {
      if (has_pm) {
        fail_stop_.store(true, kRel);
      }
      return Status::kRuntimeError;
    }
    return Status::kSuccess;
  }
  RemoveWaitForEdgesOf(txn.ID());
  const UnwindGuard clear_phase([&] { txn.DebugSetPhase(nullptr); });
  Status st = Status::kSuccess;
  try {
    txn.DebugSetPhase("abort-undo-walk");
    st = ApplyTransactionAbortRecords(txn);
    if (!st.ok() && has_pm) {
      fail_stop_.store(true, kRel);
    }
    AbortVersions(txn);
    if (has_pm) {
      page_manager_->AbortOutOfLineValues(txn.ID());
    }
    if (st.ok() && txn.HasLogRecord() && logger_ != nullptr) {
      std::scoped_lock cg(txn.chain_mu_);
      st = AppendTerminatorLogLocked(
          txn, LogRecord::AbortLogRecord(txn.prev_lsn_, txn.txn_id_));
      if (!st.ok() && has_pm) {
        fail_stop_.store(true, kRel);
      }
    }
    txn.SetStatus(TS::kAborted);
  } catch (...) {
    const Status err = StatusFromCurrentException("abort failed");
    LOG(ERROR) << "Abort threw mid-undo (txn " << txn.ID() << "): " << err;
    FinishTxnFailureNoexcept(txn, TS::kAborted, "abort-exception", false, true,
                             has_pm);
    return err;
  }
  ForgetTransaction(txn);
  return st;
}

TransactionManager::VersionChain& TransactionManager::GetOrCreateVersionChain(
    VersionShard& shard, const RowPosition& rp) {
  auto [it, ins] = shard.versions.try_emplace(rp);
  if (ins) {
    const size_t idx = PageChainShardIndex(rp.page_id);
    UnwindGuard undo([&] { shard.versions.erase(it); });
    {
      auto& pcs = page_chain_shards_[idx];
      std::scoped_lock lk(pcs.mutex);
      ++pcs.counts[rp.page_id];
    }
    undo.Disarm();
    page_chain_counts_[idx].value.fetch_add(1, kRel);
  }
  return it->second;
}

void TransactionManager::ForgetVersionChain(const RowPosition& rp) {
  const size_t idx = PageChainShardIndex(rp.page_id);
  page_chain_counts_[idx].value.fetch_sub(1, kRel);
  auto& pcs = page_chain_shards_[idx];
  std::scoped_lock lk(pcs.mutex);
  if (const auto it = pcs.counts.find(rp.page_id);
      it != pcs.counts.end() && --it->second == 0) {
    pcs.counts.erase(it);
  }
}

void TransactionManager::ClearTxnStagedWalState(Transaction& txn) noexcept {
  txn.staged_records_.clear();
  txn.staged_charge_.ReleaseAll();
  txn.staged_bytes_ = 0;
  txn.wal_reread_mode_ = false;
  txn.pending_wal_state_.reset();
}

bool TransactionManager::WoundActiveTxnAndNotifyShards(txn_id_t target,
                                                       bool notify_tail) {
  bool wounded = false;
  {
    std::scoped_lock lk(transaction_table_lock);
    if (auto it = active_transactions_.find(target);
        it != active_transactions_.end() && it->second != nullptr) {
      it->second->Wound();
      wounded = true;
    }
  }
  if (wounded) {
    for (VersionShard& s : version_shards_) {
      if (s.waiter_count.load(kAcq) > 0) {
        s.write_intent_released.notify_all();
      }
    }
    if (notify_tail && page_manager_ != nullptr) {
      page_manager_->NotifyTableTailWaiters();
    }
  }
  return wounded;
}

Status TransactionManager::WaitForIntentReleaseLocked(
    std::unique_lock<std::mutex>& lock, VersionShard& shard, Transaction& txn,
    const RowPosition& rp, const char* phase, DeadlockPolicy policy,
    bool check_cycle, bool track_edge, bool measure) {
  auto avail = [&] {
    const auto* p = PendingLocked(shard, rp);
    return txn.IsWounded() || p == nullptr || p->owner == txn.ID();
  };
  auto fail = [&](F f, Status st, bool count) {
    if (track_edge) {
      RemoveWaitForEdge(txn.ID());
    }
    if (count && measure) {
      write_intent_conflicts_.fetch_add(1, kRlx);
    }
    txn.RecordIntentWaitFailure(f);
    return st;
  };
  shard.waiter_count.fetch_add(1, std::memory_order_seq_cst);
  const UnwindGuard dec_w([&] { shard.waiter_count.fetch_sub(1, kRel); });
  if (policy == DP::kLegacy) {
    if (!avail()) {
      if (const Status st = txn.CheckStatementTimeout(); !st.ok()) {
        txn.RecordWriteSetFailure(st);
        return fail(F::kTimeout, Status::kConflicts, true);
      }
      if (!shard.write_intent_released.wait_for(lock, Ms(5), avail)) {
        if (const Status st = txn.CheckStatementTimeout(); !st.ok()) {
          txn.RecordWriteSetFailure(st);
        }
        return fail(F::kTimeout, Status::kConflicts, true);
      }
    }
    return txn.IsWounded() ? fail(F::kWounded, Status::kConflicts, false)
                           : Status::kSuccess;
  }
  const UnwindGuard clear_phase([&] { txn.DebugSetPhase(nullptr); });
  const auto begin = Clock::now();
  auto dl = begin + GetWriteIntentWaitLimit();
  ClampToStatement(txn, &dl);
  const bool no_reset = ProgressResetDisabled();
  txn.DebugSetPhase(phase);
  txn_id_t obs = 0;
  while (!avail()) {
    const auto* pend = PendingLocked(shard, rp);
    const txn_id_t cur = pend != nullptr ? pend->owner : 0;
    if (cur != obs) {
      const bool reset = obs != 0 && !no_reset;
      obs = cur;
      const DP active = check_cycle ? GetDeadlockPolicy() : policy;
      if (active == DP::kNoWait || (active == DP::kWaitDie && txn.ID() > cur)) {
        return fail(F::kConflict, Status::kConflicts, true);
      }
      if (active == DP::kWoundWait && txn.ID() < cur) {
        std::ignore = WoundActiveTxnAndNotifyShards(cur, false);
      }
      if (check_cycle) {
        std::scoped_lock gl(wait_for_mu_);
        txn_id_t node = cur;
        for (size_t h = 0; h <= wait_for_edges_.size() && node != 0; ++h) {
          if (node == txn.ID()) {
            return fail(F::kConflict, Status::kConflicts, true);
          }
          const auto it = wait_for_edges_.find(node);
          node = it == wait_for_edges_.end() ? 0 : it->second.holder;
        }
      }
      if (track_edge) {
        AddWaitForEdge(txn.ID(), cur, rp);
      }
      if (reset) {
        dl = Clock::now() + GetWriteIntentWaitLimit();
        ClampToStatement(txn, &dl);
      }
    }
    if (const int64_t ans = AbortStartedNs(cur);
        ans != 0 && Clock::now() - Clock::time_point(Ns(ans)) >= Ms(250)) {
      write_intent_holder_abort_giveups_.fetch_add(1, kRlx);
      return fail(F::kHolderAborting, Status::kConflicts, true);
    }
    if (Clock::now() >= dl) {
      if (const Status st = txn.CheckStatementTimeout(); !st.ok()) {
        return fail(F::kTimeout, st, false);
      }
      const lsn_t buf = logger_ == nullptr ? 0 : logger_->BufferedLSN();
      const lsn_t dur = logger_ == nullptr ? 0 : logger_->DurableLSN();
      const auto now = Clock::now();
      const auto elapsed = std::chrono::duration_cast<Ms>(now - begin);
      if ((durability_barrier_waits_.load(kAcq) > 0 ||
           (buf > dur && buf - dur > (lsn_t{1} << 20))) &&
          elapsed < kDurabilityIntentWaitFloor) {
        dl = now + std::min(GetWriteIntentWaitLimit(),
                            kDurabilityIntentWaitFloor - elapsed);
      } else {
        const uint64_t total =
            write_intent_wait_timeouts_.fetch_add(1, kRlx) + 1;
        if (RateLimitElapsed(last_intent_timeout_warn_ms_,
                             kIntentTimeoutWarnInterval.count())) {
          const auto* p = PendingLocked(shard, rp);
          std::string info = p != nullptr
                                 ? ("holder=" + std::to_string(p->owner) +
                                    FormatActiveTxnState(p->owner, true, true))
                                 : "no-pending";
          {
            std::scoped_lock gl(wait_for_mu_);
            info += " waits-for{";
            for (const auto& [w, e] : wait_for_edges_) {
              info += std::to_string(w) + "->" + std::to_string(e.holder) + " ";
            }
            info += "}";
          }
          LOG(WARN) << "write-intent wait timed out after "
                    << GetWriteIntentWaitLimit().count() << " ms: txn "
                    << txn.ID() << " row {" << rp.page_id << "," << rp.slot
                    << "} total=" << total << " " << info;
        }
        return fail(F::kTimeout, Status::kConflicts, true);
      }
    }
    ClampToStatement(txn, &dl);
    shard.write_intent_released.wait_for(lock, Ms(10));
  }
  if (txn.IsWounded()) {
    return fail(F::kWounded, Status::kConflicts, false);
  }
  if (track_edge) {
    RemoveWaitForEdge(txn.ID());
  }
  return Status::kSuccess;
}

bool TransactionManager::AcquireOrWaitWriteIntent(
    Transaction& txn, const RowPosition& rp, bool acquire, bool wait,
    std::optional<std::string_view> before, Status* status_out) {
  auto ret = [&](bool ok, Status st, F f) {
    if (f != F::kNone) {
      txn.RecordIntentWaitFailure(f);
    }
    *status_out = std::move(st);
    return ok;
  };
  if (!acquire) {
    txn.RecordIntentWaitFailure(F::kNone);
  }
  if (fail_stop_.load(kAcq)) {
    return ret(false, detail::FailStoppedError(), F::kFailStopped);
  }
  if (txn.IsFinished() || txn.IsWounded()) {
    return ret(false, Status::kConflicts,
               txn.IsWounded() ? F::kWounded : F::kConflict);
  }
  const DP policy = GetDeadlockPolicy();
  if (!acquire && policy == DP::kNoWait) {
    return ret(false, Status::kConflicts, F::kConflict);
  }
  VersionShard& shard = version_shards_[VersionShardIndex(rp)];
  const bool measure = acquire && metrics_enabled_.load(kRlx);
  const auto t0 = measure ? Clock::now() : Clock::time_point{};
  std::unique_lock lock(shard.mutex);
  if (measure) {
    write_intent_attempts_.fetch_add(1, kRlx);
    write_intent_mutex_wait_ns_.fetch_add(ElapsedNs(t0), kRlx);
  }
  if (acquire && txn.IsWounded()) {
    return ret(false, Status::kConflicts, F::kWounded);
  }
  const auto* p = PendingLocked(shard, rp);
  const bool free_now = (p == nullptr || p->owner == txn.ID());
  if (!acquire && free_now) {
    return ret(true, Status::kSuccess, F::kNone);
  }
  if (!free_now) {
    if (acquire && (!wait || policy == DP::kNoWait)) {
      if (measure) {
        write_intent_conflicts_.fetch_add(1, kRlx);
      }
      return ret(false, Status::kConflicts, F::kConflict);
    }
    WaiterSlotGuard slot(max_concurrent_intent_waiters_, active_intent_waiters_,
                         true);
    if (!slot.Acquired()) {
      if (measure) {
        write_intent_conflicts_.fetch_add(1, kRlx);
      }
      return ret(false, Status::kConflicts, F::kConflict);
    }
    if (!acquire && p->owner_thread == std::this_thread::get_id()) {
      return ret(false, Status::kDuplicates, F::kConflict);
    }
    const Status st = WaitForIntentReleaseLocked(
        lock, shard, txn, rp, acquire ? "intent-wait" : "unique-intent-wait",
        policy, !acquire, !acquire || policy == DP::kDeadlockDetect, measure);
    if (!st.ok()) {
      if (acquire && st != Status::kConflicts) {
        txn.RecordWriteSetFailure(st);
      }
      return ret(false, st, F::kNone);
    }
    if (!acquire) {
      return ret(true, Status::kSuccess, F::kNone);
    }
  }
  bool installed = false, ok = true;
  try {
    VersionChain& c = GetOrCreateVersionChain(shard, rp);
    if (c.pending && c.pending->owner != txn.ID()) {
      ok = false;
    } else {
      if (before && c.committed.empty()) {
        installed = InstallBaseVersionLocked(&c, std::string(*before));
      }
      if (!c.pending) {
        c.pending = PendingVersion{.owner = txn.ID(),
                                   .owner_thread = std::this_thread::get_id(),
                                   .payload = {},
                                   .staged = false};
      }
    }
  } catch (const std::bad_alloc&) {
    if (auto it = shard.versions.find(rp); it != shard.versions.end() &&
                                           !it->second.pending &&
                                           it->second.committed.empty()) {
      shard.versions.erase(it);
      ForgetVersionChain(rp);
    }
    txn.RecordWriteSetFailure(StatusError(SC::kMemoryLimitExceeded,
                                          "out of memory acquiring intent"));
    return ret(false, Status::kMemoryLimitExceeded, F::kNone);
  }
  if (installed && ShouldSpillVersions()) {
    lock.unlock();
    MaybeSpillColdVersionPayloads();
  }
  return ret(ok, Status::kSuccess, F::kNone);
}

bool TransactionManager::AcquireWriteIntent(
    Transaction& txn, const RowPosition& rp, bool wait,
    std::optional<std::string_view> before) {
  Status st;
  return AcquireOrWaitWriteIntent(txn, rp, true, wait, before, &st);
}

Status TransactionManager::WaitForRowWriteIntent(Transaction& txn,
                                                 const RowPosition& rp) {
  Status st;
  (void)AcquireOrWaitWriteIntent(txn, rp, false, true, std::nullopt, &st);
  return st;
}

bool TransactionManager::HasForeignWriteIntent(const Transaction& txn,
                                               const RowPosition& rp) const {
  const VersionShard& s = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lk(s.mutex);
  const auto* p = PendingLocked(s, rp);
  return p != nullptr && p->owner != txn.ID();
}

Status TransactionManager::WaitForWalDurable(lsn_t lsn) {
  if (logger_ == nullptr) {
    return Status::kSuccess;
  }
  DurabilityBarrierGuard guard(*this);
  return logger_->WaitForDurable(lsn);
}

std::string TransactionManager::FormatActiveTxnState(txn_id_t id, bool prefix,
                                                     bool tid) const {
  std::scoped_lock lk(transaction_table_lock);
  const auto it = active_transactions_.find(id);
  if (it == active_transactions_.end()) {
    return " NOT-IN-REGISTRY";
  }
  if (it->second == nullptr) {
    return {};
  }
  std::string out = prefix ? " status=" : " ";
  out += it->second->IsAbortStarted() ? "aborting"
         : it->second->IsFinished()   ? "finished"
                                      : "running";
  if (const char* p = it->second->debug_phase_.load(kRlx)) {
    out += std::string(" phase=") + p;
  }
  if (tid) {
    out += " tid=" + std::to_string(it->second->debug_tid_.load(kRlx));
  }
  return out;
}

bool TransactionManager::SnapshotSeesRow(const Transaction& txn,
                                         const RowPosition& rp) const {
  const VersionShard& s = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lk(s.mutex);
  const auto it = s.versions.find(rp);
  if (it == s.versions.end()) {
    return false;
  }
  const VersionChain& c = it->second;
  if (c.pending && c.pending->owner == txn.ID() && c.pending->staged) {
    return false;
  }
  const auto* v = FindVisibleVersion(c, txn.SnapshotTimestamp());
  return v != nullptr && v->payload.has_value;
}

bool TransactionManager::DropPendingVersion(Transaction& txn,
                                            const RowPosition& rp,
                                            bool require_staged) {
  bool dropped = false;
  WithShard<VersionShard, SegVec>(
      version_shards_[VersionShardIndex(rp)],
      [&](VersionShard& shard, SegVec& drops) {
        const auto it = shard.versions.find(rp);
        if (it == shard.versions.end()) {
          dropped = true;
          return false;
        }
        VersionChain& c = it->second;
        if (!c.pending || c.pending->owner != txn.ID() ||
            c.pending->staged != require_staged) {
          return false;
        }
        ReleaseAndCollectPayload(&c.pending->payload, &drops);
        c.pending.reset();
        dropped = true;
        if (c.committed.empty()) {
          shard.versions.erase(it);
          ForgetVersionChain(rp);
        }
        return true;
      });
  if (dropped) {
    txn.write_set_.erase(rp);
  }
  return dropped;
}

std::string TransactionManager::DebugDumpVersionChains(page_id_t pid) const {
  std::string out;
  for (const VersionShard& s : version_shards_) {
    std::scoped_lock lk(s.mutex);
    for (const auto& [rp, c] : s.versions) {
      if (rp.page_id != pid) {
        continue;
      }
      out += "    chain {" + std::to_string(rp.page_id) + "," +
             std::to_string(rp.slot) + "} committed=[";
      for (const CommittedVersion& v : c.committed) {
        const auto d =
            !v.payload.has_value
                ? std::string("null")
                : (v.payload.spilled
                       ? "spilled:" + std::to_string(v.payload.spill.length)
                       : "row:" +
                             std::to_string(v.payload.inline_data.size())) +
                      "B";
        out += "{" + std::to_string(v.begin_ts) + "," +
               std::to_string(v.end_ts) + "," + d + "}";
      }
      out += "]";
      if (c.pending) {
        out += " pending=txn" + std::to_string(c.pending->owner) +
               (c.pending->staged ? "/staged" : "/unstaged") +
               (!c.pending->payload.has_value
                    ? "/null"
                    : (c.pending->payload.spilled ? "/spilled" : "/row"));
      }
      out += "\n";
    }
  }
  return out;
}

uint64_t TransactionManager::TotalPageChains() const noexcept {
  uint64_t total = 0;
  for (const auto& slot : page_chain_counts_) {
    total += static_cast<uint64_t>(slot.value.load(kRlx));
  }
  return total;
}

TransactionManager::SnapshotHorizon TransactionManager::CaptureSnapshotHorizon()
    const {
  SnapshotHorizon h;
  std::scoped_lock lk(transaction_table_lock);
  h.active_count = active_transactions_.size();
  const uint64_t stable = stable_timestamp_.load(kAcq);
  for (const auto& [id, snap] : active_snapshots_) {
    if (!h.oldest_snapshot || snap < *h.oldest_snapshot) {
      h.oldest_snapshot = snap;
      h.oldest_txn = id;
    }
  }
  h.gc_horizon =
      h.oldest_snapshot ? std::min(*h.oldest_snapshot, stable) : stable;
  if (logger_ != nullptr) {
    h.durable_lsn = logger_->DurableLSN();
  }
  return h;
}

TransactionRuntimeStats TransactionManager::RuntimeStats() const {
  const SnapshotHorizon h = CaptureSnapshotHorizon();
  const bool has_l = logger_ != nullptr, has_pm = page_manager_ != nullptr;
  const Logger::SyncStats sync =
      has_l ? logger_->GetSyncStats() : Logger::SyncStats{};
  auto ld = [](const auto& a) { return a.load(kRlx); };
  return {
      .wal_sync_count = sync.count,
      .wal_sync_ns = sync.nanoseconds,
      .wal_buffered_bytes = has_l ? logger_->BufferedLSN() : 0,
      .wal_durable_bytes = has_l ? logger_->DurableLSN() : 0,
      .wal_wait_count = ld(wal_wait_count_),
      .wal_wait_ns = ld(wal_wait_ns_),
      .write_intent_attempts = ld(write_intent_attempts_),
      .write_intent_conflicts = ld(write_intent_conflicts_),
      .write_intent_wait_timeouts = ld(write_intent_wait_timeouts_),
      .write_intent_holder_abort_giveups =
          ld(write_intent_holder_abort_giveups_),
      .write_intent_mutex_wait_ns = ld(write_intent_mutex_wait_ns_),
      .commit_shard_mutex_wait_ns = ld(commit_shard_mutex_wait_ns_),
      .active_transactions = h.active_count,
      .version_chains = TotalPageChains(),
      .oldest_snapshot_ts = h.oldest_snapshot.value_or(0),
      .current_commit_ts = ld(commit_timestamp_),
      .index_gate_contended_acquires = ld(index_gate_contended_acquires_),
      .index_gate_wait_ns = ld(index_gate_wait_ns_),
      .index_gate_long_waits = ld(index_gate_long_waits_),
      .table_tail_wait_count = has_pm ? page_manager_->TailWaitCount() : 0,
      .table_tail_wait_ns = has_pm ? page_manager_->TailWaitNs() : 0,
      .index_only_visible_serves = ld(index_only_visible_serves_),
      .index_scan_prefetch_pages = ld(index_scan_prefetch_pages_),
      .wal_reread_activations = ld(wal_reread_activations_),
      .wal_reread_bytes = ld(wal_reread_bytes_),
      .write_set_spills = ld(write_set_spills_),
      .write_set_spilled_bytes = ld(write_set_spilled_bytes_),
      .version_spills = ld(version_spills_),
      .version_spill_bytes = ld(version_spill_bytes_),
      .version_payload_resident_bytes = ld(version_payload_resident_bytes_),
  };
}

StatusOr<std::optional<std::string>> TransactionManager::ReadVersion(
    const Transaction& txn, const RowPosition& rp,
    std::optional<std::string_view> physical, bool resolve_head) const {
  return ReadVersionImpl(txn, rp, physical, resolve_head, false);
}

StatusOr<std::optional<std::string>> TransactionManager::ReadLatestVersion(
    const Transaction& txn, const RowPosition& rp,
    std::optional<std::string_view> physical) const {
  return ReadVersionImpl(txn, rp, physical, false, true);
}

void TransactionManager::SweepCommittedVersionChains() {
  GarbageCollectVersions(nullptr, nullptr, true);
}

StatusOr<std::optional<std::string>> TransactionManager::ReadVersionImpl(
    const Transaction& txn, const RowPosition& rp,
    std::optional<std::string_view> physical, bool resolve_head,
    bool latest_only) const {
  if (fail_stop_.load(kAcq)) {
    return detail::FailStoppedError();
  }
  if (txn.IsReadOnly() && physical && VersionShardIdle(rp)) {
    return std::optional<std::string>();
  }
  SpilledPayloadRef ref;
  {
    const VersionShard& s = version_shards_[VersionShardIndex(rp)];
    std::scoped_lock lk(s.mutex);
    const auto it = s.versions.find(rp);
    if (it == s.versions.end()) {
      return physical ? StatusOr<std::optional<std::string>>(std::nullopt)
                      : Status::kNotExists;
    }
    const VersionChain& c = it->second;
    const VersionPayload* sel = nullptr;
    if (c.pending && c.pending->owner == txn.ID() && c.pending->staged) {
      sel = &c.pending->payload;
    } else if (c.committed.empty()) {
      return physical ? StatusOr<std::optional<std::string>>(std::nullopt)
                      : Status::kNotExists;
    } else if (const CommittedVersion* v =
                   (latest_only ||
                    (resolve_head && c.pending && c.pending->owner == txn.ID()))
                       ? &c.committed.back()
                       : FindVisibleVersion(c, txn.SnapshotTimestamp())) {
      if (v->commit_lsn != 0) {
        txn.RecordDurabilityDependence(v->commit_lsn);
      }
      sel = &v->payload;
    } else {
      return Status::kNotExists;
    }
    if (!sel->has_value) {
      return Status::kNotExists;
    }
    if (!sel->spilled) {
      try {
        return std::optional<std::string>(sel->inline_data);
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
    }
    ref = sel->spill;
  }
  return ReadSpilledPayload(ref);
}

bool TransactionManager::HasVersionChain(const RowPosition& rp) const {
  if (VersionShardIdle(rp)) {
    return false;
  }
  const VersionShard& s = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lk(s.mutex);
  return s.versions.contains(rp);
}

bool TransactionManager::HasPageVersionChains(page_id_t pid) const {
  if (fail_stop_.load(kAcq)) {
    return true;
  }
  const size_t idx = PageChainShardIndex(pid);
  if (page_chain_counts_[idx].value.load(kAcq) == 0) {
    return false;
  }
  const PageChainShard& s = page_chain_shards_[idx];
  std::scoped_lock lk(s.mutex);
  return s.counts.contains(pid);
}

void TransactionManager::VisitLiveVersionImages(
    const std::function<void(std::string_view)>& visitor) const {
  if (!visitor) {
    return;
  }
  std::vector<std::string> imgs;
  std::vector<SpilledPayloadRef> refs;
  auto collect = [&](const VersionPayload& p) {
    if (p.has_value) {
      if (!p.spilled && !p.inline_data.empty()) {
        imgs.push_back(p.inline_data);
      } else if (p.spilled && p.spill.segment != nullptr &&
                 p.spill.length > 0) {
        refs.push_back(p.spill);
      }
    }
  };
  for (const VersionShard& s : version_shards_) {
    imgs.clear();
    refs.clear();
    {
      std::scoped_lock lk(s.mutex);
      for (const auto& [rp, c] : s.versions) {
        for (const auto& v : c.committed) {
          collect(v.payload);
        }
        if (c.pending && c.pending->staged) {
          collect(c.pending->payload);
        }
      }
    }
    for (const std::string& img : imgs) {
      visitor(img);
    }
    for (const SpilledPayloadRef& ref : refs) {
      if (auto loaded = ReadSpilledPayload(ref); loaded.HasValue()) {
        if (const auto& img = loaded.Value(); img && !img->empty()) {
          visitor(*img);
        }
      } else {
        LOG(WARN) << "VisitLiveVersionImages failed: "
                  << loaded.GetStatus().GetMessage();
      }
    }
  }
}

void TransactionManager::PurgePageVersions(page_id_t pid, txn_id_t keep_owner) {
  ForEachShard<decltype(version_shards_), SegVec>(
      version_shards_, [&](VersionShard& s, SegVec& drops) {
        bool erased = false;
        for (auto it = s.versions.begin(); it != s.versions.end();) {
          if (it->first.page_id != pid) {
            ++it;
            continue;
          }
          VersionChain& c = it->second;
          if (keep_owner != 0 && c.pending && c.pending->owner == keep_owner) {
            for (auto& v : c.committed) {
              ReleaseAndCollectPayload(&v.payload, &drops);
            }
            c.committed.clear();
            ++it;
          } else {
            it = EraseChainLocked(s, it, &drops);
            erased = true;
          }
        }
        return erased;
      });
  std::scoped_lock lk(transaction_table_lock);
  for (const auto& [id, active] : active_transactions_) {
    if (active != nullptr) {
      active->InvalidateVersionReadCache();
    }
  }
}

void TransactionManager::InvalidatePageVersions(page_id_t pid,
                                                Transaction* reclaimer) {
  PurgePageVersions(pid, 0);
  if (reclaimer != nullptr) {
    reclaimer->write_set_.erase_if(
        [pid](const RowPosition& rp) { return rp.page_id == pid; });
  }
}

void TransactionManager::CommitRecycledPageAllocation(Transaction& txn,
                                                      page_id_t pid) {
  PurgePageVersions(pid, txn.ID());
}

bool TransactionManager::IsActive(txn_id_t id) const {
  std::scoped_lock lk(transaction_table_lock);
  return active_transactions_.contains(id);
}

bool TransactionManager::HasOtherCatalogDirtyTransactions(txn_id_t self) const {
  std::scoped_lock lk(transaction_table_lock);
  return std::ranges::any_of(active_transactions_, [self](const auto& e) {
    return e.first != self && e.second != nullptr &&
           (e.second->IsCatalogDirty() || e.second->IsStatsDirty());
  });
}

bool TransactionManager::IsRunningUncommitted(txn_id_t id) const {
  if (id == 0) {
    return false;
  }
  std::scoped_lock lk(transaction_table_lock);
  const auto it = active_transactions_.find(id);
  return it != active_transactions_.end() && it->second != nullptr &&
         it->second->status_.load(kAcq) != TS::kCommitted;
}

int64_t TransactionManager::AbortStartedNs(txn_id_t id) const {
  if (id == 0) {
    return 0;
  }
  std::scoped_lock lk(transaction_table_lock);
  const auto it = active_transactions_.find(id);
  return (it != active_transactions_.end() && it->second != nullptr)
             ? it->second->AbortStartedNs()
             : 0;
}

Status TransactionManager::RegisterVersionWrite(
    Transaction& txn, const RowPosition& rp,
    std::optional<std::string_view> before,
    std::optional<std::string_view> after) {
  std::optional<std::string> b_copy, a_copy;
  try {
    if (before) {
      b_copy.emplace(*before);
    }
    if (after) {
      a_copy.emplace(*after);
    }
  } catch (...) {
    return StatusFromCurrentException("OOM allocating MVCC version payload");
  }
  bool spill = false;
  SegPtr displaced;
  {
    VersionShard& s = version_shards_[VersionShardIndex(rp)];
    std::scoped_lock lk(s.mutex);
    VersionChain* c = nullptr;
    try {
      c = &GetOrCreateVersionChain(s, rp);
      if (c->committed.empty()) {
        InstallBaseVersionLocked(c, std::move(b_copy));
      }
    } catch (...) {
      return StatusFromCurrentException("OOM allocating MVCC version chain");
    }
    if (!c->pending || c->pending->owner != txn.ID()) {
      const char* msg = !c->pending
                            ? "RegisterVersionWrite without reserved intent"
                            : "RegisterVersionWrite intent owner mismatch";
      LOG(ERROR) << msg;
      fail_stop_.store(true, kRel);
      return SafeStatusError(SC::kCorrupt, msg);
    }
    AssignInlinePayload(&c->pending->payload, std::move(a_copy), &displaced);
    c->pending->staged = true;
    spill = ShouldSpillVersions();
  }
  if (spill) {
    MaybeSpillColdVersionPayloads();
  }
  return Status::kSuccess;
}

void TransactionManager::TrackIndexKeyMutation(txn_id_t owner, page_id_t root,
                                               std::string_view key) {
  index_mutation_shards_[IndexMutationShardIndex(root)].epoch.fetch_add(1,
                                                                        kRel);
  if (!index_key_tracking_complete_.load(kAcq)) {
    return;
  }
  auto& h = index_key_history_[IndexMutationShardIndex(root)];
  if (!h.precise) {
    return;
  }
  try {
    constexpr size_t kMaxOwners = 128, kMaxKeys = 512, kMaxBytes = 64ULL << 10;
    auto it = std::ranges::find_if(h.pending, [&](const auto& p) {
      return p.owner == owner && p.root == root;
    });
    if (it != h.pending.end() &&
        std::ranges::find(it->keys, key) != it->keys.end()) {
      return;
    }
    if (key.empty() || key.size() > kMaxBytes - h.pending_bytes ||
        h.pending_keys >= kMaxKeys ||
        (it == h.pending.end() && h.pending.size() >= kMaxOwners)) {
      DisableIndexHistory(h, commit_timestamp_.load(kAcq) + 1);
      return;
    }
    if (it == h.pending.end()) {
      h.pending.push_back({owner, root, {}});
      it = std::prev(h.pending.end());
    }
    it->keys.emplace_back(key);
    h.pending_bytes += key.size();
    ++h.pending_keys;
  } catch (const std::bad_alloc&) {
    DisableIndexHistory(h, commit_timestamp_.load(kAcq) + 1);
  }
}

std::optional<std::vector<std::string>>
TransactionManager::IndexKeyChangesSinceSnapshot(
    const Transaction& txn, page_id_t root, const IndexReadGuard& guard) const {
  const size_t shard = IndexMutationShardIndex(root);
  const auto& h = index_key_history_[shard];
  if (!guard.HoldsLock() || guard.tracked_gate_ != &index_gates_[shard].value ||
      !index_key_tracking_complete_.load(kAcq) || !h.precise ||
      txn.SnapshotTimestamp() < h.forgotten_through_ts ||
      index_mutation_shards_[shard].pending.load(kAcq) != h.pending.size()) {
    return std::nullopt;
  }
  try {
    std::vector<std::string> keys;
    keys.reserve(h.pending.size());
    for (const auto& p : h.pending) {
      if (p.root == root) {
        keys.insert(keys.end(), p.keys.begin(), p.keys.end());
      }
    }
    for (const auto& c : h.committed) {
      if (c.root == root && txn.SnapshotTimestamp() < c.commit_ts) {
        keys.push_back(c.key);
      }
    }
    return keys;
  } catch (const std::bad_alloc&) {
    return std::nullopt;
  }
}

void TransactionManager::ResolveIndexMutations(Transaction& txn,
                                               std::optional<uint64_t> ts) {
  for (page_id_t root : txn.mutated_index_roots_) {
    const size_t shard = IndexMutationShardIndex(root);
    IndexWriteGuard lk(index_gates_[shard].value);
    auto& h = index_key_history_[shard];
    if (h.precise) {
      try {
        auto it = std::ranges::find_if(h.pending, [&](const auto& p) {
          return p.owner == txn.ID() && p.root == root;
        });
        if (it == h.pending.end()) {
          DisableIndexHistory(h, commit_timestamp_.load(kAcq) + 1);
        } else {
          constexpr size_t kMaxKeys = 512, kMaxBytes = 64ULL << 10;
          for (std::string& key : it->keys) {
            h.pending_bytes -= key.size();
            --h.pending_keys;
            if (ts) {
              h.history_bytes += key.size();
              h.committed.push_back({root, *ts, std::move(key)});
              while (h.committed.size() > kMaxKeys ||
                     h.history_bytes > kMaxBytes) {
                const auto& old = h.committed.front();
                h.forgotten_through_ts =
                    std::max(h.forgotten_through_ts, old.commit_ts);
                h.history_bytes -= old.key.size();
                h.committed.pop_front();
              }
            }
          }
          h.pending.erase(it);
        }
      } catch (const std::bad_alloc&) {
        DisableIndexHistory(h, commit_timestamp_.load(kAcq) + 1);
      }
    }
    if (ts) {
      detail::AtomicFetchMax(index_mutation_shards_[shard].max_ts, *ts, kRel);
    }
    index_mutation_shards_[shard].epoch.fetch_add(1, kRel);
    if (AtomicSatSub(index_mutation_shards_[shard].pending, uint64_t{1},
                     kAcqRel) != 0) {
      pending_index_mutation_count_.fetch_sub(1, kAcqRel);
    }
  }
  txn.mutated_index_roots_.clear();
}

bool TransactionManager::IndexKeysMayBeStale(const Transaction& txn) const {
  return pending_index_mutation_count_.load(kAcq) != 0 ||
         txn.SnapshotTimestamp() < max_committed_begin_ts_.load(kAcq);
}

bool TransactionManager::IndexKeysMayBeStale(const Transaction& txn,
                                             page_id_t root) const {
  const auto& s = index_mutation_shards_[IndexMutationShardIndex(root)];
  return s.pending.load(kAcq) != 0 ||
         txn.SnapshotTimestamp() < s.max_ts.load(kAcq);
}

uint64_t TransactionManager::IndexMutationEpoch(page_id_t root) const noexcept {
  return index_mutation_shards_[IndexMutationShardIndex(root)].epoch.load(kAcq);
}

TransactionManager::IndexReadGuard::IndexReadGuard(IndexGate& gate)
    : tracked_gate_(&gate) {
  std::shared_ptr<std::atomic<uint32_t>> slot = FindTlsGate(&gate);
  if (slot != nullptr) {
    uint32_t cur = slot->load(kAcq);
    while (cur > 0) {
      if (slot->compare_exchange_weak(cur, cur + 1, kAcqRel, kAcq)) {
        owner_count_ = std::move(slot);
        borrowed_ = true;
        return;
      }
    }
  }
  std::erase_if(tls_read_gates, [&](const auto& e) {
    return e.first != &gate && e.second->load(kAcq) == 0;
  });
  const bool higher = std::ranges::any_of(tls_read_gates, [&](const auto& e) {
    return e.second->load(kAcq) > 0 && std::less<>()(&gate, e.first);
  });
  lock_owned_ = higher ? gate.TryLockShared() : (gate.LockShared(), true);
  if (!lock_owned_) {
    tracked_gate_ = nullptr;
    return;
  }
  if (slot != nullptr) {
    slot->store(1U, kRel);
    owner_count_ = std::move(slot);
    return;
  }
  try {
    auto created = std::make_shared<std::atomic<uint32_t>>(1U);
    tls_read_gates.emplace_back(&gate, created);
    owner_count_ = std::move(created);
  } catch (const std::bad_alloc&) {
    gate.UnlockShared();
    lock_owned_ = false;
    tracked_gate_ = nullptr;
    owner_count_.reset();
  }
}

TransactionManager::IndexReadGuard&
TransactionManager::IndexReadGuard::operator=(IndexReadGuard&& o) noexcept {
  if (this != &o) {
    const bool should_unlock = owner_count_ != nullptr
                                   ? (owner_count_->fetch_sub(1, kAcqRel) == 1U)
                                   : lock_owned_;
    if (tracked_gate_ != nullptr && should_unlock) {
      tracked_gate_->UnlockShared();
    }
    tracked_gate_ = std::exchange(o.tracked_gate_, nullptr);
    owner_count_ = std::move(o.owner_count_);
    lock_owned_ = std::exchange(o.lock_owned_, false);
    borrowed_ = std::exchange(o.borrowed_, false);
  }
  return *this;
}

TransactionManager::IndexReadGuard::~IndexReadGuard() {
  const bool has_owner = tracked_gate_ != nullptr;
  const bool should_unlock = owner_count_ != nullptr
                                 ? (owner_count_->fetch_sub(1, kAcqRel) == 1U)
                                 : lock_owned_;
  if (has_owner && should_unlock) {
    tracked_gate_->UnlockShared();
  }
}

bool TransactionManager::IndexReadGuard::IsSoleOwner() const noexcept {
  if (!HoldsLock() || tracked_gate_ == nullptr || owner_count_ == nullptr ||
      owner_count_->load(kAcq) > 1) {
    return false;
  }
  // Pausing this handle must leave the thread holding no L3 at all: a live
  // guard on another shard would still be held while the caller latches L2.
  return std::ranges::none_of(tls_read_gates, [&](const auto& e) {
    return e.first != tracked_gate_ && e.second->load(kAcq) > 0;
  });
}

bool TransactionManager::ThreadHoldsIndexReadGuard() noexcept {
  return std::ranges::any_of(
      tls_read_gates, [](const auto& e) { return e.second->load(kAcq) > 0; });
}

TransactionManager::IndexWriteGuard TransactionManager::AcquireIndexWriteGuard(
    page_id_t root) const {
  const auto t0 = Clock::now();
  IndexWriteGuard lk(index_gates_[IndexMutationShardIndex(root)].value);
  if (const uint64_t ns = ElapsedNs(t0); ns > 1'000'000) {
    index_gate_contended_acquires_.fetch_add(1, kRlx);
    index_gate_wait_ns_.fetch_add(ns, kRlx);
    if (ns > 1'000'000'000) {
      index_gate_long_waits_.fetch_add(1, kRlx);
    }
  }
  return lk;
}

std::vector<TransactionManager::IndexWriteGuard>
TransactionManager::AcquireIndexWriteGuards(
    const std::vector<page_id_t>& roots) const {
  std::vector<size_t> shards;
  shards.reserve(roots.size());
  for (page_id_t r : roots) {
    shards.push_back(IndexMutationShardIndex(r));
  }
  SortUnique(shards);
  std::vector<IndexWriteGuard> locks;
  locks.reserve(shards.size());
  for (size_t s : shards) {
    locks.emplace_back(index_gates_[s].value);
  }
  return locks;
}

uint64_t TransactionManager::AllocatePendingCommit(bool stats_only) {
  std::scoped_lock lk(pending_commits_mutex_);
  const uint64_t ts = commit_timestamp_.fetch_add(1) + 1;
  if (!stats_only) {
    last_data_commit_timestamp_.store(ts, std::memory_order_seq_cst);
  }
  unpublished_commits_.insert(ts);
  return ts;
}

void TransactionManager::SetCatalogCommitCallback(CatalogCommitCallback cb) {
  auto holder =
      cb ? std::make_shared<const CatalogCommitCallback>(std::move(cb))
         : nullptr;
  std::scoped_lock lk(catalog_commit_cb_mu_);
  catalog_commit_cb_.swap(holder);
}

void TransactionManager::SetStatsCommitCallback(StatsCommitCallback cb) {
  auto holder =
      cb ? std::make_shared<const StatsCommitCallback>(std::move(cb)) : nullptr;
  std::scoped_lock lk(catalog_commit_cb_mu_);
  stats_commit_cb_.swap(holder);
}

void TransactionManager::NotifyCatalogCommitted(uint64_t ts) noexcept {
  std::shared_ptr<const CatalogCommitCallback> cb;
  {
    std::scoped_lock lk(catalog_commit_cb_mu_);
    cb = catalog_commit_cb_;
  }
  if (cb && *cb) {
    try {
      (*cb)(ts);
    } catch (...) {
      LOG(WARN) << "catalog commit callback threw (ts=" << ts
                << "): " << StatusFromCurrentException("unknown");
    }
  }
}

void TransactionManager::NotifyStatsCommitted(
    uint64_t ts, std::span<const std::string> tables) noexcept {
  std::shared_ptr<const StatsCommitCallback> cb;
  {
    std::scoped_lock lk(catalog_commit_cb_mu_);
    cb = stats_commit_cb_;
  }
  if (cb && *cb) {
    try {
      (*cb)(ts, tables);
    } catch (...) {
      LOG(WARN) << "stats commit callback threw (ts=" << ts
                << "): " << StatusFromCurrentException("unknown");
    }
  }
}

void TransactionManager::PublishCommit(uint64_t ts) {
  uint64_t next = ts;
  {
    std::scoped_lock lk(pending_commits_mutex_);
    unpublished_commits_.erase(ts);
    next = unpublished_commits_.empty() ? commit_timestamp_.load(kRlx)
                                        : *unpublished_commits_.begin() - 1;
  }
  detail::AtomicFetchMax(stable_timestamp_, next, kRel);
}

void TransactionManager::RollbackCommittedVersions(uint64_t ts,
                                                   lsn_t commit_lsn) noexcept {
  ForEachShard<decltype(version_shards_), SegVec>(
      version_shards_, [&](VersionShard& s, SegVec& drops) {
        for (auto mit = s.versions.begin(); mit != s.versions.end();) {
          auto& c = mit->second;
          bool changed = false;
          for (auto it = c.committed.begin(); it != c.committed.end();) {
            if (it->begin_ts == ts && it->commit_lsn == commit_lsn) {
              ReleaseAndCollectPayload(&it->payload, &drops);
              it = c.committed.erase(it);
              changed = true;
            } else {
              ++it;
            }
          }
          if (changed) {
            if (auto p = std::ranges::find(c.committed, ts,
                                           &CommittedVersion::end_ts);
                p != c.committed.end()) {
              p->end_ts = kMaxU64;
            }
            if (c.committed.empty() && !c.pending) {
              mit = EraseChainLocked(s, mit, &drops);
              continue;
            }
          }
          ++mit;
        }
      });
}

Status TransactionManager::CommitVersions(Transaction& txn, lsn_t commit_lsn) {
  const uint64_t ts = AllocatePendingCommit(txn.IsStatsOnlyCommit());
  const size_t total = txn.write_set_.size();
  size_t done = 0;
  ShardNotifyBatcher<kVersionShardCount, decltype(version_shards_)> batcher(
      version_shards_);
  Status iter_st = Status::kSuccess;
  try {
    iter_st = txn.write_set_.ForEach([&](const RowPosition& rp) -> Status {
      for (bool retried = false;; retried = true) {
        try {
          const size_t idx = VersionShardIndex(rp);
          const bool m = metrics_enabled_.load(kRlx);
          const auto t0 = m ? Clock::now() : Clock::time_point{};
          WithShard<VersionShard, SegVec>(
              version_shards_[idx], [&](VersionShard& s, SegVec& drops) {
                if (m) {
                  commit_shard_mutex_wait_ns_.fetch_add(ElapsedNs(t0), kRlx);
                }
                const auto it = s.versions.find(rp);
                if (it == s.versions.end() || !it->second.pending ||
                    it->second.pending->owner != txn.ID()) {
                  return;
                }
                VersionChain& c = it->second;
                if (!c.pending->staged) {
                  ReleaseAndCollectPayload(&c.pending->payload, &drops);
                } else {
                  ReserveGeometric(c.committed, 1);
                  if (!c.committed.empty()) {
                    c.committed.back().end_ts = ts;
                  }
                  c.committed.push_back(
                      {ts, kMaxU64, std::move(c.pending->payload), commit_lsn});
                }
                c.pending.reset();
                batcher.Mark(idx);
              });
          ++done;
          batcher.MaybeFlush();
          return Status::kSuccess;
        } catch (const std::bad_alloc&) {
          if (retried) {
            return Status::kMemoryLimitExceeded;
          }
          LOG(ERROR) << "commit publication OOM at " << done << "/" << total
                     << ", retrying";
        }
      }
    });
  } catch (...) {
    iter_st =
        StatusFromCurrentException("CommitVersions write-set iteration failed");
  }
  batcher.Flush();
  if (!iter_st.ok()) {
    RollbackCommittedVersions(ts, commit_lsn);
    PublishCommit(ts);
    return iter_st;
  }
  detail::AtomicFetchMax(max_committed_begin_ts_, ts, kRel);
  ResolveIndexMutations(txn, ts);
  if (txn.IsCatalogDirty()) {
    NotifyCatalogCommitted(ts);
  }
  if (txn.IsStatsDirty()) {
    NotifyStatsCommitted(ts, txn.StatsDirtyTables());
  }
  PublishCommit(ts);
  txn.write_set_.clear();
  if (ShouldSpillVersions()) {
    MaybeSpillColdVersionPayloads();
  }
  return Status::kSuccess;
}

void TransactionManager::AbortVersions(Transaction& txn) {
  auto drop = [&](VersionChain& c, SegVec& drops) {
    if (c.pending && c.pending->owner == txn.ID()) {
      ReleaseAndCollectPayload(&c.pending->payload, &drops);
      c.pending.reset();
      return true;
    }
    return false;
  };
  ShardNotifyBatcher<kVersionShardCount, decltype(version_shards_)> batcher(
      version_shards_);
  const Status st = txn.write_set_.ForEach([&](const RowPosition& rp) {
    const size_t idx = VersionShardIndex(rp);
    WithShard<VersionShard, SegVec>(
        version_shards_[idx], [&](VersionShard& s, SegVec& drops) {
          if (const auto it = s.versions.find(rp);
              it != s.versions.end() && drop(it->second, drops)) {
            batcher.Mark(idx);
          }
        });
    batcher.MaybeFlush();
    return Status::kSuccess;
  });
  batcher.Flush();
  if (!st.ok()) {
    LOG(ERROR) << "AbortVersions spill read failed (txn " << txn.ID()
               << "): " << st << "; sweeping shards";
    ForEachShard<decltype(version_shards_), SegVec>(
        version_shards_, [&](VersionShard& s, SegVec& drops) {
          bool rel = false;
          for (auto& [rp, c] : s.versions) {
            rel = drop(c, drops) || rel;
          }
          return rel;
        });
  }
  ResolveIndexMutations(txn, std::nullopt);
  txn.write_set_.clear();
}

std::shared_ptr<SpillStore>
TransactionManager::GetOrCreateWriteSetSpillStore() {
  std::scoped_lock lk(write_set_spill_mu_);
  if (write_set_spill_store_ == nullptr) {
    write_set_spill_store_ = std::make_shared<SpillStore>();
  }
  return write_set_spill_store_;
}

TransactionManager::SpilledVersionSegment::SpilledVersionSegment(
    std::shared_ptr<SpillStore> s, uint64_t id)
    : store(std::move(s)), segment_id(id) {
  static_assert(std::is_same_v<SpillSegmentId, uint64_t>);
}

TransactionManager::SpilledVersionSegment::~SpilledVersionSegment() {
  if (store != nullptr && segment_id != kInvalidSpillSegmentId) {
    store->DropSegment(segment_id);
  }
}

bool TransactionManager::ShouldSpillVersions() const noexcept {
  return version_payload_resident_bytes_.load(kRlx) >
         VersionSpillLimit(version_spill_threshold_bytes_.load(kAcq));
}

void TransactionManager::AdjustVersionPayloadBytes(size_t bytes,
                                                   bool add) noexcept {
  if (bytes == 0) {
    return;
  }
  if (add) {
    version_payload_resident_bytes_.fetch_add(bytes, kRlx);
    if (ProcessMemoryBudget::Global().TryReserve(kTx, bytes, false)) {
      version_payload_kTx_charged_.fetch_add(bytes, kRlx);
    }
  } else {
    std::ignore = AtomicSatSub(version_payload_resident_bytes_,
                               static_cast<uint64_t>(bytes));
    if (const size_t rel = AtomicSatSub(version_payload_kTx_charged_, bytes);
        rel > 0) {
      ProcessMemoryBudget::Global().Release(kTx, rel);
    }
  }
}

void TransactionManager::ReleaseAndCollectPayload(VersionPayload* payload,
                                                  SegVec* drops) noexcept {
  AdjustVersionPayloadBytes(payload->InlineBytes(), false);
  if (payload->spill.segment == nullptr || drops == nullptr) {
    return;
  }
  try {
    drops->push_back(std::move(payload->spill.segment));
  } catch (const std::bad_alloc&) {
    (void)std::fprintf(stderr,
                       "tinylamb: OOM deferring SpilledVersionSegment drop\n");
    payload->spill.segment.reset();
  }
}

void TransactionManager::ReleaseChainLocked(VersionChain* chain,
                                            SegVec* drops) noexcept {
  if (chain->pending) {
    ReleaseAndCollectPayload(&chain->pending->payload, drops);
  }
  for (CommittedVersion& v : chain->committed) {
    ReleaseAndCollectPayload(&v.payload, drops);
  }
}

void TransactionManager::AssignInlinePayload(VersionPayload* dst,
                                             std::optional<std::string> value,
                                             SegPtr* displaced) noexcept {
  AdjustVersionPayloadBytes(dst->InlineBytes(), false);
  dst->spilled = false;
  if (displaced != nullptr) {
    *displaced = std::move(dst->spill.segment);
  }
  dst->spill = {};
  dst->seq = next_version_payload_seq_.fetch_add(1, kRlx);
  if (!value) {
    dst->has_value = false;
    std::string().swap(dst->inline_data);
    return;
  }
  dst->has_value = true;
  dst->inline_data = std::move(*value);
  AdjustVersionPayloadBytes(dst->inline_data.size(), true);
}

bool TransactionManager::InstallBaseVersionLocked(
    VersionChain* chain, std::optional<std::string> before) {
  if (!chain->committed.empty()) {
    return false;
  }
  CommittedVersion base;
  base.end_ts = kMaxU64;
  AssignInlinePayload(&base.payload, std::move(before));
  UnwindGuard undo([&] { AssignInlinePayload(&base.payload, std::nullopt); });
  chain->committed.push_back(std::move(base));
  undo.Disarm();
  return true;
}

void TransactionManager::ResetActiveVersionSegmentIfIdle() noexcept {
  std::shared_ptr<SpilledVersionSegment> dropped;
  {
    std::scoped_lock lk(version_spill_mu_);
    dropped = std::move(active_version_segment_);
    active_version_segment_bytes_ = 0;
  }
  dropped.reset();
}

void TransactionManager::MaybeSpillColdVersionPayloads() noexcept {
  if (!ShouldSpillVersions() ||
      version_spill_running_.exchange(true, kAcqRel)) {
    return;
  }
  const UnwindGuard reset([&] { version_spill_running_.store(false, kRel); });
  try {
    const size_t target =
        (VersionSpillLimit(version_spill_threshold_bytes_.load(kAcq)) * 3) / 4;
    constexpr size_t kMaxItems = 64, kMaxBytes = 256ULL << 10;
    struct Cand {
      RowPosition rp;
      bool pending{false};
      uint64_t bts{0}, seq{0};
      txn_id_t owner{0};
      std::string data;
      SpilledPayloadRef ref;
    };
    std::vector<Cand> batch;
    batch.reserve(kMaxItems);
    for (int pass = 0; pass < 2; ++pass) {
      const size_t start =
          version_spill_shard_cursor_.fetch_add(17, kRlx) % kVersionShardCount;
      for (size_t i = 0; i < kVersionShardCount; ++i) {
        if (version_payload_resident_bytes_.load(kRlx) <= target) {
          return;
        }
        VersionShard& shard = version_shards_[(start + i) % kVersionShardCount];
        batch.clear();
        size_t bytes = 0;
        auto push = [&](bool pend, uint64_t bts, txn_id_t own,
                        const VersionPayload& p, const RowPosition& rp) {
          if (batch.size() < kMaxItems && bytes < kMaxBytes && p.has_value &&
              !p.spilled && !p.inline_data.empty()) {
            bytes += p.inline_data.size();
            batch.push_back({rp, pend, bts, p.seq, own, p.inline_data, {}});
          }
          return batch.size() < kMaxItems && bytes < kMaxBytes;
        };
        {
          std::scoped_lock lk(shard.mutex);
          for (const auto& [rp, c] : shard.versions) {
            if (pass == 0) {
              for (size_t k = 0; k + 1 < c.committed.size() &&
                                 push(false, c.committed[k].begin_ts, 0,
                                      c.committed[k].payload, rp);
                   ++k) {
              }
            } else {
              if (!c.committed.empty()) {
                push(false, c.committed.back().begin_ts, 0,
                     c.committed.back().payload, rp);
              }
              if (c.pending && c.pending->staged) {
                push(true, 0, c.pending->owner, c.pending->payload, rp);
              }
            }
            if (batch.size() >= kMaxItems || bytes >= kMaxBytes) {
              break;
            }
          }
        }
        if (batch.empty()) {
          continue;
        }
        Status io_st = Status::kSuccess;
        size_t written = 0;
        {
          std::scoped_lock slk(version_spill_mu_);
          if (version_spill_store_ == nullptr) {
            version_spill_store_ = std::make_shared<SpillStore>();
          }
          for (Cand& c : batch) {
            if (active_version_segment_ == nullptr ||
                (active_version_segment_bytes_ > 0 &&
                 active_version_segment_bytes_ + c.data.size() >
                     kVersionSpillSegmentBytes)) {
              auto seg = version_spill_store_->AllocateSegment();
              if (!seg.GetStatus().ok()) {
                io_st = seg.GetStatus();
                break;
              }
              UnwindGuard drop(
                  [&] { version_spill_store_->DropSegment(seg.Value()); });
              active_version_segment_ = std::make_shared<SpilledVersionSegment>(
                  version_spill_store_, seg.Value());
              drop.Disarm();
              active_version_segment_bytes_ = 0;
            }
            const uint64_t off = active_version_segment_bytes_;
            io_st = active_version_segment_->store->Append(
                active_version_segment_->segment_id, c.data.data(),
                c.data.size());
            if (!io_st.ok()) {
              break;
            }
            const auto len = static_cast<uint32_t>(c.data.size());
            c.ref = {.segment = active_version_segment_,
                     .offset = off,
                     .length = len,
                     .crc32 = Crc32cOf(c.data.data(), len)};
            active_version_segment_bytes_ += len;
            std::string().swap(c.data);
            ++written;
          }
        }
        if (written > 0) {
          uint64_t cnt = 0, sbytes = 0;
          {
            std::scoped_lock lk(shard.mutex);
            for (size_t k = 0; k < written; ++k) {
              const Cand& w = batch[k];
              auto it = shard.versions.find(w.rp);
              if (it == shard.versions.end()) {
                continue;
              }
              VersionChain& c = it->second;
              VersionPayload* p = nullptr;
              if (w.pending) {
                if (c.pending && c.pending->staged &&
                    c.pending->owner == w.owner) {
                  p = &c.pending->payload;
                }
              } else if (auto vit = std::ranges::find(
                             c.committed, w.bts, &CommittedVersion::begin_ts);
                         vit != c.committed.end()) {
                p = &vit->payload;
              }
              if (p == nullptr || !p->has_value || p->spilled ||
                  p->seq != w.seq) {
                continue;
              }
              AdjustVersionPayloadBytes(p->inline_data.size(), false);
              std::string().swap(p->inline_data);
              p->spilled = true;
              p->spill = w.ref;
              ++cnt;
              sbytes += w.ref.length;
            }
          }
          if (cnt > 0) {
            version_spills_.fetch_add(cnt, kRlx);
            version_spill_bytes_.fetch_add(sbytes, kRlx);
          }
        }
        if (!io_st.ok()) {
          if (RateLimitElapsed(last_version_spill_warn_ms_, 60'000)) {
            LOG(WARN) << "MVCC version payload spill failed: " << io_st;
          }
          return;
        }
      }
    }
  } catch (...) {
    LOG(WARN) << "MaybeSpillColdVersionPayloads skipped: "
              << StatusFromCurrentException("unknown");
  }
}

bool TransactionManager::HoldsWriteIntent(const Transaction& txn,
                                          const RowPosition& rp) const {
  const VersionShard& s = version_shards_[VersionShardIndex(rp)];
  std::scoped_lock lk(s.mutex);
  const auto* p = PendingLocked(s, rp);
  return p != nullptr && p->owner == txn.ID();
}

Status TransactionManager::ApplyTransactionAbortRecords(Transaction& txn) {
  const UnwindGuard clear_state([&] { ClearTxnStagedWalState(txn); });
  if (page_manager_ == nullptr) {
    return Status::kSuccess;
  }
  if (!txn.IsWalRereadMode()) {
    return txn.staged_records_.empty() ? Status::kSuccess
                                       : page_manager_->ApplyTransactionAbort(
                                             txn.ID(), txn.staged_records_);
  }
  page_manager_->BeginTransactionAbort(txn.ID());
  const UnwindGuard finish(
      [&] { page_manager_->FinishTransactionAbort(txn.ID()); });
  const lsn_t cur = txn.PrevLSN(), first = txn.FirstLSN();
  Status err = Status::kSuccess;
  if (txn.HasLogRecord() && cur >= first) {
    bool finished = false, bad_prev = false;
    lsn_t failed_lsn = cur;
    std::exception_ptr exc;
    WalkWalBack(
        logger_, recovery_, cur, first,
        [&](lsn_t lsn, LogRecord& rec, size_t n) -> std::optional<lsn_t> {
          wal_reread_bytes_.fetch_add(n, kRlx);
          if (rec.owner == txn.ID() &&
              Transaction::IsWalPayloadType(rec.type)) {
            try {
              const Status s =
                  page_manager_->ApplyTransactionAbortRecord(txn.ID(), rec);
              if (!s.ok() && err.ok()) {
                err = s;
              }
            } catch (...) {
              exc = std::current_exception();
              return std::nullopt;
            }
          }
          if (lsn == first) {
            finished = true;
            return std::nullopt;
          }
          if (rec.prev_lsn >= lsn || rec.prev_lsn < first) {
            LOG(ERROR) << "WAL re-read abort corrupt prev_lsn " << rec.prev_lsn
                       << " at LSN " << lsn << " (first=" << first << ") txn "
                       << txn.ID();
            bad_prev = finished = true;
            return std::nullopt;
          }
          failed_lsn = rec.prev_lsn;
          return rec.prev_lsn;
        });
    if (exc != nullptr) {
      std::rethrow_exception(exc);
    }
    if (bad_prev || !finished) {
      if (!finished) {
        LOG(ERROR) << "WAL re-read abort failed at LSN " << failed_lsn
                   << " txn " << txn.ID();
      }
      fail_stop_.store(true, kRel);
      if (err.ok()) {
        err = StatusError(SC::kCorrupt,
                          bad_prev ? "WAL re-read abort corrupt prev_lsn"
                                   : "WAL re-read abort read failed");
      }
    }
  }
  return err;
}

Status TransactionManager::ApplyTransactionCommitRecords(Transaction& txn,
                                                         lsn_t commit_start,
                                                         lsn_t commit_end) {
  if (page_manager_ == nullptr) {
    ClearTxnStagedWalState(txn);
    return Status::kSuccess;
  }
  if (!txn.IsWalRereadMode()) {
    if (!txn.staged_records_.empty()) {
      RETURN_IF_FAIL(page_manager_->ApplyTransactionCommit(
          txn.ID(), commit_end, txn.staged_records_));
    }
    ClearTxnStagedWalState(txn);
    return Status::kSuccess;
  }
  page_manager_->BeginTransactionCommit(txn.ID());
  PageManager::TransactionCommitState state;
  Status applied = Status::kSuccess, scan_st = Status::kSuccess;
  if (txn.HasLogRecord()) {
    auto* pws = txn.pending_wal_state_.get();
    lsn_t resume = txn.FirstLSN();
    bool fallback = (pws == nullptr || pws->degraded || recovery_ == nullptr);
    bool wal_failed = false;
    auto apply = [&](lsn_t lsn, LogRecord& rec, size_t n) -> bool {
      if (n > 0 && n <= kMaxLsn - lsn) {
        resume = std::max(resume, lsn + static_cast<lsn_t>(n));
      }
      if (rec.owner == txn.ID() && Transaction::IsWalPayloadType(rec.type) &&
          applied.ok()) {
        rec.record_lsn = lsn;
        applied = page_manager_->ApplyTransactionCommitRecord(
            txn.ID(), commit_end, rec, &state);
      }
      return applied.ok();
    };
    auto replay = [&](std::span<const lsn_t> lsns) -> bool {
      if (lsns.empty() || !applied.ok() || wal_failed) {
        return applied.ok() && !wal_failed;
      }
      if (!ReplayWalLsns(logger_, recovery_, wal_reread_bytes_, lsns,
                         commit_start, txn.ID(), "WAL re-read commit scan",
                         apply)) {
        scan_st = StatusError(SC::kIOError, "WAL re-read commit scan failed");
        wal_failed = true;
        return false;
      }
      return applied.ok();
    };
    if (!fallback && pws->own_lsns_writer != nullptr &&
        !ReadSpilledLsns<Transaction::SpilledSegmentHandle>(
            txn.write_set_spill_store_, pws->own_lsns_writer,
            pws->spill_writer_buf_bytes, replay, &wal_failed)) {
      fallback = true;
    }
    if (!fallback && !wal_failed && applied.ok()) {
      replay(pws->own_lsns_inline);
    }
    if (fallback && !wal_failed && applied.ok() && scan_st.ok() &&
        !WalkWalFwd(
            logger_, recovery_, wal_reread_bytes_, txn.ID(), resume,
            commit_start, [&](lsn_t l, LogRecord& r) { apply(l, r, 0); },
            "WAL re-read commit scan")) {
      scan_st = StatusError(SC::kIOError, "WAL re-read commit scan failed");
    }
  }
  page_manager_->FinishTransactionCommit(txn.ID(), state);
  ClearTxnStagedWalState(txn);
  return scan_st.ok() ? applied : scan_st;
}

bool TransactionManager::FindPendingLsmWriteViaWal(const Transaction& txn,
                                                   page_id_t root,
                                                   std::string_view key,
                                                   std::string* value,
                                                   bool* deleted) const {
  const uint64_t h = Transaction::HashPendingLsmKey(root, key);
  const LsmCandidates c = CollectPendingLsmLsns(
      txn, {&h, 1}, true, txn.chain_mu_, txn.pending_wal_state_.get(),
      Transaction::kPendingLsmBlockSlots);
  if (!c.has_log || c.cur < c.first) {
    return false;
  }
  bool found = false;
  auto match = [&](const LogRecord& r) {
    if (r.owner == txn.ID() &&
        Transaction::MatchPendingLsmWrite(r, root, key, value, deleted)) {
      found = true;
    }
    return found;
  };
  if (c.indexed) {
    return ReplayWalLsns(
               logger_, recovery_, wal_reread_bytes_, c.lsns, c.end, txn.ID(),
               "WAL re-read pending-LSM lookup",
               [&](lsn_t, LogRecord& r, size_t) { return !match(r); }) &&
           found;
  }
  WalkWalBack(logger_, recovery_, c.cur, c.first,
              [&](lsn_t lsn, LogRecord& r, size_t n) -> std::optional<lsn_t> {
                wal_reread_bytes_.fetch_add(n, kRlx);
                if (match(r) || lsn == c.first || r.prev_lsn >= lsn ||
                    r.prev_lsn < c.first) {
                  return std::nullopt;
                }
                return r.prev_lsn;
              });
  return found;
}

Status TransactionManager::ForEachPendingLsmWritesBatchViaWal(
    const Transaction& txn, page_id_t root,
    std::span<const std::string_view> keys,
    const std::function<void(size_t, const LogRecord&)>& fn) const {
  if (keys.empty() || !fn) {
    return Status::kSuccess;
  }
  Transaction::PendingLsmKeyMatcher matcher(keys);
  std::vector<uint64_t> hashes;
  hashes.reserve(keys.size());
  for (std::string_view k : keys) {
    hashes.push_back(Transaction::HashPendingLsmKey(root, k));
  }
  SortUnique(hashes);
  const LsmCandidates c = CollectPendingLsmLsns(
      txn, hashes, false, txn.chain_mu_, txn.pending_wal_state_.get(),
      Transaction::kPendingLsmBlockSlots);
  if (!c.has_log) {
    return Status::kSuccess;
  }
  auto dispatch = [&](lsn_t lsn, LogRecord& r) {
    if (r.owner == txn.ID()) {
      r.record_lsn = lsn;
      matcher.DispatchRecord(root, r, fn);
    }
  };
  const bool ok =
      c.indexed
          ? ReplayWalLsns(logger_, recovery_, wal_reread_bytes_, c.lsns, c.end,
                          txn.ID(), "WAL re-read pending LSM scan",
                          [&](lsn_t l, LogRecord& r, size_t) {
                            dispatch(l, r);
                            return true;
                          })
          : WalkWalFwd(logger_, recovery_, wal_reread_bytes_, txn.ID(), c.first,
                       c.end, dispatch, "WAL re-read pending LSM scan");
  return ok ? Status::kSuccess
            : StatusError(SC::kIOError,
                          "WAL re-read pending LSM scan failed for txn " +
                              std::to_string(txn.ID()));
}

void TransactionManager::MoveActiveTransaction(Transaction* from,
                                               Transaction* to) {
  std::scoped_lock lk(transaction_table_lock);
  if (auto it = active_transactions_.find(from->txn_id_);
      it != active_transactions_.end() && it->second == from) {
    it->second = to;
    if (from->IsWounded()) {
      to->Wound();
    }
  }
}

void TransactionManager::ForgetTransaction(Transaction& txn) noexcept {
  {
    std::scoped_lock lk(transaction_table_lock);
    active_transactions_.erase(txn.txn_id_);
    active_snapshots_.erase(txn.txn_id_);
  }
  if (page_manager_ != nullptr) {
    const auto st = txn.status_.load(kAcq);
    page_manager_->ResolveTableTailReservations(
        txn.txn_id_, st == TS::kCommitted    ? TableTailResolution::kPublish
                     : fail_stop_.load(kAcq) ? TableTailResolution::kPoison
                                             : TableTailResolution::kDiscard);
  }
  if (!txn.IsReadOnly() &&
      commits_since_gc_.fetch_add(1, kRlx) + 1 == kGcCommitThreshold) {
    WakeCv(gc_mutex_, gc_cv_);
  }
}

void TransactionManager::GarbageCollectVersions(
    mvcc::GcSweepWakeupFence* out_fence, bool* out_valid,
    bool force_full_scan) {
  if (out_valid != nullptr) {
    *out_valid = false;
  }
  const SnapshotHorizon h = CaptureSnapshotHorizon();
  const uint64_t chains = TotalPageChains();
  const size_t width =
      (force_full_scan || chains <= kGcFullScanChainLimit)
          ? kVersionShardCount
          : std::max(kVersionShardCount / kGcPassDivisor, size_t{1});
  const bool rec_fence = (width == kVersionShardCount) && out_fence != nullptr;
  const size_t begin = gc_cursor_.fetch_add(width, kRlx) % kVersionShardCount;
  bool saw_pending = false;
  ForEachShard<decltype(version_shards_), SegVec>(
      version_shards_,
      [&](VersionShard& s, SegVec& drops) {
        for (auto it = s.versions.begin(); it != s.versions.end();) {
          VersionChain& c = it->second;
          const bool durable = c.committed.empty() ||
                               c.committed.back().commit_lsn == 0 ||
                               c.committed.back().commit_lsn <= h.durable_lsn;
          if (!c.pending && durable &&
              (c.committed.empty() ||
               c.committed.back().begin_ts <= h.gc_horizon)) {
            it = EraseChainLocked(s, it, &drops);
            continue;
          }
          size_t drop = 0;
          while (c.committed.size() - drop > 1 &&
                 c.committed[drop + 1].begin_ts <= h.gc_horizon) {
            ReleaseAndCollectPayload(&c.committed[drop++].payload, &drops);
          }
          if (drop > 0) {
            c.committed.erase(
                c.committed.begin(),
                c.committed.begin() + static_cast<std::ptrdiff_t>(drop));
          }
          if (!c.pending && c.committed.empty()) {
            it = EraseChainLocked(s, it, &drops);
            continue;
          }
          if (rec_fence) {
            if (c.pending) {
              saw_pending = true;
            } else if (!c.committed.empty()) {
              const auto& last = c.committed.back();
              out_fence->ObserveEndpoints(
                  c.committed.size() >= 2
                      ? std::optional<uint64_t>(c.committed[1].begin_ts)
                      : std::nullopt,
                  std::optional<mvcc::GcVersionStamp>(mvcc::GcVersionStamp{
                      .ts = last.begin_ts, .lsn = last.commit_lsn}),
                  false);
            }
          }
          ++it;
        }
      },
      begin, width);
  if (rec_fence && out_valid != nullptr && !saw_pending) {
    *out_valid = true;
  }
  const uint64_t rem = TotalPageChains();
  if (rem == 0) {
    ResetActiveVersionSegmentIfIdle();
  } else if (ShouldSpillVersions()) {
    MaybeSpillColdVersionPayloads();
  }
  if (h.oldest_snapshot && rem > gc_pin_warn_chain_limit_.load(kRlx)) {
    const uint64_t commit_ts = commit_timestamp_.load(kRlx);
    if (*h.oldest_snapshot <= commit_ts &&
        commit_ts - *h.oldest_snapshot >= gc_pin_warn_age_commits_.load(kRlx) &&
        RateLimitElapsed(last_gc_pin_warn_ms_, kGcPinWarnInterval.count())) {
      gc_pin_warn_count_.fetch_add(1, kRlx);
      LOG(WARN) << "MVCC version GC is pinned: " << rem
                << " chains retained for snapshot ts " << *h.oldest_snapshot
                << " (txn " << h.oldest_txn << ", "
                << (commit_ts - *h.oldest_snapshot) << " commits behind)";
    }
  }
}

StatusOr<lsn_t> TransactionManager::AddLog(const LogRecord& lr) {
  if (fail_stop_.load(kAcq)) {
    return detail::FailStoppedError();
  }
  if (logger_ == nullptr) {
    return StatusError(SC::kIOError, "no WAL configured");
  }
  static thread_local std::string serialized;
  serialized.clear();
  try {
    lr.SerializeTo(&serialized);
  } catch (const std::bad_alloc&) {
    std::string().swap(serialized);
    return StatusError(SC::kMemoryLimitExceeded,
                       "out of memory serializing WAL record");
  }
  StatusOr<lsn_t> res = logger_->AddLog(serialized);
  if (serialized.capacity() > (256U << 10)) {
    std::string().swap(serialized);
  }
  return res;
}

lsn_t TransactionManager::CommittedLSN() const {
  return logger_ != nullptr ? logger_->CommittedLSN() : 0;
}

}  // namespace tinylamb
