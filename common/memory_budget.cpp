/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "common/memory_budget.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <limits>
#include <mutex>
#include <ostream>
#include <string>
#include <string_view>
#include <system_error>

#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "common/unwind_guard.hpp"

namespace tinylamb {
namespace {

inline constexpr auto kAcq = std::memory_order_acquire;
inline constexpr auto kRel = std::memory_order_release;
inline constexpr auto kAcqRel = std::memory_order_acq_rel;
inline constexpr auto kRlx = std::memory_order_relaxed;
inline constexpr auto kSeq = std::memory_order_seq_cst;

inline constexpr std::array<MemoryPoolKind, 4> kAllPools = {
    MemoryPoolKind::kStorage, MemoryPoolKind::kColumnar, MemoryPoolKind::kQuery,
    MemoryPoolKind::kTx};

constexpr size_t PercentOf(size_t x, size_t pct) noexcept {
  return ((x / 100) * pct) + (((x % 100) * pct) / 100);
}

constexpr size_t SatAdd(size_t a, size_t b) noexcept {
  return a > std::numeric_limits<size_t>::max() - b
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

constexpr size_t SatSub(size_t a, size_t b) noexcept {
  return a > b ? a - b : 0;
}

constexpr size_t DefaultEmergencyLimit(size_t lim) noexcept {
  return lim == 0 ? (size_t{64} << 20)
                  : std::min<size_t>(size_t{64} << 20, lim / 20);
}

constexpr size_t DefaultPoolCap(size_t idx, size_t lim) noexcept {
  return lim == 0 ? (size_t{4} << (30 + idx)) : lim / (idx == 0 ? 4 : 2);
}

// JIT code and metadata reserve inside kColumnar: 64 MiB, but at most a
// quarter of the pool, 1/32 of the soft limit (25.6 MiB at M = 1 GiB), and
// what the non-columnar floors leave below the soft limit (0 when unlimited).
constexpr size_t DefaultHighPriorityReserve(size_t col_cap, size_t soft,
                                            size_t other_floors) noexcept {
  if (col_cap < (size_t{16} << 20) || soft < (size_t{64} << 20)) {
    return 0;
  }
  return std::min(
      {size_t{64} << 20, col_cap / 4, soft / 32, SatSub(soft, other_floors)});
}

constexpr bool ExceedsBudget(size_t cur, size_t bytes, size_t cap,
                             size_t extra = 0) noexcept {
  return (cap > 0 &&
          (cur > cap || bytes > cap - cur || extra > cap - cur - bytes)) ||
         bytes > std::numeric_limits<size_t>::max() - cur;
}

thread_local bool tl_in_reclaim_hook = false;
thread_local ProcessMemoryBudget::ReclaimCallContext tl_reclaim_ctx{};
thread_local size_t g_thread_columnar_released_bytes = 0;
std::mutex g_temp_dir_mu;
std::filesystem::path g_default_temp_dir;
thread_local OocQueryScope* tl_ooc_query_scope = nullptr;

template <typename Fn>
void ForEachQuery(Fn&& fn) noexcept {
  for (OocQueryScope* s = tl_ooc_query_scope; s != nullptr;
       s = s->PrevScope()) {
    OocQueryMetrics* m = s->Metrics();
    if (m == nullptr) {
      continue;
    }
    bool dup = false;
    for (OocQueryScope* p = tl_ooc_query_scope; p != s; p = p->PrevScope()) {
      if (p->Metrics() == m) {
        dup = true;
        break;
      }
    }
    if (!dup) {
      fn(*m);
    }
  }
}

// Scope nodes can be borrowed from the submitting thread. Keep pending
// counters on the executing thread and publish before changing its scope.
thread_local uint64_t pending_rows = 0;
thread_local uint64_t pending_decode_bytes = 0;
struct TlcsReads {
  uint64_t requested{};
  uint64_t transferred{};
  uint64_t calls{};
  uint64_t mapped{};
};
thread_local TlcsReads pending_tlcs;
thread_local uint64_t pending_denials = 0, largest_denial = 0;

template <typename T>
void UpdateMaxAtomic(std::atomic<T>& target, T val) noexcept {
  T cur = target.load(kRlx);
  while (val > cur && !target.compare_exchange_weak(cur, val, kRlx, kRlx)) {
  }
}

void FlushMovement() noexcept {
  if (!pending_denials && !pending_rows && !pending_decode_bytes &&
      !pending_tlcs.requested && !pending_tlcs.calls)
    return;
  ForEachQuery([](OocQueryMetrics& m) {
    if (pending_denials) {
      m.grant_denials.fetch_add(pending_denials, kRlx);
      UpdateMaxAtomic(m.max_denied_bytes, largest_denial);
    }
    if (pending_rows) m.row_conversions.fetch_add(pending_rows, kRlx);
    if (pending_decode_bytes)
      m.decoded_bytes.fetch_add(pending_decode_bytes, kRlx);
    if (pending_tlcs.requested)
      m.tlcs_requested_bytes.fetch_add(pending_tlcs.requested, kRlx);
    if (pending_tlcs.calls) {
      m.tlcs_pread_bytes.fetch_add(pending_tlcs.transferred, kRlx);
      m.tlcs_pread_calls.fetch_add(pending_tlcs.calls, kRlx);
    }
    if (pending_tlcs.mapped)
      m.tlcs_mapped_bytes.fetch_add(pending_tlcs.mapped, kRlx);
  });
  pending_rows = pending_decode_bytes = 0;
  pending_tlcs = {};
  pending_denials = largest_denial = 0;
}

template <typename Fn>
void NotifyTelemetry(OocQueryMetrics& global, Fn&& fn) noexcept {
  fn(global);
  ForEachQuery(fn);
}

bool TryAddCappedAtomic(std::atomic<size_t>& counter, size_t bytes,
                        size_t cap = 0, size_t* next_out = nullptr) noexcept {
  size_t cur = counter.load(kAcq);
  while (true) {
    if (ExceedsBudget(cur, bytes, cap)) {
      return false;
    }
    if (counter.compare_exchange_weak(cur, cur + bytes, kAcqRel, kAcq)) {
      if (next_out != nullptr) {
        *next_out = cur + bytes;
      }
      return true;
    }
  }
}

size_t SubSaturatingAtomic(std::atomic<size_t>& counter, size_t bytes,
                           std::memory_order order = kAcqRel) noexcept {
  if (bytes == 0) {
    return 0;
  }
  size_t cur = counter.load(kAcq);
  while (cur != 0) {
    const size_t next = SatSub(cur, bytes);
    if (counter.compare_exchange_weak(cur, next, order, kAcq)) {
      return cur - next;
    }
  }
  return 0;
}

bool ConsumeInjectedCountdown(std::atomic<uint64_t>& countdown) noexcept {
  uint64_t cur = countdown.load(kRlx);
  while (cur > 0) {
    if (countdown.compare_exchange_weak(cur, cur - 1, kAcqRel, kRlx)) {
      return cur == 1;
    }
  }
  return false;
}

template <typename Vec>
size_t EraseEntryByIdLocked(Vec& vec, uint64_t id) {
  if (id == 0) {
    return 0;
  }
  return std::erase_if(vec, [id](const auto& e) { return e.id == id; });
}

template <typename Fn>
size_t RunReclaimHookScope(Fn&& fn, ProcessMemoryBudget& budget) noexcept {
  if (tl_in_reclaim_hook) {
    return 0;
  }
  tl_in_reclaim_hook = true;
  UnwindGuard clear_reclaim_flag([] { tl_in_reclaim_hook = false; });
  const size_t reclaimed = fn();
  tl_in_reclaim_hook = false;
  clear_reclaim_flag.Disarm();
  if (reclaimed > 0) {
    budget.RecordReclaim(reclaimed);
  }
  return reclaimed;
}

}  // namespace

void OocQueryMetrics::RecordOperatorPeakBytes(size_t bytes) noexcept {
  if (bytes > op_peak_bytes.load(kRlx)) {
    UpdateMaxAtomic(op_peak_bytes, bytes);
  }
}

void OocQueryMetrics::RecordSpillBytes(size_t bytes,
                                       uint64_t write_ns) noexcept {
  spill_ops.fetch_add(1, kRlx);
  if (bytes > 0) {
    spill_bytes.fetch_add(bytes, kRlx);
  }
  if (write_ns) spill_write_ns.fetch_add(write_ns, kRlx);
}

void OocQueryMetrics::RecordSpillRead(size_t bytes, uint64_t read_ns) noexcept {
  if (!bytes) return;
  spill_read_ops.fetch_add(1, kRlx);
  spill_read_bytes.fetch_add(bytes, kRlx);
  spill_read_ns.fetch_add(read_ns, kRlx);
}

void OocQueryMetrics::RecordPartitionDepth(uint32_t depth) noexcept {
  UpdateMaxAtomic(max_partition_depth, depth);
}

void OocQueryMetrics::RecordSkewFallback() noexcept {
  skew_fallbacks.fetch_add(1, kRlx);
}

void OocQueryMetrics::RecordReclaim(size_t bytes) noexcept {
  reclaim_calls.fetch_add(1, kRlx);
  if (bytes > 0) {
    reclaim_bytes.fetch_add(bytes, kRlx);
  }
}

OocTelemetrySnapshot OocQueryMetrics::Snapshot() const noexcept {
  FlushMovement();
  return {.selection_compactions = selection_compactions.load(kAcq),
          .compacted_rows = compacted_rows.load(kAcq),
          .compacted_bytes = compacted_bytes.load(kAcq),
          .copied_bytes = copied_bytes.load(kAcq),
          .materialized_bytes = materialized_bytes.load(kAcq),
          .decoded_bytes = decoded_bytes.load(kAcq),
          .tlcs_requested_bytes = tlcs_requested_bytes.load(kAcq),
          .tlcs_pread_bytes = tlcs_pread_bytes.load(kAcq),
          .tlcs_pread_calls = tlcs_pread_calls.load(kAcq),
          .tlcs_mapped_bytes = tlcs_mapped_bytes.load(kAcq),
          .row_conversions = row_conversions.load(kAcq),
          .grant_denials = grant_denials.load(kAcq),
          .max_denied_bytes = max_denied_bytes.load(kAcq),
          .serial_work_ns = serial_work_ns.load(kAcq),
          .barrier_wait_ns = barrier_wait_ns.load(kAcq),
          .partition_count = partition_count.load(kAcq),
          .partition_bytes = partition_bytes.load(kAcq),
          .min_partition_bytes = min_partition_bytes.load(kAcq),
          .max_partition_bytes = max_partition_bytes.load(kAcq),
          .spill_repartition_bytes = spill_repartition_bytes.load(kAcq),
          .op_peak_bytes = op_peak_bytes.load(kAcq),
          .spill_bytes = spill_bytes.load(kAcq),
          .spill_ops = spill_ops.load(kAcq),
          .spill_read_bytes = spill_read_bytes.load(kAcq),
          .spill_read_ops = spill_read_ops.load(kAcq),
          .spill_read_ns = spill_read_ns.load(kAcq),
          .spill_write_ns = spill_write_ns.load(kAcq),
          .max_partition_depth = max_partition_depth.load(kAcq),
          .skew_fallbacks = skew_fallbacks.load(kAcq),
          .reclaim_calls = reclaim_calls.load(kAcq),
          .reclaim_bytes = reclaim_bytes.load(kAcq)};
}

void OocQueryScope::RecordCompaction(size_t rows, size_t bytes) noexcept {
  if (tl_ooc_query_scope == nullptr) {
    return;
  }
  ForEachQuery([&](OocQueryMetrics& metrics) {
    metrics.selection_compactions.fetch_add(1, kRlx);
    metrics.compacted_rows.fetch_add(rows, kRlx);
    metrics.compacted_bytes.fetch_add(bytes, kRlx);
  });
}

void OocQueryScope::RecordDecode(size_t bytes) noexcept {
  if (tl_ooc_query_scope) pending_decode_bytes += bytes;
}

void OocQueryScope::RecordTlcsRead(size_t requested, size_t transferred,
                                   bool mapped) noexcept {
  if (!tl_ooc_query_scope) return;
  pending_tlcs.requested += requested;
  if (mapped) pending_tlcs.mapped += requested;
  if (transferred) {
    pending_tlcs.transferred += transferred;
    ++pending_tlcs.calls;
  }
}

void OocQueryScope::RecordCopy(size_t bytes, bool materialized) noexcept {
  if (bytes == 0 || tl_ooc_query_scope == nullptr) {
    return;
  }
  ForEachQuery([&](OocQueryMetrics& metrics) {
    metrics.copied_bytes.fetch_add(bytes, kRlx);
    if (materialized) metrics.materialized_bytes.fetch_add(bytes, kRlx);
  });
}

void OocQueryScope::RecordGrantDenial(size_t bytes) noexcept {
  if (!tl_ooc_query_scope) return;
  ++pending_denials;
  largest_denial = std::max<uint64_t>(largest_denial, bytes);
}

void OocQueryScope::RecordRowConversion(size_t rows) noexcept {
  if (tl_ooc_query_scope) pending_rows += rows;
}

void OocQueryScope::RecordSerialWorkNs(uint64_t ns) noexcept {
  if (ns == 0 || tl_ooc_query_scope == nullptr) {
    return;
  }
  ForEachQuery([&](OocQueryMetrics& metrics) {
    metrics.serial_work_ns.fetch_add(ns, kRlx);
  });
}

void OocQueryScope::RecordBarrierWaitNs(uint64_t ns) noexcept {
  if (ns == 0 || tl_ooc_query_scope == nullptr) {
    return;
  }
  ForEachQuery([&](OocQueryMetrics& metrics) {
    metrics.barrier_wait_ns.fetch_add(ns, kRlx);
  });
}

void OocQueryScope::RecordSpillPartition(uint64_t bytes,
                                         bool repartition) noexcept {
  if (!bytes || !tl_ooc_query_scope) return;
  ForEachQuery([&](OocQueryMetrics& metrics) {
    metrics.partition_count.fetch_add(1, kRlx);
    metrics.partition_bytes.fetch_add(bytes, kRlx);
    UpdateMaxAtomic(metrics.max_partition_bytes, bytes);
    auto min = metrics.min_partition_bytes.load(kRlx);
    while (
        (!min || bytes < min) &&
        !metrics.min_partition_bytes.compare_exchange_weak(min, bytes, kRlx)) {
    }
    if (repartition) metrics.spill_repartition_bytes.fetch_add(bytes, kRlx);
  });
}

void OocTelemetrySnapshot::ExplainPressure(std::ostream& out) const {
  if (grant_denials)
    out << " grant_denials=" << grant_denials
        << " max_denied_bytes=" << max_denied_bytes;
  if (!partition_count) return;
  out << " partition_count=" << partition_count
      << " partition_bytes=" << partition_bytes
      << " min_partition_bytes=" << min_partition_bytes
      << " mean_partition_bytes=" << partition_bytes / partition_count
      << " max_partition_bytes=" << max_partition_bytes;
}

OocQueryScope::OocQueryScope(OocQueryMetrics* metrics,
                             QueryMemoryGrant* grant) noexcept
    : grant_(grant), metrics_(metrics), prev_scope_(tl_ooc_query_scope) {
  FlushMovement();
  tl_ooc_query_scope = this;
}
OocQueryScope::~OocQueryScope() {
  FlushMovement();
  tl_ooc_query_scope = prev_scope_;
}
OocQueryMetrics* OocQueryScope::Current() noexcept {
  return tl_ooc_query_scope != nullptr ? tl_ooc_query_scope->Metrics()
                                       : nullptr;
}
OocQueryScope* OocQueryScope::CurrentScope() noexcept {
  return tl_ooc_query_scope;
}

InheritedOocQueryScope::InheritedOocQueryScope(
    OocQueryScope* parent_head) noexcept
    : prev_scope_(tl_ooc_query_scope) {
  FlushMovement();
  tl_ooc_query_scope = parent_head;
}
InheritedOocQueryScope::~InheritedOocQueryScope() {
  FlushMovement();
  tl_ooc_query_scope = prev_scope_;
}

size_t ProcessMemoryBudget::ParseTempLimitBytes(const char* raw) noexcept {
  if (raw == nullptr || raw[0] == '\0') {
    return 0;
  }
  const auto parsed = platform::ParseUnsignedSizeEnv(raw);
  if (!parsed.has_value()) {
    LOG(LogLevel::kWarn) << "Malformed TINYLAMB_TEMP_LIMIT_BYTES=\"" << raw
                         << "\"; falling back to "
                         << kMalformedTempLimitFallbackBytes << " bytes";
    return kMalformedTempLimitFallbackBytes;
  }
  return *parsed;
}

ProcessMemoryBudget::PoolBudgetConfig
ProcessMemoryBudget::ComputeConfigFromEnv() noexcept {
  const uint64_t phys = platform::PhysicalMemoryBytes();
  const size_t phys_cap = phys > 0
                              ? static_cast<size_t>(std::min<uint64_t>(
                                    phys, std::numeric_limits<size_t>::max()))
                              : 0;
  size_t default_limit = kDefaultLimitBytes;
  if (const char* env = platform::GetEnv("TINYLAMB_MEMORY_LIMIT_BYTES");
      env != nullptr && std::string_view(env) == "auto") {
    if (phys_cap > 0) {
      default_limit = std::max<size_t>(size_t{1} << 30, phys_cap / 2);
    }
  } else if (phys_cap > 0) {
    // Cap unset default by half of host/cgroup RAM (min 1 GiB) so containers
    // under 32 GiB trigger spill/admission before kernel OOM-kill.
    default_limit = std::min<size_t>(
        kDefaultLimitBytes, std::max<size_t>(size_t{1} << 30, phys_cap / 2));
  }
  size_t lim = platform::ReadEnvUnsignedSize("TINYLAMB_MEMORY_LIMIT_BYTES",
                                             default_limit);
  if (lim != 0 && lim < (size_t{1} << 30)) {
    LOG(LogLevel::kWarn) << "TINYLAMB_MEMORY_LIMIT_BYTES=" << lim
                         << " below documented 1 GiB minimum; clamping";
    lim = size_t{1} << 30;
  }
  const size_t storage_lim = platform::ReadEnvUnsignedSize(
      "TINYLAMB_BUFFER_POOL_BYTES", DefaultPoolCap(0, lim));
  const size_t columnar_lim = platform::ReadEnvUnsignedSize(
      "TINYLAMB_COLUMNAR_CACHE_BYTES", DefaultPoolCap(1, lim));
  const size_t soft = lim == 0 ? 0 : ComputeSoftLimit(lim);

  static constexpr std::array<const char*, 4> kPctEnvs = {
      "TINYLAMB_STORAGE_FLOOR_PCT", "TINYLAMB_COLUMNAR_FLOOR_PCT",
      "TINYLAMB_QUERY_FLOOR_PCT", "TINYLAMB_TX_FLOOR_PCT"};
  static constexpr std::array<size_t, 4> kDefPcts = {25, 0, 25, 5};
  std::array<size_t, 4> pcts{};
  size_t sum = 0;
  bool bad = false;
  for (size_t i = 0; i < 4; ++i) {
    pcts[i] = platform::ReadEnvUnsignedSize(kPctEnvs[i], kDefPcts[i]);
    bad = bad || pcts[i] > 100 || pcts[i] > 100 - sum;
    sum += pcts[i];
  }
  if (bad) {
    pcts = kDefPcts;
  }
  auto cap_floor = [soft](size_t pct, size_t cap) {
    const size_t fl = PercentOf(soft, pct);
    return cap > 0 ? std::min(fl, cap) : fl;
  };
  const size_t storage_floor = cap_floor(pcts[0], storage_lim);
  const size_t query_floor = PercentOf(soft, pcts[2]);
  const size_t tx_floor = PercentOf(soft, pcts[3]);
  return {
      .limit = lim,
      .storage_limit = storage_lim,
      .columnar_limit = columnar_lim,
      .storage_floor = storage_floor,
      .columnar_floor = cap_floor(pcts[1], columnar_lim),
      .query_floor = query_floor,
      .tx_floor = tx_floor,
      .emergency_limit = DefaultEmergencyLimit(lim),
      .columnar_high_prio_reserve = DefaultHighPriorityReserve(
          columnar_lim, soft,
          SatAdd(SatAdd(storage_floor, query_floor), tx_floor)),
  };
}

ProcessMemoryBudget::ProcessMemoryBudget() {
  const PoolBudgetConfig cfg = ComputeConfigFromEnv();
  limit_.store(cfg.limit, kRlx);
  pool_cap_[0].store(cfg.storage_limit, kRlx);
  pool_cap_[1].store(cfg.columnar_limit, kRlx);
  const std::array<size_t, 4> floors = {cfg.storage_floor, cfg.columnar_floor,
                                        cfg.query_floor, cfg.tx_floor};
  for (size_t i = 0; i < 4; ++i) {
    pool_floor_[i].store(floors[i], kRlx);
  }
  emergency_limit_.store(cfg.emergency_limit, kRlx);
  columnar_high_prio_reserve_.store(cfg.columnar_high_prio_reserve, kRlx);
  op_memory_override_bytes_.store(
      platform::ReadEnvUnsignedSize("TINYLAMB_OP_MEMORY_BYTES", 0), kRlx);
  always_spill_enabled_.store(platform::EnvTruthy("TINYLAMB_ALWAYS_SPILL"),
                              kRlx);
  temp_limit_bytes_.store(
      ParseTempLimitBytes(platform::GetEnv("TINYLAMB_TEMP_LIMIT_BYTES")), kRlx);
  inject_memory_fail_countdown_.store(
      platform::ReadEnvUnsignedSize("TINYLAMB_INJECT_MEMORY_FAIL", 0), kRlx);
  inject_spill_io_fail_countdown_.store(
      platform::ReadEnvUnsignedSize("TINYLAMB_INJECT_SPILL_IO_FAIL", 0), kRlx);
}

ProcessMemoryBudget& ProcessMemoryBudget::Global() {
  static ProcessMemoryBudget instance;
  return instance;
}

size_t ProcessMemoryBudget::PoolFloorBytes(MemoryPoolKind pool) const noexcept {
  const size_t idx = PoolIdx(pool);
  if (idx < pool_cap_.size()) {
    const size_t fl = pool_floor_[idx].load(kAcq);
    const size_t cap = pool_cap_[idx].load(kAcq);
    return (cap > 0 && fl > cap) ? cap : fl;
  }
  if (pool != MemoryPoolKind::kTx) {
    return pool_floor_[2].load(kAcq);
  }
  const size_t base = pool_floor_[3].load(kAcq);
  const size_t srv = server_tx_floor_.load(kAcq);
  const size_t lim = limit_.load(kAcq);
  const size_t wanted = SatAdd(base, srv);
  if (lim == 0) {
    return wanted;
  }
  const size_t max_tx =
      std::max(base, SatSub(ComputeSoftLimit(lim),
                            SumOtherPoolFloors(MemoryPoolKind::kTx, false)));
  const size_t granted = std::min(wanted, max_tx);
  // T1845: warn once if the server send floor gets squeezed by other floors.
  if (srv > 0 && granted < wanted &&
      !tx_floor_clamp_warned_.exchange(true, kRlx)) {
    LOG(LogLevel::kWarn)
        << "tx pool floor clamped to " << granted << " of " << wanted
        << " bytes (" << srv
        << " server send floor bytes squeezed by other pool floors)";
  }
  return granted;
}

bool ProcessMemoryBudget::TryAddServerBufferFloorBytes(size_t bytes) noexcept {
  return TryAddCappedAtomic(server_tx_floor_, bytes);
}

void ProcessMemoryBudget::SubServerBufferFloorBytes(size_t bytes) noexcept {
  (void)SubSaturatingAtomic(server_tx_floor_, bytes, kRel);
}

size_t ProcessMemoryBudget::UnusedColumnarHighReserve() const noexcept {
  return SatSub(ColumnarHighPriorityReserve(),
                columnar_high_prio_used_.load(kAcq));
}

// The kColumnar share protects both its floor and the kHigh reserve; the
// floor already leaves room for kHigh bytes, so the two overlap (max).
// kOltp leaves out kStorage and kTx (lent to grants); kAllLendable also leaves
// out kQuery (lent to reclaimable kNormal kColumnar caches and skipped for
// reservations within their own unused share).
size_t ProcessMemoryBudget::SumOtherPoolFloors(MemoryPoolKind pool,
                                               bool only_unused,
                                               FloorLend lend) const noexcept {
  size_t sum = 0;
  for (MemoryPoolKind k : kAllPools) {
    if (lend != FloorLend::kNone &&
        (k == MemoryPoolKind::kStorage || k == MemoryPoolKind::kTx ||
         (lend == FloorLend::kAllLendable && k == MemoryPoolKind::kQuery))) {
      continue;
    }
    if (k != pool) {
      const size_t fl = PoolFloorBytes(k);
      size_t part = only_unused ? SatSub(fl, PoolUsed(k)) : fl;
      if (k == MemoryPoolKind::kColumnar) {
        part = std::max(part, only_unused ? UnusedColumnarHighReserve()
                                          : ColumnarHighPriorityReserve());
      }
      sum = SatAdd(sum, part);
    }
  }
  return sum;
}

size_t ProcessMemoryBudget::EffectivePoolMaxBytes(
    MemoryPoolKind pool) const noexcept {
  const size_t l = limit_.load(kAcq);
  const size_t cap = PoolLimitFor(pool);
  if (l == 0) {
    return cap == 0 ? std::numeric_limits<size_t>::max() : cap;
  }
  const size_t soft = ComputeSoftLimit(l);
  size_t reserved = 0;
  if (CanColumnarBorrowFloors(pool, MemoryReservePriority::kNormal)) {
    // Reclaimable kColumnar caches may borrow genuinely unused kStorage,
    // kQuery, and kTx floor headroom: subtract only each pool's in-use floor
    // share so transient bursts above a floor do not collapse the ceiling
    // below SoftLimit() - sum(other_floors). Reservations still enforce
    // SoftLimit() and HeldBackHighReserve() strictly.
    for (MemoryPoolKind k : kAllPools) {
      if (k != pool) {
        reserved = SatAdd(reserved, std::min(PoolFloorBytes(k), PoolUsed(k)));
      }
    }
  } else {
    reserved = SumOtherPoolFloors(pool, false);
  }
  const size_t max_bytes = SatSub(soft, reserved);
  return cap > 0 ? std::min(max_bytes, cap) : max_bytes;
}

size_t ProcessMemoryBudget::GrantPoolMaxBytes() const noexcept {
  if (limit_.load(kAcq) == 0) {
    return std::numeric_limits<size_t>::max();
  }
  return SatSub(SoftLimit(), SumOtherPoolFloors(MemoryPoolKind::kQuery, false,
                                                FloorLend::kOltp));
}

size_t ProcessMemoryBudget::HeapTrimSlackBytes(size_t limit) noexcept {
  constexpr size_t kMinSlack = size_t{256} << 20;
  constexpr size_t kUnlimitedSlack = size_t{1} << 30;
  return limit == 0 ? kUnlimitedSlack : std::max(kMinSlack, limit / 16);
}

bool ProcessMemoryBudget::ShouldTrimHeapAfterQuery(
    size_t query_bytes, uint64_t rss, uint64_t anon_rss, size_t tracked,
    size_t limit, size_t rss_warn_limit) noexcept {
  if (query_bytes < kHeapTrimMinQueryBytes || anon_rss <= tracked ||
      (rss_warn_limit > 0 && rss < (rss_warn_limit / 4) * 3)) {
    return false;
  }
  return anon_rss - tracked > HeapTrimSlackBytes(limit);
}

bool ProcessMemoryBudget::MaybeTrimHeapAfterQuery(size_t query_bytes) noexcept {
  if (query_bytes < kHeapTrimMinQueryBytes || Limit() == 0) {
    return false;
  }
  const uint64_t rss = SampledRssBytes(/*force_refresh=*/true);
  if (rss == 0 ||
      !ShouldTrimHeapAfterQuery(query_bytes, rss,
                                platform::CurrentProcessAnonRssBytes(),
                                TotalUsed(), Limit(), RssWarnLimit()) ||
      !platform::ReleaseFreeHeapToOs()) {
    return false;
  }
  (void)SampledRssBytes(/*force_refresh=*/true);
  return true;
}

size_t ProcessMemoryBudget::RssHeadroom(bool respect_soft) const noexcept {
  const uint64_t rss = CachedRssBytes();
  const size_t cap = respect_soft ? RssWarnLimit() : RssHardLimit();
  return rss >= cap ? 0 : static_cast<size_t>(cap - rss);
}

void ProcessMemoryBudget::RecordRssObservation(
    uint64_t rss_bytes) const noexcept {
  if (rss_bytes == 0) {
    return;
  }
  UpdateMaxAtomic(peak_rss_bytes_, rss_bytes);
  UpdateMaxAtomic(peak_unaccounted_rss_bytes_,
                  SatSub(rss_bytes, total_used_.load(kAcq)));
}

uint64_t ProcessMemoryBudget::CurrentUnaccountedRssBytes() const noexcept {
  const uint64_t rss = platform::CurrentProcessRssBytes();
  RecordRssObservation(rss);
  return SatSub(rss, total_used_.load(kAcq));
}

void ProcessMemoryBudget::ResetPeaks() noexcept {
  for (size_t i = 0; i < 4; ++i) {
    pool_peak_[i].val.store(pool_used_[i].val.load(kAcq), kRel);
  }
  total_peak_.store(total_used_.load(kAcq), kRel);
  peak_rss_bytes_.store(0, kRel);
  peak_unaccounted_rss_bytes_.store(0, kRel);
}

void ProcessMemoryBudget::RecordOperatorPeakBytes(size_t bytes) noexcept {
  NotifyTelemetry(telemetry_,
                  [bytes](auto& m) { m.RecordOperatorPeakBytes(bytes); });
}
void ProcessMemoryBudget::RecordSpillBytes(size_t bytes,
                                           uint64_t write_ns) noexcept {
  NotifyTelemetry(telemetry_,
                  [&](auto& m) { m.RecordSpillBytes(bytes, write_ns); });
}
void ProcessMemoryBudget::RecordSpillRead(size_t bytes,
                                          uint64_t read_ns) noexcept {
  NotifyTelemetry(telemetry_,
                  [&](auto& m) { m.RecordSpillRead(bytes, read_ns); });
}
void ProcessMemoryBudget::RecordPartitionDepth(uint32_t depth) noexcept {
  NotifyTelemetry(telemetry_,
                  [depth](auto& m) { m.RecordPartitionDepth(depth); });
}
void ProcessMemoryBudget::RecordSkewFallback() noexcept {
  NotifyTelemetry(telemetry_, [](auto& m) { m.RecordSkewFallback(); });
}
void ProcessMemoryBudget::RecordReclaim(size_t bytes) noexcept {
  NotifyTelemetry(telemetry_, [bytes](auto& m) { m.RecordReclaim(bytes); });
}

OocTelemetrySnapshot ProcessMemoryBudget::TelemetrySnapshot() const noexcept {
  return telemetry_.Snapshot();
}

uint64_t ProcessMemoryBudget::SampledRssBytes(
    bool force_refresh) const noexcept {
  if (!check_rss_pressure_.load(kAcq)) {
    return 0;
  }
  static thread_local uint64_t tl_epoch = 0, tl_tick = 0;
  const uint64_t epoch = rss_sample_epoch_.load(kAcq);
  if (tl_epoch != epoch) [[unlikely]] {
    tl_epoch = epoch;
    tl_tick = 0;
  }
  const uint64_t tick = tl_tick++;
  const uint64_t cached = last_rss_bytes_.load(kAcq);
  auto read_ns = [] {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
  };
  int64_t now_ns = 0;
  bool need_refresh = force_refresh || cached == 0 || (tick & 255ULL) == 0;
  if (!need_refresh) {
    now_ns = read_ns();
    need_refresh = (now_ns - last_rss_ns_.load(kRlx)) >= 2'000'000LL;
  }
  if (need_refresh) {
    const bool acquired = !rss_sampling_.exchange(true, kAcqRel);
    if (acquired || force_refresh || cached == 0) {
      last_rss_ns_.store(now_ns == 0 ? read_ns() : now_ns, kRlx);
      if (const uint64_t rss = platform::CurrentProcessRssBytes(); rss > 0) {
        last_rss_bytes_.store(rss, kRel);
        RecordRssObservation(rss);
      }
      if (acquired) {
        rss_sampling_.store(false, kRel);
      }
    }
  }
  return last_rss_bytes_.load(kAcq);
}

size_t ProcessMemoryBudget::Available() const noexcept {
  const size_t l = limit_.load(kAcq);
  if (l == 0) {
    return std::numeric_limits<size_t>::max();
  }
  const size_t avail = SatSub(l, total_used_.load(kAcq));
  return check_rss_pressure_.load(kAcq) ? std::min(avail, RssHeadroom(true))
                                        : avail;
}

bool ProcessMemoryBudget::UnderMemoryPressure() const noexcept {
  return limit_.load(kAcq) != 0 && (total_used_.load(kAcq) >= SoftLimit() ||
                                    (check_rss_pressure_.load(kAcq) &&
                                     SampledRssBytes(false) >= RssWarnLimit()));
}

bool ProcessMemoryBudget::CanReserve(
    MemoryPoolKind pool, size_t bytes,
    MemoryReservePriority priority) const noexcept {
  if (bytes == 0) {
    return true;
  }
  const size_t held_back = HeldBackHighReserve(pool, priority);
  if (const size_t cap = PoolLimitFor(pool); cap > 0) {
    const size_t eff_cap = SatSub(cap, held_back);
    if (eff_cap == 0 || ExceedsBudget(PoolUsed(pool), bytes, eff_cap)) {
      return false;
    }
  }
  if (limit_.load(kAcq) == 0) {
    return true;
  }
  // Within its own unused floor (or kHigh within the unused kHigh reserve), or
  // for reclaimable kNormal kColumnar caches, lendable floors do not count
  // (see ReserveNoFaultImpl).
  const FloorLend lend = CanColumnarBorrowFloors(pool, priority) ||
                                 WithinOwnShare(pool, priority, bytes)
                             ? FloorLend::kAllLendable
                             : FloorLend::kNone;
  if (ExceedsBudget(total_used_.load(kAcq), bytes, SoftLimit(),
                    SatAdd(SumOtherPoolFloors(pool, true, lend), held_back))) {
    return false;
  }
  return !check_rss_pressure_.load(kAcq) || bytes <= RssHeadroom(true);
}

size_t ProcessMemoryBudget::ReserveHeadroom(
    MemoryPoolKind pool, MemoryReservePriority priority) const noexcept {
  return ReserveHeadroomImpl(pool, priority, FloorLend::kNone);
}

size_t ProcessMemoryBudget::ReserveHeadroomImpl(MemoryPoolKind pool,
                                                MemoryReservePriority priority,
                                                FloorLend lend) const noexcept {
  const size_t held_back = HeldBackHighReserve(pool, priority);
  size_t pool_room = std::numeric_limits<size_t>::max();
  if (const size_t cap = PoolLimitFor(pool); cap > 0) {
    pool_room = SatSub(SatSub(cap, held_back), PoolUsed(pool));
  }
  if (limit_.load(kAcq) == 0) {
    return pool_room;
  }
  const size_t rss_room = check_rss_pressure_.load(kAcq)
                              ? RssHeadroom(true)
                              : std::numeric_limits<size_t>::max();
  const FloorLend effective_lend =
      CanColumnarBorrowFloors(pool, priority) ? FloorLend::kAllLendable : lend;
  auto room = [&](FloorLend mode) {
    const size_t prot = SatAdd(SumOtherPoolFloors(pool, true, mode), held_back);
    return std::min(
        {pool_room, rss_room,
         SatSub(SoftLimit(), SatAdd(total_used_.load(kAcq), prot))});
  };
  const size_t plain = room(effective_lend);
  // A reservation within the caller's own unused share may also take what
  // lendable floors would otherwise hold back.
  const size_t own = effective_lend == FloorLend::kAllLendable
                         ? 0
                         : OwnShareUnused(pool, priority);
  return own == 0
             ? plain
             : std::max(plain, std::min(own, room(FloorLend::kAllLendable)));
}

size_t ProcessMemoryBudget::ReclaimableColumnarBytesEstimate() const noexcept {
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  const ReclaimViewPtr view = reclaim_view_.load(kAcq);
#else
  const ReclaimViewPtr view = std::atomic_load_explicit(&reclaim_view_, kAcq);
#endif
  if (!view) {
    return 0;
  }
  size_t hinted = 0;
  for (const ReclaimHookEntry& e : *view) {
    if (e.stage == ReclaimStage::kColumnar && e.used_bytes != nullptr) {
      hinted = SatAdd(hinted, e.used_bytes->load(kRlx));
    }
  }
  // kHigh bytes are JIT code/metadata, never freed by kColumnar hooks.
  return std::min(hinted,
                  SatSub(ColumnarUsed(), columnar_high_prio_used_.load(kAcq)));
}

bool ProcessMemoryBudget::IsQueryRequestTight(size_t bytes) const noexcept {
  if (bytes == 0 || limit_.load(kAcq) == 0) {
    return false;
  }
  if (ExceedsBudget(total_used_.load(kAcq), bytes, SoftLimit(),
                    SumOtherPoolFloors(MemoryPoolKind::kQuery, true))) {
    return true;
  }
  const size_t qcap = PoolLimitFor(MemoryPoolKind::kQuery);
  return qcap > 0 &&
         ExceedsBudget(PoolUsed(MemoryPoolKind::kQuery), bytes, qcap);
}

bool ProcessMemoryBudget::TryReserveNoFault(
    MemoryPoolKind pool, size_t bytes, bool respect_soft_limit,
    MemoryReservePriority priority) noexcept {
  return ReserveNoFaultImpl(pool, bytes, respect_soft_limit, priority,
                            FloorLend::kNone);
}

size_t ProcessMemoryBudget::OwnShareSlot(
    MemoryPoolKind pool, MemoryReservePriority priority) noexcept {
  return IsHighColumnar(pool, priority) ? kHighShareSlot : PoolIdx(pool);
}

size_t ProcessMemoryBudget::OwnShareUnused(
    MemoryPoolKind pool, MemoryReservePriority priority) const noexcept {
  const size_t slot = OwnShareSlot(pool, priority);
  const size_t claimed = share_claims_[slot].val.load(kAcq);
  if (slot == kHighShareSlot) {
    return SatSub(ColumnarHighPriorityReserve(),
                  SatAdd(columnar_high_prio_used_.load(kAcq), claimed));
  }
  return UnusedFloorShare(pool, PoolFloorBytes(pool), claimed);
}

size_t ProcessMemoryBudget::UnusedFloorShare(MemoryPoolKind pool, size_t floor,
                                             size_t claimed) const noexcept {
  const size_t unused = SatSub(floor, SatAdd(PoolUsed(pool), claimed));
  if (pool != MemoryPoolKind::kColumnar) {
    return unused;
  }
  // kNormal kColumnar cannot use the unused kHigh reserve, which overlaps
  // its floor (max): only the floor above it is its own. With
  // pool_used = normal_used + high_used,
  //   floor - pool_used - max(0, R - high_used)
  //     == min(floor - pool_used, floor - R - normal_used),
  // and the right side never reads high_used, so a racing kHigh reserve or
  // release cannot make it over-read (kHigh only raises pool_used).
  return std::min(unused,
                  SatSub(SatSub(floor, ColumnarHighPriorityReserve()),
                         SatAdd(columnar_normal_used_.load(kAcq), claimed)));
}

bool ProcessMemoryBudget::RegisterShareClaim(size_t slot, size_t claim,
                                             size_t* prior) noexcept {
  size_t next = 0;
  if (!TryAddCappedAtomic(share_claims_[slot].val, claim, 0, &next)) {
    return false;
  }
  *prior = next - claim;
  return true;
}

bool ProcessMemoryBudget::WithinOwnShare(MemoryPoolKind pool,
                                         MemoryReservePriority priority,
                                         size_t bytes) const noexcept {
  return bytes > 0 && bytes <= OwnShareUnused(pool, priority);
}

bool ProcessMemoryBudget::RevokeLentFloor(
    MemoryPoolKind pool, size_t bytes, bool respect_soft_limit,
    MemoryReservePriority priority) noexcept {
  const bool oltp =
      pool == MemoryPoolKind::kStorage || pool == MemoryPoolKind::kTx;
  if (!respect_soft_limit || bytes == 0 || tl_in_reclaim_hook ||
      (!oltp && !IsHighColumnar(pool, priority)) || limit_.load(kAcq) == 0 ||
      PoolUsed(MemoryPoolKind::kQuery) == 0 ||
      !WithinOwnShare(pool, priority, bytes)) {
    return false;
  }
  if (const size_t cap = PoolLimitFor(pool);
      cap > 0 && SatAdd(PoolUsed(pool), bytes) > cap) {
    return false;
  }
  // Trimming query credit cannot lower RSS.
  if (check_rss_pressure_.load(kAcq) && bytes > RssHeadroom(true)) {
    return false;
  }
  // Within its own share only the soft limit can refuse it: take the deficit
  // back from unused grant credit, MB-1 Phase 0 only, down to 0 bytes per
  // grant (revoke_lent_floor). Never spills, never evicts a cache.
  const size_t need =
      SatSub(SatAdd(SatAdd(total_used_.load(kAcq), bytes),
                    SumOtherPoolFloors(pool, true, FloorLend::kAllLendable)),
             SoftLimit());
  if (need == 0) {
    return false;
  }
  const ReclaimCallContext prev_ctx = tl_reclaim_ctx;
  UnwindGuard restore_ctx([prev_ctx] { tl_reclaim_ctx = prev_ctx; });
  tl_reclaim_ctx.revoke_lent_floor = true;
  (void)InvokeReclaimStage(ReclaimStage::kSpillableQuery, need, nullptr,
                           SpillReclaimMode::kTrimOnly);
  return ReserveNoFaultImpl(pool, bytes, true, priority, FloorLend::kNone);
}

bool ProcessMemoryBudget::TryReserveGrantBytes(size_t bytes,
                                               bool reclaim_columnar) noexcept {
  return reclaim_columnar
             ? ReserveReclaiming(MemoryPoolKind::kQuery, bytes,
                                 MemoryReservePriority::kNormal,
                                 /*columnar_only=*/true, FloorLend::kOltp)
             : ReserveNoFaultImpl(MemoryPoolKind::kQuery, bytes, true,
                                  MemoryReservePriority::kNormal,
                                  FloorLend::kOltp);
}

bool ProcessMemoryBudget::TryReserveGrantBytesWithReclaim(size_t bytes,
                                                          Status* status_out) {
  return TryReserveWithReclaimImpl(MemoryPoolKind::kQuery, bytes, status_out,
                                   MemoryReservePriority::kNormal,
                                   FloorLend::kOltp);
}

size_t ProcessMemoryBudget::GrantReserveHeadroom() const noexcept {
  return ReserveHeadroomImpl(MemoryPoolKind::kQuery,
                             MemoryReservePriority::kNormal, FloorLend::kOltp);
}

bool ProcessMemoryBudget::ReserveNoFaultImpl(MemoryPoolKind pool, size_t bytes,
                                             bool respect_soft_limit,
                                             MemoryReservePriority priority,
                                             FloorLend lend) noexcept {
  if (bytes == 0) {
    return true;
  }
  const FloorLend effective_lend =
      CanColumnarBorrowFloors(pool, priority) ? FloorLend::kAllLendable : lend;
  if (!respect_soft_limit || effective_lend != FloorLend::kNone ||
      limit_.load(kAcq) == 0) {
    return ReserveNoFaultBody(pool, bytes, respect_soft_limit, priority,
                              effective_lend);
  }
  // Requests no reservation could satisfy never register a claim.
  if (bytes > SoftLimit()) {
    return false;
  }
  if (const size_t cap = PoolLimitFor(pool);
      cap > 0 && bytes > SatSub(cap, HeldBackHighReserve(pool, priority))) {
    return false;
  }
  const bool high = IsHighColumnar(pool, priority);
  const size_t slot = OwnShareSlot(pool, priority);
  const size_t share =
      high ? ColumnarHighPriorityReserve() : PoolFloorBytes(pool);
  // kHigh also uses the kColumnar floor it shares with kNormal.
  const size_t col_slot = PoolIdx(MemoryPoolKind::kColumnar);
  const size_t col_floor = high ? PoolFloorBytes(MemoryPoolKind::kColumnar) : 0;
  if (share == 0 && col_floor == 0) {
    return ReserveNoFaultBody(pool, bytes, true, priority, FloorLend::kNone);
  }
  // Every reservation against an own share (pool floor, or kHigh reserve)
  // registers in flight (clamped to the share) first, then reads the usage:
  // a finished one publishes its usage before deregistering, so racers see
  // each other in one or both. One within the unused share keeps total_used
  // plus the unused floors unchanged, so the floors lent to grants need not
  // be held back from it (they come back through RevokeLentFloor and
  // kSpillableQuery). One beyond it holds back the other in-flight claims.
  const size_t claim = std::min(bytes, share);
  const size_t col_claim = std::min(bytes, col_floor);
  size_t prior = 0;
  size_t col_prior = 0;
  if (claim > 0 && !RegisterShareClaim(slot, claim, &prior)) {
    return false;
  }
  if (col_claim > 0 && !RegisterShareClaim(col_slot, col_claim, &col_prior)) {
    (void)SubSaturatingAtomic(share_claims_[slot].val, claim);
    return false;
  }
  bool within = false;
  if (share > 0) {
    within = high ? bytes <= SatSub(share,
                                    SatAdd(columnar_high_prio_used_.load(kAcq),
                                           prior))
                  : bytes <= UnusedFloorShare(pool, share, prior);
  }
  const size_t extra =
      within ? 0
             : SatAdd(std::min(prior, share), std::min(col_prior, col_floor));
  const bool ok = ReserveNoFaultBody(
      pool, bytes, true, priority,
      within ? FloorLend::kAllLendable : FloorLend::kNone, extra);
  // After the body published the pool (and kHigh) usage.
  (void)SubSaturatingAtomic(share_claims_[slot].val, claim);
  (void)SubSaturatingAtomic(share_claims_[col_slot].val, col_claim);
  return ok;
}

bool ProcessMemoryBudget::ReserveNoFaultBody(MemoryPoolKind pool, size_t bytes,
                                             bool respect_soft_limit,
                                             MemoryReservePriority priority,
                                             FloorLend lend,
                                             size_t extra_prot) noexcept {
  const size_t l = limit_.load(kAcq);
  if (l > 0 && check_rss_pressure_.load(kAcq)) {
    const size_t rss_cap = respect_soft_limit ? RssWarnLimit() : RssHardLimit();
    const uint64_t rss = SampledRssBytes(bytes >= (size_t{16} << 20));
    if (rss >= rss_cap || bytes > (rss_cap - static_cast<size_t>(rss))) {
      return false;
    }
  }
  const size_t cap = l == 0 ? 0 : (respect_soft_limit ? SoftLimit() : l);
  size_t cur_total = total_used_.load(kAcq);
  while (true) {
    const size_t prot =
        respect_soft_limit && cap > 0
            ? SatAdd(SatAdd(SumOtherPoolFloors(pool, true, lend),
                            HeldBackHighReserve(pool, priority)),
                     extra_prot)
            : 0;
    if (ExceedsBudget(cur_total, bytes, cap, prot)) {
      return false;
    }
    if (total_used_.compare_exchange_weak(cur_total, cur_total + bytes, kAcqRel,
                                          kAcq)) {
      break;
    }
  }
  if (const size_t p_cap = PoolLimitFor(pool); p_cap > 0) {
    // kNormal kColumnar stops short of the unused kHigh reserve. Load the
    // pool before the reserve (as cur_total before prot above): a kHigh
    // release drops its reserve usage before its pool bytes, so a pool value
    // that already reflects the release comes with the refilled reserve.
    std::atomic<size_t>& used = pool_used_[PoolIdx(pool)].val;
    size_t cur_pool = used.load(kAcq);
    while (true) {
      const size_t eff_cap = SatSub(p_cap, HeldBackHighReserve(pool, priority));
      if (eff_cap == 0 || ExceedsBudget(cur_pool, bytes, eff_cap)) {
        total_used_.fetch_sub(bytes, kAcqRel);
        return false;
      }
      if (used.compare_exchange_weak(cur_pool, cur_pool + bytes, kAcqRel,
                                     kAcq)) {
        break;
      }
    }
    UpdateMaxAtomic(pool_peak_[PoolIdx(pool)].val, cur_pool + bytes);
    UpdateMaxAtomic(total_peak_, cur_total + bytes);
  } else {
    AddPoolBytesAndTrackPeak(pool, bytes, cur_total + bytes);
  }
  // Publish kHigh usage only after the pool bytes: until then concurrent
  // kNormal callers still see the reserve as unused, the conservative side.
  // kNormal kColumnar usage is published before the share claim is dropped.
  PublishColumnarPriorityUsage(pool, priority, bytes);
  return true;
}

void ProcessMemoryBudget::PublishColumnarPriorityUsage(
    MemoryPoolKind pool, MemoryReservePriority priority,
    size_t bytes) noexcept {
  if (pool != MemoryPoolKind::kColumnar) {
    return;
  }
  (IsHighColumnar(pool, priority) ? columnar_high_prio_used_
                                  : columnar_normal_used_)
      .fetch_add(bytes, kAcqRel);
}

bool ProcessMemoryBudget::TryReserve(MemoryPoolKind pool, size_t bytes,
                                     bool respect_soft_limit,
                                     MemoryReservePriority priority) noexcept {
  return (bytes == 0 || !ConsumeInjectedMemoryFailure()) &&
         TryReserveNoFault(pool, bytes, respect_soft_limit, priority);
}

void ProcessMemoryBudget::AddPoolBytesAndTrackPeak(MemoryPoolKind pool,
                                                   size_t bytes,
                                                   size_t next_total) noexcept {
  const size_t idx = PoolIdx(pool);
  const size_t next_pool =
      pool_used_[idx].val.fetch_add(bytes, kAcqRel) + bytes;
  UpdateMaxAtomic(pool_peak_[idx].val, next_pool);
  UpdateMaxAtomic(total_peak_, next_total);
}

ProcessMemoryBudget::ReclaimCallContext
ProcessMemoryBudget::CurrentReclaimContext() noexcept {
  return tl_reclaim_ctx;
}

uint64_t ProcessMemoryBudget::RegisterReclaimHook(
    ReclaimStage stage, ReclaimCallback cb, ReclaimRecency recency,
    std::shared_ptr<const std::atomic<size_t>> used_bytes) {
  std::scoped_lock lk(hooks_mu_);
  const uint64_t id = next_hook_id_++;
  reclaim_hooks_.push_back(
      {id, stage, std::move(cb), std::move(recency), std::move(used_bytes)});
  try {
    PublishReclaimHookView();
  } catch (...) {
    reclaim_hooks_.pop_back();
    throw;
  }
  // Publish after StoreReclaimView(kRel) so any borrower observing count > 0
  // guarantees subsequent reclaimers see this hook in reclaim_view_.
  UpdateColumnarReclaimHookCountLocked();
  return id;
}

void ProcessMemoryBudget::UnregisterReclaimHook(uint64_t hook_id) {
  std::scoped_lock lk(hooks_mu_);
  if (EraseEntryByIdLocked(reclaim_hooks_, hook_id) > 0) {
    // Decrement before dropping the hook from reclaim_view_ so new
    // reservations stop borrowing first.
    UpdateColumnarReclaimHookCountLocked();
    try {
      PublishReclaimHookView();
    } catch (...) {
      // Must remain noexcept during OOM unwind (~QueryMemoryGrant /
      // ~ScopedReclaimHook); drop the stale snapshot and fall back to
      // locked inspection via reclaim_view_dirty_.
      StoreReclaimView(nullptr);
      reclaim_view_dirty_.store(true, kRel);
    }
  }
}

void ProcessMemoryBudget::UpdateColumnarReclaimHookCountLocked() noexcept {
  size_t count = 0;
  for (const ReclaimHookEntry& e : reclaim_hooks_) {
    if (e.stage == ReclaimStage::kColumnar && e.cb) {
      ++count;
    }
  }
  columnar_reclaim_hook_count_.store(count, kRel);
}

void ProcessMemoryBudget::StoreReclaimView(ReclaimViewPtr ptr) noexcept {
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  reclaim_view_.store(std::move(ptr), kRel);
#else
  std::atomic_store_explicit(&reclaim_view_, std::move(ptr), kRel);
#endif
}

void ProcessMemoryBudget::PublishReclaimHookView() {
  if (reclaim_hooks_.empty()) {
    StoreReclaimView(nullptr);
    reclaim_view_dirty_.store(false, kRel);
    return;
  }
  auto snapshot = std::make_shared<std::vector<ReclaimHookEntry>>();
  snapshot->reserve(reclaim_hooks_.size());
  for (const ReclaimHookEntry& e : reclaim_hooks_) {
    if (e.cb) {
      snapshot->push_back(e);
    }
  }
  StoreReclaimView(std::move(snapshot));
  reclaim_view_dirty_.store(false, kRel);
}

uint64_t ProcessMemoryBudget::RegisterReleaseListener(
    ReleaseNotifyCallback cb, bool only_when_waiters_active) {
  std::scoped_lock lk(hooks_mu_);
  const uint64_t id = next_hook_id_++;
  release_listeners_.push_back({id, std::move(cb), only_when_waiters_active});
  PublishReleaseListenerView();
  return id;
}

void ProcessMemoryBudget::UnregisterReleaseListener(uint64_t listener_id) {
  // Publish under the same lock as the mutation. Building a snapshot reads
  // the live vector and publication must follow mutation order.
  std::scoped_lock lk(hooks_mu_);
  if (EraseEntryByIdLocked(release_listeners_, listener_id) > 0) {
    PublishReleaseListenerView();
  }
}

void ProcessMemoryBudget::PublishReleaseListenerView() {
  auto snapshot = std::make_shared<std::vector<ReleaseListenerEntry>>();
  snapshot->reserve(release_listeners_.size());
  size_t unconditional = 0;
  for (const ReleaseListenerEntry& e : release_listeners_) {
    if (e.cb) {
      unconditional += e.only_when_waiters_active ? 0 : 1;
      snapshot->push_back(e);
    }
  }
  const size_t count = snapshot->size();
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  release_view_.store(std::move(snapshot), kRel);
#else
  std::atomic_store_explicit(&release_view_,
                             ReleaseViewPtr(std::move(snapshot)), kRel);
#endif
  release_listener_count_.store(count, kRel);
  unconditional_release_listener_count_.store(unconditional, kRel);
}

size_t ProcessMemoryBudget::InvokeReclaimStageUnlocked(
    ReclaimStage stage, size_t target_bytes, bool* hooks_ran,
    SpillReclaimMode spill_mode) noexcept {
  if (hooks_ran != nullptr) {
    *hooks_ran = false;
  }
  if (target_bytes == 0) {
    return 0;
  }
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  ReclaimViewPtr view = reclaim_view_.load(kAcq);
#else
  ReclaimViewPtr view = std::atomic_load_explicit(&reclaim_view_, kAcq);
#endif
  if (!view) {
    if (!reclaim_view_dirty_.load(kAcq)) {
      return 0;
    }
    try {
      std::unique_lock<std::mutex> lk(hooks_mu_, std::try_to_lock);
      if (!lk.owns_lock() || reclaim_hooks_.empty()) {
        return 0;
      }
      auto fallback = std::make_shared<std::vector<ReclaimHookEntry>>();
      fallback->reserve(reclaim_hooks_.size());
      for (const ReclaimHookEntry& e : reclaim_hooks_) {
        if (e.cb) {
          fallback->push_back(e);
        }
      }
      view = std::move(fallback);
    } catch (...) {
      return 0;
    }
  }
  if (view->empty()) {
    return 0;
  }
  std::vector<std::pair<uint64_t, size_t>> ordered;
  try {
    ordered.reserve(view->size());
    for (size_t i = 0; i < view->size(); ++i) {
      const ReclaimHookEntry& e = (*view)[i];
      if (e.stage == stage && e.cb) {
        // Snapshot recency before sorting so concurrent updates cannot break
        // strict weak ordering (B2).
        ordered.emplace_back(e.recency ? e.recency->load(kRlx) : 0, i);
      }
    }
    std::stable_sort(
        ordered.begin(), ordered.end(),
        [](const auto& a, const auto& b) { return a.first < b.first; });
  } catch (...) {
    // T1844: staging/sorting under OOM pressure must remain noexcept.
    static std::atomic<uint64_t> suppressed_reclaim_staging{0};
    suppressed_reclaim_staging.fetch_add(1, kRlx);
    return 0;
  }
  if (ordered.empty()) {
    return 0;
  }
  if (hooks_ran != nullptr) {
    *hooks_ran = true;
  }
  auto invoke_cb = [](const ReclaimCallback& cb, size_t req) noexcept {
    try {
      return cb(req);
    } catch (...) {
      static std::atomic<uint64_t> suppressed_reclaim_throws{0};
      suppressed_reclaim_throws.fetch_add(1, kRlx);
      return size_t{0};
    }
  };
  if (stage != ReclaimStage::kSpillableQuery) {
    size_t reclaimed_stage = 0;
    for (const auto& [rec, idx] : ordered) {
      (void)rec;
      if (reclaimed_stage >= target_bytes) {
        break;
      }
      reclaimed_stage =
          SatAdd(reclaimed_stage,
                 invoke_cb((*view)[idx].cb, target_bytes - reclaimed_stage));
    }
    // Cache stages that returned kColumnar bytes. Under RSS pressure,
    // TryReserveWithReclaim bumps the epoch when untracked resident pages
    // actually drop even if hooks report 0.
    if (stage != ReclaimStage::kCleanStorage && reclaimed_stage > 0) {
      columnar_reclaim_or_release_epoch_.fetch_add(1, kRel);
    }
    return reclaimed_stage;
  }
  const ReclaimCallContext prev_ctx = tl_reclaim_ctx;
  UnwindGuard restore_ctx([prev_ctx] { tl_reclaim_ctx = prev_ctx; });
  if (tl_reclaim_ctx.epoch == 0) {
    tl_reclaim_ctx.epoch = reclaim_epoch_.fetch_add(1, kAcqRel) + 1;
    tl_reclaim_ctx.from_pressure = UnderMemoryPressure();
    tl_reclaim_ctx.from_waiter = ActiveReleaseWaiters() > 0;
  }
  // Phase 0 (MB-1): synchronously trim unused grant credit without setting
  // SpillRequested(). If idle credit satisfies the request, no grant spills.
  // Skipped on pure RSS pressure (kSpillOnly) because trimming unused credit
  // cannot release resident pages.
  size_t reclaimed_stage = 0;
  if (spill_mode != SpillReclaimMode::kSpillOnly) {
    tl_reclaim_ctx.phase = ReclaimPhase::kTrimUnused;
    for (const auto& [rec, idx] : ordered) {
      (void)rec;
      if (reclaimed_stage >= target_bytes) {
        return reclaimed_stage;
      }
      reclaimed_stage =
          SatAdd(reclaimed_stage,
                 invoke_cb((*view)[idx].cb, target_bytes - reclaimed_stage));
    }
    if (reclaimed_stage >= target_bytes ||
        spill_mode == SpillReclaimMode::kTrimOnly) {
      return reclaimed_stage;
    }
  }
  // Phase 1 (MB-2): split only the remaining deficit across active grants in
  // proportion to their resident used bytes.
  const size_t remaining = target_bytes - reclaimed_stage;
  size_t total_used_weight = 0;
  for (const auto& [rec, idx] : ordered) {
    (void)rec;
    if ((*view)[idx].used_bytes != nullptr) {
      total_used_weight =
          SatAdd(total_used_weight, (*view)[idx].used_bytes->load(kRlx));
    }
  }
  // Re-sample pressure after the cache stages and Phase 0 trimming so
  // a small release dipping below SoftLimit() does not tag a still-tight
  // request with stale from_pressure=true that immediately self-clears.
  tl_reclaim_ctx.from_pressure = UnderMemoryPressure();
  tl_reclaim_ctx.from_waiter = ActiveReleaseWaiters() > 0;
  tl_reclaim_ctx.phase = ReclaimPhase::kRequestSpill;
  for (const auto& [rec, idx] : ordered) {
    (void)rec;
    const ReclaimHookEntry& e = (*view)[idx];
    if (e.used_bytes == nullptr) {
      reclaimed_stage = SatAdd(reclaimed_stage, invoke_cb(e.cb, remaining));
      continue;
    }
    const size_t w = e.used_bytes->load(kRlx);
    if (w == 0 || total_used_weight == 0) {
      continue;
    }
#ifdef __SIZEOF_INT128__
    const size_t share =
        w >= total_used_weight
            ? remaining
            : static_cast<size_t>(std::max<unsigned __int128>(
                  1, (static_cast<unsigned __int128>(remaining) * w) /
                         total_used_weight));
#else
    size_t share = remaining;
    if (w < total_used_weight) {
      const size_t q = remaining / total_used_weight;
      const size_t r = remaining % total_used_weight;
      const size_t frac = static_cast<size_t>(std::min<double>(
          static_cast<double>(remaining - q * w),
          static_cast<double>(r) * (static_cast<double>(w) /
                                    static_cast<double>(total_used_weight))));
      share = std::max<size_t>(1, q * w + frac);
    }
#endif
    (void)invoke_cb(e.cb, share);
  }
  return reclaimed_stage;
}

size_t ProcessMemoryBudget::InvokeReclaimStage(
    ReclaimStage stage, size_t target_bytes, bool* hooks_ran,
    SpillReclaimMode spill_mode) noexcept {
  if (hooks_ran != nullptr) {
    *hooks_ran = false;
  }
  return target_bytes == 0
             ? 0
             : RunReclaimHookScope(
                   [&] {
                     return InvokeReclaimStageUnlocked(stage, target_bytes,
                                                       hooks_ran, spill_mode);
                   },
                   *this);
}

void ProcessMemoryBudget::NotifyReleaseListeners() {
  if ((unconditional_release_listener_count_.load(kAcq) == 0 &&
       active_waiters_.load(kSeq) == 0) ||
      release_listener_count_.load(kAcq) == 0) {
    return;
  }
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  const auto view = release_view_.load(kAcq);
#else
  const auto view = std::atomic_load_explicit(&release_view_, kAcq);
#endif
  if (!view) {
    return;
  }
  for (const ReleaseListenerEntry& e : *view) {
    if (e.only_when_waiters_active && active_waiters_.load(kAcq) == 0) {
      continue;
    }
    try {
      e.cb();
    } catch (...) {
      static std::atomic<uint64_t> suppressed_listener_throws{0};
      suppressed_listener_throws.fetch_add(1, kRlx);
    }
  }
}

bool ProcessMemoryBudget::TryReserveWithReclaim(
    MemoryPoolKind pool, size_t bytes, Status* status_out,
    MemoryReservePriority priority) {
  return TryReserveWithReclaimImpl(pool, bytes, status_out, priority,
                                   FloorLend::kNone);
}

bool ProcessMemoryBudget::TryReserveWithReclaimImpl(
    MemoryPoolKind pool, size_t bytes, Status* status_out,
    MemoryReservePriority priority, FloorLend lend) {
  const bool high = IsHighColumnar(pool, priority);
  auto fail = [&] {
    if (status_out != nullptr) {
      *status_out = StatusError(
          StatusCode::kMemoryLimitExceeded,
          "memory limit exceeded reserving " + std::to_string(bytes) +
              " bytes from pool '" + std::string(MemoryPoolName(pool)) + "' (" +
              (high ? "priority=high, " : "") + "pool_max=" +
              std::to_string(lend == FloorLend::kOltp
                                 ? GrantPoolMaxBytes()
                                 : EffectivePoolMaxBytes(pool)) +
              ", total_soft_limit=" + std::to_string(SoftLimit()) + ")");
    }
    return false;
  };
  if (bytes > 0 && ConsumeInjectedMemoryFailure()) {
    return fail();
  }
  return ReserveReclaiming(pool, bytes, priority, /*columnar_only=*/false,
                           lend) ||
         fail();
}

bool ProcessMemoryBudget::TryReserveReclaimingColumnar(
    MemoryPoolKind pool, size_t bytes,
    MemoryReservePriority priority) noexcept {
  return ReserveReclaiming(pool, bytes, priority, /*columnar_only=*/true,
                           FloorLend::kNone);
}

bool ProcessMemoryBudget::ReserveReclaiming(MemoryPoolKind pool, size_t bytes,
                                            MemoryReservePriority priority,
                                            bool columnar_only,
                                            FloorLend lend) noexcept {
  const bool high = IsHighColumnar(pool, priority);
  auto reserve = [&] {
    return ReserveNoFaultImpl(pool, bytes, true, priority, lend);
  };
  if (reserve()) {
    return true;
  }
  if (tl_in_reclaim_hook) {
    return false;
  }
  // A floor lent to grants comes back from their unused credit before any
  // cache is evicted (no-op for other pools or outside the floor).
  if (!columnar_only && RevokeLentFloor(pool, bytes, true, priority)) {
    return true;
  }
  const bool normal_columnar = pool == MemoryPoolKind::kColumnar && !high;
  const bool rss_checked = Limit() > 0 && check_rss_pressure_.load(kAcq);
  const size_t rss_warn = RssWarnLimit();
  // RSS over the warn line by this much blocks the request (0 when clear).
  auto rss_deficit = [&](uint64_t rss) -> size_t {
    const auto r = static_cast<size_t>(
        std::min<uint64_t>(rss, std::numeric_limits<size_t>::max()));
    return r >= rss_warn ? SatAdd(r - rss_warn, bytes)
                         : SatSub(bytes, rss_warn - r);
  };
  const bool from_rss =
      rss_checked && rss_deficit(SampledRssBytes(/*force_refresh=*/true)) > 0;
  const ReclaimCallContext prev_ctx = tl_reclaim_ctx;
  UnwindGuard restore_ctx([prev_ctx] { tl_reclaim_ctx = prev_ctx; });
  tl_reclaim_ctx = {
      .epoch = reclaim_epoch_.fetch_add(1, kAcqRel) + 1,
      .phase = ReclaimPhase::kRequestSpill,
      .from_pressure = UnderMemoryPressure(),
      .from_waiter = ActiveReleaseWaiters() > 0,
      .from_rss_pressure = from_rss,
      .request_bytes = bytes,
  };
  // Runs one stage and retries. Under RSS pressure a stage with hooks may
  // have dropped untracked pages (MADV_DONTNEED reports 0 tracked bytes), so
  // re-sample RSS before retrying. Purge the retained heap only when the
  // stage freed something: ReleaseFreeHeapToOs() is rate limited, and an
  // empty purge would starve the stage that actually frees heap.
  auto run_stage = [&](ReclaimStage stage, size_t target, bool stage_from_rss,
                       SpillReclaimMode spill_mode = SpillReclaimMode::kBoth) {
    bool hooks_ran = false;
    const size_t before_total = total_used_.load(kAcq);
    const uint64_t rss_before =
        (stage_from_rss && stage == ReclaimStage::kColumnar)
            ? SampledRssBytes(/*force_refresh=*/true)
            : 0;
    const size_t freed =
        InvokeReclaimStage(stage, target, &hooks_ran, spill_mode);
    if (!stage_from_rss || !hooks_ran) {
      return reserve();
    }
    const uint64_t rss_after = SampledRssBytes(/*force_refresh=*/true);
    // Avoid thrashing kColumnar retry epochs under un-reclaimable RSS
    // pressure: bump on a zero-byte pass only when RSS actually fell.
    if (stage == ReclaimStage::kColumnar && freed == 0 &&
        rss_after < rss_before) {
      columnar_reclaim_or_release_epoch_.fetch_add(1, kRel);
    }
    if (reserve()) {
      return true;
    }
    if ((freed == 0 && total_used_.load(kAcq) >= before_total) ||
        !platform::ReleaseFreeHeapToOs()) {
      return false;
    }
    (void)SampledRssBytes(/*force_refresh=*/true);
    return reserve();
  };
  const size_t cap = PoolLimitFor(pool);
  auto pool_need = [&]() -> size_t {
    if (cap == 0) {
      return 0;
    }
    const size_t eff_cap = SatSub(cap, HeldBackHighReserve(pool, priority));
    const size_t pu = PoolUsed(pool);
    return pu > eff_cap ? SatAdd(pu - eff_cap, bytes)
                        : SatSub(bytes, eff_cap - pu);
  };
  // Pool-cap deficit: only stages whose hooks can return bytes of this pool.
  // kCodegen is the last resort of kHigh kColumnar requests alone. A
  // columnar-only caller stops after kColumnar, and never evicts table
  // caches for another pool's cap, which they cannot raise.
  if (size_t p_need = pool_need(); p_need > 0) {
    std::array<ReclaimStage, 3> stages{};
    size_t n = 0;
    if (pool == MemoryPoolKind::kStorage) {
      if (!columnar_only) {
        stages[n++] = ReclaimStage::kCleanStorage;
      }
    } else if (pool == MemoryPoolKind::kColumnar) {
      stages[n++] = ReclaimStage::kColumnar;
      if (!columnar_only) {
        stages[n++] = ReclaimStage::kQueryMetadataCache;
        if (high) {
          stages[n++] = ReclaimStage::kCodegen;
        }
      }
    }
    for (size_t i = 0; i < n && p_need > 0; ++i) {
      const bool stage_from_rss = from_rss && rss_deficit(CachedRssBytes()) > 0;
      tl_reclaim_ctx.from_rss_pressure = stage_from_rss;
      tl_reclaim_ctx.request_bytes = p_need;
      if (run_stage(stages[i], p_need, stage_from_rss)) {
        return true;
      }
      p_need = pool_need();
    }
    if (p_need > 0) {
      return false;
    }
  }
  const size_t soft = SoftLimit();
  const size_t u = total_used_.load(kAcq);
  const FloorLend effective_lend = CanColumnarBorrowFloors(pool, priority) ||
                                           WithinOwnShare(pool, priority, bytes)
                                       ? FloorLend::kAllLendable
                                       : lend;
  const size_t prot = SatAdd(SumOtherPoolFloors(pool, true, effective_lend),
                             HeldBackHighReserve(pool, priority));
  const bool soft_exceeded = soft > 0 && ExceedsBudget(u, bytes, soft, prot);
  // Keep tracked soft-limit deficit separate from live RSS deficit so a
  // zero-byte RSS drop does not leave a stale RSS overshoot in later stages.
  const size_t tracked_target =
      soft_exceeded
          ? SatAdd(SatAdd(SatSub(u, soft), SatSub(prot, SatSub(soft, u))),
                   bytes)
          : 0;
  // kNormal kColumnar (table caches) never evicts compiled code or spills
  // queries. Others drain every cache before kCodegen, and kCodegen before
  // kSpillableQuery. Under pure RSS pressure (no remaining tracked deficit),
  // kSpillableQuery skips Phase 0 (kTrimUnused, which cannot lower RSS) and
  // runs Phase 1 (kRequestSpill) so active operators can shed resident pages.
  // A columnar-only caller runs kColumnar alone.
  std::array<ReclaimStage, 5> stages{};
  size_t n = 0;
  stages[n++] = ReclaimStage::kColumnar;
  if (!columnar_only) {
    stages[n++] = ReclaimStage::kQueryMetadataCache;
    stages[n++] = ReclaimStage::kCleanStorage;
  }
  if (!normal_columnar && !columnar_only) {
    stages[n++] = ReclaimStage::kCodegen;
    stages[n++] = ReclaimStage::kSpillableQuery;
  }
  for (size_t i = 0; i < n; ++i) {
    const size_t live_tracked_need =
        soft_exceeded
            ? SatSub(tracked_target, SatSub(u, total_used_.load(kAcq)))
            : 0;
    const size_t live_rss_need = from_rss ? rss_deficit(CachedRssBytes()) : 0;
    size_t stage_target = std::max(live_tracked_need, live_rss_need);
    if (stage_target == 0) {
      break;
    }
    const bool stage_from_rss = live_rss_need > 0;
    // Do not evict kStorage below its configured floor solely for a kNormal
    // kColumnar tracked-budget request: kColumnar may borrow genuinely unused
    // floor headroom, not push an active pool below its floor.
    if (stages[i] == ReclaimStage::kCleanStorage && normal_columnar &&
        !stage_from_rss) {
      if (const size_t storage_floor = PoolFloorBytes(MemoryPoolKind::kStorage);
          storage_floor > 0) {
        stage_target =
            std::min(stage_target,
                     SatSub(PoolUsed(MemoryPoolKind::kStorage), storage_floor));
        if (stage_target == 0) {
          continue;
        }
      }
    }
    const SpillReclaimMode spill_mode =
        stages[i] == ReclaimStage::kSpillableQuery && stage_from_rss &&
                live_tracked_need == 0
            ? SpillReclaimMode::kSpillOnly
            : SpillReclaimMode::kBoth;
    tl_reclaim_ctx.from_rss_pressure = stage_from_rss;
    tl_reclaim_ctx.request_bytes = stage_target;
    if (run_stage(stages[i], stage_target, stage_from_rss, spill_mode)) {
      return true;
    }
  }
  if (reserve()) {
    return true;
  }
  // A columnar-only caller (e.g. QueryMemoryGrant::TryGrow) may retry often;
  // run_stage already purged the heap when its stage freed something.
  if (columnar_only) {
    return false;
  }
  if (check_rss_pressure_.load(kAcq) && platform::ReleaseFreeHeapToOs()) {
    (void)SampledRssBytes(true);
  }
  return reserve();
}

bool ProcessMemoryBudget::ReserveEmergency(MemoryPoolKind pool,
                                           size_t bytes) noexcept {
  if (bytes == 0) {
    return true;
  }
  if (!TryAddCappedAtomic(emergency_used_, bytes,
                          emergency_limit_.load(kAcq))) {
    return false;
  }
  size_t next_total = 0;
  if (!TryAddCappedAtomic(total_used_, bytes, 0, &next_total)) {
    emergency_used_.fetch_sub(bytes, kAcqRel);
    return false;
  }
  AddPoolBytesAndTrackPeak(pool, bytes, next_total);
  PublishColumnarPriorityUsage(pool, MemoryReservePriority::kNormal, bytes);
  return true;
}

void ProcessMemoryBudget::ReleaseEmergency(MemoryPoolKind pool,
                                           size_t bytes) noexcept {
  Release(pool, SubSaturatingAtomic(emergency_used_, bytes));
}

void ProcessMemoryBudget::ReserveForced(
    MemoryPoolKind pool, size_t bytes,
    MemoryReservePriority priority) noexcept {
  if (bytes > 0) {
    AddPoolBytesAndTrackPeak(pool, bytes,
                             total_used_.fetch_add(bytes, kAcqRel) + bytes);
    PublishColumnarPriorityUsage(pool, priority, bytes);
  }
}

size_t ProcessMemoryBudget::ThreadColumnarReleasedBytes() noexcept {
  return g_thread_columnar_released_bytes;
}

void ProcessMemoryBudget::Release(MemoryPoolKind pool, size_t bytes,
                                  MemoryReservePriority priority) noexcept {
  if (bytes == 0) {
    return;
  }
  // Drop kHigh usage before the pool bytes (see TryReserveNoFault): the
  // window over-protects the reserve instead of handing it to kNormal.
  if (IsHighColumnar(pool, priority)) {
    (void)SubSaturatingAtomic(columnar_high_prio_used_, bytes);
  } else if (pool == MemoryPoolKind::kColumnar) {
    (void)SubSaturatingAtomic(columnar_normal_used_, bytes);
  }
  if (const size_t released =
          SubSaturatingAtomic(pool_used_[PoolIdx(pool)].val, bytes);
      released > 0) {
    (void)SubSaturatingAtomic(total_used_, released, kSeq);
    if (pool == MemoryPoolKind::kColumnar) {
      columnar_reclaim_or_release_epoch_.fetch_add(1, kRel);
      if (this == &Global()) {
        g_thread_columnar_released_bytes += released;
      }
    }
  }
  NotifyReleaseListeners();
}

void ProcessMemoryBudget::SetPoolFloorsForTest(size_t storage_floor,
                                               size_t columnar_floor,
                                               size_t query_floor,
                                               size_t tx_floor) noexcept {
  const std::array<size_t, 4> req = {storage_floor, columnar_floor, query_floor,
                                     tx_floor};
  for (size_t i = 0; i < 4; ++i) {
    const size_t cap = i < pool_cap_.size() ? pool_cap_[i].load(kAcq) : 0;
    pool_floor_[i].store(cap > 0 ? std::min(req[i], cap) : req[i], kRel);
  }
  if (!columnar_high_prio_reserve_explicit_.load(kAcq)) {
    columnar_high_prio_reserve_.store(
        AutoHighPriorityReserve(pool_cap_[0].load(kAcq),
                                pool_cap_[1].load(kAcq)),
        kRel);
  }
}

size_t ProcessMemoryBudget::AutoHighPriorityReserve(
    size_t storage_cap, size_t columnar_cap) const noexcept {
  const size_t lim = limit_.load(kAcq);
  const size_t fl0 = pool_floor_[0].load(kAcq);
  const size_t storage_floor =
      storage_cap > 0 ? std::min(fl0, storage_cap) : fl0;
  return DefaultHighPriorityReserve(
      columnar_cap, lim == 0 ? 0 : ComputeSoftLimit(lim),
      SatAdd(SatAdd(storage_floor, pool_floor_[2].load(kAcq)),
             pool_floor_[3].load(kAcq)));
}

void ProcessMemoryBudget::SetColumnarHighPriorityReserveForTest(
    size_t bytes) noexcept {
  columnar_high_prio_reserve_explicit_.store(true, kRel);
  const size_t cap = pool_cap_[1].load(kAcq);
  columnar_high_prio_reserve_.store(cap > 0 ? std::min(bytes, cap) : bytes,
                                    kRel);
}

void ProcessMemoryBudget::
    ResetColumnarHighPriorityReserveToAutoForTest() noexcept {
  const size_t reserve =
      AutoHighPriorityReserve(pool_cap_[0].load(kAcq), pool_cap_[1].load(kAcq));
  columnar_high_prio_reserve_.store(reserve, kRel);
  columnar_high_prio_reserve_explicit_.store(false, kRel);
}

void ProcessMemoryBudget::ResetForTest(size_t limit_bytes,
                                       size_t storage_limit_bytes,
                                       size_t columnar_limit_bytes,
                                       bool check_rss_pressure) noexcept {
  limit_.store(limit_bytes, kRel);
  pool_cap_[0].store(storage_limit_bytes, kRel);
  pool_cap_[1].store(columnar_limit_bytes, kRel);
  for (size_t i = 0; i < 4; ++i) {
    pool_floor_[i].store(0, kRel);
    pool_used_[i].val.store(0, kRel);
    pool_peak_[i].val.store(0, kRel);
  }
  server_tx_floor_.store(0, kRel);
  // pool_used_ is zeroed above, so its kHigh subset must follow. The
  // ColumnarReleaseEpoch() never moves backwards. Test budgets start without
  // a reserve and keep it at 0 across pool-cap changes.
  columnar_high_prio_reserve_explicit_.store(true, kRel);
  columnar_high_prio_reserve_.store(0, kRel);
  columnar_high_prio_used_.store(0, kRel);
  columnar_normal_used_.store(0, kRel);
  emergency_limit_.store(DefaultEmergencyLimit(limit_bytes), kRel);
  tx_floor_clamp_warned_.store(false, kRel);
  emergency_used_.store(0, kRel);
  total_used_.store(0, kRel);
  total_peak_.store(0, kRel);
  check_rss_pressure_.store(check_rss_pressure, kRel);
  last_rss_bytes_.store(0, kRel);
  peak_rss_bytes_.store(0, kRel);
  peak_unaccounted_rss_bytes_.store(0, kRel);
  last_rss_ns_.store(0, kRel);
  rss_sample_epoch_.fetch_add(1, kAcqRel);
}

void ProcessMemoryBudget::ApplyConfigForTest(const PoolBudgetConfig& cfg,
                                             bool check_rss_pressure) noexcept {
  ResetForTest(cfg.limit, cfg.storage_limit, cfg.columnar_limit,
               check_rss_pressure);
  SetPoolFloorsForTest(cfg.storage_floor, cfg.columnar_floor, cfg.query_floor,
                       cfg.tx_floor);
  SetColumnarHighPriorityReserveForTest(cfg.columnar_high_prio_reserve);
  // A derived (ComputeConfigFromEnv) reserve keeps following pool-cap and
  // floor changes like the startup budget does.
  if (cfg.columnar_high_prio_reserve ==
      AutoHighPriorityReserve(cfg.storage_limit, cfg.columnar_limit)) {
    columnar_high_prio_reserve_explicit_.store(false, kRel);
  }
  emergency_limit_.store(cfg.emergency_limit, kRel);
}

bool ProcessMemoryBudget::ConsumeInjectedMemoryFailure() noexcept {
  return ConsumeInjectedCountdown(inject_memory_fail_countdown_);
}

bool ProcessMemoryBudget::ConsumeInjectedSpillIoFailure() noexcept {
  return ConsumeInjectedCountdown(inject_spill_io_fail_countdown_);
}

// While the reserve is derived (startup or ApplyConfigForTest of a computed
// config) it follows the cap: a test cap below 16 MiB drops it to 0 instead
// of reserving the whole pool for kHigh. Publish the smaller value first.
void ProcessMemoryBudget::SetPoolCapForTest(size_t idx, size_t bytes) noexcept {
  const size_t cap =
      bytes == 0 ? DefaultPoolCap(idx, limit_.load(kAcq)) : bytes;
  if (columnar_high_prio_reserve_explicit_.load(kAcq)) {
    if (idx == 1 && cap > 0) {
      const size_t cur = columnar_high_prio_reserve_.load(kAcq);
      const size_t clamped = std::min(cur, cap);
      if (clamped < cur) {
        columnar_high_prio_reserve_.store(clamped, kRel);
      }
    }
    pool_cap_[idx].store(cap, kRel);
    return;
  }
  const size_t reserve =
      idx == 0 ? AutoHighPriorityReserve(cap, pool_cap_[1].load(kAcq))
               : AutoHighPriorityReserve(pool_cap_[0].load(kAcq), cap);
  if (reserve < columnar_high_prio_reserve_.load(kAcq)) {
    columnar_high_prio_reserve_.store(reserve, kRel);
    pool_cap_[idx].store(cap, kRel);
  } else {
    pool_cap_[idx].store(cap, kRel);
    columnar_high_prio_reserve_.store(reserve, kRel);
  }
}

void ProcessMemoryBudget::SetStoragePoolLimitForTest(size_t bytes) noexcept {
  SetPoolCapForTest(0, bytes);
}

void ProcessMemoryBudget::SetColumnarPoolLimitForTest(size_t bytes) noexcept {
  SetPoolCapForTest(1, bytes);
}

void ProcessMemoryBudget::ResetTestKnobs() noexcept {
  op_memory_override_bytes_.store(0, kRel);
  always_spill_enabled_.store(false, kRel);
  temp_limit_bytes_.store(0, kRel);
  inject_memory_fail_countdown_.store(0, kRel);
  inject_spill_io_fail_countdown_.store(0, kRel);
}

bool ProcessMemoryBudget::TryReserveTempBytes(size_t bytes,
                                              size_t limit_bytes) noexcept {
  return bytes == 0 || TryAddCappedAtomic(temp_bytes_used_, bytes, limit_bytes);
}

void ProcessMemoryBudget::ReleaseTempBytes(size_t bytes) noexcept {
  (void)SubSaturatingAtomic(temp_bytes_used_, bytes);
}

void ProcessMemoryBudget::SetDefaultTempDirectory(
    const std::filesystem::path& dir) {
  std::scoped_lock lk(g_temp_dir_mu);
  g_default_temp_dir = dir;
}

std::filesystem::path ProcessMemoryBudget::ResolveTempDirectory() {
  const char* env = platform::GetEnv("TINYLAMB_TEMP_DIR");
  if (env == nullptr || env[0] == '\0') {
    env = platform::GetEnv("TINYLAMB_TEMP");
  }
  std::filesystem::path dir;
  if (env != nullptr && env[0] != '\0') {
    dir = env;
  } else {
    std::scoped_lock lk(g_temp_dir_mu);
    dir = g_default_temp_dir;
  }
  std::error_code ec;
  if (!dir.empty()) {
    std::filesystem::create_directories(dir, ec);
    return dir;
  }
  std::filesystem::path os_tmp = std::filesystem::temp_directory_path(ec);
  return ec ? std::filesystem::path{} : os_tmp;
}

ProcessMemoryCharge::ProcessMemoryCharge(
    MemoryPoolKind pool, size_t bytes, bool forced,
    MemoryReservePriority priority) noexcept
    : pool_(pool), priority_(priority) {
  if (bytes > 0) {
    forced ? AddForced(bytes) : (void)TryAdd(bytes, true);
  }
}

ProcessMemoryCharge& ProcessMemoryCharge::operator=(
    ProcessMemoryCharge&& other) noexcept {
  if (this != &other) {
    ReleaseAll();
    pool_ = other.pool_;
    priority_ = other.priority_;
    bytes_ = std::exchange(other.bytes_, 0);
    valid_ = std::exchange(other.valid_, false);
  }
  return *this;
}

bool ProcessMemoryCharge::RecordAttempt(size_t bytes, bool ok) noexcept {
  valid_ = ok;
  if (ok) {
    bytes_ += bytes;
  }
  return valid_;
}

bool ProcessMemoryCharge::TryAdd(size_t bytes,
                                 bool respect_soft_limit) noexcept {
  return RecordAttempt(
      bytes, bytes == 0 || ProcessMemoryBudget::Global().TryReserve(
                               pool_, bytes, respect_soft_limit, priority_));
}

bool ProcessMemoryCharge::TryAddWithReclaim(size_t bytes) {
  return RecordAttempt(
      bytes, bytes == 0 || ProcessMemoryBudget::Global().TryReserveWithReclaim(
                               pool_, bytes, priority_));
}

void ProcessMemoryCharge::AddForced(size_t bytes) noexcept {
  if (bytes > 0) {
    ProcessMemoryBudget::Global().ReserveForced(pool_, bytes, priority_);
    bytes_ += bytes;
    valid_ = true;
  }
}

void ProcessMemoryCharge::Release(size_t bytes) noexcept {
  if (const size_t n = std::min(bytes, bytes_); n > 0) {
    ProcessMemoryBudget::Global().Release(pool_, n, priority_);
    bytes_ -= n;
  }
}

void ProcessMemoryCharge::ReleaseAll() noexcept {
  if (bytes_ > 0) {
    ProcessMemoryBudget::Global().Release(pool_, bytes_, priority_);
    bytes_ = 0;
  }
}

size_t ProcessMemoryCharge::TransferTo(ProcessMemoryCharge& dst,
                                       size_t bytes) noexcept {
  if (this == &dst || pool_ != dst.pool_ || priority_ != dst.priority_) {
    return 0;
  }
  const size_t xfer = std::min(
      {bytes, bytes_, std::numeric_limits<size_t>::max() - dst.bytes_});
  bytes_ -= xfer;
  dst.bytes_ += xfer;
  return xfer;
}

ScopedReclaimHook::ScopedReclaimHook(
    ReclaimStage stage, ReclaimCallback cb, ReclaimRecency recency,
    std::shared_ptr<const std::atomic<size_t>> used_bytes)
    : id_(ProcessMemoryBudget::Global().RegisterReclaimHook(
          stage, std::move(cb), std::move(recency), std::move(used_bytes))) {}

ScopedReclaimHook& ScopedReclaimHook::operator=(
    ScopedReclaimHook&& other) noexcept {
  if (this != &other) {
    Reset();
    id_ = std::exchange(other.id_, 0);
  }
  return *this;
}

void ScopedReclaimHook::Reset() {
  if (id_ != 0) {
    ProcessMemoryBudget::Global().UnregisterReclaimHook(id_);
    id_ = 0;
  }
}

}  // namespace tinylamb
