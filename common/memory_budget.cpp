/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "common/memory_budget.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>
#include <system_error>

#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "common/unwind_guard.hpp"

namespace tinylamb {

namespace {

// floor(x * pct / 100) without premature truncation or size_t overflow.
constexpr size_t PercentOf(size_t x, size_t pct) {
  return (x / 100) * pct +    // NOLINT(readability-math-missing-parentheses)
         ((x % 100) * pct) /  // NOLINT(readability-math-missing-parentheses)
             100;             // NOLINT(readability-math-missing-parentheses)
}

// Saturating addition for atomic pool floors/limits: a floor can be set near
// SIZE_MAX by tests, and a wrapped sum would silently drop reserved bytes.
constexpr size_t SaturatingAdd(size_t a, size_t b) noexcept {
  return a > std::numeric_limits<size_t>::max() - b
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

thread_local bool tl_in_reclaim_hook = false;

size_t ReadEnvBytes(const char* name, size_t fallback) noexcept {
  const char* raw = ::tinylamb::platform::GetEnv(name);
  if (raw == nullptr || raw[0] == '\0') {
    return fallback;
  }
  // strtoull skips leading whitespace and accepts a leading '-', wrapping
  // negative values to ULLONG_MAX. Reject a sign after those spaces too.
  const char* first = raw;
  while (*first == ' ' || *first == '\t' || *first == '\n' || *first == '\r' ||
         *first == '\f' || *first == '\v') {
    ++first;
  }
  if (*first == '-' || *first == '+') {
    return fallback;  // signs are rejected: '-' wraps via strtoull, '+' is
                      // inconsistent
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long parsed = std::strtoull(raw, &end, 10);
  if (errno == ERANGE || end == raw || *end != '\0' ||
      parsed > std::numeric_limits<size_t>::max()) {
    return fallback;  // overflow: do not silently turn a bad value into a limit
  }
  return static_cast<size_t>(parsed);
}

bool ReadEnvBool(const char* name) noexcept {
  return ::tinylamb::platform::EnvTruthy(name);
}

std::mutex g_temp_dir_mu;
std::filesystem::path g_default_temp_dir;
thread_local OocQueryScope* tl_ooc_query_scope = nullptr;

template <typename Fn>
void ForEachActiveQueryMetrics(Fn&& fn) noexcept {
  // The scope chain can revisit the same metrics non-contiguously (M1->M2->M1).
  // Look back through the scopes already visited instead of keeping a fixed
  // array: unbounded depth, no allocation, still noexcept.
  for (OocQueryScope* s = tl_ooc_query_scope; s != nullptr;
       s = s->PrevScope()) {
    OocQueryMetrics* m = s->Metrics();
    if (m == nullptr) {
      continue;
    }
    bool duplicate = false;
    for (OocQueryScope* p = tl_ooc_query_scope; p != s; p = p->PrevScope()) {
      if (p->Metrics() == m) {
        duplicate = true;
        break;
      }
    }
    if (duplicate) {
      continue;
    }
    fn(*m);
  }
}

template <typename T>
void UpdateMaxAtomic(std::atomic<T>& target, T val) noexcept {
  T cur = target.load(std::memory_order_relaxed);
  while (val > cur &&
         !target.compare_exchange_weak(cur, val, std::memory_order_relaxed,
                                       std::memory_order_relaxed)) {
  }
}

}  // namespace

void OocQueryMetrics::RecordOperatorPeakBytes(size_t bytes) noexcept {
  // Hot path: OOC sinks report their monotonically growing resident bytes
  // once per input row. A relaxed load keeps that a plain shared read and
  // only pays for the CAS when a new peak is actually reached.
  if (bytes <= op_peak_bytes.load(std::memory_order_relaxed)) {
    return;
  }
  UpdateMaxAtomic(op_peak_bytes, bytes);
}

void OocQueryMetrics::RecordSpillBytes(size_t bytes) noexcept {
  spill_ops.fetch_add(1, std::memory_order_relaxed);
  if (bytes > 0) {
    spill_bytes.fetch_add(bytes, std::memory_order_relaxed);
  }
}

void OocQueryMetrics::RecordPartitionDepth(uint32_t depth) noexcept {
  UpdateMaxAtomic(max_partition_depth, depth);
}

void OocQueryMetrics::RecordSkewFallback() noexcept {
  skew_fallbacks.fetch_add(1, std::memory_order_relaxed);
}

void OocQueryMetrics::RecordReclaim(size_t bytes) noexcept {
  reclaim_calls.fetch_add(1, std::memory_order_relaxed);
  if (bytes > 0) {
    reclaim_bytes.fetch_add(bytes, std::memory_order_relaxed);
  }
}

OocTelemetrySnapshot OocQueryMetrics::Snapshot() const noexcept {
  return OocTelemetrySnapshot{
      .op_peak_bytes = op_peak_bytes.load(std::memory_order_acquire),
      .spill_bytes = spill_bytes.load(std::memory_order_acquire),
      .spill_ops = spill_ops.load(std::memory_order_acquire),
      .max_partition_depth =
          max_partition_depth.load(std::memory_order_acquire),
      .skew_fallbacks = skew_fallbacks.load(std::memory_order_acquire),
      .reclaim_calls = reclaim_calls.load(std::memory_order_acquire),
      .reclaim_bytes = reclaim_bytes.load(std::memory_order_acquire),
  };
}

OocQueryScope::OocQueryScope(OocQueryMetrics* metrics) noexcept
    : metrics_(metrics), prev_scope_(tl_ooc_query_scope) {
  tl_ooc_query_scope = this;
}

OocQueryScope::~OocQueryScope() { tl_ooc_query_scope = prev_scope_; }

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
  tl_ooc_query_scope = parent_head;
}

InheritedOocQueryScope::~InheritedOocQueryScope() {
  tl_ooc_query_scope = prev_scope_;
}

size_t ProcessMemoryBudget::ParseTempLimitBytes(const char* raw) noexcept {
  if (raw == nullptr || raw[0] == '\0') {
    return 0;
  }
  const char* first = raw;
  while (*first == ' ' || *first == '\t' || *first == '\n' || *first == '\r' ||
         *first == '\f' || *first == '\v') {
    ++first;
  }
  if (*first == '-' || *first == '+') {
    LOG(LogLevel::kWarn) << "Malformed TINYLAMB_TEMP_LIMIT_BYTES=\"" << raw
                         << "\"; falling back to "
                         << kMalformedTempLimitFallbackBytes << " bytes";
    return kMalformedTempLimitFallbackBytes;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long parsed = std::strtoull(raw, &end, 10);
  if (errno == ERANGE || end == raw || *end != '\0' ||
      parsed > std::numeric_limits<size_t>::max()) {
    LOG(LogLevel::kWarn) << "Malformed TINYLAMB_TEMP_LIMIT_BYTES=\"" << raw
                         << "\"; falling back to "
                         << kMalformedTempLimitFallbackBytes << " bytes";
    return kMalformedTempLimitFallbackBytes;
  }
  return static_cast<size_t>(parsed);
}

ProcessMemoryBudget::PoolBudgetConfig
ProcessMemoryBudget::ComputeConfigFromEnv() noexcept {
  // `TINYLAMB_MEMORY_LIMIT_BYTES=auto` opts into scaling with the host: half
  // of physical memory (never below the 16 GiB default). Both `auto` and
  // explicit `TINYLAMB_MEMORY_LIMIT_BYTES=M` scale storage (M/4) and columnar
  // (M/2) proportionally instead of capping them at 4 GiB / 8 GiB, and every
  // pool floor is clamped to its pool limit so no budget slice can become
  // permanently unreservable dead memory (CMN-06 / X-19).
  size_t default_limit = kDefaultLimitBytes;
  if (const char* env =
          ::tinylamb::platform::GetEnv("TINYLAMB_MEMORY_LIMIT_BYTES");
      env != nullptr && std::string_view(env) == "auto") {
    if (const uint64_t phys = platform::PhysicalMemoryBytes(); phys > 0) {
      default_limit =
          std::max<size_t>(kDefaultLimitBytes, static_cast<size_t>(phys / 2));
    }
  }
  size_t lim = ReadEnvBytes("TINYLAMB_MEMORY_LIMIT_BYTES", default_limit);
  if (lim != 0 && lim < (size_t{1} << 30)) {
    LOG(LogLevel::kWarn) << "TINYLAMB_MEMORY_LIMIT_BYTES=" << lim
                         << " below documented 1 GiB minimum; clamping";
    lim = size_t{1} << 30;
  }
  const size_t default_storage = lim == 0 ? (size_t{4} << 30) : lim / 4;
  // Let reusable column projections use the shared headroom. Reservation
  // still enforces the process soft limit and every other pool's floor; a
  // fixed 8 GiB cap otherwise rebuilds projections on every large scan.
  const size_t default_columnar = lim == 0 ? (size_t{8} << 30) : lim / 2;
  const size_t storage_lim =
      ReadEnvBytes("TINYLAMB_BUFFER_POOL_BYTES", default_storage);
  const size_t columnar_lim =
      ReadEnvBytes("TINYLAMB_COLUMNAR_CACHE_BYTES", default_columnar);
  const size_t soft = lim == 0 ? 0 : ComputeSoftLimit(lim);
  size_t s_pct = ReadEnvBytes("TINYLAMB_STORAGE_FLOOR_PCT", 25);
  size_t q_pct = ReadEnvBytes("TINYLAMB_QUERY_FLOOR_PCT", 25);
  size_t t_pct = ReadEnvBytes("TINYLAMB_TX_FLOOR_PCT", 5);
  size_t c_pct = ReadEnvBytes("TINYLAMB_COLUMNAR_FLOOR_PCT", 0);
  if (std::max({s_pct, q_pct, t_pct, c_pct}) > 100 ||
      s_pct + q_pct + t_pct + c_pct > 100) {
    s_pct = 25;
    q_pct = 25;
    t_pct = 5;
    c_pct = 0;
  }
  size_t s_floor = PercentOf(soft, s_pct);
  size_t c_floor = PercentOf(soft, c_pct);
  if (storage_lim > 0) {
    s_floor = std::min(s_floor, storage_lim);
  }
  if (columnar_lim > 0) {
    c_floor = std::min(c_floor, columnar_lim);
  }
  return PoolBudgetConfig{
      .limit = lim,
      .storage_limit = storage_lim,
      .columnar_limit = columnar_lim,
      .storage_floor = s_floor,
      .columnar_floor = c_floor,
      .query_floor = PercentOf(soft, q_pct),
      .tx_floor = PercentOf(soft, t_pct),
      .emergency_limit = lim == 0
                             ? (size_t{64} << 20)
                             : std::min<size_t>(size_t{64} << 20, lim / 20),
  };
}

ProcessMemoryBudget::ProcessMemoryBudget() {
  const PoolBudgetConfig cfg = ComputeConfigFromEnv();
  limit_.store(cfg.limit, std::memory_order_relaxed);
  storage_limit_.store(cfg.storage_limit, std::memory_order_relaxed);
  columnar_limit_.store(cfg.columnar_limit, std::memory_order_relaxed);
  storage_floor_.store(cfg.storage_floor, std::memory_order_relaxed);
  query_floor_.store(cfg.query_floor, std::memory_order_relaxed);
  tx_floor_.store(cfg.tx_floor, std::memory_order_relaxed);
  columnar_floor_.store(cfg.columnar_floor, std::memory_order_relaxed);
  emergency_limit_.store(cfg.emergency_limit, std::memory_order_relaxed);
  op_memory_override_bytes_.store(ReadEnvBytes("TINYLAMB_OP_MEMORY_BYTES", 0),
                                  std::memory_order_relaxed);
  always_spill_enabled_.store(ReadEnvBool("TINYLAMB_ALWAYS_SPILL"),
                              std::memory_order_relaxed);
  temp_limit_bytes_.store(ParseTempLimitBytes(::tinylamb::platform::GetEnv(
                              "TINYLAMB_TEMP_LIMIT_BYTES")),
                          std::memory_order_relaxed);
  inject_memory_fail_countdown_.store(
      ReadEnvBytes("TINYLAMB_INJECT_MEMORY_FAIL", 0),
      std::memory_order_relaxed);
  inject_spill_io_fail_countdown_.store(
      ReadEnvBytes("TINYLAMB_INJECT_SPILL_IO_FAIL", 0),
      std::memory_order_relaxed);
}

ProcessMemoryBudget& ProcessMemoryBudget::Global() {
  static ProcessMemoryBudget instance;
  return instance;
}

void ProcessMemoryBudget::UpdatePeak(std::atomic<size_t>& peak,
                                     size_t val) noexcept {
  size_t cur = peak.load(std::memory_order_relaxed);
  while (val > cur &&
         !peak.compare_exchange_weak(cur, val, std::memory_order_relaxed,
                                     std::memory_order_relaxed)) {
  }
}

std::atomic<size_t>& ProcessMemoryBudget::PoolCounter(
    MemoryPoolKind pool) noexcept {
  switch (pool) {
    case MemoryPoolKind::kStorage:
      return storage_used_;
    case MemoryPoolKind::kColumnar:
      return columnar_used_;
    case MemoryPoolKind::kTx:
      return tx_used_;
    case MemoryPoolKind::kQuery:
    default:
      return query_used_;
  }
}

const std::atomic<size_t>& ProcessMemoryBudget::PoolCounter(
    MemoryPoolKind pool) const noexcept {
  switch (pool) {
    case MemoryPoolKind::kStorage:
      return storage_used_;
    case MemoryPoolKind::kColumnar:
      return columnar_used_;
    case MemoryPoolKind::kTx:
      return tx_used_;
    case MemoryPoolKind::kQuery:
    default:
      return query_used_;
  }
}

std::atomic<size_t>& ProcessMemoryBudget::PoolPeakCounter(
    MemoryPoolKind pool) noexcept {
  switch (pool) {
    case MemoryPoolKind::kStorage:
      return storage_peak_;
    case MemoryPoolKind::kColumnar:
      return columnar_peak_;
    case MemoryPoolKind::kTx:
      return tx_peak_;
    case MemoryPoolKind::kQuery:
    default:
      return query_peak_;
  }
}

size_t ProcessMemoryBudget::StoragePoolLimit() const noexcept {
  return storage_limit_.load(std::memory_order_acquire);
}

size_t ProcessMemoryBudget::ColumnarPoolLimit() const noexcept {
  return columnar_limit_.load(std::memory_order_acquire);
}

size_t ProcessMemoryBudget::PoolFloorBytes(MemoryPoolKind pool) const noexcept {
  switch (pool) {
    case MemoryPoolKind::kStorage: {
      const size_t fl = storage_floor_.load(std::memory_order_acquire);
      const size_t cap = storage_limit_.load(std::memory_order_acquire);
      return (cap > 0 && fl > cap) ? cap : fl;
    }
    case MemoryPoolKind::kColumnar: {
      const size_t fl = columnar_floor_.load(std::memory_order_acquire);
      const size_t cap = columnar_limit_.load(std::memory_order_acquire);
      return (cap > 0 && fl > cap) ? cap : fl;
    }
    case MemoryPoolKind::kTx: {
      const size_t base = tx_floor_.load(std::memory_order_acquire);
      const size_t srv = server_tx_floor_.load(std::memory_order_acquire);
      const size_t lim = limit_.load(std::memory_order_acquire);
      const size_t wanted = srv > std::numeric_limits<size_t>::max() - base
                                ? std::numeric_limits<size_t>::max()
                                : base + srv;
      if (lim == 0) {
        return wanted;
      }
      const size_t soft = ComputeSoftLimit(lim);
      // Saturate: individually large floors must not wrap the sum into a
      // small value that would let tx claim the whole soft limit. Use the
      // effective (limit-clamped) storage/columnar floors so a smaller pool cap
      // never strands unusable floor headroom.
      const size_t other = SaturatingAdd(
          SaturatingAdd(PoolFloorBytes(MemoryPoolKind::kStorage),
                        PoolFloorBytes(MemoryPoolKind::kColumnar)),
          query_floor_.load(std::memory_order_acquire));
      const size_t max_tx = soft > other ? soft - other : base;
      const size_t granted = std::min(wanted, std::max(base, max_tx));
      // T1845: with a limit set, other pools' floors can clamp the server
      // tx floor (max_connections x per-connection send floor) away --
      // ooca-v2.md SS5.6 says that product must ride in D1's tx floor, so
      // say out loud when it gets squeezed instead of dropping it in
      // silence. Once per process: PoolFloorBytes is on query hot paths.
      if (srv > 0 && granted < wanted &&
          !tx_floor_clamp_warned_.exchange(true, std::memory_order_relaxed)) {
        LOG(LogLevel::kWarn)
            << "tx pool floor clamped to " << granted << " of " << wanted
            << " bytes (" << srv
            << " server send floor bytes squeezed by other pool floors)";
      }
      return granted;
    }
    case MemoryPoolKind::kQuery:
    default:
      return query_floor_.load(std::memory_order_acquire);
  }
}

size_t ProcessMemoryBudget::ProtectedFloorForOthers(
    MemoryPoolKind pool) const noexcept {
  size_t reserved_for_others = 0;
  for (MemoryPoolKind k : {MemoryPoolKind::kStorage, MemoryPoolKind::kColumnar,
                           MemoryPoolKind::kQuery, MemoryPoolKind::kTx}) {
    if (k == pool) {
      continue;
    }
    const size_t fl = PoolFloorBytes(k);
    if (fl == 0) {
      continue;
    }
    const size_t used = PoolCounter(k).load(std::memory_order_acquire);
    if (fl > used) {
      reserved_for_others = SaturatingAdd(reserved_for_others, fl - used);
    }
  }
  return reserved_for_others;
}

size_t ProcessMemoryBudget::EffectivePoolMaxBytes(
    MemoryPoolKind pool) const noexcept {
  const size_t l = limit_.load(std::memory_order_acquire);
  const size_t pool_cap = PoolLimitFor(pool);
  if (l == 0) {
    return pool_cap == 0 ? std::numeric_limits<size_t>::max() : pool_cap;
  }
  // Same soft limit the public SoftLimit() reports; the old `l - l / 5`
  // spelling exceeded (l / 5) * 4 by up to 4 bytes, so a pool could be
  // granted past the limit callers observe.
  const size_t soft = SoftLimit();
  size_t other_floors = 0;
  for (MemoryPoolKind k : {MemoryPoolKind::kStorage, MemoryPoolKind::kColumnar,
                           MemoryPoolKind::kQuery, MemoryPoolKind::kTx}) {
    if (k != pool) {
      other_floors = SaturatingAdd(other_floors, PoolFloorBytes(k));
    }
  }
  size_t max_bytes = soft > other_floors ? soft - other_floors : 0;
  if (pool_cap > 0) {
    max_bytes = std::min(max_bytes, pool_cap);
  }
  return max_bytes;
}

size_t ProcessMemoryBudget::PoolLimitFor(MemoryPoolKind pool) const noexcept {
  switch (pool) {
    case MemoryPoolKind::kStorage:
      return storage_limit_.load(std::memory_order_acquire);
    case MemoryPoolKind::kColumnar:
      return columnar_limit_.load(std::memory_order_acquire);
    case MemoryPoolKind::kTx:
    case MemoryPoolKind::kQuery:
    default:
      return 0;
  }
}

void ProcessMemoryBudget::RecordRssObservation(
    uint64_t rss_bytes) const noexcept {
  if (rss_bytes == 0) {
    return;
  }
  uint64_t cur_peak_rss = peak_rss_bytes_.load(std::memory_order_relaxed);
  while (rss_bytes > cur_peak_rss &&
         !peak_rss_bytes_.compare_exchange_weak(cur_peak_rss, rss_bytes,
                                                std::memory_order_relaxed,
                                                std::memory_order_relaxed)) {
  }
  const uint64_t tracked = total_used_.load(std::memory_order_acquire);
  const uint64_t unaccounted = rss_bytes > tracked ? rss_bytes - tracked : 0;
  uint64_t cur_peak_unacc =
      peak_unaccounted_rss_bytes_.load(std::memory_order_relaxed);
  while (unaccounted > cur_peak_unacc &&
         !peak_unaccounted_rss_bytes_.compare_exchange_weak(
             cur_peak_unacc, unaccounted, std::memory_order_relaxed,
             std::memory_order_relaxed)) {
  }
}

uint64_t ProcessMemoryBudget::CurrentUnaccountedRssBytes() const noexcept {
  const uint64_t rss = platform::CurrentProcessRssBytes();
  RecordRssObservation(rss);
  const uint64_t tracked = total_used_.load(std::memory_order_acquire);
  return rss > tracked ? rss - tracked : 0;
}

void ProcessMemoryBudget::ResetPeaks() noexcept {
  storage_peak_.store(storage_used_.load(std::memory_order_acquire),
                      std::memory_order_release);
  columnar_peak_.store(columnar_used_.load(std::memory_order_acquire),
                       std::memory_order_release);
  query_peak_.store(query_used_.load(std::memory_order_acquire),
                    std::memory_order_release);
  tx_peak_.store(tx_used_.load(std::memory_order_acquire),
                 std::memory_order_release);
  total_peak_.store(total_used_.load(std::memory_order_acquire),
                    std::memory_order_release);
  peak_rss_bytes_.store(0, std::memory_order_release);
  peak_unaccounted_rss_bytes_.store(0, std::memory_order_release);
}

void ProcessMemoryBudget::RecordOperatorPeakBytes(size_t bytes) noexcept {
  // Called from per-row OOC sink hot paths. telemetry_ is one process-global
  // cache line: avoid the CAS unless the global peak actually moves. Query
  // metrics are still notified on every call (they early-out themselves).
  if (bytes > telemetry_.op_peak_bytes.load(std::memory_order_relaxed)) {
    telemetry_.RecordOperatorPeakBytes(bytes);
  }
  ForEachActiveQueryMetrics(
      [&](OocQueryMetrics& m) { m.RecordOperatorPeakBytes(bytes); });
}

void ProcessMemoryBudget::RecordSpillBytes(size_t bytes) noexcept {
  telemetry_.RecordSpillBytes(bytes);
  ForEachActiveQueryMetrics(
      [&](OocQueryMetrics& m) { m.RecordSpillBytes(bytes); });
}

void ProcessMemoryBudget::RecordPartitionDepth(uint32_t depth) noexcept {
  telemetry_.RecordPartitionDepth(depth);
  ForEachActiveQueryMetrics(
      [&](OocQueryMetrics& m) { m.RecordPartitionDepth(depth); });
}

void ProcessMemoryBudget::RecordSkewFallback() noexcept {
  telemetry_.RecordSkewFallback();
  ForEachActiveQueryMetrics([](OocQueryMetrics& m) { m.RecordSkewFallback(); });
}

void ProcessMemoryBudget::RecordReclaim(size_t bytes) noexcept {
  telemetry_.RecordReclaim(bytes);
  ForEachActiveQueryMetrics(
      [&](OocQueryMetrics& m) { m.RecordReclaim(bytes); });
}

OocTelemetrySnapshot ProcessMemoryBudget::TelemetrySnapshot() const noexcept {
  return telemetry_.Snapshot();
}

uint64_t ProcessMemoryBudget::SampledRssBytes(
    bool force_refresh) const noexcept {
  if (!check_rss_pressure_.load(std::memory_order_acquire)) {
    return 0;
  }
  thread_local uint64_t tl_epoch = 0;
  thread_local uint64_t tl_tick = 0;
  const uint64_t epoch = rss_sample_epoch_.load(std::memory_order_acquire);
  if (tl_epoch != epoch) [[unlikely]] {
    tl_epoch = epoch;
    tl_tick = 0;
  }
  const uint64_t tick = tl_tick++;
  const uint64_t cached = last_rss_bytes_.load(std::memory_order_acquire);
  bool need_refresh = force_refresh || cached == 0 || (tick & 255ULL) == 0;
  int64_t now_ns = 0;
  if (!need_refresh) {
    now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                 std::chrono::steady_clock::now().time_since_epoch())
                 .count();
    const int64_t prev_ns = last_rss_ns_.load(std::memory_order_relaxed);
    need_refresh = (now_ns - prev_ns) >= 2'000'000LL;
  }
  if (need_refresh) {
    // Single-flight guard prevents concurrent threads from stamping
    // /proc/self/statm when a window expires; force_refresh bypasses so callers
    // waiting after an allocator purge never observe a pre-purge sample.
    const bool acquired_flight =
        !rss_sampling_.exchange(true, std::memory_order_acq_rel);
    if (acquired_flight || force_refresh || cached == 0) {
      if (now_ns == 0) {
        now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                     std::chrono::steady_clock::now().time_since_epoch())
                     .count();
      }
      last_rss_ns_.store(now_ns, std::memory_order_relaxed);
      const uint64_t rss = platform::CurrentProcessRssBytes();
      if (rss > 0) {
        last_rss_bytes_.store(rss, std::memory_order_release);
        RecordRssObservation(rss);
      }
      if (acquired_flight) {
        rss_sampling_.store(false, std::memory_order_release);
      }
    }
  }
  return last_rss_bytes_.load(std::memory_order_acquire);
}

size_t ProcessMemoryBudget::Available() const noexcept {
  const size_t l = limit_.load(std::memory_order_acquire);
  if (l == 0) {
    return std::numeric_limits<size_t>::max();
  }
  const size_t u = total_used_.load(std::memory_order_acquire);
  size_t avail = u < l ? l - u : 0;
  if (check_rss_pressure_.load(std::memory_order_acquire)) {
    // T1965: consult the cached sample instead of driving the sampler —
    // asking "how much is available" must not itself advance the tick,
    // hit /proc, or move peak RSS telemetry.
    const uint64_t rss = CachedRssBytes();
    // Reserve ~12.5% headroom for allocator metadata, thread stacks, and
    // unbudgeted containers so RSS stays safely below Limit().
    const size_t rss_cap = RssWarnLimit();
    if (rss >= rss_cap) {
      return 0;
    }
    const auto rss_avail = static_cast<size_t>(rss_cap - rss);
    avail = std::min(avail, rss_avail);
  }
  return avail;
}

bool ProcessMemoryBudget::UnderMemoryPressure() const noexcept {
  const size_t l = limit_.load(std::memory_order_acquire);
  if (l == 0) {
    return false;
  }
  const size_t u = total_used_.load(std::memory_order_acquire);
  if (u >= SoftLimit()) {
    return true;
  }
  if (check_rss_pressure_.load(std::memory_order_acquire)) {
    // UnderMemoryPressure() is the designated sampler-driven probe (T1965):
    // it intentionally refreshes the sample that the pure getters
    // (Available()/CanReserve()) read via CachedRssBytes().
    const uint64_t rss = SampledRssBytes(false);
    // T1836: RSS pressure is defined by ADR 0003 as the 87.5% warn line
    // (RssWarnLimit), the same cap Available()/CanReserve()/TryReserve()
    // enforce — not the 80% reservation SoftLimit, which would call
    // "pressure" at 82% while still approving new reservations.
    return rss >= RssWarnLimit();
  }
  return false;
}

bool ProcessMemoryBudget::CanReserve(MemoryPoolKind pool,
                                     size_t bytes) const noexcept {
  if (bytes == 0) {
    return true;
  }
  const size_t pool_cap = PoolLimitFor(pool);
  if (pool_cap > 0) {
    const size_t pu = PoolCounter(pool).load(std::memory_order_acquire);
    if (pu > pool_cap || bytes > pool_cap - pu) {
      return false;
    }
  }
  const size_t l = limit_.load(std::memory_order_acquire);
  if (l == 0) {
    return true;
  }
  // Same soft limit the public SoftLimit() reports; the old `l - l / 5`
  // spelling exceeded (l / 5) * 4 by up to 4 bytes, so a pool could be
  // granted past the limit callers observe.
  const size_t soft = SoftLimit();
  const size_t u = total_used_.load(std::memory_order_acquire);
  const size_t protected_other = ProtectedFloorForOthers(pool);
  if (u > soft || bytes > soft - u || protected_other > soft - u - bytes) {
    return false;
  }
  if (check_rss_pressure_.load(std::memory_order_acquire)) {
    const uint64_t rss = CachedRssBytes();  // T1965: see Available().
    const size_t rss_soft = RssWarnLimit();
    if (rss >= rss_soft) {
      return false;
    }
    // Check cached RSS headroom when the request itself could breach the RSS
    // cap.
    if (bytes > (rss_soft - static_cast<size_t>(rss))) {
      return false;
    }
  }
  return true;
}

bool ProcessMemoryBudget::TryReserveNoFault(MemoryPoolKind pool, size_t bytes,
                                            bool respect_soft_limit) noexcept {
  if (bytes == 0) {
    return true;
  }
  const size_t pool_cap = PoolLimitFor(pool);
  const size_t l = limit_.load(std::memory_order_acquire);
  if (l > 0 && check_rss_pressure_.load(std::memory_order_acquire)) {
    const size_t rss_cap = respect_soft_limit ? RssWarnLimit() : RssHardLimit();
    const uint64_t rss = SampledRssBytes(bytes >= (size_t{16} << 20));
    if (rss >= rss_cap || bytes > (rss_cap - static_cast<size_t>(rss))) {
      return false;
    }
  }
  const size_t effective_total_cap =
      l == 0 ? 0
             : (respect_soft_limit
                    ? SoftLimit()
                    : l);  // NOLINT(readability-math-missing-parentheses)
  size_t cur_total = total_used_.load(std::memory_order_acquire);
  while (true) {
    const size_t protected_other =
        respect_soft_limit ? ProtectedFloorForOthers(pool) : 0;
    if (effective_total_cap > 0 &&
        (cur_total > effective_total_cap ||
         bytes > effective_total_cap - cur_total ||
         protected_other > effective_total_cap - cur_total - bytes)) {
      return false;
    }
    // With no cap the subtraction above is skipped, so guard the addition
    // itself: a wrapped total_used_ breaks peak telemetry and every later
    // limit check.
    if (bytes > std::numeric_limits<size_t>::max() - cur_total) {
      return false;
    }
    if (total_used_.compare_exchange_weak(cur_total, cur_total + bytes,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
      break;
    }
  }
  if (pool_cap > 0) {
    auto& pc = PoolCounter(pool);
    size_t cur_pool = pc.load(std::memory_order_acquire);
    while (true) {
      if (cur_pool > pool_cap || bytes > pool_cap - cur_pool) {
        total_used_.fetch_sub(bytes, std::memory_order_acq_rel);
        return false;
      }
      if (pc.compare_exchange_weak(cur_pool, cur_pool + bytes,
                                   std::memory_order_acq_rel,
                                   std::memory_order_acquire)) {
        UpdatePeak(PoolPeakCounter(pool), cur_pool + bytes);
        break;
      }
    }
  } else {
    const size_t next_pool =
        PoolCounter(pool).fetch_add(bytes, std::memory_order_acq_rel) + bytes;
    UpdatePeak(PoolPeakCounter(pool), next_pool);
  }
  UpdatePeak(total_peak_, cur_total + bytes);
  return true;
}

bool ProcessMemoryBudget::TryReserve(MemoryPoolKind pool, size_t bytes,
                                     bool respect_soft_limit) noexcept {
  if (bytes > 0 && ConsumeInjectedMemoryFailure()) {
    return false;
  }
  return TryReserveNoFault(pool, bytes, respect_soft_limit);
}

uint64_t ProcessMemoryBudget::RegisterReclaimHook(ReclaimStage stage,
                                                  ReclaimCallback cb,
                                                  ReclaimRecency recency) {
  std::scoped_lock lk(hooks_mu_);
  const uint64_t id = next_hook_id_++;
  reclaim_hooks_.push_back(ReclaimHookEntry{.id = id,
                                            .stage = stage,
                                            .cb = std::move(cb),
                                            .recency = std::move(recency)});
  return id;
}

void ProcessMemoryBudget::UnregisterReclaimHook(uint64_t hook_id) {
  if (hook_id == 0) {
    return;
  }
  std::scoped_lock lk(hooks_mu_);
  std::erase_if(reclaim_hooks_, [hook_id](const ReclaimHookEntry& e) {
    return e.id == hook_id;
  });
}

uint64_t ProcessMemoryBudget::RegisterReleaseListener(
    ReleaseNotifyCallback cb, bool only_when_waiters_active) {
  std::scoped_lock lk(hooks_mu_);
  const uint64_t id = next_hook_id_++;
  release_listeners_.push_back(ReleaseListenerEntry{
      .id = id,
      .cb = std::move(cb),
      .only_when_waiters_active = only_when_waiters_active});
  PublishReleaseListenerView();
  return id;
}

void ProcessMemoryBudget::UnregisterReleaseListener(uint64_t listener_id) {
  if (listener_id == 0) {
    return;
  }
  std::scoped_lock lk(hooks_mu_);
  if (std::erase_if(release_listeners_,
                    [listener_id](const ReleaseListenerEntry& e) {
                      return e.id == listener_id;
                    }) == 0) {
    return;
  }
  PublishReleaseListenerView();
}

void ProcessMemoryBudget::PublishReleaseListenerView() {
  auto snapshot = std::make_shared<std::vector<ReleaseListenerEntry>>();
  snapshot->reserve(release_listeners_.size());
  size_t unconditional_count = 0;
  for (const ReleaseListenerEntry& e : release_listeners_) {
    if (e.cb) {
      if (!e.only_when_waiters_active) {
        ++unconditional_count;
      }
      snapshot->push_back(e);
    }
  }
  // Count exactly the listeners published in the view (empty callables were
  // skipped above) before the snapshot is moved into the shared_ptr slot.
  const size_t published_count = snapshot->size();
  // Publish the view first, then open the fast-path gates, so a reader that
  // sees count > 0 always loads a view at least as new as that count.
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  release_view_.store(std::move(snapshot), std::memory_order_release);
#else
  std::atomic_store_explicit(
      &release_view_,
      std::shared_ptr<const std::vector<ReleaseListenerEntry>>(
          std::move(snapshot)),
      std::memory_order_release);
#endif
  release_listener_count_.store(published_count, std::memory_order_release);
  unconditional_release_listener_count_.store(unconditional_count,
                                              std::memory_order_release);
}

size_t ProcessMemoryBudget::InvokeReclaimStageUnlocked(
    ReclaimStage stage, size_t target_bytes) noexcept {
  if (target_bytes == 0) {
    return 0;
  }
  std::vector<std::pair<uint64_t, ReclaimCallback>> cbs;
  try {
    {
      std::unique_lock<std::mutex> lk(hooks_mu_, std::try_to_lock);
      if (!lk.owns_lock()) {
        return 0;
      }
      for (const ReclaimHookEntry& e : reclaim_hooks_) {
        if (e.stage == stage && e.cb) {
          cbs.emplace_back(
              e.recency ? e.recency->load(std::memory_order_relaxed) : 0, e.cb);
        }
      }
    }
    std::stable_sort(cbs.begin(), cbs.end(), [](const auto& a, const auto& b) {
      return a.first < b.first;
    });
  } catch (...) {
    // T1844: this function is noexcept and runs precisely under memory
    // pressure; staging/sorting the hook list can itself throw (bad_alloc,
    // or std::function copy allocation). Same contract as the hook bodies
    // below: count the suppressed throw and move on instead of turning
    // OOM relief into std::terminate.
    static std::atomic<uint64_t> suppressed_reclaim_staging{0};
    suppressed_reclaim_staging.fetch_add(1, std::memory_order_relaxed);
    return 0;
  }
  size_t reclaimed_stage = 0;
  for (const auto& [recency, cb] : cbs) {
    const size_t need =
        reclaimed_stage < target_bytes ? target_bytes - reclaimed_stage : 0;
    if (need == 0) {
      break;
    }
    try {
      reclaimed_stage = SaturatingAdd(reclaimed_stage, cb(need));
    } catch (...) {
      // Reclaim hooks run inside memory-pressure paths marked noexcept;
      // count suppressed throws rather than crashing recovery paths.
      static std::atomic<uint64_t> suppressed_reclaim_throws{0};
      suppressed_reclaim_throws.fetch_add(1, std::memory_order_relaxed);
    }
  }
  return reclaimed_stage;
}

size_t ProcessMemoryBudget::InvokeReclaimStage(ReclaimStage stage,
                                               size_t target_bytes) noexcept {
  if (tl_in_reclaim_hook || target_bytes == 0) {
    return 0;
  }
  tl_in_reclaim_hook = true;
  UnwindGuard clear_reclaim_flag([] { tl_in_reclaim_hook = false; });
  const size_t reclaimed = InvokeReclaimStageUnlocked(stage, target_bytes);
  tl_in_reclaim_hook = false;
  clear_reclaim_flag.Disarm();
  if (reclaimed > 0) {
    RecordReclaim(reclaimed);
  }
  return reclaimed;
}

size_t ProcessMemoryBudget::InvokeReclaimHooks(size_t target_bytes) noexcept {
  if (tl_in_reclaim_hook) {
    return 0;
  }
  tl_in_reclaim_hook = true;
  UnwindGuard clear_reclaim_flag([] { tl_in_reclaim_hook = false; });
  size_t reclaimed_total = 0;
  for (ReclaimStage stage :
       {ReclaimStage::kColumnar, ReclaimStage::kCleanStorage,
        ReclaimStage::kSpillableQuery}) {
    if (reclaimed_total >= target_bytes) {
      break;
    }
    reclaimed_total = SaturatingAdd(
        reclaimed_total,
        InvokeReclaimStageUnlocked(stage, target_bytes - reclaimed_total));
    if (reclaimed_total >= target_bytes) {
      break;
    }
  }
  tl_in_reclaim_hook = false;
  clear_reclaim_flag.Disarm();
  if (reclaimed_total > 0) {
    RecordReclaim(reclaimed_total);
  }
  return reclaimed_total;
}

void ProcessMemoryBudget::NotifyReleaseListeners() {
  // Hot path: Release() runs on every spill-chunk free across all workers.
  // Skip loading release_view_ and waking condition variables altogether when
  // no unconditional listener is registered and no QueryMemoryCoordinator
  // waiter is blocked in AcquireGrant(). The seq_cst load of active_waiters_
  // pairs with the seq_cst decrement of total_used_ in Release() and the
  // seq_cst increment in BeginReleaseWait() to prevent lost wakeups.
  const uint64_t unconditional =
      unconditional_release_listener_count_.load(std::memory_order_acquire);
  const uint32_t waiters = active_waiters_.load(std::memory_order_seq_cst);
  if (unconditional == 0 && waiters == 0) {
    return;
  }
  if (release_listener_count_.load(std::memory_order_acquire) == 0) {
    return;
  }
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
  const auto view = release_view_.load(std::memory_order_acquire);
#else
  const auto view =
      std::atomic_load_explicit(&release_view_, std::memory_order_acquire);
#endif
  if (!view) {
    return;
  }
  for (const ReleaseListenerEntry& e : *view) {
    if (e.only_when_waiters_active &&
        active_waiters_.load(std::memory_order_acquire) == 0) {
      continue;
    }
    try {
      e.cb();
    } catch (...) {
      // Waiter notifications best-effort; count rather than aborting other
      // listeners if a registered callback throws.
      static std::atomic<uint64_t> suppressed_listener_throws{0};
      suppressed_listener_throws.fetch_add(1, std::memory_order_relaxed);
    }
  }
}

bool ProcessMemoryBudget::TryReserveWithReclaim(MemoryPoolKind pool,
                                                size_t bytes,
                                                Status* status_out) {
  auto set_oom_status = [&] {
    if (status_out != nullptr) {
      *status_out = StatusError(
          StatusCode::kMemoryLimitExceeded,
          "memory limit exceeded reserving " + std::to_string(bytes) +
              " bytes from pool '" + std::string(MemoryPoolName(pool)) +
              "' (pool_max=" + std::to_string(EffectivePoolMaxBytes(pool)) +
              ", total_soft_limit=" + std::to_string(SoftLimit()) + ")");
    }
  };
  // Check fault injection once at entry so single-shot countdown faults are
  // not silently retried away after running reclaim hooks.
  if (bytes > 0 && ConsumeInjectedMemoryFailure()) {
    set_oom_status();
    return false;
  }
  if (TryReserveNoFault(pool, bytes, /*respect_soft_limit=*/true)) {
    return true;
  }
  if (!tl_in_reclaim_hook) {
    const size_t pool_cap = PoolLimitFor(pool);
    const auto compute_pool_need = [&]() -> size_t {
      if (pool_cap == 0) {
        return 0;
      }
      const size_t pu = PoolCounter(pool).load(std::memory_order_acquire);
      if (pu > pool_cap) {
        return SaturatingAdd(pu - pool_cap, bytes);
      }
      return bytes > pool_cap - pu ? bytes - (pool_cap - pu) : 0;
    };
    size_t pool_need = compute_pool_need();
    bool blocked_by_storage_cap = false;
    // When blocked by kStorage's own per-pool cap, columnar reclaim cannot
    // decrement storage_used_; target clean storage pages directly first.
    if (pool == MemoryPoolKind::kStorage && pool_need > 0) {
      (void)InvokeReclaimStage(ReclaimStage::kCleanStorage, pool_need);
      if (TryReserveNoFault(pool, bytes, /*respect_soft_limit=*/true)) {
        return true;
      }
      pool_need = compute_pool_need();
      blocked_by_storage_cap = (pool_need > 0);
    }
    if (!blocked_by_storage_cap) {
      size_t reclaim_target = std::max(bytes, pool_need);
      const size_t soft = SoftLimit();
      if (soft > 0) {
        const size_t u = total_used_.load(std::memory_order_acquire);
        const size_t protected_other = ProtectedFloorForOthers(pool);
        const size_t avail_after_u = soft > u ? soft - u : 0;
        const size_t overshoot =
            (u > soft ? u - soft : 0) + (protected_other > avail_after_u
                                             ? protected_other - avail_after_u
                                             : 0);
        const size_t need =
            overshoot > std::numeric_limits<size_t>::max() - bytes
                ? std::numeric_limits<size_t>::max()
                : overshoot + bytes;
        reclaim_target = std::max(reclaim_target, need);
      }
      if (check_rss_pressure_.load(std::memory_order_acquire)) {
        const uint64_t rss = CachedRssBytes();
        const size_t rss_soft = RssWarnLimit();
        if (rss_soft > 0 && rss > rss_soft) {
          const auto rss_over = static_cast<size_t>(rss - rss_soft);
          const size_t need =
              rss_over > std::numeric_limits<size_t>::max() - bytes
                  ? std::numeric_limits<size_t>::max()
                  : rss_over + bytes;
          reclaim_target = std::max(reclaim_target, need);
        }
      }
      (void)InvokeReclaimHooks(reclaim_target);
      if (TryReserveNoFault(pool, bytes, /*respect_soft_limit=*/true)) {
        return true;
      }
      // RSS-gated refusals count memory the allocator still retains after
      // free().  Hand it back to the OS and re-sample before giving up, or a
      // retaining allocator can starve every later reservation indefinitely.
      if (check_rss_pressure_.load(std::memory_order_acquire) &&
          platform::ReleaseFreeHeapToOs()) {
        // Only re-sample when the trim actually released heap back to the OS;
        // otherwise the forced refresh just adds another /proc read on an
        // already-failing hot path.
        (void)SampledRssBytes(/*force_refresh=*/true);
      }
      if (TryReserveNoFault(pool, bytes, /*respect_soft_limit=*/true)) {
        return true;
      }
    }
  }
  set_oom_status();
  return false;
}

bool ProcessMemoryBudget::ReserveEmergency(MemoryPoolKind pool,
                                           size_t bytes) noexcept {
  if (bytes == 0) {
    return true;
  }
  // T1835: aggregate cap check before any counter moves. The ledger
  // invariant `emergency_used_ <= emergency_limit_` holds whenever the CAS
  // below accepts, so `limit - cur` cannot underflow; a limit lowered
  // mid-flight (tests) is handled by the cur >= limit short-circuit.
  const size_t limit = emergency_limit_.load(std::memory_order_acquire);
  size_t cur = emergency_used_.load(std::memory_order_acquire);
  while (true) {
    if (limit != 0 && (cur >= limit || bytes > limit - cur)) {
      return false;
    }
    // When emergency_limit_ is 0 (uncapped), guard the addition itself so a
    // huge request cannot wrap emergency_used_.
    if (bytes > std::numeric_limits<size_t>::max() - cur) {
      return false;
    }
    if (emergency_used_.compare_exchange_weak(cur, cur + bytes,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
      break;
    }
  }
  size_t cur_total = total_used_.load(std::memory_order_acquire);
  while (true) {
    // Also guard total_used_ against wraparound when limit == 0.
    if (bytes > std::numeric_limits<size_t>::max() - cur_total) {
      emergency_used_.fetch_sub(bytes, std::memory_order_acq_rel);
      return false;
    }
    if (total_used_.compare_exchange_weak(cur_total, cur_total + bytes,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire)) {
      break;
    }
  }
  const size_t next_pool =
      PoolCounter(pool).fetch_add(bytes, std::memory_order_acq_rel) + bytes;
  UpdatePeak(PoolPeakCounter(pool), next_pool);
  UpdatePeak(total_peak_, cur_total + bytes);
  return true;
}

void ProcessMemoryBudget::ReleaseEmergency(MemoryPoolKind pool,
                                           size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  size_t cur = emergency_used_.load(std::memory_order_acquire);
  size_t released = 0;
  while (cur != 0) {
    const size_t next = cur > bytes ? cur - bytes : 0;
    if (emergency_used_.compare_exchange_weak(
            cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
      // compare_exchange_weak leaves `cur` at the observed value only on
      // success.  On failure it overwrites `cur` with the new ledger value
      // and this iteration removed nothing; crediting `cur - next` then
      // would hand back bytes this thread never took from the ledger.
      released = cur - next;
      break;
    }
  }
  // Only give back what the emergency ledger actually lost; releasing the
  // full argument when another thread already consumed part of it would
  // over-credit the pool and drift the budget.
  Release(pool, released);
}

void ProcessMemoryBudget::ReserveForced(MemoryPoolKind pool,
                                        size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  const size_t next_pool =
      PoolCounter(pool).fetch_add(bytes, std::memory_order_acq_rel) + bytes;
  UpdatePeak(PoolPeakCounter(pool), next_pool);
  const size_t next_total =
      total_used_.fetch_add(bytes, std::memory_order_acq_rel) + bytes;
  UpdatePeak(total_peak_, next_total);
}

namespace {

thread_local size_t g_thread_columnar_released_bytes = 0;

}  // namespace

size_t ProcessMemoryBudget::ThreadColumnarReleasedBytes() noexcept {
  return g_thread_columnar_released_bytes;
}

void ProcessMemoryBudget::Release(MemoryPoolKind pool, size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  auto sub_saturating = [](std::atomic<size_t>& counter, size_t amount,
                           std::memory_order success_order) {
    size_t cur = counter.load(std::memory_order_acquire);
    while (cur != 0) {
      const size_t next = cur > amount ? cur - amount : 0;
      if (counter.compare_exchange_weak(cur, next, success_order,
                                        std::memory_order_acquire)) {
        return cur - next;
      }
    }
    return size_t{0};
  };
  const size_t pool_released =
      sub_saturating(PoolCounter(pool), bytes, std::memory_order_acq_rel);
  if (pool_released > 0) {
    // seq_cst pairs with BeginReleaseWait() + NotifyReleaseListeners() so a
    // waiter that increments active_waiters_ after Release() observes the
    // freed bytes in TryReserveNoFault() instead of missing a wake-up.
    sub_saturating(total_used_, pool_released, std::memory_order_seq_cst);
    if (pool == MemoryPoolKind::kColumnar && this == &Global()) {
      g_thread_columnar_released_bytes += pool_released;
    }
  }
  NotifyReleaseListeners();
}

void ProcessMemoryBudget::SetPoolFloorsForTest(size_t storage_floor,
                                               size_t columnar_floor,
                                               size_t query_floor,
                                               size_t tx_floor) noexcept {
  const size_t s_cap = storage_limit_.load(std::memory_order_acquire);
  const size_t c_cap = columnar_limit_.load(std::memory_order_acquire);
  storage_floor_.store(
      s_cap > 0 ? std::min(storage_floor, s_cap) : storage_floor,
      std::memory_order_release);
  columnar_floor_.store(
      c_cap > 0 ? std::min(columnar_floor, c_cap) : columnar_floor,
      std::memory_order_release);
  query_floor_.store(query_floor, std::memory_order_release);
  tx_floor_.store(tx_floor, std::memory_order_release);
}

void ProcessMemoryBudget::ResetForTest(size_t limit_bytes,
                                       size_t storage_limit_bytes,
                                       size_t columnar_limit_bytes,
                                       bool check_rss_pressure) noexcept {
  limit_.store(limit_bytes, std::memory_order_release);
  storage_limit_.store(storage_limit_bytes, std::memory_order_release);
  columnar_limit_.store(columnar_limit_bytes, std::memory_order_release);
  storage_floor_.store(0, std::memory_order_release);
  columnar_floor_.store(0, std::memory_order_release);
  query_floor_.store(0, std::memory_order_release);
  tx_floor_.store(0, std::memory_order_release);
  server_tx_floor_.store(0, std::memory_order_release);
  emergency_limit_.store(
      limit_bytes == 0 ? (size_t{64} << 20)
                       : std::min<size_t>(size_t{64} << 20, limit_bytes / 20),
      std::memory_order_release);
  tx_floor_clamp_warned_.store(false, std::memory_order_release);
  emergency_used_.store(0, std::memory_order_release);
  storage_used_.store(0, std::memory_order_release);
  columnar_used_.store(0, std::memory_order_release);
  query_used_.store(0, std::memory_order_release);
  tx_used_.store(0, std::memory_order_release);
  total_used_.store(0, std::memory_order_release);
  storage_peak_.store(0, std::memory_order_release);
  columnar_peak_.store(0, std::memory_order_release);
  query_peak_.store(0, std::memory_order_release);
  tx_peak_.store(0, std::memory_order_release);
  total_peak_.store(0, std::memory_order_release);
  check_rss_pressure_.store(check_rss_pressure, std::memory_order_release);
  last_rss_bytes_.store(0, std::memory_order_release);
  peak_rss_bytes_.store(0, std::memory_order_release);
  peak_unaccounted_rss_bytes_.store(0, std::memory_order_release);
  last_rss_ns_.store(0, std::memory_order_release);
  // Advance the sampling epoch so each worker resets its local phase after a
  // test reset without shared-atomic contention in SampledRssBytes().
  rss_sample_epoch_.fetch_add(1, std::memory_order_acq_rel);
}

void ProcessMemoryBudget::ApplyConfigForTest(const PoolBudgetConfig& cfg,
                                             bool check_rss_pressure) noexcept {
  ResetForTest(cfg.limit, cfg.storage_limit, cfg.columnar_limit,
               check_rss_pressure);
  SetPoolFloorsForTest(cfg.storage_floor, cfg.columnar_floor, cfg.query_floor,
                       cfg.tx_floor);
  emergency_limit_.store(cfg.emergency_limit, std::memory_order_release);
}

bool ProcessMemoryBudget::ConsumeInjectedMemoryFailure() noexcept {
  uint64_t cur = inject_memory_fail_countdown_.load(std::memory_order_relaxed);
  while (cur > 0) {
    if (inject_memory_fail_countdown_.compare_exchange_weak(
            cur, cur - 1, std::memory_order_acq_rel,
            std::memory_order_relaxed)) {
      return cur == 1;
    }
  }
  return false;
}

bool ProcessMemoryBudget::ConsumeInjectedSpillIoFailure() noexcept {
  uint64_t cur =
      inject_spill_io_fail_countdown_.load(std::memory_order_relaxed);
  while (cur > 0) {
    if (inject_spill_io_fail_countdown_.compare_exchange_weak(
            cur, cur - 1, std::memory_order_acq_rel,
            std::memory_order_relaxed)) {
      return cur == 1;
    }
  }
  return false;
}

void ProcessMemoryBudget::SetStoragePoolLimitForTest(size_t bytes) noexcept {
  if (bytes == 0) {
    const size_t lim = limit_.load(std::memory_order_acquire);
    bytes = lim == 0 ? (size_t{4} << 30) : lim / 4;
  }
  storage_limit_.store(bytes, std::memory_order_release);
}

void ProcessMemoryBudget::SetColumnarPoolLimitForTest(size_t bytes) noexcept {
  if (bytes == 0) {
    const size_t lim = limit_.load(std::memory_order_acquire);
    bytes = lim == 0 ? (size_t{8} << 30) : lim / 2;
  }
  columnar_limit_.store(bytes, std::memory_order_release);
}

void ProcessMemoryBudget::ResetTestKnobs() noexcept {
  op_memory_override_bytes_.store(0, std::memory_order_release);
  always_spill_enabled_.store(false, std::memory_order_release);
  temp_limit_bytes_.store(0, std::memory_order_release);
  inject_memory_fail_countdown_.store(0, std::memory_order_release);
  inject_spill_io_fail_countdown_.store(0, std::memory_order_release);
}

bool ProcessMemoryBudget::TryReserveTempBytes(size_t bytes,
                                              size_t limit_bytes) noexcept {
  if (bytes == 0) {
    return true;
  }
  size_t cur = temp_bytes_used_.load(std::memory_order_acquire);
  while (true) {
    if (limit_bytes > 0 && (cur > limit_bytes || bytes > limit_bytes - cur)) {
      return false;
    }
    if (bytes > std::numeric_limits<size_t>::max() - cur) {
      return false;
    }
    if (temp_bytes_used_.compare_exchange_weak(cur, cur + bytes,
                                               std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
      return true;
    }
  }
}

void ProcessMemoryBudget::ReleaseTempBytes(size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  size_t cur = temp_bytes_used_.load(std::memory_order_acquire);
  while (cur != 0) {
    const size_t next = cur > bytes ? cur - bytes : 0;
    if (temp_bytes_used_.compare_exchange_weak(
            cur, next, std::memory_order_acq_rel, std::memory_order_acquire)) {
      break;
    }
  }
}

void ProcessMemoryBudget::SetDefaultTempDirectory(
    const std::filesystem::path& dir) {
  std::scoped_lock lk(g_temp_dir_mu);
  g_default_temp_dir = dir;
}

std::filesystem::path ProcessMemoryBudget::ResolveTempDirectory() {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_TEMP_DIR");
  if (env == nullptr || env[0] == '\0') {
    env = ::tinylamb::platform::GetEnv("TINYLAMB_TEMP");
  }
  if (env != nullptr && env[0] != '\0') {
    std::filesystem::path dir(env);
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    return dir;
  }
  {
    std::scoped_lock lk(g_temp_dir_mu);
    if (!g_default_temp_dir.empty()) {
      std::error_code ec;
      std::filesystem::create_directories(g_default_temp_dir, ec);
      return g_default_temp_dir;
    }
  }
  std::error_code ec;
  std::filesystem::path os_tmp = std::filesystem::temp_directory_path(ec);
  return ec ? std::filesystem::path{} : os_tmp;
}

ProcessMemoryCharge::ProcessMemoryCharge(MemoryPoolKind pool, size_t bytes,
                                         bool forced) noexcept
    : pool_(pool) {
  if (bytes == 0) {
    return;
  }
  if (forced) {
    AddForced(bytes);
  } else {
    valid_ = TryAdd(bytes, /*respect_soft_limit=*/true);
  }
}

ProcessMemoryCharge& ProcessMemoryCharge::operator=(
    ProcessMemoryCharge&& other) noexcept {
  if (this != &other) {
    ReleaseAll();
    pool_ = other.pool_;
    bytes_ = other.bytes_;
    valid_ = other.valid_;
    other.bytes_ = 0;
    other.valid_ = false;
  }
  return *this;
}

bool ProcessMemoryCharge::TryAdd(size_t bytes,
                                 bool respect_soft_limit) noexcept {
  if (bytes == 0) {
    valid_ = true;  // a no-op reservation still succeeds; keep APIs consistent
    return true;
  }
  if (!ProcessMemoryBudget::Global().TryReserve(pool_, bytes,
                                                respect_soft_limit)) {
    // T1838: keep Ok() honest — any failed reservation on this handle flips
    // it, so callers checking the RAII charge after the fact (not just after
    // the ctor) see the failure instead of a silently-ignored short reserve.
    valid_ = false;
    return false;
  }
  bytes_ += bytes;
  // Recovering from a transient failure must restore Ok() (T1838).
  valid_ = true;
  return true;
}

bool ProcessMemoryCharge::TryAddWithReclaim(size_t bytes) {
  if (bytes == 0) {
    valid_ = true;  // same recovery semantics as TryAdd(0)
    return true;
  }
  if (!ProcessMemoryBudget::Global().TryReserveWithReclaim(pool_, bytes)) {
    valid_ = false;  // T1838: see TryAdd.
    return false;
  }
  bytes_ += bytes;
  valid_ = true;  // T1838: a later success clears a transient failure.
  return true;
}

void ProcessMemoryCharge::AddForced(size_t bytes) noexcept {
  if (bytes == 0) {
    return;
  }
  ProcessMemoryBudget::Global().ReserveForced(pool_, bytes);
  bytes_ += bytes;
  // Forced reservation cannot fail, so it is a successful reservation and
  // restores Ok() after a transient normal-reservation failure.
  valid_ = true;
}

void ProcessMemoryCharge::Release(size_t bytes) noexcept {
  const size_t n = std::min(bytes, bytes_);
  if (n == 0) {
    return;
  }
  ProcessMemoryBudget::Global().Release(pool_, n);
  bytes_ -= n;
}

void ProcessMemoryCharge::ReleaseAll() noexcept {
  if (bytes_ > 0) {
    ProcessMemoryBudget::Global().Release(pool_, bytes_);
    bytes_ = 0;
  }
}

ScopedReclaimHook::ScopedReclaimHook(ReclaimStage stage, ReclaimCallback cb,
                                     ReclaimRecency recency)
    : id_(ProcessMemoryBudget::Global().RegisterReclaimHook(
          stage, std::move(cb), std::move(recency))) {}

void ScopedReclaimHook::Reset() {
  if (id_ != 0) {
    ProcessMemoryBudget::Global().UnregisterReclaimHook(id_);
    id_ = 0;
  }
}

}  // namespace tinylamb
