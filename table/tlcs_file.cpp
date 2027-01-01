/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "table/tlcs_file.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <memory>
#include <new>
#include <numeric>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/crc32c.hpp"
#include "common/hash.hpp"
#include "common/incarnation.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/query_parallelism.hpp"
#include "common/runtime_filter.hpp"
#include "common/serdes.hpp"
#include "common/unwind_guard.hpp"
#include "page/page.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/row_page.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/parachute.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_compression.hpp"
#include "table/tlcs_import.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/value.hpp"

#ifdef __linux__
#include <sys/mman.h>
#include <unistd.h>
#endif

namespace tinylamb {

namespace {

using Enc = TlcsColumnEncoding;
using Meta = TlcsFile::ColumnMeta;
using BlkDir = TlcsFile::BlockDirEntry;
using Chunk = TlcsFile::DecodedColumnChunk;
using DirGrpPtr = std::shared_ptr<const TlcsFile::DirGroup>;
using MmapPtr = std::shared_ptr<const platform::MemoryMap>;
using U8Span = std::span<const uint8_t>;
using U32Span = std::span<const uint32_t>;
using Budget = ProcessMemoryBudget;

// "0001" is a historical label; authoritative version is kFormatVersion.
constexpr std::string_view kTlcsMagic = "TLCS0001";
constexpr size_t kTlcsHeaderBytes = 72;
constexpr size_t kWriteBufferCap = size_t{1} << 20;
constexpr page_id_t kMaxFlatPageId = 16'777'216ULL;
constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
constexpr double kDblInf = std::numeric_limits<double>::infinity();

Status Corrupt(const char* m) { return StatusError(StatusCode::kCorrupt, m); }
Status BadArg(const char* m) {
  return StatusError(StatusCode::kInvalidArgument, m);
}
Status IoErr(const std::string& m) {
  return StatusError(StatusCode::kIOError, m);
}
Status Require(bool ok, const char* m) {
  return ok ? Status::kSuccess : Corrupt(m);
}
constexpr bool InWindow(uint64_t off, uint64_t sz, uint64_t limit) noexcept {
  return sz == 0 || (off <= limit && sz <= limit - off);
}
constexpr size_t SatAdd(size_t a, size_t b) noexcept {
  return std::numeric_limits<size_t>::max() - a < b
             ? std::numeric_limits<size_t>::max()
             : a + b;
}
constexpr size_t SatMul(size_t a, size_t b) noexcept {
  return (a != 0 && std::numeric_limits<size_t>::max() / a < b)
             ? std::numeric_limits<size_t>::max()
             : a * b;
}
constexpr bool IsByteStringType(ValueType t) noexcept {
  return t == ValueType::kVarChar || t == ValueType::kBytes;
}
constexpr bool IsIntLikeType(ValueType t) noexcept {
  return t == ValueType::kInt64 || t == ValueType::kDate ||
         t == ValueType::kTime;
}
constexpr bool IsTimestampType(ValueType t) noexcept {
  return t == ValueType::kTimestamp || t == ValueType::kDatetime;
}
constexpr bool IsDec64Kind(LSTableDecimalKind k) noexcept {
  return k == LSTableDecimalKind::kDec64;
}
constexpr bool IsDec128Kind(LSTableDecimalKind k) noexcept {
  return k == LSTableDecimalKind::kDec128;
}
constexpr bool IsInt64Storage(ValueType t, LSTableDecimalKind k) noexcept {
  return IsIntLikeType(t) || (t == ValueType::kNumeric && IsDec64Kind(k));
}
constexpr bool IsTlcsSupportedColumnType(ValueType t) noexcept {
  return IsIntLikeType(t) || t == ValueType::kDouble || IsTimestampType(t) ||
         t == ValueType::kNumeric || IsByteStringType(t);
}

std::optional<uint64_t> ParseU64Env(const char* name, bool trim_tail) noexcept {
  const char* env = ::tinylamb::platform::GetEnv(name);
  if (env == nullptr || (trim_tail && *env == '\0')) {
    return std::nullopt;
  }
  std::string_view s(env);
  const size_t a = s.find_first_not_of(" \t\n\r\v\f");
  if (a == std::string_view::npos) {
    return std::nullopt;
  }
  s.remove_prefix(a);
  if (trim_tail) {
    s = s.substr(0, s.find_last_not_of(" \t\n\r\v\f") + 1);
  }
  if (s.starts_with('+')) {
    s.remove_prefix(1);
  }
  uint64_t v = 0;
  const auto [e, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
  return (ec == std::errc{} && e == s.data() + s.size())
             ? std::optional<uint64_t>(v)
             : std::nullopt;
}

// Latches a TlcsFile kColumnar reclaim hook skipped on this thread because
// another thread held them. Hooks never block (docs/lock_order.md), so a pass
// can come up short while a peer is mid-eviction on the same file; this
// counter tells that pass apart from one that found nothing to evict.
thread_local uint64_t tl_contended_reclaim_skips = 0;

void NoteContendedReclaimSkip() noexcept { ++tl_contended_reclaim_skips; }

// kColumnar TryReserveWithReclaim for TlcsFile pins that retries, with bounded
// backoff, a pass that failed only because of peer threads: some TlcsFile hook
// skipped a latch another thread held (once that holder finishes, the retry
// sees its freed bytes or evicts what was skipped), or kColumnar bytes were
// released or reclaimed during the pass (ColumnarReleaseEpoch() moved) yet a
// peer consumed them while evictable cache bytes remain. A pass that made no
// such progress (nothing evicted or released, an injected failure, or
// reclaimable hints the hooks could not act on) fails at once. Call with no
// TlcsFile lock held (as for every TryReserveWithReclaim); hooks never
// re-enter, so a skipped latch is never held by this thread.
bool ReserveColumnarWithReclaim(size_t bytes, Status* status_out) {
  constexpr uint32_t kMaxRetries = 64;
  constexpr uint32_t kYieldRetries = 2;
  auto& budget = Budget::Global();
  for (uint32_t attempt = 0;; ++attempt) {
    const uint64_t skips_before = tl_contended_reclaim_skips;
    const uint64_t epoch_before = budget.ColumnarReleaseEpoch();
    if (budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar, bytes,
                                     status_out)) {
      return true;
    }
    const bool progress = tl_contended_reclaim_skips != skips_before ||
                          (budget.ColumnarReleaseEpoch() != epoch_before &&
                           budget.ReclaimableColumnarBytesEstimate() >= bytes);
    if (attempt >= kMaxRetries || !progress) {
      return false;
    }
    if (Status st = Transaction::CheckThreadStatementTimeout(); !st.ok()) {
      if (status_out != nullptr) {
        *status_out = st;
      }
      return false;
    }
    if (attempt < kYieldRetries) {
      std::this_thread::yield();
    } else {
      const uint32_t shift = std::min<uint32_t>(attempt - kYieldRetries, 6);
      std::this_thread::sleep_for(
          std::chrono::microseconds(std::min<uint32_t>(1000, 25U << shift)));
    }
  }
}

size_t EffectiveColPoolMax() noexcept {
  const auto& b = Budget::Global();
  return std::min(b.ColumnarPoolLimit(),
                  b.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar));
}
size_t PointReadCacheLimitBytes() noexcept {
  return std::min<size_t>(
      size_t{64} << 20,
      std::max<size_t>(size_t{4} << 20, EffectiveColPoolMax() / 8));
}
size_t DirCacheLimitBytes() noexcept {
  return std::min<size_t>(
      size_t{512} << 20,
      std::max<size_t>(size_t{512} << 10, EffectiveColPoolMax() / 4));
}

void AdviseHugePages(void* ptr, size_t bytes) noexcept {
#if defined(__linux__) && defined(MADV_HUGEPAGE)
  if (ptr == nullptr || bytes < (size_t{4} << 20)) {
    return;
  }
  const long sp = ::sysconf(_SC_PAGESIZE);
  const size_t pg = sp > 0 ? static_cast<size_t>(sp) : 4096U;
  void* al = ptr;
  size_t av = bytes;
  if (std::align(pg, pg, al, av) != nullptr && (av & ~(pg - 1)) >= pg) {
    (void)::madvise(al, av & ~(pg - 1), MADV_HUGEPAGE);
  }
#else
  (void)ptr;
  (void)bytes;
#endif
}

alignas(64) std::atomic<bool> g_tlcs_telemetry_enabled{false};
alignas(64) std::atomic<uint64_t> g_tlcs_decode_calls{0};
alignas(64) std::mutex g_tlcs_col_access_mu;
TlcsFile::ColumnAccessTelemetry g_tlcs_col_access{};

void RecordTelemetry(slot_t col, int kind, uint64_t rows,
                     uint64_t bytes) noexcept {
  if (!g_tlcs_telemetry_enabled.load(std::memory_order_relaxed)) [[likely]] {
    return;
  }
  std::scoped_lock lk(g_tlcs_col_access_mu);
  auto& c = col < TlcsFile::kTelemetryMaxColumns ? g_tlcs_col_access.by_col[col]
                                                 : g_tlcs_col_access.overflow;
  if (kind == 0) {
    ++c.block_decode_calls;
    c.block_decoded_rows += rows;
    c.block_decoded_bytes += bytes;
  } else if (kind == 1) {
    ++c.point_decode_calls;
    c.point_decoded_rows += rows;
    c.point_decoded_bytes += bytes;
  } else {
    ++c.raw_region_reads;
    c.raw_region_bytes += bytes;
  }
}

void RecordTlcsBlockDecode(slot_t c, uint64_t r, uint64_t b) noexcept {
  RecordTelemetry(c, 0, r, b);
}
void RecordTlcsPointDecode(slot_t c, uint64_t r, uint64_t b) noexcept {
  RecordTelemetry(c, 1, r, b);
}
void RecordTlcsRawRegionRead(slot_t c, uint64_t b) noexcept {
  RecordTelemetry(c, 2, 0, b);
}

uint64_t CachedPhysicalMemoryBytes() noexcept {
  static const uint64_t kPhys = platform::PhysicalMemoryBytes();
  return kPhys;
}

uint64_t ComputeMapOnlyCap(uint64_t budget_limit, uint64_t effective_col_max,
                           std::optional<uint64_t> env_limit) noexcept {
  const uint64_t mcap =
      std::min(effective_col_max / 2,
               env_limit.value_or(TlcsFile::kDefaultResidentMmapLimitBytes));
  if (env_limit.has_value()) {
    return mcap;
  }
  if constexpr (sizeof(void*) >= 8) {
    (void)budget_limit;
    // Read-only PROT_READ mmap consumes only virtual address space until
    // touched; clean file-backed pages are reclaimed by the OS and via
    // AdviseDontNeed under RSS pressure, so 64-bit builds avoid dropping large
    // files (or budget_limit == 0) onto unmapped pread.
    return mcap == 0 ? 0
                     : std::max<uint64_t>(
                           mcap, TlcsFile::kDefaultMapOnlyMmapLimitBytes);
  }
  return budget_limit == 0 ? mcap : std::max<uint64_t>(mcap, budget_limit / 2);
}

uint64_t ComputeEagerResidentCap(uint64_t effective_col_max, uint64_t col_used,
                                 std::optional<uint64_t> env_limit) noexcept {
  const uint64_t mmap_cap = std::min<uint64_t>(
      effective_col_max / 2,
      env_limit.value_or(TlcsFile::kDefaultResidentMmapLimitBytes));
  if (env_limit.has_value()) {
    return mmap_cap;
  }
  // Keep synchronous all-column decode on TlcsFile::Open modest so large
  // multi-column tables stay on-demand (64 MiB at <=4 GiB limit, 128 MiB at
  // 16 GiB limit with col_max=8 GiB), while scaling up toward
  // kDefaultResidentMmapLimitBytes on larger-memory hosts.
  const uint64_t headroom =
      effective_col_max > col_used ? effective_col_max - col_used : 0;
  const uint64_t scaled =
      std::max<uint64_t>(TlcsFile::kEagerResidentFileBytes, headroom / 64);
  return std::min(mmap_cap, scaled);
}

template <typename T>
void AppendLe(std::string& dst, T v) {
  if constexpr (sizeof(T) == 1) {
    dst.push_back(static_cast<char>(v));
  } else if constexpr (sizeof(T) == 2) {
    const uint16_t le = htole16(std::bit_cast<uint16_t>(v));
    dst.append(reinterpret_cast<const char*>(&le), 2);
  } else if constexpr (sizeof(T) == 4) {
    const uint32_t le = htole32(std::bit_cast<uint32_t>(v));
    dst.append(reinterpret_cast<const char*>(&le), 4);
  } else {
    static_assert(sizeof(T) == 8);
    const uint64_t le = htole64(std::bit_cast<uint64_t>(v));
    dst.append(reinterpret_cast<const char*>(&le), 8);
  }
}
template <typename... Args>
void AppendAll(std::string& dst, Args... args) {
  (AppendLe(dst, args), ...);
}

template <typename T>
bool ReadLe(U8Span src, size_t* pos, T* out) {
  if (*pos + sizeof(T) > src.size()) {
    return false;
  }
  if constexpr (sizeof(T) == 1) {
    *out = static_cast<T>(src[*pos]);
  } else if constexpr (sizeof(T) == 2) {
    uint16_t le = 0;
    std::memcpy(&le, src.data() + *pos, 2);
    *out = std::bit_cast<T>(le16toh(le));
  } else if constexpr (sizeof(T) == 4) {
    uint32_t le = 0;
    std::memcpy(&le, src.data() + *pos, 4);
    *out = std::bit_cast<T>(le32toh(le));
  } else {
    static_assert(sizeof(T) == 8);
    uint64_t le = 0;
    std::memcpy(&le, src.data() + *pos, 8);
    *out = std::bit_cast<T>(le64toh(le));
  }
  *pos += sizeof(T);
  return true;
}
template <typename... Args>
bool ReadAll(U8Span src, size_t* pos, Args*... outs) {
  return (ReadLe(src, pos, outs) && ...);
}
uint32_t ReadLe32(const void* p) noexcept {
  uint32_t le = 0;
  std::memcpy(&le, p, 4);
  return le32toh(le);
}
uint64_t ReadLe64(const void* p) noexcept {
  uint64_t le = 0;
  std::memcpy(&le, p, 8);
  return le64toh(le);
}

enum class IoOp : uint8_t { kWriteSeq, kPwrite, kPread };

Status IoAllFd(IoOp op, int fd, void* buf, size_t len, uint64_t off) {
  auto* p = static_cast<uint8_t*>(buf);
  for (size_t done = 0; done < len;) {
    const ssize_t n = op == IoOp::kWriteSeq
                          ? platform::Write(fd, p + done, len - done)
                      : op == IoOp::kPwrite
                          ? platform::Pwrite(fd, p + done, len - done,
                                             static_cast<int64_t>(off + done))
                          : platform::Pread(fd, p + done, len - done,
                                            static_cast<int64_t>(off + done));
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return IoErr(std::string(op == IoOp::kWriteSeq ? "TLCS write failed: "
                               : op == IoOp::kPwrite ? "tlcs pwrite failed: "
                                                     : "tlcs pread failed: ") +
                   ::tinylamb::platform::StrError(errno));
    }
    if (n == 0) {
      return op == IoOp::kPread
                 ? Corrupt("unexpected EOF reading tlcs")
                 : IoErr(op == IoOp::kWriteSeq ? "TLCS write returned 0"
                                               : "tlcs pwrite returned 0");
    }
    done += static_cast<size_t>(n);
  }
  return Status::kSuccess;
}
Status WriteAllFd(int fd, const void* d, size_t n) {
  return IoAllFd(IoOp::kWriteSeq, fd, const_cast<void*>(d), n, 0);
}
Status PwriteAllFd(int fd, const void* d, size_t n, uint64_t off) {
  return IoAllFd(IoOp::kPwrite, fd, const_cast<void*>(d), n, off);
}
constexpr size_t kMinRawExtentBytes = size_t{1} << 20;  // 1 MiB
constexpr size_t kMaxRawExtentBytes = size_t{4} << 20;  // 4 MiB
constexpr size_t kMaxRawExtentEntries = 32;
constexpr size_t kMaxRawExtentCacheBytes = size_t{32} << 20;  // 32 MiB

size_t RawExtentCacheLimitBytes() noexcept {
  if (Budget::Global().AlwaysSpillEnabled()) {
    return 0;
  }
  const size_t cap =
      std::min<size_t>(kMaxRawExtentCacheBytes, EffectiveColPoolMax() / 8);
  return cap >= kMinRawExtentBytes ? cap : 0;
}

struct PinnedRawExtent {
  std::shared_ptr<const void> owner;
  const uint8_t* data{nullptr};
  uint64_t off{0};
  uint32_t len{0};

  [[nodiscard]] bool Covers(uint64_t o, uint64_t sz) const noexcept {
    return data != nullptr && o >= off && InWindow(o - off, sz, len);
  }
};

size_t TargetRawExtentBytes(uint8_t seq_hits, uint64_t min_need,
                            size_t cache_cap) noexcept {
  if (seq_hits == 0 || cache_cap < kMinRawExtentBytes || min_need == 0 ||
      min_need > kMaxRawExtentBytes) {
    return 0;
  }
  const size_t ramp = kMinRawExtentBytes << std::min<uint8_t>(seq_hits - 1, 2);
  const size_t want = std::max<size_t>(ramp, static_cast<size_t>(min_need));
  return std::min<size_t>(want,
                          std::min<size_t>(kMaxRawExtentBytes, cache_cap));
}

bool ComputeBlockSpan(const BlkDir& blk, uint64_t fsize, uint64_t* lo_out,
                      uint64_t* hi_out) noexcept {
  uint64_t lo = std::numeric_limits<uint64_t>::max();
  uint64_t hi = 0;
  for (const auto& cm : blk.columns) {
    auto add = [&](uint64_t o, uint64_t sz) noexcept {
      if (sz > 0 && InWindow(o, sz, fsize)) {
        lo = std::min(lo, o);
        hi = std::max(hi, o + sz);
      }
    };
    if (cm.has_null) {
      add(cm.nulls_offset, cm.nulls_size);
    }
    add(cm.data_offset, cm.data_size);
    add(cm.aux_offset, cm.aux_size);
  }
  if (lo == std::numeric_limits<uint64_t>::max() || hi <= lo) {
    return false;
  }
  *lo_out = lo;
  *hi_out = hi;
  return true;
}

bool IsTransientPreadErrno(int err) noexcept {
  switch (err) {
#ifdef EAGAIN
    case EAGAIN:
#endif
#if defined(EWOULDBLOCK) && (!defined(EAGAIN) || EWOULDBLOCK != EAGAIN)
    case EWOULDBLOCK:
#endif
#ifdef EBUSY
    case EBUSY:
#endif
#ifdef ETIMEDOUT
    case ETIMEDOUT:
#endif
#ifdef EIO
    case EIO:
#endif
#ifdef ECONNRESET
    case ECONNRESET:
#endif
      return true;
    default:
      return false;
  }
}

Status SleepForRetryInterruptible(uint32_t total_ms) noexcept {
  constexpr uint32_t kSliceMs = 5;
  uint32_t rem = total_ms;
  while (rem > 0) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const uint32_t step = std::min(rem, kSliceMs);
    std::this_thread::sleep_for(std::chrono::milliseconds(step));
    rem -= step;
  }
  return Transaction::CheckThreadStatementTimeout();
}

template <typename Fn>
Status PreadAllWithFn(size_t len, uint64_t off, void* buf, Fn&& pread_fn) {
  constexpr uint32_t kMaxTransientRetries = 5;
  auto* p = static_cast<uint8_t*>(buf);
  uint32_t transient_retries = 0;
  for (size_t done = 0; done < len;) {
    int err = 0;
    const int64_t n = pread_fn(p + done, len - done, off + done, &err);
    if (n < 0) {
      if (err == EINTR) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        continue;
      }
      if (IsTransientPreadErrno(err) &&
          transient_retries < kMaxTransientRetries) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        const uint32_t jitter = static_cast<uint32_t>(
            SplitMix64Finalizer(off ^ done ^ transient_retries) & 3ULL);
        const uint32_t backoff_ms = (2U << transient_retries) + jitter;
        ++transient_retries;
        RETURN_IF_FAIL(SleepForRetryInterruptible(backoff_ms));
        continue;
      }
      return IoErr(std::string("tlcs pread failed: ") +
                   ::tinylamb::platform::StrError(err));
    }
    if (n == 0) {
      return Corrupt("unexpected EOF reading tlcs");
    }
    if (static_cast<uint64_t>(n) > len - done) {
      return IoErr("tlcs pread returned more bytes than requested");
    }
    done += static_cast<size_t>(n);
  }
  return Status::kSuccess;
}

Status PreadAllFd(int fd, void* d, size_t n, uint64_t off) {
  return PreadAllWithFn(
      n, off, d,
      [fd](void* dst, size_t cnt, uint64_t o, int* err_out) -> int64_t {
        const ssize_t r =
            platform::Pread(fd, dst, cnt, static_cast<int64_t>(o));
        if (r < 0) {
          *err_out = errno;
        }
        return static_cast<int64_t>(r);
      });
}

class BufferedSeqWriter {
 public:
  explicit BufferedSeqWriter(int fd, uint64_t off) : fd_(fd), off_(off) {
    buf_.reserve(kWriteBufferCap);
  }
  Status Append(const void* data, size_t len) {
    if (len == 0) {
      return Status::kSuccess;
    }
    const auto* ptr = static_cast<const uint8_t*>(data);
    if (len >= kWriteBufferCap) {
      RETURN_IF_FAIL(Flush());
      RETURN_IF_FAIL(WriteAllFd(fd_, ptr, len));
      off_ += len;
      return Status::kSuccess;
    }
    if (buf_.size() + len > kWriteBufferCap) {
      RETURN_IF_FAIL(Flush());
    }
    buf_.insert(buf_.end(), ptr, ptr + len);
    off_ += len;
    return Status::kSuccess;
  }
  Status AlignTo8() {
    static constexpr std::array<uint8_t, 8> kZ{};
    const auto rem = static_cast<size_t>(off_ & 7ULL);
    return rem == 0 ? Status::kSuccess : Append(kZ.data(), 8 - rem);
  }
  Status Flush() {
    if (!buf_.empty()) {
      RETURN_IF_FAIL(WriteAllFd(fd_, buf_.data(), buf_.size()));
      buf_.clear();
    }
    return Status::kSuccess;
  }
  [[nodiscard]] uint64_t Offset() const noexcept { return off_; }

 private:
  int fd_{-1};
  uint64_t off_{0};
  std::vector<uint8_t> buf_;
};

uint64_t HashU64(uint64_t z) noexcept {
  const uint64_t h = SplitMix64Finalizer(z);
  return h == 0 ? 1ULL : h;
}
uint64_t HashSv(std::string_view sv) noexcept {
  uint64_t h = 0xcbf29ce484222325ULL;
  for (const char ch : sv) {
    h = (h ^ static_cast<unsigned char>(ch)) * 0x100000001b3ULL;
  }
  return h == 0 ? 1ULL : h;
}

class OnlineColumnDict {
 public:
  void Init(ValueType type, bool is_unsigned) {
    type_ = type;
    if ((is_unsigned && type == ValueType::kInt64) || IsTimestampType(type) ||
        type == ValueType::kNumeric) {
      overflowed_ = true;
    }
  }
  [[nodiscard]] bool Overflowed() const noexcept { return overflowed_; }
  void MarkOverflow() noexcept { overflowed_ = true; }

  bool TryEncodeNumeric(bool is_double, const int64_t* vals,
                        const uint8_t* nulls, size_t n, bool has_null,
                        std::vector<uint8_t>* codes_out) {
    if (overflowed_ || n == 0) {
      return false;
    }
    codes_out->resize(n);
    const size_t saved = int_entries_.size();
    bool has_prev = false;
    int64_t prev_k = 0;
    uint8_t prev_c = 0;
    for (size_t r = 0; r < n; ++r) {
      if (has_null && nulls != nullptr && nulls[r] != 0) {
        (*codes_out)[r] = LSTableColumnDictionary::kNullCode;
        continue;
      }
      int64_t key = vals[r];
      if (is_double) {
        const auto d = std::bit_cast<double>(key);
        if (std::isnan(d) || (d == 0.0 && std::signbit(d))) {
          return Rollback(int_entries_, saved);
        }
        key = d == 0.0 ? int64_t{0} : key;
      }
      if (!has_prev || key != prev_k) {
        const uint64_t h = HashU64(static_cast<uint64_t>(key));
        if (!LookupOrInsert(
                int_entries_, h,
                [&](uint8_t c) { return int_entries_[c] == key; },
                [&] { int_entries_.push_back(key); }, saved, &prev_c)) {
          return false;
        }
        prev_k = key;
        has_prev = true;
      }
      (*codes_out)[r] = prev_c;
    }
    if (int_entries_.empty()) {
      return false;
    }
    used_in_any_block_ = true;
    return true;
  }

  bool TryEncodeBlockVarChar(const uint8_t* bytes, const uint32_t* ends,
                             const uint8_t* nulls, size_t n, bool has_null,
                             std::vector<uint8_t>* codes_out) {
    if (overflowed_ || n == 0) {
      return false;
    }
    codes_out->resize(n);
    const size_t saved = str_entries_.size();
    bool has_prev = false;
    std::string_view prev_k;
    uint8_t prev_c = 0;
    for (size_t r = 0; r < n; ++r) {
      if (has_null && nulls != nullptr && nulls[r] != 0) {
        (*codes_out)[r] = LSTableColumnDictionary::kNullCode;
        continue;
      }
      const uint32_t b = r == 0 ? 0U : ends[r - 1];
      const std::string_view sv(reinterpret_cast<const char*>(bytes) + b,
                                ends[r] - b);
      if (sv.size() > (size_t{1} << 20)) {
        return Rollback(str_entries_, saved);
      }
      if (!has_prev || sv != prev_k) {
        const uint64_t h = HashSv(sv);
        if (!LookupOrInsert(
                str_entries_, h,
                [&](uint8_t c) { return str_entries_[c] == sv; },
                [&] { str_entries_.emplace_back(sv); }, saved, &prev_c)) {
          return false;
        }
        prev_k = sv;
        has_prev = true;
      }
      (*codes_out)[r] = prev_c;
    }
    if (str_entries_.empty()) {
      return false;
    }
    used_in_any_block_ = true;
    return true;
  }

  void Finalize(LSTableColumnDictionary* d, TlcsDictKind* kind) const {
    *d = LSTableColumnDictionary{};
    if (!used_in_any_block_) {
      *kind = TlcsDictKind::kNone;
      return;
    }
    *kind = overflowed_ ? TlcsDictKind::kPartialFrozen
                        : TlcsDictKind::kCompleteNarrow;
    d->dict_id = NextDictionaryId();
    d->value_type = type_;
    d->active = !overflowed_;
    if (IsIntLikeType(type_)) {
      d->int_entries = int_entries_;
      d->bytewise_equality = !int_entries_.empty();
    } else if (type_ == ValueType::kDouble) {
      d->double_entries.reserve(int_entries_.size());
      for (int64_t bits : int_entries_) {
        d->double_entries.push_back(std::bit_cast<double>(bits));
      }
      d->bytewise_equality = !d->double_entries.empty();
    } else if (IsByteStringType(type_)) {
      d->entries = str_entries_;
      d->codes_follow_string_order =
          std::adjacent_find(d->entries.begin(), d->entries.end(),
                             [](const std::string& a, const std::string& b) {
                               return CompareVarCharForOrderBy(a, b, false) >=
                                      0;
                             }) == d->entries.end();
      bool all_sb = !overflowed_;
      for (size_t i = 0; i < d->entries.size(); ++i) {
        if (d->entries[i].size() == 1) {
          d->single_byte_chars[i] = static_cast<uint8_t>(d->entries[i][0]);
        } else {
          all_sb = false;
        }
      }
      d->all_single_byte = all_sb;
      d->ComputeAsciiOnly();
      auto mk = [&](uint32_t c) {
        Value v;
        v.type = ValueType::kVarChar;
        v.value.varchar_value = d->entries[c];
        return v;
      };
      auto vh = [&](uint32_t c) { return std::hash<Value>()(mk(c)); };
      auto ve = [&](uint32_t a, uint32_t b) { return mk(a) == mk(b); };
      std::unordered_set<uint32_t, decltype(vh), decltype(ve)> peers(
          d->entries.size(), vh, ve);
      d->bytewise_equality = true;
      for (uint32_t i = 0; i < d->entries.size(); ++i) {
        if (!peers.insert(i).second) {
          d->bytewise_equality = false;
          break;
        }
      }
    }
  }

 private:
  template <typename Vec>
  bool Rollback(Vec& entries, size_t saved) {
    entries.resize(saved);
    overflowed_ = true;
    return false;
  }

  template <typename Vec, typename EqFn, typename PushFn>
  bool LookupOrInsert(Vec& entries, uint64_t h, EqFn&& eq, PushFn&& push,
                      size_t saved, uint8_t* code_out) {
    for (size_t s = static_cast<size_t>(h) & 511U;; s = (s + 1) & 511U) {
      if (slots_[s].hash == 0) {
        if (entries.size() >= LSTableColumnDictionary::kMaxEntries) {
          return Rollback(entries, saved);
        }
        *code_out = static_cast<uint8_t>(entries.size());
        slots_[s] = {.hash = h, .code = *code_out};
        push();
        return true;
      }
      if (slots_[s].hash == h && eq(slots_[s].code)) {
        *code_out = slots_[s].code;
        return true;
      }
    }
  }

  struct Slot {
    uint64_t hash{0};
    uint8_t code{0};
  };
  ValueType type_{ValueType::kNull};
  bool overflowed_{false}, used_in_any_block_{false};
  std::array<Slot, 512> slots_{};
  std::vector<int64_t> int_entries_;
  std::vector<std::string> str_entries_;
};

struct StreamingColSynopsis {
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  bool has_null{false};
  bool is_monotonic{false};
  bool is_unique_nonnull{false};
  bool is_identity_1_to_n{false};
  bool have_prev{false};
  int64_t prev{0};
  uint64_t expected_id{1};
  int64_t min_int{kI64Max};
  int64_t max_int{kI64Min};

  void Init(ValueType vt, bool u) noexcept {
    type = vt;
    is_unsigned = u;
    const bool track_int = IsIntLikeType(vt) && !u;
    is_monotonic = track_int;
    is_unique_nonnull = track_int;
    is_identity_1_to_n = (vt == ValueType::kInt64) && !u;
  }

  void AddNull() noexcept {
    has_null = true;
    is_monotonic = false;
    is_unique_nonnull = false;
    is_identity_1_to_n = false;
  }

  void AddInt(int64_t iv) noexcept {
    if (!IsIntLikeType(type) || is_unsigned) {
      return;
    }
    min_int = std::min(min_int, iv);
    max_int = std::max(max_int, iv);
    if (is_monotonic) {
      if (have_prev) {
        if (iv < prev) {
          is_monotonic = false;
          is_unique_nonnull = false;
          is_identity_1_to_n = false;
        } else if (iv == prev) {
          is_unique_nonnull = false;
          is_identity_1_to_n = false;
        }
      }
      if (is_identity_1_to_n && std::cmp_not_equal(iv, expected_id)) {
        is_identity_1_to_n = false;
      }
      ++expected_id;
      prev = iv;
      have_prev = true;
    }
  }

  [[nodiscard]] TlcsFile::ColumnSynopsis Finish(
      uint64_t total_rows) const noexcept {
    TlcsFile::ColumnSynopsis out;
    out.has_null = has_null;
    if (total_rows > 0 && IsIntLikeType(type) && !is_unsigned) {
      out.is_monotonic = is_monotonic;
      out.is_unique_nonnull = is_unique_nonnull;
      out.is_identity_1_to_n = is_identity_1_to_n;
      out.min_int = min_int;
      out.max_int = max_int;
    }
    return out;
  }
};

bool ForceSchemeMatchesColumnType(const char* forced_scheme, ValueType type,
                                  LSTableDecimalKind dec_kind) noexcept {
  if (forced_scheme == nullptr || forced_scheme[0] == '\0') {
    return false;
  }
  const bool is_i64 = IsInt64Storage(type, dec_kind);
  const std::string_view name(forced_scheme);
  if (name == "FSST") {
    return IsByteStringType(type);
  }
  if (name == "CONST" || name == "DICT" || name == "OPDICT" ||
      name == "PLAIN") {
    return IsByteStringType(type) || is_i64 || type == ValueType::kDouble;
  }
  if (name == "ALP" || name == "CHIMP128") {
    return type == ValueType::kDouble;
  }
  if (name == "DELTAFP" || name == "BITWEAVE") {
    return is_i64;
  }
  if (name == "RLE" || name == "FORBP" || name == "FOR_BP" || name == "FORBA") {
    return is_i64 || type == ValueType::kDouble;
  }
  return false;
}

std::optional<Enc> ParseForcedTlcsScheme() noexcept {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_SCHEME");
  if (env == nullptr || *env == '\0') {
    return std::nullopt;
  }
  std::string k;
  for (const char c : std::string_view(env)) {
    if (c != '_') {
      k.push_back(
          static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
    }
  }
  static constexpr std::array<std::pair<std::string_view, Enc>, 17> kMap{{
      {"constnull", Enc::kConstNull},
      {"narrowdict", Enc::kNarrowDict},
      {"for", Enc::kFor},
      {"rawdouble", Enc::kRawDouble},
      {"varchar", Enc::kVarChar},
      {"rawvarchar", Enc::kVarChar},
      {"temporaltext", Enc::kTemporalText},
      {"varcharfrontdict", Enc::kVarCharFrontDict},
      {"frontdict", Enc::kVarCharFrontDict},
      {"bitpackedfor", Enc::kBitPackedFor},
      {"xordouble", Enc::kXorDouble},
      {"varcharphrasetable", Enc::kVarCharPhraseTable},
      {"phrasetable", Enc::kVarCharPhraseTable},
      {"zstdvarchar", Enc::kZstdVarChar},
      {"zstdnumeric", Enc::kZstdNumeric},
      {"paxnativenumeric", Enc::kPaxNativeNumeric},
      {"paxnativevarchar", Enc::kPaxNativeVarChar},
  }};
  const std::string_view sv =
      (!k.empty() && k.front() == 'k') ? std::string_view(k).substr(1) : k;
  for (const auto& [name, enc] : kMap) {
    if (sv == name) {
      return enc;
    }
  }
  return std::nullopt;
}

bool DisableCompressionFromEnv() noexcept {
  const char* env =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_TLCS_COMPRESSION");
  return env != nullptr;
}
bool DisablePaxNativeFromEnv() noexcept {
  const char* env =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_PAX_NATIVE_ENCODING");
  return env != nullptr && std::string_view(env) != "0";
}

struct WriterColState {
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  LSTableDecimalSpec decimal{};
  OnlineColumnDict dict;
  StreamingColSynopsis synopsis;
  PaxColumnSchemeHint pax_hint{};
};

struct WriterColBuf {
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  bool has_null{false};
  bool has_nonnull{false};
  bool has_min_max{false};
  bool has_double_min_max{false};
  bool has_nan{false};
  bool all_single_byte{true};
  int64_t min_int{kI64Max};
  int64_t max_int{kI64Min};
  uint64_t umin{UINT64_MAX};
  uint64_t umax{0};
  double min_double{kDblInf};
  double max_double{-kDblInf};
  bool has_nonzero_nanos{false};
  bool has_wide_dec128{false};
  std::vector<uint8_t> nulls;
  std::vector<int64_t> ints;
  std::vector<TimestampValue> timestamps;
  std::vector<LSTableDecimal128> decimals128;
  std::vector<uint8_t> vbytes;
  std::vector<uint32_t> vends;

  void Reset(ValueType t, bool u) {
    type = t;
    is_unsigned = u;
    has_null = has_nonnull = has_min_max = has_double_min_max = has_nan = false;
    has_nonzero_nanos = false;
    has_wide_dec128 = false;
    all_single_byte = IsByteStringType(t);
    min_int = kI64Max;
    max_int = kI64Min;
    umin = UINT64_MAX;
    umax = 0;
    min_double = kDblInf;
    max_double = -kDblInf;
    nulls.clear();
    ints.clear();
    timestamps.clear();
    decimals128.clear();
    vbytes.clear();
    vends.clear();
  }

  Status AddTimestampCell(uint32_t cur_row, const Value& v, WriterColState* st,
                          StreamingStatsCollector* stats, slot_t c) {
    if (v.IsNull()) {
      stats->AddNull(c);
      if (!has_null) {
        has_null = true;
        nulls.assign(cur_row, uint8_t{0});
      }
      nulls.push_back(uint8_t{1});
      timestamps.push_back(TimestampValue{});
      st->synopsis.AddNull();
      return Status::kSuccess;
    }
    if (v.type != type || !v.value.timestamp_value.IsValid()) {
      return BadArg("tlcs invalid timestamp/datetime cell");
    }
    if (has_null) {
      nulls.push_back(uint8_t{0});
    }
    has_nonnull = true;
    TimestampValue ts = v.value.timestamp_value;
    ts.reserved = 0;
    if (ts.nanos != 0) {
      has_nonzero_nanos = true;
    }
    timestamps.push_back(ts);
    stats->AddTimestamp(c, ts);
    return Status::kSuccess;
  }

  Status AddNumericCell(uint32_t cur_row, const Value& v, WriterColState* st,
                        StreamingStatsCollector* stats, slot_t c) {
    if (v.IsNull()) {
      stats->AddNull(c);
      if (!has_null) {
        has_null = true;
        nulls.assign(cur_row, uint8_t{0});
      }
      nulls.push_back(uint8_t{1});
      if (IsDec128Kind(st->decimal.kind)) {
        decimals128.push_back(LSTableDecimal128{});
      } else {
        ints.push_back(0);
      }
      st->synopsis.AddNull();
      return Status::kSuccess;
    }
    if (v.type != ValueType::kNumeric) {
      return BadArg("tlcs invalid numeric cell");
    }
    const Numeric128& num = v.AsNumeric();
    if (num.Scale() != st->decimal.scale) {
      return StatusError(StatusCode::kNotImplemented,
                         "tlcs numeric column has non-uniform scale");
    }
    if (IsDec128Kind(st->decimal.kind)) {
      const LSTableDecimal128 bits = LSTableDecimal128::FromNumeric(num);
      if (!IsValidLSTableDecimal128(bits)) {
        return BadArg("tlcs Decimal128 value out of range");
      }
      if (has_null) {
        nulls.push_back(uint8_t{0});
      }
      has_nonnull = true;
      if (!bits.FitsInt64()) {
        has_wide_dec128 = true;
      }
      decimals128.push_back(bits);
      stats->AddNumeric(c, num);
      return Status::kSuccess;
    }
    if (st->decimal.kind != LSTableDecimalKind::kDec64) {
      return StatusError(StatusCode::kNotImplemented,
                         "tlcs unsupported numeric layout");
    }
    int64_t unscaled = 0;
    if (!FitsLSTableDecimal64(num, &unscaled)) {
      return StatusError(StatusCode::kNotImplemented,
                         "tlcs numeric value exceeds Decimal64 range");
    }
    if (has_null) {
      nulls.push_back(uint8_t{0});
    }
    has_nonnull = true;
    // Track min_int/max_int for FOR/BitPackedFor span while keeping
    // has_min_max=false so integer zone-map readers never treat scaled
    // unscaled values as raw INT64.
    min_int = std::min(min_int, unscaled);
    max_int = std::max(max_int, unscaled);
    ints.push_back(unscaled);
    stats->AddNumeric(c, num);
    return Status::kSuccess;
  }

  Status AddCell(uint32_t cur_row, bool is_null, int64_t iv,
                 std::string_view sv, WriterColState* st,
                 StreamingStatsCollector* stats, slot_t c,
                 bool is_json = false) {
    if (is_null) {
      stats->AddNull(c);
      if (!has_null) {
        has_null = true;
        nulls.assign(cur_row, uint8_t{0});
      }
      nulls.push_back(uint8_t{1});
      if (IsByteStringType(type)) {
        vends.push_back(static_cast<uint32_t>(vbytes.size()));
      } else {
        ints.push_back(0);
      }
      st->synopsis.AddNull();
      return Status::kSuccess;
    }
    if (has_null) {
      nulls.push_back(uint8_t{0});
    }
    has_nonnull = true;
    if (IsIntLikeType(type)) {
      if (type == ValueType::kTime && !IsValidTimeNanos(iv)) {
        return BadArg("tlcs TIME value out of range");
      }
      stats->AddInt(c, iv, is_unsigned);
      if (is_unsigned) {
        umin = std::min(umin, static_cast<uint64_t>(iv));
        umax = std::max(umax, static_cast<uint64_t>(iv));
        min_int = static_cast<int64_t>(umin);
        max_int = static_cast<int64_t>(umax);
      } else {
        min_int = std::min(min_int, iv);
        max_int = std::max(max_int, iv);
      }
      has_min_max = true;
      ints.push_back(iv);
      st->synopsis.AddInt(iv);
    } else if (type == ValueType::kDouble) {
      const auto dv = std::bit_cast<double>(iv);
      stats->AddDouble(c, dv);
      ints.push_back(iv);
      if (std::isnan(dv)) {
        has_nan = true;
      } else {
        min_double = std::min(min_double, dv);
        max_double = std::max(max_double, dv);
        has_double_min_max = true;
      }
    } else {
      stats->AddVarChar(c, sv, is_json);
      if (sv.size() != 1) {
        all_single_byte = false;
      }
      if (vbytes.size() > std::numeric_limits<uint32_t>::max() - sv.size()) {
        return StatusError(StatusCode::kTooBigData,
                           "TLCS block varchar bytes overflow");
      }
      vbytes.insert(vbytes.end(), sv.begin(), sv.end());
      vends.push_back(static_cast<uint32_t>(vbytes.size()));
    }
    return Status::kSuccess;
  }
};

struct WriteOpts {
  bool disable_comp{false};
  bool disable_pax{false};
  int zstd_level{3};
  std::optional<Enc> forced;
  const char* raw_force_scheme{nullptr};
};

void PackForBytes(std::span<const int64_t> vals, int64_t for_base, uint8_t fw,
                  std::vector<uint8_t>* out) {
  out->resize(vals.size() * fw);
  const auto base_u = static_cast<uint64_t>(for_base);
  for (size_t i = 0; i < vals.size(); ++i) {
    const uint64_t d = static_cast<uint64_t>(vals[i]) - base_u;
    if (fw == 1) {
      (*out)[i] = static_cast<uint8_t>(d);
    } else if (fw == 2) {
      const uint16_t le = htole16(static_cast<uint16_t>(d));
      std::memcpy(out->data() + (i * 2), &le, 2);
    } else if (fw == 4) {
      const uint32_t le = htole32(static_cast<uint32_t>(d));
      std::memcpy(out->data() + (i * 4), &le, 4);
    } else {
      const uint64_t le = htole64(d);
      std::memcpy(out->data() + (i * 8), &le, 8);
    }
  }
}

void InitColumnMeta(const WriterColBuf& col, const LSTableDecimalSpec& decimal,
                    Meta* m) noexcept {
  *m = Meta{};
  m->type = col.type;
  m->is_unsigned = col.is_unsigned;
  m->decimal_kind = decimal.kind;
  m->decimal_scale = decimal.scale;
  m->has_null = col.has_null;
  m->has_min_max = col.has_min_max;
  m->has_double_min_max = col.has_double_min_max;
  m->has_nan = col.has_nan;
  m->all_single_byte_varchar = col.has_nonnull && col.all_single_byte;
  m->min_int = col.min_int;
  m->max_int = col.max_int;
  m->min_double = col.min_double;
  m->max_double = col.max_double;
}

Status WriteColumnData(BufferedSeqWriter& w, Meta* m, Enc enc, const void* dp,
                       uint64_t ds, const void* ap = nullptr, uint64_t as = 0) {
  m->encoding = enc;
  if (ds > 0) {
    RETURN_IF_FAIL(w.AlignTo8());
    m->data_offset = w.Offset();
    m->data_size = ds;
    RETURN_IF_FAIL(w.Append(dp, ds));
  }
  if (as > 0) {
    RETURN_IF_FAIL(w.AlignTo8());
    m->aux_offset = w.Offset();
    m->aux_size = as;
    RETURN_IF_FAIL(w.Append(ap, as));
  }
  return Status::kSuccess;
}

// Attempts table-shared online dictionary encoding (`kNarrowDict`) for a
// non-empty column containing at least one non-NULL cell, updating `st.dict`
// in strict block order. Returns true when encoded (writing codes into `s1`
// unless `m->is_const_code && !opts.disable_comp`).
bool TryEncodeColumnWithDict(const WriterColBuf& col, uint32_t n,
                             const WriteOpts& opts, WriterColState& st,
                             std::vector<uint8_t>& s1, Meta* m,
                             bool* prefer_rle_out, bool* force_pax_out) {
  const uint8_t* np = col.has_null ? col.nulls.data() : nullptr;
  const bool force_pax_scheme =
      !opts.disable_comp && !opts.disable_pax &&
      ForceSchemeMatchesColumnType(opts.raw_force_scheme, col.type,
                                   st.decimal.kind);
  *force_pax_out = force_pax_scheme;
  auto allow = [&](Enc e) { return !opts.forced || *opts.forced == e; };

  // Prefer PAX-native RLE over per-row kNarrowDict codes when an auto-selected
  // integer block has long contiguous runs (avg run >= 16, at least 2 runs;
  // single-run blocks already emit 0-byte kNarrowDict const codes). Mark the
  // online dictionary overflowed so mixed blocks never claim kCompleteNarrow.
  bool prefer_rle_over_dict = false;
  if (!force_pax_scheme && !opts.disable_comp && !opts.disable_pax &&
      !opts.forced && !IsByteStringType(col.type) &&
      !IsTimestampType(col.type) && col.type != ValueType::kNumeric &&
      col.type != ValueType::kDouble && !col.is_unsigned && n >= 256U &&
      !st.dict.Overflowed()) {
    uint32_t runs = 1;
    bool prev_null = col.has_null && col.nulls[0] != 0;
    int64_t prev_val = prev_null ? 0 : col.ints[0];
    const uint32_t max_runs = n / 16U;
    for (uint32_t r = 1; r < n; ++r) {
      const bool is_null = col.has_null && col.nulls[r] != 0;
      const int64_t val = is_null ? 0 : col.ints[r];
      if (is_null != prev_null || (!is_null && val != prev_val)) {
        if (++runs > max_runs) break;
        prev_null = is_null;
        prev_val = val;
      }
    }
    if (runs >= 2U && runs <= max_runs) {
      const uint64_t rle_span = static_cast<uint64_t>(col.max_int) -
                                static_cast<uint64_t>(col.min_int);
      const unsigned bw = rle_span == 0 ? 0U : std::bit_width(rle_span);
      const uint64_t forbp_est = 8ULL + (uint64_t{n} * bw + 7ULL) / 8ULL;
      const uint64_t rle_est = 4ULL + 12ULL * runs;
      if (rle_est < forbp_est) {
        st.dict.MarkOverflow();
        prefer_rle_over_dict = true;
      }
    }
  }
  *prefer_rle_out = prefer_rle_over_dict;

  if (!prefer_rle_over_dict && !force_pax_scheme &&
      !IsTimestampType(col.type) && col.type != ValueType::kNumeric &&
      allow(Enc::kNarrowDict) && !st.dict.Overflowed()) {
    const bool ok =
        IsByteStringType(col.type)
            ? st.dict.TryEncodeBlockVarChar(col.vbytes.data(), col.vends.data(),
                                            np, n, col.has_null, &s1)
            : st.dict.TryEncodeNumeric(col.type == ValueType::kDouble,
                                       col.ints.data(), np, n, col.has_null,
                                       &s1);
    if (ok) {
      for (uint32_t r = 0; r < n; ++r) {
        if (col.has_null && col.nulls[r] != 0) {
          continue;
        }
        const uint32_t c = s1[r];
        m->dict_mask[c >> 6] |= uint64_t{1} << (c & 63U);
        m->min_code = std::min(m->min_code, c);
        m->max_code = std::max(m->max_code, c);
      }
      if (m->min_code <= m->max_code) {
        m->has_code_min_max = true;
        if (!col.has_null && m->min_code == m->max_code) {
          m->is_const_code = true;
          m->const_code = m->min_code;
        }
      }
      return true;
    }
  }
  return false;
}

template <typename EmitFn>
Status EncodeColumnNonDict(const WriterColBuf& col, uint32_t n,
                           const LSTableDecimalSpec& decimal,
                           const WriteOpts& opts, bool prefer_rle_over_dict,
                           bool force_pax_scheme, PaxColumnSchemeHint* pax_hint,
                           std::vector<uint8_t>& s1, std::vector<uint8_t>& s2,
                           Meta* m, EmitFn&& write_data) {
  const uint8_t* np = col.has_null ? col.nulls.data() : nullptr;
  auto allow = [&](Enc e) { return !opts.forced || *opts.forced == e; };

  Enc best_enc{};
  uint64_t best_sz = 0;
  std::vector<uint8_t> best_buf;
  auto pick = [&](Enc e, bool le_ok) {
    if (opts.forced == e ||
        (le_ok ? s2.size() <= best_sz : s2.size() < best_sz)) {
      best_enc = e;
      best_sz = s2.size();
      best_buf.swap(s2);
    }
  };

  if (IsTimestampType(col.type)) {
    // TLCS v4 SoA layout: n * LE int64 seconds, followed by n * LE uint32 nanos
    // when any non-NULL row carries a non-zero sub-second component.
    const uint8_t sub = col.has_nonzero_nanos ? uint8_t{12} : uint8_t{8};
    s1.resize(size_t{n} * sub);
    uint8_t* const sec_dst = s1.data();
    uint8_t* const ns_dst = s1.data() + (size_t{n} * 8);
    for (uint32_t r = 0; r < n; ++r) {
      const bool is_null = col.has_null && col.nulls[r] != 0;
      const uint64_t sec_le =
          htole64(is_null ? uint64_t{0}
                          : static_cast<uint64_t>(col.timestamps[r].seconds));
      std::memcpy(sec_dst + (size_t{r} * 8), &sec_le, sizeof(sec_le));
      if (sub == 12) {
        const uint32_t ns_le =
            htole32(is_null ? uint32_t{0}
                            : static_cast<uint32_t>(col.timestamps[r].nanos));
        std::memcpy(ns_dst + (size_t{r} * 4), &ns_le, sizeof(ns_le));
      }
    }
    m->for_base = 0;
    m->for_width = sub;
    if (((!opts.disable_comp && opts.forced != Enc::kFor) ||
         opts.forced == Enc::kZstdNumeric) &&
        tlcs_compression::TryCompressZstdFrame(
            s1, static_cast<uint8_t>(Enc::kFor), sub, opts.zstd_level, &s2) &&
        (opts.forced == Enc::kZstdNumeric || s2.size() < s1.size())) {
      m->for_width = 0;
      return write_data(Enc::kZstdNumeric, s2.data(), s2.size());
    }
    return write_data(Enc::kFor, s1.data(), s1.size());
  }

  if (IsDec128Kind(decimal.kind)) {
    // TLCS v4 Decimal128 SoA layout: n * LE uint64 lo (sign-extended from
    // int64 on decode when sub == 8), followed by n * LE int64 hi when any
    // non-NULL row falls outside signed int64 (sub == 16).
    const uint8_t sub = col.has_wide_dec128 ? uint8_t{16} : uint8_t{8};
    s1.resize(size_t{n} * sub);
    uint8_t* const lo_dst = s1.data();
    uint8_t* const hi_dst = s1.data() + (size_t{n} * 8);
    for (uint32_t r = 0; r < n; ++r) {
      const bool is_null = col.has_null && col.nulls[r] != 0;
      const uint64_t lo_le =
          htole64(is_null ? uint64_t{0} : col.decimals128[r].lo);
      std::memcpy(lo_dst + (size_t{r} * 8), &lo_le, sizeof(lo_le));
      if (sub == 16) {
        const uint64_t hi_le =
            htole64(is_null ? uint64_t{0}
                            : static_cast<uint64_t>(col.decimals128[r].hi));
        std::memcpy(hi_dst + (size_t{r} * 8), &hi_le, sizeof(hi_le));
      }
    }
    m->for_base = 0;
    m->for_width = sub;
    if (((!opts.disable_comp && opts.forced != Enc::kFor) ||
         opts.forced == Enc::kZstdNumeric) &&
        tlcs_compression::TryCompressZstdFrame(
            s1, static_cast<uint8_t>(Enc::kFor), sub, opts.zstd_level, &s2) &&
        (opts.forced == Enc::kZstdNumeric || s2.size() < s1.size())) {
      m->for_width = 0;
      return write_data(Enc::kZstdNumeric, s2.data(), s2.size());
    }
    return write_data(Enc::kFor, s1.data(), s1.size());
  }

  if (IsInt64Storage(col.type, decimal.kind) ||
      col.type == ValueType::kDouble) {
    const bool is_int = IsInt64Storage(col.type, decimal.kind);
    const uint64_t span = is_int ? static_cast<uint64_t>(col.max_int) -
                                       static_cast<uint64_t>(col.min_int)
                                 : 0;
    const uint8_t fw = !is_int              ? uint8_t{8}
                       : span == 0          ? uint8_t{0}
                       : span <= 0xFFULL    ? uint8_t{1}
                       : span <= 0xFFFFULL  ? uint8_t{2}
                       : span <= 0xFFFFFFFF ? uint8_t{4}
                                            : uint8_t{8};
    const Enc raw_enc = is_int ? Enc::kFor : Enc::kRawDouble;
    if (is_int) {
      m->for_base = col.min_int;
      m->for_width = fw;
    }
    if (force_pax_scheme) {
      if (SerializePaxNativeBlock(
              EncodePaxNativeNumericBlock(col.type, is_int && col.is_unsigned,
                                          col.ints, col.nulls, pax_hint),
              &s2)) {
        m->for_width = 0;
        return write_data(Enc::kPaxNativeNumeric, s2.data(), s2.size());
      }
    }
    if (opts.forced != raw_enc && fw > 0) {
      best_enc = raw_enc;
      best_sz = uint64_t{n} * fw;
      const bool auto_comp = !opts.disable_comp && !opts.forced;
      PaxColumnSchemeHint rle_hint{.valid = true,
                                   .scheme = PaxChunk::Scheme::kRle,
                                   .blocks_since_probe = 0};
      PaxColumnSchemeHint* eff_pax_hint =
          (auto_comp && prefer_rle_over_dict) ? &rle_hint : pax_hint;
      if (((auto_comp && !opts.disable_pax) ||
           opts.forced == Enc::kPaxNativeNumeric) &&
          SerializePaxNativeBlock(
              EncodePaxNativeNumericBlock(col.type, is_int && col.is_unsigned,
                                          col.ints, col.nulls, eff_pax_hint),
              &s2)) {
        pick(Enc::kPaxNativeNumeric, is_int);
      }
      if (is_int && ((auto_comp && opts.disable_pax) ||
                     opts.forced == Enc::kBitPackedFor)) {
        if (tlcs_compression::TryEncodeBitPackedFor(
                col.ints, np, n, col.min_int, col.max_int, best_sz, &s2)) {
          pick(Enc::kBitPackedFor, false);
        }
      } else if (!is_int &&
                 ((auto_comp && opts.disable_pax) ||
                  opts.forced == Enc::kXorDouble) &&
                 tlcs_compression::TryEncodeXorDouble(col.ints, n, &s2)) {
        pick(Enc::kXorDouble, false);
      }
      if ((!opts.disable_comp && best_enc == raw_enc) ||
          opts.forced == Enc::kZstdNumeric) {
        PackForBytes(col.ints, is_int ? m->for_base : 0, fw, &s1);
        if (tlcs_compression::TryCompressZstdFrame(
                s1, static_cast<uint8_t>(raw_enc), fw, opts.zstd_level, &s2)) {
          pick(Enc::kZstdNumeric, false);
        }
      }
      if (best_enc != raw_enc) {
        if (best_enc != Enc::kBitPackedFor) {
          m->for_width = 0;
          if (best_enc != Enc::kPaxNativeNumeric &&
              best_enc != Enc::kZstdNumeric) {
            m->for_base = 0;
          }
        }
        return write_data(best_enc, best_buf.data(), best_buf.size());
      }
    }
    if (fw == 0) {
      return write_data(Enc::kFor, nullptr, 0);
    }
    PackForBytes(col.ints, is_int ? m->for_base : 0, fw, &s1);
    return write_data(raw_enc, s1.data(), s1.size());
  }

  if (force_pax_scheme) {
    if (SerializePaxNativeBlock(
            EncodePaxNativeVarcharBlock(col.vbytes, col.vends, col.nulls, n,
                                        pax_hint),
            &s2)) {
      return write_data(Enc::kPaxNativeVarChar, s2.data(), s2.size());
    }
  }
  const std::span<const char> chars(
      reinterpret_cast<const char*>(col.vbytes.data()), col.vbytes.size());
  best_enc = Enc::kVarChar;
  best_sz = col.vbytes.size() + (uint64_t{n} * 4);
  if (opts.forced != Enc::kVarChar && !opts.disable_comp) {
    auto try_zstd_wrap = [&](Enc inner) {
      std::vector<uint8_t> ztmp;
      if (opts.forced != inner &&
          tlcs_compression::TryCompressZstdFrame(
              s2, static_cast<uint8_t>(inner), 0U, opts.zstd_level, &ztmp)) {
        if (opts.forced == Enc::kZstdVarChar || ztmp.size() < best_sz) {
          best_enc = Enc::kZstdVarChar;
          best_sz = ztmp.size();
          best_buf.swap(ztmp);
        }
      }
      pick(inner, false);
    };
    if (allow(Enc::kTemporalText) &&
        tlcs_compression::TryEncodeTemporalText(chars, col.vends, np, n, &s2)) {
      try_zstd_wrap(Enc::kTemporalText);
    }
    if (best_enc == Enc::kVarChar || opts.forced) {
      if (allow(Enc::kVarCharFrontDict) &&
          tlcs_compression::TryEncodeVarCharFrontDict(chars, col.vends, np, n,
                                                      &s2)) {
        try_zstd_wrap(Enc::kVarCharFrontDict);
      }
      if (allow(Enc::kZstdVarChar) &&
          tlcs_compression::TryEncodeZstdVarChar(
              chars, col.vends, np, n,
              opts.forced == Enc::kZstdVarChar ? ((best_sz * 2) + 128)
                                               : best_sz,
              opts.zstd_level, &s2)) {
        pick(Enc::kZstdVarChar, false);
      }
      if ((!opts.disable_pax &&
           (!tlcs_compression::HasZstdSupport() || best_enc == Enc::kVarChar ||
            opts.forced == Enc::kPaxNativeVarChar)) &&
          allow(Enc::kPaxNativeVarChar) &&
          SerializePaxNativeBlock(
              EncodePaxNativeVarcharBlock(col.vbytes, col.vends, col.nulls, n,
                                          pax_hint),
              &s2)) {
        pick(Enc::kPaxNativeVarChar, false);
      }
      if ((!tlcs_compression::HasZstdSupport() ||
           opts.forced == Enc::kVarCharPhraseTable) &&
          allow(Enc::kVarCharPhraseTable) &&
          tlcs_compression::TryEncodeVarCharPhraseTable(chars, col.vends, np, n,
                                                        &s2)) {
        pick(Enc::kVarCharPhraseTable, false);
      }
    }
  }
  if (best_enc != Enc::kVarChar) {
    return write_data(best_enc, best_buf.data(), best_buf.size());
  }
  s1.resize(uint64_t{n} * 4);
  for (uint32_t i = 0; i < n; ++i) {
    const uint32_t le = htole32(col.vends[i]);
    std::memcpy(s1.data() + (size_t{i} * 4), &le, 4);
  }
  return write_data(Enc::kVarChar, col.vbytes.data(), col.vbytes.size(),
                    s1.data(), s1.size());
}

Status EncodeAndWriteColumn(BufferedSeqWriter& w, WriterColBuf& col, uint32_t n,
                            WriterColState& st, const WriteOpts& opts,
                            std::vector<uint8_t>& s1, std::vector<uint8_t>& s2,
                            Meta* m) {
  InitColumnMeta(col, st.decimal, m);
  if (n == 0) {
    m->encoding = Enc::kConstNull;
    return Status::kSuccess;
  }
  if (col.has_null) {
    col.nulls.resize(n, 0);
    std::span<const uint8_t> nsrc(col.nulls);
    if (!opts.disable_comp &&
        tlcs_compression::TryEncodeCompactNulls(col.nulls, &s1)) {
      nsrc = s1;
    }
    RETURN_IF_FAIL(w.AlignTo8());
    m->nulls_offset = w.Offset();
    m->nulls_size = nsrc.size();
    RETURN_IF_FAIL(w.Append(nsrc.data(), nsrc.size()));
  }
  if (!col.has_nonnull) {
    m->encoding = IsIntLikeType(col.type) ? Enc::kFor : Enc::kConstNull;
    return Status::kSuccess;
  }
  auto write_data = [&](Enc enc, const void* dp, uint64_t ds,
                        const void* ap = nullptr, uint64_t as = 0) -> Status {
    return WriteColumnData(w, m, enc, dp, ds, ap, as);
  };
  bool prefer_rle_over_dict = false;
  bool force_pax_scheme = false;
  if (TryEncodeColumnWithDict(col, n, opts, st, s1, m, &prefer_rle_over_dict,
                              &force_pax_scheme)) {
    if (m->is_const_code && !opts.disable_comp) {
      return write_data(Enc::kNarrowDict, nullptr, 0);
    }
    return write_data(Enc::kNarrowDict, s1.data(), s1.size());
  }
  return EncodeColumnNonDict(col, n, st.decimal, opts, prefer_rle_over_dict,
                             force_pax_scheme, &st.pax_hint, s1, s2, m,
                             write_data);
}

void SerializeMeta(std::string& dst, const Meta& m) {
  const uint8_t flags =
      (m.has_null ? 1U : 0U) | (m.has_min_max ? 2U : 0U) |
      (m.has_double_min_max ? 4U : 0U) | (m.has_nan ? 8U : 0U) |
      (m.all_single_byte_varchar ? 16U : 0U) | (m.is_const_code ? 32U : 0U) |
      (m.has_code_min_max ? 64U : 0U);
  AppendAll(dst, static_cast<uint8_t>(m.encoding), m.for_width, flags,
            m.for_base, m.min_int, m.max_int, m.min_double, m.max_double,
            m.const_code, m.min_code, m.max_code, m.dict_mask[0],
            m.dict_mask[1], m.dict_mask[2], m.dict_mask[3], m.nulls_offset,
            m.nulls_size, m.data_offset, m.data_size, m.aux_offset, m.aux_size);
}

std::string SerializeHeader(uint64_t gen, page_id_t first_pid,
                            uint64_t total_rows, uint32_t block_count,
                            slot_t col_count, uint64_t dir_off,
                            uint64_t dir_len, uint32_t dir_crc) {
  std::string h;
  h.reserve(kTlcsHeaderBytes);
  h.append(kTlcsMagic);
  AppendAll(h, TlcsFile::kFormatVersion, uint32_t{0}, gen, first_pid,
            total_rows, block_count, static_cast<uint32_t>(col_count), dir_off,
            dir_len, dir_crc);
  AppendLe(h, Crc32C(h.data(), h.size()));
  return h;
}

struct ParsedHeader {
  uint32_t ver{0}, flags{0};
  uint64_t gen{0};
  page_id_t first_pid{0};
  uint64_t total_rows{0};
  uint32_t block_count{0}, col_count{0};
  uint64_t dir_off{0}, dir_len{0};
  uint32_t dir_crc{0}, hdr_crc{0};
};

bool ParseHeader(U8Span src, ParsedHeader* out) {
  if (src.size() < kTlcsHeaderBytes ||
      std::memcmp(src.data(), kTlcsMagic.data(), kTlcsMagic.size()) != 0) {
    return false;
  }
  size_t pos = kTlcsMagic.size();
  if (!ReadAll(src, &pos, &out->ver, &out->flags, &out->gen, &out->first_pid,
               &out->total_rows, &out->block_count, &out->col_count,
               &out->dir_off, &out->dir_len, &out->dir_crc, &out->hdr_crc)) {
    return false;
  }
  return out->hdr_crc == Crc32C(src.data(), kTlcsHeaderBytes - 4);
}

bool DeserializeMeta(U8Span src, size_t* pos, ValueType t, bool u,
                     LSTableDecimalSpec dec, Meta* m) {
  uint8_t enc = 0, fw = 0, flags = 0;
  if (!ReadAll(src, pos, &enc, &fw, &flags, &m->for_base, &m->min_int,
               &m->max_int, &m->min_double, &m->max_double, &m->const_code,
               &m->min_code, &m->max_code, m->dict_mask.data(),
               &m->dict_mask[1], &m->dict_mask[2], &m->dict_mask[3],
               &m->nulls_offset, &m->nulls_size, &m->data_offset, &m->data_size,
               &m->aux_offset, &m->aux_size)) {
    return false;
  }
  m->type = t;
  m->is_unsigned = u;
  m->decimal_kind = dec.kind;
  m->decimal_scale = dec.scale;
  m->encoding = static_cast<Enc>(enc);
  m->for_width = fw;
  m->has_null = (flags & 1U) != 0;
  m->has_min_max = (flags & 2U) != 0;
  m->has_double_min_max = (flags & 4U) != 0;
  m->has_nan = (flags & 8U) != 0;
  m->all_single_byte_varchar = (flags & 16U) != 0;
  m->is_const_code = (flags & 32U) != 0;
  m->has_code_min_max = (flags & 64U) != 0;
  return true;
}

size_t DictionaryEntryCount(ValueType type,
                            const LSTableColumnDictionary& dict) noexcept {
  return IsIntLikeType(type)          ? dict.IntEntryCount()
         : type == ValueType::kDouble ? dict.DoubleEntryCount()
                                      : dict.StringEntryCount();
}

bool ColumnPayloadSpansValid(const Meta& m, ValueType t, uint32_t rc,
                             uint64_t dir_off, uint64_t fsize,
                             const LSTableColumnDictionary* dict) {
  if (dir_off > fsize || rc > RowPage::kMaxColumnarRows ||
      !InWindow(m.nulls_offset, m.nulls_size, dir_off) ||
      !InWindow(m.data_offset, m.data_size, dir_off) ||
      !InWindow(m.aux_offset, m.aux_size, dir_off)) {
    return false;
  }
  if (rc == 0) {
    return m.nulls_size == 0 && m.data_size == 0 && m.aux_size == 0;
  }
  if (m.has_null ? (m.nulls_size == 0 || m.nulls_size > rc)
                 : (m.nulls_size != 0)) {
    return false;
  }
  if (m.encoding == Enc::kConstNull) {
    return m.data_size == 0 && m.aux_size == 0;
  }
  if (m.encoding == Enc::kVarChar) {
    return IsByteStringType(t) && m.aux_size == uint64_t{rc} * 4 &&
           m.data_size <= std::numeric_limits<uint32_t>::max();
  }
  if (m.aux_size != 0) {
    return false;
  }
  switch (m.encoding) {
    case Enc::kNarrowDict: {
      if (IsTimestampType(t) || t == ValueType::kNumeric || dict == nullptr) {
        return false;
      }
      const size_t nent = DictionaryEntryCount(t, *dict);
      if (nent == 0 || (m.is_const_code && m.const_code >= nent)) {
        return false;
      }
      if (m.is_const_code && m.data_size == 0) {
        return true;
      }
      return m.data_size == rc;
    }
    case Enc::kFor:
      if (IsTimestampType(t)) {
        return (m.for_width == 8 || m.for_width == 12) && m.for_base == 0 &&
               m.data_size == uint64_t{rc} * m.for_width;
      }
      if (IsDec128Kind(m.decimal_kind)) {
        return (m.for_width == 8 || m.for_width == 16) && m.for_base == 0 &&
               m.data_size == uint64_t{rc} * m.for_width;
      }
      return IsInt64Storage(t, m.decimal_kind) &&
             (m.for_width == 0 || m.for_width == 1 || m.for_width == 2 ||
              m.for_width == 4 || m.for_width == 8) &&
             m.data_size == uint64_t{rc} * m.for_width;
    case Enc::kRawDouble:
      return t == ValueType::kDouble && m.data_size == uint64_t{rc} * 8;
    case Enc::kBitPackedFor:
      return IsInt64Storage(t, m.decimal_kind) && m.data_size > 0;
    case Enc::kXorDouble:
      return t == ValueType::kDouble && m.data_size > 0;
    case Enc::kZstdNumeric:
      return (IsInt64Storage(t, m.decimal_kind) ||
              IsDec128Kind(m.decimal_kind) || t == ValueType::kDouble ||
              IsTimestampType(t)) &&
             m.data_size > 0;
    case Enc::kPaxNativeNumeric:
      return (IsInt64Storage(t, m.decimal_kind) || t == ValueType::kDouble) &&
             m.data_size > 0;
    case Enc::kTemporalText:
      return IsByteStringType(t) &&
             m.data_size ==
                 uint64_t{rc} * tlcs_compression::kTemporalTextPackedBytes;
    case Enc::kVarCharFrontDict:
    case Enc::kVarCharPhraseTable:
    case Enc::kZstdVarChar:
    case Enc::kPaxNativeVarChar:
      return IsByteStringType(t) && m.data_size > 0;
    default:
      return false;
  }
}

Status ParseDirGroupBody(U8Span body, uint32_t bc, slot_t cc,
                         const std::vector<ValueType>& types,
                         const std::vector<uint8_t>& col_unsigned,
                         const std::vector<LSTableDecimalSpec>& col_decimals,
                         const std::vector<LSTableColumnDictionary>& dicts,
                         uint64_t dir_off, uint64_t fsize,
                         const std::vector<page_id_t>& pids,
                         TlcsFile::DirGroup* out) {
  RETURN_IF_FAIL(Require(pids.size() == bc && types.size() == cc &&
                             col_unsigned.size() == cc &&
                             col_decimals.size() == cc && dicts.size() == cc,
                         "tlcs dir group dims mismatch"));
  out->pids = pids;
  out->blocks.resize(bc);
  size_t pos = 0;
  for (uint32_t b = 0; b < bc; ++b) {
    auto& blk = out->blocks[b];
    blk.pid = pids[b];
    uint8_t any_null = 0;
    RETURN_IF_FAIL(ReadAll(body, &pos, &blk.row_count, &any_null)
                       ? Status::kSuccess
                       : Corrupt("tlcs truncated block entry"));
    blk.has_any_null = any_null != 0;
    blk.columns.resize(cc);
    for (slot_t c = 0; c < cc; ++c) {
      RETURN_IF_FAIL(DeserializeMeta(body, &pos, types[c], col_unsigned[c] != 0,
                                     col_decimals[c], &blk.columns[c])
                         ? Status::kSuccess
                         : Corrupt("tlcs truncated column meta"));
      RETURN_IF_FAIL(Require(
          ColumnPayloadSpansValid(blk.columns[c], types[c], blk.row_count,
                                  dir_off, fsize, &dicts[c]),
          "tlcs invalid column payload span"));
    }
  }
  return Require(pos == body.size(), "tlcs dir group trailing bytes");
}

struct StreamReader {
  StreamReader(int f, const platform::MemoryMap* m, uint64_t fs, bool rec,
               std::vector<uint8_t>* sc)
      : fd(f), mmap(m), fsize(fs), record_raw_read(rec), scratch(sc) {}
  int fd{-1};
  const platform::MemoryMap* mmap{nullptr};
  uint64_t fsize{0};
  bool record_raw_read{false};
  std::vector<uint8_t>* scratch{nullptr};
  static constexpr size_t kMaxBuffer = 4U << 20;
  struct Span {
    uint64_t off, end;
    size_t last_column;
    std::unique_ptr<uint8_t[]> data{};
    bool attempted{};
  };
  struct ReadWindows {
    std::optional<QueryMemoryGrant::LocalBatchCache> grant;
    ProcessMemoryCharge charge;
    std::unique_ptr<Span[]> spans;
    size_t count{}, live_bytes{};
    // Null, data and auxiliary streams can share a window. All three
    // views must remain valid until DecodeFullColumnCore has returned.
    std::array<Span*, 3> active{};

    bool Reserve(size_t bytes) {
      return grant ? grant->Reserve(bytes) : charge.TryAdd(bytes);
    }
    void Release(size_t bytes) {
      if (grant)
        grant->Release(bytes);
      else
        charge.Release(bytes);
    }

    Span* Find(uint64_t off, uint64_t size) {
      if (!size) return nullptr;
      const std::span<Span> ranges(spans.get(), count);
      auto next = std::ranges::upper_bound(ranges, off, {}, &Span::off);
      if (next == ranges.begin()) return nullptr;
      auto& range = *std::prev(next);
      return InWindow(off - range.off, size, range.end - range.off) ? &range
                                                                    : nullptr;
    }

    Status BeginColumn(int file, const Meta& m) {
      active = {Find(m.nulls_offset, m.nulls_size),
                Find(m.data_offset, m.data_size),
                Find(m.aux_offset, m.aux_size)};
      for (auto* range : active) {
        if (!range || range->attempted) continue;
        range->attempted = true;
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        const size_t len = range->end - range->off;
        // Overlapping lifetimes (out-of-order projections) and concurrent
        // grant users may shrink the available space after planning. Bypass
        // just this window, before reading any of its streams.
        if (len > kMaxBuffer - live_bytes || !Reserve(len)) continue;
        range->data.reset(new (std::nothrow) uint8_t[len]);
        if (!range->data) {
          Release(len);
          continue;
        }
        live_bytes += len;
        RETURN_IF_FAIL(PreadAllFd(file, range->data.get(), len, range->off));
        OocQueryScope::RecordTlcsRead(0, len, false);
      }
      return Status::kSuccess;
    }

    void EndColumn(size_t index) {
      for (auto* range : active) {
        if (!range || !range->data || range->last_column != index) continue;
        const size_t len = range->end - range->off;
        range->data.reset();
        live_bytes -= len;
        Release(len);
      }
    }
  };
  std::optional<ReadWindows> windows;

  // Plan by file offset, consume in projection order. The byte limit
  // applies to live windows, not the sum of transfers over a wide block.
  void PlanWindows(const BlkDir& blk, std::span<const slot_t> cols,
                   std::span<const size_t> misses) {
    constexpr size_t kMaxGap = 64U << 10;
    if (misses.empty() || misses.size() > kMaxBuffer / (3 * sizeof(Span)))
      return;
    // A single stream can never form a merged window (`i != first + 1` below);
    // return before reserving/allocating scratch metadata.
    size_t non_empty_streams = 0;
    for (size_t i : misses) {
      const auto& m = blk.columns[cols[i]];
      non_empty_streams +=
          static_cast<size_t>(m.has_null && m.nulls_size > 0 &&
                              InWindow(m.nulls_offset, m.nulls_size, fsize)) +
          static_cast<size_t>(m.data_size > 0 &&
                              InWindow(m.data_offset, m.data_size, fsize)) +
          static_cast<size_t>(m.aux_size > 0 &&
                              InWindow(m.aux_offset, m.aux_size, fsize));
      if (non_empty_streams > 1) {
        break;
      }
    }
    if (non_empty_streams < 2) {
      return;
    }
    ReadWindows plan;
    size_t limit = kMaxBuffer;
    const size_t capacity = 3 * misses.size();
    const size_t metadata = capacity * sizeof(Span);
    for (auto* scope = OocQueryScope::CurrentScope(); scope;
         scope = scope->PrevScope()) {
      if (auto* grant = scope->Grant(); grant && !grant->Unlimited()) {
        plan.grant.emplace(grant, 0);
        const size_t granted = grant->GrantedBytes();
        const size_t available =
            granted - std::min(granted, grant->UsedBytes());
        if (available <= metadata) return;
        limit = std::min(limit, available - metadata);
        break;
      }
    }
    if (!plan.Reserve(metadata)) return;
    plan.spans.reset(new (std::nothrow) Span[capacity]);
    if (!plan.spans) return;
    size_t n = 0;
    for (size_t i : misses) {
      auto push = [&](uint64_t o, uint64_t sz) {
        if (sz && sz <= limit && InWindow(o, sz, fsize))
          plan.spans[n++] = {o, o + sz, i};
      };
      // Match the streams consumed by DecodeFullColumnCore. Length-only
      // decoding suppresses materialization, not the encoded stream reads.
      const auto& m = blk.columns[cols[i]];
      if (m.has_null) push(m.nulls_offset, m.nulls_size);
      push(m.data_offset, m.data_size);
      push(m.aux_offset, m.aux_size);
    }
    std::span<Span> sp(plan.spans.get(), n);
    std::ranges::sort(sp, {}, &Span::off);
    for (size_t i = 0; i < n;) {
      const size_t first = i;
      Span window = std::move(sp[i++]);
      while (i < n && sp[i].end - window.off <= limit &&
             (sp[i].off <= window.end || sp[i].off - window.end <= kMaxGap)) {
        window.last_column = std::max(window.last_column, sp[i].last_column);
        window.end = std::max(window.end, sp[i++].end);
      }
      if (i != first + 1) sp[plan.count++] = std::move(window);
    }
    if (plan.count) windows.emplace(std::move(plan));
  }

  void PlanSingleColumn(const Meta& m) {
    constexpr size_t kMaxGap = 64U << 10;
    std::array<Span, 3> raw{};
    size_t n = 0;
    auto push = [&](uint64_t o, uint64_t sz) noexcept {
      if (sz > 0 && sz <= kMaxBuffer && InWindow(o, sz, fsize)) {
        raw[n++] = {o, o + sz, 0};
      }
    };
    if (m.has_null) {
      push(m.nulls_offset, m.nulls_size);
    }
    push(m.data_offset, m.data_size);
    push(m.aux_offset, m.aux_size);
    if (n < 2) {
      return;
    }
    std::sort(raw.begin(), raw.begin() + static_cast<std::ptrdiff_t>(n),
              [](const Span& a, const Span& b) { return a.off < b.off; });
    ReadWindows plan;
    size_t limit = kMaxBuffer;
    const size_t metadata = n * sizeof(Span);
    for (auto* scope = OocQueryScope::CurrentScope(); scope;
         scope = scope->PrevScope()) {
      if (auto* grant = scope->Grant(); grant && !grant->Unlimited()) {
        plan.grant.emplace(grant, 0);
        const size_t granted = grant->GrantedBytes();
        const size_t available =
            granted - std::min(granted, grant->UsedBytes());
        if (available <= metadata) {
          return;
        }
        limit = std::min(limit, available - metadata);
        break;
      }
    }
    if (!plan.Reserve(metadata)) {
      return;
    }
    plan.spans.reset(new (std::nothrow) Span[n]);
    if (!plan.spans) {
      return;
    }
    for (size_t i = 0; i < n;) {
      const size_t first = i;
      Span window = std::move(raw[i++]);
      while (i < n && raw[i].end - window.off <= limit &&
             (raw[i].off <= window.end || raw[i].off - window.end <= kMaxGap)) {
        window.end = std::max(window.end, raw[i++].end);
      }
      if (i != first + 1) {
        plan.spans[plan.count++] = std::move(window);
      }
    }
    if (plan.count > 0) {
      windows.emplace(std::move(plan));
    }
  }

  const uint8_t* extent_data{nullptr};
  uint64_t extent_off{0};
  uint32_t extent_len{0};

  Status Read(uint64_t off, uint64_t sz, slot_t col, std::vector<uint8_t>* alt,
              U8Span* out) const {
    if (sz == 0) {
      *out = {};
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(Require(InWindow(off, sz, fsize), "tlcs read out of range"));
    if (record_raw_read) {
      RecordTlcsRawRegionRead(col, sz);
    }
    if (mmap != nullptr && mmap->IsValid()) {
      RETURN_IF_FAIL(
          Require(InWindow(off, sz, mmap->Size()), "tlcs mmap out of range"));
      *out = {mmap->Data() + off, static_cast<size_t>(sz)};
      if (record_raw_read) OocQueryScope::RecordTlcsRead(sz, 0, true);
      return Status::kSuccess;
    }
    if (extent_data != nullptr && off >= extent_off &&
        InWindow(off - extent_off, sz, extent_len)) {
      *out = {extent_data + (off - extent_off), static_cast<size_t>(sz)};
      if (record_raw_read) OocQueryScope::RecordTlcsRead(sz, 0, false);
      return Status::kSuccess;
    }
    if (windows) {
      for (const auto* range : windows->active) {
        if (range && range->data && off >= range->off &&
            InWindow(off - range->off, sz, range->end - range->off)) {
          *out = {range->data.get() + (off - range->off),
                  static_cast<size_t>(sz)};
          if (record_raw_read) OocQueryScope::RecordTlcsRead(sz, 0, false);
          return Status::kSuccess;
        }
      }
    }
    std::vector<uint8_t>* buf = alt != nullptr ? alt : scratch;
    if (sz > buf->max_size()) {
      return StatusError(StatusCode::kTooBigData, "tlcs region too large");
    }
    buf->resize(static_cast<size_t>(sz));
    RETURN_IF_FAIL(PreadAllFd(fd, buf->data(), static_cast<size_t>(sz), off));
    if (record_raw_read) OocQueryScope::RecordTlcsRead(sz, sz, false);
    *out = *buf;
    return Status::kSuccess;
  }
};

Status DecodeNullBitmap(U8Span encoded, uint32_t n, std::vector<uint8_t>* out) {
  return tlcs_compression::DecodeCompactNulls(encoded, n, out)
             ? Status::kSuccess
             : Corrupt("tlcs corrupt nullmap");
}

int64_t LoadForCell(const uint8_t* p, uint8_t fw, uint64_t bu,
                    size_t i) noexcept {
  if (fw == 1) {
    return static_cast<int64_t>(bu + p[i]);
  }
  if (fw == 2) {
    uint16_t v = 0;
    std::memcpy(&v, p + (i * 2), 2);
    return static_cast<int64_t>(bu + le16toh(v));
  }
  if (fw == 4) {
    return static_cast<int64_t>(bu + ReadLe32(p + (i * 4)));
  }
  uint64_t v = 0;
  std::memcpy(&v, p + (i * 8), 8);
  return static_cast<int64_t>(bu + le64toh(v));
}

template <uint8_t W>
void UnpackForWidth(const uint8_t* p, uint64_t bu, uint32_t n, int64_t* dst) {
  for (uint32_t i = 0; i < n; ++i) {
    dst[i] = LoadForCell(p, W, bu, i);
  }
}

void UnpackFor(U8Span data, int64_t base, uint8_t fw, uint32_t n,
               int64_t* dst) {
  if (fw == 0) {
    std::fill_n(dst, n, base);
    return;
  }
  const auto bu = static_cast<uint64_t>(base);
  if (fw == 1) {
    UnpackForWidth<1>(data.data(), bu, n, dst);
  } else if (fw == 2) {
    UnpackForWidth<2>(data.data(), bu, n, dst);
  } else if (fw == 4) {
    UnpackForWidth<4>(data.data(), bu, n, dst);
  } else {
    UnpackForWidth<8>(data.data(), bu, n, dst);
  }
}

void GatherFor(U8Span data, int64_t base, uint8_t fw, U32Span rows,
               int64_t* dst) {
  if (fw == 0) {
    std::fill_n(dst, rows.size(), base);
    return;
  }
  const auto bu = static_cast<uint64_t>(base);
  for (size_t i = 0; i < rows.size(); ++i) {
    dst[i] = LoadForCell(data.data(), fw, bu, rows[i]);
  }
}

void ExpandDictInts(U8Span codes, const LSTableColumnDictionary& dict,
                    ValueType t, uint32_t n, int64_t* dst) {
  if (t == ValueType::kDouble) {
    const auto dv = dict.DoubleEntries();
    for (uint32_t r = 0; r < n; ++r) {
      const uint8_t c = codes[r];
      double val = c < dv.size() ? dv[c] : 0.0;
      std::memcpy(&dst[r], &val, sizeof(val));
    }
  } else {
    for (uint32_t r = 0; r < n; ++r) {
      dst[r] = dict.IntEntryAt(codes[r]);
    }
  }
}

Status ExpandDictVarChars(U8Span codes, const uint8_t* nulls,
                          const LSTableColumnDictionary& dict, uint32_t n,
                          bool lengths_only, U32Span sel,
                          std::vector<uint8_t>* bytes_out,
                          std::vector<uint32_t>* ends_out) {
  bytes_out->clear();
  ends_out->resize(n);
  const size_t nent = dict.StringEntryCount();
  size_t si = 0;
  uint32_t w = 0;
  for (uint32_t r = 0; r < n; (*ends_out)[r++] = w) {
    const bool hit = !sel.empty() && si < sel.size() && sel[si] == r;
    if (hit) {
      ++si;
    }
    if ((nulls != nullptr && nulls[r] != 0) || (!sel.empty() && !hit)) {
      continue;
    }
    const uint8_t c = codes[r];
    if (c >= nent) {
      return Corrupt("tlcs corrupt varchar dict code");
    }
    const std::string_view sv = dict.StringEntryAt(c);
    if (!lengths_only && !sv.empty()) {
      bytes_out->insert(bytes_out->end(), sv.begin(), sv.end());
    }
    w += static_cast<uint32_t>(sv.size());
  }
  return Status::kSuccess;
}

Status DecodeRawVarChar(U8Span data, U8Span aux, const uint8_t* nulls,
                        uint32_t n, bool lengths_only, U32Span sel,
                        std::vector<uint8_t>* bytes_out,
                        std::vector<uint32_t>* ends_out) {
  RETURN_IF_FAIL(Require(aux.size() == uint64_t{n} * 4, "tlcs varchar aux"));
  bytes_out->clear();
  ends_out->resize(n);
  auto end_at = [&](uint32_t r) {
    return ReadLe32(aux.data() + (size_t{r} * 4));
  };
  for (uint32_t r = 0, prev = 0; r < n; ++r) {
    const uint32_t e = end_at(r);
    RETURN_IF_FAIL(
        Require(e >= prev && e <= data.size(), "tlcs corrupt varchar ends"));
    prev = e;
    (*ends_out)[r] = e;
  }
  if (!lengths_only && sel.empty()) {
    bytes_out->assign(data.begin(), data.end());
    return Status::kSuccess;
  }
  size_t si = 0;
  uint32_t w = 0;
  for (uint32_t r = 0, b = 0; r < n; (*ends_out)[r++] = w) {
    const uint32_t e = (*ends_out)[r];
    const bool hit = !sel.empty() && si < sel.size() && sel[si] == r;
    if (hit) {
      ++si;
    }
    if ((nulls == nullptr || nulls[r] == 0) && (sel.empty() || hit) && e > b) {
      if (!lengths_only) {
        bytes_out->insert(bytes_out->end(), data.data() + b, data.data() + e);
      }
      w += e - b;
    }
    b = e;
  }
  return Status::kSuccess;
}

bool DecompressZstdFrameForBlockDecode(
    U8Span encoded, uint8_t* inner_tag_out, uint8_t* inner_subtag_out,
    tlcs_compression::ZstdDecodedFrame* frame,
    std::vector<uint8_t>* fallback_buf, U8Span* payload_out) {
  if (tlcs_compression::DecompressZstdFrameScoped(encoded, inner_tag_out,
                                                  inner_subtag_out, frame)) {
    *payload_out = frame->payload;
    return true;
  }
  if (!tlcs_compression::DecompressZstdFrame(encoded, inner_tag_out,
                                             inner_subtag_out, fallback_buf)) {
    return false;
  }
  *payload_out = *fallback_buf;
  return true;
}

Status DecodeNumericToDst(const Meta& m, uint32_t n, U8Span data,
                          const LSTableColumnDictionary* dict, int64_t* dst) {
  if (n == 0) {
    return Status::kSuccess;
  }
  switch (m.encoding) {
    case Enc::kConstNull:
      std::fill_n(dst, n, int64_t{0});
      return Status::kSuccess;
    case Enc::kFor:
    case Enc::kRawDouble:
      UnpackFor(data, m.encoding == Enc::kFor ? m.for_base : 0,
                m.encoding == Enc::kFor ? m.for_width : uint8_t{8}, n, dst);
      return Status::kSuccess;
    case Enc::kBitPackedFor:
      return Require(
          tlcs_compression::DecodeBitPackedFor(data, n, m.for_base, dst),
          "tlcs corrupt bitpacked for");
    case Enc::kXorDouble:
      return Require(tlcs_compression::DecodeXorDouble(data, n, dst),
                     "tlcs corrupt xor double");
    case Enc::kZstdNumeric: {
      uint8_t tag = 0, sub = 0;
      tlcs_compression::ZstdDecodedFrame frame;
      std::vector<uint8_t> fallback;
      U8Span inner;
      RETURN_IF_FAIL(Require(DecompressZstdFrameForBlockDecode(
                                 data, &tag, &sub, &frame, &fallback, &inner),
                             "tlcs corrupt zstd numeric"));
      const Enc itag = static_cast<Enc>(tag);
      if (itag == Enc::kBitPackedFor) {
        return Require(
            tlcs_compression::DecodeBitPackedFor(inner, n, m.for_base, dst),
            "tlcs corrupt zstd bitpacked for");
      }
      if (itag == Enc::kXorDouble) {
        return Require(tlcs_compression::DecodeXorDouble(inner, n, dst),
                       "tlcs corrupt zstd xor double");
      }
      if (itag == Enc::kFor &&
          (sub == 0 || sub == 1 || sub == 2 || sub == 4 || sub == 8) &&
          (sub == 0 || inner.size() == uint64_t{n} * sub)) {
        UnpackFor(inner, m.for_base, sub, n, dst);
        return Status::kSuccess;
      }
      if (itag == Enc::kRawDouble && sub == 8 &&
          inner.size() == uint64_t{n} * 8) {
        UnpackFor(inner, 0, 8, n, dst);
        return Status::kSuccess;
      }
      return Corrupt("tlcs zstd numeric unknown inner tag");
    }
    case Enc::kPaxNativeNumeric:
      return Require(DecodePaxNativeNumericBytes(data, n, dst),
                     "tlcs corrupt pax native numeric");
    case Enc::kNarrowDict:
      RETURN_IF_FAIL(Require(dict != nullptr, "tlcs missing numeric dict"));
      ExpandDictInts(data, *dict, m.type, n, dst);
      return Status::kSuccess;
    default:
      return Corrupt("tlcs invalid numeric encoding");
  }
}

Status ValidateTimeValues(const int64_t* vals, const uint8_t* nulls,
                          uint32_t n) {
  for (uint32_t i = 0; i < n; ++i) {
    if ((nulls == nullptr || nulls[i] == 0) && !IsValidTimeNanos(vals[i])) {
      return Corrupt("tlcs TIME value out of range");
    }
  }
  return Status::kSuccess;
}

Status ValidateInt64Domain(const Meta& m, const int64_t* vals,
                           const uint8_t* nulls, uint32_t n) {
  if (m.type == ValueType::kTime) {
    return ValidateTimeValues(vals, nulls, n);
  }
  if (IsDec64Kind(m.decimal_kind)) {
    for (uint32_t i = 0; i < n; ++i) {
      if ((nulls == nullptr || nulls[i] == 0) &&
          !IsValidLSTableDecimal64Unscaled(vals[i])) {
        return Corrupt("tlcs Decimal64 value out of range");
      }
    }
  }
  return Status::kSuccess;
}

Status DecodeTimestampParts(int64_t sec, uint32_t raw_ns, TimestampValue* out) {
  if (raw_ns >= static_cast<uint32_t>(kNanosPerSecond)) {
    return Corrupt("tlcs timestamp nanos out of range");
  }
  const TimestampValue ts{
      .seconds = sec, .nanos = static_cast<int32_t>(raw_ns), .reserved = 0};
  if (!ts.IsValid()) {
    return Corrupt("tlcs timestamp seconds out of range");
  }
  *out = ts;
  return Status::kSuccess;
}

Status DecodeTimestampToDst(const Meta& m, uint32_t n, const uint8_t* nulls,
                            U8Span data, TimestampValue* dst) {
  if (m.encoding == Enc::kConstNull || n == 0) {
    std::fill_n(dst, n, TimestampValue{});
    return Status::kSuccess;
  }
  uint8_t sub = 0;
  U8Span inner;
  tlcs_compression::ZstdDecodedFrame frame;
  std::vector<uint8_t> fallback;
  if (m.encoding == Enc::kFor) {
    RETURN_IF_FAIL(Require((m.for_width == 8 || m.for_width == 12) &&
                               m.for_base == 0 &&
                               data.size() == uint64_t{n} * m.for_width,
                           "tlcs corrupt raw timestamp block"));
    sub = m.for_width;
    inner = data;
  } else if (m.encoding == Enc::kZstdNumeric) {
    uint8_t tag = 0;
    RETURN_IF_FAIL(Require(DecompressZstdFrameForBlockDecode(
                               data, &tag, &sub, &frame, &fallback, &inner) &&
                               static_cast<Enc>(tag) == Enc::kFor &&
                               (sub == 8 || sub == 12) &&
                               inner.size() == uint64_t{n} * sub,
                           "tlcs corrupt zstd timestamp block"));
  } else {
    return Corrupt("tlcs invalid timestamp encoding");
  }
  const uint8_t* const sec_src = inner.data();
  const uint8_t* const ns_src = inner.data() + (size_t{n} * 8);
  for (uint32_t r = 0; r < n; ++r) {
    if (nulls != nullptr && nulls[r] != 0) {
      dst[r] = TimestampValue{};
      continue;
    }
    const auto sec =
        std::bit_cast<int64_t>(ReadLe64(sec_src + (size_t{r} * 8)));
    const uint32_t raw_ns = sub == 12 ? ReadLe32(ns_src + (size_t{r} * 4)) : 0U;
    RETURN_IF_FAIL(DecodeTimestampParts(sec, raw_ns, &dst[r]));
  }
  return Status::kSuccess;
}

Status DecodeDecimal128ToDst(const Meta& m, uint32_t n, const uint8_t* nulls,
                             U8Span data, LSTableDecimal128* dst) {
  if (m.encoding == Enc::kConstNull || n == 0) {
    std::fill_n(dst, n, LSTableDecimal128{});
    return Status::kSuccess;
  }
  uint8_t sub = 0;
  U8Span inner;
  tlcs_compression::ZstdDecodedFrame frame;
  std::vector<uint8_t> fallback;
  if (m.encoding == Enc::kFor) {
    RETURN_IF_FAIL(Require((m.for_width == 8 || m.for_width == 16) &&
                               m.for_base == 0 &&
                               data.size() == uint64_t{n} * m.for_width,
                           "tlcs corrupt raw Decimal128 block"));
    sub = m.for_width;
    inner = data;
  } else if (m.encoding == Enc::kZstdNumeric) {
    uint8_t tag = 0;
    RETURN_IF_FAIL(Require(DecompressZstdFrameForBlockDecode(
                               data, &tag, &sub, &frame, &fallback, &inner) &&
                               static_cast<Enc>(tag) == Enc::kFor &&
                               (sub == 8 || sub == 16) &&
                               inner.size() == uint64_t{n} * sub,
                           "tlcs corrupt zstd Decimal128 block"));
  } else {
    return Corrupt("tlcs invalid Decimal128 encoding");
  }
  const uint8_t* const lo_src = inner.data();
  const uint8_t* const hi_src = inner.data() + (size_t{n} * 8);
  for (uint32_t r = 0; r < n; ++r) {
    if (nulls != nullptr && nulls[r] != 0) {
      dst[r] = LSTableDecimal128{};
      continue;
    }
    const uint64_t lo = ReadLe64(lo_src + (size_t{r} * 8));
    const LSTableDecimal128 bits =
        sub == 16 ? LSTableDecimal128{lo, std::bit_cast<int64_t>(ReadLe64(
                                              hi_src + (size_t{r} * 8)))}
                  : LSTableDecimal128::FromInt64(std::bit_cast<int64_t>(lo));
    if (!IsValidLSTableDecimal128(bits)) {
      return Corrupt("tlcs Decimal128 value out of range");
    }
    dst[r] = bits;
  }
  return Status::kSuccess;
}

Status DecodeVarCharToDst(const Meta& m, uint32_t n, const uint8_t* nulls,
                          U8Span data, U8Span aux,
                          const LSTableColumnDictionary* dict, bool expand_dict,
                          bool lengths_only, U32Span sel,
                          std::vector<uint8_t>* bytes_out,
                          std::vector<uint32_t>* ends_out,
                          std::vector<uint8_t>* codes_out,
                          bool* dict_encoded_out) {
  *dict_encoded_out = false;
  if (n == 0) {
    bytes_out->clear();
    ends_out->clear();
    codes_out->clear();
    return Status::kSuccess;
  }
  switch (m.encoding) {
    case Enc::kConstNull:
      bytes_out->clear();
      ends_out->assign(n, 0);
      return Status::kSuccess;
    case Enc::kNarrowDict:
      RETURN_IF_FAIL(Require(dict != nullptr, "tlcs missing varchar dict"));
      if (!expand_dict && sel.empty() && !lengths_only) {
        codes_out->assign(data.begin(), data.end());
        *dict_encoded_out = true;
        return Status::kSuccess;
      }
      return ExpandDictVarChars(data, nulls, *dict, n, lengths_only, sel,
                                bytes_out, ends_out);
    case Enc::kVarChar:
      return DecodeRawVarChar(data, aux, nulls, n, lengths_only, sel, bytes_out,
                              ends_out);
    case Enc::kTemporalText:
      return Require(tlcs_compression::DecodeTemporalTextBytes(
                         data, nulls, n, bytes_out, ends_out, lengths_only),
                     "tlcs corrupt temporal text");
    case Enc::kVarCharFrontDict:
      return Require(
          tlcs_compression::DecodeVarCharFrontDictBytes(
              data, nulls, n, bytes_out, ends_out, lengths_only, sel),
          "tlcs corrupt front dict");
    case Enc::kVarCharPhraseTable:
      return Require(tlcs_compression::DecodeVarCharPhraseTableBytes(
                         data, nulls, n, bytes_out, ends_out, lengths_only),
                     "tlcs corrupt phrase table");
    case Enc::kZstdVarChar: {
      uint8_t tag = 0, sub = 0;
      tlcs_compression::ZstdDecodedFrame frame;
      std::vector<uint8_t> fallback;
      U8Span inner;
      RETURN_IF_FAIL(Require(DecompressZstdFrameForBlockDecode(
                                 data, &tag, &sub, &frame, &fallback, &inner),
                             "tlcs corrupt zstd varchar"));
      if (tag == 0U) {
        return Require(
            tlcs_compression::DecodeZstdVarCharUnpackedBytes(
                inner, nulls, n, bytes_out, ends_out, lengths_only, sel),
            "tlcs corrupt zstd varchar");
      }
      if (tag == static_cast<uint8_t>(Enc::kTemporalText)) {
        return Require(tlcs_compression::DecodeTemporalTextBytes(
                           inner, nulls, n, bytes_out, ends_out, lengths_only),
                       "tlcs corrupt zstd temporal text");
      }
      if (tag == static_cast<uint8_t>(Enc::kVarCharFrontDict)) {
        return Require(
            tlcs_compression::DecodeVarCharFrontDictBytes(
                inner, nulls, n, bytes_out, ends_out, lengths_only, sel),
            "tlcs corrupt zstd front dict");
      }
      if (tag == static_cast<uint8_t>(Enc::kVarCharPhraseTable)) {
        return Require(tlcs_compression::DecodeVarCharPhraseTableBytes(
                           inner, nulls, n, bytes_out, ends_out, lengths_only),
                       "tlcs corrupt zstd phrase table");
      }
      return Corrupt("tlcs zstd varchar unknown inner tag");
    }
    case Enc::kPaxNativeVarChar: {
      bool applied = false;
      return Require(
          DecodePaxNativeVarcharBytes(data, nulls, n, bytes_out, ends_out,
                                      lengths_only, sel, &applied),
          "tlcs corrupt pax native varchar");
    }
    default:
      return Corrupt("tlcs invalid varchar encoding");
  }
}

struct FullDecodeOpts {
  const Meta* m{nullptr};
  uint32_t row_count{0};
  slot_t col_id{0};
  const LSTableColumnDictionary* dict{nullptr};
  bool materialize_dict_ints{true};
  bool expand_partial_varchar_dict{false};
  bool allow_mmap_view{false};
  bool zero_copy_64{false};
  bool need_int_vec{true};
  bool lengths_only{false};
  U32Span selected_rows{};
  Chunk* chunk{nullptr};
  LSTableColumnBlock* dc{nullptr};
  LSTableLazyDecodedBlock* lazy{nullptr};
  int64_t* ext_ints{nullptr};
  uint8_t* ext_codes{nullptr};
  bool* sparse_applied{nullptr};
};

template <typename Dst, typename Src>
void CopyBlockStats(const Src& s, Dst* d) noexcept {
  d->has_min_max = s.has_min_max;
  d->has_double_min_max = s.has_double_min_max;
  d->has_nan = s.has_nan;
  d->all_single_byte_varchar = s.all_single_byte_varchar;
  d->min_int = s.min_int;
  d->max_int = s.max_int;
  d->min_double = s.min_double;
  d->max_double = s.max_double;
  d->is_const_code = s.is_const_code;
  d->has_code_min_max = s.has_code_min_max;
  d->const_code = s.const_code;
  d->min_code = s.min_code;
  d->max_code = s.max_code;
  d->dict_mask = s.dict_mask;
}
template <typename DstT>
void CopyMetaCommon(const Meta& m, const LSTableColumnDictionary* dict,
                    DstT* t) {
  t->type = m.type;
  t->is_unsigned = m.is_unsigned;
  t->decimal_kind = m.decimal_kind;
  t->decimal_scale = m.decimal_scale;
  t->has_null = m.has_null;
  t->has_min_max = m.has_min_max;
  t->has_double_min_max = m.has_double_min_max;
  t->has_nan = m.has_nan;
  t->min_int = m.min_int;
  t->max_int = m.max_int;
  t->min_double = m.min_double;
  t->max_double = m.max_double;
  t->dict = dict;
}

bool ReadNarrowDictCode(const StreamReader& sr, const Meta& m, uint32_t row,
                        slot_t col, uint8_t* code_out) {
  auto code = static_cast<uint8_t>(m.const_code);
  if (!m.is_const_code || m.data_size != 0) {
    U8Span d;
    if (!sr.Read(m.data_offset + row, 1, col, nullptr, &d).ok() || d.empty()) {
      return false;
    }
    code = d[0];
  }
  *code_out = code;
  return true;
}

template <typename Lru, typename Map, typename StopFn, typename OnValFn>
void DrainLru(Lru& lru, Map& map, size_t& tracked, size_t& freed, StopFn&& stop,
              OnValFn&& on_val) {
  while (!lru.empty() && !stop()) {
    const auto k = lru.back();
    lru.pop_back();
    if (const auto it = map.find(k); it != map.end()) {
      const size_t vb = it->second.bytes;
      tracked = tracked >= vb ? tracked - vb : 0;
      freed += vb;
      on_val(it->second);
      map.erase(it);
    }
  }
}

void AttachPaxNativeView(const Meta& m, U8Span d_span, LSTableColumnBlock* dc) {
  if (m.encoding != Enc::kPaxNativeNumeric &&
      m.encoding != Enc::kPaxNativeVarChar) {
    return;
  }
  dc->pax_native_bytes = d_span;
  if (d_span.size() >= 9) {
    dc->pax_scheme = static_cast<PaxChunk::Scheme>(d_span[8]);
  }
}

bool TryGatherNumericSpan(const Meta& m, uint32_t n, U8Span d, U32Span sel,
                          int64_t* out) {
  if (m.encoding == Enc::kFor || m.encoding == Enc::kRawDouble) {
    GatherFor(d, m.encoding == Enc::kFor ? m.for_base : 0,
              m.encoding == Enc::kFor ? m.for_width : uint8_t{8}, sel, out);
    return true;
  }
  if (m.encoding == Enc::kBitPackedFor) {
    // Sparse gather and point-span bounds still need a Lean proof.
    return tlcs_compression::GatherBitPackedFor(d, n, m.for_base, sel, out);
  }
  if (m.encoding == Enc::kPaxNativeNumeric) {
    return GatherPaxNativeNumericBytes(d, n, sel, out);
  }
  return false;
}

constexpr bool kIsLittleEndian = (std::endian::native == std::endian::little);

// Byte deltas borrow the pinned mapping. Width zero carries the value in
// the directory and is independent of byte order.
bool PreserveFor(const Meta& m, bool mapped) {
  return IsInt64Storage(m.type, m.decimal_kind) && !m.is_unsigned &&
         m.encoding == Enc::kFor &&
         (m.for_width == 0 ||
          (mapped && kIsLittleEndian &&
           (m.for_width == 1 || m.for_width == 2 || m.for_width == 4)));
}

Status DecodeFullColumnCore(const StreamReader& reader,
                            const FullDecodeOpts& opt,
                            std::vector<uint8_t>* alt_null,
                            std::vector<uint8_t>* alt_aux) {
  if (opt.m == nullptr || (opt.chunk == nullptr && opt.dc == nullptr) ||
      (opt.lazy != nullptr && opt.dc == nullptr)) {
    return BadArg("tlcs decode invalid opts");
  }
  const Meta& m = *opt.m;
  const uint32_t n = opt.row_count;
  const bool mmap_ok =
      opt.allow_mmap_view && reader.mmap != nullptr && reader.mmap->IsValid();

  U8Span n_span;
  if (m.has_null && m.nulls_size > 0) {
    RETURN_IF_FAIL(reader.Read(m.nulls_offset, m.nulls_size, opt.col_id,
                               alt_null, &n_span));
  }
  const uint8_t* np = nullptr;
  std::vector<uint8_t>* n_vec =
      opt.chunk != nullptr ? &opt.chunk->nulls
                           : (opt.dc != nullptr ? &opt.dc->nulls : nullptr);
  if (m.has_null) {
    if (mmap_ok && opt.dc != nullptr && m.nulls_size == n) {
      opt.dc->nulls_view = n_span;
      np = n_span.data();
    } else if (opt.lazy != nullptr) {
      std::vector<uint8_t> tmp;
      RETURN_IF_FAIL(DecodeNullBitmap(n_span, n, &tmp));
      // NOLINTNEXTLINE(modernize-avoid-c-arrays)
      opt.lazy->owned_nulls = std::make_unique<uint8_t[]>(n);
      std::memcpy(opt.lazy->owned_nulls.get(), tmp.data(), n);
      opt.dc->nulls_view = {opt.lazy->owned_nulls.get(), n};
      np = opt.lazy->owned_nulls.get();
    } else if (n_vec != nullptr) {
      RETURN_IF_FAIL(DecodeNullBitmap(n_span, n, n_vec));
      np = n_vec->data();
    }
  } else if (n_vec != nullptr) {
    n_vec->clear();
  }

  if (opt.chunk != nullptr) {
    CopyMetaCommon(m, opt.dict, opt.chunk);
    opt.chunk->row_count = n;
    opt.chunk->dict_encoded = false;
  } else if (opt.dc != nullptr) {
    CopyMetaCommon(m, opt.dict, opt.dc);
    CopyBlockStats(m, opt.dc);
  }

  U8Span d_span, a_span;
  std::vector<uint8_t> const_dict_codes;
  if (m.encoding == Enc::kNarrowDict && m.is_const_code && m.data_size == 0) {
    const_dict_codes.assign(n, static_cast<uint8_t>(m.const_code));
    d_span = const_dict_codes;
  } else if (m.data_size > 0) {
    RETURN_IF_FAIL(
        reader.Read(m.data_offset, m.data_size, opt.col_id, nullptr, &d_span));
  }
  if (m.aux_size > 0) {
    RETURN_IF_FAIL(
        reader.Read(m.aux_offset, m.aux_size, opt.col_id, alt_aux, &a_span));
  }

  // The bitmap alone identifies NULL. Check before publishing either
  // expanded cells or a borrowed dictionary representation to a scan.
  if (m.encoding == Enc::kNarrowDict) {
    RETURN_IF_FAIL(Require(opt.dict != nullptr && d_span.size() == n,
                           "tlcs invalid dictionary payload"));
    const size_t entries = DictionaryEntryCount(m.type, *opt.dict);
    for (size_t row = 0; row < n; ++row) {
      if (d_span[row] >= entries && (!np || !np[row])) {
        return Corrupt("tlcs out-of-range dictionary code");
      }
    }
  }

  auto store_codes = [&](U8Span s) {
    uint8_t* dst = nullptr;
    if (opt.lazy != nullptr) {
      // NOLINTNEXTLINE(modernize-avoid-c-arrays)
      opt.lazy->owned_dict_codes = std::make_unique<uint8_t[]>(n);
      dst = opt.lazy->owned_dict_codes.get();
    } else {
      dst = opt.ext_codes;
    }
    if (dst != nullptr && opt.dc != nullptr) {
      if (n > 0) {
        std::memcpy(dst, s.data(), n);
      }
      opt.dc->dict_codes = {dst, n};
    }
  };
  if (opt.dc != nullptr && mmap_ok && opt.selected_rows.empty()) {
    AttachPaxNativeView(m, d_span, opt.dc);
  }
  if (IsInt64Storage(m.type, m.decimal_kind) || m.type == ValueType::kDouble) {
    if (m.encoding == Enc::kNarrowDict && opt.dc != nullptr &&
        opt.dict != nullptr && opt.dict->active) {
      store_codes(d_span);
      opt.dc->wide_code_begin = 0;
      opt.dc->wide_code_count = n;
      if (!opt.need_int_vec && !opt.materialize_dict_ints) {
        return Status::kSuccess;
      }
    }
    if (opt.dc != nullptr && opt.zero_copy_64 && opt.ext_ints == nullptr &&
        mmap_ok && kIsLittleEndian &&
        (m.encoding == Enc::kRawDouble ||
         (m.encoding == Enc::kFor && m.for_width == 8)) &&
        d_span.size() == size_t{n} * 8 &&
        reinterpret_cast<uintptr_t>(d_span.data()) % alignof(int64_t) == 0) {
      const auto* ptr = reinterpret_cast<const int64_t*>(d_span.data());
      RETURN_IF_FAIL(ValidateInt64Domain(m, ptr, np, n));
      opt.dc->int_cells = {ptr, n};
      return Status::kSuccess;
    }
    if (opt.dc != nullptr && !opt.need_int_vec && PreserveFor(m, mmap_ok)) {
      if (m.type == ValueType::kTime || IsDec64Kind(m.decimal_kind)) {
        const auto bu = static_cast<uint64_t>(m.for_base);
        for (uint32_t i = 0; i < n; ++i) {
          if (np != nullptr && np[i] != 0) {
            continue;
          }
          const int64_t v =
              m.for_width == 0 ? m.for_base
                               : LoadForCell(d_span.data(), m.for_width, bu, i);
          if (m.type == ValueType::kTime
                  ? !IsValidTimeNanos(v)
                  : !IsValidLSTableDecimal64Unscaled(v)) {
            return Corrupt(m.type == ValueType::kTime
                               ? "tlcs TIME value out of range"
                               : "tlcs Decimal64 value out of range");
          }
        }
      }
      opt.dc->for_width = m.for_width;
      opt.dc->for_base = m.for_base;
      if (m.for_width > 0) {
        opt.dc->for_bytes = d_span;
      }
      return Status::kSuccess;
    }
    if (m.encoding == Enc::kNarrowDict && !opt.materialize_dict_ints) {
      if (opt.chunk != nullptr) {
        opt.chunk->dict_encoded = true;
        opt.chunk->dict_codes.assign(d_span.begin(), d_span.end());
        opt.chunk->int_cells.resize(n);
        ExpandDictInts(d_span, *opt.dict, m.type, n,
                       opt.chunk->int_cells.data());
      } else {
        store_codes(d_span);
      }
      return Status::kSuccess;
    }
    int64_t* dst = nullptr;
    if (opt.chunk != nullptr) {
      opt.chunk->int_cells.resize(n);
      dst = opt.chunk->int_cells.data();
    } else if (opt.lazy != nullptr) {
      // NOLINTNEXTLINE(modernize-avoid-c-arrays)
      opt.lazy->owned_ints = std::make_unique<int64_t[]>(n);
      dst = opt.lazy->owned_ints.get();
      opt.dc->int_cells = {dst, n};
    } else if (opt.ext_ints != nullptr && opt.dc != nullptr) {
      dst = opt.ext_ints;
      opt.dc->int_cells = {dst, n};
    }
    if (dst == nullptr) {
      return Status::kSuccess;
    }
    if (!opt.selected_rows.empty()) {
      std::vector<int64_t> gv(opt.selected_rows.size());
      if (TryGatherNumericSpan(m, n, d_span, opt.selected_rows, gv.data())) {
        std::fill_n(dst, n, int64_t{0});
        for (size_t i = 0; i < opt.selected_rows.size(); ++i) {
          const uint32_t r = opt.selected_rows[i];
          if (np == nullptr || np[r] == 0) {
            if (m.type == ValueType::kTime && !IsValidTimeNanos(gv[i])) {
              return Corrupt("tlcs TIME value out of range");
            }
            if (IsDec64Kind(m.decimal_kind) &&
                !IsValidLSTableDecimal64Unscaled(gv[i])) {
              return Corrupt("tlcs Decimal64 value out of range");
            }
          }
          dst[r] = gv[i];
        }
        if (opt.sparse_applied != nullptr) {
          *opt.sparse_applied = true;
        }
        return Status::kSuccess;
      }
    }
    RETURN_IF_FAIL(DecodeNumericToDst(m, n, d_span, opt.dict, dst));
    return ValidateInt64Domain(m, dst, np, n);
  }

  if (IsTimestampType(m.type)) {
    std::vector<TimestampValue>* ts_out =
        opt.lazy != nullptr
            ? &opt.lazy->owned_timestamps
            : (opt.chunk != nullptr
                   ? &opt.chunk->timestamp_cells
                   : (opt.dc != nullptr ? &opt.dc->timestamps : nullptr));
    if (ts_out == nullptr) {
      return BadArg("tlcs decode invalid timestamp destination");
    }
    ts_out->resize(n);
    RETURN_IF_FAIL(DecodeTimestampToDst(m, n, np, d_span, ts_out->data()));
    if (opt.lazy != nullptr) {
      opt.dc->timestamps_view = opt.lazy->owned_timestamps;
    }
    return Status::kSuccess;
  }

  if (IsDec128Kind(m.decimal_kind)) {
    std::vector<LSTableDecimal128>* d_out =
        opt.lazy != nullptr
            ? &opt.lazy->owned_decimals128
            : (opt.chunk != nullptr
                   ? &opt.chunk->decimal128_cells
                   : (opt.dc != nullptr ? &opt.dc->decimals128 : nullptr));
    if (d_out == nullptr) {
      return BadArg("tlcs decode invalid Decimal128 destination");
    }
    d_out->resize(n);
    RETURN_IF_FAIL(DecodeDecimal128ToDst(m, n, np, d_span, d_out->data()));
    if (opt.lazy != nullptr) {
      opt.dc->decimals128_view = opt.lazy->owned_decimals128;
    }
    return Status::kSuccess;
  }

  if (opt.dc != nullptr && mmap_ok && kIsLittleEndian &&
      m.encoding == Enc::kVarChar && a_span.size() == uint64_t{n} * 4 &&
      reinterpret_cast<uintptr_t>(a_span.data()) % alignof(uint32_t) == 0) {
    opt.dc->varchar_bytes_view = d_span;
    opt.dc->varchar_ends_view = {
        reinterpret_cast<const uint32_t*>(a_span.data()), n};
    return Status::kSuccess;
  }
  if ((opt.lazy != nullptr ||
       (opt.dc != nullptr && opt.ext_codes != nullptr)) &&
      m.encoding == Enc::kNarrowDict && opt.dict != nullptr &&
      opt.dict->active) {
    store_codes(d_span);
    opt.dc->wide_code_begin = 0;
    opt.dc->wide_code_count = n;
    return Status::kSuccess;
  }
  const bool is_lazy = opt.lazy != nullptr;
  const bool expand_dict =
      is_lazy || (opt.expand_partial_varchar_dict &&
                  (opt.dict == nullptr || !opt.dict->active));
  std::vector<uint8_t>* vb =
      is_lazy ? &opt.lazy->owned_varchar_bytes
              : (opt.chunk != nullptr
                     ? &opt.chunk->varchar_bytes
                     : (opt.dc != nullptr ? &opt.dc->varchar_bytes : nullptr));
  std::vector<uint32_t>* ve =
      is_lazy ? &opt.lazy->owned_varchar_ends
              : (opt.chunk != nullptr
                     ? &opt.chunk->varchar_ends
                     : (opt.dc != nullptr ? &opt.dc->varchar_ends : nullptr));
  if (vb == nullptr || ve == nullptr) {
    return BadArg("tlcs decode invalid varchar destination");
  }
  std::vector<uint8_t> tmp_c;
  bool de = false;
  RETURN_IF_FAIL(DecodeVarCharToDst(
      m, n, np, d_span, a_span, opt.dict, expand_dict,
      is_lazy ? false : opt.lengths_only,
      is_lazy ? U32Span{} : opt.selected_rows, vb, ve,
      opt.chunk != nullptr ? &opt.chunk->dict_codes : &tmp_c, &de));
  if (is_lazy) {
    opt.dc->varchar_bytes_view = opt.lazy->owned_varchar_bytes;
    opt.dc->varchar_ends_view = opt.lazy->owned_varchar_ends;
  } else if (opt.chunk != nullptr) {
    opt.chunk->dict_encoded = de;
  }
  return Status::kSuccess;
}

Value BuildCellValue(const Column& col, bool is_null, int64_t raw_i,
                     std::string_view sv, TimestampValue ts = {}) {
  if (is_null) {
    return {};
  }
  switch (col.Type()) {
    case ValueType::kInt64: {
      Value v(raw_i);
      if (col.IsUnsigned()) {
        v.SetUnsigned();
      }
      return v;
    }
    case ValueType::kDate:
      return Value::DateFromDays(raw_i);
    case ValueType::kTime:
      return Value::TimeFromNanos(raw_i);
    case ValueType::kTimestamp:
      return Value::Timestamp(ts);
    case ValueType::kDatetime:
      return Value::Datetime(ts);
    case ValueType::kDouble: {
      double d = 0.0;
      std::memcpy(&d, &raw_i, sizeof(d));
      return Value(d);
    }
    case ValueType::kBytes: {
      Value v = Value::Bytes(sv);
      if (col.IsVector()) {
        v.SetVector();
      }
      return v;
    }
    default: {
      Value v{std::string(sv)};
      if (col.GetCollation() != 0) {
        v.SetCollation(col.GetCollation());
      }
      return v;
    }
  }
}

void FillRowFromBlock(const TlcsFile::DecodedBlock& blk, uint32_t row,
                      const Schema& schema, Row* out) {
  const slot_t nc = schema.ColumnCount();
  out->values_.resize(nc);
  for (slot_t c = 0; c < nc; ++c) {
    const auto& ch = blk.Column(c);
    if (ch.IsNull(row)) {
      out->values_[c] = Value();
    } else if (IsTimestampType(ch.type)) {
      out->values_[c] = BuildCellValue(schema.GetColumn(c), false, 0, {},
                                       ch.TimestampAt(row));
    } else if (ch.type == ValueType::kNumeric) {
      out->values_[c] = Value::Numeric(ch.NumericAt(row));
    } else {
      out->values_[c] = BuildCellValue(
          schema.GetColumn(c), false,
          IsByteStringType(ch.type) ? 0 : ch.IntAt(row),
          IsByteStringType(ch.type) ? ch.VarcharAt(row) : std::string_view{});
    }
  }
}

bool GatherSingleNumericRow(const StreamReader& r, const Meta& m,
                            uint32_t row_count, uint32_t row, slot_t col,
                            const LSTableColumnDictionary* dict, int64_t* out) {
  U8Span d;
  if (m.encoding == Enc::kConstNull) {
    *out = 0;
    return true;
  }
  if (m.encoding == Enc::kFor || m.encoding == Enc::kRawDouble) {
    const uint8_t fw = m.encoding == Enc::kFor ? m.for_width : uint8_t{8};
    const int64_t fb = m.encoding == Enc::kFor ? m.for_base : 0;
    if (fw == 0) {
      *out = fb;
      return true;
    }
    if (!r.Read(m.data_offset + (uint64_t{row} * fw), fw, col, nullptr, &d)
             .ok()) {
      return false;
    }
    *out = LoadForCell(d.data(), fw, static_cast<uint64_t>(fb), 0);
    return true;
  }
  if (m.encoding == Enc::kNarrowDict) {
    uint8_t code = 0;
    if (dict == nullptr || !ReadNarrowDictCode(r, m, row, col, &code) ||
        code >= DictionaryEntryCount(m.type, *dict)) {
      return false;
    }
    ExpandDictInts({&code, 1}, *dict, m.type, 1, out);
    return true;
  }
  if (!r.Read(m.data_offset, m.data_size, col, nullptr, &d).ok()) {
    return false;
  }
  if (TryGatherNumericSpan(m, row_count, d, {&row, 1}, out)) {
    return true;
  }
  std::vector<int64_t> all(row_count);
  if (!DecodeNumericToDst(m, row_count, d, dict, all.data()).ok()) {
    return false;
  }
  *out = all[row];
  return true;
}

bool HasTrailingUnescapedBackslashLocal(std::string_view pattern) noexcept {
  size_t trailing = 0;
  for (size_t i = pattern.size(); i > 0 && pattern[i - 1] == '\\'; --i) {
    ++trailing;
  }
  return (trailing & 1U) != 0;
}

bool ExtractLikeLiteralPrefix(std::string_view pattern, std::string* prefix_out,
                              bool* has_wildcard_out) {
  prefix_out->clear();
  *has_wildcard_out = false;
  if (HasTrailingUnescapedBackslashLocal(pattern)) {
    return false;
  }
  for (size_t i = 0; i < pattern.size(); ++i) {
    const char ch = pattern[i];
    if (ch == '\\') {
      if (i + 1 < pattern.size()) {
        prefix_out->push_back(pattern[++i]);
      } else {
        return false;
      }
    } else if (ch == '%' || ch == '_') {
      *has_wildcard_out = true;
      break;
    } else {
      prefix_out->push_back(ch);
    }
  }
  return true;
}

bool ComputePrefixUpperBound(std::string_view prefix, std::string* upper_out) {
  for (size_t i = prefix.size(); i > 0; --i) {
    const auto byte = static_cast<uint8_t>(prefix[i - 1]);
    if (byte < 0xFFU) {
      upper_out->assign(prefix.substr(0, i));
      (*upper_out)[i - 1] = static_cast<char>(byte + 1U);
      return true;
    }
  }
  return false;
}

bool NarrowDictStringMayMatch(std::string_view entry, BinaryOperation op,
                              std::string_view constant,
                              std::string_view like_prefix,
                              bool like_has_wildcard, bool like_has_upper,
                              std::string_view like_upper) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
      return entry == constant;
    case BinaryOperation::kNotEquals:
      return entry != constant;
    case BinaryOperation::kLessThan:
      return entry < constant;
    case BinaryOperation::kLessThanEquals:
      return entry <= constant;
    case BinaryOperation::kGreaterThan:
      return entry > constant;
    case BinaryOperation::kGreaterThanEquals:
      return entry >= constant;
    case BinaryOperation::kLike:
      if (!like_has_wildcard) {
        return entry == like_prefix;
      }
      if (like_prefix.empty()) {
        return true;
      }
      if (entry < like_prefix) {
        return false;
      }
      if (like_has_upper && entry >= like_upper) {
        return false;
      }
      return true;
    default:
      return true;
  }
}

template <typename Fn>
uint32_t BsearchDirGroup(const std::vector<TlcsFile::DirGroupMeta>& g,
                         Fn&& pred) noexcept {
  uint32_t lo = 0, hi = static_cast<uint32_t>(g.size());
  while (lo < hi) {
    const uint32_t mid = lo + ((hi - lo) / 2);
    if (pred(g[mid])) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

uint64_t ShardEntryKey(uint32_t bi, slot_t cid, bool mat_dict) noexcept {
  return (static_cast<uint64_t>(mat_dict ? 1U : 0U) << 48) |
         (uint64_t{bi} << 16) | cid;
}

}  // namespace

struct TlcsFile::Helper {
  static Status ParseDirSchema(U8Span dir, size_t* pos, TlcsFile* f) {
    f->col_types_.resize(f->column_count_);
    f->col_unsigned_.resize(f->column_count_);
    f->col_decimal_specs_.assign(f->column_count_, LSTableDecimalSpec{});
    for (slot_t c = 0; c < f->column_count_; ++c) {
      uint8_t vt = 0, u = 0;
      RETURN_IF_FAIL(
          Require(ReadAll(dir, pos, &vt, &u), "tlcs truncated schema"));
      const auto t = static_cast<ValueType>(vt);
      RETURN_IF_FAIL(Require(IsTlcsSupportedColumnType(t),
                             "tlcs unsupported column type"));
      if (t == ValueType::kNumeric) {
        uint8_t prec = 0, scale = 0;
        RETURN_IF_FAIL(Require(u == 0 && ReadAll(dir, pos, &prec, &scale),
                               "tlcs truncated numeric schema"));
        const LSTableDecimalSpec spec = MakeLSTableDecimalSpec(prec, scale);
        RETURN_IF_FAIL(Require(spec.kind != LSTableDecimalKind::kNone,
                               "tlcs invalid numeric precision/scale"));
        f->col_decimal_specs_[c] = spec;
      }
      f->col_types_[c] = t;
      f->col_unsigned_[c] = u;
    }
    return Status::kSuccess;
  }

  static Status ParseDirDicts(U8Span dir, size_t* pos, TlcsFile* f) {
    f->dicts_.resize(f->column_count_);
    f->dict_kinds_.assign(f->column_count_, TlcsDictKind::kNone);
    for (slot_t c = 0; c < f->column_count_; ++c) {
      uint8_t kind_u = 0, vt_u = 0, bw = 0, ord = 0, sb = 0;
      uint32_t nent = 0;
      RETURN_IF_FAIL(Require(
          ReadAll(dir, pos, &kind_u, &vt_u, &bw, &ord, &sb, &nent) &&
              kind_u <= 2 && vt_u <= static_cast<uint8_t>(kMaxValueType) &&
              bw <= 1 && ord <= 1 && sb <= 1,
          "tlcs invalid dict header"));
      const auto kind = static_cast<TlcsDictKind>(kind_u);
      f->dict_kinds_[c] = kind;
      auto& d = f->dicts_[c];
      d.value_type = static_cast<ValueType>(vt_u);
      d.active = (kind == TlcsDictKind::kCompleteNarrow);
      d.bytewise_equality = (bw != 0);
      d.codes_follow_string_order = (ord != 0);
      d.all_single_byte = (sb != 0);
      if (kind == TlcsDictKind::kNone) {
        d.value_type = f->col_types_[c];
        continue;
      }
      d.dict_id = NextDictionaryId();
      RETURN_IF_FAIL(Require(d.value_type == f->col_types_[c] &&
                                 !IsTimestampType(d.value_type) &&
                                 d.value_type != ValueType::kNumeric &&
                                 nent <= LSTableColumnDictionary::kMaxEntries,
                             "tlcs invalid dict metadata"));
      auto read_vec = [&](auto& vec, const char* msg) -> Status {
        vec.resize(nent);
        for (uint32_t i = 0; i < nent; ++i) {
          RETURN_IF_FAIL(Require(ReadLe(dir, pos, &vec[i]), msg));
        }
        return Status::kSuccess;
      };
      if (IsIntLikeType(d.value_type)) {
        RETURN_IF_FAIL(read_vec(d.int_entries, "tlcs truncated int dict"));
        if (d.value_type == ValueType::kTime) {
          RETURN_IF_FAIL(ValidateTimeValues(d.int_entries.data(), nullptr,
                                            static_cast<uint32_t>(nent)));
        }
      } else if (d.value_type == ValueType::kDouble) {
        RETURN_IF_FAIL(
            read_vec(d.double_entries, "tlcs truncated double dict"));
      } else {
        d.entries.resize(nent);
        for (uint32_t i = 0; i < nent; ++i) {
          uint32_t sl = 0;
          RETURN_IF_FAIL(Require(ReadLe(dir, pos, &sl) &&
                                     sl <= dir.size() - *pos &&
                                     sl <= (size_t{1} << 20),
                                 "tlcs corrupt str dict entry"));
          d.entries[i].assign(reinterpret_cast<const char*>(dir.data() + *pos),
                              sl);
          *pos += sl;
          if (i < 256 && sl == 1) {
            d.single_byte_chars[i] = static_cast<uint8_t>(d.entries[i][0]);
          }
        }
        d.PopulateSharedEntries();
      }
    }
    return Status::kSuccess;
  }

  static Status ParseDirGroupsMeta(U8Span dir, size_t* pos, TlcsFile* f,
                                   uint64_t dir_off) {
    uint32_t gcount = 0;
    RETURN_IF_FAIL(Require(ReadAll(dir, pos, &f->dir_group_size_, &gcount) &&
                               f->dir_group_size_ > 0 &&
                               f->dir_group_size_ <= 65536,
                           "tlcs invalid dir group config"));
    const uint64_t exp_g =
        f->block_count_ == 0
            ? 0
            : (uint64_t{f->block_count_} + f->dir_group_size_ - 1) /
                  f->dir_group_size_;
    RETURN_IF_FAIL(Require(gcount == exp_g, "tlcs dir group count mismatch"));
    f->dir_groups_.resize(gcount);
    uint64_t seen_blocks = 0;
    f->groups_monotonic_pids_ = true;
    page_id_t prev_max = 0;
    for (uint32_t i = 0; i < gcount; ++i) {
      auto& gm = f->dir_groups_[i];
      uint8_t mono = 0;
      RETURN_IF_FAIL(Require(
          ReadAll(dir, pos, &gm.group_offset, &gm.block_count, &gm.pid_crc32c,
                  &gm.body_size, &gm.body_crc32c, &gm.first_pid, &gm.last_pid,
                  &gm.min_pid, &gm.max_pid, &mono),
          "tlcs truncated dir group meta"));
      gm.pids_monotonic = (mono != 0);
      const uint64_t pid_bytes = uint64_t{gm.block_count} * sizeof(page_id_t);
      RETURN_IF_FAIL(Require(
          gm.block_count > 0 && gm.block_count <= f->dir_group_size_ &&
              gm.group_offset >= kTlcsHeaderBytes &&
              InWindow(gm.group_offset, pid_bytes, dir_off) &&
              InWindow(gm.group_offset + pid_bytes, gm.body_size, dir_off) &&
              gm.min_pid <= gm.max_pid,
          "tlcs invalid dir group bounds"));
      seen_blocks += gm.block_count;
      if (!gm.pids_monotonic || (i > 0 && gm.min_pid <= prev_max)) {
        f->groups_monotonic_pids_ = false;
      }
      prev_max = gm.max_pid;
    }
    return Require(seen_blocks == f->block_count_,
                   "tlcs block count sum mismatch");
  }

  static Status ParseDirAuxSections(U8Span dir, size_t* pos, TlcsFile* f,
                                    uint64_t dir_off) {
    uint16_t count = 0;
    RETURN_IF_FAIL(
        Require(ReadAll(dir, pos, &count), "tlcs truncated aux section count"));
    RETURN_IF_FAIL(Require(count <= TlcsFile::kMaxAuxSections,
                           "tlcs too many aux sections"));
    if (count == 0) {
      return Status::kSuccess;
    }
    uint64_t min_aux_offset = kTlcsHeaderBytes;
    for (const auto& gm : f->dir_groups_) {
      const uint64_t end = gm.group_offset +
                           (uint64_t{gm.block_count} * sizeof(page_id_t)) +
                           gm.body_size;
      min_aux_offset = std::max(min_aux_offset, end);
    }
    f->aux_sections_.clear();
    f->aux_sections_.reserve(count);
    std::vector<std::pair<uint64_t, uint64_t>> ranges;
    ranges.reserve(count);
    uint32_t prev_tag = 0;
    for (uint16_t i = 0; i < count; ++i) {
      uint32_t tag = 0, flags = 0, crc32c = 0, reserved = 0;
      uint64_t offset = 0, length = 0;
      RETURN_IF_FAIL(Require(
          ReadAll(dir, pos, &tag, &flags, &offset, &length, &crc32c, &reserved),
          "tlcs truncated aux section entry"));
      RETURN_IF_FAIL(Require(tag != 0 && (i == 0 || tag > prev_tag),
                             "tlcs invalid or unsorted aux section tag"));
      prev_tag = tag;
      RETURN_IF_FAIL(
          Require((flags & ~TlcsFile::kAuxFlagRequired) == 0 && reserved == 0,
                  "tlcs invalid aux section flags or reserved"));
      // Unknown required sections fail closed; optional ones (including
      // kAuxTagParachute) are validated structurally here and CRC-checked/
      // decoded lazily by ReadAuxSection.
      RETURN_IF_FAIL(Require((flags & TlcsFile::kAuxFlagRequired) == 0,
                             "tlcs unknown required aux section"));
      if (length == 0) {
        RETURN_IF_FAIL(Require(offset == 0 && crc32c == 0,
                               "tlcs non-zero empty aux section metadata"));
      } else {
        RETURN_IF_FAIL(Require(
            offset >= min_aux_offset && InWindow(offset, length, dir_off),
            "tlcs invalid aux section bounds"));
        ranges.emplace_back(offset, offset + length);
      }
      f->aux_sections_.push_back({.tag = tag,
                                  .flags = flags,
                                  .offset = offset,
                                  .length = length,
                                  .crc32c = crc32c});
    }
    std::sort(ranges.begin(), ranges.end());
    for (size_t i = 1; i < ranges.size(); ++i) {
      RETURN_IF_FAIL(Require(ranges[i].first >= ranges[i - 1].second,
                             "tlcs overlapping aux sections"));
    }
    return Status::kSuccess;
  }

  static Status InitEagerDir(TlcsFile* f, bool always_spill) {
    if (f->dir_groups_.empty() || always_spill || f->block_count_ == 0) {
      return Status::kSuccess;
    }
    const size_t gc = f->dir_groups_.size();
    const size_t dir_eager_cap =
        std::min<size_t>(size_t{4} << 20, EffectiveColPoolMax() / 32);
    page_id_t max_pid = 0;
    for (const auto& gm : f->dir_groups_) {
      max_pid = std::max(max_pid, gm.max_pid);
    }
    const size_t pid_map_bytes =
        (max_pid < kMaxFlatPageId)
            ? (static_cast<size_t>(max_pid + 1) * sizeof(uint32_t))
            : (static_cast<size_t>(f->block_count_) * 32ULL);
    const size_t est =
        (static_cast<size_t>(f->block_count_) *
         (sizeof(BlkDir) + (size_t{f->column_count_} * sizeof(Meta)) +
          sizeof(page_id_t))) +
        pid_map_bytes;
    if (est == 0 || est > dir_eager_cap ||
        !Budget::Global().TryReserveWithReclaim(MemoryPoolKind::kColumnar,
                                                est)) {
      return Status::kSuccess;
    }
    f->eager_dir_reserved_bytes_ = est;
    f->AddReclaimableBytes(est);
    std::vector<DirGrpPtr> loaded;
    loaded.reserve(gc);
    uint64_t dir_rows = 0;
    for (uint32_t g = 0; g < gc; ++g) {
      auto dg = f->LoadDirGroupFromFd(g);
      if (!dg.HasValue()) {
        Budget::Global().Release(MemoryPoolKind::kColumnar, est);
        f->SubReclaimableBytes(est);
        f->eager_dir_reserved_bytes_ = 0;
        return dg.GetStatus();
      }
      for (const auto& b : dg.Value()->blocks) {
        dir_rows += b.row_count;
      }
      loaded.push_back(dg.MoveValue());
    }
    if (dir_rows != f->total_rows_) {
      Budget::Global().Release(MemoryPoolKind::kColumnar, est);
      f->SubReclaimableBytes(est);
      f->eager_dir_reserved_bytes_ = 0;
      return Corrupt("tlcs header/directory row count mismatch");
    }
    std::unique_lock dlk(f->dir_cache_mu_);
    f->eager_dir_group_count_ = gc;
    f->eager_dir_evicted_.store(false, std::memory_order_release);
    if (max_pid < kMaxFlatPageId) {
      f->flat_page_to_block_.assign(max_pid + 1,
                                    LSTableStore::kInvalidBlockIndex);
    }
    uint32_t bidx = 0;
    for (const auto& grp : loaded) {
      for (const page_id_t pid : grp->pids) {
        if (pid < f->flat_page_to_block_.size()) {
          if (f->flat_page_to_block_[pid] == LSTableStore::kInvalidBlockIndex) {
            f->flat_page_to_block_[pid] = bidx;
          }
        } else {
          f->page_to_block_.emplace(pid, bidx);
        }
        ++bidx;
      }
    }
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
    // NOLINTNEXTLINE(modernize-avoid-c-arrays)
    f->eager_dir_groups_ = std::make_unique<EagerDirSlot[]>(gc);
    for (size_t g = 0; g < gc; ++g) {
      f->eager_dir_groups_[g].group.store(std::move(loaded[g]),
                                          std::memory_order_release);
    }
#else
    f->eager_dir_groups_ = std::move(loaded);
#endif
    return Status::kSuccess;
  }

  // `ineligible_out`, when given, reports a decline that is permanent for this
  // file under the current budget (empty file, or over the mmap caps), unlike
  // pressure, AlwaysSpill, or a failed mmap call.
  static MmapPtr EnsureResidentMmap(const TlcsFile* f,
                                    bool* ineligible_out = nullptr) {
    const auto ineligible = [&] {
      if (ineligible_out != nullptr) {
        *ineligible_out = true;
      }
      return nullptr;
    };
    if (ineligible_out != nullptr) {
      *ineligible_out = false;
    }
    if (auto cur = f->SnapshotResidentMmap();
        cur != nullptr && cur->IsValid()) {
      return cur;
    }
    if (f->file_size_ == 0) {
      return ineligible();
    }
    const auto& budget = Budget::Global();
    if (budget.AlwaysSpillEnabled() || budget.UnderMemoryPressure()) {
      return nullptr;
    }
    const uint64_t col_max = EffectiveColPoolMax();
    const auto env_mmap = ParseU64Env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", false);
    const uint64_t mmap_cap = std::min<uint64_t>(
        col_max / 2, env_mmap.value_or(kDefaultResidentMmapLimitBytes));
    const uint64_t map_cap =
        ComputeMapOnlyCap(budget.Limit(), col_max, env_mmap);
    if (mmap_cap == 0 || f->file_size_ > map_cap) {
      return ineligible();
    }
    auto mp = std::make_shared<platform::MemoryMap>();
    if (mp->OpenFd(f->fd_) != 0 || !mp->IsValid()) {
      return nullptr;
    }
    AdviseHugePages(const_cast<uint8_t*>(mp->Data()), mp->Size());
    std::unique_lock lk(f->resident_mu_);
    if (f->resident_mmap_ != nullptr && f->resident_mmap_->IsValid()) {
      f->TouchCacheRecency();
      return f->resident_mmap_;
    }
    f->resident_mmap_ = std::move(mp);
    f->mmap_remap_pending_.store(false, std::memory_order_relaxed);
    f->TouchCacheRecency();
    return f->resident_mmap_;
  }

  // Re-maps a resident_mmap_ that tracked-budget reclaim dropped, at most once
  // per scan read context. The mapping charges nothing to kColumnar, so it
  // cannot evict another table; it waits until neither tracked usage nor RSS
  // is over its soft line and kColumnar bytes reclaim cannot free (pins and
  // other non-cache charges) are back under 3/4 of the pool, so a pass that is
  // still short does not unmap it straight away. One reader claims the
  // re-map; concurrent readers keep pread for their context. A file no longer
  // eligible is not retried.
  static MmapPtr RemapDroppedResidentMmap(const TlcsFile* f) noexcept {
    const auto& budget = Budget::Global();
    const size_t col_max = EffectiveColPoolMax();
    const size_t used = budget.ColumnarUsed();
    const size_t evictable = budget.ReclaimableColumnarBytesEstimate();
    const size_t unevictable = used > evictable ? used - evictable : 0;
    if (budget.AlwaysSpillEnabled() || budget.UnderMemoryPressure() ||
        unevictable >= col_max - (col_max / 4)) {
      return nullptr;
    }
    bool pending = true;
    if (!f->mmap_remap_pending_.compare_exchange_strong(
            pending, false, std::memory_order_acq_rel,
            std::memory_order_relaxed)) {
      return nullptr;
    }
    MmapPtr mp;
    bool ineligible = false;
    try {
      mp = EnsureResidentMmap(f, &ineligible);
    } catch (const std::bad_alloc&) {
      mp = nullptr;
    }
    if (mp == nullptr && !ineligible) {
      f->mmap_remap_pending_.store(true, std::memory_order_release);
    }
    return mp;
  }

  static void ResolveSynopses(
      const TlcsFile* f, slot_t col, LSTableColumnCacheEntry* e,
      const std::vector<std::shared_ptr<const DirGroup>>& groups) {
    e->is_unsigned =
        col < f->col_unsigned_.size() && f->col_unsigned_[col] != 0;
    if (f->has_col_synopses_ && col < f->col_synopses_.size()) {
      const auto& s = f->col_synopses_[col];
      e->has_null = s.has_null;
      e->is_monotonic = s.is_monotonic;
      e->is_unique_nonnull = s.is_unique_nonnull;
      e->is_identity_1_to_n = s.is_identity_1_to_n;
      e->min_int = s.min_int;
      e->max_int = s.max_int;
      return;
    }
    for (const auto& g : groups) {
      for (const auto& blk : g->blocks) {
        const auto& m = blk.columns[col];
        e->has_null = e->has_null || m.has_null;
        if (m.has_min_max) {
          e->min_int = std::min(e->min_int, m.min_int);
          e->max_int = std::max(e->max_int, m.max_int);
        }
      }
    }
  }

  template <typename MapT>
  static void FillPidLookup(std::span<const page_id_t> pids,
                            std::vector<uint32_t>* flat, MapT* map) {
    const page_id_t mx = pids.empty() ? 0 : *std::ranges::max_element(pids);
    if (mx <= kMaxFlatPageId) {
      flat->assign(mx + 1, LSTableStore::kInvalidBlockIndex);
      for (size_t i = 0; i < pids.size(); ++i) {
        (*flat)[pids[i]] = static_cast<uint32_t>(i);
      }
    } else {
      map->reserve(pids.size());
      for (size_t i = 0; i < pids.size(); ++i) {
        (*map)[pids[i]] = static_cast<typename MapT::mapped_type>(i);
      }
    }
  }

  static void InitPidMap(const TlcsFile* f,
                         const std::vector<DirGrpPtr>& groups,
                         std::vector<page_id_t>* pids,
                         std::vector<uint32_t>* flat,
                         std::unordered_map<page_id_t, size_t>* map) {
    pids->clear();
    pids->reserve(f->block_count_);
    for (const auto& g : groups) {
      for (const auto& blk : g->blocks) {
        pids->push_back(blk.pid);
      }
    }
    FillPidLookup(*pids, flat, map);
  }

  struct ChargedByteBuffer {
    // NOLINTNEXTLINE(modernize-avoid-c-arrays)
    std::unique_ptr<uint8_t[]> data;
    size_t charged_bytes{0};

    ChargedByteBuffer() = default;
    ChargedByteBuffer(const ChargedByteBuffer&) = delete;
    ChargedByteBuffer& operator=(const ChargedByteBuffer&) = delete;
    ChargedByteBuffer(ChargedByteBuffer&&) = delete;
    ChargedByteBuffer& operator=(ChargedByteBuffer&&) = delete;
    ~ChargedByteBuffer() {
      if (charged_bytes > 0) {
        Budget::Global().Release(MemoryPoolKind::kColumnar, charged_bytes);
      }
    }
  };

  static StatusOr<std::shared_ptr<ChargedByteBuffer>> AllocChargedBytes(
      size_t bytes, const char* oom_msg) {
    Status reserve_st;
    if (bytes > 0 && !ReserveColumnarWithReclaim(bytes, &reserve_st)) {
      return reserve_st;
    }
    std::shared_ptr<ChargedByteBuffer> buf;
    try {
      buf = std::make_shared<ChargedByteBuffer>();
    } catch (const std::bad_alloc&) {
      if (bytes > 0) {
        Budget::Global().Release(MemoryPoolKind::kColumnar, bytes);
      }
      return StatusError(StatusCode::kMemoryLimitExceeded, oom_msg);
    }
    buf->charged_bytes = bytes;
    if (bytes > 0) {
      // NOLINTNEXTLINE(modernize-avoid-c-arrays)
      buf->data.reset(new (std::nothrow) uint8_t[bytes]);
      if (buf->data == nullptr) {
        return StatusError(StatusCode::kMemoryLimitExceeded, oom_msg);
      }
    }
    return buf;
  }

  struct ChargedDecodedChunk {
    Chunk chunk;
    size_t charged_bytes{0};

    explicit ChargedDecodedChunk(Chunk&& c) noexcept : chunk(std::move(c)) {}
    explicit ChargedDecodedChunk(const Chunk& c) : chunk(c) {}
    ChargedDecodedChunk(const ChargedDecodedChunk&) = delete;
    ChargedDecodedChunk& operator=(const ChargedDecodedChunk&) = delete;
    ChargedDecodedChunk(ChargedDecodedChunk&&) = delete;
    ChargedDecodedChunk& operator=(ChargedDecodedChunk&&) = delete;
    ~ChargedDecodedChunk() {
      if (charged_bytes > 0) {
        Budget::Global().Release(MemoryPoolKind::kColumnar, charged_bytes);
      }
    }
  };

  static uint8_t NoteSequentialBlock(MmapReadContext* ctx,
                                     uint32_t block_idx) noexcept {
    if (ctx == nullptr) {
      return 0;
    }
    if (ctx->readahead_last_block == block_idx) {
      return ctx->readahead_seq_hits;
    }
    constexpr uint32_t kMaxSeqStride = 4;
    if (ctx->readahead_last_block != std::numeric_limits<uint32_t>::max() &&
        block_idx > ctx->readahead_last_block &&
        block_idx - ctx->readahead_last_block <= kMaxSeqStride) {
      if (ctx->readahead_seq_hits < 3) {
        ++ctx->readahead_seq_hits;
      }
    } else {
      ctx->readahead_seq_hits = 0;
    }
    ctx->readahead_last_block = block_idx;
    return ctx->readahead_seq_hits;
  }

  static PinnedRawExtent LookupRawExtent(const TlcsFile* f, uint64_t off,
                                         uint64_t sz) noexcept {
    if (sz == 0 || f->raw_extent_bytes_.load(std::memory_order_relaxed) == 0) {
      return {};
    }
    std::scoped_lock lk(f->raw_extent_mu_);
    for (auto& e : f->raw_extents_) {
      if (off >= e.off && InWindow(off - e.off, sz, e.len)) {
        e.last_use = ++f->raw_extent_tick_;
        f->TouchCacheRecency();
        return {e.owner, e.data, e.off, e.len};
      }
    }
    return {};
  }

  static std::shared_ptr<ChargedByteBuffer> TryAllocSoftChargedBytes(
      size_t bytes) noexcept {
    if (bytes == 0 ||
        !Budget::Global().TryReserve(MemoryPoolKind::kColumnar, bytes, true)) {
      return nullptr;
    }
    size_t reserved = bytes;
    const UnwindGuard release_reserved([&] {
      if (reserved > 0) {
        Budget::Global().Release(MemoryPoolKind::kColumnar, reserved);
      }
    });
    std::shared_ptr<ChargedByteBuffer> buf;
    try {
      buf = std::make_shared<ChargedByteBuffer>();
    } catch (const std::bad_alloc&) {
      return nullptr;
    }
    buf->charged_bytes = std::exchange(reserved, 0);
    // NOLINTNEXTLINE(modernize-avoid-c-arrays)
    buf->data.reset(new (std::nothrow) uint8_t[bytes]);
    if (buf->data == nullptr) {
      return nullptr;
    }
    return buf;
  }

  static StatusOr<PinnedRawExtent> FetchRawExtent(const TlcsFile* f,
                                                  uint64_t off,
                                                  uint64_t min_need,
                                                  size_t target_len,
                                                  size_t cache_cap) {
    if (f->fd_ < 0 || off >= f->file_size_ || min_need == 0 ||
        target_len < min_need || cache_cap < kMinRawExtentBytes) {
      return PinnedRawExtent{};
    }
    const uint64_t avail_file = f->file_size_ - off;
    if (avail_file < min_need) {
      return PinnedRawExtent{};
    }
    const size_t extent_len =
        static_cast<size_t>(std::min<uint64_t>(target_len, avail_file));
    if (extent_len > cache_cap || extent_len > UINT32_MAX) {
      return PinnedRawExtent{};
    }
    auto evict_locked = [&](std::array<std::shared_ptr<const void>,
                                       kMaxRawExtentEntries>* dropped,
                            size_t* dropped_n) noexcept {
      while (!f->raw_extents_.empty() &&
             (f->raw_extent_bytes_.load(std::memory_order_relaxed) >
                  cache_cap - extent_len ||
              f->raw_extents_.size() >= kMaxRawExtentEntries) &&
             *dropped_n < dropped->size()) {
        auto oldest = std::ranges::min_element(f->raw_extents_, {},
                                               &RawExtentEntry::last_use);
        const size_t elen = oldest->len;
        f->raw_extent_bytes_.fetch_sub(elen, std::memory_order_relaxed);
        f->SubReclaimableBytes(elen);
        (*dropped)[(*dropped_n)++] = std::move(oldest->owner);
        *oldest = std::move(f->raw_extents_.back());
        f->raw_extents_.pop_back();
      }
    };
    if (f->raw_extent_bytes_.load(std::memory_order_relaxed) >
        cache_cap - extent_len) {
      std::array<std::shared_ptr<const void>, kMaxRawExtentEntries> dropped;
      size_t dropped_n = 0;
      {
        std::scoped_lock lk(f->raw_extent_mu_);
        evict_locked(&dropped, &dropped_n);
      }
      for (size_t i = 0; i < dropped_n; ++i) {
        dropped[i].reset();
      }
    }
    auto buf = TryAllocSoftChargedBytes(extent_len);
    if (buf == nullptr) {
      return PinnedRawExtent{};
    }
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    RETURN_IF_FAIL(PreadAllFd(f->fd_, buf->data.get(), extent_len, off));
    OocQueryScope::RecordTlcsRead(0, extent_len, false);
    PinnedRawExtent result{buf, buf->data.get(), off,
                           static_cast<uint32_t>(extent_len)};
    std::array<std::shared_ptr<const void>, kMaxRawExtentEntries> dropped;
    size_t dropped_n = 0;
    {
      std::scoped_lock lk(f->raw_extent_mu_);
      for (auto& e : f->raw_extents_) {
        if (off >= e.off && InWindow(off - e.off, extent_len, e.len)) {
          e.last_use = ++f->raw_extent_tick_;
          f->TouchCacheRecency();
          result = {e.owner, e.data, e.off, e.len};
          break;
        }
      }
      if (result.owner == buf) {
        evict_locked(&dropped, &dropped_n);
        if (f->raw_extent_bytes_.load(std::memory_order_relaxed) <=
                cache_cap - extent_len &&
            f->raw_extents_.size() < kMaxRawExtentEntries) {
          try {
            f->raw_extents_.push_back({.owner = result.owner,
                                       .data = result.data,
                                       .off = off,
                                       .len = static_cast<uint32_t>(extent_len),
                                       .last_use = ++f->raw_extent_tick_});
            f->raw_extent_bytes_.fetch_add(extent_len,
                                           std::memory_order_relaxed);
            f->AddReclaimableBytes(extent_len);
            f->TouchCacheRecency();
          } catch (const std::bad_alloc&) {
            // Best-effort cache install; caller still owns `result`.
          }
        }
      }
    }
    for (size_t i = 0; i < dropped_n; ++i) {
      dropped[i].reset();
    }
    return result;
  }

  static std::shared_ptr<const Chunk> LookupStreamCache(const TlcsFile* f,
                                                        uint64_t k) {
    auto& sh = f->stream_cache_shards_[HashU64(k) & (kStreamCacheShards - 1)];
    std::scoped_lock lk(sh.mu);
    if (const auto it = sh.map.find(k); it != sh.map.end()) {
      sh.lru.splice(sh.lru.begin(), sh.lru, it->second.lru_it);
      f->TouchCacheRecency();
      return it->second.chunk;
    }
    return nullptr;
  }

  static size_t EstimateDecodedChunkSizeBytes(const Chunk& c) noexcept {
    return sizeof(Chunk) + c.nulls.size() +
           (c.int_cells.size() * sizeof(int64_t)) +
           (c.timestamp_cells.size() * sizeof(TimestampValue)) +
           (c.decimal128_cells.size() * sizeof(LSTableDecimal128)) +
           c.dict_codes.size() + c.varchar_bytes.size() +
           (c.varchar_ends.size() * sizeof(uint32_t));
  }

  static std::shared_ptr<const Chunk> AdmitStreamCache(const TlcsFile* f,
                                                       uint64_t k,
                                                       size_t cache_cap,
                                                       const Chunk& src) {
    // Reject chunks that cannot fit before locking the shard or copying `src`.
    // Use logical `.size()` here so reused caller buffers with inflated
    // `.capacity()` are not falsely skipped; `cb` below charges actual copied
    // capacity.
    const size_t min_cb = EstimateDecodedChunkSizeBytes(src);
    if (min_cb == 0 || min_cb > cache_cap) {
      return nullptr;
    }
    static_assert(kStreamCacheShards == 64);
    const uint64_t h = HashU64(k);
    const size_t sidx = h & (kStreamCacheShards - 1);
    auto& sh = f->stream_cache_shards_[sidx];
    static_assert(std::tuple_size_v<decltype(sh.seen_once)> == 64);
    bool admit = false;
    {
      std::scoped_lock lk(sh.mu);
      if (sh.seen_once_inserts >= 2048) {
        sh.seen_once.fill(0);
        sh.seen_once_inserts = 0;
      }
      // Partition `h` into disjoint 6-bit fields: [0..5] shard, [6..11] word,
      // [12..17] bit. Reusing [0..5] for the bit collapsed the 4,096-bit
      // per-shard filter to 64 bits and prevented reaching the reset threshold.
      const size_t wi = (h >> 6) & 63U;
      const uint64_t bit = uint64_t{1} << ((h >> 12) & 63U);
      if ((sh.seen_once[wi] & bit) == 0) {
        sh.seen_once[wi] |= bit;
        ++sh.seen_once_inserts;
      } else {
        admit = !sh.map.contains(k);
      }
    }
    if (!admit) {
      return nullptr;
    }
    auto evict_to_fit = [&](size_t need) {
      if (f->stream_cache_bytes_.load(std::memory_order_relaxed) <=
          cache_cap - need) {
        return;
      }
      std::vector<StreamCacheEntry> evicted;
      size_t evicted_b = 0;
      auto evict_shard = [&](StreamCacheShard& s, bool try_only) {
        std::unique_lock<std::mutex> lk(s.mu, std::defer_lock);
        if (try_only ? !lk.try_lock() : (lk.lock(), false)) {
          return;
        }
        DrainLru(
            s.lru, s.map, s.bytes, evicted_b,
            [&] {
              return f->stream_cache_bytes_.load(std::memory_order_relaxed) <=
                     cache_cap - need;
            },
            [&](StreamCacheEntry& e) {
              f->stream_cache_bytes_.fetch_sub(e.bytes,
                                               std::memory_order_relaxed);
              f->SubReclaimableBytes(e.bytes);
              evicted.push_back(std::move(e));
            });
      };
      evict_shard(sh, false);
      for (size_t probe = 1; probe < kStreamCacheShards &&
                             f->stream_cache_bytes_.load(
                                 std::memory_order_relaxed) > cache_cap - need;
           ++probe) {
        evict_shard(
            f->stream_cache_shards_[(sidx + probe) & (kStreamCacheShards - 1)],
            true);
      }
      // Dropping evicted entries releases kColumnar only for chunks not still
      // held by an active BufferPin.
      evicted.clear();
    };
    evict_to_fit(min_cb);
    if (f->stream_cache_bytes_.load(std::memory_order_relaxed) >
            cache_cap - min_cb ||
        !Budget::Global().TryReserve(MemoryPoolKind::kColumnar, min_cb, true)) {
      return nullptr;
    }
    size_t reserved = min_cb;
    const UnwindGuard release_reserved([&] {
      if (reserved > 0) {
        Budget::Global().Release(MemoryPoolKind::kColumnar, reserved);
      }
    });
    std::shared_ptr<ChargedDecodedChunk> owner;
    try {
      owner = std::make_shared<ChargedDecodedChunk>(src);
    } catch (const std::bad_alloc&) {
      return nullptr;
    }
    const size_t cb = EstimateDecodedChunkBytes(owner->chunk);
    if (cb == 0 || cb > cache_cap) {
      return nullptr;
    }
    if (cb > reserved) {
      evict_to_fit(cb);
      if (f->stream_cache_bytes_.load(std::memory_order_relaxed) >
              cache_cap - cb ||
          !Budget::Global().TryReserve(MemoryPoolKind::kColumnar, cb - reserved,
                                       true)) {
        return nullptr;
      }
      reserved = cb;
    } else if (cb < reserved) {
      Budget::Global().Release(MemoryPoolKind::kColumnar, reserved - cb);
      reserved = cb;
    }
    owner->charged_bytes = std::exchange(reserved, 0);
    std::shared_ptr<const Chunk> chunk_ptr(owner, &owner->chunk);
    std::shared_ptr<const Chunk> out;
    {
      std::scoped_lock lk(sh.mu);
      if (!sh.map.contains(k) &&
          f->stream_cache_bytes_.load(std::memory_order_relaxed) <=
              cache_cap - cb) {
        sh.lru.push_front(k);
        sh.map.emplace(
            k, StreamCacheEntry{
                   .chunk = chunk_ptr, .bytes = cb, .lru_it = sh.lru.begin()});
        sh.bytes += cb;
        f->stream_cache_bytes_.fetch_add(cb, std::memory_order_relaxed);
        f->AddReclaimableBytes(cb);
        f->TouchCacheRecency();
        out = std::move(chunk_ptr);
      }
    }
    return out;
  }

  static void InitCacheEntryBase(const TlcsFile* f, slot_t col,
                                 uint64_t generation, size_t est,
                                 const MmapPtr& mp, bool lazy,
                                 const std::vector<DirGrpPtr>& groups,
                                 LSTableColumnCacheEntry* e) {
    e->generation = generation;
    e->col_index = col;
    e->estimated_bytes = est;
    e->type = f->col_types_[col];
    e->decimal_kind = f->col_decimal_specs_[col].kind;
    e->decimal_scale = f->col_decimal_specs_[col].scale;
    e->is_block_lazy = lazy;
    e->backing_mmap = mp;
    e->dictionary = f->dicts_[col];
    ResolveSynopses(f, col, e, groups);
    e->blocks.resize(f->block_count_);
  }

  static Status ValidateOrBuildSchema(const TlcsFile* f, const Schema* expected,
                                      Schema* out) {
    if (expected != nullptr) {
      RETURN_IF_FAIL(Require(expected->ColumnCount() == f->column_count_,
                             "tlcs schema column count mismatch"));
      for (slot_t c = 0; c < f->column_count_; ++c) {
        const auto& sc = expected->GetColumn(c);
        RETURN_IF_FAIL(
            Require(sc.Type() == f->col_types_[c] &&
                        (sc.IsUnsigned() ? 1U : 0U) == f->col_unsigned_[c],
                    "tlcs schema column type mismatch"));
        if (sc.Type() == ValueType::kNumeric) {
          RETURN_IF_FAIL(
              Require(ClassifyLSTableDecimal(sc) == f->col_decimal_specs_[c],
                      "tlcs schema numeric precision/scale mismatch"));
        }
      }
    }
    if (out != nullptr) {
      std::vector<Column> cols;
      cols.reserve(f->column_count_);
      for (slot_t c = 0; c < f->column_count_; ++c) {
        Column col("c" + std::to_string(c), f->col_types_[c]);
        if (f->col_unsigned_[c] != 0) {
          col.SetUnsigned(true);
        }
        if (f->col_types_[c] == ValueType::kNumeric) {
          const LSTableDecimalSpec& spec = f->col_decimal_specs_[c];
          col.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
          col.SetNumericParameters(spec.precision, spec.scale);
        }
        cols.push_back(std::move(col));
      }
      *out = Schema("tlcs", std::move(cols));
    }
    return Status::kSuccess;
  }

  static void InitReclaimAndMmap(const std::shared_ptr<TlcsFile>& f,
                                 const Schema* expected_schema) {
    const size_t meta_est =
        sizeof(TlcsFile) + (f->dir_groups_.size() * sizeof(DirGroupMeta));
    if (Budget::Global().TryReserve(MemoryPoolKind::kColumnar, meta_est,
                                    true)) {
      f->meta_reserved_bytes_ = meta_est;
    } else if (Budget::Global().ReserveEmergency(MemoryPoolKind::kColumnar,
                                                 meta_est)) {
      f->meta_reserved_bytes_ = meta_est;
      f->meta_emergency_ = true;
    }
    f->TouchCacheRecency();
    f->cache_reclaim_bridge_ = std::make_shared<CacheReclaimBridge>();
    f->cache_reclaim_bridge_->self = f.get();
    std::weak_ptr<CacheReclaimBridge> weak = f->cache_reclaim_bridge_;
    f->cache_reclaim_hook_ = ScopedReclaimHook(
        ReclaimStage::kColumnar,
        [weak = std::move(weak)](size_t target) -> size_t {
          if (auto br = weak.lock()) {
            std::unique_lock<std::mutex> lk(br->mu, std::try_to_lock);
            if (!lk.owns_lock()) {
              NoteContendedReclaimSkip();
            } else if (br->self != nullptr) {
              return br->self->EvictDecodedCacheForReclaim(target);
            }
          }
          return 0;
        },
        f->cache_recency_, f->reclaimable_bytes_hint_);
    const bool always_spill = Budget::Global().AlwaysSpillEnabled();
    const auto env_mmap = ParseU64Env("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", false);
    const uint64_t col_max = EffectiveColPoolMax();
    const uint64_t col_used = Budget::Global().ColumnarUsed();
    const uint64_t mmap_cap = std::min<uint64_t>(
        col_max / 2, env_mmap.value_or(kDefaultResidentMmapLimitBytes));
    const uint64_t res_cap =
        ComputeEagerResidentCap(col_max, col_used, env_mmap);
    const uint64_t map_cap =
        ComputeMapOnlyCap(Budget::Global().Limit(), col_max, env_mmap);
    if (expected_schema != nullptr && !always_spill && mmap_cap > 0 &&
        f->file_size_ > 0 && f->file_size_ <= map_cap) {
      auto mp = std::make_shared<platform::MemoryMap>();
      if (mp->OpenFd(f->fd_) == 0 && mp->IsValid()) {
        AdviseHugePages(const_cast<uint8_t*>(mp->Data()), mp->Size());
        std::shared_ptr<LSTableStore> res_store;
        if (f->file_size_ <= res_cap &&
            !Budget::Global().UnderMemoryPressure()) {
          res_store = f->BuildResidentStoreInternal(*expected_schema, nullptr,
                                                    res_cap, mp);
        }
        std::unique_lock lk(f->resident_mu_);
        f->resident_mmap_ = std::move(mp);
        if (res_store != nullptr) {
          const size_t res_bytes = res_store->memory_charge != nullptr
                                       ? res_store->memory_charge->Bytes()
                                       : 0;
          f->resident_store_ = std::move(res_store);
          f->resident_store_bytes_ = res_bytes;
          f->AddReclaimableBytes(res_bytes);
        }
      }
    }
  }

  static StatusOr<DirGrpPtr> ResolveBlock(const TlcsFile* f, uint32_t bi,
                                          MmapReadContext* ctx,
                                          const BlkDir** out) {
    if (bi >= f->block_count_) {
      return BadArg("tlcs block index out of range");
    }
    const uint32_t g = bi / f->dir_group_size_, li = bi % f->dir_group_size_;
    DirGrpPtr dg;
    if (ctx != nullptr && ctx->cached_dg_idx == g && ctx->cached_dg) {
      dg = ctx->cached_dg;
    } else {
      ASSIGN_OR_RETURN(DirGrpPtr, loaded, f->GetDirGroup(g));
      dg = std::move(loaded);
      if (ctx != nullptr) {
        ctx->cached_dg = dg;
        ctx->cached_dg_idx = g;
      }
    }
    if (li >= dg->blocks.size()) {
      return Corrupt("tlcs dir group local block missing");
    }
    *out = &dg->blocks[li];
    return dg;
  }
};

TlcsFile::~TlcsFile() {
  if (cache_reclaim_bridge_ != nullptr) {
    std::scoped_lock lk(cache_reclaim_bridge_->mu);
    cache_reclaim_bridge_->self = nullptr;
  }
  reclaimable_bytes_hint_->store(0, std::memory_order_release);
  cache_reclaim_hook_.Reset();
  if (meta_reserved_bytes_ > 0) {
    if (meta_emergency_) {
      Budget::Global().ReleaseEmergency(MemoryPoolKind::kColumnar,
                                        meta_reserved_bytes_);
    } else {
      Budget::Global().Release(MemoryPoolKind::kColumnar, meta_reserved_bytes_);
    }
  }
  for (auto& sh : stream_cache_shards_) {
    sh.map.clear();
    sh.lru.clear();
    sh.bytes = 0;
  }
  stream_cache_bytes_.store(0, std::memory_order_relaxed);
  raw_extents_.clear();
  raw_extent_bytes_.store(0, std::memory_order_relaxed);
  const size_t rel_b = eager_dir_reserved_bytes_ + cache_bytes_ +
                       encoded_cache_bytes_ + dir_cache_bytes_ +
                       varchar_bounds_bytes_;
  if (rel_b > 0) {
    Budget::Global().Release(MemoryPoolKind::kColumnar, rel_b);
  }
  if (fd_ >= 0) {
    platform::ReleaseFile(fd_);
    fd_ = -1;
  }
}

void TlcsFile::ResetDecodeCallsForTest() {
  g_tlcs_telemetry_enabled.store(true, std::memory_order_release);
  g_tlcs_decode_calls.store(0, std::memory_order_release);
}
uint64_t TlcsFile::DecodeCallsForTest() {
  g_tlcs_telemetry_enabled.store(true, std::memory_order_release);
  return g_tlcs_decode_calls.load(std::memory_order_acquire);
}
void TlcsFile::SetColumnAccessTelemetryEnabledForTest(bool enabled) noexcept {
  g_tlcs_telemetry_enabled.store(enabled, std::memory_order_release);
}
void TlcsFile::ResetColumnAccessTelemetryForTest() noexcept {
  g_tlcs_telemetry_enabled.store(true, std::memory_order_release);
  std::scoped_lock lk(g_tlcs_col_access_mu);
  g_tlcs_col_access = ColumnAccessTelemetry{};
}
TlcsFile::ColumnAccessTelemetry
TlcsFile::GetColumnAccessTelemetryForTest() noexcept {
  std::scoped_lock lk(g_tlcs_col_access_mu);
  return g_tlcs_col_access;
}
uint64_t TlcsFile::ComputeMapOnlyCapForTest(
    uint64_t budget_limit, uint64_t effective_col_max,
    std::optional<uint64_t> env_limit) noexcept {
  return ComputeMapOnlyCap(budget_limit, effective_col_max, env_limit);
}
uint64_t TlcsFile::ComputeEagerResidentCapForTest(
    uint64_t effective_col_max, uint64_t col_used,
    std::optional<uint64_t> env_limit) noexcept {
  return ComputeEagerResidentCap(effective_col_max, col_used, env_limit);
}
Status TlcsFile::PreadWithRetryForTest(
    size_t len, uint64_t off,
    const std::function<int64_t(void*, size_t, uint64_t, int*)>& pread_fn,
    std::vector<uint8_t>* out) {
  if (out == nullptr || !pread_fn) {
    return BadArg("invalid pread retry test arguments");
  }
  out->resize(len);
  return PreadAllWithFn(len, off, out->data(), pread_fn);
}
uint64_t TlcsFile::CachedEncodedBlocksForTest() const {
  std::scoped_lock lk(cache_mu_);
  return static_cast<uint64_t>(encoded_cache_map_.size());
}

namespace {
size_t ComputeStreamCacheLimit(bool disabled,
                               std::optional<uint64_t> env_b) noexcept {
  if (disabled || Budget::Global().AlwaysSpillEnabled()) {
    return 0;
  }
  const size_t col_max = EffectiveColPoolMax();
  if (env_b.has_value()) {
    return static_cast<size_t>(std::min<uint64_t>(*env_b, col_max));
  }
  const uint64_t phys = CachedPhysicalMemoryBytes();
  const uint64_t pcap = phys > 0 ? (phys / 5) * 4 : uint64_t{col_max};
  return static_cast<size_t>(std::min<uint64_t>(col_max, pcap));
}
}  // namespace

size_t TlcsFile::StreamBlockCacheLimitBytesForTest() noexcept {
  return ComputeStreamCacheLimit(
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_TLCS_STREAM_CACHE") !=
          nullptr,
      ParseU64Env("TINYLAMB_TLCS_STREAM_CACHE_BYTES", true));
}

size_t TlcsFile::EffectiveStreamBlockCacheLimitBytes() const noexcept {
  return ComputeStreamCacheLimit(stream_cache_disabled_from_env_,
                                 stream_cache_env_bytes_);
}

size_t TlcsFile::EstimateDecodedChunkBytes(
    const DecodedColumnChunk& c) noexcept {
  return sizeof(DecodedColumnChunk) + c.nulls.capacity() +
         (c.int_cells.capacity() * sizeof(int64_t)) +
         (c.timestamp_cells.capacity() * sizeof(TimestampValue)) +
         (c.decimal128_cells.capacity() * sizeof(LSTableDecimal128)) +
         c.dict_codes.capacity() + c.varchar_bytes.capacity() +
         (c.varchar_ends.capacity() * sizeof(uint32_t));
}

void TlcsFile::SubReclaimableBytes(size_t bytes) const noexcept {
  if (bytes == 0) {
    return;
  }
  size_t cur = reclaimable_bytes_hint_->load(std::memory_order_relaxed);
  while (cur > 0 && !reclaimable_bytes_hint_->compare_exchange_weak(
                        cur, cur > bytes ? cur - bytes : 0,
                        std::memory_order_relaxed, std::memory_order_relaxed)) {
  }
}

void TlcsFile::TouchCacheRecency() const noexcept {
  TableIncarnation::TouchRecency(*cache_recency_);
}

MmapPtr TlcsFile::SnapshotResidentMmap() const noexcept {
  std::shared_lock lk(resident_mu_);
  if (resident_mmap_ != nullptr) {
    TouchCacheRecency();
  }
  return resident_mmap_;
}

const platform::MemoryMap* TlcsFile::ResolveMmap(
    MmapReadContext* ctx, MmapPtr* owned_pin) const noexcept {
  MmapPtr* slot = ctx != nullptr ? &ctx->mmap_pin : owned_pin;
  if (ctx == nullptr || !ctx->mmap_checked) {
    *slot = SnapshotResidentMmap();
    if (ctx != nullptr) {
      if (*slot == nullptr &&
          mmap_remap_pending_.load(std::memory_order_relaxed)) {
        *slot = Helper::RemapDroppedResidentMmap(this);
      }
      ctx->mmap_checked = true;
    }
  }
  return (*slot != nullptr && (*slot)->IsValid()) ? slot->get() : nullptr;
}

size_t TlcsFile::EvictDecodedCacheForReclaim(
    size_t target_bytes) const noexcept {
  if (target_bytes == 0) {
    return 0;
  }
  size_t freed = 0;
  {
    std::unique_lock lk(cache_mu_, std::try_to_lock);
    if (!lk.owns_lock()) {
      NoteContendedReclaimSkip();
    } else if (cache_bytes_ > 0 || encoded_cache_bytes_ > 0) {
      size_t cf = 0;
      const auto stop = [&] { return cf >= target_bytes; };
      try {
        DrainLru(cache_lru_, cache_map_, cache_bytes_, cf, stop, [](auto&) {});
        DrainLru(encoded_cache_lru_, encoded_cache_map_, encoded_cache_bytes_,
                 cf, stop, [](auto&) {});
      } catch (const std::bad_alloc&) {
        // Best-effort cache reclaim under allocation failure; keep any freed
        // bytes accounted below.
        (void)cf;
      }
      if (cf > 0) {
        SubReclaimableBytes(cf);
        Budget::Global().Release(MemoryPoolKind::kColumnar, cf);
        freed += cf;
      }
    }
  }
  if (freed < target_bytes &&
      raw_extent_bytes_.load(std::memory_order_relaxed) > 0) {
    size_t actual_rf = 0;
    while (freed + actual_rf < target_bytes) {
      const size_t rel_before = Budget::ThreadColumnarReleasedBytes();
      std::array<std::shared_ptr<const void>, kMaxRawExtentEntries> dropped;
      size_t dropped_n = 0;
      size_t drained = 0;
      {
        std::unique_lock lk(raw_extent_mu_, std::try_to_lock);
        if (!lk.owns_lock()) {
          NoteContendedReclaimSkip();
          break;
        }
        while (!raw_extents_.empty() &&
               freed + actual_rf + drained < target_bytes &&
               dropped_n < dropped.size()) {
          auto oldest = std::ranges::min_element(raw_extents_, {},
                                                 &RawExtentEntry::last_use);
          const size_t elen = oldest->len;
          drained += elen;
          raw_extent_bytes_.fetch_sub(elen, std::memory_order_relaxed);
          SubReclaimableBytes(elen);
          dropped[dropped_n++] = std::move(oldest->owner);
          *oldest = std::move(raw_extents_.back());
          raw_extents_.pop_back();
        }
      }
      for (size_t i = 0; i < dropped_n; ++i) {
        dropped[i].reset();
      }
      actual_rf += Budget::ThreadColumnarReleasedBytes() - rel_before;
      if (drained == 0) {
        break;
      }
    }
    freed += actual_rf;
  }
  if (freed < target_bytes) {
    std::vector<DirGrpPtr> dropped_eager, dropped_cached;
    std::vector<uint32_t> dropped_flat;
    std::unordered_map<page_id_t, uint32_t> dropped_map;
    size_t dir_freed = 0;
    {
      std::unique_lock lk(dir_cache_mu_, std::try_to_lock);
      if (!lk.owns_lock()) {
        NoteContendedReclaimSkip();
      } else {
        DrainLru(
            dir_cache_lru_, dir_cache_map_, dir_cache_bytes_, dir_freed,
            [&] { return freed + dir_freed >= target_bytes; },
            [&](auto& e) {
              try {
                dropped_cached.push_back(std::move(e.group));
              } catch (const std::bad_alloc&) {
                e.group.reset();
              }
            });
        const bool has_eager =
            eager_dir_group_count_ > 0 &&
            !eager_dir_evicted_.load(std::memory_order_acquire);
        if (freed + dir_freed < target_bytes &&
            (has_eager || !flat_page_to_block_.empty() ||
             !page_to_block_.empty())) {
          if (has_eager) {
            eager_dir_evicted_.store(true, std::memory_order_release);
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
            for (size_t i = 0; i < eager_dir_group_count_; ++i) {
              auto ev = eager_dir_groups_[i].group.exchange(
                  nullptr, std::memory_order_acq_rel);
              if (ev != nullptr) {
                try {
                  dropped_eager.push_back(std::move(ev));
                } catch (const std::bad_alloc&) {
                  ev.reset();
                }
              }
            }
#else
            {
              std::unique_lock elk(eager_dir_mu_);
              dropped_eager.swap(eager_dir_groups_);
            }
#endif
          }
          dropped_flat.swap(flat_page_to_block_);
          dropped_map.swap(page_to_block_);
          dir_freed += eager_dir_reserved_bytes_;
          eager_dir_reserved_bytes_ = 0;
        }
      }
    }
    dropped_eager.clear();
    dropped_cached.clear();
    dropped_flat.clear();
    dropped_map.clear();
    if (dir_freed > 0) {
      SubReclaimableBytes(dir_freed);
      Budget::Global().Release(MemoryPoolKind::kColumnar, dir_freed);
      freed += dir_freed;
    }
  }
  if (freed < target_bytes &&
      stream_cache_bytes_.load(std::memory_order_relaxed) > 0) {
    size_t actual_sf = 0;
    for (size_t s = 0;
         s < kStreamCacheShards && freed + actual_sf < target_bytes; ++s) {
      auto& sh = stream_cache_shards_[s];
      while (freed + actual_sf < target_bytes) {
        const size_t rel_before = Budget::ThreadColumnarReleasedBytes();
        std::vector<std::shared_ptr<const Chunk>> dropped;
        size_t drained = 0;
        {
          std::unique_lock lk(sh.mu, std::try_to_lock);
          if (!lk.owns_lock()) {
            NoteContendedReclaimSkip();
            break;
          }
          if (sh.bytes == 0) {
            break;
          }
          DrainLru(
              sh.lru, sh.map, sh.bytes, drained,
              [&] { return freed + actual_sf + drained >= target_bytes; },
              [&](StreamCacheEntry& e) {
                stream_cache_bytes_.fetch_sub(e.bytes,
                                              std::memory_order_relaxed);
                SubReclaimableBytes(e.bytes);
                try {
                  dropped.push_back(std::move(e.chunk));
                } catch (const std::bad_alloc&) {
                  e.chunk.reset();
                }
              });
        }
        dropped.clear();
        actual_sf += Budget::ThreadColumnarReleasedBytes() - rel_before;
        if (drained == 0) {
          break;
        }
      }
    }
    freed += actual_sf;
  }
  const bool from_rss_pressure =
      Budget::CurrentReclaimContext().from_rss_pressure;
  if (freed < target_bytes) {
    std::shared_ptr<const LSTableStore> old_res;
    {
      std::unique_lock lk(resident_mu_, std::try_to_lock);
      if (!lk.owns_lock()) {
        NoteContendedReclaimSkip();
      } else if (resident_store_ != nullptr) {
        old_res = std::move(resident_store_);
        SubReclaimableBytes(resident_store_bytes_);
        resident_store_bytes_ = 0;
      }
    }
    if (old_res != nullptr) {
      const size_t before = Budget::Global().ColumnarUsed();
      old_res.reset();
      const size_t after = Budget::Global().ColumnarUsed();
      if (before > after) {
        freed += (before - after);
      }
    }
  }
  if (freed < target_bytes) {
    std::unordered_map<slot_t,
                       std::shared_ptr<const std::vector<VarcharBlockBound>>>
        dropped_vb;
    size_t vbf = 0;
    {
      std::unique_lock lk(varchar_bounds_mu_, std::try_to_lock);
      if (!lk.owns_lock()) {
        NoteContendedReclaimSkip();
      } else if (varchar_bounds_bytes_ > 0) {
        dropped_vb.swap(varchar_bounds_cache_);
        vbf = varchar_bounds_bytes_;
        varchar_bounds_bytes_ = 0;
      }
    }
    dropped_vb.clear();
    if (vbf > 0) {
      SubReclaimableBytes(vbf);
      Budget::Global().Release(MemoryPoolKind::kColumnar, vbf);
      freed += vbf;
    }
  }
  if (freed < target_bytes) {
    std::shared_ptr<const ParachuteIndex> dropped_p;
    size_t pf = 0;
    {
      std::unique_lock lk(parachute_mu_, std::try_to_lock);
      if (!lk.owns_lock()) {
        NoteContendedReclaimSkip();
      } else if (cached_parachute_ != nullptr &&
                 cached_parachute_.use_count() == 1) {
        dropped_p = std::move(cached_parachute_);
        pf = cached_parachute_bytes_;
        cached_parachute_bytes_ = 0;
        SubReclaimableBytes(pf);
      }
    }
    dropped_p.reset();
    freed += pf;
  }
  if (freed < target_bytes || from_rss_pressure) {
    MmapPtr old_mmap;
    MmapPtr snap;
    {
      std::unique_lock lk(resident_mu_, std::try_to_lock);
      if (!lk.owns_lock()) {
        // Only an RSS pass had untracked pages to return here.
        if (from_rss_pressure) {
          NoteContendedReclaimSkip();
        }
      } else if (resident_mmap_ != nullptr) {
        // RSS pressure advises the mapping, pinned or not, and keeps it:
        // MADV_DONTNEED returns its pages as an unmap would. Only a
        // tracked-budget pass still short drops an unpinned mapping (never
        // advising a pinned one), and ResolveMmap re-maps it later.
        if (from_rss_pressure) {
          snap = resident_mmap_;
        } else if (resident_mmap_.use_count() == 1) {
          old_mmap = std::move(resident_mmap_);
          mmap_remap_pending_.store(true, std::memory_order_release);
        }
      }
    }
    // Release resident_mu_ before unmapping or advising; never add Size() to
    // tracked `freed`.
    if (old_mmap != nullptr) {
      old_mmap.reset();
    } else if (snap != nullptr) {
      // AdviseDontNeed reports 0 tracked bytes, so InvokeReclaimStage keeps
      // walking newer (hotter) files after a colder file already relieved RSS.
      // Re-sample live RSS and stop advising hotter mappings only once RSS
      // drops below RssWarnLimit minus a headroom margin (`max(target, lim/8)`)
      // so subsequent untracked faults/spikes do not immediately breach Limit.
      const auto& budget = Budget::Global();
      const size_t rss_warn = budget.RssWarnLimit();
      const size_t margin = std::max(target_bytes, budget.Limit() / 8);
      const size_t stop_rss = rss_warn > margin ? rss_warn - margin : 0;
      const uint64_t live_rss =
          stop_rss > 0 ? budget.SampledRssBytes(/*force_refresh=*/true) : 0;
      if (live_rss == 0 || live_rss > stop_rss) {
        snap->AdviseDontNeed(0, snap->Size());
      }
    }
  }
  return freed;
}

Status TlcsFile::LoadDirGroupPids(uint32_t g,
                                  std::vector<page_id_t>* out) const {
  if (g >= dir_groups_.size()) {
    return BadArg("tlcs dir group out of range");
  }
  const auto& gm = dir_groups_[g];
  const size_t bytes = size_t{gm.block_count} * sizeof(page_id_t);
  std::vector<uint8_t> buf;
  MmapPtr pin;
  U8Span sp;
  RETURN_IF_FAIL(
      (StreamReader{fd_, ResolveMmap(nullptr, &pin), file_size_, false, &buf})
          .Read(gm.group_offset, bytes, 0, nullptr, &sp));
  RETURN_IF_FAIL(Require(Crc32C(sp.data(), bytes) == gm.pid_crc32c,
                         "tlcs dir pid crc mismatch"));
  out->resize(gm.block_count);
  size_t pos = 0;
  for (uint32_t i = 0; i < gm.block_count; ++i) {
    RETURN_IF_FAIL(
        Require(ReadLe(sp, &pos, &(*out)[i]), "tlcs truncated dir pids"));
  }
  return Status::kSuccess;
}

StatusOr<DirGrpPtr> TlcsFile::LoadDirGroupFromFd(uint32_t g) const {
  if (g >= dir_groups_.size()) {
    return BadArg("tlcs dir group out of range");
  }
  const auto& gm = dir_groups_[g];
  const uint64_t pbytes = uint64_t{gm.block_count} * sizeof(page_id_t);
  const uint64_t total = pbytes + gm.body_size;
  std::vector<uint8_t> buf;
  MmapPtr pin;
  U8Span sp;
  RETURN_IF_FAIL(
      (StreamReader{fd_, ResolveMmap(nullptr, &pin), file_size_, false, &buf})
          .Read(gm.group_offset, total, 0, nullptr, &sp));
  RETURN_IF_FAIL(
      Require(Crc32C(sp.data(), static_cast<size_t>(pbytes)) == gm.pid_crc32c,
              "tlcs dir group pid crc"));
  RETURN_IF_FAIL(
      Require(Crc32C(sp.data() + pbytes, static_cast<size_t>(gm.body_size)) ==
                  gm.body_crc32c,
              "tlcs dir group body crc"));
  std::vector<page_id_t> pids(gm.block_count);
  size_t pos = 0;
  for (uint32_t i = 0; i < gm.block_count; ++i) {
    (void)ReadLe(sp, &pos, &pids[i]);
  }
  auto dg = std::make_shared<DirGroup>();
  RETURN_IF_FAIL(ParseDirGroupBody(
      sp.subspan(static_cast<size_t>(pbytes),
                 static_cast<size_t>(gm.body_size)),
      gm.block_count, column_count_, col_types_, col_unsigned_,
      col_decimal_specs_, dicts_, file_size_, file_size_, pids, dg.get()));
  return dg;
}

void TlcsFile::SetBeforeDirGroupLoadHookForTest(
    std::function<void(uint32_t)> hook) const {
  std::function<void(uint32_t)> old;
  {
    std::scoped_lock lk(dir_inflight_mu_);
    old = std::move(before_dir_group_load_hook_for_test_);
    before_dir_group_load_hook_for_test_ = std::move(hook);
    has_before_dir_group_load_hook_for_test_.store(
        static_cast<bool>(before_dir_group_load_hook_for_test_),
        std::memory_order_release);
  }
}

StatusOr<DirGrpPtr> TlcsFile::GetDirGroup(uint32_t g) const {
  if (g >= dir_groups_.size()) {
    return BadArg("tlcs dir group out of range");
  }
  if (g < eager_dir_group_count_ &&
      !eager_dir_evicted_.load(std::memory_order_acquire)) {
#if defined(__cpp_lib_atomic_shared_ptr) && \
    __cpp_lib_atomic_shared_ptr >= 201711L
    if (auto p = eager_dir_groups_[g].group.load(std::memory_order_acquire)) {
      TouchCacheRecency();
      return p;
    }
#else
    std::shared_lock lk(eager_dir_mu_);
    if (g < eager_dir_groups_.size() && eager_dir_groups_[g]) {
      TouchCacheRecency();
      return eager_dir_groups_[g];
    }
#endif
  }
  {
    std::shared_lock lk(dir_cache_mu_);
    if (auto it = dir_cache_map_.find(g); it != dir_cache_map_.end()) {
      it->second.referenced.store(true, std::memory_order_relaxed);
      TouchCacheRecency();
      return it->second.group;
    }
  }
  std::shared_ptr<InflightDirLoad> inflight;
  bool leader = false;
  {
    std::scoped_lock lk(dir_inflight_mu_);
    if (auto it = dir_inflight_.find(g); it != dir_inflight_.end()) {
      inflight = it->second;
    } else {
      auto created = std::make_shared<InflightDirLoad>();
      dir_inflight_.emplace(g, created);
      inflight = std::move(created);
      leader = true;
    }
  }
  if (!leader) {
    std::unique_lock lk(inflight->mu);
    inflight->cv.wait(lk, [&] { return inflight->done; });
    return inflight->result;
  }
  StatusOr<DirGrpPtr> res{Status::kRuntimeError};
  {
    const UnwindGuard finish_load([&] {
      {
        std::scoped_lock lk(dir_inflight_mu_);
        if (auto it = dir_inflight_.find(g);
            it != dir_inflight_.end() && it->second == inflight) {
          dir_inflight_.erase(it);
        }
      }
      {
        std::scoped_lock lk(inflight->mu);
        inflight->result = res;
        inflight->done = true;
      }
      inflight->cv.notify_all();
    });
    try {
      if (has_before_dir_group_load_hook_for_test_.load(
              std::memory_order_acquire)) {
        std::function<void(uint32_t)> hook;
        {
          std::scoped_lock lk(dir_inflight_mu_);
          hook = before_dir_group_load_hook_for_test_;
        }
        if (hook) {
          hook(g);
        }
      }
      res = LoadDirGroupFromFd(g);
    } catch (const std::bad_alloc&) {
      res = Status::kMemoryLimitExceeded;
      throw;
    }
  }
  if (!res.HasValue()) {
    return res;
  }
  const DirGrpPtr& dg = res.Value();
  const size_t est =
      sizeof(DirGroup) +
      (dg->blocks.size() *
       (sizeof(BlkDir) + (size_t{column_count_} * sizeof(Meta))));
  const size_t cap = DirCacheLimitBytes();
  if (est <= cap &&
      Budget::Global().TryReserve(MemoryPoolKind::kColumnar, est, true)) {
    size_t evicted = 0;
    size_t dir_evicted = 0;
    {
      std::unique_lock lk(dir_cache_mu_);
      if (!dir_cache_map_.contains(g)) {
        DrainLru(
            dir_cache_lru_, dir_cache_map_, dir_cache_bytes_, dir_evicted,
            [&] { return dir_cache_bytes_ + est <= cap; }, [](auto&) {});
        evicted += dir_evicted;
        dir_cache_lru_.push_front(g);
        dir_cache_map_.try_emplace(g, dg, est, dir_cache_lru_.begin());
        dir_cache_bytes_ += est;
        SubReclaimableBytes(dir_evicted);
        AddReclaimableBytes(est);
        TouchCacheRecency();
      } else {
        evicted += est;
      }
    }
    if (evicted > 0) {
      Budget::Global().Release(MemoryPoolKind::kColumnar, evicted);
    }
  }
  return res;
}

bool TlcsFile::LoadAllDirGroups(std::vector<DirGrpPtr>* out) const {
  out->resize(dir_groups_.size());
  for (uint32_t g = 0; g < dir_groups_.size(); ++g) {
    auto r = GetDirGroup(g);
    if (!r.HasValue()) {
      return false;
    }
    (*out)[g] = r.MoveValue();
  }
  return true;
}

Status TlcsFile::CollectPageIds(std::vector<page_id_t>* out) const {
  out->clear();
  out->reserve(block_count_);
  for (uint32_t g = 0; g < dir_groups_.size(); ++g) {
    std::vector<page_id_t> gpids;
    RETURN_IF_FAIL(LoadDirGroupPids(g, &gpids));
    out->insert(out->end(), gpids.begin(), gpids.end());
  }
  return Status::kSuccess;
}

bool TlcsFile::TryBuildPidIndex() const noexcept {
  {
    std::shared_lock lk(dir_cache_mu_);
    if (!flat_page_to_block_.empty() || !page_to_block_.empty()) {
      return true;
    }
  }
  std::vector<page_id_t> pids;
  if (!CollectPageIds(&pids).ok()) {
    return false;
  }
  std::vector<uint32_t> flat;
  std::unordered_map<page_id_t, uint32_t> pmap;
  Helper::FillPidLookup(pids, &flat, &pmap);
  std::unique_lock lk(dir_cache_mu_);
  if (flat_page_to_block_.empty() && page_to_block_.empty()) {
    flat_page_to_block_ = std::move(flat);
    page_to_block_ = std::move(pmap);
  }
  return true;
}

uint32_t TlcsFile::FindBlockIndex(page_id_t pid) const {
  {
    std::shared_lock lk(dir_cache_mu_);
    if (!flat_page_to_block_.empty() || !page_to_block_.empty()) {
      if (pid < flat_page_to_block_.size()) {
        return flat_page_to_block_[pid];
      }
      const auto it = page_to_block_.find(pid);
      return it != page_to_block_.end() ? it->second
                                        : LSTableStore::kInvalidBlockIndex;
    }
  }
  if (block_count_ == 0 || dir_groups_.empty()) {
    return LSTableStore::kInvalidBlockIndex;
  }
  if (groups_monotonic_pids_) {
    const uint32_t g = BsearchDirGroup(
        dir_groups_, [&](const DirGroupMeta& gm) { return gm.last_pid < pid; });
    if (g >= dir_groups_.size() || pid < dir_groups_[g].first_pid) {
      return LSTableStore::kInvalidBlockIndex;
    }
    auto dg = GetDirGroup(g);
    if (!dg.HasValue()) {
      return LSTableStore::kInvalidBlockIndex;
    }
    const auto& pv = dg.Value()->pids;
    const auto it = std::ranges::lower_bound(pv, pid);
    if (it == pv.end() || *it != pid) {
      return LSTableStore::kInvalidBlockIndex;
    }
    return (g * dir_group_size_) + static_cast<uint32_t>(it - pv.begin());
  }
  if (TryBuildPidIndex()) {
    std::shared_lock lk(dir_cache_mu_);
    if (!flat_page_to_block_.empty() || !page_to_block_.empty()) {
      if (pid < flat_page_to_block_.size()) {
        return flat_page_to_block_[pid];
      }
      const auto it = page_to_block_.find(pid);
      return it != page_to_block_.end() ? it->second
                                        : LSTableStore::kInvalidBlockIndex;
    }
  }
  std::vector<page_id_t> pids;
  for (uint32_t g = 0; g < dir_groups_.size(); ++g) {
    const auto& gm = dir_groups_[g];
    if (pid < gm.min_pid || pid > gm.max_pid) {
      continue;
    }
    if (!LoadDirGroupPids(g, &pids).ok()) {
      continue;
    }
    for (uint32_t li = 0; li < pids.size(); ++li) {
      if (pids[li] == pid) {
        return (g * dir_group_size_) + li;
      }
    }
  }
  return LSTableStore::kInvalidBlockIndex;
}

StatusOr<uint32_t> TlcsFile::BlockRowCount(uint32_t idx,
                                           MmapReadContext* ctx) const {
  const BlkDir* blk = nullptr;
  ASSIGN_OR_RETURN(DirGrpPtr, dg, Helper::ResolveBlock(this, idx, ctx, &blk));
  (void)dg;
  return blk->row_count;
}
StatusOr<TlcsFile::BufferPin> TlcsFile::PinBlockColumn(
    uint32_t block_idx, slot_t col, const Schema& schema,
    MmapReadContext* read_ctx) const {
  std::array<BufferPin, 1> pin;
  const std::array<slot_t, 1> cols{col};
  RETURN_IF_FAIL(PinBlockColumns(block_idx, cols, schema, pin, read_ctx));
  return std::move(pin[0]);
}

Status TlcsFile::PinBlockColumns(uint32_t block_idx,
                                 std::span<const slot_t> cols,
                                 const Schema& schema, std::span<BufferPin> out,
                                 MmapReadContext* read_ctx) const {
  const auto unpin_all = [&] { std::ranges::fill(out, BufferPin{}); };
  unpin_all();
  if (out.size() != cols.size()) {
    return BadArg("tlcs pin output size mismatch");
  }
  for (const slot_t col : cols) {
    if (col >= column_count_) {
      return BadArg("tlcs pin column out of range");
    }
  }
  if (cols.empty()) {
    return Status::kSuccess;
  }
  const BlkDir* blk_p = nullptr;
  ASSIGN_OR_RETURN(DirGrpPtr, dg,
                   Helper::ResolveBlock(this, block_idx, read_ctx, &blk_p));
  (void)blk_p;
  MmapPtr mmap_pin;
  (void)ResolveMmap(read_ctx, &mmap_pin);
  // One decode for every column: on an unmapped file its cache misses share
  // coalesced StreamReader windows instead of one pread per stream.
  DecodedBlock blk;
  RETURN_IF_FAIL(DecodeBlockColumnsWithOptions(
      block_idx, cols, schema, &blk, /*materialize_dict_ints=*/true,
      /*io_scratch=*/nullptr, {}, /*read_projected_streams_directly=*/false, {},
      /*allow_zero_copy_cache=*/true, read_ctx));
  if (blk.columns.size() != cols.size() ||
      blk.cached_columns.size() != cols.size()) {
    return StatusError(StatusCode::kCorrupt, "tlcs pin decoded empty block");
  }
  const std::shared_ptr<const TlcsFile> self = shared_from_this();
  for (size_t i = 0; i < cols.size(); ++i) {
    std::shared_ptr<const DecodedColumnChunk> chunk =
        std::move(blk.cached_columns[i]);
    if (chunk == nullptr) {
      std::shared_ptr<Helper::ChargedDecodedChunk> owner;
      try {
        owner = std::make_shared<Helper::ChargedDecodedChunk>(
            std::move(blk.columns[i]));
      } catch (const std::bad_alloc&) {
        unpin_all();
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "out of memory pinning tlcs block column");
      }
      const size_t cb = EstimateDecodedChunkBytes(owner->chunk);
      Status reserve_st;
      if (cb > 0 && !ReserveColumnarWithReclaim(cb, &reserve_st)) {
        unpin_all();
        return reserve_st;
      }
      owner->charged_bytes = cb;
      chunk = std::shared_ptr<const DecodedColumnChunk>(owner, &owner->chunk);
    }
    BufferPin& pin = out[i];
    pin.file_ = self;
    pin.mmap_ = mmap_pin;
    pin.dir_group_ = dg;
    pin.chunk_ = std::move(chunk);
  }
  return Status::kSuccess;
}

std::optional<TlcsFile::ForBpSliceView> TlcsFile::PinnedForBpBlock::SliceAt(
    uint32_t row) const noexcept {
  if (!IsPinned() || row >= row_count_) {
    return std::nullopt;
  }
  constexpr size_t kTailPadBytes = 64;
  auto has_tail_64 = [&](const uint8_t* ptr, size_t len) noexcept -> bool {
    if (ptr == nullptr || raw_.empty()) {
      return true;
    }
    const auto* raw_end = raw_.data() + raw_.size();
    if (ptr < raw_.data() || ptr > raw_end) {
      return false;
    }
    const auto dist = static_cast<size_t>(raw_end - ptr);
    if (dist < len) {
      return false;
    }
    const size_t rem = dist - len;
    return tail_padded_64_ || rem >= kTailPadBytes;
  };
  if (encoding_ == Enc::kFor) {
    if (for_width_ == 0U) {
      return ForBpSliceView{
          .data = nullptr,
          .packed_bytes = 0,
          .first_row = 0,
          .available_rows = row_count_ - row,
          .base = for_base_,
          .stride = 1,
          .bit_width = 0,
          .msb_first = false,
          .fastlanes = false,
          .tail_padded_64 = true,
      };
    }
    const uint32_t avail = row_count_ - row;
    const size_t byte_off = static_cast<size_t>(row) * for_width_;
    const size_t byte_len = static_cast<size_t>(avail) * for_width_;
    if (byte_off > raw_.size() || byte_len > raw_.size() - byte_off ||
        byte_len > UINT32_MAX) {
      return std::nullopt;
    }
    const uint8_t* ptr = raw_.data() + byte_off;
    return ForBpSliceView{
        .data = ptr,
        .packed_bytes = static_cast<uint32_t>(byte_len),
        .first_row = 0,
        .available_rows = avail,
        .base = for_base_,
        .stride = 1,
        .bit_width = static_cast<uint8_t>(for_width_ * 8U),
        .msb_first = false,
        .fastlanes = false,
        .tail_padded_64 = has_tail_64(ptr, byte_len),
    };
  }
  if (encoding_ == Enc::kBitPackedFor) {
    const uint32_t ti = row / fastlanes::kTileSize;
    const uint32_t local = row % fastlanes::kTileSize;
    const size_t tb = fastlanes::TileByteSize(bp_bit_width_);
    if (ti < bp_full_tiles_) {
      const size_t off = 9U + (static_cast<size_t>(ti) * tb);
      if (off > raw_.size() || tb > raw_.size() - off || tb > UINT32_MAX) {
        return std::nullopt;
      }
      const uint8_t* ptr = raw_.data() + off;
      return ForBpSliceView{
          .data = ptr,
          .packed_bytes = static_cast<uint32_t>(tb),
          .first_row = local,
          .available_rows = fastlanes::kTileSize - local,
          .base = for_base_,
          .stride = bp_stride_,
          .bit_width = bp_bit_width_,
          .msb_first = false,
          .fastlanes = true,
          .tail_padded_64 = has_tail_64(ptr, tb),
      };
    }
    const size_t off = 9U + (static_cast<size_t>(bp_full_tiles_) * tb);
    const uint32_t rem_r = row_count_ - (bp_full_tiles_ * fastlanes::kTileSize);
    const size_t rem_b = fastlanes::PackedByteSize(rem_r, bp_bit_width_);
    if (off > raw_.size() || rem_b > raw_.size() - off || rem_b > UINT32_MAX) {
      return std::nullopt;
    }
    const uint8_t* ptr = raw_.data() + off;
    return ForBpSliceView{
        .data = ptr,
        .packed_bytes = static_cast<uint32_t>(rem_b),
        .first_row = local,
        .available_rows = row_count_ - row,
        .base = for_base_,
        .stride = bp_stride_,
        .bit_width = bp_bit_width_,
        .msb_first = false,
        .fastlanes = false,
        .tail_padded_64 = has_tail_64(ptr, rem_b),
    };
  }
  if (encoding_ == Enc::kPaxNativeNumeric) {
    const auto pv = pax_index_.Find(row);
    if (!pv.has_value() || !pv->dictionary.empty() || !pv->runs.empty() ||
        row < pv->start_row || pv->bits == 0U ||
        (pv->bits == 64U && !pv->fastlanes && pv->base == 0) ||
        pv->deltas.size() > UINT32_MAX) {
      return std::nullopt;
    }
    const uint32_t local = row - pv->start_row;
    if (local >= pv->row_count ||
        (pv->fastlanes && pv->row_count > fastlanes::kTileSize)) {
      return std::nullopt;
    }
    return ForBpSliceView{
        .data = pv->deltas.data(),
        .packed_bytes = static_cast<uint32_t>(pv->deltas.size()),
        .first_row = local,
        .available_rows = pv->row_count - local,
        .base = pv->base,
        .stride = 1,
        .bit_width = pv->bits,
        .msb_first = pv->msb_first,
        .fastlanes = pv->fastlanes,
        .tail_padded_64 = has_tail_64(pv->deltas.data(), pv->deltas.size()),
    };
  }
  return std::nullopt;
}

StatusOr<std::optional<TlcsFile::PinnedForBpBlock>> TlcsFile::TryPinBlockForBp(
    uint32_t block_idx, slot_t col, const Schema& schema,
    MmapReadContext* read_ctx) const {
  if (col >= column_count_ || col >= schema.ColumnCount()) {
    return BadArg("tlcs forbp pin column out of range");
  }
  const BlkDir* blk_p = nullptr;
  ASSIGN_OR_RETURN(DirGrpPtr, dg,
                   Helper::ResolveBlock(this, block_idx, read_ctx, &blk_p));
  if (col >= blk_p->columns.size()) {
    return Corrupt("tlcs dir entry missing column");
  }
  const uint32_t n = blk_p->row_count;
  if (n == 0U) {
    return std::optional<PinnedForBpBlock>{std::nullopt};
  }
  const Meta& m = blk_p->columns[col];
  const Column& sc = schema.GetColumn(col);
  // Skip kTime and kDec64 because they require per-row domain validation.
  if (m.type != sc.Type() ||
      (m.type != ValueType::kInt64 && m.type != ValueType::kDate) ||
      m.decimal_kind != LSTableDecimalKind::kNone ||
      m.is_unsigned != sc.IsUnsigned() || m.data_size > UINT32_MAX) {
    return std::optional<PinnedForBpBlock>{std::nullopt};
  }
  if (m.encoding == Enc::kPaxNativeNumeric) {
    if (m.data_size < 9U) {
      return std::optional<PinnedForBpBlock>{std::nullopt};
    }
  } else if (m.encoding == Enc::kBitPackedFor) {
    if (m.data_size < 9U) {
      return Corrupt("tlcs truncated bitpacked for block");
    }
  } else if (m.encoding == Enc::kFor) {
    const bool ok_w =
        m.for_width == 0U ||
        (kIsLittleEndian &&
         (m.for_width == 1U || m.for_width == 2U || m.for_width == 4U));
    if (!ok_w) {
      return std::optional<PinnedForBpBlock>{std::nullopt};
    }
    if (m.data_size != uint64_t{n} * m.for_width) {
      return Corrupt("tlcs corrupt for block size");
    }
  } else {
    return std::optional<PinnedForBpBlock>{std::nullopt};
  }
  RETURN_IF_FAIL(Require(InWindow(m.data_offset, m.data_size, file_size_),
                         "tlcs forbp data out of range"));
  if (m.has_null) {
    RETURN_IF_FAIL(Require(InWindow(m.nulls_offset, m.nulls_size, file_size_),
                           "tlcs forbp nulls out of range"));
  }

  MmapPtr local_mmap_pin;
  const platform::MemoryMap* mmap = ResolveMmap(read_ctx, &local_mmap_pin);
  MmapPtr kept_mmap =
      read_ctx != nullptr ? read_ctx->mmap_pin : std::move(local_mmap_pin);

  constexpr size_t kTailPadBytes = 64;
  constexpr size_t kMaxSpeculativeForBpBytes = size_t{1} << 20;
  constexpr size_t kCoalesceGapBytes = size_t{64} << 10;
  const bool need_nulls = m.has_null && m.nulls_size > 0U;
  PinnedRawExtent extent;
  if (mmap == nullptr && (m.data_size > 0U || need_nulls)) {
    if (fd_ < 0) {
      return IoErr("tlcs file descriptor closed");
    }
    const bool adaptive_disabled =
        (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_ADAPTIVE_TLCS_READ") !=
         nullptr);
    uint64_t need_lo = m.data_size > 0U ? m.data_offset : m.nulls_offset;
    uint64_t need_hi = m.data_size > 0U ? (m.data_offset + m.data_size)
                                        : (m.nulls_offset + m.nulls_size);
    bool nulls_near = false;
    if (m.data_size > 0U && need_nulls) {
      const uint64_t lo = std::min(m.data_offset, m.nulls_offset);
      const uint64_t hi =
          std::max(m.data_offset + m.data_size, m.nulls_offset + m.nulls_size);
      const uint64_t sum = m.data_size + m.nulls_size;
      const uint64_t gap = (hi - lo) >= sum ? ((hi - lo) - sum) : 0;
      if (gap <= kCoalesceGapBytes && (hi - lo) <= kMaxRawExtentBytes) {
        need_lo = lo;
        need_hi = hi;
        nulls_near = true;
      }
    }
    const uint64_t need_len = need_hi - need_lo;
    if (!adaptive_disabled) {
      extent = Helper::LookupRawExtent(this, need_lo, need_len);
      if (extent.data == nullptr && m.data_size > 0U && nulls_near) {
        extent = Helper::LookupRawExtent(this, m.data_offset, m.data_size);
      }
      const uint8_t seq_hits = Helper::NoteSequentialBlock(read_ctx, block_idx);
      if (extent.data == nullptr && seq_hits > 0) {
        const size_t ext_cap = RawExtentCacheLimitBytes();
        uint64_t blk_lo = 0;
        uint64_t blk_hi = 0;
        if (ext_cap > 0 &&
            ComputeBlockSpan(*blk_p, file_size_, &blk_lo, &blk_hi)) {
          const uint64_t blk_span = blk_hi - blk_lo;
          const uint64_t req_bytes =
              m.data_size + (need_nulls ? m.nulls_size : 0U);
          const size_t target =
              TargetRawExtentBytes(seq_hits, need_len, ext_cap);
          if (target >= need_len && blk_span <= target &&
              (column_count_ <= 16 || req_bytes >= (blk_span + 3) / 4)) {
            ASSIGN_OR_RETURN(PinnedRawExtent, fetched,
                             Helper::FetchRawExtent(this, need_lo, need_len,
                                                    target, ext_cap));
            extent = std::move(fetched);
          }
        }
      }
      // Coalesce data + adjacent nulls into a single pread (eliminating both
      // the 9B PAX header peek and a separate nulls syscall) when soft headroom
      // is available.
      if (extent.data == nullptr && m.data_size > 0U && nulls_near &&
          (m.encoding != Enc::kPaxNativeNumeric ||
           need_len <= kMaxSpeculativeForBpBytes)) {
        const auto span_len = static_cast<size_t>(need_len);
        if (auto combined = Helper::TryAllocSoftChargedBytes(span_len)) {
          RETURN_IF_FAIL(
              PreadAllFd(fd_, combined->data.get(), span_len, need_lo));
          OocQueryScope::RecordTlcsRead(0, span_len, false);
          extent = {combined, combined->data.get(), need_lo,
                    static_cast<uint32_t>(span_len)};
        }
      }
    }
  }

  PinnedForBpBlock pin;
  if (m.data_size > 0U) {
    if (mmap != nullptr) {
      RETURN_IF_FAIL(Require(InWindow(m.data_offset, m.data_size, mmap->Size()),
                             "tlcs forbp mmap out of range"));
      const auto* ptr = mmap->Data() + m.data_offset;
      if (m.encoding == Enc::kPaxNativeNumeric) {
        const auto s0 = static_cast<PaxChunk::Scheme>(ptr[8]);
        if (s0 != PaxChunk::Scheme::kForBp &&
            s0 != PaxChunk::Scheme::kBitWeave) {
          return std::optional<PinnedForBpBlock>{std::nullopt};
        }
      }
      pin.raw_ = {ptr, static_cast<size_t>(m.data_size)};
      pin.tail_padded_64_ =
          (mmap->Size() - m.data_offset - m.data_size) >= kTailPadBytes;
    } else if (extent.Covers(m.data_offset, m.data_size)) {
      const auto payload_len = static_cast<size_t>(m.data_size);
      const uint8_t* ptr = extent.data + (m.data_offset - extent.off);
      if (m.encoding == Enc::kPaxNativeNumeric) {
        const auto s0 = static_cast<PaxChunk::Scheme>(ptr[8]);
        if (s0 != PaxChunk::Scheme::kForBp &&
            s0 != PaxChunk::Scheme::kBitWeave) {
          return std::optional<PinnedForBpBlock>{std::nullopt};
        }
      }
      ASSIGN_OR_RETURN(
          std::shared_ptr<Helper::ChargedByteBuffer>, owned,
          Helper::AllocChargedBytes(payload_len + kTailPadBytes,
                                    "out of memory pinning tlcs forbp data"));
      std::memcpy(owned->data.get(), ptr, payload_len);
      std::memset(owned->data.get() + payload_len, 0, kTailPadBytes);
      OocQueryScope::RecordTlcsRead(payload_len, 0, false);
      pin.raw_ = {owned->data.get(), payload_len};
      pin.owned_bytes_ = std::move(owned);
      pin.tail_padded_64_ = true;
    } else {
      const auto payload_len = static_cast<size_t>(m.data_size);
      // Only issue a separate 9-byte scheme peek for unusually large payloads;
      // normal blocks read once and inspect hdr[8] in memory.
      if (m.encoding == Enc::kPaxNativeNumeric &&
          payload_len > kMaxSpeculativeForBpBytes) {
        std::array<uint8_t, 9> hdr{};
        RETURN_IF_FAIL(PreadAllFd(fd_, hdr.data(), hdr.size(), m.data_offset));
        const auto s0 = static_cast<PaxChunk::Scheme>(hdr[8]);
        if (s0 != PaxChunk::Scheme::kForBp &&
            s0 != PaxChunk::Scheme::kBitWeave) {
          return std::optional<PinnedForBpBlock>{std::nullopt};
        }
      }
      const size_t alloc_len = payload_len + kTailPadBytes;
      ASSIGN_OR_RETURN(std::shared_ptr<Helper::ChargedByteBuffer>, owned,
                       Helper::AllocChargedBytes(
                           alloc_len, "out of memory pinning tlcs forbp data"));
      RETURN_IF_FAIL(
          PreadAllFd(fd_, owned->data.get(), payload_len, m.data_offset));
      OocQueryScope::RecordTlcsRead(payload_len, payload_len, false);
      if (m.encoding == Enc::kPaxNativeNumeric &&
          payload_len <= kMaxSpeculativeForBpBytes) {
        const auto s0 = static_cast<PaxChunk::Scheme>(owned->data[8]);
        if (s0 != PaxChunk::Scheme::kForBp &&
            s0 != PaxChunk::Scheme::kBitWeave) {
          return std::optional<PinnedForBpBlock>{std::nullopt};
        }
      }
      std::memset(owned->data.get() + payload_len, 0, kTailPadBytes);
      pin.raw_ = {owned->data.get(), payload_len};
      pin.owned_bytes_ = std::move(owned);
      pin.tail_padded_64_ = true;
    }
  } else {
    pin.tail_padded_64_ = true;
  }

  if (m.encoding == Enc::kBitPackedFor) {
    const uint8_t bw = pin.raw_[0];
    const uint64_t stride = ReadLe64(pin.raw_.data() + 1U);
    if (bw == 0U || bw >= 64U || stride == 0ULL) {
      return Corrupt("tlcs corrupt bitpacked for header");
    }
    const uint32_t ft = n / fastlanes::kTileSize;
    const uint32_t rem_r = n - (ft * fastlanes::kTileSize);
    const size_t tb = fastlanes::TileByteSize(bw);
    const size_t need =
        (static_cast<size_t>(ft) * tb) + fastlanes::PackedByteSize(rem_r, bw);
    if (pin.raw_.size() - 9U != need) {
      return Corrupt("tlcs corrupt bitpacked for payload size");
    }
    pin.bp_bit_width_ = bw;
    pin.bp_stride_ = stride;
    pin.bp_full_tiles_ = ft;
  } else if (m.encoding == Enc::kPaxNativeNumeric) {
    bool oom = false;
    if (!BuildPaxPackedIndex(pin.raw_, &pin.pax_index_, &oom)) {
      if (oom) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "out of memory indexing tlcs pax forbp block");
      }
      return Corrupt("tlcs corrupt pax forbp block");
    }
    const auto pv = pin.pax_index_.Find(0);
    if (!pv.has_value()) {
      return Corrupt("tlcs corrupt pax forbp block");
    }
    if (!pv->dictionary.empty() || !pv->runs.empty() || pv->bits == 0U ||
        (pv->bits == 64U && !pv->fastlanes && pv->base == 0)) {
      return std::optional<PinnedForBpBlock>{std::nullopt};
    }
  }

  if (m.has_null && m.nulls_size > 0U) {
    U8Span n_span;
    std::vector<uint8_t> raw_nulls;
    if (mmap != nullptr) {
      RETURN_IF_FAIL(
          Require(InWindow(m.nulls_offset, m.nulls_size, mmap->Size()),
                  "tlcs forbp nulls mmap out of range"));
      n_span = {mmap->Data() + m.nulls_offset,
                static_cast<size_t>(m.nulls_size)};
    } else if (extent.Covers(m.nulls_offset, m.nulls_size)) {
      n_span = {extent.data + (m.nulls_offset - extent.off),
                static_cast<size_t>(m.nulls_size)};
      OocQueryScope::RecordTlcsRead(n_span.size(), 0, false);
    } else {
      if (fd_ < 0) {
        return IoErr("tlcs file descriptor closed");
      }
      try {
        raw_nulls.resize(static_cast<size_t>(m.nulls_size));
      } catch (const std::bad_alloc&) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "out of memory reading tlcs forbp nulls");
      }
      RETURN_IF_FAIL(
          PreadAllFd(fd_, raw_nulls.data(), raw_nulls.size(), m.nulls_offset));
      OocQueryScope::RecordTlcsRead(raw_nulls.size(), raw_nulls.size(), false);
      n_span = raw_nulls;
    }
    if (mmap != nullptr && m.nulls_size == n) {
      pin.nulls_ = n_span;
    } else {
      std::vector<uint8_t> decoded;
      RETURN_IF_FAIL(DecodeNullBitmap(n_span, n, &decoded));
      extent = {};
      raw_nulls.clear();
      raw_nulls.shrink_to_fit();
      ASSIGN_OR_RETURN(std::shared_ptr<Helper::ChargedByteBuffer>, owned_nulls,
                       Helper::AllocChargedBytes(
                           n, "out of memory decoding tlcs forbp nulls"));
      std::memcpy(owned_nulls->data.get(), decoded.data(), n);
      pin.nulls_ = {owned_nulls->data.get(), n};
      pin.owned_nulls_ = std::move(owned_nulls);
    }
  } else if (m.has_null) {
    return Corrupt("tlcs missing forbp nullmap");
  }

  pin.file_ = shared_from_this();
  pin.mmap_ = std::move(kept_mmap);
  pin.dir_group_ = std::move(dg);
  pin.row_count_ = n;
  pin.type_ = m.type;
  pin.encoding_ = m.encoding;
  pin.for_width_ = m.for_width;
  pin.has_null_ = m.has_null;
  pin.has_min_max_ = m.has_min_max;
  pin.for_base_ = m.for_base;
  pin.min_int_ = m.min_int;
  pin.max_int_ = m.max_int;
  return std::optional<PinnedForBpBlock>{std::move(pin)};
}

std::optional<TlcsFile::BlockColumnSummary> TlcsFile::SummarizeBlockAllVisible(
    uint32_t block_idx, slot_t col, bool all_visible, bool pred_holds_all,
    MmapReadContext* read_ctx) const {
  if (!all_visible || !pred_holds_all || col >= column_count_) {
    return std::nullopt;
  }
  const BlkDir* blk = nullptr;
  auto dg = Helper::ResolveBlock(this, block_idx, read_ctx, &blk);
  if (!dg.HasValue() || blk->row_count == 0 || col >= blk->columns.size()) {
    return std::nullopt;
  }
  const auto& m = blk->columns[col];
  BlockColumnSummary out;
  out.row_count = blk->row_count;
  out.encoding = m.encoding;
  out.dict_kind = DictionaryKind(col);
  out.has_null = m.has_null;
  out.all_null = (m.encoding == Enc::kConstNull);
  out.has_nan = m.has_nan;
  // Never authorize integer-sum substitution for DOUBLE/XOR/ALP or unsigned
  // blocks; allow only for constant non-null signed INT64 blocks.
  out.allow_int_sum = false;
  if (!out.all_null && !m.has_null) {
    if (IsIntLikeType(m.type) && m.has_min_max) {
      out.has_int_min_max = true;
      out.int_min = m.min_int;
      out.int_max = m.max_int;
      out.allow_int_sum = (m.type == ValueType::kInt64 && !m.is_unsigned &&
                           m.min_int == m.max_int);
    } else if (m.type == ValueType::kDouble && m.has_double_min_max &&
               !m.has_nan) {
      out.has_dbl_min_max = true;
      out.dbl_min = m.min_double;
      out.dbl_max = m.max_double;
    }
  }
  return out;
}

bool TlcsFile::BlockIntBounds(uint32_t block_idx, slot_t col, int64_t* min_out,
                              int64_t* max_out,
                              MmapReadContext* read_ctx) const {
  const BlkDir* blk = nullptr;
  auto dg = Helper::ResolveBlock(this, block_idx, read_ctx, &blk);
  if (col >= column_count_ || !dg.HasValue()) {
    return false;
  }
  const auto& m = blk->columns[col];
  if (!IsIntLikeType(m.type) || !m.has_min_max) {
    return false;
  }
  if (min_out != nullptr) {
    *min_out = m.min_int;
  }
  if (max_out != nullptr) {
    *max_out = m.max_int;
  }
  return true;
}

bool TlcsFile::BlockAllRowsMatchPeek(
    uint32_t block_idx, const std::vector<IntegerPeekCompare>& peek_compares,
    MmapReadContext* read_ctx) const {
  const BlkDir* blk = nullptr;
  auto dg = Helper::ResolveBlock(this, block_idx, read_ctx, &blk);
  if (peek_compares.empty() || !dg.HasValue()) {
    return false;
  }
  for (const auto& p : peek_compares) {
    if (p.column >= blk->columns.size()) {
      return false;
    }
    const auto& m = blk->columns[p.column];
    if (m.has_null || !m.has_min_max || !IsIntLikeType(m.type)) {
      return false;
    }
    auto cmp = [&](BinaryOperation op) {
      return MatchIntegerCompare(m.min_int, op, p.constant, m.is_unsigned) &&
             MatchIntegerCompare(m.max_int, op, p.constant, m.is_unsigned);
    };
    if (p.op == BinaryOperation::kEquals &&
        (m.min_int != m.max_int || !cmp(p.op))) {
      return false;
    }
    if (p.op == BinaryOperation::kNotEquals &&
        !cmp(BinaryOperation::kLessThan) &&
        !cmp(BinaryOperation::kGreaterThan)) {
      return false;
    }
    if (p.op != BinaryOperation::kEquals &&
        p.op != BinaryOperation::kNotEquals && !cmp(p.op)) {
      return false;
    }
  }
  return true;
}

bool TlcsFile::VarcharBoundMayMatch(const VarcharBlockBound& bound,
                                    BinaryOperation op,
                                    std::string_view constant) noexcept try {
  std::string prefix;
  bool has_wildcard = false;
  if (op == BinaryOperation::kLike &&
      !ExtractLikeLiteralPrefix(constant, &prefix, &has_wildcard)) {
    return true;
  }
  if (bound.is_const_null) {
    return false;
  }
  if (!bound.has_min_max) {
    return true;
  }
  const std::string_view min_sv(bound.min_prefix.data(), bound.min_len);
  const std::string_view max_sv(bound.max_prefix.data(), bound.max_len);
  const auto min_gt = [&](std::string_view c) noexcept {
    return bound.min_truncated ? (min_sv >= c) : (min_sv > c);
  };
  const auto min_ge = [&](std::string_view c) noexcept { return min_sv >= c; };
  const auto max_lt = [&](std::string_view c) noexcept {
    return bound.max_truncated ? (max_sv < c && !c.starts_with(max_sv))
                               : (max_sv < c);
  };
  const auto max_le = [&](std::string_view c) noexcept {
    return bound.max_truncated ? (max_sv < c && !c.starts_with(max_sv))
                               : (max_sv <= c);
  };
  if (op == BinaryOperation::kLike) {
    if (!has_wildcard) {
      return !min_gt(prefix) && !max_lt(prefix);
    }
    if (prefix.empty()) {
      return true;
    }
    if (max_lt(prefix)) {
      return false;
    }
    std::string upper;
    return !ComputePrefixUpperBound(prefix, &upper) || !min_ge(upper);
  }
  switch (op) {
    case BinaryOperation::kEquals:
      return !min_gt(constant) && !max_lt(constant);
    case BinaryOperation::kNotEquals:
      return bound.has_null || bound.min_truncated || bound.max_truncated ||
             min_sv != constant || max_sv != constant;
    case BinaryOperation::kLessThan:
      return !min_ge(constant);
    case BinaryOperation::kLessThanEquals:
      return !min_gt(constant);
    case BinaryOperation::kGreaterThan:
      return !max_le(constant);
    case BinaryOperation::kGreaterThanEquals:
      return !max_lt(constant);
    default:
      return true;
  }
} catch (...) {
  return true;
}

namespace {
bool RuntimeFilterAcceptsCol(const RuntimeFilterGroup* rf, const BlkDir& blk,
                             slot_t col) noexcept {
  if (rf == nullptr || col >= blk.columns.size()) {
    return true;
  }
  if (rf->RejectsAll()) {
    return false;
  }
  const auto& m = blk.columns[col];
  if (!IsIntLikeType(m.type)) {
    return true;
  }
  if (!m.has_min_max) {
    return false;
  }
  if (m.min_int == m.max_int) {
    return !rf->Reject(m.min_int);
  }
  if (!m.is_unsigned ||
      static_cast<uint64_t>(m.max_int) <= static_cast<uint64_t>(kI64Max)) {
    return !rf->RejectRange(m.min_int, m.max_int);
  }
  return true;
}

template <typename T>
bool MatchOrdRange(T lo, T hi, BinaryOperation op, T c) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
      return c >= lo && c <= hi;
    case BinaryOperation::kNotEquals:
      return !(lo == hi && lo == c);
    case BinaryOperation::kLessThan:
      return lo < c;
    case BinaryOperation::kLessThanEquals:
      return lo <= c;
    case BinaryOperation::kGreaterThan:
      return hi > c;
    case BinaryOperation::kGreaterThanEquals:
      return hi >= c;
    default:
      return true;
  }
}
}  // namespace

bool TlcsFile::BlockMatchesZoneMaps(
    uint32_t block_idx, const std::vector<IntegerPeekCompare>* peek_compares,
    const RuntimeFilterGroup* runtime_filter,
    std::optional<slot_t> runtime_filter_column,
    const std::vector<VarcharPeekCompare>* varchar_peeks, const Schema* schema,
    std::span<const std::pair<slot_t, const RuntimeFilterGroup*>>
        extra_runtime_filters) const {
  const BlkDir* blk_p = nullptr;
  auto dg = Helper::ResolveBlock(this, block_idx, nullptr, &blk_p);
  if (block_idx >= block_count_) {
    return false;
  }
  if (!dg.HasValue()) {
    return true;
  }
  const auto& blk = *blk_p;
  if (blk.row_count == 0) {
    return false;
  }
  if (runtime_filter_column.has_value() &&
      !RuntimeFilterAcceptsCol(runtime_filter, blk, *runtime_filter_column)) {
    return false;
  }
  for (const auto& [col, rf] : extra_runtime_filters) {
    if (!RuntimeFilterAcceptsCol(rf, blk, col)) {
      return false;
    }
  }
  if (peek_compares != nullptr) {
    for (const auto& p : *peek_compares) {
      if (p.column >= blk.columns.size()) {
        continue;
      }
      const auto& m = blk.columns[p.column];
      if (!IsIntLikeType(m.type)) {
        continue;
      }
      if (!m.has_min_max) {
        if (m.encoding == Enc::kConstNull) {
          return false;
        }
        continue;
      }
      const bool ok =
          m.is_unsigned
              ? (p.constant < 0
                     ? (p.op == BinaryOperation::kNotEquals ||
                        p.op == BinaryOperation::kGreaterThan ||
                        p.op == BinaryOperation::kGreaterThanEquals)
                     : MatchOrdRange(static_cast<uint64_t>(m.min_int),
                                     static_cast<uint64_t>(m.max_int), p.op,
                                     static_cast<uint64_t>(p.constant)))
              : MatchOrdRange(m.min_int, m.max_int, p.op, p.constant);
      if (!ok) {
        return false;
      }
    }
  }
  if (varchar_peeks != nullptr && !varchar_peeks->empty() &&
      schema != nullptr && !HasComplianceEnumRanks()) {
    for (const auto& vp : *varchar_peeks) {
      if (vp.column >= schema->ColumnCount() ||
          vp.column >= blk.columns.size()) {
        continue;
      }
      const auto& col = schema->GetColumn(vp.column);
      const auto& cm = blk.columns[vp.column];
      if (col.Type() != ValueType::kVarChar || cm.type != ValueType::kVarChar ||
          col.GetCollation() != 0) {
        continue;
      }
      if (vp.op != BinaryOperation::kLike &&
          cm.encoding == Enc::kTemporalText) {
        continue;
      }
      if (cm.encoding == Enc::kConstNull) {
        if (vp.op == BinaryOperation::kLike) {
          std::string pfx;
          bool has_wc = false;
          if (!ExtractLikeLiteralPrefix(vp.constant, &pfx, &has_wc)) {
            continue;
          }
        }
        return false;
      }
      if (cm.encoding == Enc::kNarrowDict &&
          dict_kinds_[vp.column] == TlcsDictKind::kCompleteNarrow) {
        std::string like_prefix;
        bool like_has_wc = false;
        bool like_has_upper = false;
        std::string like_upper;
        if (vp.op == BinaryOperation::kLike) {
          if (!ExtractLikeLiteralPrefix(vp.constant, &like_prefix,
                                        &like_has_wc)) {
            continue;
          }
          if (like_has_wc && !like_prefix.empty()) {
            like_has_upper = ComputePrefixUpperBound(like_prefix, &like_upper);
          }
        }
        const auto& dict = dicts_[vp.column];
        const size_t entry_count = dict.StringEntryCount();
        bool any_match = false;
        for (size_t w = 0; w < cm.dict_mask.size() && !any_match; ++w) {
          for (uint64_t mask = cm.dict_mask[w]; mask != 0; mask &= mask - 1) {
            const size_t code =
                (w << 6U) + static_cast<unsigned>(std::countr_zero(mask));
            if (code >= entry_count ||
                NarrowDictStringMayMatch(dict.StringEntryAt(code), vp.op,
                                         vp.constant, like_prefix, like_has_wc,
                                         like_has_upper, like_upper)) {
              any_match = true;
              break;
            }
          }
        }
        if (!any_match) {
          return false;
        }
        continue;
      }
      auto bounds = GetCachedVarcharBlockBounds(vp.column);
      if (bounds == nullptr && schema != nullptr) {
        auto vb_or = GetOrComputeVarcharBlockBounds(vp.column, *schema);
        if (vb_or.HasValue()) {
          bounds = vb_or.MoveValue();
        }
      }
      if (bounds != nullptr && block_idx < bounds->size() &&
          !VarcharBoundMayMatch((*bounds)[block_idx], vp.op, vp.constant)) {
        return false;
      }
    }
  }
  return true;
}

std::shared_ptr<const std::vector<TlcsFile::VarcharBlockBound>>
TlcsFile::GetCachedVarcharBlockBounds(slot_t col) const noexcept {
  std::scoped_lock lk(varchar_bounds_mu_);
  const auto it = varchar_bounds_cache_.find(col);
  if (it != varchar_bounds_cache_.end()) {
    TouchCacheRecency();
    return it->second;
  }
  return nullptr;
}

StatusOr<std::shared_ptr<const std::vector<TlcsFile::VarcharBlockBound>>>
TlcsFile::GetOrComputeVarcharBlockBounds(slot_t col,
                                         const Schema& schema) const {
  if (col >= column_count_ || !IsByteStringType(col_types_[col])) {
    return BadArg("tlcs varchar bounds invalid column");
  }
  if (auto cached = GetCachedVarcharBlockBounds(col)) {
    return cached;
  }
  std::vector<DirGrpPtr> groups;
  if (!LoadAllDirGroups(&groups)) {
    return Corrupt("tlcs failed loading dir groups for varchar bounds");
  }
  auto bounds = std::make_shared<std::vector<VarcharBlockBound>>(block_count_);
  auto set_pfx = [](auto& dst, uint8_t* len, bool* trunc, std::string_view sv) {
    const size_t n = std::min<size_t>(sv.size(), 24);
    if (n > 0) {
      std::ranges::copy(sv.substr(0, n), dst.data());
    }
    *len = static_cast<uint8_t>(n);
    *trunc = sv.size() > 24;
  };
  DecodedBlock blk_dec;
  std::vector<uint8_t> scratch;
  uint32_t bi = 0;
  for (const auto& g : groups) {
    for (const auto& blk : g->blocks) {
      auto& out = (*bounds)[bi++];
      const auto& m = blk.columns[col];
      out.has_null = m.has_null;
      out.is_const_null = (m.encoding == Enc::kConstNull || blk.row_count == 0);
      if (out.is_const_null) {
        continue;
      }
      std::string min_s, max_s, ne_s;
      bool has_mm = false, has_ne = false;
      // Lean proof:
      // lean/TinylambOpt/Execution/CountBoundsAndBlockAggregates.lean
      //   (bottom_exclusion_tightens_min_bound_sound,
      //    interior_exclusion_min_bound_unsound_bug)
      auto observe = [&](std::string_view sv) {
        if (!has_mm) {
          min_s = max_s = std::string(sv);
          has_mm = true;
        } else {
          if (sv < min_s) {
            min_s.assign(sv);
          }
          if (sv > max_s) {
            max_s.assign(sv);
          }
        }
        if (!sv.empty() && (!has_ne || sv < ne_s)) {
          ne_s.assign(sv);
          has_ne = true;
        }
      };
      if (m.encoding == Enc::kNarrowDict) {
        for (size_t w = 0; w < 4; ++w) {
          for (uint64_t mask = m.dict_mask[w]; mask != 0; mask &= mask - 1) {
            const size_t c =
                (w << 6) + static_cast<unsigned>(std::countr_zero(mask));
            if (c < dicts_[col].StringEntryCount()) {
              observe(dicts_[col].StringEntryAt(c));
            }
          }
        }
      } else {
        const std::array<slot_t, 1> cols{col};
        RETURN_IF_FAIL(DecodeBlockColumnsWithOptions(bi - 1, cols, schema,
                                                     &blk_dec, true, &scratch,
                                                     {}, false, {}, false));
        const auto& ch = blk_dec.Column(0);
        for (uint32_t r = 0; r < ch.row_count; ++r) {
          if (!ch.IsNull(r)) {
            observe(ch.VarcharAt(r));
          }
        }
      }
      out.has_min_max = has_mm;
      out.is_const_null = !has_mm;
      out.has_nonempty_min = has_ne;
      if (has_mm) {
        set_pfx(out.min_prefix, &out.min_len, &out.min_truncated, min_s);
        set_pfx(out.max_prefix, &out.max_len, &out.max_truncated, max_s);
      }
      if (has_ne) {
        set_pfx(out.nonempty_min_prefix, &out.nonempty_min_len,
                &out.nonempty_min_truncated, ne_s);
      }
    }
  }
  const size_t est =
      (sizeof(void*) * 3) + (bounds->size() * sizeof(VarcharBlockBound));
  if (!Budget::Global().TryReserve(MemoryPoolKind::kColumnar, est, true)) {
    return bounds;
  }
  std::scoped_lock lk(varchar_bounds_mu_);
  auto [it, ins] = varchar_bounds_cache_.emplace(col, bounds);
  TouchCacheRecency();
  if (ins) {
    varchar_bounds_bytes_ += est;
    AddReclaimableBytes(est);
    return bounds;
  }
  Budget::Global().Release(MemoryPoolKind::kColumnar, est);
  return it->second;
}

Status TlcsFile::DecodeBlockColumns(uint32_t block_idx,
                                    std::span<const slot_t> column_ids,
                                    const Schema& schema, DecodedBlock* out,
                                    bool materialize_dict_ints,
                                    std::vector<uint8_t>* io_scratch,
                                    bool allow_zero_copy_cache) const {
  return DecodeBlockColumnsWithOptions(
      block_idx, column_ids, schema, out, materialize_dict_ints, io_scratch, {},
      false, {}, allow_zero_copy_cache, nullptr);
}

Status TlcsFile::DecodeBlockColumnsWithOptions(
    uint32_t block_idx, std::span<const slot_t> column_ids,
    const Schema& /*schema*/, DecodedBlock* out, bool materialize_dict_ints,
    std::vector<uint8_t>* io_scratch,
    std::span<const uint8_t> varchar_lengths_only,
    bool read_projected_streams_directly, U32Span varchar_rows,
    bool allow_zero_copy_cache, MmapReadContext* read_ctx) const {
  if (out == nullptr) {
    return BadArg("tlcs decode invalid block output");
  }
  const BlkDir* blk_p = nullptr;
  ASSIGN_OR_RETURN(DirGrpPtr, dg,
                   Helper::ResolveBlock(this, block_idx, read_ctx, &blk_p));
  (void)dg;
  const auto& blk = *blk_p;
  for (slot_t cid : column_ids) {
    if (cid >= column_count_) {
      return BadArg("tlcs column out of range");
    }
  }
  for (size_t i = 0; i < varchar_rows.size(); ++i) {
    if (varchar_rows[i] >= blk.row_count ||
        (i > 0 && varchar_rows[i] <= varchar_rows[i - 1])) {
      return BadArg("tlcs invalid varchar_rows");
    }
  }
  out->block_index = block_idx;
  out->pid = blk.pid;
  out->row_count = blk.row_count;
  out->column_ids.assign(column_ids.begin(), column_ids.end());
  out->columns.resize(column_ids.size());
  out->cached_columns.assign(column_ids.size(), nullptr);

  const size_t cache_cap = EffectiveStreamBlockCacheLimitBytes();
  const auto is_len_only = [&](size_t i) noexcept {
    return i < varchar_lengths_only.size() && varchar_lengths_only[i] != 0;
  };
  const bool cache_ok =
      cache_cap > 0 && materialize_dict_ints && varchar_rows.empty();
  std::vector<size_t> misses;
  misses.reserve(column_ids.size());
  for (size_t i = 0; i < column_ids.size(); ++i) {
    if (cache_ok && !is_len_only(i)) {
      if (auto hit = Helper::LookupStreamCache(
              this,
              ShardEntryKey(block_idx, column_ids[i], materialize_dict_ints))) {
        if (allow_zero_copy_cache) {
          out->cached_columns[i] = std::move(hit);
        } else {
          out->columns[i] = *hit;
        }
        continue;
      }
    }
    misses.push_back(i);
  }
  if (misses.empty()) {
    return Status::kSuccess;
  }
  TouchCacheRecency();

  if (g_tlcs_telemetry_enabled.load(std::memory_order_relaxed)) {
    g_tlcs_decode_calls.fetch_add(1, std::memory_order_relaxed);
  }
  MmapPtr pin;
  const auto* mp = ResolveMmap(read_ctx, &pin);
  std::vector<uint8_t> local_scratch, alt_n, alt_a;
  StreamReader sr{fd_, mp, file_size_, true,
                  io_scratch != nullptr ? io_scratch : &local_scratch};
  PinnedRawExtent extent_pin;
  if (mp == nullptr && !read_projected_streams_directly &&
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_ADAPTIVE_TLCS_READ") ==
          nullptr &&
      !misses.empty()) {
    const uint8_t seq_hits = Helper::NoteSequentialBlock(read_ctx, block_idx);
    uint64_t req_min = std::numeric_limits<uint64_t>::max();
    uint64_t req_max = 0;
    uint64_t req_bytes = 0;
    size_t req_streams = 0;
    for (size_t i : misses) {
      const auto& cm = blk.columns[column_ids[i]];
      auto add = [&](uint64_t o, uint64_t sz) noexcept {
        if (sz > 0 && InWindow(o, sz, file_size_)) {
          req_min = std::min(req_min, o);
          req_max = std::max(req_max, o + sz);
          req_bytes += sz;
          ++req_streams;
        }
      };
      if (cm.has_null) {
        add(cm.nulls_offset, cm.nulls_size);
      }
      add(cm.data_offset, cm.data_size);
      add(cm.aux_offset, cm.aux_size);
    }
    if (req_min < req_max) {
      const uint64_t need_len = req_max - req_min;
      extent_pin = Helper::LookupRawExtent(this, req_min, need_len);
      if (extent_pin.data == nullptr && seq_hits > 0) {
        const size_t ext_cap = RawExtentCacheLimitBytes();
        uint64_t blk_lo = 0;
        uint64_t blk_hi = 0;
        if (ext_cap > 0 &&
            ComputeBlockSpan(blk, file_size_, &blk_lo, &blk_hi)) {
          const uint64_t blk_span = blk_hi - blk_lo;
          const size_t target =
              TargetRawExtentBytes(seq_hits, need_len, ext_cap);
          if (target >= need_len && req_bytes >= (blk_span + 3) / 4) {
            ASSIGN_OR_RETURN(PinnedRawExtent, fetched,
                             Helper::FetchRawExtent(this, req_min, need_len,
                                                    target, ext_cap));
            extent_pin = std::move(fetched);
          }
        }
      }
    }
    if (extent_pin.data != nullptr) {
      sr.extent_data = extent_pin.data;
      sr.extent_off = extent_pin.off;
      sr.extent_len = extent_pin.len;
    } else if (req_streams > 1) {
      sr.PlanWindows(blk, column_ids, misses);
    }
  }

  for (size_t idx : misses) {
    const slot_t cid = column_ids[idx];
    const auto& m = blk.columns[cid];
    const bool len_only = is_len_only(idx);
    bool sparse_applied = false;
    FullDecodeOpts fopt{
        .m = &m,
        .row_count = blk.row_count,
        .col_id = cid,
        .dict = &dicts_[cid],
        .materialize_dict_ints = materialize_dict_ints,
        .lengths_only = len_only,
        .selected_rows = len_only ? U32Span{} : varchar_rows,
        .chunk = &out->columns[idx],
        .sparse_applied = &sparse_applied,
    };
    if (sr.windows) RETURN_IF_FAIL(sr.windows->BeginColumn(fd_, m));
    RETURN_IF_FAIL(DecodeFullColumnCore(sr, fopt, &alt_n, &alt_a));
    if (sr.windows) sr.windows->EndColumn(idx);
    if (OocQueryScope::CurrentScope()) {
      const auto& col = out->columns[idx];
      OocQueryScope::RecordDecode(
          col.nulls.size() + col.int_cells.size() * sizeof(int64_t) +
          col.timestamp_cells.size() * sizeof(TimestampValue) +
          col.decimal128_cells.size() * sizeof(LSTableDecimal128) +
          col.dict_codes.size() + col.varchar_bytes.size() +
          col.varchar_ends.size() * sizeof(uint32_t));
    }
    const bool is_bytes = IsByteStringType(m.type);
    const bool is_point =
        !varchar_rows.empty() && !len_only &&
        (sparse_applied || m.encoding == Enc::kNarrowDict ||
         (is_bytes && (m.encoding == Enc::kVarChar ||
                       m.encoding == Enc::kVarCharFrontDict ||
                       m.encoding == Enc::kZstdVarChar ||
                       m.encoding == Enc::kPaxNativeVarChar)));
    if (is_point) {
      uint64_t point_bytes = 0;
      if (is_bytes) {
        point_bytes = out->columns[idx].varchar_bytes.size();
      } else if (m.encoding == Enc::kFor) {
        point_bytes = uint64_t{varchar_rows.size()} * m.for_width;
      } else if (m.encoding == Enc::kNarrowDict) {
        point_bytes = m.is_const_code ? 0U : uint64_t{varchar_rows.size()};
      } else {
        point_bytes = uint64_t{varchar_rows.size()} * sizeof(int64_t);
      }
      RecordTlcsPointDecode(cid, varchar_rows.size(), point_bytes);
    } else {
      const uint64_t decoded_bytes =
          is_bytes ? out->columns[idx].varchar_bytes.size() +
                         (out->columns[idx].varchar_ends.size() * 4)
          : IsTimestampType(m.type)
              ? (out->columns[idx].timestamp_cells.size() *
                 sizeof(TimestampValue))
          : IsDec128Kind(m.decimal_kind)
              ? (out->columns[idx].decimal128_cells.size() *
                 sizeof(LSTableDecimal128))
              : (out->columns[idx].int_cells.size() * 8);
      RecordTlcsBlockDecode(cid, blk.row_count, decoded_bytes);
    }
    if (cache_ok && !len_only) {
      auto admitted = Helper::AdmitStreamCache(
          this, ShardEntryKey(block_idx, cid, materialize_dict_ints), cache_cap,
          out->columns[idx]);
      if (allow_zero_copy_cache) {
        out->cached_columns[idx] = std::move(admitted);
      }
    }
  }
  return Status::kSuccess;
}

struct PointCacheOps {
  template <typename ValT, typename LruA, typename MapA, typename LruB,
            typename MapB, typename BuildFn, typename MakeEntry,
            typename TouchFn>
  static StatusOr<std::shared_ptr<const ValT>> GetOrPut(
      uint32_t block_idx, uint32_t block_count, std::mutex& mu, LruA& lru_a,
      MapA& map_a, size_t& bytes_a, LruB& lru_b, MapB& map_b, size_t& bytes_b,
      size_t cap, BuildFn&& build_fn, MakeEntry&& make_entry,
      TouchFn&& touch_fn, auto&& on_delta) {
    if (block_idx >= block_count) {
      return BadArg("tlcs cache block range");
    }
    auto entry_val = [](auto& e) -> const auto& {
      if constexpr (requires { e.block; }) {
        return e.block;
      } else {
        return e.rows;
      }
    };
    {
      std::scoped_lock lk(mu);
      if (const auto it = map_a.find(block_idx); it != map_a.end()) {
        lru_a.splice(lru_a.begin(), lru_a, it->second.lru_it);
        touch_fn();
        return entry_val(it->second);
      }
    }
    size_t est = 0;
    ASSIGN_OR_RETURN(std::shared_ptr<const ValT>, val, build_fn(&est));
    if (est <= cap &&
        Budget::Global().TryReserve(MemoryPoolKind::kColumnar, est, true)) {
      size_t evicted_b = 0;
      size_t map_evicted_b = 0;
      std::vector<std::shared_ptr<const void>> dead;
      auto evict_from = [&](auto& lru, auto& map, size_t& tracked) {
        const uint32_t k = lru.back();
        lru.pop_back();
        if (const auto eit = map.find(k); eit != map.end()) {
          evicted_b += eit->second.bytes;
          map_evicted_b += eit->second.bytes;
          tracked -= eit->second.bytes;
          dead.push_back(entry_val(eit->second));
          map.erase(eit);
        }
      };
      {
        std::scoped_lock lk(mu);
        if (const auto it = map_a.find(block_idx); it != map_a.end()) {
          evicted_b += est;
          val = entry_val(it->second);
        } else {
          while (bytes_a + bytes_b + est > cap &&
                 (!lru_a.empty() || !lru_b.empty())) {
            if (!lru_a.empty()) {
              evict_from(lru_a, map_a, bytes_a);
            } else {
              evict_from(lru_b, map_b, bytes_b);
            }
          }
          lru_a.push_front(block_idx);
          map_a.emplace(block_idx, make_entry(val, est, lru_a.begin()));
          bytes_a += est;
          on_delta(map_evicted_b, est);
        }
        touch_fn();
      }
      if (evicted_b > 0) {
        Budget::Global().Release(MemoryPoolKind::kColumnar, evicted_b);
      }
    }
    return val;
  }
};

StatusOr<std::shared_ptr<const TlcsFile::DecodedBlock>>
TlcsFile::GetOrLoadCachedFullBlock(uint32_t block_idx,
                                   const Schema& schema) const {
  return PointCacheOps::GetOrPut<DecodedBlock>(
      block_idx, block_count_, cache_mu_, cache_lru_, cache_map_, cache_bytes_,
      encoded_cache_lru_, encoded_cache_map_, encoded_cache_bytes_,
      PointReadCacheLimitBytes(),
      [&](size_t* est_out) -> StatusOr<std::shared_ptr<const DecodedBlock>> {
        std::vector<slot_t> cols(column_count_);
        std::iota(cols.begin(), cols.end(), slot_t{0});
        auto blk = std::make_shared<DecodedBlock>();
        std::vector<uint8_t> scratch;
        RETURN_IF_FAIL(DecodeBlockColumns(block_idx, cols, schema, blk.get(),
                                          true, &scratch, false));
        size_t est = sizeof(DecodedBlock);
        for (size_t i = 0; i < blk->columns.size(); ++i) {
          est += EstimateDecodedChunkBytes(blk->Column(i));
        }
        *est_out = est;
        return std::shared_ptr<const DecodedBlock>(std::move(blk));
      },
      [](const std::shared_ptr<const DecodedBlock>& v, size_t b,
         std::list<uint32_t>::iterator it) {
        return CachedBlock{.block = v, .bytes = b, .lru_it = it};
      },
      [this] { TouchCacheRecency(); },
      [this](size_t sub, size_t add) {
        SubReclaimableBytes(sub);
        AddReclaimableBytes(add);
      });
}

StatusOr<std::shared_ptr<const std::vector<std::string>>>
TlcsFile::GetOrLoadCachedEncodedRows(uint32_t block_idx,
                                     const Schema& schema) const {
  return PointCacheOps::GetOrPut<std::vector<std::string>>(
      block_idx, block_count_, cache_mu_, encoded_cache_lru_,
      encoded_cache_map_, encoded_cache_bytes_, cache_lru_, cache_map_,
      cache_bytes_, PointReadCacheLimitBytes(),
      [&](size_t* est_out)
          -> StatusOr<std::shared_ptr<const std::vector<std::string>>> {
        ASSIGN_OR_RETURN(std::shared_ptr<const DecodedBlock>, blk,
                         GetOrLoadCachedFullBlock(block_idx, schema));
        auto rows = std::make_shared<std::vector<std::string>>(blk->row_count);
        Row r;
        size_t est =
            (sizeof(void*) * 3) + (blk->row_count * sizeof(std::string));
        for (uint32_t i = 0; i < blk->row_count; ++i) {
          FillRowFromBlock(*blk, i, schema, &r);
          (*rows)[i].resize(r.Size());
          r.Serialize((*rows)[i].data());
          est += (*rows)[i].capacity();
        }
        *est_out = est;
        return std::shared_ptr<const std::vector<std::string>>(std::move(rows));
      },
      [](const std::shared_ptr<const std::vector<std::string>>& v, size_t b,
         std::list<uint32_t>::iterator it) {
        return CachedEncodedBlock{.rows = v, .bytes = b, .lru_it = it};
      },
      [this] { TouchCacheRecency(); },
      [this](size_t sub, size_t add) {
        SubReclaimableBytes(sub);
        AddReclaimableBytes(add);
      });
}

namespace {
Status DecodeSingleRowCell(const StreamReader& sr, const Meta& m,
                           uint32_t row_count, uint32_t row_idx, slot_t c,
                           const Column& col,
                           const LSTableColumnDictionary* dict,
                           std::vector<uint8_t>* nbuf,
                           std::vector<uint8_t>* abuf, Value* out_val,
                           uint64_t* dec_bytes) {
  *dec_bytes = 0;
  if (m.has_null) {
    U8Span ns;
    uint8_t is_null = 0;
    RETURN_IF_FAIL(sr.Read(m.nulls_offset, m.nulls_size, c, nbuf, &ns));
    RETURN_IF_FAIL(Require(tlcs_compression::GatherCompactNulls(
                               ns, row_count, {&row_idx, 1}, &is_null),
                           "tlcs point decode nullmap"));
    if (is_null != 0) {
      *out_val = Value();
      return Status::kSuccess;
    }
  }
  if (m.encoding == Enc::kConstNull) {
    *out_val = Value();
    return Status::kSuccess;
  }
  if (IsInt64Storage(m.type, m.decimal_kind) || m.type == ValueType::kDouble) {
    int64_t val = 0;
    RETURN_IF_FAIL(Require(
        GatherSingleNumericRow(sr, m, row_count, row_idx, c, dict, &val),
        "tlcs point decode numeric failed"));
    if (m.type == ValueType::kTime) {
      RETURN_IF_FAIL(Require(IsValidTimeNanos(val),
                             "tlcs point decode TIME out of range"));
    }
    if (IsDec64Kind(m.decimal_kind)) {
      RETURN_IF_FAIL(Require(IsValidLSTableDecimal64Unscaled(val),
                             "tlcs point decode Decimal64 out of range"));
      *out_val =
          Value::Numeric(LSTableDecimal64ToNumeric(val, m.decimal_scale));
      *dec_bytes = sizeof(int64_t);
      return Status::kSuccess;
    }
    *out_val = BuildCellValue(col, false, val, {});
    *dec_bytes = sizeof(int64_t);
    return Status::kSuccess;
  }
  if (IsTimestampType(m.type)) {
    TimestampValue ts{};
    if (m.encoding == Enc::kFor) {
      RETURN_IF_FAIL(
          Require((m.for_width == 8 || m.for_width == 12) && m.for_base == 0 &&
                      m.data_size == uint64_t{row_count} * m.for_width,
                  "tlcs point decode corrupt timestamp meta"));
      U8Span sp;
      RETURN_IF_FAIL(
          sr.Read(m.data_offset + (uint64_t{row_idx} * 8), 8, c, nullptr, &sp));
      const auto sec = std::bit_cast<int64_t>(ReadLe64(sp.data()));
      uint32_t raw_ns = 0;
      if (m.for_width == 12) {
        RETURN_IF_FAIL(sr.Read(
            m.data_offset + (uint64_t{row_count} * 8) + (uint64_t{row_idx} * 4),
            4, c, nullptr, &sp));
        raw_ns = ReadLe32(sp.data());
      }
      RETURN_IF_FAIL(DecodeTimestampParts(sec, raw_ns, &ts));
      *dec_bytes = m.for_width;
    } else if (m.encoding == Enc::kZstdNumeric) {
      U8Span ds;
      RETURN_IF_FAIL(sr.Read(m.data_offset, m.data_size, c, nullptr, &ds));
      uint8_t tag = 0, sub = 0;
      tlcs_compression::ZstdDecodedFrame frame;
      std::vector<uint8_t> fallback;
      U8Span inner;
      RETURN_IF_FAIL(Require(DecompressZstdFrameForBlockDecode(
                                 ds, &tag, &sub, &frame, &fallback, &inner) &&
                                 static_cast<Enc>(tag) == Enc::kFor &&
                                 (sub == 8 || sub == 12) &&
                                 inner.size() == uint64_t{row_count} * sub,
                             "tlcs point decode corrupt zstd timestamp"));
      const auto sec = std::bit_cast<int64_t>(
          ReadLe64(inner.data() + (size_t{row_idx} * 8)));
      const uint32_t raw_ns =
          sub == 12 ? ReadLe32(inner.data() + (size_t{row_count} * 8) +
                               (size_t{row_idx} * 4))
                    : 0U;
      RETURN_IF_FAIL(DecodeTimestampParts(sec, raw_ns, &ts));
      *dec_bytes = sub;
    } else {
      return Corrupt("tlcs point decode invalid timestamp encoding");
    }
    *out_val = BuildCellValue(col, false, 0, {}, ts);
    return Status::kSuccess;
  }
  if (IsDec128Kind(m.decimal_kind)) {
    LSTableDecimal128 bits{};
    if (m.encoding == Enc::kFor) {
      RETURN_IF_FAIL(
          Require((m.for_width == 8 || m.for_width == 16) && m.for_base == 0 &&
                      m.data_size == uint64_t{row_count} * m.for_width,
                  "tlcs point decode corrupt Decimal128 meta"));
      U8Span sp;
      RETURN_IF_FAIL(
          sr.Read(m.data_offset + (uint64_t{row_idx} * 8), 8, c, nullptr, &sp));
      const uint64_t lo = ReadLe64(sp.data());
      if (m.for_width == 16) {
        RETURN_IF_FAIL(sr.Read(
            m.data_offset + (uint64_t{row_count} * 8) + (uint64_t{row_idx} * 8),
            8, c, nullptr, &sp));
        bits = {lo, std::bit_cast<int64_t>(ReadLe64(sp.data()))};
      } else {
        bits = LSTableDecimal128::FromInt64(std::bit_cast<int64_t>(lo));
      }
      *dec_bytes = m.for_width;
    } else if (m.encoding == Enc::kZstdNumeric) {
      U8Span ds;
      RETURN_IF_FAIL(sr.Read(m.data_offset, m.data_size, c, nullptr, &ds));
      uint8_t tag = 0, sub = 0;
      tlcs_compression::ZstdDecodedFrame frame;
      std::vector<uint8_t> fallback;
      U8Span inner;
      RETURN_IF_FAIL(Require(DecompressZstdFrameForBlockDecode(
                                 ds, &tag, &sub, &frame, &fallback, &inner) &&
                                 static_cast<Enc>(tag) == Enc::kFor &&
                                 (sub == 8 || sub == 16) &&
                                 inner.size() == uint64_t{row_count} * sub,
                             "tlcs point decode corrupt zstd Decimal128"));
      const uint64_t lo = ReadLe64(inner.data() + (size_t{row_idx} * 8));
      bits = sub == 16
                 ? LSTableDecimal128{lo, std::bit_cast<int64_t>(
                                             ReadLe64(inner.data() +
                                                      (size_t{row_count} * 8) +
                                                      (size_t{row_idx} * 8)))}
                 : LSTableDecimal128::FromInt64(std::bit_cast<int64_t>(lo));
      *dec_bytes = sub;
    } else {
      return Corrupt("tlcs point decode invalid Decimal128 encoding");
    }
    RETURN_IF_FAIL(Require(IsValidLSTableDecimal128(bits),
                           "tlcs point decode Decimal128 out of range"));
    *out_val = Value::Numeric(bits.ToNumeric(m.decimal_scale));
    return Status::kSuccess;
  }
  std::string tmp_s;
  std::string_view sv;
  if (m.encoding == Enc::kTemporalText) {
    U8Span ts;
    RETURN_IF_FAIL(sr.Read(
        m.data_offset +
            (uint64_t{row_idx} * tlcs_compression::kTemporalTextPackedBytes),
        tlcs_compression::kTemporalTextPackedBytes, c, nullptr, &ts));
    RETURN_IF_FAIL(
        Require(tlcs_compression::DecodeTemporalTextRow(ts, 0, &tmp_s),
                "tlcs point decode temporal text"));
    sv = tmp_s;
  } else if (m.encoding == Enc::kVarChar) {
    U8Span ends_sp, str_sp;
    RETURN_IF_FAIL(
        sr.Read(m.aux_offset + (row_idx == 0 ? 0 : uint64_t{row_idx - 1} * 4),
                row_idx == 0 ? 4 : 8, c, abuf, &ends_sp));
    const uint32_t beg = row_idx == 0 ? 0U : ReadLe32(ends_sp.data());
    const uint32_t end = ReadLe32(ends_sp.data() + (row_idx == 0 ? 0 : 4));
    RETURN_IF_FAIL(Require(beg <= end && end <= m.data_size,
                           "tlcs point decode varchar ends"));
    RETURN_IF_FAIL(
        sr.Read(m.data_offset + beg, end - beg, c, nullptr, &str_sp));
    sv = {reinterpret_cast<const char*>(str_sp.data()), str_sp.size()};
  } else if (m.encoding == Enc::kNarrowDict) {
    uint8_t code = 0;
    RETURN_IF_FAIL(Require(ReadNarrowDictCode(sr, m, row_idx, c, &code) &&
                               code < dict->StringEntryCount(),
                           "tlcs point decode varchar dict code"));
    sv = dict->StringEntryAt(code);
  } else {
    U8Span ds, ns;
    RETURN_IF_FAIL(sr.Read(m.data_offset, m.data_size, c, nullptr, &ds));
    std::vector<uint8_t> full_n, vb, vc;
    std::vector<uint32_t> ve;
    if (m.has_null) {
      RETURN_IF_FAIL(sr.Read(m.nulls_offset, m.nulls_size, c, nbuf, &ns));
      RETURN_IF_FAIL(DecodeNullBitmap(ns, row_count, &full_n));
    }
    bool unused_de = false;
    RETURN_IF_FAIL(DecodeVarCharToDst(
        m, row_count, m.has_null ? full_n.data() : nullptr, ds, {}, dict, true,
        false, {&row_idx, 1}, &vb, &ve, &vc, &unused_de));
    const uint32_t beg = row_idx == 0 ? 0U : ve[row_idx - 1];
    tmp_s.assign(reinterpret_cast<const char*>(vb.data()) + beg,
                 ve[row_idx] - beg);
    sv = tmp_s;
  }
  *out_val = BuildCellValue(col, false, 0, sv);
  *dec_bytes = sv.size();
  return Status::kSuccess;
}
}  // namespace

Status TlcsFile::DecodeSingleRowByBlockIndex(uint32_t block_idx,
                                             uint32_t row_idx,
                                             const Schema& schema,
                                             Row* out) const {
  if (out == nullptr) {
    return BadArg("tlcs point decode invalid output");
  }
  if (schema.ColumnCount() < column_count_) {
    return BadArg("tlcs schema column count mismatch");
  }
  const BlkDir* blk_p = nullptr;
  ASSIGN_OR_RETURN(DirGrpPtr, dg,
                   Helper::ResolveBlock(this, block_idx, nullptr, &blk_p));
  (void)dg;
  const auto& blk = *blk_p;
  if (row_idx >= blk.row_count) {
    return BadArg("tlcs point decode invalid row index");
  }
  g_tlcs_decode_calls.fetch_add(1, std::memory_order_relaxed);
  MmapPtr pin;
  std::vector<uint8_t> scratch, nbuf, abuf;
  StreamReader sr{fd_, ResolveMmap(nullptr, &pin), file_size_, true, &scratch};
  out->values_.resize(column_count_);
  for (slot_t c = 0; c < column_count_; ++c) {
    uint64_t dec_b = 0;
    RETURN_IF_FAIL(DecodeSingleRowCell(
        sr, blk.columns[c], blk.row_count, row_idx, c, schema.GetColumn(c),
        &dicts_[c], &nbuf, &abuf, &out->values_[c], &dec_b));
    RecordTlcsPointDecode(c, 1, dec_b);
  }
  return Status::kSuccess;
}

Status TlcsFile::ReadRowByBlockIndex(uint32_t block_idx, uint32_t row_idx,
                                     const Schema& schema, Row* out) const {
  return DecodeSingleRowByBlockIndex(block_idx, row_idx, schema, out);
}

Status TlcsFile::ReadRowByPid(page_id_t pid, slot_t slot, const Schema& schema,
                              Row* out) const {
  const uint32_t bi = FindBlockIndex(pid);
  return bi == LSTableStore::kInvalidBlockIndex
             ? StatusError(StatusCode::kNotExists, "tlcs pid not found")
             : ReadRowByBlockIndex(bi, slot, schema, out);
}

StatusOr<std::shared_ptr<const std::vector<std::string>>>
TlcsFile::GetCachedEncodedBlockByPid(page_id_t pid,
                                     const Schema& schema) const {
  const uint32_t bi = FindBlockIndex(pid);
  if (bi == LSTableStore::kInvalidBlockIndex) {
    return StatusError(StatusCode::kNotExists, "tlcs pid not found");
  }
  return GetOrLoadCachedEncodedRows(bi, schema);
}

Status TlcsFile::ReadEncodedRowByPid(page_id_t pid, slot_t slot,
                                     const Schema& schema,
                                     std::string* out) const {
  if (out == nullptr) {
    return BadArg("null output string");
  }
  ASSIGN_OR_RETURN(std::shared_ptr<const std::vector<std::string>>, rows,
                   GetCachedEncodedBlockByPid(pid, schema));
  if (slot >= rows->size()) {
    return StatusError(StatusCode::kNotExists, "tlcs slot out of range");
  }
  *out = (*rows)[slot];
  return Status::kSuccess;
}

Status TlcsFile::DecodeBlockEncodedRowsByPid(
    page_id_t pid, const Schema& schema, std::vector<std::string>* out) const {
  if (out == nullptr) {
    return BadArg("null output vector");
  }
  ASSIGN_OR_RETURN(std::shared_ptr<const std::vector<std::string>>, rows,
                   GetCachedEncodedBlockByPid(pid, schema));
  *out = *rows;
  return Status::kSuccess;
}

Status TlcsFile::ForEachBlockRow(
    const Schema& schema,
    const std::function<Status(page_id_t, slot_t, const Row&)>& fn) const {
  std::vector<slot_t> cols(column_count_);
  std::iota(cols.begin(), cols.end(), slot_t{0});
  DecodedBlock dec;
  std::vector<uint8_t> scratch;
  MmapReadContext ctx;
  Row r;
  for (uint32_t bi = 0; bi < block_count_; ++bi) {
    RETURN_IF_FAIL(DecodeBlockColumnsWithOptions(
        bi, cols, schema, &dec, true, &scratch, {}, false, {}, false, &ctx));
    for (uint32_t s = 0; s < dec.row_count; ++s) {
      FillRowFromBlock(dec, s, schema, &r);
      RETURN_IF_FAIL(fn(dec.pid, static_cast<slot_t>(s), r));
    }
  }
  return Status::kSuccess;
}

Status TlcsFile::ForEachBlockRowByPid(
    page_id_t pid, const Schema& schema,
    const std::function<Status(slot_t, const Row&)>& fn) const {
  const uint32_t bi = FindBlockIndex(pid);
  if (bi == LSTableStore::kInvalidBlockIndex) {
    return StatusError(StatusCode::kNotExists, "tlcs pid not found");
  }
  std::vector<slot_t> cols(column_count_);
  std::iota(cols.begin(), cols.end(), slot_t{0});
  DecodedBlock dec;
  std::vector<uint8_t> scratch;
  RETURN_IF_FAIL(
      DecodeBlockColumns(bi, cols, schema, &dec, true, &scratch, false));
  Row r;
  for (uint32_t s = 0; s < dec.row_count; ++s) {
    FillRowFromBlock(dec, s, schema, &r);
    RETURN_IF_FAIL(fn(static_cast<slot_t>(s), r));
  }
  return Status::kSuccess;
}

namespace {

void FillMetaToColumnBlock(const Meta& m, LSTableColumnBlock* dc,
                           const LSTableColumnDictionary* dict) {
  dc->type = m.type;
  dc->is_unsigned = m.is_unsigned;
  dc->decimal_kind = m.decimal_kind;
  dc->decimal_scale = m.decimal_scale;
  dc->has_null = m.has_null;
  dc->dict = dict;
  CopyBlockStats(m, dc);
  if (m.encoding == Enc::kFor && m.for_width == 0) {
    dc->for_width = 0;
    dc->for_base = m.for_base;
  }
}

Status WriteDirectoryBlob(const PendingTlcsCommit& pc,
                          std::span<const TlcsFile::AuxSectionMeta> aux_metas,
                          std::string* out) {
  out->clear();
  auto b = [](bool v) { return static_cast<uint8_t>(v); };
  const slot_t cc = pc.schema.ColumnCount();
  for (slot_t c = 0; c < cc; ++c) {
    const auto& col = pc.schema.GetColumn(c);
    AppendAll(*out, static_cast<uint8_t>(col.Type()), b(col.IsUnsigned()));
    if (col.Type() == ValueType::kNumeric) {
      const LSTableDecimalSpec spec = ClassifyLSTableDecimal(col);
      RETURN_IF_FAIL(Require(spec.kind != LSTableDecimalKind::kNone,
                             "tlcs unsupported numeric column"));
      AppendAll(*out, spec.precision, spec.scale);
    }
  }
  for (slot_t c = 0; c < cc; ++c) {
    const auto& d = pc.dicts[c];
    const auto kind = pc.dict_kinds[c];
    const uint32_t nent =
        kind == TlcsDictKind::kNone
            ? 0U
            : static_cast<uint32_t>(
                  IsIntLikeType(d.value_type)          ? d.int_entries.size()
                  : d.value_type == ValueType::kDouble ? d.double_entries.size()
                                                       : d.entries.size());
    AppendAll(*out, static_cast<uint8_t>(kind),
              static_cast<uint8_t>(d.value_type), b(d.bytewise_equality),
              b(d.codes_follow_string_order), b(d.all_single_byte), nent);
    if (nent == 0) {
      continue;
    }
    if (IsIntLikeType(d.value_type)) {
      for (int64_t v : d.int_entries) {
        AppendLe(*out, v);
      }
    } else if (d.value_type == ValueType::kDouble) {
      for (double v : d.double_entries) {
        AppendLe(*out, v);
      }
    } else {
      for (const auto& s : d.entries) {
        AppendLe(*out, static_cast<uint32_t>(s.size()));
        out->append(s);
      }
    }
  }
  AppendAll(*out, TlcsFile::kDirGroupSize,
            static_cast<uint32_t>(pc.dir_groups.size()));
  for (const auto& gm : pc.dir_groups) {
    AppendAll(*out, gm.group_offset, gm.block_count, gm.pid_crc32c,
              gm.body_size, gm.body_crc32c, gm.first_pid, gm.last_pid,
              gm.min_pid, gm.max_pid, b(gm.pids_monotonic));
  }
  RETURN_IF_FAIL(Require(
      pc.serialized_column_stats.size() <= TlcsFile::kMaxSerializedStatsBytes,
      "tlcs stats section too large"));
  AppendAll(*out, static_cast<uint8_t>(pc.stats_codec),
            static_cast<uint32_t>(pc.serialized_column_stats.size()));
  out->append(pc.serialized_column_stats);
  for (const auto& s : pc.col_synopses) {
    AppendAll(*out, b(s.has_null), b(s.is_monotonic), b(s.is_unique_nonnull),
              b(s.is_identity_1_to_n), s.min_int, s.max_int);
  }
  RETURN_IF_FAIL(Require(aux_metas.size() <= TlcsFile::kMaxAuxSections,
                         "tlcs too many aux sections"));
  AppendLe(*out, static_cast<uint16_t>(aux_metas.size()));
  for (const auto& m : aux_metas) {
    AppendAll(*out, m.tag, m.flags, m.offset, m.length, m.crc32c, uint32_t{0});
  }
  return Status::kSuccess;
}

void EncodeDirGroupPids(std::span<const page_id_t> pids,
                        TlcsFile::DirGroupMeta* gm, std::string* pbuf) {
  pbuf->clear();
  pbuf->reserve(pids.size() * sizeof(page_id_t));
  gm->first_pid = pids.front();
  gm->last_pid = pids.back();
  gm->min_pid = pids.front();
  gm->max_pid = pids.front();
  gm->pids_monotonic = true;
  for (size_t i = 0; i < pids.size(); ++i) {
    AppendLe(*pbuf, pids[i]);
    gm->min_pid = std::min(gm->min_pid, pids[i]);
    gm->max_pid = std::max(gm->max_pid, pids[i]);
    if (i > 0 && pids[i] <= pids[i - 1]) {
      gm->pids_monotonic = false;
    }
  }
  gm->pid_crc32c = Crc32C(pbuf->data(), pbuf->size());
}

Status FlushDirGroup(BufferedSeqWriter& w, std::vector<page_id_t>& pids,
                     std::string& body,
                     std::vector<TlcsFile::DirGroupMeta>* out) {
  if (pids.empty()) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(w.AlignTo8());
  TlcsFile::DirGroupMeta gm;
  gm.group_offset = w.Offset();
  gm.block_count = static_cast<uint32_t>(pids.size());
  std::string pbuf;
  EncodeDirGroupPids(pids, &gm, &pbuf);
  gm.body_size = body.size();
  gm.body_crc32c = Crc32C(body.data(), body.size());
  RETURN_IF_FAIL(w.Append(pbuf.data(), pbuf.size()));
  RETURN_IF_FAIL(w.Append(body.data(), body.size()));
  out->push_back(gm);
  pids.clear();
  body.clear();
  return Status::kSuccess;
}

struct BlockStorageLayout {
  bool is_64{false}, compact_numeric{false}, mapped_varchar{false};
  uint64_t null_heap{0}, vc_heap{0}, mapped{0};
};

BlockStorageLayout InspectBlockLayout(const Meta& m, uint32_t rc, bool um,
                                      bool dict_act) noexcept {
  BlockStorageLayout r;
  if (rc == 0) {
    r.compact_numeric = r.mapped_varchar = true;
    return r;
  }
  if (m.has_null && (!um || m.nulls_size < rc)) {
    r.null_heap = rc;
  } else if (m.has_null) {
    r.mapped += m.nulls_size;
  }
  if (IsInt64Storage(m.type, m.decimal_kind) || m.type == ValueType::kDouble) {
    r.is_64 =
        um && kIsLittleEndian && m.data_offset % 8 == 0 &&
        (m.encoding == Enc::kRawDouble ||
         (m.encoding == Enc::kFor && m.for_width == 8 && m.for_base == 0));
    r.compact_numeric = m.encoding == Enc::kConstNull || PreserveFor(m, um) ||
                        (m.encoding == Enc::kNarrowDict && dict_act) ||
                        (um && m.encoding == Enc::kPaxNativeNumeric) || r.is_64;
    if (r.compact_numeric && um && m.encoding != Enc::kNarrowDict) {
      r.mapped += m.data_size;
    }
  } else if (IsTimestampType(m.type)) {
    r.vc_heap = uint64_t{rc} * sizeof(TimestampValue);
  } else if (IsDec128Kind(m.decimal_kind)) {
    r.vc_heap = uint64_t{rc} * sizeof(LSTableDecimal128);
  } else if (m.encoding == Enc::kConstNull ||
             (m.encoding == Enc::kNarrowDict && dict_act)) {
    r.mapped_varchar = true;
  } else if (m.encoding == Enc::kVarChar && um && kIsLittleEndian &&
             m.aux_offset % 4 == 0) {
    r.mapped_varchar = true;
    r.mapped += m.data_size + m.aux_size;
  } else if (m.encoding == Enc::kPaxNativeVarChar && um) {
    r.mapped_varchar = true;
    r.mapped += m.data_size;
  } else {
    const uint64_t str_est =
        m.encoding == Enc::kTemporalText
            ? uint64_t{rc} * tlcs_compression::kTemporalTextAsciiBytes
            : std::max<uint64_t>(m.data_size, uint64_t{rc} * 16);
    r.vc_heap = str_est + (uint64_t{rc} * sizeof(uint32_t));
  }
  return r;
}

Status DecodeIntoStoreBlock(const StreamReader& sr, const Meta& m, uint32_t rc,
                            slot_t col, const LSTableColumnDictionary* dict,
                            bool um, bool zc64, bool need_int,
                            LSTableColumnBlock* dc,
                            LSTableLazyDecodedBlock* lazy, int64_t* ext_i,
                            uint8_t* ext_c, std::vector<uint8_t>* alt_n,
                            std::vector<uint8_t>* alt_a) {
  const FullDecodeOpts o{
      .m = &m,
      .row_count = rc,
      .col_id = col,
      .dict = dict,
      .materialize_dict_ints = need_int,
      .expand_partial_varchar_dict = true,
      .allow_mmap_view = um,
      .zero_copy_64 = zc64,
      .need_int_vec = need_int,
      .dc = dc,
      .lazy = lazy,
      .ext_ints = ext_i,
      .ext_codes = ext_c,
  };
  RETURN_IF_FAIL(DecodeFullColumnCore(sr, o, alt_n, alt_a));
  dc->dict = (m.encoding == Enc::kFor || IsTimestampType(m.type) ||
              m.type == ValueType::kNumeric)
                 ? nullptr
                 : dict;
  if (!need_int && (m.encoding == Enc::kConstNull ||
                    (m.encoding == Enc::kFor && m.for_width == 0))) {
    dc->for_width = 0;
    dc->for_base = (m.encoding == Enc::kFor) ? m.for_base : 0;
  }
  return Status::kSuccess;
}

}  // namespace

TlcsFile::ColumnDecodePlan TlcsFile::PlanColumnDecode(
    slot_t col, bool using_mmap, const std::vector<DirGrpPtr>& groups) const {
  ColumnDecodePlan plan;
  const ValueType t = col_types_[col];
  const bool dict_act = (dict_kinds_[col] == TlcsDictKind::kCompleteNarrow);
  const bool numeric = IsInt64Storage(t, col_decimal_specs_[col].kind) ||
                       t == ValueType::kDouble;
  bool packed = !dict_act;
  uint64_t null_heap = 0, vc_heap = 0;
  for (const auto& g : groups) {
    for (const auto& blk : g->blocks) {
      if (blk.row_count == 0) {
        continue;
      }
      const auto info = InspectBlockLayout(blk.columns[col], blk.row_count,
                                           using_mmap, dict_act);
      packed = packed && PreserveFor(blk.columns[col], using_mmap);
      null_heap += info.null_heap;
      vc_heap += info.vc_heap;
      plan.mapped_bytes += info.mapped;
    }
  }
  plan.heap_bytes = null_heap;
  if (numeric) {
    plan.need_int_vec = !packed;
    if (!packed) plan.heap_bytes += total_rows_ * sizeof(int64_t);
  } else {
    plan.heap_bytes += vc_heap;
  }
  if (dict_act) {
    plan.heap_bytes += total_rows_;
  }
  return plan;
}

size_t TlcsFile::EstimateColumnsCacheBytes(
    const Schema& /*schema*/, const std::vector<slot_t>& columns) const {
  std::vector<DirGrpPtr> groups;
  if (!LoadAllDirGroups(&groups)) {
    return std::numeric_limits<size_t>::max();
  }
  const MmapPtr mp = SnapshotResidentMmap();
  const bool um = (mp != nullptr && mp->IsValid());
  uint64_t total = 0;
  for (slot_t c : columns) {
    if (c < column_count_) {
      total += PlanColumnDecode(c, um, groups).heap_bytes +
               sizeof(LSTableColumnCacheEntry) +
               (block_count_ * sizeof(LSTableColumnBlock));
    }
  }
  return static_cast<size_t>(std::min<uint64_t>(total, SIZE_MAX));
}

std::shared_ptr<const LSTableBlockLayout> TlcsFile::BuildBlockLayout(
    const Schema& schema, uint64_t generation, bool* capacity_rejected) const {
  std::vector<DirGrpPtr> groups;
  if (!LoadAllDirGroups(&groups)) {
    return nullptr;
  }
  const size_t est =
      sizeof(LSTableBlockLayout) +
      (block_count_ *
       (sizeof(page_id_t) + (sizeof(uint32_t) * 2) + sizeof(uint8_t)));
  auto charge =
      std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kColumnar);
  if (!charge->TryAdd(est, true)) {
    if (capacity_rejected != nullptr) {
      *capacity_rejected = true;
    }
    return nullptr;
  }
  auto layout = std::make_shared<LSTableBlockLayout>();
  layout->generation = generation;
  layout->first_pid = first_pid_;
  layout->total_rows = total_rows_;
  layout->lstable_schema = schema;
  layout->is_persistent_tlcs = true;
  layout->backing_mmap = SnapshotResidentMmap();
  layout->has_unsigned_column =
      std::ranges::any_of(col_unsigned_, [](uint8_t u) { return u != 0; });
  if (auto loaded = LoadedColumnStats(); loaded != nullptr) {
    layout->serialized_column_stats = *loaded;
    layout->owned_column_stats = std::move(loaded);
  }
  layout->memory_charge = std::move(charge);
  layout->block_row_counts.reserve(block_count_);
  for (const auto& g : groups) {
    for (const auto& blk : g->blocks) {
      layout->block_row_counts.push_back(blk.row_count);
    }
  }
  layout->block_page_lsns.assign(block_count_, 0);
  layout->block_identity_slots.assign(block_count_, uint8_t{1});
  Helper::InitPidMap(this, groups, &layout->page_ids,
                     &layout->flat_page_to_block, &layout->page_to_block);
  return layout;
}

namespace {

bool TryInitDictSummary(uint64_t total_rows, LSTableColumnDictionary* dict,
                        ProcessMemoryCharge* charge, size_t* extra_bytes) {
  if (total_rows > static_cast<uint64_t>(INT64_MAX)) {
    return false;
  }
  const size_t nent = IsByteStringType(dict->value_type)
                          ? dict->entries.size()
                          : (dict->value_type == ValueType::kDouble
                                 ? dict->double_entries.size()
                                 : dict->int_entries.size());
  if (nent > LSTableColumnDictionary::kMaxEntries) {
    return false;
  }
  const size_t sb =
      (nent + 1) * (sizeof(int64_t) + sizeof(uint64_t) + sizeof(uint32_t));
  if (charge != nullptr && !charge->TryAdd(sb, true)) {
    return false;
  }
  dict->code_counts.assign(nent + 1, 0);
  dict->code_first_row.assign(nent + 1, UINT64_MAX);
  dict->encounter_codes.reserve(nent + 1);
  if (extra_bytes != nullptr) {
    *extra_bytes += sb;
  }
  return true;
}

void RecordNarrowDictBlock(const Meta& m, TlcsDictKind dict_kind, uint32_t rc,
                           size_t row_off, const uint8_t* codes,
                           LSTableColumnBlock* dc,
                           LSTableColumnDictionary* dict) {
  if (m.encoding != Enc::kNarrowDict ||
      dict_kind != TlcsDictKind::kCompleteNarrow) {
    return;
  }
  dc->wide_code_begin = row_off;
  dc->wide_code_count = rc;
  if (dict == nullptr || dict->code_counts.empty() || codes == nullptr) {
    return;
  }
  const auto nc = static_cast<uint32_t>(dict->code_counts.size());
  const uint32_t null_slot = nc - 1U;
  if (m.is_const_code) {
    const uint32_t slot = (m.const_code == LSTableColumnDictionary::kNullCode ||
                           m.const_code >= nc)
                              ? null_slot
                              : m.const_code;
    dict->code_counts[slot] += rc;
    if (rc > 0) {
      dict->code_first_row[slot] =
          std::min<uint64_t>(dict->code_first_row[slot], row_off);
    }
    return;
  }
  for (uint32_t r = 0; r < rc; ++r) {
    const uint8_t raw = codes[r];
    const uint32_t slot =
        (raw == LSTableColumnDictionary::kNullCode || raw >= nc) ? null_slot
                                                                 : raw;
    ++dict->code_counts[slot];
    dict->code_first_row[slot] =
        std::min<uint64_t>(dict->code_first_row[slot], row_off + r);
  }
}

void BuildEncounterCodesFromFirstRow(LSTableColumnDictionary* dict) {
  dict->encounter_codes.clear();
  std::vector<std::pair<uint64_t, uint32_t>> order;
  order.reserve(dict->code_counts.size());
  for (uint32_t code = 0; code < dict->code_counts.size(); ++code) {
    if (dict->code_counts[code] > 0) {
      order.emplace_back(dict->code_first_row[code], code);
    }
  }
  std::ranges::sort(order);
  dict->encounter_codes.reserve(order.size());
  for (const auto& [first_row, code] : order) {
    (void)first_row;
    dict->encounter_codes.push_back(code);
  }
}

bool ProveTlcsInt64BlocksUnique(uint64_t total_rows,
                                std::span<const LSTableColumnBlock> blocks,
                                std::span<const uint32_t> row_counts) noexcept {
  if (total_rows == 0 || blocks.size() != row_counts.size()) {
    return false;
  }
  try {
    std::vector<const LSTableColumnBlock*> ptrs;
    ptrs.reserve(blocks.size());
    for (const auto& block : blocks) {
      ptrs.push_back(&block);
    }
    return ProveInt64BlocksUnique(total_rows, ptrs, row_counts);
  } catch (const std::bad_alloc&) {
    return false;
  }
}

}  // namespace

std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>
TlcsFile::BuildColumnCacheEntries(
    const Schema& schema, uint64_t generation,
    const std::vector<slot_t>& columns, uint64_t effective_max_bytes,
    std::vector<slot_t>* rejected_cols,
    const std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>*
        existing_lazy) const {
  std::vector<std::shared_ptr<const LSTableColumnCacheEntry>> out(
      columns.size());
  if (columns.empty() || schema.ColumnCount() != column_count_ ||
      !LSTableStore::SupportsSchema(schema)) {
    return out;
  }
  std::vector<DirGrpPtr> groups;
  if (!LoadAllDirGroups(&groups)) {
    return out;
  }
  const MmapPtr mp = Helper::EnsureResidentMmap(this);
  const bool um = (mp != nullptr && mp->IsValid());
  std::vector<uint32_t> blk_row_counts;
  blk_row_counts.reserve(block_count_);
  for (const auto& g : groups) {
    for (const auto& blk : g->blocks) {
      blk_row_counts.push_back(blk.row_count);
    }
  }
  std::vector<uint8_t> scratch, alt_n, alt_a;
  StreamReader sr{fd_, mp.get(), file_size_, true, &scratch};

  for (size_t i = 0; i < columns.size(); ++i) {
    const slot_t col = columns[i];
    if (col >= column_count_) {
      continue;
    }
    if (existing_lazy != nullptr && i < existing_lazy->size() &&
        (*existing_lazy)[i] != nullptr && !(*existing_lazy)[i]->is_block_lazy) {
      out[i] = (*existing_lazy)[i];
      continue;
    }
    const ColumnDecodePlan plan = PlanColumnDecode(col, um, groups);
    const size_t base_est = static_cast<size_t>(
        std::min<uint64_t>(plan.heap_bytes + sizeof(LSTableColumnCacheEntry) +
                               (block_count_ * sizeof(LSTableColumnBlock)),
                           SIZE_MAX));
    auto charge =
        std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kColumnar);
    if (base_est > effective_max_bytes || !charge->TryAdd(base_est, true)) {
      if (rejected_cols != nullptr && base_est > effective_max_bytes) {
        rejected_cols->push_back(col);
      }
      continue;
    }
    auto entry = std::make_shared<LSTableColumnCacheEntry>();
    Helper::InitCacheEntryBase(this, col, generation, base_est, mp, false,
                               groups, entry.get());

    int64_t* raw_i = nullptr;
    uint8_t* raw_c = nullptr;
    if (plan.need_int_vec && total_rows_ > 0) {
      if (total_rows_ >= 65536) {
        // NOLINTNEXTLINE(modernize-avoid-c-arrays)
        entry->integer_column_raw = std::make_unique<int64_t[]>(total_rows_);
        entry->integer_column_raw_size = total_rows_;
        raw_i = entry->integer_column_raw.get();
      } else {
        entry->integer_column.resize(total_rows_);
        raw_i = entry->integer_column.data();
      }
    }
    size_t extra_bytes = 0;
    if (dict_kinds_[col] == TlcsDictKind::kCompleteNarrow) {
      if (total_rows_ > 0) {
        if (total_rows_ >= 65536) {
          // NOLINTNEXTLINE(modernize-avoid-c-arrays)
          entry->narrow_codes_raw = std::make_unique<uint8_t[]>(total_rows_);
          entry->narrow_codes_raw_size = total_rows_;
          raw_c = entry->narrow_codes_raw.get();
          entry->dictionary.narrow_codes_view = {raw_c, total_rows_};
        } else {
          entry->dictionary.narrow_codes.resize(total_rows_);
          raw_c = entry->dictionary.narrow_codes.data();
        }
      }
      (void)TryInitDictSummary(total_rows_, &entry->dictionary, charge.get(),
                               &extra_bytes);
      entry->estimated_bytes += extra_bytes;
    }
    uint32_t bi = 0;
    size_t row_off = 0;
    bool ok = true;
    for (const auto& g : groups) {
      for (const auto& blk : g->blocks) {
        LSTableColumnBlock& dc = entry->blocks[bi++];
        uint8_t* blk_c = raw_c != nullptr ? raw_c + row_off : nullptr;
        if (!DecodeIntoStoreBlock(sr, blk.columns[col], blk.row_count, col,
                                  &entry->dictionary, um, plan.zero_copy_64,
                                  plan.need_int_vec, &dc, nullptr,
                                  raw_i != nullptr ? raw_i + row_off : nullptr,
                                  blk_c, &alt_n, &alt_a)
                 .ok()) {
          ok = false;
          break;
        }
        RecordNarrowDictBlock(blk.columns[col], dict_kinds_[col], blk.row_count,
                              row_off, blk_c, &dc, &entry->dictionary);
        row_off += blk.row_count;
      }
      if (!ok) {
        break;
      }
    }
    if (!ok) {
      if (rejected_cols != nullptr) {
        rejected_cols->push_back(col);
      }
      continue;
    }
    if (!entry->dictionary.code_counts.empty()) {
      BuildEncounterCodesFromFirstRow(&entry->dictionary);
    }
    if (!entry->is_unique_nonnull && !entry->has_null &&
        col_types_[col] == ValueType::kInt64 && col_unsigned_[col] == 0) {
      entry->is_unique_nonnull = ProveTlcsInt64BlocksUnique(
          total_rows_, entry->blocks, blk_row_counts);
    }
    entry->memory_charge = std::move(charge);
    out[i] = std::move(entry);
  }
  return out;
}

std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>
TlcsFile::BuildLazyColumnCacheEntries(
    const Schema& schema, uint64_t generation,
    const std::vector<slot_t>& columns) const {
  std::vector<std::shared_ptr<const LSTableColumnCacheEntry>> out(
      columns.size());
  if (columns.empty() || schema.ColumnCount() != column_count_ ||
      !LSTableStore::SupportsSchema(schema)) {
    return out;
  }
  std::vector<DirGrpPtr> groups;
  if (!LoadAllDirGroups(&groups)) {
    return out;
  }
  const MmapPtr mp = Helper::EnsureResidentMmap(this);
  const bool um = (mp != nullptr && mp->IsValid());
  const size_t meta_bytes =
      sizeof(LSTableColumnCacheEntry) + sizeof(LSTableLazyColumnState) +
      (block_count_ *
       (sizeof(LSTableColumnBlock) + sizeof(LSTableLazyBlockMeta) +
        sizeof(std::atomic<const LSTableColumnBlock*>) +
        sizeof(std::shared_ptr<const LSTableLazyDecodedBlock>) +
        sizeof(std::atomic<uint8_t>)));
  for (size_t i = 0; i < columns.size(); ++i) {
    const slot_t col = columns[i];
    if (col >= column_count_) {
      continue;
    }
    auto charge =
        std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kColumnar);
    if (!charge->TryAdd(meta_bytes, true)) {
      continue;
    }
    auto entry = std::make_shared<LSTableColumnCacheEntry>();
    Helper::InitCacheEntryBase(this, col, generation, meta_bytes,
                               um ? mp : MmapPtr{}, true, groups, entry.get());
    auto ls = std::make_shared<LSTableLazyColumnState>();
    ls->backing_tlcs = shared_from_this();
    ls->lazy_blocks =
        // NOLINTNEXTLINE(modernize-avoid-c-arrays)
        std::make_unique<std::atomic<const LSTableColumnBlock*>[]>(
            block_count_);
    ls->lazy_owners.resize(block_count_);
    // NOLINTNEXTLINE(modernize-avoid-c-arrays)
    ls->lazy_ref = std::make_unique<std::atomic<uint8_t>[]>(block_count_);
    ls->block_meta.resize(block_count_);
    ls->lazy_bytes_used = std::make_shared<std::atomic<size_t>>(0);
    uint32_t bi = 0;
    for (const auto& g : groups) {
      for (const auto& blk : g->blocks) {
        const auto& m = blk.columns[col];
        LSTableColumnBlock& dc = entry->blocks[bi];
        FillMetaToColumnBlock(
            m, &dc,
            m.encoding == Enc::kNarrowDict &&
                    dict_kinds_[col] == TlcsDictKind::kCompleteNarrow
                ? &entry->dictionary
                : nullptr);
        if (um && m.data_size > 0 && m.data_offset <= file_size_ &&
            m.data_size <= file_size_ - m.data_offset) {
          AttachPaxNativeView(
              m,
              std::span<const uint8_t>(mp->Data() + m.data_offset, m.data_size),
              &dc);
        }
        ls->block_meta[bi++] = {
            .data_offset = m.data_offset,
            .aux_offset = m.aux_offset,
            .nulls_offset = m.nulls_offset,
            .data_size = static_cast<uint32_t>(m.data_size),
            .aux_size = static_cast<uint32_t>(m.aux_size),
            .nulls_size = static_cast<uint32_t>(m.nulls_size),
            .row_count = blk.row_count,
            .for_base = m.for_base,
            .encoding = static_cast<uint8_t>(m.encoding),
            .for_width = m.for_width,
            .has_null = m.has_null};
      }
    }
    entry->lazy_state = std::move(ls);
    entry->memory_charge = std::move(charge);
    out[i] = std::move(entry);
  }
  return out;
}

bool TlcsFile::DecodeSingleColumnBlockForCache(
    uint32_t block_idx, slot_t col, const LSTableColumnCacheEntry& entry,
    std::unique_ptr<LSTableLazyDecodedBlock>* out) const {
  if (block_idx >= block_count_ || col >= column_count_ || !entry.lazy_state ||
      block_idx >= entry.lazy_state->block_meta.size() || out == nullptr) {
    return false;
  }
  const auto& bm = entry.lazy_state->block_meta[block_idx];
  Meta m{.type = entry.type,
         .is_unsigned = entry.is_unsigned,
         .decimal_kind = entry.decimal_kind,
         .decimal_scale = entry.decimal_scale,
         .encoding = static_cast<Enc>(bm.encoding),
         .for_width = bm.for_width,
         .has_null = bm.has_null,
         .for_base = bm.for_base,
         .nulls_offset = bm.nulls_offset,
         .nulls_size = bm.nulls_size,
         .data_offset = bm.data_offset,
         .data_size = bm.data_size,
         .aux_offset = bm.aux_offset,
         .aux_size = bm.aux_size};
  if (block_idx < entry.blocks.size()) {
    m.is_const_code = entry.blocks[block_idx].is_const_code;
    m.const_code = entry.blocks[block_idx].const_code;
    CopyBlockStats(entry.blocks[block_idx], &m);
  }

  const bool entry_pinned =
      entry.backing_mmap != nullptr && entry.backing_mmap->IsValid();
  const MmapPtr pin =
      entry_pinned ? entry.backing_mmap : Helper::EnsureResidentMmap(this);
  const bool um = (pin != nullptr && pin->IsValid());
  const auto info =
      InspectBlockLayout(m, bm.row_count, um, entry.dictionary.active);
  const bool need_int_vec = (IsInt64Storage(m.type, m.decimal_kind) ||
                             m.type == ValueType::kDouble) &&
                            !info.is_64 && !PreserveFor(m, um);

  auto lazy = std::make_unique<LSTableLazyDecodedBlock>();
  if (block_idx < entry.blocks.size()) {
    lazy->block = entry.blocks[block_idx];
  }
  if (um) {
    lazy->backing_mmap = pin;
  }
  std::vector<uint8_t> scratch, alt_n, alt_a;
  StreamReader sr{fd_, pin.get(), file_size_, true, &scratch};
  if (!um && ::tinylamb::platform::GetEnv(
                 "TINYLAMB_DISABLE_ADAPTIVE_TLCS_READ") == nullptr) {
    sr.PlanSingleColumn(m);
  }
  if (sr.windows && !sr.windows->BeginColumn(fd_, m).ok()) {
    return false;
  }
  const Status dec_st = DecodeIntoStoreBlock(
      sr, m, bm.row_count, col, &entry.dictionary, um, info.is_64, need_int_vec,
      &lazy->block, lazy.get(), nullptr, nullptr, &alt_n, &alt_a);
  if (sr.windows) {
    sr.windows->EndColumn(0);
  }
  if (!dec_st.ok()) {
    return false;
  }
  if (!entry_pinned) {
    // Only expose zero-copy PAX slices when entry.backing_mmap pins them for
    // the full scan lifetime (prevents unpinned-pointer reuse/ABA in caches).
    lazy->block.pax_native_bytes = {};
  }
  if (m.encoding == Enc::kNarrowDict &&
      dict_kinds_[col] == TlcsDictKind::kCompleteNarrow) {
    lazy->block.dict = &entry.dictionary;
    lazy->block.wide_code_begin = 0;
    lazy->block.wide_code_count = bm.row_count;
  }
  size_t bytes = sizeof(LSTableLazyDecodedBlock);
  if (lazy->owned_nulls != nullptr) {
    bytes += bm.row_count;
  }
  if (lazy->owned_dict_codes != nullptr) {
    bytes += bm.row_count;
  }
  if (lazy->owned_ints != nullptr) {
    bytes += size_t{bm.row_count} * sizeof(int64_t);
  }
  bytes += (lazy->owned_timestamps.size() * sizeof(TimestampValue)) +
           (lazy->owned_decimals128.size() * sizeof(LSTableDecimal128)) +
           lazy->owned_varchar_bytes.size() +
           (lazy->owned_varchar_ends.size() * sizeof(uint32_t));
  lazy->charged_bytes = bytes;
  *out = std::move(lazy);
  return true;
}

std::shared_ptr<LSTableStore> TlcsFile::BuildResidentStoreInternal(
    const Schema& schema, const std::vector<slot_t>* projection,
    uint64_t max_bytes, const MmapPtr& mmap, bool* capacity_rejected) const {
  if (capacity_rejected != nullptr) {
    *capacity_rejected = false;
  }
  std::vector<DirGrpPtr> groups;
  if (!LoadAllDirGroups(&groups)) {
    return nullptr;
  }
  const bool um = (mmap != nullptr && mmap->IsValid());
  std::vector<slot_t> cols;
  if (projection != nullptr && !projection->empty()) {
    cols = *projection;
  } else {
    cols.resize(column_count_);
    std::iota(cols.begin(), cols.end(), slot_t{0});
  }
  uint64_t est =
      sizeof(LSTableStore) +
      (block_count_ * (sizeof(page_id_t) + sizeof(LSTablePageBlock)));
  std::vector<ColumnDecodePlan> plans(column_count_);
  for (slot_t c : cols) {
    if (c >= column_count_) {
      return nullptr;
    }
    plans[c] = PlanColumnDecode(c, um, groups);
    est += plans[c].heap_bytes + (block_count_ * sizeof(LSTableColumnBlock));
  }
  auto charge =
      std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kColumnar);
  if (est > max_bytes || !charge->TryAdd(est, true)) {
    if (capacity_rejected != nullptr) {
      *capacity_rejected = true;
    }
    return nullptr;
  }

  auto store = std::make_shared<LSTableStore>();
  store->layout_generation.store(
      layout_generation_.load(std::memory_order_acquire),
      std::memory_order_release);
  store->first_pid = first_pid_;
  store->total_rows = total_rows_;
  store->lstable_schema = schema;
  store->is_persistent_tlcs = true;
  store->backing_mmap = mmap;
  if (projection == nullptr || projection->empty()) {
    std::ignore = SerializedColumnStats();
  }
  if (auto loaded = LoadedColumnStats(); loaded != nullptr) {
    store->serialized_column_stats = *loaded;
    store->owned_column_stats = std::move(loaded);
  }
  store->has_unsigned_column =
      std::ranges::any_of(col_unsigned_, [](uint8_t u) { return u != 0; });
  store->dictionaries = dicts_;
  store->integer_columns.resize(column_count_);
  store->column_is_monotonic.assign(column_count_, 0);
  store->column_is_unique_nonnull.assign(column_count_, 0);
  store->column_is_identity_1_to_n.assign(column_count_, 0);
  store->column_has_null.assign(column_count_, 0);
  store->column_min_int.assign(column_count_, kI64Max);
  store->column_max_int.assign(column_count_, kI64Min);
  if (has_col_synopses_) {
    for (slot_t c = 0;
         c < std::min<slot_t>(column_count_, col_synopses_.size()); ++c) {
      const auto& s = col_synopses_[c];
      store->column_is_monotonic[c] = s.is_monotonic ? 1U : 0U;
      store->column_is_unique_nonnull[c] = s.is_unique_nonnull ? 1U : 0U;
      store->column_is_identity_1_to_n[c] = s.is_identity_1_to_n ? 1U : 0U;
      store->column_has_null[c] = s.has_null ? 1U : 0U;
      store->column_min_int[c] = s.min_int;
      store->column_max_int[c] = s.max_int;
    }
  }
  const bool partial = (projection != nullptr && !projection->empty());
  if (partial) {
    store->loaded_columns.assign(column_count_, 0);
    store->column_offsets.assign(column_count_, SIZE_MAX);
    for (size_t i = 0; i < cols.size(); ++i) {
      store->loaded_columns[cols[i]] = 1;
      store->column_offsets[cols[i]] = i;
    }
  }
  Helper::InitPidMap(this, groups, &store->page_ids, &store->flat_page_to_block,
                     &store->page_to_block);
  store->blocks.resize(block_count_);
  for (slot_t c : cols) {
    if (plans[c].need_int_vec) {
      store->integer_columns[c].resize(total_rows_);
    }
    if (dict_kinds_[c] == TlcsDictKind::kCompleteNarrow && total_rows_ > 0) {
      store->dictionaries[c].narrow_codes.resize(total_rows_);
      (void)TryInitDictSummary(total_rows_, &store->dictionaries[c],
                               charge.get(), nullptr);
    }
  }
  std::vector<uint8_t> scratch, alt_n, alt_a;
  StreamReader sr{fd_, mmap.get(), file_size_, false, &scratch};
  uint32_t bi = 0;
  size_t row_off = 0;
  for (const auto& g : groups) {
    for (const auto& blk : g->blocks) {
      auto& pb = store->blocks[bi++];
      pb.page_id = blk.pid;
      pb.row_count = blk.row_count;
      pb.has_any_null = blk.has_any_null;
      pb.identity_slots = true;
      if (partial) {
        pb.columns.Project(store->column_offsets, cols.size());
      } else {
        pb.columns.resize(column_count_);
      }
      for (slot_t c : cols) {
        int64_t* ext_i = plans[c].need_int_vec
                             ? store->integer_columns[c].data() + row_off
                             : nullptr;
        uint8_t* ext_c =
            !store->dictionaries[c].narrow_codes.empty()
                ? store->dictionaries[c].narrow_codes.data() + row_off
                : nullptr;
        if (!DecodeIntoStoreBlock(
                 sr, blk.columns[c], blk.row_count, c, &store->dictionaries[c],
                 um, plans[c].zero_copy_64, plans[c].need_int_vec,
                 &pb.columns[c], nullptr, ext_i, ext_c, &alt_n, &alt_a)
                 .ok()) {
          return nullptr;
        }
        RecordNarrowDictBlock(blk.columns[c], dict_kinds_[c], blk.row_count,
                              row_off, ext_c, &pb.columns[c],
                              &store->dictionaries[c]);
      }
      row_off += blk.row_count;
    }
  }
  for (slot_t c : cols) {
    if (!store->dictionaries[c].code_counts.empty()) {
      BuildEncounterCodesFromFirstRow(&store->dictionaries[c]);
    }
    if (store->column_is_unique_nonnull[c] == 0 &&
        store->column_has_null[c] == 0 && col_types_[c] == ValueType::kInt64 &&
        col_unsigned_[c] == 0 && store->total_rows > 0) {
      try {
        std::vector<const LSTableColumnBlock*> col_ptrs;
        std::vector<uint32_t> col_counts;
        col_ptrs.reserve(store->blocks.size());
        col_counts.reserve(store->blocks.size());
        for (const auto& blk : store->blocks) {
          col_ptrs.push_back(&blk.columns[c]);
          col_counts.push_back(blk.row_count);
        }
        if (ProveInt64BlocksUnique(store->total_rows, col_ptrs, col_counts)) {
          store->column_is_unique_nonnull[c] = 1U;
        }
      } catch (const std::bad_alloc&) {
        // Uniqueness proof is optional; leave flag unset on OOM.
      }
    }
  }
  store->memory_charge = std::move(charge);
  return store;
}

std::shared_ptr<const LSTableStore> TlcsFile::BuildProjectedResidentStore(
    const Schema& schema, const std::vector<slot_t>* projection,
    uint64_t effective_max_bytes, bool* capacity_rejected) const {
  return BuildResidentStoreInternal(schema, projection, effective_max_bytes,
                                    SnapshotResidentMmap(), capacity_rejected);
}

bool TlcsFile::IsVersionMismatch(const std::string& path) {
  const int fd =
      platform::OpenFile(path, {.mode = platform::OpenMode::kReadOnly});
  if (fd < 0) {
    return false;
  }
  std::array<uint8_t, kTlcsHeaderBytes> buf{};
  const Status st = PreadAllFd(fd, buf.data(), buf.size(), 0);
  platform::ReleaseFile(fd);
  if (!st.ok()) {
    return false;
  }
  ParsedHeader ph;
  return ParseHeader(buf, &ph) && ph.ver != kFormatVersion;
}

StatusOr<std::shared_ptr<TlcsFile>> TlcsFile::Open(const std::string& path,
                                                   const Schema& schema) {
  return OpenInternal(path, &schema, nullptr);
}

StatusOr<std::shared_ptr<TlcsFile>> TlcsFile::OpenWithStoredSchema(
    const std::string& path, Schema* schema_out) {
  return OpenInternal(path, nullptr, schema_out);
}

namespace {

// Keep a single kColumnar reservation tied to the shared stats buffer so
// LSTableBlockLayout / LSTableStore share it with zero copy and zero
// double-charge, even when outliving the parent TlcsFile.
std::shared_ptr<const std::string> MakeChargedStatsBlob(std::string&& bytes) {
  struct ChargedStatsBlob {
    std::string bytes;
    size_t reserved{0};
    bool emergency{false};
    explicit ChargedStatsBlob(std::string&& b) : bytes(std::move(b)) {
      const size_t len = bytes.size();
      if (len == 0) {
        return;
      }
      if (Budget::Global().TryReserve(MemoryPoolKind::kColumnar, len, true)) {
        reserved = len;
      } else if (Budget::Global().ReserveEmergency(MemoryPoolKind::kColumnar,
                                                   len)) {
        reserved = len;
        emergency = true;
      }
    }
    ChargedStatsBlob(const ChargedStatsBlob&) = delete;
    ChargedStatsBlob& operator=(const ChargedStatsBlob&) = delete;
    ChargedStatsBlob(ChargedStatsBlob&&) = delete;
    ChargedStatsBlob& operator=(ChargedStatsBlob&&) = delete;
    ~ChargedStatsBlob() {
      if (reserved > 0) {
        if (emergency) {
          Budget::Global().ReleaseEmergency(MemoryPoolKind::kColumnar,
                                            reserved);
        } else {
          Budget::Global().Release(MemoryPoolKind::kColumnar, reserved);
        }
      }
    }
  };
  auto holder = std::make_shared<ChargedStatsBlob>(std::move(bytes));
  return std::shared_ptr<const std::string>(holder, &holder->bytes);
}

}  // namespace

std::string_view TlcsFile::SerializedColumnStats() const noexcept {
  if (!has_serialized_column_stats_) {
    return {};
  }
  if (column_stats_loaded_.load(std::memory_order_acquire)) {
    return serialized_column_stats_ != nullptr
               ? std::string_view(*serialized_column_stats_)
               : std::string_view{};
  }
  std::scoped_lock lk(column_stats_mu_);
  if (!column_stats_loaded_.load(std::memory_order_relaxed)) {
    if (compressed_column_stats_ == nullptr) {
      return {};
    }
    try {
      std::vector<uint8_t> inflated;
      uint8_t tag = 0, subtag = 0;
      const std::span<const uint8_t> span(
          reinterpret_cast<const uint8_t*>(compressed_column_stats_->data()),
          compressed_column_stats_->size());
      if (!tlcs_compression::DecompressZstdFrame(span, &tag, &subtag, &inflated,
                                                 kMaxSerializedStatsBytes) ||
          tag != kStatsZstdInnerTag || subtag != kStatsZstdInnerSubtag ||
          inflated.size() < sizeof(uint64_t)) {
        LOG(WARN) << "TlcsFile::SerializedColumnStats inflate failed for pid "
                  << first_pid_ << "; retaining compressed frame for retry";
        return {};
      }
      uint64_t magic = 0;
      DeserializeU64(reinterpret_cast<const char*>(inflated.data()), &magic);
      if (magic != kTlcsStatsMagicV9) {
        LOG(WARN) << "TlcsFile::SerializedColumnStats unexpected magic for pid "
                  << first_pid_ << "; retaining compressed frame for retry";
        return {};
      }
      std::string raw(reinterpret_cast<const char*>(inflated.data()),
                      inflated.size());
      serialized_column_stats_ = MakeChargedStatsBlob(std::move(raw));
      compressed_column_stats_.reset();
      column_stats_loaded_.store(true, std::memory_order_release);
    } catch (const std::exception& e) {
      try {
        LOG(WARN) << "TlcsFile::SerializedColumnStats failed for pid "
                  << first_pid_ << ": " << e.what()
                  << "; retaining compressed frame for retry";
      } catch (...) {
        std::fputs("TlcsFile::SerializedColumnStats failed (logging OOM)\n",
                   stderr);
      }
      return {};
    } catch (...) {
      try {
        LOG(WARN) << "TlcsFile::SerializedColumnStats failed with unknown "
                     "exception for pid "
                  << first_pid_ << "; retaining compressed frame for retry";
      } catch (...) {
        std::fputs("TlcsFile::SerializedColumnStats failed (logging OOM)\n",
                   stderr);
      }
      return {};
    }
  }
  return serialized_column_stats_ != nullptr
             ? std::string_view(*serialized_column_stats_)
             : std::string_view{};
}

StatusOr<std::shared_ptr<TlcsFile>> TlcsFile::OpenInternal(
    const std::string& path, const Schema* expected_schema,
    Schema* schema_out) {
  const int fd =
      platform::OpenFile(path, {.mode = platform::OpenMode::kReadOnly});
  if (fd < 0) {
    return IoErr("tlcs open failed for " + path + ": " +
                 platform::StrError(errno));
  }
  auto f = std::make_shared<TlcsFile>();
  f->fd_ = fd;
  int64_t fsz_i64 = 0;
  if (platform::FileSize(fd, &fsz_i64) != 0 || fsz_i64 < 0) {
    return IoErr("tlcs stat failed for " + path);
  }
  f->file_size_ = static_cast<uint64_t>(fsz_i64);
  RETURN_IF_FAIL(
      Require(f->file_size_ >= kTlcsHeaderBytes, "tlcs file too small"));

  std::array<uint8_t, kTlcsHeaderBytes> hdr_buf{};
  RETURN_IF_FAIL(PreadAllFd(fd, hdr_buf.data(), hdr_buf.size(), 0));
  ParsedHeader ph;
  RETURN_IF_FAIL(Require(
      ParseHeader(hdr_buf, &ph) && ph.ver == kFormatVersion && ph.flags == 0 &&
          ph.col_count > 0 && ph.col_count <= Schema::kMaxColumns &&
          ph.dir_off >= kTlcsHeaderBytes && ph.dir_len > 0 &&
          InWindow(ph.dir_off, ph.dir_len, f->file_size_) &&
          ph.dir_len <= (uint64_t{512} << 20),
      "tlcs invalid header or directory window"));

  std::vector<uint8_t> dir(static_cast<size_t>(ph.dir_len));
  RETURN_IF_FAIL(PreadAllFd(fd, dir.data(), dir.size(), ph.dir_off));
  RETURN_IF_FAIL(Require(Crc32C(dir.data(), dir.size()) == ph.dir_crc,
                         "tlcs dir crc mismatch"));

  f->format_version_ = ph.ver;
  f->layout_generation_.store(ph.gen, std::memory_order_release);
  f->first_pid_ = ph.first_pid;
  f->total_rows_ = ph.total_rows;
  f->block_count_ = ph.block_count;
  f->column_count_ = static_cast<slot_t>(ph.col_count);
  f->stream_cache_disabled_from_env_ =
      (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_TLCS_STREAM_CACHE") !=
       nullptr);
  f->stream_cache_env_bytes_ =
      ParseU64Env("TINYLAMB_TLCS_STREAM_CACHE_BYTES", true);

  size_t pos = 0;
  RETURN_IF_FAIL(Helper::ParseDirSchema(dir, &pos, f.get()));
  RETURN_IF_FAIL(
      Helper::ValidateOrBuildSchema(f.get(), expected_schema, schema_out));
  RETURN_IF_FAIL(Helper::ParseDirDicts(dir, &pos, f.get()));
  RETURN_IF_FAIL(Helper::ParseDirGroupsMeta(dir, &pos, f.get(), ph.dir_off));

  uint8_t stats_codec_u = 0;
  uint32_t stats_sz = 0;
  RETURN_IF_FAIL(Require(ReadAll(dir, &pos, &stats_codec_u, &stats_sz) &&
                             stats_sz <= dir.size() - pos,
                         "tlcs corrupt stats size"));
  const auto stats_codec = static_cast<TlcsStatsCodec>(stats_codec_u);
  const std::span<const uint8_t> stats_span(dir.data() + pos, stats_sz);
  pos += stats_sz;
  std::string stats_bytes;
  if (stats_codec == TlcsStatsCodec::kRaw) {
    RETURN_IF_FAIL(Require(stats_sz <= kMaxSerializedStatsBytes,
                           "tlcs raw stats exceed size cap"));
    if (stats_sz > 0) {
      // ADR-0011: both codec=0 (raw) and codec=1 (Zstd) must carry the TLCSST09
      // big-endian magic; fail closed with kCorrupt without unlinking the file.
      RETURN_IF_FAIL(
          Require(stats_sz >= sizeof(uint64_t), "tlcs stats header truncated"));
      uint64_t stats_magic = 0;
      DeserializeU64(reinterpret_cast<const char*>(stats_span.data()),
                     &stats_magic);
      RETURN_IF_FAIL(Require(stats_magic == kTlcsStatsMagicV9,
                             "tlcs unsupported or corrupt stats magic"));
      stats_bytes.assign(reinterpret_cast<const char*>(stats_span.data()),
                         stats_span.size());
      f->serialized_column_stats_ =
          MakeChargedStatsBlob(std::move(stats_bytes));
      f->has_serialized_column_stats_ = true;
      f->column_stats_loaded_.store(true, std::memory_order_release);
    }
  } else if (stats_codec == TlcsStatsCodec::kZstd) {
    // DecompressZstdFrame rejects orig_len > kMaxSerializedStatsBytes before
    // allocating and verifies the exact content size and payload CRC32C.
    // Validate eagerly so OpenInternal fails closed on corrupt/v8 stats, then
    // retain only the compact compressed frame until SerializedColumnStats() is
    // actually requested.
    std::vector<uint8_t> inflated;
    uint8_t tag = 0, subtag = 0;
    RETURN_IF_FAIL(Require(
        stats_sz > 0 &&
            tlcs_compression::DecompressZstdFrame(stats_span, &tag, &subtag,
                                                  &inflated,
                                                  kMaxSerializedStatsBytes) &&
            tag == kStatsZstdInnerTag && subtag == kStatsZstdInnerSubtag &&
            !inflated.empty(),
        "tlcs corrupt zstd stats"));
    RETURN_IF_FAIL(Require(inflated.size() >= sizeof(uint64_t),
                           "tlcs stats header truncated"));
    uint64_t stats_magic = 0;
    DeserializeU64(reinterpret_cast<const char*>(inflated.data()),
                   &stats_magic);
    RETURN_IF_FAIL(Require(stats_magic == kTlcsStatsMagicV9,
                           "tlcs unsupported or corrupt stats magic"));
    stats_bytes.assign(reinterpret_cast<const char*>(stats_span.data()),
                       stats_span.size());
    f->compressed_column_stats_ = MakeChargedStatsBlob(std::move(stats_bytes));
    f->has_serialized_column_stats_ = true;
  } else {
    return Corrupt("tlcs unknown stats codec");
  }

  f->col_synopses_.resize(f->column_count_);
  for (auto& s : f->col_synopses_) {
    uint8_t hn = 0, mono = 0, uniq = 0, id1n = 0;
    RETURN_IF_FAIL(Require(
        ReadAll(dir, &pos, &hn, &mono, &uniq, &id1n, &s.min_int, &s.max_int),
        "tlcs truncated synopses"));
    s = {.has_null = hn != 0,
         .is_monotonic = mono != 0,
         .is_unique_nonnull = uniq != 0,
         .is_identity_1_to_n = id1n != 0,
         .min_int = s.min_int,
         .max_int = s.max_int};
  }
  f->has_col_synopses_ = true;
  RETURN_IF_FAIL(Helper::ParseDirAuxSections(dir, &pos, f.get(), ph.dir_off));
  RETURN_IF_FAIL(Require(pos == dir.size(), "tlcs directory trailing bytes"));
  RETURN_IF_FAIL(
      Helper::InitEagerDir(f.get(), Budget::Global().AlwaysSpillEnabled()));
  Helper::InitReclaimAndMmap(f, expected_schema);
  return f;
}

bool TlcsFile::HasAuxSection(uint32_t tag) const noexcept {
  return std::ranges::binary_search(aux_sections_, tag, {},
                                    &AuxSectionMeta::tag);
}

std::optional<uint64_t> TlcsFile::AuxSectionSize(uint32_t tag) const noexcept {
  const auto it =
      std::ranges::lower_bound(aux_sections_, tag, {}, &AuxSectionMeta::tag);
  if (it == aux_sections_.end() || it->tag != tag) {
    return std::nullopt;
  }
  return it->length;
}

StatusOr<std::shared_ptr<const ParachuteIndex>> TlcsFile::GetOrDecodeParachute()
    const {
  {
    std::unique_lock<std::mutex> lk(parachute_mu_);
    parachute_cv_.wait(lk, [&] {
      return cached_parachute_ != nullptr || !parachute_loading_;
    });
    if (cached_parachute_ != nullptr) {
      TouchCacheRecency();
      return cached_parachute_;
    }
    parachute_loading_ = true;
  }
  const UnwindGuard finish_load([&] {
    {
      std::scoped_lock lk(parachute_mu_);
      parachute_loading_ = false;
    }
    parachute_cv_.notify_all();
  });
  const std::optional<uint64_t> aux_size = AuxSectionSize(kAuxTagParachute);
  if (!aux_size.has_value() || *aux_size == 0) {
    return std::shared_ptr<const ParachuteIndex>{};
  }
  if (*aux_size > kMaxParachutePayloadBytes) {
    return Corrupt("parachute payload exceeds maximum size");
  }
  constexpr size_t kParachuteHeaderBytes = 16;
  constexpr size_t kParachuteEntryWireBytes = 56;
  const auto raw_bytes = static_cast<size_t>(*aux_size);
  if (raw_bytes < kParachuteHeaderBytes) {
    return Corrupt("parachute truncated header");
  }
  struct CachedParachuteHolder {
    ParachuteIndex index;
    ProcessMemoryCharge charge{MemoryPoolKind::kColumnar};
  };
  const size_t max_entries = std::min<size_t>(
      kMaxParachuteEntries,
      (raw_bytes - kParachuteHeaderBytes) / kParachuteEntryWireBytes);
  const size_t decoded_est = sizeof(CachedParachuteHolder) +
                             max_entries * sizeof(ParachuteEntry) +
                             (raw_bytes - kParachuteHeaderBytes);
  ProcessMemoryCharge raw_charge(MemoryPoolKind::kColumnar);
  ProcessMemoryCharge decoded_charge(MemoryPoolKind::kColumnar);
  if (!raw_charge.TryAdd(raw_bytes) || !decoded_charge.TryAdd(decoded_est)) {
    return Status::kMemoryLimitExceeded;
  }
  auto bytes_or = ReadAuxSection(kAuxTagParachute);
  if (!bytes_or.HasValue()) {
    return bytes_or.GetStatus();
  }
  if (!bytes_or.Value().has_value() || bytes_or.Value()->empty()) {
    return std::shared_ptr<const ParachuteIndex>{};
  }
  auto idx_or =
      DecodeParachuteIndex(*bytes_or.Value(), block_count_, total_rows_);
  bytes_or.Value().reset();
  raw_charge.ReleaseAll();
  if (!idx_or.HasValue()) {
    return idx_or.GetStatus();
  }
  ParachuteIndex decoded = idx_or.MoveValue();
  size_t actual_bytes = sizeof(CachedParachuteHolder);
  for (const ParachuteEntry& e : decoded.entries) {
    actual_bytes += sizeof(ParachuteEntry);
    actual_bytes += e.block_min.size() * sizeof(int64_t);
    actual_bytes += e.block_max.size() * sizeof(int64_t);
    actual_bytes += e.block_flags.size();
    actual_bytes += e.block_bloom64.size() * sizeof(uint64_t);
    actual_bytes += e.row_codes.size();
  }
  if (actual_bytes < decoded_charge.Bytes()) {
    decoded_charge.Release(decoded_charge.Bytes() - actual_bytes);
  } else if (actual_bytes > decoded_charge.Bytes()) {
    if (!decoded_charge.TryAdd(actual_bytes - decoded_charge.Bytes())) {
      return Status::kMemoryLimitExceeded;
    }
  }
  const size_t charged = decoded_charge.Bytes();
  std::shared_ptr<CachedParachuteHolder> holder;
  try {
    holder = std::make_shared<CachedParachuteHolder>();
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  }
  holder->index = std::move(decoded);
  holder->charge = std::move(decoded_charge);
  std::shared_ptr<const ParachuteIndex> sp(holder, &holder->index);
  {
    std::scoped_lock lk(parachute_mu_);
    if (cached_parachute_ != nullptr) {
      TouchCacheRecency();
      return cached_parachute_;
    }
    cached_parachute_ = sp;
    cached_parachute_bytes_ = charged;
    AddReclaimableBytes(charged);
    TouchCacheRecency();
  }
  return sp;
}

StatusOr<std::optional<std::vector<uint8_t>>> TlcsFile::ReadAuxSection(
    uint32_t tag) const {
  const auto it =
      std::ranges::lower_bound(aux_sections_, tag, {}, &AuxSectionMeta::tag);
  if (it == aux_sections_.end() || it->tag != tag) {
    return std::optional<std::vector<uint8_t>>(std::nullopt);
  }
  if (it->length == 0) {
    return std::optional<std::vector<uint8_t>>(std::vector<uint8_t>{});
  }
  if (it->length > kMaxAuxSectionBytes) {
    return Corrupt("tlcs aux section exceeds maximum size");
  }
  if (!InWindow(it->offset, it->length, file_size_)) {
    return Corrupt("tlcs aux section out of file bounds");
  }
  std::vector<uint8_t> out;
  try {
    out.resize(static_cast<size_t>(it->length));
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  }
  std::shared_ptr<const platform::MemoryMap> pin;
  if (const platform::MemoryMap* mp = ResolveMmap(nullptr, &pin);
      mp != nullptr && mp->IsValid() && mp->Data() != nullptr &&
      InWindow(it->offset, it->length, mp->Size())) {
    std::memcpy(out.data(), mp->Data() + it->offset, out.size());
  } else {
    RETURN_IF_FAIL(PreadAllFd(fd_, out.data(), out.size(), it->offset));
  }
  if (Crc32C(out.data(), out.size()) != it->crc32c) {
    return Corrupt("tlcs aux section crc mismatch");
  }
  return std::optional<std::vector<uint8_t>>(std::move(out));
}

PendingTlcsCommit::PendingTlcsCommit(PendingTlcsCommit&& o) noexcept {
  *this = std::move(o);
}

PendingTlcsCommit& PendingTlcsCommit::operator=(
    PendingTlcsCommit&& o) noexcept {
  if (this != &o) {
    Abort();
    fd = std::exchange(o.fd, -1);
    temp_path = std::exchange(o.temp_path, std::string{});
    schema = std::move(o.schema);
    layout_generation = o.layout_generation;
    first_pid = o.first_pid;
    total_rows = o.total_rows;
    block_count = o.block_count;
    max_chain_lsn = o.max_chain_lsn;
    directory_offset = o.directory_offset;
    old_pids = std::move(o.old_pids);
    block_row_counts = std::move(o.block_row_counts);
    dir_groups = std::move(o.dir_groups);
    dicts = std::move(o.dicts);
    dict_kinds = std::move(o.dict_kinds);
    stats_codec = o.stats_codec;
    serialized_column_stats = std::move(o.serialized_column_stats);
    col_synopses = std::move(o.col_synopses);
  }
  return *this;
}

PendingTlcsCommit::~PendingTlcsCommit() { Abort(); }

void PendingTlcsCommit::Abort() noexcept {
  if (fd >= 0) {
    platform::ReleaseFile(fd);
    fd = -1;
  }
  if (!temp_path.empty()) {
    std::error_code ec;
    std::filesystem::remove(temp_path, ec);
    temp_path.clear();
  }
}

namespace {
struct WriteAccum {
  PendingTlcsCommit& pc;
  BufferedSeqWriter& w;
  ParachuteCollector* parachute{nullptr};
  WriteOpts wopt;
  StreamingStatsCollector stats;
  std::vector<WriterColState> states;
  std::vector<WriterColBuf> cols;
  std::string grp_body;
  std::vector<page_id_t> grp_pids;
  std::vector<uint8_t> s1, s2;
  uint32_t cur_rows{0};

  WriteAccum(PendingTlcsCommit& p, BufferedSeqWriter& wr,
             ParachuteCollector* para = nullptr)
      : pc(p),
        w(wr),
        parachute(para),
        wopt{.disable_comp = DisableCompressionFromEnv(),
             .disable_pax = DisablePaxNativeFromEnv(),
             .zstd_level = ParseTlcsZstdLevel(
                 ::tinylamb::platform::GetEnv("TINYLAMB_TLCS_ZSTD_LEVEL")),
             .forced = ParseForcedTlcsScheme(),
             .raw_force_scheme =
                 ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_SCHEME")},
        stats(p.schema),
        states(p.schema.ColumnCount()),
        cols(p.schema.ColumnCount()) {
    for (slot_t c = 0; c < pc.schema.ColumnCount(); ++c) {
      states[c].type = pc.schema.GetColumn(c).Type();
      states[c].is_unsigned = pc.schema.GetColumn(c).IsUnsigned();
      states[c].decimal = ClassifyLSTableDecimal(pc.schema.GetColumn(c));
      states[c].dict.Init(states[c].type, states[c].is_unsigned);
      states[c].synopsis.Init(states[c].type, states[c].is_unsigned);
      cols[c].Reset(states[c].type, states[c].is_unsigned);
    }
  }

  Status CommitBlockMeta(uint32_t rows, bool any_null,
                         std::span<const Meta> metas) {
    AppendAll(grp_body, rows, static_cast<uint8_t>(any_null ? 1 : 0));
    for (const auto& m : metas) {
      SerializeMeta(grp_body, m);
    }
    grp_pids.push_back(0);
    pc.block_row_counts.push_back(rows);
    pc.total_rows += rows;
    ++pc.block_count;
    if (grp_pids.size() >= TlcsFile::kDirGroupSize) {
      return FlushDirGroup(w, grp_pids, grp_body, &pc.dir_groups);
    }
    return Status::kSuccess;
  }

  Status Flush(bool force = false) {
    if (cur_rows == 0 || (!force && cur_rows < RowPage::kMaxColumnarRows)) {
      return Status::kSuccess;
    }
    const slot_t cc = pc.schema.ColumnCount();
    const bool collect_parachute = parachute != nullptr && !parachute->Empty();
    if (collect_parachute) {
      parachute->BeginBlock(cur_rows);
    }
    std::vector<Meta> metas(cc);
    bool any_null = false;
    for (slot_t c = 0; c < cc; ++c) {
      if (collect_parachute && parachute->NeedsChildColumn(c)) {
        parachute->ObserveBlockColumn(c, cols[c].ints, cols[c].nulls, cur_rows);
      }
      RETURN_IF_FAIL(EncodeAndWriteColumn(w, cols[c], cur_rows, states[c], wopt,
                                          s1, s2, &metas[c]));
      any_null = any_null || cols[c].has_null;
      cols[c].Reset(states[c].type, states[c].is_unsigned);
    }
    if (collect_parachute) {
      parachute->EndBlock();
    }
    const uint32_t rows = cur_rows;
    cur_rows = 0;
    return CommitBlockMeta(rows, any_null, metas);
  }

  Status AddRow(const Row& row) {
    const slot_t cc = pc.schema.ColumnCount();
    if (row.Count() != cc) {
      return BadArg("tlcs row column count mismatch");
    }
    stats.BeginRow();
    for (slot_t c = 0; c < cc; ++c) {
      const Value& v = row[c];
      if (IsTimestampType(states[c].type)) {
        RETURN_IF_FAIL(
            cols[c].AddTimestampCell(cur_rows, v, &states[c], &stats, c));
        continue;
      }
      if (states[c].type == ValueType::kNumeric) {
        RETURN_IF_FAIL(
            cols[c].AddNumericCell(cur_rows, v, &states[c], &stats, c));
        continue;
      }
      const int64_t iv = v.type == ValueType::kDouble
                             ? std::bit_cast<int64_t>(v.value.double_value)
                             : v.value.int_value;
      RETURN_IF_FAIL(cols[c].AddCell(
          cur_rows, v.type == ValueType::kNull, iv,
          IsByteStringType(states[c].type) && v.type != ValueType::kNull
              ? std::string_view(v.value.varchar_value)
              : std::string_view{},
          &states[c], &stats, c, v.IsJson()));
    }
    stats.EndRow();
    ++cur_rows;
    return Flush();
  }
};

Status ValidateImportBlock(const Schema& schema, const ImportBlock& ib) {
  if (ib.rows == 0 || ib.rows > RowPage::kMaxColumnarRows ||
      ib.columns.size() != schema.ColumnCount()) {
    return BadArg("tlcs invalid import block");
  }
  for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
    const auto& ic = ib.columns[c];
    if (IsByteStringType(schema.GetColumn(c).Type())) {
      if (ic.ends.size() != ib.rows || ic.ends.back() != ic.bytes.size()) {
        return BadArg("tlcs invalid import varchar ends");
      }
      uint32_t prev = 0;
      for (uint32_t end : ic.ends) {
        if (end < prev || end - prev > std::numeric_limits<bin_size_t>::max()) {
          return BadArg("tlcs invalid import varchar span");
        }
        prev = end;
      }
    } else if (ic.words.size() != ib.rows) {
      return BadArg("tlcs invalid import word count");
    } else if (schema.GetColumn(c).Type() == ValueType::kTime) {
      for (uint32_t r = 0; r < ib.rows; ++r) {
        if (!IsValidTimeNanos(ic.words[r])) {
          return BadArg("tlcs import TIME value out of range");
        }
      }
    }
  }
  return Status::kSuccess;
}

struct StagedImportBlock {
  uint32_t rows{0};
  size_t raw_bytes{0};
  std::vector<WriterColBuf> cols;
};

struct EncodedImportCol {
  Meta meta;
  bool dict_encoded{false};
  bool prefer_rle{false};
  bool force_pax{false};
  bool use_raw_vbytes{false};
  PaxColumnSchemeHint hint_after{};
  std::vector<uint8_t> data;
  std::vector<uint8_t> aux;
};

struct EncodedImportBlock {
  std::vector<EncodedImportCol> cols;
};

constexpr bool PaxHintChanged(const PaxColumnSchemeHint& before,
                              const PaxColumnSchemeHint& after) noexcept {
  return before.valid != after.valid || before.scheme != after.scheme ||
         before.blocks_since_probe != after.blocks_since_probe;
}

constexpr size_t kMinImportParallelWindowBytes = size_t{256} << 10;
constexpr size_t kMaxImportParallelWindowBytes = size_t{768} << 20;

size_t ComputeImportParallelHeadroomBytes() noexcept {
  const auto& budget = Budget::Global();
  if (budget.AlwaysSpillEnabled()) {
    return 0;
  }
  const size_t headroom = budget.ReserveHeadroom(MemoryPoolKind::kColumnar);
  return std::min(headroom / 2, kMaxImportParallelWindowBytes);
}

size_t EstimateImportEncodedBytes(size_t raw_bytes, slot_t cc,
                                  const WriteOpts& opts) noexcept {
  const bool forced_any =
      opts.forced.has_value() ||
      (!opts.disable_comp && !opts.disable_pax &&
       opts.raw_force_scheme != nullptr && opts.raw_force_scheme[0] != '\0');
  return forced_any ? SatAdd(SatMul(raw_bytes, size_t{2}),
                             SatMul(size_t{cc}, size_t{4096}))
                    : SatAdd(raw_bytes, SatMul(size_t{cc}, size_t{256}));
}

void StageImportBlock(const Schema& schema, ImportBlock&& ib,
                      StagedImportBlock* out) {
  const slot_t cc = schema.ColumnCount();
  const uint32_t n = ib.rows;
  out->rows = n;
  out->raw_bytes = 0;
  out->cols.resize(cc);
  for (slot_t c = 0; c < cc; ++c) {
    const ValueType vt = schema.GetColumn(c).Type();
    WriterColBuf& col = out->cols[c];
    col.Reset(vt, /*u=*/false);
    col.has_nonnull = true;
    ImportColumn& ic = ib.columns[c];
    if (IsIntLikeType(vt)) {
      col.ints = std::move(ic.words);
      for (uint32_t r = 0; r < n; ++r) {
        const int64_t iv = col.ints[r];
        col.min_int = std::min(col.min_int, iv);
        col.max_int = std::max(col.max_int, iv);
      }
      col.has_min_max = true;
      out->raw_bytes =
          SatAdd(out->raw_bytes, SatMul(col.ints.size(), sizeof(int64_t)));
    } else if (vt == ValueType::kDouble) {
      col.ints = std::move(ic.words);
      for (uint32_t r = 0; r < n; ++r) {
        const auto dv = std::bit_cast<double>(col.ints[r]);
        if (std::isnan(dv)) {
          col.has_nan = true;
        } else {
          col.min_double = std::min(col.min_double, dv);
          col.max_double = std::max(col.max_double, dv);
          col.has_double_min_max = true;
        }
      }
      out->raw_bytes =
          SatAdd(out->raw_bytes, SatMul(col.ints.size(), sizeof(int64_t)));
    } else {
      col.vbytes = std::move(ic.bytes);
      col.vends = std::move(ic.ends);
      uint32_t prev = 0;
      for (uint32_t r = 0; r < n; ++r) {
        const uint32_t end = col.vends[r];
        if (end - prev != 1U) {
          col.all_single_byte = false;
          break;
        }
        prev = end;
      }
      out->raw_bytes = SatAdd(
          out->raw_bytes, SatAdd(col.vbytes.size(),
                                 SatMul(col.vends.size(), sizeof(uint32_t))));
    }
  }
}

Row MaterializeImportRow(const Schema& schema, const StagedImportBlock& sb,
                         uint32_t r) {
  const slot_t cc = schema.ColumnCount();
  std::vector<Value> cells;
  cells.reserve(cc);
  for (slot_t c = 0; c < cc; ++c) {
    const WriterColBuf& col = sb.cols[c];
    if (IsIntLikeType(col.type)) {
      Value v(col.ints[r]);
      v.type = col.type;
      cells.push_back(std::move(v));
    } else if (col.type == ValueType::kDouble) {
      cells.emplace_back(std::bit_cast<double>(col.ints[r]));
    } else {
      const uint32_t b0 = r > 0 ? col.vends[r - 1] : 0U;
      const char* base = col.vbytes.empty()
                             ? ""
                             : reinterpret_cast<const char*>(col.vbytes.data());
      Value v(std::string(base + b0, col.vends[r] - b0));
      if (const uint8_t coll = schema.GetColumn(c).GetCollation(); coll != 0) {
        v.SetCollation(coll);
      }
      cells.push_back(std::move(v));
    }
  }
  return Row(std::move(cells));
}

void FeedImportColumnStatsAndSynopsis(const StagedImportBlock& sb, slot_t c,
                                      WriteAccum& ctx, bool feed_stats) {
  const WriterColBuf& col = sb.cols[c];
  const uint32_t n = sb.rows;
  if (IsIntLikeType(col.type)) {
    const std::span<const int64_t> vals(col.ints.data(), n);
    if (feed_stats) {
      ctx.stats.AddIntBlock(c, vals, /*nulls=*/nullptr, /*is_unsigned=*/false);
    }
    StreamingColSynopsis& syn = ctx.states[c].synopsis;
    for (uint32_t r = 0; r < n; ++r) {
      syn.AddInt(vals[r]);
    }
    return;
  }
  if (!feed_stats) {
    return;
  }
  if (col.type == ValueType::kDouble) {
    constexpr uint32_t kChunk = 1024U;
    std::array<double, kChunk> buf{};
    for (uint32_t off = 0; off < n; off += kChunk) {
      const uint32_t cnt = std::min(kChunk, n - off);
      std::memcpy(buf.data(), col.ints.data() + off,
                  static_cast<size_t>(cnt) * sizeof(double));
      ctx.stats.AddDoubleBlock(c, std::span<const double>(buf.data(), cnt),
                               /*nulls=*/nullptr);
    }
    return;
  }
  const char* base = col.vbytes.empty()
                         ? ""
                         : reinterpret_cast<const char*>(col.vbytes.data());
  ctx.stats.AddVarCharBlock(c, base,
                            std::span<const uint32_t>(col.vends.data(), n),
                            /*nulls=*/nullptr, /*is_json=*/false);
}

void FeedImportRowSampleRange(std::span<const StagedImportBlock> blocks,
                              WriteAccum& ctx) {
  std::vector<StreamingStatsCollector::SamplePick> picks;
  for (const StagedImportBlock& sb : blocks) {
    picks.clear();
    ctx.stats.AdvanceRowSample(sb.rows, &picks);
    for (const auto& pick : picks) {
      ctx.stats.StoreRowSample(
          pick.slot, pick.phys_ord,
          MaterializeImportRow(ctx.pc.schema, sb,
                               static_cast<uint32_t>(pick.row_offset)));
    }
  }
}

Status FeedImportAutoExtendedRange(std::span<const StagedImportBlock> blocks,
                                   WriteAccum& ctx,
                                   const std::atomic<bool>* cancel) {
  for (const StagedImportBlock& sb : blocks) {
    for (uint32_t r = 0; r < sb.rows; ++r) {
      if ((r & 255U) == 0) {
        if (cancel != nullptr && cancel->load(std::memory_order_relaxed)) {
          return Status::kSuccess;
        }
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      ctx.stats.AddAutoExtendedRow(MaterializeImportRow(ctx.pc.schema, sb, r));
    }
  }
  return Status::kSuccess;
}

Status FeedImportStatsAndSynopsis(const StagedImportBlock& sb,
                                  WriteAccum& ctx) {
  ctx.stats.RefreshBudget();
  const bool feed_stats = !ctx.stats.BudgetExceeded();
  const slot_t cc = ctx.pc.schema.ColumnCount();
  for (slot_t c = 0; c < cc; ++c) {
    FeedImportColumnStatsAndSynopsis(sb, c, ctx, feed_stats);
  }
  const std::span<const StagedImportBlock> one(&sb, 1U);
  FeedImportRowSampleRange(one, ctx);
  if (feed_stats && ctx.stats.HasAutoExtendedStats()) {
    RETURN_IF_FAIL(FeedImportAutoExtendedRange(one, ctx, nullptr));
  }
  ctx.stats.RefreshBudget();
  return Status::kSuccess;
}

Status FlushStagedBlockSerial(StagedImportBlock& sb, WriteAccum& ctx) {
  try {
    RETURN_IF_FAIL(FeedImportStatsAndSynopsis(sb, ctx));
    ctx.cols.swap(sb.cols);
    ctx.cur_rows = sb.rows;
    sb = StagedImportBlock{};
    return ctx.Flush(true);
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  }
}

Status EncodeAndWriteImportSubWave(std::vector<StagedImportBlock>& staged,
                                   size_t sub, size_t sub_len, size_t workers,
                                   WriteAccum& ctx,
                                   ProcessMemoryCharge* raw_charge,
                                   size_t* wave_max_block_bytes) {
  const slot_t cc = ctx.pc.schema.ColumnCount();
  std::vector<EncodedImportBlock> encoded;
  std::vector<PaxColumnSchemeHint> hint_snapshot;
  std::vector<Status> dict_err;
  std::vector<Meta> metas;
  const size_t dict_team = std::min(workers, size_t{cc});
  try {
    encoded.resize(sub_len);
    for (EncodedImportBlock& eb : encoded) {
      eb.cols.resize(cc);
    }
    hint_snapshot.resize(cc);
    dict_err.resize(dict_team, Status::kSuccess);
    metas.resize(cc);
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  }

  // Phase 1: dictionary encoding runs concurrently across distinct columns;
  // each column visits blocks `0..sub_len-1` in strict physical order so
  // `ctx.states[c].dict` matches serial ingestion identically.
  if (dict_team > 0) {
    std::atomic<size_t> next_c{0};
    std::atomic<bool> dict_cancel{false};
    const Status dict_par_st = RunParallelTasks(dict_team, [&](size_t wid) {
      std::vector<uint8_t> dict_scratch;
      while (!dict_cancel.load(std::memory_order_relaxed)) {
        const size_t c_idx = next_c.fetch_add(1, std::memory_order_relaxed);
        if (c_idx >= cc) {
          break;
        }
        if (Status st = Transaction::CheckThreadStatementTimeout(); !st.ok()) {
          dict_err[wid] = std::move(st);
          dict_cancel.store(true, std::memory_order_relaxed);
          break;
        }
        const auto c = static_cast<slot_t>(c_idx);
        try {
          for (size_t k = 0; k < sub_len; ++k) {
            if (dict_cancel.load(std::memory_order_relaxed)) {
              break;
            }
            const StagedImportBlock& sb = staged[sub + k];
            EncodedImportCol& ec = encoded[k].cols[c];
            InitColumnMeta(sb.cols[c], ctx.states[c].decimal, &ec.meta);
            if (TryEncodeColumnWithDict(sb.cols[c], sb.rows, ctx.wopt,
                                        ctx.states[c], dict_scratch, &ec.meta,
                                        &ec.prefer_rle, &ec.force_pax)) {
              ec.dict_encoded = true;
              ec.meta.encoding = Enc::kNarrowDict;
              if (!(ec.meta.is_const_code && !ctx.wopt.disable_comp)) {
                ec.data.swap(dict_scratch);
              }
            }
          }
          hint_snapshot[c] = ctx.states[c].pax_hint;
        } catch (const std::bad_alloc&) {
          dict_err[wid] = Status::kMemoryLimitExceeded;
          dict_cancel.store(true, std::memory_order_relaxed);
          break;
        }
      }
    });
    for (const Status& st : dict_err) {
      RETURN_IF_FAIL(st);
    }
    RETURN_IF_FAIL(dict_par_st);
  }

  ctx.stats.RefreshBudget();
  const bool feed_stats = !ctx.stats.BudgetExceeded();
  const bool feed_auto_ext = feed_stats && ctx.stats.HasAutoExtendedStats();

  struct EncodePair {
    size_t k{0};
    slot_t c{0};
  };
  std::vector<slot_t> col_order;
  std::vector<uint64_t> col_weight;
  std::vector<EncodePair> encode_pairs;
  std::vector<Status> task_err;
  try {
    col_order.resize(cc);
    std::iota(col_order.begin(), col_order.end(), slot_t{0});
    col_weight.assign(cc, 0ULL);
    for (slot_t c = 0; c < cc; ++c) {
      const ValueType vt = ctx.pc.schema.GetColumn(c).Type();
      if (vt == ValueType::kVarChar) {
        uint64_t bytes = 1ULL;
        for (size_t k = 0; k < sub_len; ++k) {
          bytes += staged[sub + k].cols[c].vbytes.size();
        }
        col_weight[c] = (uint64_t{2} << 48U) + bytes;
      } else if (vt == ValueType::kInt64) {
        col_weight[c] = uint64_t{1} << 48U;
      }
    }
    // Dispatch heaviest columns first (LPT) so variable-width VARCHAR stats do
    // not sit at the tail behind lighter columns and non-dict encodes.
    std::ranges::stable_sort(col_order, [&](slot_t a, slot_t b) {
      return col_weight[a] > col_weight[b];
    });
    encode_pairs.reserve(SatMul(sub_len, size_t{cc}));
    for (size_t k = 0; k < sub_len; ++k) {
      for (slot_t c = 0; c < cc; ++c) {
        if (!encoded[k].cols[c].dict_encoded) {
          encode_pairs.push_back(EncodePair{.k = k, .c = c});
        }
      }
    }
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  }

  const size_t col_task_end = cc;
  const size_t ext_task_idx = col_task_end;
  const size_t sample_task_idx = ext_task_idx + (feed_auto_ext ? 1U : 0U);
  const size_t enc_task_base = sample_task_idx + 1U;
  const size_t total_tasks = enc_task_base + encode_pairs.size();
  const size_t enc_team = std::min(workers, total_tasks);
  try {
    task_err.resize(enc_team, Status::kSuccess);
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  }
  const std::span<const StagedImportBlock> sub_blocks(staged.data() + sub,
                                                      sub_len);
  std::atomic<size_t> next_task{0};
  std::atomic<bool> cancel{false};
  const Status par_st = RunParallelTasks(enc_team, [&](size_t worker_id) {
    std::vector<uint8_t> s1;
    std::vector<uint8_t> s2;
    while (!cancel.load(std::memory_order_relaxed)) {
      const size_t tid = next_task.fetch_add(1, std::memory_order_relaxed);
      if (tid >= total_tasks) {
        break;
      }
      if (Status st = Transaction::CheckThreadStatementTimeout(); !st.ok()) {
        task_err[worker_id] = std::move(st);
        cancel.store(true, std::memory_order_relaxed);
        break;
      }
      try {
        if (tid < col_task_end) {
          const slot_t c = col_order[tid];
          for (size_t k = 0; k < sub_len; ++k) {
            if (cancel.load(std::memory_order_relaxed)) {
              return;
            }
            if (k > 0) {
              if (Status st = Transaction::CheckThreadStatementTimeout();
                  !st.ok()) {
                task_err[worker_id] = std::move(st);
                cancel.store(true, std::memory_order_relaxed);
                return;
              }
            }
            FeedImportColumnStatsAndSynopsis(staged[sub + k], c, ctx,
                                             feed_stats);
          }
          continue;
        }
        if (feed_auto_ext && tid == ext_task_idx) {
          if (Status st = FeedImportAutoExtendedRange(sub_blocks, ctx, &cancel);
              !st.ok()) {
            task_err[worker_id] = std::move(st);
            cancel.store(true, std::memory_order_relaxed);
            return;
          }
          continue;
        }
        if (tid == sample_task_idx) {
          FeedImportRowSampleRange(sub_blocks, ctx);
          continue;
        }
        const EncodePair pair = encode_pairs[tid - enc_task_base];
        const StagedImportBlock& sb = staged[sub + pair.k];
        EncodedImportCol& ec = encoded[pair.k].cols[pair.c];
        const WriterColBuf& col = sb.cols[pair.c];
        PaxColumnSchemeHint local_hint = hint_snapshot[pair.c];
        auto emit = [&](Enc enc, const void* dp, uint64_t ds,
                        const void* ap = nullptr, uint64_t as = 0) -> Status {
          ec.meta.encoding = enc;
          if (ds > 0) {
            if (enc == Enc::kVarChar && dp == col.vbytes.data()) {
              ec.use_raw_vbytes = true;
            } else {
              const auto* p = static_cast<const uint8_t*>(dp);
              ec.data.assign(p, p + static_cast<size_t>(ds));
            }
          }
          if (as > 0) {
            const auto* p = static_cast<const uint8_t*>(ap);
            ec.aux.assign(p, p + static_cast<size_t>(as));
          }
          return Status::kSuccess;
        };
        if (Status st =
                EncodeColumnNonDict(col, sb.rows, ctx.states[pair.c].decimal,
                                    ctx.wopt, ec.prefer_rle, ec.force_pax,
                                    &local_hint, s1, s2, &ec.meta, emit);
            !st.ok()) {
          task_err[worker_id] = std::move(st);
          cancel.store(true, std::memory_order_relaxed);
          break;
        }
        ec.hint_after = local_hint;
      } catch (const std::bad_alloc&) {
        task_err[worker_id] = Status::kMemoryLimitExceeded;
        cancel.store(true, std::memory_order_relaxed);
        break;
      }
    }
  });
  for (const Status& st : task_err) {
    RETURN_IF_FAIL(st);
  }
  RETURN_IF_FAIL(par_st);
  ctx.stats.RefreshBudget();

  const bool collect_parachute =
      ctx.parachute != nullptr && !ctx.parachute->Empty();
  try {
    for (size_t k = 0; k < sub_len; ++k) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      StagedImportBlock& sb = staged[sub + k];
      const uint32_t n = sb.rows;
      if (collect_parachute) {
        ctx.parachute->BeginBlock(n);
      }
      size_t actual_enc = 0;
      for (slot_t c = 0; c < cc; ++c) {
        const WriterColBuf& col = sb.cols[c];
        if (collect_parachute && ctx.parachute->NeedsChildColumn(c)) {
          ctx.parachute->ObserveBlockColumn(c, col.ints, col.nulls, n);
        }
        EncodedImportCol& ec = encoded[k].cols[c];
        metas[c] = ec.meta;
        const void* dp = ec.use_raw_vbytes
                             ? static_cast<const void*>(col.vbytes.data())
                             : static_cast<const void*>(ec.data.data());
        const uint64_t ds =
            ec.use_raw_vbytes ? col.vbytes.size() : ec.data.size();
        const void* ap = ec.aux.empty() ? nullptr : ec.aux.data();
        RETURN_IF_FAIL(WriteColumnData(ctx.w, &metas[c], ec.meta.encoding, dp,
                                       ds, ap, ec.aux.size()));
        actual_enc = SatAdd(actual_enc, SatAdd(ec.data.size(), ec.aux.size()));
        if (!ec.dict_encoded &&
            PaxHintChanged(hint_snapshot[c], ec.hint_after)) {
          ctx.states[c].pax_hint = ec.hint_after;
        }
      }
      if (collect_parachute) {
        ctx.parachute->EndBlock();
      }
      RETURN_IF_FAIL(ctx.CommitBlockMeta(n, /*any_null=*/false, metas));
      const size_t sb_raw = sb.raw_bytes;
      *wave_max_block_bytes =
          std::max(*wave_max_block_bytes, SatAdd(sb_raw, actual_enc));
      encoded[k] = EncodedImportBlock{};
      sb = StagedImportBlock{};
      if (raw_charge != nullptr) {
        raw_charge->Release(sb_raw);
      }
    }
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  }
  return Status::kSuccess;
}

Status IngestImportChunks(const TlcsImportSource& chunks, WriteAccum& ctx) {
  if (chunks.blocks > UINT32_MAX) {
    return Status::kTooBigData;
  }
  if (chunks.blocks > 0 && !chunks.read) {
    return BadArg("tlcs import missing block reader");
  }
  const slot_t cc = ctx.pc.schema.ColumnCount();
  for (slot_t c = 0; c < cc; ++c) {
    const auto& col = ctx.pc.schema.GetColumn(c);
    const auto vt = col.Type();
    if ((vt != ValueType::kDate && vt != ValueType::kTime &&
         vt != ValueType::kInt64 && vt != ValueType::kDouble &&
         vt != ValueType::kVarChar) ||
        col.IsUnsigned() || col.IntegerBits() != 64) {
      return BadArg("tlcs import unsupported column schema");
    }
  }
  constexpr size_t kMinEstBlockBytes = size_t{64} << 10;
  constexpr size_t kInitEstBlockBytes = size_t{8} << 20;
  const size_t workers =
      ParallelWorkerCount(std::max<size_t>(size_t{1}, chunks.workers));
  const size_t max_wave = SatMul(workers, size_t{2});
  bool have_obs = false;
  size_t obs_block_bytes = kInitEstBlockBytes;
  for (size_t base = 0; base < chunks.blocks;) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const size_t remaining = chunks.blocks - base;
    const size_t window_budget =
        workers > 1 ? ComputeImportParallelHeadroomBytes() : size_t{0};
    size_t wave_cap = 1;
    // Wave 0 is probed serially: staging a whole parallel wave on the 8 MiB
    // initial guess could overshoot untracked before any block size is known.
    if (have_obs && workers > 1 &&
        window_budget >= kMinImportParallelWindowBytes) {
      wave_cap =
          std::clamp(window_budget / obs_block_bytes, size_t{1}, max_wave);
    }
    wave_cap = std::min(wave_cap, remaining);
    size_t cnt = wave_cap;
    if (chunks.prepare) {
      try {
        ASSIGN_OR_RETURN(size_t, prep, chunks.prepare(base, wave_cap));
        if (prep > wave_cap) {
          return Status::kTooBigData;
        }
        cnt = prep;
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
    }
    if (cnt == 0) {
      break;
    }
    if (workers <= 1 || cnt <= 1) {
      try {
        ImportBlock ib;
        RETURN_IF_FAIL(chunks.read(base, ib));
        RETURN_IF_FAIL(ValidateImportBlock(ctx.pc.schema, ib));
        StagedImportBlock sb;
        StageImportBlock(ctx.pc.schema, std::move(ib), &sb);
        ib = ImportBlock{};
        const size_t block_bytes =
            SatAdd(sb.raw_bytes,
                   EstimateImportEncodedBytes(sb.raw_bytes, cc, ctx.wopt));
        obs_block_bytes = have_obs ? std::max(obs_block_bytes, block_bytes)
                                   : std::max(kMinEstBlockBytes, block_bytes);
        have_obs = true;
        RETURN_IF_FAIL(FlushStagedBlockSerial(sb, ctx));
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
      ++base;
      continue;
    }

    // Declared before `staged` so error unwind frees buffers before releasing
    // their `kColumnar` budget charges.
    ProcessMemoryCharge raw_charge(MemoryPoolKind::kColumnar);
    ProcessMemoryCharge enc_charge(MemoryPoolKind::kColumnar);
    std::vector<StagedImportBlock> staged;
    std::vector<Status> read_err;
    std::vector<Status> val_err;
    enum : uint8_t { kUnread = 0, kStagedUncharged = 1, kStagedCharged = 2 };
    std::vector<uint8_t> stage_state;
    try {
      staged.resize(cnt);
      read_err.resize(cnt, Status::kSuccess);
      val_err.resize(cnt, Status::kSuccess);
      stage_state.resize(cnt, kUnread);
    } catch (const std::bad_alloc&) {
      return Status::kMemoryLimitExceeded;
    }
    // Each block is charged as soon as its real size is known. Once a charge
    // fails, or the staged raw bytes outgrow the window the wave was sized
    // for (blocks wider than any observed so far), workers stop staging
    // ahead: at most one in-flight block per worker is then staged
    // uncharged, and the rest of the prepared wave (forward-only sources
    // cannot re-read it in a later wave) is read and flushed one block at a
    // time below.
    std::mutex charge_mu;
    size_t staged_raw_bytes = 0;
    std::atomic<bool> stop_staging{false};
    const size_t read_team = std::min(workers, cnt);
    std::atomic<size_t> next_j{0};
    std::atomic<bool> read_failed{false};
    const Status read_par_st = RunParallelTasks(read_team, [&](size_t) {
      while (!read_failed.load(std::memory_order_relaxed) &&
             !stop_staging.load(std::memory_order_relaxed)) {
        const size_t j = next_j.fetch_add(1, std::memory_order_relaxed);
        if (j >= cnt) {
          break;
        }
        if (Status st = Transaction::CheckThreadStatementTimeout(); !st.ok()) {
          read_err[j] = std::move(st);
          read_failed.store(true, std::memory_order_relaxed);
          break;
        }
        try {
          ImportBlock ib;
          if (Status st = chunks.read(base + j, ib); !st.ok()) {
            read_err[j] = std::move(st);
            read_failed.store(true, std::memory_order_relaxed);
            break;
          }
          if (Status st = ValidateImportBlock(ctx.pc.schema, ib); !st.ok()) {
            val_err[j] = std::move(st);
            read_failed.store(true, std::memory_order_relaxed);
            break;
          }
          StageImportBlock(ctx.pc.schema, std::move(ib), &staged[j]);
          const size_t raw = staged[j].raw_bytes;
          const std::scoped_lock lk(charge_mu);
          staged_raw_bytes = SatAdd(staged_raw_bytes, raw);
          const bool ok = raw_charge.TryAdd(raw);
          stage_state[j] = ok ? kStagedCharged : kStagedUncharged;
          if (!ok || staged_raw_bytes > window_budget) {
            stop_staging.store(true, std::memory_order_relaxed);
          }
        } catch (const std::bad_alloc&) {
          read_err[j] = Status::kMemoryLimitExceeded;
          read_failed.store(true, std::memory_order_relaxed);
          break;
        }
      }
    });
    for (size_t j = 0; j < cnt; ++j) {
      RETURN_IF_FAIL(read_err[j]);
    }
    for (size_t j = 0; j < cnt; ++j) {
      RETURN_IF_FAIL(val_err[j]);
    }
    RETURN_IF_FAIL(read_par_st);

    // Blocks [0, charged_prefix) are staged and charged and may be encoded in
    // parallel sub-waves; the remainder is handled serially afterwards.
    size_t charged_prefix = 0;
    while (charged_prefix < cnt &&
           stage_state[charged_prefix] == kStagedCharged) {
      ++charged_prefix;
    }
    size_t wave_max_block_bytes = 0;
    for (size_t sub = 0; sub < charged_prefix;) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      const size_t rem_window = ComputeImportParallelHeadroomBytes();
      const size_t cap_rem =
          kMaxImportParallelWindowBytes > raw_charge.Bytes()
              ? kMaxImportParallelWindowBytes - raw_charge.Bytes()
              : size_t{0};
      const size_t enc_budget = std::min(rem_window, cap_rem);
      size_t sub_len = 0;
      if (charged_prefix - sub >= 2 && enc_budget > 0) {
        size_t sub_enc_bytes = 0;
        while (sub + sub_len < charged_prefix) {
          const size_t ec_bytes = EstimateImportEncodedBytes(
              staged[sub + sub_len].raw_bytes, cc, ctx.wopt);
          const size_t next_bytes = SatAdd(sub_enc_bytes, ec_bytes);
          if (next_bytes > enc_budget) {
            break;
          }
          sub_enc_bytes = next_bytes;
          ++sub_len;
        }
        while (sub_len >= 2) {
          size_t attempt_bytes = 0;
          for (size_t k = 0; k < sub_len; ++k) {
            attempt_bytes = SatAdd(
                attempt_bytes, EstimateImportEncodedBytes(
                                   staged[sub + k].raw_bytes, cc, ctx.wopt));
          }
          if (enc_charge.TryAdd(attempt_bytes)) {
            break;
          }
          sub_len /= 2;
        }
      }
      if (sub_len < 2) {
        enc_charge.ReleaseAll();
        const size_t sb_raw = staged[sub].raw_bytes;
        const size_t block_bytes =
            SatAdd(sb_raw, EstimateImportEncodedBytes(sb_raw, cc, ctx.wopt));
        RETURN_IF_FAIL(FlushStagedBlockSerial(staged[sub], ctx));
        raw_charge.Release(sb_raw);
        wave_max_block_bytes = std::max(wave_max_block_bytes, block_bytes);
        ++sub;
        continue;
      }
      RETURN_IF_FAIL(EncodeAndWriteImportSubWave(staged, sub, sub_len, workers,
                                                 ctx, &raw_charge,
                                                 &wave_max_block_bytes));
      enc_charge.ReleaseAll();
      sub += sub_len;
    }
    for (size_t j = charged_prefix; j < cnt; ++j) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      try {
        if (stage_state[j] == kUnread) {
          ImportBlock ib;
          RETURN_IF_FAIL(chunks.read(base + j, ib));
          RETURN_IF_FAIL(ValidateImportBlock(ctx.pc.schema, ib));
          StageImportBlock(ctx.pc.schema, std::move(ib), &staged[j]);
        }
        const size_t sb_raw = staged[j].raw_bytes;
        const size_t block_bytes =
            SatAdd(sb_raw, EstimateImportEncodedBytes(sb_raw, cc, ctx.wopt));
        RETURN_IF_FAIL(FlushStagedBlockSerial(staged[j], ctx));
        if (stage_state[j] == kStagedCharged) {
          raw_charge.Release(sb_raw);
        }
        wave_max_block_bytes = std::max(wave_max_block_bytes, block_bytes);
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
    }
    raw_charge.ReleaseAll();
    obs_block_bytes = have_obs
                          ? std::max(obs_block_bytes, wave_max_block_bytes)
                          : std::max(kMinEstBlockBytes, wave_max_block_bytes);
    have_obs = true;
    base += cnt;
  }
  return Status::kSuccess;
}

Status IngestRowPageChain(Transaction& txn, const Table& table,
                          const TlcsFile* existing_tlcs, WriteAccum& ctx) {
  PageManager* pm = txn.GetPageManager();
  if (pm == nullptr) {
    return BadArg("tlcs export requires attached PageManager");
  }
  std::unordered_set<page_id_t> seen;
  for (page_id_t pid = table.FirstPageId(); pid != 0;) {
    if (!seen.insert(pid).second) {
      return Corrupt("tlcs page chain cycle");
    }
    if (pid != table.FirstPageId()) {
      RETURN_IF_FAIL(
          pm->CheckTableTailPage(txn.ID(), table.FirstPageId(), pid));
      if (pm->TailPageInvisibleToSnapshot(txn, table.FirstPageId(), pid)) {
        break;
      }
    }
    ASSIGN_OR_RETURN(PageRef, page_ref, pm->GetPage(pid, true));
    if (page_ref.IsNull() || page_ref->Type() != PageType::kRowPage) {
      return Corrupt("invalid page type during tlcs compaction");
    }
    ctx.pc.old_pids.push_back(pid);
    ctx.pc.max_chain_lsn = std::max(ctx.pc.max_chain_lsn, page_ref->PageLSN());
    const RowPage& rp = page_ref.GetRowPage();
    const page_id_t next_pid = rp.next_page_id_;
    auto emit_slot = [&](slot_t s,
                         std::optional<std::string_view> phys) -> Status {
      auto ver = txn.ReadVersion({pid, s}, phys, false);
      if (ver.GetStatus() == Status::kDeleted ||
          ver.GetStatus() == Status::kNotExists) {
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(ver.GetStatus());
      const std::string_view raw = ver.Value();
      if (raw.empty()) {
        return Status::kSuccess;
      }
      if (Row::HasOutOfLineRefs(raw)) {
        return StatusError(StatusCode::kNotImplemented,
                           "tlcs does not support out-of-line rows");
      }
      Row r;
      // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
      ASSIGN_OR_RETURN(size_t, u, r.TryDeserialize(raw.data(), ctx.pc.schema));
      if (u != raw.size()) {
        return Corrupt("tlcs row image has trailing bytes");
      }
      return ctx.AddRow(r);
    };
    if (rp.IsColumnarStub()) {
      if (txn.HasPageVersionChains(pid) || !txn.WriteSetEmpty()) {
        return StatusError(
            StatusCode::kConflicts,
            "cannot physically compact stub page with active chains or writes");
      }
      if (existing_tlcs == nullptr) {
        return Corrupt("tlcs encountered columnar stub without backing file");
      }
      page_ref.PageUnlock();
      RETURN_IF_FAIL(existing_tlcs->ForEachBlockRowByPid(
          pid, ctx.pc.schema, [&](slot_t /*slot*/, const Row& row) -> Status {
            return ctx.AddRow(row);
          }));
    } else {
      for (slot_t s = 0, mx = rp.RowMax(); s < mx; ++s) {
        RETURN_IF_FAIL(emit_slot(s, rp.IsSlotOccupied(s)
                                        ? std::optional(rp.GetRow(s))
                                        : std::nullopt));
      }
    }
    pid = next_pid;
  }
  return Status::kSuccess;
}
}  // namespace

StatusOr<PendingTlcsCommit> WriteTlcsTempFile(
    Transaction& txn, const Table& table, const TlcsFile* existing_tlcs,
    const std::string& temp_path,
    const std::function<StatusOr<bool>(Row&)>& import_next,
    const TlcsImportSource* chunks, ParachuteCollector* parachute) {
  if (txn.IsFailed()) {
    return Status::kConflicts;
  }
  const Schema& schema = table.GetSchema();
  const slot_t cc = schema.ColumnCount();
  if (cc == 0 || !schema.HasSupportedColumnCount()) {
    return BadArg("tlcs unsupported column count");
  }
  if (!LSTableStore::SupportsSchema(schema)) {
    return Status::kNotImplemented;
  }
  for (slot_t c = 0; c < cc; ++c) {
    if (!IsTlcsSupportedColumnType(schema.GetColumn(c).Type())) {
      return StatusError(StatusCode::kNotImplemented,
                         "tlcs unsupported column type");
    }
  }
  ASSIGN_OR_RETURN(TableLease, lease, table.AcquireLease(txn.ID()));
  (void)lease;
  txn.SweepCommittedVersionChains();
  const int fd =
      platform::OpenFile(temp_path, {.mode = platform::OpenMode::kReadWrite,
                                     .create = true,
                                     .truncate = true});
  if (fd < 0) {
    return IoErr("tlcs create temp failed: " + temp_path + ": " +
                 platform::StrError(errno));
  }
  PendingTlcsCommit pc;
  pc.fd = fd;
  pc.temp_path = temp_path;
  pc.schema = schema;
  pc.layout_generation = table.LayoutGeneration();
  pc.first_pid = table.FirstPageId();
  const std::string dummy_hdr(kTlcsHeaderBytes, '\0');
  RETURN_IF_FAIL(WriteAllFd(fd, dummy_hdr.data(), dummy_hdr.size()));
  BufferedSeqWriter w(fd, kTlcsHeaderBytes);
  WriteAccum ctx(pc, w, parachute);

  if (chunks != nullptr || import_next) {
    PageManager* pm = txn.GetPageManager();
    if (pm == nullptr) {
      return BadArg("tlcs offline import requires attached PageManager");
    }
    const page_id_t first_pid = table.FirstPageId();
    if (first_pid != 0) {
      ASSIGN_OR_RETURN(PageRef, page_ref, pm->GetPage(first_pid, true));
      if (page_ref.IsNull() || page_ref->Type() != PageType::kRowPage) {
        return Corrupt("invalid page type during tlcs offline import");
      }
      const RowPage& rp = page_ref.GetRowPage();
      if (existing_tlcs != nullptr || rp.IsColumnarStub() || rp.RowMax() != 0 ||
          rp.next_page_id_ != 0 || txn.HasPageVersionChains(first_pid)) {
        return BadArg("offline import needs an empty table");
      }
      pc.old_pids.push_back(first_pid);
      pc.max_chain_lsn = std::max(pc.max_chain_lsn, page_ref->PageLSN());
      page_ref.PageUnlock();
    }
    if (chunks != nullptr) {
      RETURN_IF_FAIL(IngestImportChunks(*chunks, ctx));
    } else {
      for (Row row;;) {
        ASSIGN_OR_RETURN(bool, has, import_next(row));
        if (!has) {
          break;
        }
        RETURN_IF_FAIL(row.CheckSerializable());
        RETURN_IF_FAIL(ctx.AddRow(row));
      }
    }
  } else {
    RETURN_IF_FAIL(IngestRowPageChain(txn, table, existing_tlcs, ctx));
  }

  RETURN_IF_FAIL(ctx.Flush(true));
  RETURN_IF_FAIL(FlushDirGroup(w, ctx.grp_pids, ctx.grp_body, &pc.dir_groups));
  RETURN_IF_FAIL(w.AlignTo8());
  RETURN_IF_FAIL(w.Flush());
  pc.directory_offset = w.Offset();
  pc.dicts.resize(cc);
  pc.dict_kinds.assign(cc, TlcsDictKind::kNone);
  pc.col_synopses.resize(cc);
  for (slot_t c = 0; c < cc; ++c) {
    ctx.states[c].dict.Finalize(&pc.dicts[c], &pc.dict_kinds[c]);
    pc.col_synopses[c] = ctx.states[c].synopsis.Finish(pc.total_rows);
  }
  if (!ctx.stats.BudgetExceeded() && !ctx.stats.HasVectorColumns()) {
    std::string raw_stats = ctx.stats.FinishEncoded();
    // Embedded stats are optional (readers fall back to scanning), so drop an
    // oversized blob rather than write a file that readers must reject.
    if (raw_stats.size() <= TlcsFile::kMaxSerializedStatsBytes) {
      std::vector<uint8_t> framed;
      if (!ctx.wopt.disable_comp &&
          tlcs_compression::TryCompressZstdFrame(
              std::span<const uint8_t>(
                  reinterpret_cast<const uint8_t*>(raw_stats.data()),
                  raw_stats.size()),
              TlcsFile::kStatsZstdInnerTag, TlcsFile::kStatsZstdInnerSubtag,
              ctx.wopt.zstd_level, &framed)) {
        pc.stats_codec = TlcsStatsCodec::kZstd;
        pc.serialized_column_stats.assign(
            reinterpret_cast<const char*>(framed.data()), framed.size());
      } else {
        pc.stats_codec = TlcsStatsCodec::kRaw;
        pc.serialized_column_stats = std::move(raw_stats);
      }
    }
  }
  return pc;
}

Status FinalizeTlcsTempFile(PendingTlcsCommit& pending,
                            const std::vector<page_id_t>& stub_pids,
                            uint64_t final_layout_generation,
                            std::span<const TlcsAuxSectionInput> aux_sections) {
  if (pending.fd < 0) {
    return BadArg("tlcs finalized on invalid fd");
  }
  if (pending.block_count > 0 && stub_pids.size() != pending.block_count) {
    return BadArg("tlcs stub_pids size mismatch");
  }
  if (aux_sections.size() > TlcsFile::kMaxAuxSections) {
    return BadArg("tlcs too many aux sections");
  }
  std::vector<const TlcsAuxSectionInput*> sorted_aux;
  sorted_aux.reserve(aux_sections.size());
  for (const auto& sec : aux_sections) {
    if (sec.tag == 0) {
      return BadArg("tlcs aux section tag must be non-zero");
    }
    if (sec.payload.size() > TlcsFile::kMaxAuxSectionBytes) {
      return StatusError(StatusCode::kTooBigData,
                         "tlcs aux section exceeds maximum size");
    }
    sorted_aux.push_back(&sec);
  }
  std::ranges::sort(sorted_aux, {}, &TlcsAuxSectionInput::tag);
  for (size_t i = 1; i < sorted_aux.size(); ++i) {
    if (sorted_aux[i]->tag == sorted_aux[i - 1]->tag) {
      return BadArg("tlcs duplicate aux section tag");
    }
  }
  std::string pbuf;
  size_t bi = 0;
  for (auto& gm : pending.dir_groups) {
    if (bi + gm.block_count > stub_pids.size()) {
      return BadArg("tlcs stub_pids smaller than dir group blocks");
    }
    EncodeDirGroupPids(
        std::span<const page_id_t>(stub_pids).subspan(bi, gm.block_count), &gm,
        &pbuf);
    RETURN_IF_FAIL(
        PwriteAllFd(pending.fd, pbuf.data(), pbuf.size(), gm.group_offset));
    bi += gm.block_count;
  }
  uint64_t final_dir_off = pending.directory_offset;
  std::vector<TlcsFile::AuxSectionMeta> aux_metas;
  aux_metas.reserve(sorted_aux.size());
  constexpr uint8_t kZeroPad[8] = {};
  for (const TlcsAuxSectionInput* sec : sorted_aux) {
    if (sec->payload.empty()) {
      aux_metas.push_back(
          {.tag = sec->tag, .flags = 0, .offset = 0, .length = 0, .crc32c = 0});
      continue;
    }
    const uint64_t pad = (8U - (final_dir_off & 7U)) & 7U;
    if (pad != 0) {
      if (final_dir_off > std::numeric_limits<uint64_t>::max() - pad) {
        return StatusError(StatusCode::kTooBigData, "tlcs offset overflow");
      }
      RETURN_IF_FAIL(PwriteAllFd(pending.fd, kZeroPad, pad, final_dir_off));
      final_dir_off += pad;
    }
    const uint64_t len = sec->payload.size();
    if (final_dir_off > std::numeric_limits<uint64_t>::max() - len) {
      return StatusError(StatusCode::kTooBigData, "tlcs offset overflow");
    }
    RETURN_IF_FAIL(
        PwriteAllFd(pending.fd, sec->payload.data(), len, final_dir_off));
    aux_metas.push_back({.tag = sec->tag,
                         .flags = 0,
                         .offset = final_dir_off,
                         .length = len,
                         .crc32c = Crc32C(sec->payload.data(), len)});
    final_dir_off += len;
  }
  if (!sorted_aux.empty()) {
    const uint64_t pad = (8U - (final_dir_off & 7U)) & 7U;
    if (pad != 0) {
      if (final_dir_off > std::numeric_limits<uint64_t>::max() - pad) {
        return StatusError(StatusCode::kTooBigData, "tlcs offset overflow");
      }
      RETURN_IF_FAIL(PwriteAllFd(pending.fd, kZeroPad, pad, final_dir_off));
      final_dir_off += pad;
    }
  }
  std::string dir_blob;
  RETURN_IF_FAIL(WriteDirectoryBlob(pending, aux_metas, &dir_blob));
  RETURN_IF_FAIL(
      PwriteAllFd(pending.fd, dir_blob.data(), dir_blob.size(), final_dir_off));
  if (final_dir_off > std::numeric_limits<uint64_t>::max() - dir_blob.size() ||
      final_dir_off + dir_blob.size() >
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    return StatusError(StatusCode::kTooBigData, "tlcs offset overflow");
  }
  if (platform::Truncate(
          pending.fd, static_cast<int64_t>(final_dir_off + dir_blob.size())) !=
      0) {
    return IoErr("tlcs truncate failed: " + platform::StrError(errno));
  }
  const std::string hdr = SerializeHeader(
      final_layout_generation, pending.first_pid, pending.total_rows,
      pending.block_count, pending.schema.ColumnCount(), final_dir_off,
      dir_blob.size(), Crc32C(dir_blob.data(), dir_blob.size()));
  RETURN_IF_FAIL(PwriteAllFd(pending.fd, hdr.data(), hdr.size(), 0));
  if (platform::DataSync(pending.fd) != 0) {
    return IoErr("tlcs datasync failed: " + platform::StrError(errno));
  }
  platform::ReleaseFile(pending.fd);
  pending.fd = -1;
  return Status::kSuccess;
}

Status RenameFinalizedTlcsTemp(PendingTlcsCommit& pending,
                               const std::string& final_path) {
  if (pending.fd >= 0) {
    platform::ReleaseFile(pending.fd);
    pending.fd = -1;
  }
  if (pending.temp_path.empty()) {
    return BadArg("tlcs temp_path empty");
  }
  std::error_code ec;
  std::filesystem::rename(pending.temp_path, final_path, ec);
  if (ec) {
    return IoErr("tlcs rename failed: " + ec.message());
  }
  pending.temp_path.clear();
  if (const auto parent = std::filesystem::path(final_path).parent_path();
      !parent.empty()) {
    platform::SyncDirectory(parent);
  }
  return Status::kSuccess;
}

int ParseTlcsZstdLevel(const char* env) noexcept {
  if (env == nullptr || *env == '\0') {
    return 3;
  }
  std::string_view sv(env);
  int v = 0;
  const auto [e, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), v);
  return (ec == std::errc{} && e == sv.data() + sv.size() && v >= 1 && v <= 19)
             ? v
             : 3;
}

}  // namespace tinylamb
