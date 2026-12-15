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

#include "recovery/logger.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <exception>
#include <limits>
#include <new>
#include <optional>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

#include "common/crc32c.hpp"
#include "common/log_message.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/serdes.hpp"

namespace tinylamb {
namespace {

namespace fs = std::filesystem;
namespace pf = platform;
using SC = StatusCode;
constexpr auto kAcq = std::memory_order_acquire;
constexpr auto kRel = std::memory_order_release;
constexpr auto kRlx = std::memory_order_relaxed;
constexpr auto kAcqRel = std::memory_order_acq_rel;
constexpr uint32_t kMetaMagic = 0x57414c47U, kMetaVer = 1U;
constexpr size_t kMetaSize = 20U, kTailSlotBytes = 32, kTailBytes = 64;
constexpr uint32_t kTailMagic = 0x544c4632U;
constexpr lsn_t kMaxLsn = std::numeric_limits<lsn_t>::max();
constexpr size_t kMaxSz = std::numeric_limits<size_t>::max();
constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
constexpr size_t kMaxFrame =
    static_cast<size_t>(std::numeric_limits<int64_t>::max()) - kTailBytes;
constexpr std::chrono::milliseconds kIdleWaitCap{100};

std::mutex sync_hook_mutex;
std::atomic<bool> has_before_sync_hook{false};
std::function<int(int)> before_sync_hook;

struct ScopedFd {  // NOLINT(cppcoreguidelines-special-member-functions)
  int fd = -1;
  explicit ScopedFd(int f = -1) : fd(f) {}
  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;
  ~ScopedFd() {
    if (fd >= 0) {
      const int saved = errno;
      pf::ReleaseFile(fd);
      errno = saved;
    }
  }
  int Release() { return std::exchange(fd, -1); }
  int Close() {
    const int cur = std::exchange(fd, -1);
    return cur >= 0 ? pf::CloseFile(cur) : 0;
  }
};

struct FixedTail {
  uint64_t generation{0};
  size_t end{0};
};

int SafeErrno(int err = errno) { return err == 0 ? EIO : err; }
lsn_t SegBase(uint64_t idx, size_t seg_sz) {
  return static_cast<lsn_t>(idx) * static_cast<lsn_t>(seg_sz);
}
Status IoErr(std::string m) { return StatusError(SC::kIOError, std::move(m)); }
Status Corrupt(std::string m) {
  return StatusError(SC::kCorrupt, std::move(m));
}
Status ErrnoIo(std::string_view pfx, int saved = errno) {
  Status s = IoErr(std::string(pfx) + pf::StrError(saved));
  errno = saved;
  return s;
}
Status EcIo(std::string_view pfx, const std::error_code& ec) {
  Status s = IoErr(std::string(pfx) + ec.message());
  errno = EIO;
  return s;
}
fs::path ParentDir(const fs::path& p) {
  return p.has_parent_path() ? p.parent_path() : fs::path(".");
}
int OpenRo(const fs::path& p) {
  return pf::OpenFile(p, {.mode = pf::OpenMode::kReadOnly});
}
template <class T>
T ReadBe(const char* p) {
  T v{};
  DeserializeBe(p, &v);
  return v;
}

Status CheckSegSize(size_t sz) {
  if (sz == 0 || static_cast<uint64_t>(sz) > Logger::kMaxSegmentSize) {
    return StatusError(SC::kInvalidArgument,
                       "WAL segment size must be in (0, 1 TiB]");
  }
  return Status::kSuccess;
}

Status EnsureParentDir(const fs::path& p, const char* what) {
  if (!p.has_parent_path()) {
    return Status::kSuccess;
  }
  std::error_code ec;
  fs::create_directories(p.parent_path(), ec);
  return ec ? EcIo(std::string(what) + p.parent_path().string() + ": ", ec)
            : Status::kSuccess;
}

Status StatIfExists(const fs::path& p, bool* exists,
                    uint64_t* sz_out = nullptr) {
  std::error_code ec;
  *exists = fs::exists(p, ec);
  if (!ec && *exists && sz_out != nullptr) {
    *sz_out = fs::file_size(p, ec);
  }
  return ec ? EcIo("Failed to stat " + p.string() + ": ", ec)
            : Status::kSuccess;
}

StatusOr<int> CreateFile(const fs::path& p) {
  RETURN_IF_FAIL(EnsureParentDir(p, "Failed to create WAL dir "));
  const int fd = pf::OpenFile(
      p, {.mode = pf::OpenMode::kReadWrite, .create = true, .append = true});
  if (fd < 0) {
    return ErrnoIo("Failed to open WAL " + p.string() + ": ");
  }
  return fd;
}

Status SyncDirOf(const fs::path& p) {
  const fs::path dir = ParentDir(p);
  return pf::SyncDirectory(dir) != 0
             ? ErrnoIo("Failed to fsync dir " + dir.string() + ": ")
             : Status::kSuccess;
}

ssize_t PreadSome(int fd, char* buf, size_t n, int64_t off) {
  size_t done = 0;
  while (done < n) {
    const ssize_t r =
        pf::Pread(fd, buf + done, n - done, off + static_cast<int64_t>(done));
    if (r < 0 && errno == EINTR) {
      continue;
    }
    if (r <= 0) {
      return r < 0 ? -1 : static_cast<ssize_t>(done);
    }
    done += static_cast<size_t>(r);
  }
  return static_cast<ssize_t>(done);
}

std::array<char, kTailSlotBytes> EncodeTail(uint64_t idx, uint64_t gen,
                                            size_t end) {
  std::array<char, kTailSlotBytes> b{};
  SerializeU32(b.data(), kTailMagic);
  SerializeU64(b.data() + 4, idx);
  SerializeU64(b.data() + 12, gen);
  SerializeU64(b.data() + 20, static_cast<uint64_t>(end));
  SerializeU32(b.data() + 28, Crc32C(b.data(), 28));
  return b;
}

int InitializeFixedFile(int fd, uint64_t idx, size_t size, size_t end,
                        bool init_data = false) {
  if (size > kMaxFrame || end > size) {
    errno = EOVERFLOW;
    return -1;
  }
  const auto phys = static_cast<int64_t>(size + kTailBytes);
  if (pf::ClearAppend(fd) != 0 || pf::Preallocate(fd, phys) != 0 ||
      pf::Truncate(fd, phys) != 0) {
    return -1;
  }
  if (init_data) {
    // Materialize data blocks once so commits avoid extent-conversion metadata.
    const std::array<char, 65536> zeros{};
    for (size_t off = 0; off < size; off += zeros.size()) {
      if (pf::PwriteAll(fd, zeros.data(), std::min(zeros.size(), size - off),
                        static_cast<int64_t>(off)) != 0) {
        return -1;
      }
    }
  }
  const auto b = EncodeTail(idx, 0, end);
  for (size_t s = 0; s < 2; ++s) {
    if (pf::PwriteAll(fd, b.data(), b.size(),
                      static_cast<int64_t>(size + (s * kTailSlotBytes))) != 0) {
      return -1;
    }
  }
  return pf::DataSync(fd);
}

StatusOr<FixedTail> ReadFixedTail(int fd, uint64_t idx, size_t size,
                                  bool allow_torn, bool* torn_out = nullptr) {
  if (torn_out != nullptr) {
    *torn_out = false;
  }
  int64_t fsz = 0;
  if (pf::FileSize(fd, &fsz) != 0) {
    return ErrnoIo("Failed to stat fixed WAL frame: ");
  }
  if (fsz == 0) {
    return FixedTail{};  // crash residue before init; logically empty
  }
  bool ok =
      fsz >= 0 && size <= kMaxFrame && std::cmp_equal(fsz, size + kTailBytes);
  std::array<FixedTail, 2> tails{};
  for (size_t slot = 0; ok && slot < 2; ++slot) {
    std::array<char, kTailSlotBytes> b{};
    const ssize_t n = PreadSome(fd, b.data(), b.size(),
                                static_cast<int64_t>(size + (slot * 32)));
    if (n < 0) {
      return ErrnoIo("Failed to read fixed WAL end slot: ");
    }
    const auto end = ReadBe<uint64_t>(b.data() + 20);
    ok = std::cmp_equal(n, b.size()) &&
         ReadBe<uint32_t>(b.data()) == kTailMagic &&
         ReadBe<uint64_t>(b.data() + 4) == idx && end <= size &&
         ReadBe<uint32_t>(b.data() + 28) == Crc32C(b.data(), 28);
    tails[slot] = {.generation = ReadBe<uint64_t>(b.data() + 12),
                   .end = static_cast<size_t>(end)};
  }
  if (ok) {
    const auto& [a, b] = tails;
    auto step = [](const FixedTail& hi, const FixedTail& lo, uint64_t par) {
      return hi.generation > lo.generation &&
             hi.generation - lo.generation == 1 && hi.end >= lo.end &&
             hi.generation % 2 == par;
    };
    if ((a.generation == 0 && b.generation == 0 && a.end == b.end) ||
        step(a, b, 0) || step(b, a, 1)) {
      return a.generation >= b.generation ? a : b;
    }
  }
  if (!allow_torn) {
    return Corrupt("Fixed WAL logical-end slots/length are corrupt");
  }
  if (torn_out != nullptr) {
    *torn_out = true;
  }
  return FixedTail{.generation = 0,
                   .end = fsz <= 0 ? 0
                                   : static_cast<size_t>(std::min<uint64_t>(
                                         static_cast<uint64_t>(fsz), size))};
}

StatusOr<size_t> ReadSegmentMetadata(const fs::path& base, bool* exists,
                                     bool* fixed_size = nullptr) {
  const fs::path path = Logger::SegmentMetadataPath(base);
  RETURN_IF_FAIL(StatIfExists(path, exists));
  if (fixed_size != nullptr) {
    *fixed_size = false;
  }
  if (!*exists) {
    return size_t{0};
  }
  ScopedFd fd(OpenRo(path));
  if (fd.fd < 0) {
    return Corrupt("Failed to read WAL metadata " + path.string());
  }
  std::array<char, kMetaSize + 1> b{};
  const ssize_t n = PreadSome(fd.fd, b.data(), b.size(), 0);
  if (n < 0 || std::cmp_not_equal(n, kMetaSize)) {
    return Corrupt((n >= 0 && std::cmp_greater(n, kMetaSize)
                        ? "WAL metadata has trailing bytes: "
                        : "WAL metadata truncated: ") +
                   path.string());
  }
  const auto ver = ReadBe<uint32_t>(b.data() + 4);
  const auto seg_sz = ReadBe<uint64_t>(b.data() + 8);
  if (ReadBe<uint32_t>(b.data()) != kMetaMagic ||
      (ver != kMetaVer && ver != 2U) || seg_sz == 0 ||
      ReadBe<uint32_t>(b.data() + 16) != Crc32C(b.data(), 16) ||
      seg_sz > Logger::kMaxSegmentSize) {
    return Corrupt("Invalid WAL metadata " + path.string());
  }
  if (fixed_size != nullptr) {
    *fixed_size = ver == 2U;
  }
  return static_cast<size_t>(seg_sz);
}

Status WriteSegmentMetadata(const fs::path& base, size_t seg_sz,
                            bool fixed_size = false) {
  RETURN_IF_FAIL(CheckSegSize(seg_sz));
  const fs::path path = Logger::SegmentMetadataPath(base);
  RETURN_IF_FAIL(EnsureParentDir(path, "Failed to create WAL meta dir "));
  const fs::path tmp = path.string() + ".tmp";
  std::array<char, kMetaSize> b{};
  SerializeU32(b.data(), kMetaMagic);
  SerializeU32(b.data() + 4, fixed_size ? 2U : kMetaVer);
  SerializeU64(b.data() + 8, static_cast<uint64_t>(seg_sz));
  SerializeU32(b.data() + 16, Crc32C(b.data(), 16));
  ScopedFd fd(pf::OpenFile(
      tmp,
      {.mode = pf::OpenMode::kReadWrite, .create = true, .truncate = true}));
  if (fd.fd < 0) {
    return ErrnoIo("Failed to open WAL meta " + tmp.string() + ": ");
  }
  ScopeExit unlink_tmp([&] {
    std::ignore = fd.Close();
    std::error_code e;
    fs::remove(tmp, e);
  });
  if (pf::WriteAll(fd.fd, b.data(), b.size()) != 0 ||
      pf::DataSync(fd.fd) != 0 || fd.Close() != 0) {
    return ErrnoIo("Failed to write WAL meta " + tmp.string() + ": ");
  }
  std::error_code ec;
  fs::rename(tmp, path, ec);
  if (ec) {
    return EcIo("Failed to rename WAL meta " + path.string() + ": ", ec);
  }
  unlink_tmp.Release();
  return SyncDirOf(path);
}

StatusOr<uint64_t> FindSegmentExtreme(const fs::path& base, bool highest,
                                      bool* any) {
  *any = false;
  const fs::path dir = ParentDir(base);
  const std::string prefix = base.filename().string() + ".";
  std::error_code ec;
  fs::directory_iterator it(dir, ec);
  if (ec) {
    return EcIo("Failed to scan " + dir.string() + ": ", ec);
  }
  uint64_t extreme = highest ? 0 : kMaxU64;
  if (fs::exists(base, ec) && !ec) {
    *any = true;
    extreme = 0;
  }
  ec.clear();
  for (const auto& entry : it) {
    if (ec) {
      return EcIo("Failed to scan " + dir.string() + ": ", ec);
    }
    const std::string name = entry.path().filename().string();
    const size_t dot = name.rfind('.');
    if (!name.starts_with(prefix) || dot == std::string::npos ||
        dot + 1 >= name.size()) {
      continue;
    }
    uint64_t idx = 0;
    const char* end = name.data() + name.size();
    const auto [ptr, cec] = std::from_chars(name.data() + dot + 1, end, idx);
    if (cec != std::errc{} || ptr != end) {
      continue;
    }
    const bool reg = entry.is_regular_file(ec);
    if (ec) {
      return EcIo("Failed to inspect " + entry.path().string() + ": ", ec);
    }
    if (reg) {
      *any = true;
      extreme = highest ? std::max(extreme, idx) : std::min(extreme, idx);
    }
  }
  return *any ? extreme : uint64_t{0};
}

// Folds an oversized pre-segmentation single-file WAL into segments 1+.
Status MigrateLegacyLog(const fs::path& base, size_t seg_sz) {
  std::error_code ec;
  const auto fsz = fs::file_size(base, ec);
  if (ec || fsz <= seg_sz) {
    return Status::kSuccess;
  }
  ScopedFd src(pf::OpenFile(base, {.mode = pf::OpenMode::kReadWrite}));
  if (src.fd < 0) {
    return ErrnoIo("Failed to open legacy WAL " + base.string() + ": ");
  }
  std::vector<char> chunk;
  try {
    chunk.resize(std::min<size_t>(seg_sz, size_t{1} << 20));
  } catch (const std::bad_alloc&) {
    return StatusError(SC::kMemoryLimitExceeded,
                       "OOM migrating legacy WAL " + base.string());
  }
  uint64_t idx = 1;
  for (uint64_t off = seg_sz; off < fsz; off += seg_sz, ++idx) {
    const fs::path sp = Logger::SegmentPath(base, idx);
    ScopedFd dst(pf::OpenFile(
        sp,
        {.mode = pf::OpenMode::kReadWrite, .create = true, .truncate = true}));
    if (dst.fd < 0) {
      return ErrnoIo("Failed to create WAL segment " + sp.string() + ": ");
    }
    const auto want =
        static_cast<size_t>(std::min<uint64_t>(seg_sz, fsz - off));
    for (size_t done = 0, n = 0; done < want; done += n) {
      n = std::min(want - done, chunk.size());
      if (pf::PreadAll(src.fd, chunk.data(), n,
                       static_cast<int64_t>(off + done)) != 0 ||
          pf::WriteAll(dst.fd, chunk.data(), n) != 0) {
        return ErrnoIo("Failed to copy legacy WAL " + sp.string() + ": ");
      }
    }
    if (pf::DataSync(dst.fd) != 0) {
      return ErrnoIo("Failed to fsync WAL segment " + sp.string() + ": ");
    }
  }
  RETURN_IF_FAIL(SyncDirOf(base));
  if (pf::Truncate(src.fd, static_cast<int64_t>(seg_sz)) != 0 ||
      pf::DataSync(src.fd) != 0) {
    return ErrnoIo("Failed to trim legacy WAL " + base.string() + ": ");
  }
  std::ignore = src.Close();
  RETURN_IF_FAIL(SyncDirOf(base));
  LOG(INFO) << "Folded legacy WAL " << base << " (" << fsz << " bytes) into "
            << (idx - 1) << " overflow segment file(s)";
  return Status::kSuccess;
}

template <class Fn>
void ForEachRingSpan(size_t cap, lsn_t start, size_t len, Fn&& fn) {
  auto pos = static_cast<size_t>(start % cap);
  for (size_t done = 0; done < len;) {
    const size_t chunk = std::min(len - done, cap - pos);
    fn(pos, done, chunk);
    done += chunk;
    pos = (pos + chunk == cap) ? 0 : pos + chunk;
  }
}

bool HasUnframedFixedHeader(const fs::path& logfile) {
  ScopedFd fd(OpenRo(logfile));
  int64_t sz = 0;
  return fd.fd >= 0 && pf::FileSize(fd.fd, &sz) == 0 &&
         std::cmp_greater(sz, kTailBytes) &&
         ReadFixedTail(fd.fd, 0, static_cast<size_t>(sz) - kTailBytes, false)
             .HasValue();
}

}  // namespace

struct LoggerDetail {
  template <class Pred>
  static void WaitFullBuffer(Logger* s, Pred&& pred) {
    std::unique_lock lk(s->work_mu_);
    ++s->full_buffer_waiters_;
    s->work_cv_.notify_all();
    s->work_cv_.wait(lk, std::forward<Pred>(pred));
    --s->full_buffer_waiters_;
  }
  static Status Fail(Logger* s, Status st, int err) {
    s->SetFailed(err);
    return st;
  }
  template <class Fn>
  static Status RunOrFail(Logger* s, Fn&& fn, int err_override = 0) {
    if (Status st = fn(); st != Status::kSuccess) {
      return Fail(s, st, err_override != 0 ? err_override : SafeErrno());
    }
    return Status::kSuccess;
  }
  static Status OpenTail(Logger* s, uint64_t idx, bool reset_gen,
                         std::optional<size_t> trunc_off, bool init_data,
                         bool sync_data, bool sync_dir) {
    const fs::path p = Logger::SegmentPath(s->base_path_, idx);
    ASSIGN_OR_RETURN(int, raw, CreateFile(p));
    ScopedFd fd(raw);
    if (trunc_off.has_value()) {
      const int rc =
          s->fixed_size_segments_
              ? InitializeFixedFile(fd.fd, idx, s->segment_size_, *trunc_off,
                                    init_data)
              : pf::Truncate(fd.fd, static_cast<int64_t>(*trunc_off));
      if (rc != 0) {
        return ErrnoIo("Failed to init WAL segment " + p.string() + ": ");
      }
    }
    if (sync_data && pf::DataSync(fd.fd) != 0) {
      return ErrnoIo("Failed to fsync WAL segment " + p.string() + ": ");
    }
    if (sync_dir) {
      RETURN_IF_FAIL(SyncDirOf(p));
    }
    s->dst_ = fd.Release();
    s->current_segment_ = idx;
    if (reset_gen) {
      s->footer_generation_ = 0;
    }
    return Status::kSuccess;
  }
};

fs::path Logger::SegmentMetadataPath(const fs::path& base) {
  return base.string() + ".meta";
}

StatusOr<bool> Logger::FixedSizeSegmentFormat(const fs::path& base) {
  using Info = std::pair<bool, size_t>;
  ASSIGN_OR_RETURN(Info, info, SegmentFormatAndSize(base));
  return info.first;
}

StatusOr<std::pair<bool, size_t>> Logger::SegmentFormatAndSize(
    const fs::path& base) {
  bool exists = false, fixed = false;
  ASSIGN_OR_RETURN(size_t, persisted,
                   ReadSegmentMetadata(base, &exists, &fixed));
  return std::pair<bool, size_t>{fixed, persisted};
}

StatusOr<size_t> Logger::SegmentLogicalSizeFromFd(int fd, uint64_t index,
                                                  size_t segment_size,
                                                  bool fixed_size,
                                                  bool allow_torn_footer) {
  if (!fixed_size) {
    int64_t sz = 0;
    if (pf::FileSize(fd, &sz) != 0 || sz < 0 || std::cmp_greater(sz, kMaxSz)) {
      return ErrnoIo("Failed to stat WAL segment fd: ");
    }
    return static_cast<size_t>(sz);
  }
  ASSIGN_OR_RETURN(FixedTail, tail,
                   ReadFixedTail(fd, index, segment_size, allow_torn_footer));
  return tail.end;
}

StatusOr<size_t> Logger::SegmentLogicalSize(const fs::path& base,
                                            uint64_t index, size_t segment_size,
                                            bool allow_torn_footer) {
  using Info = std::pair<bool, size_t>;
  ASSIGN_OR_RETURN(Info, info, SegmentFormatAndSize(base));
  if (info.first && info.second != segment_size) {
    return Corrupt("Fixed WAL geometry mismatch");
  }
  const fs::path path = SegmentPath(base, index);
  if (!info.first) {
    std::error_code ec;
    const auto sz = fs::file_size(path, ec);
    if (ec || sz > kMaxSz) {
      return IoErr("Failed to stat WAL " + path.string());
    }
    return static_cast<size_t>(sz);
  }
  ScopedFd fd(OpenRo(path));
  if (fd.fd < 0) {
    return ErrnoIo("Failed to open fixed WAL " + path.string() + ": ");
  }
  ASSIGN_OR_RETURN(
      FixedTail, tail,
      ReadFixedTail(fd.fd, index, segment_size, allow_torn_footer));
  if (fd.Close() != 0) {
    return ErrnoIo("Failed to close fixed WAL " + path.string() + ": ");
  }
  return tail.end;
}

StatusOr<size_t> Logger::ReadSegmentLogicalSize(uint64_t index,
                                                bool allow_torn_footer) const {
  std::scoped_lock g(footer_mu_);
  return SegmentLogicalSize(base_path_, index, segment_size_,
                            allow_torn_footer);
}

StatusOr<size_t> Logger::ReadSegmentLogicalSizeFromFd(
    int fd, uint64_t index, bool allow_torn_footer) const {
  std::scoped_lock g(footer_mu_);
  return SegmentLogicalSizeFromFd(fd, index, segment_size_,
                                  fixed_size_segments_, allow_torn_footer);
}

fs::path Logger::SegmentPath(const fs::path& base, uint64_t index) {
  if (index == 0) {
    return base;
  }
  const std::string s = std::to_string(index);
  return base.string() + "." +
         std::string(s.size() < 20 ? 20 - s.size() : 0, '0') + s;
}

StatusOr<uint64_t> Logger::FindHighestSegment(const fs::path& base, bool* any) {
  return FindSegmentExtreme(base, true, any);
}

StatusOr<uint64_t> Logger::FindLowestSegment(const fs::path& base, bool* any) {
  return FindSegmentExtreme(base, false, any);
}

StatusOr<std::unique_ptr<Logger>> Logger::Create(
    const fs::path& logfile, size_t buffer_size, size_t every_ms,
    size_t segment_size, bool preallocate_new_series, bool allow_torn_footer) {
  RETURN_IF_FAIL(CheckSegSize(segment_size));
  bool any = false, meta_exists = false, fixed = false, legacy_exists = false;
  ASSIGN_OR_RETURN(uint64_t, init_hi, FindHighestSegment(logfile, &any));
  const bool numbered = init_hi > 0;
  ASSIGN_OR_RETURN(size_t, persisted,
                   ReadSegmentMetadata(logfile, &meta_exists, &fixed));
  if (!meta_exists && any && !numbered && HasUnframedFixedHeader(logfile)) {
    return Corrupt("Fixed WAL has no geometry metadata: " + logfile.string());
  }
  fixed = fixed || (!meta_exists && !any && preallocate_new_series);
  uint64_t legacy_sz = 0;
  RETURN_IF_FAIL(StatIfExists(logfile, &legacy_exists, &legacy_sz));
  const bool defer = !fixed && !numbered && legacy_exists && legacy_sz > 0;
  bool pending_meta = false, pending_mig = false;
  if (meta_exists && (numbered || fixed)) {
    if (persisted != segment_size) {
      LOG(WARN) << "Ignoring WAL segment size " << segment_size
                << "; persisted geometry is " << persisted;
    }
    segment_size = persisted;
  } else if (numbered) {
    return IoErr("Segmented WAL has no geometry metadata: " + logfile.string());
  } else {
    if (meta_exists && persisted != segment_size) {
      LOG(WARN) << "Overriding legacy WAL segment size " << persisted
                << " with " << segment_size;
    }
    pending_meta = defer;
    if (!defer) {
      RETURN_IF_FAIL(WriteSegmentMetadata(logfile, segment_size, fixed));
    }
  }
  if (!fixed && legacy_exists && legacy_sz > segment_size) {
    pending_mig = defer;
    if (!defer) {
      RETURN_IF_FAIL(MigrateLegacyLog(logfile, segment_size));
    }
  }
  ASSIGN_OR_RETURN(uint64_t, start_seg, FindHighestSegment(logfile, &any));
  const fs::path start_path = SegmentPath(logfile, start_seg);
  bool existed = false, torn = false, any_low = false;
  RETURN_IF_FAIL(StatIfExists(start_path, &existed));
  ASSIGN_OR_RETURN(int, raw_fd, CreateFile(start_path));
  ScopedFd fd(raw_fd);
  FixedTail fixed_tail;
  if (fixed) {
    int64_t fsz = -1;
    if (existed && pf::FileSize(fd.fd, &fsz) != 0) {
      return ErrnoIo("Failed to stat fixed WAL frame: ");
    }
    const bool zero_frame = existed && fsz == 0;
    if (existed) {
      ASSIGN_OR_RETURN(FixedTail, tail,
                       ReadFixedTail(fd.fd, start_seg, segment_size,
                                     allow_torn_footer, &torn));
      fixed_tail = tail;
    }
    if (pf::ClearAppend(fd.fd) != 0 ||
        ((!existed || zero_frame || torn) &&
         InitializeFixedFile(fd.fd, start_seg, segment_size, fixed_tail.end,
                             !existed || zero_frame) != 0)) {
      return ErrnoIo("Failed to initialize fixed WAL: ");
    }
  }
  RETURN_IF_FAIL(SyncDirOf(start_path));
  ASSIGN_OR_RETURN(uint64_t, scanned_low, FindLowestSegment(logfile, &any_low));
  uint64_t seg_sz = 0;
  bool sp_exists = false;
  RETURN_IF_FAIL(StatIfExists(start_path, &sp_exists, &seg_sz));
  if (!sp_exists || (!fixed && !pending_mig && seg_sz > segment_size)) {
    return Corrupt("WAL segment is missing or exceeds configured geometry");
  }
  const auto seg_off = static_cast<lsn_t>(fixed ? fixed_tail.end : seg_sz);
  if (start_seg > (kMaxLsn - seg_off) / segment_size) {
    return Corrupt("WAL segment index overflows the LSN space");
  }
  const lsn_t file_size = SegBase(start_seg, segment_size) + seg_off;
  if (pf::DataSync(fd.fd) != 0) {
    return ErrnoIo("Failed to fsync WAL segment before reopen: ");
  }
  const size_t buf_bytes = std::max<size_t>(1, buffer_size);
  ProcessMemoryCharge charge(MemoryPoolKind::kTx);
  bool used_emerg = false;
  auto& budget = ProcessMemoryBudget::Global();
  if (!charge.TryAddWithReclaim(buf_bytes)) {
    if (budget.ReserveEmergency(MemoryPoolKind::kTx, buf_bytes)) {
      used_emerg = true;
    } else if (buf_bytes > budget.EmergencyLimit()) {
      return StatusError(SC::kMemoryLimitExceeded,
                         "memory limit exceeded allocating WAL buffer (" +
                             std::to_string(buf_bytes) +
                             " bytes in pool 'tx')");
    }
  }
  ScopeExit release_emerg([&] {
    if (used_emerg) {
      budget.ReleaseEmergency(MemoryPoolKind::kTx, buf_bytes);
    }
  });
  std::unique_ptr<Logger> logger;
  try {
    logger = std::unique_ptr<Logger>(
        new Logger(logfile, buffer_size, every_ms, segment_size));  // NOLINT
  } catch (...) {
    return StatusError(SC::kMemoryLimitExceeded,
                       "OOM allocating WAL logger " + logfile.string());
  }
  release_emerg.Release();
  logger->wal_buffer_charge_ = std::move(charge);
  logger->wal_buffer_emergency_ = used_emerg;
  logger->dst_ = fd.Release();
  logger->current_segment_ = start_seg;
  logger->fixed_size_segments_ = fixed;
  logger->footer_generation_ = fixed_tail.generation;
  logger->lowest_segment_ = any_low ? scanned_low : 0;
  logger->pending_truncation_.store(torn, kRel);
  logger->pending_meta_write_.store(pending_meta, kRel);
  logger->pending_legacy_migration_.store(pending_mig, kRel);
  logger->flushed_lsn_.store(file_size, kRlx);
  logger->durable_lsn_.store(
      torn ? SegBase(start_seg, segment_size) : file_size, kRel);
  logger->buffered_lsn_.store(file_size, kRel);
  logger->ring_floor_lsn_.store(file_size, kRel);
  try {
    logger->worker_ = std::thread(&Logger::LoggerWork, logger.get());
  } catch (const std::exception& e) {
    return IoErr(std::string("Failed to start logger worker: ") + e.what());
  } catch (...) {
    return IoErr("Failed to start logger worker");
  }
  return logger;
}

Logger::Logger(fs::path logfile, size_t buffer_size, size_t every_ms,
               size_t segment_size)
    : base_path_(std::move(logfile)),
      segment_size_(segment_size),
      buffer_(std::max<size_t>(1, buffer_size), 0),
      sync_interval_(std::chrono::milliseconds(std::max<size_t>(1, every_ms))) {
}

void Logger::CloseDstLocked() {
  if (dst_ >= 0) {
    pf::CloseFile(dst_);
    dst_ = -1;
  }
}

Logger::~Logger() {
  DrainAndStopWorker();
  CloseDstLocked();
  if (wal_buffer_emergency_) {
    ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kTx,
                                                   buffer_.size());
    wal_buffer_emergency_ = false;
  }
  wal_buffer_charge_.ReleaseAll();
}

void Logger::NotifyWorker() {
  std::scoped_lock lk(work_mu_);
  work_cv_.notify_all();
}

void Logger::SetFailed(int err) {
  {
    std::scoped_lock lk(durable_mu_);
    int expected = 0;
    error_number_.compare_exchange_strong(expected, err, kRlx);
    failed_.store(true, kRel);
  }
#ifdef EDQUOT
  const bool is_space = (err == ENOSPC || err == EDQUOT);
#else
  const bool is_space = (err == ENOSPC);
#endif
  std::error_code ec;
  const auto sp =
      is_space ? fs::space(base_path_.parent_path(), ec) : fs::space_info{};
  if (is_space && !ec) {
    LOG(ERROR) << pf::StrError(err) << " on WAL volume of " << base_path_
               << ": " << (sp.available >> 20) << " MiB free of "
               << (sp.capacity >> 20) << " MiB";
  } else {
    LOG(ERROR) << pf::StrError(err) << " (WAL " << base_path_ << ")";
  }
  durable_cv_.notify_all();
  NotifyWorker();
}

Status Logger::CheckFailed() const {
  return failed_.load(kAcq)
             ? ErrnoIo("Logger write failed: ", error_number_.load(kAcq))
             : Status::kSuccess;
}

Status Logger::CheckNotFinished() const {
  return finish_.load(kAcq)
             ? StatusError(SC::kRuntimeError, "logger is finished")
             : Status::kSuccess;
}

void Logger::AdvanceDurable(lsn_t to) {
  {
    std::scoped_lock lk(durable_mu_);
    if (!failed_.load(kAcq) && !pending_truncation_.load(kAcq) &&
        to > durable_lsn_.load(kRlx)) {
      durable_lsn_.store(to, kRel);
    }
  }
  durable_cv_.notify_all();
}

bool Logger::ConfirmRecoveryEnd(lsn_t verified_end) {
  bool cleared = false;
  {
    std::scoped_lock lk(durable_mu_);
    if (pending_truncation_.load(kAcq)) {
      pending_truncation_.store(false, kRel);
      const lsn_t target = std::min(verified_end, flushed_lsn_.load(kAcq));
      if (!failed_.load(kAcq) && target > durable_lsn_.load(kRlx)) {
        durable_lsn_.store(target, kRel);
      }
      cleared = true;
    }
  }
  if (cleared) {
    durable_cv_.notify_all();
    NotifyWorker();
  }
  return cleared;
}

Status Logger::EnsureLegacyMigrated() {
  if (!pending_meta_write_.load(kAcq) &&
      !pending_legacy_migration_.load(kAcq)) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(CheckNotFinished());
  std::unique_lock enq{enqueue_latch_};
  RETURN_IF_FAIL(CheckNotFinished());
  std::scoped_lock g(segment_mu_);
  return EnsureLegacyMigratedLocked();
}

Status Logger::EnsureLegacyMigratedLocked() {
  if (pending_meta_write_.load(kAcq)) {
    RETURN_IF_FAIL(
        WriteSegmentMetadata(base_path_, segment_size_, fixed_size_segments_));
    pending_meta_write_.store(false, kRel);
  }
  if (!pending_legacy_migration_.load(kAcq)) {
    return Status::kSuccess;
  }
  CloseDstLocked();
  RETURN_IF_FAIL(LoggerDetail::RunOrFail(this, [&] {
    RETURN_IF_FAIL(MigrateLegacyLog(base_path_, segment_size_));
    bool any = false;
    ASSIGN_OR_RETURN(uint64_t, hi, FindHighestSegment(base_path_, &any));
    return LoggerDetail::OpenTail(this, any ? hi : 0, false, std::nullopt,
                                  false, true, false);
  }));
  pending_legacy_migration_.store(false, kRel);
  return Status::kSuccess;
}

void Logger::SetBeforeSyncHookForTest(std::function<int(int)> hook) {
  std::scoped_lock lk(sync_hook_mutex);
  before_sync_hook = std::move(hook);
  has_before_sync_hook.store(static_cast<bool>(before_sync_hook), kRel);
}

int Logger::SyncSegment(bool run_hook) {
  namespace ch = std::chrono;
  const auto begin =
      run_hook ? ch::steady_clock::now() : ch::steady_clock::time_point{};
  if (fixed_size_segments_) {
    const lsn_t start = SegBase(current_segment_, segment_size_);
    const lsn_t written = flushed_lsn_.load(kRlx);
    const auto end = static_cast<size_t>(
        std::min<lsn_t>(written >= start ? written - start : 0, segment_size_));
    std::scoped_lock g(footer_mu_);
    if (end > segment_size_ || footer_generation_ == kMaxU64) {
      errno = EOVERFLOW;
      return -1;
    }
    const uint64_t gen = footer_generation_ + 1;
    const auto b = EncodeTail(current_segment_, gen, end);
    if (pf::PwriteAll(dst_, b.data(), b.size(),
                      static_cast<int64_t>(segment_size_ + ((gen % 2) * 32))) !=
        0) {
      return -1;
    }
    footer_generation_ = gen;
  }
  if (run_hook && has_before_sync_hook.load(kAcq)) [[unlikely]] {
    std::function<int(int)> hook;
    {
      std::scoped_lock lk(sync_hook_mutex);
      hook = before_sync_hook;
    }
    if (hook) {
      if (const int err = hook(dst_); err != 0) {
        errno = err;
        return -1;
      }
    }
  }
  const int res = pf::DataSync(dst_);
  const int saved = errno;
  if (run_hook) {
    sync_seq_.fetch_add(1, kRlx);
    std::atomic_thread_fence(kRel);
    sync_count_.fetch_add(1, kRlx);
    sync_ns_.fetch_add(
        static_cast<uint64_t>(
            ch::duration_cast<ch::nanoseconds>(ch::steady_clock::now() - begin)
                .count()),
        kRlx);
    sync_seq_.fetch_add(1, kRel);
  }
  errno = saved;
  return res;
}

Status Logger::WaitForDurable(lsn_t lsn) {
  auto done = [&] {
    return failed_.load(kAcq) || finish_.load(kAcq) ||
           durable_lsn_.load(kAcq) >= lsn;
  };
  if (!done()) {
    pending_durable_waiters_.fetch_add(1, kAcqRel);
    ScopeExit dec([this] { pending_durable_waiters_.fetch_sub(1, kAcqRel); });
    if (!done()) {
      NotifyWorker();
      try {
        std::unique_lock lk(durable_mu_);
        durable_cv_.wait(lk, done);
      } catch (...) {
        return StatusError(SC::kRuntimeError, "WAL durability wait failed");
      }
    }
  }
  RETURN_IF_FAIL(CheckFailed());
  if (finish_.load(kAcq) && durable_lsn_.load(kAcq) < lsn) {
    return StatusError(SC::kRuntimeError,
                       "logger finished before requested LSN became durable");
  }
  return Status::kSuccess;
}

Status Logger::RollToLocked(uint64_t index) {
  if (dst_ >= 0) {
    ScopeExit close_old([this] {
      const int saved = errno;
      CloseDstLocked();
      errno = saved;
    });
    int64_t fsz = 0;
    if (pf::FileSize(dst_, &fsz) != 0 || fsz < 0) {
      return ErrnoIo("Failed to stat WAL segment before roll: ", SafeErrno());
    }
    const size_t max_b =
        segment_size_ + (fixed_size_segments_ ? kTailBytes : 0);
    if ((fixed_size_segments_ && std::cmp_not_equal(fsz, max_b)) ||
        std::cmp_greater(fsz, max_b)) {
      return Corrupt("WAL segment length mismatched configured geometry");
    }
    bool extended = false;
    if (!fixed_size_segments_ && std::cmp_less(fsz, segment_size_)) {
      if (pf::Truncate(dst_, static_cast<int64_t>(segment_size_)) != 0) {
        return ErrnoIo("Failed to extend WAL segment before roll: ");
      }
      extended = true;
    }
    if ((extended || has_before_sync_hook.load(kAcq) ||
         durable_lsn_.load(kAcq) < flushed_lsn_.load(kRlx)) &&
        SyncSegment() != 0) {
      return ErrnoIo("Failed to fsync WAL segment before roll: ");
    }
  }
  const fs::path next = SegmentPath(base_path_, index);
  bool present = false;
  uint64_t sz = 0;
  RETURN_IF_FAIL(StatIfExists(next, &present, &sz));
  if (present && sz != 0) {
    return Corrupt("Refusing to overwrite an existing future WAL segment");
  }
  const std::optional<size_t> off =
      fixed_size_segments_ ? std::optional<size_t>{0} : std::nullopt;
  return LoggerDetail::OpenTail(this, index, true, off, true, false, true);
}

Status Logger::TruncateTo(lsn_t valid_end) {
  RETURN_IF_FAIL(CheckNotFinished());
  std::unique_lock enq{enqueue_latch_};
  RETURN_IF_FAIL(CheckNotFinished());
  RETURN_IF_FAIL(CheckFailed());
  if (flushed_lsn_.load(kAcq) < buffered_lsn_.load(kAcq)) {
    LoggerDetail::WaitFullBuffer(this, [&] {
      return failed_.load(kAcq) || finish_.load(kAcq) ||
             flushed_lsn_.load(kAcq) >= buffered_lsn_.load(kAcq);
    });
    RETURN_IF_FAIL(CheckFailed());
    RETURN_IF_FAIL(CheckNotFinished());
  }
  std::scoped_lock g(segment_mu_);
  RETURN_IF_FAIL(EnsureLegacyMigratedLocked());
  if (valid_end > flushed_lsn_.load(kAcq)) {
    return StatusError(SC::kInvalidArgument,
                       "Cannot truncate WAL past its written end");
  }
  if (valid_end < SegBase(lowest_segment_, segment_size_)) {
    return Corrupt("WAL truncation is below the retained segment start");
  }
  const uint64_t tail_idx = SegmentIndex(valid_end, segment_size_);
  bool any = false;
  ASSIGN_OR_RETURN(uint64_t, scanned, FindHighestSegment(base_path_, &any));
  CloseDstLocked();
  for (uint64_t i = any ? scanned : 0; i > tail_idx; --i) {
    const fs::path p = SegmentPath(base_path_, i);
    std::error_code ec;
    fs::remove(p, ec);
    if (ec) {
      return LoggerDetail::Fail(
          this, EcIo("Failed to remove WAL segment " + p.string() + ": ", ec),
          EIO);
    }
  }
  const auto off = static_cast<size_t>(valid_end % segment_size_);
  RETURN_IF_FAIL(LoggerDetail::RunOrFail(this, [&] {
    return LoggerDetail::OpenTail(this, tail_idx, true, off, false, true, true);
  }));
  {
    std::scoped_lock lk(durable_mu_);
    pending_truncation_.store(false, kRel);
    flushed_lsn_.store(valid_end, kRlx);
    durable_lsn_.store(valid_end, kRel);
  }
  {
    std::unique_lock lk(ring_mu_);
    buffered_lsn_.store(valid_end, kRel);
    ring_floor_lsn_.store(valid_end, kRel);
  }
  durable_cv_.notify_all();
  NotifyWorker();
  return Status::kSuccess;
}

bool Logger::TryCopyBuffered(lsn_t lsn, char* dst, size_t len) const {
  if (len == 0) {
    return true;
  }
  const size_t cap = buffer_.size();
  std::shared_lock lk(ring_mu_, std::try_to_lock);
  if (cap == 0 || !lk.owns_lock()) {
    return false;
  }
  const lsn_t buf = buffered_lsn_.load(kAcq);
  const lsn_t win =
      std::max(ring_floor_lsn_.load(kAcq), buf > cap ? buf - cap : 0);
  if (len > kMaxLsn - lsn || lsn < win || lsn + len > buf) {
    return false;
  }
  ForEachRingSpan(cap, lsn, len, [&](size_t pos, size_t done, size_t chunk) {
    std::memcpy(dst + done, buffer_.data() + pos, chunk);
  });
  return true;
}

void Logger::AdviseOldBytesDurable(lsn_t before) const {
  if (before == 0 || !pf::kSupportsAdviseDontNeed) {
    return;
  }
  const auto start = static_cast<uint64_t>(LowestRetainedLSN() / segment_size_);
  uint64_t hi = 0;
  {
    std::scoped_lock g(segment_mu_);
    hi = current_segment_;
  }
  for (uint64_t i = start; i <= hi; ++i) {
    const lsn_t s0 = SegBase(i, segment_size_);
    if (s0 >= before) {
      break;
    }
    const fs::path p = SegmentPath(base_path_, i);
    bool present = false;
    if (const Status st = StatIfExists(p, &present); st != Status::kSuccess) {
      LOG(WARN) << st;
      continue;
    }
    if (!present) {
      break;
    }
    ScopedFd fd(OpenRo(p));
    if (fd.fd < 0) {
      LOG(WARN) << "Cannot open WAL segment " << p << " for advise";
      continue;
    }
    pf::AdviseDontNeed(
        fd.fd, 0,
        static_cast<int64_t>(std::min(s0 + segment_size_, before) - s0));
  }
}

void Logger::SetRecycleBoundaryValidator(std::function<bool(lsn_t)> validator) {
  std::scoped_lock g(segment_mu_);
  recycle_boundary_validator_ = std::move(validator);
}

lsn_t Logger::RecycleUpTo(lsn_t floor) {
  uint64_t start = 0, hi = 0;
  std::function<bool(lsn_t)> validator;
  {
    std::scoped_lock g(segment_mu_);
    start = lowest_segment_;
    hi = current_segment_;
    validator = recycle_boundary_validator_;
  }
  auto advance = [&](uint64_t next) {
    std::scoped_lock g(segment_mu_);
    lowest_segment_ = std::max(lowest_segment_, next);
  };
  lsn_t recycled = 0;
  for (uint64_t i = start; i < hi; ++i) {
    const lsn_t next_start = SegBase(i + 1, segment_size_);
    if (next_start > floor) {
      break;
    }
    fs::path p;
    try {
      if (validator && !validator(next_start)) {
        break;
      }
      p = SegmentPath(base_path_, i);
    } catch (const std::exception& ex) {
      LOG(WARN) << "WAL recycle step failed at segment " << i << ": "
                << ex.what();
      break;
    } catch (...) {
      LOG(WARN) << "WAL recycle step failed at segment " << i;
      break;
    }
    std::error_code ec, rec_ec;
    const bool present = fs::exists(p, ec);
    if (ec) {
      LOG(WARN) << "Cannot stat WAL segment " << p << ": " << ec.message();
      break;
    }
    if (!present) {
      advance(i + 1);
      continue;
    }
    if (!fs::remove(p, ec) || ec) {
      if (!fs::exists(p, rec_ec) && !rec_ec) {
        advance(i + 1);
        continue;
      }
      LOG(WARN) << "Failed to recycle WAL segment " << p << ": "
                << ec.message();
      break;
    }
    recycled = next_start;
    advance(i + 1);
  }
  if (recycled != 0) {
    if (const Status st = SyncDirOf(base_path_); st != Status::kSuccess) {
      LOG(ERROR) << "WAL directory sync failed after recycling: " << st;
    }
    LOG(INFO) << "Recycled WAL segments below LSN " << recycled;
  }
  return recycled;
}

lsn_t Logger::LowestRetainedLSN() const {
  uint64_t hi = 0, start = 0;
  {
    std::scoped_lock g(segment_mu_);
    hi = current_segment_;
    start = lowest_segment_;
  }
  std::error_code ec;
  for (uint64_t i = start; i <= hi; ++i, ec.clear()) {
    if (fs::exists(SegmentPath(base_path_, i), ec) && !ec) {
      return SegBase(i, segment_size_);
    }
  }
  return SegBase(hi, segment_size_);
}

void Logger::DrainAndStopWorker() {
  std::unique_lock enq{enqueue_latch_};
  {
    std::scoped_lock lk(durable_mu_);
    finish_.store(true, kRel);
  }
  durable_cv_.notify_all();
  NotifyWorker();
  auto drained = [&] {
    return failed_.load(kAcq) ||
           flushed_lsn_.load(kAcq) >= buffered_lsn_.load(kAcq);
  };
  while (!drained()) {
    std::unique_lock lk(work_mu_);
    work_cv_.wait_for(lk, std::chrono::milliseconds(10), drained);
  }
  if (worker_.joinable()) {
    worker_.join();
  }
}

Status Logger::Finish() {
  DrainAndStopWorker();
  return CheckFailed();
}

Status Logger::CheckAppendSize(size_t size) const {
  if (size > kMaxRecordSize || size > segment_size_) {
    return StatusError(SC::kTooBigData,
                       "WAL record too large: " + std::to_string(size));
  }
  return Status::kSuccess;
}

StatusOr<lsn_t> Logger::AddLog(std::string_view payload) {
  RETURN_IF_FAIL(CheckFailed());
  RETURN_IF_FAIL(CheckNotFinished());
  RETURN_IF_FAIL(CheckAppendSize(payload.size()));
  std::unique_lock enq{enqueue_latch_};
  RETURN_IF_FAIL(CheckNotFinished());
  if (pending_meta_write_.load(kAcq) || pending_legacy_migration_.load(kAcq)) {
    std::scoped_lock g(segment_mu_);
    RETURN_IF_FAIL(EnsureLegacyMigratedLocked());
  }
  lsn_t lsn = buffered_lsn_.load(kRlx);
  const lsn_t rem = kMaxLsn - lsn;
  const lsn_t tail = segment_size_ - (lsn % segment_size_);
  const lsn_t pad = payload.size() > tail ? tail : 0;
  if (pad > rem || payload.size() > rem - pad) {
    return StatusError(SC::kTooBigData, "WAL LSN space exhausted");
  }
  if (pad != 0) {
    const lsn_t next_lsn = lsn + pad;
    RETURN_IF_FAIL(WaitForDurable(lsn));
    RETURN_IF_FAIL(CheckNotFinished());
    std::scoped_lock g(segment_mu_);
    RETURN_IF_FAIL(CheckFailed());
    if (flushed_lsn_.load(kAcq) < lsn || durable_lsn_.load(kAcq) < lsn) {
      return LoggerDetail::Fail(
          this, IoErr("WAL segment roll lost its durability barrier"), EIO);
    }
    const uint64_t next_seg = SegmentIndex(next_lsn, segment_size_);
    if (current_segment_ > next_seg) {
      return LoggerDetail::Fail(
          this, Corrupt("WAL segment cursor moved backwards"), EIO);
    }
    if (current_segment_ < next_seg) {
      RETURN_IF_FAIL(LoggerDetail::RunOrFail(
          this, [&] { return RollToLocked(next_seg); }));
    }
    {
      std::unique_lock lk(ring_mu_);
      if (!buffer_.empty()) {
        ForEachRingSpan(
            buffer_.size(), lsn,
            static_cast<size_t>(std::min<lsn_t>(pad, buffer_.size())),
            [&](size_t pos, size_t, size_t n) {
              std::memset(buffer_.data() + pos, 0, n);
            });
      }
      flushed_lsn_.store(next_lsn, kRlx);
      buffered_lsn_.store(next_lsn, kRel);
    }
    lsn = next_lsn;
  }
  const size_t cap = buffer_.size();
  while (!payload.empty()) {
    const lsn_t buf = buffered_lsn_.load(kRlx), fl = flushed_lsn_.load(kAcq);
    if (buf > fl && buf - fl >= cap) {
      LoggerDetail::WaitFullBuffer(this, [&] {
        const lsn_t cur = flushed_lsn_.load(kAcq);
        return failed_.load(kAcq) || cur >= buf || buf - cur < cap;
      });
      RETURN_IF_FAIL(CheckFailed());
      continue;
    }
    const size_t bo = buf % cap, fo = fl % cap;
    const size_t n = std::min(payload.size(), (fo <= bo ? cap : fo) - bo);
    {
      std::unique_lock lk(ring_mu_);
      std::memcpy(buffer_.data() + bo, payload.data(), n);
      buffered_lsn_.store(buf + n, kRel);
    }
    payload.remove_prefix(n);
  }
  enq.unlock();
  // Dekker fence pairing with LoggerWork's worker_sleeping_ store + fence.
  std::atomic_thread_fence(std::memory_order_seq_cst);
  if (worker_sleeping_.load(kAcq)) {
    NotifyWorker();
  }
  return lsn;
}

void Logger::LoggerWork() {
  if (buffer_.empty()) {
    SetFailed(EINVAL);
    return;
  }
  using Clock = std::chrono::steady_clock;
  auto last_sync = Clock::now();
  bool dirty = false;
  auto unflushed = [&] {
    return flushed_lsn_.load(kAcq) < buffered_lsn_.load(kAcq);
  };
  auto sync_due = [&] {
    const auto iv =
        commit_driven_sync_.load(kRlx)
            ? std::max(sync_interval_, std::chrono::milliseconds(200))
            : sync_interval_;
    return finish_.load(kAcq) || Clock::now() - last_sync >= iv ||
           pending_durable_waiters_.load(kAcq) > 0;
  };
  auto sync_and_publish = [&] {
    std::scoped_lock g(segment_mu_);
    if (dst_ < 0 || SyncSegment() != 0) {
      SetFailed(SafeErrno());
      return false;
    }
    last_sync = Clock::now();
    AdvanceDurable(flushed_lsn_.load(kAcq));
    dirty = false;
    return true;
  };
  auto idle_wait = std::min(sync_interval_, kIdleWaitCap);
  while (!failed_.load(kAcq) && (!finish_.load(kAcq) || unflushed() || dirty)) {
    if (flushed_lsn_.load(kRlx) == buffered_lsn_.load(kAcq)) {
      if (dirty && sync_due() && !sync_and_publish()) {
        return;
      }
      if (!finish_.load(kAcq) || unflushed() || dirty) {
        {
          std::unique_lock lk(work_mu_);
          worker_sleeping_.store(true, kRel);
          std::atomic_thread_fence(std::memory_order_seq_cst);
          work_cv_.wait_for(lk, idle_wait, [&] {
            return finish_.load(kAcq) || unflushed() ||
                   full_buffer_waiters_ != 0 ||
                   (dirty && pending_durable_waiters_.load(kAcq) > 0);
          });
          worker_sleeping_.store(false, kRel);
        }
        idle_wait = (!unflushed() && pending_durable_waiters_.load(kAcq) == 0 &&
                     !finish_.load(kAcq))
                        ? std::min(idle_wait * 2, kIdleWaitCap)
                        : sync_interval_;
      }
      continue;
    }
    while (flushed_lsn_.load(kRlx) < buffered_lsn_.load(kAcq)) {
      {
        std::scoped_lock g(segment_mu_);
        const lsn_t fl = flushed_lsn_.load(kRlx),
                    buf = buffered_lsn_.load(kAcq);
        if (fl >= buf) {
          break;
        }
        const size_t fo = fl % buffer_.size(), bo = buf % buffer_.size();
        const size_t span =
            std::min((fo < bo ? bo : buffer_.size()) - fo,
                     segment_size_ - static_cast<size_t>(fl % segment_size_));
        const uint64_t seg = SegmentIndex(fl, segment_size_);
        if (seg < current_segment_ || (seg != current_segment_ &&
                                       RollToLocked(seg) != Status::kSuccess)) {
          SetFailed(seg < current_segment_ ? EIO : SafeErrno());
          return;
        }
        ssize_t n = 0;
        do {
          n = fixed_size_segments_
                  ? pf::Pwrite(dst_, buffer_.data() + fo, span,
                               static_cast<int64_t>(fl % segment_size_))
                  : pf::Write(dst_, buffer_.data() + fo, span);
        } while (n < 0 && errno == EINTR);
        if (n <= 0) {
          SetFailed(n < 0 ? errno : EIO);
          return;
        }
        flushed_lsn_.store(fl + static_cast<size_t>(n), kRel);
      }
      dirty = true;
    }
    {
      std::scoped_lock lk(work_mu_);
      if (full_buffer_waiters_ != 0) {
        work_cv_.notify_all();
      }
    }
    if ((dirty || durable_lsn_.load(kAcq) < flushed_lsn_.load(kRlx)) &&
        sync_due() && !sync_and_publish()) {
      return;
    }
  }
  {
    std::scoped_lock g(segment_mu_);
    if (failed_.load(kAcq)) {
      return;
    }
    if (dst_ < 0 || SyncSegment(false) != 0) {
      SetFailed(SafeErrno());
      return;
    }
  }
  AdvanceDurable(flushed_lsn_.load(kRlx));
  NotifyWorker();
}

}  // namespace tinylamb
