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

#include "common/platform/file_io.hpp"

#include <fcntl.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <string>
#include <system_error>
#include <utility>

#include "common/platform/os.hpp"
#include "common/scope_exit.hpp"

#ifdef TINYLAMB_OS_WINDOWS
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <io.h>
#include <windows.h>
#else
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace tinylamb::platform {

#ifdef TINYLAMB_OS_WINDOWS
namespace {

constexpr DWORD kShareAll =
    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;

int MapWin32ErrorToErrno(DWORD err) {
  static constexpr std::array<std::pair<DWORD, int>, 12> kMap{
      {{ERROR_FILE_NOT_FOUND, ENOENT},
       {ERROR_PATH_NOT_FOUND, ENOENT},
       {ERROR_ACCESS_DENIED, EACCES},
       {ERROR_SHARING_VIOLATION, EACCES},
       {ERROR_LOCK_VIOLATION, EWOULDBLOCK},
       {ERROR_FILE_EXISTS, EEXIST},
       {ERROR_ALREADY_EXISTS, EEXIST},
       {ERROR_TOO_MANY_OPEN_FILES, EMFILE},
       {ERROR_INVALID_HANDLE, EBADF},
       {ERROR_DISK_FULL, ENOSPC},
       {ERROR_HANDLE_DISK_FULL, ENOSPC},
       {ERROR_INVALID_PARAMETER, EINVAL}}};
  for (const auto& [win_err, posix_err] : kMap) {
    if (win_err == err) {
      return posix_err;
    }
  }
  return EIO;
}

int WinFail(DWORD err) {
  errno = MapWin32ErrorToErrno(err);
  return -1;
}

SECURITY_ATTRIBUTES PrivateSecurityAttrs() {
  SECURITY_ATTRIBUTES sa{};
  sa.nLength = sizeof(sa);
  sa.bInheritHandle = FALSE;
  return sa;
}

HANDLE WinHandleFromFd(int fd) {
  const intptr_t raw = ::_get_osfhandle(fd);
  if (raw == -1) {
    errno = EBADF;
    return INVALID_HANDLE_VALUE;
  }
  return reinterpret_cast<HANDLE>(raw);
}

OVERLAPPED MakeOverlapped(uint64_t offset) {
  OVERLAPPED ov{};
  ov.Offset = static_cast<DWORD>(offset & 0xffffffffULL);
  ov.OffsetHigh = static_cast<DWORD>(offset >> 32);
  return ov;
}

int WrapOsfHandle(HANDLE h, int crt_flags) {
  const int fd = ::_open_osfhandle(reinterpret_cast<intptr_t>(h), crt_flags);
  if (fd < 0) {
    ::CloseHandle(h);
    errno = EMFILE;
  }
  return fd;
}

ssize_t WinPositionalIo(int fd, bool is_write, void* read_buf,
                        const void* write_buf, size_t count, int64_t offset) {
  if (offset < 0) {
    errno = EINVAL;
    return -1;
  }
  HANDLE h = WinHandleFromFd(fd);
  if (h == INVALID_HANDLE_VALUE) {
    return -1;
  }
  OVERLAPPED ov = MakeOverlapped(static_cast<uint64_t>(offset));
  const auto chunk = static_cast<DWORD>(
      std::min<size_t>(count, static_cast<size_t>(0x7fffffffU)));
  DWORD transferred = 0;
  if (is_write) {
    if (!::WriteFile(h, write_buf, chunk, &transferred, &ov)) {
      const DWORD err = ::GetLastError();
      errno = (err == ERROR_ACCESS_DENIED) ? EBADF : MapWin32ErrorToErrno(err);
      return -1;
    }
  } else if (!::ReadFile(h, read_buf, chunk, &transferred, &ov)) {
    const DWORD err = ::GetLastError();
    return err == ERROR_HANDLE_EOF ? 0 : WinFail(err);
  }
  return static_cast<ssize_t>(transferred);
}

int FlushAndClose(HANDLE h) {
  if (h == INVALID_HANDLE_VALUE) {
    return WinFail(::GetLastError());
  }
  const BOOL ok = ::FlushFileBuffers(h);
  const DWORD err = ok ? 0 : ::GetLastError();
  ::CloseHandle(h);
  return ok ? 0 : WinFail(err);
}

int WinLockOp(int fd, bool lock) {
  HANDLE h = WinHandleFromFd(fd);
  if (h == INVALID_HANDLE_VALUE) {
    return -1;
  }
  OVERLAPPED ov = MakeOverlapped(uint64_t{0x7fffffffU} << 32);
  const BOOL ok =
      lock
          ? ::LockFileEx(h, LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
                         0, 1, 0, &ov)
          : ::UnlockFileEx(h, 0, 1, 0, &ov);
  return ok ? 0 : WinFail(::GetLastError());
}

}  // namespace
#else
namespace {

template <typename Fn>
auto RetryEintr(Fn&& fn) {
  for (;;) {
    const auto rc = fn();
    if (rc >= 0 || errno != EINTR) {
      return rc;
    }
  }
}

}  // namespace
#endif

namespace {

template <typename StepFn>
int TransferAll(size_t count, bool eof_is_error, size_t* done_out,
                StepFn&& step) {
  size_t done = 0;
  int rc = 0;
  while (done < count) {
    const ssize_t n = step(done, count - done);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      rc = -1;
      break;
    }
    if (n == 0) {
      if (eof_is_error) {
        errno = EIO;
        rc = -1;
      } else {
        rc = 1;
      }
      break;
    }
    done += static_cast<size_t>(n);
  }
  if (done_out != nullptr) {
    *done_out = done;
  }
  return rc;
}

}  // namespace

void ReleaseFile(int fd) {
  // Do not retry EINTR: on Linux ::close already releases the descriptor.
  if (fd >= 0) {
    (void)CloseFile(fd);
  }
}

int OpenUnlinkedTempFile(const std::filesystem::path& dir) {
  std::filesystem::path target_dir = dir;
  if (target_dir.empty()) {
    std::error_code ec;
    target_dir = std::filesystem::temp_directory_path(ec);
    if (ec || target_dir.empty()) {
      target_dir = ".";
    }
  }
#ifdef TINYLAMB_OS_WINDOWS
  static std::atomic<uint64_t> counter{0};
  const DWORD pid = ::GetCurrentProcessId();
  SECURITY_ATTRIBUTES sa = PrivateSecurityAttrs();
  HANDLE h = INVALID_HANDLE_VALUE;
  for (int attempt = 0; attempt < 64; ++attempt) {
    const uint64_t seq = counter.fetch_add(1, std::memory_order_relaxed);
    const std::filesystem::path tmp_path =
        target_dir / ("tinylamb_tmp_" + std::to_string(pid) + "_" +
                      std::to_string(seq) + ".tmp");
    h = ::CreateFileW(tmp_path.c_str(), GENERIC_READ | GENERIC_WRITE, kShareAll,
                      &sa, CREATE_NEW,
                      FILE_ATTRIBUTE_TEMPORARY | FILE_FLAG_DELETE_ON_CLOSE,
                      nullptr);
    if (h != INVALID_HANDLE_VALUE) {
      break;
    }
    const DWORD err = ::GetLastError();
    if (err != ERROR_FILE_EXISTS || attempt == 63) {
      return WinFail(err);
    }
  }
  return WrapOsfHandle(h, _O_BINARY | _O_NOINHERIT);
#else
#if defined(__linux__) && defined(O_TMPFILE)
  const int tmp_fd = RetryEintr([&] {
    return ::open(target_dir.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, 0600);
  });
  if (tmp_fd >= 0) {
    return tmp_fd;
  }
  // Keep the true failure reason if mkstemp fallback also fails.
  const int tmpfile_errno = errno;
#endif
  std::string tmpl;
  const int fd = RetryEintr([&] {
    tmpl = (target_dir / "tinylamb_tmp_XXXXXX").string();
#ifdef __linux__
    return ::mkostemp(tmpl.data(), O_CLOEXEC);
#else
    return ::mkstemp(tmpl.data());
#endif
  });
  if (fd < 0) {
#if defined(__linux__) && defined(O_TMPFILE)
    if (tmpfile_errno != EOPNOTSUPP && tmpfile_errno != EISDIR &&
        tmpfile_errno != ENOTDIR && tmpfile_errno != EINVAL &&
        tmpfile_errno != ENOSYS) {
      errno = tmpfile_errno;
    }
#endif
    return -1;
  }
#ifndef __linux__
  const int fd_flags = ::fcntl(fd, F_GETFD);
  if (fd_flags < 0 || ::fcntl(fd, F_SETFD, fd_flags | FD_CLOEXEC) != 0) {
    const int saved = errno;
    (void)::close(fd);
    ::remove(tmpl.c_str());  // NOLINT(cert-err33-c)
    errno = saved;
    return -1;
  }
#endif
  if (::unlink(tmpl.c_str()) != 0) {
    const int saved = errno;
    (void)::close(fd);
    errno = saved != 0 ? saved : EIO;
    return -1;
  }
  return fd;
#endif
}

std::FILE* FdOpenStream(int fd, const char* mode) {
  if (fd < 0) {
    errno = EBADF;
    return nullptr;
  }
#ifdef TINYLAMB_OS_WINDOWS
  std::FILE* file = ::_fdopen(fd, mode);
#else
  std::FILE* file = ::fdopen(fd, mode);
#endif
  if (file == nullptr) {
    const int saved = errno;
    ReleaseFile(fd);
    errno = saved;
  }
  return file;
}

#ifdef TINYLAMB_OS_WINDOWS

int OpenFile(const std::filesystem::path& path, OpenFlags flags, int /*mode*/) {
  const bool writable = flags.mode == OpenMode::kReadWrite;
  SECURITY_ATTRIBUTES sa = PrivateSecurityAttrs();
  const DWORD creation =
      flags.create ? (flags.truncate ? CREATE_ALWAYS : OPEN_ALWAYS)
                   : (flags.truncate ? TRUNCATE_EXISTING : OPEN_EXISTING);
  HANDLE h = ::CreateFileW(
      path.c_str(), writable ? (GENERIC_READ | GENERIC_WRITE) : GENERIC_READ,
      kShareAll, &sa, creation, FILE_ATTRIBUTE_NORMAL, nullptr);
  if (h == INVALID_HANDLE_VALUE) {
    return WinFail(::GetLastError());
  }
  return WrapOsfHandle(h, _O_BINARY | _O_NOINHERIT |
                              (writable ? 0 : _O_RDONLY) |
                              (flags.append ? _O_APPEND : 0));
}

int CloseFile(int fd) { return ::_close(fd); }
int Dup2(int oldfd, int newfd) {
  return ::_dup2(oldfd, newfd) == 0 ? newfd : -1;
}
int Dup(int fd) { return ::_dup(fd); }
int ClearAppend(int /*fd*/) { return 0; }
int TryLockExclusive(int fd) { return WinLockOp(fd, /*lock=*/true); }
int UnlockFile(int fd) { return WinLockOp(fd, /*lock=*/false); }

ssize_t Write(int fd, const void* buf, size_t count) {
  // _write takes unsigned int; loop so writes > INT_MAX are not truncated.
  const auto* bytes = static_cast<const unsigned char*>(buf);
  size_t written = 0;
  while (written < count) {
    const auto capped = static_cast<unsigned int>(
        std::min<size_t>(count - written, static_cast<size_t>(INT_MAX)));
    const int r = ::_write(fd, bytes + written, capped);
    if (r <= 0) {
      if (r == 0) {
        errno = EIO;
      } else if (errno == EACCES) {
        errno = EBADF;
      }
      return written == 0 ? -1 : static_cast<ssize_t>(written);
    }
    written += static_cast<size_t>(r);
  }
  return static_cast<ssize_t>(written);
}

ssize_t Pread(int fd, void* buf, size_t count, int64_t offset) {
  return WinPositionalIo(fd, /*is_write=*/false, buf, nullptr, count, offset);
}

ssize_t Pwrite(int fd, const void* buf, size_t count, int64_t offset) {
  return WinPositionalIo(fd, /*is_write=*/true, nullptr, buf, count, offset);
}

int Truncate(int fd, int64_t length) {
  if (const errno_t err = ::_chsize_s(fd, length); err != 0) {
    errno = err;
    return -1;
  }
  return 0;
}

int FileSize(int fd, int64_t* size_out) {
  HANDLE h = WinHandleFromFd(fd);
  if (h == INVALID_HANDLE_VALUE) {
    return -1;
  }
  LARGE_INTEGER li{};
  if (!::GetFileSizeEx(h, &li)) {
    return WinFail(::GetLastError());
  }
  *size_out = static_cast<int64_t>(li.QuadPart);
  return 0;
}

int SyncDirectory(const std::filesystem::path& dir) {
  return FlushAndClose(::CreateFileW(dir.c_str(), GENERIC_READ | GENERIC_WRITE,
                                     kShareAll, nullptr, OPEN_EXISTING,
                                     FILE_FLAG_BACKUP_SEMANTICS, nullptr));
}

int DataSync(int fd) {
  HANDLE h = WinHandleFromFd(fd);
  if (h == INVALID_HANDLE_VALUE) {
    return -1;
  }
  if (::FlushFileBuffers(h)) {
    return 0;
  }
  const DWORD err = ::GetLastError();
  if (err != ERROR_ACCESS_DENIED) {
    return WinFail(err);
  }
  // Reopen the same file object with write access for FlushFileBuffers.
  return FlushAndClose(::ReOpenFile(h, GENERIC_WRITE, kShareAll, 0));
}

#else  // POSIX

int OpenFile(const std::filesystem::path& path, OpenFlags flags, int mode) {
  const int os_flags =
      O_CLOEXEC | (flags.mode == OpenMode::kReadWrite ? O_RDWR : O_RDONLY) |
      (flags.create ? O_CREAT : 0) | (flags.append ? O_APPEND : 0) |
      (flags.truncate ? O_TRUNC : 0);
  return RetryEintr([&] { return ::open(path.c_str(), os_flags, mode); });
}

int CloseFile(int fd) { return ::close(fd); }
int Dup2(int oldfd, int newfd) { return ::dup2(oldfd, newfd); }
int Dup(int fd) { return ::fcntl(fd, F_DUPFD_CLOEXEC, 0); }
int TryLockExclusive(int fd) { return ::flock(fd, LOCK_EX | LOCK_NB); }
int UnlockFile(int fd) { return ::flock(fd, LOCK_UN); }

ssize_t Write(int fd, const void* buf, size_t count) {
  return ::write(fd, buf, count);
}

ssize_t Pread(int fd, void* buf, size_t count, int64_t offset) {
  return ::pread(fd, buf, count, static_cast<off_t>(offset));
}

ssize_t Pwrite(int fd, const void* buf, size_t count, int64_t offset) {
  return ::pwrite(fd, buf, count, static_cast<off_t>(offset));
}

int ClearAppend(int fd) {
  const int flags = ::fcntl(fd, F_GETFL);
  return flags < 0 ? -1 : ::fcntl(fd, F_SETFL, flags & ~O_APPEND);
}

int Truncate(int fd, int64_t length) {
  return ::ftruncate(fd, static_cast<off_t>(length));
}

int FileSize(int fd, int64_t* size_out) {
  struct stat st{};
  if (::fstat(fd, &st) != 0) {
    return -1;
  }
  *size_out = static_cast<int64_t>(st.st_size);
  return 0;
}

int SyncDirectory(const std::filesystem::path& dir) {
  const int dir_fd = ::open(dir.c_str(), O_RDONLY | O_CLOEXEC | O_DIRECTORY);
  if (dir_fd < 0) {
    return -1;
  }
  const int rc = RetryEintr([&] { return ::fsync(dir_fd); });
  const int saved = errno;
  const int close_rc = ::close(dir_fd);
  if (rc != 0) {
    errno = saved;
    return -1;
  }
  return close_rc == 0 ? 0 : -1;
}

int DataSync(int fd) {
#ifdef __APPLE__
  int rc = RetryEintr([&] { return ::fcntl(fd, F_FULLFSYNC); });
  if (rc < 0 && (errno == ENOTSUP || errno == EINVAL || errno == ENOTTY)) {
    rc = RetryEintr([&] { return ::fsync(fd); });
  }
  return rc;
#else
  return RetryEintr([&] { return ::fdatasync(fd); });
#endif
}

#endif  // TINYLAMB_OS_WINDOWS

int WriteAll(int fd, const void* buf, size_t count) {
  const auto* p = static_cast<const char*>(buf);
  return TransferAll(
      count, /*eof_is_error=*/true, nullptr,
      [&](size_t done, size_t rem) { return Write(fd, p + done, rem); });
}

int PreadAll(int fd, void* buf, size_t count, int64_t offset) {
  auto* p = static_cast<char*>(buf);
  return TransferAll(
      count, /*eof_is_error=*/false, nullptr, [&](size_t done, size_t rem) {
        return Pread(fd, p + done, rem, offset + static_cast<int64_t>(done));
      });
}

int PwriteAll(int fd, const void* buf, size_t count, int64_t offset,
              size_t* written_out) {
  const auto* p = static_cast<const char*>(buf);
  return TransferAll(
      count, /*eof_is_error=*/true, written_out, [&](size_t done, size_t rem) {
        return Pwrite(fd, p + done, rem, offset + static_cast<int64_t>(done));
      });
}

void SyncFileRangeWrite(int fd, int64_t offset, int64_t length) noexcept {
  if (fd < 0 || offset < 0 || length <= 0) {
    return;
  }
#if defined(TINYLAMB_OS_LINUX) && defined(SYNC_FILE_RANGE_WRITE)
  // POSIX_FADV_DONTNEED ignores dirty pages on Linux; kick off async writeback.
  (void)::sync_file_range(fd, offset, length, SYNC_FILE_RANGE_WRITE);
#endif
}

#ifdef __linux__
void AdviseDontNeed(int fd, int64_t offset, int64_t length) {
  (void)::posix_fadvise(fd, static_cast<off_t>(offset),
                        static_cast<off_t>(length), POSIX_FADV_DONTNEED);
}

int Preallocate(int fd, int64_t size) {
  int allocated = 0;
  for (int retries = 0; retries < 8; ++retries) {
    allocated = ::posix_fallocate(fd, 0, static_cast<off_t>(size));
    if (allocated != EINTR) {
      break;
    }
  }
  // Only "unsupported by filesystem" is benign; EINVAL must surface.
  if (allocated != 0 && allocated != EOPNOTSUPP && allocated != ENOSYS) {
    errno = allocated;
    return -1;
  }
  return 0;
}
#else
void AdviseDontNeed(int /*fd*/, int64_t /*offset*/, int64_t /*length*/) {}
// macOS F_PREALLOCATE does not extend the file and is widely unsupported;
// callers materialize the range with explicit writes.
int Preallocate(int /*fd*/, int64_t /*size*/) { return 0; }
#endif

namespace {
constexpr uint8_t kEmptyMapByte = 0;

#ifndef TINYLAMB_OS_WINDOWS
void AdviseMemoryRange(const uint8_t* base, size_t map_size, size_t offset,
                       size_t length, int advice) noexcept {
  if (base == nullptr || map_size == 0 || offset >= map_size || length == 0) {
    return;
  }
  const size_t clamped_len = std::min(length, map_size - offset);
  static const size_t page_size = [] {
    const long raw_page = ::sysconf(_SC_PAGESIZE);
    return raw_page > 0 ? static_cast<size_t>(raw_page)
                        : static_cast<size_t>(4096);
  }();
  const size_t aligned_offset = offset - (offset % page_size);
  // clamped_len already ends at or before map_size, so extending the start
  // down to the page boundary keeps the advised range inside the mapping:
  // aligned_offset + aligned_len == offset + clamped_len <= map_size.
  const size_t aligned_end = offset + clamped_len;
  const size_t aligned_len = aligned_end - aligned_offset;
  // POSIX madvise takes non-const void* even for read-only mappings.
  // NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast)
  (void)::madvise(const_cast<uint8_t*>(base + aligned_offset), aligned_len,
                  advice);
}
#endif
}  // namespace

MemoryMap::MemoryMap(MemoryMap&& other) noexcept { *this = std::move(other); }

MemoryMap& MemoryMap::operator=(MemoryMap&& other) noexcept {
  if (this != &other) {
    Close();
    data_ = std::exchange(other.data_, nullptr);
    size_ = std::exchange(other.size_, 0);
    valid_ = std::exchange(other.valid_, false);
#ifdef TINYLAMB_OS_WINDOWS
    mapping_handle_ = std::exchange(other.mapping_handle_, nullptr);
#endif
  }
  return *this;
}

MemoryMap::~MemoryMap() { Close(); }

int MemoryMap::Open(const std::filesystem::path& path) {
  Close();
  const int fd = OpenFile(path, {.mode = OpenMode::kReadOnly});
  if (fd < 0) {
    return -1;
  }
  ScopeExit close_fd([fd] {
    const int saved = errno;
    (void)CloseFile(fd);
    errno = saved;
  });
  int64_t file_size = 0;
  if (FileSize(fd, &file_size) != 0) {
    if (errno == 0) {
      errno = EIO;
    }
    return -1;
  }
  if (file_size < 0) {
    errno = EIO;
    return -1;
  }
  if (static_cast<uint64_t>(file_size) >
      static_cast<uint64_t>(std::numeric_limits<size_t>::max())) {
    errno = EOVERFLOW;
    return -1;
  }
  if (file_size == 0) {
    data_ = &kEmptyMapByte;
    size_ = 0;
    valid_ = true;
    return 0;
  }
  const auto map_size = static_cast<size_t>(file_size);
#ifdef TINYLAMB_OS_WINDOWS
  HANDLE h = WinHandleFromFd(fd);
  if (h == INVALID_HANDLE_VALUE) {
    return -1;
  }
  HANDLE mapping =
      ::CreateFileMappingW(h, nullptr, PAGE_READONLY, 0, 0, nullptr);
  if (mapping == nullptr) {
    return WinFail(::GetLastError());
  }
  void* view = ::MapViewOfFile(mapping, FILE_MAP_READ, 0, 0, map_size);
  if (view == nullptr) {
    const DWORD view_err = ::GetLastError();
    ::CloseHandle(mapping);
    return WinFail(view_err);
  }
  mapping_handle_ = mapping;
  data_ = static_cast<const uint8_t*>(view);
#else
  void* addr = ::mmap(nullptr, map_size, PROT_READ, MAP_PRIVATE, fd, 0);
  if (addr == MAP_FAILED) {
    return -1;
  }
  data_ = static_cast<const uint8_t*>(addr);
#endif
  size_ = map_size;
  valid_ = true;
  return 0;
}

void MemoryMap::Close() noexcept {
  if (!valid_) {
    return;
  }
  if (size_ > 0 && data_ != nullptr) {
#ifdef TINYLAMB_OS_WINDOWS
    (void)::UnmapViewOfFile(data_);
    if (mapping_handle_ != nullptr) {
      ::CloseHandle(static_cast<HANDLE>(mapping_handle_));
      mapping_handle_ = nullptr;
    }
#else
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast)
    (void)::munmap(const_cast<uint8_t*>(data_), size_);
#endif
  }
  data_ = nullptr;
  size_ = 0;
  valid_ = false;
}

#ifdef TINYLAMB_OS_WINDOWS
void MemoryMap::AdviseSequential(size_t /*offset*/,
                                 size_t /*length*/) const noexcept {}
void MemoryMap::AdviseWillNeed(size_t /*offset*/,
                               size_t /*length*/) const noexcept {}
void MemoryMap::AdviseRandom(size_t /*offset*/,
                             size_t /*length*/) const noexcept {}
#else
void MemoryMap::AdviseSequential(size_t offset, size_t length) const noexcept {
  AdviseMemoryRange(data_, size_, offset, length, MADV_SEQUENTIAL);
}
void MemoryMap::AdviseWillNeed(size_t offset, size_t length) const noexcept {
  AdviseMemoryRange(data_, size_, offset, length, MADV_WILLNEED);
}
void MemoryMap::AdviseRandom(size_t offset, size_t length) const noexcept {
  AdviseMemoryRange(data_, size_, offset, length, MADV_RANDOM);
}
#endif

}  // namespace tinylamb::platform
