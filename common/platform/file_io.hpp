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

#ifndef TINYLAMB_COMMON_PLATFORM_FILE_IO_HPP
#define TINYLAMB_COMMON_PLATFORM_FILE_IO_HPP

#include <sys/types.h>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>

#include "common/platform/os.hpp"

namespace tinylamb::platform {

enum class OpenMode : uint8_t {
  kReadOnly = 0,
  kReadWrite = 1,
};

struct OpenFlags {
  OpenMode mode = OpenMode::kReadOnly;
  bool create = false;
  bool append = false;
  bool truncate = false;
};

// Opens `path` in binary mode with close-on-exec (non-inheritable handle on
// Windows) and full POSIX-like sharing (read/write/delete on Windows).
// POSIX applies `mode` and the process umask on creation. Windows uses the
// inherited filesystem ACL and the caller's Windows access token.
// Returns a file descriptor >= 0 on success, or -1 with errno set on failure.
int OpenFile(const std::filesystem::path& path, OpenFlags flags,
             int mode = 0666);

// Closes a descriptor returned by OpenFile / OpenUnlinkedTempFile.
// Direct wrapper around ::close / ::_close: on Linux ::close releases the
// descriptor even when returning EINTR, so callers must not retry CloseFile
// on EINTR (doing so could close a descriptor reused by another thread).
// Use ReleaseFile for best-effort cleanup paths.
int CloseFile(int fd);

// Best-effort close for cleanup paths (e.g. destructors) that cannot report an
// error to a caller. Calls CloseFile(fd) once without retrying EINTR (on Linux
// ::close already releases the fd on EINTR, so retrying could close a reused
// descriptor) and without a secondary CloseHandle() on Windows.
void ReleaseFile(int fd);

// Opens a writable, unlinked temporary file whose backing blocks are reclaimed
// automatically on CloseFile or process exit. If `dir` is empty, selects
// `std::filesystem::temp_directory_path()` (falling back to `.`).
// Linux uses `O_TMPFILE` with `mkstemp` + immediate `unlink` fallback;
// other POSIX uses `mkstemp` + `unlink`; Windows uses DELETE_ON_CLOSE.
// Returns fd >= 0 on success, or -1 with errno set on failure.
int OpenUnlinkedTempFile(const std::filesystem::path& dir = {});

// Wraps a descriptor from OpenFile / OpenUnlinkedTempFile in a stdio stream
// (`fdopen` on POSIX, `_fdopen` on Windows).  On success the returned stream
// owns the descriptor (fclose closes it); on failure the descriptor is
// closed and nullptr is returned with errno preserved.
std::FILE* FdOpenStream(int fd, const char* mode);

// Duplicates `oldfd` onto `newfd` (dup2 semantics: returns `newfd` on success
// and -1 with errno set on failure, even on Windows where _dup2 returns 0).
int Dup2(int oldfd, int newfd);

// Returns a new descriptor referring to the same open file description as
// `fd` (POSIX fcntl(F_DUPFD_CLOEXEC) / dup, Windows _dup). The returned
// descriptor stays valid even if `fd` is later closed or reused, which lets
// long-lived readers (e.g. lazy LSM range cursors) survive file-generation
// rotation. Returns the new fd (>= 0) on success, -1 with errno set on
// failure.
int Dup(int fd);

// Sequential write to `fd` (honors append mode if opened with append=true).
// Returns the number of bytes written, which may be less than `count` on a
// short write; check the result before assuming the whole buffer was persisted.
ssize_t Write(int fd, const void* buf, size_t count);

// Positional read/write without relying on the caller's stream state.
// Returns bytes transferred (0 at EOF for Pread), or -1 with errno set.
// Windows synchronous handles may advance the underlying sequential file
// pointer. Concurrent positional calls still use their own absolute offsets.
ssize_t Pread(int fd, void* buf, size_t count, int64_t offset);
ssize_t Pwrite(int fd, const void* buf, size_t count, int64_t offset);

// Retries EINTR and short transfers until `count` bytes complete.
// WriteAll / PwriteAll return 0 on success or -1 with errno set (EIO on 0-byte
// no-progress). PreadAll returns 0 on success, 1 on unexpected EOF, or -1 with
// errno set on syscall error.
int WriteAll(int fd, const void* buf, size_t count);
int PreadAll(int fd, void* buf, size_t count, int64_t offset);
int PwriteAll(int fd, const void* buf, size_t count, int64_t offset,
              size_t* written_out = nullptr);

// Clears O_APPEND on an open descriptor (no-op on Windows where Pwrite uses
// explicit OVERLAPPED offsets).
int ClearAppend(int fd);

// Resizes `fd` to `length` bytes (ftruncate / _chsize_s).
int Truncate(int fd, int64_t length);

// Queries the byte size of an open file descriptor (fstat / GetFileSizeEx).
int FileSize(int fd, int64_t* size_out);

// Non-blocking exclusive advisory lock on `fd` (flock(LOCK_EX|LOCK_NB) on
// POSIX; high-byte LockFileEx on Windows so normal file reads/writes on the
// same file are not blocked by mandatory byte-range checks). Sets
// errno = EWOULDBLOCK on contention.
int TryLockExclusive(int fd);
int UnlockFile(int fd);

// Flushes the directory entry metadata of `dir` to durable storage (open +
// fsync on POSIX; CreateFileW + FlushFileBuffers on Windows, so the durability
// guarantee applies on both platforms).
int SyncDirectory(const std::filesystem::path& dir);

// Makes the data (and the metadata needed to read it back) of `fd` durable.
// Linux: fdatasync(2). macOS: fcntl(F_FULLFSYNC), which, unlike fsync(2) on
// that platform, also flushes the drive's write cache; falls back to fsync(2)
// on file systems that reject F_FULLFSYNC. Windows: FlushFileBuffers.
// Retries EINTR. Returns 0 on success and -1 with errno set on failure.
int DataSync(int fd);

// Whether AdviseDontNeed actually reaches the kernel. Callers that would do
// extra work (opening files) only to issue the hint can skip it when false.
#ifdef __linux__
inline constexpr bool kSupportsAdviseDontNeed = true;
#else
inline constexpr bool kSupportsAdviseDontNeed = false;
#endif

// Best-effort hint that [offset, offset + length) of `fd` will not be read
// again soon (POSIX_FADV_DONTNEED). No-op where unsupported (macOS, Windows).
void AdviseDontNeed(int fd, int64_t offset, int64_t length);

// Best-effort hint that initiates asynchronous writeback of dirty pages in
// [offset, offset + length) of `fd` without waiting for completion
// (Linux sync_file_range(SYNC_FILE_RANGE_WRITE)). No-op where unsupported
// (macOS, Windows).
void SyncFileRangeWrite(int fd, int64_t offset, int64_t length) noexcept;

// Reserves backing storage for [0, size) of `fd` so later writes in that
// range cannot fail with ENOSPC. Returns 0 on success, including when the
// platform or file system has no preallocation primitive (the caller then
// falls back to writing the range explicitly); returns -1 with errno set on a
// real failure.
int Preallocate(int fd, int64_t size);

// Read-only memory mapping of an immutable file on disk.
// Mapping an empty (0-byte) file succeeds with IsValid() == true, Size() == 0,
// and a non-null Data() pointer so span construction is always well-defined.
class MemoryMap {
 public:
  MemoryMap() = default;
  MemoryMap(const MemoryMap&) = delete;
  MemoryMap& operator=(const MemoryMap&) = delete;
  MemoryMap(MemoryMap&& other) noexcept;
  MemoryMap& operator=(MemoryMap&& other) noexcept;
  ~MemoryMap();

  // Opens `path` read-only and maps its entire byte range into address space.
  // Returns 0 on success, or -1 with errno set on failure.
  int Open(const std::filesystem::path& path);

  // Releases any active mapping. Safe to call repeatedly.
  void Close() noexcept;

  [[nodiscard]] bool IsValid() const noexcept { return valid_; }
  [[nodiscard]] const uint8_t* Data() const noexcept { return data_; }
  [[nodiscard]] size_t Size() const noexcept { return size_; }

  // Best-effort kernel hints on [offset, offset + length) of the mapping.
  void AdviseSequential(size_t offset, size_t length) const noexcept;
  void AdviseWillNeed(size_t offset, size_t length) const noexcept;
  void AdviseRandom(size_t offset, size_t length) const noexcept;

 private:
  const uint8_t* data_ = nullptr;
  size_t size_ = 0;
  bool valid_ = false;
#ifdef TINYLAMB_OS_WINDOWS
  void* mapping_handle_ = nullptr;
#endif
};

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_FILE_IO_HPP
