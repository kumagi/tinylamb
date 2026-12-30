/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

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

// Binary mode + close-on-exec (POSIX) / non-inheritable handle (Windows).
int OpenFile(const std::filesystem::path& path, OpenFlags flags,
             int mode = 0666);
// Do not retry EINTR: on Linux ::close already releases the fd.
int CloseFile(int fd);
void ReleaseFile(int fd);

// Writable unlinked temp file (O_TMPFILE / mkstemp+unlink / DELETE_ON_CLOSE).
int OpenUnlinkedTempFile(const std::filesystem::path& dir = {});
std::FILE* FdOpenStream(int fd, const char* mode);
int Dup2(int oldfd, int newfd);
int Dup(int fd);

ssize_t Write(int fd, const void* buf, size_t count);
ssize_t Pread(int fd, void* buf, size_t count, int64_t offset);
ssize_t Pwrite(int fd, const void* buf, size_t count, int64_t offset);

// Retries EINTR/short I/O. PreadAll returns 0=ok, 1=EOF, -1=error.
int WriteAll(int fd, const void* buf, size_t count);
int PreadAll(int fd, void* buf, size_t count, int64_t offset);
int PwriteAll(int fd, const void* buf, size_t count, int64_t offset,
              size_t* written_out = nullptr);

int ClearAppend(int fd);
int Truncate(int fd, int64_t length);
int FileSize(int fd, int64_t* size_out);
int TryLockExclusive(int fd);
int UnlockFile(int fd);
int SyncDirectory(const std::filesystem::path& dir);
int DataSync(int fd);

#ifdef __linux__
inline constexpr bool kSupportsAdviseDontNeed = true;
#else
inline constexpr bool kSupportsAdviseDontNeed = false;
#endif

void AdviseDontNeed(int fd, int64_t offset, int64_t length);
void SyncFileRangeWrite(int fd, int64_t offset, int64_t length) noexcept;
int Preallocate(int fd, int64_t size);

// Read-only memory mapping; 0-byte files succeed with non-null Data().
class MemoryMap {
 public:
  MemoryMap() = default;
  MemoryMap(const MemoryMap&) = delete;
  MemoryMap& operator=(const MemoryMap&) = delete;
  MemoryMap(MemoryMap&& other) noexcept;
  MemoryMap& operator=(MemoryMap&& other) noexcept;
  ~MemoryMap();

  int Open(const std::filesystem::path& path);
  // Map the open file even after its path was replaced. The caller owns fd
  // and may close it after this call.
  int OpenFd(int fd);
  void Close() noexcept;

  [[nodiscard]] bool IsValid() const noexcept { return valid_; }
  [[nodiscard]] const uint8_t* Data() const noexcept { return data_; }
  [[nodiscard]] size_t Size() const noexcept { return size_; }

  void AdviseSequential(size_t offset, size_t length) const noexcept;
  void AdviseWillNeed(size_t offset, size_t length) const noexcept;
  void AdviseRandom(size_t offset, size_t length) const noexcept;
  // Drops clean file-backed PTEs in [offset, offset + length) via POSIX
  // MADV_DONTNEED so RSS falls immediately. Safe because MemoryMap is strictly
  // a read-only PROT_READ/MAP_PRIVATE mapping over immutable bytes, so later
  // reads fault back identical bytes from the backing file. Never apply this
  // semantics to writable anonymous mappings. No-op on Windows.
  void AdviseDontNeed(size_t offset, size_t length) const noexcept;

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
