/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_SERVER_CLI_UTIL_HPP
#define TINYLAMB_SERVER_CLI_UTIL_HPP

#include <cerrno>
#include <string>
#include <utility>

#include "common/platform/os.hpp"

#ifdef TINYLAMB_OS_POSIX
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace tinylamb::cli {

// Strips a trailing ".db" suffix so passing "fresh.db" opens fresh.db +
// fresh.log rather than fresh.db.db + fresh.db.log.
[[nodiscard]] inline std::string NormalizeDatabasePrefix(std::string path) {
  if (path.size() > 3 && path.ends_with(".db") &&
      path[path.size() - 4] != '/' && path[path.size() - 4] != '\\') {
    path.resize(path.size() - 3);
  }
  return path;
}

struct StdioSanitizationResult {
  bool ok = true;
  bool stdout_initially_closed = false;
  bool have_stdout_identity = false;
#ifdef TINYLAMB_OS_POSIX
  dev_t stdout_dev = 0;
  ino_t stdout_ino = 0;
#endif
};

// Binds any closed standard descriptor (0/1/2) to /dev/null before opening
// database files so fd 0/1/2 cannot be reused for <db>.db, and snapshots
// stdout's (dev, ino) when open.
[[nodiscard]] inline StdioSanitizationResult SanitizeStandardFds() {
  StdioSanitizationResult result;
#ifdef TINYLAMB_OS_POSIX
  for (const int fd : {STDIN_FILENO, STDOUT_FILENO, STDERR_FILENO}) {
    if (::fcntl(fd, F_GETFD) == -1 && errno == EBADF) {
      if (fd == STDOUT_FILENO) {
        result.stdout_initially_closed = true;
      }
      const int flags = (fd == STDIN_FILENO) ? O_RDONLY : O_WRONLY;
      int null_fd = -1;
      do {
        null_fd = ::open("/dev/null", flags);
      } while (null_fd < 0 && errno == EINTR);
      if (null_fd < 0) {
        result.ok = false;
        return result;
      }
      if (null_fd != fd) {
        int dup_rc = -1;
        do {
          dup_rc = ::dup2(null_fd, fd);
        } while (dup_rc < 0 && errno == EINTR);
        ::close(null_fd);
        if (dup_rc < 0) {
          result.ok = false;
          return result;
        }
      }
    }
  }
  if (!result.stdout_initially_closed) {
    struct stat st{};
    if (::fstat(STDOUT_FILENO, &st) == 0) {
      result.have_stdout_identity = true;
      result.stdout_dev = st.st_dev;
      result.stdout_ino = st.st_ino;
    }
  }
#endif
  return result;
}

[[nodiscard]] inline bool StdoutIdentityMatches(
    const StdioSanitizationResult& initial) {
#ifdef TINYLAMB_OS_POSIX
  if (initial.stdout_initially_closed) {
    return false;
  }
  if (!initial.have_stdout_identity) {
    return true;
  }
  struct stat current{};
  if (::fstat(STDOUT_FILENO, &current) != 0) {
    return false;
  }
  return current.st_dev == initial.stdout_dev &&
         current.st_ino == initial.stdout_ino;
#else
  (void)initial;
  return true;
#endif
}

}  // namespace tinylamb::cli

#endif  // TINYLAMB_SERVER_CLI_UTIL_HPP
