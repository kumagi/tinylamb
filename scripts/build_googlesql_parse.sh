#!/usr/bin/env bash
# Builds a native, parser-only `execute_query` binary from upstream
# `google/googlesql` (pinned to TINYLAMB_GOOGLESQL_VERSION, default 2026.7.2)
# with built-in zero-fork Unix-domain socket daemon mode (`--zygote_sock` /
# `GOOGLESQL_ZYGOTE_SOCK`).
#
# Why this exists:
#   1. Upstream GoogleSQL releases do not ship a Linux aarch64 binary.
#   2. Upstream's `//googlesql/tools/execute_query:execute_query` links the full
#      analyzer, reference evaluator, scripting engine, and 1,500+ builtin
#      function signatures (`AddBuiltinFunctionsAndTypes`), all of which are
#      unreachable when invoked with `--mode=parse`.
#   3. Linking only `//googlesql/parser:parser` + `//googlesql/public:parse_helpers`
#      and serving `GOOGLESQL_ZYGOTE_SOCK` in-process (zero `fork()`, zero
#      `qemu-x86_64`) speeds up SQL parsing on ARM64 (Neoverse-N1) from
#      ~83.3 ms/parse (QEMU + libzygote) to ~0.21 ms/parse (388x speedup).
#
# Usage:
#   scripts/build_googlesql_parse.sh [output_binary_path]

set -euo pipefail

GOOGLESQL_VERSION="${TINYLAMB_GOOGLESQL_VERSION:-2026.7.2}"
OUT_BIN="${1:-/tmp/execute_query_native}"
if [[ "${OUT_BIN}" != /* ]]; then
  OUT_BIN="${PWD}/${OUT_BIN}"
fi
SRC_DIR="${TINYLAMB_GOOGLESQL_SRC_DIR:-/tmp/googlesql-${GOOGLESQL_VERSION}}"
if [[ "${SRC_DIR}" != /* ]]; then
  SRC_DIR="${PWD}/${SRC_DIR}"
fi
BAZEL_BIN_OVERRIDE="${BAZEL_BIN:-}"
if [[ -n "${BAZEL_BIN_OVERRIDE}" && "${BAZEL_BIN_OVERRIDE}" == */* && "${BAZEL_BIN_OVERRIDE}" != /* ]]; then
  BAZEL_BIN_OVERRIDE="${PWD}/${BAZEL_BIN_OVERRIDE}"
fi

BAZELISK_TMP=""
cleanup_tmp() {
  if [[ -n "${BAZELISK_TMP:-}" ]]; then
    rm -f -- "${BAZELISK_TMP}"
  fi
}
trap cleanup_tmp EXIT

OS="$(uname -s)"
ARCH="$(uname -m)"
if [[ -n "${BAZEL_BIN_OVERRIDE}" ]]; then
  if [[ ! -f "${BAZEL_BIN_OVERRIDE}" || ! -x "${BAZEL_BIN_OVERRIDE}" ]]; then
    echo "[build_googlesql_parse] ERROR: BAZEL_BIN='${BAZEL_BIN_OVERRIDE}' is not an executable file" >&2
    exit 1
  fi
  BAZEL_BIN="${BAZEL_BIN_OVERRIDE}"
elif command -v bazelisk >/dev/null 2>&1; then
  BAZEL_BIN="$(command -v bazelisk)"
elif command -v bazel >/dev/null 2>&1; then
  BAZEL_BIN="$(command -v bazel)"
else
  BAZEL_BIN="${XDG_CACHE_HOME:-${HOME}/.cache}/tinylamb/bazelisk-v1.25.0"
  case "${OS}-${ARCH}" in
    Linux-aarch64|Linux-arm64)   BAZELISK_ASSET="bazelisk-linux-arm64" ;;
    Linux-x86_64|Linux-amd64)    BAZELISK_ASSET="bazelisk-linux-amd64" ;;
    Darwin-arm64|Darwin-aarch64) BAZELISK_ASSET="bazelisk-darwin-arm64" ;;
    Darwin-x86_64|Darwin-amd64)  BAZELISK_ASSET="bazelisk-darwin-amd64" ;;
    *) echo "Unsupported platform: ${OS}-${ARCH}" >&2; exit 1 ;;
  esac
  # T2909: every other fetched artifact in this repo is hash- or commit-
  # pinned (GoogleTest, GoogleSQL binaries, TPC-H dbgen).  Pin bazelisk
  # the same way: both cached and freshly downloaded binaries are
  # SHA256-verified before execution (v1.25.0 release assets, re-fetched 2026-11).
  case "${BAZELISK_ASSET}" in
    bazelisk-linux-amd64)  BAZELISK_SHA256="fd8fdff418a1758887520fa42da7e6ae39aefc788cf5e7f7bb8db6934d279fc4" ;;
    bazelisk-linux-arm64)  BAZELISK_SHA256="4c8d966e40ac2c4efcc7f1a5a5cceef2c0a2f16b957e791fa7a867cce31e8fcb" ;;
    bazelisk-darwin-amd64) BAZELISK_SHA256="0af019eeb642fa70744419d02aa32df55e6e7a084105d49fb26801a660aa56d3" ;;
    bazelisk-darwin-arm64) BAZELISK_SHA256="b13dd89c6ecd90944ca3539f5a2c715a18f69b7458878c471a902a8e482ceb4b" ;;
    *) echo "No pinned SHA256 for ${BAZELISK_ASSET}" >&2; exit 1 ;;
  esac
  if command -v sha256sum >/dev/null 2>&1; then
    BAZELISK_HASHER=(sha256sum)
  elif command -v shasum >/dev/null 2>&1; then
    BAZELISK_HASHER=(shasum -a 256)
  else
    echo "[build_googlesql_parse] need sha256sum or shasum to verify bazelisk" >&2
    exit 1
  fi
  need_download=1
  if [[ -f "${BAZEL_BIN}" && ! -L "${BAZEL_BIN}" && -x "${BAZEL_BIN}" ]]; then
    CACHED_SHA256="$("${BAZELISK_HASHER[@]}" "${BAZEL_BIN}" | cut -d' ' -f1)"
    if [[ "${CACHED_SHA256}" == "${BAZELISK_SHA256}" ]]; then
      need_download=0
    else
      echo "[build_googlesql_parse] Cached ${BAZEL_BIN} SHA256 mismatch (got ${CACHED_SHA256}); re-downloading." >&2
    fi
  fi
  if [[ "${need_download}" -eq 1 ]]; then
    echo "[build_googlesql_parse] Downloading ${BAZELISK_ASSET} to ${BAZEL_BIN} ..."
    mkdir -p -- "$(dirname -- "${BAZEL_BIN}")"
    BAZELISK_TMP="${BAZEL_BIN}.download.$$"
    curl -fsSL "https://github.com/bazelbuild/bazelisk/releases/download/v1.25.0/${BAZELISK_ASSET}" -o "${BAZELISK_TMP}"
    ACTUAL_SHA256="$("${BAZELISK_HASHER[@]}" "${BAZELISK_TMP}" | cut -d' ' -f1)"
    if [[ "${ACTUAL_SHA256}" != "${BAZELISK_SHA256}" ]]; then
      echo "[build_googlesql_parse] bazelisk SHA256 mismatch: got ${ACTUAL_SHA256}, expected ${BAZELISK_SHA256}" >&2
      exit 1
    fi
    chmod +x "${BAZELISK_TMP}"
    mv -f "${BAZELISK_TMP}" "${BAZEL_BIN}"
    BAZELISK_TMP=""
  fi
fi

# A failed clone can leave an empty/partial directory behind; require a real
# checkout (supporting both regular .git directories and worktree/submodule
# .git files) before skipping the clone.
if [[ ! -e "${SRC_DIR}/.git" ]]; then
  echo "[build_googlesql_parse] Cloning google/googlesql@${GOOGLESQL_VERSION} into ${SRC_DIR} ..."
  git clone --depth 1 --branch "${GOOGLESQL_VERSION}" https://github.com/google/googlesql.git "${SRC_DIR}"
fi

if ! git -C "${SRC_DIR}" rev-parse --verify HEAD >/dev/null 2>&1 ||
   [[ ! -f "${SRC_DIR}/MODULE.bazel" || ! -f "${SRC_DIR}/googlesql/tools/execute_query/BUILD" ]]; then
  echo "[build_googlesql_parse] ERROR: ${SRC_DIR} appears to be a partial or corrupted git checkout (missing HEAD or expected build files). Remove ${SRC_DIR} and re-run." >&2
  exit 1
fi

# The script declares a pinned version, so verify a pre-existing / externally
# supplied checkout actually matches it before overwriting and building it.
if [[ -e "${SRC_DIR}/.git" ]]; then
  # Only a tag name is comparable to GOOGLESQL_VERSION. A shallow checkout
  # often lacks the tag object, so `git describe --tags --exact-match` fails;
  # feeding `rev-parse HEAD`'s commit hash into the comparison below rejected
  # a checkout that is actually at the pinned tag position.
  actual_version="$(git -C "${SRC_DIR}" describe --tags --exact-match HEAD 2>/dev/null || true)"
  if [[ -z "${actual_version}" ]]; then
    head_hash="$(git -C "${SRC_DIR}" rev-parse HEAD 2>/dev/null || true)"
    if [[ -n "${head_hash}" ]]; then
      echo "[build_googlesql_parse] ${SRC_DIR} has no version tag (HEAD ${head_hash}); skipping the '${GOOGLESQL_VERSION}' version comparison." >&2
    fi
  elif [[ "${actual_version}" != "${GOOGLESQL_VERSION}" \
          && "${TINYLAMB_GOOGLESQL_ALLOW_UNPINNED:-0}" != "1" ]]; then
    echo "[build_googlesql_parse] ERROR: ${SRC_DIR} is at '${actual_version}', expected pinned '${GOOGLESQL_VERSION}'. Set TINYLAMB_GOOGLESQL_ALLOW_UNPINNED=1 to override." >&2
    exit 1
  fi
fi

cat > "${SRC_DIR}/googlesql/tools/execute_query/execute_query_parse.cc" <<'EOF'
// Fast native parser-only replacement for `execute_query --mode=parse` with
// built-in Unix-domain socket daemon/zygote mode (`GOOGLESQL_ZYGOTE_SOCK`).

#include <errno.h>
#include <poll.h>
#include <signal.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <iterator>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/initialize.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_join.h"
#include "absl/strings/string_view.h"
#include "googlesql/base/file_util.h"
#include "googlesql/base/status_macros.h"
#include "googlesql/parser/macros/macro_catalog.h"
#include "googlesql/parser/parse_tree.h"
#include "googlesql/parser/parser.h"
#include "googlesql/parser/parser_mode.h"
#include "googlesql/public/error_helpers.h"
#include "googlesql/public/language_options.h"
#include <list>
#include "googlesql/public/options.pb.h"
#include "googlesql/public/parse_helpers.h"
#include "googlesql/public/parse_location.h"
#include "googlesql/public/parse_resume_location.h"
#include "googlesql/public/parse_tokens.h"

ABSL_FLAG(std::vector<std::string>, mode, {"parse"},
          "Tool mode (parse / unparse).");
ABSL_FLAG(std::string, product_mode, "internal",
          "Product mode ('internal' or 'external').");
ABSL_FLAG(std::string, sql_mode, "query",
          "SQL mode ('query', 'expression', 'script').");
ABSL_FLAG(std::string, sql_file, "", "File to read SQL from.");
ABSL_FLAG(std::string, zygote_sock, "",
          "Unix domain socket path for persistent parser daemon.");
ABSL_FLAG(bool, strict_name_resolution_mode, false,
          "Sets LanguageOptions::strict_resolution_mode.");

namespace googlesql {
namespace {

constexpr parser::MacroExpansionMode kMacroExpansionMode =
    parser::MacroExpansionMode::kStrict;

LanguageOptions MakeDefaultLanguageOptions() {
  LanguageOptions language;
  language.EnableMaximumLanguageFeatures();
  language.SetSupportsAllStatementKinds();
  language.EnableAllReservableKeywords();

  const std::string product_mode =
      absl::AsciiStrToLower(absl::GetFlag(FLAGS_product_mode));
  if (product_mode == "external") {
    language.set_product_mode(PRODUCT_EXTERNAL);
  } else {
    language.set_product_mode(PRODUCT_INTERNAL);
  }
  language.set_name_resolution_mode(
      absl::GetFlag(FLAGS_strict_name_resolution_mode)
          ? NAME_RESOLUTION_STRICT
          : NAME_RESOLUTION_DEFAULT);
  if (language.LanguageFeatureEnabled(FEATURE_PIPES)) {
    language.EnableLanguageFeature(FEATURE_STATEMENT_WITH_PIPE_OPERATORS);
  }
  return language;
}

absl::StatusOr<absl::string_view> ExtractNextStatement(
    absl::string_view script, const LanguageOptions& language,
    const ParseResumeLocation& start_location,
    ParseResumeLocation* end_location, bool* at_end_of_input) {
  *end_location = start_location;
  *at_end_of_input = false;
  std::vector<ParseToken> tokens;
  GOOGLESQL_RETURN_IF_ERROR(
      GetParseTokens({.stop_at_end_of_statement = true,
                      .language_options = language},
                     end_location, &tokens));

  if (tokens.size() == 1 && tokens[0].IsEndOfInput()) {
    *at_end_of_input = true;
    return "";
  }

  absl::string_view statement_text = script.substr(
      start_location.byte_position(),
      end_location->byte_position() - start_location.byte_position());

  while (!statement_text.empty() &&
         (statement_text.front() == '\n' || statement_text.front() == '\r')) {
    statement_text.remove_prefix(1);
  }
  while (!statement_text.empty() &&
         (statement_text.back() == '\n' || statement_text.back() == '\r')) {
    statement_text.remove_suffix(1);
  }

  return statement_text;
}

absl::StatusOr<bool> RegisterMacro(absl::string_view sql,
                                   const LanguageOptions& language,
                                   parser::macros::MacroCatalog* macro_catalog,
                                   std::list<std::string>* macro_sources,
                                   std::ostream& out) {
  std::unique_ptr<ParserOutput> parser_output;
  absl::Status parse_stmt = ParseStatement(
      sql, ParserOptions(language, kMacroExpansionMode, macro_catalog),
      &parser_output);
  if (parse_stmt.ok() &&
      parser_output->statement()->Is<ASTDefineMacroStatement>()) {
    macro_sources->push_back(std::string(sql));
    const auto* define_macro_statement =
        parser_output->statement()->GetAsOrNull<ASTDefineMacroStatement>();
    if (define_macro_statement->visibility() !=
        ASTDefineMacroStatement::MACRO_VISIBILITY_UNSPECIFIED) {
      return absl::InvalidArgumentError(
          "Macro visibility can be set only within a module");
    }
    GOOGLESQL_RETURN_IF_ERROR(macro_catalog->RegisterMacro(
        {.source_text = macro_sources->back(),
         .location = define_macro_statement->location(),
         .name_location = define_macro_statement->name()->location(),
         .body_location = define_macro_statement->body()->location()}));

    out << absl::StrFormat("Macro registered: %s\n",
                           define_macro_statement->name()->GetAsString());
    return true;
  }
  return false;
}

absl::Status ExecuteOneParse(absl::string_view script,
                             const LanguageOptions& language,
                             parser::macros::MacroCatalog* macro_catalog,
                             std::list<std::string>* macro_sources,
                             std::ostream& out,
                             ParseResumeLocation* parse_resume_location,
                             bool* at_end_of_input) {
  ParseResumeLocation start_location = *parse_resume_location;
  ParseResumeLocation end_location = *parse_resume_location;
  GOOGLESQL_ASSIGN_OR_RETURN(
      absl::string_view statement_text,
      ExtractNextStatement(script, language, *parse_resume_location,
                           &end_location, at_end_of_input));
  *parse_resume_location = end_location;
  if (*at_end_of_input) {
    return absl::OkStatus();
  }

  std::unique_ptr<ParserOutput> parser_output;
  ParserOptions parser_options(language, kMacroExpansionMode, macro_catalog);
  absl::Status parse_status = ParseNextStatement(
      &start_location, parser_options, &parser_output, at_end_of_input);
  if (!parse_status.ok()) {
    return MaybeUpdateErrorFromPayload(
        ErrorMessageOptions{
            .mode = ErrorMessageMode::ERROR_MESSAGE_MULTI_LINE_WITH_CARET,
            .attach_error_location_payload = false},
        script, parse_status);
  }

  const ASTNode* root = parser_output->statement();
  if (root == nullptr) {
    return absl::InternalError("ParseNextStatement returned null AST root");
  }
  out << root->DebugString() << '\n';

  if (kMacroExpansionMode != parser::MacroExpansionMode::kNone) {
    GOOGLESQL_ASSIGN_OR_RETURN(
        bool macro_registered,
        RegisterMacro(statement_text, language, macro_catalog, macro_sources,
                      out));
    (void)macro_registered;
  }
  return absl::OkStatus();
}

absl::Status ExecuteParseScript(absl::string_view sql,
                                const LanguageOptions& language,
                                std::ostream& out) {
  const std::string script(sql);
  parser::macros::MacroCatalog macro_catalog;
  std::list<std::string> macro_sources;

  const std::string sql_mode = absl::GetFlag(FLAGS_sql_mode);
  if (sql_mode == "script") {
    std::unique_ptr<ParserOutput> parser_output;
    ParserOptions parser_options(language, kMacroExpansionMode, &macro_catalog);
    absl::Status status = ParseScript(
        script, parser_options,
        ErrorMessageOptions{
            .mode = ErrorMessageMode::ERROR_MESSAGE_WITH_PAYLOAD,
            .attach_error_location_payload = true},
        &parser_output);
    if (!status.ok()) {
      return MaybeUpdateErrorFromPayload(
          ErrorMessageOptions{
              .mode = ErrorMessageMode::ERROR_MESSAGE_MULTI_LINE_WITH_CARET,
              .attach_error_location_payload = false},
          script, status);
    }
    out << parser_output->script()->DebugString() << '\n';
    return absl::OkStatus();
  }
  if (sql_mode == "expression") {
    std::unique_ptr<ParserOutput> parser_output;
    ParserOptions parser_options(language, kMacroExpansionMode, &macro_catalog);
    absl::Status status =
        ParseExpression(script, parser_options, &parser_output);
    if (!status.ok()) {
      return MaybeUpdateErrorFromPayload(
          ErrorMessageOptions{
              .mode = ErrorMessageMode::ERROR_MESSAGE_MULTI_LINE_WITH_CARET,
              .attach_error_location_payload = false},
          script, status);
    }
    out << parser_output->expression()->DebugString() << '\n';
    return absl::OkStatus();
  }

  auto parse_resume_location = ParseResumeLocation::FromString(script);
  bool at_end_of_input = false;
  while (!at_end_of_input) {
    const ParseResumeLocation old_location = parse_resume_location;
    absl::Status status = ExecuteOneParse(
        script, language, &macro_catalog, &macro_sources, out,
        &parse_resume_location, &at_end_of_input);
    if (!status.ok()) {
      status.ErasePayload(kErrorMessageModeUrl);
      if (parse_resume_location.byte_position() >
          old_location.byte_position()) {
        out << "ERROR: " << status.ToString() << "\n";
      } else {
        return status;
      }
    }
  }
  return absl::OkStatus();
}

bool ReadAllFromFd(int fd, std::string* out, int timeout_ms = -1) {
  using Clock = std::chrono::steady_clock;
  using Milliseconds = std::chrono::milliseconds;
  const auto deadline = Clock::now() + Milliseconds(timeout_ms);
  char buf[8192];
  while (true) {
    if (timeout_ms >= 0) {
      const auto remaining = std::chrono::ceil<Milliseconds>(
          deadline - Clock::now()).count();
      if (remaining <= 0) return false;
      struct pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
      int r = ::poll(&pfd, 1, static_cast<int>(remaining));
      if (r <= 0) {
        if (r < 0 && errno == EINTR) continue;
        return false;
      }
    }
    const ssize_t n = ::read(fd, buf, sizeof(buf));
    if (n > 0) {
      out->append(buf, static_cast<size_t>(n));
      if (out->size() > (64U << 20)) {
        return false;
      }
      continue;
    }
    if (n == 0) {
      return true;
    }
    if (errno == EINTR) {
      continue;
    }
    return false;
  }
}

bool WriteAllToFd(int fd, absl::string_view data, int timeout_ms = -1) {
  using Clock = std::chrono::steady_clock;
  using Milliseconds = std::chrono::milliseconds;
  const auto deadline = Clock::now() + Milliseconds(timeout_ms);
  size_t off = 0;
  while (off < data.size()) {
    if (timeout_ms >= 0) {
      const auto remaining = std::chrono::ceil<Milliseconds>(
          deadline - Clock::now()).count();
      if (remaining <= 0) return false;
      struct pollfd pfd{.fd = fd, .events = POLLOUT, .revents = 0};
      int r = ::poll(&pfd, 1, static_cast<int>(remaining));
      if (r <= 0) {
        if (r < 0 && errno == EINTR) continue;
        return false;
      }
    }
    const ssize_t n = ::write(fd, data.data() + off, data.size() - off);
    if (n > 0) {
      off += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) {
      continue;
    }
    return false;
  }
  return true;
}

volatile sig_atomic_t g_zygote_stop = 0;

void OnZygoteStop(int) { g_zygote_stop = 1; }

void RemoveZygoteSocketAndParent(const char* sock_path) {
  if (sock_path == nullptr || *sock_path == '\0') {
    return;
  }
  ::unlink(sock_path);
  const char* slash = std::strrchr(sock_path, '/');
  if (slash == nullptr || slash == sock_path) {
    return;
  }
  const std::string parent(sock_path, static_cast<size_t>(slash - sock_path));
  const char* pslash = std::strrchr(parent.c_str(), '/');
  const char* base = pslash != nullptr ? (pslash + 1) : parent.c_str();
  if (std::strncmp(base, "tinylamb-gsql-", 14) == 0) {
    ::rmdir(parent.c_str());
  }
}

int RunZygoteDaemon(const char* sock_path, const LanguageOptions& language) {
  signal(SIGPIPE, SIG_IGN);
#ifdef __linux__
  ::prctl(PR_SET_PDEATHSIG, SIGTERM);
#endif
  struct sigaction sa{};
  sa.sa_handler = OnZygoteStop;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  ::sigaction(SIGTERM, &sa, nullptr);
  ::sigaction(SIGINT, &sa, nullptr);

  const int listen_fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (listen_fd < 0) {
    return 1;
  }
  struct sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  if (std::strlen(sock_path) >= sizeof(addr.sun_path)) {
    ::close(listen_fd);
    return 1;
  }
  struct stat st{};
  if (::lstat(sock_path, &st) == 0) {
    // Only remove a stale socket left by an earlier run. Refuse to delete an
    // arbitrary file when GOOGLESQL_ZYGOTE_SOCK/--zygote_sock is misconfigured.
    if (!S_ISSOCK(st.st_mode)) {
      std::fprintf(stderr,
                   "zygote socket path exists and is not a socket: %s\n",
                   sock_path);
      ::close(listen_fd);
      return 1;
    }
    ::unlink(sock_path);
  }
  std::strncpy(addr.sun_path, sock_path, sizeof(addr.sun_path) - 1);
  if (::bind(listen_fd, reinterpret_cast<const struct sockaddr*>(&addr),
             sizeof(addr)) != 0) {
    ::close(listen_fd);
    return 1;
  }
  if (::chmod(sock_path, 0600) != 0) {
    std::perror("chmod zygote socket");
    ::close(listen_fd);
    RemoveZygoteSocketAndParent(sock_path);
    return 1;
  }
  if (::listen(listen_fd, 128) != 0) {
    ::close(listen_fd);
    RemoveZygoteSocketAndParent(sock_path);
    return 1;
  }

  const pid_t initial_ppid = ::getppid();
  bool auto_zygote = false;
  if (const char* slash = std::strrchr(sock_path, '/'); slash != nullptr) {
    std::string parent(sock_path, static_cast<size_t>(slash - sock_path));
    const char* pslash = std::strrchr(parent.c_str(), '/');
    const char* base = pslash != nullptr ? (pslash + 1) : parent.c_str();
    auto_zygote = (std::strncmp(base, "tinylamb-gsql-", 14) == 0);
  }

  while (!g_zygote_stop) {
#ifndef __linux__
    if (auto_zygote) {
      if (::getppid() != initial_ppid) {
        break;
      }
      struct pollfd lpfd{};
      lpfd.fd = listen_fd;
      lpfd.events = POLLIN;
      const int prc = ::poll(&lpfd, 1, 1000);
      if (prc == 0) {
        continue;
      }
      if (prc < 0) {
        if (errno == EINTR) {
          continue;
        }
        break;
      }
    }
#else
    (void)initial_ppid;
    (void)auto_zygote;
#endif
    const int conn_fd = ::accept(listen_fd, nullptr, nullptr);
    if (conn_fd < 0) {
      if (errno == EINTR) {
        if (g_zygote_stop) {
          break;
        }
        continue;
      }
      if (errno == ECONNABORTED) {
        continue;
      }
      std::perror("zygote accept");
      ::close(listen_fd);
      RemoveZygoteSocketAndParent(sock_path);
      return 1;
    }

    int pass_fds[2] = {-1, -1};
    char payload = 0;
    struct iovec iov{};
    iov.iov_base = &payload;
    iov.iov_len = 1;
    alignas(struct cmsghdr) char cmsg_buf[CMSG_SPACE(sizeof(pass_fds))]{};
    struct msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf;
    msg.msg_controllen = sizeof(cmsg_buf);

    ssize_t recvd = -1;
    {
      constexpr int kRecvTimeoutMs = 5000;
      const auto deadline = std::chrono::steady_clock::now() +
                            std::chrono::milliseconds(kRecvTimeoutMs);
      while (!g_zygote_stop) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
          break;
        }
        const int rem_ms = static_cast<int>(
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now)
                .count());
        struct pollfd pfd{};
        pfd.fd = conn_fd;
        pfd.events = POLLIN;
        const int pr = ::poll(&pfd, 1, std::max(1, rem_ms));
        if (pr < 0) {
          if (errno == EINTR) {
            continue;
          }
          break;
        }
        if (pr == 0) {
          break;
        }
        recvd = ::recvmsg(conn_fd, &msg, 0);
        if (recvd < 0 && errno == EINTR) {
          continue;
        }
        break;
      }
    }

    if (recvd > 0) {
      bool got_pair = false;
      const bool truncated = (msg.msg_flags & MSG_CTRUNC) != 0;
      for (struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr;
           cmsg = CMSG_NXTHDR(&msg, cmsg)) {
        if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS) {
          if (!truncated && !got_pair &&
              cmsg->cmsg_len == CMSG_LEN(sizeof(pass_fds))) {
            std::memcpy(pass_fds, CMSG_DATA(cmsg), sizeof(pass_fds));
            got_pair = true;
          } else if (cmsg->cmsg_len >= CMSG_LEN(0)) {
            const size_t data_bytes = cmsg->cmsg_len - CMSG_LEN(0);
            const size_t n_fds = data_bytes / sizeof(int);
            const unsigned char* raw = CMSG_DATA(cmsg);
            for (size_t i = 0; i < n_fds; ++i) {
              int leaked_fd = -1;
              std::memcpy(&leaked_fd, raw + i * sizeof(int), sizeof(int));
              if (leaked_fd >= 0) {
                ::close(leaked_fd);
              }
            }
          }
        }
      }
      if (truncated) {
        if (pass_fds[0] >= 0) {
          ::close(pass_fds[0]);
          pass_fds[0] = -1;
        }
        if (pass_fds[1] >= 0) {
          ::close(pass_fds[1]);
          pass_fds[1] = -1;
        }
      }
    }

    if (pass_fds[0] >= 0 && pass_fds[1] >= 0) {
      std::string sql;
      const bool read_ok = ReadAllFromFd(pass_fds[0], &sql, /*timeout_ms=*/5000);
      ::close(pass_fds[0]);

      // An incomplete request or response is a transport failure. The client
      // must not cache an AST parsed from a truncated request.
      uint8_t exit_code = 2;
      if (read_ok) {
        std::ostringstream out;
        const absl::Status status = ExecuteParseScript(sql, language, out);
        exit_code = 0;
        if (!status.ok()) {
          out << status.message() << '\n';
          exit_code = 1;
        }
        if (!WriteAllToFd(pass_fds[1], out.str(), /*timeout_ms=*/5000)) {
          exit_code = 2;
        }
      }
      ::close(pass_fds[1]);

      ssize_t sent = -1;
      do {
        sent = ::write(conn_fd, &exit_code, 1);
      } while (sent < 0 && errno == EINTR);
    } else {
      if (pass_fds[0] >= 0) ::close(pass_fds[0]);
      if (pass_fds[1] >= 0) ::close(pass_fds[1]);
    }
    ::close(conn_fd);
  }
  ::close(listen_fd);
  RemoveZygoteSocketAndParent(sock_path);
  return 0;
}

}  // namespace
}  // namespace googlesql

int main(int argc, char* argv[]) {
  std::vector<char*> remaining_args = absl::ParseCommandLine(argc, argv);
  absl::InitializeLog();

  // This binary is parser-only: reject modes it cannot honor instead of
  // silently running parse for e.g. --mode=unparse.
  for (const std::string& m : absl::GetFlag(FLAGS_mode)) {
    if (m != "parse") {
      std::cerr << "unsupported --mode=" << m
                << " (this build only supports parse)\n";
      return 2;
    }
  }

  const googlesql::LanguageOptions language =
      googlesql::MakeDefaultLanguageOptions();

  std::string flag_sock = absl::GetFlag(FLAGS_zygote_sock);
  if (!flag_sock.empty()) {
    return googlesql::RunZygoteDaemon(flag_sock.c_str(), language);
  }
  if (const char* sock_path = std::getenv("GOOGLESQL_ZYGOTE_SOCK");
      sock_path != nullptr && *sock_path != '\0') {
    return googlesql::RunZygoteDaemon(sock_path, language);
  }

  const std::string sql_file = absl::GetFlag(FLAGS_sql_file);
  std::vector<std::string> args(remaining_args.cbegin() + 1,
                                remaining_args.cend());
  if (sql_file.empty() && args.empty()) {
    std::cerr << "No input provided.\n";
    return 1;
  }
  if (!sql_file.empty() && !args.empty()) {
    std::cerr << "Only one of query string, '-', or --sql_file can be "
                 "specified.\n";
    return 1;
  }

  std::string sql;
  if (!sql_file.empty()) {
    if (absl::Status s = googlesql::internal::GetContents(sql_file, &sql);
        !s.ok()) {
      std::cerr << s.message() << '\n';
      return 1;
    }
  } else {
    sql = absl::StrJoin(args, " ");
    if (sql == "-") {
      sql.clear();
      if (!googlesql::ReadAllFromFd(STDIN_FILENO, &sql)) {
        std::cerr << "Failed to read SQL from stdin.\n";
        return 1;
      }
    }
  }

  const absl::Status status =
      googlesql::ExecuteParseScript(sql, language, std::cout);
  if (status.ok()) {
    return 0;
  }
  std::cerr << status.message() << '\n';
  return 1;
}
EOF

python3 - "${SRC_DIR}/googlesql/tools/execute_query/BUILD" <<'PY'
from pathlib import Path
import re
import sys

path = Path(sys.argv[1])
txt = path.read_text()
if re.search(r'^\s*name\s*=\s*["\']execute_query_parse["\']\s*,', txt, re.M):
    sys.exit(0)
rule = '''cc_binary(
    name = "execute_query_parse",
    srcs = ["execute_query_parse.cc"],
    visibility = ["//visibility:public"],
    deps = [
        "//googlesql/base:file_util",
        "//googlesql/base:status",
        "//googlesql/parser:parse_tree",
        "//googlesql/parser:parser",
        "//googlesql/parser:parser_mode",
        "//googlesql/parser/macros:macro_catalog",
        "//googlesql/public:error_helpers",
        "//googlesql/public:language_options",
        "//googlesql/public:options_cc_proto",
        "//googlesql/public:parse_helpers",
        "//googlesql/public:parse_location",
        "//googlesql/public:parse_resume_location",
        "@com_google_absl//absl/flags:flag",
        "@com_google_absl//absl/flags:parse",
        "@com_google_absl//absl/log:initialize",
        "@com_google_absl//absl/status",
        "@com_google_absl//absl/status:statusor",
        "@com_google_absl//absl/strings",
        "@com_google_absl//absl/strings:str_format",
    ],
)

'''
import os, tempfile
fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=".BUILD.tmp.")
try:
    with os.fdopen(fd, "w") as build:
        build.write(txt + "\n" + rule)
        build.flush()
        os.fsync(build.fileno())
    os.replace(tmp_name, path)
except Exception:
    try:
        os.unlink(tmp_name)
    except OSError:
        pass
    raise
PY

# Strip Maven/Java and remote LLVM toolchain fetches so Bazel uses system clang.
python3 - "${SRC_DIR}/MODULE.bazel" "${SRC_DIR}/.bazelrc" <<'PY'
import os, re, sys, tempfile
from pathlib import Path

def atomic_write(target: str, content: str) -> None:
    p = Path(target)
    fd, tmp_name = tempfile.mkstemp(dir=str(p.parent), prefix=f".{p.name}.tmp.")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, p)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise

mod_path, rc_path = sys.argv[1], sys.argv[2]
mod = open(mod_path).read()
mod, n_maven = re.subn(r'maven = use_extension\("@rules_jvm_external.*?\nuse_repo\(maven, "maven"\)', '# maven omitted', mod, flags=re.S)
if n_maven == 0 and '# maven omitted' not in mod:
    sys.exit(f"ERROR: maven use_extension pattern did not match in {mod_path}")
mod, n_llvm = re.subn(r'llvm = use_extension\("@toolchains_llvm.*?\nregister_toolchains\(\s*"@llvm_toolchain//:all",\s*dev_dependency = True,\s*\)', '# llvm_toolchain omitted', mod, flags=re.S)
if n_llvm == 0 and '# llvm_toolchain omitted' not in mod:
    sys.exit(f"ERROR: llvm use_extension pattern did not match in {mod_path}")
atomic_write(mod_path, mod)

rc = open(rc_path).read()
rc, n_java = re.subn(r"--java_runtime_version=remotejdk_[^\s]+",
                     "--repo_env=CC=clang --repo_env=CXX=clang++", rc)
if n_java == 0 and "--repo_env=CC=clang --repo_env=CXX=clang++" not in rc:
    sys.exit(f"ERROR: --java_runtime_version pattern did not match in {rc_path}")
atomic_write(rc_path, rc)
PY

EXTRA_COPTS=()
if [[ "${OS}" == "Linux" && ( "${ARCH}" == "aarch64" || "${ARCH}" == "arm64" ) ]]; then
  EXTRA_COPTS+=(--copt=-mcpu=neoverse-n1)
elif [[ "${OS}" == "Darwin" && ( "${ARCH}" == "aarch64" || "${ARCH}" == "arm64" ) ]]; then
  EXTRA_COPTS+=(--copt=-mcpu=native)
fi

mkdir -p -- "$(dirname -- "${OUT_BIN}")"
cd "${SRC_DIR}"
"${BAZEL_BIN}" build -c opt ${EXTRA_COPTS[@]+"${EXTRA_COPTS[@]}"} //googlesql/tools/execute_query:execute_query_parse
cp -f bazel-bin/googlesql/tools/execute_query/execute_query_parse "${OUT_BIN}"
chmod 755 "${OUT_BIN}"
if [[ "${OS}" == "Darwin" ]]; then
  strip -x "${OUT_BIN}"
else
  strip "${OUT_BIN}"
fi
echo "[build_googlesql_parse] Built native ${OS}-${ARCH} parser binary at ${OUT_BIN}:"
file "${OUT_BIN}"
ls -lh "${OUT_BIN}"
