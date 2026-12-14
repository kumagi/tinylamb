/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "common/platform/os.hpp"
#include "common/platform/process.hpp"
#include "server/postgres_server.hpp"

#ifdef TINYLAMB_OS_POSIX
#include <fcntl.h>
#include <pthread.h>
#include <unistd.h>
#endif

namespace {

// Atomic so signal handling and watcher/main synchronization have no data race.
std::atomic<tinylamb::PostgresServer*> server{nullptr};
std::atomic<bool> stop_requested{false};

#ifndef TINYLAMB_OS_POSIX
void StopServer(int /*signal*/) {
  const int saved_errno = errno;
  stop_requested.store(true, std::memory_order_release);
  tinylamb::PostgresServer* instance = server.load(std::memory_order_acquire);
  if (instance != nullptr) {
    instance->RequestStopFromSignal();
  }
  errno = saved_errno;
}
#endif

void Usage(std::ostream& output) {
  output
      << "usage: tinylamb_server <database-file> [--host ADDRESS] "
         "[--port PORT] [--read-workers COUNT] "
         "[--max-connections COUNT] [--idle-timeout SECONDS] "
         "[--auth-method METHOD] [--ssl-cert PATH] [--ssl-key PATH] "
         "[--allow-unauthenticated-remote] [--allow-insecure-remote] "
         "[--require-tls] [--force] [-h|--help]\n"
      << "  --host ADDRESS                 listen address (default "
         "127.0.0.1)\n"
      << "  --port PORT                    TCP port (0..65535; 0 = "
         "OS-assigned ephemeral)\n"
      << "  --read-workers COUNT           reader threads (0..1024; 0 = "
         "inline on event loop, capped at "
      << tinylamb::kMaxReadWorkers << ")\n"
      << "  --max-connections COUNT        max clients (1..65536; overrides "
         "and ignores env TINYLAMB_MAX_CONNECTIONS)\n"
      << "  --idle-timeout SECONDS         disconnect idle clients after N "
         "seconds (0..2592000; 0 = disabled, default 3600)\n"
      << "  --auth-method METHOD           password auth: cleartext or "
         "scram-sha-256\n"
      << "  --ssl-cert PATH                PEM certificate chain for TLS "
         "(env TINYLAMB_SSL_CERT_FILE)\n"
      << "  --ssl-key PATH                 PEM private key for TLS "
         "(env TINYLAMB_SSL_KEY_FILE)\n"
      << "  --allow-unauthenticated-remote allow listening beyond loopback "
         "without TINYLAMB_SERVER_PASSWORD\n"
      << "  --allow-insecure-remote        allow listening beyond loopback "
         "without TLS\n"
      << "  --require-tls                  reject plaintext startup when TLS "
         "is configured\n"
      << "  --force                        truncate a torn WAL tail before "
         "opening (destructive)\n"
      << "  -h, --help                     show this help message and "
         "exit\n"
      << "  env TINYLAMB_SERVER_PASSWORD   require password authentication "
         "for all clients\n"
      << "  env TINYLAMB_AUTH_METHOD       password auth method "
         "(cleartext|scram-sha-256)\n"
      << "  env TINYLAMB_SSL_CERT_FILE     PEM certificate chain for TLS\n"
      << "  env TINYLAMB_SSL_KEY_FILE      PEM private key for TLS\n";
}

bool ParseAuthMethodValue(std::string_view raw,
                          tinylamb::PostgresAuthMethod* out) {
  std::string lower;
  lower.reserve(raw.size());
  for (const char ch : raw) {
    lower.push_back(
        static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
  }
  if (lower == "cleartext") {
    *out = tinylamb::PostgresAuthMethod::kCleartext;
    return true;
  }
  if (lower == "scram-sha-256" || lower == "scram_sha_256") {
    *out = tinylamb::PostgresAuthMethod::kScramSha256;
    return true;
  }
  return false;
}

bool ParseUnsigned(std::string_view input, unsigned long* result) {
  if (input.empty() || input.front() == '-' || input.front() == '+') {
    return false;
  }
  char* end = nullptr;
  const std::string value(input);
  errno = 0;
  const unsigned long parsed = std::strtoul(value.c_str(), &end, 10);
  if (errno != 0 || end == value.c_str() || *end != '\0') {
    return false;
  }
  *result = parsed;
  return true;
}

bool SanitizeStandardFds() {
#ifdef TINYLAMB_OS_POSIX
  for (const int fd : {STDIN_FILENO, STDOUT_FILENO, STDERR_FILENO}) {
    if (::fcntl(fd, F_GETFD) == -1 && errno == EBADF) {
      const int flags = (fd == STDIN_FILENO) ? O_RDONLY : O_WRONLY;
      int null_fd = -1;
      do {
        null_fd = ::open("/dev/null", flags);
      } while (null_fd < 0 && errno == EINTR);
      if (null_fd < 0) {
        return false;
      }
      if (null_fd != fd) {
        int dup_rc = -1;
        do {
          dup_rc = ::dup2(null_fd, fd);
        } while (dup_rc < 0 && errno == EINTR);
        ::close(null_fd);
        if (dup_rc < 0) {
          return false;
        }
      }
    }
  }
#endif
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  if (!SanitizeStandardFds()) {
    std::cerr << "failed to sanitize closed standard file descriptors\n";
    return 1;
  }
  if (argc < 2) {
    Usage(std::cerr);
    return 2;
  }
  std::string database_path;
  tinylamb::PostgresServerOptions options;
  bool max_connections_from_cli = false;
  if (const char* env_password =
          ::tinylamb::platform::GetEnv("TINYLAMB_SERVER_PASSWORD");
      env_password != nullptr && env_password[0] != '\0') {
    options.password = env_password;
  }
  if (const char* env_auth =
          ::tinylamb::platform::GetEnv("TINYLAMB_AUTH_METHOD");
      env_auth != nullptr && env_auth[0] != '\0') {
    if (!ParseAuthMethodValue(env_auth, &options.auth_method)) {
      std::cerr << "invalid TINYLAMB_AUTH_METHOD (expected cleartext or "
                   "scram-sha-256)\n";
      return 2;
    }
  } else if (!options.password.empty()) {
    options.auth_method = tinylamb::PostgresAuthMethod::kScramSha256;
  }
  if (const char* env_cert =
          ::tinylamb::platform::GetEnv("TINYLAMB_SSL_CERT_FILE");
      env_cert != nullptr && env_cert[0] != '\0') {
    options.tls_cert_path = env_cert;
  }
  if (const char* env_key =
          ::tinylamb::platform::GetEnv("TINYLAMB_SSL_KEY_FILE");
      env_key != nullptr && env_key[0] != '\0') {
    options.tls_key_path = env_key;
  }
  bool end_of_options = false;
  for (int i = 1; i < argc; ++i) {
    const std::string_view argument(argv[i]);
    if (!end_of_options && argument == "--") {
      end_of_options = true;
      continue;
    }
    if (!end_of_options && (argument == "--help" || argument == "-h")) {
      Usage(std::cout);
      std::cout.flush();
      if (!std::cout.good()) {
        std::cerr << "failed to write help output to standard output\n";
        return 1;
      }
      return 0;
    }
    std::string_view opt_name = argument;
    std::string_view inline_value;
    bool has_inline_value = false;
    if (!end_of_options && argument.starts_with("--")) {
      const size_t eq = argument.find('=');
      if (eq != std::string_view::npos) {
        opt_name = argument.substr(0, eq);
        inline_value = argument.substr(eq + 1);
        has_inline_value = true;
      }
    }
    auto take_option_value = [&](std::string_view* out_value) -> bool {
      if (has_inline_value) {
        *out_value = inline_value;
        return true;
      }
      if (i + 1 < argc) {
        *out_value = argv[++i];
        return true;
      }
      std::cerr << "missing value for " << opt_name << '\n';
      Usage(std::cerr);
      return false;
    };
    if (!end_of_options && opt_name == "--host") {
      std::string_view value;
      if (!take_option_value(&value)) {
        return 2;
      }
      options.listen_address = std::string(value);
    } else if (!end_of_options && opt_name == "--port") {
      std::string_view value;
      if (!take_option_value(&value)) {
        return 2;
      }
      unsigned long port = 0;
      // Like PostgresServerOptions::port, 0 asks the OS for an ephemeral
      // port; bound_port_ reports the actual one after Listen(). Only the
      // uint16 range needs validating here.
      if (!ParseUnsigned(value, &port) ||
          port > std::numeric_limits<uint16_t>::max()) {
        std::cerr << "invalid port\n";
        return 2;
      }
      options.port = static_cast<uint16_t>(port);
    } else if (!end_of_options && opt_name == "--read-workers") {
      std::string_view value;
      if (!take_option_value(&value)) {
        return 2;
      }
      unsigned long workers = 0;
      if (!ParseUnsigned(value, &workers) || workers > 1024) {
        std::cerr << "invalid read worker count\n";
        return 2;
      }
      options.read_worker_threads = static_cast<size_t>(workers);
    } else if (!end_of_options && opt_name == "--max-connections") {
      std::string_view value;
      if (!take_option_value(&value)) {
        return 2;
      }
      unsigned long connections = 0;
      if (!ParseUnsigned(value, &connections) || connections == 0 ||
          connections > 65536) {
        std::cerr << "invalid max connection count\n";
        return 2;
      }
      options.max_connections = static_cast<size_t>(connections);
      max_connections_from_cli = true;
    } else if (!end_of_options && opt_name == "--idle-timeout") {
      std::string_view value;
      if (!take_option_value(&value)) {
        return 2;
      }
      unsigned long seconds = 0;
      if (!ParseUnsigned(value, &seconds) || seconds > 86400UL * 30UL) {
        std::cerr << "invalid idle timeout (expected 0..2592000 seconds)\n";
        return 2;
      }
      options.idle_timeout = std::chrono::seconds(seconds);
    } else if (!end_of_options && opt_name == "--auth-method") {
      std::string_view value;
      if (!take_option_value(&value)) {
        return 2;
      }
      if (!ParseAuthMethodValue(value, &options.auth_method)) {
        std::cerr << "invalid auth method (expected cleartext or "
                     "scram-sha-256)\n";
        return 2;
      }
    } else if (!end_of_options && opt_name == "--ssl-cert") {
      std::string_view value;
      if (!take_option_value(&value)) {
        return 2;
      }
      if (value.empty()) {
        std::cerr << "invalid empty --ssl-cert path\n";
        return 2;
      }
      options.tls_cert_path = std::string(value);
    } else if (!end_of_options && opt_name == "--ssl-key") {
      std::string_view value;
      if (!take_option_value(&value)) {
        return 2;
      }
      if (value.empty()) {
        std::cerr << "invalid empty --ssl-key path\n";
        return 2;
      }
      options.tls_key_path = std::string(value);
    } else if (!end_of_options &&
               argument == "--allow-unauthenticated-remote") {
      options.allow_unauthenticated_remote = true;
    } else if (!end_of_options && argument == "--allow-insecure-remote") {
      options.allow_insecure_remote = true;
    } else if (!end_of_options && argument == "--require-tls") {
      options.require_tls = true;
    } else if (!end_of_options && argument == "--force") {
      // Truncate a torn/unparsable WAL tail to its intact prefix instead of
      // treating the corruption as fatal (the default). Applied inside
      // PostgresServer::Listen() after listener/auth validation succeeds.
      options.force_recovery = true;
    } else if (argument.empty()) {
      std::cerr << "invalid empty database path\n";
      Usage(std::cerr);
      return 2;
    } else if (!end_of_options && argument.front() == '-') {
      std::cerr << "unknown argument: " << argument << '\n';
      Usage(std::cerr);
      return 2;
    } else if (database_path.empty()) {
      database_path = std::string(argument);
    } else {
      std::cerr << "unexpected extra argument: " << argument << '\n';
      Usage(std::cerr);
      return 2;
    }
  }
  if (database_path.empty()) {
    std::cerr << "missing database file argument\n";
    Usage(std::cerr);
    return 2;
  }
  // Connection cap can be preset through the environment; the command line
  // flag overrides it. Connections beyond the limit are shed on accept.
  if (!max_connections_from_cli) {
    if (const char* env =
            ::tinylamb::platform::GetEnv("TINYLAMB_MAX_CONNECTIONS");
        env != nullptr && env[0] != '\0') {
      unsigned long connections = 0;
      // P382: the flag path validates 1..65536; the env preset must apply the
      // same bound (a huge value silently defeats the accept-time shed).
      if (!ParseUnsigned(env, &connections) || connections == 0 ||
          connections > 65536) {
        std::cerr << "invalid TINYLAMB_MAX_CONNECTIONS (expected 1..65536)\n";
        return 2;
      }
      options.max_connections = static_cast<size_t>(connections);
    }
  }

  std::unique_ptr<tinylamb::PostgresServer> instance;
#ifdef TINYLAMB_OS_POSIX
  // Block SIGINT/SIGTERM/SIGUSR1 before creating PostgresServer so spawned
  // worker/logger threads inherit the blocked mask and a dedicated sigwait
  // thread stops deterministically before `instance` is destroyed.
  sigset_t sigset;
  sigemptyset(&sigset);
  sigaddset(&sigset, SIGINT);
  sigaddset(&sigset, SIGTERM);
  sigaddset(&sigset, SIGUSR1);
  if (pthread_sigmask(SIG_BLOCK, &sigset, nullptr) != 0) {
    std::cerr << "failed to configure signal mask; Ctrl-C will not stop "
                 "the server cleanly\n";
    return 1;
  }
  std::atomic<bool> watcher_exiting{false};
  std::thread signal_watcher([&]() {
    bool stop_signaled = false;
    while (!watcher_exiting.load(std::memory_order_acquire)) {
      int sig = 0;
      if (sigwait(&sigset, &sig) != 0) {
        continue;
      }
      if (sig == SIGUSR1) {
        if (watcher_exiting.load(std::memory_order_acquire)) {
          break;
        }
        continue;
      }
      if (watcher_exiting.load(std::memory_order_acquire)) {
        break;
      }
      if (sig == SIGINT || sig == SIGTERM) {
        if (stop_signaled) {
          // A second stop signal during startup recovery or shutdown drain
          // restores default disposition so the process terminates promptly
          // instead of requiring SIGKILL.
          if (std::signal(sig, SIG_DFL) == SIG_ERR) {
            std::_Exit(128 + sig);
          }
          sigset_t unblock;
          sigemptyset(&unblock);
          sigaddset(&unblock, sig);
          pthread_sigmask(SIG_UNBLOCK, &unblock, nullptr);
          if (::raise(sig) != 0) {
            std::_Exit(128 + sig);
          }
          break;
        }
        stop_signaled = true;
        stop_requested.store(true, std::memory_order_release);
        if (tinylamb::PostgresServer* live =
                server.load(std::memory_order_acquire);
            live != nullptr) {
          live->RequestStopFromSignal();
        }
      }
    }
  });
  struct WatcherGuard {
    std::atomic<bool>& exiting;
    std::thread& watcher;
    WatcherGuard(std::atomic<bool>& exiting_ref, std::thread& watcher_ref)
        : exiting(exiting_ref), watcher(watcher_ref) {}
    WatcherGuard(const WatcherGuard&) = delete;
    WatcherGuard& operator=(const WatcherGuard&) = delete;
    WatcherGuard(WatcherGuard&&) = delete;
    WatcherGuard& operator=(WatcherGuard&&) = delete;
    ~WatcherGuard() {
      exiting.store(true, std::memory_order_release);
      if (watcher.joinable()) {
        ::pthread_kill(watcher.native_handle(), SIGUSR1);
        watcher.join();
      }
      server.store(nullptr, std::memory_order_release);
    }
  } watcher_guard(watcher_exiting, signal_watcher);
#else
  if (std::signal(SIGINT, StopServer) == SIG_ERR ||
      std::signal(SIGTERM, StopServer) == SIG_ERR) {
    std::cerr << "failed to install signal handlers; Ctrl-C will not stop "
                 "the server cleanly\n";
    return 1;
  }
#endif
  if (stop_requested.load(std::memory_order_acquire)) {
    return 0;
  }
  // Listen() validates the listen address and auth policy before opening (and
  // possibly force-recovering) the database.
  instance = std::make_unique<tinylamb::PostgresServer>(database_path, options);
  std::string error;
  if (!instance->Listen(&error)) {
    std::cerr << "server startup failed: " << error << '\n';
    return 1;
  }
  server.store(instance.get(), std::memory_order_release);
  if (stop_requested.load(std::memory_order_acquire)) {
    instance->RequestStopFromSignal();
    server.store(nullptr, std::memory_order_release);
    return 0;
  }
  std::cout << "tinylamb PostgreSQL server listening on "
            << options.listen_address << ':' << instance->BoundPort()
            << " with " << instance->ReadWorkerCount() << " read workers\n"
            << std::flush;
  if (!std::cout.good()) {
    std::cerr << "failed to write startup banner to standard output\n";
    server.store(nullptr, std::memory_order_release);
    instance->RequestStop();
    return 1;
  }
  const int result = instance->Run(&error);
  server.store(nullptr, std::memory_order_release);
#ifndef TINYLAMB_OS_POSIX
  std::signal(SIGINT, SIG_DFL);
  std::signal(SIGTERM, SIG_DFL);
#endif
  if (result != 0) {
    std::cerr << "server failed: " << error << '\n';
  }
  return result;
}
