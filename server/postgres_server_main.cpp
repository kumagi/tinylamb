/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "common/platform/os.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/string_util.hpp"
#include "server/cli_util.hpp"
#include "server/postgres_server.hpp"

#ifdef TINYLAMB_OS_POSIX
#include <pthread.h>
#endif

namespace {

std::atomic<tinylamb::PostgresServer*> server{nullptr};
std::atomic<bool> stop_requested{false};

#ifndef TINYLAMB_OS_POSIX
void StopServer(int /*signal*/) {
  const int saved_errno = errno;
  stop_requested.store(true, std::memory_order_release);
  if (tinylamb::PostgresServer* instance =
          server.load(std::memory_order_acquire);
      instance != nullptr) {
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
      << "  --host ADDRESS                 listen address (default 127.0.0.1)\n"
      << "  --port PORT                    TCP port (0..65535; 0 = OS-assigned "
         "ephemeral)\n"
      << "  --read-workers COUNT           reader threads (0..1024; 0 = inline "
         "on event loop, capped at "
      << tinylamb::kMaxReadWorkers << ")\n"
      << "  --max-connections COUNT        max clients (1..65536; overrides "
         "and ignores env TINYLAMB_MAX_CONNECTIONS)\n"
      << "  --idle-timeout SECONDS         disconnect idle clients after N "
         "seconds (0..2592000; 0 = disabled, default 3600)\n"
      << "  --auth-method METHOD           password auth: cleartext or "
         "scram-sha-256\n"
      << "  --ssl-cert PATH                PEM certificate chain for TLS (env "
         "TINYLAMB_SSL_CERT_FILE)\n"
      << "  --ssl-key PATH                 PEM private key for TLS (env "
         "TINYLAMB_SSL_KEY_FILE)\n"
      << "  --allow-unauthenticated-remote allow listening beyond loopback "
         "without TINYLAMB_SERVER_PASSWORD\n"
      << "  --allow-insecure-remote        allow listening beyond loopback "
         "without TLS\n"
      << "  --require-tls                  reject plaintext startup when TLS "
         "is configured\n"
      << "  --force                        truncate a torn WAL tail before "
         "opening (destructive)\n"
      << "  -h, --help                     show this help message and exit\n"
      << "  env TINYLAMB_SERVER_PASSWORD   require password authentication for "
         "all clients\n"
      << "  env TINYLAMB_AUTH_METHOD       password auth method "
         "(cleartext|scram-sha-256)\n"
      << "  env TINYLAMB_SSL_CERT_FILE     PEM certificate chain for TLS\n"
      << "  env TINYLAMB_SSL_KEY_FILE      PEM private key for TLS\n";
}

bool ParseAuthMethodValue(std::string_view raw,
                          tinylamb::PostgresAuthMethod* out) {
  const std::string lower = tinylamb::AsciiToLower(raw);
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

bool ParseBoundedUnsigned(std::string_view input, unsigned long min_val,
                          unsigned long max_val, unsigned long* result) {
  if (input.empty() || input.front() < '0' || input.front() > '9') {
    return false;
  }
  unsigned long parsed = 0;
  const auto [ptr, ec] =
      std::from_chars(input.data(), input.data() + input.size(), parsed, 10);
  if (ec != std::errc{} || ptr != input.data() + input.size() ||
      parsed < min_val || parsed > max_val) {
    return false;
  }
  *result = parsed;
  return true;
}

std::string_view NonEmptyEnv(const char* name) {
  const char* val = ::tinylamb::platform::GetEnv(name);
  return (val != nullptr && val[0] != '\0') ? std::string_view(val)
                                            : std::string_view();
}

}  // namespace

int main(int argc, char** argv) {
  if (!tinylamb::cli::SanitizeStandardFds().ok) {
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
  if (const auto env_pw = NonEmptyEnv("TINYLAMB_SERVER_PASSWORD");
      !env_pw.empty()) {
    options.password = std::string(env_pw);
  }
  if (const auto env_auth = NonEmptyEnv("TINYLAMB_AUTH_METHOD");
      !env_auth.empty()) {
    if (!ParseAuthMethodValue(env_auth, &options.auth_method)) {
      std::cerr << "invalid TINYLAMB_AUTH_METHOD (expected cleartext or "
                   "scram-sha-256)\n";
      return 2;
    }
  } else if (!options.password.empty()) {
    options.auth_method = tinylamb::PostgresAuthMethod::kScramSha256;
  }
  if (const auto env_cert = NonEmptyEnv("TINYLAMB_SSL_CERT_FILE");
      !env_cert.empty()) {
    options.tls_cert_path = std::string(env_cert);
  }
  if (const auto env_key = NonEmptyEnv("TINYLAMB_SSL_KEY_FILE");
      !env_key.empty()) {
    options.tls_key_path = std::string(env_key);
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
      if (const size_t eq = argument.find('='); eq != std::string_view::npos) {
        opt_name = argument.substr(0, eq);
        inline_value = argument.substr(eq + 1);
        has_inline_value = true;
      }
    }
    auto take_value = [&](std::string_view* out) -> bool {
      if (has_inline_value) {
        *out = inline_value;
        return true;
      }
      if (i + 1 < argc) {
        *out = argv[++i];
        return true;
      }
      std::cerr << "missing value for " << opt_name << '\n';
      Usage(std::cerr);
      return false;
    };
    auto parse_uint_opt = [&](unsigned long min_v, unsigned long max_v,
                              const char* err, unsigned long* out) -> bool {
      std::string_view val;
      if (!take_value(&val)) {
        return false;
      }
      if (!ParseBoundedUnsigned(val, min_v, max_v, out)) {
        std::cerr << err << '\n';
        return false;
      }
      return true;
    };

    if (!end_of_options && opt_name == "--host") {
      std::string_view val;
      if (!take_value(&val)) {
        return 2;
      }
      options.listen_address = std::string(val);
    } else if (!end_of_options && opt_name == "--port") {
      unsigned long port = 0;
      if (!parse_uint_opt(0, std::numeric_limits<uint16_t>::max(),
                          "invalid port", &port)) {
        return 2;
      }
      options.port = static_cast<uint16_t>(port);
    } else if (!end_of_options && opt_name == "--read-workers") {
      unsigned long workers = 0;
      if (!parse_uint_opt(0, 1024, "invalid read worker count", &workers)) {
        return 2;
      }
      options.read_worker_threads = static_cast<size_t>(workers);
    } else if (!end_of_options && opt_name == "--max-connections") {
      unsigned long connections = 0;
      if (!parse_uint_opt(1, 65536, "invalid max connection count",
                          &connections)) {
        return 2;
      }
      options.max_connections = static_cast<size_t>(connections);
      max_connections_from_cli = true;
    } else if (!end_of_options && opt_name == "--idle-timeout") {
      unsigned long seconds = 0;
      if (!parse_uint_opt(0, 86400UL * 30UL,
                          "invalid idle timeout (expected 0..2592000 seconds)",
                          &seconds)) {
        return 2;
      }
      options.idle_timeout = std::chrono::seconds(seconds);
    } else if (!end_of_options && opt_name == "--auth-method") {
      std::string_view val;
      if (!take_value(&val)) {
        return 2;
      }
      if (!ParseAuthMethodValue(val, &options.auth_method)) {
        std::cerr << "invalid auth method (expected cleartext or "
                     "scram-sha-256)\n";
        return 2;
      }
    } else if (!end_of_options &&
               (opt_name == "--ssl-cert" || opt_name == "--ssl-key")) {
      std::string_view val;
      if (!take_value(&val)) {
        return 2;
      }
      if (val.empty()) {
        std::cerr << "invalid empty " << opt_name << " path\n";
        return 2;
      }
      (opt_name == "--ssl-cert" ? options.tls_cert_path
                                : options.tls_key_path) = std::string(val);
    } else if (!end_of_options &&
               argument == "--allow-unauthenticated-remote") {
      options.allow_unauthenticated_remote = true;
    } else if (!end_of_options && argument == "--allow-insecure-remote") {
      options.allow_insecure_remote = true;
    } else if (!end_of_options && argument == "--require-tls") {
      options.require_tls = true;
    } else if (!end_of_options && argument == "--force") {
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
  if (!max_connections_from_cli) {
    if (const auto env = NonEmptyEnv("TINYLAMB_MAX_CONNECTIONS");
        !env.empty()) {
      unsigned long connections = 0;
      if (!ParseBoundedUnsigned(env, 1, 65536, &connections)) {
        std::cerr << "invalid TINYLAMB_MAX_CONNECTIONS (expected 1..65536)\n";
        return 2;
      }
      options.max_connections = static_cast<size_t>(connections);
    }
  }

  std::unique_ptr<tinylamb::PostgresServer> instance;
#ifdef TINYLAMB_OS_POSIX
  // Block SIGINT/SIGTERM/SIGUSR1 before creating PostgresServer so worker
  // threads inherit the blocked mask and sigwait stops before `instance` dies.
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
      if (watcher_exiting.load(std::memory_order_acquire)) {
        break;
      }
      if (sig != SIGINT && sig != SIGTERM) {
        continue;
      }
      if (stop_signaled) {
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
  });
  const tinylamb::ScopeExit watcher_guard([&]() {
    watcher_exiting.store(true, std::memory_order_release);
    if (signal_watcher.joinable()) {
      ::pthread_kill(signal_watcher.native_handle(), SIGUSR1);
      signal_watcher.join();
    }
    server.store(nullptr, std::memory_order_release);
  });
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
