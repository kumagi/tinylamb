/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <array>
#include <atomic>
#include <barrier>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/platform/socket.hpp"

namespace {

using tinylamb::platform::IsValidSocketFd;
using tinylamb::platform::kInvalidSocketFd;
using tinylamb::platform::SocketFd;

// One thread plus one barrier slot per client; an unbounded value turns
// clients.reserve() and the barrier into a multi-GiB allocation (or a
// ptrdiff_t overflow) before the load generator can do any useful work.
constexpr size_t kMaxClients = 65536;
constexpr size_t kQueryMessageOverhead = 5;

struct Options {
  std::string host{"127.0.0.1"};
  uint16_t port{54321};
  bool help{false};
  size_t clients{1};
  size_t warmup_seconds{2};
  size_t measurement_seconds{10};
  std::string user{"tinylamb"};
  std::string database{"tinylamb"};
  std::string query{"SELECT SUM(id) AS checksum FROM read_scale;"};
};

void AppendUint32(std::string* output, uint32_t value) {
  output->push_back(static_cast<char>((value >> 24U) & 0xffU));
  output->push_back(static_cast<char>((value >> 16U) & 0xffU));
  output->push_back(static_cast<char>((value >> 8U) & 0xffU));
  output->push_back(static_cast<char>(value & 0xffU));
}

uint32_t ReadUint32(std::string_view input, size_t offset) {
  const auto* data = reinterpret_cast<const unsigned char*>(input.data());
  return (static_cast<uint32_t>(data[offset]) << 24U) |
         (static_cast<uint32_t>(data[offset + 1]) << 16U) |
         (static_cast<uint32_t>(data[offset + 2]) << 8U) |
         static_cast<uint32_t>(data[offset + 3]);
}

bool SendAll(SocketFd fd, const std::string& bytes) {
  size_t offset = 0;
  while (offset < bytes.size()) {
    const ssize_t sent = tinylamb::platform::SendNoSignal(
        fd, bytes.data() + offset, bytes.size() - offset);
    if (sent > 0) {
      offset += static_cast<size_t>(sent);
      continue;
    }
    if (sent < 0 && errno == EINTR) {
      continue;
    }
    return false;
  }
  return true;
}

enum class ReadStatus { kReady, kStopped, kError };

bool IsKnownPgBackendMessageType(char type) {
  switch (type) {
    case '1':  // ParseComplete
    case '2':  // BindComplete
    case '3':  // CloseComplete
    case 'A':  // NotificationResponse
    case 'C':  // CommandComplete
    case 'D':  // DataRow
    case 'E':  // ErrorResponse
    case 'G':  // CopyInResponse
    case 'H':  // CopyOutResponse
    case 'I':  // EmptyQueryResponse
    case 'K':  // BackendKeyData
    case 'N':  // NoticeResponse
    case 'R':  // Authentication*
    case 'S':  // ParameterStatus
    case 'T':  // RowDescription
    case 'V':  // FunctionCallResponse
    case 'W':  // CopyBothResponse
    case 'Z':  // ReadyForQuery
    case 'c':  // CopyDone
    case 'd':  // CopyData
    case 'n':  // NoData
    case 's':  // PortalSuspended
    case 't':  // ParameterDescription
    case 'v':  // NegotiateProtocolVersion
      return true;
    default:
      return false;
  }
}

ReadStatus ReadUntilReady(SocketFd fd, bool* server_error,
                          const std::atomic<bool>* stopping = nullptr,
                          bool require_command_complete = false,
                          bool require_data_row = false) {
  bool saw_command_complete = false;
  bool saw_data_row = false;
  std::string input;
  const auto deadline =
      stopping == nullptr
          ? std::optional<std::chrono::steady_clock::time_point>(
                std::chrono::steady_clock::now() + std::chrono::seconds(10))
          : std::nullopt;
  while (true) {
    pollfd descriptor{.fd = static_cast<decltype(pollfd::fd)>(fd),
                      .events = POLLIN,
                      .revents = 0};
    const int poll_result =
        tinylamb::platform::PollSockets(&descriptor, 1, 100);
    if (poll_result == 0) {
      if (stopping != nullptr && stopping->load()) {
        return ReadStatus::kStopped;
      }
      if (deadline.has_value() &&
          std::chrono::steady_clock::now() >= *deadline) {
        return ReadStatus::kError;
      }
      continue;
    }
    if (poll_result < 0) {
      return ReadStatus::kError;
    }
    std::array<char, 8192> buffer{};
    const ssize_t received =
        tinylamb::platform::RecvSocket(fd, buffer.data(), buffer.size(), 0);
    if (received <= 0) {
      return ReadStatus::kError;
    }
    input.append(buffer.data(), static_cast<size_t>(received));
    constexpr uint32_t kMaxFrameBytes = 64U * 1024U * 1024U;
    size_t cursor = 0;
    while (cursor + 5 <= input.size()) {
      const uint32_t length = ReadUint32(input, cursor + 1);
      if (length < 4 || length > kMaxFrameBytes) {
        return ReadStatus::kError;
      }
      if (cursor + 1 + length > input.size()) {
        break;
      }
      const char type = input[cursor];
      if (!IsKnownPgBackendMessageType(type)) {
        return ReadStatus::kError;
      }
      if (type == 'R' && length >= 8 && ReadUint32(input, cursor + 5) != 0) {
        // Server requested password/SASL authentication which this benchmark
        // client does not implement; fail immediately instead of hanging.
        *server_error = true;
        return ReadStatus::kError;
      }
      if (type == 'E') {
        *server_error = true;
      } else if (type == 'C') {
        saw_command_complete = true;
      } else if (type == 'D') {
        if (length < 6) {
          return ReadStatus::kError;
        }
        saw_data_row = true;
      }
      cursor += 1 + length;
      if (type == 'Z') {
        if (require_command_complete && !*server_error &&
            !saw_command_complete) {
          return ReadStatus::kError;
        }
        if (require_data_row && !*server_error && !saw_data_row) {
          return ReadStatus::kError;
        }
        return ReadStatus::kReady;
      }
    }
    if (cursor != 0) {
      input.erase(0, cursor);
    }
  }
}

std::string StartupMessage(const Options& options) {
  std::string message;
  AppendUint32(&message, 0);
  AppendUint32(&message, 196608);
  message += "user";
  message.push_back('\0');
  message += options.user;
  message.push_back('\0');
  message += "database";
  message.push_back('\0');
  message += options.database;
  message.append(2, '\0');
  const auto length = static_cast<uint32_t>(message.size());
  message[0] = static_cast<char>((length >> 24U) & 0xffU);
  message[1] = static_cast<char>((length >> 16U) & 0xffU);
  message[2] = static_cast<char>((length >> 8U) & 0xffU);
  message[3] = static_cast<char>(length & 0xffU);
  return message;
}

std::string QueryMessage(std::string_view query) {
  std::string message(1, 'Q');
  AppendUint32(&message,
               static_cast<uint32_t>(query.size() + kQueryMessageOverhead));
  message.append(query);
  message.push_back('\0');
  return message;
}

SocketFd Connect(const Options& options) {
  const SocketFd fd =
      tinylamb::platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
  if (!IsValidSocketFd(fd)) {
    return kInvalidSocketFd;
  }
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(options.port);
  if (inet_pton(AF_INET, options.host.c_str(), &address.sin_addr) != 1 ||
      connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) !=
          0 ||
      !SendAll(fd, StartupMessage(options))) {
    tinylamb::platform::CloseSocket(fd);
    return kInvalidSocketFd;
  }
  bool server_error = false;
  if (ReadUntilReady(fd, &server_error) != ReadStatus::kReady || server_error) {
    tinylamb::platform::CloseSocket(fd);
    return kInvalidSocketFd;
  }
  return fd;
}

bool ParsePositive(std::string_view input, size_t* result) {
  if (input.empty() || input.front() == '-' || input.front() == '+' ||
      std::isspace(static_cast<unsigned char>(input.front())) != 0) {
    return false;
  }
  char* end = nullptr;
  const std::string value(input);
  errno = 0;
  const unsigned long long parsed = std::strtoull(value.c_str(), &end, 10);
  if (errno != 0 || end == value.c_str() || *end != '\0' || parsed == 0 ||
      parsed > std::numeric_limits<size_t>::max()) {
    return false;
  }
  *result = static_cast<size_t>(parsed);
  return true;
}

bool ParseOptions(int argc, char** argv, Options* options) {
  for (int i = 1; i < argc; ++i) {
    const std::string_view argument(argv[i]);
    if (argument == "--help") {
      // A standalone flag carries no value: consume it and let main() exit
      // successfully after printing usage, like the other benchmarks do.
      options->help = true;
      continue;
    }
    if (i + 1 >= argc) {
      return false;
    }
    const std::string_view value(argv[++i]);
    if (argument == "--host") {
      options->host = value;
    } else if (argument == "--port") {
      size_t port = 0;
      if (!ParsePositive(value, &port) ||
          port > std::numeric_limits<uint16_t>::max()) {
        return false;
      }
      options->port = static_cast<uint16_t>(port);
    } else if (argument == "--clients") {
      size_t clients = 0;
      if (!ParsePositive(value, &clients) || clients > kMaxClients) {
        return false;
      }
      options->clients = clients;
    } else if (argument == "--warmup") {
      if (!ParsePositive(value, &options->warmup_seconds)) {
        return false;
      }
    } else if (argument == "--seconds") {
      if (!ParsePositive(value, &options->measurement_seconds)) {
        return false;
      }
    } else if (argument == "--user") {
      options->user = value;
    } else if (argument == "--database") {
      options->database = value;
    } else if (argument == "--query") {
      if (value.size() >
          std::numeric_limits<int32_t>::max() - kQueryMessageOverhead) {
        return false;
      }
      options->query = value;
    } else {
      return false;
    }
  }
  return true;
}

void Usage() {
  std::cerr << "usage: tinylamb_pg_read_benchmark [--host ADDRESS] "
               "[--port PORT] [--clients COUNT] [--warmup SECONDS] "
               "[--seconds SECONDS] [--user USER] [--database DATABASE] "
               "[--query SQL] [--help]\n"
               "clients must be in [1, 65536].\n";
}

}  // namespace

int main(int argc, char** argv) {
  Options options;
  if (!ParseOptions(argc, argv, &options)) {
    Usage();
    return 2;
  }
  if (options.help) {
    Usage();
    return 0;
  }

  std::barrier ready(static_cast<std::ptrdiff_t>(options.clients + 1));
  std::atomic<bool> measuring{false};
  std::atomic<bool> stopping{false};
  std::atomic<uint64_t> completed{0};
  std::atomic<uint64_t> warmup_errors{0};
  std::atomic<uint64_t> errors{0};
  const std::string query_message = QueryMessage(options.query);
  std::vector<std::thread> clients;
  clients.reserve(options.clients);
  try {
    for (size_t i = 0; i < options.clients; ++i) {
      clients.emplace_back([&] {
        const SocketFd fd = Connect(options);
        if (!IsValidSocketFd(fd)) {
          warmup_errors.fetch_add(1);
          ready.arrive_and_drop();
          return;
        }
        ready.arrive_and_wait();
        if (stopping.load()) {
          tinylamb::platform::CloseSocket(fd);
          return;
        }
        while (!stopping.load()) {
          const bool started_in_window = measuring.load();
          bool server_error = false;
          if (!SendAll(fd, query_message)) {
            if (started_in_window || measuring.load()) {
              errors.fetch_add(1);
            } else {
              warmup_errors.fetch_add(1);
            }
            break;
          }
          const ReadStatus status = ReadUntilReady(
              fd, &server_error, &stopping, /*require_command_complete=*/true,
              /*require_data_row=*/true);
          if (status == ReadStatus::kStopped) {
            break;
          }
          if (status != ReadStatus::kReady || server_error) {
            if (started_in_window || measuring.load()) {
              errors.fetch_add(1);
            } else {
              warmup_errors.fetch_add(1);
            }
            break;
          }
          if (started_in_window && measuring.load()) {
            completed.fetch_add(1);
          }
        }
        if (!SendAll(fd, std::string("X\0\0\0\4", 5))) {
          std::cerr << "warning: failed to send Terminate message\n";
        }
        tinylamb::platform::CloseSocket(fd);
      });
    }
  } catch (const std::system_error& error) {
    stopping.store(true);
    for (size_t missing = clients.size(); missing < options.clients;
         ++missing) {
      ready.arrive_and_drop();
    }
    ready.arrive_and_wait();
    for (std::thread& client : clients) {
      client.join();
    }
    std::cerr << "failed to create client thread: " << error.what() << '\n';
    return 1;
  }

  ready.arrive_and_wait();
  std::this_thread::sleep_for(std::chrono::seconds(options.warmup_seconds));
  completed.store(0);
  errors.store(0);
  measuring.store(true);
  const auto start = std::chrono::steady_clock::now();
  std::this_thread::sleep_for(
      std::chrono::seconds(options.measurement_seconds));
  const auto end = std::chrono::steady_clock::now();
  measuring.store(false);
  stopping.store(true);
  for (std::thread& client : clients) {
    client.join();
  }
  const double elapsed = std::chrono::duration<double>(end - start).count();
  const uint64_t transactions = completed.load();

  std::cout << "clients=" << options.clients << '\n'
            << "warmup_seconds=" << options.warmup_seconds << '\n'
            << "measurement_seconds=" << options.measurement_seconds << '\n'
            << "completed_queries=" << transactions << '\n'
            << "warmup_errors=" << warmup_errors.load() << '\n'
            << "errors=" << errors.load() << '\n'
            << "qps=" << static_cast<double>(transactions) / elapsed << '\n';
  if (transactions == 0 && errors.load() == 0) {
    std::cerr << "no queries completed during measurement window\n";
  }
  return (errors.load() == 0 && transactions > 0) ? 0 : 1;
}
