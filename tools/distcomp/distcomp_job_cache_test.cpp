#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "job_cache.hpp"
#include "protocol.hpp"

namespace {

namespace fs = std::filesystem;

#define CHECK(cond)                                                  \
  do {                                                               \
    if (!(cond)) {                                                   \
      std::cerr << "CHECK failed at " << __FILE__ << ":" << __LINE__ \
                << ": " #cond "\n";                                  \
      throw std::runtime_error("check failed");                      \
    }                                                                \
  } while (0)

void TestProtocolU64RoundTrip() {
  const std::vector<uint64_t> values = {
      0ULL,
      1ULL,
      0xFFFFFFFFULL,
      0x100000000ULL,
      0x0123456789ABCDEFULL,
      0xFFFFFFFFFFFFFFFFULL,
  };
  std::string buf;
  for (uint64_t v : values) {
    distcomp::AppendU64(buf, v);
  }

  const auto* p = reinterpret_cast<const uint8_t*>(buf.data());
  const auto* end = p + buf.size();
  for (uint64_t expected : values) {
    uint64_t got = 0;
    CHECK(distcomp::ReadU64(p, end, got));
    CHECK(got == expected);
  }
  uint64_t extra = 0;
  CHECK(!distcomp::ReadU64(p, end, extra));

  std::string truncated(7, '\0');
  const auto* tp = reinterpret_cast<const uint8_t*>(truncated.data());
  CHECK(!distcomp::ReadU64(tp, tp + truncated.size(), extra));

  // RecvFrame enforces custom / pre-auth frame byte limits before allocating.
  std::array<int, 2> sp{-1, -1};
  CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, sp.data()) == 0);
  distcomp::ScopedFd read_fd(sp[0]);
  distcomp::ScopedFd write_fd(sp[1]);
  const uint32_t oversized_net = htonl(distcomp::kMaxPreAuthFrameBytes + 1U);
  CHECK(distcomp::WriteAll(write_fd.fd, &oversized_net, sizeof(oversized_net)));
  write_fd.Reset();
  std::string recv_buf;
  CHECK(!distcomp::RecvFrame(read_fd.fd, recv_buf, std::nullopt, nullptr,
                             distcomp::kMaxPreAuthFrameBytes));
}

void TestCompletedReplayDeduplicates() {
  distcomp::JobDedupCache cache(16, 1024);
  std::atomic<int> executions{0};

  auto run = [&](uint64_t id, const std::string& payload) {
    return cache.ExecuteOrJoin(id, [&]() -> std::optional<distcomp::JobResult> {
      executions.fetch_add(1, std::memory_order_relaxed);
      return distcomp::JobResult{.response = payload, .cacheable = true};
    });
  };

  auto r1 = run(42, "resp-42");
  auto r2 = run(42, "should-not-run");
  auto r3 = run(43, "resp-43");

  CHECK(r1.has_value() && *r1 == "resp-42");
  CHECK(r2.has_value() && *r2 == "resp-42");
  CHECK(r3.has_value() && *r3 == "resp-43");
  CHECK(executions.load() == 2);
  CHECK(cache.CachedCount() == 2);
  CHECK(cache.InFlightCount() == 0);
}

void TestInFlightJoinDeduplicates() {
  distcomp::JobDedupCache cache(16, 1024);
  std::atomic<int> executions{0};
  std::promise<void> started;
  std::promise<void> release;
  auto release_fut = release.get_future().share();

  auto leader = std::async(std::launch::async, [&] {
    return cache.ExecuteOrJoin(
        100, [&]() -> std::optional<distcomp::JobResult> {
          executions.fetch_add(1, std::memory_order_relaxed);
          started.set_value();
          release_fut.wait();
          return distcomp::JobResult{.response = "shared-result",
                                     .cacheable = true};
        });
  });

  started.get_future().wait();
  CHECK(cache.InFlightCount() == 1);

  auto waiter1 = std::async(std::launch::async, [&] {
    return cache.ExecuteOrJoin(
        100, [&]() -> std::optional<distcomp::JobResult> {
          executions.fetch_add(1, std::memory_order_relaxed);
          return distcomp::JobResult{.response = "wrong-1", .cacheable = true};
        });
  });
  auto waiter2 = std::async(std::launch::async, [&] {
    return cache.ExecuteOrJoin(
        100, [&]() -> std::optional<distcomp::JobResult> {
          executions.fetch_add(1, std::memory_order_relaxed);
          return distcomp::JobResult{.response = "wrong-2", .cacheable = true};
        });
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  release.set_value();

  auto r0 = leader.get();
  auto r1 = waiter1.get();
  auto r2 = waiter2.get();

  CHECK(r0.has_value() && *r0 == "shared-result");
  CHECK(r1.has_value() && *r1 == "shared-result");
  CHECK(r2.has_value() && *r2 == "shared-result");
  CHECK(executions.load() == 1);
  CHECK(cache.InFlightCount() == 0);
  CHECK(cache.CachedCount() == 1);
}

void TestLruEvictionByCountAndBytes() {
  distcomp::JobDedupCache cache(2, 20);
  std::atomic<int> executions{0};

  auto run = [&](uint64_t id, const std::string& payload) {
    return cache.ExecuteOrJoin(id, [&]() -> std::optional<distcomp::JobResult> {
      executions.fetch_add(1, std::memory_order_relaxed);
      return distcomp::JobResult{.response = payload, .cacheable = true};
    });
  };

  CHECK(run(1, "12345678") == "12345678");
  CHECK(run(2, "abcdefgh") == "abcdefgh");
  CHECK(cache.CachedCount() == 2);
  CHECK(cache.CachedBytes() == 16);

  // Touch job 1 so job 2 becomes LRU.
  CHECK(run(1, "unused") == "12345678");
  CHECK(executions.load() == 2);

  // Inserting job 3 evicts job 2 (entry cap = 2).
  CHECK(run(3, "zzzzzzzz") == "zzzzzzzz");
  CHECK(cache.CachedCount() == 2);
  CHECK(run(1, "unused") == "12345678");
  CHECK(executions.load() == 3);

  // Inserting a 15-byte entry evicts existing entries to stay within 20 bytes.
  CHECK(run(4, std::string(15, 'x')) == std::string(15, 'x'));
  CHECK(cache.CachedCount() == 1);
  CHECK(cache.CachedBytes() == 15);

  // Oversized response (> max_bytes) is returned but not cached.
  CHECK(run(5, std::string(25, 'y')) == std::string(25, 'y'));
  CHECK(cache.CachedCount() == 1);
  CHECK(cache.CachedBytes() == 15);
}

void TestUncacheableAndLeaderFailure() {
  distcomp::JobDedupCache cache(8, 1024);
  std::atomic<int> executions{0};

  auto r1 = cache.ExecuteOrJoin(7, [&]() -> std::optional<distcomp::JobResult> {
    executions.fetch_add(1, std::memory_order_relaxed);
    return distcomp::JobResult{.response = "fork failed", .cacheable = false};
  });
  CHECK(r1.has_value() && *r1 == "fork failed");
  CHECK(cache.CachedCount() == 0);

  auto r2 = cache.ExecuteOrJoin(7, [&]() -> std::optional<distcomp::JobResult> {
    executions.fetch_add(1, std::memory_order_relaxed);
    return distcomp::JobResult{.response = "ok", .cacheable = true};
  });
  CHECK(r2.has_value() && *r2 == "ok");
  CHECK(executions.load() == 2);

  // Leader returning std::nullopt unblocks waiters cleanly.
  std::promise<void> started;
  std::promise<void> release;
  auto leader = std::async(std::launch::async, [&] {
    return cache.ExecuteOrJoin(8, [&]() -> std::optional<distcomp::JobResult> {
      started.set_value();
      release.get_future().wait();
      return std::nullopt;
    });
  });
  started.get_future().wait();
  auto waiter = std::async(std::launch::async, [&] {
    return cache.ExecuteOrJoin(8, [&]() -> std::optional<distcomp::JobResult> {
      return distcomp::JobResult{.response = "unexpected", .cacheable = true};
    });
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(15));
  release.set_value();
  CHECK(!leader.get().has_value());
  CHECK(!waiter.get().has_value());
  CHECK(cache.InFlightCount() == 0);

  // Leader throwing cleans up in_flight_ so subsequent callers are not wedged.
  bool threw = false;
  try {
    (void)cache.ExecuteOrJoin(9, [&]() -> std::optional<distcomp::JobResult> {
      throw std::runtime_error("boom");
    });
  } catch (const std::runtime_error&) {
    threw = true;
  }
  CHECK(threw);
  CHECK(cache.InFlightCount() == 0);
}

uint16_t PickEphemeralPort() {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  CHECK(fd >= 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = 0;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  CHECK(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  socklen_t len = sizeof(addr);
  CHECK(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) == 0);
  uint16_t port = ntohs(addr.sin_port);
  ::close(fd);
  return port;
}

int ConnectLocalhost(uint16_t port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return -1;
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return -1;
  }
  return fd;
}

std::string BuildWorkerRequest(const std::string& token, uint32_t proto_ver,
                               uint64_t job_id, const std::string& cwd,
                               const std::vector<std::string>& argv) {
  std::string frame;
  distcomp::AppendStr(frame, token);
  distcomp::AppendU32(frame, proto_ver);
  distcomp::AppendU64(frame, job_id);
  distcomp::AppendStr(frame, cwd);
  distcomp::AppendU32(frame, static_cast<uint32_t>(argv.size()));
  for (const auto& arg : argv) {
    distcomp::AppendStr(frame, arg);
  }
  return frame;
}

struct DecodedResponse {
  int32_t exit_code = -1;
  std::string out;
  std::string err;
  std::string o_bytes;
  std::string d_bytes;
};

DecodedResponse DecodeWorkerResponse(const std::string& resp) {
  DecodedResponse d;
  const auto* p = reinterpret_cast<const uint8_t*>(resp.data());
  const auto* end = p + resp.size();
  CHECK(distcomp::ReadI32(p, end, d.exit_code));
  CHECK(distcomp::ReadStr(p, end, d.out));
  CHECK(distcomp::ReadStr(p, end, d.err));
  CHECK(distcomp::ReadStr(p, end, d.o_bytes));
  CHECK(distcomp::ReadStr(p, end, d.d_bytes));
  return d;
}

size_t CountLines(const fs::path& path) {
  std::ifstream in(path);
  size_t lines = 0;
  std::string line;
  while (std::getline(in, line)) {
    ++lines;
  }
  return lines;
}

void TestWorkerEndToEndDeduplication(const std::string& worker_bin) {
  const uint16_t port = PickEphemeralPort();
  const std::string token = "test-secret-token";

  std::string tmp_tmpl =
      (fs::temp_directory_path() / "distcomp_dedup_test_XXXXXX").string();
  char* tmp_c = ::mkdtemp(tmp_tmpl.data());
  CHECK(tmp_c != nullptr);
  const fs::path tmp_dir(tmp_c);
  const tinylamb::ScopeExit tmp_guard([&] {
    std::error_code ec;
    fs::remove_all(tmp_dir, ec);
  });

  const fs::path script_path = tmp_dir / "fake_cc.sh";
  {
    std::ofstream script(script_path);
    script << "#!/bin/sh\n"
           << "set -eu\n"
           << "counter_file=\"$1\"\n"
           << "sleep_sec=\"$2\"\n"
           << "shift 2\n"
           << "out=\"\"\n"
           << "while [ $# -gt 0 ]; do\n"
           << "  if [ \"$1\" = \"-o\" ]; then\n"
           << "    out=\"$2\"\n"
           << "    shift 2\n"
           << "  else\n"
           << "    shift\n"
           << "  fi\n"
           << "done\n"
           << "if [ \"$sleep_sec\" != \"0\" ]; then\n"
           << "  sleep \"$sleep_sec\"\n"
           << "fi\n"
           << "echo run >> \"$counter_file\"\n"
           << "printf 'OBJ-PAYLOAD' > \"$out\"\n"
           << "echo 'compiler-stdout'\n";
  }
  CHECK(::chmod(script_path.c_str(), 0755) == 0);

  const auto previous_token =
      tinylamb::platform::GetEnvString("DISTCOMP_TOKEN");
  CHECK(tinylamb::platform::SetEnv("DISTCOMP_TOKEN", token.c_str()) == 0);
  const tinylamb::ScopeExit restore_token([&] {
    if (previous_token) {
      tinylamb::platform::SetEnv("DISTCOMP_TOKEN", previous_token->c_str());
    } else {
      tinylamb::platform::UnsetEnv("DISTCOMP_TOKEN");
    }
  });
  const std::string port_str = std::to_string(port);
  pid_t worker_pid = ::fork();
  CHECK(worker_pid >= 0);
  if (worker_pid == 0) {
    ::prctl(PR_SET_PDEATHSIG, SIGTERM);
    ::execl(worker_bin.c_str(), worker_bin.c_str(), "--bind", "127.0.0.1",
            "--port", port_str.c_str(), nullptr);
    ::_exit(127);
  }
  tinylamb::ScopeExit worker_guard([&] {
    ::kill(worker_pid, SIGTERM);
    int st = 0;
    while (::waitpid(worker_pid, &st, 0) < 0 && errno == EINTR) {
    }
  });

  int fd1 = -1;
  for (int attempt = 0; attempt < 100; ++attempt) {
    fd1 = ConnectLocalhost(port);
    if (fd1 >= 0) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  CHECK(fd1 >= 0);

  // 1. Completed-job replay across separate connections must not re-run
  // command.
  const fs::path counter1 = tmp_dir / "counter1.txt";
  const std::string req1 = BuildWorkerRequest(
      token, distcomp::kProtocolMagicVersion, 1001, tmp_dir.string(),
      {script_path.string(), counter1.string(), "0", "-c", "-o", "a.o"});
  CHECK(distcomp::SendFrame(fd1, req1));
  std::string raw_resp1;
  CHECK(distcomp::RecvFrame(fd1, raw_resp1));
  ::close(fd1);

  DecodedResponse d1 = DecodeWorkerResponse(raw_resp1);
  if (d1.exit_code != 0) {
    std::cerr << "d1.exit_code=" << d1.exit_code << " err=" << d1.err << "\n";
  }
  CHECK(d1.exit_code == 0);
  CHECK(d1.out == "compiler-stdout\n");
  CHECK(d1.o_bytes == "OBJ-PAYLOAD");
  CHECK(CountLines(counter1) == 1);

  int fd2 = ConnectLocalhost(port);
  CHECK(fd2 >= 0);
  CHECK(distcomp::SendFrame(fd2, req1));
  std::string raw_resp1_retry;
  CHECK(distcomp::RecvFrame(fd2, raw_resp1_retry));
  ::close(fd2);
  CHECK(raw_resp1_retry == raw_resp1);
  CHECK(CountLines(counter1) == 1);

  // 2. In-flight deduplication when the first connection drops mid-compile.
  const fs::path counter2 = tmp_dir / "counter2.txt";
  const std::string req2 = BuildWorkerRequest(
      token, distcomp::kProtocolMagicVersion, 2002, tmp_dir.string(),
      {script_path.string(), counter2.string(), "0.3", "-c", "-o", "b.o"});

  int fd3 = ConnectLocalhost(port);
  CHECK(fd3 >= 0);
  CHECK(distcomp::SendFrame(fd3, req2));
  // Let the worker receive the frame and start executing, then drop fd3.
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  ::close(fd3);

  // Immediately reconnect and resend the same job_id while still in-flight.
  int fd4 = ConnectLocalhost(port);
  CHECK(fd4 >= 0);
  CHECK(distcomp::SendFrame(fd4, req2));
  std::string raw_resp2;
  CHECK(distcomp::RecvFrame(fd4, raw_resp2));
  ::close(fd4);

  DecodedResponse d2 = DecodeWorkerResponse(raw_resp2);
  CHECK(d2.exit_code == 0);
  CHECK(d2.o_bytes == "OBJ-PAYLOAD");
  CHECK(CountLines(counter2) == 1);

  // 3. Invalid protocol version or job_id == 0 is rejected (connection closed).
  int fd5 = ConnectLocalhost(port);
  CHECK(fd5 >= 0);
  const std::string bad_ver_req = BuildWorkerRequest(
      token, 0xDEADBEEFU, 3003, tmp_dir.string(), {"/bin/true"});
  CHECK(distcomp::SendFrame(fd5, bad_ver_req));
  std::string bad_resp;
  CHECK(!distcomp::RecvFrame(fd5, bad_resp));
  ::close(fd5);

  int fd6 = ConnectLocalhost(port);
  CHECK(fd6 >= 0);
  const std::string zero_id_req =
      BuildWorkerRequest(token, distcomp::kProtocolMagicVersion, 0,
                         tmp_dir.string(), {"/bin/true"});
  CHECK(distcomp::SendFrame(fd6, zero_id_req));
  CHECK(!distcomp::RecvFrame(fd6, bad_resp));
  ::close(fd6);

  // 4. Auth ping (#39694) authenticates a connection and returns an ack frame.
  int fd7 = ConnectLocalhost(port);
  CHECK(fd7 >= 0);
  std::string ping_req;
  distcomp::AppendStr(ping_req, token);
  distcomp::AppendU32(ping_req, distcomp::kProtocolAuthPing);
  CHECK(distcomp::SendFrame(fd7, ping_req));
  std::string ping_ack;
  CHECK(distcomp::RecvFrame(fd7, ping_ack));
  {
    const auto* p = reinterpret_cast<const uint8_t*>(ping_ack.data());
    const auto* end = p + ping_ack.size();
    uint32_t magic = 0;
    CHECK(distcomp::ReadU32(p, end, magic));
    CHECK(magic == distcomp::kProtocolAuthPing);
    CHECK(p == end);
  }
  ::close(fd7);

  // 5. Pre-exec failures (#39693): missing cwd and missing compiler return
  // exit 127 with a non-empty diagnostic on stderr.
  int fd8 = ConnectLocalhost(port);
  CHECK(fd8 >= 0);
  const std::string bad_cwd_req =
      BuildWorkerRequest(token, distcomp::kProtocolMagicVersion, 4001,
                         (tmp_dir / "no_such_dir").string(), {"/bin/true"});
  CHECK(distcomp::SendFrame(fd8, bad_cwd_req));
  std::string bad_cwd_resp;
  CHECK(distcomp::RecvFrame(fd8, bad_cwd_resp));
  DecodedResponse d_cwd = DecodeWorkerResponse(bad_cwd_resp);
  CHECK(d_cwd.exit_code == 127);
  CHECK(d_cwd.err.find("chdir failed") != std::string::npos);

  const std::string bad_bin_req =
      BuildWorkerRequest(token, distcomp::kProtocolMagicVersion, 4002,
                         tmp_dir.string(), {"/nonexistent/distcomp_no_bin"});
  CHECK(distcomp::SendFrame(fd8, bad_bin_req));
  std::string bad_bin_resp;
  CHECK(distcomp::RecvFrame(fd8, bad_bin_resp));
  DecodedResponse d_bin = DecodeWorkerResponse(bad_bin_resp);
  CHECK(d_bin.exit_code == 127);
  CHECK(d_bin.err.find("execvp failed") != std::string::npos);
  ::close(fd8);

  // 6. Artifact-read FIFO safety (#39691): a compiler wrapper that creates a
  // FIFO at -o must fail promptly instead of blocking in open(O_RDONLY).
  const fs::path fifo_script = tmp_dir / "fifo_cc.sh";
  {
    std::ofstream s(fifo_script);
    s << "#!/bin/sh\n"
      << "set -eu\n"
      << "out=\"\"\n"
      << "while [ $# -gt 0 ]; do\n"
      << "  if [ \"$1\" = \"-o\" ]; then out=\"$2\"; shift 2; else shift; fi\n"
      << "done\n"
      << "mkfifo \"$out\"\n";
  }
  CHECK(::chmod(fifo_script.c_str(), 0755) == 0);
  int fd9 = ConnectLocalhost(port);
  CHECK(fd9 >= 0);
  const std::string fifo_req = BuildWorkerRequest(
      token, distcomp::kProtocolMagicVersion, 4003, tmp_dir.string(),
      {fifo_script.string(), "-c", "-o", "fifo.o"});
  CHECK(distcomp::SendFrame(fd9, fifo_req));
  std::string fifo_resp;
  const auto fifo_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(3);
  CHECK(distcomp::RecvFrame(fd9, fifo_resp, fifo_deadline));
  DecodedResponse d_fifo = DecodeWorkerResponse(fifo_resp);
  CHECK(d_fifo.exit_code != 0);
  CHECK(d_fifo.err.find("non-regular") != std::string::npos);

  // 8. Oversized pre-auth frame header is rejected before reading payload.
  {
    const int fd10 = ConnectLocalhost(port);
    CHECK(fd10 >= 0);
    const distcomp::ScopedFd fd10_guard(fd10);
    const uint32_t big_len = htonl(distcomp::kMaxPreAuthFrameBytes + 1U);
    CHECK(distcomp::WriteAll(fd10, &big_len, sizeof(big_len)));
    std::string dropped;
    CHECK(!distcomp::RecvFrame(fd10, dropped));
  }

  // 7. Mid-frame partial header + SIGTERM (#39687): worker must shut down
  // cleanly within 2 seconds instead of hanging in RecvFrame.
  const std::array<uint8_t, 2> partial_hdr{};
  CHECK(distcomp::WriteAll(fd9, partial_hdr.data(), partial_hdr.size()));
  ::kill(worker_pid, SIGTERM);
  bool reaped = false;
  for (int i = 0; i < 100; ++i) {
    int st = 0;
    const pid_t w = ::waitpid(worker_pid, &st, WNOHANG);
    if (w == worker_pid) {
      reaped = true;
      worker_guard.Release();
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  ::close(fd9);
  CHECK(reaped);
}

}  // namespace

int main(int argc, char** argv) try {
  CHECK(std::signal(SIGPIPE, SIG_IGN) != SIG_ERR);
  if (argc < 2) {
    std::cerr << "usage: " << argv[0]
              << " <path-to-distcomp_worker> | --unit-only\n";
    return 2;
  }
  TestProtocolU64RoundTrip();
  TestCompletedReplayDeduplicates();
  TestInFlightJoinDeduplicates();
  TestLruEvictionByCountAndBytes();
  TestUncacheableAndLeaderFailure();
  if (std::string(argv[1]) == "--unit-only") {
    std::cout << "distcomp_job_cache_test: UNIT TESTS PASSED (E2E skipped)\n";
    return 0;
  }
  TestWorkerEndToEndDeduplication(argv[1]);
  std::cout << "distcomp_job_cache_test: ALL PASSED\n";
  return 0;
} catch (const std::exception&) {
  return 1;
}
