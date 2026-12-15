#include <condition_variable>
#include <random>
#include <thread>
#include <unordered_map>

#include "common/hash.hpp"
#include "protocol.hpp"

namespace dc = distcomp;
namespace fs = std::filesystem;
namespace {
struct Coordinator {
  struct SlotAssign {
    bool local = true;
    int idx = 0, remote_fd = -1;
  };
  Coordinator(std::string rip, uint16_t rport, int lcap, int rcap,
              std::string tok)
      : remote_ip(std::move(rip)),
        remote_port(rport),
        token(std::move(tok)),
        local_cap(lcap),
        remote_cap(rcap),
        remote_fds(static_cast<size_t>(rcap), -1),
        remote_busy(static_cast<size_t>(rcap)),
        local_busy(static_cast<size_t>(lcap)) {}

  uint64_t NextJobId() {
    const uint64_t id = next_job_id_.fetch_add(1, std::memory_order_relaxed);
    return id == 0 ? next_job_id_.fetch_add(1, std::memory_order_relaxed) : id;
  }
  [[nodiscard]] int ConnectRemote() const {
    return dc::ConnectTcp(remote_ip, remote_port).Release();
  }
  void WarmupConnections() {
    std::vector<std::thread> ts;
    ts.reserve(static_cast<size_t>(remote_cap));
    for (int i = 0; i < remote_cap; ++i) {
      auto run = [this, i] {
        dc::ScopedFd fd(ConnectRemote());
        const int ok = (fd.fd >= 0 &&
                        dc::AuthWarmupPing(fd.fd, token, &dc::g_stop_requested))
                           ? fd.Release()
                           : -1;
        std::scoped_lock lk(mu);
        remote_fds[static_cast<size_t>(i)] = ok;
      };
      try {
        ts.emplace_back(run);
      } catch (const std::system_error&) {
        run();
      }
    }
    for (auto& t : ts) {
      t.join();
    }
  }
  std::optional<SlotAssign> AcquireSlot(int cfd = -1, bool local_only = false) {
    if (local_only && local_cap <= 0) {
      return std::nullopt;
    }
    std::unique_lock lk(mu);
    for (;;) {
      if (cfd >= 0 && !dc::IsSocketAlive(cfd)) {
        return cv.notify_all(), std::nullopt;
      }
      const bool rem_first =
          !local_only && static_cast<int64_t>(remote_active) * local_cap <=
                             static_cast<int64_t>(local_active) * remote_cap;
      for (bool rem : {rem_first, !rem_first}) {
        if (local_only && rem) {
          continue;
        }
        auto& b = rem ? remote_busy : local_busy;
        if (auto it = std::find(b.begin(), b.end(), false); it != b.end()) {
          *it = true;
          ++(rem ? remote_active : local_active);
          const auto idx = static_cast<size_t>(it - b.begin());
          return SlotAssign{.local = !rem,
                            .idx = static_cast<int>(idx),
                            .remote_fd = rem ? remote_fds[idx] : -1};
        }
      }
      if (cfd >= 0) {
        cv.wait_for(lk, std::chrono::milliseconds(200));
      } else {
        cv.wait(lk);
      }
    }
  }
  void ReleaseSlot(SlotAssign slot, int new_fd = -1) {
    if (slot.idx < 0) {
      return;
    }
    std::scoped_lock lk(mu);
    const auto idx = static_cast<size_t>(slot.idx);
    (slot.local ? local_busy : remote_busy)[idx] = false;
    --(slot.local ? local_active : remote_active);
    if (!slot.local) {
      remote_fds[idx] = new_fd;
    }
    cv.notify_all();
  }
  static uint64_t MakeInitialJobId() {
    std::random_device rd;
    const auto now =
        static_cast<uint64_t>(dc::Clock::now().time_since_epoch().count());
    const uint64_t r =
        ((uint64_t{rd()} << 32) ^ uint64_t{rd()}) ^
        tinylamb::SplitMix64(now ^ (static_cast<uint64_t>(::getpid()) << 16));
    return r != 0 ? r : 1;
  }

  std::string remote_ip;
  uint16_t remote_port;
  std::string token;
  std::atomic<uint64_t> next_job_id_{MakeInitialJobId()};
  int local_cap, remote_cap, local_active = 0, remote_active = 0;
  std::mutex mu;
  std::condition_variable cv;
  dc::TraceLogger trace;
  std::vector<int> remote_fds;
  std::vector<bool> remote_busy, local_busy;
};

struct OutEntry {
  uint64_t gen = 0;
  uint32_t active = 0;
  std::shared_ptr<std::mutex> publish_mu = std::make_shared<std::mutex>();
};
std::mutex g_out_mu;
std::unordered_map<std::string, OutEntry> g_out_map;

fs::path ResolvePath(std::string_view cwd, std::string_view p) {
  const fs::path path(p);
  return path.is_absolute() ? path : (fs::path(cwd) / path);
}
bool IsNonDistributable(std::string_view a) {
  if (a.starts_with('@') || a.starts_with("-MJ")) {
    return true;
  }
  constexpr std::string_view kFlags =
      "|E|S|M|MM|x|-coverage|fprofile-arcs|ftest-coverage|fcoverage-mapping|"
      "fstack-usage|";
  constexpr std::string_view kValFlags =
      "|fprofile-generate|fprofile-instr-generate|fcs-profile-generate|"
      "gsplit-dwarf|save-temps|save-stats|ftime-trace|";
  const std::string_view s = a.starts_with('-') ? a.substr(1) : "";
  const std::string_view head = s.substr(0, s.find('='));
  return !s.empty() && ((s.size() == head.size() && dc::HasTok(kFlags, s)) ||
                        dc::HasTok(kValFlags, head));
}
bool ClassifyCompile(const std::vector<std::string>& argv, std::string& o_path,
                     std::string& d_path, std::string& src) {
  bool has_c = false, has_md = false, non_dist = false;
  for (size_t i = 1; i < argv.size(); ++i) {
    const std::string_view a = argv[i];
    bool joined = false;
    if (a == "-c") {
      has_c = true;
    } else if (IsNonDistributable(a)) {
      non_dist = true;
    } else if (dc::MatchFlagArg(a, argv.size(), i, "-o", joined)) {
      o_path = joined ? a.substr(2) : argv[i];
    } else if (dc::MatchFlagArg(a, argv.size(), i, "-MF", joined)) {
      d_path = joined ? a.substr(3) : argv[i];
    } else if (a == "-MD" || a == "-MMD") {
      has_md = true;
    } else if (const size_t dot = a.rfind('.');
               !a.empty() && a[0] != '-' && dot != std::string_view::npos &&
               dc::HasTok("|.cpp|.cc|.cxx|.c|.C|", a.substr(dot))) {
      src = a;
    }
  }
  if (has_c && !o_path.empty() && has_md && d_path.empty()) {
    d_path = fs::path(o_path).replace_extension(".d").string();
  }
  return !non_dist && has_c && !o_path.empty();
}

void HandleLocalClient(Coordinator& coord, dc::ScopedFd client_fd) {
  const int ufd = client_fd.fd;
  const int64_t t_recv = dc::NowUs();
  std::string req, cwd, src, o_path, d_path;
  std::vector<std::string> argv;
  if (!dc::RecvFrame(ufd, req, std::nullopt, &dc::g_stop_requested)) {
    return;
  }
  const auto* p = reinterpret_cast<const uint8_t*>(req.data());
  if (!dc::ReadCwdAndArgv(p, p + req.size(), cwd, argv)) {
    return;
  }
  auto run_local = [&](const char* kind, int slot_idx, int64_t t_acq, int ec,
                       int64_t bytes, const std::string& out, const char* note,
                       auto&& release_fn) {
    dc::SendFrame(ufd, std::string_view("\0", 1));
    dc::WaitSocketClose(ufd);
    release_fn();
    coord.trace.WriteJob(kind, "local", slot_idx, cwd, out, src, t_recv, t_acq,
                         dc::NowUs(), ec, bytes, note);
  };
  if (!ClassifyCompile(argv, o_path, d_path, src)) {
    run_local("plain", -1, t_recv, 0, 0, o_path, nullptr, [] {});
    return;
  }
  const auto slot = coord.AcquireSlot(ufd);
  if (!slot) {
    return;
  }
  dc::ScopedFd rfd(slot->remote_fd);
  bool released = false;
  auto release_now = [&] {
    if (!released) {
      released = true;
      coord.ReleaseSlot(*slot, rfd.Release());
    }
  };
  const tinylamb::ScopeExit slot_guard(release_now);
  const int64_t t_acq = dc::NowUs();
  if (!dc::IsSocketAlive(ufd)) {
    return;
  }
  if (slot->local) {
    run_local("compile", slot->idx, t_acq, 0, 0, o_path, nullptr, release_now);
    return;
  }
  std::error_code ec;
  const fs::path abs_o = ResolvePath(cwd, o_path);
  const fs::path canon_o = fs::weakly_canonical(abs_o, ec);
  const std::string out_key =
      (ec ? abs_o.lexically_normal() : canon_o).string();
  uint64_t my_gen = 0;
  std::shared_ptr<std::mutex> publish_mu;
  {
    std::scoped_lock lk(g_out_mu);
    auto& e = g_out_map[out_key];
    my_gen = ++e.gen;
    ++e.active;
    publish_mu = e.publish_mu;
  }
  const tinylamb::ScopeExit out_guard([&] {
    std::scoped_lock lk(g_out_mu);
    if (auto it = g_out_map.find(out_key);
        it != g_out_map.end() && --it->second.active == 0) {
      g_out_map.erase(it);
    }
  });
  const std::string freq =
      dc::EncodeMsg(coord.token, dc::kProtocolMagicVersion, coord.NextJobId()) +
      req;
  std::string resp;
  bool remote_ok = false;
  for (int i = 0; i < 2 && !dc::Stopped(); ++i) {
    if (rfd.fd < 0) {
      rfd.Reset(coord.ConnectRemote());
    }
    if (rfd.fd >= 0 && dc::SendFrame(rfd.fd, freq) &&
        dc::RecvFrame(rfd.fd, resp, std::nullopt, &dc::g_stop_requested)) {
      remote_ok = true;
      break;
    }
    rfd.Reset();
  }
  release_now();
  auto fallback_local = [&](const char* note, int ec_tr, int64_t ob_tr,
                            const std::string& out_tr) {
    if (!dc::IsSocketAlive(ufd)) {
      return;
    }
    if (const auto lslot = coord.AcquireSlot(ufd, /*local_only=*/true)) {
      run_local("compile", lslot->idx, dc::NowUs(), ec_tr, ob_tr, out_tr, note,
                [&] { coord.ReleaseSlot(*lslot); });
    } else if (dc::IsSocketAlive(ufd)) {
      coord.trace.WriteJob("compile", "remote", slot->idx, cwd, out_tr, src,
                           t_recv, t_acq, dc::NowUs(), 1, ob_tr, note);
      dc::SendCoordExec(
          ufd, 1, "",
          "distcomp: remote compile failed and --local-jobs is 0\n");
    }
  };
  int32_t exit_code = 1;
  std::string out_str, err_str, o_bytes, d_bytes;
  if (!remote_ok ||
      !dc::DecodeMsg(resp, exit_code, out_str, err_str, o_bytes, d_bytes)) {
    fallback_local(remote_ok ? "bad-response-fallback" : "remote-fallback", 0,
                   0, o_path);
    return;
  }
  coord.trace.WriteJob("compile", "remote", slot->idx, cwd, o_path, src, t_recv,
                       t_acq, dc::NowUs(), exit_code,
                       static_cast<int64_t>(o_bytes.size()), nullptr);
  // Lock order: publish_mu -> g_out_mu.
  const char* fb_note = nullptr;
  std::string fb_out = o_path;
  bool dead = false, superseded = false;
  {
    std::scoped_lock plk(*publish_mu);
    {
      std::scoped_lock lk(g_out_mu);
      const auto it = g_out_map.find(out_key);
      superseded = it != g_out_map.end() && it->second.gen != my_gen;
    }
    dead = !dc::IsSocketAlive(ufd);
    if (!dead && !superseded && exit_code == 0) {
      if (!dc::WriteFileAtomic(abs_o.string(), o_bytes)) {
        fb_note = "write-object-failed";
      } else if (!d_path.empty()) {
        fb_out = ResolvePath(cwd, d_path).string();
        if (!dc::WriteFileAtomic(fb_out, d_bytes)) {
          fb_note = "depfile-write-failed";
        }
      }
    }
  }
  if (dead) {
    return;
  }
  if (superseded) {
    dc::SendCoordExec(ufd, 1, "",
                      "distcomp: compile superseded by a newer build for the "
                      "same output path\n");
  } else if (fb_note != nullptr) {
    const bool o_fail = fb_note[0] == 'w';
    fallback_local(fb_note, o_fail ? 1 : 0,
                   o_fail ? static_cast<int64_t>(o_bytes.size()) : 0, fb_out);
  } else {
    dc::SendCoordExec(ufd, exit_code, out_str, err_str);
  }
}

}  // namespace

int main(int argc, char** argv) {
  if (!dc::IgnoreSigpipe()) {
    return 1;
  }
  std::string sock = "/tmp/distcomp_coord.sock", rip = "100.64.206.43", trace;
  uint16_t rport = 19876;
  int lcap = 32, rcap = 24;
  const std::string token = dc::GetEnvOr("DISTCOMP_TOKEN");
  auto fail = [](std::string_view m, std::string_view v, int rc) {
    return std::cerr << "distcomp_coord: " << m << v << "\n", rc;
  };
  for (int i = 1; i < argc; ++i) {
    const std::string_view a(argv[i]);
    const char* val = nullptr;
    if (!dc::NextFlagValue(argc, argv, i, "distcomp_coord", val)) {
      return 2;
    }
    if (a == "--sock" || a == "--remote-ip" || a == "--trace") {
      (a == "--sock" ? sock : (a == "--remote-ip" ? rip : trace)) = val;
    } else if ((a == "--remote-port" && dc::ParseNumArg(val, &rport)) ||
               ((a == "--local-jobs" || a == "--remote-jobs") &&
                dc::ParseNumArg(val, a == "--local-jobs" ? &lcap : &rcap, 0,
                                4096))) {
    } else {
      return fail("invalid/unknown option: ", a, 2);
    }
  }
  if (lcap == 0 && rcap == 0) {
    return fail("--local-jobs and --remote-jobs cannot both be 0", "", 2);
  }
  if (rcap > 0 && token.empty()) {
    return fail("DISTCOMP_TOKEN is required when --remote-jobs > 0", "", 1);
  }
  Coordinator coord(rip, rport, lcap, rcap, token);
  if (!coord.trace.Open(trace, lcap, rcap, rip, rport)) {
    return 1;
  }
  const tinylamb::ScopeExit trace_guard([&] { coord.trace.Close(); });
  coord.WarmupConnections();
  // Never unlink caller-selected sock before bind; let bind fail cleanly.
  dc::ScopedFd srv = dc::OpenUnix(sock, 256, "distcomp_coord");
  if (srv.fd < 0) {
    return 1;
  }
  const tinylamb::ScopeExit sock_guard([&] { ::unlink(sock.c_str()); });
  dc::InstallShutdownSignals();
  std::cout << "distcomp_coord ready on " << sock << " (local=" << lcap
            << ", remote=" << rcap << "@" << rip << ":" << rport << ")\n"
            << std::flush;
  return dc::RunAcceptLoop(
      srv, "distcomp_coord: failed to spawn client thread",
      [&](dc::ScopedFd cfd,
          const dc::DonePtr& done) -> std::optional<std::thread> {
        if (!dc::CheckPeerUid(
                cfd.fd, "distcomp_coord: rejecting unauthorized UNIX peer")) {
          return std::nullopt;
        }
        return std::thread([&coord, fd = std::move(cfd), done]() mutable {
          dc::RunClientHandler("distcomp_coord: client error", done, [&] {
            HandleLocalClient(coord, std::move(fd));
          });
        });
      });
}
