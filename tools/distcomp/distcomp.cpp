#include "protocol.hpp"

namespace dc = distcomp;
namespace {
[[noreturn]] void ExecLocal(int argc, char** argv, dc::ScopedFd& fd) {
  fd.Reset();
  if (std::signal(SIGPIPE, SIG_DFL) == SIG_ERR) {
    std::perror("signal SIGPIPE");
    ::_exit(127);
  }
  std::vector<char*> args(argv + 1, argv + argc);
  args.push_back(nullptr);
  ::execvp(args[0], args.data());
  std::perror("execvp");
  ::_exit(127);
}
}  // namespace

int main(int argc, char** argv) {
  if (!dc::IgnoreSigpipe() || argc < 2) {
    if (argc < 2) {
      std::cerr << "Usage: distcomp <compiler> [args...]\n";
    }
    return 1;
  }
  dc::ScopedFd fd;
  const std::string sock =
      dc::GetEnvOr("DISTCOMP_SOCK", "/tmp/distcomp_coord.sock");
  if (sock.size() >= sizeof(sockaddr_un{}.sun_path)) {
    std::cerr << "DISTCOMP_SOCK is too long, using local compiler\n";
    ExecLocal(argc, argv, fd);
  }
  fd = dc::OpenUnix(sock);
  std::array<char, 4096> cwd{};
  if (fd.fd < 0 ||
      !dc::CheckPeerUid(fd.fd,
                        "distcomp: rejecting untrusted coordinator peer") ||
      ::getcwd(cwd.data(), cwd.size()) == nullptr) {
    ExecLocal(argc, argv, fd);
  }
  std::string req = dc::EncodeMsg(std::string_view(cwd.data()),
                                  static_cast<uint32_t>(argc - 1));
  for (int i = 1; i < argc; ++i) {
    dc::AppendStr(req, argv[i]);
  }
  std::string resp;
  if (!dc::SendFrame(fd.fd, req, false) || !dc::RecvFrame(fd.fd, resp) ||
      resp.empty()) {
    ExecLocal(argc, argv, fd);
  }
  if (resp[0] == 0) {
    // Keep fd open across execvp so coordinator holds the local slot.
    (void)fd.Release();
    ExecLocal(argc, argv, fd);
  }
  fd.Reset();
  int32_t ec = 1;
  std::string out, err;
  if (!dc::DecodeMsg(std::string_view(resp).substr(1), ec, out, err)) {
    std::cerr << "distcomp: malformed coordinator response; remote compile "
                 "result is unknown, refusing to re-run locally\n";
    return 1;
  }
  std::cout << out;
  std::cerr << err;
  return ec;
}
