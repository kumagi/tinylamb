// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <iostream>
#include <string>
#include <utility>

#include "cloud/flock/flock_node.hpp"
#include "cloud/flock/flock_tls.hpp"
#include "type/date.hpp"

int main(int argc, char** argv) {
  try {
    tinylamb::SetDefaultTimeZone("UTC");
    std::string listen = "0.0.0.0:50051";
    tinylamb::flock::FlockTlsOptions tls;
    for (int i = 1; i < argc; ++i) {
      std::string_view arg = argv[i];
      if (tinylamb::flock::ParseFlockTlsFlag(arg, i, argc, argv, tls)) {
        continue;
      }
      if ((arg == "--listen" || arg == "-l") && i + 1 < argc) {
        listen = argv[++i];
      } else {
        const bool help = (arg == "--help" || arg == "-h");
        std::cerr << (help ? "usage: tinylamb_flock_node [--listen H:P] "
                             "[TLS flags]\n"
                           : "unknown or incomplete argument: " +
                                 std::string(arg) + "\n");
        return help ? 0 : 2;
      }
    }
    tinylamb::flock::FlockNodeServer server(std::move(tls));
    std::string bound = server.Start(listen);
    if (bound.empty()) {
      std::cerr << "error: failed to start on " << listen << " ("
                << server.LastError() << ")\n";
      return 1;
    }
    std::cout << "READY " << bound << "\n" << std::flush;
    server.Wait();
    return 0;
  } catch (const std::exception& e) {
    std::cerr << "tinylamb_flock_node error: " << e.what() << "\n";
    return 1;
  }
}
