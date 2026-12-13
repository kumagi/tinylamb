// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <iostream>
#include <string>

#include "cloud/flock/flock_node.hpp"
#include "type/date.hpp"

int main(int argc, char** argv) {
  try {
    tinylamb::SetDefaultTimeZone("UTC");
    std::string listen = "0.0.0.0:50051";
    for (int i = 1; i < argc; ++i) {
      std::string arg = argv[i];
      if ((arg == "--listen" || arg == "-l") && i + 1 < argc) {
        listen = argv[++i];
      } else if (arg == "--help" || arg == "-h") {
        std::cerr << "usage: tinylamb_flock_node [--listen HOST:PORT]\n";
        return 0;
      }
    }
    tinylamb::flock::FlockNodeServer server;
    std::string bound = server.Start(listen);
    if (bound.empty()) {
      std::cerr << "tinylamb_flock_node error: failed to start on " << listen
                << "\n";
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
