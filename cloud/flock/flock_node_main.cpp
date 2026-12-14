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
      std::string arg = argv[i];
      if ((arg == "--listen" || arg == "-l") && i + 1 < argc) {
        listen = argv[++i];
      } else if (arg == "--tls-ca" && i + 1 < argc) {
        tls.ca_cert_path = argv[++i];
      } else if (arg == "--tls-cert" && i + 1 < argc) {
        tls.cert_path = argv[++i];
      } else if (arg == "--tls-key" && i + 1 < argc) {
        tls.key_path = argv[++i];
      } else if (arg == "--tls-server-name" && i + 1 < argc) {
        tls.server_name_override = argv[++i];
      } else if (arg == "--tls-require-client-auth") {
        tls.require_client_auth = true;
      } else if (arg == "--allow-insecure") {
        tls.allow_insecure = true;
      } else if (arg == "--help" || arg == "-h") {
        std::cerr << "usage: tinylamb_flock_node [--listen HOST:PORT] "
                     "[--tls-ca PATH] [--tls-cert PATH] [--tls-key PATH] "
                     "[--tls-require-client-auth] [--tls-server-name HOST] "
                     "[--allow-insecure]\n";
        return 0;
      } else {
        std::cerr << "unknown or incomplete argument: " << arg << "\n";
        return 2;
      }
    }
    tinylamb::flock::FlockNodeServer server(std::move(tls));
    std::string bound = server.Start(listen);
    if (bound.empty()) {
      std::cerr << "tinylamb_flock_node error: failed to start on " << listen;
      if (!server.LastError().empty()) {
        std::cerr << " (" << server.LastError() << ")";
      }
      std::cerr << "\n";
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
