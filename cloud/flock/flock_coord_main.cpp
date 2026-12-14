// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "cloud/flock/flock_coordinator.hpp"
#include "cloud/flock/flock_tls.hpp"
#include "type/date.hpp"

namespace {

std::vector<std::string> SplitComma(const std::string& s) {
  std::vector<std::string> out;
  std::stringstream ss(s);
  std::string item;
  while (std::getline(ss, item, ',')) {
    if (!item.empty()) {
      out.push_back(item);
    }
  }
  return out;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    tinylamb::SetDefaultTimeZone("UTC");
    std::vector<std::string> endpoints;
    std::string source_db;
    std::vector<std::string> attach_dbs;
    std::string work_dir = "/tmp/tinylamb_flock_work";
    std::vector<std::string> shard_tables;
    std::vector<std::string> sqls;
    std::string mode = "catalog";
    tinylamb::flock::PlannerOptions options;
    tinylamb::flock::FlockTlsOptions tls;

    for (int i = 1; i < argc; ++i) {
      std::string arg = argv[i];
      if (arg == "--endpoints" && i + 1 < argc) {
        endpoints = SplitComma(argv[++i]);
      } else if (arg == "--source-db" && i + 1 < argc) {
        source_db = argv[++i];
      } else if (arg == "--attach-dbs" && i + 1 < argc) {
        attach_dbs = SplitComma(argv[++i]);
      } else if (arg == "--work-dir" && i + 1 < argc) {
        work_dir = argv[++i];
      } else if (arg == "--shards" && i + 1 < argc) {
        shard_tables = SplitComma(argv[++i]);
      } else if (arg == "--sql" && i + 1 < argc) {
        sqls.emplace_back(argv[++i]);
      } else if (arg == "--sql-file" && i + 1 < argc) {
        std::ifstream f(argv[++i]);
        sqls.emplace_back(std::istreambuf_iterator<char>(f),
                          std::istreambuf_iterator<char>());
      } else if (arg == "--mode" && i + 1 < argc) {
        mode = argv[++i];
      } else if (arg == "--group-shuffle") {
        options.group_shuffle = true;
      } else if (arg == "--count-threshold") {
        options.count_threshold = true;
      } else if ((arg == "--transfer" || arg == "--transfer-mode") &&
                 i + 1 < argc) {
        options.transfer_mode = argv[++i];
        if (options.transfer_mode != "off" &&
            options.transfer_mode != "forward" &&
            options.transfer_mode != "both") {
          std::cerr << "invalid --transfer-mode: " << options.transfer_mode
                    << " (expected off, forward, or both)\n";
          return 2;
        }
      } else if (arg == "--broadcast-budget" && i + 1 < argc) {
        const std::string val = argv[++i];
        try {
          if (val.empty() || val[0] == '-') {
            std::cerr << "invalid --broadcast-budget: " << val
                      << " (expected non-negative integer bytes)\n";
            return 2;
          }
          size_t pos = 0;
          options.broadcast_budget_bytes = std::stoull(val, &pos);
          if (pos != val.size()) {
            std::cerr << "invalid --broadcast-budget: " << val
                      << " (expected non-negative integer bytes)\n";
            return 2;
          }
        } catch (const std::exception&) {
          std::cerr << "invalid --broadcast-budget: " << val
                    << " (expected non-negative integer bytes)\n";
          return 2;
        }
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
        std::cerr << "usage: tinylamb_flock_coord --endpoints H1:P1,H2:P2 "
                     "(--source-db PREFIX --shards t1,t2 | --attach-dbs P1,P2) "
                     "[--work-dir DIR] [--mode catalog|join|transfer] "
                     "[--group-shuffle|--count-threshold] "
                     "[--transfer-mode off|forward|both] "
                     "[--broadcast-budget BYTES] "
                     "[--tls-ca PATH] [--tls-cert PATH] [--tls-key PATH] "
                     "[--tls-require-client-auth] [--tls-server-name HOST] "
                     "[--allow-insecure] "
                     "--sql 'SELECT ...'\n";
        return 0;
      } else {
        std::cerr << "unknown or incomplete argument: " << arg << "\n";
        return 2;
      }
    }

    if (endpoints.empty() || (source_db.empty() && attach_dbs.empty()) ||
        sqls.empty()) {
      std::cerr << "missing required --endpoints, --source-db/--attach-dbs, or "
                   "--sql\n";
      return 2;
    }

    tinylamb::flock::FlockCoordinator coord(endpoints, std::move(tls));
    tinylamb::Status init_status =
        !attach_dbs.empty()
            ? coord.AttachDatabases(attach_dbs)
            : coord.PrepareCluster(source_db, work_dir, shard_tables);
    if (!init_status.ok()) {
      std::cerr << "tinylamb_flock_coord error: "
                << tinylamb::ToString(init_status) << "\n";
      return 1;
    }

    for (const auto& sql : sqls) {
      tinylamb::StatusOr<tinylamb::flock::QueryResult> res_or =
          (mode == "join")       ? coord.ExecuteJoinSql(sql, options)
          : (mode == "transfer") ? coord.ExecuteTransferSql(sql, options)
                                 : coord.ExecuteSql(sql, options);
      if (!res_or.HasValue()) {
        std::cerr << "tinylamb_flock_coord error: "
                  << tinylamb::ToString(res_or.GetStatus()) << "\n";
        return 1;
      }
      const tinylamb::flock::QueryResult res = res_or.MoveValue();
      std::cout << "strategy=" << res.strategy << " rows=" << res.rows.size()
                << " wall_ms=" << (static_cast<double>(res.wall_us) / 1000.0)
                << "\n";
      for (const auto& r : res.rows) {
        for (size_t c = 0; c < r.Count(); ++c) {
          if (c > 0) {
            std::cout << '|';
          }
          std::cout << (r[c].IsNull() ? "NULL" : r[c].AsString());
        }
        std::cout << "\n";
      }
    }
    return 0;
  } catch (const std::exception& e) {
    std::cerr << "tinylamb_flock_coord error: " << e.what() << "\n";
    return 1;
  }
}
