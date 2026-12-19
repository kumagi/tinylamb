// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <charconv>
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
  for (std::string item; std::getline(ss, item, ',');) {
    if (!item.empty()) {
      out.push_back(std::move(item));
    }
  }
  return out;
}
}  // namespace

int main(int argc, char** argv) {
  try {
    using tinylamb::flock::FlockCoordinator;
    tinylamb::SetDefaultTimeZone("UTC");
    std::vector<std::string> endpoints, attach_dbs, shard_tables, sqls;
    std::vector<std::pair<std::string, std::string>> key_shards;
    std::string source_db, work_dir = "/tmp/tinylamb_flock_work",
                           mode = "catalog";
    tinylamb::flock::PlannerOptions options;
    tinylamb::flock::FlockTlsOptions tls;
    auto die = [](int rc, std::string_view m) {
      std::cerr << m << "\n";
      return rc;
    };
    for (int i = 1; i < argc; ++i) {
      std::string_view arg = argv[i];
      if (tinylamb::flock::ParseFlockTlsFlag(arg, i, argc, argv, tls)) {
        continue;
      }
      if (arg == "--group-shuffle" || arg == "--count-threshold") {
        (arg == "--group-shuffle" ? options.group_shuffle
                                  : options.count_threshold) = true;
        continue;
      }
      if (arg == "--help" || arg == "-h") {
        return die(0,
                   "usage: tinylamb_flock_coord --endpoints H:P,... "
                   "(--source-db P --shards t,... | --attach-dbs P,...) "
                   "[--key-shards table.column,...] [--work-dir DIR] [--mode "
                   "catalog|join|transfer] "
                   "[--group-shuffle|--count-threshold] "
                   "[--transfer-mode auto|off|forward|both] "
                   "[--broadcast-budget BYTES] [TLS flags] --sql SQL");
      }
      if (i + 1 >= argc) {
        return die(2, "unknown or incomplete argument: " + std::string(arg));
      }
      std::string_view val = argv[++i];
      if (arg == "--endpoints") {
        endpoints = SplitComma(std::string(val));
      } else if (arg == "--attach-dbs") {
        attach_dbs = SplitComma(std::string(val));
      } else if (arg == "--shards") {
        shard_tables = SplitComma(std::string(val));
      } else if (arg == "--key-shards") {
        for (const auto& spec : SplitComma(std::string(val))) {
          auto pos = spec.find('.');
          if (pos == std::string::npos || !pos || pos + 1 == spec.size())
            return die(2, "expected table.column");
          key_shards.emplace_back(spec.substr(0, pos), spec.substr(pos + 1));
        }
      } else if (arg == "--source-db") {
        source_db = val;
      } else if (arg == "--work-dir") {
        work_dir = val;
      } else if (arg == "--mode") {
        mode = val;
      } else if (arg == "--sql") {
        sqls.emplace_back(val);
      } else if (arg == "--sql-file") {
        std::ifstream f((std::string(val)));
        sqls.emplace_back(std::istreambuf_iterator<char>(f),
                          std::istreambuf_iterator<char>());
      } else if (arg == "--transfer" || arg == "--transfer-mode") {
        if (val != "auto" && val != "off" && val != "forward" &&
            val != "both") {
          return die(2, "invalid --transfer-mode: " + std::string(val));
        }
        options.transfer_mode = val;
      } else if (arg == "--broadcast-budget") {
        uint64_t parsed = 0;
        const auto [ptr, ec] =
            std::from_chars(val.data(), val.data() + val.size(), parsed);
        if (ec != std::errc{} || ptr != val.data() + val.size()) {
          return die(2, "invalid --broadcast-budget: " + std::string(val));
        }
        options.broadcast_budget_bytes = parsed;
      } else {
        return die(2, "unknown or incomplete argument: " + std::string(arg));
      }
    }
    if (endpoints.empty() || (source_db.empty() && attach_dbs.empty()) ||
        sqls.empty()) {
      return die(2, "missing required arguments");
    }
    if (!attach_dbs.empty() && !key_shards.empty())
      return die(2, "--key-shards requires --source-db");
    FlockCoordinator coord(endpoints, std::move(tls));
    if (auto st = attach_dbs.empty()
                      ? coord.PrepareCluster(source_db, work_dir, shard_tables,
                                             key_shards)
                      : coord.AttachDatabases(attach_dbs);
        !st.ok()) {
      return die(1, "error: " + tinylamb::ToString(st));
    }
    for (const auto& sql : sqls) {
      auto res_or = mode == "join" ? coord.ExecuteJoinSql(sql, options)
                    : mode == "transfer"
                        ? coord.ExecuteTransferSql(sql, options)
                        : coord.ExecuteSql(sql, options);
      if (!res_or.HasValue()) {
        return die(1, "error: " + tinylamb::ToString(res_or.GetStatus()));
      }
      const auto res = res_or.MoveValue();
      std::cout << "strategy=" << res.strategy << " rows=" << res.rows.size()
                << " wall_ms=" << (static_cast<double>(res.wall_us) / 1000.0)
                << "\n";
      for (const auto& ex : res.exchanges) {
        std::cout << "exchange=" << ex.strategy() << " probe="
                  << tinylamb::flock::proto::Motion_Name(ex.probe())
                  << " build="
                  << tinylamb::flock::proto::Motion_Name(ex.build())
                  << " reduction="
                  << tinylamb::flock::proto::Reduction_Name(ex.reduction())
                  << " estimated_network_bytes=" << ex.network_bytes()
                  << " estimated_cost=" << ex.cost();
        for (const auto& key : ex.probe_group().keys())
          std::cout << " probe_group_by=" << key;
        for (const auto& key : ex.build_group().keys())
          std::cout << " build_group_by=" << key;
        std::cout << "\n";
      }
      for (const auto& r : res.rows) {
        for (size_t c = 0; c < r.Count(); ++c) {
          std::cout << (c > 0 ? "|" : "")
                    << (r[c].IsNull() ? "NULL" : r[c].AsString());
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
