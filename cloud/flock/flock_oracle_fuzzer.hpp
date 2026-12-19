// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <span>
#include <sstream>
#include <string>
#include <vector>

#include "cloud/flock/flock_coordinator.hpp"
#include "cloud/flock/flock_node.hpp"
#include "query/scoped_db_fuzzer_util.hpp"
#include "query/sql_engine.hpp"

namespace tinylamb::flock::oracle {

inline bool SameRows(const std::vector<Row>& expected,
                     const std::vector<Row>& actual, bool ordered) {
  auto equal = [](const Row& a, const Row& b) {
    return std::ranges::equal(a.values_, b.values_,
                              [](const Value& x, const Value& y) {
                                if (x.IsNull() || y.IsNull())
                                  return x.IsNull() && y.IsNull();
                                return x.type == y.type && x == y;
                              });
  };
  return ordered ? std::ranges::equal(expected, actual, equal)
                 : std::ranges::is_permutation(expected, actual, equal);
}

inline Status Run(std::span<const uint8_t> input) {
  auto byte = [&](size_t i) -> unsigned {
    return i < input.size() ? input[i] : (i * 37 + 13) % 256;
  };
  const auto ranks = 1 + byte(0) % 3;
  const auto flags = byte(1);
  ScopedDb db("flock-oracle");
  if (!db) return db.last_reopen_status();
  {
    auto ctx = db->BeginContext();
    SqlEngine engine(*db);
    size_t cursor = 6;
    for (const std::string name : {"fact", "dim"}) {
      RETURN_IF_FAIL(engine
                         .Execute(ctx, "CREATE TABLE " + name +
                                           " (id INT64, k INT64, v INT64)")
                         .GetStatus());
      ASSIGN_OR_RETURN(Table, table, db->GetTable(ctx, name));
      const auto count = name == "fact" ? byte(2) % 25 : byte(3) % 10;
      for (unsigned i = 0; i < count; ++i) {
        const auto k = byte(cursor++), v = byte(cursor++);
        Row row(
            {Value(static_cast<int64_t>(i)),
             k % 7 == 0 ? Value() : Value(static_cast<int64_t>(k % 4)),
             v % 5 == 0 ? Value() : Value(static_cast<int64_t>(v % 31) - 15)});
        RETURN_IF_FAIL(table.Insert(ctx.txn_, row).GetStatus());
      }
    }
    RETURN_IF_FAIL(ctx.PreCommit());
  }
  RETURN_IF_FAIL(db->WriteCheckpoint(false).GetStatus());
  namespace fs = std::filesystem;
  struct Workspace {
    fs::path path;
    ~Workspace() {
      std::error_code ec;
      fs::remove_all(path, ec);
    }
  };
  const auto src = fs::absolute(db.name());
  Workspace work{src.string() + "-ranks"};
  std::vector<std::unique_ptr<FlockNodeServer>> nodes;
  std::vector<std::string> endpoints;
  for (unsigned i = 0; i < ranks; ++i) {
    auto& node = nodes.emplace_back(std::make_unique<FlockNodeServer>());
    endpoints.push_back(node->Start("127.0.0.1:0"));
    if (endpoints.back().empty())
      return StatusError(StatusCode::kIOError, "Flock node startup failed");
  }
  FlockCoordinator coord(std::move(endpoints));
  db.Close();
  const auto placement = (byte(0) / 3) % 4;
  std::vector<std::string> shards{"fact"};
  std::vector<std::pair<std::string, std::string>> keys;
  if (placement != 3) shards.emplace_back("dim");
  if (placement == 1 || placement == 2) keys.emplace_back("fact", "k");
  if (placement == 2) keys.emplace_back("dim", "k");
  RETURN_IF_FAIL(
      coord.PrepareCluster(src.string(), work.path.string(), shards, keys));
  if (!db.CloseAndReopen()) return db.last_reopen_status();
  PlannerOptions opt;
  if (flags & 1) opt.broadcast_budget_bytes = 0;
  opt.transfer_mode =
      std::array{"off", "forward", "both", "auto"}[(flags >> 1) % 4];
  auto check = [&](const std::string& sql, auto execute,
                   bool ordered = false) -> Status {
    auto ctx = db->BeginReadOnlyContext();
    SqlEngine engine(*db);
    auto result = engine.Execute(ctx, sql);
    auto status = result.GetStatus();
    std::vector<Row> expected;
    if (result.HasValue()) {
      expected = result.Value().Collect();
      status = result.Value().GetStatus();
    }
    RETURN_IF_FAIL(ctx.PreCommit());
    auto actual = (coord.*execute)(sql, opt);
    if (status.ok() && actual.HasValue() &&
        SameRows(expected, actual.Value().rows, ordered))
      return Status::kSuccess;
    std::ostringstream msg;
    msg << "ranks=" << ranks << " placement=" << placement
        << " transfer=" << opt.transfer_mode
        << " broadcast_budget=" << opt.broadcast_budget_bytes << " SQL=" << sql
        << " single=" << ToString(status);
    for (const auto& row : expected) msg << row;
    msg << " flock=" << ToString(actual.GetStatus());
    if (actual.HasValue()) {
      msg << " " << actual.Value().strategy;
      for (const auto& row : actual.Value().rows) msg << row;
    }
    return StatusError(StatusCode::kRuntimeError, msg.str());
  };
  const std::string limit = " ORDER BY id " +
                            std::string(flags & 8 ? "DESC" : "ASC") +
                            " LIMIT " + std::to_string(1 + byte(4) % 8) +
                            " OFFSET " + std::to_string(byte(5) % 4);
  const std::string filter = flags & 16 ? " WHERE v IS NOT NULL" : "";
  const std::string join = " FROM fact JOIN dim ON fact.k = dim.k";
  const std::string pred =
      std::array{"", " WHERE 1=0", " WHERE 1=1 AND dim.v > 0",
                 " WHERE fact.v IS NULL"}[(flags >> 5) % 4];
  RETURN_IF_FAIL(check("SELECT id, v FROM fact" + filter + limit,
                       &FlockCoordinator::ExecuteSql, true));
  RETURN_IF_FAIL(check("SELECT id, COUNT(*) OVER () FROM fact" + filter + limit,
                       &FlockCoordinator::ExecuteSql, true));
  RETURN_IF_FAIL(
      check("SELECT k, COUNT(*), SUM(v) FROM fact" + filter + " GROUP BY k",
            &FlockCoordinator::ExecuteSql));
  RETURN_IF_FAIL(
      check("SELECT SUM(v), k FROM fact GROUP BY k ORDER BY 1 DESC, 2 ASC "
            "LIMIT 2 OFFSET 1",
            &FlockCoordinator::ExecuteSql, true));
  RETURN_IF_FAIL(
      check("SELECT f.k, COUNT(f.v + d.v), MAX(f.id * d.id) FROM fact f JOIN "
            "dim d ON f.k=d.k GROUP BY f.k",
            &FlockCoordinator::ExecuteSql));
  RETURN_IF_FAIL(
      check("SELECT COUNT(*) FROM fact f WHERE NOT EXISTS (SELECT 1 FROM dim d "
            "WHERE d.k=f.k) GROUP BY f.k",
            &FlockCoordinator::ExecuteSql));
  RETURN_IF_FAIL(
      check("SELECT f.id FROM fact f WHERE EXISTS (SELECT 1 FROM dim d WHERE "
            "f.k=d.k) ORDER BY f.id LIMIT 4",
            &FlockCoordinator::ExecuteSql, true));
  RETURN_IF_FAIL(check("SELECT fact.v, dim.k" + join + pred,
                       &FlockCoordinator::ExecuteJoinSql));
  RETURN_IF_FAIL(check("SELECT COUNT(*)" + join + pred,
                       &FlockCoordinator::ExecuteJoinSql));
  RETURN_IF_FAIL(
      check(std::string(flags & 128 ? "SELECT COUNT(fact.v)"
                                    : "SELECT COUNT(DISTINCT fact.k)") +
                join + pred,
            &FlockCoordinator::ExecuteJoinSql));
  RETURN_IF_FAIL(check(
      "SELECT COUNT(*), SUM(fact.v), SUM(dim.v), SUM(x.v), SUM(y.v)" + join +
          " JOIN dim AS x ON dim.id=x.id JOIN fact AS y ON x.k=y.k" + pred,
      &FlockCoordinator::ExecuteSql));
  RETURN_IF_FAIL(
      check("SELECT COUNT(*)" + join + " JOIN fact AS x ON dim.k=x.k" + pred,
            &FlockCoordinator::ExecuteSql));
  RETURN_IF_FAIL(check("SELECT COUNT(*), SUM(dim.k)" + join +
                           " JOIN dim AS x ON dim.k=x.k" + pred,
                       &FlockCoordinator::ExecuteSql));
  RETURN_IF_FAIL(
      check("SELECT MIN(fact.v), MAX(dim.v), COUNT(dim.v), COUNT(*)" + join +
                " JOIN fact AS x ON dim.k=x.k" + pred,
            &FlockCoordinator::ExecuteSql));
  return check("SELECT COUNT(*), SUM(fact.v), SUM(dim.v)" + join + pred,
               &FlockCoordinator::ExecuteTransferSql);
}
}  // namespace tinylamb::flock::oracle
