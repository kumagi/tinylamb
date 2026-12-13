// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "cloud/flock/flock_coordinator.hpp"
#include "cloud/flock/flock_node.hpp"
#include "cloud/flock/flock_planner.hpp"
#include "cloud/flock/flock_proto_util.hpp"
#include "database/database.hpp"
#include "query/sql_engine.hpp"
#include "type/date.hpp"

namespace tinylamb::flock {
namespace {

namespace fs = std::filesystem;

template <typename T>
T Take(StatusOr<T> result) {
  ASSIGN_OR_CRASH(T, value, std::move(result));
  return value;
}

void Check(const Status& status) { COERCE(status); }

std::vector<Row> RunSingleNodeSql(Database& db, const std::string& sql) {
  auto ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  auto res = Take(engine.Execute(ctx, sql));
  std::vector<Row> out;
  Row r;
  while (res.Next(&r)) {
    out.push_back(std::move(r));
  }
  Check(res.GetStatus());
  Check(ctx.PreCommit());
  return out;
}

std::vector<std::string> RowsToSortedStrings(const std::vector<Row>& rows) {
  std::vector<std::string> out;
  out.reserve(rows.size());
  for (const auto& r : rows) {
    std::string s;
    for (size_t i = 0; i < r.Count(); ++i) {
      if (i > 0) {
        s += '|';
      }
      s += r[i].IsNull() ? "NULL" : r[i].AsString();
    }
    out.push_back(std::move(s));
  }
  std::sort(out.begin(), out.end());
  return out;
}

class FlockCppTest : public ::testing::Test {
 protected:
  void SetUp() override {
    SetDefaultTimeZone("UTC");
    auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    temp_dir_ = fs::temp_directory_path() /
                ("tinylamb_flock_cpp_test_" + std::to_string(now));
    fs::create_directories(temp_dir_);
  }

  void TearDown() override {
    std::error_code ec;
    fs::remove_all(temp_dir_, ec);
  }

  std::string CreateSampleDatabase(size_t n_orders = 400, size_t n_cust = 40) {
    fs::path src_dir = temp_dir_ / "src_db";
    fs::create_directories(src_dir);
    std::string prefix = (src_dir / "data").string();
    auto db = Take(Database::Create(prefix));
    {
      auto ctx = db->BeginContext();
      SqlEngine engine(*db);
      Take(engine.Execute(
          ctx,
          "CREATE TABLE orders ("
          "id INT64, cust_id INT64, price INT64, status STRING)"));
      Take(engine.Execute(ctx,
                          "CREATE TABLE customer ("
                          "c_id INT64, region_id INT64, seg STRING)"));
      Take(engine.Execute(ctx,
                          "CREATE TABLE region ("
                          "r_id INT64, weight INT64)"));
      Check(ctx.PreCommit());
    }
    {
      auto ctx = db->BeginContext();
      auto t_reg = Take(db->GetTable(ctx, "region"));
      for (int64_t i = 0; i < 10; ++i) {
        Take(t_reg.Insert(ctx.txn_, Row({Value(i), Value((i * 10) + 1)})));
      }
      auto t_cust = Take(db->GetTable(ctx, "customer"));
      for (size_t i = 0; i < n_cust; ++i) {
        Take(t_cust.Insert(
            ctx.txn_, Row({Value(static_cast<int64_t>(i)),
                           Value(static_cast<int64_t>(i % 10)),
                           Value(i % 2 == 0 ? std::string("BUILDING")
                                            : std::string("MACHINERY"))})));
      }
      auto t_ord = Take(db->GetTable(ctx, "orders"));
      for (size_t i = 0; i < n_orders; ++i) {
        // Skewed cust_id distribution for Top-K testing.
        int64_t cid = (i % 5 == 0)   ? 1
                      : (i % 7 == 0) ? 2
                                     : static_cast<int64_t>(i % n_cust);
        Take(t_ord.Insert(
            ctx.txn_,
            Row({Value(static_cast<int64_t>(i)), Value(cid),
                 Value(static_cast<int64_t>((i * 37) % 1000)),
                 Value(i % 3 == 0 ? std::string("O") : std::string("F"))})));
      }
      Check(ctx.PreCommit());
    }
    Check(db->WriteCheckpoint(false).GetStatus());
    return prefix;
  }

  fs::path temp_dir_;
};

TEST_F(FlockCppTest, InvalidThresholdPlanFailsBeforeExchange) {
  FlockNodeService node;
  proto::LoadDatabaseRequest load;
  load.set_db_prefix(CreateSampleDatabase(3, 2));
  load.set_world_size(2);
  proto::LoadDatabaseResponse loaded;
  ASSERT_TRUE(node.LoadDatabase(nullptr, &load, &loaded).ok());
  ASSERT_TRUE(loaded.ok()) << loaded.error();
  proto::ExecuteQueryRequest req;
  auto* plan = req.mutable_plan();
  plan->set_strategy("count-threshold-top-k");
  plan->set_map_sql("SELECT id FROM orders");

  for (uint32_t limit : {0U, 1U}) {
    plan->set_count_threshold_limit(limit);
    proto::ExecuteQueryResponse res;

    ASSERT_TRUE(node.ExecuteQuery(nullptr, &req, &res).ok());

    EXPECT_FALSE(res.ok());
    EXPECT_NE(res.error().find(limit ? "too few columns" : "must be positive"),
              std::string::npos)
        << res.error();
  }
}

TEST_F(FlockCppTest, TransferRejectsOverflowAndKeepsNullSums) {
  FlockNodeService node;
  proto::LoadDatabaseRequest load;
  load.set_db_prefix(CreateSampleDatabase(2, 2));
  load.set_world_size(1);
  proto::LoadDatabaseResponse loaded;
  ASSERT_TRUE(node.LoadDatabase(nullptr, &load, &loaded).ok());
  ASSERT_TRUE(loaded.ok()) << loaded.error();
  proto::ExecuteQueryRequest req;
  auto* plan = req.mutable_plan();
  plan->set_strategy("sharded-transfer");
  auto* tp = plan->mutable_transfer_plan();
  tp->set_root_alias("o");
  (*tp->mutable_columns())["o"].add_items("x");
  tp->add_aggregates()->set_kind("count");
  auto* sum = tp->add_aggregates();
  sum->set_alias("o");
  sum->set_kind("sum");
  sum->set_column("x");
  auto run = [&](const std::string& sql) {
    (*tp->mutable_scans())["o"] = sql;
    proto::ExecuteQueryResponse res;
    EXPECT_TRUE(node.ExecuteQuery(nullptr, &req, &res).ok());
    return res;
  };

  auto empty = run("SELECT CAST(NULL AS INT64) AS x FROM orders");
  auto overflow = run("SELECT 9223372036854775807 AS x FROM orders");

  ASSERT_TRUE(empty.ok()) << empty.error();
  ASSERT_EQ(empty.rows_size(), 1);
  ASSERT_EQ(empty.rows(0).values_size(), 2);
  EXPECT_EQ(empty.rows(0).values(0).int_value(), 2);
  EXPECT_TRUE(empty.rows(0).values(1).is_null());
  EXPECT_FALSE(overflow.ok());
  EXPECT_NE(overflow.error().find("overflow"), std::string::npos)
      << overflow.error();
}

TEST_F(FlockCppTest, DomainFilterExactAndBloom) {
  FlockDomainFilter f1, f2;
  for (int64_t i = 0; i < 100; ++i) {
    f1.Add(i);
  }
  for (int64_t i = 50; i < 150; ++i) {
    f2.Add(i);
  }
  EXPECT_FALSE(f1.IsBloom());
  EXPECT_FALSE(f2.IsBloom());

  proto::DomainFilter p2;
  f2.ToProto(&p2);
  EXPECT_EQ(p2.encoding(), proto::DomainFilter::EXACT);
  Check(f1.MergeFromProto(p2));
  EXPECT_FALSE(f1.IsBloom());
  for (int64_t i = 0; i < 150; ++i) {
    EXPECT_TRUE(f1.Contains(i));
  }
  EXPECT_FALSE(f1.Contains(150));

  // Promote to Bloom beyond 2048 keys.
  FlockDomainFilter big1, big2;
  for (int64_t i = 0; i < 3000; ++i) {
    big1.Add(i);
  }
  for (int64_t i = 3000; i < 6000; ++i) {
    big2.Add(i);
  }
  EXPECT_TRUE(big1.IsBloom());
  EXPECT_TRUE(big2.IsBloom());

  proto::DomainFilter pb;
  big2.ToProto(&pb);
  EXPECT_EQ(pb.encoding(), proto::DomainFilter::BLOOM);
  EXPECT_EQ(pb.bloom_bits().size(), FlockDomainFilter::kBloomBytes);
  Check(big1.MergeFromProto(pb));
  for (int64_t i = 0; i < 6000; ++i) {
    EXPECT_TRUE(big1.Contains(i));
  }
}

TEST_F(FlockCppTest, EndToEndCatalogQueriesTwoNodes) {
  const std::string src_prefix = CreateSampleDatabase(400, 40);

  FlockNodeServer n0, n1;
  std::string ep0 = n0.Start("127.0.0.1:0");
  std::string ep1 = n1.Start("127.0.0.1:0");

  FlockCoordinator coord({ep0, ep1});
  Check(coord.PrepareCluster(src_prefix, (temp_dir_ / "work").string(),
                             {"orders"}));
  auto ref_db = Take(Database::Create(src_prefix));

  // 1. Partial scalar aggregate.
  {
    const std::string sql =
        "SELECT COUNT(*), SUM(price), MIN(price), MAX(price) FROM orders";
    auto expected = RunSingleNodeSql(*ref_db, sql);
    auto actual = Take(coord.ExecuteSql(sql));
    EXPECT_EQ(actual.strategy, "partial-aggregate");
    EXPECT_EQ(RowsToSortedStrings(actual.rows), RowsToSortedStrings(expected));
  }

  // 2. Grouped COUNT(*) Top-K across all 3 strategies.
  {
    const std::string sql =
        "SELECT cust_id, COUNT(*) FROM orders GROUP BY cust_id "
        "ORDER BY 2 DESC LIMIT 5";
    auto expected = RunSingleNodeSql(*ref_db, sql);

    auto res_partial = Take(coord.ExecuteSql(sql));
    EXPECT_EQ(res_partial.strategy, "partial-aggregate");
    EXPECT_EQ(res_partial.rows.size(), 5U);
    EXPECT_EQ(res_partial.rows[0][1].AsInt64(), expected[0][1].AsInt64());

    PlannerOptions opt_shuffle;
    opt_shuffle.group_shuffle = true;
    auto res_shuffle = Take(coord.ExecuteSql(sql, opt_shuffle));
    EXPECT_EQ(res_shuffle.strategy, "hash-shuffle-top-k");
    EXPECT_EQ(res_shuffle.rows.size(), 5U);
    EXPECT_EQ(res_shuffle.rows[0][1].AsInt64(), expected[0][1].AsInt64());

    PlannerOptions opt_thresh;
    opt_thresh.count_threshold = true;
    auto res_thresh = Take(coord.ExecuteSql(sql, opt_thresh));
    EXPECT_EQ(res_thresh.strategy, "count-threshold-top-k");
    EXPECT_EQ(res_thresh.rows.size(), 5U);
    EXPECT_EQ(res_thresh.rows[0][1].AsInt64(), expected[0][1].AsInt64());
  }

  // 3. Local Top-K pushdown.
  {
    const std::string sql =
        "SELECT id, price FROM orders WHERE price > 500 "
        "ORDER BY price DESC, id ASC LIMIT 10";
    auto expected = RunSingleNodeSql(*ref_db, sql);
    auto actual = Take(coord.ExecuteSql(sql));
    EXPECT_EQ(actual.strategy, "local-top-k");
    EXPECT_EQ(RowsToSortedStrings(actual.rows), RowsToSortedStrings(expected));
  }

  // 4. Filtered scan.
  {
    const std::string sql = "SELECT id, status FROM orders WHERE status = 'O'";
    auto expected = RunSingleNodeSql(*ref_db, sql);
    auto actual = Take(coord.ExecuteSql(sql));
    EXPECT_EQ(actual.strategy, "filtered-scan");
    EXPECT_EQ(RowsToSortedStrings(actual.rows), RowsToSortedStrings(expected));
  }

  // 5. General partitioned-scan join against replicated dimension table.
  {
    const std::string sql =
        "SELECT orders.id, customer.seg FROM orders "
        "INNER JOIN customer ON orders.cust_id = customer.c_id "
        "WHERE orders.price > 800";
    auto expected = RunSingleNodeSql(*ref_db, sql);
    auto actual = Take(coord.ExecuteSql(sql));
    EXPECT_EQ(RowsToSortedStrings(actual.rows), RowsToSortedStrings(expected));
  }

  n0.Stop();
  n1.Stop();
}

TEST_F(FlockCppTest, EndToEndShardsJoinShuffleAndBroadcast) {
  const std::string src_prefix = CreateSampleDatabase(300, 30);

  FlockNodeServer n0, n1;
  std::string ep0 = n0.Start("127.0.0.1:0");
  std::string ep1 = n1.Start("127.0.0.1:0");

  FlockCoordinator coord({ep0, ep1});
  Check(coord.PrepareCluster(src_prefix, (temp_dir_ / "work_join").string(),
                             {"orders", "customer"}));
  auto ref_db = Take(Database::Create(src_prefix));

  const std::string sql_rows =
      "SELECT orders.id, customer.seg FROM orders "
      "INNER JOIN customer ON orders.cust_id = customer.c_id";
  const std::string sql_count =
      "SELECT COUNT(*) FROM orders "
      "INNER JOIN customer ON orders.cust_id = customer.c_id";
  auto expected_rows = RunSingleNodeSql(*ref_db, sql_rows);
  auto expected_count = RunSingleNodeSql(*ref_db, sql_count);

  // Broadcast join (customer is much smaller than orders).
  {
    PlannerOptions opt;
    opt.broadcast_budget_bytes = 64ULL << 20;
    auto actual = Take(coord.ExecuteJoinSql(sql_rows, opt));
    EXPECT_EQ(actual.strategy, "shards-join-broadcast");
    EXPECT_EQ(RowsToSortedStrings(actual.rows),
              RowsToSortedStrings(expected_rows));
  }

  // Force shuffle join by setting broadcast budget to 0.
  {
    PlannerOptions opt;
    opt.broadcast_budget_bytes = 0;
    auto actual = Take(coord.ExecuteJoinSql(sql_rows, opt));
    EXPECT_EQ(actual.strategy, "shards-join-shuffle");
    EXPECT_EQ(RowsToSortedStrings(actual.rows),
              RowsToSortedStrings(expected_rows));

    auto actual_cnt = Take(coord.ExecuteJoinSql(sql_count, opt));
    EXPECT_EQ(actual_cnt.strategy, "shards-join-shuffle");
    EXPECT_EQ(RowsToSortedStrings(actual_cnt.rows),
              RowsToSortedStrings(expected_count));
  }

  n0.Stop();
  n1.Stop();
}

TEST_F(FlockCppTest, EndToEndShardedTransferModes) {
  const std::string src_prefix = CreateSampleDatabase(300, 30);
  {
    auto db = Take(Database::Create(src_prefix));
    auto ctx = db->BeginContext();
    auto orders = Take(db->GetTable(ctx, "orders"));
    Take(orders.Insert(ctx.txn_,
                       Row({Value(300), Value(1), Value(), Value("O")})));
    Take(orders.Insert(ctx.txn_,
                       Row({Value(301), Value(), Value(42), Value("O")})));
    Check(ctx.PreCommit());
  }

  FlockNodeServer n0, n1;
  std::string ep0 = n0.Start("127.0.0.1:0");
  std::string ep1 = n1.Start("127.0.0.1:0");

  FlockCoordinator coord({ep0, ep1});
  Check(coord.PrepareCluster(src_prefix, (temp_dir_ / "work_xfer").string(),
                             {"orders", "customer", "region"}));
  auto ref_db = Take(Database::Create(src_prefix));

  const std::string sql =
      "SELECT COUNT(*), SUM(orders.price), SUM(region.weight) "
      "FROM orders "
      "INNER JOIN customer ON orders.cust_id = customer.c_id "
      "INNER JOIN region ON customer.region_id = region.r_id "
      "WHERE region.r_id < 3";
  auto expected = RunSingleNodeSql(*ref_db, sql);

  for (const std::string mode : {"off", "forward", "both"}) {
    PlannerOptions opt;
    opt.transfer_mode = mode;
    auto actual = Take(coord.ExecuteTransferSql(sql, opt));
    EXPECT_EQ(actual.strategy, "sharded-transfer-" + mode);
    EXPECT_EQ(RowsToSortedStrings(actual.rows), RowsToSortedStrings(expected));
  }

  n0.Stop();
  n1.Stop();
}

TEST_F(FlockCppTest, EndToEndSingleNodeLocalBypass) {
  const std::string src_prefix = CreateSampleDatabase(300, 30);

  FlockNodeServer n0;
  std::string ep0 = n0.Start("127.0.0.1:0");

  FlockCoordinator coord({ep0});
  Check(coord.PrepareCluster(src_prefix, (temp_dir_ / "work_1n").string(),
                             {"orders", "customer", "region"}));
  auto ref_db = Take(Database::Create(src_prefix));

  auto check_local_only = [](const QueryResult& res) {
    ASSERT_EQ(res.worker_stats.size(), 1U);
    const auto& s = res.worker_stats[0];
    EXPECT_EQ(s.cross_rows(), 0U);
    EXPECT_EQ(s.peer_bytes_sent(), 0U);
    EXPECT_EQ(s.peer_bytes_received(), 0U);
    EXPECT_EQ(s.local_rows(), s.mapped_rows());
    EXPECT_EQ(s.received_rows(), s.mapped_rows());
  };

  // 1. GatherBlocks: partial-aggregate, filtered-scan, local-top-k.
  for (const std::string sql : {
           "SELECT COUNT(*), SUM(price), MIN(price), MAX(price) FROM orders",
           "SELECT id, status FROM orders WHERE status = 'O'",
           "SELECT id, price FROM orders WHERE price > 500 "
           "ORDER BY price DESC, id ASC LIMIT 10",
       }) {
    auto expected = RunSingleNodeSql(*ref_db, sql);
    auto actual = Take(coord.ExecuteSql(sql));
    EXPECT_EQ(RowsToSortedStrings(actual.rows), RowsToSortedStrings(expected));
    check_local_only(actual);
  }

  // 2. Single-rank joins use local shuffle regardless of broadcast budget.
  {
    const std::string sql_rows =
        "SELECT orders.id, customer.seg FROM orders "
        "INNER JOIN customer ON orders.cust_id = customer.c_id";
    auto expected = RunSingleNodeSql(*ref_db, sql_rows);

    PlannerOptions opt_bcast;
    opt_bcast.broadcast_budget_bytes = 64ULL << 20;
    auto res_bcast = Take(coord.ExecuteJoinSql(sql_rows, opt_bcast));
    EXPECT_EQ(res_bcast.strategy, "shards-join-shuffle");
    EXPECT_EQ(RowsToSortedStrings(res_bcast.rows),
              RowsToSortedStrings(expected));
    check_local_only(res_bcast);

    PlannerOptions opt_shuf;
    opt_shuf.broadcast_budget_bytes = 0;
    auto res_shuf = Take(coord.ExecuteJoinSql(sql_rows, opt_shuf));
    EXPECT_EQ(res_shuf.strategy, "shards-join-shuffle");
    EXPECT_EQ(RowsToSortedStrings(res_shuf.rows),
              RowsToSortedStrings(expected));
    check_local_only(res_shuf);
  }

  // 3. ScatterBlocksByKey: sharded-transfer (off & both).
  {
    const std::string sql =
        "SELECT COUNT(*), SUM(orders.price), SUM(region.weight) "
        "FROM orders "
        "INNER JOIN customer ON orders.cust_id = customer.c_id "
        "INNER JOIN region ON customer.region_id = region.r_id "
        "WHERE region.r_id < 3";
    auto expected = RunSingleNodeSql(*ref_db, sql);

    for (const std::string mode : {"off", "both"}) {
      PlannerOptions opt;
      opt.transfer_mode = mode;
      auto actual = Take(coord.ExecuteTransferSql(sql, opt));
      EXPECT_EQ(actual.strategy, "sharded-transfer-" + mode);
      EXPECT_EQ(RowsToSortedStrings(actual.rows),
                RowsToSortedStrings(expected));
      ASSERT_EQ(actual.worker_stats.size(), 1U);
      EXPECT_EQ(actual.worker_stats[0].cross_rows(), 0U);
      EXPECT_EQ(actual.worker_stats[0].peer_bytes_sent(), 0U);
      EXPECT_EQ(actual.worker_stats[0].peer_bytes_received(), 0U);
    }
  }

  n0.Stop();
}

}  // namespace
}  // namespace tinylamb::flock
