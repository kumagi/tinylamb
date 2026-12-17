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
#include "cloud/flock/flock_tls.hpp"
#include "database/database.hpp"
#include "executor/detail/query_memory.hpp"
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

constexpr const char* kTestCaCertPem = R"(-----BEGIN CERTIFICATE-----
MIIBlDCCATmgAwIBAgIUSSVNPeR5WzJE5+tLs518jftrZJ4wCgYIKoZIzj0EAwIw
HjEcMBoGA1UEAwwTVGlueUxhbWJGbG9ja1Rlc3RDQTAgFw0yNjEyMTQwOTMwMDNa
GA8yMTI2MTEyMDA5MzAwM1owHjEcMBoGA1UEAwwTVGlueUxhbWJGbG9ja1Rlc3RD
QTBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABDuLCwaMzP8QKlQmtDXdwe8hEwKx
2CCiwe3UaTRlUNv+ivTq/lp4iRXAvu8cSvXkJ4lTvchUJqe8C+RzIlaXZxujUzBR
MB0GA1UdDgQWBBT0KkH1Umr8E9qIL0CgXzcDfkNqbjAfBgNVHSMEGDAWgBT0KkH1
Umr8E9qIL0CgXzcDfkNqbjAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0kA
MEYCIQCV3YDp9f4B2J9Z8gv7OQifOO6fDBFPMUFtsL9fYNNFGQIhAOnnTDtv+ybQ
kHm038A2a8I0o2eTLYsb3IFaaimpIt5f
-----END CERTIFICATE-----
)";

constexpr const char* kTestServerCertPem = R"(-----BEGIN CERTIFICATE-----
MIIBzTCCAXOgAwIBAgIUGdq/qoyWk8SFJ8sc0blxQvDi/EgwCgYIKoZIzj0EAwIw
HjEcMBoGA1UEAwwTVGlueUxhbWJGbG9ja1Rlc3RDQTAgFw0yNjEyMTQwOTMwMDNa
GA8yMTI2MTEyMDA5MzAwM1owFDESMBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZI
zj0CAQYIKoZIzj0DAQcDQgAEj5L3/fans1cAT7W6d6J6u/B0WLak6TGA2zQPRKXM
ntylnuyryv31UkZ70pNoqDQrk1m2rDWGr7uJtERSsBu2W6OBljCBkzAJBgNVHRME
AjAAMAsGA1UdDwQEAwIFoDAdBgNVHSUEFjAUBggrBgEFBQcDAQYIKwYBBQUHAwIw
GgYDVR0RBBMwEYIJbG9jYWxob3N0hwR/AAABMB0GA1UdDgQWBBSP2oDX2V/XtksJ
7YTZUSI2yh8FyDAfBgNVHSMEGDAWgBT0KkH1Umr8E9qIL0CgXzcDfkNqbjAKBggq
hkjOPQQDAgNIADBFAiBNJz2kURxKh1b53vsXsxJrMmlsXQwyAEu1jYM0UuGDVgIh
AO9uyloZafCeCYy2yzjKl5jqBg5qn8BPNhxpiFL34qBr
-----END CERTIFICATE-----
)";

constexpr const char* kTestServerKeyPem = R"(-----BEGIN EC PRIVATE KEY-----
MHcCAQEEIMtUSdOpbdUv+Z4K+FQH5mFtOPAigrqRVYPQcr4vkzBmoAoGCCqGSM49
AwEHoUQDQgAEj5L3/fans1cAT7W6d6J6u/B0WLak6TGA2zQPRKXMntylnuyryv31
UkZ70pNoqDQrk1m2rDWGr7uJtERSsBu2Ww==
-----END EC PRIVATE KEY-----
)";

constexpr const char* kTestClientCertPem = R"(-----BEGIN CERTIFICATE-----
MIIBqDCCAU6gAwIBAgIUGdq/qoyWk8SFJ8sc0blxQvDi/EkwCgYIKoZIzj0EAwIw
HjEcMBoGA1UEAwwTVGlueUxhbWJGbG9ja1Rlc3RDQTAgFw0yNjEyMTQwOTMwMDNa
GA8yMTI2MTEyMDA5MzAwM1owFzEVMBMGA1UEAwwMZmxvY2stY2xpZW50MFkwEwYH
KoZIzj0CAQYIKoZIzj0DAQcDQgAEJqEfCav1egLbiYlX2ZTlARtkBKJgNyLqwrlx
StFIBDI41xA904m7Dr19uR9ITP7A7cV+iSGEt6o8YWO98TN9AaNvMG0wCQYDVR0T
BAIwADALBgNVHQ8EBAMCBaAwEwYDVR0lBAwwCgYIKwYBBQUHAwIwHQYDVR0OBBYE
FOsdUoUpAOw0gXwDqOCunu7rvpnPMB8GA1UdIwQYMBaAFPQqQfVSavwT2ogvQKBf
NwN+Q2puMAoGCCqGSM49BAMCA0gAMEUCICrvhDzUtUJk/YBbi1qVArYNZPxQg3yE
9PIVZUWgfLeUAiEAiLtVUpafqajV35I1S1+XWIELKv6DYFduAOXhxSGPqRk=
-----END CERTIFICATE-----
)";

constexpr const char* kTestClientKeyPem = R"(-----BEGIN EC PRIVATE KEY-----
MHcCAQEEILzvt+La7r41lhZMC16drVByrYoOAPkcEvmqJ5N8mznDoAoGCCqGSM49
AwEHoUQDQgAEJqEfCav1egLbiYlX2ZTlARtkBKJgNyLqwrlxStFIBDI41xA904m7
Dr19uR9ITP7A7cV+iSGEt6o8YWO98TN9AQ==
-----END EC PRIVATE KEY-----
)";

class ScopedQueryMemoryLimit {
 public:
  explicit ScopedQueryMemoryLimit(size_t limit_bytes)
      : prev_limit_(QueryMemoryBudget::Global().Limit()) {
    QueryMemoryBudget::Global().ResetForTest(limit_bytes,
                                             /*isolate_from_process=*/true);
  }
  ~ScopedQueryMemoryLimit() {
    QueryMemoryBudget::Global().ResetForTest(prev_limit_,
                                             /*isolate_from_process=*/false);
  }

  ScopedQueryMemoryLimit(const ScopedQueryMemoryLimit&) = delete;
  ScopedQueryMemoryLimit& operator=(const ScopedQueryMemoryLimit&) = delete;
  ScopedQueryMemoryLimit(ScopedQueryMemoryLimit&&) = delete;
  ScopedQueryMemoryLimit& operator=(ScopedQueryMemoryLimit&&) = delete;

 private:
  size_t prev_limit_;
};

TEST_F(FlockCppTest, ShardsJoinStringKeysDuplicatesAndNulls) {
  const std::string src_prefix = (temp_dir_ / "src_str_join").string();
  {
    auto db = Take(Database::Create(src_prefix));
    auto ctx = db->BeginContext();
    SqlEngine engine(*db);
    Take(engine.Execute(ctx,
                        "CREATE TABLE left_t (id INT64, k VARCHAR, v INT64)"));
    Take(engine.Execute(
        ctx, "CREATE TABLE right_t (rid INT64, k VARCHAR, tag VARCHAR)"));
    Take(engine.Execute(ctx,
                        "INSERT INTO left_t VALUES "
                        "(1, 'alpha', 10), (2, 'alpha', 20), (3, 'beta', 30), "
                        "(4, NULL, 40), (5, 'gamma', 50)"));
    Take(engine.Execute(ctx,
                        "INSERT INTO right_t VALUES "
                        "(100, 'alpha', 'r1'), (101, 'alpha', 'r2'), "
                        "(102, 'beta', 'r3'), (103, NULL, 'r4'), "
                        "(104, 'delta', 'r5')"));
    Check(ctx.PreCommit());
  }
  FlockNodeServer n0;
  FlockNodeServer n1;
  std::string ep0 = n0.Start("127.0.0.1:0");
  std::string ep1 = n1.Start("127.0.0.1:0");
  ASSERT_FALSE(ep0.empty());
  ASSERT_FALSE(ep1.empty());
  FlockCoordinator coord({ep0, ep1});
  Check(coord.PrepareCluster(src_prefix, (temp_dir_ / "work_str").string(),
                             {"left_t", "right_t"}));
  auto ref_db = Take(Database::Create(src_prefix));
  const std::string sql =
      "SELECT left_t.id, right_t.rid, right_t.tag "
      "FROM left_t INNER JOIN right_t ON left_t.k = right_t.k";
  const std::string count_sql =
      "SELECT COUNT(*) FROM left_t INNER JOIN right_t ON left_t.k = right_t.k";

  auto expected = RunSingleNodeSql(*ref_db, sql);
  auto expected_cnt = RunSingleNodeSql(*ref_db, count_sql);
  PlannerOptions opt_shuffle;
  opt_shuffle.broadcast_budget_bytes = 0;
  auto res_shuffle = Take(coord.ExecuteJoinSql(sql, opt_shuffle));
  auto cnt_shuffle = Take(coord.ExecuteJoinSql(count_sql, opt_shuffle));
  PlannerOptions opt_bcast;
  opt_bcast.broadcast_budget_bytes = 64ULL << 20;
  auto res_bcast = Take(coord.ExecuteJoinSql(sql, opt_bcast));
  auto cnt_bcast = Take(coord.ExecuteJoinSql(count_sql, opt_bcast));

  EXPECT_EQ(res_shuffle.strategy, "shards-join-shuffle");
  EXPECT_EQ(RowsToSortedStrings(res_shuffle.rows),
            RowsToSortedStrings(expected));
  EXPECT_EQ(RowsToSortedStrings(cnt_shuffle.rows),
            RowsToSortedStrings(expected_cnt));
  EXPECT_EQ(res_bcast.strategy, "shards-join-broadcast");
  EXPECT_EQ(RowsToSortedStrings(res_bcast.rows), RowsToSortedStrings(expected));
  EXPECT_EQ(RowsToSortedStrings(cnt_bcast.rows),
            RowsToSortedStrings(expected_cnt));

  n0.Stop();
  n1.Stop();
}

TEST_F(FlockCppTest, ShardsJoinRespectsQueryMemoryBudget) {
  const std::string src_prefix = CreateSampleDatabase(300, 50);
  FlockNodeServer n0;
  FlockNodeServer n1;
  std::string ep0 = n0.Start("127.0.0.1:0");
  std::string ep1 = n1.Start("127.0.0.1:0");
  ASSERT_FALSE(ep0.empty());
  ASSERT_FALSE(ep1.empty());
  FlockCoordinator coord({ep0, ep1});
  Check(coord.PrepareCluster(src_prefix, (temp_dir_ / "work_mem").string(),
                             {"orders", "customer"}));
  const size_t baseline_used = QueryMemoryBudget::Global().Used();

  StatusOr<QueryResult> res(Status::kUnknown);
  {
    ScopedQueryMemoryLimit tight_budget(4096);
    PlannerOptions opt_bcast;
    opt_bcast.broadcast_budget_bytes = 64ULL << 20;
    res = coord.ExecuteJoinSql(
        "SELECT orders.id, customer.seg FROM orders "
        "INNER JOIN customer ON orders.cust_id = customer.c_id",
        opt_bcast);
  }

  ASSERT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded)
      << ToString(res.GetStatus());
  EXPECT_EQ(QueryMemoryBudget::Global().Used(), baseline_used);

  n0.Stop();
  n1.Stop();
}

TEST_F(FlockCppTest, TlsValidationAndLoopbackPolicy) {
  EXPECT_TRUE(IsLoopbackEndpoint("127.0.0.1:50051"));
  EXPECT_TRUE(IsLoopbackEndpoint("localhost:50051"));
  EXPECT_TRUE(IsLoopbackEndpoint("[::1]:50051"));
  EXPECT_TRUE(IsLoopbackEndpoint("::1"));
  EXPECT_TRUE(IsLoopbackEndpoint("ipv4:127.0.0.9:42"));
  EXPECT_FALSE(IsLoopbackEndpoint("0.0.0.0:50051"));
  EXPECT_FALSE(IsLoopbackEndpoint("10.0.0.5:50051"));
  EXPECT_FALSE(IsLoopbackEndpoint("127.0.0.1.evil.example:50051"));
  EXPECT_FALSE(IsLoopbackEndpoint(""));

  FlockTlsOptions defaults;
  EXPECT_TRUE(
      BuildFlockServerCredentials("127.0.0.1:50051", defaults).HasValue());
  EXPECT_TRUE(
      BuildFlockChannelCredentials("127.0.0.1:50051", defaults).HasValue());

  auto non_loopback_srv =
      BuildFlockServerCredentials("0.0.0.0:50051", defaults);
  auto non_loopback_cli =
      BuildFlockChannelCredentials("10.0.0.5:50051", defaults);
  EXPECT_FALSE(non_loopback_srv.HasValue());
  EXPECT_EQ(non_loopback_srv.GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_FALSE(non_loopback_cli.HasValue());
  EXPECT_EQ(non_loopback_cli.GetStatus().GetCode(),
            StatusCode::kInvalidArgument);

  FlockTlsOptions allow_insecure;
  allow_insecure.allow_insecure = true;
  EXPECT_TRUE(
      BuildFlockServerCredentials("0.0.0.0:50051", allow_insecure).HasValue());
  EXPECT_TRUE(BuildFlockChannelCredentials("10.0.0.5:50051", allow_insecure)
                  .HasValue());

  FlockTlsOptions half_srv;
  half_srv.cert_pem = kTestServerCertPem;
  EXPECT_FALSE(BuildFlockServerCredentials("127.0.0.1:0", half_srv).HasValue());

  FlockTlsOptions mtls_no_ca;
  mtls_no_ca.cert_pem = kTestServerCertPem;
  mtls_no_ca.key_pem = kTestServerKeyPem;
  mtls_no_ca.require_client_auth = true;
  EXPECT_FALSE(
      BuildFlockServerCredentials("127.0.0.1:0", mtls_no_ca).HasValue());
  EXPECT_FALSE(
      BuildFlockChannelCredentials("127.0.0.1:50051", mtls_no_ca).HasValue());

  FlockTlsOptions missing_file;
  missing_file.cert_path = (temp_dir_ / "does_not_exist.crt").string();
  missing_file.key_path = (temp_dir_ / "does_not_exist.key").string();
  EXPECT_FALSE(
      BuildFlockServerCredentials("127.0.0.1:0", missing_file).HasValue());

  FlockNodeServer remote_default_node;
  std::string bound = remote_default_node.Start("0.0.0.0:0");
  EXPECT_TRUE(bound.empty());
  EXPECT_FALSE(remote_default_node.LastError().empty());

  FlockCoordinator remote_default_coord({"10.0.0.5:50051"});
  Status coord_status = remote_default_coord.ExecuteSql("SELECT 1").GetStatus();
  EXPECT_FALSE(coord_status.ok());
}

TEST_F(FlockCppTest, EndToEndMtlsTwoNodeQueryAndJoin) {
  const std::string src_prefix = CreateSampleDatabase(160, 20);
  FlockTlsOptions node_tls;
  node_tls.ca_cert_pem = kTestCaCertPem;
  node_tls.cert_pem = kTestServerCertPem;
  node_tls.key_pem = kTestServerKeyPem;
  node_tls.server_name_override = "localhost";
  node_tls.require_client_auth = true;
  FlockTlsOptions coord_tls;
  coord_tls.ca_cert_pem = kTestCaCertPem;
  coord_tls.cert_pem = kTestClientCertPem;
  coord_tls.key_pem = kTestClientKeyPem;
  coord_tls.server_name_override = "localhost";
  coord_tls.require_client_auth = true;

  FlockNodeServer n0(node_tls);
  FlockNodeServer n1(node_tls);
  std::string ep0 = n0.Start("127.0.0.1:0");
  std::string ep1 = n1.Start("127.0.0.1:0");
  ASSERT_FALSE(ep0.empty()) << n0.LastError();
  ASSERT_FALSE(ep1.empty()) << n1.LastError();

  FlockCoordinator insecure_coord({ep0, ep1});
  Status unauth_status = insecure_coord.PrepareCluster(
      src_prefix, (temp_dir_ / "work_mtls_reject").string(), {"orders"});
  EXPECT_FALSE(unauth_status.ok());

  FlockCoordinator coord({ep0, ep1}, coord_tls);
  Check(coord.PrepareCluster(src_prefix, (temp_dir_ / "work_mtls").string(),
                             {"orders", "customer"}));
  auto ref_db = Take(Database::Create(src_prefix));
  const std::string join_sql =
      "SELECT orders.id, customer.seg FROM orders "
      "INNER JOIN customer ON orders.cust_id = customer.c_id "
      "WHERE orders.price > 600";
  auto expected = RunSingleNodeSql(*ref_db, join_sql);
  auto actual = Take(coord.ExecuteJoinSql(join_sql));

  EXPECT_EQ(RowsToSortedStrings(actual.rows), RowsToSortedStrings(expected));

  n0.Stop();
  n1.Stop();
}

TEST_F(FlockCppTest, CoordinatorPreservesAppStatusAndCancelsOnRankError) {
  const std::string src_prefix = CreateSampleDatabase(32, 8);
  FlockNodeServer n0;
  FlockNodeServer n1;
  std::string ep0 = n0.Start("127.0.0.1:0");
  std::string ep1 = n1.Start("127.0.0.1:0");
  ASSERT_FALSE(ep0.empty()) << n0.LastError();
  ASSERT_FALSE(ep1.empty()) << n1.LastError();

  FlockCoordinator coord({ep0, ep1});
  Check(coord.PrepareCluster(src_prefix, (temp_dir_ / "work_err").string(),
                             {"orders"}));

  proto::QueryPlan bad_plan;
  bad_plan.set_query_id(1);
  bad_plan.set_strategy("count-threshold-top-k");
  bad_plan.set_count_threshold_limit(0);
  StatusOr<QueryResult> bad_res = coord.ExecutePlan(bad_plan);
  EXPECT_FALSE(bad_res.HasValue());
  EXPECT_EQ(bad_res.GetStatus().GetCode(), StatusCode::kInvalidArgument)
      << ToString(bad_res.GetStatus());

  Status attach_mismatch = coord.AttachDatabases({"only_one"});
  EXPECT_FALSE(attach_mismatch.ok());
  EXPECT_EQ(attach_mismatch.GetCode(), StatusCode::kInvalidArgument);

  n0.Stop();
  n1.Stop();
}

}  // namespace
}  // namespace tinylamb::flock
