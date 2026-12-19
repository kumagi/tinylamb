// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "cloud/flock/flock_coordinator.hpp"
#include "cloud/flock/flock_node.hpp"
#include "cloud/flock/flock_oracle_fuzzer.hpp"
#include "cloud/flock/flock_planner.hpp"
#include "cloud/flock/flock_proto_util.hpp"
#include "cloud/flock/flock_tls.hpp"
#include "common/scope_exit.hpp"
#include "database/database.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/query_memory.hpp"
#include "query/googlesql_frontend.hpp"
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

TEST_F(FlockCppTest, ResultStreamPreservesOrderAndEmptyResults) {
  FlockNodeServer node;
  FlockCoordinator coord({node.Start("127.0.0.1:0")});
  Check(coord.AttachDatabases({CreateSampleDatabase(4096, 8)}));

  auto result = Take(coord.ExecuteSql(
      "SELECT id, status, price FROM orders ORDER BY id DESC"));
  auto empty = Take(coord.ExecuteSql("SELECT id FROM orders WHERE id < 0"));

  ASSERT_EQ(result.rows.size(), 4096U);
  ASSERT_EQ(result.worker_stats.size(), 1U);
  for (size_t i = 0; i < result.rows.size(); ++i) {
    const int64_t id = 4095 - i;
    EXPECT_EQ(result.rows[i][0].AsInt64(), id);
    EXPECT_EQ(result.rows[i][1].AsStringView(), id % 3 ? "F" : "O");
    EXPECT_EQ(result.rows[i][2].AsInt64(), id * 37 % 1000);
  }
  EXPECT_TRUE(empty.rows.empty());
  EXPECT_EQ(empty.worker_stats.size(), 1U);
}

TEST_F(FlockCppTest, ResultStreamRejectsPartialAndMalformedReplies) {
  struct StreamWorker final : proto::FlockNode::Service {
    grpc::Status ExecuteQueryStream(
        grpc::ServerContext*, const proto::ExecuteQueryRequest* req,
        grpc::ServerWriter<proto::ExecuteQueryResponse>* writer) override {
      proto::ExecuteQueryResponse frame;
      frame.set_attempt(req->attempt());
      frame.set_ok(true);
      DataChunk chunk;
      chunk.Append(Row({Value(42)}));
      Check(EncodeDataChunk(chunk, frame.mutable_result_chunks()));
      if (!writer->Write(frame)) return grpc::Status::CANCELLED;
      const auto& mode = req->plan().strategy();
      if (mode == "missing") return grpc::Status::OK;
      frame.mutable_stats();
      if (mode == "empty-final") frame.set_result_chunks("");
      if (mode == "duplicate" && !writer->Write(frame))
        return grpc::Status::CANCELLED;
      if (mode == "wrong-attempt") frame.set_attempt(req->attempt() + 1);
      if (mode == "truncated") frame.mutable_result_chunks()->pop_back();
      if (mode == "failed") frame.set_ok(false);
      if (!writer->Write(frame) || mode == "rpc-error")
        return grpc::Status::CANCELLED;
      return grpc::Status::OK;
    }
  } worker;
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                           &port);
  builder.RegisterService(&worker);
  auto server = builder.BuildAndStart();
  ASSERT_TRUE(server);
  FlockCoordinator coord({"127.0.0.1:" + std::to_string(port)});

  for (const auto* mode : {"missing", "duplicate", "wrong-attempt", "truncated",
                           "failed", "rpc-error"}) {
    proto::QueryPlan plan;
    plan.set_strategy(mode);

    EXPECT_FALSE(coord.ExecutePlan(plan).HasValue()) << mode;
  }
  proto::QueryPlan plan;
  plan.set_strategy("empty-final");
  plan.mutable_leading_constant()->set_string_value("prefix");

  auto result = Take(coord.ExecutePlan(plan));

  ASSERT_EQ(result.rows.size(), 1U);
  EXPECT_EQ(result.rows.front(), Row({Value("prefix"), Value(42)}));
  server->Shutdown();
}

TEST_F(FlockCppTest, InvalidThresholdPlanFailsBeforeExchange) {
  FlockNodeServer node;
  const auto endpoint = node.Start("127.0.0.1:0");
  FlockCoordinator coord({endpoint});
  auto stub = Take(NewFlockStub(endpoint, {}));
  grpc::ClientContext context;
  SetRpcDeadline(&context);
  proto::LoadDatabaseRequest load;
  load.set_db_prefix(CreateSampleDatabase(3, 2));
  load.set_world_size(2);
  proto::LoadDatabaseResponse loaded;
  ASSERT_TRUE(stub->LoadDatabase(&context, load, &loaded).ok());
  ASSERT_TRUE(loaded.ok()) << loaded.error();
  proto::QueryPlan plan;
  plan.set_strategy("count-threshold-top-k");
  plan.set_map_sql("SELECT id FROM orders");

  for (uint32_t limit : {0U, 1U}) {
    plan.set_count_threshold_limit(limit);
    auto res = coord.ExecutePlan(plan);

    ASSERT_FALSE(res.HasValue());
    EXPECT_NE(ToString(res.GetStatus())
                  .find(limit ? "too few columns" : "must be positive"),
              std::string::npos)
        << res.GetStatus();
  }
}

TEST_F(FlockCppTest, TransferRejectsOverflowAndKeepsNullSums) {
  FlockNodeServer node;
  const auto endpoint = node.Start("127.0.0.1:0");
  FlockCoordinator coord({endpoint});
  auto stub = Take(NewFlockStub(endpoint, {}));
  grpc::ClientContext context;
  SetRpcDeadline(&context);
  proto::LoadDatabaseRequest load;
  load.set_db_prefix(CreateSampleDatabase(2, 2));
  load.set_world_size(1);
  proto::LoadDatabaseResponse loaded;
  ASSERT_TRUE(stub->LoadDatabase(&context, load, &loaded).ok());
  ASSERT_TRUE(loaded.ok()) << loaded.error();
  proto::QueryPlan plan;
  plan.set_strategy("sharded-transfer");
  auto* tp = plan.mutable_transfer_plan();
  tp->set_root_alias("o");
  (*tp->mutable_columns())["o"].add_items("x");
  tp->add_aggregates()->set_kind("count");
  auto* sum = tp->add_aggregates();
  sum->set_alias("o");
  sum->set_kind("sum");
  sum->set_column("x");
  auto run = [&](const std::string& sql) {
    (*tp->mutable_scans())["o"] = sql;
    return coord.ExecutePlan(plan);
  };

  auto empty = run("SELECT CAST(NULL AS INT64) AS x FROM orders");
  auto overflow = run("SELECT 9223372036854775807 AS x FROM orders");

  ASSERT_TRUE(empty.HasValue()) << empty.GetStatus();
  ASSERT_EQ(empty.Value().rows.size(), 1U);
  const auto& row = empty.Value().rows.front();
  ASSERT_EQ(row.Count(), 2U);
  EXPECT_EQ(row[0].AsInt64(), 2);
  EXPECT_TRUE(row[1].IsNull());
  ASSERT_FALSE(overflow.HasValue());
  EXPECT_NE(ToString(overflow.GetStatus()).find("overflow"), std::string::npos)
      << ToString(overflow.GetStatus());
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

TEST(FlockOracleTest, ComparesOrderedRowsAndBagsWithNullsAndDuplicates) {
  const Row a({Value(), Value(1)});
  const Row b({Value(2), Value(1)});
  const std::vector<Row> rows{a, b, a};

  EXPECT_TRUE(oracle::SameRows(rows, {a, a, b}, false));
  EXPECT_FALSE(oracle::SameRows(rows, {a, a, b}, true));
  EXPECT_FALSE(oracle::SameRows(rows, {a, b, b}, false));
  EXPECT_FALSE(oracle::SameRows({a}, {Row({Value(), Value(1.0)})}, true));
}

TEST(FlockOracleTest, ReplayOneTwoAndThreeRanks) {
  for (const auto& seed :
       std::array{std::array<uint8_t, 6>{0, 0, 15, 5, 2, 1},
                  std::array<uint8_t, 6>{1, 35, 12, 0, 3, 0},
                  std::array<uint8_t, 6>{2, 148, 23, 8, 5, 2},
                  std::array<uint8_t, 6>{2, 5, 0, 1, 0, 0}}) {
    const auto status = oracle::Run(seed);

    EXPECT_TRUE(status.ok()) << ToString(status);
  }
}

TEST_F(FlockCppTest, DistributedClausesMatchSingleNode) {
  const auto src = CreateSampleDatabase(300, 30);
  FlockNodeServer a, b;
  FlockCoordinator coord({a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "work").string(),
                             {"orders", "customer"}));
  auto db = Take(Database::Create(src));
  const std::string window =
      "SELECT id, COUNT(*) OVER () FROM orders ORDER BY id LIMIT 1";
  const std::string join =
      " FROM orders JOIN customer ON orders.cust_id = customer.c_id";
  const std::string distinct = "SELECT COUNT(DISTINCT orders.cust_id)" + join;
  const std::string empty = "SELECT COUNT(*)" + join + " WHERE 1=0";

  auto top = Take(coord.ExecuteSql(window));
  auto count = Take(coord.ExecuteJoinSql(distinct));
  auto transferred = Take(coord.ExecuteTransferSql(distinct));
  auto filtered = Take(coord.ExecuteTransferSql(empty));
  auto cross = coord.ExecuteTransferSql("SELECT COUNT(*)" + join +
                                        " WHERE orders.id > customer.c_id");

  EXPECT_EQ(top.rows, RunSingleNodeSql(*db, window));
  EXPECT_EQ(count.rows, RunSingleNodeSql(*db, distinct));
  EXPECT_EQ(transferred.rows, count.rows);
  EXPECT_EQ(filtered.rows, RunSingleNodeSql(*db, empty));
  EXPECT_FALSE(cross.HasValue());
  EXPECT_EQ(cross.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST_F(FlockCppTest, SpecializedJoinsRejectUnimplementedClauses) {
  const auto src = CreateSampleDatabase(10, 3);
  auto db = Take(Database::Create(src));
  const auto tables =
      FlockPlanner::BuildTableMap(Take(InspectDatabaseMeta(*db)));

  for (const std::string sql :
       {"SELECT COUNT(*) FROM orders LEFT JOIN customer ON orders.cust_id = "
        "customer.c_id",
        "SELECT COUNT(*) FROM orders JOIN customer ON orders.cust_id = "
        "customer.c_id GROUP BY orders.id",
        "SELECT COUNT(*) FROM orders JOIN customer ON orders.cust_id = "
        "customer.c_id LIMIT 0"}) {
    auto join = FlockPlanner::CompileJoinPlan(sql, tables);
    auto transfer = FlockPlanner::CompileTransferPlan(sql, tables);

    EXPECT_EQ(join.GetStatus().GetCode(), StatusCode::kInvalidArgument) << sql;
    EXPECT_EQ(transfer.GetStatus().GetCode(), StatusCode::kInvalidArgument)
        << sql;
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

  // 2. Automatic and constrained grouped COUNT(*) Top-K.
  {
    const std::string sql =
        "SELECT cust_id, COUNT(*) FROM orders GROUP BY cust_id "
        "ORDER BY 2 DESC LIMIT 5";
    auto expected = RunSingleNodeSql(*ref_db, sql);

    auto automatic = Take(coord.ExecuteSql(sql));
    EXPECT_EQ(automatic.strategy, "hash-shuffle-top-k");
    EXPECT_EQ(automatic.rows.size(), 5U);
    EXPECT_EQ(automatic.rows[0][1].AsInt64(), expected[0][1].AsInt64());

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

TEST_F(FlockCppTest, CostedBlocksPreserveScopeAndGroupedExpressions) {
  const auto src = CreateSampleDatabase(1600, 20);
  FlockNodeServer a, b;
  FlockCoordinator coord({a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "cluster").string(),
                             {"orders", "customer", "region"}));
  auto db = Take(Database::Create(src));
  const std::vector<std::string> queries{
      "SELECT c.region_id, COUNT(o.price + r.weight), MAX(o.price * r.weight) "
      "FROM customer c JOIN orders o ON o.cust_id=c.c_id JOIN region r ON "
      "r.r_id=c.region_id "
      "GROUP BY c.region_id ORDER BY c.region_id",
      "SELECT o.status, COUNT(*) FROM orders o WHERE EXISTS "
      "(SELECT 1 FROM customer c WHERE c.c_id=o.cust_id AND c.region_id<4) "
      "GROUP BY o.status ORDER BY o.status",
      "SELECT COUNT(*) FROM orders a WHERE NOT EXISTS (SELECT 1 FROM orders b "
      "WHERE b.id=a.id)",
      "SELECT COUNT(*) FROM orders a WHERE price > (SELECT MAX(price) FROM "
      "orders b WHERE b.cust_id=a.cust_id)",
      "SELECT COUNT(DISTINCT o.price) FROM orders o JOIN customer c ON "
      "o.cust_id=c.c_id",
  };
  for (size_t i = 0; i < queries.size(); ++i) {
    SCOPED_TRACE(queries[i]);
    auto expected = RunSingleNodeSql(*db, queries[i]);
    auto result = coord.ExecuteSql(queries[i]);

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    EXPECT_EQ(expected, result.Value().rows);
    EXPECT_EQ(result.Value().strategy,
              i < 2 ? "partitioned-aggregate" : "snapshot-local");
    if (i < 2) EXPECT_GT(result.Value().worker_stats[1].cross_rows(), 0U);
  }
}

TEST_F(FlockCppTest, CorrelatedProjectionAndHiddenGroupingKey) {
  auto src = CreateSampleDatabase(1600, 20);
  FlockNodeServer a, b;
  FlockCoordinator coord({a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "cluster").string(),
                             {"orders", "customer"}));
  auto db = Take(Database::Create(src));
  std::string pred =
      " FROM orders o WHERE NOT EXISTS (SELECT 1 FROM customer c WHERE "
      "c.c_id=o.cust_id AND c.region_id=1)";
  auto rows = "SELECT o.id" + pred + " ORDER BY o.id LIMIT 8 OFFSET 2";
  auto groups = "SELECT COUNT(*)" + pred + " GROUP BY o.status";

  auto distinct = "SELECT COUNT(DISTINCT price)" + pred;
  auto late = Take(coord.ExecuteSql(distinct));
  auto projection = Take(coord.ExecuteSql(rows));
  auto grouped = Take(coord.ExecuteSql(groups));

  EXPECT_EQ(late.strategy, "partitioned-project");
  EXPECT_EQ(late.rows, RunSingleNodeSql(*db, distinct));
  EXPECT_EQ(projection.strategy, "partitioned-project");
  EXPECT_EQ(projection.rows, RunSingleNodeSql(*db, rows));
  EXPECT_EQ(grouped.strategy, "partitioned-aggregate");
  EXPECT_TRUE(
      oracle::SameRows(grouped.rows, RunSingleNodeSql(*db, groups), false));
}

TEST_F(FlockCppTest, DistributedDateAndWeightedAverage) {
  const auto src = CreateSampleDatabase();
  {
    auto db = Take(Database::Create(src));
    auto ctx = db->BeginContext();
    SqlEngine engine(*db);
    Take(engine.Execute(ctx, "CREATE TABLE readings (d DATE,v FLOAT64)"));
    auto t = Take(db->GetTable(ctx, "readings"));
    for (int i = 0; i < 200; ++i) {
      auto d = Value::Date(i < 196 ? "2020-02-01" : "2020-02-02");
      Value value =
          (i >= 196 || i % 4 == 1) ? Value() : Value((i % 2 == 0) ? 1.0 : 4.0);
      Take(t.Insert(ctx.txn_, Row({d, value})));
    }
    Check(ctx.PreCommit());
    Check(db->WriteCheckpoint(false).GetStatus());
  }
  FlockNodeServer a, b;
  FlockCoordinator coord({a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "cluster").string(),
                             {"readings"}));
  auto db = Take(Database::Create(src));
  const std::string sql =
      "SELECT d,AVG(v),SUM(v*2) FROM readings GROUP BY d ORDER BY d";

  auto result = Take(coord.ExecuteSql(sql));

  EXPECT_EQ(result.rows, RunSingleNodeSql(*db, sql));
  EXPECT_EQ(result.strategy, "partitioned-aggregate");
  ASSERT_EQ(result.rows.size(), 2U);
  EXPECT_EQ(result.rows.front()[0].type, ValueType::kDate);
}

TEST_F(FlockCppTest, PartialAggregationBetweenJoinsUsesLiveKeysAndStates) {
  const auto src = CreateSampleDatabase(300, 30);
  const std::string sql =
      "SELECT COUNT(*), MIN(o.price), MAX(c.c_id), COUNT(r.weight) "
      "FROM orders o JOIN customer c ON o.cust_id=c.c_id JOIN region r ON "
      "c.region_id=r.r_id";
  auto db = Take(Database::Create(src));
  // This key matches the first join, but its region is absent. Its
  // prices must never be summed, even when transfer is disabled.
  {
    auto ctx = db->BeginContext();
    auto orders = Take(db->GetTable(ctx, "orders"));
    auto customers = Take(db->GetTable(ctx, "customer"));
    Take(customers.Insert(ctx.txn_, Row({Value(700), Value(999), Value("X")})));
    for (int i = 0; i < 2; ++i)
      Take(orders.Insert(ctx.txn_, Row({Value(700 + i), Value(700),
                                        Value(INT64_MAX), Value("X")})));
    Check(ctx.PreCommit());
    Check(db->WriteCheckpoint(false).GetStatus());
  }
  const auto sum = "SELECT SUM(o.price) " + sql.substr(sql.find("FROM orders"));
  const auto expected_sum = RunSingleNodeSql(*db, sum);
  auto tables = FlockPlanner::BuildTableMap(Take(InspectDatabaseMeta(*db)));
  auto expected = RunSingleNodeSql(*db, sql);
  db.reset();
  FlockNodeServer a, b, c;
  FlockCoordinator coord(
      {a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0"), c.Start("127.0.0.1:0")});
  const std::vector<std::pair<std::string, std::string>> keys = {
      {"orders", "cust_id"}, {"customer", "c_id"}, {"region", "r_id"}};
  Check(coord.PrepareCluster(src, (temp_dir_ / "middle").string(), {}, keys));
  for (const auto& [table, col] : keys) {
    auto& meta = tables.at(table);
    meta.add_hash_keys(col);
    meta.set_rows(100000);
    (*meta.mutable_distinct_counts())[col] = 100000;
  }
  (*tables.at("customer").mutable_distinct_counts())["region_id"] = 4;
  PlannerOptions opt;
  opt.world_size = 3;
  opt.broadcast_budget_bytes = 0;
  opt.transfer_mode = "both";
  auto& budget = ProcessMemoryBudget::Global();
  const auto prev = budget.AlwaysSpillEnabled();
  ScopeExit restore([&] { budget.SetTestAlwaysSpill(prev); });
  budget.SetTestAlwaysSpill(true);

  auto plan = Take(FlockPlanner::CompileCatalogPlan(sql, tables, opt));
  auto actual = Take(coord.ExecutePlan(plan));

  opt.transfer_mode = "off";
  (*tables.at("orders").mutable_distinct_counts())["price"] = 2;
  auto summed = Take(coord.ExecutePlan(
      Take(FlockPlanner::CompileCatalogPlan(sum, tables, opt))));

  ASSERT_EQ(summed.exchanges.size(), 2U);
  EXPECT_TRUE(summed.exchanges.back().has_probe_group());
  EXPECT_EQ(summed.rows, expected_sum);
  ASSERT_EQ(actual.exchanges.size(), 2U);
  const auto& group = actual.exchanges.back().probe_group();
  ASSERT_EQ(group.keys_size(), 1);
  EXPECT_EQ(group.keys(0), "c.region_id");
  ASSERT_EQ(group.minima_size(), 1);
  EXPECT_EQ(group.minima(0), "o.price");
  ASSERT_EQ(group.maxima_size(), 1);
  EXPECT_EQ(group.maxima(0), "c.c_id");
  EXPECT_EQ(actual.rows, expected);
}

TEST_F(FlockCppTest, BothGroupedJoinInputsPreserveNullsAndMultiplicity) {
  const auto src = CreateSampleDatabase(80, 10);
  auto db = Take(Database::Create(src));
  {
    auto ctx = db->BeginContext();
    auto orders = Take(db->GetTable(ctx, "orders"));
    for (int i = 0; i < 4; ++i) {
      Take(orders.Insert(ctx.txn_,
                         Row({Value(101 + i), Value(1), Value(), Value("N")})));
      Take(orders.Insert(ctx.txn_,
                         Row({Value(201 + i), Value(), Value(1), Value("N")})));
    }
    Check(ctx.PreCommit());
    Check(db->WriteCheckpoint(false).GetStatus());
  }
  auto tables = FlockPlanner::BuildTableMap(Take(InspectDatabaseMeta(*db)));
  auto& orders = tables.at("orders");
  orders.set_sharded(true);
  orders.set_rows(10000);
  (*orders.mutable_distinct_counts())["cust_id"] = 10;
  (*orders.mutable_distinct_counts())["price"] = 2;
  const std::string from =
      " FROM orders a JOIN orders b ON a.cust_id=b.cust_id";
  const std::string sql =
      "SELECT COUNT(*), COUNT(a.price), MAX(b.price)" + from;
  const std::string sum =
      "SELECT COUNT(*), SUM(a.cust_id), SUM(b.cust_id)" + from;
  const std::string empty = sql + " WHERE a.id < 0";
  const auto expected = RunSingleNodeSql(*db, sql);
  const auto totals = RunSingleNodeSql(*db, sum);
  const auto none = RunSingleNodeSql(*db, empty);
  db.reset();
  FlockNodeServer a, b;
  FlockCoordinator coord({a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "bags").string(), {"orders"}));
  PlannerOptions opt;
  opt.transfer_mode = "off";
  opt.broadcast_budget_bytes = 0;
  auto run = [&](const std::string& query) {
    return Take(coord.ExecutePlan(
        Take(FlockPlanner::CompileCatalogPlan(query, tables, opt))));
  };

  auto counted = run(sql);
  auto summed = run(sum);
  auto filtered = run(empty);

  ASSERT_EQ(counted.exchanges.size(), 1U);
  EXPECT_TRUE(counted.exchanges.front().has_probe_group());
  EXPECT_TRUE(counted.exchanges.front().has_build_group());
  EXPECT_EQ(counted.rows, expected);
  ASSERT_EQ(summed.exchanges.size(), 1U);
  EXPECT_TRUE(summed.exchanges.front().has_probe_group());
  EXPECT_TRUE(summed.exchanges.front().has_build_group());
  EXPECT_EQ(summed.rows, totals);
  EXPECT_EQ(filtered.rows, none);
}

TEST_F(FlockCppTest, ExecutesLateReductionsAndAutomaticTransfer) {
  const auto src = CreateSampleDatabase(300, 30);
  const std::string grouped = "SELECT SUM(price), id FROM orders GROUP BY id";
  const std::string joined =
      "SELECT COUNT(*), SUM(o.price) FROM orders o JOIN customer c ON "
      "o.cust_id=c.c_id";
  auto db = Take(Database::Create(src));
  auto tables = FlockPlanner::BuildTableMap(Take(InspectDatabaseMeta(*db)));
  const auto groups = RunSingleNodeSql(*db, grouped);
  const auto matches = RunSingleNodeSql(*db, joined);
  db.reset();
  FlockNodeServer a, b;
  FlockCoordinator coord({a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "late").string(), {"orders"},
                             {{"orders", "cust_id"}, {"customer", "c_id"}}));
  auto& orders = tables.at("orders");
  auto& customer = tables.at("customer");
  orders.set_sharded(true);
  orders.add_hash_keys("cust_id");
  customer.add_hash_keys("c_id");
  orders.set_rows(300);
  (*orders.mutable_distinct_counts())["id"] = 300;

  auto after_shuffle = Take(FlockPlanner::CompileCatalogPlan(grouped, tables));
  auto rows = Take(coord.ExecutePlan(after_shuffle));
  // Statistics may be stale. The same input must survive either placement.
  orders.set_rows(1);
  customer.set_rows(1);
  auto late = Take(FlockPlanner::CompileCatalogPlan(joined, tables));
  auto gathered = Take(coord.ExecutePlan(late));
  orders.set_rows(1000000);
  (*orders.mutable_distinct_counts())["cust_id"] = 1000000;
  customer.set_rows(30);
  (*customer.mutable_distinct_counts())["c_id"] = 30;
  auto early = Take(FlockPlanner::CompileCatalogPlan(joined, tables));
  auto filtered = Take(coord.ExecutePlan(early));

  EXPECT_EQ(after_shuffle.group_exchange().probe(), proto::SHUFFLE);
  EXPECT_EQ(after_shuffle.group_exchange().reduction(), proto::FINAL_AGGREGATE);
  EXPECT_TRUE(oracle::SameRows(groups, rows.rows, false));
  ASSERT_EQ(gathered.exchanges.size(), 1U);
  EXPECT_EQ(gathered.exchanges.front().reduction(), proto::FINAL_AGGREGATE);
  EXPECT_EQ(gathered.rows, matches);
  EXPECT_EQ(early.transfer_plan().mode(), "forward");
  ASSERT_EQ(filtered.exchanges.size(), 1U);
  EXPECT_EQ(filtered.exchanges.front().reduction(), proto::PARTIAL_AGGREGATE);
  EXPECT_EQ(filtered.rows, matches);
}

TEST_F(FlockCppTest, GroupTopKAppliesOffsetOnlyAfterGlobalMerge) {
  const auto src = CreateSampleDatabase(900, 90);
  const std::string sql =
      "SELECT SUM(price), cust_id, COUNT(*) FROM orders GROUP BY cust_id "
      "ORDER BY 1 DESC, 2 ASC LIMIT 4 OFFSET 3";
  const std::string large = "SELECT id FROM orders ORDER BY id LIMIT 1000";
  auto db = Take(Database::Create(src));
  const auto expected = RunSingleNodeSql(*db, sql);
  const auto all = RunSingleNodeSql(*db, large);
  db.reset();
  FlockNodeServer a, b, c;
  FlockCoordinator coord(
      {a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0"), c.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "round").string(), {"orders"}));
  PlannerOptions force;
  force.group_shuffle = true;

  auto shuffle = Take(coord.ExecuteSql(sql, force));
  auto gather = Take(coord.ExecuteSql(large));
  Check(coord.PrepareCluster(src, (temp_dir_ / "key").string(), {},
                             {{"orders", "cust_id"}}));
  auto local = Take(coord.ExecuteSql(sql));

  EXPECT_EQ(shuffle.strategy, "hash-shuffle-top-k");
  EXPECT_EQ(local.strategy, "colocated-top-k");
  EXPECT_EQ(gather.strategy, "partitioned-scan");
  EXPECT_EQ(shuffle.rows, expected);
  EXPECT_EQ(local.rows, expected);
  EXPECT_EQ(gather.rows, all);
}

TEST_F(FlockCppTest, CatalogPlansUseActualKeyPlacementAndReplicas) {
  const auto src = CreateSampleDatabase(600, 60);
  const std::string sql =
      "SELECT o.id, c.seg FROM orders AS o JOIN customer AS c ON "
      "c.c_id=o.cust_id";
  const std::string grouped =
      "SELECT SUM(price), cust_id, COUNT(*) FROM orders GROUP BY cust_id";
  const std::string multi =
      "SELECT COUNT(*), SUM(region.weight) FROM orders JOIN customer ON "
      "orders.cust_id=customer.c_id JOIN region ON "
      "customer.region_id=region.r_id";
  auto reference = Take(Database::Create(src));
  const auto expected = RunSingleNodeSql(*reference, sql);
  const auto expected_groups = RunSingleNodeSql(*reference, grouped);
  const auto expected_multi = RunSingleNodeSql(*reference, multi);
  reference.reset();
  FlockNodeServer a, b, c;
  FlockCoordinator coord(
      {a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0"), c.Start("127.0.0.1:0")});
  PlannerOptions opt;
  opt.broadcast_budget_bytes = 0;
  Check(coord.PrepareCluster(src, (temp_dir_ / "one").string(), {"customer"},
                             {{"orders", "cust_id"}}));

  auto one = Take(coord.ExecuteSql(sql, opt));
  Check(coord.PrepareCluster(src, (temp_dir_ / "both").string(), {},
                             {{"orders", "cust_id"}, {"customer", "c_id"}}));
  auto both = Take(coord.ExecuteSql(sql, opt));
  auto local_groups = Take(coord.ExecuteSql(grouped, opt));
  auto multi_join = Take(coord.ExecuteSql(multi, opt));
  Check(
      coord.PrepareCluster(src, (temp_dir_ / "replica").string(), {"orders"}));
  auto replica = Take(coord.ExecuteSql(sql, opt));
  auto shuffled_groups = Take(coord.ExecuteSql(grouped, opt));

  EXPECT_EQ(local_groups.strategy, "group-colocated");
  EXPECT_EQ(shuffled_groups.strategy, "group-shuffle");
  EXPECT_TRUE(oracle::SameRows(expected_groups, local_groups.rows, false));
  EXPECT_TRUE(oracle::SameRows(expected_groups, shuffled_groups.rows, false));
  ASSERT_EQ(multi_join.exchanges.size(), 2U);
  EXPECT_EQ(multi_join.exchanges.front().strategy(), "colocated");
  EXPECT_EQ(multi_join.rows, expected_multi);

  ASSERT_EQ(one.exchanges.size(), 1U);
  EXPECT_EQ(one.exchanges[0].probe(), proto::LOCAL);
  EXPECT_EQ(one.exchanges[0].build(), proto::SHUFFLE);
  EXPECT_GT(one.exchanges[0].network_bytes(), 0);
  for (const auto* result : {&one, &both, &replica})
    EXPECT_EQ(RowsToSortedStrings(result->rows), RowsToSortedStrings(expected));
  for (const auto* result : {&both, &replica}) {
    ASSERT_EQ(result->exchanges.size(), 1U);
    EXPECT_EQ(result->strategy, "shards-join-colocated");
    EXPECT_EQ(result->exchanges[0].network_bytes(), 0);
    for (const auto& stats : result->worker_stats)
      EXPECT_EQ(stats.peer_bytes_sent(), 0U);
  }
}

TEST_F(FlockCppTest, ExecutesTwoColocatedSubtreesBeforeRedistribution) {
  auto src = CreateSampleDatabase(300, 300);
  const std::string sql =
      "SELECT COUNT(*), SUM(a.price), SUM(d.price) "
      "FROM orders AS a JOIN customer AS b ON a.cust_id=b.c_id "
      "JOIN customer AS c ON b.region_id=c.region_id "
      "JOIN orders AS d ON c.c_id=d.cust_id";
  auto reference = Take(Database::Create(src));
  auto expected = RunSingleNodeSql(*reference, sql);
  reference.reset();
  FlockNodeServer x, y, z;
  FlockCoordinator coord(
      {x.Start("127.0.0.1:0"), y.Start("127.0.0.1:0"), z.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "bushy").string(), {},
                             {{"orders", "cust_id"}, {"customer", "c_id"}}));
  PlannerOptions opt;
  opt.broadcast_budget_bytes = 0;
  for (const auto* mode : {"off", "forward", "both"}) {
    opt.transfer_mode = mode;

    auto actual = Take(coord.ExecuteSql(sql, opt));

    EXPECT_EQ(actual.rows, expected);
    ASSERT_EQ(actual.exchanges.size(), 3U);
    EXPECT_EQ(actual.exchanges[0].strategy(), "colocated");
    EXPECT_EQ(actual.exchanges[1].strategy(), "colocated");
    EXPECT_EQ(actual.exchanges[2].strategy(), "shuffle");
    EXPECT_EQ(actual.exchanges[2].probe(), proto::SHUFFLE);
    EXPECT_EQ(actual.exchanges[2].build(), proto::SHUFFLE);
  }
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

  // At this cardinality two parallel partitions beat gathering at rank 0.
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

TEST_F(FlockCppTest, SingleOwnerValidatesKeysAndKeepsOnlyBaseTables) {
  const auto src = CreateSampleDatabase(4, 2);
  auto bad = FlockPlanner::BuildShardedDatabase(
      src, temp_dir_ / "bad" / "data", 0, 1, {}, {{"orders", "status"}});
  EXPECT_EQ(bad.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  auto db = Take(
      FlockPlanner::BuildShardedDatabase(src, temp_dir_ / "good" / "data", 0, 1,
                                         {"orders"}, {{"customer", "c_id"}}));
  auto ctx = db->BeginReadOnlyContext();
  auto tables = Take(db->TryListTables(ctx));
  Check(ctx.PreCommit());

  std::sort(tables.begin(), tables.end());
  EXPECT_EQ(tables, (std::vector<std::string>{"customer", "orders", "region"}));
}

TEST_F(FlockCppTest, SnapshotReusesCompiledSelectWithoutParserCache) {
  const auto src = CreateSampleDatabase(5, 2);
  FlockNodeServer node;
  FlockCoordinator coord({node.Start("127.0.0.1:0")});
  Check(coord.AttachDatabases({src}));
  const std::string sql =
      "SELECT id FROM orders WHERE id >= 0 ORDER BY id LIMIT 5";
  const auto first = Take(coord.ExecuteSql(sql));
  GoogleSqlFrontend::ClearParseCacheForTest();

  const auto replay = Take(coord.ExecuteSql(sql));

  EXPECT_EQ(first.rows, replay.rows);
  EXPECT_EQ(GoogleSqlFrontend::CachedStatementCountForTest(), 0U);
  EXPECT_FALSE(coord.ExecuteSql("ANALYZE orders").HasValue());
  EXPECT_FALSE(coord.ExecuteSql("DROP TABLE orders").HasValue());
  EXPECT_EQ(Take(coord.ExecuteSql(sql)).rows, first.rows);
}

TEST_F(FlockCppTest, SingleAttachedSnapshotReturnsTypedRows) {
  auto src = CreateSampleDatabase(5, 2);
  const std::string sql =
      "SELECT [id, id + 1], DATE '2026-01-01', CAST(NULL AS INT64) FROM orders "
      "ORDER BY id";
  auto db = Take(Database::Create(src));
  auto expected = RunSingleNodeSql(*db, sql);
  db.reset();
  FlockNodeServer node;
  FlockCoordinator coord({node.Start("127.0.0.1:0")});
  Check(coord.AttachDatabases({src}));

  auto result = Take(coord.ExecuteSql(sql));
  auto empty = Take(coord.ExecuteSql("SELECT id FROM orders WHERE FALSE"));

  EXPECT_EQ(result.rows, expected);
  EXPECT_TRUE(empty.rows.empty());
  EXPECT_EQ(result.strategy, "snapshot-local");
}

TEST_F(FlockCppTest, EndToEndSingleNodeLocalBypass) {
  const std::string src_prefix = CreateSampleDatabase(300, 30);

  FlockNodeServer n0;
  std::string ep0 = n0.Start("127.0.0.1:0");

  FlockCoordinator coord({ep0});
  Check(coord.PrepareCluster(src_prefix, (temp_dir_ / "work_1n").string(),
                             {"orders", "customer", "region"}));
  auto ref_db = Take(Database::Create(src_prefix));

  EXPECT_FALSE(coord.ExecuteSql("DELETE FROM orders").HasValue());
  auto check_local_only = [](const QueryResult& res) {
    EXPECT_EQ(res.strategy, "snapshot-local");
    EXPECT_TRUE(res.exchanges.empty());
    ASSERT_EQ(res.worker_stats.size(), 1U);
    EXPECT_EQ(res.worker_stats[0].mapped_rows(), 0U);
    const auto& s = res.worker_stats[0];
    EXPECT_EQ(s.cross_rows(), 0U);
    EXPECT_EQ(s.peer_bytes_sent(), 0U);
    EXPECT_EQ(s.peer_bytes_received(), 0U);
    EXPECT_EQ(s.local_rows(), s.mapped_rows());
    EXPECT_EQ(s.received_rows(), s.mapped_rows());
  };

  // Aggregate, filtered scan and Top-K all use the same local snapshot.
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

  // Single-rank joins stay local regardless of broadcast budget.
  {
    const std::string sql_rows =
        "SELECT orders.id, customer.seg FROM orders "
        "INNER JOIN customer ON orders.cust_id = customer.c_id";
    auto expected = RunSingleNodeSql(*ref_db, sql_rows);

    PlannerOptions opt_bcast;
    opt_bcast.broadcast_budget_bytes = 64ULL << 20;
    auto res_bcast = Take(coord.ExecuteJoinSql(sql_rows, opt_bcast));
    EXPECT_EQ(res_bcast.strategy, "snapshot-local");
    EXPECT_EQ(RowsToSortedStrings(res_bcast.rows),
              RowsToSortedStrings(expected));
    check_local_only(res_bcast);

    PlannerOptions opt_shuf;
    opt_shuf.broadcast_budget_bytes = 0;
    auto res_shuf = Take(coord.ExecuteJoinSql(sql_rows, opt_shuf));
    EXPECT_EQ(res_shuf.strategy, "snapshot-local");
    EXPECT_EQ(RowsToSortedStrings(res_shuf.rows),
              RowsToSortedStrings(expected));
    check_local_only(res_shuf);
  }

  // Transfer settings cannot introduce an exchange.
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
      EXPECT_EQ(actual.strategy, "snapshot-local");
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
  PlannerOptions no_broadcast;
  no_broadcast.broadcast_budget_bytes = 0;
  auto gathered = Take(coord.ExecuteJoinSql(sql, no_broadcast));
  auto gathered_count = Take(coord.ExecuteJoinSql(count_sql, no_broadcast));
  PlannerOptions opt_bcast;
  opt_bcast.broadcast_budget_bytes = 64ULL << 20;
  auto res_bcast = Take(coord.ExecuteJoinSql(sql, opt_bcast));
  auto cnt_bcast = Take(coord.ExecuteJoinSql(count_sql, opt_bcast));

  ASSERT_EQ(gathered.exchanges.size(), 1U);
  EXPECT_EQ(gathered.exchanges[0].probe(), proto::GATHER);
  EXPECT_EQ(gathered.exchanges[0].build(), proto::GATHER);
  EXPECT_EQ(gathered.strategy, "shards-join-gather");
  EXPECT_EQ(RowsToSortedStrings(gathered.rows), RowsToSortedStrings(expected));
  EXPECT_EQ(RowsToSortedStrings(gathered_count.rows),
            RowsToSortedStrings(expected_cnt));
  EXPECT_EQ(res_bcast.strategy, "shards-join-broadcast");
  EXPECT_EQ(RowsToSortedStrings(res_bcast.rows), RowsToSortedStrings(expected));
  EXPECT_EQ(RowsToSortedStrings(cnt_bcast.rows),
            RowsToSortedStrings(expected_cnt));

  n0.Stop();
  n1.Stop();
}

TEST_F(FlockCppTest, ExchangeSpillErrorDoesNotPublishPartialInput) {
  auto src = CreateSampleDatabase(200, 10);
  FlockNodeServer node, peer;
  FlockCoordinator coord(
      {node.Start("127.0.0.1:0"), peer.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "spill_error").string(),
                             {"orders"}));
  auto& budget = ProcessMemoryBudget::Global();
  const auto prev = budget.AlwaysSpillEnabled();
  const ScopeExit restore([&] {
    budget.SetTestSpillIoFailCountdown(0);
    budget.SetTestAlwaysSpill(prev);
  });
  const auto before = QueryMemoryBudget::Global().Used();
  budget.SetTestAlwaysSpill(true);
  budget.SetTestSpillIoFailCountdown(1);
  const std::string sql = "SELECT id FROM orders";

  auto failed = coord.ExecuteSql(sql);
  budget.SetTestSpillIoFailCountdown(0);
  auto retry = coord.ExecuteSql(sql);

  EXPECT_EQ(failed.GetStatus().GetCode(), StatusCode::kIOError)
      << failed.GetStatus();
  ASSERT_TRUE(retry.HasValue()) << retry.GetStatus();
  EXPECT_EQ(retry.Value().rows.size(), 200U);
  EXPECT_EQ(QueryMemoryBudget::Global().Used(), before);
}

TEST_F(FlockCppTest, SpillReplayAcrossExchangeJoinAndReduce) {
  const auto src = CreateSampleDatabase(4200, 120);
  FlockNodeServer a, b;
  FlockCoordinator coord({a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "spill").string(),
                             {"orders", "customer", "region"}));
  auto db = Take(Database::Create(src));
  const std::string window =
      "SELECT id, COUNT(*) OVER () FROM orders ORDER BY id LIMIT 8";
  const std::string join =
      "SELECT orders.id, customer.seg FROM orders JOIN customer ON "
      "orders.cust_id=customer.c_id";
  const std::string transfer =
      "SELECT COUNT(*), SUM(orders.price), SUM(region.weight) FROM orders JOIN "
      "customer ON orders.cust_id=customer.c_id JOIN region ON "
      "customer.region_id=region.r_id";
  const auto expected_window = RunSingleNodeSql(*db, window);
  const auto expected_join = RunSingleNodeSql(*db, join);
  const auto expected_transfer = RunSingleNodeSql(*db, transfer);
  auto& budget = ProcessMemoryBudget::Global();
  const auto previous = budget.AlwaysSpillEnabled();
  ScopeExit restore([&] { budget.SetTestAlwaysSpill(previous); });
  budget.SetTestAlwaysSpill(true);
  PlannerOptions opt;
  opt.broadcast_budget_bytes = 0;

  auto gathered = Take(coord.ExecuteSql(window));
  auto shuffled = Take(coord.ExecuteJoinSql(join, opt));
  auto broadcast = Take(coord.ExecuteJoinSql(join));
  auto reduced = Take(coord.ExecuteTransferSql(transfer));

  EXPECT_EQ(gathered.rows, expected_window);
  EXPECT_EQ(RowsToSortedStrings(shuffled.rows),
            RowsToSortedStrings(expected_join));
  EXPECT_EQ(RowsToSortedStrings(broadcast.rows),
            RowsToSortedStrings(expected_join));
  EXPECT_EQ(reduced.rows, expected_transfer);
  for (auto* result : {&gathered, &shuffled, &broadcast, &reduced}) {
    ASSERT_EQ(result->worker_stats.size(), 2U);
    EXPECT_GT(result->worker_stats[0].spill_bytes(), 0U) << result->strategy;
  }
}

TEST_F(FlockCppTest, SpilledTopKPreservesNullGroupAndBoundsCandidates) {
  const auto src = CreateSampleDatabase(2300, 100);
  {
    auto db = Take(Database::Create(src));
    auto ctx = db->BeginContext();
    auto orders = Take(db->GetTable(ctx, "orders"));
    for (int i = 0; i < 600; ++i)
      Take(orders.Insert(
          ctx.txn_, Row({Value(2300 + i), Value(), Value(i), Value("N")})));
    Check(ctx.PreCommit());
    Check(db->WriteCheckpoint(false).GetStatus());
  }
  FlockNodeServer a, b;
  FlockCoordinator coord({a.Start("127.0.0.1:0"), b.Start("127.0.0.1:0")});
  Check(coord.PrepareCluster(src, (temp_dir_ / "topk").string(), {"orders"}));
  auto db = Take(Database::Create(src));
  const std::string sql =
      "SELECT cust_id, COUNT(*) FROM orders GROUP BY cust_id ORDER BY 2 DESC "
      "LIMIT 1";
  const auto expected = RunSingleNodeSql(*db, sql);
  auto& budget = ProcessMemoryBudget::Global();
  const auto prev = budget.AlwaysSpillEnabled();
  const ScopeExit restore([&] { budget.SetTestAlwaysSpill(prev); });
  budget.SetTestAlwaysSpill(true);
  PlannerOptions threshold, shuffle;
  threshold.count_threshold = true;
  shuffle.group_shuffle = true;

  auto exact = Take(coord.ExecuteSql(sql, threshold));
  auto grouped = Take(coord.ExecuteSql(sql, shuffle));
  auto fallback = Take(coord.ExecuteSql(
      "SELECT id, COUNT(*) FROM orders GROUP BY id ORDER BY 2 DESC LIMIT 1",
      threshold));
  auto count = Take(coord.ExecuteSql("SELECT COUNT(status) FROM orders"));

  ASSERT_EQ(expected.size(), 1U);
  EXPECT_TRUE(expected[0][0].IsNull());
  EXPECT_TRUE(oracle::SameRows(expected, exact.rows, true));
  EXPECT_TRUE(oracle::SameRows(expected, grouped.rows, true));
  EXPECT_EQ(fallback.strategy, "count-threshold-gather-fallback");
  ASSERT_EQ(fallback.rows.size(), 1U);
  EXPECT_EQ(fallback.rows[0][1].AsInt64(), 1);
  EXPECT_EQ(count.rows, std::vector<Row>{Row({Value(2900)})});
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
