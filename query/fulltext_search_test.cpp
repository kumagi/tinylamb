/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// CREATE SEARCH INDEX + SEARCH_SUBSTRING (docs/FulltextSearch.md). Every
// query runs against an indexed table and an identical table without the
// index; the unindexed full scan is the ground truth.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    throw std::runtime_error(sql + ": " + prepared.GetStatus().GetMessage());
  }
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
    row = Row();
  }
  const Status st = prepared.Value()->GetStatus();
  if (st != Status::kSuccess) {
    throw std::runtime_error(sql + ": " + st.GetMessage());
  }
  return rows;
}

std::string Quote(const std::string& text) {
  std::string quoted = "'";
  for (const char c : text) {
    if (c == '\'' || c == '\\') {
      quoted.push_back('\\');
    }
    quoted.push_back(c);
  }
  quoted.push_back('\'');
  return quoted;
}

}  // namespace

class FulltextSearchTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    name_ = "fulltext-" + RandomString();
    database_ = Database::Create(name_).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    for (const char* table : {"docs", "plain"}) {
      Sql(std::string("CREATE TABLE ") + table +
          " (id INT64 PRIMARY KEY, body STRING(MAX));");
    }
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }

  std::vector<Row> Sql(const std::string& sql) {
    return RunSql(engine_.get(), context_.get(), sql);
  }
  void Commit() {
    ASSERT_EQ(context_->PreCommit(), Status::kSuccess);
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  }
  // Applies a DML statement written against `$t` to both tables.
  void Both(const std::string& dml) {
    for (const char* table : {"docs", "plain"}) {
      std::string sql = dml;
      sql.replace(sql.find("$t"), 2, table);
      Sql(sql);
    }
  }
  void Index() { Sql("CREATE SEARCH INDEX docs_body ON docs(body);"); }
  void Rollback() {
    ASSERT_EQ(context_->Abort(), Status::kSuccess);
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  }
  // Drops the open transaction, crashes without a final checkpoint and
  // reopens from the WAL.
  void CrashAndReopen() {
    engine_.reset();
    context_.reset();
    database_->EmulateCrash();
    database_.reset();
    database_ = Database::Create(name_).MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
  }

  std::vector<int64_t> Ids(const std::string& table, const std::string& query) {
    std::vector<int64_t> ids;
    std::string sql = "SELECT id FROM ";
    sql.append(table)
        .append(" WHERE SEARCH_SUBSTRING(body, ")
        .append(query)
        .append(")");
    for (const Row& row : Sql(sql)) {
      ids.push_back(row[0].value.int_value);
    }
    std::ranges::sort(ids);
    return ids;
  }
  // Ids from the indexed table, asserted equal to the unindexed full scan.
  std::vector<int64_t> Search(const std::string& query) {
    std::vector<int64_t> indexed = Ids("docs", query);
    EXPECT_EQ(indexed, Ids("plain", query)) << "query=" << query;
    return indexed;
  }
  std::string ExplainAnalyze(const std::string& query) {
    std::string out;
    for (const Row& row : Sql("EXPLAIN ANALYZE SELECT id FROM docs WHERE "
                              "SEARCH_SUBSTRING(body, " +
                              query + ")")) {
      for (const Value& value : row.values_) {
        if (value.type == ValueType::kVarChar) {
          out += value.value.varchar_value;
          out += "\n";
        }
      }
    }
    return out;
  }

  std::string name_;
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

using IdList = std::vector<int64_t>;

TEST_F(FulltextSearchTest, ScalarSemantics) {
  EXPECT_EQ(Sql("SELECT SEARCH_SUBSTRING('Timeout while writing to disk', "
                "'disk timeout')")[0][0],
            Value(true));
  EXPECT_EQ(Sql("SELECT SEARCH_SUBSTRING('diskette', 'disk timeout')")[0][0],
            Value(false));
  EXPECT_EQ(Sql("SELECT SEARCH_SUBSTRING('abc', '   ')")[0][0], Value(false));
  EXPECT_TRUE(Sql("SELECT SEARCH_SUBSTRING(NULL, 'a')")[0][0].IsNull());
  EXPECT_TRUE(Sql("SELECT SEARCH_SUBSTRING('a', NULL)")[0][0].IsNull());
  EXPECT_THROW(Sql("SELECT SEARCH_SUBSTRING(1, 'a')"), std::runtime_error);
}

TEST_F(FulltextSearchTest, IndexMatchesFullScan) {
  Both(
      "INSERT INTO $t VALUES (1, '全文検索のテスト'), (2, '人人'), "
      "(3, '人人人'), (4, 'Timeout while writing to disk'), "
      "(5, 'diskette timeout'), (6, NULL), (7, '猫'), (8, '犬と猫'), "
      "(9, '全文　検索'), (10, '');");
  Index();
  Commit();

  EXPECT_EQ(Search("'全文検索'"), (IdList{1}));
  EXPECT_EQ(Search("'人人人'"), (IdList{3}));
  EXPECT_EQ(Search("'人人'"), (IdList{2, 3}));
  EXPECT_EQ(Search("'猫'"), (IdList{7, 8}));
  EXPECT_EQ(Search("'disk TIMEOUT'"), (IdList{4, 5}));
  EXPECT_EQ(Search("'全文　検索'"), (IdList{1, 9}));
  EXPECT_EQ(Search("'全文検'"), (IdList{1}));
  EXPECT_EQ(Search("'文'"), (IdList{1, 9}));
  EXPECT_EQ(Search("'索'"), (IdList{1, 9}));
  EXPECT_EQ(Search("''"), (IdList{}));
  EXPECT_EQ(Search("'存在しない'"), (IdList{}));
  // With a second conjunct the index path keeps the generic filter.
  for (const char* where :
       {"SEARCH_SUBSTRING(body, '人人') AND id > 2",
        "id < 8 AND SEARCH_SUBSTRING(body, '猫')",
        "SEARCH_SUBSTRING(body, '全文') AND SEARCH_SUBSTRING(body, '検索')"}) {
    std::vector<std::vector<int64_t>> answers;
    for (const char* table : {"docs", "plain"}) {
      std::vector<int64_t> ids;
      for (const Row& row :
           Sql(std::string("SELECT id FROM ") + table + " WHERE " + where)) {
        ids.push_back(row[0].value.int_value);
      }
      std::ranges::sort(ids);
      answers.push_back(std::move(ids));
    }
    EXPECT_EQ(answers[0], answers[1]) << where;
  }
}

TEST_F(FulltextSearchTest, ExplainAnalyzeShowsTheIndexPath) {
  Both("INSERT INTO $t VALUES (1, '全文検索'), (2, 'その他');");
  Index();
  Commit();

  const std::string plan = ExplainAnalyze("'全文'");

  EXPECT_NE(plan.find("search_index_scans=1"), std::string::npos) << plan;
}

TEST_F(FulltextSearchTest, LikeUsesTheSearchIndexAndKeepsItsSemantics) {
  Both(
      "INSERT INTO $t VALUES (1, '全文検索のテスト'), (2, 'Timeout while "
      "writing to disk'), (3, 'diskette TIMEOUT'), (4, '100% 完了'), "
      "(5, '猫_犬'), (6, NULL), (7, '全文　検索'), (8, 'a\\b');");
  Index();
  Commit();

  for (const std::string pattern :
       {"%全文%", "全文%", "%検索", "%テスト", "%Timeout%", "%TIMEOUT%",
        "%disk%TIMEOUT%", "D_sk%", "%100\\%%", "%猫\\_犬%", "%猫_犬%",
        "%全文　検索%", "%", "_", "%a\\\\b%", "%存在しない%", ""}) {
    std::vector<std::vector<int64_t>> answers;
    for (const char* table : {"docs", "plain"}) {
      std::vector<int64_t> ids;
      for (const Row& row : Sql(std::string("SELECT id FROM ") + table +
                                " WHERE body LIKE " + Quote(pattern))) {
        ids.push_back(row[0].value.int_value);
      }
      std::ranges::sort(ids);
      answers.push_back(std::move(ids));
    }
    EXPECT_EQ(answers[0], answers[1]) << pattern;
  }
  std::string plan;
  for (const Row& row :
       Sql("EXPLAIN ANALYZE SELECT id FROM docs WHERE body LIKE '%全文%'")) {
    for (const Value& value : row.values_) {
      if (value.type == ValueType::kVarChar) {
        plan += value.value.varchar_value;
      }
    }
  }
  EXPECT_NE(plan.find("search_index_scans=1"), std::string::npos) << plan;
}

TEST_F(FulltextSearchTest, LikeShapesAgreeWithThePlainTable) {
  Both(
      "INSERT INTO $t VALUES (1, '全文検索のテスト'), (2, '全文'), "
      "(3, 'テスト全文'), (4, 'その他'), (5, NULL);");
  Index();
  Commit();

  for (const std::string query :
       {"SELECT COUNT(*) FROM $t WHERE body LIKE '%全文%'",
        "SELECT id FROM $t WHERE $t.body LIKE '%全文%' ORDER BY id DESC",
        "SELECT id FROM $t WHERE body LIKE '%全文%' AND id > 1 ORDER BY id",
        "SELECT id FROM $t WHERE body LIKE '%全文%' OR id = 4 ORDER BY id",
        "SELECT id FROM $t WHERE body NOT LIKE '%全文%' ORDER BY id",
        "SELECT id FROM $t WHERE body LIKE '%全文%' AND "
        "SEARCH_SUBSTRING(body, 'テスト') ORDER BY id",
        "SELECT a.id FROM $t a, $t b WHERE a.id = b.id AND b.body LIKE "
        "'%テスト%' ORDER BY a.id",
        "SELECT body, COUNT(*) FROM $t WHERE body LIKE '%全文%' GROUP BY "
        "body ORDER BY body"}) {
    std::vector<std::string> answers;
    for (const char* table : {"docs", "plain"}) {
      std::string text;
      std::string sql = query;
      for (size_t pos = 0; (pos = sql.find("$t")) != std::string::npos;) {
        sql.replace(pos, 2, table);
      }
      for (const Row& row : Sql(sql)) {
        for (const Value& value : row.values_) {
          text += value.AsString() + ",";
        }
        text += ";";
      }
      answers.push_back(std::move(text));
    }
    EXPECT_EQ(answers[0], answers[1]) << query;
  }
}

TEST_F(FulltextSearchTest, LikeErrorsMatchThePlainTable) {
  Both("INSERT INTO $t VALUES (1, '全文検索');");
  Index();
  Commit();
  // A trailing escape is an error on the scan; the index path must not
  // turn it into an empty result.
  for (const char* table : {"docs", "plain"}) {
    EXPECT_THROW(Sql(std::string("SELECT id FROM ") + table +
                     " WHERE body LIKE '%存在しない\\\\'"),
                 std::runtime_error)
        << table;
  }
}

namespace {

// Ids in the order the statement returns them (heap order, no ORDER BY).
std::vector<int64_t> UnsortedIds(const std::vector<Row>& rows) {
  std::vector<int64_t> ids;
  ids.reserve(rows.size());
  for (const Row& row : rows) {
    ids.push_back(row[0].value.int_value);
  }
  return ids;
}

std::string GrowthInsert(const std::string& table, int first, int count) {
  std::string sql = "INSERT INTO " + table + " VALUES ";
  for (int i = 0; i < count; ++i) {
    sql += (i == 0 ? "(" : ", (") + std::to_string(first + i) + ", '" +
           (i % 3 == 0 ? "全文検索 " : "その他 ") + std::string(400, 'x') +
           "')";
  }
  return sql + ";";
}

}  // namespace

// The cached page ordinals (Table::ChainOrdinals) must follow pages added by
// growth and dropped again by a rollback, and keep heap order.
TEST_F(FulltextSearchTest, CachedChainFollowsGrowthAndRollback) {
  Both("INSERT INTO $t VALUES (1, '全文検索');");
  Index();
  Commit();
  const std::string q = " WHERE SEARCH_SUBSTRING(body, '全文')";
  const auto same_order = [&] {
    EXPECT_EQ(UnsortedIds(Sql("SELECT id FROM docs" + q)),
              UnsortedIds(Sql("SELECT id FROM plain" + q)));
  };
  same_order();  // builds the cache
  for (const char* table : {"docs", "plain"}) {
    Sql(GrowthInsert(table, 100, 300));
  }
  same_order();  // own uncommitted growth
  Commit();
  same_order();
  for (const char* table : {"docs", "plain"}) {
    Sql(GrowthInsert(table, 1000, 300));
  }
  same_order();
  Rollback();  // the grown pages are destroyed
  same_order();
  EXPECT_EQ(Search("'全文'").size(), 101U);
}

// Another transaction's uncommitted growth is invisible and must neither
// fail nor block the search.
TEST_F(FulltextSearchTest, OthersUncommittedGrowthIsInvisible) {
  Both("INSERT INTO $t VALUES (1, '全文検索');");
  Index();
  Commit();
  EXPECT_EQ(Search("'全文'"), std::vector<int64_t>{1});  // builds the cache
  TransactionContext other = database_->BeginContext();
  for (const char* table : {"docs", "plain"}) {
    RunSql(engine_.get(), &other, GrowthInsert(table, 100, 300));
  }
  EXPECT_EQ(Search("'全文'"), std::vector<int64_t>{1});
  ASSERT_EQ(other.PreCommit(), Status::kSuccess);
  Commit();
  EXPECT_EQ(Search("'全文'").size(), 101U);
}

// Full-text search is defined on STRING only (docs/FulltextSearch.md): a
// BYTES column cannot carry a search index, and a BYTES operand is an error
// with or without the index, never a quiet index path or empty result.
TEST_F(FulltextSearchTest, BytesIsNotSearchable) {
  Sql("CREATE TABLE blobs (id INT64 PRIMARY KEY, data BYTES(MAX));");
  Commit();
  EXPECT_THROW(Sql("CREATE SEARCH INDEX blobs_data ON blobs(data);"),
               std::runtime_error);
  Rollback();
  Both("INSERT INTO $t VALUES (1, '全文検索');");
  Index();
  Commit();
  for (const char* table : {"docs", "plain"}) {
    for (const std::string where :
         {"SEARCH_SUBSTRING(body, b'abc')",
          "SEARCH_SUBSTRING(CAST(body AS BYTES), '全文')",
          "body LIKE b'%abc%'"}) {
      EXPECT_THROW(
          Sql(std::string("SELECT id FROM ") + table + " WHERE " + where),
          std::runtime_error)
          << table << ": " << where;
      Rollback();
    }
  }
  EXPECT_EQ(Search("'全文'"), std::vector<int64_t>{1});
}

TEST_F(FulltextSearchTest, IndexIsMaintainedByDml) {
  Index();
  Both("INSERT INTO $t VALUES (1, 'alpha beta'), (2, '日本語の文章');");
  Commit();

  Both("UPDATE $t SET body = '新しい文章' WHERE id = 1;");
  Both("DELETE FROM $t WHERE id = 2;");
  Both("INSERT INTO $t VALUES (3, '日本語');");
  Both("UPDATE $t SET body = CONCAT(REPEAT('長', 3000), '末尾') WHERE id = 3;");
  Commit();

  EXPECT_EQ(Search("'alpha'"), (IdList{}));
  EXPECT_EQ(Search("'新しい'"), (IdList{1}));
  EXPECT_EQ(Search("'文章'"), (IdList{1}));
  EXPECT_EQ(Search("'日本語'"), (IdList{}));
  EXPECT_EQ(Search("'末尾'"), (IdList{3}));
  EXPECT_EQ(Search("'長長'"), (IdList{3}));
}

TEST_F(FulltextSearchTest, UncommittedRowsAreVisibleToTheirOwnTransaction) {
  Index();
  Commit();

  Both("INSERT INTO $t VALUES (1, '未確定の行');");

  EXPECT_EQ(Search("'未確定'"), (IdList{1}));
}

TEST_F(FulltextSearchTest, OlderSnapshotStillFindsTheOldText) {
  Index();
  Both("INSERT INTO $t VALUES (1, '古い本文');");
  Commit();
  TransactionContext reader = database_->BeginContext();

  Both("UPDATE $t SET body = '新しい本文' WHERE id = 1;");
  Commit();

  const auto old_rows =
      RunSql(engine_.get(), &reader,
             "SELECT id FROM docs WHERE SEARCH_SUBSTRING(body, '古い')");
  ASSERT_EQ(old_rows.size(), 1U);
  EXPECT_EQ(old_rows[0][0], Value(int64_t{1}));
  EXPECT_TRUE(RunSql(engine_.get(), &reader,
                     "SELECT id FROM docs WHERE SEARCH_SUBSTRING(body, '新し')")
                  .empty());
  EXPECT_EQ(reader.PreCommit(), Status::kSuccess);
  EXPECT_EQ(Search("'新し'"), (IdList{1}));
}

TEST_F(FulltextSearchTest, ReusedSlotKeepsOldPostingsHarmless) {
  Index();
  Both("INSERT INTO $t VALUES (1, '甲乙');");
  Commit();
  TransactionContext reader = database_->BeginContext();
  Both("DELETE FROM $t WHERE id = 1;");
  Commit();

  Both("INSERT INTO $t VALUES (2, '丙丁');");
  Commit();

  EXPECT_EQ(Search("'甲乙'"), (IdList{}));
  EXPECT_EQ(Search("'丙丁'"), (IdList{2}));
  EXPECT_EQ(Search("'甲'"), (IdList{}));
  const auto old_rows =
      RunSql(engine_.get(), &reader,
             "SELECT id FROM docs WHERE SEARCH_SUBSTRING(body, '甲乙')");
  ASSERT_EQ(old_rows.size(), 1U);
  EXPECT_EQ(old_rows[0][0], Value(int64_t{1}));
  EXPECT_EQ(reader.PreCommit(), Status::kSuccess);
}

TEST_F(FulltextSearchTest, IndexBuiltOverExistingRowsAndCatalogReload) {
  Both("INSERT INTO $t VALUES (1, 'ログの検索'), (2, 'search logs');");
  Commit();

  Index();
  Commit();

  EXPECT_EQ(Search("'検索'"), (IdList{1}));
  EXPECT_EQ(Search("'LOG'"), (IdList{2}));
  StatusOr<Table> table = database_->GetTable(*context_, "docs");
  ASSERT_TRUE(table.HasValue());
  EXPECT_EQ(table.Value().SearchIndexCount(), 1U);
  EXPECT_EQ(table.Value().IndexCount(), 1U);  // PRIMARY KEY only
}

TEST_F(FulltextSearchTest, DdlErrors) {
  Index();

  EXPECT_THROW(Sql("CREATE SEARCH INDEX docs_body ON docs(body);"),
               std::runtime_error);
  EXPECT_NO_THROW(
      Sql("CREATE SEARCH INDEX IF NOT EXISTS docs_body ON docs(body);"));
  EXPECT_THROW(Sql("CREATE SEARCH INDEX docs_id ON docs(id);"),
               std::runtime_error);
  EXPECT_THROW(Sql("CREATE SEARCH INDEX docs_two ON docs(id, body);"),
               std::runtime_error);
}

TEST_F(FulltextSearchTest, RollbackRemovesUncommittedPostings) {
  Index();
  Commit();
  Both("INSERT INTO $t VALUES (1, '取り消す行'), (2, '取り消す');");

  Rollback();

  EXPECT_EQ(Search("'取り消'"), (IdList{}));
  Both("INSERT INTO $t VALUES (3, '取り消す行');");
  Commit();
  EXPECT_EQ(Search("'取り消'"), (IdList{3}));
  EXPECT_EQ(Search("'行'"), (IdList{3}));
}

TEST_F(FulltextSearchTest, FailedStatementKeepsIndexAndTableConsistent) {
  Index();
  Both("INSERT INTO $t VALUES (1, '既存');");
  Commit();

  for (const char* table : {"docs", "plain"}) {
    EXPECT_THROW(Sql(std::string("INSERT INTO ") + table +
                     " VALUES (2, '甲乙丙'), (1, '重複キー');"),
                 std::runtime_error);
    EXPECT_EQ(Ids(table, "'重複'"), (IdList{}));
    EXPECT_TRUE(context_->txn_.IsFailed());
    EXPECT_NE(context_->PreCommit(), Status::kSuccess);
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
  }

  EXPECT_EQ(Search("'甲乙'"), (IdList{}));
  EXPECT_EQ(Search("'重複'"), (IdList{}));
  EXPECT_EQ(Search("'既存'"), (IdList{1}));
}

TEST_F(FulltextSearchTest, CommittedPostingsSurviveCrashReplay) {
  Index();
  Both("INSERT INTO $t VALUES (1, '検査前の行');");
  Commit();
  ASSERT_TRUE(database_->WriteCheckpoint(false).HasValue());
  Both("INSERT INTO $t VALUES (2, '検査後の行');");
  Both("UPDATE $t SET body = '書き換えた行' WHERE id = 1;");
  Commit();
  Both("INSERT INTO $t VALUES (3, '未確定の行');");

  CrashAndReopen();

  EXPECT_EQ(Search("'行'"), (IdList{1, 2}));
  EXPECT_EQ(Search("'検査後'"), (IdList{2}));
  EXPECT_EQ(Search("'書き換え'"), (IdList{1}));
  EXPECT_EQ(Search("'検査前'"), (IdList{}));
  EXPECT_EQ(Search("'未確定'"), (IdList{}));
}

TEST_F(FulltextSearchTest, WalRereadTransactionsSeeAndUndoTheirPostings) {
  Index();
  Commit();
  database_->SetWalRereadThresholdBytesForTest(1);
  Rollback();  // the next transaction starts in WAL re-read mode

  Both("INSERT INTO $t VALUES (1, '再読の行'), (2, '別の行');");
  EXPECT_EQ(Search("'再読'"), (IdList{1}));
  Rollback();
  EXPECT_EQ(Search("'行'"), (IdList{}));
  Both("INSERT INTO $t VALUES (3, '再読の行');");
  Both("UPDATE $t SET body = '更新した行' WHERE id = 3;");
  EXPECT_EQ(Search("'更新'"), (IdList{3}));
  Commit();

  EXPECT_EQ(Search("'行'"), (IdList{3}));
  EXPECT_EQ(Search("'再読'"), (IdList{}));
  CrashAndReopen();
  EXPECT_EQ(Search("'更新'"), (IdList{3}));
}

TEST_F(FulltextSearchTest, LongBodySpansSeveralBatchRecords) {
  Index();
  const auto kanji = [](int offset) {
    const auto code = static_cast<uint32_t>(0x4E00 + offset);
    std::string utf8;
    utf8 += static_cast<char>(0xE0 | (code >> 12));
    utf8 += static_cast<char>(0x80 | ((code >> 6) & 0x3F));
    utf8 += static_cast<char>(0x80 | (code & 0x3F));
    return utf8;
  };
  // de Bruijn sequence B(65, 2): every ordered pair of 65 characters is
  // adjacent exactly once, i.e. 4225 distinct grams in a ~12 KiB body --
  // more than one kLsmPutBatch record (4096 keys) holds.
  constexpr int kAlphabet = 65;
  std::vector<int> sequence;
  std::vector<int> a((2 * kAlphabet) + 1, 0);
  const auto db = [&](const auto& self, int t, int p) -> void {
    if (t > 2) {
      if (2 % p == 0) {
        for (int i = 1; i <= p; ++i) {
          sequence.push_back(a[i]);
        }
      }
      return;
    }
    a[t] = a[t - p];
    self(self, t + 1, p);
    for (int j = a[t - p] + 1; j < kAlphabet; ++j) {
      a[t] = j;
      self(self, t + 1, t);
    }
  };
  db(db, 1, 1);
  sequence.push_back(sequence.front());  // close the cycle
  std::string body;
  for (const int c : sequence) {
    body += kanji(c);
  }
  Both("INSERT INTO $t VALUES (1, " + Quote(body) + ");");
  Both("INSERT INTO $t VALUES (2, " + Quote(kanji(3) + kanji(5)) + ");");
  Commit();

  CrashAndReopen();

  EXPECT_EQ(Search(Quote(kanji(64) + kanji(63))), (IdList{1}));
  EXPECT_EQ(Search(Quote(kanji(0) + kanji(0) + " " + kanji(64))), (IdList{1}));
  EXPECT_EQ(Search(Quote(kanji(3) + kanji(5))), (IdList{1, 2}));
  EXPECT_EQ(Search(Quote(kanji(70))), (IdList{}));
}

TEST_F(FulltextSearchTest, RandomizedDmlMatchesFullScan) {
  Index();
  Commit();
  auto rng = SeededTestRng<std::mt19937>(1206);
  const std::vector<std::string> alphabet{"人", "猫", "全", "文", "a",
                                          "B",  " ",  "　", "b"};
  const auto random_text = [&](size_t max_length) {
    std::string text;
    const size_t length = rng() % (max_length + 1);
    for (size_t i = 0; i < length; ++i) {
      text += alphabet[rng() % alphabet.size()];
    }
    return text;
  };
  int64_t next_id = 0;
  for (int step = 0; step < 120; ++step) {
    switch (rng() % 4) {
      case 0:
      case 1:
        Both("INSERT INTO $t VALUES (" + std::to_string(next_id++) + ", " +
             Quote(random_text(8)) + ");");
        break;
      case 2:
        Both("UPDATE $t SET body = " + Quote(random_text(8)) +
             " WHERE id = " + std::to_string(rng() % (next_id + 1)) + ";");
        break;
      default:
        Both("DELETE FROM $t WHERE id = " +
             std::to_string(rng() % (next_id + 1)) + ";");
        break;
    }
    if (rng() % 5 == 0) {
      Commit();
    }
    Search(Quote(random_text(3)));
  }
}

}  // namespace tinylamb
