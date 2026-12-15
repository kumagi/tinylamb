/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "benchmark/tpcc_workload.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/platform/random.hpp"
#include "common/status_or.hpp"
#ifndef TINYLAMB_TPCC_EXTERNAL_ONLY
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "index/index_schema.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#endif
#include "common/value_type.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

// The trace flag is fixed for the lifetime of a benchmark process. Reading the
// environment once keeps it out of the timed SQL path.
bool SqlTraceEnabled() {
  static const bool enabled =
      ::tinylamb::platform::GetEnv("TPCC_SQL_TRACE") != nullptr;
  return enabled;
}

#ifndef TINYLAMB_TPCC_EXTERNAL_ONLY
constexpr std::array<std::string_view, 9> kTpccTables = {
    "warehouse", "district", "customer",  "history",   "item",
    "stock",     "orders",   "new_order", "order_line"};
#endif

std::string Number(double value) {
  std::ostringstream out;
  out << std::fixed << std::setprecision(2) << value;
  return out.str();
}

int64_t IntValue(const Value& value) {
  return value.type == ValueType::kInt64 ? value.value.int_value : 0;
}

double DoubleValue(const Value& value) {
  if (value.type == ValueType::kDouble) {
    return value.value.double_value;
  }
  if (value.type == ValueType::kInt64) {
    return static_cast<double>(value.value.int_value);
  }
  return 0;
}

std::string StringValue(const Value& value) {
  if (value.type == ValueType::kVarChar) {
    return std::string(value.value.varchar_value);
  }
  return {};
}

#ifndef TINYLAMB_TPCC_EXTERNAL_ONLY
Status ExecuteSql(Database& database, TransactionContext& context,
                  std::string_view sql, std::string* error) {
  SqlEngine engine(database);
  StatusOr<QueryResult> result = engine.Execute(context, sql);
  if (!result.HasValue()) {
    if (error != nullptr) {
      *error = engine.LastError().empty()
                   ? std::string(ToString(result.GetStatus()))
                   : engine.LastError();
    }
    return result.GetStatus();
  }
  result.Value().Drain();
  const Status stream_status = result.Value().GetStatus();
  if (stream_status != Status::kSuccess && error != nullptr && error->empty()) {
    *error = "stream: " + std::string(ToString(stream_status));
  }
  return stream_status;
}

Status CreateIndex(Database& database, TransactionContext& context,
                   std::string_view table, std::string_view name,
                   std::vector<slot_t> keys,
                   IndexMode mode = IndexMode::kUnique) {
  return database.CreateIndex(context, table,
                              IndexSchema(name, std::move(keys), {}, mode));
}

#endif

constexpr std::array<std::string_view, 10> kLastNameSyllables = {
    "BAR", "OUGHT", "ABLE",  "PRI",   "PRES",
    "ESE", "ANTI",  "CALLY", "ATION", "EING"};

int ComputeNURand(int x, int y, int c, int rand_a, int rand_xy) {
  // TPC-C callers keep x <= y (fixed ranges or populated scale factors);
  // x == y is reachable for a one-customer district, giving a range of 1.
  // The analyzer's "empty range" path already trips UB in Random(x, y) first.
  const int range = y - x + 1;
  const int numerator = (rand_a | rand_xy) + c;
  // Callers guarantee x <= y (see comment above), so range >= 1 and the
  // modulo is safe.
  // NOLINTNEXTLINE(clang-analyzer-core.DivideZero)
  return (numerator % range) + x;
}

std::string SqlLiteral(std::string_view text) {
  std::string out;
  out.reserve(text.size() + 2);
  out.push_back('\'');
  for (char ch : text) {
    if (ch == '\'') {
      out.push_back('\'');
    }
    out.push_back(ch);
  }
  out.push_back('\'');
  return out;
}

}  // namespace

TpccNurand TpccNurand::FromSeed(uint64_t seed) {
  std::mt19937_64 rng(seed);
  auto pick = [&](int lower, int upper) {
    return platform::UniformInt<int>(rng, lower, upper);
  };
  TpccNurand nurand;
  nurand.c_id = pick(0, 1023);
  nurand.c_ol_i_id = pick(0, 8191);
  nurand.c_last_load = pick(0, 255);
  std::vector<int> deltas;
  deltas.reserve(53);
  for (int delta = 65; delta <= 119; ++delta) {
    if (delta == 96 || delta == 112) {
      continue;
    }
    deltas.push_back(delta);
  }
  for (;;) {
    const int delta = deltas[static_cast<size_t>(
        pick(0, static_cast<int>(deltas.size()) - 1))];
    const int sign = pick(0, 1) == 0 ? -1 : 1;
    const int run = nurand.c_last_load + (sign * delta);
    if (run >= 0 && run <= 255) {
      nurand.c_last_run = run;
      nurand.valid = true;
      return nurand;
    }
  }
}

TpccScale TpccScale::Official(int scale_factor) {
  TpccScale scale;
  scale.warehouses = std::max(1, scale_factor);
  scale.districts_per_warehouse = 10;
  scale.customers_per_district = 3000;
  scale.items = 100000;
  scale.initial_orders_per_district = 3000;
  scale.new_orders_per_district = 900;
  scale.min_order_lines = 5;
  scale.max_order_lines = 15;
  return scale;
}

TpccScale TpccScale::ForTest() {
  TpccScale scale;
  scale.warehouses = 1;
  scale.districts_per_warehouse = 1;
  scale.customers_per_district = 10;
  scale.items = 20;
  scale.initial_orders_per_district = 10;
  scale.new_orders_per_district = 3;
  scale.min_order_lines = 3;
  scale.max_order_lines = 3;
  return scale;
}

std::string TpccLastName(int n) {
  n = std::clamp(n, 0, 999);
  std::string name;
  name += kLastNameSyllables[static_cast<size_t>(n / 100)];
  name += kLastNameSyllables[static_cast<size_t>((n / 10) % 10)];
  name += kLastNameSyllables[static_cast<size_t>(n % 10)];
  return name;
}

std::string_view ToString(TpccTransactionType type) {
  switch (type) {
    case TpccTransactionType::kNewOrder:
      return "new_order";
    case TpccTransactionType::kPayment:
      return "payment";
    case TpccTransactionType::kOrderStatus:
      return "order_status";
    case TpccTransactionType::kDelivery:
      return "delivery";
    case TpccTransactionType::kStockLevel:
      return "stock_level";
    case TpccTransactionType::kCount:
      break;
  }
  return "unknown";
}

#ifndef TINYLAMB_TPCC_EXTERNAL_ONLY
TpccWorkload::TpccWorkload(Database& database, TpccScale scale, uint64_t seed,
                           int terminal_id, TpccNurand nurand)
    : database_(&database),
      sql_engine_(std::make_unique<SqlEngine>(database)),
      scale_(scale),
      random_(seed),
      nurand_(nurand.valid ? nurand : TpccNurand::FromSeed(seed)) {
  InitializeTerminal(terminal_id);
}

#endif

TpccWorkload::TpccWorkload(TpccSqlSession& session, TpccScale scale,
                           uint64_t seed, int terminal_id, TpccNurand nurand)
    : external_session_(&session),
      scale_(scale),
      random_(seed),
      nurand_(nurand.valid ? nurand : TpccNurand::FromSeed(seed)) {
  InitializeTerminal(terminal_id);
}

void TpccWorkload::InitializeTerminal(int terminal_id) {
  if (terminal_id >= 0) {
    const int terminals = std::max(1, scale_.Terminals());
    const int id = terminal_id % terminals;
    home_warehouse_ = (id / scale_.districts_per_warehouse) + 1;
    home_district_ = (id % scale_.districts_per_warehouse) + 1;
  } else {
    home_warehouse_ = Random(1, scale_.warehouses);
    home_district_ = Random(1, scale_.districts_per_warehouse);
  }
}

#ifdef TINYLAMB_TPCC_EXTERNAL_ONLY
class TpccWorkload::Transaction {
 public:
  Transaction(Database* /*unused*/, TpccSqlSession* session, bool read_only)
      : session_(session), begin_status_(session->Begin(read_only)) {}
  ~Transaction() { Abort(); }
  Transaction(const Transaction&) = delete;
  Transaction& operator=(const Transaction&) = delete;
  Transaction(Transaction&&) = delete;
  Transaction& operator=(Transaction&&) = delete;
  Status PreCommit() {
    if (!active_) {
      return Status::kInvalidArgument;
    }
    if (begin_status_ != Status::kSuccess) {
      return begin_status_;
    }
    const auto status = session_->Commit();
    if (status == Status::kSuccess) {
      active_ = false;
    }
    return status;
  }
  void Abort() {
    if (active_) {
      session_->Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                          // rollback preserves the primary error.
    }
    active_ = false;
  }
  [[nodiscard]] Status BeginStatus() const { return begin_status_; }
  [[nodiscard]] bool IsFinished() const { return !active_; }

 private:
  TpccSqlSession* session_;
  Status begin_status_;
  bool active_{true};
};

#else
class TpccWorkload::Transaction {
 public:
  Transaction(Database* database, TpccSqlSession* session, bool read_only)
      : session_(session) {
    if (session_ != nullptr) {
      begin_status_ = session_->Begin(read_only);
    } else {
      native_.emplace(read_only ? database->BeginReadOnlyContext()
                                : database->BeginContext());
    }
  }
  ~Transaction() { Abort(); }
  Transaction(const Transaction&) = delete;
  Transaction& operator=(const Transaction&) = delete;
  Transaction(Transaction&&) = delete;
  Transaction& operator=(Transaction&&) = delete;

  Status PreCommit() {
    if (!active_) {
      return Status::kInvalidArgument;
    }
    if (begin_status_ != Status::kSuccess) {
      return begin_status_;
    }
    const Status status =
        (session_ != nullptr)
            ? session_->Commit()
            : (native_.has_value() ? native_->PreCommit()
                                   : Status::kInvalidArgument);
    if (status == Status::kSuccess) {
      active_ = false;
    }
    return status;
  }
  void Abort() {
    if (!active_) {
      return;
    }
    if (session_ != nullptr) {
      session_->Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                          // rollback preserves the primary error.
    } else if (native_.has_value()) {
      static_cast<void>(native_  // NOLINT(bugprone-unused-return-value):
                                 // best-effort rollback.
                            ->Abort());
    }
    active_ = false;
  }
  Status BeginStatus() const { return begin_status_; }
  bool IsFinished() const {
    return !active_ || (native_ && native_->IsFinished());
  }
  TransactionContext& Native() {
    if (!native_.has_value()) {
      std::abort();
    }
    return *native_;
  }

 private:
  TpccSqlSession* session_;
  std::optional<TransactionContext> native_;
  Status begin_status_{Status::kSuccess};
  bool active_{true};
};

#endif

TpccWorkload::Transaction TpccWorkload::BeginTransaction(bool read_only) {
  return {database_, external_session_, read_only};
}

#ifndef TINYLAMB_TPCC_EXTERNAL_ONLY
Status TpccWorkload::Initialize(Database& database, const TpccScale& scale,
                                std::string* error, uint64_t seed) {
  if (scale.warehouses < 1 || scale.districts_per_warehouse < 1 ||
      scale.customers_per_district < 1 || scale.items < 1 ||
      scale.initial_orders_per_district < 1 ||
      scale.new_orders_per_district < 1 || scale.min_order_lines < 1 ||
      scale.max_order_lines < scale.min_order_lines) {
    if (error != nullptr) {
      *error = "invalid TPC-C scale values";
    }
    return Status::kUnknown;
  }
  if (scale.items < scale.max_order_lines) {
    if (error != nullptr) {
      *error =
          "item count must cover max order lines (NewOrder picks "
          "distinct item ids)";
    }
    return Status::kUnknown;
  }
  if (scale.initial_orders_per_district < scale.customers_per_district) {
    if (error != nullptr) {
      *error = "initial orders must cover every customer for Order-Status";
    }
    return Status::kUnknown;
  }
  if (scale.new_orders_per_district > scale.initial_orders_per_district) {
    if (error != nullptr) {
      *error = "new-order rows cannot exceed initial orders per district";
    }
    return Status::kUnknown;
  }

  TransactionContext schema_context = database.BeginContext();
  constexpr std::array<std::string_view, 9> schema = {
      "CREATE TABLE warehouse (w_id INT64, w_ytd NUMERIC, w_tax NUMERIC, "
      "w_name STRING);",
      "CREATE TABLE district (d_w_id INT64, d_id INT64, d_ytd NUMERIC, "
      "d_tax NUMERIC, d_next_o_id INT64, d_name STRING);",
      "CREATE TABLE customer (c_w_id INT64, c_d_id INT64, c_id INT64, "
      "c_first STRING, c_middle STRING, c_last STRING, c_credit STRING, "
      "c_discount NUMERIC, c_balance NUMERIC, c_ytd_payment NUMERIC, "
      "c_payment_cnt INT64, c_delivery_cnt INT64, c_data STRING);",
      "CREATE TABLE history (h_c_w_id INT64, h_c_d_id INT64, h_c_id INT64, "
      "h_w_id INT64, h_d_id INT64, h_date STRING, h_amount NUMERIC, "
      "h_data STRING);",
      "CREATE TABLE item (i_id INT64, i_name STRING, i_price NUMERIC, "
      "i_data STRING);",
      "CREATE TABLE stock (s_w_id INT64, s_i_id INT64, s_quantity INT64, "
      "s_ytd NUMERIC, s_order_cnt INT64, s_remote_cnt INT64, s_data STRING);",
      "CREATE TABLE orders (o_w_id INT64, o_d_id INT64, o_id INT64, "
      "o_c_id INT64, o_entry_d STRING, o_carrier_id INT64, o_ol_cnt INT64, "
      "o_all_local INT64);",
      "CREATE TABLE new_order (no_w_id INT64, no_d_id INT64, no_o_id INT64);",
      "CREATE TABLE order_line (ol_w_id INT64, ol_d_id INT64, ol_o_id INT64, "
      "ol_number INT64, ol_i_id INT64, ol_supply_w_id INT64, "
      "ol_delivery_d STRING, ol_quantity INT64, ol_amount NUMERIC);"};
  for (std::string_view statement : schema) {
    Status status = ExecuteSql(database, schema_context, statement, error);
    if (status != Status::kSuccess) {
      static_cast<void>(schema_context  // NOLINT(bugprone-unused-return-value):
                                        // best-effort rollback.
                            .Abort());
      return status;
    }
  }

  const std::array<Status, 10> index_statuses = {
      CreateIndex(database, schema_context, "warehouse", "warehouse_pk", {0}),
      CreateIndex(database, schema_context, "district", "district_pk", {0, 1}),
      CreateIndex(database, schema_context, "customer", "customer_pk",
                  {0, 1, 2}),
      CreateIndex(database, schema_context, "customer", "customer_name_idx",
                  {0, 1, 5, 3}, IndexMode::kNonUnique),
      CreateIndex(database, schema_context, "item", "item_pk", {0}),
      CreateIndex(database, schema_context, "stock", "stock_pk", {0, 1}),
      CreateIndex(database, schema_context, "orders", "orders_pk", {0, 1, 2},
                  IndexMode::kVersionedUnique),
      CreateIndex(database, schema_context, "orders", "orders_customer_idx",
                  {0, 1, 3, 2}, IndexMode::kNonUnique),
      CreateIndex(database, schema_context, "new_order", "new_order_pk",
                  {0, 1, 2}, IndexMode::kVersionedUnique),
      CreateIndex(database, schema_context, "order_line", "order_line_pk",
                  {0, 1, 2, 3}, IndexMode::kVersionedUnique)};
  for (Status status : index_statuses) {
    if (status != Status::kSuccess) {
      if (error != nullptr) {
        *error = "failed to create TPC-C index";
      }
      static_cast<void>(schema_context  // NOLINT(bugprone-unused-return-value):
                                        // best-effort rollback.
                            .Abort());
      return status;
    }
  }
  Status status = schema_context.PreCommit();
  if (status != Status::kSuccess) {
    if (error != nullptr) {
      *error = "failed to commit TPC-C schema";
    }
    return status;
  }

  auto open_tables = [&](TransactionContext& context)
                         ->StatusOr<std::array<std::shared_ptr<Table>,
                                               kTpccTables.size()>> {
    std::array<std::shared_ptr<Table>, kTpccTables.size()> tables;
    for (size_t i = 0; i < kTpccTables.size(); ++i) {
      StatusOr<std::shared_ptr<Table>> table = context.GetTable(kTpccTables[i]);
      if (!table.HasValue()) {
        if (error != nullptr) {
          *error = "failed to open TPC-C table";
        }
        return table.GetStatus();
      }
      tables[i] = table.Value();
    }
    return tables;
  };

  std::mt19937_64 rng(seed);
  auto load_random = [&](int lower, int upper) {
    return platform::UniformInt<int>(rng, lower, upper);
  };
  const TpccNurand nurand = TpccNurand::FromSeed(seed);

  std::vector<double> item_prices(static_cast<size_t>(scale.items) + 1, 0.0);
  {
    TransactionContext item_context = database.BeginContext();
    StatusOr<std::array<std::shared_ptr<Table>, kTpccTables.size()>> tables =
        open_tables(item_context);
    if (!tables.HasValue()) {
      static_cast<void>(item_context  // NOLINT(bugprone-unused-return-value):
                                      // best-effort rollback.
                            .Abort());
      return tables.GetStatus();
    }
    auto insert = [&](size_t table, const Row& row) {
      return tables.Value()[table]->Insert(item_context.txn_, row).GetStatus();
    };
    for (int item_id = 1; item_id <= scale.items; ++item_id) {
      const bool original = load_random(1, 10) == 1;
      const double price = static_cast<double>(load_random(100, 10000)) / 100.0;
      item_prices[static_cast<size_t>(item_id)] = price;
      status = insert(
          4, Row({Value(item_id), Value("Item#" + std::to_string(item_id)),
                  Value(price), Value(original ? "ORIGINAL" : "DATA")}));
      if (status != Status::kSuccess) {
        break;
      }
    }
    if (status != Status::kSuccess) {
      if (error != nullptr) {
        *error = "failed to load TPC-C fixture";
      }
      static_cast<void>(item_context  // NOLINT(bugprone-unused-return-value):
                                      // best-effort rollback.
                            .Abort());
      return status;
    }
    status = item_context.PreCommit();
    if (status != Status::kSuccess) {
      if (error != nullptr) {
        *error = "failed to commit TPC-C fixture";
      }
      return status;
    }
  }

  for (int warehouse_id = 1; warehouse_id <= scale.warehouses; ++warehouse_id) {
    TransactionContext load_context = database.BeginContext();
    StatusOr<std::array<std::shared_ptr<Table>, kTpccTables.size()>> tables =
        open_tables(load_context);
    if (!tables.HasValue()) {
      static_cast<void>(load_context  // NOLINT(bugprone-unused-return-value):
                                      // best-effort rollback.
                            .Abort());
      return tables.GetStatus();
    }
    auto insert = [&](size_t table, const Row& row) {
      return tables.Value()[table]->Insert(load_context.txn_, row).GetStatus();
    };
    status = insert(
        0, Row({Value(warehouse_id), Value(300000.0),
                Value(static_cast<double>(load_random(0, 2000)) / 10000.0),
                Value("Warehouse#" + std::to_string(warehouse_id))}));
    for (int item_id = 1; status == Status::kSuccess && item_id <= scale.items;
         ++item_id) {
      const bool original = load_random(1, 10) == 1;
      status =
          insert(5, Row({Value(warehouse_id), Value(item_id),
                         Value(load_random(10, 100)), Value(0.0), Value(0),
                         Value(0), Value(original ? "ORIGINAL" : "DATA")}));
    }
    for (int district_id = 1; status == Status::kSuccess &&
                              district_id <= scale.districts_per_warehouse;
         ++district_id) {
      status = insert(
          1, Row({Value(warehouse_id), Value(district_id), Value(30000.0),
                  Value(static_cast<double>(load_random(0, 2000)) / 10000.0),
                  Value(scale.initial_orders_per_district + 1),
                  Value("District#" + std::to_string(district_id))}));
      for (int customer_id = 1; status == Status::kSuccess &&
                                customer_id <= scale.customers_per_district;
           ++customer_id) {
        const int last_name_n =
            customer_id <= 1000
                ? customer_id - 1
                : ComputeNURand(0, 999, nurand.c_last_load, load_random(0, 255),
                                load_random(0, 999));
        status = insert(
            2, Row({Value(warehouse_id), Value(district_id), Value(customer_id),
                    Value("First#" + std::to_string(customer_id)), Value("OE"),
                    Value(TpccLastName(last_name_n)),
                    Value(load_random(1, 10) == 1 ? "BC" : "GC"),
                    Value(static_cast<double>(load_random(0, 5000)) / 10000.0),
                    Value(-10.0), Value(10.0), Value(1), Value(0),
                    Value("customer data")}));
        if (status == Status::kSuccess) {
          status =
              insert(3, Row({Value(warehouse_id), Value(district_id),
                             Value(customer_id), Value(warehouse_id),
                             Value(district_id), Value("2026-01-01 00:00:00"),
                             Value(10.0), Value("history")}));
        }
      }
      std::vector<int> customer_permutation(
          static_cast<size_t>(scale.customers_per_district));
      std::iota(customer_permutation.begin(), customer_permutation.end(), 1);
      platform::Shuffle(customer_permutation.begin(),
                        customer_permutation.end(), rng);
      const int delivered_orders =
          scale.initial_orders_per_district - scale.new_orders_per_district;
      for (int order_id = 1; status == Status::kSuccess &&
                             order_id <= scale.initial_orders_per_district;
           ++order_id) {
        const int customer_id = customer_permutation[static_cast<size_t>(
            (order_id - 1) % scale.customers_per_district)];
        const int line_count =
            load_random(scale.min_order_lines, scale.max_order_lines);
        const bool queued = order_id > delivered_orders;
        status = insert(
            6, Row({Value(warehouse_id), Value(district_id), Value(order_id),
                    Value(customer_id), Value("2026-01-01 00:00:00"),
                    queued ? Value() : Value(load_random(1, 10)),
                    Value(line_count), Value(1)}));
        if (status == Status::kSuccess && queued) {
          status = insert(7, Row({Value(warehouse_id), Value(district_id),
                                  Value(order_id)}));
        }
        for (int line = 1; status == Status::kSuccess && line <= line_count;
             ++line) {
          const int item_id = load_random(1, scale.items);
          // TPC-C 4.3.3.1: delivered order lines have OL_QUANTITY = 5 and
          // OL_AMOUNT = 0.00; queued (undelivered) order lines carry a random
          // quantity in [1..10] and OL_AMOUNT = quantity * i_price.
          const int quantity = queued ? load_random(1, 10) : 5;
          const double amount =
              queued ? static_cast<double>(quantity) *
                           item_prices[static_cast<size_t>(item_id)]
                     : 0.0;
          status = insert(
              8, Row({Value(warehouse_id), Value(district_id), Value(order_id),
                      Value(line), Value(item_id), Value(warehouse_id),
                      queued ? Value() : Value("2026-01-01 00:00:00"),
                      Value(quantity), Value(amount)}));
        }
      }
    }
    if (status != Status::kSuccess) {
      if (error != nullptr) {
        *error = "failed to load TPC-C fixture";
      }
      static_cast<void>(load_context  // NOLINT(bugprone-unused-return-value):
                                      // best-effort rollback.
                            .Abort());
      return status;
    }
    status = load_context.PreCommit();
    if (status != Status::kSuccess) {
      if (error != nullptr) {
        *error = "failed to commit TPC-C fixture";
      }
      return status;
    }
  }

  TransactionContext stats_context = database.BeginContext();
  for (std::string_view table : kTpccTables) {
    status = database.RefreshStatistics(stats_context, table);
    if (status != Status::kSuccess) {
      if (error != nullptr) {
        *error = "failed to refresh TPC-C statistics for " + std::string(table);
      }
      static_cast<void>(stats_context  // NOLINT(bugprone-unused-return-value):
                                       // best-effort rollback.
                            .Abort());
      return status;
    }
  }
  return stats_context.PreCommit();
}

#endif

int TpccWorkload::Random(int lower, int upper) {
  return platform::UniformInt<int>(random_, lower, upper);
}

int TpccWorkload::NURand(int a, int x, int y, int c) {
  return ComputeNURand(x, y, c, Random(0, a), Random(x, y));
}

int TpccWorkload::PickCustomerId() {
  return NURand(1023, 1, scale_.customers_per_district, nurand_.c_id);
}

int TpccWorkload::PickItemId() {
  return NURand(8191, 1, scale_.items, nurand_.c_ol_i_id);
}

int TpccWorkload::PickLastNameNumber() {
  const int max_name = std::min(999, scale_.customers_per_district - 1);
  return NURand(255, 0, max_name, nurand_.c_last_run);
}

std::string TpccWorkload::PickCustomerLastName() {
  return TpccLastName(PickLastNameNumber());
}

TpccTransactionType TpccWorkload::NextTransactionType() {
  const int choice = Random(1, 100);
  if (choice <= 45) {
    return TpccTransactionType::kNewOrder;
  }
  if (choice <= 88) {
    return TpccTransactionType::kPayment;
  }
  if (choice <= 92) {
    return TpccTransactionType::kOrderStatus;
  }
  if (choice <= 96) {
    return TpccTransactionType::kDelivery;
  }
  return TpccTransactionType::kStockLevel;
}

Status TpccWorkload::RunSql(Transaction& context, std::string_view sql,
                            std::vector<Row>* rows,
                            TpccTransactionResult* result) {
  if (external_session_ != nullptr) {
    Status status = context.BeginStatus();
    if (status == Status::kSuccess) {
      ++result->sql_statements;
      try {
        status = external_session_->Execute(sql, rows);
      } catch (const std::exception& ex) {
        result->error = std::string(ToString(result->type)) + ": " + ex.what() +
                        " [" + std::string(sql) + "]";
        return Status::kRuntimeError;
      } catch (...) {
        result->error = std::string(ToString(result->type)) +
                        ": unexpected SQL execution exception [" +
                        std::string(sql) + "]";
        return Status::kRuntimeError;
      }
    }
    if (status != Status::kSuccess) {
      result->error = std::string(ToString(result->type)) + ": " +
                      std::string(external_session_->LastError()) + " [" +
                      std::string(sql) + "]";
    }
    return status;
  }
#ifndef TINYLAMB_TPCC_EXTERNAL_ONLY
  StatusOr<QueryResult> query_result =
      sql_engine_->Execute(context.Native(), sql);
  // Count every attempt, including failures, to match the external-session
  // path above and keep the tpcc_tcp SQL metric from undercounting aborts.
  ++result->sql_statements;
  if (!query_result.HasValue()) {
    result->error = std::string(ToString(result->type)) + ": " +
                    (sql_engine_->LastError().empty()
                         ? std::string(ToString(query_result.GetStatus()))
                         : sql_engine_->LastError()) +
                    " [" + std::string(sql) + "]";
    return query_result.GetStatus();
  }
  if (SqlTraceEnabled()) {
    if (sql.size() <= static_cast<size_t>(std::numeric_limits<int>::max())) {
      // NOLINTNEXTLINE(cert-err33-c): best-effort diagnostic output.
      fprintf(stderr, "[tpcc-sql][%d] %.*s\n",
              static_cast<int>(result->type),  // NOLINT(cert-err33-c):
                                               // best-effort diagnostic output.
              static_cast<int>(sql.size()), sql.empty() ? "" : sql.data());
    } else {
      // NOLINTNEXTLINE(cert-err33-c): best-effort diagnostic output.
      fprintf(stderr, "[tpcc-sql][%d] %s\n",
              static_cast<int>(result->type),  // NOLINT(cert-err33-c):
                                               // best-effort diagnostic output.
              std::string(sql).c_str());
    }
  }
  try {
    *rows = query_result.Value().Collect();
  } catch (const std::exception& ex) {
    result->error = std::string(ToString(result->type)) + ": " + ex.what() +
                    " [" + std::string(sql) + "]";
    return Status::kRuntimeError;
  } catch (...) {
    result->error = std::string(ToString(result->type)) +
                    ": unexpected SQL result exception [" + std::string(sql) +
                    "]";
    return Status::kRuntimeError;
  }
  Status stream_status = query_result.Value().GetStatus();
  if (stream_status != Status::kSuccess) {
    result->error = std::string(ToString(result->type)) + ": " +
                    ToString(stream_status) + " [" + std::string(sql) + "]";
    return stream_status;
  }
  return Status::kSuccess;
#else
  return Status::kInvalidArgument;
#endif
}

bool TpccWorkload::RequireRows(const std::vector<Row>& rows,
                               std::string_view operation,
                               TpccTransactionResult* result) {
  if (!rows.empty() && rows.front().IsValid()) {
    return true;
  }
  if (SqlTraceEnabled()) {
    if (operation.size() <=
        static_cast<size_t>(std::numeric_limits<int>::max())) {
      // NOLINTNEXTLINE(cert-err33-c): best-effort diagnostic output.
      fprintf(
          stderr, "[tpcc-empty] %.*s\n",
          static_cast<int>(operation.size()),  // NOLINT(cert-err33-c):
                                               // best-effort diagnostic output.
          operation.empty() ? "" : operation.data());
    } else {
      // NOLINTNEXTLINE(cert-err33-c): best-effort diagnostic output.
      fprintf(
          stderr, "[tpcc-empty] %s\n",
          std::string(operation).c_str());  // NOLINT(cert-err33-c): best-effort
                                            // diagnostic output.
    }
  }
  result->error = std::string(operation) + " returned no rows";
  return false;
}

// Wire contract: DML statements (INSERT/UPDATE/DELETE) return a single row
// with at least two columns where column 1 holds the affected-row count
// (both Tinylamb's in-process SqlEngine and external session adapters
// normalize DML results to this shape).
bool TpccWorkload::RequireAffected(const std::vector<Row>& rows,
                                   int64_t minimum, std::string_view operation,
                                   TpccTransactionResult* result) {
  if (!RequireRows(rows, operation, result)) {
    return false;
  }
  if (rows.front().values_.size() < 2) {
    result->error = std::string(operation) +
                    " returned malformed affected-row shape (expected >= 2 "
                    "columns, got " +
                    std::to_string(rows.front().values_.size()) + ")";
    return false;
  }
  if (IntValue(rows.front()[1]) >= minimum) {
    return true;
  }
  result->error = std::string(operation) + " affected too few rows";
  return false;
}

TpccTransactionResult TpccWorkload::Execute(TpccTransactionType type) {
  switch (type) {
    case TpccTransactionType::kNewOrder:
      return NewOrder();
    case TpccTransactionType::kPayment:
      return Payment();
    case TpccTransactionType::kOrderStatus:
      return OrderStatus();
    case TpccTransactionType::kDelivery:
      return Delivery();
    case TpccTransactionType::kStockLevel:
      return StockLevel();
    case TpccTransactionType::kCount:
      break;
  }
  TpccTransactionResult result;
  result.type = type;
  result.error = "invalid TPC-C transaction type";
  return result;
}

TpccTransactionResult TpccWorkload::NewOrder() {
  TpccTransactionResult result;
  result.type = TpccTransactionType::kNewOrder;
  result.warehouse_id = home_warehouse_;
  // TPC-C 5.11.0 §2.4.1.2: unlike Stock-Level, New-Order does not stay on
  // the terminal's fixed district; it picks from the home warehouse's
  // configured districts (10 at standard scale, fewer in test scales).
  result.district_id = Random(1, scale_.districts_per_warehouse);
  result.customer_id = PickCustomerId();
  const int line_count = Random(scale_.min_order_lines, scale_.max_order_lines);
  const bool rollback = Random(1, 100) == 1;
  std::vector<int> item_ids(static_cast<size_t>(line_count));
  std::vector<int> supply_warehouses(static_cast<size_t>(line_count),
                                     result.warehouse_id);
  std::vector<int> quantities(static_cast<size_t>(line_count));
  std::unordered_set<int> chosen_items;
  chosen_items.reserve(static_cast<size_t>(line_count));
  int all_local = 1;
  for (int line = 0; line < line_count; ++line) {
    int item_id = 0;
    do {
      item_id = PickItemId();
    } while (!chosen_items.insert(item_id).second);
    item_ids[static_cast<size_t>(line)] = item_id;
    quantities[static_cast<size_t>(line)] = Random(1, 10);
    if (scale_.warehouses > 1 && Random(1, 100) == 1) {
      int remote = result.warehouse_id;
      while (remote == result.warehouse_id) {
        remote = Random(1, scale_.warehouses);
      }
      supply_warehouses[static_cast<size_t>(line)] = remote;
      all_local = 0;
    }
  }
  if (rollback) {
    item_ids.back() = scale_.items + 1;
  }

  auto context = BeginTransaction();
  auto fail = [&]() {
    context.Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                      // rollback preserves the primary error.
    return result;
  };
  std::vector<Row> rows;
  std::ostringstream sql;
  const auto reserve_order_id = [&]() -> bool {
    rows.clear();
    sql.str("");
    sql << "UPDATE district SET d_next_o_id = d_next_o_id + 1 WHERE d_w_id = "
        << result.warehouse_id << " AND d_id = " << result.district_id << ';';
    if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
        !RequireAffected(rows, 1, "new-order district update", &result)) {
      return false;
    }
    rows.clear();
    sql.str("");
    sql << "SELECT d_tax, d_next_o_id FROM district WHERE d_w_id = "
        << result.warehouse_id << " AND d_id = " << result.district_id << ';';
    if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
        !RequireRows(rows, "new-order district read", &result)) {
      return false;
    }
    result.order_id = static_cast<int>(IntValue(rows.front()[1])) - 1;
    return true;
  };
  sql << "SELECT w_tax FROM warehouse WHERE w_id = " << result.warehouse_id
      << ';';
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireRows(rows, "new-order warehouse read", &result)) {
    return fail();
  }
  rows.clear();
  sql.str("");
  sql << "SELECT c_discount, c_last, c_credit FROM customer WHERE c_w_id = "
      << result.warehouse_id << " AND c_d_id = " << result.district_id
      << " AND c_id = " << result.customer_id << ';';
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireRows(rows, "new-order customer read", &result)) {
    return fail();
  }

  // Read every item in one SQL statement. The input item ids are distinct,
  // matching the TPC-C New-Order input rule, so cardinality also validates
  // the mandatory 1% unused-item rollback.
  rows.clear();
  sql.str("");
  sql << "SELECT i_id, i_price FROM item WHERE i_id IN (";
  for (int line = 0; line < line_count; ++line) {
    if (line != 0) {
      sql << ',';
    }
    sql << item_ids[static_cast<size_t>(line)];
  }
  sql << ");";
  const Status item_read_status = RunSql(context, sql.str(), &rows, &result);
  if (item_read_status != Status::kSuccess ||
      rows.size() != static_cast<size_t>(line_count)) {
    // Only a successful query that came back short because of the invalid
    // item id is the mandated 1% user rollback. A SQL failure is an engine
    // abort and must keep its own error (set by RunSql) for classification.
    if (rollback && item_read_status == Status::kSuccess) {
      // Clause 2.4.3.4 requires the rolled-back O_ID to be displayed. Reserve
      // it transactionally, then abort it along with the invalid item.
      if (!reserve_order_id()) {
        return fail();
      }
      result.user_rollback = true;
      result.error = "new-order unused item rollback";
    } else if (result.error.empty()) {
      result.error = "new-order item batch returned too few rows";
    }
    return fail();
  }
  std::unordered_map<int64_t, double> prices;
  prices.reserve(rows.size());
  for (const Row& row : rows) {
    prices.emplace(IntValue(row[0]), DoubleValue(row[1]));
  }

  // TPC-C is normally all-local at SF=1. At larger scales, one batch per
  // supplying warehouse preserves remote-stock semantics without N+1 SQL.
  std::unordered_map<int, std::vector<size_t>> lines_by_warehouse;
  for (size_t line = 0; std::cmp_less(line, line_count); ++line) {
    lines_by_warehouse[supply_warehouses[line]].push_back(line);
  }
  for (const auto& [supply_warehouse, lines] : lines_by_warehouse) {
    rows.clear();
    sql.str("");
    sql << "SELECT s_i_id FROM stock WHERE s_w_id = " << supply_warehouse
        << " AND s_i_id IN (";
    for (size_t offset = 0; offset < lines.size(); ++offset) {
      if (offset != 0) {
        sql << ',';
      }
      sql << item_ids[lines[offset]];
    }
    sql << ");";
    if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
        rows.size() != lines.size()) {
      if (result.error.empty()) {
        result.error = "new-order stock batch returned too few rows";
      }
      return fail();
    }
  }

  // Reserve the district sequence only after all potentially expensive
  // read-only validation. Strict write intent waiting makes the increment
  // observe the predecessor's committed value; the SELECT reads our staged
  // increment and derives the allocated O_ID.
  if (!reserve_order_id()) {
    return fail();
  }

  for (const auto& [supply_warehouse, lines] : lines_by_warehouse) {
    rows.clear();
    sql.str("");
    sql << "UPDATE stock SET s_quantity = CASE";
    for (size_t line : lines) {
      const int item_id = item_ids[line];
      const int quantity = quantities[line];
      sql << " WHEN s_i_id = " << item_id
          << " THEN CASE WHEN s_quantity >= " << quantity + 10
          << " THEN s_quantity - " << quantity << " ELSE s_quantity + 91 - "
          << quantity << " END";
    }
    sql << " ELSE s_quantity END, s_ytd = s_ytd + CASE";
    for (size_t line : lines) {
      sql << " WHEN s_i_id = " << item_ids[line] << " THEN "
          << quantities[line];
    }
    sql << " ELSE 0 END, s_order_cnt = s_order_cnt + 1, "
        << "s_remote_cnt = s_remote_cnt + "
        << (supply_warehouse == result.warehouse_id ? 0 : 1)
        << " WHERE s_w_id = " << supply_warehouse << " AND s_i_id IN (";
    for (size_t offset = 0; offset < lines.size(); ++offset) {
      if (offset != 0) {
        sql << ',';
      }
      sql << item_ids[lines[offset]];
    }
    sql << ");";
    if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
        !RequireAffected(rows, static_cast<int64_t>(lines.size()),
                         "new-order stock batch update", &result)) {
      return fail();
    }
  }

  rows.clear();
  sql.str("");
  sql << "INSERT INTO orders VALUES (" << result.warehouse_id << ','
      << result.district_id << ',' << result.order_id << ','
      << result.customer_id << ",'2026-08-19 00:00:00',NULL," << line_count
      << ',' << all_local << ");";
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireAffected(rows, 1, "new-order order insert", &result)) {
    return fail();
  }
  rows.clear();
  sql.str("");
  sql << "INSERT INTO new_order VALUES (" << result.warehouse_id << ','
      << result.district_id << ',' << result.order_id << ");";
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireAffected(rows, 1, "new-order queue insert", &result)) {
    return fail();
  }

  rows.clear();
  sql.str("");
  sql << "INSERT INTO order_line VALUES ";
  for (int line = 0; line < line_count; ++line) {
    const auto offset = static_cast<size_t>(line);
    const int item_id = item_ids[offset];
    const int quantity = quantities[offset];
    const double line_amount = prices[item_id] * quantity;
    result.amount += line_amount;
    if (line != 0) {
      sql << ',';
    }
    sql << '(' << result.warehouse_id << ',' << result.district_id << ','
        << result.order_id << ',' << (line + 1) << ',' << item_id << ','
        << supply_warehouses[offset] << ",NULL," << quantity << ','
        << Number(line_amount) << ')';
  }
  sql << ';';
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireAffected(rows, line_count, "new-order line batch insert",
                       &result)) {
    return fail();
  }
  const Status commit = context.PreCommit();
  result.committed = commit == Status::kSuccess;
  if (!result.committed) {
    result.error = "new-order commit failed";
  }
  return result;
}

TpccTransactionResult TpccWorkload::Payment() {
  TpccTransactionResult result;
  result.type = TpccTransactionType::kPayment;
  result.warehouse_id = home_warehouse_;
  // §2.5.1.2 requires a fresh paying district on every transaction.
  result.district_id = Random(1, scale_.districts_per_warehouse);
  int customer_warehouse = home_warehouse_;
  int customer_district = result.district_id;
  if (scale_.warehouses > 1 && Random(1, 100) <= 15) {
    do {
      customer_warehouse = Random(1, scale_.warehouses);
    } while (customer_warehouse == home_warehouse_);
    customer_district = Random(1, scale_.districts_per_warehouse);
  }
  result.customer_id = PickCustomerId();
  result.amount = static_cast<double>(Random(100, 500000)) / 100.0;
  auto context = BeginTransaction();
  auto fail = [&]() {
    context.Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                      // rollback preserves the primary error.
    return result;
  };
  std::vector<Row> rows;
  std::ostringstream sql;
  sql << "SELECT w_name, w_ytd FROM warehouse WHERE w_id = "
      << result.warehouse_id << ';';
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireRows(rows, "payment warehouse read", &result)) {
    return fail();
  }
  rows.clear();
  sql.str("");
  sql << "SELECT d_name, d_ytd FROM district WHERE d_w_id = "
      << result.warehouse_id << " AND d_id = " << result.district_id << ';';
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireRows(rows, "payment district read", &result)) {
    return fail();
  }
  rows.clear();
  sql.str("");
  if (Random(1, 100) <= 60) {
    const std::string last_name = PickCustomerLastName();
    sql << "SELECT c_id, c_first, c_credit, c_balance, c_data FROM customer "
        << "WHERE c_w_id = " << customer_warehouse
        << " AND c_d_id = " << customer_district << " AND c_last = '"
        << last_name << "' ORDER BY c_first;";
    if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
        !RequireRows(rows, "payment customer-name read", &result)) {
      return fail();
    }
    const Row& chosen = rows[(rows.size() - 1) / 2];
    result.customer_id = static_cast<int>(IntValue(chosen[0]));
    const std::string credit = StringValue(chosen[2]);
    std::string customer_data = StringValue(chosen[4]);
    rows.clear();
    sql.str("");
    sql << "UPDATE customer SET c_balance = c_balance - "
        << Number(result.amount) << ", c_ytd_payment = c_ytd_payment + "
        << Number(result.amount) << ", c_payment_cnt = c_payment_cnt + 1";
    if (credit == "BC") {
      std::ostringstream data;
      data << result.customer_id << ',' << customer_district << ','
           << customer_warehouse << ',' << result.district_id << ','
           << result.warehouse_id << ',' << Number(result.amount) << ','
           << customer_data;
      std::string next = data.str();
      if (next.size() > 500) {
        next.resize(500);
      }
      sql << ", c_data = " << SqlLiteral(next);
    }
    sql << " WHERE c_w_id = " << customer_warehouse
        << " AND c_d_id = " << customer_district
        << " AND c_id = " << result.customer_id << ';';
  } else {
    sql << "SELECT c_id, c_first, c_credit, c_balance, c_data FROM customer "
        << "WHERE c_w_id = " << customer_warehouse
        << " AND c_d_id = " << customer_district
        << " AND c_id = " << result.customer_id << ';';
    if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
        !RequireRows(rows, "payment customer read", &result)) {
      return fail();
    }
    const std::string credit = StringValue(rows.front()[2]);
    std::string customer_data = StringValue(rows.front()[4]);
    rows.clear();
    sql.str("");
    sql << "UPDATE customer SET c_balance = c_balance - "
        << Number(result.amount) << ", c_ytd_payment = c_ytd_payment + "
        << Number(result.amount) << ", c_payment_cnt = c_payment_cnt + 1";
    if (credit == "BC") {
      std::ostringstream data;
      data << result.customer_id << ',' << customer_district << ','
           << customer_warehouse << ',' << result.district_id << ','
           << result.warehouse_id << ',' << Number(result.amount) << ','
           << customer_data;
      std::string next = data.str();
      if (next.size() > 500) {
        next.resize(500);
      }
      sql << ", c_data = " << SqlLiteral(next);
    }
    sql << " WHERE c_w_id = " << customer_warehouse
        << " AND c_d_id = " << customer_district
        << " AND c_id = " << result.customer_id << ';';
  }
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireAffected(rows, 1, "payment customer update", &result)) {
    return fail();
  }
  rows.clear();
  sql.str("");
  sql << "INSERT INTO history VALUES (" << customer_warehouse << ','
      << customer_district << ',' << result.customer_id << ','
      << result.warehouse_id << ',' << result.district_id
      << ",'2026-08-19 00:00:00'," << Number(result.amount) << ",'payment');";
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireAffected(rows, 1, "payment history insert", &result)) {
    return fail();
  }
  // Keep the hot aggregate rows out of the write set until the commit tail.
  // The transaction's final state is unchanged, while SF=1 Payments no
  // longer hold the single warehouse row throughout customer lookup/update.
  rows.clear();
  sql.str("");
  sql << "UPDATE district SET d_ytd = d_ytd + " << Number(result.amount)
      << " WHERE d_w_id = " << result.warehouse_id
      << " AND d_id = " << result.district_id << ';';
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireAffected(rows, 1, "payment district update", &result)) {
    return fail();
  }
  rows.clear();
  sql.str("");
  sql << "UPDATE warehouse SET w_ytd = w_ytd + " << Number(result.amount)
      << " WHERE w_id = " << result.warehouse_id << ';';
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireAffected(rows, 1, "payment warehouse update", &result)) {
    return fail();
  }
  const Status commit = context.PreCommit();
  result.committed = commit == Status::kSuccess;
  if (!result.committed) {
    result.error = "payment commit failed";
  }
  return result;
}

TpccTransactionResult TpccWorkload::OrderStatus() {
  TpccTransactionResult result;
  result.type = TpccTransactionType::kOrderStatus;
  result.warehouse_id = home_warehouse_;
  // §2.6.1.2 uses a fresh district, whereas §2.8.1.1 reserves the fixed
  // terminal district specifically for Stock-Level.
  result.district_id = Random(1, scale_.districts_per_warehouse);
  result.customer_id = PickCustomerId();
  auto context = BeginTransaction(true);
  auto fail = [&]() {
    context.Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                      // rollback preserves the primary error.
    return result;
  };
  std::vector<Row> rows;
  std::ostringstream sql;
  if (Random(1, 100) <= 60) {
    sql << "SELECT c_id, c_first, c_balance FROM customer WHERE c_w_id = "
        << result.warehouse_id << " AND c_d_id = " << result.district_id
        << " AND c_last = '" << PickCustomerLastName() << "' ORDER BY c_first;";
    if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
        !RequireRows(rows, "order-status customer-name read", &result)) {
      return fail();
    }
    result.customer_id =
        static_cast<int>(IntValue(rows[(rows.size() - 1) / 2][0]));
  } else {
    sql << "SELECT c_id, c_first, c_balance FROM customer WHERE c_w_id = "
        << result.warehouse_id << " AND c_d_id = " << result.district_id
        << " AND c_id = " << result.customer_id << ';';
    if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
        !RequireRows(rows, "order-status customer read", &result)) {
      return fail();
    }
  }
  rows.clear();
  sql.str("");
  sql << "SELECT o_id, o_entry_d, o_carrier_id FROM orders WHERE o_w_id = "
      << result.warehouse_id << " AND o_d_id = " << result.district_id
      << " AND o_c_id = " << result.customer_id
      << " ORDER BY o_id DESC LIMIT 1;";
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireRows(rows, "order-status order read", &result)) {
    return fail();
  }
  result.order_id = static_cast<int>(IntValue(rows.front()[0]));
  rows.clear();
  sql.str("");
  sql << "SELECT ol_i_id, ol_supply_w_id, ol_quantity, ol_amount, "
      << "ol_delivery_d FROM order_line WHERE ol_w_id = " << result.warehouse_id
      << " AND ol_d_id = " << result.district_id
      << " AND ol_o_id = " << result.order_id << " AND ol_number >= 1"
      << " AND ol_number <= " << scale_.max_order_lines
      << " ORDER BY ol_number;";
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireRows(rows, "order-status line read", &result)) {
    return fail();
  }
  const Status commit = context.PreCommit();
  result.committed = commit == Status::kSuccess;
  if (!result.committed) {
    result.error = "order-status commit failed";
  }
  return result;
}

TpccTransactionResult TpccWorkload::Delivery() {
  TpccTransactionResult result;
  result.type = TpccTransactionType::kDelivery;
  result.warehouse_id = home_warehouse_;
  const int carrier_id = Random(1, 10);
  auto context = BeginTransaction();
  auto fail = [&]() {
    context.Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                      // rollback preserves the primary error.
    return result;
  };
  // A statement whose executor throws (partial apply, lock timeout) must
  // still roll the transaction back: without an explicit Abort() the local
  // context dies holding its write locks, its snapshot stays pinned in the
  // manager, and its physical page/index mutations remain half-applied --
  // which then poisons every later transaction with spurious conflicts.
  // Roll back here and let the engine-abort accounting see the exception.
  auto run = [&]() -> TpccTransactionResult {
    std::vector<Row> rows;
    std::ostringstream sql;
    for (int district_id = 1; district_id <= scale_.districts_per_warehouse;
         ++district_id) {
      rows.clear();
      sql.str("");
      sql << "SELECT no_o_id FROM new_order WHERE no_w_id = "
          << result.warehouse_id << " AND no_d_id = " << district_id
          << " ORDER BY no_o_id LIMIT 1;";
      if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess) {
        return fail();
      }
      if (rows.empty() || !rows.front().IsValid()) {
        continue;
      }
      const int order_id = static_cast<int>(IntValue(rows.front()[0]));
      rows.clear();
      sql.str("");
      sql << "DELETE FROM new_order WHERE no_w_id = " << result.warehouse_id
          << " AND no_d_id = " << district_id << " AND no_o_id = " << order_id
          << ';';
      if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
          !RequireAffected(rows, 1, "delivery queue delete", &result)) {
        return fail();
      }
      if (IntValue(rows.front()[1]) != 1) {
        result.error = "delivery queue delete affected " +
                       std::to_string(IntValue(rows.front()[1])) + " rows";
        return fail();
      }
      rows.clear();
      sql.str("");
      sql << "SELECT o_c_id FROM orders WHERE o_w_id = " << result.warehouse_id
          << " AND o_d_id = " << district_id << " AND o_id = " << order_id
          << ';';
      if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
          !RequireRows(rows, "delivery order read", &result)) {
        return fail();
      }
      const int customer_id = static_cast<int>(IntValue(rows.front()[0]));
      rows.clear();
      sql.str("");
      sql << "UPDATE orders SET o_carrier_id = " << carrier_id
          << " WHERE o_w_id = " << result.warehouse_id
          << " AND o_d_id = " << district_id << " AND o_id = " << order_id
          << ';';
      if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
          !RequireAffected(rows, 1, "delivery order update", &result)) {
        return fail();
      }
      rows.clear();
      sql.str("");
      sql << "UPDATE order_line SET ol_delivery_d = CURRENT_TIMESTAMP "
          << "WHERE ol_w_id = " << result.warehouse_id
          << " AND ol_d_id = " << district_id << " AND ol_o_id = " << order_id
          << " AND ol_number >= 1 AND ol_number <= " << scale_.max_order_lines
          << ';';
      if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
          !RequireAffected(rows, 1, "delivery line update", &result)) {
        return fail();
      }
      rows.clear();
      sql.str("");
      sql << "SELECT SUM(ol_amount) FROM order_line WHERE ol_w_id = "
          << result.warehouse_id << " AND ol_d_id = " << district_id
          << " AND ol_o_id = " << order_id
          << " AND ol_number >= 1 AND ol_number <= " << scale_.max_order_lines
          << ';';
      if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
          !RequireRows(rows, "delivery amount read", &result)) {
        return fail();
      }
      const double amount = DoubleValue(rows.front()[0]);
      rows.clear();
      sql.str("");
      sql << "UPDATE customer SET c_balance = c_balance + " << Number(amount)
          << ", c_delivery_cnt = c_delivery_cnt + 1 WHERE c_w_id = "
          << result.warehouse_id << " AND c_d_id = " << district_id
          << " AND c_id = " << customer_id << ';';
      if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
          !RequireAffected(rows, 1, "delivery customer update", &result)) {
        return fail();
      }
      result.amount += amount;
      ++result.delivered_orders;
    }
    const Status commit = context.PreCommit();
    result.committed = commit == Status::kSuccess;
    if (!result.committed) {
      result.error = "delivery commit failed";
    }
    return result;
  };
  try {
    return run();
  } catch (...) {
    if (!context.IsFinished()) {
      try {
        context.Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                          // rollback preserves the primary error.
      } catch (const std::exception&) {  // NOLINT(bugprone-empty-catch)
        // The undo path itself hit a broken WAL; the original error below
        // is the one worth propagating.
      }
    }
    throw;
  }
}

TpccTransactionResult TpccWorkload::StockLevel() {
  TpccTransactionResult result;
  result.type = TpccTransactionType::kStockLevel;
  result.warehouse_id = home_warehouse_;
  result.district_id = home_district_;
  const int threshold = Random(10, 20);
  auto context = BeginTransaction(true);
  auto fail = [&]() {
    context.Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                      // rollback preserves the primary error.
    return result;
  };
  std::vector<Row> rows;
  std::ostringstream sql;
  sql << "SELECT d_next_o_id FROM district WHERE d_w_id = "
      << result.warehouse_id << " AND d_id = " << result.district_id << ';';
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess ||
      !RequireRows(rows, "stock-level district read", &result)) {
    return fail();
  }
  const int next_order = static_cast<int>(IntValue(rows.front()[0]));
  rows.clear();
  sql.str("");
  sql << "SELECT ol_i_id FROM order_line WHERE ol_w_id = "
      << result.warehouse_id << " AND ol_d_id = " << result.district_id
      << " AND ol_o_id >= " << std::max(1, next_order - 20) << " AND ol_o_id < "
      << next_order << ';';
  if (RunSql(context, sql.str(), &rows, &result) != Status::kSuccess) {
    return fail();
  }
  std::unordered_set<int64_t> items;
  items.reserve(rows.size());
  for (const Row& row : rows) {
    if (!row.IsValid() || row.values_.empty()) {
      continue;
    }
    items.insert(IntValue(row[0]));
  }
  std::vector<Row> stock_rows;
  if (!items.empty()) {
    sql.str("");
    sql << "SELECT s_i_id FROM stock WHERE s_w_id = " << result.warehouse_id
        << " AND s_quantity < " << threshold << " AND s_i_id IN (";
    bool first = true;
    for (int64_t item_id : items) {
      if (!first) {
        sql << ',';
      }
      first = false;
      sql << item_id;
    }
    sql << ");";
    if (RunSql(context, sql.str(), &stock_rows, &result) != Status::kSuccess) {
      return fail();
    }
  }
  // STOCK has a unique (warehouse,item) key, hence each returned row is one
  // distinct low-stock item.  This is the same TPC-C predicate without an
  // application-side N+1 query per item.
  result.low_stock = static_cast<int64_t>(stock_rows.size());
  const Status commit = context.PreCommit();
  result.committed = commit == Status::kSuccess;
  if (!result.committed) {
    result.error = "stock-level commit failed";
  }
  return result;
}

}  // namespace tinylamb
