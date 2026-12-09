// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <charconv>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cloud/flock/catalog_worker.hpp"
#include "cloud/flock/exchange_source.hpp"
#include "cloud/flock/join_input.hpp"
#include "cloud/flock/threshold_count.hpp"
#include "common/json_string.hpp"
#include "database/database.hpp"
#include "executor/detail/relation.hpp"
#include "executor/relational.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "query/statement.hpp"
#include "type/date.hpp"

namespace tinylamb {
namespace {

void WriteCell(std::ostream& out, const Value& cell,
               std::string_view context = {}) {
  if (cell.IsNull()) {
    out << "null";
  } else if (cell.type == ValueType::kInt64) {
    if (cell.IsUnsigned()) {
      out << static_cast<uint64_t>(cell.AsInt64());
    } else {
      out << cell.AsInt64();
    }
  } else if (cell.type == ValueType::kDouble) {
    const double v = cell.AsDouble();
    if (!std::isfinite(v)) {
      if (context.empty()) {
        throw std::runtime_error("nonfinite double in result");
      }
      throw std::runtime_error("nonfinite double in result (" +
                               std::string(context) + ")");
    }
    out << std::setprecision(17) << v;
  } else if (cell.type == ValueType::kVarChar) {
    out << json_text::EncodeJsonString(cell.AsStringView());
  } else {
    out << json_text::EncodeJsonString(cell.AsString());
  }
}

// sizes carries the exact legacy frame charge for each row. Exchange uses
// that charge independently for locally retained rows and for the map budget.
class RowBatch {
 public:
  void Append(std::string_view row) {
    const size_t charge = row.size() + 9;  // {"row": + payload + } and LF
    const auto size = std::to_string(charge);
    constexpr size_t envelope =
        std::string_view(R"({"rows":[],"sizes":[]})").size() + 1;
    const size_t singleton = envelope + row.size() + size.size();
    if (singleton > kBatchBytes) {
      Flush();
      // Wide rows keep their original envelope and 8 MiB frame limit.
      if (charge - 1 > (8U << 20)) {
        throw std::runtime_error("oversized native row");
      }
      std::cout << "{\"row\":" << row << "}\n" << std::flush;
      return;
    }
    if (count_ > 0 &&
        rows_.size() + sizes_.size() + 2 + singleton > kBatchBytes) {
      Flush();
    }
    if (count_ > 0) {
      rows_ += ',';
      sizes_ += ',';
    }
    rows_ += row;
    sizes_ += size;
    if (++count_ == 128) {
      Flush();
    }
  }

  void Flush() {
    if (count_ == 0) {
      return;
    }
    std::cout << "{\"rows\":[" << rows_ << "],\"sizes\":[" << sizes_ << "]}\n"
              << std::flush;
    count_ = 0;
    rows_.clear();
    sizes_.clear();
  }

 private:
  static constexpr size_t kBatchBytes = 64U << 10;
  size_t count_ = 0;
  std::string rows_, sizes_;
};

// The native join owns stdin for one attempt. The router sends the build
// phase first, regardless of SQL table order. The executor emits probe+build.
int Join(std::string_view build_types, std::string_view probe_types,
         std::string_view projection, std::string_view grant_bytes) {
  std::ios::sync_with_stdio(false);
  std::cin.tie(nullptr);
  OocHashJoinSpec spec;
  spec.right_schema = flock::InputSchema("build", build_types);
  spec.left_schema = flock::InputSchema("probe", probe_types);
  if (build_types.front() != probe_types.front() ||
      build_types.size() + probe_types.size() > Schema::kMaxColumns) {
    throw std::invalid_argument("invalid join schemas");
  }
  spec.right_cols = {0};
  spec.left_cols = {0};
  PipelineGraph graph;
  graph.output_schema = spec.left_schema + spec.right_schema;
  graph.estimated_grant_bytes =
      PipelineGrantRequestBytes(flock::Unsigned(grant_bytes));
  graph.min_grant_bytes =
      std::min<size_t>(graph.estimated_grant_bytes, 256U << 10);
  std::vector<size_t> output;
  if (projection != "count") {
    while (true) {
      auto comma = projection.find(',');
      auto index = flock::Unsigned(projection.substr(0, comma));
      if (index >= graph.output_schema.ColumnCount()) {
        throw std::invalid_argument("invalid join projection");
      }
      output.push_back(index);
      if (comma == std::string_view::npos) {
        break;
      }
      projection.remove_prefix(comma + 1);
    }
  }
  auto build = std::make_shared<flock::JoinInput>(std::string(build_types));
  auto probe = std::make_shared<flock::JoinInput>(std::string(probe_types));
  auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
  graph.stages.push_back({0,
                          "Build",
                          build,
                          {},
                          std::make_shared<OocHashBuildSink>(join),
                          nullptr});
  auto source = std::make_shared<OocAdaptiveHashProbeSource>(
      join, probe, std::vector<std::shared_ptr<PipelineOperator>>{});
  graph.stages.push_back({1, "Probe", source, {}, nullptr, nullptr});
  PipelineExecutor executor(nullptr, std::move(graph));
  RowBatch batch;
  DataChunk chunk;
  int64_t count = 0;
  while (auto n = executor.NextBatch(&chunk)) {
    if (std::cmp_greater(n, INT64_MAX - count)) {
      throw std::overflow_error("join count overflow");
    }
    count += static_cast<int64_t>(n);
    if (!output.empty()) {
      for (size_t r = 0; r < n; ++r) {
        std::ostringstream row;
        row << '[';
        for (size_t i = 0; i < output.size(); ++i) {
          if (i > 0) {
            row << ',';
          }
          WriteCell(row, chunk.ColumnAt(output[i]).ValueAt(r), "join");
        }
        row << ']';
        batch.Append(row.view());
      }
    }
  }
  if (!executor.GetStatus().ok()) {
    throw std::runtime_error(executor.GetStatus().GetMessage());
  }
  if (!build->Ended()) {
    throw std::runtime_error("unfinished join build");
  }
  // An empty build may let an inner join skip its probe. Still validate
  // its complete input before acknowledging this attempt.
  while (!probe->Ended()) {
    auto next = probe->NextBatch(nullptr, &chunk, kDefaultVectorSize);
    if (!next.HasValue()) {
      throw std::runtime_error("incomplete join probe");
    }
  }
  if (std::cin.peek() != std::istream::traits_type::eof()) {
    throw std::runtime_error("trailing join data");
  }
  if (output.empty()) {
    batch.Append("[" + std::to_string(count) + "]");
  }
  batch.Flush();
  std::cout << "{\"end\":" << (output.empty() ? 1 : count)
            << ",\"spill_bytes\":" << executor.Metrics().ooc.spill_bytes
            << "}\n"
            << std::flush;
  return 0;
}

// Fragment texts are local, trusted deployment artifacts. Requests select
// an installed fragment by ordinal and cannot name files or submit SQL.
template <class Result>
void EmitResult(Result& result, TransactionContext& ctx, bool batch,
                std::optional<uint64_t> input_rows = std::nullopt,
                bool input_spilled = false, std::string_view context = {}) {
  Row row;
  size_t count = 0;
  RowBatch buffer;
  std::ostringstream frame;
  while (result.Next(&row)) {
    frame.str({});
    frame << '[';
    for (size_t i = 0; i < row.Count(); ++i) {
      if (i > 0) {
        frame << ',';
      }
      WriteCell(frame, row[i], context);
    }
    frame << ']';
    if (batch) {
      buffer.Append(frame.view());
    } else {
      std::cout << "{\"row\":" << frame.view() << "}\n";
    }
    ++count;
  }
  auto status = result.GetStatus();
  if (!status.ok()) {
    throw std::runtime_error(status.GetMessage());
  }
  status = ctx.PreCommit();
  if (!status.ok()) {
    throw std::runtime_error(status.GetMessage());
  }
  buffer.Flush();
  std::cout << "{\"end\":" << count;
  if (input_rows)
    std::cout << ",\"input_rows\":" << *input_rows
              << ",\"input_spilled\":" << (input_spilled ? "true" : "false");
  std::cout << "}\n" << std::flush;
}
void ExecuteInstalled(Database& db, const std::string& sql, bool batch,
                      std::string_view context = {}) {
  auto ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  auto result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    throw std::runtime_error(engine.LastError() + " " +
                             result.GetStatus().GetMessage());
  }
  EmitResult(result.Value(), ctx, batch, std::nullopt, false, context);
}

// The frequency and customer cursors can start before the global MAX is
// known. Hold at most one pending customer row outside its SQL executor.
void DependentMap(Database& db, const char* peak, const char* frequent,
                  const char* customers, const char* threshold_sql) {
  std::mutex output;
  std::future<void> items, buyers;
  // Destroying the promise wakes a waiting cursor on a failed scalar phase.
  std::promise<Value> threshold;
  {
    std::unique_lock lock(output);
    items = std::async(std::launch::async, [&] {
      flock::Map(db, flock::ReadText(frequent), 0, &output);
    });
    buyers = std::async(
        std::launch::async, [&, ready = threshold.get_future()]() mutable {
          auto ctx = db.BeginReadOnlyContext();
          SqlEngine engine(db);
          auto groups =
              flock::Take(engine.Execute(ctx, flock::ReadText(customers)));
          Row row;
          bool more = groups.Next(&row);
          const auto bound = ready.get();
          flock::StreamRows(
              [&](Row& out) {
                while (more) {
                  if (row.Count() != 3)
                    throw std::runtime_error("invalid customer state");
                  const bool keep =
                      !bound.IsNull() && !row[1].IsNull() && row[1] > bound;
                  if (keep) out = std::move(row);
                  more = groups.Next(&row);
                  if (keep) return true;
                }
                return false;
              },
              0, &output);
          flock::Check(groups.GetStatus());
          flock::Check(ctx.PreCommit());
        });
    ExecuteInstalled(db, flock::ReadText(peak), true, "dependent-map peak");
    std::string start;
    if (!std::getline(std::cin, start) || start != "start")
      throw std::runtime_error("missing dependent map start");
    auto ctx = db.BeginReadOnlyContext();
    SqlEngine engine(db);
    auto value =
        flock::Take(engine.Execute(ctx, flock::ReadText(threshold_sql)));
    Row bound, extra;
    if (!value.Next(&bound) || bound.Count() != 1 || value.Next(&extra))
      throw std::runtime_error("invalid scalar threshold");
    flock::Check(value.GetStatus());
    flock::Check(ctx.PreCommit());
    threshold.set_value(std::move(bound[0]));
  }
  items.get();
  buyers.get();
  flock::WriteLength(0);
  std::cout.flush();
}

void ExecuteExchange(const char* image, const char* final_sql,
                     std::shared_ptr<relational_detail::Relation> input,
                     uint64_t received) {
  auto sql = flock::ReadText(final_sql);
  auto parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) throw std::runtime_error(parsed.error);
  auto ast = flock::Take(GoogleSqlAstParser::Parse(parsed.ast));
  std::shared_ptr<Statement> statement = flock::Take(GoogleSqlAstVisitor::Visit(
      *ast, parsed.source_sql.empty() ? sql : parsed.source_sql));
  auto select = std::dynamic_pointer_cast<SelectStatement>(statement);
  if (!select) throw std::runtime_error("invalid exchange reduce");
  auto db = flock::Take(Database::Create(image));
  auto ctx = db->BeginReadOnlyContext();
  const bool spilled = input->HasSpill();
  RelationalExecutor result(ctx, select, "tlflock_exchange", std::move(input));
  EmitResult(result, ctx, true, received, spilled, "exchange");
}

void ExchangeScan(const char* image, const char* layout,
                  const char* final_sql) {
  using namespace relational_detail;
  auto input = std::make_shared<Relation>();
  {
    auto db = flock::Take(Database::Create(image));
    input->schema = flock::ExchangeSchema(*db, layout);
  }
  std::cout << "1\n" << std::flush;
  flock::ExchangeSource scan(input->schema.ColumnCount());
  auto columns = std::make_shared<ColumnarTable>();
  columns->memory_charge = std::make_shared<QueryMemoryCharge>();
  const size_t override_bytes =
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes();
  const size_t cap =
      override_bytes ? override_bytes : Relation::MaxResidentRelationBytes();
  for (;;) {
    ColumnarChunk chunk;
    if (!flock::Take(scan.NextColumnarBatch(input->schema, chunk))) break;
    const size_t bytes = chunk.EstimatedBytes();
    if (columns && bytes <= cap &&
        columns->memory_charge->Bytes() <= cap - bytes &&
        columns->memory_charge->TryAdd(bytes)) {
      columns->total_rows += chunk.rows;
      columns->chunks.push_back(std::move(chunk));
      continue;
    }
    if (columns) {
      input->EnsureSpill();
      flock::Check(input->GetStatus());
      for (const auto& previous : columns->chunks) {
        for (size_t i = 0; i < previous.rows; ++i)
          input->AddRow(previous.MaterializeRow(i));
        flock::Check(input->GetStatus());
      }
      columns.reset();
    }
    for (size_t i = 0; i < chunk.rows; ++i)
      input->AddRow(chunk.MaterializeRow(i));
    flock::Check(input->GetStatus());
  }
  if (columns) input->SetColumnarTable(std::move(columns), false);
  flock::Check(input->FinishSpill());
  ExecuteExchange(image, final_sql, std::move(input), scan.Received());
}

void ExchangeExists(const char* image, const char* config,
                    const char* build_sql, const char* final_sql) {
  size_t width, probe_slot, member_slot;
  std::ifstream layout(config);
  if (!(layout >> width >> probe_slot >> member_slot) || probe_slot >= width ||
      member_slot >= width)
    throw std::runtime_error("invalid exchange layout");
  std::unordered_set<int64_t> domain;
  {
    auto db = flock::Take(Database::Create(image));
    auto ctx = db->BeginReadOnlyContext();
    for (size_t k = 0; k < 4; ++k) {
      std::string name, field;
      if (!(layout >> name >> field))
        throw std::runtime_error("missing exchange key");
      auto table = flock::Take(db->GetTable(ctx, name));
      const auto& schema = table.GetSchema();
      bool supported = false;
      for (size_t i = 0; i < schema.ColumnCount(); ++i) {
        const auto& c = schema.GetColumn(i);
        if (c.Name().name == field && c.Type() == ValueType::kInt64 &&
            !c.IsUnsigned())
          supported = true;
      }
      if (!supported) {
        std::cout << "0\n" << std::flush;
        return;
      }
    }
    SqlEngine engine(*db);
    auto result = flock::Take(engine.Execute(ctx, flock::ReadText(build_sql)));
    Row row;
    while (result.Next(&row)) {
      if (row.Count() != 1) throw std::runtime_error("invalid exchange build");
      if (!row[0].IsNull()) domain.insert(row[0].AsInt64());
      if (domain.size() > (1U << 20)) {
        std::cout << "0\n" << std::flush;
        return;
      }
    }
    flock::Check(result.GetStatus());
    flock::Check(ctx.PreCommit());
  }
  std::cout << "1\n" << std::flush;
  const std::string name = "tlflock_exchange";
  auto input = std::make_shared<relational_detail::Relation>();
  input->schema =
      Schema(name, {Column(ColumnName(name, "member_key"), ValueType::kInt64)});
  flock::MembershipSource source(width, probe_slot, member_slot, domain);
  DataChunk batch(input->schema);
  while (flock::Take(source.NextBatch(nullptr, &batch, kDefaultVectorSize))) {
    for (size_t i = 0; i < batch.Size(); ++i) input->AddRow(batch.RowAt(i));
  }
  flock::Check(input->FinishSpill());
  ExecuteExchange(image, final_sql, std::move(input), source.Received());
}

unsigned DetectPlanCount(const std::filesystem::path& directory) {
  if (!std::filesystem::is_directory(directory)) {
    throw std::runtime_error("missing installed fragment");
  }
  unsigned max_id = 0;
  for (const auto& entry : std::filesystem::directory_iterator(directory)) {
    if (!entry.is_regular_file() || entry.path().extension() != ".sql") {
      continue;
    }
    const std::string stem = entry.path().stem().string();
    unsigned id{};
    auto [end, ec] =
        std::from_chars(stem.data(), stem.data() + stem.size(), id);
    if (ec == std::errc{} && end == stem.data() + stem.size() && id >= 1 &&
        id <= 4096) {
      max_id = std::max(max_id, id);
    }
  }
  if (max_id == 0) {
    throw std::runtime_error("missing installed fragment");
  }
  return max_id;
}

int Serve(const char* image, const std::filesystem::path& directory, bool batch,
          unsigned plan_count) {
  std::vector<std::string> plans;
  for (unsigned i = 1; i <= plan_count; ++i) {
    std::ifstream file(directory / (std::to_string(i) + ".sql"));
    if (!file) {
      throw std::runtime_error("missing installed fragment");
    }
    plans.emplace_back(std::istreambuf_iterator<char>(file),
                       std::istreambuf_iterator<char>());
  }
  auto db = Database::Create(image);
  if (!db.HasValue()) {
    throw std::runtime_error(db.GetStatus().GetMessage());
  }
  std::cout << "{\"ready\":1}\n" << std::flush;
  std::string request;
  while (std::getline(std::cin, request)) {
    unsigned id{};
    auto [end, ec] =
        std::from_chars(request.data(), request.data() + request.size(), id);
    if (ec != std::errc{} || end != request.data() + request.size() || id < 1 ||
        id > plans.size()) {
      throw std::runtime_error("invalid fragment id");
    }
    ExecuteInstalled(*db.Value(), plans[id - 1], batch,
                     "fragment " + std::to_string(id));
  }
  return 0;
}
}  // namespace
}  // namespace tinylamb

int main(int argc, char** argv) {
  try {
    tinylamb::SetDefaultTimeZone("UTC");
    const std::string_view mode = argc > 1 ? argv[1] : "";
    if (argc == 5 && mode == "--exchange-scan") {
      std::ios::sync_with_stdio(false);
      std::cin.tie(nullptr);
      tinylamb::ExchangeScan(argv[2], argv[3], argv[4]);
      return 0;
    }
    if (argc == 6 && mode == "--exchange-source") {
      std::ios::sync_with_stdio(false);
      std::cin.tie(nullptr);
      tinylamb::ExchangeExists(argv[2], argv[3], argv[4], argv[5]);
      return 0;
    }
    if ((argc == 3 && mode == "--inspect") ||
        (argc >= 7 && mode == "--add-shards") ||
        (argc == 8 && mode == "--add-key-shard") ||
        (argc == 6 && mode == "--map-selected") ||
        (argc >= 5 && mode == "--map-branches") ||
        (argc == 7 && mode == "--dependent-map") ||
        (argc == 4 && (mode == "--map" || mode == "--scan")) ||
        (argc == 5 && (mode == "--finish" || mode == "--scan-nonempty" ||
                       mode == "--pair-winners" || mode == "--partition-map" ||
                       mode == "--threshold-count"))) {
      std::ios::sync_with_stdio(false);
      std::cin.tie(nullptr);
      auto db = tinylamb::flock::Take(tinylamb::Database::Create(argv[2]));
      if (mode == "--inspect") {
        tinylamb::flock::Inspect(*db);
      }
      if (mode == "--add-key-shard") {
        auto source =
            tinylamb::flock::Take(tinylamb::Database::Create(argv[3]));
        tinylamb::flock::AddShard(*db, *source, argv[6],
                                  tinylamb::flock::Unsigned(argv[4]),
                                  tinylamb::flock::Unsigned(argv[5]), argv[7]);
        tinylamb::flock::Check(db->WriteCheckpoint(false).GetStatus());
      }
      if (mode == "--add-shards") {
        auto source =
            tinylamb::flock::Take(tinylamb::Database::Create(argv[3]));
        for (int i = 6; i < argc; ++i) {
          tinylamb::flock::AddShard(*db, *source, argv[i],
                                    tinylamb::flock::Unsigned(argv[4]),
                                    tinylamb::flock::Unsigned(argv[5]));
        }
        tinylamb::flock::Check(db->WriteCheckpoint(false).GetStatus());
      }
      if (mode == "--scan" || mode == "--scan-nonempty") {
        tinylamb::flock::Scan(*db, argv[3], argc == 5 ? argv[4] : nullptr);
      }
      if (mode == "--map-selected") {
        tinylamb::flock::MapSelected(*db, tinylamb::flock::ReadText(argv[3]),
                                     tinylamb::flock::Unsigned(argv[5]),
                                     argv[4]);
      }
      if (mode == "--pair-winners") {
        tinylamb::flock::PairWinners(*db, tinylamb::flock::ReadText(argv[3]),
                                     tinylamb::flock::Unsigned(argv[4]));
      }
      if (mode == "--threshold-count") {
        tinylamb::flock::ThresholdCount(*db, tinylamb::flock::ReadText(argv[3]),
                                        tinylamb::flock::Unsigned(argv[4]));
      }
      if (mode == "--partition-map") {
        auto partitions = tinylamb::flock::Unsigned(argv[4]);
        if (!partitions || partitions > 64) {
          throw std::invalid_argument("invalid group partition count");
        }
        tinylamb::flock::Map(*db, tinylamb::flock::ReadText(argv[3]),
                             partitions);
      }
      if (mode == "--dependent-map") {
        tinylamb::DependentMap(*db, argv[3], argv[4], argv[5], argv[6]);
      }
      if (mode == "--map-branches") {
        tinylamb::flock::MapBranches(*db, argc - 3, argv + 3);
      }
      if (mode == "--map") {
        tinylamb::flock::Map(*db, tinylamb::flock::ReadText(argv[3]));
      }
      if (mode == "--finish") {
        tinylamb::flock::ImportMap(*db, argv[3]);
        tinylamb::ExecuteInstalled(*db, tinylamb::flock::ReadText(argv[4]),
                                   true, "finish");
        auto ctx = db->BeginContext();
        tinylamb::flock::Check(db->DropTable(ctx, "tlflock_exchange"));
        tinylamb::flock::Check(ctx.PreCommit());
      }
      return 0;
    }
    if (argc == 6 && std::string_view(argv[1]) == "--join") {
      return tinylamb::Join(argv[2], argv[3], argv[4], argv[5]);
    }
    bool batch = false;
    unsigned plan_count = 0;
    bool valid_serve = false;
    auto parse_count = [&](std::string_view arg) -> bool {
      auto [end, ec] =
          std::from_chars(arg.data(), arg.data() + arg.size(), plan_count);
      return ec == std::errc{} && end == arg.data() + arg.size() &&
             plan_count > 0 && plan_count <= 4096;
    };
    if (argc == 3) {
      valid_serve = true;
    } else if (argc == 4) {
      if (std::string_view(argv[3]) == "--batch") {
        batch = true;
        valid_serve = true;
      } else {
        valid_serve = parse_count(argv[3]);
      }
    } else if (argc == 5 && std::string_view(argv[3]) == "--batch") {
      batch = true;
      valid_serve = parse_count(argv[4]);
    }
    if (!valid_serve) {
      std::cerr
          << "usage: tinylamb_worker PRIVATE_DB_PREFIX FRAGMENT_DIRECTORY "
             "[--batch] [FRAGMENT_COUNT]\n";
      return 2;
    }
    if (plan_count == 0) {
      plan_count = tinylamb::DetectPlanCount(argv[2]);
    }
    return tinylamb::Serve(argv[1], argv[2], batch, plan_count);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
