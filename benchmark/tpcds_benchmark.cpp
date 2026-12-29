/**
 * Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
 */

// TPC-DS subset benchmark: generates the tpcds_fixture.hpp schema in-process
// (no external dsdgen dependency), loads it through Table::Insert, ANALYZEs,
// then times the ported queries in tpcds_queries.hpp.
//
//   tinylamb_tpcds_benchmark <database-path> [--scale N] [--runs N]
//                             [--batch-rows N] [--query qNN ...] [--numeric]
//                             [--reopen] [--load-only | --reopen-existing]
//                             [--plan] [--audit] [--force]
//
// This harness is for engine workload measurement; it is not an official
// TPC-DS result publication.

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "benchmark/tpcds_fixture.hpp"
#include "benchmark/tpcds_queries.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "executor/executor_base.hpp"
#include "query/sql_engine.hpp"
#include "recovery/logger.hpp"
#include "table/table.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace {

using Clock = std::chrono::steady_clock;

struct Options {
  std::string database_path;
  int64_t scale{1};
  int64_t runs{1};
  int64_t batch_rows{10000};
  bool force{false};
  bool dump_plan{false};
  bool audit{false};
  bool numeric{false};
  bool reopen{false};
  bool load_only{false};
  bool reopen_existing{false};
  std::vector<std::string> only_queries;
};

bool ParseInteger(std::string_view text, int64_t* value) {
  const char* begin = text.data();
  const char* end = begin + text.size();
  const auto [ptr, ec] = std::from_chars(begin, end, *value);
  return ec == std::errc() && ptr == end;
}

bool ParseOptions(int argc, char** argv, Options* options) {
  if (argc < 2) {
    return false;
  }
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (arg == "--help" || arg == "-h") {
      return false;
    }
  }
  const std::string_view first(argv[1]);
  if (first.empty() || first.starts_with("-")) {
    return false;
  }
  options->database_path = first;
  for (int i = 2; i < argc; ++i) {
    const std::string_view argument = argv[i];
    const auto next = [&]() -> std::string_view {
      return i + 1 < argc ? std::string_view(argv[++i]) : std::string_view();
    };
    if (argument == "--scale" || argument == "--sf") {
      constexpr int64_t kMaxScale = 1000;
      if (!ParseInteger(next(), &options->scale) || options->scale < 1 ||
          options->scale > kMaxScale) {
        return false;
      }
    } else if (argument == "--runs") {
      if (!ParseInteger(next(), &options->runs) || options->runs < 1) {
        return false;
      }
    } else if (argument == "--batch-rows") {
      if (!ParseInteger(next(), &options->batch_rows) ||
          options->batch_rows < 1) {
        return false;
      }
    } else if (argument == "--force") {
      options->force = true;
    } else if (argument == "--plan") {
      options->dump_plan = true;
    } else if (argument == "--audit") {
      options->audit = true;
    } else if (argument == "--numeric") {
      options->numeric = true;
    } else if (argument == "--reopen") {
      options->reopen = true;
    } else if (argument == "--load-only") {
      options->load_only = true;
    } else if (argument == "--reopen-existing") {
      options->reopen_existing = true;
    } else if (argument == "--query") {
      const std::string_view name = next();
      if (name.empty()) {
        return false;
      }
      options->only_queries.emplace_back(name);
    } else {
      return false;
    }
  }
  std::unordered_set<std::string_view> seen_queries;
  for (const std::string& requested : options->only_queries) {
    const bool known = std::ranges::any_of(
        tinylamb::tpcds::kQueries,
        [&requested](const tinylamb::tpcds::TpcdsQuery& query) {
          return query.name == requested;
        });
    if (!known || !seen_queries.insert(requested).second) {
      return false;
    }
  }
  return !options->database_path.empty();
}

struct DatabaseFilesState {
  std::filesystem::path database_path;
  std::filesystem::path log_path;
  std::filesystem::path checkpoint_path;
  std::filesystem::path metadata_path;
  bool database_exists{false};
  bool log_exists{false};
  bool checkpoint_exists{false};
  bool metadata_exists{false};
  bool has_segment{false};
  uint64_t highest_segment{0};

  [[nodiscard]] bool AnyExists() const noexcept {
    return database_exists || log_exists || checkpoint_exists ||
           metadata_exists || has_segment;
  }
};

bool InspectDatabaseFiles(std::string_view base_path, DatabaseFilesState* state,
                          std::string* error) {
  const std::string base(base_path);
  state->database_path = base + ".db";
  state->log_path = base + ".log";
  state->checkpoint_path = base + ".last_checkpoint";
  state->metadata_path = state->log_path.string() + ".meta";
  std::error_code ec;
  state->database_exists = std::filesystem::exists(state->database_path, ec);
  if (ec) {
    *error = "cannot inspect database path: " + ec.message();
    return false;
  }
  state->log_exists = std::filesystem::exists(state->log_path, ec);
  if (ec) {
    *error = "cannot inspect WAL path: " + ec.message();
    return false;
  }
  state->checkpoint_exists =
      std::filesystem::exists(state->checkpoint_path, ec);
  if (ec) {
    *error = "cannot inspect checkpoint path: " + ec.message();
    return false;
  }
  state->metadata_exists = std::filesystem::exists(state->metadata_path, ec);
  if (ec) {
    *error = "cannot inspect WAL metadata path: " + ec.message();
    return false;
  }
  const std::filesystem::path base_fs(base);
  const std::filesystem::path dir = base_fs.has_parent_path()
                                        ? base_fs.parent_path()
                                        : std::filesystem::path(".");
  const bool dir_exists = std::filesystem::exists(dir, ec);
  if (ec) {
    *error = "cannot inspect database directory: " + ec.message();
    return false;
  }
  if (dir_exists) {
    const tinylamb::StatusOr<uint64_t> highest =
        tinylamb::Logger::FindHighestSegment(state->log_path,
                                             &state->has_segment);
    if (!highest.HasValue()) {
      *error =
          "cannot inspect WAL segments: " + highest.GetStatus().GetMessage();
      return false;
    }
    state->highest_segment = state->has_segment ? highest.Value() : 0;
  }
  return true;
}

bool PrepareDatabasePath(const Options& options, std::string* error) {
  DatabaseFilesState state;
  if (!InspectDatabaseFiles(options.database_path, &state, error)) {
    return false;
  }
  if (!options.force && state.AnyExists()) {
    *error = "database path already exists; pass --force to replace it";
    return false;
  }
  std::error_code ec;
  const std::filesystem::path& database_path = state.database_path;
  const std::filesystem::path& log_path = state.log_path;
  const std::filesystem::path& checkpoint_path = state.checkpoint_path;
  const std::filesystem::path& metadata_path = state.metadata_path;
  const uint64_t last_segment = state.highest_segment;
  for (uint64_t index = 0; index <= last_segment; ++index) {
    const std::filesystem::path segment =
        tinylamb::Logger::SegmentPath(log_path, index);
    if (!std::filesystem::remove(segment, ec) && ec) {
      *error = "cannot remove " + segment.string() + ": " + ec.message();
      return false;
    }
  }
  if (!std::filesystem::remove(database_path, ec) && ec) {
    *error = "cannot remove database: " + ec.message();
    return false;
  }
  // A legacy (non-segmented) WAL lives in the base .log file. Leaving it
  // behind makes Logger try MigrateLegacyLog on the fresh database and replay
  // records from the previous generation.
  if (!std::filesystem::remove(log_path, ec) && ec) {
    *error = "cannot remove WAL: " + ec.message();
    return false;
  }
  if (!std::filesystem::remove(checkpoint_path, ec) && ec) {
    *error = "cannot remove checkpoint: " + ec.message();
    return false;
  }
  if (!std::filesystem::remove(metadata_path, ec) && ec) {
    *error = "cannot remove WAL metadata: " + ec.message();
    return false;
  }
  if (!std::filesystem::remove(metadata_path.string() + ".tmp", ec) && ec) {
    *error = "cannot remove WAL metadata temporary file: " + ec.message();
    return false;
  }
  const std::filesystem::path base(options.database_path);
  const std::filesystem::path dir =
      base.has_parent_path() ? base.parent_path() : std::filesystem::path(".");
  const std::string fname = base.filename().string();
  for (const char* exact_suffix :
       {".db.tmp", ".db.lsm", ".db.blocks", ".db.tlcs"}) {
    if (!std::filesystem::remove(options.database_path + exact_suffix, ec) &&
        ec) {
      *error = "cannot remove companion file: " + ec.message();
      return false;
    }
  }
  const std::string db_lsm_prefix = fname + ".db.lsm.";
  const std::string db_blk_prefix = fname + ".db.blocks.";
  const std::string db_tlcs_prefix = fname + ".db.tlcs.";
  const std::string lsm_prefix = fname + ".lsm.";
  const std::string blk_prefix = fname + ".blocks.";
  const std::string tlcs_prefix = fname + ".tlcs.";
  std::vector<std::filesystem::path> companions;
  for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
    if (ec) {
      break;
    }
    const std::string name = entry.path().filename().string();
    if (name.starts_with(db_lsm_prefix) || name.starts_with(db_blk_prefix) ||
        name.starts_with(db_tlcs_prefix) || name.starts_with(lsm_prefix) ||
        name.starts_with(blk_prefix) || name.starts_with(tlcs_prefix)) {
      companions.push_back(entry.path());
    }
  }
  for (const auto& comp : companions) {
    if (!std::filesystem::remove(comp, ec) && ec) {
      *error = "cannot remove " + comp.string() + ": " + ec.message();
      return false;
    }
  }
  return true;
}

int Usage(std::ostream& out) {
  out << "usage: tinylamb_tpcds_benchmark <database-path> [--scale N] "
         "[--runs N] [--batch-rows N] [--query qNN] [--numeric] [--reopen] "
         "[--load-only | --reopen-existing] [--plan] [--audit] [--force]\n";
  return 2;
}

bool RunDdl(tinylamb::Database& database, std::string_view sql,
            std::string* error) {
  tinylamb::TransactionContext context = database.BeginContext();
  tinylamb::SqlEngine engine(database);
  tinylamb::StatusOr<tinylamb::QueryResult> result =
      engine.Execute(context, sql);
  if (!result.HasValue()) {
    *error = engine.LastError();
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  result.Value().Drain();
  if (result.Value().GetStatus() != tinylamb::Status::kSuccess) {
    *error = result.Value().GetStatus().GetMessage();
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  if (context.PreCommit() != tinylamb::Status::kSuccess) {
    *error = "DDL commit failed";
    return false;
  }
  return true;
}

bool LoadTable(tinylamb::Database& database, const Options& options,
               std::string_view table, const std::vector<tinylamb::Row>& rows,
               std::string* error) {
  tinylamb::TransactionContext context = database.BeginContext();
  tinylamb::StatusOr<tinylamb::Table> found = database.GetTable(context, table);
  if (!found.HasValue()) {
    *error = "cannot open table " + std::string(table);
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  tinylamb::Table destination = std::move(found.Value());
  int64_t in_transaction = 0;
  for (const tinylamb::Row& row : rows) {
    tinylamb::Row converted_storage;
    const tinylamb::Row* to_insert = &row;
    if (options.numeric) {
      tinylamb::StatusOr<tinylamb::Row> converted =
          tinylamb::tpcds::ConvertRowDoublesToNumeric(row);
      if (!converted.HasValue()) {
        *error = "numeric conversion failed for " + std::string(table) + ": " +
                 converted.GetStatus().GetMessage();
        const tinylamb::Status abort_status = context.Abort();
        static_cast<void>(abort_status);
        return false;
      }
      converted_storage = std::move(converted.Value());
      to_insert = &converted_storage;
    }
    const auto inserted = destination.Insert(context.txn_, *to_insert);
    if (!inserted.HasValue()) {
      *error = "insert failed for " + std::string(table) + ": " +
               inserted.GetStatus().GetMessage();
      const tinylamb::Status abort_status = context.Abort();
      static_cast<void>(abort_status);
      return false;
    }
    if (++in_transaction == options.batch_rows) {
      if (context.PreCommit() != tinylamb::Status::kSuccess) {
        *error = "load commit failed for " + std::string(table);
        return false;
      }
      context = database.BeginContext();
      tinylamb::StatusOr<tinylamb::Table> reopened =
          database.GetTable(context, table);
      if (!reopened.HasValue()) {
        *error = "cannot reopen table " + std::string(table);
        const tinylamb::Status abort_status = context.Abort();
        static_cast<void>(abort_status);
        return false;
      }
      destination = std::move(reopened.Value());
      in_transaction = 0;
    }
  }
  if (context.PreCommit() != tinylamb::Status::kSuccess) {
    *error = "final load commit failed for " + std::string(table);
    return false;
  }
  std::cout << "loaded_rows." << table << '=' << rows.size() << '\n';
  return true;
}

bool AnalyzeAllTables(tinylamb::Database& database, std::string* error) {
  tinylamb::TransactionContext context = database.BeginContext();
  tinylamb::SqlEngine engine(database);
  tinylamb::StatusOr<tinylamb::QueryResult> result =
      engine.Execute(context, "ANALYZE;");
  if (!result.HasValue()) {
    *error = engine.LastError().empty() ? "ANALYZE failed" : engine.LastError();
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  result.Value().Drain();
  if (result.Value().GetStatus() != tinylamb::Status::kSuccess) {
    *error = result.Value().GetStatus().GetMessage();
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  if (context.PreCommit() != tinylamb::Status::kSuccess) {
    *error = "ANALYZE commit failed";
    return false;
  }
  return true;
}

struct QueryProfile {
  std::string name;
  size_t rows{0};
  double milliseconds{0};
  double plan_milliseconds{0};
  std::string plan;
  std::string_view phase{"execute"};
  tinylamb::StatusCode status{tinylamb::StatusCode::kUnknown};
  std::string error;
};

size_t CountOccurrences(std::string_view text, std::string_view needle) {
  if (needle.empty()) {
    return 0;  // Otherwise find(needle, pos) never advances past pos.
  }
  size_t count = 0;
  for (size_t position = text.find(needle); position != std::string_view::npos;
       position = text.find(needle, position + needle.size())) {
    ++count;
  }
  return count;
}

size_t MetricValue(std::string_view text, std::string_view metric) {
  size_t position = text.find(metric);
  if (position == std::string_view::npos) {
    return 0;
  }
  position += metric.size();
  size_t value = 0;
  while (position < text.size() && text[position] >= '0' &&
         text[position] <= '9') {
    const auto digit = static_cast<size_t>(text[position] - '0');
    if (value > (std::numeric_limits<size_t>::max() - digit) / 10) {
      return std::numeric_limits<size_t>::max();
    }
    value = (value * 10) + digit;
    ++position;
  }
  return value;
}

uint64_t SaturatingAdd(uint64_t lhs, uint64_t rhs) noexcept {
  return lhs > std::numeric_limits<uint64_t>::max() - rhs
             ? std::numeric_limits<uint64_t>::max()
             : lhs + rhs;
}

uint64_t ParseLeadingUint64(std::string_view text) noexcept {
  uint64_t value = 0;
  for (const char ch : text) {
    if (ch < '0' || ch > '9') {
      break;
    }
    const auto digit = static_cast<uint64_t>(ch - '0');
    if (value > (std::numeric_limits<uint64_t>::max() - digit) / 10) {
      return std::numeric_limits<uint64_t>::max();
    }
    value = (value * 10) + digit;
  }
  return value;
}

uint64_t LineMetricUint64(std::string_view line,
                          std::string_view token) noexcept {
  const size_t pos = line.find(token);
  if (pos == std::string_view::npos) {
    return 0;
  }
  return ParseLeadingUint64(line.substr(pos + token.size()));
}

bool StartsWithStageId(std::string_view text) noexcept {
  static constexpr std::string_view kPrefix = "Stage ";
  return text.starts_with(kPrefix) && text.size() > kPrefix.size() &&
         text[kPrefix.size()] >= '0' && text[kPrefix.size()] <= '9';
}

struct PipelineAuditMetrics {
  uint64_t pipelines{0};
  uint64_t stages{0};
  uint64_t granted_bytes{0};
  uint64_t spill_bytes{0};
  uint64_t materialized_bytes{0};
};

// Extracts stage count and memory/spill counters from PipelineExecutor::Dump()
// ("Pipeline: Stage 0 ... | Stage 1 ... dop=N granted=NB spill_bytes=NB ...")
// and ExplainPipeline() ("Pipeline: stages=N ...").
PipelineAuditMetrics ParsePipelineAudit(std::string_view plan) noexcept {
  PipelineAuditMetrics out;
  static constexpr std::string_view kMarker = "Pipeline: ";
  size_t line_start = 0;
  while (line_start < plan.size()) {
    const size_t line_end = plan.find('\n', line_start);
    const std::string_view line =
        line_end == std::string_view::npos
            ? plan.substr(line_start)
            : plan.substr(line_start, line_end - line_start);
    line_start =
        line_end == std::string_view::npos ? plan.size() : line_end + 1;

    const size_t marker_pos = line.find(kMarker);
    if (marker_pos == std::string_view::npos) {
      continue;
    }
    const std::string_view body = line.substr(marker_pos + kMarker.size());
    ++out.pipelines;

    uint64_t line_stages = 0;
    if (body.starts_with("stages=")) {
      line_stages = ParseLeadingUint64(body.substr(7));
    } else {
      const size_t dop_pos = body.find(" dop=");
      const std::string_view summary =
          dop_pos == std::string_view::npos ? body : body.substr(0, dop_pos);
      if (StartsWithStageId(summary)) {
        ++line_stages;
      }
      static constexpr std::string_view kSep = " | ";
      for (size_t sep = summary.find(kSep); sep != std::string_view::npos;
           sep = summary.find(kSep, sep + kSep.size())) {
        if (StartsWithStageId(summary.substr(sep + kSep.size()))) {
          ++line_stages;
        }
      }
    }
    out.stages = SaturatingAdd(out.stages, line_stages);
    out.granted_bytes =
        std::max(out.granted_bytes, LineMetricUint64(body, " granted="));
    out.spill_bytes =
        SaturatingAdd(out.spill_bytes, LineMetricUint64(body, " spill_bytes="));
    out.materialized_bytes = SaturatingAdd(
        out.materialized_bytes, LineMetricUint64(body, " materialized_bytes="));
  }
  return out;
}

QueryProfile RunQuery(tinylamb::Database& database, std::string_view name,
                      std::string_view sql, bool dump_plan) {
  QueryProfile profile;
  profile.name = std::string(name);
  tinylamb::TransactionContext context = database.BeginReadOnlyContext();
  tinylamb::SqlEngine engine(database);
  tinylamb::SqlEngine::SetThreadRuntimeProfiling(true);
  const Clock::time_point begin = Clock::now();
  auto stop_timer = [&] {
    profile.milliseconds =
        std::chrono::duration<double, std::milli>(Clock::now() - begin).count();
    // Prepare may execute set-operation branches before the final drain.
    profile.plan_milliseconds =
        static_cast<double>(
            tinylamb::SqlEngine::ThreadRuntimeStats().prepare_ns) /
        1.0e6;
    tinylamb::SqlEngine::SetThreadRuntimeProfiling(false);
  };
  auto fail = [&](const tinylamb::Status& status, std::string_view detail) {
    profile.status = status.GetCode();
    if (detail.empty()) detail = status.GetMessage();
    profile.error =
        detail.empty() ? tinylamb::ToString(profile.status) : detail;
    for (auto& c : profile.error)
      if (c == '\n' || c == '\r') c = ' ';
  };
  try {
    auto result = engine.Execute(context, sql);
    if (!result.HasValue()) {
      stop_timer();
      fail(result.GetStatus(), engine.LastError());
    } else {
      profile.phase = "drain";
      profile.rows = result.Value().Drain();
      stop_timer();
      const auto status = result.Value().GetStatus();
      if (!status.ok()) fail(status, {});
      if (dump_plan && status.ok()) {
        profile.phase = "dump";
        std::ostringstream plan;
        result.Value().Dump(plan, 0);
        profile.plan = plan.str();
      }
      if (status.ok()) {
        profile.phase = "precommit";
        const auto commit = context.PreCommit();
        if (!commit.ok()) fail(commit, {});
        return profile;
      }
    }
  } catch (const std::exception& exception) {
    if (profile.phase == "execute" || profile.phase == "drain") stop_timer();
    fail(tinylamb::Status::kUnknown, exception.what());
  } catch (...) {
    if (profile.phase == "execute" || profile.phase == "drain") stop_timer();
    fail(tinylamb::Status::kUnknown, "unknown exception");
  }
  // Best-effort rollback preserves the primary query error.
  static_cast<void>(context.Abort());  // NOLINT(bugprone-unused-return-value)
  return profile;
}

}  // namespace

int main(int argc, char** argv) {
  Options options;
  if (!ParseOptions(argc, argv, &options)) {
    return Usage(std::cerr);
  }
  if (options.load_only && options.reopen_existing) {
    std::cerr << "--load-only and --reopen-existing are mutually exclusive\n";
    return 2;
  }
  if (options.reopen_existing && options.force) {
    std::cerr << "--reopen-existing cannot be combined with --force\n";
    return 2;
  }

  std::cout << "benchmark=tinylamb_tpcds_subset\n"
            << "scale=" << options.scale << '\n'
            << "database=" << options.database_path << '\n';
  if (options.numeric) {
    std::cout << "numeric_mode=1\n";
  }
  if (options.reopen) {
    std::cout << "reopen=1\n";
  }
  if (options.load_only) {
    std::cout << "load_only=1\n";
  }
  if (options.reopen_existing) {
    std::cout << "reopen_existing=1\n";
  }

  std::string error;
  if (options.reopen_existing) {
    DatabaseFilesState state;
    if (!InspectDatabaseFiles(options.database_path, &state, &error)) {
      std::cerr << error << '\n';
      return 1;
    }
    if (!state.AnyExists()) {
      std::cerr << "database path does not exist for --reopen-existing: "
                << options.database_path << '\n';
      return 1;
    }
  } else if (!PrepareDatabasePath(options, &error)) {
    std::cerr << error << '\n';
    return 1;
  }
  const Clock::time_point open_begin = Clock::now();
  tinylamb::StatusOr<std::unique_ptr<tinylamb::Database>> database =
      tinylamb::Database::Create(options.database_path);
  if (!database.HasValue()) {
    std::cerr << (options.reopen_existing ? "cannot reopen database: "
                                          : "cannot create database: ")
              << database.GetStatus() << '\n';
    return 1;
  }
  tinylamb::Database* db = database.Value().get();

  if (options.reopen_existing) {
    const double reopen_seconds =
        std::chrono::duration<double>(Clock::now() - open_begin).count();
    std::cout << "reopen_seconds=" << reopen_seconds << '\n';
  } else {
    const Clock::time_point load_begin = Clock::now();
    const std::vector<std::string_view> base_ddl = tinylamb::tpcds::Ddl();
    if (options.numeric) {
      for (const std::string& ddl : tinylamb::tpcds::NumericDdl()) {
        if (!RunDdl(*db, ddl, &error)) {
          std::cerr << "DDL failed: " << error << '\n';
          return 1;
        }
      }
    } else {
      for (const std::string_view ddl : base_ddl) {
        if (!RunDdl(*db, ddl, &error)) {
          std::cerr << "DDL failed: " << error << '\n';
          return 1;
        }
      }
    }
    size_t total_loaded_rows = 0;
    {
      // Release each table's generated rows immediately after loading so
      // high-scale runs (--scale 10/30) do not keep GiBs of fixture vectors
      // resident during ANALYZE and query execution.
      tinylamb::tpcds::GeneratedData data =
          tinylamb::tpcds::Generate(options.scale);
      for (const std::string_view ddl : base_ddl) {
        static constexpr std::string_view kCreate = "CREATE TABLE ";
        const size_t begin = ddl.find(kCreate) + kCreate.size();
        const size_t end = ddl.find(' ', begin);
        const std::string_view table = ddl.substr(begin, end - begin);
        std::vector<tinylamb::Row>* rows =
            tinylamb::tpcds::MutableRowsOf(data, table);
        if (rows == nullptr) {
          std::cerr << "load failed: unknown fixture table " << table << '\n';
          return 1;
        }
        if (!LoadTable(*db, options, table, *rows, &error)) {
          std::cerr << "load failed: " << error << '\n';
          return 1;
        }
        total_loaded_rows += rows->size();
        std::vector<tinylamb::Row>().swap(*rows);
      }
    }
    if (!AnalyzeAllTables(*db, &error)) {
      std::cerr << error << '\n';
      return 1;
    }
    const double load_seconds =
        std::chrono::duration<double>(Clock::now() - load_begin).count();
    std::cout << "load_seconds=" << load_seconds << '\n';

    if (options.load_only) {
      db = nullptr;
      database.Value().reset();
      std::cout << "TPCDS_LOAD_SUMMARY database=" << options.database_path
                << " scale=" << options.scale << " numeric=" << options.numeric
                << " rows=" << total_loaded_rows
                << " load_seconds=" << load_seconds << '\n';
      return 0;
    }

    if (options.reopen) {
      const Clock::time_point reopen_begin = Clock::now();
      db = nullptr;
      database.Value().reset();
      database = tinylamb::Database::Create(options.database_path);
      if (!database.HasValue()) {
        std::cerr << "cannot reopen database: " << database.GetStatus() << '\n';
        return 1;
      }
      db = database.Value().get();
      const double reopen_seconds =
          std::chrono::duration<double>(Clock::now() - reopen_begin).count();
      std::cout << "reopen_seconds=" << reopen_seconds << '\n';
    }
  }

  double total_ms = 0;
  size_t failed = 0;
  size_t audited_queries = 0;
  size_t missing_pipeline_queries = 0;
  uint64_t total_stages = 0;
  uint64_t max_stages = 0;
  std::string max_stages_query = "-";
  uint64_t max_granted_bytes = 0;
  std::string max_granted_query = "-";
  uint64_t total_spill_bytes = 0;
  uint64_t total_materialized_bytes = 0;
  for (const tinylamb::tpcds::TpcdsQuery& query : tinylamb::tpcds::kQueries) {
    if (!options.only_queries.empty() &&
        std::find(options.only_queries.begin(), options.only_queries.end(),
                  query.name) == options.only_queries.end()) {
      continue;
    }
    QueryProfile best;
    best.name = query.name;
    best.milliseconds = -1;
    bool any_ok = false;
    bool any_failed = false;
    std::string first_error;
    const bool capture_plan = options.dump_plan || options.audit;
    for (int64_t run = 0; run < options.runs; ++run) {
      // Dump() runs after timing is stopped in RunQuery(), so capturing the
      // plan on every trial does not perturb timings and guarantees best.plan
      // matches the winning run.
      const auto trial = "TPCDS_TRIAL " + std::string(query.name) +
                         " run=" + std::to_string(run + 1);
      std::cout << trial << " START\n" << std::flush;
      QueryProfile profile = RunQuery(*db, query.name, query.sql, capture_plan);
      std::ostringstream timing;
      timing << std::fixed << std::setprecision(6)
             << " ms=" << profile.milliseconds
             << " plan_ms=" << profile.plan_milliseconds;
      if (!profile.error.empty()) {
        std::cout << trial << " ERROR phase=" << profile.phase << timing.str()
                  << " status=" << tinylamb::ToString(profile.status)
                  << " error=" << profile.error << '\n'
                  << std::flush;
        any_failed = true;
        if (first_error.empty()) {
          first_error = profile.error;
        }
        continue;
      }
      std::cout << trial << " OK" << timing.str() << " rows=" << profile.rows
                << '\n'
                << std::flush;
      any_ok = true;
      if (best.milliseconds < 0 || profile.milliseconds < best.milliseconds) {
        best = std::move(profile);
      }
    }
    if (!any_ok) {
      ++failed;
      std::cout << "TPCDS_PROFILE " << best.name << " ERROR "
                << (first_error.empty() ? best.error : first_error) << '\n';
      continue;
    }
    if (any_failed) {
      ++failed;
      std::cerr << "warning: " << query.name
                << " had a failed trial; reporting the best successful run"
                << " (" << first_error << ")\n";
    }
    total_ms += best.milliseconds;
    const double exec_ms =
        std::max(0.0, best.milliseconds - best.plan_milliseconds);
    std::cout << "TPCDS_PROFILE " << best.name << ' ' << std::fixed
              << std::setprecision(1) << best.milliseconds
              << " ms plan=" << best.plan_milliseconds << " exec=" << exec_ms
              << " rows=" << best.rows;
    if (options.audit) {
      const bool grouped_core =
          best.plan.find("GroupByFinish") != std::string::npos;
      const bool relational =
          best.plan.find("RelationalExecutor") != std::string::npos;
      const char* route = "physical_plan";
      if (grouped_core) {
        route = "cascades_grouped_core";
      } else if (relational) {
        route = "relational_fallback";
      } else if (query.sql.find("UNION") != std::string_view::npos ||
                 query.sql.find("ROLLUP") != std::string_view::npos) {
        route = "setop_eager_finish";
      }
      const bool cross_join =
          best.plan.find("Cross Join") != std::string::npos ||
          best.plan.find("CrossJoin") != std::string::npos;
      const size_t nested_loop_joins =
          MetricValue(best.plan, "nested_loop_joins=");
      const size_t adaptive_hash_switches = CountOccurrences(
          best.plan, "AdaptiveJoin initial=NestedLoop final=HashJoin");
      const bool nested_loop = nested_loop_joins > adaptive_hash_switches;
      const PipelineAuditMetrics audit = ParsePipelineAudit(best.plan);
      ++audited_queries;
      if (audit.pipelines == 0) {
        ++missing_pipeline_queries;
      }
      total_stages = SaturatingAdd(total_stages, audit.stages);
      if (audit.stages > max_stages) {
        max_stages = audit.stages;
        max_stages_query = best.name;
      }
      if (audit.granted_bytes > max_granted_bytes) {
        max_granted_bytes = audit.granted_bytes;
        max_granted_query = best.name;
      }
      total_spill_bytes = SaturatingAdd(total_spill_bytes, audit.spill_bytes);
      total_materialized_bytes =
          SaturatingAdd(total_materialized_bytes, audit.materialized_bytes);
      std::cout << " route=" << route << " cross_join=" << cross_join
                << " nested_loop=" << nested_loop
                << " adaptive_hash=" << adaptive_hash_switches
                << " pipelines=" << audit.pipelines
                << " stages=" << audit.stages
                << " granted_bytes=" << audit.granted_bytes
                << " spill_bytes=" << audit.spill_bytes
                << " materialized_bytes=" << audit.materialized_bytes;
    }
    if (!best.plan.empty() && (!options.audit || options.dump_plan)) {
      std::cout << ' ' << best.plan;
    }
    std::cout << '\n';
  }
  if (options.audit) {
    std::cout << "TPCDS_AUDIT_SUMMARY queries=" << audited_queries
              << " missing_pipeline=" << missing_pipeline_queries
              << " total_stages=" << total_stages
              << " max_stages=" << max_stages
              << " max_stages_query=" << max_stages_query
              << " max_granted_bytes=" << max_granted_bytes
              << " max_granted_query=" << max_granted_query
              << " total_spill_bytes=" << total_spill_bytes
              << " total_materialized_bytes=" << total_materialized_bytes
              << '\n';
  }
  std::cout << "TPCDS_TOTAL " << std::fixed << std::setprecision(1) << total_ms
            << " ms failed=" << failed << '\n';
  return failed == 0 ? 0 : 1;
}
