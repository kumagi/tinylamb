/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Native half of comparison/tpcds.py. Loading and JSON serialization are
// outside the Execute + Collect timing window. Input is a private, generated
// manifest, not SQL supplied by a network client.
#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/json_string.hpp"
#include "common/query_parallelism.hpp"
#include "database/database.hpp"
#include "expression/proto_text.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "type/date.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace {
using namespace tinylamb;

std::string Json(std::string_view text) {
  return json_text::EncodeJsonString(text);
}

bool DatabaseFilesExist(const std::filesystem::path& base) {
  const std::string prefix = base.string();
  if (std::filesystem::exists(prefix + ".db") ||
      std::filesystem::exists(prefix + ".db.lsm") ||
      std::filesystem::exists(prefix + ".db.blocks") ||
      std::filesystem::exists(prefix + ".db.tlcs") ||
      std::filesystem::exists(prefix + ".log") ||
      std::filesystem::exists(prefix + ".log.meta") ||
      std::filesystem::exists(prefix + ".last_checkpoint")) {
    return true;
  }
  const std::filesystem::path dir =
      base.has_parent_path() ? base.parent_path() : std::filesystem::path(".");
  const std::string fname = base.filename().string();
  const std::string log_prefix = fname + ".log.";
  const std::string db_lsm_prefix = fname + ".db.lsm.";
  const std::string db_blk_prefix = fname + ".db.blocks.";
  const std::string db_tlcs_prefix = fname + ".db.tlcs.";
  std::error_code ec;
  for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
    if (ec) {
      break;
    }
    const std::string name = entry.path().filename().string();
    if (name.starts_with(log_prefix) || name.starts_with(db_lsm_prefix) ||
        name.starts_with(db_blk_prefix) || name.starts_with(db_tlcs_prefix)) {
      return true;
    }
  }
  return false;
}

void RemoveDatabaseFiles(const std::filesystem::path& base) {
  const std::string prefix = base.string();
  std::error_code ignored;
  std::filesystem::remove(prefix + ".db", ignored);
  std::filesystem::remove(prefix + ".db.tmp", ignored);
  std::filesystem::remove(prefix + ".db.lsm", ignored);
  std::filesystem::remove(prefix + ".db.blocks", ignored);
  std::filesystem::remove(prefix + ".db.tlcs", ignored);
  std::filesystem::remove(prefix + ".log", ignored);
  std::filesystem::remove(prefix + ".log.meta", ignored);
  std::filesystem::remove(prefix + ".log.meta.tmp", ignored);
  std::filesystem::remove(prefix + ".last_checkpoint", ignored);
  const std::filesystem::path dir =
      base.has_parent_path() ? base.parent_path() : std::filesystem::path(".");
  const std::string fname = base.filename().string();
  const std::string log_prefix = fname + ".log.";
  const std::string lsm_prefix = fname + ".lsm.";
  const std::string blk_prefix = fname + ".blocks.";
  const std::string tlcs_prefix = fname + ".tlcs.";
  const std::string db_lsm_prefix = fname + ".db.lsm.";
  const std::string db_blk_prefix = fname + ".db.blocks.";
  const std::string db_tlcs_prefix = fname + ".db.tlcs.";
  std::error_code ec;
  for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
    if (ec) {
      break;
    }
    const std::string name = entry.path().filename().string();
    if (name.starts_with(log_prefix) || name.starts_with(lsm_prefix) ||
        name.starts_with(blk_prefix) || name.starts_with(tlcs_prefix) ||
        name.starts_with(db_lsm_prefix) || name.starts_with(db_blk_prefix) ||
        name.starts_with(db_tlcs_prefix)) {
      std::filesystem::remove(entry.path(), ignored);
    }
  }
}

void SplitInto(std::string_view line, std::vector<std::string_view>& fields) {
  fields.clear();
  size_t begin = 0;
  for (;;) {
    const size_t end = line.find('\t', begin);
    fields.push_back(
        line.substr(begin, end == std::string_view::npos ? end : end - begin));
    if (end == std::string_view::npos) {
      return;
    }
    begin = end + 1;
  }
}

std::vector<std::string_view> Split(std::string_view line) {
  std::vector<std::string_view> fields;
  SplitInto(line, fields);
  return fields;
}

template <class T>
T Number(std::string_view text) {
  T result{};
  auto [end, error] =
      std::from_chars(text.data(), text.data() + text.size(), result);
  if (error != std::errc() || end != text.data() + text.size()) {
    throw std::runtime_error("invalid number: " + std::string(text));
  }
  return result;
}

std::string Unhex(std::string_view text) {
  if (text.size() % 2 != 0) {
    throw std::runtime_error("odd hex string");
  }
  std::string out;
  out.reserve(text.size() / 2);
  for (size_t i = 0; i < text.size(); i += 2) {
    unsigned int byte{};
    auto [end, error] =
        std::from_chars(text.data() + i, text.data() + i + 2, byte, 16);
    if (error != std::errc() || end != text.data() + i + 2) {
      throw std::runtime_error("invalid hex string");
    }
    out += static_cast<char>(byte);
  }
  return out;
}

void Check(const Status& status) {
  if (status != Status::kSuccess) {
    throw std::runtime_error(status.GetMessage().empty() ? ToString(status)
                                                         : status.GetMessage());
  }
}

void Ddl(Database& db, std::string_view sql) {
  auto ctx = db.BeginContext();
  SqlEngine engine(db);
  auto result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    // Some DDL/parser routes return a Status without populating LastError();
    // fall back to the Status text so the failure is not an empty exception.
    const std::string message = engine.LastError().empty()
                                    ? (result.GetStatus().GetMessage().empty()
                                           ? ToString(result.GetStatus())
                                           : result.GetStatus().GetMessage())
                                    : engine.LastError();
    throw std::runtime_error(message);
  }
  result.Value().Drain();
  Check(result.Value().GetStatus());
  Check(ctx.PreCommit());
}

void Load(Database& db, const std::filesystem::path& directory,
          bool compact_after) {
  std::ifstream manifest(directory / "manifest.tsv");
  if (!manifest) {
    throw std::runtime_error("cannot read manifest");
  }
  std::vector<std::string> loaded_tables;
  std::vector<std::string_view> cells;
  std::string line;
  while (std::getline(manifest, line)) {
    const auto fields = Split(line);
    if (fields.size() != 4) {
      throw std::runtime_error("invalid manifest record");
    }
    const std::string table(fields[0]);
    const std::string kinds(fields[1]);
    const auto expected = Number<size_t>(fields[2]);
    Ddl(db, fields[3]);
    loaded_tables.push_back(table);
    std::ifstream input(directory / (table + ".tsv"));
    if (!input) {
      throw std::runtime_error("cannot read " + table);
    }
    auto ctx = db.BeginContext();
    auto found = db.GetTable(ctx, table);
    if (!found.HasValue()) {
      throw std::runtime_error("missing table " + table);
    }
    auto destination = std::move(found.Value());
    size_t count = 0;
    std::string record;
    while (std::getline(input, record)) {
      SplitInto(record, cells);
      if (cells.size() != kinds.size()) {
        throw std::runtime_error("field count: " + table);
      }
      std::vector<Value> values;
      values.reserve(cells.size());
      for (size_t i = 0; i < cells.size(); ++i) {
        if (cells[i] == "\\N") {
          values.emplace_back();
          continue;
        }
        switch (kinds[i]) {
          case 'I':
            values.emplace_back(Number<int64_t>(cells[i]));
            break;
          case 'F':
            values.emplace_back(Number<double>(cells[i]));
            break;
          case 'S': {
            std::string decoded = Unhex(cells[i]);
            const ValueType col_type = destination.GetSchema().GetColumn(i).Type();
            if (col_type == ValueType::kTimestamp || col_type == ValueType::kDatetime) {
              const auto nanos_opt = ParseTimestampTextNanos(decoded);
              if (!nanos_opt.has_value()) {
                throw std::runtime_error("invalid timestamp: " + decoded);
              }
              const platform::Int128 kNanosPerSec = 1000000000;
              platform::Int128 sec = *nanos_opt / kNanosPerSec;
              platform::Int128 rem = *nanos_opt % kNanosPerSec;
              if (rem < 0) {
                rem += kNanosPerSec;
                sec -= 1;
              }
              auto ts = TryMakeTimestamp(static_cast<int64_t>(sec),
                                         static_cast<int64_t>(rem));
              if (!ts.HasValue()) {
                throw std::runtime_error(ts.GetStatus().GetMessage());
              }
              values.push_back(col_type == ValueType::kTimestamp
                                   ? Value::Timestamp(ts.MoveValue())
                                   : Value::Datetime(ts.MoveValue()));
            } else {
              values.emplace_back(std::move(decoded));
            }
            break;
          }
          case 'D':
            values.push_back(Value::Date(cells[i]));
            break;
          default:
            throw std::runtime_error("unknown field kind");
        }
      }
      auto inserted = destination.Insert(ctx.txn_, Row(std::move(values)));
      if (!inserted.HasValue()) {
        throw std::runtime_error(inserted.GetStatus().GetMessage());
      }
      if (++count % 10000 == 0) {
        Check(ctx.PreCommit());
        if (count % 1000000 == 0) {
          std::cerr << "loading " << table << ' ' << count << '\n';
        }
        ctx = db.BeginContext();
        auto reopened = db.GetTable(ctx, table);
        if (!reopened.HasValue()) {
          throw std::runtime_error("reopen " + table);
        }
        destination = std::move(reopened.Value());
      }
    }
    if (!input.eof() || count != expected) {
      throw std::runtime_error("row count: " + table);
    }
    Check(ctx.PreCommit());
    std::cerr << "loaded " << table << ' ' << count << '\n';
  }
  if (!manifest.eof()) {
    throw std::runtime_error("manifest read failed");
  }
  if (compact_after) {
    for (const auto& table : loaded_tables) {
      auto ctx = db.BeginContext();
      Check(db.CompactTableToTlcs(ctx, table, /*write_checkpoint=*/false,
                                  /*refresh_statistics=*/false));
      Check(ctx.PreCommit());
      std::cerr << "compacted " << table << '\n';
    }
  }
  Ddl(db, "ANALYZE");
  if (compact_after) {
    Check(db.WriteCheckpoint().GetStatus());
    std::cerr << "checkpointed\n";
  }
}

void WriteValue(const Value& v) {
  if (v.IsNull()) {
    std::cout << "null";
  } else if (v.type == ValueType::kInt64) {
    std::cout << v.AsInt64();
  } else if (v.type == ValueType::kDouble) {
    const double x = v.AsDouble();
    if (std::isnan(x)) {
      std::cout << R"({"nonfinite":"nan"})";
    } else if (std::isinf(x)) {
      std::cout << "{\"nonfinite\":" << Json(x > 0 ? "inf" : "-inf") << '}';
    } else {
      std::cout << std::setprecision(17) << x;
    }
  } else if (v.type == ValueType::kVarChar) {
    std::cout << Json(v.AsStringView());
  } else {
    std::cout << Json(v.AsString());
  }
}

void Query(Database& db, std::string_view sql, bool profile) {
  auto ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  const auto before = SqlEngine::ThreadRuntimeStats();
  const auto begin = std::chrono::steady_clock::now();
  auto result = engine.Execute(ctx, sql);
  if (!result.HasValue()) {
    const std::string message = engine.LastError().empty()
                                    ? (result.GetStatus().GetMessage().empty()
                                           ? ToString(result.GetStatus())
                                           : result.GetStatus().GetMessage())
                                    : engine.LastError();
    throw std::runtime_error(message);
  }
  auto rows = result.Value().Collect();
  const double ms = std::chrono::duration<double, std::milli>(
                        std::chrono::steady_clock::now() - begin)
                        .count();
  Check(result.Value().GetStatus());
  Check(ctx.PreCommit());
  if (profile) {
    result.Value().Dump(std::cerr, 0);
  }
  const uint64_t prepare_ns = SqlEngine::ThreadRuntimeStats().prepare_ns;
  const double prepare_ms =
      prepare_ns >= before.prepare_ns
          ? static_cast<double>(prepare_ns - before.prepare_ns) / 1e6
          : 0.0;
  std::cout << "{\"ms\":" << std::setprecision(17) << ms
            << ",\"prepare_ms\":" << prepare_ms << ",\"rows\":[";
  bool first_row = true;
  for (const auto& row : rows) {
    if (!first_row) {
      std::cout << ',';
    }
    first_row = false;
    std::cout << '[';
    bool first_cell = true;
    for (const auto& value : row.values_) {
      if (!first_cell) {
        std::cout << ',';
      }
      first_cell = false;
      WriteValue(value);
    }
    std::cout << ']';
  }
  std::cout << "]}" << '\n';
}
}  // namespace

int main(int argc, char** argv) {
  const std::string_view mode = argc >= 3 ? std::string_view(argv[2]) : "";
  if (argc < 3 || argc > 6 ||
      (mode != "--load" && mode != "--load-compact" && mode != "--serve" &&
       mode != "--compact" && mode != "--compact-all") ||
      (mode == "--compact-all" && argc != 3) ||
      // Only --serve takes the optional threads / --profile arguments;
      // --load/--load-compact/--compact take exactly one operand.
      ((mode == "--load" || mode == "--load-compact" || mode == "--compact") &&
       argc != 4) ||
      (mode == "--serve" && argc == 6 &&
       std::string_view(argv[5]) != "--profile")) {
    std::cerr << "usage: tinylamb_tpcds_compare DB --load DATASET | DB "
                 "--load-compact DATASET | DB --compact TABLE | DB "
                 "--compact-all | DB --serve QUERY_DIR [THREADS] [--profile]\n";
    return 2;
  }
  try {
    // Match the comparison drivers' UTC session, independently of the
    // engine's GoogleSQL-compatible default or the host's TZ environment.
    tinylamb::SetDefaultTimeZone("UTC");
    const bool loading = mode == "--load" || mode == "--load-compact";
    const bool compacting = mode == "--compact";
    const bool compacting_all = mode == "--compact-all";
    const bool exists = DatabaseFilesExist(argv[1]);
    if (loading == exists) {
      throw std::runtime_error(loading ? "database already exists"
                                       : "database missing");
    }
    auto opened = Database::Create(argv[1]);
    if (!opened.HasValue()) {
      throw std::runtime_error(opened.GetStatus().GetMessage());
    }
    auto& db = *opened.Value();
    if (loading) {
      try {
        Load(db, argv[3], /*compact_after=*/mode == "--load-compact");
      } catch (...) {
        opened.Value().reset();
        RemoveDatabaseFiles(argv[1]);
        throw;
      }
    } else if (compacting) {
      auto ctx = db.BeginContext();
      Check(db.CompactTableToTlcs(ctx, argv[3]));
      Check(ctx.PreCommit());
      Ddl(db, "ANALYZE");
      Check(db.WriteCheckpoint().GetStatus());
      std::cerr << "compacted " << argv[3] << '\n';
    } else if (compacting_all) {
      std::vector<std::string> tables;
      {
        auto ctx = db.BeginContext();
        tables = db.ListTables(ctx);
        Check(ctx.PreCommit());
      }
      for (const std::string& table : tables) {
        const auto t0 = std::chrono::steady_clock::now();
        auto ctx = db.BeginContext();
        Check(db.CompactTableToTlcs(ctx, table, /*write_checkpoint=*/false,
                                    /*refresh_statistics=*/false));
        Check(ctx.PreCommit());
        const auto t1 = std::chrono::steady_clock::now();
        const double sec = std::chrono::duration<double>(t1 - t0).count();
        std::cerr << "compacted " << table << " in " << sec << "s\n";
      }
      Check(db.CompactAllTablesToTlcs());
      Ddl(db, "ANALYZE");
      Check(db.WriteCheckpoint().GetStatus());
      std::cerr << "compacted all (" << tables.size() << " tables)\n";
    } else {
      const size_t threads = argc >= 5 ? Number<size_t>(argv[4]) : 1;
      if (threads == 0) {
        throw std::runtime_error("threads must be positive");
      }
      std::atomic<size_t> active{1};
      ScopedQueryParallelismBudget budget(&active, threads);
      const bool profile =
          argc == 6 && std::string_view(argv[5]) == "--profile";
      SqlEngine::SetThreadRuntimeProfiling(profile);
      std::cout << "{\"ready\":true}" << '\n';
      std::string name;
      while (std::getline(std::cin, name)) {
        try {
          std::ifstream input(std::filesystem::path(argv[3]) / name);
          if (!input) {
            throw std::runtime_error("cannot read query " + name);
          }
          const std::string sql((std::istreambuf_iterator<char>(input)), {});
          if (profile) {
            std::cerr << "\nQUERY " << name << '\n';
          }
          Query(db, sql, profile);
        } catch (const std::exception& error) {
          std::cout << "{\"error\":" << Json(error.what()) << '}' << '\n';
        }
      }
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
