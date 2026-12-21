/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <optional>
#include <ratio>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "benchmark/tpch_queries.hpp"
#include "benchmark/tpch_standard_queries.hpp"
#include "common/constants.hpp"
#include "common/digest.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "executor/executor_base.hpp"
#include "query/sql_engine.hpp"
#include "table/table.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

#ifndef TINYLAMB_TPCH_DBGEN_EXECUTABLE
#define TINYLAMB_TPCH_DBGEN_EXECUTABLE "dbgen"
#endif

#ifndef TINYLAMB_TPCH_DBGEN_CONFIG
#define TINYLAMB_TPCH_DBGEN_CONFIG "."
#endif

#ifndef TINYLAMB_TPCH_DBGEN_COMMIT
#define TINYLAMB_TPCH_DBGEN_COMMIT "external"
#endif

namespace {

using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;

enum class FieldKind : std::uint8_t { kInteger, kNumeric, kString, kDate };

struct TableSpec {
  std::string_view name;
  std::string_view ddl;
  std::vector<FieldKind> fields;
  uint64_t sf1_rows;
  bool fixed_size{false};
};

const std::array<TableSpec, 8>& Tables() {
  static const std::array<TableSpec, 8> tables = {{
      {.name = "region",
       .ddl =
           "CREATE TABLE region (r_regionkey INT64, r_name STRING, r_comment "
           "STRING);",
       .fields = {FieldKind::kInteger, FieldKind::kString, FieldKind::kString},
       .sf1_rows = 5,
       .fixed_size = true},
      {.name = "nation",
       .ddl =
           "CREATE TABLE nation (n_nationkey INT64, n_name STRING, n_regionkey "
           "INT64, n_comment STRING);",
       .fields = {FieldKind::kInteger, FieldKind::kString, FieldKind::kInteger,
                  FieldKind::kString},
       .sf1_rows = 25,
       .fixed_size = true},
      {.name = "supplier",
       .ddl =
           "CREATE TABLE supplier (s_suppkey INT64, s_name STRING, s_address "
           "STRING, s_nationkey INT64, s_phone STRING, s_acctbal NUMERIC, "
           "s_comment STRING);",
       .fields = {FieldKind::kInteger, FieldKind::kString, FieldKind::kString,
                  FieldKind::kInteger, FieldKind::kString, FieldKind::kNumeric,
                  FieldKind::kString},
       .sf1_rows = 10000},
      {.name = "customer",
       .ddl =
           "CREATE TABLE customer (c_custkey INT64, c_name STRING, c_address "
           "STRING, c_nationkey INT64, c_phone STRING, c_acctbal NUMERIC, "
           "c_mktsegment STRING, c_comment STRING);",
       .fields = {FieldKind::kInteger, FieldKind::kString, FieldKind::kString,
                  FieldKind::kInteger, FieldKind::kString, FieldKind::kNumeric,
                  FieldKind::kString, FieldKind::kString},
       .sf1_rows = 150000},
      {.name = "part",
       .ddl =
           "CREATE TABLE part (p_partkey INT64, p_name STRING, p_mfgr STRING, "
           "p_brand STRING, p_type STRING, p_size INT64, p_container STRING, "
           "p_retailprice NUMERIC, p_comment STRING);",
       .fields = {FieldKind::kInteger, FieldKind::kString, FieldKind::kString,
                  FieldKind::kString, FieldKind::kString, FieldKind::kInteger,
                  FieldKind::kString, FieldKind::kNumeric, FieldKind::kString},
       .sf1_rows = 200000},
      {.name = "partsupp",
       .ddl = "CREATE TABLE partsupp (ps_partkey INT64, ps_suppkey INT64, "
              "ps_availqty INT64, ps_supplycost NUMERIC, ps_comment STRING);",
       .fields = {FieldKind::kInteger, FieldKind::kInteger, FieldKind::kInteger,
                  FieldKind::kNumeric, FieldKind::kString},
       .sf1_rows = 800000},
      {.name = "orders",
       .ddl = "CREATE TABLE orders (o_orderkey INT64, o_custkey INT64, "
              "o_orderstatus STRING, o_totalprice NUMERIC, o_orderdate DATE, "
              "o_orderpriority STRING, o_clerk STRING, o_shippriority INT64, "
              "o_comment STRING);",
       .fields = {FieldKind::kInteger, FieldKind::kInteger, FieldKind::kString,
                  FieldKind::kNumeric, FieldKind::kDate, FieldKind::kString,
                  FieldKind::kString, FieldKind::kInteger, FieldKind::kString},
       .sf1_rows = 1500000},
      {.name = "lineitem",
       .ddl = "CREATE TABLE lineitem (l_orderkey INT64, l_partkey INT64, "
              "l_suppkey INT64, l_linenumber INT64, l_quantity NUMERIC, "
              "l_extendedprice NUMERIC, l_discount NUMERIC, l_tax NUMERIC, "
              "l_returnflag STRING, l_linestatus STRING, l_shipdate DATE, "
              "l_commitdate DATE, l_receiptdate DATE, l_shipinstruct STRING, "
              "l_shipmode STRING, l_comment STRING);",
       .fields = {FieldKind::kInteger, FieldKind::kInteger, FieldKind::kInteger,
                  FieldKind::kInteger, FieldKind::kNumeric, FieldKind::kNumeric,
                  FieldKind::kNumeric, FieldKind::kNumeric, FieldKind::kString,
                  FieldKind::kString, FieldKind::kDate, FieldKind::kDate,
                  FieldKind::kDate, FieldKind::kString, FieldKind::kString,
                  FieldKind::kString},
       .sf1_rows = 6001215},
  }};
  return tables;
}

struct Options {
  fs::path database_path;
  fs::path data_dir;
  fs::path dbgen{TINYLAMB_TPCH_DBGEN_EXECUTABLE};
  fs::path dbgen_config{TINYLAMB_TPCH_DBGEN_CONFIG};
  double scale_factor{0};
  size_t batch_rows{50000};
  size_t load_workers{0};
  std::optional<size_t> query;
  bool force{false};
  bool reuse_database{false};
  bool generate_only{false};
  bool load_only{false};
  bool standard_tpch{false};
};

void Usage(std::ostream& output, std::string_view program) {
  output
      << "usage: " << program
      << " <new-database-path> --scale-factor SF [options]\n"
      << "  --scale-factor SF  DBGEN scale factor (SF1 is about 1 GB)\n"
      << "  --data-dir PATH    .tbl directory (default: <database>.tpch-data)\n"
      << "  --dbgen PATH       override the CMake-built DBGEN executable\n"
      << "  --dbgen-config DIR directory containing dists.dss\n"
      << "  --batch-rows N     rows per load transaction (default: 50000)\n"
      << "  --load-workers N   parallel table loaders (default: min(#tables, "
         "hardware concurrency))\n"
      << "  --query N          run only query 1..22\n"
      << "  --standard-tpch    use standard PK/FK/NOT NULL DDL and unmodified "
         "Q19/Q20/Q21\n"
      << "  --generate-only    stop after DBGEN and cardinality validation\n"
      << "  --load-only        stop after loading all eight tables\n"
      << "  --reuse-database   query an already loaded benchmark database\n"
      << "  --force            replace this benchmark database\n"
      << "  -h, --help         show this help message and exit\n";
}

template <typename Integer>
bool ParseInteger(std::string_view text, Integer* destination) {
  const char* begin = text.data();
  const char* end = begin + text.size();
  const auto [parsed, error] = std::from_chars(begin, end, *destination);
  return error == std::errc() && parsed == end;
}

bool ParseDouble(std::string_view text, double* destination) {
  const char* begin = text.data();
  const char* end = begin + text.size();
  const auto [parsed, error] = std::from_chars(begin, end, *destination);
  return error == std::errc() && parsed == end && std::isfinite(*destination);
}

enum class ParseStatus { kOk, kHelp, kError };

ParseStatus ParseOptions(int argc, char** argv, Options* options,
                         std::string* error) {
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (arg == "--help" || arg == "-h") {
      return ParseStatus::kHelp;
    }
  }
  if (argc < 2) {
    *error = "missing required <new-database-path>";
    return ParseStatus::kError;
  }
  const std::string_view first(argv[1]);
  if (first.empty()) {
    *error = "database path must not be empty";
    return ParseStatus::kError;
  }
  if (first.starts_with("-")) {
    *error = "expected <new-database-path>, got option: " + std::string(first);
    return ParseStatus::kError;
  }
  options->database_path = first;
  bool has_scale_factor = false;
  for (int i = 2; i < argc; ++i) {
    const std::string_view argument(argv[i]);
    if (argument == "--force") {
      options->force = true;
      continue;
    }
    if (argument == "--reuse-database") {
      options->reuse_database = true;
      continue;
    }
    if (argument == "--generate-only") {
      options->generate_only = true;
      continue;
    }
    if (argument == "--load-only") {
      options->load_only = true;
      continue;
    }
    if (argument == "--standard-tpch") {
      options->standard_tpch = true;
      continue;
    }
    const bool known_value_option =
        argument == "--scale-factor" || argument == "--sf" ||
        argument == "--data-dir" || argument == "--dbgen" ||
        argument == "--dbgen-config" || argument == "--batch-rows" ||
        argument == "--load-workers" || argument == "--query";
    if (!known_value_option) {
      *error = "unknown option: " + std::string(argument);
      return ParseStatus::kError;
    }
    if (i + 1 >= argc) {
      *error = "missing value for option: " + std::string(argument);
      return ParseStatus::kError;
    }
    const std::string_view value(argv[++i]);
    bool parsed = true;
    if (argument == "--scale-factor" || argument == "--sf") {
      has_scale_factor = true;
      parsed = ParseDouble(value, &options->scale_factor);
    } else if (argument == "--data-dir") {
      options->data_dir = value;
    } else if (argument == "--dbgen") {
      options->dbgen = value;
    } else if (argument == "--dbgen-config") {
      options->dbgen_config = value;
    } else if (argument == "--batch-rows") {
      parsed = ParseInteger(value, &options->batch_rows);
    } else if (argument == "--load-workers") {
      parsed = ParseInteger(value, &options->load_workers);
    } else if (argument == "--query") {
      size_t query = 0;
      parsed = ParseInteger(value, &query);
      if (parsed) {
        options->query = query;
      }
    }
    if (!parsed) {
      *error = "invalid value for " + std::string(argument) + ": " +
               std::string(value);
      return ParseStatus::kError;
    }
  }
  if (options->data_dir.empty()) {
    options->data_dir = options->database_path.string() + ".tpch-data";
  }
  if (!has_scale_factor) {
    *error = "missing required option: --scale-factor";
    return ParseStatus::kError;
  }
  if (!(options->scale_factor > 0)) {
    *error = "--scale-factor must be positive";
    return ParseStatus::kError;
  }
  if (options->batch_rows == 0) {
    *error = "--batch-rows must be positive";
    return ParseStatus::kError;
  }
  if (options->query && (*options->query < 1 || *options->query > 22)) {
    *error = "--query must be between 1 and 22 (got " +
             std::to_string(*options->query) + ")";
    return ParseStatus::kError;
  }
  if (options->generate_only && options->load_only) {
    *error = "--generate-only and --load-only cannot be combined";
    return ParseStatus::kError;
  }
  if (options->force && options->reuse_database) {
    *error = "--force and --reuse-database cannot be combined";
    return ParseStatus::kError;
  }
  return ParseStatus::kOk;
}

std::string ScaleText(double scale_factor) {
  std::ostringstream output;
  output << std::setprecision(15) << scale_factor;
  return output.str();
}

fs::path TablePath(const Options& options, std::string_view table) {
  return options.data_dir / (std::string(table) + ".tbl");
}

fs::path ManifestPath(const Options& options) {
  return options.data_dir / "tinylamb-tpch.manifest";
}

bool ReadManifestRowCounts(const Options& options,
                           std::vector<uint64_t>* row_counts) {
  std::ifstream manifest(ManifestPath(options));
  if (!manifest) {
    return false;
  }
  std::string key;
  double scale = 0;
  if (!(manifest >> key >> scale) || key != "scale_factor") {
    return false;
  }
  if (std::abs(scale - options.scale_factor) >
      1e-12 * std::max(1.0, std::abs(options.scale_factor))) {
    return false;
  }
  std::unordered_map<std::string, uint64_t> counts;
  while (manifest >> key) {
    if (key != "rows") {
      continue;
    }
    std::string table;
    uint64_t rows = 0;
    if (!(manifest >> table >> rows)) {
      return false;
    }
    counts.emplace(table, rows);
  }
  if (counts.size() != Tables().size()) {
    return false;
  }
  row_counts->clear();
  row_counts->reserve(Tables().size());
  for (const TableSpec& table : Tables()) {
    const auto found = counts.find(std::string(table.name));
    if (found == counts.end()) {
      return false;
    }
    row_counts->push_back(found->second);
  }
  return true;
}

void WriteManifestRowCounts(const Options& options,
                            const std::vector<uint64_t>& row_counts) {
  std::ifstream existing(ManifestPath(options));
  std::ostringstream prior;
  prior << existing.rdbuf();
  std::ofstream manifest(ManifestPath(options), std::ios::trunc);
  manifest << prior.str();
  for (size_t i = 0; i < Tables().size(); ++i) {
    manifest << "rows " << Tables()[i].name << ' ' << row_counts[i] << '\n';
  }
  // Mirror GenerateData(): a short write (e.g. ENOSPC) must not leave a
  // truncated manifest that looks like a valid one on the next load.
  if (!manifest) {
    std::cerr << "failed to write " << ManifestPath(options) << '\n';
    std::abort();
  }
}

std::optional<fs::path> ResolveExecutable(const fs::path& requested) {
  std::error_code ec;
  const auto regular_file = [&](const fs::path& candidate) {
    ec.clear();
    return fs::is_regular_file(candidate, ec) && !ec;
  };
  if (requested.has_parent_path() || requested.is_absolute()) {
    return regular_file(requested) ? std::optional<fs::path>(requested)
                                   : std::nullopt;
  }
  const char* path_env = ::tinylamb::platform::GetEnv("PATH");
  if (path_env == nullptr) {
    return std::nullopt;
  }
#ifdef _WIN32
  constexpr char kPathSeparator = ';';
#else
  constexpr char kPathSeparator = ':';
#endif
  const std::string_view path(path_env);
  size_t begin = 0;
  while (begin <= path.size()) {
    const size_t end = path.find(kPathSeparator, begin);
    const std::string_view entry =
        path.substr(begin, end == std::string_view::npos ? path.size() - begin
                                                         : end - begin);
    const fs::path directory =
        entry.empty() ? fs::current_path() : fs::path(entry);
    fs::path candidate = directory / requested;
    if (regular_file(candidate)) {
      return candidate;
    }
    if (end == std::string_view::npos) {
      break;
    }
    begin = end + 1;
  }
  return std::nullopt;
}

std::optional<std::string> HashFileSha256Hex(const fs::path& path) {
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    return std::nullopt;
  }
  tinylamb::digest::Sha256 hasher;
  std::array<char, 65536> buffer{};
  while (
      input.read(buffer.data(), static_cast<std::streamsize>(buffer.size())) ||
      input.gcount() > 0) {
    hasher.Update(
        std::string_view(buffer.data(), static_cast<size_t>(input.gcount())));
  }
  if (input.bad()) {
    return std::nullopt;
  }
  return tinylamb::digest::ToHex(hasher.Finalize());
}

struct DbgenFingerprint {
  std::string dbgen_sha256;
  std::string dists_sha256;
};

std::optional<DbgenFingerprint> ComputeDbgenFingerprint(
    const Options& options) {
  const std::optional<fs::path> resolved_dbgen =
      ResolveExecutable(options.dbgen);
  if (!resolved_dbgen.has_value()) {
    return std::nullopt;
  }
  const std::optional<std::string> dbgen_sha256 =
      HashFileSha256Hex(*resolved_dbgen);
  if (!dbgen_sha256.has_value()) {
    return std::nullopt;
  }
  const std::optional<std::string> dists_sha256 =
      HashFileSha256Hex(options.dbgen_config / "dists.dss");
  if (!dists_sha256.has_value()) {
    return std::nullopt;
  }
  return DbgenFingerprint{
      .dbgen_sha256 = *dbgen_sha256,
      .dists_sha256 = *dists_sha256,
  };
}

bool ExistingDataMatches(const Options& options) {
  std::ifstream manifest(ManifestPath(options));
  std::string key;
  double scale = 0;
  if (!(manifest >> key >> scale) || key != "scale_factor") {
    return false;
  }
  if (std::abs(scale - options.scale_factor) >
      1e-12 * std::max(1.0, std::abs(options.scale_factor))) {
    return false;
  }
  // The manifest records which DBGEN binary and dists.dss produced the .tbl
  // files; reusing data generated by a different pinned commit, binary, or
  // distribution table would silently break benchmark comparability. Manifests
  // written before these fields existed fail the check and require removing
  // the stale directory or choosing a new --data-dir (GenerateData refuses to
  // overwrite existing .tbl files).
  std::string commit_key;
  std::string commit;
  if (!(manifest >> commit_key >> commit) || commit_key != "dbgen_commit" ||
      commit != TINYLAMB_TPCH_DBGEN_COMMIT) {
    return false;
  }
  const std::optional<DbgenFingerprint> fingerprint =
      ComputeDbgenFingerprint(options);
  if (!fingerprint.has_value()) {
    return false;
  }
  std::string dbgen_hash_key;
  std::string dbgen_hash;
  if (!(manifest >> dbgen_hash_key >> dbgen_hash) ||
      dbgen_hash_key != "dbgen_sha256" ||
      dbgen_hash != fingerprint->dbgen_sha256) {
    return false;
  }
  std::string dists_hash_key;
  std::string dists_hash;
  if (!(manifest >> dists_hash_key >> dists_hash) ||
      dists_hash_key != "dists_sha256" ||
      dists_hash != fingerprint->dists_sha256) {
    return false;
  }
  return std::ranges::all_of(Tables(), [&](const TableSpec& table) {
    return fs::is_regular_file(TablePath(options, table.name));
  });
}

bool GenerateData(const Options& options, std::string* error) {
  if (ExistingDataMatches(options)) {
    std::cout << "data_generation=reused\n";
    return true;
  }
  std::error_code filesystem_error;
  fs::create_directories(options.data_dir, filesystem_error);
  if (filesystem_error) {
    *error = "cannot create data directory: " + filesystem_error.message();
    return false;
  }
  for (const TableSpec& table : Tables()) {
    if (fs::exists(TablePath(options, table.name))) {
      *error =
          "data directory contains .tbl files for a different, unrecorded, or "
          "outdated scale/dbgen/dists.dss; remove them or choose another "
          "--data-dir";
      return false;
    }
  }
  const std::optional<fs::path> resolved_dbgen =
      ResolveExecutable(options.dbgen);
  if (!resolved_dbgen.has_value()) {
    *error = "DBGEN executable not found: " + options.dbgen.string();
    return false;
  }
  const fs::path dists_path = options.dbgen_config / "dists.dss";
  if (!fs::is_regular_file(dists_path)) {
    *error = "dists.dss not found under: " + options.dbgen_config.string();
    return false;
  }
  const std::optional<std::string> dbgen_sha256 =
      HashFileSha256Hex(*resolved_dbgen);
  if (!dbgen_sha256.has_value()) {
    *error = "cannot hash DBGEN executable: " + resolved_dbgen->string();
    return false;
  }
  const std::optional<std::string> dists_sha256 = HashFileSha256Hex(dists_path);
  if (!dists_sha256.has_value()) {
    *error = "cannot hash dists.dss: " + dists_path.string();
    return false;
  }

  const fs::path executable = fs::absolute(*resolved_dbgen);
  const std::string data_dir = fs::absolute(options.data_dir).string();
  const std::string config_dir = fs::absolute(options.dbgen_config).string();
  const std::string scale = ScaleText(options.scale_factor);
  std::string spawn_error;
  const int rc =
      tinylamb::platform::RunProcess(executable, {"-q", "-f", "-s", scale},
                                     {{"DSS_PATH", data_dir},
                                      {"DSS_CONFIG", config_dir},
                                      {"DSS_DIST", "dists.dss"}},
                                     &spawn_error);
  if (rc != 0) {
    *error = spawn_error.empty()
                 ? ("DBGEN failed with status " + std::to_string(rc))
                 : spawn_error;
    return false;
  }
  for (const TableSpec& table : Tables()) {
    std::error_code chmod_error;
    fs::permissions(TablePath(options, table.name),
                    fs::perms::owner_read | fs::perms::owner_write |
                        fs::perms::group_read | fs::perms::others_read,
                    fs::perm_options::add, chmod_error);
    if (chmod_error) {
      std::cerr << "warning: cannot set permissions on "
                << TablePath(options, table.name) << ": "
                << chmod_error.message() << '\n';
    }
  }
  std::ofstream manifest(ManifestPath(options), std::ios::trunc);
  manifest << "scale_factor " << std::setprecision(17) << options.scale_factor
           << '\n'
           << "dbgen_commit " << TINYLAMB_TPCH_DBGEN_COMMIT << '\n'
           << "dbgen_sha256 " << *dbgen_sha256 << '\n'
           << "dists_sha256 " << *dists_sha256 << '\n';
  if (!manifest) {
    *error = "cannot write data manifest";
    return false;
  }
  std::cout << "data_generation=generated\n";
  return true;
}

uint64_t CountLines(const fs::path& path) {
  std::ifstream input(path);
  if (!input) {
    throw std::runtime_error("cannot read " + path.string());
  }
  uint64_t rows = 0;
  std::string line;
  while (std::getline(input, line)) {
    ++rows;
  }
  return rows;
}

uint64_t ScaledRows(uint64_t sf1_rows, double scale_factor) {
  // Match DBGEN's exact scaling rules: fractional scale factors < 1.0 scale in
  // per-mille increments (clamped to >= 1 row), while scale factors >= 1.0
  // truncate to an integer factor.
  if (scale_factor < 1.0) {
    const auto per_mille =
        static_cast<uint64_t>(static_cast<int>(1000.0 * scale_factor));
    const uint64_t scaled = (sf1_rows * per_mille) / 1000;
    return scaled > 0 ? scaled : 1;
  }
  const auto integer_sf =
      static_cast<uint64_t>(static_cast<long>(scale_factor));
  return sf1_rows * integer_sf;
}

bool ValidateGeneratedData(const Options& options,
                           std::vector<uint64_t>* row_counts,
                           std::string* error) {
  row_counts->clear();
  row_counts->reserve(Tables().size());
  uint64_t order_rows = 0;
  for (const TableSpec& table : Tables()) {
    const uint64_t rows = CountLines(TablePath(options, table.name));
    row_counts->push_back(rows);
    std::cout << "generated_rows." << table.name << '=' << rows << '\n';
    if (table.name == "orders") {
      order_rows = rows;
    }
    if (table.name == "lineitem") {
      if (options.scale_factor == 1.0 && rows != table.sf1_rows) {
        *error = "lineitem cardinality does not match DBGEN SF1";
        return false;
      }
      if (rows < order_rows || rows > order_rows * 7) {
        *error = "lineitem cardinality is outside the TPC-H 1..7/order bound";
        return false;
      }
      continue;
    }
    const uint64_t expected =
        table.fixed_size ? table.sf1_rows
                         : ScaledRows(table.sf1_rows, options.scale_factor);
    if (rows != expected) {
      *error = std::string(table.name) + " cardinality " +
               std::to_string(rows) + " != expected " +
               std::to_string(expected);
      return false;
    }
  }
  return true;
}

bool RunSql(tinylamb::Database& database, tinylamb::TransactionContext& context,
            std::string_view sql, std::string* error) {
  tinylamb::SqlEngine engine(database);
  tinylamb::StatusOr<tinylamb::QueryResult> result =
      engine.Execute(context, sql);
  if (!result.HasValue()) {
    *error = engine.LastError();
    return false;
  }
  result.Value().Drain();
  if (const tinylamb::Status status = result.Value().GetStatus();
      status != tinylamb::Status::kSuccess) {
    *error = status.GetMessage();
    return false;
  }
  return true;
}

bool CreateSchema(tinylamb::Database& database, bool standard_tpch,
                  std::string* error) {
  static_assert(tinylamb::kTpchStandardDdl.size() == 8);
  tinylamb::TransactionContext context = database.BeginContext();
  for (size_t i = 0; i < Tables().size(); ++i) {
    const std::string_view ddl =
        standard_tpch ? tinylamb::kTpchStandardDdl[i] : Tables()[i].ddl;
    if (!RunSql(database, context, ddl, error)) {
      const tinylamb::Status abort_status = context.Abort();
      static_cast<void>(abort_status);
      return false;
    }
  }
  if (context.PreCommit() != tinylamb::Status::kSuccess) {
    *error = "schema transaction failed";
    return false;
  }
  return true;
}

std::vector<std::string_view> SplitFields(std::string_view line) {
  std::vector<std::string_view> fields;
  size_t begin = 0;
  while (begin < line.size()) {
    const size_t end = line.find('|', begin);
    if (end == std::string_view::npos) {
      fields.push_back(line.substr(begin));
      break;
    }
    fields.push_back(line.substr(begin, end - begin));
    begin = end + 1;
  }
  return fields;
}

bool ParseRow(std::string_view line, const TableSpec& table, tinylamb::Row* row,
              std::string* error) {
  const std::vector<std::string_view> fields = SplitFields(line);
  if (fields.size() != table.fields.size()) {
    *error = std::string(table.name) + " field count " +
             std::to_string(fields.size()) +
             " != " + std::to_string(table.fields.size());
    return false;
  }
  std::vector<tinylamb::Value> values;
  values.reserve(fields.size());
  for (size_t i = 0; i < fields.size(); ++i) {
    switch (table.fields[i]) {
      case FieldKind::kInteger: {
        int64_t value = 0;
        if (!ParseInteger(fields[i], &value)) {
          *error = std::string(table.name) + " invalid integer at column " +
                   std::to_string(i + 1);
          return false;
        }
        values.emplace_back(value);
        break;
      }
      case FieldKind::kNumeric: {
        tinylamb::StatusOr<tinylamb::Numeric128> numeric =
            tinylamb::Numeric128::Parse(fields[i],
                                        tinylamb::Numeric128::kDefaultPrecision,
                                        tinylamb::Numeric128::kDefaultScale);
        if (!numeric.HasValue()) {
          *error = std::string(table.name) + " invalid numeric at column " +
                   std::to_string(i + 1) + ": " +
                   numeric.GetStatus().GetMessage();
          return false;
        }
        values.push_back(tinylamb::Value::Numeric(numeric.MoveValue()));
        break;
      }
      case FieldKind::kString:
        values.emplace_back(std::string(fields[i]));
        break;
      case FieldKind::kDate: {
        tinylamb::StatusOr<tinylamb::Value> date =
            tinylamb::Value::TryDate(fields[i]);
        if (!date.HasValue()) {
          *error = std::string(table.name) + " invalid date at column " +
                   std::to_string(i + 1) + ": " + date.GetStatus().GetMessage();
          return false;
        }
        values.push_back(date.MoveValue());
        break;
      }
    }
  }
  *row = tinylamb::Row(std::move(values));
  return true;
}

bool LoadTable(tinylamb::Database& database, const Options& options,
               const TableSpec& table, uint64_t expected_rows,
               std::string* error, std::mutex* output_mutex = nullptr) {
  std::ifstream input(TablePath(options, table.name));
  if (!input) {
    *error = "cannot open " + TablePath(options, table.name).string();
    return false;
  }
  // Database::BeginContext() and Database::GetTable() are internally
  // synchronized (TransactionManager::Begin and table_incarnations_mu_), and
  // each parallel worker loads a distinct table into its own context.
  tinylamb::TransactionContext context = database.BeginContext();
  tinylamb::StatusOr<tinylamb::Table> found =
      database.GetTable(context, table.name);
  if (!found.HasValue()) {
    *error = "cannot open table " + std::string(table.name);
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  tinylamb::Table destination = std::move(found.Value());
  uint64_t rows = 0;
  size_t in_transaction = 0;
  std::string line;
  auto emit = [&](std::string_view message) {
    if (output_mutex == nullptr) {
      std::cout << message << '\n';
      return;
    }
    std::scoped_lock lock(*output_mutex);
    std::cout << message << '\n';
  };
  while (std::getline(input, line)) {
    tinylamb::Row row;
    if (!ParseRow(line, table, &row, error)) {
      const tinylamb::Status abort_status = context.Abort();
      static_cast<void>(abort_status);
      return false;
    }
    const tinylamb::StatusOr<tinylamb::RowPosition> insert_result =
        destination.Insert(context.txn_, row);
    if (!insert_result.HasValue()) {
      *error = "insert failed for " + std::string(table.name) +
               " at input row " + std::to_string(rows + 1) + ": " +
               std::string(ToString(insert_result.GetStatus()));
      const tinylamb::Status abort_status = context.Abort();
      static_cast<void>(abort_status);
      return false;
    }
    ++rows;
    ++in_transaction;
    if (in_transaction == options.batch_rows) {
      if (context.PreCommit() != tinylamb::Status::kSuccess) {
        *error = "load commit failed for " + std::string(table.name);
        return false;
      }
      context = database.BeginContext();
      auto reopened = database.GetTable(context, table.name);
      if (!reopened.HasValue()) {
        *error = "cannot reopen table " + std::string(table.name) + ": " +
                 reopened.GetStatus().GetMessage();
        const tinylamb::Status abort_status = context.Abort();
        static_cast<void>(abort_status);
        return false;
      }
      destination = reopened.MoveValue();
      in_transaction = 0;
      if (rows % 100000 == 0 || rows == expected_rows) {
        emit("load_progress." + std::string(table.name) + '=' +
             std::to_string(rows) + '/' + std::to_string(expected_rows));
      }
    }
  }
  if (context.PreCommit() != tinylamb::Status::kSuccess) {
    *error = "final load commit failed for " + std::string(table.name);
    return false;
  }
  if (rows != expected_rows) {
    *error = "loaded row count changed for " + std::string(table.name);
    return false;
  }
  emit("loaded_rows." + std::string(table.name) + '=' + std::to_string(rows));
  return true;
}

size_t ResolveLoadWorkers(const Options& options) {
  if (options.load_workers > 0) {
    return std::min(options.load_workers, Tables().size());
  }
  const size_t hardware =
      std::max<size_t>(1, std::thread::hardware_concurrency());
  return std::min(Tables().size(), hardware);
}

bool LoadAllTables(tinylamb::Database& database, const Options& options,
                   const std::vector<uint64_t>& row_counts,
                   std::string* error) {
  const size_t workers = ResolveLoadWorkers(options);
  std::cout << "load_workers=" << workers << '\n';

  std::mutex output_mutex;
  std::mutex error_mutex;
  std::atomic<bool> failed{false};
  std::string first_error;
  std::vector<double> seconds(Tables().size(), 0.0);
  std::atomic<size_t> next_table{0};

  auto worker = [&]() {
    while (!failed.load(std::memory_order_relaxed)) {
      const size_t index = next_table.fetch_add(1, std::memory_order_relaxed);
      if (index >= Tables().size()) {
        return;
      }
      const Clock::time_point begin = Clock::now();
      std::string local_error;
      bool loaded = false;
      try {
        loaded = LoadTable(database, options, Tables()[index],
                           row_counts[index], &local_error, &output_mutex);
      } catch (const std::exception& exception) {
        local_error =
            std::string(Tables()[index].name) + ": " + exception.what();
      } catch (...) {
        local_error = std::string(Tables()[index].name) + ": unknown exception";
      }
      if (!loaded) {
        failed.store(true, std::memory_order_relaxed);
        std::scoped_lock lock(error_mutex);
        if (first_error.empty()) {
          first_error = std::move(local_error);
        }
        return;
      }
      seconds[index] =
          std::chrono::duration<double>(Clock::now() - begin).count();
    }
  };

  std::vector<std::thread> threads;
  try {
    threads.reserve(workers);
    for (size_t i = 0; i < workers; ++i) {
      threads.emplace_back(worker);
    }
  } catch (const std::exception& exception) {
    failed.store(true, std::memory_order_relaxed);
    std::scoped_lock lock(error_mutex);
    if (first_error.empty()) {
      first_error =
          std::string("failed to start load worker: ") + exception.what();
    }
  } catch (...) {
    failed.store(true, std::memory_order_relaxed);
    std::scoped_lock lock(error_mutex);
    if (first_error.empty()) {
      first_error = "failed to start load worker: unknown exception";
    }
  }
  for (std::thread& thread : threads) {
    if (thread.joinable()) {
      thread.join();
    }
  }

  if (failed.load(std::memory_order_relaxed)) {
    *error = first_error.empty() ? "parallel load failed" : first_error;
    return false;
  }
  for (size_t i = 0; i < Tables().size(); ++i) {
    std::cout << "load_seconds." << Tables()[i].name << '=' << seconds[i]
              << '\n';
  }
  return true;
}

bool DatabaseFilesExist(const fs::path& base) {
  const std::string prefix = base.string();
  if (fs::exists(prefix + ".db") || fs::exists(prefix + ".db.tmp") ||
      fs::exists(prefix + ".db.lsm") || fs::exists(prefix + ".db.blocks") ||
      fs::exists(prefix + ".db.tlcs") || fs::exists(prefix + ".log") ||
      fs::exists(prefix + ".log.meta") ||
      fs::exists(prefix + ".log.meta.tmp") ||
      fs::exists(prefix + ".last_checkpoint")) {
    return true;
  }
  const fs::path dir =
      base.has_parent_path() ? base.parent_path() : fs::path(".");
  const std::string fname = base.filename().string();
  const std::string log_prefix = fname + ".log.";
  const std::string lsm_prefix = fname + ".lsm.";
  const std::string blk_prefix = fname + ".blocks.";
  const std::string tlcs_prefix = fname + ".tlcs.";
  const std::string db_lsm_prefix = fname + ".db.lsm.";
  const std::string db_blk_prefix = fname + ".db.blocks.";
  const std::string db_tlcs_prefix = fname + ".db.tlcs.";
  std::error_code ec;
  for (const auto& entry : fs::directory_iterator(dir, ec)) {
    if (ec) {
      break;
    }
    const std::string name = entry.path().filename().string();
    if (name.starts_with(log_prefix) || name.starts_with(lsm_prefix) ||
        name.starts_with(blk_prefix) || name.starts_with(tlcs_prefix) ||
        name.starts_with(db_lsm_prefix) || name.starts_with(db_blk_prefix) ||
        name.starts_with(db_tlcs_prefix)) {
      return true;
    }
  }
  return false;
}

bool RemoveDatabaseFiles(const fs::path& base, std::string* error) {
  auto remove_one = [&](const fs::path& p) -> bool {
    std::error_code ec;
    fs::remove(p, ec);
    if (ec) {
      if (error != nullptr) {
        *error = "failed to remove " + p.string() + ": " + ec.message();
      }
      return false;
    }
    return true;
  };
  const std::string prefix = base.string();
  for (const char* suffix :
       {".db", ".db.tmp", ".db.lsm", ".db.blocks", ".db.tlcs", ".log",
        ".log.meta", ".log.meta.tmp", ".last_checkpoint"}) {
    if (!remove_one(prefix + suffix)) {
      return false;
    }
  }
  const fs::path dir =
      base.has_parent_path() ? base.parent_path() : fs::path(".");
  const std::string fname = base.filename().string();
  const std::string log_prefix = fname + ".log.";
  const std::string lsm_prefix = fname + ".lsm.";
  const std::string blk_prefix = fname + ".blocks.";
  const std::string tlcs_prefix = fname + ".tlcs.";
  const std::string db_lsm_prefix = fname + ".db.lsm.";
  const std::string db_blk_prefix = fname + ".db.blocks.";
  const std::string db_tlcs_prefix = fname + ".db.tlcs.";
  std::error_code ec;
  std::vector<fs::path> companions;
  for (const auto& entry : fs::directory_iterator(dir, ec)) {
    if (ec) {
      if (error != nullptr) {
        *error = "failed to scan " + dir.string() + ": " + ec.message();
      }
      return false;
    }
    const std::string name = entry.path().filename().string();
    if (name.starts_with(log_prefix) || name.starts_with(lsm_prefix) ||
        name.starts_with(blk_prefix) || name.starts_with(tlcs_prefix) ||
        name.starts_with(db_lsm_prefix) || name.starts_with(db_blk_prefix) ||
        name.starts_with(db_tlcs_prefix)) {
      companions.push_back(entry.path());
    }
  }
  return std::ranges::all_of(companions, remove_one);
}

struct QueryProfile {
  size_t query{0};
  size_t rows{0};
  double milliseconds{0};
  std::string plan;
};

bool ValidateReusedDatabase(tinylamb::Database& database,
                            const Options& options,
                            const std::vector<uint64_t>& expected_row_counts,
                            std::string* error) {
  if (expected_row_counts.size() != Tables().size()) {
    *error = "expected row counts do not match TPC-H table list";
    return false;
  }
  tinylamb::TransactionContext context = database.BeginReadOnlyContext();
  tinylamb::SqlEngine engine(database);
  const auto abort_validation = [&] {
    if (const auto status = context.Abort();
        status != tinylamb::Status::kSuccess) {
      error->append(". Rollback failed: ").append(tinylamb::ToString(status));
    }
    return false;
  };
  for (size_t i = 0; i < Tables().size(); ++i) {
    const TableSpec& spec = Tables()[i];
    const std::string table_name(spec.name);
    tinylamb::StatusOr<tinylamb::Table> table_or =
        database.GetTable(context, spec.name);
    if (!table_or.HasValue()) {
      *error = "reused database validation failed for table '" + table_name +
               "': " + table_or.GetStatus().GetMessage();
      return abort_validation();
    }
    const bool has_not_null =
        table_or.Value().GetSchema().ColumnCount() > 0 &&
        table_or.Value().GetSchema().GetColumn(0).IsNotNull();
    if (has_not_null != options.standard_tpch) {
      *error = "reused database schema for table '" + table_name +
               "' does not match " +
               (options.standard_tpch ? "--standard-tpch" : "default") +
               " variant";
      return abort_validation();
    }
    const std::string sql = "SELECT COUNT(*) FROM " + table_name + ";";
    tinylamb::StatusOr<tinylamb::QueryResult> result =
        engine.Execute(context, sql);
    if (!result.HasValue()) {
      *error = "reused database validation failed for table '" + table_name +
               "': " +
               (engine.LastError().empty() ? result.GetStatus().GetMessage()
                                           : engine.LastError());
      return abort_validation();
    }
    std::optional<int64_t> actual_rows;
    result.Value().ForEach([&](const tinylamb::Row& row) {
      if (row.Count() >= 1 && row[0].type == tinylamb::ValueType::kInt64) {
        actual_rows = row[0].value.int_value;
      }
    });
    if (const tinylamb::Status status = result.Value().GetStatus();
        status != tinylamb::Status::kSuccess) {
      *error = "reused database validation failed for table '" + table_name +
               "': " + status.GetMessage();
      return abort_validation();
    }
    if (!actual_rows.has_value() || *actual_rows < 0) {
      *error = "reused database validation failed for table '" + table_name +
               "': unexpected COUNT(*) result";
      return abort_validation();
    }
    if (std::cmp_not_equal(*actual_rows, expected_row_counts[i])) {
      std::ostringstream message;
      message << "reused database does not match scale_factor="
              << ScaleText(options.scale_factor) << ": table '" << table_name
              << "' has " << *actual_rows << " rows, expected "
              << expected_row_counts[i];
      *error = message.str();
      return abort_validation();
    }
  }
  if (context.PreCommit() != tinylamb::Status::kSuccess) {
    *error = "reused database validation read transaction failed";
    return false;
  }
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
  size_t tables = 0;
  result.Value().ForEach([&](const tinylamb::Row& row) {
    ++tables;
    if (row.Count() >= 3) {
      std::cout << "analyze." << row[1] << '=' << row[2] << '\n';
    }
  });
  if (const tinylamb::Status status = result.Value().GetStatus();
      status != tinylamb::Status::kSuccess) {
    *error = "ANALYZE failed: " + status.GetMessage();
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  if (context.PreCommit() != tinylamb::Status::kSuccess) {
    *error = "ANALYZE commit failed";
    return false;
  }
  std::cout << "analyze_tables=" << tables << '\n';
  return true;
}

bool RunQuery(tinylamb::Database& database, size_t query, double scale_factor,
              bool standard_tpch, QueryProfile* profile, std::string* error) {
  tinylamb::TransactionContext context = database.BeginReadOnlyContext();
  tinylamb::SqlEngine engine(database);
  const std::string sql =
      standard_tpch ? tinylamb::TpchStandardQueryText(query - 1, scale_factor)
                    : tinylamb::TpchBenchmarkQueryText(query - 1, scale_factor);
  const Clock::time_point begin = Clock::now();
  tinylamb::StatusOr<tinylamb::QueryResult> result =
      engine.Execute(context, sql);
  if (!result.HasValue()) {
    *error = "Q" + std::to_string(query) + ": " + engine.LastError();
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  size_t rows = 0;
  try {
    rows = result.Value().Drain();
  } catch (const std::exception& exception) {
    *error = "Q" + std::to_string(query) + ": " + exception.what();
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  } catch (...) {
    *error = "Q" + std::to_string(query) + ": unknown exception while draining";
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  if (const tinylamb::Status status = result.Value().GetStatus();
      status != tinylamb::Status::kSuccess) {
    *error = "Q" + std::to_string(query) + ": " + status.GetMessage();
    static_cast<void>(
        context.Abort());  // NOLINT(bugprone-unused-return-value): best-effort
                           // rollback preserves the primary error.
    return false;
  }
  const double milliseconds =
      std::chrono::duration<double, std::milli>(Clock::now() - begin).count();
  std::ostringstream plan;
  result.Value().Dump(plan, 0);
  if (context.PreCommit() != tinylamb::Status::kSuccess) {
    *error = "Q" + std::to_string(query) + ": read transaction failed";
    return false;
  }
  *profile = {.query = query,
              .rows = rows,
              .milliseconds = milliseconds,
              .plan = plan.str()};
  std::cout << "TPCH_PROFILE Q" << query << ' ' << milliseconds
            << " ms rows=" << rows << ' ' << profile->plan << '\n';
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  const std::string_view program =
      argc == 0 ? "tinylamb_tpch_benchmark" : argv[0];
  Options options;
  std::string parse_error;
  const ParseStatus parse_status =
      ParseOptions(argc, argv, &options, &parse_error);
  if (parse_status == ParseStatus::kHelp) {
    Usage(std::cout, program);
    return 0;
  }
  if (parse_status == ParseStatus::kError) {
    std::cerr << "error: " << parse_error << '\n';
    Usage(std::cerr, program);
    return 2;
  }

  std::cout << "benchmark=tinylamb_tpch\n"
            << "scale_factor=" << ScaleText(options.scale_factor) << '\n'
            << "database=" << options.database_path << '\n'
            << "data_dir=" << options.data_dir << '\n'
            << "dbgen=" << options.dbgen << '\n'
            << "official_sf="
            << (options.scale_factor == 1 || options.scale_factor == 10 ||
                        options.scale_factor == 30 ||
                        options.scale_factor == 100 ||
                        options.scale_factor == 300 ||
                        options.scale_factor == 1000 ||
                        options.scale_factor == 3000 ||
                        options.scale_factor == 10000 ||
                        options.scale_factor == 30000 ||
                        options.scale_factor == 100000
                    ? "true"
                    : "false")
            << '\n';
  if (options.standard_tpch) {
    std::cout << "variant=standard\n";
  }

  std::string error;
  const Clock::time_point generation_begin = Clock::now();
  if (!GenerateData(options, &error)) {
    std::cerr << "generation failed: " << error << '\n';
    return 1;
  }
  std::vector<uint64_t> row_counts;
  if (options.reuse_database || ExistingDataMatches(options)) {
    if (!ReadManifestRowCounts(options, &row_counts)) {
      try {
        if (!ValidateGeneratedData(options, &row_counts, &error)) {
          std::cerr << "data validation failed: " << error << '\n';
          return 1;
        }
        WriteManifestRowCounts(options, row_counts);
      } catch (const std::exception& exception) {
        std::cerr << "data validation failed: " << exception.what() << '\n';
        return 1;
      }
    }
  } else {
    try {
      if (!ValidateGeneratedData(options, &row_counts, &error)) {
        std::cerr << "data validation failed: " << error << '\n';
        return 1;
      }
      WriteManifestRowCounts(options, row_counts);
    } catch (const std::exception& exception) {
      std::cerr << "data validation failed: " << exception.what() << '\n';
      return 1;
    }
  }
  std::cout
      << "generation_seconds="
      << std::chrono::duration<double>(Clock::now() - generation_begin).count()
      << '\n';
  if (options.generate_only) {
    return 0;
  }

  const bool database_exists = DatabaseFilesExist(options.database_path);
  if (options.reuse_database && !database_exists) {
    std::cerr << "--reuse-database requires an existing database\n";
    return 1;
  }
  if (database_exists && !options.reuse_database) {
    if (!options.force) {
      std::cerr << "database already exists; use a new path or --force\n";
      return 1;
    }
    std::string remove_error;
    if (!RemoveDatabaseFiles(options.database_path, &remove_error)) {
      std::cerr << remove_error << '\n';
      return 1;
    }
  }

  // Cap query working memory so join/agg/sort spill before the host thrashes.
  if (::tinylamb::platform::GetEnv("TINYLAMB_QUERY_MEMORY_BYTES") == nullptr) {
    tinylamb::platform::SetEnv("TINYLAMB_QUERY_MEMORY_BYTES", "8589934592",
                               0);  // 8 GiB
  }
  const Clock::time_point load_begin = Clock::now();
  auto database_or_status =
      tinylamb::Database::Create(options.database_path.string());
  if (!database_or_status.HasValue()) {
    std::cerr << "failed to open database " << options.database_path << ": "
              << database_or_status.GetStatus() << '\n';
    return 1;
  }
  tinylamb::Database& database = *database_or_status.Value();
  if (!options.reuse_database) {
    if (!CreateSchema(database, options.standard_tpch, &error)) {
      std::cerr << "schema initialization failed: " << error << '\n';
      return 1;
    }
    if (!LoadAllTables(database, options, row_counts, &error)) {
      std::cerr << "load failed: " << error << '\n';
      return 1;
    }
  } else if (!ValidateReusedDatabase(database, options, row_counts, &error)) {
    std::cerr << "reuse validation failed: " << error << '\n';
    return 1;
  }
  std::cout << (options.reuse_database ? "database_open_seconds="
                                       : "load_seconds.total=")
            << std::chrono::duration<double>(Clock::now() - load_begin).count()
            << '\n';
  if (options.load_only) {
    return 0;
  }

  // Always refresh statistics before measurement so EXPLAIN/costing and
  // Hybrid vs in-memory join choice see real cardinalities (including
  // --reuse-database runs that skipped the load path).  TINYLAMB_SKIP_ANALYZE=1
  // keeps persisted statistics when a profiling run must not fold the
  // ANALYZE cost into the collected window.
  if (::tinylamb::platform::GetEnv("TINYLAMB_SKIP_ANALYZE") == nullptr) {
    const Clock::time_point analyze_begin = Clock::now();
    if (!AnalyzeAllTables(database, &error)) {
      std::cerr << "ANALYZE failed: " << error << '\n';
      return 1;
    }
    std::cout
        << "analyze_seconds="
        << std::chrono::duration<double>(Clock::now() - analyze_begin).count()
        << '\n';
  }

  std::vector<QueryProfile> profiles;
  const size_t first_query = options.query.value_or(1);
  const size_t last_query = options.query.value_or(22);
  bool any_failed = false;
  for (size_t query = first_query; query <= last_query; ++query) {
    QueryProfile profile;
    if (!RunQuery(database, query, options.scale_factor, options.standard_tpch,
                  &profile, &error)) {
      std::cerr << "query failed: " << error << '\n';
      any_failed = true;
      continue;
    }
    profiles.push_back(std::move(profile));
  }
  std::ranges::sort(profiles, std::greater{}, &QueryProfile::milliseconds);
  std::cout << "TPCH_SLOWEST_FIRST\n";
  for (const QueryProfile& profile : profiles) {
    std::cout << "Q" << profile.query << ' ' << profile.milliseconds
              << " ms rows=" << profile.rows << '\n';
  }
  return any_failed ? 1 : 0;
}
