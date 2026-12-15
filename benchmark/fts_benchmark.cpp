/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Full-text search experiment driver (docs/FulltextSearch.md, 実験計画).
//
//   tinylamb_fts_benchmark [--rows N] [--rows-per-commit K] [--repeat R]
//                          [--db PREFIX] [--keep] [--like]
//
// Loads a synthetic Japanese corpus into a table with a search index, takes a
// checkpoint and reports ingest time, posting count and on-disk LSM bytes,
// then times SEARCH_SUBSTRING queries with the index path and with the full
// scan (TINYLAMB_DISABLE_SEARCH_INDEX) and checks both return the same rows.
// The corpus is deterministic, so runs of different builds are comparable.

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "common/fulltext_analyzer.hpp"
#include "common/platform/process.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"

namespace {

using Clock = std::chrono::steady_clock;

std::string Utf8(uint32_t code) {
  std::string out;
  out += static_cast<char>(0xE0 | (code >> 12));
  out += static_cast<char>(0x80 | ((code >> 6) & 0x3F));
  out += static_cast<char>(0x80 | (code & 0x3F));
  return out;
}

class Corpus {
 public:
  explicit Corpus(uint64_t seed) : rng_(seed) {
    for (uint32_t c = 0x3041; c < 0x3097; ++c) {
      kana_.push_back(Utf8(c));
    }
    for (uint32_t c = 0x30A1; c < 0x30F7; ++c) {
      kana_.push_back(Utf8(c));
    }
    for (uint32_t c = 0; c < 2000; ++c) {
      cjk_.push_back(Utf8(0x4E00 + c));
    }
  }

  // ~200 characters: kana-heavy words, common CJK, occasional ASCII words.
  std::string Body() {
    static const std::vector<std::string> kWords{
        "disk", "timeout", "error", "query", "index", "tinylamb", "search"};
    std::string body;
    size_t characters = 0;
    while (characters < 200) {
      if (Uniform(100) < 5) {
        const std::string& word = kWords[Uniform(kWords.size())];
        body += word;
        characters += word.size();
      } else {
        const size_t n = 2 + Uniform(11);
        for (size_t i = 0; i < n; ++i) {
          // Zipf-ish CJK: low code points are much more common.
          if (Uniform(100) < 60) {
            body += kana_[Uniform(kana_.size())];
          } else {
            const auto rank = static_cast<size_t>(
                std::pow(static_cast<double>(Uniform(1000000)) / 1e6, 3.0) *
                static_cast<double>(cjk_.size()));
            body += cjk_[std::min(rank, cjk_.size() - 1)];
          }
        }
        characters += n;
      }
      switch (Uniform(3)) {
        case 0:
          body += "\xE3\x80\x80";
          break;
        case 1:
          body += " ";
          break;
        default:
          break;
      }
      ++characters;
    }
    return body;
  }

  size_t Uniform(size_t n) {
    return std::uniform_int_distribution<size_t>(0, n - 1)(rng_);
  }

 private:
  std::mt19937_64 rng_;
  std::vector<std::string> kana_;
  std::vector<std::string> cjk_;
};

struct Options {
  size_t rows = 20000;
  size_t rows_per_commit = 100;
  size_t repeat = 5;
  std::string db = "fts_bench";
  bool keep = false;
  bool like = false;  // time `body LIKE '%text%'` instead
  std::string only;   // run only queries with this label (profiling)
};

std::vector<tinylamb::Row> Run(tinylamb::SqlEngine& engine,
                               tinylamb::TransactionContext& ctx,
                               const std::string& sql) {
  auto prepared = engine.Prepare(ctx, sql);
  if (!prepared.HasValue()) {
    throw std::runtime_error("failed: " + sql.substr(0, 120) + ": " +
                             prepared.GetStatus().GetMessage());
  }
  std::vector<tinylamb::Row> rows;
  tinylamb::Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
    row = tinylamb::Row();
  }
  if (prepared.Value()->GetStatus() != tinylamb::Status::kSuccess) {
    throw std::runtime_error("failed: " + sql.substr(0, 120) + ": " +
                             prepared.Value()->GetStatus().GetMessage());
  }
  return rows;
}

uint64_t LsmBytes(const std::string& prefix) {
  uint64_t bytes = 0;
  std::error_code ec;
  const std::string base = std::filesystem::path(prefix).filename().string();
  const auto dir = std::filesystem::path(prefix).parent_path().empty()
                       ? std::filesystem::path(".")
                       : std::filesystem::path(prefix).parent_path();
  for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
    const std::string name = entry.path().filename().string();
    if (name.starts_with(base) && name.find(".lsm") != std::string::npos &&
        entry.is_regular_file(ec)) {
      bytes += entry.file_size(ec);
    }
  }
  return bytes;
}

// A substring of `units` characters (no separator) taken from `body`.
std::string SubTerm(Corpus& corpus, const std::string& body, size_t units) {
  for (int attempt = 0; attempt < 100; ++attempt) {
    std::vector<size_t> starts;
    for (size_t pos = 0; pos < body.size();
         pos += tinylamb::fulltext::UnitLength(body, pos)) {
      starts.push_back(pos);
    }
    starts.push_back(body.size());
    if (starts.size() <= units) {
      return {};
    }
    const size_t first = corpus.Uniform(starts.size() - units);
    const std::string term =
        body.substr(starts[first], starts[first + units] - starts[first]);
    if (tinylamb::fulltext::SplitTerms(term).size() == 1 &&
        tinylamb::fulltext::SplitTerms(term)[0].size() == term.size()) {
      return term;
    }
  }
  return {};
}

bool ParseSizeT(std::string_view text, size_t* out) {
  if (text.empty()) {
    return false;
  }
  size_t val = 0;
  const char* begin = text.data();
  const char* end = begin + text.size();
  const auto [ptr, ec] = std::from_chars(begin, end, val);
  if (ec != std::errc() || ptr != end) {
    return false;
  }
  *out = val;
  return true;
}

void PrintUsage(std::ostream& out) {
  out << "usage: tinylamb_fts_benchmark [--rows N] [--rows-per-commit N] "
         "[--repeat N] [--db PATH] [--keep] [--like] [--only NAME]\n";
}

}  // namespace

int main(int argc, char** argv) try {
  Options options;
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (arg == "--help" || arg == "-h") {
      PrintUsage(std::cout);
      return 0;
    }
    const auto next = [&]() -> std::optional<std::string_view> {
      if (i + 1 >= argc) {
        return std::nullopt;
      }
      return std::string_view(argv[++i]);
    };
    if (arg == "--rows") {
      const auto v = next();
      if (!v || !ParseSizeT(*v, &options.rows)) {
        std::cerr << "invalid --rows\n";
        return 2;
      }
    } else if (arg == "--rows-per-commit") {
      const auto v = next();
      if (!v || !ParseSizeT(*v, &options.rows_per_commit) ||
          options.rows_per_commit == 0) {
        std::cerr << "invalid --rows-per-commit (must be >= 1)\n";
        return 2;
      }
    } else if (arg == "--repeat") {
      const auto v = next();
      if (!v || !ParseSizeT(*v, &options.repeat) || options.repeat == 0) {
        std::cerr << "invalid --repeat (must be >= 1)\n";
        return 2;
      }
    } else if (arg == "--db") {
      const auto v = next();
      if (!v || v->empty()) {
        std::cerr << "missing --db value\n";
        return 2;
      }
      options.db = std::string(*v);
    } else if (arg == "--keep") {
      options.keep = true;
    } else if (arg == "--like") {
      options.like = true;
    } else if (arg == "--only") {
      const auto v = next();
      if (!v || v->empty()) {
        std::cerr << "missing or empty --only value\n";
        return 2;
      }
      options.only = std::string(*v);
    } else {
      std::cerr << "unknown argument " << arg << "\n";
      PrintUsage(std::cerr);
      return 2;
    }
  }
  if (!options.only.empty()) {
    constexpr std::array<std::string_view, 7> kKnownLabels = {
        "ascii-word", "absent", "1-char",    "2-char",
        "3-char",     "6-char", "2+2-terms",
    };
    bool known = false;
    for (const std::string_view label : kKnownLabels) {
      if (options.only == label) {
        known = true;
        break;
      }
    }
    if (!known) {
      std::cerr << "unknown --only label: " << options.only << "\n";
      return 2;
    }
  }
  auto database_or = tinylamb::Database::Create(options.db);
  if (!database_or.HasValue()) {
    std::cerr << "cannot create database\n";
    return 1;
  }
  std::unique_ptr<tinylamb::Database> database = database_or.MoveValue();
  struct DbCleanupGuard {
    tinylamb::Database* db = nullptr;
    bool keep = false;
    DbCleanupGuard(tinylamb::Database* d, bool k) : db(d), keep(k) {}
    DbCleanupGuard(const DbCleanupGuard&) = delete;
    DbCleanupGuard& operator=(const DbCleanupGuard&) = delete;
    DbCleanupGuard(DbCleanupGuard&&) = delete;
    DbCleanupGuard& operator=(DbCleanupGuard&&) = delete;
    ~DbCleanupGuard() {
      if (db != nullptr && !keep) {
        db->DeleteAll();
      }
    }
  };
  const DbCleanupGuard db_cleanup(database.get(), options.keep);
  tinylamb::SqlEngine engine(*database);
  {
    tinylamb::TransactionContext ctx = database->BeginContext();
    Run(engine, ctx,
        "CREATE TABLE docs (id INT64 PRIMARY KEY, body STRING(MAX));");
    Run(engine, ctx, "CREATE SEARCH INDEX docs_body ON docs(body);");
    if (ctx.PreCommit() != tinylamb::Status::kSuccess) {
      return 1;
    }
  }

  Corpus corpus(20261206);
  std::vector<std::string> samples;
  uint64_t postings = 0;
  uint64_t body_bytes = 0;
  const auto ingest_begin = Clock::now();
  for (size_t next_id = 0; next_id < options.rows;) {
    tinylamb::TransactionContext ctx = database->BeginContext();
    std::string sql = "INSERT INTO docs VALUES ";
    const size_t n = std::min(options.rows_per_commit, options.rows - next_id);
    for (size_t i = 0; i < n; ++i) {
      std::string body = corpus.Body();
      postings += tinylamb::fulltext::BodyBigrams(body).size();
      body_bytes += body.size();
      if (samples.size() < 64 && corpus.Uniform((options.rows / 64) + 1) == 0) {
        samples.push_back(body);
      }
      sql += (i == 0 ? "(" : ", (") + std::to_string(next_id + i) + ", '" +
             body + "')";
    }
    Run(engine, ctx, sql + ";");
    if (ctx.PreCommit() != tinylamb::Status::kSuccess) {
      std::cerr << "commit failed\n";
      return 1;
    }
    next_id += n;
  }
  const double ingest_s =
      std::chrono::duration<double>(Clock::now() - ingest_begin).count();
  const auto ckpt_begin = Clock::now();
  if (!database->WriteCheckpoint(false).HasValue()) {
    std::cerr << "checkpoint failed\n";
    return 1;
  }
  const double ckpt_s =
      std::chrono::duration<double>(Clock::now() - ckpt_begin).count();
  const uint64_t lsm_bytes = LsmBytes(options.db);
  std::cout << std::fixed << std::setprecision(3);
  std::cout << "rows=" << options.rows
            << " rows_per_commit=" << options.rows_per_commit
            << " body_bytes=" << body_bytes << " postings=" << postings
            << "\ningest_s=" << ingest_s << " checkpoint_s=" << ckpt_s
            << " lsm_bytes=" << lsm_bytes << " lsm_bytes_per_posting="
            << static_cast<double>(lsm_bytes) /
                   static_cast<double>(std::max<uint64_t>(postings, 1))
            << " lsm_bytes_per_body_byte="
            << static_cast<double>(lsm_bytes) /
                   static_cast<double>(std::max<uint64_t>(body_bytes, 1))
            << "\n";

  if (samples.empty()) {
    samples.push_back(corpus.Body());
  }
  struct Query {
    std::string label;
    std::string text;
  };
  std::vector<Query> queries{{"ascii-word", "timeout"}, {"absent", "ゟゟ"}};
  for (const size_t units : {1, 2, 3, 6}) {
    for (int k = 0; k < 3; ++k) {
      const std::string& body = samples[corpus.Uniform(samples.size())];
      const std::string term = SubTerm(corpus, body, units);
      if (!term.empty()) {
        queries.push_back({std::to_string(units) + "-char", term});
      }
    }
  }
  for (int k = 0; k < 3; ++k) {
    const std::string& body = samples[corpus.Uniform(samples.size())];
    const std::string a = SubTerm(corpus, body, 2);
    const std::string b = SubTerm(corpus, body, 2);
    if (!a.empty() && !b.empty()) {
      std::string term = a;
      term.append("\xE3\x80\x80").append(b);
      queries.push_back({"2+2-terms", std::move(term)});
    }
  }

  {
    // Row statistics let a LIKE judge its candidate share of the table.
    tinylamb::TransactionContext ctx = database->BeginContext();
    Run(engine, ctx, "ANALYZE docs;");
    if (const auto status = ctx.PreCommit();
        status != tinylamb::Status::kSuccess) {
      throw std::runtime_error(tinylamb::ToString(status));
    }
  }
  std::cout << "label\tmatches\tindex_ms_p50\tscan_ms_p50\tspeedup\t"
               "postings\tcandidates\tposting_ms\tfetch_ms\tquery\n";
  const auto field = [](const std::string& text, const std::string& name) {
    const size_t at = text.find(name + "=");
    if (at == std::string::npos) {
      return std::string("-");
    }
    const size_t begin = at + name.size() + 1;
    const size_t end = text.find_first_of(",) \n", begin);
    return text.substr(begin, end - begin);
  };
  size_t executed_queries = 0;
  for (const Query& query : queries) {
    if (!options.only.empty() && query.label != options.only) {
      continue;
    }
    ++executed_queries;
    // --like times `body LIKE '%text%'` instead: the same index path with
    // the LIKE rechecked. Its scan column is the relational route's full
    // scan, since a search-indexed LIKE is routed there either way.
    const std::string sql =
        options.like
            ? "SELECT id FROM docs WHERE body LIKE '%" + query.text + "%'"
            : "SELECT id FROM docs WHERE SEARCH_SUBSTRING(body, '" +
                  query.text + "')";
    std::vector<double> index_ms;
    std::vector<double> scan_ms;
    size_t matches = 0;
    std::vector<int64_t> expected_ids;
    bool have_expected = false;
    auto extract_sorted_ids = [](const std::vector<tinylamb::Row>& rows,
                                 std::vector<int64_t>* ids,
                                 std::string* error) -> bool {
      ids->clear();
      ids->reserve(rows.size());
      for (size_t i = 0; i < rows.size(); ++i) {
        const tinylamb::Row& row = rows[i];
        if (row.values_.size() != 1 ||
            row.values_[0].type != tinylamb::ValueType::kInt64) {
          *error = "row " + std::to_string(i) +
                   " has unexpected shape/type (columns=" +
                   std::to_string(row.values_.size()) + ")";
          return false;
        }
        ids->push_back(row.values_[0].value.int_value);
      }
      std::ranges::sort(*ids);
      return true;
    };
    for (size_t r = 0; r < options.repeat; ++r) {
      for (const bool use_index : {true, false}) {
        const int changed =
            use_index
                ? tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_SEARCH_INDEX")
                : tinylamb::platform::SetEnv("TINYLAMB_DISABLE_SEARCH_INDEX",
                                             "1");
        if (changed != 0) {
          throw std::runtime_error("could not set search index mode");
        }
        tinylamb::TransactionContext ctx = database->BeginContext();
        const auto begin = Clock::now();
        const auto rows = Run(engine, ctx, sql);
        const double ms =
            std::chrono::duration<double, std::milli>(Clock::now() - begin)
                .count();
        (use_index ? index_ms : scan_ms).push_back(ms);
        std::vector<int64_t> ids;
        std::string extract_error;
        if (!extract_sorted_ids(rows, &ids, &extract_error)) {
          std::cerr << "INVALID RESULT for " << query.text << " ("
                    << (use_index ? "index" : "scan") << " rep " << r
                    << "): " << extract_error << "\n";
          return 1;
        }
        if (!have_expected) {
          expected_ids = std::move(ids);
          matches = expected_ids.size();
          have_expected = true;
        } else if (ids != expected_ids) {
          std::cerr << "MISMATCH for " << query.text << ": expected "
                    << expected_ids.size() << " rows, got " << ids.size()
                    << " (" << (use_index ? "index" : "scan") << " rep " << r
                    << ")\n";
          return 1;
        }
        if (const auto status = ctx.PreCommit();
            status != tinylamb::Status::kSuccess) {
          throw std::runtime_error(tinylamb::ToString(status));
        }
      }
    }
    if (tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_SEARCH_INDEX") != 0) {
      throw std::runtime_error("could not enable the search index");
    }
    const auto p50 = [](std::vector<double> v) {
      std::ranges::sort(v);
      return v[v.size() / 2];
    };
    const double i50 = p50(index_ms);
    const double s50 = p50(scan_ms);
    std::string explain;
    {
      tinylamb::TransactionContext ctx = database->BeginContext();
      for (const tinylamb::Row& row :
           Run(engine, ctx, "EXPLAIN ANALYZE " + sql)) {
        for (const tinylamb::Value& value : row.values_) {
          if (value.type == tinylamb::ValueType::kVarChar) {
            explain += value.value.varchar_value;
            explain += "\n";
          }
        }
      }
      if (const auto status = ctx.PreCommit();
          status != tinylamb::Status::kSuccess) {
        throw std::runtime_error(tinylamb::ToString(status));
      }
    }
    std::cout << query.label << "\t" << matches << "\t" << i50 << "\t" << s50
              << "\t" << s50 / i50 << "\t"
              << field(explain, "search_index_postings") << "\t"
              << field(explain, "search_index_candidates") << "\t"
              << field(explain, "search_index_posting_ms") << "\t"
              << field(explain, "search_index_fetch_ms") << "\t" << query.text
              << "\n";
  }
  if (!options.only.empty() && executed_queries == 0) {
    std::cerr << "no queries matched --only " << options.only << "\n";
    return 2;
  }
  return 0;
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
