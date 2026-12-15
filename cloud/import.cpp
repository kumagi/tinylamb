// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "common/scope_exit.hpp"
#include "database/database.hpp"
#include "table/tlcs_import.hpp"
#include "type/date.hpp"

namespace fs = std::filesystem;

namespace tinylamb {
namespace {

bool Identifier(std::string_view s) {
  return !s.empty() &&
         s.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") ==
             std::string_view::npos;
}

template <class T>
bool Parse(std::string_view field, T& result) {
  const auto [ptr, ec] =
      std::from_chars(field.data(), field.data() + field.size(), result);
  return ec == std::errc{} && ptr == field.data() + field.size();
}

Status AppendField(std::string_view field, ValueType type, ImportColumn& dest) {
  if (type == ValueType::kVarChar) {
    if (field.size() > std::numeric_limits<bin_size_t>::max()) {
      return Status::kTooBigData;
    }
    dest.bytes.insert(dest.bytes.end(), field.begin(), field.end());
    dest.ends.push_back(static_cast<uint32_t>(dest.bytes.size()));
    return Status::kSuccess;
  }
  int64_t word = 0;
  double d = 0.0;
  if (type == ValueType::kDate) {
    ASSIGN_OR_RETURN(int64_t, days, TryParseDateDays(field));
    word = days;
  } else if (type == ValueType::kDouble && Parse(field, d) &&
             std::isfinite(d)) {
    word = std::bit_cast<int64_t>(d);
  } else if (type != ValueType::kInt64 || !Parse(field, word)) {
    return Status::kInvalidArgument;
  }
  dest.words.push_back(word);
  return Status::kSuccess;
}

Status ReadBlock(const std::pair<std::string, uint32_t>& range,
                 const Schema& schema, ImportBlock& block) {
  const auto& [text, rows] = range;
  const size_t ncols = schema.ColumnCount();
  block.rows = rows;
  block.columns.resize(ncols);
  for (size_t c = 0; c < ncols; ++c) {
    auto& col = block.columns[c];
    schema.GetColumn(c).Type() == ValueType::kVarChar ? col.ends.reserve(rows)
                                                      : col.words.reserve(rows);
  }
  uint32_t r = 0;
  for (std::string_view rest(text); !rest.empty(); ++r) {
    const size_t lf = rest.find('\n');
    std::string_view line = rest.substr(0, lf);
    rest = lf == std::string_view::npos ? "" : rest.substr(lf + 1);
    for (size_t c = 0; c < ncols; ++c) {
      const size_t sep = line.find('|');
      const bool has_sep = sep != std::string_view::npos;
      if ((c + 1 == ncols) == has_sep) {
        return Status::kInvalidArgument;
      }
      RETURN_IF_FAIL(AppendField(line.substr(0, sep),
                                 schema.GetColumn(c).Type(), block.columns[c]));
      if (has_sep) {
        line.remove_prefix(sep + 1);
      }
    }
  }
  return r == rows ? Status::kSuccess : Status::kInvalidArgument;
}

Status LoadTable(Database& db, const fs::path& input, const Schema& schema,
                 uint64_t expected, size_t jobs) {
  {
    auto ctx = db.BeginContext();
    RETURN_IF_FAIL(db.CreateTable(ctx, schema).GetStatus());
    RETURN_IF_FAIL(ctx.PreCommit());
  }
  std::ifstream file(input, std::ios::binary);
  if (!file) {
    return Status::kIOError;
  }
  constexpr size_t kChunkBytes = size_t{4} << 20;
  constexpr int kBufBytes = 1 << 20;
  std::vector<char> buffer(kBufBytes);
  std::string_view unread;
  std::vector<std::pair<std::string, uint32_t>> ranges;
  uint64_t total = 0;
  size_t wave_first = 0;
  auto prepare = [&](size_t first, size_t capacity) -> StatusOr<size_t> {
    ranges.clear();
    wave_first = first;
    while (ranges.size() < capacity) {
      std::string text;
      uint32_t rows = 0;
      bool terminated = true;
      while (rows < RowPage::kMaxColumnarRows &&
             (!terminated || text.size() < kChunkBytes)) {
        if (unread.empty()) {
          file.read(buffer.data(), kBufBytes);
          if (file.bad() || (!file && !file.eof())) {
            return Status::kIOError;
          }
          unread = {buffer.data(), static_cast<size_t>(file.gcount())};
          if (unread.empty()) {
            if (!terminated || total != expected) {
              return Status::kInvalidArgument;
            }
            break;
          }
        }
        const size_t lf = unread.find('\n');
        terminated = lf != std::string_view::npos;
        const size_t n = terminated ? lf + 1 : unread.size();
        text.append(unread.substr(0, n));
        unread.remove_prefix(n);
        if (terminated) {
          if (total++ == expected) {
            return Status::kInvalidArgument;
          }
          ++rows;
        }
      }
      if (rows == 0) {
        break;
      }
      ranges.emplace_back(std::move(text), rows);
    }
    return ranges.size();
  };
  auto read = [&](size_t i, ImportBlock& block) {
    return ReadBlock(ranges[i - wave_first], schema, block);
  };
  TlcsImportSource chunks{
      .blocks = UINT32_MAX, .workers = jobs, .read = read, .prepare = prepare};
  auto ctx = db.BeginContext();
  RETURN_IF_FAIL(db.ImportOfflineTable(ctx, schema.Name(), chunks));
  return ctx.PreCommit();
}

Status Build(const fs::path& input, const fs::path& output, size_t jobs) {
  std::ifstream spec(input / "schema.txt");
  if (!spec) {
    return Status::kIOError;
  }
  ASSIGN_OR_RETURN(std::unique_ptr<Database>, db,
                   Database::Create((output / "data").string()));
  constexpr std::array<ValueType, 4> kTypes = {
      ValueType::kInt64, ValueType::kDouble, ValueType::kVarChar,
      ValueType::kDate};
  std::string line;
  size_t tables = 0;
  while (std::getline(spec, line)) {
    std::istringstream fields(line);
    std::string name, count, column, kind;
    uint64_t expected = 0;
    if (!(fields >> name >> count) || !Identifier(name) ||
        !Parse(count, expected)) {
      return Status::kInvalidArgument;
    }
    std::vector<Column> columns;
    std::unordered_set<std::string> names;
    while (fields >> column) {
      if (!(fields >> kind) || !Identifier(column) ||
          !names.insert(column).second || kind.size() != 1) {
        return Status::kInvalidArgument;
      }
      const size_t k = std::string_view("IFSD").find(kind[0]);
      if (k == std::string_view::npos) {
        return Status::kInvalidArgument;
      }
      columns.emplace_back(std::string_view(column), kTypes[k]);
      if (kTypes[k] == ValueType::kVarChar) {
        columns.back().SetTextDomain(TextDomain::kString);
      }
    }
    if (columns.empty() || columns.size() > Schema::kMaxColumns) {
      return Status::kInvalidArgument;
    }
    RETURN_IF_FAIL(LoadTable(*db, input / (name + ".tbl"),
                             Schema(name, std::move(columns)), expected, jobs));
    ++tables;
  }
  if (spec.bad() || tables == 0) {
    return Status::kInvalidArgument;
  }
  return db->WriteCheckpoint(false).GetStatus();
}

}  // namespace
}  // namespace tinylamb

int main(int argc, char** argv) {
  size_t jobs = 1;
  if (argc == 5 && std::string_view(argv[1]) == "--jobs" &&
      tinylamb::Parse(argv[2], jobs) && jobs >= 1 && jobs <= 64) {
    argv += 2;
    argc -= 2;
  }
  if (argc != 3) {
    std::cerr
        << "usage: tinylamb_import [--jobs 1..64] INPUT_DIR NEW_IMAGE_DIR\n";
    return 2;
  }
  const fs::path output(argv[2]), staging(output.string() + ".building");
  auto fail = [](const auto& msg) {
    std::cerr << msg << '\n';
    return 1;
  };
  try {
    if (output.filename().empty() || fs::exists(output) ||
        !fs::create_directory(staging)) {
      return fail("output or staging directory already exists or is invalid");
    }
    std::error_code ec;
    tinylamb::ScopeExit cleanup([&] { fs::remove_all(staging, ec); });
    if (auto status = tinylamb::Build(argv[1], staging, jobs); !status.ok()) {
      return fail(status);
    }
    // Reserve the name without replacing any concurrent creator's image.
    if (!fs::create_directory(output)) {
      return fail("output directory already exists");
    }
    tinylamb::ScopeExit reserved([&] { fs::remove(output, ec); });
    fs::rename(staging, output);
    reserved.Release();
    cleanup.Release();
    return 0;
  } catch (const std::exception& e) {
    return fail(e.what());
  }
}
