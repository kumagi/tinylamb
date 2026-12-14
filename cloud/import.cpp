// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>

#include "database/database.hpp"
#include "table/tlcs_import.hpp"
#include "type/date.hpp"

namespace tinylamb {
namespace {
namespace fs = std::filesystem;

bool Identifier(const std::string& s) {
  return !s.empty() &&
         s.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") ==
             std::string::npos;
}

template <class T>
bool Parse(std::string_view field, T& result) {
  const auto [ptr, ec] =
      std::from_chars(field.data(), field.data() + field.size(), result);
  return ec == std::errc{} && ptr == field.data() + field.size();
}

StatusOr<Value> Cell(std::string_view field, ValueType type) {
  switch (type) {
    case ValueType::kVarChar:
      return Value(std::string(field));
    case ValueType::kDate:
      return Value::TryDate(field);
    case ValueType::kInt64: {
      int64_t value = 0;
      if (Parse(field, value)) {
        return Value(value);
      }
      break;
    }
    case ValueType::kDouble: {
      double value = 0.0;
      if (Parse(field, value) && std::isfinite(value)) {
        return Value(value);
      }
      break;
    }
    default:
      break;
  }
  return Status::kInvalidArgument;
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
  if (type == ValueType::kInt64) {
    if (!Parse(field, word)) {
      return Status::kInvalidArgument;
    }
  } else if (type == ValueType::kDouble) {
    double value = 0.0;
    if (!Parse(field, value) || !std::isfinite(value)) {
      return Status::kInvalidArgument;
    }
    word = std::bit_cast<int64_t>(value);
  } else {
    ASSIGN_OR_RETURN(int64_t, days, TryParseDateDays(field));
    word = days;
  }
  dest.words.push_back(word);
  return Status::kSuccess;
}

struct InputRange {
  std::string text;
  uint64_t first_row;
  uint32_t rows;
};

Status ReadBlock(const InputRange& range, const Schema& schema,
                 ImportBlock& block) {
  block.rows = range.rows;
  block.columns.resize(schema.ColumnCount());
  for (size_t c = 0; c < block.columns.size(); ++c) {
    if (schema.GetColumn(c).Type() == ValueType::kVarChar) {
      block.columns[c].ends.reserve(range.rows);
    } else {
      block.columns[c].words.reserve(range.rows);
    }
  }
  // ImportOfflineTable already schedules complete record ranges in parallel.
  // Consume directly into each worker's TLCS columns, without a nested pool.
  uint32_t r = 0;
  size_t start = 0;
  const std::string_view data(range.text);
  while (start < data.size()) {
    const size_t lf = data.find('\n', start);
    std::string_view remaining =
        data.substr(start, lf == std::string_view::npos ? std::string_view::npos
                                                        : lf - start);
    bool has_field = true;
    for (size_t c = 0; c < block.columns.size(); ++c) {
      const bool last = c + 1 == block.columns.size();
      Status status = Status::kSuccess;
      if (!has_field) {
        status = Status::kInvalidArgument;
      } else {
        const size_t sep = remaining.find('|');
        const std::string_view field = remaining.substr(0, sep);
        if (last && sep != std::string_view::npos) {
          status = Status::kInvalidArgument;
        } else {
          status =
              AppendField(field, schema.GetColumn(c).Type(), block.columns[c]);
        }
        if (sep == std::string_view::npos) {
          has_field = false;
        } else {
          remaining.remove_prefix(sep + 1);
        }
      }
      if (!status.ok()) {
        return StatusError(status.GetCode(),
                           "invalid field in " + std::string(schema.Name()) +
                               " at row " +
                               std::to_string(range.first_row + r + 1) +
                               ", column " + std::to_string(c + 1));
      }
    }
    ++r;
    if (lf == std::string_view::npos) {
      break;
    }
    start = lf + 1;
  }
  return r == range.rows ? Status::kSuccess : Status::kInvalidArgument;
}

Status LoadParallel(Database& db, const fs::path& input, const Schema& schema,
                    uint64_t expected, size_t jobs) {
  std::ifstream file(input, std::ios::binary);
  if (!file) {
    return Status::kIOError;
  }
  constexpr size_t chunk_bytes = size_t{4} * 1024 * 1024;
  std::vector<char> buffer(size_t{1024} * 1024);
  std::string_view unread;
  std::vector<InputRange> ranges;
  uint64_t total = 0;
  size_t wave_first = 0;
  auto prepare = [&](size_t first, size_t capacity) -> StatusOr<size_t> {
    ranges.clear();
    wave_first = first;
    while (ranges.size() < capacity) {
      InputRange range{.text = {}, .first_row = total, .rows = 0};
      bool terminated = true;
      while (range.rows < RowPage::kMaxColumnarRows) {
        if (unread.empty()) {
          file.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
          if (file.bad() || (file.fail() && !file.eof())) {
            return Status::kIOError;
          }
          unread = {buffer.data(), static_cast<size_t>(file.gcount())};
          if (unread.empty()) {
            if (!terminated) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "unterminated row");
            }
            if (total != expected) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "row count mismatch");
            }
            break;
          }
        }
        // Copy a contiguous run of complete rows at a time. A partial row
        // at the end of the I/O buffer continues in the same import block.
        size_t used = 0;
        while (used < unread.size()) {
          const size_t lf = unread.find('\n', used);
          terminated = lf != std::string_view::npos;
          if (!terminated) {
            used = unread.size();
            break;
          }
          used = lf + 1;
          ++range.rows;
          if (total == expected) {
            return StatusError(StatusCode::kInvalidArgument, "extra row");
          }
          ++total;
          if (range.rows == RowPage::kMaxColumnarRows ||
              range.text.size() + used >= chunk_bytes) {
            break;
          }
        }
        range.text.append(unread.substr(0, used));
        unread.remove_prefix(used);
        if (terminated && range.text.size() >= chunk_bytes) {
          break;
        }
      }
      if (range.rows == 0) {
        break;
      }
      ranges.push_back(std::move(range));
    }
    return ranges.size();
  };
  TlcsImportSource chunks{.blocks = UINT32_MAX,
                          .workers = jobs,
                          .read = [&](size_t i, ImportBlock& block) {
                            return ReadBlock(ranges[i - wave_first], schema,
                                             block);
                          },
                          .prepare = prepare};
  auto ctx = db.BeginContext();
  RETURN_IF_FAIL(db.ImportOfflineTable(ctx, schema.Name(), chunks));
  return ctx.PreCommit();
}

Status LoadTable(Database& db, const fs::path& input, const Schema& schema,
                 uint64_t expected, size_t jobs) {
  {
    auto ctx = db.BeginContext();
    RETURN_IF_FAIL(db.CreateTable(ctx, schema).GetStatus());
    RETURN_IF_FAIL(ctx.PreCommit());
  }
  if (jobs > 1) {
    return LoadParallel(db, input, schema, expected, jobs);
  }
  std::ifstream file(input, std::ios::binary);
  if (!file) {
    return Status::kIOError;
  }
  uint64_t count = 0;
  std::string line;
  auto next = [&](Row& row) -> StatusOr<bool> {
    if (!std::getline(file, line)) {
      if (file.bad() || !file.eof()) {
        return Status::kIOError;
      }
      if (count != expected) {
        return StatusError(StatusCode::kInvalidArgument, "row count mismatch");
      }
      return false;
    }
    if (++count > expected || file.eof()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "extra or unterminated row");
    }
    row.values_.clear();
    std::string_view remaining(line);
    for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
      auto end = remaining.find('|');
      if ((end == std::string_view::npos) != (c + 1 == schema.ColumnCount())) {
        return StatusError(StatusCode::kInvalidArgument,
                           "field count mismatch");
      }
      ASSIGN_OR_RETURN(
          Value, value,
          Cell(remaining.substr(0, end), schema.GetColumn(c).Type()));
      row.values_.push_back(std::move(value));
      if (end != std::string_view::npos) {
        remaining.remove_prefix(end + 1);
      }
    }
    return true;
  };
  auto ctx = db.BeginContext();
  Status status = db.ImportOfflineTable(ctx, schema.Name(), next);
  if (!status.ok()) {
    std::cerr << input << " at record " << count << ": " << status << '\n';
    return status;
  }
  return ctx.PreCommit();
}

Status Build(const fs::path& input, const fs::path& output, size_t jobs) {
  std::ifstream spec(input / "schema.txt");
  if (!spec) {
    return Status::kIOError;
  }
  ASSIGN_OR_RETURN(std::unique_ptr<Database>, db,
                   Database::Create((output / "data").string()));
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
          !names.insert(column).second) {
        return Status::kInvalidArgument;
      }
      ValueType type{};
      if (kind == "I") {
        type = ValueType::kInt64;
      } else if (kind == "F") {
        type = ValueType::kDouble;
      } else if (kind == "S") {
        type = ValueType::kVarChar;
      } else if (kind == "D") {
        type = ValueType::kDate;
      } else {
        return Status::kInvalidArgument;
      }
      columns.emplace_back(std::string_view(column), type);
      if (kind == "S") {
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
  namespace fs = std::filesystem;
  const fs::path output(argv[2]);
  const fs::path staging(output.string() + ".building");
  try {
    if (output.filename().empty() || fs::exists(output) ||
        !fs::create_directory(staging)) {
      std::cerr << "output or staging directory already exists or is invalid\n";
      return 1;
    }
    struct Cleanup {
      fs::path path;
      explicit Cleanup(fs::path p) : path(std::move(p)) {}
      Cleanup(const Cleanup&) = delete;
      Cleanup& operator=(const Cleanup&) = delete;
      Cleanup(Cleanup&&) = delete;
      Cleanup& operator=(Cleanup&&) = delete;
      ~Cleanup() {
        std::error_code ec;
        if (!path.empty()) {
          fs::remove_all(path, ec);
        }
      }
    } cleanup{staging};
    auto status = tinylamb::Build(argv[1], staging, jobs);
    if (!status.ok()) {
      std::cerr << status << '\n';
      return 1;
    }
    // Reserve the name without replacing any concurrent creator's image.
    // On POSIX rename installs the entire closed image over our empty dir.
    if (!fs::create_directory(output)) {
      std::cerr << "output directory already exists\n";
      return 1;
    }
    struct RemoveEmptyDir {
      fs::path path;
      explicit RemoveEmptyDir(fs::path p) : path(std::move(p)) {}
      RemoveEmptyDir(const RemoveEmptyDir&) = delete;
      RemoveEmptyDir& operator=(const RemoveEmptyDir&) = delete;
      RemoveEmptyDir(RemoveEmptyDir&&) = delete;
      RemoveEmptyDir& operator=(RemoveEmptyDir&&) = delete;
      ~RemoveEmptyDir() {
        std::error_code ec;
        if (!path.empty()) {
          fs::remove(path, ec);
        }
      }
    } reserved_output{output};
    fs::rename(staging, output);
    reserved_output.path.clear();
    cleanup.path.clear();
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
