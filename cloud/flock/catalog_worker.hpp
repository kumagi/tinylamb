// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <array>
#include <cstring>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

#include "common/constants.hpp"
#include "common/join_hash.hpp"
#include "common/json_string.hpp"
#include "common/platform/hash.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "query/sql_engine.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb::flock {

inline StatusOr<std::string> ReadText(const char* path) {
  std::ifstream file(path);
  if (!file) {
    return StatusError(StatusCode::kIOError, "missing installed catalog file");
  }
  return std::string(std::istreambuf_iterator<char>(file), {});
}

inline Status Inspect(Database& db) {
  auto ctx = db.BeginReadOnlyContext();
  ASSIGN_OR_RETURN(std::vector<std::string>, names, db.TryListTables(ctx));
  for (const auto& name : names) {
    ASSIGN_OR_RETURN(Table, table, db.GetTable(ctx, name));
    auto stats = db.GetStatistics(ctx, name);
    std::cout << "{\"name\":" << json_text::EncodeJsonString(name)
              << ",\"rows\":" << (stats.HasValue() ? stats.Value().Rows() : 0)
              << ",\"columns\":[";
    for (size_t i = 0; i < table.GetSchema().ColumnCount(); ++i) {
      if (i > 0) {
        std::cout << ',';
      }
      std::cout << json_text::EncodeJsonString(
          table.GetSchema().GetColumn(i).Name().name);
    }
    std::cout << "],\"plain_numbers\":{";
    bool first_number = true;
    for (size_t i = 0; i < table.GetSchema().ColumnCount(); ++i) {
      const auto& c = table.GetSchema().GetColumn(i);
      if ((c.Type() == ValueType::kInt64 && !c.IsUnsigned()) ||
          (c.Type() == ValueType::kDouble &&
           c.GetDeclaredNumericKind() == DeclaredNumericKind::kNone)) {
        std::cout << (first_number ? "" : ",")
                  << json_text::EncodeJsonString(c.Name().name)
                  << (c.Type() == ValueType::kDouble ? ":\"double\""
                                                     : ":\"int\"");
        first_number = false;
      }
    }
    std::cout << "},\"integer_columns\":[";
    bool first = true;
    for (size_t i = 0; i < table.GetSchema().ColumnCount(); ++i) {
      const auto& column = table.GetSchema().GetColumn(i);
      if (column.Type() == ValueType::kInt64) {
        std::cout << (first ? "" : ",")
                  << json_text::EncodeJsonString(column.Name().name);
        first = false;
      }
    }
    std::cout << "],\"shuffle_key_columns\":[";
    first = true;
    for (size_t i = 0; i < table.GetSchema().ColumnCount(); ++i) {
      const auto& column = table.GetSchema().GetColumn(i);
      if ((column.Type() == ValueType::kVarChar && column.GetCollation() == 0 &&
           !column.IsInterval()) ||
          column.Type() == ValueType::kInt64) {
        std::cout << (first ? "" : ",")
                  << json_text::EncodeJsonString(column.Name().name);
        first = false;
      }
    }
    std::cout << "]}\n";
  }
  return ctx.PreCommit();
}

inline Status CreateInput(Database& db, const Schema& schema) {
  auto ctx = db.BeginContext();
  RETURN_IF_FAIL(db.CreateTable(ctx, schema).GetStatus());
  return ctx.PreCommit();
}

template <class Next>
inline Status LoadRows(Database& db, const std::string& name, Next next) {
  auto ctx = db.BeginContext();
  ASSIGN_OR_RETURN(Table, target, db.GetTable(ctx, name));
  Row row;
  size_t count = 0;
  for (;;) {
    ASSIGN_OR_RETURN(bool, has_row, next(row));
    if (!has_row) {
      break;
    }
    RETURN_IF_FAIL(target.Insert(ctx.txn_, row).GetStatus());
    if (++count % 10000 == 0) {
      RETURN_IF_FAIL(ctx.PreCommit());
      ctx = db.BeginContext();
      ASSIGN_OR_RETURN(Table, next_target, db.GetTable(ctx, name));
      target = std::move(next_target);
    }
  }
  RETURN_IF_FAIL(ctx.PreCommit());
  auto compact = db.BeginContext();
  RETURN_IF_FAIL(db.CompactTableToTlcs(compact, name, false, true));
  return compact.PreCommit();
}

inline StatusOr<size_t> GroupOwner(const Value& key, size_t partitions) {
  if (partitions == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "partition count must be positive");
  }
  if (key.IsNull()) {
    return size_t{0};
  }
  if (key.type == ValueType::kInt64) {
    return MixJoinHash(static_cast<uint64_t>(key.value.int_value)) % partitions;
  }
  if (key.type == ValueType::kVarChar && (key.Collation() == 0U) &&
      !key.IsInterval()) {
    return platform::StableHashBytes(key.AsStringView()) % partitions;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "unsupported shuffle grouping key");
}

// Each image is a private clone of one quiescent snapshot. Partition the
// stable base scan before applying any predicates or duplicating join rows.
inline Status AddShard(Database& db, Database& source, const std::string& name,
                       size_t rank, size_t peers, const std::string& key = {}) {
  if (peers == 0 || rank >= peers) {
    return StatusError(StatusCode::kInvalidArgument, "invalid rank");
  }
  auto read = source.BeginReadOnlyContext();
  ASSIGN_OR_RETURN(Table, table, source.GetTable(read, name));
  std::vector<Column> cols;
  cols.reserve(table.GetSchema().ColumnCount());
  for (size_t i = 0; i < table.GetSchema().ColumnCount(); ++i) {
    cols.push_back(table.GetSchema().GetColumn(i).WithConstraint({}));
  }
  size_t key_slot = 0;
  auto target = "tlflock_shard_" + name;
  if (!key.empty()) {
    while (key_slot < cols.size() && cols[key_slot].Name().name != key) {
      ++key_slot;
    }
    if (key_slot == cols.size() || cols[key_slot].Type() != ValueType::kInt64 ||
        cols[key_slot].IsUnsigned()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "expected signed integer partition key");
    }
    target =
        "tlflock_owned_" + std::to_string(name.size()) + "_" + name + "_" + key;
  }
  RETURN_IF_FAIL(
      CreateInput(db, Schema(name, std::move(cols)).WithName(target)));
  auto it = table.BeginFullScan(read.txn_);
  uint64_t ordinal = 0;
  RETURN_IF_FAIL(LoadRows(db, target, [&](Row& row) -> StatusOr<bool> {
    while (it.IsValid()) {
      size_t owner = 0;
      if (key.empty()) {
        owner = ordinal++ % peers;
      } else {
        ASSIGN_OR_RETURN(size_t, computed, GroupOwner((*it)[key_slot], peers));
        owner = computed;
      }
      const bool owns = owner == rank;
      if (owns) {
        row = *it;
      }
      ++it;
      if (owns) {
        return true;
      }
    }
    RETURN_IF_FAIL(it.GetStatus());
    return false;
  }));
  return read.PreCommit();
}

inline void WriteLength(uint32_t n) {
  std::array<char, 4> buf{};
  for (size_t i = 0; i < 4; ++i) {
    buf[i] = static_cast<char>(n >> (8 * i));
  }
  std::cout.write(buf.data(), 4);
}

template <class Next>
inline Status StreamRows(Next next, size_t partitions = 0,
                         std::mutex* shared_output = nullptr) {
  struct Buffer {
    std::vector<Row> rows;
    size_t bytes = 0;
  };
  std::vector<Buffer> buffers(partitions ? partitions : 1);
  auto flush = [&](size_t dest) -> Status {
    auto& buffer = buffers[dest];
    if (buffer.rows.empty()) {
      return Status::kSuccess;
    }
    std::string block;
    RETURN_IF_FAIL(EncodeRowBlock(buffer.rows, &block));
    size_t size = block.size() + (partitions ? 4 : 0);
    if (size > (4U << 20)) {
      return StatusError(StatusCode::kTooBigData, "oversized exchange block");
    }
    std::unique_lock<std::mutex> lock;
    if (shared_output) {
      lock = std::unique_lock(*shared_output);
    }
    WriteLength(static_cast<uint32_t>(size));
    if (partitions) {
      WriteLength(static_cast<uint32_t>(dest));
    }
    std::cout.write(block.data(), static_cast<std::streamsize>(block.size()));
    buffer.rows.clear();
    buffer.bytes = 0;
    return Status::kSuccess;
  };
  while (true) {
    Row row;
    if (!next(row)) {
      break;
    }
    size_t dest = 0;
    if (partitions != 0) {
      ASSIGN_OR_RETURN(size_t, owner, GroupOwner(row[0], partitions));
      dest = owner;
    }
    auto& buffer = buffers[dest];
    buffer.bytes += EstimateRowMemoryBytes(row);
    buffer.rows.push_back(std::move(row));
    if (buffer.bytes >= (128U << 10) || buffer.rows.size() == 1024) {
      RETURN_IF_FAIL(flush(dest));
    }
  }
  for (size_t dest = 0; dest < buffers.size(); ++dest) {
    RETURN_IF_FAIL(flush(dest));
  }
  if (!shared_output) {
    WriteLength(0);
    std::cout.flush();
  }
  return Status::kSuccess;
}

inline Status Map(Database& db, const std::string& sql, size_t partitions = 0,
                  std::mutex* shared_output = nullptr) {
  auto ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  ASSIGN_OR_RETURN(QueryResult, result, engine.Execute(ctx, sql));
  RETURN_IF_FAIL(StreamRows([&](Row& row) { return result.Next(&row); },
                            partitions, shared_output));
  RETURN_IF_FAIL(result.GetStatus());
  return ctx.PreCommit();
}

// All cursors read the same private, pinned catalog. Interleave complete
// RowBlocks and emit a single End only after every branch has succeeded.
inline Status MapBranches(Database& db, int count, char** paths) {
  std::mutex output;
  constexpr int concurrency = 3;
  for (int i = 0; i < count; i += concurrency) {
    std::vector<std::future<Status>> tasks;
    for (int j = i; j < std::min(count, i + concurrency); ++j) {
      tasks.push_back(std::async(std::launch::async, [&, path = paths[j]]() {
        ASSIGN_OR_RETURN(std::string, sql, ReadText(path));
        return Map(db, sql, 0, &output);
      }));
    }
    for (auto& task : tasks) {
      RETURN_IF_FAIL(task.get());
    }
  }
  WriteLength(0);
  std::cout.flush();
  return Status::kSuccess;
}

inline Status Scan(Database& db, const char* layout, const char* nonempty) {
  auto ctx = db.BeginReadOnlyContext();
  ASSIGN_OR_RETURN(std::string, layout_text, ReadText(layout));
  std::istringstream fields(layout_text);
  std::string source, column, label;
  std::vector<std::string> names;
  while (fields >> source >> column >> label) {
    names.push_back(column);
  }
  ASSIGN_OR_RETURN(Table, table, db.GetTable(ctx, "tlflock_shard_" + source));
  const auto& schema = table.GetSchema();
  std::vector<slot_t> offsets;
  for (const auto& name : names) {
    size_t i = 0;
    while (i < schema.ColumnCount() &&
           schema.GetColumn(i).Name().name != name) {
      ++i;
    }
    if (i == schema.ColumnCount()) {
      return StatusError(StatusCode::kInvalidArgument, "unknown scan column");
    }
    offsets.push_back(static_cast<slot_t>(i));
  }
  std::optional<size_t> filter;
  for (size_t i = 0; (nonempty != nullptr) && i < names.size(); ++i) {
    if (names[i] == nonempty &&
        schema.GetColumn(offsets[i]).Type() == ValueType::kVarChar) {
      filter = i;
      break;
    }
  }
  auto it = table.BeginFullScan(ctx.txn_, offsets);
  RETURN_IF_FAIL(StreamRows([&](Row& out) {
    while (it.IsValid()) {
      out = *it;
      ++it;
      if (!filter ||
          (!out[*filter].IsNull() && !out[*filter].AsStringView().empty())) {
        return true;
      }
    }
    return false;
  }));
  RETURN_IF_FAIL(it.GetStatus());
  return ctx.PreCommit();
}

// Pull one validated native row at a time. The pipe owns at most one block.
class RowBlockInput {
 public:
  [[nodiscard]] uint64_t BytesRead() const { return bytes_read_; }
  StatusOr<bool> Next(Row& out) {
    ASSIGN_OR_RETURN(bool, present, cursor_.Next(out));
    if (present) {
      return true;
    }
    std::array<unsigned char, 4> buf{};
    if (!std::cin.read(reinterpret_cast<char*>(buf.data()), 4)) {
      return Status::kCorrupt;
    }
    uint32_t n = 0;
    for (size_t i = 0; i < 4; ++i) {
      n |= uint32_t(buf[i]) << (8 * i);
    }
    if (n == 0) {
      if (std::cin.peek() != std::istream::traits_type::eof()) {
        return Status::kCorrupt;
      }
      return false;
    }
    if (n > (4U << 20)) {
      return Status::kCorrupt;
    }
    bytes_read_ += n;
    block_.resize(n);
    if (!std::cin.read(block_.data(), n)) {
      return Status::kCorrupt;
    }
    uint32_t rows = 0;
    if (block_.size() < sizeof(rows)) {
      return Status::kCorrupt;
    }
    std::memcpy(&rows, block_.data(), sizeof(rows));
    if (rows > 1024) {
      return Status::kCorrupt;
    }
    RETURN_IF_FAIL(cursor_.Open(block_));
    ASSIGN_OR_RETURN(bool, first, cursor_.Next(out));
    if (!first) {
      return Status::kCorrupt;
    }
    return true;
  }

 private:
  std::string block_;
  RowBlockCursor cursor_;
  uint64_t bytes_read_{0};
};

inline StatusOr<Schema> ExchangeSchema(Database& db, const char* layout) {
  // Preserve column type domains (including timestamp, date and unsigned)
  // from the pinned catalog rather than inferring them from JSON values.
  auto ctx = db.BeginReadOnlyContext();
  std::vector<Column> cols;
  ASSIGN_OR_RETURN(std::string, layout_text, ReadText(layout));
  std::istringstream in(layout_text);
  std::string table, col, label;
  while (in >> table >> col >> label) {
    Column c(label, table == "-" && col == "double"   ? ValueType::kDouble
                    : table == "-" && col == "string" ? ValueType::kVarChar
                                                      : ValueType::kInt64);
    if (table != "-") {
      ASSIGN_OR_RETURN(Table, src, db.GetTable(ctx, table));
      size_t i = 0;
      for (; i < src.GetSchema().ColumnCount(); ++i) {
        if (src.GetSchema().GetColumn(i).Name().name == col) {
          break;
        }
      }
      if (i == src.GetSchema().ColumnCount()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "unknown exchange column");
      }
      c = src.GetSchema().GetColumn(i).WithConstraint({});
    }
    c.Name() = ColumnName("tlflock_exchange", label);
    cols.push_back(std::move(c));
  }
  RETURN_IF_FAIL(ctx.PreCommit());
  return Schema("tlflock_exchange", std::move(cols));
}

inline Status ImportMap(Database& db, const char* layout) {
  ASSIGN_OR_RETURN(Schema, schema, ExchangeSchema(db, layout));
  RETURN_IF_FAIL(CreateInput(db, std::move(schema)));
  RowBlockInput source;
  auto next = [&](Row& row) { return source.Next(row); };
  auto load = db.BeginContext();
  RETURN_IF_FAIL(db.ImportOfflineTable(load, "tlflock_exchange", next));
  return load.PreCommit();
}

}  // namespace tinylamb::flock
