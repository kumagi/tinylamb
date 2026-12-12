// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <array>
#include <cstring>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <sstream>

#include "common/join_hash.hpp"
#include "common/json_string.hpp"
#include "common/platform/hash.hpp"
#include "database/database.hpp"
#include "query/sql_engine.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb::flock {

inline void Check(const Status& status) {
  if (!status.ok()) {
    throw std::runtime_error(ToString(status));
  }
}

template <class T>
T Take(StatusOr<T> result) {
  Check(result.GetStatus());
  return result.MoveValue();
}

inline std::string ReadText(const char* path) {
  std::ifstream file(path);
  if (!file) {
    throw std::runtime_error("missing installed catalog file");
  }
  return {std::istreambuf_iterator<char>(file), {}};
}

inline void Inspect(Database& db) {
  auto ctx = db.BeginReadOnlyContext();
  for (const auto& name : Take(db.TryListTables(ctx))) {
    const auto table = Take(db.GetTable(ctx, name));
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
  Check(ctx.PreCommit());
}

inline void CreateInput(Database& db, const Schema& schema) {
  auto ctx = db.BeginContext();
  Take(db.CreateTable(ctx, schema));
  Check(ctx.PreCommit());
}

template <class Next>
inline void LoadRows(Database& db, const std::string& name, Next next) {
  auto ctx = db.BeginContext();
  auto target = Take(db.GetTable(ctx, name));
  Row row;
  size_t count = 0;
  while (Take(next(row))) {
    Take(target.Insert(ctx.txn_, row));
    if (++count % 10000 == 0) {
      Check(ctx.PreCommit());
      ctx = db.BeginContext();
      target = Take(db.GetTable(ctx, name));
    }
  }
  Check(ctx.PreCommit());
  auto compact = db.BeginContext();
  Check(db.CompactTableToTlcs(compact, name, false, true));
  Check(compact.PreCommit());
}

inline size_t GroupOwner(const Value& key, size_t partitions) {
  if (key.IsNull()) {
    return 0;
  }
  if (key.type == ValueType::kInt64) {
    return MixJoinHash(static_cast<uint64_t>(key.value.int_value)) % partitions;
  }
  if (key.type == ValueType::kVarChar && (key.Collation() == 0U) &&
      !key.IsInterval()) {
    return platform::StableHashBytes(key.AsStringView()) % partitions;
  }
  throw std::runtime_error("unsupported shuffle grouping key");
}

// Each image is a private clone of one quiescent snapshot. Partition the
// stable base scan before applying any predicates or duplicating join rows.
inline void AddShard(Database& db, Database& source, const std::string& name,
                     size_t rank, size_t peers, const std::string& key = {}) {
  if (peers == 0 || rank >= peers) {
    throw std::runtime_error("invalid rank");
  }
  auto read = source.BeginReadOnlyContext();
  auto table = Take(source.GetTable(read, name));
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
      throw std::runtime_error("expected signed integer partition key");
    }
    target =
        "tlflock_owned_" + std::to_string(name.size()) + "_" + name + "_" + key;
  }
  CreateInput(db, Schema(name, std::move(cols)).WithName(target));
  auto it = table.BeginFullScan(read.txn_);
  uint64_t ordinal = 0;
  LoadRows(db, target, [&](Row& row) -> StatusOr<bool> {
    while (it.IsValid()) {
      const size_t owner =
          key.empty() ? ordinal++ % peers : GroupOwner((*it)[key_slot], peers);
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
  });
  Check(read.PreCommit());
}

inline void WriteLength(uint32_t n) {
  std::array<char, 4> buf{};
  for (size_t i = 0; i < 4; ++i) {
    buf[i] = static_cast<char>(n >> (8 * i));
  }
  std::cout.write(buf.data(), 4);
}

template <class Next>
inline void StreamRows(Next next, size_t partitions = 0,
                       std::mutex* shared_output = nullptr) {
  struct Buffer {
    std::vector<Row> rows;
    size_t bytes = 0;
  };
  std::vector<Buffer> buffers(partitions ? partitions : 1);
  auto flush = [&](size_t dest) {
    auto& buffer = buffers[dest];
    if (buffer.rows.empty()) {
      return;
    }
    std::string block;
    Check(EncodeRowBlock(buffer.rows, &block));
    size_t size = block.size() + (partitions ? 4 : 0);
    if (size > (4U << 20)) {
      throw std::runtime_error("oversized exchange block");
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
  };
  while (true) {
    Row row;
    if (!next(row)) {
      break;
    }
    const size_t dest = partitions ? GroupOwner(row[0], partitions) : 0;
    auto& buffer = buffers[dest];
    buffer.bytes += EstimateRowMemoryBytes(row);
    buffer.rows.push_back(std::move(row));
    if (buffer.bytes >= (128U << 10) || buffer.rows.size() == 1024) {
      flush(dest);
    }
  }
  for (size_t dest = 0; dest < buffers.size(); ++dest) {
    flush(dest);
  }
  if (!shared_output) {
    WriteLength(0);
    std::cout.flush();
  }
}

inline void Map(Database& db, const std::string& sql, size_t partitions = 0,
                std::mutex* shared_output = nullptr) {
  auto ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  auto result = Take(engine.Execute(ctx, sql));
  StreamRows([&](Row& row) { return result.Next(&row); }, partitions,
             shared_output);
  Check(result.GetStatus());
  Check(ctx.PreCommit());
}

// All cursors read the same private, pinned catalog. Interleave complete
// RowBlocks and emit a single End only after every branch has succeeded.
inline void MapBranches(Database& db, int count, char** paths) {
  std::mutex output;
  constexpr int concurrency = 3;
  for (int i = 0; i < count; i += concurrency) {
    std::vector<std::future<void>> tasks;
    for (int j = i; j < std::min(count, i + concurrency); ++j) {
      tasks.push_back(std::async(std::launch::async, [&, path = paths[j]] {
        Map(db, ReadText(path), 0, &output);
      }));
    }
    for (auto& task : tasks) {
      task.get();
    }
  }
  WriteLength(0);
  std::cout.flush();
}

inline void Scan(Database& db, const char* layout, const char* nonempty) {
  auto ctx = db.BeginReadOnlyContext();
  std::istringstream fields(ReadText(layout));
  std::string source, column, label;
  std::vector<std::string> names;
  while (fields >> source >> column >> label) {
    names.push_back(column);
  }
  auto table = Take(db.GetTable(ctx, "tlflock_shard_" + source));
  const auto& schema = table.GetSchema();
  std::vector<slot_t> offsets;
  for (const auto& name : names) {
    size_t i = 0;
    while (i < schema.ColumnCount() &&
           schema.GetColumn(i).Name().name != name) {
      ++i;
    }
    if (i == schema.ColumnCount()) {
      throw std::runtime_error("unknown scan column");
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
  StreamRows([&](Row& out) {
    while (it.IsValid()) {
      out = *it;
      ++it;
      if (!filter ||
          (!out[*filter].IsNull() && !out[*filter].AsStringView().empty())) {
        return true;
      }
    }
    return false;
  });
  Check(it.GetStatus());
  Check(ctx.PreCommit());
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

inline Schema ExchangeSchema(Database& db, const char* layout) {
  // Preserve column type domains (including timestamp, date and unsigned)
  // from the pinned catalog rather than inferring them from JSON values.
  auto ctx = db.BeginReadOnlyContext();
  std::vector<Column> cols;
  std::istringstream in(ReadText(layout));
  std::string table, col, label;
  while (in >> table >> col >> label) {
    Column c(label, table == "-" && col == "double"   ? ValueType::kDouble
                    : table == "-" && col == "string" ? ValueType::kVarChar
                                                      : ValueType::kInt64);
    if (table != "-") {
      auto src = Take(db.GetTable(ctx, table));
      size_t i = 0;
      for (; i < src.GetSchema().ColumnCount(); ++i) {
        if (src.GetSchema().GetColumn(i).Name().name == col) {
          break;
        }
      }
      if (i == src.GetSchema().ColumnCount()) {
        throw std::runtime_error("unknown exchange column");
      }
      c = src.GetSchema().GetColumn(i).WithConstraint({});
    }
    c.Name() = ColumnName("tlflock_exchange", label);
    cols.push_back(std::move(c));
  }
  Check(ctx.PreCommit());
  return {"tlflock_exchange", std::move(cols)};
}

inline void ImportMap(Database& db, const char* layout) {
  CreateInput(db, ExchangeSchema(db, layout));
  RowBlockInput source;
  auto next = [&](Row& row) { return source.Next(row); };
  auto load = db.BeginContext();
  Check(db.ImportOfflineTable(load, "tlflock_exchange", next));
  Check(load.PreCommit());
}

}  // namespace tinylamb::flock
