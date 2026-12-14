// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cloud/flock/catalog_worker.hpp"
#include "cloud/flock/proto/flock.pb.h"
#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::flock {

inline Status ValueToProto(const Value& cell, proto::Value* out) {
  if (cell.IsNull()) {
    out->set_is_null(true);
  } else if (cell.type == ValueType::kInt64) {
    out->set_int_value(cell.AsInt64());
  } else if (cell.type == ValueType::kDouble) {
    const double v = cell.AsDouble();
    if (!std::isfinite(v)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "nonfinite double in flock result");
    }
    out->set_double_value(v);
  } else if (cell.type == ValueType::kVarChar) {
    out->set_string_value(std::string(cell.AsStringView()));
  } else {
    out->set_string_value(cell.AsString());
  }
  return Status::kSuccess;
}

inline Value ProtoToValue(const proto::Value& cell) {
  switch (cell.kind_case()) {
    case proto::Value::kIntValue:
      return Value(cell.int_value());
    case proto::Value::kDoubleValue:
      return Value(cell.double_value());
    case proto::Value::kStringValue:
      return Value(std::string(cell.string_value()));
    case proto::Value::kBytesValue:
      return Value(std::string(cell.bytes_value()));
    case proto::Value::kBoolValue:
      return Value(static_cast<int64_t>(cell.bool_value() ? 1 : 0));
    case proto::Value::kIsNull:
    case proto::Value::KIND_NOT_SET:
    default:
      return {};
  }
}

inline Status RowToProto(const Row& row, proto::Row* out) {
  out->mutable_values()->Reserve(static_cast<int>(row.Count()));
  for (size_t i = 0; i < row.Count(); ++i) {
    RETURN_IF_FAIL(ValueToProto(row[i], out->add_values()));
  }
  return Status::kSuccess;
}

inline Row ProtoToRow(const proto::Row& row) {
  std::vector<Value> vals;
  vals.reserve(static_cast<size_t>(row.values_size()));
  for (const auto& v : row.values()) {
    vals.push_back(ProtoToValue(v));
  }
  return Row(std::move(vals));
}

// Fast native C++ domain filter for predicate transfer (exact set up to 2048
// keys, automatically promoting to a 64 KiB 5-probe Bloom filter).
class FlockDomainFilter {
 public:
  static constexpr size_t kExactLimit = 2048;
  static constexpr size_t kBloomBytes = 65536;
  static constexpr size_t kBloomBits = kBloomBytes * 8;

  void Add(int64_t key) {
    if (!is_bloom_) {
      exact_.insert(key);
      if (exact_.size() > kExactLimit) {
        Promote();
      }
      return;
    }
    InsertBloom(key);
  }

  void Promote() {
    if (is_bloom_) {
      return;
    }
    is_bloom_ = true;
    bloom_.assign(kBloomBytes, 0);
    for (int64_t k : exact_) {
      InsertBloom(k);
    }
    exact_.clear();
  }

  [[nodiscard]] bool Contains(int64_t key) const {
    if (!is_bloom_) {
      return exact_.contains(key);
    }
    auto [h1, h2] = HashPair(key);
    const uint64_t step = h2 | 1ULL;
    for (uint64_t i = 0; i < 5; ++i) {
      const auto bit = static_cast<size_t>((h1 + i * step) % kBloomBits);
      if ((bloom_[bit >> 3] & (1U << (bit & 7))) == 0) {
        return false;
      }
    }
    return true;
  }

  [[nodiscard]] bool IsBloom() const { return is_bloom_; }

  void ToProto(proto::DomainFilter* out) const {
    if (is_bloom_) {
      out->set_encoding(proto::DomainFilter::BLOOM);
      out->set_bloom_bits(bloom_.data(), bloom_.size());
    } else {
      out->set_encoding(proto::DomainFilter::EXACT);
      std::vector<int64_t> sorted(exact_.begin(), exact_.end());
      std::sort(sorted.begin(), sorted.end());
      out->mutable_exact_keys()->Reserve(static_cast<int>(sorted.size()));
      for (int64_t k : sorted) {
        out->add_exact_keys(k);
      }
    }
  }

  Status MergeFromProto(const proto::DomainFilter& part) {
    if (part.encoding() == proto::DomainFilter::EXACT) {
      if (std::cmp_greater(part.exact_keys_size(), kExactLimit)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid exact transfer domain size");
      }
      for (int64_t k : part.exact_keys()) {
        Add(k);
      }
      return Status::kSuccess;
    }
    if (part.bloom_bits().size() != kBloomBytes) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid bloom transfer domain size");
    }
    Promote();
    const char* src = part.bloom_bits().data();
    uint8_t* dst = bloom_.data();
    for (size_t offset = 0; offset < kBloomBytes; offset += sizeof(uint64_t)) {
      uint64_t src_word = 0;
      uint64_t dst_word = 0;
      std::memcpy(&src_word, src + offset, sizeof(uint64_t));
      std::memcpy(&dst_word, dst + offset, sizeof(uint64_t));
      dst_word |= src_word;
      std::memcpy(dst + offset, &dst_word, sizeof(uint64_t));
    }
    return Status::kSuccess;
  }

 private:
  static std::pair<uint64_t, uint64_t> HashPair(int64_t key) {
    const auto x = static_cast<uint64_t>(key);
    const uint64_t z1 = SplitMix64(x);
    const uint64_t z2 = SplitMix64(z1);
    return {z1, z2};
  }

  void InsertBloom(int64_t key) {
    auto [h1, h2] = HashPair(key);
    const uint64_t step = h2 | 1ULL;
    for (uint64_t i = 0; i < 5; ++i) {
      const auto bit = static_cast<size_t>((h1 + i * step) % kBloomBits);
      bloom_[bit >> 3] |= static_cast<uint8_t>(1U << (bit & 7));
    }
  }

  bool is_bloom_{false};
  std::unordered_set<int64_t> exact_;
  std::vector<uint8_t> bloom_;
};

inline StatusOr<std::vector<proto::TableMeta>> InspectDatabaseMeta(
    Database& db) {
  std::vector<proto::TableMeta> out;
  auto ctx = db.BeginReadOnlyContext();
  ASSIGN_OR_RETURN(std::vector<std::string>, table_names,
                   db.TryListTables(ctx));
  for (const auto& name : table_names) {
    if (name.starts_with("tlflock_")) {
      continue;
    }
    ASSIGN_OR_RETURN(Table, table, db.GetTable(ctx, name));
    auto stats = db.GetStatistics(ctx, name);
    proto::TableMeta meta;
    meta.set_name(name);
    meta.set_rows(stats.HasValue() ? stats.Value().Rows() : 0);
    const auto& schema = table.GetSchema();
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const auto& col = schema.GetColumn(i);
      const std::string& col_name = col.Name().name;
      meta.add_columns(col_name);
      if (col.Type() == ValueType::kInt64) {
        (*meta.mutable_column_types())[col_name] = "I";
        meta.add_integer_columns(col_name);
        meta.add_shuffle_key_columns(col_name);
      } else if (col.Type() == ValueType::kDouble) {
        (*meta.mutable_column_types())[col_name] = "D";
      } else if (col.Type() == ValueType::kVarChar) {
        (*meta.mutable_column_types())[col_name] = "S";
        if (col.GetCollation() == 0 && !col.IsInterval()) {
          meta.add_shuffle_key_columns(col_name);
        }
      } else {
        (*meta.mutable_column_types())[col_name] = "S";
      }
    }
    out.push_back(std::move(meta));
  }
  RETURN_IF_FAIL(ctx.PreCommit());
  return out;
}

inline StatusOr<Schema> BuildExchangeSchema(
    Database& db,
    const google::protobuf::RepeatedPtrField<proto::FieldSpec>& fields) {
  auto ctx = db.BeginReadOnlyContext();
  std::vector<Column> cols;
  cols.reserve(static_cast<size_t>(fields.size()));
  for (const auto& f : fields) {
    Column c(f.label(),
             f.table() == "-" && f.column() == "double"   ? ValueType::kDouble
             : f.table() == "-" && f.column() == "string" ? ValueType::kVarChar
                                                          : ValueType::kInt64);
    if (f.table() != "-") {
      ASSIGN_OR_RETURN(Table, src, db.GetTable(ctx, f.table()));
      bool found = false;
      for (size_t i = 0; i < src.GetSchema().ColumnCount(); ++i) {
        if (src.GetSchema().GetColumn(i).Name().name == f.column()) {
          c = src.GetSchema().GetColumn(i).WithConstraint({});
          found = true;
          break;
        }
      }
      if (!found) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "unknown exchange column: " + f.table() + "." + f.column());
      }
    }
    c.Name() = ColumnName("tlflock_exchange", f.label());
    cols.push_back(std::move(c));
  }
  RETURN_IF_FAIL(ctx.PreCommit());
  return Schema("tlflock_exchange", std::move(cols));
}

inline StatusCode InferStatusCodeFromMessage(std::string_view message,
                                             StatusCode fallback) noexcept {
  for (uint8_t i = 0; i < static_cast<uint8_t>(StatusCode::kStatusCodeCount);
       ++i) {
    const auto code = static_cast<StatusCode>(i);
    if (code == StatusCode::kSuccess || code == StatusCode::kUnknown) {
      continue;
    }
    const std::string_view name = ToString(code);
    if (message == name ||
        (message.size() > name.size() + 1 && message.starts_with(name) &&
         message[name.size()] == ':')) {
      return code;
    }
  }
  return fallback;
}

}  // namespace tinylamb::flock
