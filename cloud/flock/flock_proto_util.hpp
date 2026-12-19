// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cloud/flock/catalog_worker.hpp"
#include "cloud/flock/flock_grpc_includes.hpp"
#include "cloud/flock/flock_tls.hpp"
#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::flock {

inline constexpr int kMaxGrpcMessageBytes = 64 * 1024 * 1024;
inline constexpr std::chrono::seconds kFlockRpcTimeout{300};
inline Status Inv(const std::string& m) {
  return StatusError(StatusCode::kInvalidArgument, m);
}
inline Status IoErr(const std::string& m) {
  return StatusError(StatusCode::kIOError, m);
}
inline Status Require(bool ok, const char* m) {
  return ok ? Status::kSuccess : Inv(m);
}
template <class T>
inline Status TakeInto(StatusOr<T> r, T& out) {
  if (!r.HasValue()) {
    return r.GetStatus();
  }
  out = r.MoveValue();
  return Status::kSuccess;
}
inline uint64_t ElapsedUs(std::chrono::steady_clock::time_point t0) {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - t0)
          .count());
}
inline void SetRpcDeadline(grpc::ClientContext* ctx) {
  ctx->set_deadline(std::chrono::system_clock::now() + kFlockRpcTimeout);
}

inline StatusOr<std::unique_ptr<proto::FlockNode::Stub>> NewFlockStub(
    const std::string& ep, const FlockTlsOptions& tls) {
  grpc::ChannelArguments args;
  args.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
  args.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
  using Creds = std::shared_ptr<grpc::ChannelCredentials>;
  ASSIGN_OR_RETURN(Creds, creds, BuildFlockChannelCredentials(ep, tls, &args));
  return proto::FlockNode::NewStub(grpc::CreateCustomChannel(ep, creds, args));
}

inline StatusCode MapGrpcErrorCode(const grpc::Status& st,
                                   StatusCode fb) noexcept {
  using G = grpc::StatusCode;
  using S = StatusCode;
  static constexpr auto kMap = std::to_array<std::pair<G, S>>({
      {G::INVALID_ARGUMENT, S::kInvalidArgument},
      {G::OUT_OF_RANGE, S::kInvalidArgument},
      {G::NOT_FOUND, S::kNotExists},
      {G::ALREADY_EXISTS, S::kAlreadyExists},
      {G::UNIMPLEMENTED, S::kNotImplemented},
      {G::RESOURCE_EXHAUSTED, S::kMemoryLimitExceeded},
      {G::ABORTED, S::kConflicts},
      {G::FAILED_PRECONDITION, S::kConflicts},
      {G::CANCELLED, S::kQueryCanceled},
      {G::DEADLINE_EXCEEDED, S::kQueryCanceled},
      {G::DATA_LOSS, S::kCorrupt},
      {G::UNAVAILABLE, S::kIOError},
  });
  for (const auto& [g, s] : kMap) {
    if (st.error_code() == g) {
      return s;
    }
  }
  return fb;
}

inline StatusCode InferStatusCodeFromMessage(std::string_view msg,
                                             StatusCode fb) noexcept {
  for (uint8_t i = 0; i < static_cast<uint8_t>(StatusCode::kStatusCodeCount);
       ++i) {
    const auto code = static_cast<StatusCode>(i);
    if (code == StatusCode::kSuccess || code == StatusCode::kUnknown) {
      continue;
    }
    const auto name = ToString(code);
    if (msg == name || (msg.size() > name.size() + 1 && msg.starts_with(name) &&
                        msg[name.size()] == ':')) {
      return code;
    }
  }
  return fb;
}

inline Status MakeFlockRpcError(std::string_view op, uint32_t rank,
                                const grpc::Status& st, std::string_view app,
                                StatusCode fb) {
  const StatusCode code =
      !st.ok() ? MapGrpcErrorCode(st, fb) : InferStatusCodeFromMessage(app, fb);
  std::string msg = std::string(op) + " failed on rank " + std::to_string(rank);
  if (!st.error_message().empty()) {
    msg += ": " + st.error_message();
  }
  if (!app.empty()) {
    msg += (st.error_message().empty() ? ": " : " ") + std::string(app);
  }
  return StatusError(code, std::move(msg));
}

template <typename Resp>
inline grpc::Status FinishFlockResponse(const Status& st, Resp* resp) {
  resp->set_ok(st.ok());
  if (!st.ok()) {
    resp->set_error(ToString(st));
  }
  return grpc::Status::OK;
}

template <typename Fn>
inline Status RunAllRanksParallel(uint32_t n, Fn&& fn) {
  std::vector<Status> sts(n, Status::kSuccess);
  RETURN_IF_FAIL(RunParallelTasks(
      n, [&](size_t idx) { sts[idx] = fn(static_cast<uint32_t>(idx)); }));
  for (const Status& s : sts) {
    RETURN_IF_FAIL(s);
  }
  return Status::kSuccess;
}

inline Status ValueToProto(const Value& c, proto::Value* out) {
  if (c.IsNull()) {
    out->set_is_null(true);
  } else if (c.type == ValueType::kInt64) {
    out->set_int_value(c.AsInt64());
  } else if (c.type == ValueType::kDate) {
    out->set_date_days(c.DateDays());
  } else if (c.type == ValueType::kDouble) {
    if (!std::isfinite(c.AsDouble())) {
      return Inv("nonfinite");
    }
    out->set_double_value(c.AsDouble());
  } else {
    out->set_string_value(c.type == ValueType::kVarChar
                              ? std::string(c.AsStringView())
                              : c.AsString());
  }
  return Status::kSuccess;
}

inline Value ProtoToValue(const proto::Value& c) {
  using V = proto::Value;
  const auto k = c.kind_case();
  if (k == V::kDateDays) return Value::DateFromDays(c.date_days());
  return k == V::kIntValue      ? Value(c.int_value())
         : k == V::kDoubleValue ? Value(c.double_value())
         : k == V::kStringValue ? Value(std::string(c.string_value()))
         : k == V::kBytesValue  ? Value(std::string(c.bytes_value()))
         : k == V::kBoolValue   ? Value(static_cast<int64_t>(c.bool_value()))
                                : Value{};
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

class FlockDomainFilter {
 public:
  static constexpr size_t kExactLimit = 2048, kBloomBytes = 65536,
                          kBloomBits = kBloomBytes * 8;

  void Add(int64_t key) {
    if (is_bloom_) {
      InsertBloom(key);
      return;
    }
    exact_.insert(key);
    if (exact_.size() > kExactLimit) {
      Promote();
    }
  }
  void Promote() {
    if (!is_bloom_) {
      is_bloom_ = true;
      bloom_.assign(kBloomBytes, 0);
      for (int64_t k : exact_) {
        InsertBloom(k);
      }
      exact_.clear();
    }
  }
  [[nodiscard]] bool Contains(int64_t key) const {
    return is_bloom_ ? QueryBloom(key) : exact_.contains(key);
  }
  [[nodiscard]] bool IsBloom() const { return is_bloom_; }

  void ToProto(proto::DomainFilter* out) const {
    if (is_bloom_) {
      out->set_encoding(proto::DomainFilter::BLOOM);
      out->set_bloom_bits(bloom_.data(), bloom_.size());
      return;
    }
    out->set_encoding(proto::DomainFilter::EXACT);
    std::vector<int64_t> s(exact_.begin(), exact_.end());
    std::sort(s.begin(), s.end());
    for (int64_t k : s) {
      out->add_exact_keys(k);
    }
  }
  Status MergeFromProto(const proto::DomainFilter& part) {
    if (part.encoding() == proto::DomainFilter::EXACT) {
      RETURN_IF_FAIL(Require(
          !std::cmp_greater(part.exact_keys_size(), kExactLimit), "bad exact"));
      for (int64_t k : part.exact_keys()) {
        Add(k);
      }
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(
        Require(part.bloom_bits().size() == kBloomBytes, "bad bloom"));
    Promote();
    for (size_t i = 0; i < kBloomBytes; ++i) {
      bloom_[i] |= static_cast<uint8_t>(part.bloom_bits()[i]);
    }
    return Status::kSuccess;
  }

 private:
  void InsertBloom(int64_t key) {
    if (bloom_.size() < kBloomBytes) {
      return;
    }
    uint64_t h = SplitMix64(static_cast<uint64_t>(key));
    const uint64_t s = SplitMix64(h) | 1;
    for (int i = 0; i < 5; ++i, h += s) {
      const auto b = static_cast<size_t>(h % kBloomBits);
      const auto m = static_cast<uint8_t>(1U << (b & 7));
      bloom_[b >> 3] |= m;
    }
  }
  [[nodiscard]] bool QueryBloom(int64_t key) const {
    if (bloom_.size() < kBloomBytes) {
      return false;
    }
    uint64_t h = SplitMix64(static_cast<uint64_t>(key));
    const uint64_t s = SplitMix64(h) | 1;
    for (int i = 0; i < 5; ++i, h += s) {
      const auto b = static_cast<size_t>(h % kBloomBits);
      const auto m = static_cast<uint8_t>(1U << (b & 7));
      if ((bloom_[b >> 3] & m) == 0) {
        return false;
      }
    }
    return true;
  }
  bool is_bloom_{false};
  std::unordered_set<int64_t> exact_;
  std::vector<uint8_t> bloom_;
};

inline StatusOr<std::vector<proto::TableMeta>> InspectDatabaseMeta(
    Database& db, const proto::LoadDatabaseRequest* load = nullptr) {
  std::vector<proto::TableMeta> out;
  auto ctx = db.BeginReadOnlyContext();
  ASSIGN_OR_RETURN(std::vector<std::string>, names, db.TryListTables(ctx));
  const std::unordered_set<std::string> available(names.begin(), names.end());
  for (const auto& name : names) {
    if (name.starts_with("tlflock_")) {
      continue;
    }
    ASSIGN_OR_RETURN(Table, table, db.GetTable(ctx, name));
    auto stats = db.GetStatistics(ctx, name);
    proto::TableMeta meta;
    meta.set_name(name);
    if (!stats.HasValue() &&
        stats.GetStatus().GetCode() != StatusCode::kNotExists)
      return stats.GetStatus();
    meta.set_rows(stats.HasValue() ? stats.Value().Rows() : 0);
    // Attached databases have no proof of the hash fanout or rank order.
    // Only use key placement constructed by this LoadDatabase request.
    const bool created = load && !load->source_db_prefix().empty();
    const bool identity = created && load->world_size() == 1;
    if (!identity && available.contains(ShardName(name)) &&
        (!created || std::ranges::find(load->shard_tables(), name) !=
                         load->shard_tables().end())) {
      ASSIGN_OR_RETURN(Table, shard, db.GetTable(ctx, ShardName(name)));
      meta.set_sharded(true);
      meta.set_shard_rows(shard.BackingColumnarRowCount());
    }
    meta.set_full_snapshot(created);
    if (created) {
      for (const auto& key : load->key_shards()) {
        if (identity || key.table() != name ||
            !available.contains(ShardName(name, key.key_column())))
          continue;
        meta.add_hash_keys(key.key_column());
        if (!meta.sharded() && meta.hash_keys_size() == 1) {
          ASSIGN_OR_RETURN(Table, shard,
                           db.GetTable(ctx, ShardName(name, key.key_column())));
          meta.set_shard_rows(shard.BackingColumnarRowCount());
        }
      }
      meta.set_replicated(!meta.sharded() && meta.hash_keys().empty());
    }
    const auto& sc = table.GetSchema();
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const auto& col = sc.GetColumn(i);
      const std::string& cn = col.Name().name;
      meta.add_columns(cn);
      (*meta.mutable_value_types())[cn] = static_cast<uint32_t>(col.Type());
      if (stats.HasValue() && stats.Value().Columns() > i) {
        const auto& stat = stats.Value().Column(i);
        if (stat.Distinct() > 0)
          (*meta.mutable_distinct_counts())[cn] =
              stat.Distinct() + (stat.NullCount() > 0);
      }
      const char* tc = col.Type() == ValueType::kInt64    ? "I"
                       : col.Type() == ValueType::kDouble ? "D"
                                                          : "S";
      (*meta.mutable_column_types())[cn] = tc;
      if (*tc == 'I' && !col.IsUnsigned()) {
        meta.add_integer_columns(cn);
      }
      if ((*tc == 'I' && !col.IsUnsigned()) ||
          (col.Type() == ValueType::kVarChar && col.GetCollation() == 0 &&
           !col.IsInterval())) {
        meta.add_shuffle_key_columns(cn);
      }
    }
    out.push_back(std::move(meta));
  }
  RETURN_IF_FAIL(ctx.PreCommit());
  return out;
}

}  // namespace tinylamb::flock
