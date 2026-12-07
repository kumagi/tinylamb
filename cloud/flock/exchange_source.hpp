// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <unordered_set>

#include "cloud/flock/catalog_worker.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"

namespace tinylamb::flock {

// Schema-width-checked scan of the gathered stream. Either executor batch
// format can pull rows without interpreting SQL or opening a catalog table.
class ExchangeSource final : public PipelineSource {
 public:
  explicit ExchangeSource(size_t width) : width_(width) {}
  StatusOr<bool> NextRow(Row& row) {
    if (ended_) return false;
    ASSIGN_OR_RETURN(bool, present, stream_.Next(row));
    if (!present) {
      ended_ = true;
      return false;
    }
    if (row.Count() != width_) return Status::kCorrupt;
    ++received_;
    return true;
  }
  StatusOr<bool> NextBatch(PipelineContext*, DataChunk* out,
                           size_t limit) override {
    out->Reset();
    while (out->Size() < limit) {
      ASSIGN_OR_RETURN(bool, present, NextRow(row_));
      if (!present) break;
      out->Append(row_);
    }
    return out->Size() != 0;
  }
  // The relational executor uses ColumnarChunk directly. Stop on either a
  // row or wire-byte limit so wide rows cannot grow an unbounded batch.
  StatusOr<bool> NextColumnarBatch(const Schema& schema,
                                   relational_detail::ColumnarChunk& chunk) {
    if (ended_) return false;
    const uint64_t start = stream_.BytesRead();
    chunk.InitFromSchema(schema, relational_detail::kColumnarChunkRows);
    do {
      ASSIGN_OR_RETURN(bool, present, NextRow(row_));
      if (!present) break;
      chunk.AppendRow(row_);
    } while (chunk.rows < relational_detail::kColumnarChunkRows &&
             stream_.BytesRead() - start < (4U << 20));
    return chunk.rows != 0;
  }
  std::string Describe() const override { return "ExchangeSource"; }
  uint64_t Received() const { return received_; }

 private:
  RowBlockInput stream_;
  Row row_;
  size_t width_;
  uint64_t received_{0};
  bool ended_{false};
};

// Fused Gather scan, dimension semijoin and projection. Only membership keys
// reach the parent operator; a block with no matches is not end-of-stream.
class MembershipSource final : public PipelineSource {
 public:
  MembershipSource(size_t width, size_t probe, size_t member,
                   const std::unordered_set<int64_t>& domain)
      : stream_(width), probe_(probe), member_(member), domain_(domain) {}

  StatusOr<bool> NextBatch(PipelineContext*, DataChunk* out,
                           size_t limit) override {
    out->Reset();
    while (!ended_ && out->Size() < limit) {
      ASSIGN_OR_RETURN(bool, present, stream_.NextRow(row_));
      if (!present) {
        ended_ = true;
        break;
      }
      const auto& probe = row_[probe_];
      const auto& member = row_[member_];
      if ((!probe.IsNull() &&
           (probe.type != ValueType::kInt64 || probe.IsUnsigned())) ||
          (!member.IsNull() &&
           (member.type != ValueType::kInt64 || member.IsUnsigned()))) {
        return Status::kCorrupt;
      }
      if (!probe.IsNull() && !member.IsNull() &&
          domain_.contains(probe.AsInt64())) {
        out->Append(Row{member});
      }
    }
    return out->Size() != 0;
  }
  std::string Describe() const override { return "MembershipSource"; }
  uint64_t Received() const { return stream_.Received(); }

 private:
  ExchangeSource stream_;
  Row row_;
  size_t probe_, member_;
  const std::unordered_set<int64_t>& domain_;
  bool ended_{false};
};
}  // namespace tinylamb::flock
