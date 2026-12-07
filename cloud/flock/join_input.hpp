// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <array>
#include <bit>
#include <charconv>
#include <iostream>
#include <stdexcept>
#include <string_view>

#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"

namespace tinylamb::flock {

inline size_t Unsigned(std::string_view text) {
  size_t value{};
  auto [end, ec] =
      std::from_chars(text.data(), text.data() + text.size(), value);
  if (ec != std::errc{} || end != text.data() + text.size()) {
    throw std::invalid_argument("invalid join argument");
  }
  return value;
}

inline Schema InputSchema(const std::string& name, std::string_view types) {
  if (types.empty() || types.size() > Schema::kMaxColumns) {
    throw std::invalid_argument("invalid join input width");
  }
  std::vector<Column> columns;
  for (char type : types) {
    if (type != 'I' && type != 'S') {
      throw std::invalid_argument("invalid join input type");
    }
    columns.emplace_back(name + std::to_string(columns.size()),
                         type == 'I' ? ValueType::kInt64 : ValueType::kVarChar);
    if (type == 'S') {
      columns.back().SetTextDomain(TextDomain::kString);
    }
  }
  return {name, std::move(columns)};
}

// Each input has its own End (zero rows + total row count). A short pipe
// read is a failed attempt, including when it falls on a batch boundary.
class JoinInput final : public PipelineSource {
 public:
  explicit JoinInput(std::string types) : types_(std::move(types)) {}
  StatusOr<bool> NextBatch(PipelineContext* /*ctx*/, DataChunk* out,
                           size_t limit) override {
    out->Reset();
    if (limit == 0 || ended_) {
      return false;
    }
    if (remaining_ == 0) {
      ASSIGN_OR_RETURN(uint32_t, rows, ReadWord<uint32_t>());
      if (rows > 128) {
        return Status::kCorrupt;
      }
      if (rows == 0) {
        ASSIGN_OR_RETURN(uint64_t, total, ReadWord<uint64_t>());
        if (total != received_) {
          return Status::kCorrupt;
        }
        ended_ = true;
        return false;
      }
      remaining_ = rows;
    }
    const size_t count = std::min<size_t>(remaining_, limit);
    out->Reserve(count);
    for (size_t i = 0; i < count; ++i) {
      Row row;
      row.values_.reserve(types_.size());
      size_t bytes = 0;
      for (char t : types_) {
        if (t == 'I') {
          ASSIGN_OR_RETURN(uint64_t, bits, ReadWord<uint64_t>());
          row.values_.emplace_back(std::bit_cast<int64_t>(bits));
        } else {
          ASSIGN_OR_RETURN(uint32_t, len, ReadWord<uint32_t>());
          if (len > (8U << 20) - bytes) {
            return Status::kCorrupt;
          }
          bytes += len;
          std::string text(len, '\0');
          if (!std::cin.read(text.data(), len)) {
            return Status::kCorrupt;
          }
          row.values_.emplace_back(std::move(text));
        }
      }
      out->Append(std::move(row));
    }
    remaining_ -= count;
    received_ += count;
    return true;
  }
  [[nodiscard]] std::string Describe() const override {
    return "ExchangeSource";
  }
  [[nodiscard]] bool Ended() const { return ended_; }

 private:
  template <class UInt>
  StatusOr<UInt> ReadWord() {
    std::array<unsigned char, sizeof(UInt)> data{};
    if (!std::cin.read(reinterpret_cast<char*>(data.data()),
                       static_cast<std::streamsize>(data.size()))) {
      return Status::kCorrupt;
    }
    UInt value{};
    for (size_t i = 0; i < data.size(); ++i) {
      value |= UInt(data[i]) << (8 * i);
    }
    return value;
  }
  std::string types_;
  uint32_t remaining_{};
  uint64_t received_{};
  bool ended_{};
};

}  // namespace tinylamb::flock
