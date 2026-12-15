/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "table/pax_chunk/pax_chunk.hpp"

namespace tinylamb::codec_benchmark {

enum class ValueKind : uint8_t { kInt64, kDoubleBits, kVarchar };

struct EncodedBlock {
  std::vector<char> bytes;
  PaxChunk::Scheme scheme{PaxChunk::Scheme::kPlain};
  uint32_t param{0};
  uint32_t row_count{0};
  ValueKind kind{ValueKind::kInt64};
};

std::optional<EncodedBlock> EncodeInt64Block(PaxChunk::Scheme scheme,
                                             std::span<const int64_t> values);
std::optional<EncodedBlock> EncodeDoubleBitsBlock(
    PaxChunk::Scheme scheme, std::span<const uint64_t> values);
std::optional<EncodedBlock> EncodeVarcharBlock(
    PaxChunk::Scheme scheme, std::span<const std::string> values);
void DecodeInt64All(const EncodedBlock& block, std::span<int64_t> output);
bool OpDictRangeFold(const EncodedBlock& block, int64_t low, int64_t high,
                     uint32_t row_offset, std::span<uint64_t> output_mask,
                     uint64_t* count_out);

}  // namespace tinylamb::codec_benchmark
