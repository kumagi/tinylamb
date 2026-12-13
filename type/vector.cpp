/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "type/vector.hpp"

#include <algorithm>
#include <bit>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>
#include <utility>

#include "common/platform/file_io.hpp"

namespace tinylamb {
namespace {

uint16_t ReadU16LE(const char* p) noexcept {
  return static_cast<uint16_t>(
      static_cast<unsigned char>(p[0]) |
      (static_cast<unsigned>(static_cast<unsigned char>(p[1])) << 8U));
}

void WriteU16LE(char* p, uint16_t v) noexcept {
  p[0] = static_cast<char>(v & 0xFFU);
  p[1] = static_cast<char>((v >> 8U) & 0xFFU);
}

uint32_t ReadU32LE(const char* p) noexcept {
  uint32_t v = 0;
  for (size_t i = 0; i < 4; ++i) {
    v |= static_cast<uint32_t>(static_cast<unsigned char>(p[i])) << (8U * i);
  }
  return v;
}

void WriteU32LE(char* p, uint32_t v) noexcept {
  for (size_t i = 0; i < 4; ++i) {
    p[i] = static_cast<char>((v >> (8U * i)) & 0xFFU);
  }
}

uint16_t ReadU16BE(const char* p) noexcept {
  return static_cast<uint16_t>(
      (static_cast<unsigned>(static_cast<unsigned char>(p[0])) << 8U) |
      static_cast<unsigned char>(p[1]));
}

void WriteU16BE(char* p, uint16_t v) noexcept {
  p[0] = static_cast<char>((v >> 8U) & 0xFFU);
  p[1] = static_cast<char>(v & 0xFFU);
}

uint32_t ReadU32BE(const char* p) noexcept {
  return (static_cast<uint32_t>(static_cast<unsigned char>(p[0])) << 24U) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[1])) << 16U) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[2])) << 8U) |
         static_cast<uint32_t>(static_cast<unsigned char>(p[3]));
}

void WriteU32BE(char* p, uint32_t v) noexcept {
  p[0] = static_cast<char>((v >> 24U) & 0xFFU);
  p[1] = static_cast<char>((v >> 16U) & 0xFFU);
  p[2] = static_cast<char>((v >> 8U) & 0xFFU);
  p[3] = static_cast<char>(v & 0xFFU);
}

bool HexFloatUnderflowsToZero(std::string_view hex_body) {
  double d = 0.0;
  const char* end = hex_body.data() + hex_body.size();
  const auto [dptr, dec] =
      std::from_chars(hex_body.data(), end, d, std::chars_format::hex);
  if (dptr != end) {
    return false;
  }
  if (dec == std::errc{}) {
    return std::isfinite(d) &&
           std::abs(d) <=
               static_cast<double>(std::numeric_limits<float>::max());
  }
  if (dec != std::errc::result_out_of_range) {
    return false;
  }
  const size_t p_pos = hex_body.find_first_of("pP");
  const std::string_view mantissa = hex_body.substr(0, p_pos);
  int64_t msd_bit = 0;
  bool found_nz = false;
  bool seen_dot = false;
  int64_t int_digits_after_nz = 0;
  int64_t frac_zeros_before_nz = 0;
  for (char c : mantissa) {
    if (c == '.') {
      seen_dot = true;
      continue;
    }
    if (!found_nz) {
      if (c != '0') {
        found_nz = true;
        if (seen_dot) {
          msd_bit = -(frac_zeros_before_nz + 1) * 4;
        }
      } else if (seen_dot) {
        ++frac_zeros_before_nz;
      }
    } else if (!seen_dot) {
      ++int_digits_after_nz;
    }
  }
  if (!found_nz) {
    return true;
  }
  msd_bit += int_digits_after_nz * 4;
  int64_t p_exp = 0;
  if (p_pos != std::string_view::npos) {
    std::string_view exp_sv = hex_body.substr(p_pos + 1);
    bool exp_neg = false;
    if (exp_sv.starts_with('-')) {
      exp_neg = true;
      exp_sv.remove_prefix(1);
    } else if (exp_sv.starts_with('+')) {
      exp_sv.remove_prefix(1);
    }
    constexpr int64_t kClamp = std::numeric_limits<int64_t>::max() / 4;
    int64_t mag = 0;
    for (char c : exp_sv) {
      if (c < '0' || c > '9') {
        return false;
      }
      if (mag < kClamp) {
        mag = std::min(kClamp, mag * 10 + (c - '0'));
      }
    }
    p_exp = exp_neg ? -mag : mag;
  }
  return (msd_bit + p_exp) < 0;
}

// Preserve the signed decimal and hexadecimal forms accepted by strtof,
// independently of the host's decimal separator.
bool ParseVectorElement(std::string_view number, float* out) {
  const bool negative = number.starts_with('-');
  if (negative || number.starts_with('+')) {
    number.remove_prefix(1);
  }
  const bool hex = number.starts_with("0x") || number.starts_with("0X");
  if (hex) {
    number.remove_prefix(2);
  }
  if (number.empty() || number.starts_with('-')) {
    return false;
  }
  const auto format = hex ? std::chars_format::hex : std::chars_format::general;
  const char* end = number.data() + number.size();
  float value = 0;
  const auto [ptr, ec] = std::from_chars(
      number.data(), number.data() + number.size(), value, format);
  if (ptr != end) {
    return false;
  }
  if (ec == std::errc::result_out_of_range) {
    if (hex) {
      if (!HexFloatUnderflowsToZero(number)) {
        return false;
      }
      value = 0.0f;
    } else {
      // from_chars reports both overflow and rounding to zero as out of range.
      // The classic stream accepts the latter, matching strtof.
      std::istringstream stream{std::string(number)};
      stream.imbue(std::locale::classic());
      if (!(stream >> value) || !stream.eof()) {
        return false;
      }
    }
  } else if (ec != std::errc{}) {
    return false;
  }
  *out = negative ? -value : value;
  return std::isfinite(value);
}

void SkipSpaces(std::string_view* sv) noexcept {
  while (!sv->empty() &&
         std::isspace(static_cast<unsigned char>(sv->front())) != 0) {
    sv->remove_prefix(1);
  }
}

}  // namespace

Status EncodeVectorPayload(std::span<const float> elems, std::string* out) {
  if (elems.empty() || elems.size() > kMaxVectorDimension) {
    return StatusError(StatusCode::kInvalidArgument,
                       "vector dimension must be between 1 and " +
                           std::to_string(kMaxVectorDimension));
  }
  const auto dim = static_cast<uint16_t>(elems.size());
  out->resize(VectorPayloadBytes(dim));
  char* dst = out->data();
  WriteU16LE(dst, dim);
  dst += sizeof(uint16_t);
  for (const float f : elems) {
    if (!std::isfinite(f)) {
      out->clear();
      return StatusError(StatusCode::kInvalidArgument,
                         "vector elements must be finite");
    }
    WriteU32LE(dst, std::bit_cast<uint32_t>(f));
    dst += sizeof(uint32_t);
  }
  return Status::kSuccess;
}

Status PeekVectorDimension(std::string_view raw, uint16_t* out_dim) {
  if (raw.size() < sizeof(uint16_t)) {
    return StatusError(StatusCode::kCorrupt, "truncated vector payload");
  }
  const char* bytes = raw.data();
  const uint16_t dim = ReadU16LE(bytes);
  if (dim == 0 || dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kCorrupt, "invalid vector dimension");
  }
  if (raw.size() != VectorPayloadBytes(dim)) {
    return StatusError(StatusCode::kCorrupt,
                       "vector payload byte length mismatch");
  }
  if (out_dim != nullptr) {
    *out_dim = dim;
  }
  return Status::kSuccess;
}

Status DecodeVectorPayload(std::string_view raw, uint16_t* out_dim,
                           std::vector<float>* out_elems) {
  uint16_t dim = 0;
  RETURN_IF_FAIL(PeekVectorDimension(raw, &dim));
  const char* p = raw.data() + sizeof(uint16_t);
  out_elems->resize(dim);
  for (uint16_t i = 0; i < dim; ++i) {
    const auto f = std::bit_cast<float>(ReadU32LE(p));
    if (!std::isfinite(f)) {
      return StatusError(StatusCode::kCorrupt,
                         "non-finite element in stored vector payload");
    }
    (*out_elems)[i] = f;
    p += sizeof(uint32_t);
  }
  if (out_dim != nullptr) {
    *out_dim = dim;
  }
  return Status::kSuccess;
}

Status ParseVectorText(std::string_view text,
                       std::optional<uint16_t> expected_dim,
                       std::string* out_payload) {
  SkipSpaces(&text);
  if (text.empty() || text.front() != '[') {
    return StatusError(StatusCode::kInvalidArgument,
                       "vector text must start with '['");
  }
  text.remove_prefix(1);
  SkipSpaces(&text);
  if (text.empty() || text.front() == ']') {
    return StatusError(StatusCode::kInvalidArgument,
                       "vector must have at least 1 dimension");
  }
  std::vector<float> elems;
  if (expected_dim.has_value()) {
    elems.reserve(*expected_dim);
  }
  while (true) {
    SkipSpaces(&text);
    const size_t sep = text.find_first_of(",]");
    if (sep == std::string_view::npos) {
      return StatusError(StatusCode::kInvalidArgument,
                         "unterminated vector text literal");
    }
    std::string_view token = text.substr(0, sep);
    while (!token.empty() &&
           std::isspace(static_cast<unsigned char>(token.back())) != 0) {
      token.remove_suffix(1);
    }
    if (token.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "empty element in vector literal");
    }
    float val = 0;
    if (!ParseVectorElement(token, &val)) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "invalid or non-finite vector element: " + std::string(token));
    }
    if (elems.size() >= kMaxVectorDimension) {
      return StatusError(StatusCode::kInvalidArgument,
                         "vector dimension exceeds maximum (" +
                             std::to_string(kMaxVectorDimension) + ")");
    }
    elems.push_back(val);
    const char delim = text[sep];
    text.remove_prefix(sep + 1);
    if (delim == ']') {
      break;
    }
  }
  SkipSpaces(&text);
  if (!text.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "trailing characters after vector literal");
  }
  if (expected_dim.has_value() && elems.size() != *expected_dim) {
    return StatusError(StatusCode::kInvalidArgument,
                       "vector dimension mismatch: expected " +
                           std::to_string(*expected_dim) + ", got " +
                           std::to_string(elems.size()));
  }
  return EncodeVectorPayload(elems, out_payload);
}

StatusOr<std::string> FormatVectorText(std::string_view payload) {
  uint16_t dim = 0;
  std::vector<float> elems;
  RETURN_IF_FAIL(DecodeVectorPayload(payload, &dim, &elems));
  std::ostringstream os;
  os.imbue(std::locale::classic());
  os << '[';
  for (uint16_t i = 0; i < dim; ++i) {
    if (i > 0) {
      os << ',';
    }
    os << std::setprecision(9) << elems[i];
  }
  os << ']';
  return os.str();
}

Status EncodeVectorPgBinary(std::string_view payload, std::string* out) {
  uint16_t dim = 0;
  std::vector<float> elems;
  RETURN_IF_FAIL(DecodeVectorPayload(payload, &dim, &elems));
  // pgvector binary: [int16 dim BE][int16 unused=0 BE][float4[dim] BE]
  out->resize(4 + (static_cast<size_t>(dim) * sizeof(uint32_t)));
  char* dst = out->data();
  WriteU16BE(dst, dim);
  WriteU16BE(dst + 2, 0);
  dst += 4;
  for (uint16_t i = 0; i < dim; ++i) {
    WriteU32BE(dst, std::bit_cast<uint32_t>(elems[i]));
    dst += 4;
  }
  return Status::kSuccess;
}

Status DecodeVectorPgBinary(std::string_view wire,
                            std::optional<uint16_t> expected_dim,
                            std::string* out_payload) {
  if (wire.size() < 4) {
    return StatusError(StatusCode::kInvalidArgument,
                       "truncated pgvector binary payload");
  }
  const char* bytes = wire.data();
  const uint16_t dim = ReadU16BE(bytes);
  const uint16_t unused = ReadU16BE(bytes + 2);
  if (unused != 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "non-zero reserved field in pgvector binary payload");
  }
  if (dim == 0 || dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid dimension in pgvector binary payload");
  }
  if (expected_dim.has_value() && dim != *expected_dim) {
    return StatusError(StatusCode::kInvalidArgument,
                       "pgvector binary dimension mismatch");
  }
  if (wire.size() != 4 + (static_cast<size_t>(dim) * sizeof(uint32_t))) {
    return StatusError(StatusCode::kInvalidArgument,
                       "pgvector binary payload byte length mismatch");
  }
  std::vector<float> elems(dim);
  const char* p = wire.data() + 4;
  for (uint16_t i = 0; i < dim; ++i) {
    const auto f = std::bit_cast<float>(ReadU32BE(p));
    if (!std::isfinite(f)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "non-finite element in pgvector binary payload");
    }
    elems[i] = f;
    p += 4;
  }
  return EncodeVectorPayload(elems, out_payload);
}

StatusOr<double> VectorCosineDistanceRaw(std::span<const float> a,
                                         std::span<const float> b) {
  if (a.size() != b.size()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "different vector dimensions: " + std::to_string(a.size()) + " and " +
            std::to_string(b.size()));
  }
  if (a.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "vector dimension must be positive");
  }
  // pgvector reference kernel (vector_cosine_distance in vector.c):
  // accumulates dot, norma, normb in float, computes double similarity,
  // clamps to [-1.0, 1.0], returns 1.0 - similarity (NaN for zero vector).
  float dot = 0.0F;
  float norm_a = 0.0F;
  float norm_b = 0.0F;
  for (size_t i = 0; i < a.size(); ++i) {
    dot += a[i] * b[i];
    norm_a += a[i] * a[i];
    norm_b += b[i] * b[i];
  }
  const double denom =
      std::sqrt(static_cast<double>(norm_a) * static_cast<double>(norm_b));
  if (denom == 0.0 || !std::isfinite(denom) || !std::isfinite(dot)) {
    if (norm_a == 0.0F || norm_b == 0.0F) {
      return std::numeric_limits<double>::quiet_NaN();
    }
    // Fallback to double accumulation if float squares overflowed to +inf
    // for extreme finite binary32 values.
    double d_dot = 0.0;
    double d_na = 0.0;
    double d_nb = 0.0;
    for (size_t i = 0; i < a.size(); ++i) {
      const auto ai = static_cast<double>(a[i]);
      const auto bi = static_cast<double>(b[i]);
      d_dot += ai * bi;
      d_na += ai * ai;
      d_nb += bi * bi;
    }
    const double d_denom = std::sqrt(d_na) * std::sqrt(d_nb);
    if (d_denom == 0.0) {
      return std::numeric_limits<double>::quiet_NaN();
    }
    double sim = d_dot / d_denom;
    sim = std::clamp(sim, -1.0, 1.0);
    return 1.0 - sim;
  }
  double sim = static_cast<double>(dot) / denom;
  sim = std::clamp(sim, -1.0, 1.0);
  return 1.0 - sim;
}

StatusOr<double> VectorCosineDistance(std::string_view a_payload,
                                      std::string_view b_payload) {
  uint16_t dim_a = 0;
  uint16_t dim_b = 0;
  std::vector<float> a;
  std::vector<float> b;
  RETURN_IF_FAIL(DecodeVectorPayload(a_payload, &dim_a, &a));
  RETURN_IF_FAIL(DecodeVectorPayload(b_payload, &dim_b, &b));
  return VectorCosineDistanceRaw(a, b);
}

// --- SplitVectorBlock (Reversible FP32 hi/lo 16-bit split) ---

StatusOr<SplitVectorBlock> SplitVectorBlock::Build(
    uint16_t dim,
    const std::vector<std::optional<std::string_view>>& payloads) {
  if (dim == 0 || dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid vector dimension for SplitVectorBlock");
  }
  SplitVectorBlock blk;
  blk.dim = dim;
  blk.row_count = static_cast<uint32_t>(payloads.size());
  blk.nulls.assign(blk.row_count, 0);
  blk.is_zero.assign(blk.row_count, 0);
  blk.hi_stream.assign(static_cast<size_t>(blk.row_count) * dim, 0);
  blk.lo_stream.assign(static_cast<size_t>(blk.row_count) * dim, 0);
  blk.norm_lo.assign(blk.row_count, 0.0);
  blk.norm_hi.assign(blk.row_count, 0.0);
  blk.err_bound.assign(blk.row_count, 0.0);

  bool all_lo_zero = true;
  std::vector<float> elems;
  for (uint32_t r = 0; r < blk.row_count; ++r) {
    const auto& payload = payloads[r];
    if (!payload.has_value()) {
      blk.nulls[r] = 1;
      continue;
    }
    uint16_t row_dim = 0;
    RETURN_IF_FAIL(DecodeVectorPayload(*payload, &row_dim, &elems));
    if (row_dim != dim) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row vector dimension mismatch in SplitVectorBlock");
    }
    const size_t base = static_cast<size_t>(r) * dim;
    double norm_sq = 0.0;
    double err_sq = 0.0;
    float norm_sq_f = 0.0F;
    for (uint16_t j = 0; j < dim; ++j) {
      const auto bits = std::bit_cast<uint32_t>(elems[j]);
      const auto hi = static_cast<uint16_t>(bits >> 16U);
      const auto lo = static_cast<uint16_t>(bits & 0xFFFFU);
      blk.hi_stream[base + j] = hi;
      blk.lo_stream[base + j] = lo;
      if (lo != 0) {
        all_lo_zero = false;
      }
      const auto h_val = std::bit_cast<float>(static_cast<uint32_t>(hi) << 16U);
      const auto v_d = static_cast<double>(elems[j]);
      const double diff = v_d - static_cast<double>(h_val);
      norm_sq += v_d * v_d;
      err_sq += diff * diff;
      norm_sq_f += elems[j] * elems[j];
    }
    if (norm_sq == 0.0) {
      blk.is_zero[r] = 1;
      continue;
    }
    // If FP32 squared-norm accumulation underflows, enters subnormal precision,
    // or overflows to Inf, leave norm_lo = 0 so CosineDistanceInterval returns
    // false and FilterRange always falls back to the exact reference kernel.
    constexpr float kMinSafeFloatSq = 1e-30F;
    if (!std::isfinite(norm_sq_f) || norm_sq_f < kMinSafeFloatSq) {
      blk.norm_lo[r] = 0.0;
      blk.norm_hi[r] = std::sqrt(norm_sq);
      blk.err_bound[r] = std::sqrt(err_sq) * (1.0 + 1e-9);
      continue;
    }
    const double nrm = std::sqrt(norm_sq);
    // Outward-rounded norm interval covering float-accumulation rounding.
    const double rel_margin =
        (static_cast<double>(dim + 4) * 1.1920929e-7) + 1e-6;
    blk.norm_lo[r] = std::max(0.0, nrm * (1.0 - rel_margin));
    blk.norm_hi[r] = nrm * (1.0 + rel_margin);
    blk.err_bound[r] = std::sqrt(err_sq) * (1.0 + 1e-9);
  }
  blk.lo_all_zero = all_lo_zero;
  if (all_lo_zero) {
    blk.lo_stream.clear();
    blk.lo_stream.shrink_to_fit();
  }
  return blk;
}

Status SplitVectorBlock::ReconstructRow(uint32_t row_idx,
                                        std::string* out_payload) const {
  if (row_idx >= row_count || nulls[row_idx] != 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot reconstruct NULL or out-of-range vector row");
  }
  out_payload->resize(VectorPayloadBytes(dim));
  char* dst = out_payload->data();
  WriteU16LE(dst, dim);
  dst += sizeof(uint16_t);
  const size_t base = static_cast<size_t>(row_idx) * dim;
  for (uint16_t j = 0; j < dim; ++j) {
    const uint32_t hi = static_cast<uint32_t>(hi_stream[base + j]) << 16U;
    const uint32_t lo =
        lo_all_zero ? 0U : static_cast<uint32_t>(lo_stream[base + j]);
    WriteU32LE(dst, hi | lo);
    dst += sizeof(uint32_t);
  }
  return Status::kSuccess;
}

bool SplitVectorBlock::CosineDistanceInterval(uint32_t row_idx,
                                              std::span<const float> q,
                                              double q_norm, double* out_lo,
                                              double* out_hi) const {
  if (row_idx >= row_count || nulls[row_idx] != 0 || is_zero[row_idx] != 0 ||
      q.size() != dim || q_norm <= 0.0 || !std::isfinite(q_norm)) {
    return false;
  }
  const double n_lo = norm_lo[row_idx];
  const double n_hi = norm_hi[row_idx];
  const double eb = err_bound[row_idx];
  if (n_lo <= 0.0 || n_lo > n_hi || eb < 0.0 || !std::isfinite(n_lo) ||
      !std::isfinite(n_hi) || !std::isfinite(eb)) {
    return false;
  }
  // Guard against FP32 squared-norm underflow/subnormal/overflow on the query
  // side and FP32 dot-product overflow.
  constexpr float kMinSafeFloatSq = 1e-30F;
  float q_norm_sq_f = 0.0F;
  for (uint16_t j = 0; j < dim; ++j) {
    q_norm_sq_f += q[j] * q[j];
  }
  if (!std::isfinite(q_norm_sq_f) || q_norm_sq_f < kMinSafeFloatSq) {
    return false;
  }
  if (n_hi * q_norm >=
      0.25 * static_cast<double>(std::numeric_limits<float>::max())) {
    return false;
  }
  const size_t base = static_cast<size_t>(row_idx) * dim;
  double h_dot_q = 0.0;
  for (uint16_t j = 0; j < dim; ++j) {
    const auto h_val =
        std::bit_cast<float>(static_cast<uint32_t>(hi_stream[base + j]) << 16U);
    h_dot_q += static_cast<double>(h_val) * static_cast<double>(q[j]);
  }
  if (!std::isfinite(h_dot_q)) {
    return false;
  }
  // Cauchy-Schwarz error + conservative float-accumulation rounding slack
  // (including subnormal product underflow bound dim * FLT_MIN).
  const double subnormal_slack =
      static_cast<double>(dim + 4) *
      static_cast<double>(std::numeric_limits<float>::min());
  const double fp_slack =
      ((static_cast<double>(dim + 8) * 1.1920929e-7) * n_hi * q_norm) +
      subnormal_slack;
  const double margin = (err_bound[row_idx] * q_norm) + fp_slack;
  const double dot_lo = h_dot_q - margin;
  const double dot_hi = h_dot_q + margin;

  const double q_lo =
      q_norm * (1.0 - (static_cast<double>(dim + 4) * 1.1920929e-7 + 1e-6));
  const double q_hi =
      q_norm * (1.0 + (static_cast<double>(dim + 4) * 1.1920929e-7 + 1e-6));
  const double denom_lo = n_lo * q_lo;
  const double denom_hi = n_hi * q_hi;
  if (denom_lo <= 0.0 || !std::isfinite(denom_hi)) {
    return false;
  }

  // Divide [dot_lo, dot_hi] by [denom_lo, denom_hi] conservatively.
  const double sim_hi = std::clamp(
      dot_hi >= 0.0 ? (dot_hi / denom_lo) : (dot_hi / denom_hi), -1.0, 1.0);
  const double sim_lo = std::clamp(
      dot_lo >= 0.0 ? (dot_lo / denom_hi) : (dot_lo / denom_lo), -1.0, 1.0);
  *out_lo = std::max(0.0, 1.0 - sim_hi);
  *out_hi = std::min(2.0, 1.0 - sim_lo);
  return std::isfinite(*out_lo) && std::isfinite(*out_hi) && *out_lo <= *out_hi;
}

Status SplitVectorBlock::FilterRange(std::span<const float> q, double threshold,
                                     std::vector<uint32_t>* matched_rows,
                                     SplitVectorScanStats* stats,
                                     bool strict_less) const {
  if (q.size() != dim) {
    return StatusError(StatusCode::kInvalidArgument,
                       "query vector dimension mismatch");
  }
  matched_rows->clear();
  if (std::isnan(threshold)) {
    return Status::kSuccess;
  }
  double q_norm_sq = 0.0;
  for (const float v : q) {
    if (!std::isfinite(v)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "query vector contains non-finite value");
    }
    q_norm_sq += static_cast<double>(v) * static_cast<double>(v);
  }
  const double q_norm = std::sqrt(q_norm_sq);

  std::string q_payload;
  RETURN_IF_FAIL(EncodeVectorPayload(q, &q_payload));
  std::string recon_payload;
  const uint64_t hi_row_bytes = static_cast<uint64_t>(dim) * sizeof(uint16_t);
  const uint64_t lo_row_bytes =
      lo_all_zero ? 0ULL : static_cast<uint64_t>(dim) * sizeof(uint16_t);

  for (uint32_t r = 0; r < row_count; ++r) {
    if (stats != nullptr) {
      ++stats->rows_scanned;
    }
    if (nulls[r] != 0 || is_zero[r] != 0 || q_norm == 0.0) {
      if (stats != nullptr) {
        ++stats->null_or_zero_rows;
      }
      continue;
    }
    double lo = 0.0;
    double hi = 2.0;
    if (stats != nullptr) {
      stats->hi_bytes_read += hi_row_bytes;
    }
    if (CosineDistanceInterval(r, q, q_norm, &lo, &hi)) {
      const bool accepted = strict_less ? (hi < threshold) : (hi <= threshold);
      const bool rejected = strict_less ? (lo >= threshold) : (lo > threshold);
      if (accepted) {
        matched_rows->push_back(r);
        if (stats != nullptr) {
          ++stats->decided_by_hi_only;
          ++stats->accepted_by_hi_only;
        }
        continue;
      }
      if (rejected) {
        if (stats != nullptr) {
          ++stats->decided_by_hi_only;
          ++stats->rejected_by_hi_only;
        }
        continue;
      }
    }
    // Boundary row or unsafe denominator: read lo_stream, reconstruct exact
    // FP32 bits, and evaluate the exact reference cosine distance kernel.
    RETURN_IF_FAIL(ReconstructRow(r, &recon_payload));
    if (stats != nullptr) {
      ++stats->reconstructed_rows;
      stats->lo_bytes_read += lo_row_bytes;
    }
    ASSIGN_OR_RETURN(double, dist,
                     VectorCosineDistance(recon_payload, q_payload));
    const bool exact_match =
        !std::isnan(dist) &&
        (strict_less ? (dist < threshold) : (dist <= threshold));
    if (exact_match) {
      matched_rows->push_back(r);
    }
  }
  return Status::kSuccess;
}

namespace {

Status WriteAllFd(int fd, const void* buf, size_t len) {
  const auto* p = static_cast<const char*>(buf);
  size_t off = 0;
  while (off < len) {
    const ssize_t n = platform::Write(fd, p + off, len - off);
    if (n <= 0) {
      if (n < 0 && errno == EINTR) {
        continue;
      }
      return StatusError(StatusCode::kIOError,
                         "write failed for split vector file");
    }
    off += static_cast<size_t>(n);
  }
  return Status::kSuccess;
}

Status PreadAllFd(int fd, void* buf, size_t len, uint64_t offset) {
  auto* p = static_cast<char*>(buf);
  size_t off = 0;
  while (off < len) {
    const ssize_t n = platform::Pread(fd, p + off, len - off,
                                      static_cast<int64_t>(offset + off));
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return StatusError(StatusCode::kIOError,
                         "pread failed for split vector file");
    }
    if (n == 0) {
      return StatusError(StatusCode::kCorrupt, "truncated split vector file");
    }
    off += static_cast<size_t>(n);
  }
  return Status::kSuccess;
}

struct SplitFileHeader {
  uint32_t magic;
  uint32_t version;
  uint16_t dim;
  uint8_t lo_all_zero;
  uint8_t reserved;
  uint32_t row_count;
  uint64_t lo_offset;
  uint64_t checkpoint_lsn;
};

}  // namespace

Status SplitVectorBlock::WriteToFile(
    const std::string& path,
    const std::vector<std::pair<uint64_t, uint32_t>>& row_keys,
    uint64_t checkpoint_lsn) const {
  if (row_keys.size() != row_count) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SplitVectorBlock::WriteToFile row_keys size mismatch");
  }
  const std::string tmp_path = path + ".tmp";
  const int fd = platform::OpenFile(
      tmp_path,
      platform::OpenFlags{.mode = platform::OpenMode::kReadWrite,
                          .create = true,
                          .truncate = true},
      0644);
  if (fd < 0) {
    return StatusError(StatusCode::kIOError,
                       "failed to open split vector file for writing");
  }

  const uint64_t keys_bytes =
      static_cast<uint64_t>(row_count) * (sizeof(uint64_t) + sizeof(uint32_t));
  const uint64_t nulls_bytes = row_count;
  const uint64_t zero_bytes = row_count;
  const uint64_t norm_bytes =
      static_cast<uint64_t>(row_count) * sizeof(double) * 3ULL;
  const uint64_t hi_bytes =
      static_cast<uint64_t>(hi_stream.size()) * sizeof(uint16_t);
  const uint64_t lo_offset = sizeof(SplitFileHeader) + keys_bytes +
                             nulls_bytes + zero_bytes + norm_bytes + hi_bytes;

  SplitFileHeader hdr{};
  hdr.magic = SplitVectorFileReader::kFormatMagic;
  hdr.version = SplitVectorFileReader::kFormatVersion;
  hdr.dim = dim;
  hdr.lo_all_zero = lo_all_zero ? 1 : 0;
  hdr.reserved = 0;
  hdr.row_count = row_count;
  hdr.lo_offset = lo_offset;
  hdr.checkpoint_lsn = checkpoint_lsn;

  Status st = WriteAllFd(fd, &hdr, sizeof(hdr));
  if (st == Status::kSuccess && row_count > 0) {
    std::string keys_buf(keys_bytes, '\0');
    char* kp = keys_buf.data();
    for (const auto& [page_id, slot] : row_keys) {
      std::memcpy(kp, &page_id, sizeof(page_id));
      kp += sizeof(page_id);
      std::memcpy(kp, &slot, sizeof(slot));
      kp += sizeof(slot);
    }
    st = WriteAllFd(fd, keys_buf.data(), keys_buf.size());
  }
  if (st == Status::kSuccess && row_count > 0) {
    st = WriteAllFd(fd, nulls.data(), nulls.size());
  }
  if (st == Status::kSuccess && row_count > 0) {
    st = WriteAllFd(fd, is_zero.data(), is_zero.size());
  }
  if (st == Status::kSuccess && row_count > 0) {
    st = WriteAllFd(fd, norm_lo.data(), norm_lo.size() * sizeof(double));
  }
  if (st == Status::kSuccess && row_count > 0) {
    st = WriteAllFd(fd, norm_hi.data(), norm_hi.size() * sizeof(double));
  }
  if (st == Status::kSuccess && row_count > 0) {
    st = WriteAllFd(fd, err_bound.data(), err_bound.size() * sizeof(double));
  }
  if (st == Status::kSuccess && !hi_stream.empty()) {
    st = WriteAllFd(fd, hi_stream.data(), hi_stream.size() * sizeof(uint16_t));
  }
  if (st == Status::kSuccess && !lo_all_zero && !lo_stream.empty()) {
    st = WriteAllFd(fd, lo_stream.data(), lo_stream.size() * sizeof(uint16_t));
  }
  if (st == Status::kSuccess && platform::DataSync(fd) != 0) {
    st =
        StatusError(StatusCode::kIOError, "fsync failed for split vector file");
  }
  if (platform::CloseFile(fd) != 0 && st == Status::kSuccess) {
    st =
        StatusError(StatusCode::kIOError, "close failed for split vector file");
  }
  std::error_code ec;
  if (st != Status::kSuccess) {
    std::filesystem::remove(tmp_path, ec);
    return st;
  }
  std::filesystem::rename(tmp_path, path, ec);
  if (ec) {
    std::filesystem::remove(tmp_path, ec);
    return StatusError(StatusCode::kIOError,
                       "rename failed for split vector file");
  }
  return Status::kSuccess;
}

SplitVectorFileReader::~SplitVectorFileReader() {
  if (fd_ >= 0) {
    platform::ReleaseFile(fd_);
    fd_ = -1;
  }
}

SplitVectorFileReader::SplitVectorFileReader(
    SplitVectorFileReader&& other) noexcept
    : fd_(other.fd_),
      lo_offset_(other.lo_offset_),
      checkpoint_lsn_(other.checkpoint_lsn_),
      block_(std::move(other.block_)),
      row_keys_(std::move(other.row_keys_)) {
  other.fd_ = -1;
  other.lo_offset_ = 0;
  other.checkpoint_lsn_ = 0;
  other.block_ = SplitVectorBlock{};
  other.row_keys_.clear();
}

SplitVectorFileReader& SplitVectorFileReader::operator=(
    SplitVectorFileReader&& other) noexcept {
  if (this != &other) {
    if (fd_ >= 0) {
      platform::ReleaseFile(fd_);
    }
    fd_ = other.fd_;
    lo_offset_ = other.lo_offset_;
    checkpoint_lsn_ = other.checkpoint_lsn_;
    block_ = std::move(other.block_);
    row_keys_ = std::move(other.row_keys_);
    other.fd_ = -1;
    other.lo_offset_ = 0;
    other.checkpoint_lsn_ = 0;
    other.block_ = SplitVectorBlock{};
    other.row_keys_.clear();
  }
  return *this;
}

StatusOr<uint64_t> SplitVectorFileReader::ReadCheckpointLSN(
    const std::string& path) {
  const int fd = platform::OpenFile(
      path, platform::OpenFlags{.mode = platform::OpenMode::kReadOnly});
  if (fd < 0) {
    return StatusError(StatusCode::kNotExists,
                       "split vector file not found: " + path);
  }
  SplitFileHeader hdr{};
  const Status st = PreadAllFd(fd, &hdr, sizeof(hdr), 0);
  platform::ReleaseFile(fd);
  RETURN_IF_FAIL(st);
  if (hdr.magic != kFormatMagic || hdr.version != kFormatVersion ||
      hdr.dim == 0 || hdr.dim > kMaxVectorDimension) {
    return StatusError(StatusCode::kCorrupt, "invalid split vector header");
  }
  return hdr.checkpoint_lsn;
}

StatusOr<SplitVectorFileReader> SplitVectorFileReader::Open(
    const std::string& path) {
  const int fd = platform::OpenFile(
      path, platform::OpenFlags{.mode = platform::OpenMode::kReadOnly});
  if (fd < 0) {
    return StatusError(StatusCode::kNotExists,
                       "split vector file not found: " + path);
  }
  SplitVectorFileReader reader;
  reader.fd_ = fd;

  SplitFileHeader hdr{};
  RETURN_IF_FAIL(PreadAllFd(fd, &hdr, sizeof(hdr), 0));
  if (hdr.magic != kFormatMagic || hdr.version != kFormatVersion ||
      hdr.dim == 0 || hdr.dim > kMaxVectorDimension || hdr.lo_all_zero > 1) {
    return StatusError(StatusCode::kCorrupt, "invalid split vector header");
  }
  const uint64_t per_row_bytes =
      static_cast<uint64_t>(sizeof(uint64_t) + sizeof(uint32_t)) + 2 +
      (3 * sizeof(double)) +
      (static_cast<uint64_t>(hdr.dim) * sizeof(uint16_t));
  if (hdr.lo_offset < sizeof(hdr) ||
      static_cast<uint64_t>(hdr.row_count) >
          (hdr.lo_offset - sizeof(hdr)) / per_row_bytes ||
      sizeof(hdr) + (static_cast<uint64_t>(hdr.row_count) * per_row_bytes) !=
          hdr.lo_offset) {
    return StatusError(StatusCode::kCorrupt,
                       "split vector file lo_offset mismatch");
  }
  const uint64_t expected_lo_bytes =
      hdr.lo_all_zero != 0
          ? 0ULL
          : (static_cast<uint64_t>(hdr.row_count) *
             static_cast<uint64_t>(hdr.dim) * sizeof(uint16_t));
  if (expected_lo_bytes >
      std::numeric_limits<uint64_t>::max() - hdr.lo_offset) {
    return StatusError(StatusCode::kCorrupt,
                       "split vector file expected size overflow");
  }
  const uint64_t expected_file_size = hdr.lo_offset + expected_lo_bytes;
  int64_t file_size = 0;
  if (platform::FileSize(fd, &file_size) != 0 || file_size < 0 ||
      std::cmp_not_equal(file_size, expected_file_size)) {
    return StatusError(StatusCode::kCorrupt,
                       "split vector file size does not match header");
  }
  reader.lo_offset_ = hdr.lo_offset;
  reader.checkpoint_lsn_ = hdr.checkpoint_lsn;
  reader.block_.dim = hdr.dim;
  reader.block_.row_count = hdr.row_count;
  reader.block_.lo_all_zero = (hdr.lo_all_zero != 0);

  uint64_t off = sizeof(hdr);
  const uint32_t n = hdr.row_count;
  reader.row_keys_.resize(n);
  if (n > 0) {
    const size_t keys_bytes =
        static_cast<size_t>(n) * (sizeof(uint64_t) + sizeof(uint32_t));
    std::string keys_buf(keys_bytes, '\0');
    RETURN_IF_FAIL(PreadAllFd(fd, keys_buf.data(), keys_buf.size(), off));
    off += keys_bytes;
    const char* kp = keys_buf.data();
    for (uint32_t i = 0; i < n; ++i) {
      uint64_t page_id = 0;
      uint32_t slot = 0;
      std::memcpy(&page_id, kp, sizeof(page_id));
      kp += sizeof(page_id);
      std::memcpy(&slot, kp, sizeof(slot));
      kp += sizeof(slot);
      reader.row_keys_[i] = {page_id, slot};
    }

    reader.block_.nulls.resize(n);
    RETURN_IF_FAIL(PreadAllFd(fd, reader.block_.nulls.data(), n, off));
    off += n;

    reader.block_.is_zero.resize(n);
    RETURN_IF_FAIL(PreadAllFd(fd, reader.block_.is_zero.data(), n, off));
    off += n;

    reader.block_.norm_lo.resize(n);
    RETURN_IF_FAIL(
        PreadAllFd(fd, reader.block_.norm_lo.data(), n * sizeof(double), off));
    off += static_cast<uint64_t>(n) * sizeof(double);

    reader.block_.norm_hi.resize(n);
    RETURN_IF_FAIL(
        PreadAllFd(fd, reader.block_.norm_hi.data(), n * sizeof(double), off));
    off += static_cast<uint64_t>(n) * sizeof(double);

    reader.block_.err_bound.resize(n);
    RETURN_IF_FAIL(PreadAllFd(fd, reader.block_.err_bound.data(),
                              n * sizeof(double), off));
    off += static_cast<uint64_t>(n) * sizeof(double);

    reader.block_.hi_stream.resize(static_cast<size_t>(n) * hdr.dim);
    const size_t hi_bytes = reader.block_.hi_stream.size() * sizeof(uint16_t);
    RETURN_IF_FAIL(
        PreadAllFd(fd, reader.block_.hi_stream.data(), hi_bytes, off));
    off += hi_bytes;
  }
  if (off != reader.lo_offset_) {
    return StatusError(StatusCode::kCorrupt,
                       "split vector file lo_offset mismatch");
  }
  for (uint32_t r = 0; r < n; ++r) {
    if (reader.block_.nulls[r] > 1 || reader.block_.is_zero[r] > 1) {
      return StatusError(StatusCode::kCorrupt, "invalid split vector row flag");
    }
    const double n_lo = reader.block_.norm_lo[r];
    const double n_hi = reader.block_.norm_hi[r];
    const double eb = reader.block_.err_bound[r];
    if (!std::isfinite(n_lo) || !std::isfinite(n_hi) || !std::isfinite(eb) ||
        n_lo < 0.0 || n_hi < 0.0 || eb < 0.0 || n_lo > n_hi) {
      return StatusError(StatusCode::kCorrupt,
                         "invalid split vector norm or error bound");
    }
    if (reader.block_.nulls[r] != 0 || reader.block_.is_zero[r] != 0) {
      continue;
    }
    if (n_hi <= 0.0) {
      return StatusError(StatusCode::kCorrupt,
                         "non-zero split vector row has zero norm_hi");
    }
    const size_t base = static_cast<size_t>(r) * hdr.dim;
    double h_norm_sq = 0.0;
    for (uint16_t j = 0; j < hdr.dim; ++j) {
      const auto h_val = std::bit_cast<float>(
          static_cast<uint32_t>(reader.block_.hi_stream[base + j]) << 16U);
      if (!std::isfinite(h_val)) {
        return StatusError(StatusCode::kCorrupt,
                           "non-finite hi_stream element in split vector file");
      }
      const auto hd = static_cast<double>(h_val);
      h_norm_sq += hd * hd;
    }
    const double h_norm = std::sqrt(h_norm_sq);
    // Triangle inequality: ||h|| - err_bound <= ||v|| <= ||h|| + err_bound,
    // and [norm_lo, norm_hi] must enclose ||v|| (norm_lo may be 0 when Build
    // forces exact fallback).
    if (n_lo > ((h_norm + eb) * (1.0 + 1e-6)) + 1e-12 ||
        n_hi + eb < h_norm * (1.0 - 1e-6)) {
      return StatusError(
          StatusCode::kCorrupt,
          "split vector norm bounds inconsistent with hi_stream and err_bound");
    }
  }
  // Notice: lo_stream is intentionally NOT read here; it remains on disk and
  // is pread per boundary row inside FilterRange().
  return reader;
}

Status SplitVectorFileReader::ReconstructRowFromDisk(
    uint32_t row_idx, std::string* out_payload, uint64_t* bytes_read) const {
  if (row_idx >= block_.row_count || block_.nulls[row_idx] != 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot reconstruct NULL or out-of-range vector row");
  }
  const uint16_t d = block_.dim;
  std::vector<uint16_t> lo_row;
  if (!block_.lo_all_zero) {
    lo_row.resize(d);
    const size_t row_bytes = static_cast<size_t>(d) * sizeof(uint16_t);
    const uint64_t row_off =
        lo_offset_ + (static_cast<uint64_t>(row_idx) * row_bytes);
    RETURN_IF_FAIL(PreadAllFd(fd_, lo_row.data(), row_bytes, row_off));
    if (bytes_read != nullptr) {
      *bytes_read += row_bytes;
    }
  }
  out_payload->resize(VectorPayloadBytes(d));
  char* dst = out_payload->data();
  WriteU16LE(dst, d);
  dst += sizeof(uint16_t);
  const size_t base = static_cast<size_t>(row_idx) * d;
  for (uint16_t j = 0; j < d; ++j) {
    const uint32_t hi = static_cast<uint32_t>(block_.hi_stream[base + j])
                        << 16U;
    const uint32_t lo =
        block_.lo_all_zero ? 0U : static_cast<uint32_t>(lo_row[j]);
    WriteU32LE(dst, hi | lo);
    dst += sizeof(uint32_t);
  }
  return Status::kSuccess;
}

Status SplitVectorFileReader::FilterRange(
    std::span<const float> q, double threshold, bool strict_less,
    std::vector<std::pair<uint64_t, uint32_t>>* matched_keys,
    SplitVectorScanStats* stats) const {
  if (q.size() != block_.dim) {
    return StatusError(StatusCode::kInvalidArgument,
                       "query vector dimension mismatch");
  }
  matched_keys->clear();
  if (std::isnan(threshold)) {
    return Status::kSuccess;
  }
  double q_norm_sq = 0.0;
  for (const float v : q) {
    if (!std::isfinite(v)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "query vector contains non-finite value");
    }
    q_norm_sq += static_cast<double>(v) * static_cast<double>(v);
  }
  const double q_norm = std::sqrt(q_norm_sq);

  std::string q_payload;
  RETURN_IF_FAIL(EncodeVectorPayload(q, &q_payload));
  std::string recon_payload;
  const uint64_t hi_row_bytes =
      static_cast<uint64_t>(block_.dim) * sizeof(uint16_t);

  for (uint32_t r = 0; r < block_.row_count; ++r) {
    if (stats != nullptr) {
      ++stats->rows_scanned;
    }
    if (block_.nulls[r] != 0 || block_.is_zero[r] != 0 || q_norm == 0.0) {
      if (stats != nullptr) {
        ++stats->null_or_zero_rows;
      }
      continue;
    }
    double lo = 0.0;
    double hi = 2.0;
    if (stats != nullptr) {
      stats->hi_bytes_read += hi_row_bytes;
    }
    if (block_.CosineDistanceInterval(r, q, q_norm, &lo, &hi)) {
      const bool accepted = strict_less ? (hi < threshold) : (hi <= threshold);
      const bool rejected = strict_less ? (lo >= threshold) : (lo > threshold);
      if (accepted) {
        matched_keys->push_back(row_keys_[r]);
        if (stats != nullptr) {
          ++stats->decided_by_hi_only;
          ++stats->accepted_by_hi_only;
        }
        continue;
      }
      if (rejected) {
        if (stats != nullptr) {
          ++stats->decided_by_hi_only;
          ++stats->rejected_by_hi_only;
        }
        continue;
      }
    }
    uint64_t row_lo_read = 0;
    RETURN_IF_FAIL(ReconstructRowFromDisk(r, &recon_payload, &row_lo_read));
    if (stats != nullptr) {
      ++stats->reconstructed_rows;
      stats->lo_bytes_read += row_lo_read;
    }
    ASSIGN_OR_RETURN(double, dist,
                     VectorCosineDistance(recon_payload, q_payload));
    const bool exact_match =
        !std::isnan(dist) &&
        (strict_less ? (dist < threshold) : (dist <= threshold));
    if (exact_match) {
      matched_keys->push_back(row_keys_[r]);
    }
  }
  return Status::kSuccess;
}

}  // namespace tinylamb
