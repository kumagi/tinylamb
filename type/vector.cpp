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
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>

#include "common/platform/endian.hpp"
#include "common/platform/file_io.hpp"

namespace tinylamb {
namespace {

using SV = std::string_view;
using FSpan = std::span<const float>;
using BSpan = std::span<const std::byte>;
using RowKey = std::pair<uint64_t, uint32_t>;
using Block = SplitVectorBlock;
using Reader = SplitVectorFileReader;
using SC = StatusCode;
using platform::OpenMode;

constexpr float kMinSafeFloatSq = 1e-30F;
constexpr double kFltEps = 1.1920929e-7,
                 kFltMin = std::numeric_limits<float>::min(),
                 kMaxDotProd = 0.25 * std::numeric_limits<float>::max();
constexpr size_t kKeyBytes = sizeof(uint64_t) + sizeof(uint32_t);
constexpr uint64_t kRowMetaBytes = kKeyBytes + 2U + (3U * sizeof(double));

struct SplitFileHeader {
  uint32_t magic, version;
  uint16_t dim;
  uint8_t lo_all_zero, reserved;
  uint32_t row_count;
  uint64_t lo_offset, checkpoint_lsn;
};

Status InvArg(std::string m) { return {SC::kInvalidArgument, std::move(m)}; }
Status Corrupt(std::string m) { return {SC::kCorrupt, std::move(m)}; }
Status IoErr(std::string m) { return {SC::kIOError, std::move(m)}; }
Status ReqArg(bool ok, const char* m) { return ok ? SC::kSuccess : InvArg(m); }
Status ReqOk(bool ok, const char* m) { return ok ? SC::kSuccess : Corrupt(m); }
constexpr bool ValidDim(size_t d) { return d >= 1 && d <= kMaxVectorDimension; }
float HiF(uint16_t h) { return std::bit_cast<float>(uint32_t{h} << 16U); }
double NormMargin(uint16_t d) { return ((d + 4) * kFltEps) + 1e-6; }
bool ValidBounds(double lo, double hi, double eb) noexcept {
  return std::isfinite(lo) && std::isfinite(hi) && std::isfinite(eb) &&
         lo >= 0.0 && lo <= hi && eb >= 0.0;
}

template <typename T>
T Load(const void* p) noexcept {
  T v{};
  std::memcpy(&v, p, sizeof(T));
  return v;
}
template <typename T>
void Store(char* p, T v) noexcept {
  std::memcpy(p, &v, sizeof(T));
}

SV Trim(SV s) noexcept {
  const size_t b = s.find_first_not_of(" \t\n\v\f\r");
  return b == SV::npos ? SV{}
                       : s.substr(b, s.find_last_not_of(" \t\n\v\f\r") - b + 1);
}

template <bool BE>
Status ReadFloats(const char* p, uint16_t dim, SC code, const char* msg,
                  std::vector<float>* out) {
  out->resize(dim);
  for (uint16_t i = 0; i < dim; ++i, p += 4) {
    const auto raw = Load<uint32_t>(p);
    const auto f = std::bit_cast<float>(BE ? be32toh(raw) : le32toh(raw));
    if (!std::isfinite(f)) {
      return {code, msg};
    }
    (*out)[i] = f;
  }
  return SC::kSuccess;
}

template <typename Acc>
std::array<Acc, 3> AccumCosine(FSpan a, FSpan b) noexcept {
  Acc d = 0, sa = 0, sb = 0;
  for (size_t i = 0; i < a.size(); ++i) {
    const auto ai = static_cast<Acc>(a[i]), bi = static_cast<Acc>(b[i]);
    d += ai * bi;
    sa += ai * ai;
    sb += bi * bi;
  }
  return {d, sa, sb};
}

// Locale-independent signed decimal and hex float parser matching strtof.
bool ParseVectorElement(SV s, float* out) {
  const bool neg = s.starts_with('-');
  s.remove_prefix((neg || s.starts_with('+')) ? 1U : 0U);
  const bool hex = s.starts_with("0x") || s.starts_with("0X");
  s.remove_prefix(hex ? 2U : 0U);
  if (s.empty() || s.starts_with('-')) {
    return false;
  }
  float val = 0;
  const auto fmt = hex ? std::chars_format::hex : std::chars_format::general;
  const auto [ptr, ec] =
      std::from_chars(s.data(), s.data() + s.size(), val, fmt);
  if (ptr != s.data() + s.size() ||
      (ec != std::errc{} && (ec != std::errc::result_out_of_range || hex))) {
    return false;
  }
  if (ec != std::errc{}) {
    // Classic stream accepts underflow-to-zero while rejecting overflow.
    std::istringstream iss{std::string(s)};
    iss.imbue(std::locale::classic());
    if (!(iss >> val) || !iss.eof()) {
      return false;
    }
  }
  *out = neg ? -val : val;
  return std::isfinite(val);
}

Status PreadAllFd(int fd, void* buf, size_t len, uint64_t off) {
  const int rc = platform::PreadAll(fd, buf, len, static_cast<int64_t>(off));
  return rc == 0   ? Status(SC::kSuccess)
         : rc == 1 ? Corrupt("truncated split vector file")
                   : IoErr("pread failed for split vector file");
}

Status OpenSplitHeader(const std::string& path, bool check_lo, int* out_fd,
                       SplitFileHeader* hdr) {
  const int fd = platform::OpenFile(path, {});
  if (fd < 0) {
    return {SC::kNotExists, "split vector file not found: " + path};
  }
  Status st = PreadAllFd(fd, hdr, sizeof(*hdr), 0);
  if (st.ok() && (hdr->magic != Reader::kFormatMagic ||
                  hdr->version != Reader::kFormatVersion ||
                  !ValidDim(hdr->dim) || (check_lo && hdr->lo_all_zero > 1))) {
    st = Corrupt("invalid split vector header");
  }
  if (st.ok() && out_fd != nullptr) {
    *out_fd = fd;
  } else {
    platform::ReleaseFile(fd);
  }
  return st;
}

void InitBlock(Block& b, uint16_t dim, uint32_t n, bool alloc_lo) {
  const size_t total = size_t{n} * dim;
  b.dim = dim;
  b.row_count = n;
  b.nulls = b.is_zero = std::vector<uint8_t>(n, 0);
  b.norm_lo = b.norm_hi = b.err_bound = std::vector<double>(n, 0.0);
  b.hi_stream.assign(total, 0);
  b.lo_stream.assign(alloc_lo ? total : 0, 0);
}

Status ReconRow(const Block& b, uint32_t r, int fd, uint64_t lo_off,
                std::string* out, uint64_t* bytes_read) {
  RETURN_IF_FAIL(ReqArg(r < b.row_count && b.nulls[r] == 0,
                        "cannot reconstruct NULL or out-of-range vector row"));
  const size_t base = size_t{r} * b.dim, rb = size_t{b.dim} * sizeof(uint16_t);
  std::vector<uint16_t> lo_buf;
  const uint16_t* lo =
      (b.lo_all_zero || fd >= 0) ? nullptr : b.lo_stream.data() + base;
  if (!b.lo_all_zero && fd >= 0) {
    lo_buf.resize(b.dim);
    RETURN_IF_FAIL(
        PreadAllFd(fd, lo_buf.data(), rb, lo_off + (uint64_t{r} * rb)));
    lo = lo_buf.data();
  }
  if (!b.lo_all_zero && bytes_read != nullptr) {
    *bytes_read += rb;
  }
  out->resize(VectorPayloadBytes(b.dim));
  char* dst = out->data();
  Store(dst, htole16(b.dim));
  const uint16_t* hi = b.hi_stream.data() + base;
  for (uint16_t j = 0; j < b.dim; ++j) {
    const uint32_t lo_j = lo != nullptr ? lo[j] : 0U;
    Store(dst + 2 + (size_t{j} * 4U), htole32((uint32_t{hi[j]} << 16U) | lo_j));
  }
  return SC::kSuccess;
}

template <typename EmitFn>
Status FilterSplitRange(const Block& b, int fd, uint64_t lo_off, FSpan q,
                        double thr, bool strict, SplitVectorScanStats* stats,
                        EmitFn&& emit) {
  RETURN_IF_FAIL(ReqArg(q.size() == b.dim, "query vector dimension mismatch"));
  if (std::isnan(thr)) {
    return SC::kSuccess;
  }
  // q.size() <= UINT16_MAX: float^2 sum in double stays < 1e82 iff all finite.
  double q_sq = 0.0;
  for (const float v : q) {
    q_sq += static_cast<double>(v) * v;
  }
  RETURN_IF_FAIL(
      ReqArg(std::isfinite(q_sq), "query vector contains non-finite value"));
  const double q_norm = std::sqrt(q_sq);
  std::string q_payload, recon;
  RETURN_IF_FAIL(EncodeVectorPayload(q, &q_payload));
  const uint64_t hi_bytes = uint64_t{b.dim} * sizeof(uint16_t);
  SplitVectorScanStats sink, &st = stats != nullptr ? *stats : sink;
  const auto match = [&](double v) { return strict ? v < thr : v <= thr; };
  for (uint32_t r = 0; r < b.row_count; ++r) {
    ++st.rows_scanned;
    if (b.nulls[r] != 0 || b.is_zero[r] != 0 || q_norm == 0.0) {
      ++st.null_or_zero_rows;
      continue;
    }
    st.hi_bytes_read += hi_bytes;
    double lo = 0.0, hi = 2.0;
    if (b.CosineDistanceInterval(r, q, q_norm, &lo, &hi) &&
        (match(hi) || !match(lo))) {
      const bool acc = match(hi);
      ++st.decided_by_hi_only;
      ++(acc ? st.accepted_by_hi_only : st.rejected_by_hi_only);
      if (acc) {
        emit(r);
      }
      continue;
    }
    RETURN_IF_FAIL(ReconRow(b, r, fd, lo_off, &recon, &st.lo_bytes_read));
    ++st.reconstructed_rows;
    ASSIGN_OR_RETURN(double, dist, VectorCosineDistance(recon, q_payload));
    if (!std::isnan(dist) && match(dist)) {
      emit(r);
    }
  }
  return SC::kSuccess;
}

}  // namespace

Status EncodeVectorPayload(FSpan elems, std::string* out) {
  if (!ValidDim(elems.size())) {
    return InvArg("vector dimension must be between 1 and " +
                  std::to_string(kMaxVectorDimension));
  }
  const auto dim = static_cast<uint16_t>(elems.size());
  out->resize(VectorPayloadBytes(dim));
  char* dst = out->data();
  Store(dst, htole16(dim));
  for (size_t i = 0; i < dim; ++i) {
    if (!std::isfinite(elems[i])) {
      out->clear();
      return InvArg("vector elements must be finite");
    }
    Store(dst + 2 + (i * 4), htole32(std::bit_cast<uint32_t>(elems[i])));
  }
  return SC::kSuccess;
}

Status PeekVectorDimension(SV raw, uint16_t* out_dim) {
  RETURN_IF_FAIL(ReqOk(raw.size() >= 2, "truncated vector payload"));
  const uint16_t dim = le16toh(Load<uint16_t>(raw.data()));
  RETURN_IF_FAIL(ReqOk(ValidDim(dim), "invalid vector dimension"));
  RETURN_IF_FAIL(ReqOk(raw.size() == VectorPayloadBytes(dim),
                       "vector payload byte length mismatch"));
  if (out_dim != nullptr) {
    *out_dim = dim;
  }
  return SC::kSuccess;
}

Status DecodeVectorPayload(SV raw, uint16_t* out_dim,
                           std::vector<float>* out_elems) {
  uint16_t dim = 0;
  RETURN_IF_FAIL(PeekVectorDimension(raw, &dim));
  RETURN_IF_FAIL(ReadFloats<false>(
      raw.data() + 2, dim, SC::kCorrupt,
      "non-finite element in stored vector payload", out_elems));
  if (out_dim != nullptr) {
    *out_dim = dim;
  }
  return SC::kSuccess;
}

Status ParseVectorText(SV text, std::optional<uint16_t> expected_dim,
                       std::string* out_payload) {
  text = Trim(text);
  RETURN_IF_FAIL(
      ReqArg(text.starts_with('['), "vector text must start with '['"));
  text = Trim(text.substr(1));
  RETURN_IF_FAIL(ReqArg(!text.empty() && text.front() != ']',
                        "vector must have at least 1 dimension"));
  std::vector<float> elems;
  elems.reserve(expected_dim.value_or(0));
  for (char delim = ','; delim != ']';) {
    const size_t sep = text.find_first_of(",]");
    RETURN_IF_FAIL(ReqArg(sep != SV::npos, "unterminated vector text literal"));
    const SV tok = Trim(text.substr(0, sep));
    RETURN_IF_FAIL(ReqArg(!tok.empty(), "empty element in vector literal"));
    float val = 0;
    if (!ParseVectorElement(tok, &val)) {
      return InvArg("invalid or non-finite vector element: " +
                    std::string(tok));
    }
    if (elems.size() >= kMaxVectorDimension) {
      return InvArg("vector dimension exceeds maximum (" +
                    std::to_string(kMaxVectorDimension) + ")");
    }
    elems.push_back(val);
    delim = text[sep];
    text.remove_prefix(sep + 1);
  }
  RETURN_IF_FAIL(
      ReqArg(text.empty(), "trailing characters after vector literal"));
  if (expected_dim.has_value() && elems.size() != *expected_dim) {
    return InvArg("vector dimension mismatch: expected " +
                  std::to_string(*expected_dim) + ", got " +
                  std::to_string(elems.size()));
  }
  return EncodeVectorPayload(elems, out_payload);
}

StatusOr<std::string> FormatVectorText(SV payload) {
  std::vector<float> elems;
  RETURN_IF_FAIL(DecodeVectorPayload(payload, nullptr, &elems));
  std::ostringstream os;
  os.imbue(std::locale::classic());
  os << std::setprecision(9);
  for (size_t i = 0; i < elems.size(); ++i) {
    os << (i == 0 ? '[' : ',') << elems[i];
  }
  os << ']';
  return os.str();
}

Status EncodeVectorPgBinary(SV payload, std::string* out) {
  uint16_t dim = 0;
  std::vector<float> elems;
  RETURN_IF_FAIL(DecodeVectorPayload(payload, &dim, &elems));
  out->resize(4 + (size_t{dim} * 4U));
  char* dst = out->data();
  Store(dst, htobe32(uint32_t{dim} << 16U));  // [dim BE][unused=0 BE]
  for (size_t i = 0; i < dim; ++i) {
    Store(dst + 4 + (i * 4), htobe32(std::bit_cast<uint32_t>(elems[i])));
  }
  return SC::kSuccess;
}

Status DecodeVectorPgBinary(SV wire, std::optional<uint16_t> expected_dim,
                            std::string* out_payload) {
  RETURN_IF_FAIL(ReqArg(wire.size() >= 4, "truncated pgvector binary payload"));
  const uint16_t dim = be16toh(Load<uint16_t>(wire.data()));
  RETURN_IF_FAIL(ReqArg(Load<uint16_t>(wire.data() + 2) == 0,
                        "non-zero reserved field in pgvector binary payload"));
  RETURN_IF_FAIL(
      ReqArg(ValidDim(dim), "invalid dimension in pgvector binary payload"));
  RETURN_IF_FAIL(ReqArg(!expected_dim.has_value() || dim == *expected_dim,
                        "pgvector binary dimension mismatch"));
  RETURN_IF_FAIL(ReqArg(wire.size() == 4 + (size_t{dim} * 4U),
                        "pgvector binary payload byte length mismatch"));
  std::vector<float> elems;
  RETURN_IF_FAIL(ReadFloats<true>(
      wire.data() + 4, dim, SC::kInvalidArgument,
      "non-finite element in pgvector binary payload", &elems));
  return EncodeVectorPayload(elems, out_payload);
}

StatusOr<double> VectorCosineDistanceRaw(FSpan a, FSpan b) {
  if (a.size() != b.size()) {
    return InvArg("different vector dimensions: " + std::to_string(a.size()) +
                  " and " + std::to_string(b.size()));
  }
  RETURN_IF_FAIL(ReqArg(!a.empty(), "vector dimension must be positive"));
  // pgvector reference kernel: float accumulation, double fallback on overflow.
  const auto [dot, na, nb] = AccumCosine<float>(a, b);
  auto num = static_cast<double>(dot);
  double denom = std::sqrt(static_cast<double>(na) * static_cast<double>(nb));
  if (denom == 0.0 || !std::isfinite(denom) || !std::isfinite(dot)) {
    if (na == 0.0F || nb == 0.0F) {
      return std::numeric_limits<double>::quiet_NaN();
    }
    const auto [dd, dna, dnb] = AccumCosine<double>(a, b);
    num = dd;
    denom = std::sqrt(dna) * std::sqrt(dnb);
  }
  return denom == 0.0 ? std::numeric_limits<double>::quiet_NaN()
                      : 1.0 - std::clamp(num / denom, -1.0, 1.0);
}

StatusOr<double> VectorCosineDistance(SV a_payload, SV b_payload) {
  std::vector<float> a, b;
  RETURN_IF_FAIL(DecodeVectorPayload(a_payload, nullptr, &a));
  RETURN_IF_FAIL(DecodeVectorPayload(b_payload, nullptr, &b));
  return VectorCosineDistanceRaw(a, b);
}

StatusOr<Block> Block::Build(uint16_t dim,
                             const std::vector<std::optional<SV>>& payloads) {
  RETURN_IF_FAIL(
      ReqArg(ValidDim(dim), "invalid vector dimension for SplitVectorBlock"));
  Block blk;
  InitBlock(blk, dim, static_cast<uint32_t>(payloads.size()), true);
  const double rel_margin = NormMargin(dim);
  uint16_t lo_or = 0;
  std::vector<float> elems;
  for (uint32_t r = 0; r < blk.row_count; ++r) {
    const auto& p = payloads[r];
    if (!p.has_value()) {
      blk.nulls[r] = 1;
      continue;
    }
    RETURN_IF_FAIL(DecodeVectorPayload(*p, nullptr, &elems));
    RETURN_IF_FAIL(ReqArg(elems.size() == dim,
                          "row vector dimension mismatch in SplitVectorBlock"));
    const size_t base = size_t{r} * dim;
    double norm_sq = 0.0, err_sq = 0.0;
    float norm_sq_f = 0.0F;
    for (uint16_t j = 0; j < dim; ++j) {
      const auto bits = std::bit_cast<uint32_t>(elems[j]);
      blk.hi_stream[base + j] = static_cast<uint16_t>(bits >> 16U);
      blk.lo_stream[base + j] = static_cast<uint16_t>(bits & 0xFFFFU);
      lo_or |= blk.lo_stream[base + j];
      const double vd = elems[j], diff = vd - HiF(blk.hi_stream[base + j]);
      norm_sq += vd * vd;
      err_sq += diff * diff;
      norm_sq_f += elems[j] * elems[j];
    }
    if (norm_sq == 0.0) {
      blk.is_zero[r] = 1;
      continue;
    }
    const double nrm = std::sqrt(norm_sq);
    blk.err_bound[r] = std::sqrt(err_sq) * (1.0 + 1e-9);
    // Leave norm_lo = 0 on FP32 norm underflow/overflow for exact fallback.
    const bool safe = std::isfinite(norm_sq_f) && norm_sq_f >= kMinSafeFloatSq;
    blk.norm_lo[r] = safe ? std::max(0.0, nrm * (1.0 - rel_margin)) : 0.0;
    blk.norm_hi[r] = safe ? nrm * (1.0 + rel_margin) : nrm;
  }
  blk.lo_all_zero = (lo_or == 0);
  if (blk.lo_all_zero) {
    std::vector<uint16_t>().swap(blk.lo_stream);
  }
  return blk;
}

Status Block::ReconstructRow(uint32_t row_idx, std::string* out_payload) const {
  return ReconRow(*this, row_idx, -1, 0, out_payload, nullptr);
}

bool Block::CosineDistanceInterval(uint32_t row_idx, FSpan q, double q_norm,
                                   double* out_lo, double* out_hi) const {
  if (row_idx >= row_count || nulls[row_idx] != 0 || is_zero[row_idx] != 0 ||
      q.size() != dim || q_norm <= 0.0 || !std::isfinite(q_norm)) {
    return false;
  }
  const double n_lo = norm_lo[row_idx], n_hi = norm_hi[row_idx],
               eb = err_bound[row_idx];
  if (!ValidBounds(n_lo, n_hi, eb) || n_lo == 0.0 ||
      n_hi * q_norm >= kMaxDotProd) {
    return false;
  }
  const size_t base = size_t{row_idx} * dim;
  float q_sq_f = 0.0F;
  double h_dot_q = 0.0;
  for (uint16_t j = 0; j < dim; ++j) {
    q_sq_f += q[j] * q[j];
    h_dot_q += static_cast<double>(HiF(hi_stream[base + j])) * q[j];
  }
  if (!std::isfinite(q_sq_f) || q_sq_f < kMinSafeFloatSq ||
      !std::isfinite(h_dot_q)) {
    return false;
  }
  // Cauchy-Schwarz error + conservative FP32 rounding and subnormal slack.
  const double margin = (eb * q_norm) + (((dim + 8) * kFltEps * n_hi * q_norm) +
                                         ((dim + 4) * kFltMin));
  const double dot_lo = h_dot_q - margin, dot_hi = h_dot_q + margin;
  const double qm = NormMargin(dim);
  const double d_lo = n_lo * (q_norm * (1.0 - qm));
  const double d_hi = n_hi * (q_norm * (1.0 + qm));
  if (d_lo <= 0.0 || !std::isfinite(d_hi)) {
    return false;
  }
  *out_lo = std::max(
      0.0, 1.0 - std::clamp(dot_hi / (dot_hi >= 0.0 ? d_lo : d_hi), -1.0, 1.0));
  *out_hi = std::min(
      2.0, 1.0 - std::clamp(dot_lo / (dot_lo >= 0.0 ? d_hi : d_lo), -1.0, 1.0));
  return std::isfinite(*out_lo) && std::isfinite(*out_hi) && *out_lo <= *out_hi;
}

Status Block::FilterRange(FSpan q, double threshold,
                          std::vector<uint32_t>* matched_rows,
                          SplitVectorScanStats* stats, bool strict_less) const {
  matched_rows->clear();
  return FilterSplitRange(*this, -1, 0, q, threshold, strict_less, stats,
                          [&](uint32_t r) { matched_rows->push_back(r); });
}

Status Block::WriteToFile(const std::string& path,
                          const std::vector<RowKey>& row_keys,
                          uint64_t checkpoint_lsn) const {
  RETURN_IF_FAIL(
      ReqArg(row_keys.size() == row_count,
             "SplitVectorBlock::WriteToFile row_keys size mismatch"));
  const std::string tmp = path + ".tmp";
  const int fd = platform::OpenFile(
      tmp, {.mode = OpenMode::kReadWrite, .create = true, .truncate = true},
      0644);
  if (fd < 0) {
    return IoErr("failed to open split vector file for writing");
  }
  const uint64_t lo_off = sizeof(SplitFileHeader) +
                          (uint64_t{row_count} * kRowMetaBytes) +
                          (uint64_t{hi_stream.size()} * sizeof(uint16_t));
  const SplitFileHeader hdr{
      .magic = Reader::kFormatMagic,
      .version = Reader::kFormatVersion,
      .dim = dim,
      .lo_all_zero = static_cast<uint8_t>(lo_all_zero ? 1 : 0),
      .reserved = 0,
      .row_count = row_count,
      .lo_offset = lo_off,
      .checkpoint_lsn = checkpoint_lsn};
  std::string keys(size_t{row_count} * kKeyBytes, '\0');
  for (size_t i = 0; i < row_keys.size(); ++i) {
    Store(keys.data() + (i * kKeyBytes), row_keys[i].first);
    Store(keys.data() + (i * kKeyBytes) + 8, row_keys[i].second);
  }
  const auto rb = [](const auto& v) { return std::as_bytes(std::span(v)); };
  Status st = SC::kSuccess;
  for (const BSpan s : {std::as_bytes(std::span(&hdr, 1)), rb(keys), rb(nulls),
                        rb(is_zero), rb(norm_lo), rb(norm_hi), rb(err_bound),
                        rb(hi_stream), lo_all_zero ? BSpan{} : rb(lo_stream)}) {
    if (st.ok() && !s.empty() &&
        platform::WriteAll(fd, s.data(), s.size()) != 0) {
      st = IoErr("write failed for split vector file");
    }
  }
  if (st.ok() && platform::DataSync(fd) != 0) {
    st = IoErr("fsync failed for split vector file");
  }
  if (platform::CloseFile(fd) != 0 && st.ok()) {
    st = IoErr("close failed for split vector file");
  }
  std::error_code ec;
  if (st.ok()) {
    std::filesystem::rename(tmp, path, ec);
    st = ec ? IoErr("rename failed for split vector file") : st;
  }
  if (!st.ok()) {
    std::filesystem::remove(tmp, ec);
  }
  return st;
}

SplitVectorFileReader::~SplitVectorFileReader() {
  if (fd_ >= 0) {
    platform::ReleaseFile(std::exchange(fd_, -1));
  }
}
SplitVectorFileReader::SplitVectorFileReader(Reader&& other) noexcept {
  *this = std::move(other);
}
Reader& SplitVectorFileReader::operator=(Reader&& other) noexcept {
  if (this != &other) {
    if (fd_ >= 0) {
      platform::ReleaseFile(fd_);
    }
    fd_ = std::exchange(other.fd_, -1);
    lo_offset_ = std::exchange(other.lo_offset_, 0);
    checkpoint_lsn_ = std::exchange(other.checkpoint_lsn_, 0);
    block_ = std::exchange(other.block_, Block{});
    row_keys_ = std::exchange(other.row_keys_, {});
  }
  return *this;
}

StatusOr<uint64_t> Reader::ReadCheckpointLSN(const std::string& path) {
  SplitFileHeader hdr{};
  RETURN_IF_FAIL(OpenSplitHeader(path, false, nullptr, &hdr));
  return hdr.checkpoint_lsn;
}

StatusOr<Reader> Reader::Open(const std::string& path) {
  Reader reader;
  SplitFileHeader hdr{};
  RETURN_IF_FAIL(OpenSplitHeader(path, true, &reader.fd_, &hdr));
  const int fd = reader.fd_;
  const uint32_t n = hdr.row_count;
  const uint64_t hi_row = uint64_t{hdr.dim} * sizeof(uint16_t);
  // dim <= 16000 and row_count <= UINT32_MAX, so n * per_row < 2^48.
  RETURN_IF_FAIL(ReqOk(
      sizeof(hdr) + (uint64_t{n} * (kRowMetaBytes + hi_row)) == hdr.lo_offset,
      "split vector file lo_offset mismatch"));
  const uint64_t lo_bytes = hdr.lo_all_zero != 0 ? 0ULL : uint64_t{n} * hi_row;
  int64_t fsz = 0;
  RETURN_IF_FAIL(ReqOk(platform::FileSize(fd, &fsz) == 0 && fsz >= 0 &&
                           std::cmp_equal(fsz, hdr.lo_offset + lo_bytes),
                       "split vector file size does not match header"));
  reader.lo_offset_ = hdr.lo_offset;
  reader.checkpoint_lsn_ = hdr.checkpoint_lsn;
  Block& blk = reader.block_;
  InitBlock(blk, hdr.dim, n, false);
  blk.lo_all_zero = (hdr.lo_all_zero != 0);
  std::string keys(size_t{n} * kKeyBytes, '\0');
  const auto wb = [](auto& v) { return std::as_writable_bytes(std::span(v)); };
  uint64_t off = sizeof(hdr);
  for (const auto s :
       {wb(keys), wb(blk.nulls), wb(blk.is_zero), wb(blk.norm_lo),
        wb(blk.norm_hi), wb(blk.err_bound), wb(blk.hi_stream)}) {
    if (!s.empty()) {
      RETURN_IF_FAIL(PreadAllFd(fd, s.data(), s.size(), off));
      off += s.size();
    }
  }
  reader.row_keys_.resize(n);
  for (uint32_t r = 0; r < n; ++r) {
    const char* kp = keys.data() + (size_t{r} * kKeyBytes);
    reader.row_keys_[r] = {Load<uint64_t>(kp), Load<uint32_t>(kp + 8)};
    RETURN_IF_FAIL(ReqOk(blk.nulls[r] <= 1 && blk.is_zero[r] <= 1,
                         "invalid split vector row flag"));
    const double n_lo = blk.norm_lo[r], n_hi = blk.norm_hi[r],
                 eb = blk.err_bound[r];
    RETURN_IF_FAIL(ReqOk(ValidBounds(n_lo, n_hi, eb),
                         "invalid split vector norm or error bound"));
    if (blk.nulls[r] != 0 || blk.is_zero[r] != 0) {
      continue;
    }
    RETURN_IF_FAIL(
        ReqOk(n_hi > 0.0, "non-zero split vector row has zero norm_hi"));
    const uint16_t* hi = blk.hi_stream.data() + (size_t{r} * hdr.dim);
    double h_sq = 0.0;
    for (uint16_t j = 0; j < hdr.dim; ++j) {
      const double h = HiF(hi[j]);
      h_sq += h * h;
    }
    RETURN_IF_FAIL(ReqOk(std::isfinite(h_sq),
                         "non-finite hi_stream element in split vector file"));
    const double hn = std::sqrt(h_sq);
    // Triangle inequality: [norm_lo, norm_hi] must enclose ||v||.
    RETURN_IF_FAIL(ReqOk(
        n_lo <= ((hn + eb) * (1.0 + 1e-6)) + 1e-12 &&
            n_hi + eb >= hn * (1.0 - 1e-6),
        "split vector norm bounds inconsistent with hi_stream and err_bound"));
  }
  // lo_stream stays on disk and is pread per boundary row inside FilterRange().
  return reader;
}

Status Reader::ReconstructRowFromDisk(uint32_t row_idx,
                                      std::string* out_payload,
                                      uint64_t* bytes_read) const {
  return ReconRow(block_, row_idx, fd_, lo_offset_, out_payload, bytes_read);
}

Status Reader::FilterRange(FSpan q, double threshold, bool strict_less,
                           std::vector<RowKey>* matched_keys,
                           SplitVectorScanStats* stats) const {
  matched_keys->clear();
  return FilterSplitRange(
      block_, fd_, lo_offset_, q, threshold, strict_less, stats,
      [&](uint32_t r) { matched_keys->push_back(row_keys_[r]); });
}

}  // namespace tinylamb
