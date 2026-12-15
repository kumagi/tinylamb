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

#include <algorithm>
#include <array>
#include <utility>

#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb::pax_detail {

int64_t Int64AtPlain(const char* r, uint32_t /*u*/, uint32_t /*u2*/,
                     uint32_t idx, const char* end) {
  const size_t off = static_cast<size_t>(idx) * 8;
  return (end != nullptr && r + off + 8 > end)
             ? 0
             : static_cast<int64_t>(ReadBE64(r + off));
}

int64_t Int64AtConst(const char* r, uint32_t /*u*/, uint32_t /*u2*/,
                     uint32_t /*u3*/, const char* end) {
  return (end != nullptr && r + 8 > end) ? 0
                                         : static_cast<int64_t>(ReadBE64(r));
}

int64_t Int64AtForBp(const char* r, uint32_t param, uint32_t /*u*/,
                     uint32_t idx, const char* end) {
  if (param == 0 || param > 8 ||
      (end != nullptr &&
       (end - r < 8 || idx >= static_cast<size_t>(end - r - 8) / param))) {
    return 0;
  }
  const char* vp = r + 8 + (static_cast<size_t>(idx) * param);
  return static_cast<int64_t>(
      ReadBE64(r) +
      ReadForByteOffset(vp, param, end != nullptr && end - vp >= 8));
}

int64_t Int64AtBitWeave(const char* r, uint32_t /*u*/, uint32_t /*u2*/,
                        uint32_t idx, const char* end) {
  if (end != nullptr && r + 9 > end) {
    return 0;
  }
  const int w = static_cast<uint8_t>(r[8]);
  const uint64_t bo = static_cast<uint64_t>(idx) * static_cast<uint64_t>(w);
  if (w == 0 || w > 64 ||
      (end != nullptr &&
       r + 9 + ((bo + static_cast<uint64_t>(w) + 7) / 8) > end)) {
    return 0;
  }
  const char* vp = r + 9 + (bo >> 3);
  const auto sh = static_cast<uint32_t>(bo & 7);
  const uint64_t off =
      (sh + static_cast<uint32_t>(w) <= 64 && end != nullptr && vp + 8 <= end)
          ? ((ReadBE64(vp) >> (64 - sh - static_cast<uint32_t>(w))) &
             (w == 64 ? ~0ULL : ((1ULL << w) - 1)))
          : UnpackBitAt(r + 9, bo, w);
  return static_cast<int64_t>(ReadBE64(r) + off);
}

int64_t Int64AtFast(const char* r, Scheme s, uint32_t param, uint32_t n,
                    uint32_t idx, const char* end) {
  if (UNLIKELY(n == 0 || idx >= n)) {
    return 0;
  }
  switch (s) {
    case Scheme::kBitWeave:
      return Int64AtBitWeave(r, param, n, idx, end);
    case Scheme::kPlain:
      return Int64AtPlain(r, param, n, idx, end);
    case Scheme::kForBp:
      return Int64AtForBp(r, param, n, idx, end);
    case Scheme::kConst:
      return Int64AtConst(r, param, n, idx, end);
    default:
      return Int64RegionAt(r, s, param, n, idx, end);
  }
}

namespace {

bool ParseI64DictAllowUnbounded(const char* r, const char* end, uint32_t n,
                                ParsedDictHeader* out) noexcept {
  if (end != nullptr) {
    return ParseDictHeader(r, end, n, sizeof(int64_t), out);
  }
  const uint16_t ncodes = r != nullptr ? ReadBE16(r) : 0;
  if (ncodes == 0) {
    return false;
  }
  const int cw = BitsNeeded(ncodes - 1U);
  *out = {.ncodes = ncodes,
          .cw = cw,
          .codes = r + 2,
          .dict = r + 2 +
                  ((static_cast<size_t>(n) * static_cast<size_t>(cw) + 7) / 8)};
  return true;
}

bool ParseDeltaFpHeader(const char* r, uint32_t n, uint32_t param,
                        uint32_t need_deltas, const char* end, uint32_t* cks,
                        const char** packed) noexcept {
  *cks = (n + kDeltaCheckpointEvery - 1) / kDeltaCheckpointEvery;
  *packed = r + 8 + (static_cast<size_t>(*cks) * 8);
  return end == nullptr ||
         (*packed <= end &&
          *packed + ((static_cast<size_t>(need_deltas) * param + 7) / 8) <=
              end);
}

const char* SkipLenPrefixed(const char* p, const char* end, uint32_t count) {
  for (uint32_t i = 0; i < count && p + 4 <= end; ++i) {
    const uint32_t len = ReadBE32(p);
    if (p + 4 + len > end) {
      return end;
    }
    p += 4 + len;
  }
  return p;
}

bool ComputeNullCellOffset(const PaxChunk::Footer& f, uint32_t g, uint32_t c,
                           size_t* off_out, size_t* bytes_out) noexcept {
  if (!f.null_present || (f.null_summary_valid && !f.null_any) ||
      c >= f.column_count || g >= f.row_group_count ||
      f.row_counts.size() < f.row_group_count) {
    return false;
  }
  size_t off = 0;
  if (f.null_summary_valid && g < f.null_uniform_groups) {
    off = static_cast<size_t>(g) * static_cast<size_t>(f.null_uniform_stride);
  } else {
    for (uint32_t gg = 0; gg < g; ++gg) {
      off +=
          static_cast<size_t>(f.column_count) * ((f.row_counts[gg] + 7U) / 8U);
    }
  }
  *bytes_out = (static_cast<size_t>(f.row_counts[g]) + 7U) / 8U;
  *off_out = off + (static_cast<size_t>(c) * (*bytes_out));
  return true;
}

bool ResolveCellIndex(const PaxChunk::Footer& f, uint32_t g, uint32_t col,
                      const std::vector<char>& data, size_t* oi,
                      size_t* data_end) noexcept {
  *oi = (static_cast<size_t>(g) * f.column_count) + col;
  *data_end = ChunkDataEnd(f, data);
  return col < f.column_count && *data_end != 0 &&
         *oi < f.column_offsets.size();
}

template <typename ResolveSym>
Value DecodeFsstRowWithOffsets(const char* otable, const char* stream,
                               uint32_t tsl, uint32_t n, uint32_t idx,
                               uint16_t nsym, ResolveSym&& resolve_sym) {
  uint32_t off = 0, next = 0;
  if (!ReadFsstRowSpan(otable, tsl, n, idx, &off, &next)) {
    return Value(std::string());
  }
  std::string out;
  if (const size_t elen = next - off; elen > out.capacity() && elen <= 65536) {
    out.reserve(elen);
  }
  const auto* cp = reinterpret_cast<const uint8_t*>(stream + off);
  const auto* end = reinterpret_cast<const uint8_t*>(stream + next);
  while (cp < end) {
    const uint8_t code = *cp++;
    if (code == 0) {
      if (cp >= end) {
        break;
      }
      out.push_back(static_cast<char>(*cp++));
    } else if (code <= nsym && !resolve_sym(code - 1, &out)) {
      return Value(std::string());
    }
  }
  return Value(std::move(out));
}

}  // namespace

int64_t Int64RegionAt(const char* r, Scheme s, uint32_t param, uint32_t n,
                      uint32_t idx, const char* end) {
  if (n == 0 || idx >= n) {
    return 0;
  }
  switch (s) {
    case Scheme::kPlain:
      return Int64AtPlain(r, param, n, idx, end);
    case Scheme::kConst:
      return Int64AtConst(r, param, n, idx, end);
    case Scheme::kForBp:
      return Int64AtForBp(r, param, n, idx, end);
    case Scheme::kBitWeave:
      return Int64AtBitWeave(r, param, n, idx, end);
    case Scheme::kRle: {
      if (end != nullptr && r + 4 + (static_cast<size_t>(param) * 12) > end) {
        return 0;
      }
      uint64_t acc = 0;
      const char* p = r + 4;
      for (uint32_t i = 0; i < param; ++i, p += 12) {
        const uint64_t len = ReadBE32(p + 8);
        if (idx < acc + len) {
          return static_cast<int64_t>(ReadBE64(p));
        }
        acc += len;
      }
      return 0;
    }
    case Scheme::kDict:
    case Scheme::kOpDict: {
      ParsedDictHeader d;
      if (!ParseI64DictAllowUnbounded(r, end, n, &d)) {
        return 0;
      }
      return d.ValueAt(UnpackBitAt(
          d.codes, static_cast<uint64_t>(idx) * static_cast<uint64_t>(d.cw),
          d.cw));
    }
    case Scheme::kDeltaFp: {
      uint32_t cks = 0;
      const char* packed = nullptr;
      if (!ParseDeltaFpHeader(r, n, param, idx, end, &cks, &packed)) {
        return 0;
      }
      const uint32_t ci = idx / kDeltaCheckpointEvery;
      uint64_t v = ReadBE64(r + 8 + (static_cast<size_t>(ci) * 8));
      for (uint32_t t = (ci * kDeltaCheckpointEvery) + 1; t <= idx; ++t) {
        v += UnpackBitAt(packed, static_cast<uint64_t>(t - 1) * param,
                         static_cast<int>(param));
      }
      return static_cast<int64_t>(v);
    }
    case Scheme::kChimp128: {
      Chimp128Region parsed;
      const uint32_t bi = idx / kChimp128BlockRows;
      std::array<uint64_t, kChimp128BlockRows> decoded{};
      if (!ParseChimp128Region(r, n, param, end, &parsed) ||
          bi >= parsed.block_count ||
          !DecodeChimp128Block(parsed.blocks[bi], decoded.data())) {
        return 0;
      }
      return static_cast<int64_t>(decoded[idx % kChimp128BlockRows]);
    }
    case Scheme::kAlp: {
      ParsedAlpHeader alp;
      if (!ParseAlpHeader(r,
                          end != nullptr ? static_cast<size_t>(end - r) : 64U,
                          n, &alp, true) ||
          !InnerSchemeOk(static_cast<uint8_t>(alp.backend)) ||
          alp.backend == Scheme::kPlain || alp.backend == Scheme::kForBp) {
        return 0;
      }
      for (uint32_t k = 0; k < alp.nexc; ++k) {
        const char* ep = alp.exc + (static_cast<size_t>(k) * 10);
        const uint32_t pos = ReadBE16(ep);
        if (pos == idx) {
          return static_cast<int64_t>(ReadBE64(ep + 2));
        }
        if (pos > idx) {
          break;
        }
      }
      return AlpDecodeMantissa(
          Int64RegionAt(alp.inner, alp.backend, alp.inner_param, n, idx, end),
          AlpFactorOf(alp.exp));
    }
    case Scheme::kFsst:
      return 0;
  }
  return 0;
}

bool CellIsNull(const PaxChunk::Footer& f, uint32_t g, uint32_t c,
                uint32_t local) {
  size_t off = 0, bytes = 0;
  if (!ComputeNullCellOffset(f, g, c, &off, &bytes)) {
    return false;
  }
  return off + (local >> 3) >= f.null_bitmaps.size() ||
         TestMsbBit(f.null_bitmaps.data() + off, local);
}

bool RgColHasNull(const PaxChunk::Footer& f, uint32_t g, uint32_t c) {
  if (!f.null_present || (f.null_summary_valid && !f.null_any)) {
    return false;
  }
  size_t off = 0, bytes = 0;
  if (!ComputeNullCellOffset(f, g, c, &off, &bytes)) {
    return c >= f.column_count || g >= f.row_group_count ||
           g >= f.row_counts.size();
  }
  return off + bytes > f.null_bitmaps.size() ||
         std::any_of(
             f.null_bitmaps.begin() + static_cast<ptrdiff_t>(off),
             f.null_bitmaps.begin() + static_cast<ptrdiff_t>(off + bytes),
             [](uint8_t b) { return b != 0; });
}

const uint8_t* RgColNullBits(const PaxChunk::Footer& f, uint32_t g, uint32_t c,
                             bool* truncated) {
  if (truncated != nullptr) {
    *truncated = false;
  }
  if (!f.null_present || (f.null_summary_valid && !f.null_any)) {
    return nullptr;
  }
  size_t off = 0, bytes = 0;
  if (!ComputeNullCellOffset(f, g, c, &off, &bytes) ||
      off + bytes > f.null_bitmaps.size()) {
    if (truncated != nullptr) {
      *truncated = true;
    }
    return nullptr;
  }
  return f.null_bitmaps.data() + off;
}

const char* RegionStartAt(const PaxChunk::Footer& f, uint32_t g, uint32_t col,
                          const std::vector<char>& data, size_t need_bytes) {
  size_t oi = 0, de = 0;
  if (!ResolveCellIndex(f, g, col, data, &oi, &de)) {
    return nullptr;
  }
  const size_t off = f.column_offsets[oi];
  return (off <= de && de - off >= need_bytes) ? data.data() + off : nullptr;
}

const char* RegionEndAt(const PaxChunk::Footer& f, uint32_t g, uint32_t col,
                        const std::vector<char>& data) {
  size_t oi = 0, de = 0;
  if (!ResolveCellIndex(f, g, col, data, &oi, &de)) {
    return nullptr;
  }
  return data.data() +
         ((oi + 1 < f.column_offsets.size() && f.column_offsets[oi + 1] <= de)
              ? f.column_offsets[oi + 1]
              : de);
}

bool DecodeInnerI64All(const char* r, uint8_t scheme, uint32_t param,
                       uint32_t cnt, const char* end, int64_t* out) {
  if (!InnerSchemeOk(scheme)) {
    return false;
  }
  const auto s = static_cast<Scheme>(scheme);
  if (s == Scheme::kRle) {
    uint32_t row = 0;
    if (!WalkRleRuns(
            r, end, param, cnt,
            [&](int64_t v, uint32_t p0, uint32_t p1) {
              std::fill(out + p0, out + p1, v);
            },
            &row)) {
      return false;
    }
    std::fill(out + row, out + cnt, 0);
    return true;
  }
  for (uint32_t i = 0; i < cnt; ++i) {
    out[i] = Int64RegionAt(r, s, param, cnt, i, end);
  }
  return true;
}

bool DecodeCascadeI64All(const char* region, Scheme s, uint32_t param,
                         uint32_t n, const char* end, int64_t* out) {
  if (s != Scheme::kChimp128) {
    return false;
  }
  Chimp128Region parsed;
  std::array<uint64_t, kChimp128BlockRows> decoded{};
  if (!ParseChimp128Region(region, n, param, end, &parsed)) {
    std::fill(out, out + n, 0);
    return true;
  }
  for (uint32_t bi = 0; bi < parsed.block_count; ++bi) {
    const auto& blk = parsed.blocks[bi];
    if (!DecodeChimp128Block(blk, decoded.data())) {
      std::fill(out, out + n, 0);
      return true;
    }
    for (uint32_t r = 0; r < blk.rows; ++r) {
      out[(bi * kChimp128BlockRows) + r] = static_cast<int64_t>(decoded[r]);
    }
  }
  return true;
}

uint64_t SelPopcountRange(const PaxSelectionVector& sel, uint32_t start,
                          uint32_t end) {
  return BitsPopcountRange(sel.bits.data(), start, end);
}

uint64_t SelNonNullCount(const PaxSelectionVector& sel, const uint8_t* nulls,
                         uint32_t start, uint32_t end) {
  if (nulls == nullptr) {
    return SelPopcountRange(sel, start, end);
  }
  uint64_t cnt = 0;
  for (uint32_t i = start; i < end; ++i) {
    cnt += static_cast<uint64_t>(((sel.bits[i >> 6] >> (i & 63)) & 1ULL) != 0 &&
                                 !TestMsbBit(nulls, i));
  }
  return cnt;
}

Value VarcharRegionAtFsstFallback(const char* r, uint32_t n, uint32_t idx,
                                  const char* end) {
  ParsedFsstRegion fsst;
  if (idx >= n || !ParseFsstRegionHeader(r, end, n, 256, &fsst)) {
    return Value(std::string());
  }
  return DecodeFsstRowWithOffsets(fsst.offsets, fsst.stream, fsst.stream_len, n,
                                  idx, fsst.symbol_count,
                                  [&](int si, std::string* out) {
                                    return out->append(fsst.symbols[si]), true;
                                  });
}

Value VarcharRegionAt(const char* r, Scheme s, uint32_t /*param*/, uint32_t n,
                      uint32_t idx, const char* end,
                      const FsstDecodeView* fsst_view) {
  const char* p = r;
  if (s == Scheme::kPlain) {
    p = SkipLenPrefixed(r, end, idx);
  } else if (s == Scheme::kDict || s == Scheme::kOpDict) {
    ParsedDictHeader d;
    if (!ParseDictHeader(r, end, n, 0, &d)) {
      return Value(std::string());
    }
    const uint64_t code = UnpackBitAt(
        d.codes, static_cast<uint64_t>(idx) * static_cast<uint64_t>(d.cw),
        d.cw);
    if (code >= d.ncodes) {
      return Value(std::string());
    }
    p = SkipLenPrefixed(d.dict, end, static_cast<uint32_t>(code));
  } else if (s == Scheme::kFsst) {
    if (r == nullptr || end == nullptr || end < r || idx >= n) {
      return Value(std::string());
    }
    const auto rlen = static_cast<size_t>(end - r);
    const FsstDecodeMeta* m = fsst_view != nullptr ? fsst_view->meta : nullptr;
    if (m == nullptr || !m->valid || m->row_count != n ||
        m->offset_table > rlen ||
        static_cast<size_t>(n) * 4 > rlen - m->offset_table ||
        m->stream > rlen || m->stream_len > rlen - m->stream ||
        (m->symbol_count != 0 && (fsst_view->symbol_offsets == nullptr ||
                                  fsst_view->symbol_lengths == nullptr))) {
      return VarcharRegionAtFsstFallback(r, n, idx, end);
    }
    return DecodeFsstRowWithOffsets(
        r + m->offset_table, r + m->stream, m->stream_len, n, idx,
        m->symbol_count, [&](int si, std::string* out) {
          const uint32_t soff = fsst_view->symbol_offsets[si];
          const uint8_t slen = fsst_view->symbol_lengths[si];
          if (soff > rlen || slen > rlen - soff) {
            return false;
          }
          out->append(r + soff, slen);
          return true;
        });
  } else if (s != Scheme::kConst) {
    return {};
  }
  if (p + 4 > end) {
    return Value(std::string());
  }
  const uint32_t len = ReadBE32(p);
  return (p + 4 + len > end || len == 0) ? Value(std::string())
                                         : Value(std::string(p + 4, len));
}

bool RegionLowerBound(const char* r, Scheme s, uint32_t param, uint32_t n,
                      int64_t key, uint32_t* pos, const char* end) {
  if (s == Scheme::kFsst) {
    return false;
  }
  if (n == 0) {
    *pos = 0;
    return false;
  }
  if (s == Scheme::kRle) {
    uint64_t acc = 0;
    const char* p = r + 4;
    for (uint32_t i = 0; i < param && (end == nullptr || p + 12 <= end);
         ++i, p += 12) {
      if (static_cast<int64_t>(ReadBE64(p)) >= key) {
        *pos = static_cast<uint32_t>(std::min<uint64_t>(acc, n));
        return acc < n;
      }
      acc += ReadBE32(p + 8);
    }
    *pos = n;
    return false;
  }
  if (s == Scheme::kDeltaFp) {
    uint32_t cks = 0;
    const char* packed = nullptr;
    if (!ParseDeltaFpHeader(r, n, param, n - 1, end, &cks, &packed)) {
      *pos = n;
      return false;
    }
    uint32_t ci = 0;
    while (ci + 1 < cks &&
           static_cast<int64_t>(
               ReadBE64(r + 8 + (static_cast<size_t>(ci + 1) * 8))) < key) {
      ++ci;
    }
    uint64_t v = ReadBE64(r + 8 + (static_cast<size_t>(ci) * 8));
    const uint32_t start = ci * kDeltaCheckpointEvery;
    if (static_cast<int64_t>(v) >= key) {
      *pos = start;
      return true;
    }
    for (uint32_t t = start + 1; t < n; ++t) {
      v += UnpackBitAt(packed, static_cast<uint64_t>(t - 1) * param,
                       static_cast<int>(param));
      if (static_cast<int64_t>(v) >= key) {
        *pos = t;
        return true;
      }
    }
    *pos = n;
    return false;
  }
  uint32_t lo = 0, hi = n;
  while (lo < hi) {
    const uint32_t mid = lo + ((hi - lo) / 2);
    if (Int64AtFast(r, s, param, n, mid, end) < key) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  *pos = lo;
  return lo < n;
}

}  // namespace tinylamb::pax_detail
