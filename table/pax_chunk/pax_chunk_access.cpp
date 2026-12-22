/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <algorithm>
#include <array>
#include <bit>
#include <utility>

#include "table/pax_chunk/pax_chunk.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"

namespace tinylamb::pax_detail {
namespace {

using U8 = uint8_t;
using U32 = uint32_t;
using U64 = uint64_t;
using I64 = int64_t;
using S = Scheme;

inline size_t RegLen(const char* r, const char* e) {
  return (r != nullptr && e != nullptr && e >= r) ? static_cast<size_t>(e - r)
                                                  : 0;
}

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

Value VarcharRegionAtFsstFallback(const char* r, uint32_t n, uint32_t idx,
                                  const char* end) {
  ParsedFsstRegion fsst;
  uint32_t off = 0, next = 0;
  std::string out;
  if (idx >= n || !ParseFsstRegionHeader(r, end, n, 256, &fsst) ||
      !ReadFsstRowSpan(fsst.offsets, fsst.stream_len, n, idx, &off, &next)) {
    return Value(std::string());
  }
  DecodeFsstStreamSlice(fsst.stream, off, next, fsst.symbol_count, fsst.symbols,
                        static_cast<size_t>(-1), false, false, &out);
  return Value(std::move(out));
}

}  // namespace

int64_t Int64AtBitWeave(const char* r, uint32_t /*u*/, uint32_t /*u2*/,
                        uint32_t idx, const char* end) {
  if (r == nullptr || (end != nullptr && end - r < 9)) {
    return 0;
  }
  const auto w = static_cast<unsigned>(static_cast<uint8_t>(r[8]));
  if (w == 0U || w > 64U) {
    return 0;
  }
  const size_t need =
      fastlanes::PackedByteSize(static_cast<size_t>(idx) + 1U, w);
  if (end != nullptr && static_cast<size_t>(end - (r + 9)) < need) {
    return 0;
  }
  const size_t avail =
      end != nullptr ? static_cast<size_t>(end - (r + 9)) : need;
  const uint64_t off = fastlanes::UnpackOneLeBits(
      reinterpret_cast<const uint8_t*>(r + 9), avail, w, idx);
  return static_cast<int64_t>(ReadLE64(r) + off);
}

int64_t Int64RegionAt(const char* r, Scheme s, uint32_t param, uint32_t n,
                      uint32_t idx, const char* end) {
  if (UNLIKELY(n == 0 || idx >= n)) {
    return 0;
  }
  switch (s) {
    case Scheme::kPlain: {
      const size_t off = static_cast<size_t>(idx) * 8;
      return (end != nullptr &&
              (end < r || static_cast<size_t>(end - r) < off + 8))
                 ? 0
                 : static_cast<int64_t>(ReadLE64(r + off));
    }
    case Scheme::kConst:
      return (end != nullptr && r + 8 > end)
                 ? 0
                 : static_cast<int64_t>(ReadBE64(r));
    case Scheme::kForBp: {
      if (param == 0 || param > 64) {
        return 0;
      }
      const size_t need = fastlanes::PackedByteSize(n, param);
      if (end != nullptr &&
          (end - r < 8 || static_cast<size_t>(end - r - 8) < need)) {
        return 0;
      }
      const size_t avail =
          end != nullptr ? static_cast<size_t>(end - r - 8) : need;
      return static_cast<int64_t>(ReadLE64(r) +
                                  UnpackForBpAt(r + 8, avail, n, param, idx));
    }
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
      int64_t value;
      return d.ReadInt64(d.ReadCode(idx), &value) ? value : 0;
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

bool DecodeInt64RegionFast(const char* region, const char* region_end, Scheme s,
                           uint32_t prm, uint32_t rc, int64_t* out) {
  if (rc == 0) {
    return true;
  }
  const size_t len = RegLen(region, region_end);
  auto make_br = [&](const char* p, U32 n, U32 w) {
    return WordBitReader(
        p, std::min(p + (((static_cast<size_t>(n) * w) + 7) / 8), region_end));
  };
  if (s == S::kForBp) {
    if (prm < 1U || prm > 64U || len < 8U ||
        len - 8U < fastlanes::PackedByteSize(rc, prm)) {
      return false;
    }
    UnpackForBpAll(region + 8, rc, prm, ReadLE64(region), out);
    return true;
  }
  if (s == S::kPlain) {
    if (len < static_cast<size_t>(rc) * 8U) {
      return false;
    }
    if constexpr (std::endian::native == std::endian::little) {
      std::memcpy(out, region, static_cast<size_t>(rc) * 8U);
    } else {
      for (U32 i = 0; i < rc; ++i) {
        out[i] =
            static_cast<I64>(ReadLE64(region + (static_cast<size_t>(i) * 8U)));
      }
    }
    return true;
  }
  if (s == S::kRle && prm <= rc && len >= 4 && prm <= (len - 4) / 12 &&
      DecodeInnerI64All(region, static_cast<U8>(s), prm, rc, region_end, out)) {
    return true;
  }
  if (s == S::kAlp) {
    ParsedAlpHeader alp;
    U32 iprm = 0;
    if (!ParseAlpHeader(region, len, rc, &alp) ||
        !ValidateAlpInner(alp, rc, &iprm)) {
      return false;
    }
    if (!DecodeInt64RegionFast(alp.inner, region_end, alp.backend, iprm, rc,
                               out))
      return false;
    const double f10 = AlpFactorOf(alp.exp);
    for (U32 i = 0; i < rc; ++i) {
      out[i] = AlpDecodeMantissa(out[i], f10);
    }
    for (U32 k = 0; k < alp.nexc; ++k) {
      const char* ep = alp.exc + (static_cast<size_t>(k) * 10);
      if (const U32 pos = ReadBE16(ep); pos < rc) {
        out[pos] = static_cast<I64>(ReadBE64(ep + 2));
      }
    }
    return true;
  }
  if (s == S::kDeltaFp) {
    const size_t hdr =
        8 + (static_cast<size_t>((rc + kDeltaCheckpointEvery - 1) /
                                 kDeltaCheckpointEvery) *
             8);
    if (len < hdr || prm > 64) {
      return false;
    }
    U64 v = ReadBE64(region);
    out[0] = static_cast<I64>(v);
    if (rc > 1) {
      WordBitReader br = make_br(region + hdr, rc - 1, prm);
      for (U32 i = 1; i < rc; ++i) {
        v += br.get(static_cast<int>(prm));
        out[i] = static_cast<I64>(v);
      }
    }
    return true;
  }
  if (s == S::kDict || s == S::kOpDict) {
    ParsedDictHeader d;
    if (!ParseDictHeader(region, region_end, rc, 8, &d)) {
      return false;
    }
    for (U32 i = 0; i < rc; ++i) {
      if (!d.ReadInt64(d.ReadCode(i), out + i)) return false;
    }
    return true;
  }
  if (s == S::kBitWeave) {
    if (len < 9U) {
      return false;
    }
    const auto w = static_cast<unsigned>(static_cast<U8>(region[8]));
    if (w == 0U || w > 64U || len - 9U < fastlanes::PackedByteSize(rc, w)) {
      return false;
    }
    fastlanes::UnpackLeBitsForI64(reinterpret_cast<const U8*>(region + 9), rc,
                                  w, ReadLE64(region), 1ULL, out);
    return true;
  }
  if (s == S::kConst && len >= 8) {
    std::fill_n(out, rc, static_cast<I64>(ReadBE64(region)));
    return true;
  }
  if (DecodeCascadeI64All(region, s, prm, rc, region_end, out)) {
    return true;
  }
  for (U32 i = 0; i < rc; ++i) {
    out[i] = Int64RegionAt(region, s, prm, rc, i, region_end);
  }
  return true;
}

Value VarcharRegionAt(const char* r, Scheme s, uint32_t /*param*/, uint32_t n,
                      uint32_t idx, const char* end) {
  const char* p = r;
  if (s == Scheme::kPlain) {
    p = SkipLenPrefixed(r, end, idx);
  } else if (s == Scheme::kDict || s == Scheme::kOpDict) {
    ParsedDictHeader d;
    if (!ParseDictHeader(r, end, n, 0, &d)) {
      return {};
    }
    const uint64_t code = d.ReadCode(idx);
    if (code >= d.ncodes) {
      return {};
    }
    p = SkipLenPrefixed(d.dict, end, static_cast<uint32_t>(code));
  } else if (s == Scheme::kFsst) {
    return VarcharRegionAtFsstFallback(r, n, idx, end);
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

}  // namespace tinylamb::pax_detail
