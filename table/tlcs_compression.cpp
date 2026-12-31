/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/tlcs_compression.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <numeric>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/crc32c.hpp"
#include "table/fastlanes_bitpack.hpp"

#ifdef TINYLAMB_HAS_ZSTD
#include <zstd.h>
#endif

namespace tinylamb::tlcs_compression {
namespace {

using U8Span = std::span<const uint8_t>;
using U32Span = std::span<const uint32_t>;
constexpr size_t kTlsTrimBytes = size_t{256} << 10U;
constexpr size_t kMaxFrontDictBytes = 64ULL * 1024ULL * 1024ULL;
constexpr uint64_t kMaxTemporalVal = 99999999999999ULL;

void Unused(const auto& /*unused*/...) noexcept {}

template <typename T>
T LoadLe(const uint8_t* p) noexcept {
  T v = 0;
  if constexpr (std::endian::native == std::endian::little) {
    std::memcpy(&v, p, sizeof(T));
  } else {
    for (unsigned i = 0; i < sizeof(T); ++i) {
      v |= static_cast<T>(p[i]) << (i * 8U);
    }
  }
  return v;
}

template <typename T>
void AppendLe(std::vector<uint8_t>* out, T v) {
  for (unsigned i = 0; i < sizeof(T); ++i) {
    out->push_back(static_cast<uint8_t>(v >> (i * 8U)));
  }
}

template <typename T>
bool ReadLe(U8Span in, size_t* pos, T* out) noexcept {
  return *pos + sizeof(T) <= in.size() &&
         (*out = LoadLe<T>(in.data() + *pos), *pos += sizeof(T), true);
}

void AppendVarU32(std::vector<uint8_t>* out, uint32_t v) {
  for (; v >= 0x80U; v >>= 7U) {
    out->push_back(static_cast<uint8_t>((v & 0x7FU) | 0x80U));
  }
  out->push_back(static_cast<uint8_t>(v));
}

bool ReadVarU32(U8Span in, size_t* pos, uint32_t* out) noexcept {
  uint32_t r = 0;
  for (unsigned s = 0; s < 35U && *pos < in.size(); s += 7U) {
    const uint8_t b = in[(*pos)++];
    if (s == 28U && (b & 0xF0U) != 0) {
      return false;
    }
    r |= static_cast<uint32_t>(b & 0x7FU) << s;
    if ((b & 0x80U) == 0) {
      *out = r;
      return true;
    }
  }
  return false;
}

class BitWriter {
 public:
  explicit BitWriter(std::vector<uint8_t>* out) : out_(out) {}
  void WriteBits(uint64_t val, unsigned nb) {
    if (nb == 0) {
      return;
    }
    nb = std::min(nb, 64U);
    const uint64_t m = (nb == 64U) ? val : (val & ((uint64_t{1} << nb) - 1ULL));
    buf_ |= (m << n_);
    n_ += nb;
    if (n_ >= 64U) {
      AppendLe(out_, buf_);
      const unsigned spill = n_ - 64U;
      n_ = spill;
      const unsigned shift = nb - spill;
      buf_ = (spill > 0 && shift < 64U) ? (m >> shift) : 0ULL;
    }
  }
  void Finish() {
    for (unsigned i = 0; i < ((n_ + 7U) >> 3U); ++i) {
      out_->push_back(static_cast<uint8_t>(buf_ >> (i * 8U)));
    }
    buf_ = n_ = 0;
  }

 private:
  std::vector<uint8_t>* out_;
  uint64_t buf_{0};
  unsigned n_{0};
};

class BitReader {
 public:
  BitReader(U8Span in, size_t pos)
      : data_(in.data()), size_(in.size()), pos_(pos) {}
  void Ensure(unsigned n) noexcept {
    if (nb_ < n && std::endian::native == std::endian::little &&
        pos_ + 8U <= size_) {
      const unsigned k = (64U - nb_) >> 3U;
      buf_ |= (LoadLe<uint64_t>(data_ + pos_) << nb_);
      pos_ += k;
      nb_ += k << 3U;
      return;
    }
    for (; nb_ < n && nb_ <= 56U && pos_ < size_; nb_ += 8U) {
      buf_ |= static_cast<uint64_t>(data_[pos_++]) << nb_;
    }
  }
  uint64_t ReadFast56(unsigned n, uint64_t mask) noexcept {
    Ensure(n);
    const uint64_t v = buf_ & mask;
    buf_ >>= n;
    nb_ -= n;
    return v;
  }
  bool ReadBits(unsigned n, uint64_t* out) noexcept {
    uint64_t v = 0;
    for (unsigned s = 0, k = 0; n > 0 && n <= 64U; s += k, n -= k) {
      k = std::min(n, 56U);
      Ensure(k);
      if (nb_ < k) {
        return false;
      }
      v |= ReadFast56(k, (uint64_t{1} << k) - 1ULL) << s;
    }
    *out = v;
    return n == 0;
  }

 private:
  const uint8_t* data_;
  size_t size_, pos_;
  uint64_t buf_{0};
  unsigned nb_{0};
};

struct TlsTrim {
  template <typename T>
  void operator()(T* v) const noexcept {
    if (v->capacity() * sizeof(typename T::value_type) > kTlsTrimBytes) {
      T().swap(*v);
    }
  }
};

bool ValidSelected(U32Span sel, uint32_t n) noexcept {
  return std::ranges::adjacent_find(sel, std::greater_equal<>{}) == sel.end() &&
         (sel.empty() || sel.back() < n);
}

bool ValidEnds(size_t bsz, U32Span ends, uint32_t n) noexcept {
  uint32_t prev = 0;
  for (uint32_t e : ends) {
    if (e < prev || e > bsz) {
      return false;
    }
    prev = e;
  }
  return ends.size() == n;
}

bool TooBig(std::vector<uint8_t>* out, size_t limit) noexcept {
  if (out->size() >= limit) {
    out->clear();
    return true;
  }
  return false;
}

bool ReadCompactNullsImpl(U8Span enc, uint32_t n, U32Span rows, bool gather,
                          std::vector<uint8_t>* out_v, uint8_t* out_p) {
  if (gather && std::ranges::any_of(rows, [n](uint32_t r) { return r >= n; })) {
    return false;
  }
  const size_t cnt_out = gather ? rows.size() : n;
  uint8_t* const dst = gather ? out_p : (out_v->resize(n), out_v->data());
  if (enc.size() == n) {
    for (size_t j = 0; j < cnt_out; ++j) {
      dst[j] = enc[gather ? rows[j] : j];
    }
    return true;
  }
  if (enc.empty() || enc.size() > n) {
    return false;
  }
  size_t pos = 1;
  uint32_t cnt = 0;
  if (enc[0] == 0x01U) {
    if (enc.size() != 1U + ((static_cast<size_t>(n) + 7U) / 8U)) {
      return false;
    }
    for (size_t j = 0; j < cnt_out; ++j) {
      const uint32_t r = gather ? rows[j] : static_cast<uint32_t>(j);
      dst[j] = (enc[1U + (r >> 3U)] >> (r & 7U)) & 1U;
    }
    return true;
  }
  if ((enc[0] != 0x02U && enc[0] != 0x03U) || !ReadLe(enc, &pos, &cnt) ||
      enc.size() != 5U + (static_cast<size_t>(cnt) * 4U)) {
    return false;
  }
  const uint8_t dv = (enc[0] == 0x02U) ? 0U : 1U, mv = 1U - dv;
  const uint8_t* const base = enc.data() + pos;
  auto u32 = [base](uint32_t i) {
    return LoadLe<uint32_t>(base + (size_t{i} * 4U));
  };
  std::fill_n(dst, cnt_out, dv);
  for (uint32_t i = 0, prev = 0; i < cnt; ++i) {
    const uint32_t v = u32(i);
    if (v >= n || (gather && i > 0 && v <= prev)) {
      return false;
    }
    prev = v;
    if (!gather) {
      dst[v] = mv;
    }
  }
  for (size_t j = 0; gather && j < cnt_out; ++j) {
    if (std::ranges::binary_search(std::views::iota(0U, cnt), rows[j], {},
                                   u32)) {
      dst[j] = mv;
    }
  }
  return true;
}

bool ParseTemporalAscii22(std::string_view sv, uint64_t* out) noexcept {
  if (sv.size() != 22U || sv[4] != '-' || sv[7] != '-' || sv[10] != ' ' ||
      sv[13] != ':' || sv[16] != ':' || sv.substr(19) != "+00") {
    return false;
  }
  uint64_t acc = 0;
  for (uint8_t i : {0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18}) {
    const auto c = static_cast<unsigned char>(sv[i]);
    if (c < '0' || c > '9') {
      return false;
    }
    acc = (acc * 10ULL) + (c - '0');
  }
  *out = acc;
  return true;
}

void FormatTemporalAscii22(uint64_t packed, char* d) noexcept {
  static constexpr std::string_view kD =
      "0001020304050607080910111213141516171819202122232425262728293031323334"
      "3536373839404142434445464748495051525354555657585960616263646566676869"
      "707172737475767778798081828384858687888990919293949596979899";
  static constexpr std::string_view kT = "0000-00-00 00:00:00+00";
  static constexpr std::array<uint8_t, 7> kO{0, 2, 5, 8, 11, 14, 17};
  const auto dt = static_cast<uint32_t>(packed / 1000000ULL),
             hm = static_cast<uint32_t>(packed % 1000000ULL);
  const std::array<uint32_t, 7> p{
      dt / 1000000U, (dt / 10000U) % 100U, (dt / 100U) % 100U, dt % 100U,
      hm / 10000U,   (hm / 100U) % 100U,   hm % 100U};
  std::memcpy(d, kT.data(), kT.size());
  for (int i = 0; i < 7; ++i) {
    std::memcpy(d + kO[i], kD.data() + (static_cast<size_t>(p[i]) * 2U), 2U);
  }
}

bool ReadTemporal48(const uint8_t* s, uint64_t* v) noexcept {
  *v = LoadLe<uint32_t>(s) |
       (static_cast<uint64_t>(LoadLe<uint16_t>(s + 4U)) << 32U);
  return *v <= kMaxTemporalVal;
}

template <typename ByteT>
bool DecodeTemporalTextImpl(U8Span enc, const uint8_t* nulls, uint32_t n,
                            std::vector<ByteT>* bytes_out,
                            std::vector<uint32_t>* ends_out, bool len_only) {
  if (enc.size() != static_cast<size_t>(n) * 6U) {
    return false;
  }
  ends_out->resize(n);
  bytes_out->resize(len_only ? 0U : static_cast<size_t>(n) * 22U);
  char* const dst =
      len_only ? nullptr : reinterpret_cast<char*>(bytes_out->data());
  uint32_t w = 0;
  uint64_t prev = UINT64_MAX;
  for (uint32_t r = 0; r < n; (*ends_out)[r++] = w) {
    if (nulls != nullptr && nulls[r] != 0) {
      continue;
    }
    uint64_t v = 0;
    if (!ReadTemporal48(enc.data() + (static_cast<size_t>(r) * 6U), &v)) {
      bytes_out->clear();
      return false;
    }
    if (!len_only) {
      if (v == prev && w >= 22U) {
        std::memcpy(dst + w, dst + w - 22U, 22U);
      } else {
        FormatTemporalAscii22(v, dst + w);
        prev = v;
      }
    }
    w += 22U;
  }
  if (!len_only) {
    bytes_out->resize(w);
  }
  return true;
}

template <typename ByteT>
bool DecodeVarCharFrontDictImpl(U8Span enc, const uint8_t* nulls, uint32_t n,
                                std::vector<ByteT>* bytes_out,
                                std::vector<uint32_t>* ends_out, bool len_only,
                                U32Span sel) {
  thread_local std::vector<uint32_t> dends;
  thread_local std::vector<uint8_t> dbytes;
  const std::unique_ptr<std::vector<uint32_t>, TlsTrim> g1(&dends);
  const std::unique_ptr<std::vector<uint8_t>, TlsTrim> g2(&dbytes);
  const bool has_sel = !len_only && !sel.empty();
  size_t pos = 0;
  uint32_t ds = 0;
  if ((has_sel && !ValidSelected(sel, n)) || !ReadLe(enc, &pos, &ds) ||
      pos >= enc.size() || ds == 0 || ds > n) {
    return false;
  }
  const unsigned bw = enc[pos++];
  if (bw != (ds <= 1 ? 0U : static_cast<unsigned>(std::bit_width(ds - 1))) ||
      bw > 32U) {
    return false;
  }
  dends.assign(static_cast<size_t>(ds) + 1U, 0U);
  dbytes.clear();
  if (!len_only) {
    dbytes.reserve(std::min<size_t>(enc.size() * 2U, kMaxFrontDictBytes));
  }
  size_t dtot = 0;
  for (uint32_t i = 0, plen = 0, lcp = 0, sfx = 0; i < ds; ++i) {
    if (!ReadVarU32(enc, &pos, &lcp) || !ReadVarU32(enc, &pos, &sfx) ||
        (i == 0 && lcp != 0) || (i > 0 && (lcp > plen || sfx == 0)) ||
        sfx > enc.size() - pos ||
        static_cast<size_t>(lcp) + sfx > kMaxFrontDictBytes - dtot) {
      return false;
    }
    plen = lcp + sfx;
    if (!len_only && plen > 0) {
      const size_t need = dtot + plen;
      if (need > dbytes.size()) {
        dbytes.resize(std::min<size_t>(
            kMaxFrontDictBytes, std::max(need, dbytes.size() * 2U + 64U)));
      }
      if (lcp > 0) {
        std::memcpy(dbytes.data() + dtot, dbytes.data() + dends[i - 1], lcp);
      }
      if (sfx > 0) {
        std::memcpy(dbytes.data() + dtot + lcp, enc.data() + pos, sfx);
      }
    }
    pos += sfx;
    dends[i + 1U] = static_cast<uint32_t>(dtot += plen);
  }
  if (!len_only) {
    dbytes.resize(dtot);
  }
  if (enc.size() - pos != (static_cast<size_t>(n) * bw + 7ULL) / 8ULL) {
    return false;
  }
  ends_out->resize(n);
  bytes_out->clear();
  BitReader reader(enc, pos);
  const uint64_t mask = bw > 0 ? ((uint64_t{1} << bw) - 1ULL) : 0ULL;
  if (len_only) {
    uint64_t tot = 0;
    for (uint32_t r = 0; r < n; (*ends_out)[r++] = static_cast<uint32_t>(tot)) {
      const uint32_t id =
          bw > 0 ? static_cast<uint32_t>(reader.ReadFast56(bw, mask)) : 0U;
      const bool non_null = (nulls == nullptr || nulls[r] == 0);
      if (non_null && id >= ds) {
        return false;
      }
      tot += non_null ? (dends[id + 1U] - dends[id]) : 0U;
      if (tot > kMaxFrontDictBytes) {
        return false;
      }
    }
    return true;
  }
  thread_local std::vector<uint32_t> row_ids;
  const std::unique_ptr<std::vector<uint32_t>, TlsTrim> g3(&row_ids);
  row_ids.resize(n);
  uint32_t* const ids_ptr = row_ids.data();
  uint32_t* const ends_ptr = ends_out->data();
  const uint32_t* const dends_ptr = dends.data();
  uint64_t tot = 0;
  if (!has_sel && nulls == nullptr) {
    for (uint32_t r = 0; r < n; ++r) {
      const uint32_t id =
          bw > 0 ? static_cast<uint32_t>(reader.ReadFast56(bw, mask)) : 0U;
      if (id >= ds) [[unlikely]] {
        return false;
      }
      ids_ptr[r] = id;
      tot += dends_ptr[id + 1U] - dends_ptr[id];
      if (tot > kMaxFrontDictBytes) [[unlikely]] {
        return false;
      }
      ends_ptr[r] = static_cast<uint32_t>(tot);
    }
    bytes_out->resize(static_cast<size_t>(tot));
    auto* dst = bytes_out->data();
    const uint8_t* const dsrc = dbytes.data();
    size_t off = 0;
    for (uint32_t r = 0; r < n; ++r) {
      const uint32_t id = ids_ptr[r];
      const uint32_t db = dends_ptr[id];
      const uint32_t l = dends_ptr[id + 1U] - db;
      if (l > 0) {
        std::memcpy(dst + off, dsrc + db, l);
        off += l;
      }
    }
    return true;
  }
  constexpr uint32_t kSkipId = UINT32_MAX;
  for (uint32_t r = 0, si = 0; r < n; ++r) {
    const uint32_t id =
        bw > 0 ? static_cast<uint32_t>(reader.ReadFast56(bw, mask)) : 0U;
    const bool non_null = (nulls == nullptr || nulls[r] == 0);
    if (non_null && id >= ds) [[unlikely]] {
      return false;
    }
    const bool hit = has_sel && si < sel.size() && sel[si] == r;
    if (hit) {
      ++si;
    }
    const bool take = non_null && (!has_sel || hit);
    if (take) {
      ids_ptr[r] = id;
      tot += dends_ptr[id + 1U] - dends_ptr[id];
      if (tot > kMaxFrontDictBytes) [[unlikely]] {
        return false;
      }
    } else {
      ids_ptr[r] = kSkipId;
    }
    ends_ptr[r] = static_cast<uint32_t>(tot);
  }
  bytes_out->resize(static_cast<size_t>(tot));
  auto* dst = bytes_out->data();
  const uint8_t* const dsrc = dbytes.data();
  size_t off = 0;
  for (uint32_t r = 0; r < n; ++r) {
    const uint32_t id = ids_ptr[r];
    if (id == kSkipId) continue;
    const uint32_t db = dends_ptr[id];
    const uint32_t l = dends_ptr[id + 1U] - db;
    if (l > 0) {
      std::memcpy(dst + off, dsrc + db, l);
      off += l;
    }
  }
  return true;
}

struct BitPackedHeader {
  unsigned bw{0};
  uint64_t stride{0};
  size_t pos{1}, tb{0}, tiles_b{0}, rem_b{0};
  uint32_t ft{0}, tr{0}, rem_r{0};
};

bool ParseBitPackedHeader(U8Span enc, uint32_t n, BitPackedHeader* h) noexcept {
  if (enc.size() < 9U) {
    return false;
  }
  h->bw = enc[0];
  if (h->bw == 0 || h->bw >= 64U || !ReadLe(enc, &h->pos, &h->stride) ||
      h->stride == 0) {
    return false;
  }
  h->ft = n / fastlanes::kTileSize;
  h->tr = h->ft * fastlanes::kTileSize;
  h->rem_r = n - h->tr;
  h->tb = fastlanes::TileByteSize(h->bw);
  h->tiles_b = static_cast<size_t>(h->ft) * h->tb;
  h->rem_b = fastlanes::PackedByteSize(h->rem_r, h->bw);
  return enc.size() - h->pos == h->tiles_b + h->rem_b;
}

template <typename ByteT>
bool DecodeVarCharPhraseTableImpl(U8Span enc, const uint8_t* nulls, uint32_t n,
                                  std::vector<ByteT>* bytes_out,
                                  std::vector<uint32_t>* ends_out,
                                  bool len_only) {
  if (enc.empty()) {
    return false;
  }
  size_t pos = 0;
  const uint8_t np = enc[pos++];
  std::array<std::string_view, 256> phrases{};
  for (uint8_t i = 0; i < np; ++i) {
    if (pos >= enc.size() || enc[pos] == 0 ||
        enc[pos] > enc.size() - pos - 1U) {
      return false;
    }
    const uint8_t pl = enc[pos++];
    phrases[i] = {reinterpret_cast<const char*>(enc.data() + pos), pl};
    pos += pl;
  }
  bytes_out->clear();
  if (!len_only) {
    bytes_out->reserve(enc.size() * 2U);
  }
  ends_out->resize(n);
  uint64_t tot = 0;
  for (uint32_t r = 0; r < n; (*ends_out)[r++] = static_cast<uint32_t>(tot)) {
    uint32_t el = 0;
    if (!ReadVarU32(enc, &pos, &el) || el > enc.size() - pos) {
      return false;
    }
    const size_t rend = pos + el;
    if (nulls != nullptr && nulls[r] != 0) {
      pos = rend;
      continue;
    }
    while (pos < rend) {
      const uint8_t tok = enc[pos++];
      std::string_view sv;
      if (tok == 0xFFU && pos < rend) {
        sv = {reinterpret_cast<const char*>(&enc[pos++]), 1U};
      } else if (tok != 0xFFU && tok < np) {
        sv = phrases[tok];
      }
      if (sv.empty() || tot + sv.size() > UINT32_MAX) {
        return false;
      }
      if (!len_only) {
        bytes_out->insert(bytes_out->end(), sv.begin(), sv.end());
      }
      tot += sv.size();
    }
  }
  return pos == enc.size();
}

#ifdef TINYLAMB_HAS_ZSTD
template <typename Ctx, size_t (*Free)(Ctx*)>
struct ZDel {
  void operator()(Ctx* p) const noexcept { Free(p); }
};
template <typename Ctx, Ctx* (*Create)(), size_t (*Free)(Ctx*)>
Ctx* GetTlZCtx() noexcept {
  static thread_local std::unique_ptr<Ctx, ZDel<Ctx, Free>> tl(Create());
  return tl.get();
}
constexpr size_t kZstdHdr = 10U;
#endif

template <typename AllocFn>
bool DecompressZstdFrameImpl(U8Span enc, uint8_t* tag_out, uint8_t* subtag_out,
                             AllocFn alloc_dst,
                             size_t max_payload = kMaxZstdFramePayloadBytes) {
#ifdef TINYLAMB_HAS_ZSTD
  if (enc.size() <= kZstdHdr) {
    return false;
  }
  const auto olen = LoadLe<uint32_t>(enc.data() + 2U);
  const auto crc = LoadLe<uint32_t>(enc.data() + 6U);
  const U8Span z = enc.subspan(kZstdHdr);
  if (olen == 0 || olen > std::min(max_payload, kMaxZstdFramePayloadBytes) ||
      ZSTD_getFrameContentSize(z.data(), z.size()) != olen) {
    return false;
  }
  uint8_t* dst = alloc_dst(olen);
  if (dst == nullptr) {
    return false;
  }
  auto* d = GetTlZCtx<ZSTD_DCtx, ZSTD_createDCtx, ZSTD_freeDCtx>();
  const size_t ds = d != nullptr
                        ? ZSTD_decompressDCtx(d, dst, olen, z.data(), z.size())
                        : ZSTD_decompress(dst, olen, z.data(), z.size());
  if (ZSTD_isError(ds) != 0 || ds != olen || Crc32C(dst, olen) != crc) {
    return false;
  }
  if (tag_out != nullptr) {
    *tag_out = enc[0];
  }
  if (subtag_out != nullptr) {
    *subtag_out = enc[1];
  }
  return true;
#else
  Unused(enc, tag_out, subtag_out, alloc_dst, max_payload);
  return false;
#endif
}

template <typename ByteT>
bool DecodeZstdVarCharUnpackedImpl(U8Span packed, const uint8_t* nulls,
                                   uint32_t n, std::vector<ByteT>* bytes_out,
                                   std::vector<uint32_t>* ends_out,
                                   bool len_only, U32Span sel) {
  const bool has_sel = !len_only && !sel.empty();
  if (has_sel && !ValidSelected(sel, n)) {
    bytes_out->clear();
    return false;
  }
  ends_out->resize(n);
  bytes_out->resize((!len_only && !has_sel) ? packed.size() : 0U);
  size_t pos = 0, si = 0;
  uint32_t w = 0;
  for (uint32_t r = 0; r < n; (*ends_out)[r++] = w) {
    uint32_t len = 0;
    if (!ReadVarU32(packed, &pos, &len) || len > packed.size() - pos) {
      bytes_out->clear();
      return false;
    }
    const bool hit = has_sel && si < sel.size() && sel[si] == r;
    if (hit) {
      ++si;
    }
    if ((nulls == nullptr || nulls[r] == 0) && (!has_sel || hit) && len > 0) {
      if (!len_only) {
        if (has_sel) {
          bytes_out->resize(w + len);
        }
        std::memcpy(bytes_out->data() + w, packed.data() + pos, len);
      }
      w += len;
    }
    pos += len;
  }
  if (!len_only && !has_sel) {
    bytes_out->resize(w);
  }
  return pos == packed.size();
}

}  // namespace

bool TryEncodeCompactNulls(std::span<const uint8_t> nulls,
                           std::vector<uint8_t>* out) {
  out->clear();
  const size_t n = nulls.size(),
               ncnt = static_cast<size_t>(std::ranges::count_if(
                   nulls, [](uint8_t v) { return v != 0; })),
               bb = 1U + ((n + 7U) / 8U), sn = 5U + (ncnt * 4U),
               sv = 5U + ((n - ncnt) * 4U), best = std::min({bb, sn, sv});
  if (n <= 2 || best >= n) {
    return false;
  }
  const bool bm = (best == bb), sn_mode = (best == sn);
  out->reserve(best);
  out->assign(bm ? bb : 0U, 0U);
  if (bm) {
    (*out)[0] = 0x01U;
  } else {
    out->push_back(sn_mode ? 0x02U : 0x03U);
    AppendLe(out, static_cast<uint32_t>(sn_mode ? ncnt : n - ncnt));
  }
  for (uint32_t i = 0; i < static_cast<uint32_t>(n); ++i) {
    if (bm && nulls[i] != 0) {
      (*out)[1U + (i >> 3U)] |= static_cast<uint8_t>(1U << (i & 7U));
    } else if (!bm && (nulls[i] != 0) == sn_mode) {
      AppendLe(out, i);
    }
  }
  return true;
}

bool DecodeCompactNulls(std::span<const uint8_t> encoded, uint32_t n,
                        std::vector<uint8_t>* out) {
  return ReadCompactNullsImpl(encoded, n, {}, false, out, nullptr);
}

bool GatherCompactNulls(std::span<const uint8_t> encoded, uint32_t n,
                        std::span<const uint32_t> rows, uint8_t* out) {
  return ReadCompactNullsImpl(encoded, n, rows, true, nullptr, out);
}

bool TryEncodeTemporalText(std::span<const char> bytes,
                           std::span<const uint32_t> ends, const uint8_t* nulls,
                           uint32_t n, std::vector<uint8_t>* out) {
  out->clear();
  const size_t psz = static_cast<size_t>(n) * 6U;
  if (n == 0 || psz >= bytes.size() + (static_cast<size_t>(n) * 4ULL) ||
      !ValidEnds(bytes.size(), ends, n)) {
    return false;
  }
  out->resize(psz);
  for (uint32_t r = 0, pe = 0; r < n; pe = ends[r++]) {
    uint64_t v = 0;
    if ((nulls == nullptr || nulls[r] == 0) &&
        !ParseTemporalAscii22({bytes.data() + pe, ends[r] - pe}, &v)) {
      out->clear();
      return false;
    }
    uint8_t* d = out->data() + (static_cast<size_t>(r) * 6U);
    for (size_t b = 0; b < 6U; ++b) {
      d[b] = static_cast<uint8_t>(v >> (b * 8U));
    }
  }
  return true;
}

bool DecodeTemporalText(std::span<const uint8_t> encoded, const uint8_t* nulls,
                        uint32_t n, std::vector<char>* bytes_out,
                        std::vector<uint32_t>* ends_out) {
  return DecodeTemporalTextImpl(encoded, nulls, n, bytes_out, ends_out, false);
}

bool DecodeTemporalTextBytes(std::span<const uint8_t> encoded,
                             const uint8_t* nulls, uint32_t n,
                             std::vector<uint8_t>* bytes_out,
                             std::vector<uint32_t>* ends_out,
                             bool lengths_only) {
  return DecodeTemporalTextImpl(encoded, nulls, n, bytes_out, ends_out,
                                lengths_only);
}

bool DecodeTemporalTextRow(std::span<const uint8_t> encoded, uint32_t row,
                           std::string* out) {
  const size_t off = static_cast<size_t>(row) * 6U;
  uint64_t val = 0;
  if (off + 6U > encoded.size() ||
      !ReadTemporal48(encoded.data() + off, &val)) {
    return false;
  }
  out->resize(kTemporalTextAsciiBytes);
  FormatTemporalAscii22(val, out->data());
  return true;
}

bool TryEncodeVarCharFrontDict(std::span<const char> bytes,
                               std::span<const uint32_t> ends,
                               const uint8_t* nulls, uint32_t n,
                               std::vector<uint8_t>* out) {
  out->clear();
  if (n < 16 || bytes.size() > kMaxFrontDictBytes ||
      !ValidEnds(bytes.size(), ends, n)) {
    return false;
  }
  const size_t raw_tot = bytes.size() + (static_cast<size_t>(n) * 4ULL);
  std::unordered_map<std::string_view, uint32_t> umap;
  std::vector<std::string_view> dict;
  const size_t cap = std::min<size_t>(n, 4096);
  umap.reserve(cap);
  dict.reserve(cap);
  for (uint32_t r = 0, pe = 0; r < n; pe = ends[r++]) {
    if (nulls == nullptr || nulls[r] == 0) {
      if (const std::string_view sv(bytes.data() + pe, ends[r] - pe);
          umap.emplace(sv, 0U).second) {
        dict.push_back(sv);
      }
    }
  }
  if (dict.empty()) {
    return false;
  }
  std::ranges::sort(dict);
  for (uint32_t i = 0; i < static_cast<uint32_t>(dict.size()); ++i) {
    umap[dict[i]] = i;
  }
  const unsigned bw =
      dict.size() <= 1 ? 0U
                       : static_cast<unsigned>(std::bit_width(dict.size() - 1));
  const size_t id_bytes = (static_cast<size_t>(n) * bw + 7ULL) / 8ULL;
  out->reserve(5U + id_bytes + (bytes.size() / 2));
  AppendLe(out, static_cast<uint32_t>(dict.size()));
  out->push_back(static_cast<uint8_t>(bw));
  std::string_view prev;
  for (const std::string_view cur : dict) {
    const auto lcp = static_cast<size_t>(std::ranges::mismatch(prev, cur).in1 -
                                         prev.begin());
    AppendVarU32(out, static_cast<uint32_t>(lcp));
    AppendVarU32(out, static_cast<uint32_t>(cur.size() - lcp));
    out->insert(out->end(), cur.data() + lcp, cur.data() + cur.size());
    if (out->size() + id_bytes >= raw_tot) {
      out->clear();
      return false;
    }
    prev = cur;
  }
  if (bw > 0) {
    BitWriter writer(out);
    for (uint32_t r = 0, pe = 0; r < n; pe = ends[r++]) {
      writer.WriteBits((nulls == nullptr || nulls[r] == 0)
                           ? umap[{bytes.data() + pe, ends[r] - pe}]
                           : 0U,
                       bw);
    }
    writer.Finish();
  }
  return !TooBig(out, raw_tot);
}

bool DecodeVarCharFrontDict(std::span<const uint8_t> encoded,
                            const uint8_t* nulls, uint32_t n,
                            std::vector<char>* bytes_out,
                            std::vector<uint32_t>* ends_out) {
  return DecodeVarCharFrontDictImpl(encoded, nulls, n, bytes_out, ends_out,
                                    false, {});
}

bool DecodeVarCharFrontDictBytes(std::span<const uint8_t> encoded,
                                 const uint8_t* nulls, uint32_t n,
                                 std::vector<uint8_t>* bytes_out,
                                 std::vector<uint32_t>* ends_out,
                                 bool lengths_only,
                                 std::span<const uint32_t> selected_rows) {
  return DecodeVarCharFrontDictImpl(encoded, nulls, n, bytes_out, ends_out,
                                    lengths_only, selected_rows);
}

bool TryEncodeBitPackedFor(std::span<const int64_t> ints, const uint8_t* nulls,
                           uint32_t n, int64_t min_int, int64_t max_int,
                           uint64_t byte_aligned_size,
                           std::vector<uint8_t>* out) {
  out->clear();
  const auto base_u = static_cast<uint64_t>(min_int);
  const uint64_t span = static_cast<uint64_t>(max_int) - base_u;
  if (n < 16 || ints.size() != n || span == 0) {
    return false;
  }
  uint64_t stride = 0;
  for (uint32_t r = 0; r < n && stride != 1ULL; ++r) {
    if (const uint64_t d = (nulls != nullptr && nulls[r] != 0)
                               ? 0ULL
                               : static_cast<uint64_t>(ints[r]) - base_u;
        d != 0) {
      stride = stride != 0ULL ? std::gcd(stride, d) : d;
    }
  }
  stride = stride != 0ULL ? stride : 1ULL;
  const auto bw = static_cast<unsigned>(std::bit_width(span / stride));
  const uint32_t ft = n / fastlanes::kTileSize, tr = ft * fastlanes::kTileSize,
                 rem_r = n - tr;
  const size_t tb = fastlanes::TileByteSize(bw),
               rem_b = fastlanes::PackedByteSize(rem_r, bw),
               total = 9U + (static_cast<size_t>(ft) * tb) + rem_b;
  if (bw == 0 || bw >= 64U || total >= byte_aligned_size) {
    return false;
  }
  out->reserve(total);
  out->push_back(static_cast<uint8_t>(bw));
  AppendLe(out, stride);
  auto q_at = [&](uint32_t r) noexcept {
    return (nulls && nulls[r])
               ? 0ULL
               : ((static_cast<uint64_t>(ints[r]) - base_u) / stride);
  };
  std::array<uint64_t, fastlanes::kTileSize> qbuf{};
  for (uint32_t t = 0; t < ft; ++t) {
    for (uint32_t i = 0; i < fastlanes::kTileSize; ++i) {
      qbuf[i] = q_at((t * fastlanes::kTileSize) + i);
    }
    out->resize(out->size() + tb);
    fastlanes::PackTile1024U64(qbuf.data(), bw, out->data() + out->size() - tb);
  }
  if (rem_r > 0U) {
    for (uint32_t i = 0; i < rem_r; ++i) {
      qbuf[i] = q_at(tr + i);
    }
    out->resize(out->size() + rem_b);
    fastlanes::PackLeBitsU64(qbuf.data(), rem_r, bw,
                             out->data() + out->size() - rem_b);
  }
  return out->size() == total;
}

bool DecodeBitPackedFor(std::span<const uint8_t> encoded, uint32_t n,
                        int64_t min_int, int64_t* out) {
  BitPackedHeader h;
  if (!ParseBitPackedHeader(encoded, n, &h)) {
    return false;
  }
  const auto base_u = static_cast<uint64_t>(min_int);
  for (uint32_t t = 0; t < h.ft; ++t) {
    fastlanes::UnpackTile1024ForI64(
        encoded.data() + h.pos + (static_cast<size_t>(t) * h.tb), h.bw, base_u,
        h.stride, out + (static_cast<size_t>(t) * fastlanes::kTileSize));
  }
  if (h.rem_r > 0U) {
    fastlanes::UnpackLeBitsForI64(encoded.data() + h.pos + h.tiles_b, h.rem_r,
                                  h.bw, base_u, h.stride, out + h.tr);
  }
  return true;
}

bool GatherBitPackedFor(std::span<const uint8_t> encoded, uint32_t n,
                        int64_t min_int, std::span<const uint32_t> rows,
                        int64_t* out) {
  BitPackedHeader h;
  if (!ParseBitPackedHeader(encoded, n, &h)) {
    return false;
  }
  const auto base_u = static_cast<uint64_t>(min_int);
  const uint8_t* const tiles = encoded.data() + h.pos;
  const uint8_t* const tail = tiles + h.tiles_b;
  for (size_t j = 0; j < rows.size(); ++j) {
    const uint32_t r = rows[j];
    if (r >= n) {
      return false;
    }
    uint64_t q = 0;
    if (r < h.tr) {
      q = fastlanes::UnpackOneFromTile1024(
          tiles + (static_cast<size_t>(r / fastlanes::kTileSize) * h.tb), h.bw,
          r % fastlanes::kTileSize);
    } else {
      q = fastlanes::UnpackOneLeBits(tail, h.rem_b, h.bw, r - h.tr);
    }
    out[j] = static_cast<int64_t>(base_u + (q * h.stride));
  }
  return true;
}

bool TryEncodeXorDouble(std::span<const int64_t> bits, uint32_t n,
                        std::vector<uint8_t>* out) {
  out->clear();
  if (n < 8 || bits.size() != n) {
    return false;
  }
  const size_t rsz = static_cast<size_t>(n) * 8U;
  out->reserve(rsz / 2);
  auto prev = static_cast<uint64_t>(bits[0]);
  AppendLe(out, prev);
  BitWriter w(out);
  for (uint32_t r = 1, pl = 64U, pt = 0U; r < n;
       prev = static_cast<uint64_t>(bits[r++])) {
    const uint64_t x = prev ^ static_cast<uint64_t>(bits[r]);
    if (x == 0ULL) {
      w.WriteBits(0ULL, 1U);
    } else {
      const auto l = static_cast<unsigned>(std::countl_zero(x)),
                 t = static_cast<unsigned>(std::countr_zero(x));
      const unsigned sig = 64U - l - t;
      if (pl <= l && pt <= t && pl < 64U) {
        w.WriteBits(0b01ULL, 2U);
        w.WriteBits(x >> pt, 64U - pl - pt);
      } else {
        w.WriteBits(0b11ULL | (uint64_t{l} << 2U) | (uint64_t{sig - 1U} << 8U),
                    14U);
        w.WriteBits(x >> t, sig);
        pl = l;
        pt = t;
      }
    }
    if (TooBig(out, rsz - 16U)) {
      return false;
    }
  }
  w.Finish();
  return !TooBig(out, rsz);
}

bool DecodeXorDouble(std::span<const uint8_t> encoded, uint32_t n,
                     int64_t* out) {
  if (n == 0) {
    return true;
  }
  size_t pos = 0;
  uint64_t prev = 0;
  if (!ReadLe(encoded, &pos, &prev)) {
    return false;
  }
  out[0] = static_cast<int64_t>(prev);
  BitReader reader(encoded, pos);
  for (uint32_t r = 1, pl = 64U, pt = 0U; r < n;
       out[r++] = static_cast<int64_t>(prev)) {
    reader.Ensure(14U);
    uint64_t tag = 0, hdr = 0, sig = 0;
    if (!reader.ReadBits(1U, &tag)) {
      return false;
    }
    if (tag == 0ULL) {
      continue;
    }
    if (!reader.ReadBits(1U, &tag)) {
      return false;
    }
    if (tag != 0ULL) {
      if (!reader.ReadBits(12U, &hdr)) {
        return false;
      }
      pl = static_cast<unsigned>(hdr & 0x3FULL);
      const auto sb = static_cast<unsigned>(((hdr >> 6U) & 0x3FULL) + 1U);
      if (pl + sb > 64U) {
        return false;
      }
      pt = 64U - pl - sb;
    } else if (pl >= 64U || pl + pt >= 64U) {
      return false;
    }
    if (!reader.ReadBits(64U - pl - pt, &sig)) {
      return false;
    }
    prev ^= (sig << pt);
  }
  return true;
}

bool TryEncodeVarCharPhraseTable(std::span<const char> bytes,
                                 std::span<const uint32_t> ends,
                                 const uint8_t* nulls, uint32_t n,
                                 std::vector<uint8_t>* out) {
  out->clear();
  if (n < 16 || bytes.size() < 256 || !ValidEnds(bytes.size(), ends, n)) {
    return false;
  }
  const size_t raw_tot = bytes.size() + (static_cast<size_t>(n) * 4ULL);
  std::unordered_map<std::string_view, uint32_t> freq;
  freq.reserve(4096);
  const uint32_t step = std::max<uint32_t>(1U, n / 512U);
  for (uint32_t r = 0; r < n; r += step) {
    if (nulls == nullptr || nulls[r] == 0) {
      const uint32_t beg = r != 0U ? ends[r - 1] : 0U;
      const std::string_view sv(bytes.data() + beg,
                                std::min<uint32_t>(ends[r] - beg, 128U));
      for (size_t p = 0; p + 2U <= sv.size(); ++p) {
        for (size_t pl : {2U, 3U, 4U, 6U, 8U}) {
          if (p + pl <= sv.size()) {
            ++freq[sv.substr(p, pl)];
          }
        }
      }
    }
  }
  std::vector<std::pair<int64_t, std::string_view>> cands;
  cands.reserve(freq.size());
  for (const auto& [sv, c] : freq) {
    const auto sl = static_cast<int64_t>(sv.size());
    const int64_t g = (static_cast<int64_t>(c) * (sl - 1) * step) - (sl + 1);
    if (c >= 3U && g > 16) {
      cands.emplace_back(g, sv);
    }
  }
  if (cands.empty()) {
    return false;
  }
  const size_t keep = std::min<size_t>(cands.size(), 255U);
  std::partial_sort(cands.begin(), cands.begin() + static_cast<ptrdiff_t>(keep),
                    cands.end(), std::greater<>{});
  cands.resize(keep);
  std::array<std::vector<uint8_t>, 256> by_first;
  out->reserve((bytes.size() / 2) + 256);
  out->push_back(static_cast<uint8_t>(keep));
  for (size_t i = 0; i < keep; ++i) {
    const std::string_view sv = cands[i].second;
    by_first[static_cast<uint8_t>(sv[0])].push_back(static_cast<uint8_t>(i));
    out->push_back(static_cast<uint8_t>(sv.size()));
    out->insert(out->end(), sv.begin(), sv.end());
  }
  std::vector<uint64_t> dp;
  for (uint32_t r = 0, pe = 0; r < n; pe = ends[r++]) {
    if (nulls != nullptr && nulls[r] != 0) {
      AppendVarU32(out, 0U);
      continue;
    }
    const std::string_view sv(bytes.data() + pe, ends[r] - pe);
    const size_t len = sv.size();
    dp.assign(len + 1U, UINT64_MAX);
    dp[len] = 255U;
    for (size_t i = len; i-- > 0;) {
      uint64_t best = (((dp[i + 1U] >> 16U) + 2ULL) << 16U) | 255U;
      for (uint8_t sym : by_first[static_cast<uint8_t>(sv[i])]) {
        if (const std::string_view p = cands[sym].second;
            i + p.size() <= len && sv.substr(i, p.size()) == p) {
          best = std::min<uint64_t>(
              best, (((dp[i + p.size()] >> 16U) + 1ULL) << 16U) | sym);
        }
      }
      dp[i] = best;
    }
    AppendVarU32(out, static_cast<uint32_t>(dp[0] >> 16U));
    for (size_t i = 0; i < len;) {
      if (const auto ch = static_cast<uint16_t>(dp[i] & 0xFFFFU); ch == 255U) {
        out->push_back(0xFFU);
        out->push_back(static_cast<uint8_t>(sv[i++]));
      } else {
        out->push_back(static_cast<uint8_t>(ch));
        i += cands[ch].second.size();
      }
    }
    if (TooBig(out, raw_tot)) {
      return false;
    }
  }
  return !TooBig(out, raw_tot);
}

bool DecodeVarCharPhraseTable(std::span<const uint8_t> encoded,
                              const uint8_t* nulls, uint32_t n,
                              std::vector<char>* bytes_out,
                              std::vector<uint32_t>* ends_out) {
  return DecodeVarCharPhraseTableImpl(encoded, nulls, n, bytes_out, ends_out,
                                      false);
}

bool DecodeVarCharPhraseTableBytes(std::span<const uint8_t> encoded,
                                   const uint8_t* nulls, uint32_t n,
                                   std::vector<uint8_t>* bytes_out,
                                   std::vector<uint32_t>* ends_out,
                                   bool lengths_only) {
  return DecodeVarCharPhraseTableImpl(encoded, nulls, n, bytes_out, ends_out,
                                      lengths_only);
}

bool HasZstdSupport() noexcept {
#ifdef TINYLAMB_HAS_ZSTD
  return true;
#else
  return false;
#endif
}

bool TryCompressZstdFrame(std::span<const uint8_t> payload, uint8_t inner_tag,
                          uint8_t inner_subtag, int level,
                          std::vector<uint8_t>* out) {
  out->clear();
#ifdef TINYLAMB_HAS_ZSTD
  if (payload.size() < 32U || payload.size() > kMaxZstdFramePayloadBytes) {
    return false;
  }
  const size_t bound = ZSTD_compressBound(payload.size());
  out->resize(kZstdHdr + bound);
  auto* c = GetTlZCtx<ZSTD_CCtx, ZSTD_createCCtx, ZSTD_freeCCtx>();
  uint8_t* const dst = out->data() + kZstdHdr;
  const size_t cs =
      c != nullptr
          ? ZSTD_compressCCtx(c, dst, bound, payload.data(), payload.size(),
                              level)
          : ZSTD_compress(dst, bound, payload.data(), payload.size(), level);
  if (ZSTD_isError(cs) != 0 || kZstdHdr + cs >= payload.size()) {
    out->clear();
    return false;
  }
  (*out)[0] = inner_tag;
  (*out)[1] = inner_subtag;
  const auto olen = static_cast<uint32_t>(payload.size());
  const uint32_t crc = Crc32C(payload.data(), payload.size());
  std::memcpy(out->data() + 2U, &olen, 4U);
  std::memcpy(out->data() + 6U, &crc, 4U);
  out->resize(kZstdHdr + cs);
  return true;
#else
  Unused(payload, inner_tag, inner_subtag, level);
  return false;
#endif
}

bool DecompressZstdFrameScoped(std::span<const uint8_t> encoded,
                               uint8_t* inner_tag_out,
                               uint8_t* inner_subtag_out,
                               ZstdDecodedFrame* frame_out) {
  auto reset = [frame_out]() noexcept {
    frame_out->payload = {};
    frame_out->owned_buf.reset();
    frame_out->memory_charge.ReleaseAll();
  };
  reset();
  auto alloc = [frame_out](uint32_t olen) -> uint8_t* {
    if (olen <= kMaxRetainedZstdScratchBytes) {
      static thread_local std::vector<uint8_t> tl;
      if (olen > tl.size()) {
        tl.resize(std::min(kMaxRetainedZstdScratchBytes,
                           std::max<size_t>(olen, tl.size() * 2U)));
      }
      frame_out->payload = {tl.data(), olen};
      return tl.data();
    }
    if (!frame_out->memory_charge.TryAddWithReclaim(olen)) {
      return nullptr;
    }
    try {
      // NOLINTNEXTLINE(modernize-avoid-c-arrays)
      frame_out->owned_buf = std::make_unique_for_overwrite<uint8_t[]>(olen);
    } catch (...) {
      frame_out->memory_charge.ReleaseAll();
      return nullptr;
    }
    frame_out->payload = {frame_out->owned_buf.get(), olen};
    return frame_out->owned_buf.get();
  };
  if (DecompressZstdFrameImpl(encoded, inner_tag_out, inner_subtag_out,
                              alloc)) {
    return true;
  }
  reset();
  return false;
}

bool DecompressZstdFrame(std::span<const uint8_t> encoded,
                         uint8_t* inner_tag_out, uint8_t* inner_subtag_out,
                         std::vector<uint8_t>* payload_out,
                         size_t max_payload_bytes) {
  payload_out->clear();
  const bool ok = DecompressZstdFrameImpl(
      encoded, inner_tag_out, inner_subtag_out,
      [payload_out](uint32_t n) {
        payload_out->resize(n);
        return payload_out->data();
      },
      max_payload_bytes);
  if (!ok) {
    payload_out->clear();
  }
  return ok;
}

bool TryEncodeZstdVarChar(std::span<const char> bytes,
                          std::span<const uint32_t> ends, const uint8_t* nulls,
                          uint32_t n, size_t max_bytes, int level,
                          std::vector<uint8_t>* out) {
  out->clear();
  if (!HasZstdSupport() || n == 0 || !ValidEnds(bytes.size(), ends, n)) {
    return false;
  }
  std::vector<uint8_t> packed;
  packed.reserve(bytes.size() + (static_cast<size_t>(n) * 2U));
  for (uint32_t r = 0, pe = 0; r < n; pe = ends[r++]) {
    const uint32_t l = (nulls != nullptr && nulls[r] != 0) ? 0U : ends[r] - pe;
    AppendVarU32(&packed, l);
    packed.insert(packed.end(), bytes.data() + pe, bytes.data() + pe + l);
  }
  return TryCompressZstdFrame(packed, 0U, 0U, level, out) &&
         !TooBig(out, max_bytes);
}

bool DecodeZstdVarChar(std::span<const uint8_t> encoded, const uint8_t* nulls,
                       uint32_t n, std::vector<char>* bytes_out,
                       std::vector<uint32_t>* ends_out) {
  ZstdDecodedFrame frame;
  return DecompressZstdFrameScoped(encoded, nullptr, nullptr, &frame) &&
         DecodeZstdVarCharUnpackedImpl(frame.payload, nulls, n, bytes_out,
                                       ends_out, false, {});
}

bool DecodeZstdVarCharUnpackedBytes(std::span<const uint8_t> packed,
                                    const uint8_t* nulls, uint32_t n,
                                    std::vector<uint8_t>* bytes_out,
                                    std::vector<uint32_t>* ends_out,
                                    bool lengths_only,
                                    std::span<const uint32_t> selected_rows) {
  return DecodeZstdVarCharUnpackedImpl(packed, nulls, n, bytes_out, ends_out,
                                       lengths_only, selected_rows);
}

}  // namespace tinylamb::tlcs_compression
