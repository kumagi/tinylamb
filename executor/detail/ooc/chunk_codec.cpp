/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/chunk_codec.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <type_traits>
#include <vector>

#include "common/hash.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/value_type.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/query_memory.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/numeric.hpp"
#include "type/row_block_codec.hpp"
#include "type/value.hpp"

#ifdef TINYLAMB_HAS_ZSTD
#include <zstd.h>
#endif

namespace tinylamb {
namespace {

static_assert(std::endian::native == std::endian::little,
              "chunk_codec requires little-endian byte order");

inline Status Corrupt(const char* msg) {
  return StatusError(StatusCode::kCorrupt, msg);
}
inline Status InvalidArg(const char* msg) {
  return StatusError(StatusCode::kInvalidArgument, msg);
}
inline Status TooBig(const char* msg) {
  return StatusError(StatusCode::kTooBigData, msg);
}

[[nodiscard]] inline size_t SatAdd(size_t a, size_t b) noexcept {
  return b > std::numeric_limits<size_t>::max() - a
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

template <typename T>
void AppendPod(T val, std::string* dst) {
  dst->append(reinterpret_cast<const char*>(&val), sizeof(T));
}

void AppendRawBytes(const void* data, size_t bytes, std::string* dst) {
  if (bytes > 0) {
    const size_t off = dst->size();
    dst->resize(off + bytes);
    std::memcpy(dst->data() + off, data, bytes);
  }
}

template <typename T>
Status ReadPod(std::string_view* src, T* out) {
  if (src->size() < sizeof(T)) {
    return Corrupt("truncated DataChunk spill frame");
  }
  src->copy(reinterpret_cast<char*>(out), sizeof(T));
  src->remove_prefix(sizeof(T));
  return Status::kSuccess;
}

Status AppendLengthPrefixedSv(std::string_view sv, std::string* dst) {
  if (sv.size() > std::numeric_limits<uint32_t>::max()) {
    return TooBig("string exceeds 4GiB DataChunk spill limit");
  }
  const auto slen = static_cast<uint32_t>(sv.size());
  AppendPod(slen, dst);
  if (slen > 0) {
    dst->append(sv);
  }
  return Status::kSuccess;
}

Status ReadLengthPrefixedSv(std::string_view* src, std::string_view* out) {
  uint32_t slen = 0;
  RETURN_IF_FAIL(ReadPod(src, &slen));
  if (src->size() < slen) {
    return Corrupt("truncated varchar in DataChunk frame");
  }
  *out = src->substr(0, slen);
  src->remove_prefix(slen);
  return Status::kSuccess;
}

constexpr uint8_t kFlagUnsigned = 1U << 0;
constexpr uint8_t kFlagHeterogeneous = 1U << 1;
constexpr uint8_t kFlagFallbackValues = 1U << 2;
constexpr uint8_t kFlagHasNulls = 1U << 3;
// Bits 4 and 7 encode ColumnEncoding (00 = flat); bits 5..6 hold collation.

[[nodiscard]] constexpr size_t NullBitmapBytes(uint32_t row_count) noexcept {
  return (static_cast<size_t>(row_count) + 7U) >> 3U;
}

[[nodiscard]] constexpr uint8_t TailByteMask(uint32_t row_count) noexcept {
  const unsigned rem = row_count & 7U;
  return rem == 0 ? uint8_t{0xFFU} : static_cast<uint8_t>((1U << rem) - 1U);
}

[[nodiscard]] constexpr uint64_t TailWordMask(uint32_t row_count) noexcept {
  const unsigned rem = row_count & 63U;
  return rem == 0 ? ~uint64_t{0} : ((uint64_t{1} << rem) - 1ULL);
}

[[nodiscard]] inline bool IsNullBit(const uint8_t* bm, uint32_t r) noexcept {
  return bm != nullptr && ((bm[r >> 3U] >> (r & 7U)) & 1U) != 0U;
}

void AppendNullBitmapFromWords(const uint64_t* words, uint32_t row_count,
                               std::string* dst) {
  const size_t nbytes = NullBitmapBytes(row_count);
  if (nbytes == 0) {
    return;
  }
  const size_t off = dst->size();
  dst->resize(off + nbytes);
  std::memcpy(dst->data() + off, words, nbytes);
  (*dst)[off + nbytes - 1] = static_cast<char>(
      static_cast<uint8_t>((*dst)[off + nbytes - 1]) & TailByteMask(row_count));
}

Status ReadNullBitmapBytes(std::string_view* src, uint32_t row_count,
                           const uint8_t** bytes_out) {
  const size_t nbytes = NullBitmapBytes(row_count);
  if (src->size() < nbytes) {
    return Corrupt("truncated null bitmap in DataChunk frame");
  }
  const auto* ptr = reinterpret_cast<const uint8_t*>(src->data());
  if (nbytes > 0 &&
      (ptr[nbytes - 1] & static_cast<uint8_t>(~TailByteMask(row_count))) != 0) {
    return Corrupt("non-zero padding bits in null bitmap");
  }
  *bytes_out = ptr;
  src->remove_prefix(nbytes);
  return Status::kSuccess;
}
constexpr uint8_t kFlagEncodingBit0 = 1U << 4;
constexpr unsigned kCollationShift = 5;
constexpr uint8_t kCollationMask = 0x03U;
constexpr uint8_t kFlagEncodingBit1 = 1U << 7;
constexpr uint32_t kMaxFrameRows = 1U << 16;
// Leading u32 of an uncompressed frame is row_count <= kMaxFrameRows.
// kZstdFrameMagic is strictly larger, keeping uncompressed frames byte-for-byte
// identical while Zstd-wrapped frames remain unambiguous and fail closed on
// unknown versions/flags.
constexpr uint32_t kZstdFrameMagic = 0x5A434C54U;  // "TLCZ" (little-endian)
constexpr uint8_t kZstdFrameVersion = 1U;
constexpr uint8_t kZstdFrameFlagsNone = 0U;
constexpr size_t kZstdFrameHeaderBytes = sizeof(uint32_t) + sizeof(uint8_t) +
                                         sizeof(uint8_t) + sizeof(uint16_t) +
                                         sizeof(uint64_t) + sizeof(uint32_t);
constexpr size_t kZstdMinRawBytes = 4096U;
constexpr size_t kZstdCompressMinRawBytes = 32768U;
constexpr uint64_t kZstdMaxRawBytes = uint64_t{256} << 20U;
constexpr int kZstdCompressLevel = 1;
static_assert(kZstdCompressMinRawBytes >= kZstdMinRawBytes,
              "Zstd encode threshold must not be below decode minimum");
static_assert(kZstdFrameMagic > kMaxFrameRows,
              "Zstd frame magic must not collide with valid row_count values");

#ifdef TINYLAMB_HAS_ZSTD
constexpr size_t kMaxRetainedZstdScratchBytes = size_t{256} << 10U;

template <typename Ctx, size_t (*Free)(Ctx*)>
struct ZstdCtxDeleter {
  void operator()(Ctx* p) const noexcept { Free(p); }
};

template <typename Ctx, Ctx* (*Create)(), size_t (*Free)(Ctx*)>
Ctx* GetThreadLocalZstdCtx() noexcept {
  static thread_local std::unique_ptr<Ctx, ZstdCtxDeleter<Ctx, Free>> ctx(
      Create());
  return ctx.get();
}
#endif

// Re-entrancy-guarded Zstd scratch buffer that reuses a capped thread-local
// byte vector (<= kMaxRetainedZstdScratchBytes) on the hot path and falls back
// to a transient heap vector for larger frames.
struct ZstdScratchBuffer {
#ifdef TINYLAMB_HAS_ZSTD
  std::vector<char>* buf{nullptr};
  std::vector<char> owned;
  bool* tls_in_use{nullptr};

  ZstdScratchBuffer() = default;
  ZstdScratchBuffer(const ZstdScratchBuffer&) = delete;
  ZstdScratchBuffer& operator=(const ZstdScratchBuffer&) = delete;
  ZstdScratchBuffer(ZstdScratchBuffer&&) = delete;
  ZstdScratchBuffer& operator=(ZstdScratchBuffer&&) = delete;
  ~ZstdScratchBuffer() {
    if (tls_in_use != nullptr) {
      if (buf != nullptr && buf->capacity() > kMaxRetainedZstdScratchBytes) {
        std::vector<char>().swap(*buf);
      }
      *tls_in_use = false;
    }
  }

  char* Acquire(size_t needed) {
    static thread_local std::vector<char> tl_buf;
    static thread_local bool tl_busy = false;
    if (!tl_busy && needed <= kMaxRetainedZstdScratchBytes) {
      if (needed > tl_buf.size()) {
        const size_t grown =
            std::min(kMaxRetainedZstdScratchBytes,
                     std::max<size_t>(needed, tl_buf.size() * 2U));
        if (grown > tl_buf.capacity()) {
          // Growing in place lets the library double capacity past the
          // retention cap, so the destructor would free the buffer and every
          // later 128..256 KiB frame would reallocate it. Reserve the exact
          // target in a fresh vector (avoiding std::string NUL-byte rounding
          // on libc++).
          std::vector<char> fresh;
          fresh.reserve(grown);
          fresh.resize(grown);
          tl_buf.swap(fresh);
        } else {
          tl_buf.resize(grown);
        }
      }
      tl_busy = true;
      tls_in_use = &tl_busy;
      buf = &tl_buf;
      return tl_buf.data();
    }
    owned.resize(needed);
    buf = &owned;
    return owned.data();
  }
#endif
};

// Optionally wraps dst[original_size..] in a Zstd level-1 frame when the raw
// payload is >= 32 KiB, lightweight columnar encoding has not already saved at
// least 25% of the unencoded payload, and the complete wrapped frame is
// strictly smaller than 87.5% of raw_size.
void MaybeCompressTailWithZstd(std::string* dst, size_t original_size,
                               size_t columnar_saved_bytes) {
#ifdef TINYLAMB_HAS_ZSTD
  if (dst->size() <= original_size) {
    return;
  }
  const size_t raw_size = dst->size() - original_size;
  if (raw_size < kZstdCompressMinRawBytes || raw_size > kZstdMaxRawBytes ||
      raw_size > ZSTD_MAX_INPUT_SIZE) {
    return;
  }
  // saved >= 0.25 * (raw_size + saved)  <=>  3 * saved >= raw_size.
  if (columnar_saved_bytes >= raw_size / 3U) {
    return;
  }
  const size_t target_limit = raw_size - (raw_size >> 3U);
  if (target_limit <= kZstdFrameHeaderBytes + 1U) {
    return;
  }
  const size_t dst_cap = target_limit - kZstdFrameHeaderBytes - 1U;
  ZstdScratchBuffer scratch;
  char* comp_data = nullptr;
  try {
    comp_data = scratch.Acquire(target_limit - 1U);
  } catch (const std::bad_alloc&) {
    return;
  }
  ZSTD_CCtx* cctx =
      GetThreadLocalZstdCtx<ZSTD_CCtx, ZSTD_createCCtx, ZSTD_freeCCtx>();
  const char* src_ptr = dst->data() + original_size;
  char* out_ptr = comp_data + kZstdFrameHeaderBytes;
  const size_t cs = cctx != nullptr
                        ? ZSTD_compressCCtx(cctx, out_ptr, dst_cap, src_ptr,
                                            raw_size, kZstdCompressLevel)
                        : ZSTD_compress(out_ptr, dst_cap, src_ptr, raw_size,
                                        kZstdCompressLevel);
  if (ZSTD_isError(cs) != 0 || cs == 0 || cs > dst_cap ||
      cs > std::numeric_limits<uint32_t>::max()) {
    return;
  }
  char* hdr = comp_data;
  const uint32_t magic = kZstdFrameMagic;
  const uint8_t version = kZstdFrameVersion;
  const uint8_t flags = kZstdFrameFlagsNone;
  const uint16_t reserved = 0;
  const auto raw_u64 = static_cast<uint64_t>(raw_size);
  const auto comp_u32 = static_cast<uint32_t>(cs);
  std::memcpy(hdr, &magic, sizeof(magic));
  hdr += sizeof(magic);
  std::memcpy(hdr, &version, sizeof(version));
  hdr += sizeof(version);
  std::memcpy(hdr, &flags, sizeof(flags));
  hdr += sizeof(flags);
  std::memcpy(hdr, &reserved, sizeof(reserved));
  hdr += sizeof(reserved);
  std::memcpy(hdr, &raw_u64, sizeof(raw_u64));
  hdr += sizeof(raw_u64);
  std::memcpy(hdr, &comp_u32, sizeof(comp_u32));
  dst->replace(original_size, raw_size, comp_data, kZstdFrameHeaderBytes + cs);
#else
  (void)dst;
  (void)original_size;
  (void)columnar_saved_bytes;
#endif
}

Status MaybeDecompressZstdFrame(std::string_view* src,
                                ZstdScratchBuffer* scratch,
                                std::string_view* inner_out,
                                const ChunkDecodeOptions& options,
                                bool* was_zstd, size_t* temp_charged_out) {
  *was_zstd = false;
  *temp_charged_out = 0;
  if (src->size() < sizeof(uint32_t)) {
    *inner_out = *src;
    return Status::kSuccess;
  }
  uint32_t lead = 0;
  std::memcpy(&lead, src->data(), sizeof(lead));
  if (lead != kZstdFrameMagic) {
    *inner_out = *src;
    return Status::kSuccess;
  }
  *was_zstd = true;
  std::string_view cursor = *src;
  uint32_t magic = 0;
  uint8_t version = 0;
  uint8_t flags = 0;
  uint16_t reserved = 0;
  uint64_t raw_size = 0;
  uint32_t comp_size = 0;
  RETURN_IF_FAIL(ReadPod(&cursor, &magic));
  RETURN_IF_FAIL(ReadPod(&cursor, &version));
  RETURN_IF_FAIL(ReadPod(&cursor, &flags));
  RETURN_IF_FAIL(ReadPod(&cursor, &reserved));
  RETURN_IF_FAIL(ReadPod(&cursor, &raw_size));
  RETURN_IF_FAIL(ReadPod(&cursor, &comp_size));
  if (version != kZstdFrameVersion) {
    return Corrupt("unsupported Zstd DataChunk frame version");
  }
  if (flags != kZstdFrameFlagsNone || reserved != 0) {
    return Corrupt("unknown Zstd DataChunk frame flags");
  }
  if (comp_size == 0) {
    return Corrupt("empty Zstd DataChunk frame payload");
  }
  if (cursor.size() < comp_size) {
    return Corrupt("truncated Zstd DataChunk frame payload");
  }
  if (raw_size < kZstdMinRawBytes) {
    return Corrupt("invalid Zstd DataChunk frame raw size");
  }
  if (options.max_decoded_bytes != 0 && raw_size > options.max_decoded_bytes) {
    return Status::kMemoryLimitExceeded;
  }
  if (raw_size > kZstdMaxRawBytes ||
      raw_size > std::numeric_limits<size_t>::max()) {
    return Corrupt("Zstd DataChunk frame exceeds maximum raw size");
  }
#ifdef TINYLAMB_HAS_ZSTD
  const std::string_view zpayload = cursor.substr(0, comp_size);
  cursor.remove_prefix(comp_size);
  const unsigned long long fcs =
      ZSTD_getFrameContentSize(zpayload.data(), zpayload.size());
  if (fcs == ZSTD_CONTENTSIZE_UNKNOWN || fcs == ZSTD_CONTENTSIZE_ERROR) {
    return Corrupt("invalid Zstd DataChunk frame content size");
  }
  if (options.max_decoded_bytes != 0 && fcs > options.max_decoded_bytes) {
    return Status::kMemoryLimitExceeded;
  }
  if (fcs != raw_size) {
    return Corrupt("Zstd DataChunk frame content size mismatch");
  }
  const size_t frame_comp_size =
      ZSTD_findFrameCompressedSize(zpayload.data(), zpayload.size());
  if (ZSTD_isError(frame_comp_size) != 0 ||
      frame_comp_size != zpayload.size()) {
    return Corrupt("Zstd DataChunk frame compressed size mismatch");
  }
  const auto raw_bytes = static_cast<size_t>(raw_size);
  if (options.charge != nullptr) {
    if (!options.charge->TryAdd(raw_bytes)) {
      return Status::kMemoryLimitExceeded;
    }
    *temp_charged_out = raw_bytes;
  }
  char* out_ptr = scratch->Acquire(raw_bytes);
  ZSTD_DCtx* dctx =
      GetThreadLocalZstdCtx<ZSTD_DCtx, ZSTD_createDCtx, ZSTD_freeDCtx>();
  const size_t rc = dctx != nullptr
                        ? ZSTD_decompressDCtx(dctx, out_ptr, raw_bytes,
                                              zpayload.data(), zpayload.size())
                        : ZSTD_decompress(out_ptr, raw_bytes, zpayload.data(),
                                          zpayload.size());
  if (ZSTD_isError(rc) != 0 || rc != raw_bytes) {
    return Corrupt("corrupt Zstd DataChunk frame");
  }
  *src = cursor;
  *inner_out = std::string_view(out_ptr, raw_bytes);
  return Status::kSuccess;
#else
  (void)scratch;
  (void)inner_out;
  return Corrupt("Zstd DataChunk frame requires Zstd support");
#endif
}
constexpr uint32_t kMinCompactRows = 4;
constexpr uint32_t kMinDictRows = 32;
constexpr uint32_t kForBitPackSentinel = 0xFFFFFFFEU;
constexpr size_t kMaxDictEntries = 256;
constexpr size_t kDictHashSlots = 512;
constexpr size_t kDictHashMask = kDictHashSlots - 1;
constexpr uint16_t kDictEmptySlot = 0xFFFFU;

enum class ColumnEncoding : uint8_t {
  kFlat = 0,
  kConstant = 1,
  kDictionary = 2,
  kRle = 3,
};

[[nodiscard]] constexpr uint8_t EncodeColumnEncodingFlags(
    ColumnEncoding enc) noexcept {
  const auto bits = static_cast<uint8_t>(enc);
  return static_cast<uint8_t>(((bits & 1U) != 0U ? kFlagEncodingBit0 : 0U) |
                              ((bits & 2U) != 0U ? kFlagEncodingBit1 : 0U));
}

[[nodiscard]] constexpr ColumnEncoding DecodeColumnEncodingFlags(
    uint8_t flags) noexcept {
  const auto bits =
      static_cast<uint8_t>(((flags & kFlagEncodingBit0) != 0U ? 1U : 0U) |
                           ((flags & kFlagEncodingBit1) != 0U ? 2U : 0U));
  return static_cast<ColumnEncoding>(bits);
}

[[nodiscard]] inline uint64_t DictHash(int64_t v) noexcept {
  return HashInt64(v);
}

[[nodiscard]] inline uint64_t DictHash(std::string_view s) noexcept {
  return HashBytes64(s);
}

template <typename T>
struct DictBuilder {
  // Left uninitialized until Init() and only indexed for `< size` entries.
  std::array<uint16_t, kDictHashSlots> table;
  std::array<T, kMaxDictEntries> vals;
  std::array<uint64_t, kMaxDictEntries> hashes;
  uint16_t size{0};
  bool ok{true};
  bool initialized{false};

  void Init() noexcept {
    table.fill(kDictEmptySlot);
    initialized = true;
  }

  bool Insert(T v, uint64_t h) {
    if (!ok) {
      return false;
    }
    if (!initialized) {
      Init();
    }
    size_t slot = static_cast<size_t>(h) & kDictHashMask;
    while (true) {
      const uint16_t entry = table[slot];
      if (entry == kDictEmptySlot) {
        if (size >= kMaxDictEntries) {
          ok = false;
          return false;
        }
        vals[size] = v;
        hashes[size] = h;
        table[slot] = size;
        ++size;
        return true;
      }
      if (hashes[entry] == h && vals[entry] == v) {
        return false;
      }
      slot = (slot + 1) & kDictHashMask;
    }
  }

  [[nodiscard]] uint8_t FindCode(T v, uint64_t h) const {
    size_t slot = static_cast<size_t>(h) & kDictHashMask;
    while (true) {
      const uint16_t entry = table[slot];
      if (hashes[entry] == h && vals[entry] == v) {
        return static_cast<uint8_t>(entry);
      }
      slot = (slot + 1) & kDictHashMask;
    }
  }
};

template <typename T>
struct ColumnPlan {
  ColumnEncoding encoding{ColumnEncoding::kFlat};
  T constant_val{};
  uint16_t dict_size{0};
  // Only indices `[0, dict_size)` are populated when `encoding == kDictionary`.
  std::array<T, kMaxDictEntries> dict_vals;
  std::vector<uint8_t> dict_codes;
  uint32_t run_count{0};
  bool use_for_bp{false};
  int64_t for_base{0};
  uint8_t for_bit_width{0};
  size_t saved_bytes{0};
};

template <typename T, typename IsNullFn, typename GetVal>
void PopulateDictCodes(ColumnPlan<T>* plan, const DictBuilder<T>& dict,
                       IsNullFn is_null, uint32_t row_count, bool any_null,
                       GetVal get_val) {
  plan->encoding = ColumnEncoding::kDictionary;
  plan->dict_size = dict.size;
  std::copy_n(dict.vals.data(), dict.size, plan->dict_vals.data());
  plan->dict_codes.resize(row_count);
  for (uint32_t r = 0; r < row_count; ++r) {
    if (any_null && is_null(r)) {
      plan->dict_codes[r] = 0;
    } else {
      const T v = get_val(r);
      plan->dict_codes[r] = dict.FindCode(v, DictHash(v));
    }
  }
}

template <typename T, typename IsNullFn, typename GetVal,
          typename FlatElemBytes>
void AnalyzeColumnPlan(bool is_unsigned_int64, IsNullFn is_null,
                       uint32_t row_count, bool any_null, bool allow_for_bp,
                       GetVal get_val, FlatElemBytes flat_elem_bytes,
                       ColumnPlan<T>* plan) {
  plan->encoding = ColumnEncoding::kFlat;
  plan->saved_bytes = 0;
  if (row_count < kMinCompactRows) {
    return;
  }
  const bool is_unsigned = std::is_same_v<T, int64_t> && is_unsigned_int64;

  bool has_non_null = false;
  bool is_constant = true;
  T const_val{}, run_val{};
  size_t const_elem_bytes = 0;
  int64_t min_val = 0, max_val = 0;
  uint32_t runs = 0;
  size_t rle_bytes = sizeof(uint32_t);
  size_t flat_bytes = 0;
  DictBuilder<T> dict;
  dict.ok = row_count >= kMinDictRows;
  size_t dict_payload_bytes = sizeof(uint16_t) + row_count;

  for (uint32_t r = 0; r < row_count; ++r) {
    if (any_null && is_null(r)) {
      flat_bytes += flat_elem_bytes(T{});
      if (!has_non_null) {
        runs = 1;
      }
      continue;
    }
    const T v = get_val(r);
    const size_t eb = flat_elem_bytes(v);
    flat_bytes += eb;
    if (!has_non_null) {
      has_non_null = true;
      const_val = run_val = v;
      const_elem_bytes = eb;
      if constexpr (std::is_same_v<T, int64_t>) {
        min_val = max_val = v;
      }
      runs = std::max<uint32_t>(runs, 1);
      rle_bytes += sizeof(uint32_t) + eb;
    } else {
      if (is_constant && v != const_val) {
        is_constant = false;
        if (dict.ok && dict.Insert(const_val, DictHash(const_val))) {
          dict_payload_bytes += const_elem_bytes;
        }
      }
      if constexpr (std::is_same_v<T, int64_t>) {
        if (is_unsigned) {
          min_val = static_cast<int64_t>(std::min(
              static_cast<uint64_t>(v), static_cast<uint64_t>(min_val)));
          max_val = static_cast<int64_t>(std::max(
              static_cast<uint64_t>(v), static_cast<uint64_t>(max_val)));
        } else {
          min_val = std::min(v, min_val);
          max_val = std::max(v, max_val);
        }
      }
      if (v != run_val) {
        run_val = v;
        ++runs;
        rle_bytes += sizeof(uint32_t) + eb;
      }
      if (!is_constant && dict.ok && dict.Insert(v, DictHash(v))) {
        dict_payload_bytes += eb;
      }
    }
  }

  if (is_constant) {
    const size_t const_bytes =
        has_non_null ? flat_elem_bytes(const_val) : flat_elem_bytes(T{});
    if constexpr (std::is_same_v<T, int64_t>) {
      plan->encoding = ColumnEncoding::kConstant;
      plan->constant_val = has_non_null ? const_val : 0;
      plan->saved_bytes =
          flat_bytes > sizeof(int64_t) ? (flat_bytes - sizeof(int64_t)) : 0;
    } else if (const_bytes < flat_bytes) {
      plan->encoding = ColumnEncoding::kConstant;
      plan->constant_val = has_non_null ? const_val : T{};
      plan->saved_bytes = flat_bytes - const_bytes;
    }
    return;
  }

  const size_t threshold = (flat_bytes * 3) / 4;
  const size_t dict_bytes = (dict.ok && dict.size > 0)
                                ? dict_payload_bytes
                                : std::numeric_limits<size_t>::max();
  size_t for_bp_bytes = std::numeric_limits<size_t>::max();
  uint8_t for_bw = 0;
  if constexpr (std::is_same_v<T, int64_t>) {
    if (has_non_null && allow_for_bp) {
      const uint64_t span =
          static_cast<uint64_t>(max_val) - static_cast<uint64_t>(min_val);
      for_bw =
          span == 0 ? 0 : static_cast<uint8_t>(64 - std::countl_zero(span));
      if (for_bw >= 1 && for_bw <= 48) {
        const size_t packed_words =
            (static_cast<size_t>(row_count) * for_bw + 63U) / 64U;
        for_bp_bytes = sizeof(uint32_t) + sizeof(int64_t) + sizeof(uint8_t) +
                       (packed_words * sizeof(uint64_t));
      }
    }
  }

  const size_t best = std::min({rle_bytes, dict_bytes, for_bp_bytes});
  if (best >= threshold) {
    return;
  }
  plan->saved_bytes = flat_bytes - best;
  if constexpr (std::is_same_v<T, int64_t>) {
    if (for_bp_bytes == best) {
      plan->encoding = ColumnEncoding::kRle;
      plan->use_for_bp = true;
      plan->for_base = min_val;
      plan->for_bit_width = for_bw;
      return;
    }
  }
  if (rle_bytes == best) {
    plan->encoding = ColumnEncoding::kRle;
    plan->run_count = runs;
  } else if (dict_bytes == best) {
    PopulateDictCodes(plan, dict, is_null, row_count, any_null, get_val);
  }
}

bool IsNestedOrHetero(const ColumnVector& col) noexcept {
  const ValueType vt = col.Type();
  if (col.IsHeterogeneous() || vt == ValueType::kArray ||
      vt == ValueType::kStruct || vt == ValueType::kInterval) {
    return true;
  }
  return vt == ValueType::kNumeric &&
         col.GetDecimalLayout() == DecimalLayout::kNone;
}

Status ValidateChunkColumns(const DataChunk& chunk) {
  if (chunk.HasSelection()) {
    return InvalidArg("DataChunk spill input must materialize selection");
  }
  for (size_t i = 0; i < chunk.ColumnCount(); ++i) {
    const ColumnVector& col = chunk.ColumnAt(i);
    const ValueType vt = col.Type();
    const bool bad_width =
        col.Size() != chunk.Size() ||
        (!col.IsHeterogeneous() &&
         (((vt == ValueType::kVarChar || vt == ValueType::kBytes) &&
           col.StringData().size() != chunk.Size()) ||
          ((vt == ValueType::kInt64 || vt == ValueType::kDate ||
            vt == ValueType::kTime) &&
           col.IntegerData().size() != chunk.Size()) ||
          ((vt == ValueType::kTimestamp || vt == ValueType::kDatetime) &&
           col.TimestampData().size() != chunk.Size()) ||
          (vt == ValueType::kInterval && !col.IsConstant() &&
           col.NestedData().size() != chunk.Size()) ||
          (vt == ValueType::kDouble &&
           col.DoubleData().size() != chunk.Size()) ||
          (vt == ValueType::kNumeric &&
           ((col.GetDecimalLayout() == DecimalLayout::kDec64 &&
             col.IntegerData().size() != chunk.Size()) ||
            (col.GetDecimalLayout() == DecimalLayout::kDec128 &&
             col.Decimal128Data().size() != chunk.Size())))));
    if (bad_width) {
      return InvalidArg("inconsistent column width in DataChunk spill input");
    }
  }
  return Status::kSuccess;
}

template <typename T, typename IsNullFn, typename GetVal, typename EmitRun>
Status EncodeRleColumn(IsNullFn is_null, uint32_t row_count, bool any_null,
                       uint32_t run_count, GetVal get_val, EmitRun emit_run,
                       std::string* dst) {
  AppendPod(run_count, dst);
  T cur_val{};
  for (uint32_t r = 0; r < row_count; ++r) {
    if (!any_null || !is_null(r)) {
      cur_val = get_val(r);
      break;
    }
  }
  uint32_t cur_len = 0;
  for (uint32_t r = 0; r < row_count; ++r) {
    const T v = (any_null && is_null(r)) ? cur_val : get_val(r);
    if (v == cur_val) {
      ++cur_len;
    } else {
      RETURN_IF_FAIL(emit_run(cur_len, cur_val));
      cur_val = v;
      cur_len = 1;
    }
  }
  return emit_run(cur_len, cur_val);
}

template <typename IsNullFn, typename GetVal>
void EncodeForBitPackedInts(IsNullFn is_null, uint32_t row_count, bool any_null,
                            int64_t for_base, uint8_t bw, GetVal get_val,
                            std::string* dst) {
  AppendPod(kForBitPackSentinel, dst);
  AppendPod(for_base, dst);
  AppendPod(bw, dst);
  const size_t packed_words = (static_cast<size_t>(row_count) * bw + 63U) / 64U;
  const size_t pack_off = dst->size();
  dst->resize(pack_off + (packed_words * sizeof(uint64_t)), '\0');
  uint64_t acc = 0;
  unsigned bit_pos = 0;
  size_t word_idx = 0;
  const auto base_u = static_cast<uint64_t>(for_base);
  char* out_base = dst->data() + pack_off;
  for (uint32_t r = 0; r < row_count; ++r) {
    const uint64_t delta = (any_null && is_null(r))
                               ? 0ULL
                               : (static_cast<uint64_t>(get_val(r)) - base_u);
    acc |= (delta << bit_pos);
    bit_pos += bw;
    if (bit_pos >= 64U) {
      std::memcpy(out_base + (word_idx * sizeof(uint64_t)), &acc,
                  sizeof(uint64_t));
      ++word_idx;
      bit_pos -= 64U;
      acc = bit_pos > 0 ? (delta >> (bw - bit_pos)) : 0ULL;
    }
  }
  if (bit_pos > 0) {
    std::memcpy(out_base + (word_idx * sizeof(uint64_t)), &acc,
                sizeof(uint64_t));
  }
}

Status EncodeDataChunkPayloadImpl(const DataChunk& chunk, std::string* dst,
                                  size_t* columnar_saved_out) {
  size_t columnar_saved = 0;
  const auto row_count = static_cast<uint32_t>(chunk.Size());
  const auto col_count = static_cast<uint32_t>(chunk.ColumnCount());
  AppendPod(row_count, dst);
  AppendPod(col_count, dst);

  bool has_positions = false;
  for (uint32_t r = 0; r < row_count; ++r) {
    if (chunk.PositionAt(r).IsValid()) {
      has_positions = true;
      break;
    }
  }
  AppendPod(static_cast<uint8_t>(has_positions ? 1 : 0), dst);
  if (has_positions && row_count > 0) {
    const size_t pos_off = dst->size();
    dst->resize(pos_off +
                (static_cast<size_t>(row_count) * RowPosition::Size()));
    for (uint32_t r = 0; r < row_count; ++r) {
      const std::string ser = chunk.PositionAt(r).Serialize();
      std::memcpy(dst->data() + pos_off +
                      (static_cast<size_t>(r) * RowPosition::Size()),
                  ser.data(), RowPosition::Size());
    }
  }

  const bool allow_for_bp = !platform::EnvTruthy("TINYLAMB_DISABLE_OOC_FOR_BP");
  for (uint32_t c = 0; c < col_count; ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    const ValueType vt = col.Type();
    const Collation coll = col.ColumnCollation();
    const bool use_fallback =
        IsNestedOrHetero(col) ||
        (vt == ValueType::kVarChar && coll != Collation::kNone);

    bool any_null = false;
    if (!use_fallback && row_count > 0) {
      const auto& nb = col.NullBitmap();
      const size_t need_words = TileNullWords(row_count);
      const size_t check_words = std::min(nb.size(), need_words);
      for (size_t w = 0; w < check_words; ++w) {
        const uint64_t word =
            (w + 1 == need_words) ? (nb[w] & TailWordMask(row_count)) : nb[w];
        if (word != 0) {
          any_null = true;
          break;
        }
      }
      if (!any_null && nb.size() < need_words && col.IsConstant()) {
        any_null = col.IsNull(0);
      }
    }

    auto flags = static_cast<uint8_t>(
        (static_cast<uint8_t>(coll) & kCollationMask) << kCollationShift);
    if (col.IsUnsigned()) {
      flags |= kFlagUnsigned;
    }
    if (col.IsHeterogeneous()) {
      flags |= kFlagHeterogeneous;
    }
    if (use_fallback) {
      flags |= kFlagFallbackValues;
    }
    if (any_null) {
      flags |= kFlagHasNulls;
    }

    auto is_null = [&col](uint32_t r) { return col.IsNull(r); };
    const bool is_unsigned_int64 = vt == ValueType::kInt64 && col.IsUnsigned();
    ColumnPlan<int64_t> int_plan;
    ColumnPlan<std::string_view> str_plan;
    ColumnEncoding col_encoding = ColumnEncoding::kFlat;
    if (!use_fallback && row_count >= kMinCompactRows) {
      if (vt == ValueType::kInt64 || vt == ValueType::kDate ||
          vt == ValueType::kTime) {
        const int64_t* vals = col.IntegerData().data();
        AnalyzeColumnPlan<int64_t>(
            is_unsigned_int64, is_null, row_count, any_null, allow_for_bp,
            [vals](uint32_t r) { return vals[r]; },
            [](int64_t) { return sizeof(int64_t); }, &int_plan);
        col_encoding = int_plan.encoding;
        columnar_saved = SatAdd(columnar_saved, int_plan.saved_bytes);
      } else if (vt == ValueType::kVarChar || vt == ValueType::kBytes) {
        const auto& strs = col.StringData();
        AnalyzeColumnPlan<std::string_view>(
            false, is_null, row_count, any_null, false,
            [&strs](uint32_t r) -> std::string_view { return strs[r]; },
            [](std::string_view sv) { return sizeof(uint32_t) + sv.size(); },
            &str_plan);
        col_encoding = str_plan.encoding;
        columnar_saved = SatAdd(columnar_saved, str_plan.saved_bytes);
      }
    }
    flags |= EncodeColumnEncodingFlags(col_encoding);
    AppendPod(static_cast<uint8_t>(vt), dst);
    AppendPod(flags, dst);

    if (row_count == 0) {
      continue;
    }
    if (use_fallback) {
      for (uint32_t r = 0; r < row_count; ++r) {
        RETURN_IF_FAIL(EncodeSpillValue(col.ValueAt(r), dst));
      }
      continue;
    }

    if (any_null) {
      const auto& nb = col.NullBitmap();
      if (nb.size() >= TileNullWords(row_count)) {
        AppendNullBitmapFromWords(nb.data(), row_count, dst);
      } else {
        const size_t nbytes = NullBitmapBytes(row_count);
        const size_t off = dst->size();
        dst->resize(off + nbytes, '\0');
        for (uint32_t r = 0; r < row_count; ++r) {
          if (col.IsNull(r)) {
            (*dst)[off + (r >> 3U)] = static_cast<char>(
                static_cast<uint8_t>((*dst)[off + (r >> 3U)]) |
                static_cast<uint8_t>(1U << (r & 7U)));
          }
        }
      }
    }

    switch (vt) {
      case ValueType::kNull:
        break;
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime: {
        const int64_t* vals = col.IntegerData().data();
        if (col_encoding == ColumnEncoding::kConstant) {
          AppendPod(int_plan.constant_val, dst);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          AppendPod(int_plan.dict_size, dst);
          AppendRawBytes(
              int_plan.dict_vals.data(),
              static_cast<size_t>(int_plan.dict_size) * sizeof(int64_t), dst);
          AppendRawBytes(int_plan.dict_codes.data(), row_count, dst);
        } else if (col_encoding == ColumnEncoding::kRle &&
                   int_plan.use_for_bp) {
          EncodeForBitPackedInts(
              is_null, row_count, any_null, int_plan.for_base,
              int_plan.for_bit_width, [vals](uint32_t r) { return vals[r]; },
              dst);
        } else if (col_encoding == ColumnEncoding::kRle) {
          RETURN_IF_FAIL(EncodeRleColumn<int64_t>(
              is_null, row_count, any_null, int_plan.run_count,
              [vals](uint32_t r) { return vals[r]; },
              [dst](uint32_t len, int64_t v) {
                AppendPod(len, dst);
                AppendPod(v, dst);
                return Status::kSuccess;
              },
              dst));
        } else {
          AppendRawBytes(vals, static_cast<size_t>(row_count) * sizeof(int64_t),
                         dst);
        }
        break;
      }
      case ValueType::kDouble:
        AppendRawBytes(col.DoubleData().data(),
                       static_cast<size_t>(row_count) * sizeof(double), dst);
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        const auto& strs = col.StringData();
        if (col_encoding == ColumnEncoding::kConstant) {
          RETURN_IF_FAIL(AppendLengthPrefixedSv(str_plan.constant_val, dst));
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          AppendPod(str_plan.dict_size, dst);
          for (uint16_t i = 0; i < str_plan.dict_size; ++i) {
            RETURN_IF_FAIL(AppendLengthPrefixedSv(str_plan.dict_vals[i], dst));
          }
          AppendRawBytes(str_plan.dict_codes.data(), row_count, dst);
        } else if (col_encoding == ColumnEncoding::kRle) {
          RETURN_IF_FAIL(EncodeRleColumn<std::string_view>(
              is_null, row_count, any_null, str_plan.run_count,
              [&strs](uint32_t r) -> std::string_view { return strs[r]; },
              [dst](uint32_t len, std::string_view sv) {
                AppendPod(len, dst);
                return AppendLengthPrefixedSv(sv, dst);
              },
              dst));
        } else {
          for (uint32_t r = 0; r < row_count; ++r) {
            if (any_null && col.IsNull(r)) {
              AppendPod(uint32_t{0}, dst);
            } else {
              RETURN_IF_FAIL(AppendLengthPrefixedSv(strs[r], dst));
            }
          }
        }
        break;
      }
      case ValueType::kNumeric: {
        const DecimalLayout dl = col.GetDecimalLayout();
        const uint8_t scale = col.DecimalScale();
        if ((dl != DecimalLayout::kDec64 && dl != DecimalLayout::kDec128) ||
            scale > Numeric128::kMaxNumericScale) {
          return InvalidArg("invalid packed decimal layout in spill input");
        }
        AppendPod(static_cast<uint8_t>(dl), dst);
        AppendPod(scale, dst);
        if (dl == DecimalLayout::kDec64) {
          AppendRawBytes(col.IntegerData().data(),
                         static_cast<size_t>(row_count) * sizeof(int64_t), dst);
        } else {
          AppendRawBytes(
              col.Decimal128Data().data(),
              static_cast<size_t>(row_count) * sizeof(Decimal128Bits), dst);
        }
        break;
      }
      case ValueType::kTimestamp:
      case ValueType::kDatetime: {
        const TimestampValue* vals = col.TimestampData().data();
        const size_t off = dst->size();
        dst->resize(
            off + (static_cast<size_t>(row_count) * kTimestampSerializedSize));
        char* out = dst->data() + off;
        for (uint32_t r = 0; r < row_count; ++r) {
          int64_t seconds = 0;
          int32_t nanos = 0;
          if (!any_null || !col.IsNull(r)) {
            if (!vals[r].IsValid()) {
              return InvalidArg(vt == ValueType::kTimestamp
                                    ? "out-of-range TIMESTAMP in spill input"
                                    : "out-of-range DATETIME in spill input");
            }
            seconds = vals[r].seconds;
            nanos = vals[r].nanos;
          }
          std::memcpy(out, &seconds, sizeof(seconds));
          std::memcpy(out + sizeof(seconds), &nanos, sizeof(nanos));
          out += kTimestampSerializedSize;
        }
        break;
      }
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        break;
    }
  }
  if (columnar_saved_out != nullptr) {
    *columnar_saved_out = columnar_saved;
  }
  return Status::kSuccess;
}

Status ValidateIntLikeRange(ValueType vt, int64_t val) {
  if (vt == ValueType::kDate) {
    if (Value::DateFromDays(val).DateDays() != val) {
      return Corrupt("out-of-range DATE in DataChunk frame");
    }
  } else if (vt == ValueType::kTime) {
    if (!IsValidTimeNanos(val)) {
      return Corrupt("out-of-range TIME in DataChunk frame");
    }
  }
  return Status::kSuccess;
}

template <typename T, typename IsNullFn, typename ReadDictEntries>
Status DecodeDictionaryInto(std::string_view* src, uint32_t row_count,
                            IsNullFn is_null, T null_val, T* out,
                            ReadDictEntries read_entries) {
  uint16_t dict_size = 0;
  RETURN_IF_FAIL(ReadPod(src, &dict_size));
  if (dict_size == 0 || dict_size > kMaxDictEntries) {
    return Corrupt("invalid dictionary size in DataChunk frame");
  }
  std::array<T, kMaxDictEntries> dict{};
  RETURN_IF_FAIL(read_entries(dict_size, &dict));
  if (src->size() < row_count) {
    return Corrupt("truncated dictionary codes in DataChunk frame");
  }
  const auto* codes = reinterpret_cast<const uint8_t*>(src->data());
  src->remove_prefix(row_count);
  for (uint32_t r = 0; r < row_count; ++r) {
    if (is_null(r)) {
      out[r] = null_val;
      continue;
    }
    if (codes[r] >= dict_size) {
      return Corrupt("out-of-range dictionary code in DataChunk frame");
    }
    out[r] = dict[codes[r]];
  }
  return Status::kSuccess;
}

template <typename T, typename ReadDictEntries>
Status DecodeDictionaryColumn(std::string_view* src, uint32_t row_count,
                              const uint8_t* nulls_ptr, T null_val,
                              std::vector<T>* out,
                              ReadDictEntries read_entries) {
  out->resize(row_count);
  return DecodeDictionaryInto<T>(
      src, row_count,
      [nulls_ptr](uint32_t r) {
        return nulls_ptr != nullptr && nulls_ptr[r] != 0;
      },
      null_val, out->data(), read_entries);
}

template <typename T, typename ReadVal>
Status DecodeRleInto(std::string_view* src, uint32_t row_count,
                     uint32_t run_count, T* out, ReadVal read_val) {
  if (run_count == 0 || run_count > row_count) {
    return Corrupt("invalid RLE run count in DataChunk frame");
  }
  uint64_t pos = 0;
  for (uint32_t i = 0; i < run_count; ++i) {
    uint32_t run_len = 0;
    RETURN_IF_FAIL(ReadPod(src, &run_len));
    T val{};
    RETURN_IF_FAIL(read_val(&val));
    if (run_len == 0 || pos + run_len > row_count) {
      return Corrupt("invalid RLE run length in DataChunk frame");
    }
    std::fill_n(out + pos, run_len, val);
    pos += run_len;
  }
  if (pos != row_count) {
    return Corrupt("RLE row count mismatch in DataChunk frame");
  }
  return Status::kSuccess;
}

template <typename T>
Status ReadRawPodInto(std::string_view* src, uint32_t count, T* out,
                      const char* err_msg) {
  const size_t bytes = static_cast<size_t>(count) * sizeof(T);
  if (src->size() < bytes) {
    return Corrupt(err_msg);
  }
  if (bytes > 0) {
    src->copy(reinterpret_cast<char*>(out), bytes);
  }
  src->remove_prefix(bytes);
  return Status::kSuccess;
}

template <typename T>
Status ReadRawPodArray(std::string_view* src, uint32_t count,
                       std::vector<T>* out, const char* err_msg) {
  const size_t bytes = static_cast<size_t>(count) * sizeof(T);
  if (src->size() < bytes) {
    return Corrupt(err_msg);
  }
  out->resize(count);
  return ReadRawPodInto(src, count, out->data(), err_msg);
}

template <typename T, typename ReadVal>
Status DecodeRleColumnCheckedInto(std::string_view* src, uint32_t row_count,
                                  uint32_t run_count, size_t min_bytes, T* out,
                                  ReadVal read_val, const char* trunc_msg) {
  if (run_count == 0 || run_count > row_count) {
    return Corrupt("invalid RLE run count in DataChunk frame");
  }
  if (src->size() < min_bytes) {
    return Corrupt(trunc_msg);
  }
  return DecodeRleInto<T>(src, row_count, run_count, out, read_val);
}

template <typename T, typename ReadVal>
Status DecodeRleColumnChecked(std::string_view* src, uint32_t row_count,
                              uint32_t run_count, size_t min_bytes,
                              std::vector<T>* out, ReadVal read_val,
                              const char* trunc_msg) {
  if (run_count == 0 || run_count > row_count) {
    return Corrupt("invalid RLE run count in DataChunk frame");
  }
  if (src->size() < min_bytes) {
    return Corrupt(trunc_msg);
  }
  out->resize(row_count);
  return DecodeRleInto<T>(src, row_count, run_count, out->data(), read_val);
}

template <typename IsNullFn>
Status DecodeForBitPackedIntsInto(std::string_view* src, uint32_t row_count,
                                  ValueType vt, IsNullFn is_null,
                                  int64_t* out) {
  int64_t base_val = 0;
  uint8_t bw = 0;
  RETURN_IF_FAIL(ReadPod(src, &base_val));
  RETURN_IF_FAIL(ReadPod(src, &bw));
  if (bw < 1 || bw > 48) {
    return Corrupt("invalid FOR bit width in DataChunk frame");
  }
  const size_t packed_words = (static_cast<size_t>(row_count) * bw + 63U) / 64U;
  const size_t packed_bytes = packed_words * sizeof(uint64_t);
  if (src->size() < packed_bytes) {
    return Corrupt("truncated FOR bit-packed column in DataChunk frame");
  }
  const char* packed = src->data();
  src->remove_prefix(packed_bytes);
  const uint64_t mask = (uint64_t{1} << bw) - 1ULL;
  const auto base_u = static_cast<uint64_t>(base_val);
  uint64_t cur_word = 0;
  size_t word_idx = 0;
  if (packed_words > 0) {
    std::memcpy(&cur_word, packed, sizeof(uint64_t));
  }
  unsigned bit_pos = 0;
  for (uint32_t r = 0; r < row_count; ++r) {
    uint64_t delta = (cur_word >> bit_pos) & mask;
    bit_pos += bw;
    if (bit_pos >= 64U) {
      ++word_idx;
      bit_pos -= 64U;
      if (word_idx < packed_words) {
        std::memcpy(&cur_word, packed + (word_idx * sizeof(uint64_t)),
                    sizeof(uint64_t));
        if (bit_pos > 0) {
          delta |= (cur_word & ((uint64_t{1} << bit_pos) - 1ULL))
                   << (bw - bit_pos);
        }
      }
    }
    const auto val = static_cast<int64_t>(base_u + delta);
    if ((vt == ValueType::kDate || vt == ValueType::kTime) && !is_null(r)) {
      RETURN_IF_FAIL(ValidateIntLikeRange(vt, val));
    }
    out[r] = val;
  }
  return Status::kSuccess;
}

Status DecodeForBitPackedInts(std::string_view* src, uint32_t row_count,
                              ValueType vt, const uint8_t* nulls_ptr,
                              std::vector<int64_t>* out) {
  out->resize(row_count);
  return DecodeForBitPackedIntsInto(
      src, row_count, vt,
      [nulls_ptr](uint32_t r) {
        return nulls_ptr != nullptr && nulls_ptr[r] != 0;
      },
      out->data());
}

Status DecodeDataChunkPayloadImpl(std::string_view* src, DataChunk* chunk_out,
                                  const ChunkDecodeOptions& options) {
  uint32_t row_count = 0;
  uint32_t col_count = 0;
  uint8_t has_positions = 0;
  RETURN_IF_FAIL(ReadPod(src, &row_count));
  RETURN_IF_FAIL(ReadPod(src, &col_count));
  RETURN_IF_FAIL(ReadPod(src, &has_positions));

  constexpr size_t kColumnHeaderBytes = 2;
  if (col_count > src->size() / kColumnHeaderBytes) {
    return Corrupt("col_count exceeds DataChunk frame payload");
  }
  if (row_count > kMaxFrameRows) {
    return Corrupt("row_count exceeds DataChunk frame limit");
  }
  if (has_positions > 1) {
    return Corrupt("invalid RowPositions flag in DataChunk frame");
  }

  // Compressed sizes do not bound the number of materialized cells. Use
  // division before multiplication so malformed dimensions cannot wrap.
  const bool bounded = options.max_decoded_bytes || options.charge;
  size_t remaining = options.max_decoded_bytes
                         ? options.max_decoded_bytes
                         : std::numeric_limits<size_t>::max();
  auto consume = [&](size_t n) {
    if (n > remaining || (options.charge && !options.charge->TryAdd(n)))
      return false;
    remaining -= n;
    return true;
  };
  if (bounded) {
    const size_t positions_bytes = row_count * sizeof(RowPosition);
    const size_t column_bytes =
        sizeof(ColumnVector) + sizeof(ZoneMap) + row_count * sizeof(Value);
    if (positions_bytes > remaining ||
        col_count > (remaining - positions_bytes) / column_bytes)
      return Status::kMemoryLimitExceeded;
    if (!consume(positions_bytes + col_count * column_bytes))
      return Status::kMemoryLimitExceeded;
  }

  std::vector<RowPosition> positions;
  if (has_positions != 0 && row_count > 0) {
    const size_t pos_bytes =
        static_cast<size_t>(row_count) * RowPosition::Size();
    const size_t header_bytes =
        static_cast<size_t>(col_count) * kColumnHeaderBytes;
    if (src->size() - header_bytes < pos_bytes) {
      return Corrupt("truncated RowPositions in DataChunk frame");
    }
    positions.resize(row_count);
    for (uint32_t r = 0; r < row_count; ++r) {
      positions[r].Deserialize(src->data() +
                               (static_cast<size_t>(r) * RowPosition::Size()));
    }
    src->remove_prefix(pos_bytes);
  }

  chunk_out->Reset();
  chunk_out->Initialize(std::vector<ValueType>(col_count, ValueType::kNull), 0);

  std::vector<uint8_t> nulls_scratch;
  std::vector<int64_t> ints_scratch;
  std::vector<double> doubles_scratch;
  std::vector<Decimal128Bits> dec128_scratch;
  std::vector<TimestampValue> ts_scratch;
  std::vector<std::string_view> sv_scratch;

  for (uint32_t c = 0; c < col_count; ++c) {
    uint8_t raw_type = 0, flags = 0;
    RETURN_IF_FAIL(ReadPod(src, &raw_type));
    RETURN_IF_FAIL(ReadPod(src, &flags));
    if (raw_type > static_cast<uint8_t>(kMaxValueType)) {
      return Corrupt("invalid ValueType in DataChunk frame");
    }
    const auto vt = static_cast<ValueType>(raw_type);
    const bool is_unsigned = (flags & kFlagUnsigned) != 0;
    const bool is_hetero = (flags & kFlagHeterogeneous) != 0;
    const bool use_fallback = (flags & kFlagFallbackValues) != 0;
    const bool has_nulls = (flags & kFlagHasNulls) != 0;
    const ColumnEncoding col_encoding = DecodeColumnEncodingFlags(flags);

    if (col_encoding != ColumnEncoding::kFlat &&
        (use_fallback || row_count == 0 ||
         (vt != ValueType::kInt64 && vt != ValueType::kDate &&
          vt != ValueType::kTime && vt != ValueType::kVarChar &&
          vt != ValueType::kBytes))) {
      return Corrupt("invalid compact column encoding in DataChunk frame");
    }

    ColumnVector& col = chunk_out->ColumnAt(c);
    ZoneMap* zm =
        options.populate_zone_maps ? chunk_out->MutableZoneMapAt(c) : nullptr;
    const auto collation =
        static_cast<Collation>((flags >> kCollationShift) & kCollationMask);
    if (collation > Collation::kCaseInsensitive) {
      return Corrupt("invalid collation in DataChunk frame");
    }
    if (!is_hetero &&
        (vt == ValueType::kTimestamp || vt == ValueType::kDatetime ||
         vt == ValueType::kTime || vt == ValueType::kInterval) &&
        (is_unsigned || collation != Collation::kNone)) {
      return Corrupt("invalid flags on temporal column in DataChunk frame");
    }
    if (!use_fallback && !is_hetero && vt == ValueType::kVarChar &&
        collation != Collation::kNone) {
      return Corrupt("direct-encoded collated VARCHAR in DataChunk frame");
    }
    if (is_hetero) {
      col.SetAllowHeterogeneous(true);
    } else if (!col.RebindEmptyType(vt, is_unsigned, collation)) {
      return Corrupt("non-empty column in DataChunk frame");
    }

    if (row_count == 0) {
      continue;
    }
    if (use_fallback) {
      if (static_cast<size_t>(row_count) > src->size()) {
        return Corrupt("truncated fallback values in DataChunk frame");
      }
      for (uint32_t r = 0; r < row_count; ++r) {
        ASSIGN_OR_RETURN(
            Value, v,
            DecodeSpillValue(
                src, Value::kMaxArrayNestingDepth,
                {.max_memory_bytes = bounded ? remaining + sizeof(Value) : 0}));
        if (bounded) {
          const auto extra = EstimateValueMemoryBytes(v) - sizeof(Value);
          if (!consume(extra)) return Status::kMemoryLimitExceeded;
        }
        if (!is_hetero && !v.IsNull() &&
            (v.type != vt ||
             (vt == ValueType::kInt64 && v.IsUnsigned() != is_unsigned))) {
          return Corrupt("fallback value type mismatch in DataChunk frame");
        }
        col.Append(v);
        if (zm) zm->Add(v);
      }
      continue;
    }

    const uint8_t* nulls_ptr = nullptr;
    if (has_nulls) {
      const uint8_t* bm_bytes = nullptr;
      RETURN_IF_FAIL(ReadNullBitmapBytes(src, row_count, &bm_bytes));
      nulls_scratch.resize(row_count);
      for (uint32_t r = 0; r < row_count; ++r) {
        nulls_scratch[r] = IsNullBit(bm_bytes, r) ? uint8_t{1} : uint8_t{0};
      }
      nulls_ptr = nulls_scratch.data();
    }

    switch (vt) {
      case ValueType::kNull:
        col.AppendNullBatch(row_count, zm);
        break;
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime: {
        const bool check_range =
            vt == ValueType::kDate || vt == ValueType::kTime;
        if (col_encoding == ColumnEncoding::kConstant) {
          int64_t val = 0;
          RETURN_IF_FAIL(ReadPod(src, &val));
          if (check_range) {
            RETURN_IF_FAIL(ValidateIntLikeRange(vt, val));
          }
          ints_scratch.assign(row_count, val);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          RETURN_IF_FAIL(DecodeDictionaryColumn<int64_t>(
              src, row_count, nulls_ptr, 0, &ints_scratch,
              [&](uint16_t dict_size,
                  std::array<int64_t, kMaxDictEntries>* dict) -> Status {
                const size_t dict_bytes =
                    static_cast<size_t>(dict_size) * sizeof(int64_t);
                if (src->size() < dict_bytes + row_count) {
                  return Corrupt(
                      "truncated dictionary integer column in DataChunk frame");
                }
                std::memcpy(dict->data(), src->data(), dict_bytes);
                src->remove_prefix(dict_bytes);
                if (check_range) {
                  for (uint16_t i = 0; i < dict_size; ++i) {
                    RETURN_IF_FAIL(ValidateIntLikeRange(vt, (*dict)[i]));
                  }
                }
                return Status::kSuccess;
              }));
        } else if (col_encoding == ColumnEncoding::kRle) {
          uint32_t run_count = 0;
          RETURN_IF_FAIL(ReadPod(src, &run_count));
          if (run_count == kForBitPackSentinel) {
            RETURN_IF_FAIL(DecodeForBitPackedInts(src, row_count, vt, nulls_ptr,
                                                  &ints_scratch));
          } else {
            RETURN_IF_FAIL(DecodeRleColumnChecked<int64_t>(
                src, row_count, run_count,
                static_cast<size_t>(run_count) *
                    (sizeof(uint32_t) + sizeof(int64_t)),
                &ints_scratch,
                [&](int64_t* val) -> Status {
                  RETURN_IF_FAIL(ReadPod(src, val));
                  return check_range ? ValidateIntLikeRange(vt, *val)
                                     : Status::kSuccess;
                },
                "truncated RLE integer column in DataChunk frame"));
          }
        } else {
          RETURN_IF_FAIL(
              ReadRawPodArray(src, row_count, &ints_scratch,
                              "truncated integer column in DataChunk frame"));
          if (check_range) {
            for (uint32_t r = 0; r < row_count; ++r) {
              if (nulls_ptr == nullptr || nulls_ptr[r] == 0) {
                RETURN_IF_FAIL(ValidateIntLikeRange(vt, ints_scratch[r]));
              }
            }
          }
        }
        col.AppendIntBatch(vt, is_unsigned, ints_scratch.data(), nulls_ptr,
                           row_count, zm);
        break;
      }
      case ValueType::kDouble: {
        RETURN_IF_FAIL(
            ReadRawPodArray(src, row_count, &doubles_scratch,
                            "truncated double column in DataChunk frame"));
        col.AppendDoubleBatch(doubles_scratch.data(), nulls_ptr, row_count, zm);
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        if (col_encoding == ColumnEncoding::kConstant) {
          std::string_view sv;
          RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &sv));
          sv_scratch.assign(row_count, sv);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          RETURN_IF_FAIL(DecodeDictionaryColumn<std::string_view>(
              src, row_count, nulls_ptr, std::string_view{}, &sv_scratch,
              [&](uint16_t dict_size,
                  std::array<std::string_view, kMaxDictEntries>* dict)
                  -> Status {
                if (src->size() <
                    (static_cast<size_t>(dict_size) * sizeof(uint32_t)) +
                        row_count) {
                  return Corrupt(
                      "truncated dictionary varchar column in DataChunk frame");
                }
                for (uint16_t i = 0; i < dict_size; ++i) {
                  RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &(*dict)[i]));
                }
                return Status::kSuccess;
              }));
        } else if (col_encoding == ColumnEncoding::kRle) {
          uint32_t run_count = 0;
          RETURN_IF_FAIL(ReadPod(src, &run_count));
          RETURN_IF_FAIL(DecodeRleColumnChecked<std::string_view>(
              src, row_count, run_count,
              static_cast<size_t>(run_count) * (sizeof(uint32_t) * 2),
              &sv_scratch,
              [&](std::string_view* sv) {
                return ReadLengthPrefixedSv(src, sv);
              },
              "truncated RLE varchar column in DataChunk frame"));
        } else {
          if (static_cast<size_t>(row_count) * 4 > src->size()) {
            return Corrupt("truncated varchar column in DataChunk frame");
          }
          sv_scratch.resize(row_count);
          for (uint32_t r = 0; r < row_count; ++r) {
            RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &sv_scratch[r]));
          }
        }
        if (bounded) {
          size_t expanded = 0;
          for (const auto sv : sv_scratch) {
            if (sv.size() > remaining - expanded)
              return Status::kMemoryLimitExceeded;
            expanded += sv.size();
          }
          if (!consume(expanded)) return Status::kMemoryLimitExceeded;
        }
        if (vt == ValueType::kBytes) {
          for (uint32_t r = 0; r < row_count; ++r) {
            const Value v = (nulls_ptr != nullptr && nulls_ptr[r] != 0)
                                ? Value()
                                : Value::Bytes(sv_scratch[r]);
            col.Append(v);
            if (zm) zm->Add(v);
          }
        } else {
          col.AppendStringViewBatch(sv_scratch.data(), nulls_ptr, row_count,
                                    zm);
        }
        break;
      }
      case ValueType::kNumeric: {
        uint8_t raw_layout = 0;
        uint8_t scale = 0;
        RETURN_IF_FAIL(ReadPod(src, &raw_layout));
        RETURN_IF_FAIL(ReadPod(src, &scale));
        if (scale > Numeric128::kMaxNumericScale) {
          return Corrupt("invalid decimal scale in DataChunk frame");
        }
        if (raw_layout == static_cast<uint8_t>(DecimalLayout::kDec64)) {
          RETURN_IF_FAIL(
              ReadRawPodArray(src, row_count, &ints_scratch,
                              "truncated Decimal64 column in DataChunk frame"));
          for (uint32_t r = 0; r < row_count; ++r) {
            if ((nulls_ptr == nullptr || nulls_ptr[r] == 0) &&
                !IsValidDecimal64Unscaled(ints_scratch[r])) {
              return Corrupt("out-of-range Decimal64 in DataChunk frame");
            }
          }
          col.AppendDecimal64Batch(scale, ints_scratch.data(), nulls_ptr,
                                   row_count, zm);
        } else if (raw_layout == static_cast<uint8_t>(DecimalLayout::kDec128)) {
          RETURN_IF_FAIL(ReadRawPodArray(
              src, row_count, &dec128_scratch,
              "truncated Decimal128 column in DataChunk frame"));
          for (uint32_t r = 0; r < row_count; ++r) {
            if ((nulls_ptr == nullptr || nulls_ptr[r] == 0) &&
                !IsValidDecimal128Bits(dec128_scratch[r])) {
              return Corrupt("out-of-range Decimal128 in DataChunk frame");
            }
          }
          col.AppendDecimal128Batch(scale, dec128_scratch.data(), nulls_ptr,
                                    row_count, zm);
        } else {
          return Corrupt("invalid decimal layout in DataChunk frame");
        }
        break;
      }
      case ValueType::kTimestamp:
      case ValueType::kDatetime: {
        const size_t bytes =
            static_cast<size_t>(row_count) * kTimestampSerializedSize;
        if (src->size() < bytes) {
          return Corrupt("truncated temporal column in DataChunk frame");
        }
        ts_scratch.resize(row_count);
        const char* in = src->data();
        for (uint32_t r = 0; r < row_count; ++r) {
          if (nulls_ptr != nullptr && nulls_ptr[r] != 0) {
            ts_scratch[r] = TimestampValue{};
          } else {
            int64_t seconds = 0;
            int32_t nanos = 0;
            std::memcpy(&seconds, in, sizeof(seconds));
            std::memcpy(&nanos, in + sizeof(seconds), sizeof(nanos));
            const TimestampValue ts{
                .seconds = seconds, .nanos = nanos, .reserved = 0};
            if (!ts.IsValid()) {
              return Corrupt(vt == ValueType::kTimestamp
                                 ? "out-of-range TIMESTAMP in DataChunk frame"
                                 : "out-of-range DATETIME in DataChunk frame");
            }
            ts_scratch[r] = ts;
          }
          in += kTimestampSerializedSize;
        }
        src->remove_prefix(bytes);
        col.AppendTimestampBatch(vt, ts_scratch.data(), nulls_ptr, row_count,
                                 zm);
        break;
      }
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        return Corrupt("unexpected non-fallback nested column");
    }
  }

  chunk_out->CommitBatchAppend(row_count);
  if (has_positions != 0U) {
    for (uint32_t r = 0; r < row_count; ++r) {
      chunk_out->SetPositionAt(r, positions[r]);
    }
  }
  return Status::kSuccess;
}

size_t EstimateEncodedRowBytes(const DataChunk& chunk, size_t r) {
  r = chunk.MapRowIndex(r);
  size_t bytes = RowPosition::Size();
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    if (IsNestedOrHetero(col)) {
      bytes += EstimateValueMemoryBytes(col.ValueAt(r)) + 16;
      continue;
    }
    bytes += 1;
    switch (col.Type()) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
      case ValueType::kDouble:
        bytes += 8;
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        bytes += kTimestampSerializedSize;
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        bytes += 4 + (col.IsNull(r) ? 0 : col.StringViewAt(r).size());
        break;
      case ValueType::kNumeric:
        bytes += col.GetDecimalLayout() == DecimalLayout::kDec64
                     ? sizeof(int64_t)
                     : sizeof(Decimal128Bits);
        break;
      case ValueType::kNull:
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        break;
    }
  }
  return bytes;
}

Status WriteRowRange(SpillSegmentWriter* writer, const DataChunk& chunk,
                     size_t init_begin, size_t init_end, size_t max_frame_bytes,
                     std::string* buf) {
  struct PendingRange {
    size_t begin;
    size_t end;
  };
  std::vector<PendingRange> stack{{.begin = init_begin, .end = init_end}};
  while (!stack.empty()) {
    const PendingRange range = stack.back();
    stack.pop_back();
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    buf->clear();
    buf->resize(sizeof(uint32_t));
    const DataChunk* payload = &chunk;
    DataChunk sub;
    if (chunk.HasSelection() || range.begin != 0 || range.end != chunk.Size()) {
      sub.AppendSlice(chunk, range.begin, range.end - range.begin);
      payload = &sub;
    }
    RETURN_IF_FAIL(EncodeDataChunk(*payload, buf));
    const size_t payload_bytes = buf->size() - sizeof(uint32_t);
    if (max_frame_bytes != 0 && payload_bytes > max_frame_bytes &&
        range.end - range.begin > 1) {
      const size_t mid = range.begin + ((range.end - range.begin) / 2);
      stack.push_back(PendingRange{.begin = mid, .end = range.end});
      stack.push_back(PendingRange{.begin = range.begin, .end = mid});
      continue;
    }
    if (payload_bytes > std::numeric_limits<uint32_t>::max()) {
      return TooBig("DataChunk spill frame exceeds uint32_t");
    }
    const auto frame_len = static_cast<uint32_t>(payload_bytes);
    std::memcpy(buf->data(), &frame_len, sizeof(uint32_t));
    RETURN_IF_FAIL(writer->Write(buf->data(), buf->size()));
  }
  return Status::kSuccess;
}

Status WriteDataChunkImpl(SpillSegmentWriter* writer, const DataChunk& chunk,
                          std::string* scratch_buffer, size_t max_frame_bytes) {
  if (writer == nullptr) {
    return InvalidArg("null writer in WriteDataChunk");
  }
  // Split by logical row size before gathering. The scratch chunk in
  // WriteRowRange holds at most one frame, even for repeated selections.
  if (chunk.HasSelection()) {
    for (size_t c = 0; c < chunk.ColumnCount(); ++c)
      if (chunk.ColumnAt(c).Size() != chunk.PhysicalSize())
        return InvalidArg("inconsistent column width in selected spill input");
  } else {
    RETURN_IF_FAIL(ValidateChunkColumns(chunk));
  }
  std::string local;
  std::string* buf = (scratch_buffer != nullptr) ? scratch_buffer : &local;
  if (chunk.Size() <= kMaxFrameRows &&
      (max_frame_bytes == 0 || chunk.Size() <= 1)) {
    return WriteRowRange(writer, chunk, 0, chunk.Size(), max_frame_bytes, buf);
  }
  for (size_t begin = 0; begin < chunk.Size();) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const size_t row_limit =
        begin + std::min<size_t>(kMaxFrameRows, chunk.Size() - begin);
    size_t end = row_limit;
    if (max_frame_bytes != 0) {
      end = begin;
      size_t acc = 0;
      const size_t row_budget =
          max_frame_bytes - std::min(max_frame_bytes, size_t{64});
      while (end < row_limit) {
        const size_t row_bytes = EstimateEncodedRowBytes(chunk, end);
        if (end > begin && row_bytes > row_budget - std::min(acc, row_budget)) {
          break;
        }
        acc += row_bytes;
        ++end;
      }
    }
    RETURN_IF_FAIL(
        WriteRowRange(writer, chunk, begin, end, max_frame_bytes, buf));
    begin = end;
  }
  return Status::kSuccess;
}

}  // namespace

size_t EstimateChunkMemoryBytes(const DataChunk& chunk) noexcept {
  size_t total = sizeof(DataChunk) +
                 chunk.PhysicalSize() * sizeof(RowPosition) +
                 chunk.Selection().size_bytes();
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    // A budget probe must not expand a constant or decode a dictionary.
    total += sizeof(ColumnVector);
    if (col.IsConstant()) {
      if (!col.NestedData().empty())
        total += EstimateValueMemoryBytes(col.NestedData().front());
      else if (col.GetDecimalLayout() == DecimalLayout::kDec128)
        total += sizeof(Decimal128Bits);
      else if (col.Type() == ValueType::kTimestamp ||
               col.Type() == ValueType::kDatetime)
        total += sizeof(TimestampValue);
      else if (col.Type() == ValueType::kVarChar ||
               col.Type() == ValueType::kBytes)
        total += sizeof(StringSlice) + col.StringViewAt(0).size();
      else
        total += sizeof(int64_t);
      continue;
    }
    total += col.NullBitmap().size() * sizeof(uint64_t);
    if (col.HasDictCodes()) {
      total += col.Size() + col.DictEntries().size() * sizeof(std::string);
      for (const auto& entry : col.DictEntries()) total += entry.size();
      continue;
    }
    if (IsNestedOrHetero(col)) {
      const auto& nested = col.NestedData();
      if (!col.IsHeterogeneous() && col.Type() == ValueType::kNumeric &&
          nested.empty()) {
        continue;
      }
      const size_t n = std::min(col.Size(), nested.size());
      for (size_t r = 0; r < n; ++r) {
        total +=
            col.IsNull(r) ? sizeof(Value) : EstimateValueMemoryBytes(nested[r]);
      }
      if (col.Size() > n) {
        total += (col.Size() - n) * sizeof(Value);
      }
      continue;
    }
    switch (col.Type()) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
        total += col.IntegerData().size() * sizeof(int64_t);
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        total += col.TimestampData().size() * sizeof(TimestampValue);
        break;
      case ValueType::kDouble:
        total += col.DoubleData().size() * sizeof(double);
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        total += col.Size() * sizeof(std::string);
        for (size_t r = 0; r < col.Size(); ++r)
          total += col.StringViewAt(r).size();
        break;
      case ValueType::kNumeric:
        total += col.GetDecimalLayout() == DecimalLayout::kDec64
                     ? col.IntegerData().size() * sizeof(int64_t)
                     : col.Decimal128Data().size() * sizeof(Decimal128Bits);
        break;
      case ValueType::kNull:
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        break;
    }
  }
  return total;
}

Status EncodeDataChunk(const DataChunk& chunk, std::string* dst) {
  if (dst == nullptr) {
    return InvalidArg("null dst in EncodeDataChunk");
  }
  if (chunk.Size() > kMaxFrameRows ||
      chunk.ColumnCount() > std::numeric_limits<uint32_t>::max()) {
    return TooBig("DataChunk dimensions exceed frame limit");
  }
  RETURN_IF_FAIL(ValidateChunkColumns(chunk));
  const size_t original_size = dst->size();
  const Status encoded = RunAllocSafe(
      [&]() -> Status {
        size_t columnar_saved = 0;
        RETURN_IF_FAIL(EncodeDataChunkPayloadImpl(chunk, dst, &columnar_saved));
        MaybeCompressTailWithZstd(dst, original_size, columnar_saved);
        return Status::kSuccess;
      },
      "EncodeDataChunk out of memory", StatusCode::kTooBigData);
  if (!encoded.ok()) {
    dst->resize(original_size);
  }
  return encoded;
}

Status DecodeDataChunk(std::string_view* src, DataChunk* chunk_out,
                       ChunkDecodeOptions options) {
  if (src == nullptr || chunk_out == nullptr) {
    return InvalidArg("null argument in DecodeDataChunk");
  }
  QueryMemoryCharge* const charge = options.charge;
  const auto initial = charge != nullptr ? charge->Bytes() : 0;
  std::string_view remaining = *src;
  Status decoded = RunAllocSafe(
      [&]() -> Status {
        size_t temp_charged = 0;
        ScopeExit release_temp([&]() {
          if (charge != nullptr && temp_charged > 0) {
            charge->Release(temp_charged);
            temp_charged = 0;
          }
        });
        ZstdScratchBuffer decompressed;
        std::string_view inner;
        bool was_zstd = false;
        RETURN_IF_FAIL(MaybeDecompressZstdFrame(&remaining, &decompressed,
                                                &inner, options, &was_zstd,
                                                &temp_charged));
        RETURN_IF_FAIL(DecodeDataChunkPayloadImpl(&inner, chunk_out, options));
        if (was_zstd) {
          if (!inner.empty()) {
            return Corrupt("trailing unconsumed bytes in Zstd DataChunk frame");
          }
        } else {
          remaining = inner;
        }
        return Status::kSuccess;
      },
      "DecodeDataChunk out of memory", StatusCode::kTooBigData);
  if (!decoded.ok()) {
    *chunk_out = DataChunk{};
    if (charge != nullptr && charge->Bytes() > initial) {
      charge->Release(charge->Bytes() - initial);
    }
    return decoded;
  }
  *src = remaining;
  return Status::kSuccess;
}

Status WriteDataChunk(SpillSegmentWriter* writer, const DataChunk& chunk,
                      std::string* scratch_buffer, size_t max_frame_bytes) {
  return RunAllocSafe(
      [&]() {
        return WriteDataChunkImpl(writer, chunk, scratch_buffer,
                                  max_frame_bytes);
      },
      "WriteDataChunk out of memory", StatusCode::kTooBigData);
}

StatusOr<bool> ReadDataChunk(SpillSegmentReader* reader, DataChunk* chunk_out,
                             std::string* scratch_buffer,
                             ChunkDecodeOptions options) {
  if (reader == nullptr || chunk_out == nullptr) {
    return InvalidArg("null argument in ReadDataChunk");
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  RETURN_IF_FAIL(reader->Open());
  if (reader->Eof()) {
    return false;
  }
  uint32_t frame_bytes = 0;
  RETURN_IF_FAIL(reader->ReadPod(&frame_bytes));
  if (frame_bytes == 0) {
    return Corrupt("invalid zero-length DataChunk spill frame");
  }
  if (frame_bytes > reader->Remaining()) {
    return Corrupt("truncated DataChunk spill frame");
  }
  std::string local;
  std::string* buf = (scratch_buffer != nullptr) ? scratch_buffer : &local;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        buf->resize(frame_bytes);
        return Status::kSuccess;
      },
      "ReadDataChunk out of memory", StatusCode::kTooBigData));
  RETURN_IF_FAIL(reader->ReadExact(buf->data(), frame_bytes));
  std::string_view sv(*buf);
  RETURN_IF_FAIL(DecodeDataChunk(&sv, chunk_out, options));
  if (!sv.empty()) {
    *chunk_out = DataChunk{};
    return Corrupt("trailing unconsumed bytes in DataChunk spill frame");
  }
  return true;
}

namespace {

[[nodiscard]] size_t EstimateTileColumnExtraBytes(
    const TileColumnView& col) noexcept {
  const bool is_slice = col.phys_type.kind == PhysTypeKind::kSlice16;
  const bool is_boxed = col.phys_type.kind == PhysTypeKind::kBoxedValue;
  if (!is_slice && !is_boxed) {
    return 0;
  }
  auto add_elem = [&](size_t acc, const void* base, size_t idx) -> size_t {
    if (is_slice) {
      const StringSlice& sl = static_cast<const StringSlice*>(base)[idx];
      return sl.IsInlined() ? acc : SatAdd(acc, sl.length);
    }
    const size_t est =
        EstimateValueMemoryBytes(static_cast<const Value*>(base)[idx]);
    return est > sizeof(Value) ? SatAdd(acc, est - sizeof(Value)) : acc;
  };

  size_t extra = 0;
  switch (col.encoding) {
    case TileEncoding::kFlat:
      if (col.data == nullptr) return 0;
      for (uint32_t r = 0; r < col.phys_rows; ++r) {
        if (!col.IsNullPhysical(r)) {
          extra = add_elem(extra, col.data, r);
        }
      }
      return extra;
    case TileEncoding::kConst:
      if (col.const_is_null || col.data == nullptr || col.phys_rows == 0) {
        return 0;
      }
      return add_elem(0, col.data, 0);
    case TileEncoding::kDict:
      if (col.meta.dict.values == nullptr) return 0;
      for (uint32_t i = 0; i < col.meta.dict.dict_size; ++i) {
        extra = add_elem(extra, col.meta.dict.values, i);
      }
      return extra;
    case TileEncoding::kRle:
      if (col.data == nullptr) return 0;
      for (uint32_t i = 0; i < col.meta.rle.run_count; ++i) {
        if (!tile_detail::TestNullBit(col.meta.rle.run_null_bm, i)) {
          extra = add_elem(extra, col.data, i);
        }
      }
      return extra;
    case TileEncoding::kForBp:
    case TileEncoding::kRowRef:
      return 0;
  }
  return 0;
}

[[nodiscard]] constexpr bool CanDirectEncodeTileColumn(
    const TileColumnView& col) noexcept {
  if (col.is_heterogeneous || col.has_mixed_collation || col.is_json) {
    return false;
  }
  const ValueType vt = col.logical_type;
  // DictBuilder and PopulateStringZoneMap compare raw bytes; keep collated
  // VARCHAR columns (e.g. und:ci) on the Value-fallback path so per-value
  // collation tags and ordering semantics are preserved losslessly.
  if (vt == ValueType::kVarChar && col.collation != Collation::kNone) {
    return false;
  }
  using enum PhysTypeKind;
  const PhysTypeKind pk = col.phys_type.kind;
  switch (vt) {
    case ValueType::kNull:
      return pk == kNull;
    case ValueType::kInt64:
      return pk == kNull || pk == kI1 || pk == kI8 || pk == kI16 ||
             pk == kI32 || pk == kI64;
    case ValueType::kDate:
    case ValueType::kTime:
      return pk == kNull || pk == kI8 || pk == kI16 || pk == kI32 || pk == kI64;
    case ValueType::kDouble:
      return pk == kNull || pk == kF64;
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      return pk == kNull || pk == kTs128;
    case ValueType::kNumeric:
      return (pk == kDec64 || pk == kDec128) &&
             col.phys_type.scale <= Numeric128::kMaxNumericScale;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return pk == kNull || pk == kSlice16;
    default:
      return false;
  }
}

void AppendAllNullBitmap(uint32_t row_count, std::string* dst) {
  const size_t nbytes = NullBitmapBytes(row_count);
  if (nbytes == 0) return;
  const size_t off = dst->size();
  dst->resize(off + nbytes, static_cast<char>(0xFFU));
  (*dst)[off + nbytes - 1] = static_cast<char>(TailByteMask(row_count));
}

void AppendZeroBytes(size_t bytes, std::string* dst) {
  if (bytes > 0) {
    dst->resize(dst->size() + bytes, '\0');
  }
}

Status EncodeTilePayloadImpl(const TileView& tile, std::string* dst,
                             size_t* columnar_saved_out) {
  size_t columnar_saved = 0;
  const uint32_t row_count = tile.Size();
  const auto col_count = static_cast<uint32_t>(tile.ColumnCount());
  const uint32_t* sel = tile.SelectionData();
  bool has_null_row = false;
  if (sel != nullptr) {
    for (uint32_t r = 0; r < row_count; ++r) {
      if (sel[r] == kNullRowIndex) {
        has_null_row = true;
        break;
      }
    }
  }

  AppendPod(row_count, dst);
  AppendPod(col_count, dst);

  bool has_positions = false;
  if (tile.HasPositions() && row_count > 0) {
    const RowPosition* pos = tile.Positions();
    for (uint32_t r = 0; r < row_count; ++r) {
      const uint32_t pr = sel != nullptr ? sel[r] : r;
      if (pr != kNullRowIndex && pos[pr].IsValid()) {
        has_positions = true;
        break;
      }
    }
  }
  AppendPod(static_cast<uint8_t>(has_positions ? 1 : 0), dst);
  if (has_positions && row_count > 0) {
    const RowPosition* pos = tile.Positions();
    const size_t pos_off = dst->size();
    dst->resize(pos_off +
                (static_cast<size_t>(row_count) * RowPosition::Size()));
    for (uint32_t r = 0; r < row_count; ++r) {
      const uint32_t pr = sel != nullptr ? sel[r] : r;
      const RowPosition rp = pr == kNullRowIndex ? RowPosition{} : pos[pr];
      const std::string ser = rp.Serialize();
      std::memcpy(dst->data() + pos_off +
                      (static_cast<size_t>(r) * RowPosition::Size()),
                  ser.data(), RowPosition::Size());
    }
  }

  const bool allow_for_bp = !platform::EnvTruthy("TINYLAMB_DISABLE_OOC_FOR_BP");
  std::vector<uint8_t> null_bm_scratch;

  for (uint32_t c = 0; c < col_count; ++c) {
    const TileColumnView& col = tile.Col(c);
    const ValueType vt = col.logical_type;
    const Collation coll =
        vt == ValueType::kVarChar ? col.collation : Collation::kNone;
    const bool is_unsigned =
        vt == ValueType::kInt64 && col.phys_type.is_unsigned;
    const bool use_fallback = !CanDirectEncodeTileColumn(col);

    const bool all_null =
        row_count > 0 &&
        (vt == ValueType::kNull || col.phys_type.kind == PhysTypeKind::kNull ||
         (col.encoding == TileEncoding::kConst && col.const_is_null) ||
         (sel == nullptr && col.null_count == row_count));
    bool any_null = false;
    bool using_null_scratch = false;
    if (!use_fallback && row_count > 0) {
      if (all_null) {
        any_null = true;
      } else if (sel == nullptr) {
        any_null = col.HasNulls();
      } else if (col.HasNulls() || has_null_row) {
        const size_t nbytes = NullBitmapBytes(row_count);
        null_bm_scratch.assign(nbytes, 0);
        const bool col_has_nulls = col.HasNulls();
        for (uint32_t r = 0; r < row_count; ++r) {
          const uint32_t pr = sel[r];
          if (pr == kNullRowIndex ||
              (col_has_nulls && col.IsNullPhysical(pr))) {
            null_bm_scratch[r >> 3U] |= static_cast<uint8_t>(1U << (r & 7U));
            any_null = true;
          }
        }
        using_null_scratch = any_null;
      }
    }

    auto flags = static_cast<uint8_t>(
        (static_cast<uint8_t>(coll) & kCollationMask) << kCollationShift);
    if (is_unsigned) {
      flags |= kFlagUnsigned;
    }
    if (col.is_heterogeneous) {
      flags |= kFlagHeterogeneous;
    }
    if (use_fallback) {
      flags |= kFlagFallbackValues;
    }
    if (any_null) {
      flags |= kFlagHasNulls;
    }

    const uint8_t* scratch_bm =
        using_null_scratch ? null_bm_scratch.data() : nullptr;
    auto is_null = [&](uint32_t r) noexcept -> bool {
      if (!any_null) return false;
      if (all_null) return true;
      if (scratch_bm != nullptr) return IsNullBit(scratch_bm, r);
      return col.IsNullPhysical(r);
    };

    const bool dense_flat_i64 = sel == nullptr && !all_null &&
                                col.encoding == TileEncoding::kFlat &&
                                col.phys_type.kind == PhysTypeKind::kI64;
    const auto* flat_i64 = dense_flat_i64 ? col.As<int64_t>() : nullptr;
    auto get_int = [&](uint32_t r) noexcept -> int64_t {
      if (flat_i64 != nullptr) return flat_i64[r];
      const uint32_t pr = sel != nullptr ? sel[r] : r;
      return tile_detail::ReadIntPhysical(col, pr);
    };

    const bool dense_flat_slice = sel == nullptr && !all_null &&
                                  col.encoding == TileEncoding::kFlat &&
                                  col.phys_type.kind == PhysTypeKind::kSlice16;
    const auto* flat_slices =
        dense_flat_slice ? col.As<StringSlice>() : nullptr;
    auto get_str = [&](uint32_t r) noexcept -> std::string_view {
      if (flat_slices != nullptr) return flat_slices[r].View();
      const uint32_t pr = sel != nullptr ? sel[r] : r;
      return tile_detail::ReadSlicePhysical(col, pr).View();
    };

    ColumnPlan<int64_t> int_plan;
    ColumnPlan<std::string_view> str_plan;
    ColumnEncoding col_encoding = ColumnEncoding::kFlat;
    if (!use_fallback && row_count >= kMinCompactRows) {
      if (vt == ValueType::kInt64 || vt == ValueType::kDate ||
          vt == ValueType::kTime) {
        if (all_null) {
          col_encoding = ColumnEncoding::kConstant;
          int_plan.encoding = ColumnEncoding::kConstant;
          int_plan.constant_val = 0;
          columnar_saved =
              SatAdd(columnar_saved,
                     static_cast<size_t>(row_count - 1U) * sizeof(int64_t));
        } else if (col.encoding == TileEncoding::kConst) {
          col_encoding = ColumnEncoding::kConstant;
          int_plan.encoding = ColumnEncoding::kConstant;
          int_plan.constant_val = tile_detail::ReadIntPhysical(col, 0);
          columnar_saved =
              SatAdd(columnar_saved,
                     static_cast<size_t>(row_count - 1U) * sizeof(int64_t));
        } else {
          AnalyzeColumnPlan<int64_t>(
              is_unsigned, is_null, row_count, any_null, allow_for_bp, get_int,
              [](int64_t) { return sizeof(int64_t); }, &int_plan);
          col_encoding = int_plan.encoding;
          columnar_saved = SatAdd(columnar_saved, int_plan.saved_bytes);
        }
      } else if (vt == ValueType::kVarChar || vt == ValueType::kBytes) {
        if (all_null) {
          col_encoding = ColumnEncoding::kConstant;
          str_plan.encoding = ColumnEncoding::kConstant;
          str_plan.constant_val = {};
          columnar_saved =
              SatAdd(columnar_saved,
                     static_cast<size_t>(row_count - 1U) * sizeof(uint32_t));
        } else if (col.encoding == TileEncoding::kConst) {
          const std::string_view cv =
              tile_detail::ReadSlicePhysical(col, 0).View();
          const size_t const_bytes = sizeof(uint32_t) + cv.size();
          size_t flat_bytes = 0;
          bool any_non_null = !any_null;
          if (!any_null) {
            flat_bytes = static_cast<size_t>(row_count) * const_bytes;
          } else {
            for (uint32_t r = 0; r < row_count; ++r) {
              if (is_null(r)) {
                flat_bytes += sizeof(uint32_t);
              } else {
                flat_bytes += const_bytes;
                any_non_null = true;
              }
            }
          }
          if (!any_non_null) {
            col_encoding = ColumnEncoding::kConstant;
            str_plan.encoding = ColumnEncoding::kConstant;
            str_plan.constant_val = {};
            columnar_saved =
                SatAdd(columnar_saved, flat_bytes > sizeof(uint32_t)
                                           ? (flat_bytes - sizeof(uint32_t))
                                           : 0);
          } else if (const_bytes < flat_bytes) {
            col_encoding = ColumnEncoding::kConstant;
            str_plan.encoding = ColumnEncoding::kConstant;
            str_plan.constant_val = cv;
            columnar_saved = SatAdd(columnar_saved, flat_bytes - const_bytes);
          }
        } else if (col.encoding == TileEncoding::kDict &&
                   col.phys_type.kind == PhysTypeKind::kSlice16 &&
                   col.meta.dict.dict_size > 0 &&
                   col.meta.dict.dict_size <= kMaxDictEntries &&
                   col.meta.dict.values != nullptr &&
                   (col.meta.dict.code_bytes == 1 ||
                    col.meta.dict.code_bytes == 2 ||
                    col.meta.dict.code_bytes == 4)) {
          // Direct kDict encode fast path: compact used dictionary entries via
          // a 256-slot remap table without per-row DictBuilder hashing.
          // Intentionally skips kRle/entry-coalescing and compares `<
          // flat_bytes` to preserve kDict across DecodeTile (differs from kFlat
          // path).
          const uint32_t dsz = col.meta.dict.dict_size;
          const uint8_t cb = col.meta.dict.code_bytes;
          std::array<uint16_t, kMaxDictEntries> remap{};
          remap.fill(kDictEmptySlot);
          str_plan.dict_codes.resize(row_count);
          uint16_t used_count = 0;
          size_t dict_entry_bytes = 0;
          size_t flat_bytes = 0;
          for (uint32_t r = 0; r < row_count; ++r) {
            if (is_null(r)) {
              str_plan.dict_codes[r] = 0;
              flat_bytes += sizeof(uint32_t);
              continue;
            }
            const uint32_t pr = sel != nullptr ? sel[r] : r;
            uint32_t code = 0;
            if (cb == 1) {
              code = static_cast<const uint8_t*>(col.data)[pr];
            } else if (cb == 2) {
              uint16_t c16 = 0;
              std::memcpy(&c16,
                          static_cast<const uint8_t*>(col.data) +
                              (static_cast<size_t>(pr) * 2),
                          sizeof(c16));
              code = c16;
            } else {
              std::memcpy(&code,
                          static_cast<const uint8_t*>(col.data) +
                              (static_cast<size_t>(pr) * 4),
                          sizeof(code));
            }
            if (code >= dsz) {
              return Corrupt("out-of-range kDict code during tile encode");
            }
            uint16_t mapped = remap[code];
            if (mapped == kDictEmptySlot) {
              mapped = used_count++;
              remap[code] = mapped;
              const std::string_view sv =
                  static_cast<const StringSlice*>(col.meta.dict.values)[code]
                      .View();
              str_plan.dict_vals[mapped] = sv;
              dict_entry_bytes += sizeof(uint32_t) + sv.size();
            }
            str_plan.dict_codes[r] = static_cast<uint8_t>(mapped);
            flat_bytes += sizeof(uint32_t) + str_plan.dict_vals[mapped].size();
          }
          if (used_count == 0) {
            col_encoding = ColumnEncoding::kConstant;
            str_plan.encoding = ColumnEncoding::kConstant;
            str_plan.constant_val = {};
            columnar_saved =
                SatAdd(columnar_saved, flat_bytes > sizeof(uint32_t)
                                           ? (flat_bytes - sizeof(uint32_t))
                                           : 0);
          } else if (used_count == 1 &&
                     sizeof(uint32_t) + str_plan.dict_vals[0].size() <
                         flat_bytes) {
            col_encoding = ColumnEncoding::kConstant;
            str_plan.encoding = ColumnEncoding::kConstant;
            str_plan.constant_val = str_plan.dict_vals[0];
            columnar_saved = SatAdd(
                columnar_saved,
                flat_bytes - (sizeof(uint32_t) + str_plan.dict_vals[0].size()));
          } else if (const size_t dict_bytes =
                         sizeof(uint16_t) + dict_entry_bytes + row_count;
                     dict_bytes < flat_bytes) {
            col_encoding = ColumnEncoding::kDictionary;
            str_plan.encoding = ColumnEncoding::kDictionary;
            str_plan.dict_size = used_count;
            columnar_saved = SatAdd(columnar_saved, flat_bytes - dict_bytes);
          } else {
            col_encoding = ColumnEncoding::kFlat;
            str_plan.encoding = ColumnEncoding::kFlat;
          }
        } else {
          AnalyzeColumnPlan<std::string_view>(
              false, is_null, row_count, any_null, false, get_str,
              [](std::string_view sv) { return sizeof(uint32_t) + sv.size(); },
              &str_plan);
          col_encoding = str_plan.encoding;
          columnar_saved = SatAdd(columnar_saved, str_plan.saved_bytes);
        }
      }
    }

    flags |= EncodeColumnEncodingFlags(col_encoding);
    AppendPod(static_cast<uint8_t>(vt), dst);
    AppendPod(flags, dst);

    if (row_count == 0) {
      continue;
    }
    if (use_fallback) {
      for (uint32_t r = 0; r < row_count; ++r) {
        RETURN_IF_FAIL(EncodeSpillValue(tile.ValueAt(c, r), dst));
      }
      continue;
    }

    if (any_null) {
      if (all_null) {
        AppendAllNullBitmap(row_count, dst);
      } else if (using_null_scratch) {
        AppendRawBytes(null_bm_scratch.data(), null_bm_scratch.size(), dst);
      } else {
        AppendNullBitmapFromWords(col.null_bm, row_count, dst);
      }
    }

    switch (vt) {
      case ValueType::kNull:
        break;
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime: {
        if (col_encoding == ColumnEncoding::kConstant) {
          AppendPod(int_plan.constant_val, dst);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          AppendPod(int_plan.dict_size, dst);
          AppendRawBytes(
              int_plan.dict_vals.data(),
              static_cast<size_t>(int_plan.dict_size) * sizeof(int64_t), dst);
          AppendRawBytes(int_plan.dict_codes.data(), row_count, dst);
        } else if (col_encoding == ColumnEncoding::kRle &&
                   int_plan.use_for_bp) {
          EncodeForBitPackedInts(is_null, row_count, any_null,
                                 int_plan.for_base, int_plan.for_bit_width,
                                 get_int, dst);
        } else if (col_encoding == ColumnEncoding::kRle) {
          RETURN_IF_FAIL(EncodeRleColumn<int64_t>(
              is_null, row_count, any_null, int_plan.run_count, get_int,
              [dst](uint32_t len, int64_t v) {
                AppendPod(len, dst);
                AppendPod(v, dst);
                return Status::kSuccess;
              },
              dst));
        } else if (all_null) {
          AppendZeroBytes(static_cast<size_t>(row_count) * sizeof(int64_t),
                          dst);
        } else if (dense_flat_i64) {
          AppendRawBytes(flat_i64,
                         static_cast<size_t>(row_count) * sizeof(int64_t), dst);
        } else {
          const size_t off = dst->size();
          dst->resize(off + static_cast<size_t>(row_count) * sizeof(int64_t));
          char* out = dst->data() + off;
          for (uint32_t r = 0; r < row_count; ++r) {
            const int64_t v = is_null(r) ? int64_t{0} : get_int(r);
            std::memcpy(out, &v, sizeof(v));
            out += sizeof(v);
          }
        }
        break;
      }
      case ValueType::kDouble: {
        if (all_null) {
          AppendZeroBytes(static_cast<size_t>(row_count) * sizeof(double), dst);
        } else if (sel == nullptr && col.encoding == TileEncoding::kFlat) {
          AppendRawBytes(col.As<double>(),
                         static_cast<size_t>(row_count) * sizeof(double), dst);
        } else {
          const size_t off = dst->size();
          dst->resize(off + static_cast<size_t>(row_count) * sizeof(double));
          char* out = dst->data() + off;
          for (uint32_t r = 0; r < row_count; ++r) {
            const uint32_t pr = sel != nullptr ? sel[r] : r;
            const double v =
                is_null(r) ? 0.0 : tile_detail::ReadDoublePhysical(col, pr);
            std::memcpy(out, &v, sizeof(v));
            out += sizeof(v);
          }
        }
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        if (col_encoding == ColumnEncoding::kConstant) {
          RETURN_IF_FAIL(AppendLengthPrefixedSv(str_plan.constant_val, dst));
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          AppendPod(str_plan.dict_size, dst);
          for (uint16_t i = 0; i < str_plan.dict_size; ++i) {
            RETURN_IF_FAIL(AppendLengthPrefixedSv(str_plan.dict_vals[i], dst));
          }
          AppendRawBytes(str_plan.dict_codes.data(), row_count, dst);
        } else if (col_encoding == ColumnEncoding::kRle) {
          RETURN_IF_FAIL(EncodeRleColumn<std::string_view>(
              is_null, row_count, any_null, str_plan.run_count, get_str,
              [dst](uint32_t len, std::string_view sv) {
                AppendPod(len, dst);
                return AppendLengthPrefixedSv(sv, dst);
              },
              dst));
        } else if (all_null) {
          AppendZeroBytes(static_cast<size_t>(row_count) * sizeof(uint32_t),
                          dst);
        } else {
          for (uint32_t r = 0; r < row_count; ++r) {
            if (is_null(r)) {
              AppendPod(uint32_t{0}, dst);
            } else {
              RETURN_IF_FAIL(AppendLengthPrefixedSv(get_str(r), dst));
            }
          }
        }
        break;
      }
      case ValueType::kNumeric: {
        const DecimalLayout dl = col.GetDecimalLayout();
        const uint8_t scale = col.Scale();
        AppendPod(static_cast<uint8_t>(dl), dst);
        AppendPod(scale, dst);
        if (dl == DecimalLayout::kDec64) {
          if (all_null) {
            AppendZeroBytes(static_cast<size_t>(row_count) * sizeof(int64_t),
                            dst);
          } else if (sel == nullptr && col.encoding == TileEncoding::kFlat) {
            AppendRawBytes(col.As<int64_t>(),
                           static_cast<size_t>(row_count) * sizeof(int64_t),
                           dst);
          } else {
            const size_t off = dst->size();
            dst->resize(off + static_cast<size_t>(row_count) * sizeof(int64_t));
            char* out = dst->data() + off;
            for (uint32_t r = 0; r < row_count; ++r) {
              const uint32_t pr = sel != nullptr ? sel[r] : r;
              const int64_t v = is_null(r)
                                    ? int64_t{0}
                                    : tile_detail::ReadIntPhysical(col, pr);
              std::memcpy(out, &v, sizeof(v));
              out += sizeof(v);
            }
          }
        } else {
          if (all_null) {
            AppendZeroBytes(
                static_cast<size_t>(row_count) * sizeof(Decimal128Bits), dst);
          } else if (sel == nullptr && col.encoding == TileEncoding::kFlat) {
            AppendRawBytes(
                col.As<Decimal128Bits>(),
                static_cast<size_t>(row_count) * sizeof(Decimal128Bits), dst);
          } else {
            const size_t off = dst->size();
            dst->resize(off + static_cast<size_t>(row_count) *
                                  sizeof(Decimal128Bits));
            char* out = dst->data() + off;
            for (uint32_t r = 0; r < row_count; ++r) {
              const uint32_t pr = sel != nullptr ? sel[r] : r;
              const Decimal128Bits v =
                  is_null(r) ? Decimal128Bits{}
                             : tile_detail::ReadDec128Physical(col, pr);
              std::memcpy(out, &v, sizeof(v));
              out += sizeof(v);
            }
          }
        }
        break;
      }
      case ValueType::kTimestamp:
      case ValueType::kDatetime: {
        if (all_null) {
          AppendZeroBytes(
              static_cast<size_t>(row_count) * kTimestampSerializedSize, dst);
        } else {
          const size_t off = dst->size();
          dst->resize(off + (static_cast<size_t>(row_count) *
                             kTimestampSerializedSize));
          char* out = dst->data() + off;
          for (uint32_t r = 0; r < row_count; ++r) {
            int64_t seconds = 0;
            int32_t nanos = 0;
            if (!is_null(r)) {
              const uint32_t pr = sel != nullptr ? sel[r] : r;
              const TimestampValue ts =
                  tile_detail::ReadTimestampPhysical(col, pr);
              if (!ts.IsValid()) {
                return InvalidArg(vt == ValueType::kTimestamp
                                      ? "out-of-range TIMESTAMP in spill input"
                                      : "out-of-range DATETIME in spill input");
              }
              seconds = ts.seconds;
              nanos = ts.nanos;
            }
            std::memcpy(out, &seconds, sizeof(seconds));
            std::memcpy(out + sizeof(seconds), &nanos, sizeof(nanos));
            out += kTimestampSerializedSize;
          }
        }
        break;
      }
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        break;
    }
  }
  if (columnar_saved_out != nullptr) {
    *columnar_saved_out = columnar_saved;
  }
  return Status::kSuccess;
}

uint32_t CopyNullBitmapIntoWriter(const uint8_t* bm_bytes, uint32_t row_count,
                                  uint64_t* dst_bm) noexcept {
  const size_t nbytes = NullBitmapBytes(row_count);
  const size_t nwords = TileNullWords(row_count);
  dst_bm[nwords - 1U] = 0;
  std::memcpy(dst_bm, bm_bytes, nbytes);
  uint32_t null_count = 0;
  for (size_t w = 0; w < nwords; ++w) {
    null_count += static_cast<uint32_t>(std::popcount(dst_bm[w]));
  }
  return null_count;
}

void PopulateIntZoneMap(ValueType vt, bool is_unsigned, const int64_t* vals,
                        const uint8_t* bm_bytes, uint32_t row_count,
                        uint32_t null_count, ZoneMap* zm) {
  if (zm == nullptr) return;
  if (null_count > 0) zm->AddNulls(null_count);
  if (null_count == row_count) return;
  if (vt == ValueType::kTime) {
    for (uint32_t r = 0; r < row_count; ++r) {
      if (!IsNullBit(bm_bytes, r)) zm->Add(Value::TimeFromNanos(vals[r]));
    }
    return;
  }
  if (vt == ValueType::kInt64 && is_unsigned) {
    for (uint32_t r = 0; r < row_count; ++r) {
      if (!IsNullBit(bm_bytes, r)) zm->Add(Value(vals[r]).WithUnsigned());
    }
    return;
  }
  int64_t mn = std::numeric_limits<int64_t>::max();
  int64_t mx = std::numeric_limits<int64_t>::min();
  size_t non_null = 0;
  for (uint32_t r = 0; r < row_count; ++r) {
    if (IsNullBit(bm_bytes, r)) continue;
    mn = std::min(mn, vals[r]);
    mx = std::max(mx, vals[r]);
    ++non_null;
  }
  if (non_null > 0) {
    vt == ValueType::kDate ? zm->AddDateRange(mn, mx, non_null)
                           : zm->AddIntRange(mn, mx, non_null);
  }
}

void PopulateDoubleZoneMap(const double* vals, const uint8_t* bm_bytes,
                           uint32_t row_count, uint32_t null_count,
                           ZoneMap* zm) {
  if (zm == nullptr) return;
  if (null_count > 0) zm->AddNulls(null_count);
  bool has_bounds = false;
  bool saw_nan = false;
  double mn = 0.0;
  double mx = 0.0;
  size_t non_null = 0;
  for (uint32_t r = 0; r < row_count; ++r) {
    if (IsNullBit(bm_bytes, r)) continue;
    if (std::isnan(vals[r])) {
      saw_nan = true;
    } else {
      mn = has_bounds ? std::min(mn, vals[r]) : vals[r];
      mx = has_bounds ? std::max(mx, vals[r]) : vals[r];
      has_bounds = true;
    }
    ++non_null;
  }
  if (non_null > 0) {
    zm->AddDoubleRange(mn, mx, has_bounds, saw_nan, non_null);
  }
}

void PopulateStringZoneMap(ValueType vt, const StringSlice* slices,
                           const uint8_t* bm_bytes, uint32_t row_count,
                           uint32_t null_count, ZoneMap* zm) {
  if (zm == nullptr) return;
  if (null_count > 0) zm->AddNulls(null_count);
  if (null_count == row_count) return;
  if (vt == ValueType::kBytes) {
    for (uint32_t r = 0; r < row_count; ++r) {
      if (!IsNullBit(bm_bytes, r)) zm->Add(Value::Bytes(slices[r].View()));
    }
    return;
  }
  bool has_bounds = false;
  std::string_view mn;
  std::string_view mx;
  size_t non_null = 0;
  for (uint32_t r = 0; r < row_count; ++r) {
    if (IsNullBit(bm_bytes, r)) continue;
    const std::string_view sv = slices[r].View();
    if (!has_bounds) {
      mn = mx = sv;
      has_bounds = true;
    } else {
      if (sv < mn) mn = sv;
      if (sv > mx) mx = sv;
    }
    ++non_null;
  }
  if (non_null > 0) {
    zm->AddStringRange(mn, mx, non_null);
  }
}

Status DecodeTilePayloadImpl(std::string_view* src, TileArena& arena,
                             TileView* tile_out,
                             const ChunkDecodeOptions& options) {
  uint32_t row_count = 0;
  uint32_t col_count = 0;
  uint8_t has_positions = 0;
  RETURN_IF_FAIL(ReadPod(src, &row_count));
  RETURN_IF_FAIL(ReadPod(src, &col_count));
  RETURN_IF_FAIL(ReadPod(src, &has_positions));

  constexpr size_t kColumnHeaderBytes = 2;
  if (col_count > src->size() / kColumnHeaderBytes) {
    return Corrupt("col_count exceeds DataChunk frame payload");
  }
  if (row_count > kMaxFrameRows) {
    return Corrupt("row_count exceeds DataChunk frame limit");
  }
  if (has_positions > 1) {
    return Corrupt("invalid RowPositions flag in DataChunk frame");
  }

  const bool bounded = options.max_decoded_bytes || options.charge;
  size_t remaining = options.max_decoded_bytes
                         ? options.max_decoded_bytes
                         : std::numeric_limits<size_t>::max();
  auto consume = [&](size_t n) {
    if (n > remaining || (options.charge && !options.charge->TryAdd(n))) {
      return false;
    }
    remaining -= n;
    return true;
  };
  if (bounded) {
    const size_t positions_bytes = row_count * sizeof(RowPosition);
    const size_t column_bytes =
        sizeof(ColumnVector) + sizeof(ZoneMap) + row_count * sizeof(Value);
    if (positions_bytes > remaining ||
        col_count > (remaining - positions_bytes) / column_bytes) {
      return Status::kMemoryLimitExceeded;
    }
    if (!consume(positions_bytes + col_count * column_bytes)) {
      return Status::kMemoryLimitExceeded;
    }
  }

  RowPosition* dst_pos = nullptr;
  if (has_positions != 0 && row_count > 0) {
    const size_t pos_bytes =
        static_cast<size_t>(row_count) * RowPosition::Size();
    const size_t header_bytes =
        static_cast<size_t>(col_count) * kColumnHeaderBytes;
    if (src->size() - header_bytes < pos_bytes) {
      return Corrupt("truncated RowPositions in DataChunk frame");
    }
    ASSIGN_OR_RETURN(RowPosition*, allocated_pos,
                     arena.AllocTypedPadded<RowPosition>(row_count, false));
    dst_pos = allocated_pos;
    for (uint32_t r = 0; r < row_count; ++r) {
      dst_pos[r].Deserialize(src->data() +
                             (static_cast<size_t>(r) * RowPosition::Size()));
    }
    src->remove_prefix(pos_bytes);
  }

  ZoneMap* zms = nullptr;
  if (options.populate_zone_maps && col_count > 0 && row_count > 0) {
    ASSIGN_OR_RETURN(ZoneMap*, allocated_zms, arena.AllocZoneMaps(col_count));
    zms = allocated_zms;
  }

  std::vector<TileColumnView> cols;
  cols.reserve(col_count);

  for (uint32_t c = 0; c < col_count; ++c) {
    uint8_t raw_type = 0, flags = 0;
    RETURN_IF_FAIL(ReadPod(src, &raw_type));
    RETURN_IF_FAIL(ReadPod(src, &flags));
    if (raw_type > static_cast<uint8_t>(kMaxValueType)) {
      return Corrupt("invalid ValueType in DataChunk frame");
    }
    const auto vt = static_cast<ValueType>(raw_type);
    const bool is_unsigned = (flags & kFlagUnsigned) != 0;
    const bool is_hetero = (flags & kFlagHeterogeneous) != 0;
    const bool use_fallback = (flags & kFlagFallbackValues) != 0;
    const bool has_nulls = (flags & kFlagHasNulls) != 0;
    const ColumnEncoding col_encoding = DecodeColumnEncodingFlags(flags);

    if (col_encoding != ColumnEncoding::kFlat &&
        (use_fallback || row_count == 0 ||
         (vt != ValueType::kInt64 && vt != ValueType::kDate &&
          vt != ValueType::kTime && vt != ValueType::kVarChar &&
          vt != ValueType::kBytes))) {
      return Corrupt("invalid compact column encoding in DataChunk frame");
    }

    const auto collation =
        static_cast<Collation>((flags >> kCollationShift) & kCollationMask);
    if (collation > Collation::kCaseInsensitive) {
      return Corrupt("invalid collation in DataChunk frame");
    }
    if (!is_hetero &&
        (vt == ValueType::kTimestamp || vt == ValueType::kDatetime ||
         vt == ValueType::kTime || vt == ValueType::kInterval) &&
        (is_unsigned || collation != Collation::kNone)) {
      return Corrupt("invalid flags on temporal column in DataChunk frame");
    }
    if (!use_fallback && !is_hetero && vt == ValueType::kVarChar &&
        collation != Collation::kNone) {
      return Corrupt("direct-encoded collated VARCHAR in DataChunk frame");
    }

    const Collation col_coll = (!is_hetero && vt == ValueType::kVarChar)
                                   ? collation
                                   : Collation::kNone;
    const bool col_unsigned =
        !is_hetero && vt == ValueType::kInt64 && is_unsigned;
    ZoneMap* zm = zms != nullptr ? &zms[c] : nullptr;

    if (row_count == 0) {
      const PhysType pt = is_hetero
                              ? PhysType{.kind = PhysTypeKind::kBoxedValue}
                              : PhysType::FromLogical(vt, col_unsigned);
      TileColumnWriter::Options wopts;
      wopts.collation = col_coll;
      wopts.is_heterogeneous = is_hetero;
      ASSIGN_OR_RETURN(
          TileColumnWriter, writer,
          TileColumnWriter::BeginFlat(arena, vt, pt, 0, false, wopts));
      cols.push_back(writer.Commit(0, 0));
      continue;
    }

    if (use_fallback) {
      if (static_cast<size_t>(row_count) > src->size()) {
        return Corrupt("truncated fallback values in DataChunk frame");
      }
      auto decode_one = [&](Value* out_v) -> Status {
        ASSIGN_OR_RETURN(
            Value, v,
            DecodeSpillValue(
                src, Value::kMaxArrayNestingDepth,
                {.max_memory_bytes = bounded ? remaining + sizeof(Value) : 0}));
        if (bounded) {
          const auto extra = EstimateValueMemoryBytes(v) - sizeof(Value);
          if (!consume(extra)) return Status::kMemoryLimitExceeded;
        }
        if (!is_hetero && !v.IsNull() &&
            (v.type != vt ||
             (vt == ValueType::kInt64 && v.IsUnsigned() != is_unsigned))) {
          return Corrupt("fallback value type mismatch in DataChunk frame");
        }
        if (zm != nullptr) zm->Add(v);
        *out_v = std::move(v);
        return Status::kSuccess;
      };

      if (!is_hetero && vt == ValueType::kInterval) {
        TileColumnWriter::Options wopts;
        wopts.zero_null_bitmap = true;
        ASSIGN_OR_RETURN(
            TileColumnWriter, writer,
            TileColumnWriter::BeginFlat(
                arena, vt, PhysType{.kind = PhysTypeKind::kInterval24},
                row_count, true, wopts));
        auto* dst = writer.DataAs<IntervalValue>();
        uint64_t* dst_bm = writer.NullBitmap();
        uint32_t null_count = 0;
        for (uint32_t r = 0; r < row_count; ++r) {
          Value v;
          RETURN_IF_FAIL(decode_one(&v));
          if (v.IsNull()) {
            tile_detail::SetNullBit(dst_bm, r);
            dst[r] = IntervalValue{};
            ++null_count;
          } else {
            dst[r] = v.AsInterval();
          }
        }
        cols.push_back(writer.Commit(row_count, null_count));
        continue;
      }

      if (!is_hetero && vt == ValueType::kVarChar &&
          col_coll != Collation::kNone) {
        TileColumnWriter::Options sopts;
        sopts.collation = col_coll;
        sopts.zero_null_bitmap = true;
        ASSIGN_OR_RETURN(
            TileColumnWriter, swriter,
            TileColumnWriter::BeginFlat(
                arena, vt, PhysType{.kind = PhysTypeKind::kSlice16}, row_count,
                true, sopts));
        auto* sdst = swriter.DataAs<StringSlice>();
        uint64_t* sbm = swriter.NullBitmap();
        uint32_t null_count = 0;
        bool promoted = false;
        for (uint32_t r = 0; r < row_count; ++r) {
          Value v;
          RETURN_IF_FAIL(decode_one(&v));
          if (v.IsNull()) {
            tile_detail::SetNullBit(sbm, r);
            std::memset(&sdst[r], 0, sizeof(StringSlice));
            ++null_count;
            continue;
          }
          if (!v.IsJson() && CollationOf(v) == col_coll) {
            ASSIGN_OR_RETURN(StringSlice, stored,
                             arena.StoreSlice(v.RawBytesView()));
            sdst[r] = stored;
            continue;
          }
          TileColumnWriter::Options bopts;
          bopts.collation = col_coll;
          bopts.zero_null_bitmap = true;
          bopts.has_mixed_collation = CollationOf(v) != col_coll;
          ASSIGN_OR_RETURN(
              TileColumnWriter, bwriter,
              TileColumnWriter::BeginFlat(
                  arena, vt, PhysType{.kind = PhysTypeKind::kBoxedValue},
                  row_count, true, bopts));
          auto* bdst = bwriter.DataAs<Value>();
          uint64_t* bbm = bwriter.NullBitmap();
          for (uint32_t j = 0; j < r; ++j) {
            if (tile_detail::TestNullBit(sbm, j)) {
              tile_detail::SetNullBit(bbm, j);
            } else {
              bdst[j] = Value(std::string(sdst[j].View()))
                            .WithCollation(static_cast<uint8_t>(col_coll));
            }
          }
          bdst[r] = std::move(v);
          for (uint32_t j = r + 1; j < row_count; ++j) {
            Value next_v;
            RETURN_IF_FAIL(decode_one(&next_v));
            if (next_v.IsNull()) {
              tile_detail::SetNullBit(bbm, j);
              ++null_count;
            } else {
              if (CollationOf(next_v) != col_coll) {
                bopts.has_mixed_collation = true;
              }
              bdst[j] = std::move(next_v);
            }
          }
          TileColumnView bc = bwriter.Commit(row_count, null_count);
          bc.has_mixed_collation = bopts.has_mixed_collation;
          cols.push_back(bc);
          promoted = true;
          break;
        }
        if (!promoted) {
          cols.push_back(swriter.Commit(row_count, null_count));
        }
        continue;
      }

      TileColumnWriter::Options bopts;
      bopts.collation = col_coll;
      bopts.is_heterogeneous = is_hetero;
      bopts.zero_null_bitmap = true;
      ASSIGN_OR_RETURN(TileColumnWriter, writer,
                       TileColumnWriter::BeginFlat(
                           arena, vt,
                           PhysType{.kind = PhysTypeKind::kBoxedValue,
                                    .is_unsigned = col_unsigned},
                           row_count, true, bopts));
      auto* dst = writer.DataAs<Value>();
      uint64_t* dst_bm = writer.NullBitmap();
      uint32_t null_count = 0;
      bool saw_varchar_coll = false;
      Collation first_coll = Collation::kNone;
      bool mixed_coll = false;
      for (uint32_t r = 0; r < row_count; ++r) {
        Value v;
        RETURN_IF_FAIL(decode_one(&v));
        if (v.IsNull()) {
          tile_detail::SetNullBit(dst_bm, r);
          ++null_count;
        } else {
          if (v.type == ValueType::kVarChar && !v.IsJson()) {
            const Collation vc = CollationOf(v);
            if (!saw_varchar_coll) {
              first_coll = vc;
              saw_varchar_coll = true;
            } else if (vc != first_coll) {
              mixed_coll = true;
            }
          }
          dst[r] = std::move(v);
        }
      }
      TileColumnView tc = writer.Commit(row_count, null_count);
      tc.has_mixed_collation = mixed_coll;
      cols.push_back(tc);
      continue;
    }

    const uint8_t* bm_bytes = nullptr;
    if (has_nulls) {
      RETURN_IF_FAIL(ReadNullBitmapBytes(src, row_count, &bm_bytes));
    }
    auto is_null = [bm_bytes](uint32_t r) noexcept {
      return IsNullBit(bm_bytes, r);
    };

    switch (vt) {
      case ValueType::kNull: {
        ASSIGN_OR_RETURN(
            TileColumnView, tc,
            TileColumnView::MakeConstNull(ValueType::kNull,
                                          PhysType{.kind = PhysTypeKind::kNull},
                                          row_count, arena));
        if (zm != nullptr) zm->AddNulls(row_count);
        cols.push_back(tc);
        break;
      }
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime: {
        ASSIGN_OR_RETURN(
            TileColumnWriter, writer,
            TileColumnWriter::BeginFlat(arena, vt,
                                        PhysType{.kind = PhysTypeKind::kI64,
                                                 .is_unsigned = col_unsigned},
                                        row_count, has_nulls));
        const uint32_t null_count =
            has_nulls ? CopyNullBitmapIntoWriter(bm_bytes, row_count,
                                                 writer.NullBitmap())
                      : 0;
        int64_t* dst = writer.DataAs<int64_t>();
        const bool check_range =
            vt == ValueType::kDate || vt == ValueType::kTime;
        if (col_encoding == ColumnEncoding::kConstant) {
          int64_t val = 0;
          RETURN_IF_FAIL(ReadPod(src, &val));
          if (check_range) RETURN_IF_FAIL(ValidateIntLikeRange(vt, val));
          std::fill_n(dst, row_count, val);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          RETURN_IF_FAIL(DecodeDictionaryInto<int64_t>(
              src, row_count, is_null, 0, dst,
              [&](uint16_t dict_size,
                  std::array<int64_t, kMaxDictEntries>* dict) -> Status {
                const size_t dict_bytes =
                    static_cast<size_t>(dict_size) * sizeof(int64_t);
                if (src->size() < dict_bytes + row_count) {
                  return Corrupt(
                      "truncated dictionary integer column in DataChunk frame");
                }
                std::memcpy(dict->data(), src->data(), dict_bytes);
                src->remove_prefix(dict_bytes);
                if (check_range) {
                  for (uint16_t i = 0; i < dict_size; ++i) {
                    RETURN_IF_FAIL(ValidateIntLikeRange(vt, (*dict)[i]));
                  }
                }
                return Status::kSuccess;
              }));
        } else if (col_encoding == ColumnEncoding::kRle) {
          uint32_t run_count = 0;
          RETURN_IF_FAIL(ReadPod(src, &run_count));
          if (run_count == kForBitPackSentinel) {
            RETURN_IF_FAIL(
                DecodeForBitPackedIntsInto(src, row_count, vt, is_null, dst));
          } else {
            RETURN_IF_FAIL(DecodeRleColumnCheckedInto<int64_t>(
                src, row_count, run_count,
                static_cast<size_t>(run_count) *
                    (sizeof(uint32_t) + sizeof(int64_t)),
                dst,
                [&](int64_t* val) -> Status {
                  RETURN_IF_FAIL(ReadPod(src, val));
                  return check_range ? ValidateIntLikeRange(vt, *val)
                                     : Status::kSuccess;
                },
                "truncated RLE integer column in DataChunk frame"));
          }
        } else {
          RETURN_IF_FAIL(
              ReadRawPodInto(src, row_count, dst,
                             "truncated integer column in DataChunk frame"));
          if (check_range) {
            for (uint32_t r = 0; r < row_count; ++r) {
              if (!is_null(r)) {
                RETURN_IF_FAIL(ValidateIntLikeRange(vt, dst[r]));
              }
            }
          }
        }
        PopulateIntZoneMap(vt, col_unsigned, dst, bm_bytes, row_count,
                           null_count, zm);
        cols.push_back(writer.Commit(row_count, null_count));
        break;
      }
      case ValueType::kDouble: {
        ASSIGN_OR_RETURN(TileColumnWriter, writer,
                         TileColumnWriter::BeginFlat(
                             arena, vt, PhysType{.kind = PhysTypeKind::kF64},
                             row_count, has_nulls));
        const uint32_t null_count =
            has_nulls ? CopyNullBitmapIntoWriter(bm_bytes, row_count,
                                                 writer.NullBitmap())
                      : 0;
        double* dst = writer.DataAs<double>();
        RETURN_IF_FAIL(ReadRawPodInto(
            src, row_count, dst, "truncated double column in DataChunk frame"));
        PopulateDoubleZoneMap(dst, bm_bytes, row_count, null_count, zm);
        cols.push_back(writer.Commit(row_count, null_count));
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        if (col_encoding == ColumnEncoding::kDictionary) {
          uint16_t dict_size = 0;
          RETURN_IF_FAIL(ReadPod(src, &dict_size));
          if (dict_size == 0 || dict_size > kMaxDictEntries) {
            return Corrupt("invalid dictionary size in DataChunk frame");
          }
          if (src->size() <
              (static_cast<size_t>(dict_size) * sizeof(uint32_t)) + row_count) {
            return Corrupt(
                "truncated dictionary varchar column in DataChunk frame");
          }
          std::array<std::string_view, kMaxDictEntries> dict_sv{};
          for (uint16_t i = 0; i < dict_size; ++i) {
            RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &dict_sv[i]));
          }
          if (src->size() < row_count) {
            return Corrupt("truncated dictionary codes in DataChunk frame");
          }
          const auto* codes = reinterpret_cast<const uint8_t*>(src->data());
          src->remove_prefix(row_count);
          std::array<uint8_t, kMaxDictEntries> used{};
          size_t expanded = 0;
          for (uint32_t r = 0; r < row_count; ++r) {
            if (is_null(r)) continue;
            const uint8_t code = codes[r];
            if (code >= dict_size) {
              return Corrupt("out-of-range dictionary code in DataChunk frame");
            }
            if (used[code] == 0) {
              used[code] = 1;
              if (bounded) {
                if (dict_sv[code].size() > remaining - expanded) {
                  return Status::kMemoryLimitExceeded;
                }
                expanded += dict_sv[code].size();
              }
            }
          }
          if (bounded) {
            const size_t dict_meta_bytes =
                (static_cast<size_t>(dict_size) * sizeof(StringSlice)) +
                row_count;
            const size_t precharged_col_bytes =
                static_cast<size_t>(row_count) * sizeof(Value);
            const size_t meta_excess =
                dict_meta_bytes > precharged_col_bytes
                    ? (dict_meta_bytes - precharged_col_bytes)
                    : 0;
            if (meta_excess > remaining - expanded ||
                !consume(expanded + meta_excess)) {
              return Status::kMemoryLimitExceeded;
            }
          }
          ASSIGN_OR_RETURN(StringSlice*, dict_slices,
                           arena.AllocTypedPadded<StringSlice>(
                               static_cast<uint32_t>(dict_size), false));
          for (uint16_t i = 0; i < dict_size; ++i) {
            if (used[i] != 0) {
              ASSIGN_OR_RETURN(StringSlice, stored,
                               arena.StoreSlice(dict_sv[i]));
              dict_slices[i] = stored;
            } else {
              dict_slices[i] = StringSlice{};
            }
          }
          ASSIGN_OR_RETURN(uint8_t*, dst_codes,
                           arena.AllocTypedPadded<uint8_t>(row_count, false));
          uint64_t* dst_bm = nullptr;
          uint32_t null_count = 0;
          if (has_nulls) {
            ASSIGN_OR_RETURN(
                uint64_t*, bm,
                arena.AllocNullBitmap(row_count, /*zero_init=*/true));
            null_count = CopyNullBitmapIntoWriter(bm_bytes, row_count, bm);
            if (null_count > 0) {
              dst_bm = bm;
            }
          }
          for (uint32_t r = 0; r < row_count; ++r) {
            dst_codes[r] = is_null(r) ? uint8_t{0} : codes[r];
          }
          if (zm != nullptr) {
            if (null_count > 0) zm->AddNulls(null_count);
            if (null_count < row_count) {
              if (vt == ValueType::kBytes) {
                for (uint32_t r = 0; r < row_count; ++r) {
                  if (!is_null(r)) zm->Add(Value::Bytes(dict_sv[codes[r]]));
                }
              } else {
                bool has_bounds = false;
                std::string_view mn;
                std::string_view mx;
                for (uint16_t i = 0; i < dict_size; ++i) {
                  if (used[i] == 0) continue;
                  if (!has_bounds) {
                    mn = mx = dict_sv[i];
                    has_bounds = true;
                  } else {
                    if (dict_sv[i] < mn) mn = dict_sv[i];
                    if (dict_sv[i] > mx) mx = dict_sv[i];
                  }
                }
                if (has_bounds) {
                  zm->AddStringRange(mn, mx, row_count - null_count);
                }
              }
            }
          }
          TileColumnView cv;
          cv.logical_type = vt;
          cv.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
          cv.encoding = TileEncoding::kDict;
          cv.data = dst_codes;
          cv.null_bm = dst_bm;
          cv.phys_rows = row_count;
          cv.null_count = null_count;
          cv.collation = col_coll;
          cv.repr = ReprFacts{
              .alignment = static_cast<uint32_t>(kTileAlignBytes),
              .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
              .slice_zero_padded = true,
          };
          bool ascii_only =
              (vt == ValueType::kVarChar || vt == ValueType::kBytes) &&
              dict_size > 0;
          bool any_used = false;
          for (uint16_t i = 0; ascii_only && i < dict_size; ++i) {
            if (used[i] == 0) continue;
            any_used = true;
            for (char ch : dict_sv[i]) {
              if ((static_cast<unsigned char>(ch) & 0x80U) != 0U) {
                ascii_only = false;
                break;
              }
            }
          }
          ascii_only = ascii_only && any_used;
          cv.meta.dict = TileDictMeta{
              .values = dict_slices,
              .dict_size = dict_size,
              .code_bytes = 1,
              .ordered = false,
              .ascii_only = ascii_only,
              .dict_id = NextTileDictId(),
              .gen = 1,
          };
          cols.push_back(cv);
          break;
        }
        TileColumnWriter::Options wopts;
        wopts.collation = col_coll;
        ASSIGN_OR_RETURN(
            TileColumnWriter, writer,
            TileColumnWriter::BeginFlat(
                arena, vt, PhysType{.kind = PhysTypeKind::kSlice16}, row_count,
                has_nulls, wopts));
        const uint32_t null_count =
            has_nulls ? CopyNullBitmapIntoWriter(bm_bytes, row_count,
                                                 writer.NullBitmap())
                      : 0;
        auto* dst = writer.DataAs<StringSlice>();
        if (col_encoding == ColumnEncoding::kConstant) {
          std::string_view sv;
          RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &sv));
          if (bounded) {
            if (sv.size() > 0 &&
                static_cast<size_t>(row_count) > remaining / sv.size()) {
              return Status::kMemoryLimitExceeded;
            }
            if (!consume(static_cast<size_t>(row_count) * sv.size())) {
              return Status::kMemoryLimitExceeded;
            }
          }
          StringSlice slice;
          if (null_count < row_count) {
            ASSIGN_OR_RETURN(StringSlice, stored, arena.StoreSlice(sv));
            slice = stored;
          }
          std::fill_n(dst, row_count, slice);
        } else if (col_encoding == ColumnEncoding::kRle) {
          uint32_t run_count = 0;
          RETURN_IF_FAIL(ReadPod(src, &run_count));
          if (run_count == 0 || run_count > row_count) {
            return Corrupt("invalid RLE run count in DataChunk frame");
          }
          if (src->size() <
              static_cast<size_t>(run_count) * (sizeof(uint32_t) * 2)) {
            return Corrupt("truncated RLE varchar column in DataChunk frame");
          }
          uint64_t pos = 0;
          for (uint32_t i = 0; i < run_count; ++i) {
            uint32_t run_len = 0;
            RETURN_IF_FAIL(ReadPod(src, &run_len));
            std::string_view sv;
            RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &sv));
            if (run_len == 0 || pos + run_len > row_count) {
              return Corrupt("invalid RLE run length in DataChunk frame");
            }
            if (bounded) {
              if (sv.size() > 0 &&
                  static_cast<size_t>(run_len) > remaining / sv.size()) {
                return Status::kMemoryLimitExceeded;
              }
              if (!consume(static_cast<size_t>(run_len) * sv.size())) {
                return Status::kMemoryLimitExceeded;
              }
            }
            bool any_non_null = (null_count == 0);
            if (!any_non_null) {
              for (uint32_t k = 0; k < run_len; ++k) {
                if (!is_null(static_cast<uint32_t>(pos) + k)) {
                  any_non_null = true;
                  break;
                }
              }
            }
            StringSlice slice;
            if (any_non_null) {
              ASSIGN_OR_RETURN(StringSlice, stored, arena.StoreSlice(sv));
              slice = stored;
            }
            std::fill_n(dst + pos, run_len, slice);
            pos += run_len;
          }
          if (pos != row_count) {
            return Corrupt("RLE row count mismatch in DataChunk frame");
          }
        } else {
          if (static_cast<size_t>(row_count) * sizeof(uint32_t) > src->size()) {
            return Corrupt("truncated varchar column in DataChunk frame");
          }
          for (uint32_t r = 0; r < row_count; ++r) {
            std::string_view sv;
            RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &sv));
            if (bounded && !consume(sv.size())) {
              return Status::kMemoryLimitExceeded;
            }
            if (is_null(r)) {
              std::memset(&dst[r], 0, sizeof(StringSlice));
            } else {
              ASSIGN_OR_RETURN(StringSlice, stored, arena.StoreSlice(sv));
              dst[r] = stored;
            }
          }
        }
        PopulateStringZoneMap(vt, dst, bm_bytes, row_count, null_count, zm);
        cols.push_back(writer.Commit(row_count, null_count));
        break;
      }
      case ValueType::kNumeric: {
        uint8_t raw_layout = 0;
        uint8_t scale = 0;
        RETURN_IF_FAIL(ReadPod(src, &raw_layout));
        RETURN_IF_FAIL(ReadPod(src, &scale));
        if (scale > Numeric128::kMaxNumericScale) {
          return Corrupt("invalid decimal scale in DataChunk frame");
        }
        if (raw_layout == static_cast<uint8_t>(DecimalLayout::kDec64)) {
          ASSIGN_OR_RETURN(
              TileColumnWriter, writer,
              TileColumnWriter::BeginFlat(
                  arena, vt,
                  PhysType{.kind = PhysTypeKind::kDec64, .scale = scale},
                  row_count, has_nulls));
          const uint32_t null_count =
              has_nulls ? CopyNullBitmapIntoWriter(bm_bytes, row_count,
                                                   writer.NullBitmap())
                        : 0;
          int64_t* dst = writer.DataAs<int64_t>();
          RETURN_IF_FAIL(
              ReadRawPodInto(src, row_count, dst,
                             "truncated Decimal64 column in DataChunk frame"));
          if (zm != nullptr && null_count > 0) zm->AddNulls(null_count);
          for (uint32_t r = 0; r < row_count; ++r) {
            if (!is_null(r)) {
              if (!IsValidDecimal64Unscaled(dst[r])) {
                return Corrupt("out-of-range Decimal64 in DataChunk frame");
              }
              if (zm != nullptr) {
                zm->Add(Value::Numeric(Decimal64ToNumeric(dst[r], scale)));
              }
            }
          }
          cols.push_back(writer.Commit(row_count, null_count));
        } else if (raw_layout == static_cast<uint8_t>(DecimalLayout::kDec128)) {
          ASSIGN_OR_RETURN(
              TileColumnWriter, writer,
              TileColumnWriter::BeginFlat(
                  arena, vt,
                  PhysType{.kind = PhysTypeKind::kDec128, .scale = scale},
                  row_count, has_nulls));
          const uint32_t null_count =
              has_nulls ? CopyNullBitmapIntoWriter(bm_bytes, row_count,
                                                   writer.NullBitmap())
                        : 0;
          auto* dst = writer.DataAs<Decimal128Bits>();
          RETURN_IF_FAIL(
              ReadRawPodInto(src, row_count, dst,
                             "truncated Decimal128 column in DataChunk frame"));
          if (zm != nullptr && null_count > 0) zm->AddNulls(null_count);
          for (uint32_t r = 0; r < row_count; ++r) {
            if (!is_null(r)) {
              if (!IsValidDecimal128Bits(dst[r])) {
                return Corrupt("out-of-range Decimal128 in DataChunk frame");
              }
              if (zm != nullptr) {
                zm->Add(Value::Numeric(dst[r].ToNumeric(scale)));
              }
            }
          }
          cols.push_back(writer.Commit(row_count, null_count));
        } else {
          return Corrupt("invalid decimal layout in DataChunk frame");
        }
        break;
      }
      case ValueType::kTimestamp:
      case ValueType::kDatetime: {
        const size_t bytes =
            static_cast<size_t>(row_count) * kTimestampSerializedSize;
        if (src->size() < bytes) {
          return Corrupt("truncated temporal column in DataChunk frame");
        }
        ASSIGN_OR_RETURN(TileColumnWriter, writer,
                         TileColumnWriter::BeginFlat(
                             arena, vt, PhysType{.kind = PhysTypeKind::kTs128},
                             row_count, has_nulls));
        const uint32_t null_count =
            has_nulls ? CopyNullBitmapIntoWriter(bm_bytes, row_count,
                                                 writer.NullBitmap())
                      : 0;
        auto* dst = writer.DataAs<TimestampValue>();
        const char* in = src->data();
        if (zm != nullptr && null_count > 0) zm->AddNulls(null_count);
        for (uint32_t r = 0; r < row_count; ++r) {
          if (is_null(r)) {
            dst[r] = TimestampValue{};
          } else {
            int64_t seconds = 0;
            int32_t nanos = 0;
            std::memcpy(&seconds, in, sizeof(seconds));
            std::memcpy(&nanos, in + sizeof(seconds), sizeof(nanos));
            const TimestampValue ts{
                .seconds = seconds, .nanos = nanos, .reserved = 0};
            if (!ts.IsValid()) {
              return Corrupt(vt == ValueType::kTimestamp
                                 ? "out-of-range TIMESTAMP in DataChunk frame"
                                 : "out-of-range DATETIME in DataChunk frame");
            }
            dst[r] = ts;
            if (zm != nullptr) {
              zm->Add(vt == ValueType::kTimestamp ? Value::Timestamp(ts)
                                                  : Value::Datetime(ts));
            }
          }
          in += kTimestampSerializedSize;
        }
        src->remove_prefix(bytes);
        cols.push_back(writer.Commit(row_count, null_count));
        break;
      }
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        return Corrupt("unexpected non-fallback nested column");
    }
  }

  TileView result;
  result.SetColumns(row_count, std::move(cols));
  if (dst_pos != nullptr) {
    result.SetPositions(dst_pos);
  }
  if (zms != nullptr) {
    bool any_init = false;
    std::vector<const ZoneMap*> maps(col_count, nullptr);
    for (uint32_t c = 0; c < col_count; ++c) {
      if (zms[c].Initialized()) {
        maps[c] = &zms[c];
        any_init = true;
      }
    }
    if (any_init) {
      result.SetZoneMaps(std::move(maps));
    }
  }
  *tile_out = std::move(result);
  return Status::kSuccess;
}

size_t EstimateEncodedTileRowBytes(const TileView& tile, uint32_t logical_row) {
  const uint32_t pr = tile.MapRow(logical_row);
  size_t bytes = tile.HasPositions() ? RowPosition::Size() : 0;
  for (const TileColumnView& col : tile.Columns()) {
    const bool is_null = pr == kNullRowIndex || col.IsNullPhysical(pr);
    if (!CanDirectEncodeTileColumn(col)) {
      if (is_null) {
        bytes += 2;
      } else if (col.phys_type.kind == PhysTypeKind::kBoxedValue &&
                 col.encoding == TileEncoding::kFlat) {
        bytes += EstimateValueMemoryBytes(col.As<Value>()[pr]) + 16;
      } else if (col.phys_type.kind == PhysTypeKind::kInterval24) {
        bytes += sizeof(IntervalValue) + 4;
      } else {
        bytes += EstimateValueMemoryBytes(col.ValueAtPhysical(pr)) + 16;
      }
      continue;
    }
    switch (col.logical_type) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
      case ValueType::kDouble:
        bytes += 8;
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        bytes += kTimestampSerializedSize;
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        bytes +=
            4 + (is_null ? 0 : tile_detail::ReadSlicePhysical(col, pr).length);
        break;
      case ValueType::kNumeric:
        bytes += col.GetDecimalLayout() == DecimalLayout::kDec64
                     ? sizeof(int64_t)
                     : sizeof(Decimal128Bits);
        break;
      default:
        break;
    }
  }
  return bytes;
}

Status WriteTileRowRange(SpillSegmentWriter* writer, const TileView& tile,
                         uint32_t init_begin, uint32_t init_end,
                         size_t max_frame_bytes, std::string* buf,
                         std::array<uint32_t, kDefaultVectorSize>* dense_sel) {
  struct PendingRange {
    uint32_t begin;
    uint32_t end;
  };
  std::vector<PendingRange> stack{{.begin = init_begin, .end = init_end}};
  while (!stack.empty()) {
    const PendingRange range = stack.back();
    stack.pop_back();
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    buf->clear();
    buf->resize(sizeof(uint32_t));
    const uint32_t take = range.end - range.begin;
    const TileView* payload = &tile;
    TileView window;
    if (range.begin != 0 || range.end != tile.Size()) {
      window = tile;
      if (tile.HasSelection()) {
        window.SetSelection(tile.SelectionData() + range.begin, take);
      } else {
        for (uint32_t i = 0; i < take; ++i) {
          (*dense_sel)[i] = range.begin + i;
        }
        window.SetSelection(dense_sel->data(), take);
      }
      payload = &window;
    }
    RETURN_IF_FAIL(EncodeTile(*payload, buf));
    const size_t payload_bytes = buf->size() - sizeof(uint32_t);
    if (max_frame_bytes != 0 && payload_bytes > max_frame_bytes && take > 1) {
      const uint32_t mid = range.begin + (take / 2);
      stack.push_back(PendingRange{.begin = mid, .end = range.end});
      stack.push_back(PendingRange{.begin = range.begin, .end = mid});
      continue;
    }
    if (payload_bytes > std::numeric_limits<uint32_t>::max()) {
      return TooBig("DataChunk spill frame exceeds uint32_t");
    }
    const auto frame_len = static_cast<uint32_t>(payload_bytes);
    std::memcpy(buf->data(), &frame_len, sizeof(uint32_t));
    RETURN_IF_FAIL(writer->Write(buf->data(), buf->size()));
  }
  return Status::kSuccess;
}

}  // namespace

size_t EstimateTileMemoryBytes(const TileView& tile) noexcept {
  size_t total = SatAdd(sizeof(TileView), tile.EstimateBytes());
  const size_t ncols = tile.ColumnCount();
  const size_t desc_bytes =
      ncols > std::numeric_limits<size_t>::max() / sizeof(TileColumnView)
          ? std::numeric_limits<size_t>::max()
          : ncols * sizeof(TileColumnView);
  total = SatAdd(total, desc_bytes);
  for (const TileColumnView& col : tile.Columns()) {
    total = SatAdd(total, EstimateTileColumnExtraBytes(col));
  }
  return total;
}

Status EncodeTile(const TileView& tile, std::string* dst) {
  if (dst == nullptr) {
    return InvalidArg("null dst in EncodeTile");
  }
  if (!tile.Valid()) {
    return InvalidArg("invalid TileView in EncodeTile");
  }
  if (tile.Size() > kMaxFrameRows ||
      tile.ColumnCount() > std::numeric_limits<uint32_t>::max()) {
    return TooBig("TileView dimensions exceed frame limit");
  }
  for (const TileColumnView& col : tile.Columns()) {
    if (col.encoding == TileEncoding::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kToken) {
      return InvalidArg("unresolved kRowRef/kToken column in EncodeTile");
    }
  }
  const size_t original_size = dst->size();
  const Status encoded = RunAllocSafe(
      [&]() -> Status {
        size_t columnar_saved = 0;
        RETURN_IF_FAIL(EncodeTilePayloadImpl(tile, dst, &columnar_saved));
        MaybeCompressTailWithZstd(dst, original_size, columnar_saved);
        return Status::kSuccess;
      },
      "EncodeTile out of memory", StatusCode::kTooBigData);
  if (!encoded.ok()) {
    dst->resize(original_size);
  }
  return encoded;
}

Status DecodeTile(std::string_view* src, TileArena& arena, TileView* tile_out,
                  ChunkDecodeOptions options) {
  if (src == nullptr || tile_out == nullptr) {
    return InvalidArg("null argument in DecodeTile");
  }
  const TileArena::Watermark mark = arena.Mark();
  QueryMemoryCharge* const charge = options.charge;
  const size_t initial_charge = charge != nullptr ? charge->Bytes() : 0;
  std::string_view remaining = *src;
  const Status st = RunAllocSafe(
      [&]() -> Status {
        size_t temp_charged = 0;
        ScopeExit release_temp([&]() {
          if (charge != nullptr && temp_charged > 0) {
            charge->Release(temp_charged);
            temp_charged = 0;
          }
        });
        ZstdScratchBuffer decompressed;
        std::string_view inner;
        bool was_zstd = false;
        RETURN_IF_FAIL(MaybeDecompressZstdFrame(&remaining, &decompressed,
                                                &inner, options, &was_zstd,
                                                &temp_charged));
        RETURN_IF_FAIL(DecodeTilePayloadImpl(&inner, arena, tile_out, options));
        if (was_zstd) {
          if (!inner.empty()) {
            return Corrupt("trailing unconsumed bytes in Zstd DataChunk frame");
          }
        } else {
          remaining = inner;
        }
        return Status::kSuccess;
      },
      "DecodeTile out of memory", StatusCode::kTooBigData);
  if (!st.ok()) {
    tile_out->Reset();
    arena.Rewind(mark);
    if (charge != nullptr && charge->Bytes() > initial_charge) {
      charge->Release(charge->Bytes() - initial_charge);
    }
    return st;
  }
  if (charge != nullptr &&
      arena.Billing() == TileArenaBilling::kGrantOrGlobal &&
      charge->Bytes() > initial_charge) {
    charge->Release(charge->Bytes() - initial_charge);
  }
  *src = remaining;
  return Status::kSuccess;
}

Status WriteTile(SpillSegmentWriter* writer, const TileView& tile,
                 std::string* scratch_buffer, size_t max_frame_bytes) {
  if (writer == nullptr) {
    return InvalidArg("null writer in WriteTile");
  }
  if (!tile.Valid()) {
    return InvalidArg("invalid TileView in WriteTile");
  }
  for (const TileColumnView& col : tile.Columns()) {
    if (col.encoding == TileEncoding::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kToken) {
      return InvalidArg("unresolved kRowRef/kToken column in WriteTile");
    }
  }
  return RunAllocSafe(
      [&]() -> Status {
        std::string local;
        std::string* buf =
            (scratch_buffer != nullptr) ? scratch_buffer : &local;
        std::array<uint32_t, kDefaultVectorSize> dense_sel{};
        const uint32_t total = tile.Size();
        if (total == 0) {
          return WriteTileRowRange(writer, tile, 0, 0, max_frame_bytes, buf,
                                   &dense_sel);
        }
        constexpr uint32_t kSliceMax =
            static_cast<uint32_t>(kDefaultVectorSize);
        for (uint32_t begin = 0; begin < total;) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          const uint32_t row_limit =
              begin + std::min<uint32_t>(kSliceMax, total - begin);
          uint32_t end = row_limit;
          if (max_frame_bytes != 0) {
            end = begin;
            size_t acc = 0;
            const size_t row_budget =
                max_frame_bytes - std::min(max_frame_bytes, size_t{64});
            while (end < row_limit) {
              const size_t row_bytes = EstimateEncodedTileRowBytes(tile, end);
              if (end > begin &&
                  row_bytes > row_budget - std::min(acc, row_budget)) {
                break;
              }
              acc += row_bytes;
              ++end;
            }
          }
          RETURN_IF_FAIL(WriteTileRowRange(writer, tile, begin, end,
                                           max_frame_bytes, buf, &dense_sel));
          begin = end;
        }
        return Status::kSuccess;
      },
      "WriteTile out of memory", StatusCode::kTooBigData);
}

StatusOr<bool> ReadTile(SpillSegmentReader* reader, TileArena& arena,
                        TileView* tile_out, std::string* scratch_buffer,
                        ChunkDecodeOptions options) {
  if (reader == nullptr || tile_out == nullptr) {
    return InvalidArg("null argument in ReadTile");
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  RETURN_IF_FAIL(reader->Open());
  if (reader->Eof()) {
    tile_out->Reset();
    return false;
  }
  uint32_t frame_bytes = 0;
  RETURN_IF_FAIL(reader->ReadPod(&frame_bytes));
  if (frame_bytes == 0) {
    return Corrupt("invalid zero-length DataChunk spill frame");
  }
  if (frame_bytes > reader->Remaining()) {
    return Corrupt("truncated DataChunk spill frame");
  }
  std::string local;
  std::string* buf = (scratch_buffer != nullptr) ? scratch_buffer : &local;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        buf->resize(frame_bytes);
        return Status::kSuccess;
      },
      "ReadTile out of memory", StatusCode::kTooBigData));
  RETURN_IF_FAIL(reader->ReadExact(buf->data(), frame_bytes));
  const TileArena::Watermark mark = arena.Mark();
  QueryMemoryCharge* const charge = options.charge;
  const size_t initial_charge = charge != nullptr ? charge->Bytes() : 0;
  std::string_view sv(*buf);
  RETURN_IF_FAIL(DecodeTile(&sv, arena, tile_out, options));
  if (!sv.empty()) {
    tile_out->Reset();
    arena.Rewind(mark);
    if (charge != nullptr && charge->Bytes() > initial_charge) {
      charge->Release(charge->Bytes() - initial_charge);
    }
    return Corrupt("trailing unconsumed bytes in DataChunk spill frame");
  }
  return true;
}

}  // namespace tinylamb
