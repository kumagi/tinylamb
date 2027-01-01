/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <charconv>

#include "expression/jit_internal.hpp"

#ifdef __clang__
#pragma clang diagnostic push
#if __has_warning("-Wanalyzer-security.ArrayBound")
#pragma clang diagnostic ignored "-Wanalyzer-security.ArrayBound"
#endif
#endif

namespace tinylamb {
using namespace jit_detail;

#ifdef TINYLAMB_HAS_LLVM
namespace jit_detail {
Val* EmitBitUnpackCode(IrUnit& u, Val* packed, Val* idx, Val* total, Val* last,
                       uint8_t w, bool msb_first, bool bounds_checked,
                       bool fastlanes, llvm::MDNode* scope,
                       llvm::MDNode* noalias) {
  if (w == 0) {
    return u.I64(0);
  }
  auto tag = [&](llvm::LoadInst* ld) -> llvm::LoadInst* {
    TagAlias(ld, scope, noalias);
    return ld;
  };
  constexpr bool native_msb = std::endian::native == std::endian::big;
  if (fastlanes && w != 32 && w != 64) {
    // VLDB'25 FastLanes 1024-value transposed LE bit-packing:
    //   bw in [1, 31]: 32 lanes x 32 steps of LE u32 (128 * bw bytes/tile)
    //   bw in [33, 63]: 16 lanes x 64 steps of LE u64 (128 * bw bytes/tile)
    // Caller guarantees `idx < 1024` and `packed` has >= `128 * bw` bytes.
    if (w <= 31) {
      Val* step = u.LShr(idx, u.I64(5));
      Val* lane = u.And(idx, u.I64(31));
      Val* bp = (w == 1) ? step : u.Mul(step, u.I64(w));
      Val* word_idx = u.LShr(bp, u.I64(5));
      Val* off64 = u.And(bp, u.I64(31));
      Val* off32 = Trunc(u, off64, u.i32);
      Val* byte_off = u.Or(u.Shl(word_idx, u.I64(7)), u.Shl(lane, u.I64(2)));
      Val* w0 = tag(u.Load(u.i32, IGep(u, u.i8, packed, byte_off), 1));
      if constexpr (native_msb) {
        w0 = u.b.CreateCall(u.Intrinsic(Intr::bswap, {u.i32}), {w0});
      }
      Val* q = nullptr;
      if ((32U % w) == 0U) {
        q = u.LShr(w0, off32);
      } else {
        Val* cross = u.Ult(u.I64(32U - w), off64);
        Val* off1 = u.Sel(cross, u.Add(byte_off, u.I64(128)), byte_off);
        Val* w1 = tag(u.Load(u.i32, IGep(u, u.i8, packed, off1), 1));
        if constexpr (native_msb) {
          w1 = u.b.CreateCall(u.Intrinsic(Intr::bswap, {u.i32}), {w1});
        }
        q = u.b.CreateCall(u.Intrinsic(Intr::fshr, {u.i32}), {w1, w0, off32});
      }
      return u.Z64(u.And(q, u.I32((uint32_t{1} << w) - 1U)));
    }
    Val* step = u.LShr(idx, u.I64(4));
    Val* lane = u.And(idx, u.I64(15));
    Val* bp = u.Mul(step, u.I64(w));
    Val* word_idx = u.LShr(bp, u.I64(6));
    Val* off = u.And(bp, u.I64(63));
    Val* byte_off = u.Or(u.Shl(word_idx, u.I64(7)), u.Shl(lane, u.I64(3)));
    Val* w0 = tag(u.Load(u.i64, IGep(u, u.i8, packed, byte_off), 1));
    if constexpr (native_msb) {
      w0 = u.b.CreateCall(u.Intrinsic(Intr::bswap, {u.i64}), {w0});
    }
    Val* cross = u.Ult(u.I64(64U - w), off);
    Val* off1 = u.Sel(cross, u.Add(byte_off, u.I64(128)), byte_off);
    Val* w1 = tag(u.Load(u.i64, IGep(u, u.i8, packed, off1), 1));
    if constexpr (native_msb) {
      w1 = u.b.CreateCall(u.Intrinsic(Intr::bswap, {u.i64}), {w1});
    }
    Val* q = u.b.CreateCall(u.Intrinsic(Intr::fshr, {u.i64}), {w1, w0, off});
    return u.And(q, u.I64((uint64_t{1} << w) - 1ULL));
  }
  if (IsByteAlignedWidth(w)) {
    Ty* ty = w == 8 ? u.i8 : (w == 16 ? u.i16 : (w == 32 ? u.i32 : u.i64));
    Val* v = tag(u.LoadAt(ty, packed, idx, 1));
    if (w > 8 && msb_first != native_msb)
      v = u.b.CreateCall(u.Intrinsic(Intr::bswap, {ty}), {v});
    return w == 64 ? v : u.Z64(v);
  }
  Val* bp = u.Mul(idx, u.I64(w));
  Val *byte_pos = u.LShr(bp, u.I64(3)), *bit_off = u.And(bp, u.I64(7));
  Val* word = nullptr;
  Val* carry = nullptr;
  if (!bounds_checked) {
    word = tag(u.Load(u.i64, IGep(u, u.i8, packed, byte_pos), 1));
    if (msb_first != native_msb) {
      word = u.b.CreateCall(u.Intrinsic(Intr::bswap, {u.i64}), {word});
    }
    if (BitUnpackSafeBytes(w) > 8U) {
      Val* tail = u.Z64(tag(u.LoadAt(u.i8, packed, u.Add(byte_pos, u.I64(8)), 1,
                                     /*inbounds=*/true)));
      carry = msb_first ? u.Shl(tail, u.I64(56)) : tail;
    }
  } else {
    // A w-bit code always occupies at least ceil(w/8) bytes. Load exactly
    // that prefix, even at the end of an unpadded region. Integer widths such
    // as i24 have a three-byte store size, so use byte addressing and align 1.
    const unsigned bytes = (w + 7U) / 8U;
    auto* addr = Gep(u, u.i8, packed, byte_pos);
    word = tag(u.Load(u.b.getIntNTy(bytes * 8), addr, 1));
    if (bytes < 8) word = u.Z64(word);
    if (msb_first != native_msb) {
      word = u.b.CreateCall(u.Intrinsic(Intr::bswap, {u.i64}), {word});
    }
    if (native_msb && bytes < 8) {
      auto* pad = u.I64(64 - bytes * 8);
      word = msb_first ? u.Shl(word, pad) : u.LShr(word, pad);
    }

    // Possible starting offsets are multiples of gcd(w, 8). Only the
    // optional final byte needs clamping. When absent its bits shift out.
    if (w + 8U - std::gcd(8U, unsigned(w)) > bytes * 8) {
      auto* next = u.Add(byte_pos, u.I64(bytes));
      auto* tail = u.Z64(
          tag(u.LoadAt(u.i8, packed, u.Sel(u.Ult(next, total), next, last))));
      if (bytes < 8) {
        word =
            u.Or(word, u.Shl(tail, u.I64((msb_first ? 7 - bytes : bytes) * 8)));
      } else {
        carry = msb_first ? u.Shl(tail, u.I64(56)) : tail;
      }
    }
  }
  if (msb_first) {
    Val* aligned = carry ? u.b.CreateCall(u.Intrinsic(Intr::fshl, {u.i64}),
                                          {word, carry, bit_off})
                         : u.Shl(word, bit_off);
    return u.LShr(aligned, u.I64(64 - w));
  }
  Val* sh = carry ? u.b.CreateCall(u.Intrinsic(Intr::fshr, {u.i64}),
                                   {carry, word, bit_off})
                  : u.LShr(word, bit_off);
  return u.And(sh, u.I64((uint64_t{1} << w) - 1ULL));
}
// U4d operator core: every helper derives its integer, mask, and constant types
// from its operands, so one definition lowers a scalar lane, `<W x i64>`, and
// narrow `<W x i8/i16/i32>` groups alike.
Val* LaneC(const Val* like, uint64_t v) {
  Ty* ty = like->getType();
  if (ty->isFPOrFPVectorTy()) {
    ty = ty->getWithNewType(llvm::Type::getInt64Ty(ty->getContext()));
  }
  return llvm::ConstantInt::get(
      ty, llvm::APInt(64, v).trunc(ty->getScalarSizeInBits()));
}
Ty* LaneTy(const Val* like, Ty* elem) {
  return like->getType()->getWithNewType(elem);
}
// High 64 bits of the signed product, for a scalar or `<W x i64>` lane group.
Val* EmitSignedMulHi64(IrUnit& u, Val* a, Val* b) {
  if (const auto* vt = llvm::dyn_cast<llvm::FixedVectorType>(a->getType())) {
    return EmitSignedMulHi64Vec(u, a, b, vt->getNumElements());
  }
  Val* prod = u.Mul(SExt(u, a, u.i128), SExt(u, b, u.i128));
  return Trunc(u, u.b.CreateLShr(prod, 64), u.i64);
}
// A borrowed slice remains valid only for the current stage invocation.
static string_view StageTextView(const void* data, bool literal) noexcept {
  return literal ? LambScalar::LiteralText(static_cast<const int64_t*>(data))
                 : static_cast<const StringSlice*>(data)->View();
}

#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
#define TINYLAMB_JIT_HELPER_CC [[clang::preserve_most]]
#else
#define TINYLAMB_JIT_HELPER_CC
#endif

extern "C" TINYLAMB_JIT_HELPER_CC int32_t TinylambMemcmp(const void* lhs,
                                                         const void* rhs,
                                                         size_t len) noexcept {
  return std::memcmp(lhs, rhs, len);
}

// Cold / Tier-D fallback wrappers matching `expression/jit_runtime_bc.cpp`
// `TinylambBc*` helpers bit-for-bit (approved in #1264).
extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambSliceEq(const StringSlice* lhs, const StringSlice* rhs) noexcept {
  uint64_t l0 = 0;
  uint64_t r0 = 0;
  std::memcpy(&l0, lhs, sizeof(l0));
  std::memcpy(&r0, rhs, sizeof(r0));
  if (l0 != r0) return 0;
  const uint32_t len = lhs->length;
  if (len <= StringSlice::kInlineLimit) {
    uint64_t l1 = 0;
    uint64_t r1 = 0;
    std::memcpy(&l1, reinterpret_cast<const char*>(lhs) + 8, sizeof(l1));
    std::memcpy(&r1, reinterpret_cast<const char*>(rhs) + 8, sizeof(r1));
    return l1 == r1 ? 1ULL : 0ULL;
  }
  if (lhs->tail.ptr == nullptr || rhs->tail.ptr == nullptr) return 0ULL;
  return std::memcmp(lhs->tail.ptr + 4, rhs->tail.ptr + 4, len - 4U) == 0
             ? 1ULL
             : 0ULL;
}

// Tier-D / no-`.bc` fallback of `TinylambBcHashSlice` (P3-1b `kTupleSlice`):
// `HashBytes64` over the slice bytes, bit-identical to `ooc::HashTupleKeys`.
extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambHashSlice(const StringSlice* s, uint64_t seed) noexcept {
  return HashBytes64(s->View(), seed);
}

extern "C" TINYLAMB_JIT_HELPER_CC int32_t
TinylambSliceCmp(const StringSlice* lhs, const StringSlice* rhs) noexcept {
  const uint32_t llen = lhs->length;
  const uint32_t rlen = rhs->length;
  uint32_t lp = 0;
  uint32_t rp = 0;
  std::memcpy(&lp, lhs->prefix, 4);
  std::memcpy(&rp, rhs->prefix, 4);
  const uint32_t lbe =
      std::endian::native == std::endian::little ? __builtin_bswap32(lp) : lp;
  const uint32_t rbe =
      std::endian::native == std::endian::little ? __builtin_bswap32(rp) : rp;
  if (lbe != rbe) return lbe < rbe ? -1 : 1;
  const uint32_t min_len = llen < rlen ? llen : rlen;
  if (min_len > 4U) {
    const char* ldata =
        llen <= StringSlice::kInlineLimit ? lhs->prefix : lhs->tail.ptr;
    const char* rdata =
        rlen <= StringSlice::kInlineLimit ? rhs->prefix : rhs->tail.ptr;
    if (ldata == nullptr || rdata == nullptr) return 0;
    const int32_t c = std::memcmp(ldata + 4, rdata + 4, min_len - 4U);
    if (c != 0) return c < 0 ? -1 : 1;
  }
  return llen < rlen ? -1 : (llen > rlen ? 1 : 0);
}

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t TinylambSliceAsciiEqCi(
    const StringSlice* lhs, const StringSlice* rhs) noexcept {
  const uint32_t len = lhs->length;
  if (len != rhs->length) return 0;
  if (len == 0U) return 1;
  const char* lp =
      len <= StringSlice::kInlineLimit ? lhs->prefix : lhs->tail.ptr;
  const char* rp =
      len <= StringSlice::kInlineLimit ? rhs->prefix : rhs->tail.ptr;
  if (lp == nullptr || rp == nullptr) return 2;
  uint32_t i = 0;
  for (; i + 8U <= len; i += 8U) {
    uint64_t lw = 0;
    uint64_t rw = 0;
    std::memcpy(&lw, lp + i, sizeof(lw));
    std::memcpy(&rw, rp + i, sizeof(rw));
    if (((lw | rw) & 0x8080808080808080ULL) != 0ULL) [[unlikely]] {
      return 2;
    }
    if (AsciiToLowerWord(lw) != AsciiToLowerWord(rw)) return 0;
  }
  for (; i < len; ++i) {
    const auto lc = static_cast<unsigned char>(lp[i]);
    const auto rc = static_cast<unsigned char>(rp[i]);
    if (((lc | rc) & 0x80U) != 0U) [[unlikely]] {
      return 2;
    }
    if (AsciiToLower(static_cast<char>(lc)) !=
        AsciiToLower(static_cast<char>(rc))) {
      return 0;
    }
  }
  return 1;
}

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambProbeInInt64(const CompiledInPhysicalView* view, int64_t val) noexcept {
  using V = CompiledInPhysicalView;
  if (view == nullptr) return 3ULL;
  const uint64_t miss = view->has_null != 0ULL ? 2ULL : 0ULL;
  if (val < view->min_val || val > view->max_val) return miss;
  const uint64_t k = view->kind;
  if (k == V::kMask64) {
    const uint64_t off =
        static_cast<uint64_t>(val) - static_cast<uint64_t>(view->min_val);
    if (off >= 64ULL) return miss;
    return ((view->mask_or_count >> off) & 1ULL) != 0ULL ? 1ULL : miss;
  }
  if (k == V::kInlineInt) {
    const uint64_t n = view->mask_or_count;
    if (n > V::kMaxInlineKeys) return 3ULL;
    for (uint64_t i = 0; i < n; ++i) {
      if (view->inline_keys[i] == val) return 1ULL;
    }
    return miss;
  }
  if (k == V::kBitset) {
    if (view->bitset == nullptr) return 3ULL;
    const uint64_t off =
        static_cast<uint64_t>(val) - static_cast<uint64_t>(view->min_val);
    const uint64_t word = view->bitset[off >> 6U];
    return ((word >> (off & 63ULL)) & 1ULL) != 0ULL ? 1ULL : miss;
  }
  if (k == V::kIntHash) {
    if (view->hash_occupied == nullptr || view->hash_keys == nullptr) {
      return 3ULL;
    }
    const uint64_t mask = view->mask_or_count;
    // Matches CompiledInConstantSet::ProbeInt64 (expression/in_expression.cpp).
    uint64_t slot = Fmix64(static_cast<uint64_t>(val)) & mask;
    for (uint64_t probes = 0; probes <= mask; ++probes) {
      if (view->hash_occupied[slot] == 0U) return miss;
      if (view->hash_keys[slot] == val) return 1ULL;
      slot = (slot + 1ULL) & mask;
    }
    return miss;
  }
  return 3ULL;
}

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t TinylambDec64MulDiv(
    int64_t a, int64_t b, int64_t scale_div, int64_t* out) noexcept {
  if (scale_div <= 0 || out == nullptr) return 0;
  __extension__ using I128 = __int128;
  __extension__ using U128 = unsigned __int128;
  const I128 prod = static_cast<I128>(a) * static_cast<I128>(b);
  const bool neg = prod < 0;
  const U128 mag =
      neg ? (U128{0} - static_cast<U128>(prod)) : static_cast<U128>(prod);
  const U128 d = static_cast<U128>(scale_div);
  U128 q = mag / d;
  const U128 r = mag % d;
  if (r * 2U >= d) ++q;
  constexpr U128 kMaxPos = static_cast<U128>(INT64_MAX);
  constexpr U128 kMaxNeg = kMaxPos + 1U;
  if (neg) {
    if (q > kMaxNeg) return 0;
    *out = q == kMaxNeg ? INT64_MIN : -static_cast<int64_t>(q);
  } else {
    if (q > kMaxPos) return 0;
    *out = static_cast<int64_t>(q);
  }
  return 1;
}

extern "C" TINYLAMB_JIT_HELPER_CC int64_t
TinylambProbeIn(const CompiledInConstantSet* set, int64_t bits) noexcept {
  return set->ProbeInt64(bits);
}

extern "C" TINYLAMB_JIT_HELPER_CC int64_t TinylambProbeInSlice(
    const CompiledInConstantSet* set, const StringSlice* slice) noexcept {
  return set->ProbeString(slice->View());
}

extern "C" TINYLAMB_JIT_HELPER_CC const CompiledInPhysicalView*
TinylambInSetView(const CompiledInConstantSet* set) noexcept {
  return set ? &set->physical_view : nullptr;
}

// Conditional arms must agree on the representation of the selected value.
// A frame-relative literal cannot be exposed as a column descriptor.
extern "C" TINYLAMB_JIT_HELPER_CC const StringSlice* TinylambLiteralSlice(
    LambStageArena* arena, const void* data) noexcept {
  return arena->Borrow(StageTextView(data, true));
}

extern "C" TINYLAMB_JIT_HELPER_CC void TinylambFinishLane(
    LambStageArena* arena) noexcept {
  arena->FinishLane();
}

// Returned in two integer registers (SysV AMD64 rax:rdx, AAPCS64 x0:x1) so
// callers avoid an escaping stack out-parameter alloca (M6).
#ifdef _WIN32
#error "16-byte register-return JIT helper ABI requires SysV AMD64 or AAPCS64"
#endif
static_assert(sizeof(void*) == 8);
static_assert(sizeof(JitWordResult) == 16 &&
              std::is_standard_layout_v<JitWordResult> &&
              std::is_trivially_copyable_v<JitWordResult>);
static_assert(sizeof(JitPtrResult) == 16 &&
              std::is_standard_layout_v<JitPtrResult> &&
              std::is_trivially_copyable_v<JitPtrResult>);

// E18: prologue-only packer for un-derived kFrameSlot slice literals
// (`{int64_t len, bytes...}`) into 16B zero-padded StringSlice words `{w0,w1}`.
// Caller validates `0 <= len <= UINT32_MAX` before calling.
extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambPackSliceHeader(const int64_t* body) noexcept {
  if (!body) return {0, 0};
  const int64_t raw_len = body[0];
  if (raw_len < 0 || U64(raw_len) > UINT32_MAX) {
    return {0, 0};
  }
  const auto len = static_cast<uint32_t>(raw_len);
  const char* data = reinterpret_cast<const char*>(body + 1);
  uint64_t w0 = 0;
  uint64_t w1 = 0;
  if (len <= StringSlice::kInlineLimit) {
    const StringSlice s = StringSlice::MakeInline({data, len});
    std::memcpy(&w0, &s, sizeof(w0));
    std::memcpy(&w1, reinterpret_cast<const char*>(&s) + 8, sizeof(w1));
  } else {
    const StringSlice s = StringSlice::MakePointer(data, len);
    std::memcpy(&w0, &s, sizeof(w0));
  }
  return {w0, w1};
}

// E18: sparse cold >12B / prefix-tied StringSlice lane comparator called only
// when `cand_mask != 0`. Keeps live SIMD/k-mask state out of the cold block
// and preserves pure pointer provenance (`lhs_base`/`rhs_base` are typed
// `StringSlice*` or `{int64_t len, bytes...}` literal descriptors).
extern "C" TINYLAMB_JIT_HELPER_CC uint64_t TinylambCompareSliceMask(
    uint64_t cand_mask, const void* lhs_base, const void* rhs_base,
    uint64_t lane_base, uint64_t op_and_flags) noexcept {
  const auto op = static_cast<BO>(op_and_flags & 0xFFFFU);
  const bool lhs_lit = (op_and_flags & (uint64_t{1} << 16U)) != 0ULL;
  const bool rhs_lit = (op_and_flags & (uint64_t{1} << 17U)) != 0ULL;
  const string_view l_lit =
      lhs_lit ? StageTextView(lhs_base, true) : string_view{};
  const string_view r_lit =
      rhs_lit ? StageTextView(rhs_base, true) : string_view{};
  const auto* l_arr =
      lhs_lit ? nullptr : static_cast<const StringSlice*>(lhs_base);
  const auto* r_arr =
      rhs_lit ? nullptr : static_cast<const StringSlice*>(rhs_base);
  uint64_t result = 0;
  while (cand_mask != 0ULL) {
    const unsigned j = static_cast<unsigned>(std::countr_zero(cand_mask));
    cand_mask &= cand_mask - 1ULL;
    const string_view lv = lhs_lit ? l_lit : l_arr[lane_base + j].View();
    const string_view rv = rhs_lit ? r_lit : r_arr[lane_base + j].View();
    bool hit = false;
    if (op == BO::kEquals) {
      hit = lv.size() == rv.size() &&
            (lv.size() <= 4U ||
             std::memcmp(lv.data() + 4U, rv.data() + 4U, lv.size() - 4U) == 0);
    } else {
      const size_t n = std::min(lv.size(), rv.size());
      const int cmp =
          n <= 4U ? 0 : std::memcmp(lv.data() + 4U, rv.data() + 4U, n - 4U);
      const int ord =
          cmp != 0
              ? cmp
              : (lv.size() < rv.size() ? -1 : (lv.size() > rv.size() ? 1 : 0));
      switch (op) {
        case BO::kLessThan:
          hit = ord < 0;
          break;
        case BO::kLessThanEquals:
          hit = ord <= 0;
          break;
        case BO::kGreaterThan:
          hit = ord > 0;
          break;
        case BO::kGreaterThanEquals:
          hit = ord >= 0;
          break;
        default:
          break;
      }
    }
    if (hit) result |= uint64_t{1} << j;
  }
  return result;
}

namespace {
uint64_t ArenaStatusToTag(const Status& status, LambStageArena* record_arena) {
  if (!MustAbortEvaluation(status) &&
      status.GetCode() != StatusCode::kCorrupt) {
    return 1;
  }
  if (record_arena != nullptr) record_arena->RecordFailure(status.GetCode());
  return 2;
}
template <typename Fn>
JitPtrResult RunArenaPtrHelper(LambStageArena* arena, Fn&& fn) noexcept {
  try {
    return fn();
  } catch (const std::bad_alloc&) {
    arena->RecordFailure(StatusCode::kMemoryLimitExceeded);
    return {nullptr, 2};
  } catch (...) {
    return {nullptr, 2};
  }
}
JitPtrResult FinishConcatMany(LambStageArena* arena,
                              span<const string_view> parts) {
  if (const StringSlice* out = arena->ConcatMany(parts)) return {out, 0};
  return {nullptr, ArenaStatusToTag(arena->GetStatus(), nullptr)};
}
}  // namespace

// One ABI for all variable-length text results. A catchable SQL error
// is distinct from a failed invocation, even inside a recovery arm.
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambTextResult(LambStageArena* arena, uint32_t operation, uint32_t flags,
                   const void* data, const void* rhs, int64_t arg,
                   int64_t length, const void* replacement) noexcept {
  return RunArenaPtrHelper(arena, [&]() -> JitPtrResult {
    const auto id = static_cast<ScalarFunctionId>(operation);
    const auto input = StageTextView(data, flags & 1);
    const auto second =
        rhs ? optional{StageTextView(rhs, flags & 2)} : std::nullopt;
    // Frame literals have no StringSlice descriptor to lend.
    if (id == SF::kConcat && second) {
      if (second->empty() && !(flags & 1)) return {data, 0};
      if (input.empty() && !(flags & 2)) return {rhs, 0};
    }
    auto result = arena->TextResult(
        id, flags & 4, input, second, arg,
        flags & 8 ? optional<int64_t>(length) : std::nullopt,
        replacement ? optional{StageTextView(replacement, flags & 16)}
                    : std::nullopt);
    if (!result.HasValue()) {
      return {nullptr, ArenaStatusToTag(result.GetStatus(), arena)};
    }
    return result.Value() ? JitPtrResult{result.Value(), 0}
                          : JitPtrResult{nullptr, 3};
  });
}

// E12: fused 3-way CONCAT with single-pass length sum + 1 arena alloc +
// direct writes (preserving kTooBigData).
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambConcat3(LambStageArena* arena, uint32_t flags, const void* a,
                const void* b, const void* c) noexcept {
  return RunArenaPtrHelper(arena, [&]() -> JitPtrResult {
    const string_view parts[3] = {StageTextView(a, flags & 1U),
                                  StageTextView(b, flags & 2U),
                                  StageTextView(c, flags & 4U)};
    return FinishConcatMany(arena, parts);
  });
}

// E12: N-ary CONCAT (arity >= 4) with single-pass length sum + 1 arena alloc +
// direct writes via LambStageArena::ConcatMany (preserving kTooBigData).
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambConcatN(LambStageArena* arena, uint32_t arity, const uint8_t* lit_flags,
                const void* const* ptrs) noexcept {
  return RunArenaPtrHelper(arena, [&]() -> JitPtrResult {
    array<string_view, 16> small_parts;
    vector<string_view> big_parts;
    string_view* dst = small_parts.data();
    if (arity > small_parts.size()) {
      big_parts.resize(arity);
      dst = big_parts.data();
    }
    for (uint32_t i = 0; i < arity; ++i) {
      dst[i] = StageTextView(ptrs[i], lit_flags[i] != 0U);
    }
    return FinishConcatMany(arena, {dst, arity});
  });
}

namespace {
// Direct unsigned-byte relational comparison matching CompareUncollatedSlice
// (std::string_view delegates to std::char_traits<char>::compare / memcmp,
// preserving embedded NULs and unsigned UTF-8 byte order) without StatusOr or
// try/catch overhead.
uint64_t CompareTextOrdered(BO op, uint32_t literal_mask, const void* lhs,
                            const void* rhs) noexcept {
  const string_view left = StageTextView(lhs, (literal_mask & 1u) != 0u);
  const string_view right = StageTextView(rhs, (literal_mask & 2u) != 0u);
  switch (op) {
    case BO::kEquals:
      return left == right ? 1u : 0u;
    case BO::kNotEquals:
      return left != right ? 1u : 0u;
    case BO::kLessThan:
      return left < right ? 1u : 0u;
    case BO::kLessThanEquals:
      return left <= right ? 1u : 0u;
    case BO::kGreaterThan:
      return left > right ? 1u : 0u;
    case BO::kGreaterThanEquals:
      return left >= right ? 1u : 0u;
    default:
      return 2u;
  }
}
}  // namespace

// Bits 0..15 hold the BinaryOperation and bits 16..31 hold literal_mask
// (bits 0 and 1 distinguish frame-relative text from borrowed column slices).
// Packed into one u32 so TinylambCompareText takes only 3 register arguments.
// 0/1 are results, 2 requests ordered replay, and 3 is a SQL error that the
// enclosing expression may handle.
extern "C" TINYLAMB_JIT_HELPER_CC uint64_t TinylambCompareTextOrd(
    uint32_t op_and_mask, const void* lhs, const void* rhs) noexcept {
  return CompareTextOrdered(static_cast<BO>(op_and_mask & 0xffffu),
                            op_and_mask >> 16, lhs, rhs);
}

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t TinylambCompareText(
    uint32_t op_and_mask, const void* lhs, const void* rhs) noexcept {
  const auto op = static_cast<BO>(op_and_mask & 0xffffu);
  const uint32_t literal_mask = op_and_mask >> 16;
  if (IsComparison(op)) {
    return CompareTextOrdered(op, literal_mask, lhs, rhs);
  }
  try {
    auto result =
        CompareUncollatedSlice(op, false, StageTextView(lhs, literal_mask & 1),
                               StageTextView(rhs, literal_mask & 2));
    if (!result.HasValue()) return 3;
    if (!result.Value().IsNull()) return result.Value().Truthy();
  } catch (...) {
    // Exceptions cannot cross the JIT boundary.
  }
  return 2;
}

// E15: exact overflow-free, poison-free unsigned-subtract range predicate for
// all four open/closed bound combinations on scalar `i64` or vector `<W x i64>`
// (no `nsw`/`nuw`; `lo`/`hi` are non-NULL literal leaves).
Val* EmitInRangeCmp(IrUnit& u, Val* x, Val* lo, Val* hi, uint8_t flags,
                    Val* one, bool is_unsigned) {
  const bool lo_inc = (flags & LambScalar::kInRangeLoInclusive) != 0;
  const bool hi_inc = (flags & LambScalar::kInRangeHiInclusive) != 0;
  Val* span = u.Sub(hi, lo);
  if (lo_inc && hi_inc) {
    return u.And(is_unsigned ? u.Ule(lo, hi) : u.b.CreateICmpSLE(lo, hi),
                 u.Ule(u.Sub(x, lo), span));
  }
  Val* ordered = is_unsigned ? u.Ult(lo, hi) : u.Slt(lo, hi);
  if (lo_inc) {
    return u.And(ordered, u.Ult(u.Sub(x, lo), span));
  }
  if (hi_inc) {
    return u.And(ordered, u.Ult(u.Sub(hi, x), span));
  }
  return u.And(ordered, u.Ult(u.Sub(x, u.Add(lo, one)), u.Sub(span, one)));
}

// M9: target-specialized SIMD lane compaction into `dst_base[cursor..)`.
// Callers guarantee `cursor + width <= cap` (all dense SIMD chunks process
// multiples of 64 rows where `cursor <= lane_base` and `lane_base + width <=
// full_end <= count`), so width-wide trailing overwrites stay strictly within
// the destination buffer. Dispatches to AVX-512 `vpcompress{d,q}` + unaligned
// store, AVX2 `vpermilvar.ps` (i32x4) / `vpermd` (i32x8, i64x4) LUT, portable
// 2-lane branchless select+store (NEON / SSE2 `W=2`), or `cttz` fallback.
void EmitCompressStore(IrUnit& u, LFn* fn, Val* vec, Val* dst_base, Val* cursor,
                       Val* mask, unsigned width, bool is_64,
                       string_view target_features, llvm::MDNode* scope,
                       llvm::MDNode* noalias) {
  const unsigned elem_bytes = is_64 ? 8U : 4U;
  Ty* elem_ty = is_64 ? u.i64 : u.i32;
  Val* dst_ptr = IGep(u, elem_ty, dst_base, cursor);
#if defined(__x86_64__) || defined(_M_X64)
  const auto has_feat = [&](string_view f) {
    return target_features.find(f) != string_view::npos;
  };
  const bool has_avx512f = has_feat("+avx512f");
  const bool has_avx512vl = has_feat("+avx512vl");
  if (has_avx512f && ((is_64 ? width == 8U : width == 16U) || has_avx512vl) &&
      ((!is_64 && width >= 4U) || (is_64 && width >= 2U))) {
    // Register-dest `vpcompress{d,q} reg{k1}{z}, reg` + unaligned vector store
    // avoids memory-dest `vpcompress` microcode stalls on Ice Lake-class CPUs.
    Val* comp = u.b.CreateCall(
        u.Intrinsic(Intr::x86_avx512_mask_compress, {vec->getType()}),
        {vec, llvm::Constant::getNullValue(vec->getType()), mask});
    auto* st = u.b.CreateStore(comp, dst_ptr);
    st->setAlignment(llvm::Align(elem_bytes));
    TagAlias(st, scope, noalias);
    return;
  }
#else
  (void)target_features;
#endif
  if (width == 2U) {
    Val* m0 = u.b.CreateExtractElement(mask, u.I32(0));
    Val* e0 = u.b.CreateExtractElement(vec, u.I32(0));
    Val* e1 = u.b.CreateExtractElement(vec, u.I32(1));
    auto* st0 = u.b.CreateStore(u.Sel(m0, e0, e1), dst_ptr);
    st0->setAlignment(llvm::Align(elem_bytes));
    TagAlias(st0, scope, noalias);
    auto* st1 = u.b.CreateStore(
        e1, IGep(u, elem_ty, dst_base, u.Add(cursor, u.I64(1))));
    st1->setAlignment(llvm::Align(elem_bytes));
    TagAlias(st1, scope, noalias);
    return;
  }
  Ty* mask_int_ty = u.b.getIntNTy(width);
  Val* mask64 = u.Z64(BCast(u, mask, mask_int_ty));
#if defined(__x86_64__) || defined(_M_X64)
  auto get_lut_gv = [&](const char* name, auto&& data) {
    if (auto* existing = fn->getParent()->getGlobalVariable(name, true)) {
      return existing;
    }
    return EmitConstArrayGlobal(u, name, llvm::ArrayRef(data), 16U);
  };
  if (has_feat("+avx2") &&
      ((!is_64 && (width == 4U || width == 8U)) || (is_64 && width == 4U))) {
    auto store_al = [&](Val* v, unsigned al) {
      auto* st = u.b.CreateAlignedStore(v, dst_ptr, llvm::Align(al));
      TagAlias(st, scope, noalias);
    };
    if (!is_64 && width == 4U) {
      array<uint32_t, 16 * 4> lut{};
      for (unsigned m = 0; m < 16; ++m) {
        unsigned p = 0;
        for (unsigned j = 0; j < 4; ++j)
          if (m & (1U << j)) lut[m * 4 + p++] = j;
      }
      auto* gv = get_lut_gv("lamb.m9.i32.lut4", lut);
      Ty* v4i32 = VecTy(u.i32, 4);
      Ty* v4f32 = VecTy(u.b.getFloatTy(), 4);
      auto* idx32 = u.b.CreateAlignedLoad(
          v4i32, IGep(u, u.i32, gv, u.Shl(mask64, u.I64(2))), llvm::Align(16));
      Val* perm = u.b.CreateCall(u.Intrinsic(Intr::x86_avx_vpermilvar_ps, {}),
                                 {BCast(u, vec, v4f32), idx32});
      store_al(BCast(u, perm, v4i32), 4);
      return;
    }
    Ty* v8i32 = VecTy(u.i32, 8);
    if (!is_64) {
      array<uint8_t, 256 * 8> lut{};
      for (unsigned m = 0; m < 256; ++m) {
        unsigned p = 0;
        for (unsigned j = 0; j < 8; ++j)
          if (m & (1U << j)) lut[m * 8 + p++] = static_cast<uint8_t>(j);
      }
      auto* gv = get_lut_gv("lamb.m9.i32.lut8", lut);
      Ty* v8i8 = VecTy(u.i8, 8);
      auto* idx8 = u.b.CreateAlignedLoad(
          v8i8, IGep(u, u.i8, gv, u.Shl(mask64, u.I64(3))), llvm::Align(8));
      store_al(u.b.CreateCall(u.Intrinsic(Intr::x86_avx2_permd, {}),
                              {vec, ZExt(u, idx8, v8i32)}),
               4);
    } else {
      array<uint32_t, 16 * 8> lut{};
      for (unsigned m = 0; m < 16; ++m) {
        unsigned p = 0;
        for (unsigned j = 0; j < 4; ++j) {
          if (m & (1U << j)) {
            lut[m * 8 + p * 2] = j * 2;
            lut[m * 8 + p * 2 + 1] = j * 2 + 1;
            ++p;
          }
        }
      }
      auto* gv = get_lut_gv("lamb.m9.i64.lut4", lut);
      auto* idx32 = u.b.CreateAlignedLoad(
          v8i32, IGep(u, u.i32, gv, u.Shl(mask64, u.I64(3))), llvm::Align(16));
      store_al(u.b.CreateCall(u.Intrinsic(Intr::x86_avx2_permd, {}),
                              {BCast(u, vec, v8i32), idx32}),
               8);
    }
    return;
  }
#endif
  BB* pre = CurBB(u);
  BB* hdr = u.BB(fn, "m9.h");
  BB* body = u.BB(fn, "m9.b");
  BB* done = u.BB(fn, "m9.d");
  Br(u, hdr);
  SetIP(u, hdr);
  auto* m_phi = u.b.CreatePHI(u.i64, 2, "m9.m");
  auto* c_phi = u.b.CreatePHI(u.i64, 2, "m9.c");
  m_phi->addIncoming(mask64, pre);
  c_phi->addIncoming(cursor, pre);
  CBr(u, u.Ne(m_phi, u.I64(0)), body, done);
  SetIP(u, body);
  Val* bit =
      u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}), {m_phi, BTrue(u)});
  Val* ev = u.b.CreateExtractElement(vec, Trunc(u, bit, u.i32));
  auto* st = u.b.CreateStore(ev, IGep(u, elem_ty, dst_base, c_phi));
  st->setAlignment(llvm::Align(elem_bytes));
  TagAlias(st, scope, noalias);
  m_phi->addIncoming(u.And(m_phi, u.Sub(m_phi, u.I64(1))), body);
  c_phi->addIncoming(u.b.CreateAdd(c_phi, u.I64(1), "", true, false), body);
  Br(u, hdr);
  SetIP(u, done);
}

Val* EmitHorizontalExtreme(IrUnit& u, JitStageAggKind kind, Val* v,
                           unsigned width) {
  auto at = [&](unsigned k) {
    return width > 1U ? u.b.CreateExtractElement(v, u.I64(k)) : v;
  };
  const bool is_fp = AggStateLayout::IsDoubleExtreme(kind);
  const bool is_min = kind == Agg::kMinInt64 || kind == Agg::kMinDouble;
  Val* best = at(0);
  for (unsigned k = 1; k < width; ++k) {
    Val* x = at(k);
    Val* better = is_fp ? (is_min ? u.b.CreateFCmpOLT(x, best)
                                  : u.b.CreateFCmpOGT(x, best))
                        : (is_min ? u.Slt(x, best) : u.Sgt(x, best));
    best = u.Sel(better, x, best);
  }
  return best;
}

// Exact signed high 64 bits of `a * b` on `<W x i64>` via four unsigned
// 32x32->64 products plus Hacker's Delight §8-2 signed correction. Avoids
// `<W x i128>` multiplies, which LLVM scalarizes on x86-64 into per-lane
// `vpextrq`/`mulxq`/`imulq`/`vmovq` sequences with heavy GPR spilling and
// backend compile bloat (lowers to `vpmuludq` on AVX2/AVX-512, `umull` on
// NEON).
Val* EmitSignedMulHi64Vec(IrUnit& u, Val* a, Val* b, unsigned width) {
  auto splat = [&](uint64_t c) { return Splat(u, width, u.I64(c)); };
  Val* lo_mask = splat(0xFFFFFFFFULL);
  Val* s32 = splat(32);
  Val* s63 = splat(63);
  Val* a_lo = u.And(a, lo_mask);
  Val* a_hi = u.LShr(a, s32);
  Val* b_lo = u.And(b, lo_mask);
  Val* b_hi = u.LShr(b, s32);
  Val* p00 = u.Mul(a_lo, b_lo);
  Val* p01 = u.Mul(a_lo, b_hi);
  Val* p10 = u.Mul(a_hi, b_lo);
  Val* p11 = u.Mul(a_hi, b_hi);
  Val* mid =
      u.Add(u.Add(u.LShr(p00, s32), u.And(p01, lo_mask)), u.And(p10, lo_mask));
  Val* uhi = u.Add(u.Add(p11, u.LShr(p01, s32)),
                   u.Add(u.LShr(p10, s32), u.LShr(mid, s32)));
  Val* a_neg = u.And(AShr(u, a, s63), b);
  Val* b_neg = u.And(AShr(u, b, s63), a);
  return u.Sub(u.Sub(uhi, a_neg), b_neg);
}

// Fixed-width calls return a tag separately from the result word. No bit
// pattern (including -1 or -2) is reserved. Only SQL failures are catchable.
// Without an arena, rejecting the private batch requests ordered replay.
template <class Invoke>
JitWordResult FixedResult(ValueType expected, LambStageArena* arena,
                          Invoke&& invoke,
                          Numeric128* out_slot = nullptr) noexcept {
  auto reject = [arena](StatusCode code) -> JitWordResult {
    if (arena) arena->RecordFailure(code);
    return {0, 2};
  };
  try {
    auto result = invoke();
    if (!result.HasValue()) {
      const auto& status = result.GetStatus();
      if (MustAbortEvaluation(status) ||
          status.GetCode() == StatusCode::kCorrupt)
        return reject(status.GetCode());
      return {0, 1};
    }
    const auto& value = result.Value();
    if (value.IsNull()) return {0, 3};
    if (value.type != expected) return reject(StatusCode::kCorrupt);
    if (expected == VT::kNumeric) {
      if (out_slot != nullptr) {
        *out_slot = value.AsNumeric();
        return {0, 0};
      }
      const auto* stored = arena->StoreNumeric(value.AsNumeric());
      if (!stored) return {0, 2};
      return {std::bit_cast<uint64_t>(stored), 0};
    }
    if (expected == VT::kDouble)
      return {std::bit_cast<uint64_t>(value.value.double_value), 0};
    if (expected == VT::kDate)
      return {std::bit_cast<uint64_t>(value.DateDays()), 0};
    if (expected == VT::kTime)
      return {std::bit_cast<uint64_t>(value.AsTimeNanos()), 0};
    if (expected == VT::kInt64)
      return {std::bit_cast<uint64_t>(value.value.int_value), 0};
    return reject(StatusCode::kCorrupt);
  } catch (const std::bad_alloc&) {
    return reject(StatusCode::kMemoryLimitExceeded);
  } catch (...) {
    return {0, 2};
  }
}

// Text casts carry a type byte and a 16-bit decimal spec. Numeric
// operations carry three type bytes. Both reserve bit 24 for BOOL.

extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambCastScalarText(const void* data, uint32_t literal, uint32_t target,
                       LambStageArena* arena) noexcept {
  const auto type = static_cast<ValueType>(target & 255);
  return FixedResult(type, arena, [&] {
    return TryCastScalarText(StageTextView(data, literal), type,
                             NumericCastSpec::Decode((target >> 8) & 0xffff),
                             target & kPredicateCast);
  });
}

extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambCastScalarTextNumeric(const void* data, uint32_t literal,
                              uint32_t target, LambStageArena* arena) noexcept {
  if (arena == nullptr) return {nullptr, 2};
  const JitWordResult r = TinylambCastScalarText(data, literal, target, arena);
  return {std::bit_cast<const void*>(r.bits), r.tag};
}

// Formats signed INT64, DOUBLE, or DATE into an arena-owned StringSlice,
// matching CastToVarChar in expression/cast_expression.cpp byte-for-byte.
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult TinylambCastScalarToText(
    LambStageArena* arena, uint32_t src_type, int64_t bits) noexcept {
  if (arena == nullptr) return {nullptr, 2};
  return RunArenaPtrHelper(arena, [&]() -> JitPtrResult {
    char stack_buf[64];
    string owned;
    string_view sv;
    switch (static_cast<ValueType>(src_type)) {
      case VT::kInt64: {
        const auto [ptr, ec] =
            std::to_chars(stack_buf, stack_buf + sizeof(stack_buf), bits);
        if (ec == std::errc{}) {
          sv = {stack_buf, static_cast<size_t>(ptr - stack_buf)};
        } else {
          owned = IntegerToString(bits);
          sv = owned;
        }
        break;
      }
      case VT::kDouble: {
        const double d = std::bit_cast<double>(bits);
        if (std::isnan(d)) {
          sv = "nan";
        } else if (std::isinf(d)) {
          sv = d > 0.0 ? "inf" : "-inf";
        } else {
          const double norm = d == 0.0 ? 0.0 : d;
          const auto [ptr, ec] =
              std::to_chars(stack_buf, stack_buf + sizeof(stack_buf), norm);
          if (ec == std::errc{}) {
            sv = {stack_buf, static_cast<size_t>(ptr - stack_buf)};
          } else {
            owned = FormatDoubleShortest(norm);
            sv = owned;
          }
        }
        break;
      }
      case VT::kDate: {
        StatusOr<string> formatted = TryFormatDateDays(bits);
        if (!formatted.HasValue()) {
          return {nullptr, ArenaStatusToTag(formatted.GetStatus(), arena)};
        }
        owned = formatted.MoveValue();
        sv = owned;
        break;
      }
      default:
        arena->RecordFailure(StatusCode::kCorrupt);
        return {nullptr, 2};
    }
    return FinishConcatMany(arena, span<const string_view>(&sv, 1));
  });
}

// Low three bytes encode the first two arguments and result. Builtins
// use the remaining byte for the optional third argument.
// Zero-allocation leaf read for boxed Value[] kNumeric columns: returns a
// direct pointer to the cell's inline ValueStorage ({hi@0, lo@8, scale@16},
// alive for the entire RunStage call), or nullptr after recording kCorrupt.
extern "C" TINYLAMB_JIT_HELPER_CC const void* TinylambReadNumericLeaf(
    LambStageArena* arena, const void* base, uint64_t index) noexcept {
  static_assert(offsetof(Value::ValueStorage, numeric_bits) == 0);
  static_assert(offsetof(Value::ValueStorage::NumericBits, hi) == 0);
  static_assert(offsetof(Value::ValueStorage::NumericBits, lo) == 8);
  static_assert(offsetof(Value::ValueStorage, numeric_scale) == 16);
  const auto& cell = static_cast<const Value*>(base)[index];
  if (!cell.IsNumeric()) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return nullptr;
  }
  return &cell.value;
}

// Cold register-arg fallback for Numeric128 -> double when |unscaled| > 2^53
// or scale > 22.
extern "C" TINYLAMB_JIT_HELPER_CC double TinylambNumericToDouble(
    int64_t hi, uint64_t lo, uint64_t scale) noexcept {
  if (scale > Numeric128::kMaxScale) return 0.0;
  return Numeric128::FromRaw(hi, lo, static_cast<uint8_t>(scale)).ToDouble();
}

// Cold register-arg tie-breaker for exact Numeric128 vs double comparison
// when round_to_double(num) == d.
extern "C" TINYLAMB_JIT_HELPER_CC int64_t TinylambNumericCmpDouble(
    int64_t hi, uint64_t lo, uint64_t scale, double d) noexcept {
  if (scale > Numeric128::kMaxScale) return 0;
  return Numeric128::FromRaw(hi, lo, static_cast<uint8_t>(scale))
      .CompareWithDouble(d);
}

// Stores a register-resident Numeric128 triple {hi, lo, scale} into the batch
// arena when it escapes as a stage output (or records kCorrupt if `scale >
// 38`).
extern "C" TINYLAMB_JIT_HELPER_CC const Numeric128* TinylambStoreNumericParts(
    LambStageArena* arena, int64_t hi, uint64_t lo, uint64_t scale) noexcept {
  if (scale > Numeric128::kMaxScale) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return nullptr;
  }
  return arena->StoreNumeric(
      Numeric128::FromRaw(hi, lo, static_cast<uint8_t>(scale)));
}

// E10: exact prologue reduction of `Dec64(col_scale) <op> Numeric128(lit)` to
// a single signed int64_t threshold or constant boolean for <W x i64> SIMD.

[[nodiscard]] JitWordResult PrepareDec64CmpExact(int64_t hi, uint64_t lo,
                                                 uint64_t lit_scale,
                                                 uint64_t col_scale,
                                                 BO op) noexcept {
  if (lit_scale > Numeric128::kMaxScale || col_scale > Numeric128::kMaxScale) {
    return {0, kDec64CmpInvalid};
  }
  const __int128 l_int =
      (static_cast<__int128>(hi) << 64) | static_cast<__uint128_t>(lo);
  constexpr __int128 kI64Min128 = std::numeric_limits<int64_t>::min();
  constexpr __int128 kI64Max128 = std::numeric_limits<int64_t>::max();
  auto pow10_u128 = [](uint64_t exp) noexcept {
    __uint128_t v = 1;
    for (uint64_t k = 0; k < exp; ++k) v *= 10;
    return v;
  };
  bool exact = true;
  int dir = 0;
  int64_t q = 0;
  auto assign_i64 = [&](__int128 v) noexcept {
    if (v > kI64Max128)
      dir = 1;
    else if (v < kI64Min128)
      dir = -1;
    else
      q = static_cast<int64_t>(v);
  };
  if (lit_scale <= col_scale) {
    const uint64_t diff = col_scale - lit_scale;
    if (l_int == 0) {
      q = 0;
    } else if (diff > 18) {
      dir = l_int > 0 ? 1 : -1;
    } else if (l_int > kI64Max128 || l_int < kI64Min128) {
      assign_i64(l_int);
    } else {
      assign_i64(l_int * static_cast<__int128>(pow10_u128(diff)));
    }
  } else {
    const auto p = static_cast<__int128>(pow10_u128(lit_scale - col_scale));
    __int128 q128 = l_int / p;
    __int128 r128 = l_int % p;
    if (r128 < 0) {
      q128 -= 1;
      r128 += p;
    }
    exact = (r128 == 0);
    assign_i64(q128);
  }
  const BO cmp_op = LambScalar::IsDistinct(op) ? BO::kEquals : op;
  if (cmp_op == BO::kEquals || cmp_op == BO::kNotEquals) {
    const bool eq = cmp_op == BO::kEquals;
    return (dir == 0 && exact)
               ? JitWordResult{U64(q), eq ? kDec64CmpEq : kDec64CmpNe}
               : JitWordResult{0,
                               eq ? kDec64CmpAlwaysFalse : kDec64CmpAlwaysTrue};
  }
  const bool want_gt =
      cmp_op == BO::kGreaterThan || cmp_op == BO::kGreaterThanEquals;
  const bool strict_le =
      cmp_op == BO::kLessThan || cmp_op == BO::kGreaterThanEquals;
  uint64_t mode = kDec64CmpAlwaysFalse;
  int64_t bound = 0;
  if (dir > 0) {
    mode = kDec64CmpAlwaysTrue;
  } else if (dir == 0) {
    if (!exact || !strict_le) {
      mode = kDec64CmpLe;
      bound = q;
    } else if (q != kI64Min) {
      mode = kDec64CmpLe;
      bound = q - 1;
    }
  }
  if (want_gt) {
    mode = mode == kDec64CmpAlwaysTrue    ? kDec64CmpAlwaysFalse
           : mode == kDec64CmpAlwaysFalse ? kDec64CmpAlwaysTrue
                                          : kDec64CmpGt;
  }
  return {U64(bound), mode};
}

extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambPrepareDec64Cmp(const int64_t* literals, uint64_t slot,
                        uint64_t col_scale, uint32_t op) noexcept {
  const int64_t off = literals[slot];
  if (off < 0) return {0, kDec64CmpInvalid};
  const int64_t* body = literals + off;
  return PrepareDec64CmpExact(body[0], std::bit_cast<uint64_t>(body[1]),
                              std::bit_cast<uint64_t>(body[2]), col_scale,
                              static_cast<BO>(op));
}

extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambPrepareDec64CmpParts(int64_t hi, uint64_t lo, uint64_t lit_scale,
                             uint64_t col_scale, uint32_t op) noexcept {
  return PrepareDec64CmpExact(hi, lo, lit_scale, col_scale,
                              static_cast<BO>(op));
}

JitWordResult TinylambNumericOpImpl(uint32_t tags, uint32_t signature,
                                    uint64_t lhs, uint64_t rhs,
                                    uint64_t lhs_null, uint64_t rhs_null,
                                    LambStageArena* arena,
                                    Numeric128* out_slot) noexcept {
  using enum LambScalar::Kind;
  const auto kind = static_cast<LambScalar::Kind>(tags & 255);
  const auto op = tags >> 8;
  const auto first = static_cast<ValueType>(signature & 255);
  const auto second = static_cast<ValueType>((signature >> 8) & 255);
  const auto result = static_cast<ValueType>((signature >> 16) & 255);
  LambScalar::Inst inst(kind, 0, LambScalar::IsCast(kind) ? op : 0, {}, result);
  inst.predicate_result = signature & kPredicateCast;
  if (kind == kBinary) inst.op = static_cast<BinaryOperation>(op);
  if (kind == kUnary) inst.unary = static_cast<UnaryOperation>(op);
  if (kind == kCallBuiltin) {
    inst.builtin = static_cast<ScalarFunctionId>(op);
    inst.arity = second == VT::kNull ? 1 : 2;
  }
  auto read = [](ValueType type, uint64_t word, bool missing) {
    if (missing || type == VT::kNull) return Value();
    if (type == VT::kNumeric)
      return Value::Numeric(*std::bit_cast<const Numeric128*>(word));
    return LambScalar::FixedValue(type, std::bit_cast<int64_t>(word));
  };
  return FixedResult(
      result, arena,
      [&] {
        const auto a = read(first, lhs, lhs_null);
        return EvaluateLambNumeric(inst, a, read(second, rhs, rhs_null));
      },
      out_slot);
}

JitWordResult TinylambNumericOpRegsImpl(uint64_t meta, int64_t l_hi,
                                        uint64_t l_lo, int64_t r_hi,
                                        uint64_t r_lo, LambStageArena* arena,
                                        bool want_ptr_result) noexcept {
  const auto raw_tags = static_cast<uint32_t>(meta);
  const uint32_t tags = raw_tags & 0xffffu;
  const uint64_t l_scale = (raw_tags >> 16) & 0x3fu;
  const uint64_t lhs_null = (raw_tags >> 24) & 1u;
  const uint64_t rhs_null = (raw_tags >> 25) & 1u;
  const uint64_t r_scale = (raw_tags >> 26) & 0x3fu;
  const auto signature = static_cast<uint32_t>(meta >> 32);
  const auto first = static_cast<ValueType>(signature & 255);
  const auto second = static_cast<ValueType>((signature >> 8) & 255);
  const auto result = static_cast<ValueType>((signature >> 16) & 255);
  if ((result == VT::kNumeric) != want_ptr_result) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return {0, 2};
  }
  if ((first == VT::kNumeric && !lhs_null && l_scale > Numeric128::kMaxScale) ||
      (second == VT::kNumeric && !rhs_null &&
       r_scale > Numeric128::kMaxScale)) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return {0, 2};
  }
  Numeric128 l_num{};
  Numeric128 r_num{};
  uint64_t lhs_word = l_lo;
  uint64_t rhs_word = r_lo;
  if (!lhs_null && first == VT::kNumeric) {
    l_num = Numeric128::FromRaw(l_hi, l_lo, static_cast<uint8_t>(l_scale));
    lhs_word = std::bit_cast<uint64_t>(&l_num);
  }
  if (!rhs_null && second == VT::kNumeric) {
    r_num = Numeric128::FromRaw(r_hi, r_lo, static_cast<uint8_t>(r_scale));
    rhs_word = std::bit_cast<uint64_t>(&r_num);
  }
  return TinylambNumericOpImpl(tags, signature, lhs_word, rhs_word, lhs_null,
                               rhs_null, arena, nullptr);
}

// Register-ABI sibling replacing TinylambNumericOpPtr (DI-12): passes both
// Numeric128 operands as {hi, lo} GPR pairs with scales packed in `meta`
// (bits 16..21 = l_scale, bits 26..31 = r_scale), eliminating 3x
// `alloca [24 x i8]` stack slots on hot numeric stages.
extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambNumericOpRegs(uint64_t meta, int64_t l_hi, uint64_t l_lo, int64_t r_hi,
                      uint64_t r_lo, LambStageArena* arena) noexcept {
  return TinylambNumericOpRegsImpl(meta, l_hi, l_lo, r_hi, r_lo, arena,
                                   /*want_ptr_result=*/false);
}

// Pointer-returning sibling for cold numeric-returning fallback ops (returns
// {ptr, code} in %rax:%rdx with zero `inttoptr` and zero stack out-params).
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult TinylambNumericOpRegsArith(
    uint64_t meta, int64_t l_hi, uint64_t l_lo, int64_t r_hi, uint64_t r_lo,
    LambStageArena* arena) noexcept {
  if (arena == nullptr) return {nullptr, 2};
  const JitWordResult r = TinylambNumericOpRegsImpl(
      meta, l_hi, l_lo, r_hi, r_lo, arena, /*want_ptr_result=*/true);
  return {std::bit_cast<const void*>(r.bits), r.tag};
}

// Three argument words. `tag_and_sig` packs `tag` (low 32 bits: function id in
// 0..15, raw-literal flags in 16..18) and `signature` (high 32 bits) into one
// register so the call takes 5 GPRs. A NULL slice has a zero word. Absent
// arguments instead carry the kNull type in the signature.
JitWordResult TinylambFixedBuiltinImpl(uint64_t tag_and_sig, uint64_t lhs,
                                       uint64_t rhs, uint64_t third,
                                       const void* p0, const void* p1,
                                       const void* p2,
                                       LambStageArena* arena) noexcept {
  const auto tag = static_cast<uint32_t>(tag_and_sig);
  const auto signature = static_cast<uint32_t>(tag_and_sig >> 32);
  const auto id = static_cast<ScalarFunctionId>(tag & 0xffff);
  const auto first = static_cast<ValueType>(signature & 255);
  const auto second = static_cast<ValueType>((signature >> 8) & 255);
  const auto result = static_cast<ValueType>((signature >> 16) & 255);
  const auto last = static_cast<ValueType>(signature >> 24);
  // Numeric results route through TinylambNumericOpRegsArith; never allocate
  // arena slabs here so the declaration's non-writing Other memory effect
  // holds unconditionally.
  if (result == VT::kNumeric) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return {0, 2};
  }
  return FixedResult(result, arena, [&] {
    auto view = [&](const void* ptr, unsigned i) {
      return StageTextView(ptr, tag & (1u << (16 + i)));
    };
    if (LambScalar::SliceInput(first)) {
      const string_view in_sv = view(p0, 0);
      if (id == SF::kRegexpContains && first == VT::kVarChar &&
          second == VT::kVarChar && result == VT::kInt64 && p1 != nullptr &&
          IsValidUtf8Text(in_sv)) {
        const string_view pat = view(p1, 1);
        const string_view lit = ExtractRequiredRegexLiteral(pat);
        if (!lit.empty() && in_sv.find(lit) == string_view::npos) {
          return StatusOr<Value>(Value(false));
        }
      }
      return ExecuteSliceBuiltin(
          id, first == VT::kBytes, in_sv,
          p1 != nullptr ? view(p1, 1) : string_view{},
          last == VT::kInt64 ? std::bit_cast<int64_t>(third) : 1);
    }
    if (id == SF::kDateTrunc && first == VT::kDate && second == VT::kVarChar &&
        last == VT::kNull && p1 != nullptr) {
      if (auto truncated = TryTruncDateByUnit(std::bit_cast<int64_t>(lhs),
                                              ParseDatePartUnit(view(p1, 1)))) {
        return StatusOr<Value>(Value::DateFromDays(*truncated));
      }
    }
    auto read = [&](ValueType type, uint64_t word, const void* ptr,
                    unsigned i) {
      if (type == VT::kNull) return Value();
      if (!LambScalar::SliceInput(type))
        return LambScalar::FixedValue(type, std::bit_cast<int64_t>(word));
      if (ptr == nullptr) return Value();
      auto data = view(ptr, i);
      return type == VT::kBytes ? Value::Bytes(data) : Value(string(data));
    };
    const Value args[] = {read(first, lhs, p0, 0), read(second, rhs, p1, 1),
                          read(last, third, p2, 2)};
    return ExecuteFixedBuiltin(id, {args, last != VT::kNull     ? 3U
                                          : second != VT::kNull ? 2U
                                                                : 1U});
  });
}

// 5-GPR typed trampolines (bit i = 1 iff arg i is a slice pointer) so callers
// pass `ptr` directly without `ptrtoint` or spilling arguments onto the stack.
extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambFixedBuiltin(uint64_t ts, uint64_t a0, uint64_t a1, uint64_t a2,
                     LambStageArena* arena) noexcept {
  return TinylambFixedBuiltinImpl(ts, a0, a1, a2, nullptr, nullptr, nullptr,
                                  arena);
}
#define TINYLAMB_FB_WRAP(MASK, T0, T1, T2, I0, I1, I2, P0, P1, P2)             \
  extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult TinylambFixedBuiltinP##MASK( \
      uint64_t ts, T0 a0, T1 a1, T2 a2, LambStageArena* arena) noexcept {      \
    return TinylambFixedBuiltinImpl(ts, I0, I1, I2, P0, P1, P2, arena);        \
  }
TINYLAMB_FB_WRAP(1, const void*, uint64_t, uint64_t, 0, a1, a2, a0, nullptr,
                 nullptr)
TINYLAMB_FB_WRAP(2, uint64_t, const void*, uint64_t, a0, 0, a2, nullptr, a1,
                 nullptr)
TINYLAMB_FB_WRAP(3, const void*, const void*, uint64_t, 0, 0, a2, a0, a1,
                 nullptr)
TINYLAMB_FB_WRAP(4, uint64_t, uint64_t, const void*, a0, a1, 0, nullptr,
                 nullptr, a2)
TINYLAMB_FB_WRAP(5, const void*, uint64_t, const void*, 0, a1, 0, a0, nullptr,
                 a2)
TINYLAMB_FB_WRAP(6, uint64_t, const void*, const void*, a0, 0, 0, nullptr, a1,
                 a2)
TINYLAMB_FB_WRAP(7, const void*, const void*, const void*, 0, 0, 0, a0, a1, a2)
#undef TINYLAMB_FB_WRAP

// ---- Codes of `width` consecutive rows from `row`, for any lane width -----

// L21: FastLanes 1024-row transposed layout (contiguous loads, zero gathers).
// `bits` is in [1, 31] (`small`, i32 lanes) or [33, 63] (i64 lanes).
Val* EmitFastLanesCodes(IrUnit& u, Val* base, Val* row, Val* bits, bool small,
                        unsigned width, llvm::MDNode* scope,
                        llvm::MDNode* noalias) {
  const unsigned lane_bits = small ? 32U : 64U;
  const uint64_t rows_per_step = 1024U / lane_bits;
  Ty* et = small ? u.i32 : u.i64;
  Ty* vt = width > 1U ? VecTy(et, width) : et;
  auto log2 = [&](uint64_t v) { return u.I64(U64(std::countr_zero(v))); };
  Val* step = u.LShr(row, log2(rows_per_step));
  Val* lane_off =
      u.Shl(u.And(row, u.I64(rows_per_step - 1U)), log2(lane_bits / 8U));
  Val* bit_pos = u.Mul(step, bits);
  Val* bit_off = u.And(bit_pos, u.I64(lane_bits - 1U));
  // Each step's lanes occupy one 128-byte transposed word group.
  Val* byte_off =
      u.Or(u.Shl(u.LShr(bit_pos, log2(lane_bits)), u.I64(7)), lane_off);
  auto load_words = [&](Val* off) -> Val* {
    auto* ld = u.Load(vt, IGep(u, u.i8, base, off), 1);
    if (scope != nullptr) {
      ld->setMetadata(llvm::LLVMContext::MD_alias_scope, scope);
      ld->setMetadata(llvm::LLVMContext::MD_noalias, noalias);
    }
    if constexpr (std::endian::native == std::endian::big) {
      return u.b.CreateCall(u.Intrinsic(Intr::bswap, {vt}), {ld});
    }
    return ld;
  };
  Val* sh = Trunc(u, bit_off, et);
  if (width > 1U) sh = Splat(u, width, sh);
  Val* q = load_words(byte_off);
  const auto* fixed = llvm::dyn_cast<llvm::ConstantInt>(bits);
  if (fixed != nullptr && lane_bits % fixed->getZExtValue() == 0U) {
    q = u.LShr(q, sh);
  } else {
    Val* crosses = u.Ult(u.Sub(u.I64(lane_bits), bits), bit_off);
    Val* next =
        load_words(u.Sel(crosses, u.Add(byte_off, u.I64(128)), byte_off));
    q = u.b.CreateCall(u.Intrinsic(Intr::fshr, {vt}), {next, q, sh});
  }
  Val* mask = Trunc(u, u.Sub(u.Shl(u.I64(1), bits), u.I64(1)), et);
  return u.And(q, width > 1U ? Splat(u, width, mask) : mask);
}

// Codes of 8/16/32/64 bits, returned in lanes of their own width.
Val* EmitByteAlignedCodes(IrUnit& u, Val* base, Val* row, uint8_t bits,
                          unsigned width, bool swap, llvm::MDNode* scope,
                          llvm::MDNode* noalias) {
  Ty* et = u.b.getIntNTy(bits);
  Ty* vt = width > 1U ? VecTy(et, width) : et;
  auto* ld = u.Load(vt, IGep(u, et, base, row), 1);
  if (scope != nullptr) {
    ld->setMetadata(llvm::LLVMContext::MD_alias_scope, scope);
    ld->setMetadata(llvm::LLVMContext::MD_noalias, noalias);
  }
  if (!swap || bits == 8U) return ld;
  return u.b.CreateCall(u.Intrinsic(Intr::bswap, {vt}), {ld});
}

// One densely bit-packed code. The first ceil(bits / 8) bytes at its position
// are always in bounds; the one extra byte it may spill into is read only then.
Val* EmitBitPackedCode(IrUnit& u, Val* base, Val* row, uint8_t bits,
                       bool msb_first, llvm::MDNode* scope,
                       llvm::MDNode* noalias) {
  const unsigned n = (bits + 7U) / 8U;
  Ty* wide = n < 8U ? u.i64 : u.i128;
  Val* bit_pos = u.Mul(row, u.I64(bits));
  Val* at = u.LShr(bit_pos, u.I64(3));
  Val* bit_off = u.And(bit_pos, u.I64(7));
  auto byte_at = [&](Val* off, unsigned pos) -> Val* {
    auto* ld = u.LoadAt(u.i8, base, off, 1, true);
    TagAlias(ld, scope, noalias);
    Val* b = ZExt(u, ld, wide);
    return u.Shl(b, CInt(wide, pos));
  };
  Val* spills = u.Ult(u.I64(uint64_t{n} * 8U), u.Add(bit_off, u.I64(bits)));
  Val* acc = u.Sel(
      spills,
      byte_at(u.Sel(spills, u.Add(at, u.I64(n)), at), msb_first ? 0U : n * 8U),
      CInt(wide, 0));
  for (unsigned k = 0; k < n; ++k)
    acc = u.Or(acc, byte_at(u.Add(at, u.I64(k)), (msb_first ? n - k : k) * 8U));
  Val* sh =
      msb_first ? u.Sub(u.I64(uint64_t{n} * 8U + 8U - bits), bit_off) : bit_off;
  Val* code = Trunc(u, u.LShr(acc, ZExt(u, sh, wide)), u.i64);
  return u.And(code,
               u.I64(bits == 64U ? ~uint64_t{0} : (uint64_t{1} << bits) - 1U));
}

// ---- Shared frame evaluator ------------------------------------------------

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambExactAddWindow3(ExactF64Sum* dst, int32_t w0, int64_t l0, int64_t l1,
                        int64_t l2, uint32_t flags) noexcept {
  return ExactF64Sum::TryAddWindow3(dst, static_cast<int>(w0), l0, l1, l2,
                                    static_cast<uint8_t>(flags));
}

// Accumulates IEEE-754 binary64 bit patterns into a 2- or 3-limb fixed-exponent
// window (K5b: w0 ∈ [1, 61], T <= 1024). When `split_oow` is true, `seen` and
// `nnz` track only `keep & (in_win | is_zero)` and `oow` returns ONLY the new
// out-of-window / special lanes for this step (for `miss_buf` append).
// Strictly AVX2/NEON-symmetric (unsigned lshr + negate, NO vpsravq), zero
// fast-math flags, zero shift poison.
K5bWindowState EmitK5bWindowStep(IrUnit& u, unsigned W, Val* bits, Val* keep,
                                 Val* w0_i64, const K5bWindowState& st,
                                 bool two_limb, bool split_oow) {
  auto c64 = [&](uint64_t v) -> Val* {
    return W > 1 ? Splat(u, W, u.I64(v)) : u.I64(v);
  };
  auto w0v = W > 1 ? Splat(u, W, w0_i64) : w0_i64;
  Val* exp = u.And(u.LShr(bits, c64(52)), c64(0x7FFULL));
  Val* base_exp = u.Add(u.Shl(w0v, c64(5)), c64(1));
  Val* rel = u.Sub(exp, base_exp);
  Val* in_win = u.Ule(rel, c64(two_limb ? 31ULL : 63ULL));
  Val* is_zero = u.Eq(u.And(bits, c64(0x7FFFFFFFFFFFFFFFULL)), c64(0));
  Val* off = u.And(rel, c64(31));
  Val* inv_off = u.Sub(c64(32), off);
  Val* m =
      u.Or(u.And(bits, c64((uint64_t{1} << 52) - 1)), c64(uint64_t{1} << 52));
  Val* u_low = u.And(u.Shl(m, off), c64(0xFFFFFFFFULL));
  Val* u_high = u.LShr(m, inv_off);
  Val* neg = u.Slt(bits, c64(0));
  Val* s_low = u.Sel(neg, Neg(u, u_low), u_low);
  Val* s_high = u.Sel(neg, Neg(u, u_high), u_high);
  // Use CreateLogicalAnd so poison in inactive/NULL `bits` lanes cannot leak
  // into `act`, `seen`, `nnz`, or `oow` (TileView allows uninitialized NULLs).
  Val* act = LAnd(u, keep, in_win);
  Val* new_l0 = nullptr;
  Val* new_l1 = nullptr;
  Val* new_l2 = st.l2;
  if (two_limb) {
    new_l0 = u.Add(st.l0, u.Sel(act, s_low, c64(0)));
    new_l1 = u.Add(st.l1, u.Sel(act, s_high, c64(0)));
  } else {
    Val* is_hi = u.Ne(u.And(rel, c64(32)), c64(0));
    Val* add0 = u.Sel(LAnd(u, act, u.Not(is_hi)), s_low, c64(0));
    Val* add1 = u.Sel(act, u.Sel(is_hi, s_low, s_high), c64(0));
    Val* add2 = u.Sel(LAnd(u, act, is_hi), s_high, c64(0));
    new_l0 = u.Add(st.l0, add0);
    new_l1 = u.Add(st.l1, add1);
    new_l2 = u.Add(st.l2, add2);
  }
  Val* nnz_bit = u.Ne(bits, c64(0x8000000000000000ULL));
  Val* step_oow = LAnd(u, keep, u.And(u.Not(is_zero), u.Not(in_win)));
  Val* seen_mask = split_oow ? LAnd(u, keep, u.Or(in_win, is_zero)) : keep;
  return {
      new_l0,
      new_l1,
      new_l2,
      u.Or(st.seen, seen_mask),
      u.Or(st.nnz, LAnd(u, seen_mask, nnz_bit)),
      split_oow ? step_oow : u.Or(st.oow, step_oow),
  };
}

// Ordered `(x - x) == 0.0` holds iff `x` is finite, keeping the check in FP
// registers without an `@llvm.fabs` declaration or `0x7FF0000000000000` GPR.
Val* EmitIsFiniteBits(IrUnit& u, Val* bits) {
  Ty* fty = LaneTy(bits, u.b.getDoubleTy());
  Val* fv = BCast(u, bits, fty);
  return u.b.CreateFCmpOEQ(u.b.CreateFSub(fv, fv),
                           llvm::ConstantFP::get(fty, 0.0));
}

// kHash: canonical K14 `HashInt64(key, 0)` == SplitMix64Finalizer(key).
// Lane-polymorphic: emits identical SplitMix64 finalizer for both scalar `i64`
// and fixed-width SIMD `<W x i64>` vectors (A4-1).
Val* EmitHashInt64(IrUnit& u, Val* k) {
  Val* z =
      u.Mul(u.Xor(k, u.LShr(k, LaneC(k, 30))), LaneC(k, 0xBF58476D1CE4E5B9ULL));
  z = u.Mul(u.Xor(z, u.LShr(z, LaneC(k, 27))), LaneC(k, 0x94D049BB133111EBULL));
  return u.Xor(z, u.LShr(z, LaneC(k, 31)));
}
// Matches `HashCombine64` in `common/hash.hpp` (scalar or `<W x i64>` SIMD).
Val* EmitHashCombine64(IrUnit& u, Val* h1, Val* h2) {
  Val* mix = u.Add(u.Add(h2, LaneC(h1, 0x9E3779B97F4A7C15ULL)),
                   u.Add(u.Shl(h1, LaneC(h1, 6)), u.LShr(h1, LaneC(h1, 2))));
  return u.Xor(h1, mix);
}

Val* EmitIsInfBits(IrUnit& u, Val* bits) {
  return u.Eq(u.And(bits, LaneC(bits, 0x7FFFFFFFFFFFFFFFULL)),
              LaneC(bits, 0x7FF0000000000000ULL));
}

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambExactAddBits(ExactF64Sum* dst, uint64_t bits, uint64_t valid) noexcept {
  return ExactF64Sum::TryAddBits(dst, bits, valid);
}

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambExactRoundBits(const ExactF64Sum* src) noexcept {
  return std::bit_cast<uint64_t>(src->Round());
}

void EmitPrefetch(IrUnit& u, Val* p, bool for_write, unsigned locality) {
  u.b.CreateCall(u.Intrinsic(Intr::prefetch, {u.ptr}),
                 {p, u.I32(for_write ? 1 : 0), u.I32(locality), u.I32(1)});
}

bool RegisterJitRuntimeSymbols(llvm::orc::LLJIT& jit) {
  llvm::orc::SymbolMap symbols;
  const auto flags =
      llvm::JITSymbolFlags::Exported | llvm::JITSymbolFlags::Callable;
  auto add = [&](llvm::StringRef name, auto* fn) {
    symbols[jit.mangleAndIntern(name)] = llvm::orc::ExecutorSymbolDef(
        llvm::orc::ExecutorAddr::fromPtr(fn), flags);
  };
  // Register standard memory routines alongside memcmp so LibCallSimplifier
  // and LoopIdiomRecognize (e.g. memcmp -> bcmp, copy/fill loops) always link.
  add("memcmp", &std::memcmp);
  add("bcmp", &std::memcmp);
  add("memcpy", &std::memcpy);
  add("memmove", &std::memmove);
  add("memset", &std::memset);
  add("TinylambMemcmp", &TinylambMemcmp);
  add("TinylambSliceEq", &TinylambSliceEq);
  add("TinylambHashSlice", &TinylambHashSlice);
  add("TinylambSliceCmp", &TinylambSliceCmp);
  add("TinylambSliceAsciiEqCi", &TinylambSliceAsciiEqCi);
  add("TinylambProbeInInt64", &TinylambProbeInInt64);
  add("TinylambDec64MulDiv", &TinylambDec64MulDiv);
  add("TinylambPackSliceHeader", &TinylambPackSliceHeader);
  add("TinylambCompareSliceMask", &TinylambCompareSliceMask);
  add("TinylambProbeIn", &TinylambProbeIn);
  add("TinylambProbeInSlice", &TinylambProbeInSlice);
  add("TinylambInSetView", &TinylambInSetView);
  add("TinylambLiteralSlice", &TinylambLiteralSlice);
  add("TinylambFinishLane", &TinylambFinishLane);
  add("TinylambTextResult", &TinylambTextResult);
  add("TinylambConcat3", &TinylambConcat3);
  add("TinylambConcatN", &TinylambConcatN);
  add("TinylambCompareText", &TinylambCompareText);
  add("TinylambCompareTextOrd", &TinylambCompareTextOrd);
  add("TinylambCastScalarText", &TinylambCastScalarText);
  add("TinylambCastScalarTextNumeric", &TinylambCastScalarTextNumeric);
  add("TinylambCastScalarToText", &TinylambCastScalarToText);
  add("TinylambReadNumericLeaf", &TinylambReadNumericLeaf);
  add("TinylambNumericToDouble", &TinylambNumericToDouble);
  add("TinylambNumericCmpDouble", &TinylambNumericCmpDouble);
  add("TinylambStoreNumericParts", &TinylambStoreNumericParts);
  add("TinylambPrepareDec64Cmp", &TinylambPrepareDec64Cmp);
  add("TinylambPrepareDec64CmpParts", &TinylambPrepareDec64CmpParts);
  add("TinylambNumericOpRegs", &TinylambNumericOpRegs);
  add("TinylambNumericOpRegsArith", &TinylambNumericOpRegsArith);
  add("TinylambFixedBuiltin", &TinylambFixedBuiltin);
  add("TinylambFixedBuiltinP1", &TinylambFixedBuiltinP1);
  add("TinylambFixedBuiltinP2", &TinylambFixedBuiltinP2);
  add("TinylambFixedBuiltinP3", &TinylambFixedBuiltinP3);
  add("TinylambFixedBuiltinP4", &TinylambFixedBuiltinP4);
  add("TinylambFixedBuiltinP5", &TinylambFixedBuiltinP5);
  add("TinylambFixedBuiltinP6", &TinylambFixedBuiltinP6);
  add("TinylambFixedBuiltinP7", &TinylambFixedBuiltinP7);
  add("TinylambExactAddBits", &TinylambExactAddBits);
  add("TinylambExactRoundBits", &TinylambExactRoundBits);
  add("TinylambExactAddWindow3", &TinylambExactAddWindow3);
  if (auto err = jit.getMainJITDylib().define(
          llvm::orc::absoluteSymbols(std::move(symbols)))) {
    llvm::consumeError(std::move(err));
    return false;
  }
  return true;
}

}  // namespace jit_detail
#endif  // TINYLAMB_HAS_LLVM

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
