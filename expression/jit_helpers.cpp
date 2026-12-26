/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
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
                       bool fastlanes) {
  if (w == 0) {
    return u.I64(0);
  }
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
      Val* off32 = u.b.CreateTrunc(off64, u.i32);
      Val* byte_off = u.Or(u.Shl(word_idx, u.I64(7)), u.Shl(lane, u.I64(2)));
      Val* w0 = u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, packed, byte_off), 1);
      if constexpr (native_msb) {
        w0 = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i32}), {w0});
      }
      Val* q = nullptr;
      if ((32U % w) == 0U) {
        q = u.b.CreateLShr(w0, off32);
      } else {
        Val* cross = u.Ult(u.I64(32U - w), off64);
        Val* off1 = u.Sel(cross, u.Add(byte_off, u.I64(128)), byte_off);
        Val* w1 = u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, packed, off1), 1);
        if constexpr (native_msb) {
          w1 = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i32}),
                              {w1});
        }
        q = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::fshr, {u.i32}),
                           {w1, w0, off32});
      }
      return u.Z64(u.b.CreateAnd(q, u.I32((uint32_t{1} << w) - 1U)));
    }
    Val* step = u.LShr(idx, u.I64(4));
    Val* lane = u.And(idx, u.I64(15));
    Val* bp = u.Mul(step, u.I64(w));
    Val* word_idx = u.LShr(bp, u.I64(6));
    Val* off = u.And(bp, u.I64(63));
    Val* byte_off = u.Or(u.Shl(word_idx, u.I64(7)), u.Shl(lane, u.I64(3)));
    Val* w0 = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, packed, byte_off), 1);
    if constexpr (native_msb) {
      w0 = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {w0});
    }
    Val* cross = u.Ult(u.I64(64U - w), off);
    Val* off1 = u.Sel(cross, u.Add(byte_off, u.I64(128)), byte_off);
    Val* w1 = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, packed, off1), 1);
    if constexpr (native_msb) {
      w1 = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {w1});
    }
    Val* q = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::fshr, {u.i64}),
                            {w1, w0, off});
    return u.And(q, u.I64((uint64_t{1} << w) - 1ULL));
  }
  if (IsByteAlignedWidth(w)) {
    Ty* ty = w == 8 ? u.i8 : (w == 16 ? u.i16 : (w == 32 ? u.i32 : u.i64));
    Val* v = u.LoadAt(ty, packed, idx, 1);
    if (w > 8 && msb_first != native_msb)
      v = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {ty}), {v});
    return w == 64 ? v : u.Z64(v);
  }
  Val* bp = u.Mul(idx, u.I64(w));
  Val *byte_pos = u.LShr(bp, u.I64(3)), *bit_off = u.And(bp, u.I64(7));
  Val* word = nullptr;
  Val* carry = nullptr;
  if (!bounds_checked) {
    word = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, packed, byte_pos), 1);
    if (msb_first != native_msb) {
      word =
          u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {word});
    }
    if (BitUnpackSafeBytes(w) > 8U) {
      Val* tail = u.Z64(u.LoadAt(u.i8, packed, u.Add(byte_pos, u.I64(8)), 1,
                                 /*inbounds=*/true));
      carry = msb_first ? u.Shl(tail, u.I64(56)) : tail;
    }
  } else {
    // A w-bit code always occupies at least ceil(w/8) bytes. Load exactly
    // that prefix, even at the end of an unpadded region. Integer widths such
    // as i24 have a three-byte store size, so use byte addressing and align 1.
    const unsigned bytes = (w + 7U) / 8U;
    auto* addr = u.b.CreateGEP(u.i8, packed, byte_pos);
    word = u.Load(u.b.getIntNTy(bytes * 8), addr, 1);
    if (bytes < 8) word = u.Z64(word);
    if (msb_first != native_msb) {
      word =
          u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {word});
    }
    if (native_msb && bytes < 8) {
      auto* pad = u.I64(64 - bytes * 8);
      word = msb_first ? u.Shl(word, pad) : u.LShr(word, pad);
    }

    // Possible starting offsets are multiples of gcd(w, 8). Only the
    // optional final byte needs clamping. When absent its bits shift out.
    if (w + 8U - std::gcd(8U, unsigned(w)) > bytes * 8) {
      auto* next = u.Add(byte_pos, u.I64(bytes));
      auto* tail =
          u.Z64(u.LoadAt(u.i8, packed, u.Sel(u.Ult(next, total), next, last)));
      if (bytes < 8) {
        word =
            u.Or(word, u.Shl(tail, u.I64((msb_first ? 7 - bytes : bytes) * 8)));
      } else {
        carry = msb_first ? u.Shl(tail, u.I64(56)) : tail;
      }
    }
  }
  if (msb_first) {
    Val* aligned =
        carry ? u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::fshl, {u.i64}),
                               {word, carry, bit_off})
              : u.Shl(word, bit_off);
    return u.LShr(aligned, u.I64(64 - w));
  }
  Val* sh = carry ? u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::fshr, {u.i64}),
                                   {carry, word, bit_off})
                  : u.LShr(word, bit_off);
  return u.And(sh, u.I64((uint64_t{1} << w) - 1ULL));
}
SsaLane EmitDictionaryLookup(IrUnit& u, Val* dict, Val* size, Val* code,
                             Val* missing, bool big_endian, Val** err_io) {
  Val* ok = u.Ult(code, size);
  *err_io = u.Or(*err_io, u.And(u.Not(missing), u.Not(ok)));
  Val* bits = u.LoadAt(u.i64, dict, u.Sel(ok, code, u.I64(0)), 1);
  if (big_endian != (std::endian::native == std::endian::big))
    bits = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {bits});
  return {bits, missing};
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
Val* LaneB(const Val* like, bool v) {
  return llvm::ConstantInt::getBool(
      LaneTy(like, llvm::Type::getInt1Ty(like->getContext())), v);
}
Val* LaneZ(IrUnit& u, Val* mask, const Val* like) {
  return u.b.CreateZExt(mask, LaneC(like, 0)->getType());
}
// High 64 bits of the signed product, for a scalar or `<W x i64>` lane group.
Val* EmitSignedMulHi64(IrUnit& u, Val* a, Val* b) {
  if (const auto* vt = llvm::dyn_cast<llvm::FixedVectorType>(a->getType())) {
    return EmitSignedMulHi64Vec(u, a, b, vt->getNumElements());
  }
  Val* prod =
      u.b.CreateMul(u.b.CreateSExt(a, u.i128), u.b.CreateSExt(b, u.i128));
  return u.b.CreateTrunc(u.b.CreateLShr(prod, 64), u.i64);
}
// True on lanes whose payload lies outside [lo, hi].
Val* EmitOutside(IrUnit& u, Val* bits, int64_t lo, int64_t hi) {
  return u.Or(u.Slt(bits, LaneC(bits, U64(lo))),
              u.Sgt(bits, LaneC(bits, U64(hi))));
}
// Lanes entering the mask scope opened by `op` on operand `src`.
Val* EmitMaskCond(IrUnit& u, LambScalar::MaskOp op, const SsaLane& src,
                  Val* failed) {
  using MO = LambScalar::MaskOp;
  Val *ok = u.Not(failed), *z = LaneC(src.bits, 0);
  switch (op) {
    case MO::kIsTrue:
      return u.And(ok, u.And(u.Not(src.is_null), u.Ne(src.bits, z)));
    case MO::kIsNotTrue:
    case MO::kOrRight:
      return u.And(ok, u.Or(src.is_null, u.Eq(src.bits, z)));
    case MO::kIsNull:
      return u.And(ok, src.is_null);
    case MO::kAndRight:
      return u.And(ok, u.Or(src.is_null, u.Ne(src.bits, z)));
    case MO::kOnOk:
      return ok;
    case MO::kOnError:
      return failed;
  }
  return LaneB(failed, false);
}
Val* EmitNonBool(IrUnit& u, const SsaLane& l) {
  return u.And(u.Not(l.is_null), u.Not(u.Ule(l.bits, LaneC(l.bits, 1))));
}
SsaLane EmitUnarySsa(IrUnit& u, UO op, const SsaLane& c, bool checked,
                     Val** err, bool bool_canonical) {
  using enum UO;
  Val *nn = u.Not(c.is_null), *z = LaneC(c.bits, 0);
  if (op == kIsNull || op == kIsNotNull) {
    return {LaneZ(u, op == kIsNull ? c.is_null : nn, c.bits),
            LaneB(c.is_null, false)};
  }
  if (op == kBitwiseNot) {
    return {u.Not(c.bits), c.is_null};
  }
  if (op == kMinus) {
    if (!checked) {
      return {u.b.CreateNeg(c.bits), c.is_null};
    }
    auto [v, o] = EmitOvf(u, Intr::ssub_with_overflow, z, c.bits);
    *err = u.And(nn, o);
    return {v, c.is_null};
  }
  Val* bt = nullptr;
  if (bool_canonical) {
    bt = u.Ne(c.bits, z);
  } else {
    *err = EmitNonBool(u, c);
    bt = u.And(u.Ne(c.bits, z), u.Ule(c.bits, LaneC(c.bits, 1)));
  }
  if (op == kNot) {
    return {LaneZ(u, u.Not(bt), c.bits), c.is_null};
  }
  Val* hit = u.And(nn, (op == kIsTrue || op == kIsNotTrue) ? bt : u.Not(bt));
  return {LaneZ(u, (op == kIsNotTrue || op == kIsNotFalse) ? u.Not(hit) : hit,
                c.bits),
          LaneB(c.is_null, false)};
}
// SQL distinctness is total. Neither operand's payload is observable
// when its null bit is set.
SsaLane EmitDistinctSsa(IrUnit& u, BO op, const SsaLane& l, const SsaLane& r,
                        Val* equal) {
  auto* same =
      u.Sel(u.Or(l.is_null, r.is_null), u.And(l.is_null, r.is_null), equal);
  return {LaneZ(u, op == BO::kIsNotDistinctFrom ? same : u.Not(same), l.bits),
          LaneB(l.is_null, false)};
}

SsaLane EmitBinarySsa(IrUnit& u, BO op, const SsaLane& l, const SsaLane& r,
                      const LaneOpFacts& facts, Val** err) {
  using enum BO;
  Val *en = u.Or(l.is_null, r.is_null), *nn = u.Not(en), *z = LaneC(l.bits, 0);
  if (const auto pred = facts.unsigned_lanes ? UCmpPred(op) : CmpPred(op)) {
    return {LaneZ(u, u.b.CreateICmp(*pred, l.bits, r.bits), l.bits), en};
  }
  if (op == kAnd || op == kOr || op == kXor) {
    Val *no = LaneB(en, false), *lnz = u.Ne(l.bits, z), *rnz = u.Ne(r.bits, z);
    Val* l_bad = facts.l_canonical ? no : EmitNonBool(u, l);
    if (op == kXor) {
      *err = u.Or(l_bad, facts.r_canonical ? no : EmitNonBool(u, r));
      return {LaneZ(u, u.Xor(lnz, rnz), l.bits), en};
    }
    const bool is_and = op == kAnd;
    if (facts.r_canonical) {
      *err = l_bad;
    } else {
      Val* rhs_active = u.Or(l.is_null, is_and ? lnz : u.Not(lnz));
      *err = u.Or(l_bad, u.Sel(rhs_active, EmitNonBool(u, r), no));
    }
    if (l.is_null == no && r.is_null == no) {
      return {LaneZ(u, is_and ? u.And(lnz, rnz) : u.Or(lnz, rnz), l.bits), no};
    }
    Val *lt = u.And(u.Not(l.is_null), lnz), *rt = u.And(u.Not(r.is_null), rnz),
        *rb = is_and ? u.And(lt, rt) : u.Or(lt, rt);
    if (facts.true_only) return {LaneZ(u, rb, l.bits), no};
    return {LaneZ(u, rb, l.bits),
            is_and ? u.Or(u.And(l.is_null, u.Or(r.is_null, rnz)),
                          u.And(lt, r.is_null))
                   : u.And(u.Not(rb), en)};
  }
  if (LambScalar::IsDistinct(op))
    return EmitDistinctSsa(u, op, l, r, u.Eq(l.bits, r.bits));
  if (op == kAdd || op == kSubtract || op == kMultiply) {
    if (!facts.checked) {
      Val* res = op == kAdd        ? u.Add(l.bits, r.bits)
                 : op == kSubtract ? u.Sub(l.bits, r.bits)
                                   : u.Mul(l.bits, r.bits);
      return {res, en};
    }
    if (op == kMultiply && l.bits->getType()->isVectorTy()) {
      // E19: `smul.with.overflow.vWi64` scalarizes; derive the overflow bit
      // from the signed high half instead.
      Val* lo = u.Mul(l.bits, r.bits);
      Val* hi = EmitSignedMulHi64(u, l.bits, r.bits);
      *err = u.And(nn, u.Ne(hi, u.b.CreateAShr(lo, LaneC(lo, 63))));
      return {lo, en};
    }
    const Intr::ID id = op == kAdd        ? Intr::sadd_with_overflow
                        : op == kSubtract ? Intr::ssub_with_overflow
                                          : Intr::smul_with_overflow;
    auto [v, o] = EmitOvf(u, id, l.bits, r.bits);
    *err = u.And(nn, o);
    return {v, en};
  }
  if (op == kShiftLeft || op == kShiftRight) {
    // LLVM shifts by >= 64 are poison, including on speculative lanes.
    // SQL returns zero for large offsets and rejects negative offsets only
    // when both operands are present. Right shift always zero-fills. The
    // `& 63` also stays on proven-in-range amounts, whose NULL or inactive
    // lanes may still hold any payload.
    if (!facts.shift_in_range) *err = u.And(nn, u.Slt(r.bits, z));
    Val* amount = u.And(r.bits, LaneC(r.bits, 63));
    Val* shifted =
        op == kShiftLeft ? u.Shl(l.bits, amount) : u.LShr(l.bits, amount);
    if (facts.shift_in_range) return {shifted, en};
    return {u.Sel(u.Ult(r.bits, LaneC(r.bits, 64)), shifted, z), en};
  }
  if (op == kModulo || op == kDivide) {
    Val* m1 = LaneC(r.bits, ~uint64_t{0});
    Val* bad = u.Or(
        u.Eq(r.bits, z),
        u.And(u.Eq(l.bits, LaneC(l.bits, U64(kI64Min))), u.Eq(r.bits, m1)));
    if (facts.checked) {
      *err = u.And(nn, bad);
    }
    // Both sdiv and srem are poison for INT64_MIN / -1 and zero
    // divisors, even on lanes discarded by an enclosing branch.
    auto* divisor = u.Sel(u.Or(en, bad), LaneC(r.bits, 1), r.bits);
    return {op == kModulo ? u.b.CreateSRem(l.bits, divisor)
                          : u.b.CreateSDiv(l.bits, divisor),
            en};
  }
  *err = LaneB(en, true);
  return {z, LaneB(en, true)};
}
// DOUBLE results of the two helpers below are returned in their floating type.
SsaLane EmitUnaryDoubleSsa(IrUnit& u, UO op, const SsaLane& c);
// A borrowed slice remains valid only for the current stage invocation.
static std::string_view StageTextView(const void* data, bool literal) noexcept {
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
  if (raw_len < 0 || static_cast<uint64_t>(raw_len) > UINT32_MAX) {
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
  const std::string_view l_lit =
      lhs_lit ? StageTextView(lhs_base, true) : std::string_view{};
  const std::string_view r_lit =
      rhs_lit ? StageTextView(rhs_base, true) : std::string_view{};
  const auto* l_arr =
      lhs_lit ? nullptr : static_cast<const StringSlice*>(lhs_base);
  const auto* r_arr =
      rhs_lit ? nullptr : static_cast<const StringSlice*>(rhs_base);
  uint64_t result = 0;
  while (cand_mask != 0ULL) {
    const unsigned j = static_cast<unsigned>(std::countr_zero(cand_mask));
    cand_mask &= cand_mask - 1ULL;
    const std::string_view lv = lhs_lit ? l_lit : l_arr[lane_base + j].View();
    const std::string_view rv = rhs_lit ? r_lit : r_arr[lane_base + j].View();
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

// One ABI for all variable-length text results. A catchable SQL error
// is distinct from a failed invocation, even inside a recovery arm.
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambTextResult(LambStageArena* arena, uint32_t operation, uint32_t flags,
                   const void* data, const void* rhs, int64_t arg,
                   int64_t length, const void* replacement) noexcept {
  try {
    const auto id = static_cast<ScalarFunctionId>(operation);
    const auto input = StageTextView(data, flags & 1);
    const auto second =
        rhs ? std::optional{StageTextView(rhs, flags & 2)} : std::nullopt;
    // Frame literals have no StringSlice descriptor to lend.
    if (id == ScalarFunctionId::kConcat && second) {
      if (second->empty() && !(flags & 1)) {
        return {data, 0};
      }
      if (input.empty() && !(flags & 2)) {
        return {rhs, 0};
      }
    }
    auto result = arena->TextResult(
        id, flags & 4, input, second, arg,
        flags & 8 ? optional<int64_t>(length) : std::nullopt,
        replacement ? std::optional{StageTextView(replacement, flags & 16)}
                    : std::nullopt);
    if (!result.HasValue()) {
      const auto& status = result.GetStatus();
      if (!MustAbortEvaluation(status) &&
          status.GetCode() != StatusCode::kCorrupt)
        return {nullptr, 1};
      arena->RecordFailure(status.GetCode());
      return {nullptr, 2};
    }
    if (!result.Value()) return {nullptr, 3};
    return {result.Value(), 0};
  } catch (const std::bad_alloc&) {
    arena->RecordFailure(StatusCode::kMemoryLimitExceeded);
    return {nullptr, 2};
  } catch (...) {
    return {nullptr, 2};
  }
}

// E12: fused 3-way CONCAT with single-pass length sum + 1 arena alloc +
// direct writes (preserving kTooBigData).
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambConcat3(LambStageArena* arena, uint32_t flags, const void* a,
                const void* b, const void* c) noexcept {
  try {
    const std::string_view parts[3] = {
        StageTextView(a, flags & 1U),
        StageTextView(b, flags & 2U),
        StageTextView(c, flags & 4U),
    };
    const StringSlice* out = arena->ConcatMany(parts);
    if (!out) {
      const auto& status = arena->GetStatus();
      if (!MustAbortEvaluation(status) &&
          status.GetCode() != StatusCode::kCorrupt)
        return {nullptr, 1};
      return {nullptr, 2};
    }
    return {out, 0};
  } catch (const std::bad_alloc&) {
    arena->RecordFailure(StatusCode::kMemoryLimitExceeded);
    return {nullptr, 2};
  } catch (...) {
    return {nullptr, 2};
  }
}

// E12: N-ary CONCAT (arity >= 4) with single-pass length sum + 1 arena alloc +
// direct writes via LambStageArena::ConcatMany (preserving kTooBigData).
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambConcatN(LambStageArena* arena, uint32_t arity, const uint8_t* lit_flags,
                const void* const* ptrs) noexcept {
  try {
    std::array<std::string_view, 16> small_parts;
    std::vector<std::string_view> big_parts;
    std::string_view* dst = small_parts.data();
    if (arity > small_parts.size()) {
      big_parts.resize(arity);
      dst = big_parts.data();
    }
    for (uint32_t i = 0; i < arity; ++i) {
      dst[i] = StageTextView(ptrs[i], lit_flags[i] != 0U);
    }
    const StringSlice* out = arena->ConcatMany({dst, arity});
    if (!out) {
      const auto& status = arena->GetStatus();
      if (!MustAbortEvaluation(status) &&
          status.GetCode() != StatusCode::kCorrupt)
        return {nullptr, 1};
      return {nullptr, 2};
    }
    return {out, 0};
  } catch (const std::bad_alloc&) {
    arena->RecordFailure(StatusCode::kMemoryLimitExceeded);
    return {nullptr, 2};
  } catch (...) {
    return {nullptr, 2};
  }
}

// Bits 0..15 hold the BinaryOperation and bits 16..31 hold literal_mask
// (bits 0 and 1 distinguish frame-relative text from borrowed column slices).
// Packed into one u32 so TinylambCompareText takes only 3 register arguments.
// 0/1 are results, 2 requests ordered replay, and 3 is a SQL error that the
// enclosing expression may handle.
extern "C" TINYLAMB_JIT_HELPER_CC uint64_t TinylambCompareText(
    uint32_t op_and_mask, const void* lhs, const void* rhs) noexcept {
  const uint32_t operation = op_and_mask & 0xffffu;
  const uint32_t literal_mask = op_and_mask >> 16;
  try {
    auto result = CompareUncollatedSlice(static_cast<BO>(operation), false,
                                         StageTextView(lhs, literal_mask & 1),
                                         StageTextView(rhs, literal_mask & 2));
    if (!result.HasValue()) return 3;
    if (!result.Value().IsNull()) return result.Value().Truthy();
  } catch (...) {
    // Exceptions cannot cross the JIT boundary.
  }
  return 2;
}

// Literal frame slots and borrowed StringSlice descriptors have different
// layouts. Resolve both from this invocation's binding, only on active lanes.

SliceViewIr EmitSliceView(IrUnit& u, Val* slot, bool literal) {
  if (literal) return {u.Load(u.i64, slot), Gep(u, u.i64, slot, u.I64(1))};
  static_assert(offsetof(StringSlice, length) == 0);
  auto* length = u.Z64(u.Load(u.i32, slot));
  auto* prefix = Gep(u, u.i8, slot, u.I64(offsetof(StringSlice, prefix)));
  auto* tail = Gep(u, u.i8, slot, u.I64(offsetof(StringSlice, tail)));
  return {length, u.Sel(u.Ule(length, u.I64(StringSlice::kInlineLimit)), prefix,
                        u.Load(u.ptr, tail))};
}

// Match Utf8CodePointCountSwar, including malformed continuation bytes.
// Neither the word loop nor the tail assumes padding after borrowed bytes.
Val* EmitCharacterCount(IrUnit& u, SliceViewIr text) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* end = u.And(text.length, u.I64(~uint64_t{7}));
  auto words = u.ForLoop(
      fn, u.I64(0), end, u.I64(8), {text.length}, nullptr, "utf8.words",
      [&](Val* i, const auto& count) {
        auto* w = u.Load(u.i64, Gep(u, u.i8, text.data, i), 1);
        auto* cont = u.And(u.And(w, u.Not(u.Shl(w, u.I64(1)))),
                           u.I64(0x8080808080808080ULL));
        auto* n = u.b.CreateCall(u.Intrinsic(Intr::ctpop, {u.i64}), {cont});
        return array{u.Sub(count[0], n)};
      });
  return u.ForLoop(fn, end, text.length, u.I64(1), words, nullptr, "utf8.tail",
                   [&](Val* i, const auto& count) {
                     auto* c = u.LoadAt(u.i8, text.data, i);
                     auto* cont = u.Eq(u.And(c, I8(u, 0xc0)), I8(u, 0x80));
                     return array{u.Sub(count[0], u.Z64(cont))};
                   })[0];
}

Val* EmitAffixMatch(IrUnit& u, SliceViewIr text, SliceViewIr needle,
                    bool suffix, Val* exact) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* compare = u.BB(fn, "affix.compare");
  auto* miss = u.BB(fn, "affix.miss");
  auto* done = u.BB(fn, "affix.done");
  auto* fits = u.Ule(needle.length, text.length);
  if (exact) fits = u.Sel(exact, u.Eq(needle.length, text.length), fits);
  CBr(u, fits, compare, miss);
  SetIP(u, compare);
  auto* start = suffix
                    ? Gep(u, u.i8, text.data, u.Sub(text.length, needle.length))
                    : text.data;
  auto* end = u.And(needle.length, u.I64(~uint64_t{7}));
  auto check = [&](Ty* type, Val* first, Val* last, unsigned stride) {
    u.ForLoop(fn, first, last, u.I64(stride), {}, nullptr, "affix",
              [&](Val* i, const auto&) {
                auto* left = u.Load(type, Gep(u, u.i8, start, i), 1);
                auto* right = u.Load(type, Gep(u, u.i8, needle.data, i), 1);
                auto* next = u.BB(fn, "affix.next");
                CBr(u, u.Eq(left, right), next, miss);
                SetIP(u, next);
                return array<Val*, 0>{};
              });
  };
  check(u.i64, u.I64(0), end, 8);
  check(u.i8, end, needle.length, 1);
  auto* hit = u.b.GetInsertBlock();
  Br(u, done);
  SetIP(u, miss);
  Br(u, done);
  SetIP(u, done);
  return u.Phi2(u.i64, u.I64(1), hit, u.I64(0), miss);
}

// E11: portable <16 x i8> (lowers to pmovmskb on AVX2/SSE2 and NEON masks on
// AArch64) zero-false-negative 2-byte pair prefilter for LIKE '%foo%'.
Val* EmitRare2ByteContainsPrefilter(IrUnit& u, SliceViewIr text, Val* b0,
                                    Val* b1, Val* off_diff, Val* min_len) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* scan_bb = u.BB(fn, "like2b.scan");
  auto* hit_bb = u.BB(fn, "like2b.hit");
  auto* miss_bb = u.BB(fn, "like2b.miss");
  auto* done_bb = u.BB(fn, "like2b.done");
  CBr(u, u.b.CreateICmpUGE(text.length, min_len), scan_bb, miss_bb);
  SetIP(u, scan_bb);
  Val* limit = u.Sub(text.length, off_diff);
  Val* vec_limit = u.Sel(u.b.CreateICmpUGE(limit, u.I64(16)),
                         u.Sub(limit, u.I64(15)), u.I64(0));
  auto* v16_ty = llvm::FixedVectorType::get(u.i8, 16);
  Val* vb0 = u.b.CreateVectorSplat(16, u.b.CreateTrunc(b0, u.i8));
  Val* vb1 = u.b.CreateVectorSplat(16, u.b.CreateTrunc(b1, u.i8));
  auto* vloop = u.BB(fn, "like2b.vec");
  auto* vbody = u.BB(fn, "like2b.vbody");
  auto* tpre = u.BB(fn, "like2b.tpre");
  auto* tloop = u.BB(fn, "like2b.tail");
  auto* tbody = u.BB(fn, "like2b.tbody");
  Br(u, vloop);
  SetIP(u, vloop);
  auto* vi = u.b.CreatePHI(u.i64, 2, "like2b.vi");
  vi->addIncoming(u.I64(0), scan_bb);
  CBr(u, u.Ult(vi, vec_limit), vbody, tpre);
  SetIP(u, vbody);
  Val* p0 = Gep(u, u.i8, text.data, vi);
  Val* p1 = Gep(u, u.i8, text.data, u.Add(vi, off_diff));
  auto* ld0 = u.b.CreateAlignedLoad(v16_ty, p0, llvm::Align(1));
  auto* ld1 = u.b.CreateAlignedLoad(v16_ty, p1, llvm::Align(1));
  Val* eq = u.And(u.b.CreateICmpEQ(ld0, vb0), u.b.CreateICmpEQ(ld1, vb1));
  Val* mask16 = u.b.CreateBitCast(eq, u.i16);
  vi->addIncoming(u.Add(vi, u.I64(16)), vbody);
  CBr(u, u.Ne(mask16, llvm::ConstantInt::get(u.i16, 0)), hit_bb, vloop);
  SetIP(u, tpre);
  Br(u, tloop);
  SetIP(u, tloop);
  auto* ti = u.b.CreatePHI(u.i64, 2, "like2b.ti");
  ti->addIncoming(vi, tpre);
  CBr(u, u.Ult(ti, limit), tbody, miss_bb);
  SetIP(u, tbody);
  Val* c0 = u.LoadAt(u.i8, text.data, ti);
  Val* c1 = u.LoadAt(u.i8, text.data, u.Add(ti, off_diff));
  Val* matched = u.And(u.Eq(c0, u.b.CreateTrunc(b0, u.i8)),
                       u.Eq(c1, u.b.CreateTrunc(b1, u.i8)));
  ti->addIncoming(u.Add(ti, u.I64(1)), tbody);
  CBr(u, matched, hit_bb, tloop);
  SetIP(u, hit_bb);
  Br(u, done_bb);
  SetIP(u, miss_bb);
  Br(u, done_bb);
  SetIP(u, done_bb);
  return u.Phi2(u.i64, u.I64(1), hit_bb, u.I64(0), miss_bb);
}

// B1: portable <16 x i8> SIMD ASCII detector (returns i1 true iff every byte
// in `text` is < 0x80). Zero external calls.
Val* EmitIsAllAsciiView(IrUnit& u, SliceViewIr text) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* v16_ty = llvm::FixedVectorType::get(u.i8, 16);
  Val* vzero = llvm::ConstantAggregateZero::get(v16_ty);
  Val* vec_end = u.And(text.length, u.I64(~uint64_t{15}));
  auto vres = u.ForLoop(
      fn, u.I64(0), vec_end, u.I64(16), {vzero}, nullptr, "ascii.v",
      [&](Val* i, const auto& st) -> array<Val*, 1> {
        auto* ld = u.b.CreateAlignedLoad(v16_ty, Gep(u, u.i8, text.data, i),
                                         llvm::Align(1));
        return {u.b.CreateOr(st[0], ld)};
      },
      /*nuw_step=*/true);
  Val* acc0 = u.b.CreateOrReduce(vres[0]);
  auto sres = u.ForLoop(
      fn, vec_end, text.length, u.I64(1), {acc0}, nullptr, "ascii.t",
      [&](Val* i, const auto& st) -> array<Val*, 1> {
        return {u.b.CreateOr(st[0], u.LoadAt(u.i8, text.data, i))};
      },
      /*nuw_step=*/true);
  return u.Eq(u.And(sres[0], I8(u, 0x80)), I8(u, 0));
}

// B1: exact inline <16 x i8> SIMD 2-byte pair scan + full needle verify for
// LIKE '%ascii%' (zero call @TinylambCompareText). When `non_ascii_out` is
// non-null, sets `*non_ascii_out` to i1 true if any scanned byte was >= 0x80
// so callers can deopt malformed/UTF-8 inputs cleanly to Tier C0.
Val* EmitContainsExactMatch(IrUnit& u, SliceViewIr text, SliceViewIr needle,
                            Val* b0, Val* b1, Val* off_diff,
                            Val** non_ascii_out) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* entry_bb = u.b.GetInsertBlock();
  auto* scan_bb = u.BB(fn, "likecnt.scan");
  auto* hit_bb = u.BB(fn, "likecnt.hit");
  auto* miss_bb = u.BB(fn, "likecnt.miss");
  auto* done_bb = u.BB(fn, "likecnt.done");
  auto* hit_na_phi = non_ascii_out
                         ? llvm::PHINode::Create(u.i1, 2, "likecnt.hna", hit_bb)
                         : nullptr;
  auto* miss_na_phi =
      non_ascii_out ? llvm::PHINode::Create(u.i1, 2, "likecnt.mna", miss_bb)
                    : nullptr;
  if (miss_na_phi) miss_na_phi->addIncoming(BFalse(u), entry_bb);
  CBr(u, u.b.CreateICmpUGE(text.length, needle.length), scan_bb, miss_bb);

  SetIP(u, scan_bb);
  Val* limit = u.Sub(text.length, off_diff);
  Val* vec_limit = u.Sel(u.b.CreateICmpUGE(limit, u.I64(16)),
                         u.Sub(limit, u.I64(15)), u.I64(0));
  auto* v16_ty = llvm::FixedVectorType::get(u.i8, 16);
  Val* vzero = llvm::ConstantAggregateZero::get(v16_ty);
  Val* b0_i8 = u.b.CreateTrunc(b0, u.i8);
  Val* b1_i8 = u.b.CreateTrunc(b1, u.i8);
  Val* vb0 = u.b.CreateVectorSplat(16, b0_i8);
  Val* vb1 = u.b.CreateVectorSplat(16, b1_i8);
  Val* len_le2 = u.Ule(needle.length, u.I64(2));

  auto* vloop = u.BB(fn, "likecnt.vec");
  auto* vbody = u.BB(fn, "likecnt.vbody");
  auto* vchk = u.BB(fn, "likecnt.vchk");
  auto* vnext = u.BB(fn, "likecnt.vnext");
  auto* tpre = u.BB(fn, "likecnt.tpre");
  auto* tloop = u.BB(fn, "likecnt.tail");
  auto* tbody = u.BB(fn, "likecnt.tbody");
  auto* tchk = u.BB(fn, "likecnt.tchk");
  auto* tnext = u.BB(fn, "likecnt.tnext");

  Br(u, vloop);
  SetIP(u, vloop);
  auto* vi = u.b.CreatePHI(u.i64, 2, "likecnt.vi");
  vi->addIncoming(u.I64(0), scan_bb);
  llvm::PHINode* vhi =
      non_ascii_out ? u.b.CreatePHI(v16_ty, 2, "likecnt.vhi") : nullptr;
  if (vhi) vhi->addIncoming(vzero, scan_bb);
  CBr(u, u.Ult(vi, vec_limit), vbody, tpre);

  SetIP(u, vbody);
  Val* p0 = Gep(u, u.i8, text.data, vi);
  Val* p1 = Gep(u, u.i8, text.data, u.Add(vi, off_diff));
  auto* ld0 = u.b.CreateAlignedLoad(v16_ty, p0, llvm::Align(1));
  auto* ld1 = u.b.CreateAlignedLoad(v16_ty, p1, llvm::Align(1));
  Val* next_vhi = vhi ? u.b.CreateOr(vhi, ld0) : nullptr;
  Val* eq = u.And(u.b.CreateICmpEQ(ld0, vb0), u.b.CreateICmpEQ(ld1, vb1));
  Val* mask16 = u.b.CreateBitCast(eq, u.i16);
  CBr(u, u.Ne(mask16, llvm::ConstantInt::get(u.i16, 0)), vchk, vnext);

  SetIP(u, vchk);
  auto* m_phi = u.b.CreatePHI(u.i16, 2, "likecnt.m");
  m_phi->addIncoming(mask16, vbody);
  Val* bit16 =
      u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i16}), {m_phi, BTrue(u)});
  Val* pos = u.Add(vi, u.Z64(bit16));
  Val* matched_v = u.IfElse(
      len_le2, "likecnt.v2", [&]() -> Val* { return u.I64(1); },
      [&]() -> Val* {
        return EmitAffixMatch(u, {needle.length, Gep(u, u.i8, text.data, pos)},
                              needle, /*suffix=*/false);
      });
  Val* vchk_hit = u.Ne(matched_v, u.I64(0));
  Val* v_has_na =
      next_vhi
          ? u.Ne(u.And(u.b.CreateOrReduce(next_vhi), I8(u, 0x80)), I8(u, 0))
          : nullptr;
  auto* vchk_miss = u.BB(fn, "likecnt.vcm");
  BB* vchk_end = u.b.GetInsertBlock();
  if (hit_na_phi) hit_na_phi->addIncoming(v_has_na, vchk_end);
  CBr(u, vchk_hit, hit_bb, vchk_miss);
  SetIP(u, vchk_miss);
  Val* rem16 = u.And(m_phi, u.Sub(m_phi, llvm::ConstantInt::get(u.i16, 1)));
  m_phi->addIncoming(rem16, vchk_miss);
  CBr(u, u.Ne(rem16, llvm::ConstantInt::get(u.i16, 0)), vchk, vnext);

  SetIP(u, vnext);
  vi->addIncoming(u.Add(vi, u.I64(16)), vnext);
  if (vhi) vhi->addIncoming(next_vhi, vnext);
  Br(u, vloop);

  SetIP(u, tpre);
  Val* init_shi = vhi ? u.b.CreateOrReduce(vhi) : nullptr;
  Br(u, tloop);

  SetIP(u, tloop);
  auto* ti = u.b.CreatePHI(u.i64, 2, "likecnt.ti");
  ti->addIncoming(vi, tpre);
  llvm::PHINode* shi =
      non_ascii_out ? u.b.CreatePHI(u.i8, 2, "likecnt.shi") : nullptr;
  if (shi) shi->addIncoming(init_shi, tpre);
  if (miss_na_phi) {
    miss_na_phi->addIncoming(u.Ne(u.And(shi, I8(u, 0x80)), I8(u, 0)), tloop);
  }
  CBr(u, u.Ult(ti, limit), tbody, miss_bb);

  SetIP(u, tbody);
  Val* c0 = u.LoadAt(u.i8, text.data, ti);
  Val* c1 = u.LoadAt(u.i8, text.data, u.Add(ti, off_diff));
  Val* next_shi = shi ? u.b.CreateOr(shi, c0) : nullptr;
  Val* pair_ok = u.And(u.Eq(c0, b0_i8), u.Eq(c1, b1_i8));
  CBr(u, pair_ok, tchk, tnext);

  SetIP(u, tchk);
  Val* matched_t = u.IfElse(
      len_le2, "likecnt.t2", [&]() -> Val* { return u.I64(1); },
      [&]() -> Val* {
        return EmitAffixMatch(u, {needle.length, Gep(u, u.i8, text.data, ti)},
                              needle, /*suffix=*/false);
      });
  BB* tchk_end = u.b.GetInsertBlock();
  if (hit_na_phi) {
    hit_na_phi->addIncoming(u.Ne(u.And(next_shi, I8(u, 0x80)), I8(u, 0)),
                            tchk_end);
  }
  CBr(u, u.Ne(matched_t, u.I64(0)), hit_bb, tnext);

  SetIP(u, tnext);
  ti->addIncoming(u.Add(ti, u.I64(1)), tnext);
  if (shi) shi->addIncoming(next_shi, tnext);
  Br(u, tloop);

  SetIP(u, hit_bb);
  Br(u, done_bb);
  SetIP(u, miss_bb);
  Br(u, done_bb);
  SetIP(u, done_bb);
  if (non_ascii_out) {
    *non_ascii_out = u.Phi2(u.i1, hit_na_phi, hit_bb, miss_na_phi, miss_bb);
  }
  return u.Phi2(u.i64, u.I64(1), hit_bb, u.I64(0), miss_bb);
}

Val* EmitMemcmp(IrUnit& u, Val* lhs, Val* rhs, Val* len) {
  static_assert(sizeof(int) == 4);
  auto* size_type = u.b.getIntNTy(8 * sizeof(size_t));
  auto* callee = u.DeclareHelper(
      "TinylambMemcmp", u.i32, {u.ptr, u.ptr, size_type},
      llvm::MemoryEffects::argMemOnly(llvm::ModRefInfo::Ref), {0, 1}, {0, 1},
      /*no_sync_no_free=*/true, /*preserve_most=*/true);
  return u.b.CreateCall(callee,
                        {lhs, rhs, u.b.CreateZExtOrTrunc(len, size_type)});
}

// BYTES and uncollated VARCHAR (Collation::kNone) use unsigned lexicographic
// byte order. Only read the common prefix, then use the lengths to break a
// tie. Neither input needs a terminator. Used when either side is a raw
// frame-relative literal (not a 16B zero-padded StringSlice).
Val* EmitBytesComparison(IrUnit& u, BO op, SliceViewIr left,
                         SliceViewIr right) {
  if (op == BO::kEquals || op == BO::kNotEquals) {
    auto* same = EmitAffixMatch(u, left, right, false, u.b.getTrue());
    return op == BO::kEquals ? same : u.Xor(same, u.I64(1));
  }
  auto* n = u.Sel(u.Ule(left.length, right.length), left.length, right.length);
  auto* cmp = u.IfElse(
      u.Eq(n, u.I64(0)), "bytes.empty", [&] { return u.I32(0); },
      [&] { return EmitMemcmp(u, left.data, right.data, n); });
  const auto spred = *CmpPred(op);
  const auto upred = *UCmpPred(op);
  auto* zero = u.I32(0);
  return u.Z64(u.Sel(u.Eq(cmp, zero),
                     u.b.CreateICmp(upred, left.length, right.length),
                     u.b.CreateICmp(spred, cmp, zero)));
}

// E5: unrolled fixed-length equality compare against a <= 16B constant.
Val* EmitFixedLenBytesEq(IrUnit& u, SliceViewIr var, std::string_view imm,
                         bool negate) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* eq_bb = u.BB(fn, "flcmp.eq");
  auto* miss_bb = u.BB(fn, "flcmp.miss");
  auto* done_bb = u.BB(fn, "flcmp.done");
  CBr(u, u.Eq(var.length, u.I64(imm.size())), eq_bb, miss_bb);
  SetIP(u, eq_bb);
  size_t off = 0;
  Val* ok = BTrue(u);
  while (off + 8 <= imm.size()) {
    uint64_t expected = 0;
    std::memcpy(&expected, imm.data() + off, 8);
    Val* got = u.Load(u.i64, Gep(u, u.i8, var.data, u.I64(off)), 1);
    ok = u.And(ok, u.Eq(got, u.I64(expected)));
    off += 8;
  }
  if (off + 4 <= imm.size()) {
    uint32_t expected = 0;
    std::memcpy(&expected, imm.data() + off, 4);
    Val* got = u.Load(u.i32, Gep(u, u.i8, var.data, u.I64(off)), 1);
    ok = u.And(ok, u.Eq(got, u.I32(expected)));
    off += 4;
  }
  if (off + 2 <= imm.size()) {
    uint16_t expected = 0;
    std::memcpy(&expected, imm.data() + off, 2);
    Val* got = u.Load(u.i16, Gep(u, u.i8, var.data, u.I64(off)), 1);
    ok = u.And(ok, u.Eq(got, llvm::ConstantInt::get(u.i16, expected)));
    off += 2;
  }
  if (off < imm.size()) {
    const auto expected = static_cast<uint8_t>(imm[off]);
    Val* got = u.LoadAt(u.i8, var.data, u.I64(off));
    ok = u.And(ok, u.Eq(got, I8(u, expected)));
  }
  Val* hit_val = u.Z64(ok);
  Br(u, done_bb);
  SetIP(u, miss_bb);
  Br(u, done_bb);
  SetIP(u, done_bb);
  Val* same = u.Phi2(u.i64, hit_val, eq_bb, u.I64(0), miss_bb);
  return negate ? u.Xor(same, u.I64(1)) : same;
}

// E15: exact overflow-free, poison-free unsigned-subtract range predicate for
// all four open/closed bound combinations on scalar `i64` or vector `<W x i64>`
// (no `nsw`/`nuw`; `lo`/`hi` are non-NULL literal leaves).
Val* EmitInRangeCmp(IrUnit& u, Val* x, Val* lo, Val* hi, uint8_t flags,
                    Val* one, bool is_unsigned) {
  const bool lo_inc = (flags & LambScalar::kInRangeLoInclusive) != 0;
  const bool hi_inc = (flags & LambScalar::kInRangeHiInclusive) != 0;
  Val* span = u.b.CreateSub(hi, lo);
  if (lo_inc && hi_inc) {
    return u.b.CreateAnd(
        is_unsigned ? u.Ule(lo, hi) : u.b.CreateICmpSLE(lo, hi),
        u.b.CreateICmpULE(u.b.CreateSub(x, lo), span));
  }
  Val* ordered = is_unsigned ? u.Ult(lo, hi) : u.Slt(lo, hi);
  if (lo_inc) {
    return u.b.CreateAnd(ordered,
                         u.b.CreateICmpULT(u.b.CreateSub(x, lo), span));
  }
  if (hi_inc) {
    return u.b.CreateAnd(ordered,
                         u.b.CreateICmpULT(u.b.CreateSub(hi, x), span));
  }
  return u.b.CreateAnd(
      ordered, u.b.CreateICmpULT(u.b.CreateSub(x, u.b.CreateAdd(lo, one)),
                                 u.b.CreateSub(span, one)));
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
                       string_view target_features) {
  const unsigned elem_bytes = is_64 ? 8U : 4U;
  Ty* elem_ty = is_64 ? u.i64 : u.i32;
  Val* dst_ptr = u.b.CreateInBoundsGEP(elem_ty, dst_base, cursor);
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
        u.Intrinsic(llvm::Intrinsic::x86_avx512_mask_compress,
                    {vec->getType()}),
        {vec, llvm::Constant::getNullValue(vec->getType()), mask});
    auto* st = u.b.CreateStore(comp, dst_ptr);
    st->setAlignment(llvm::Align(elem_bytes));
    return;
  }
#else
  (void)target_features;
#endif
  if (width == 2U) {
    Val* m0 = u.b.CreateExtractElement(mask, u.I32(0));
    Val* e0 = u.b.CreateExtractElement(vec, u.I32(0));
    Val* e1 = u.b.CreateExtractElement(vec, u.I32(1));
    auto* st0 = u.b.CreateStore(u.b.CreateSelect(m0, e0, e1), dst_ptr);
    st0->setAlignment(llvm::Align(elem_bytes));
    auto* st1 = u.b.CreateStore(
        e1, u.b.CreateInBoundsGEP(elem_ty, dst_base,
                                  u.b.CreateAdd(cursor, u.I64(1))));
    st1->setAlignment(llvm::Align(elem_bytes));
    return;
  }
  Ty* mask_int_ty = u.b.getIntNTy(width);
  Val* mask64 = u.b.CreateZExt(u.b.CreateBitCast(mask, mask_int_ty), u.i64);
#if defined(__x86_64__) || defined(_M_X64)
  auto get_lut_gv = [&](string_view name, llvm::Constant* init) {
    if (auto* existing = fn->getParent()->getGlobalVariable(name, true)) {
      return existing;
    }
    auto* gv = new llvm::GlobalVariable(
        *fn->getParent(), init->getType(), /*isConstant=*/true,
        llvm::GlobalValue::PrivateLinkage, init, name);
    gv->setAlignment(llvm::Align(16));
    gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
    return gv;
  };
  if (has_feat("+avx2") &&
      ((!is_64 && (width == 4U || width == 8U)) || (is_64 && width == 4U))) {
    if (!is_64 && width == 4U) {
      array<uint32_t, 16 * 4> lut{};
      for (unsigned m = 0; m < 16; ++m) {
        unsigned p = 0;
        for (unsigned j = 0; j < 4; ++j) {
          if (m & (1U << j)) lut[m * 4 + p++] = j;
        }
      }
      auto* gv = get_lut_gv("lamb.m9.i32.lut4",
                            llvm::ConstantDataArray::get(*u.ctx, lut));
      Ty* v4i32 = llvm::FixedVectorType::get(u.i32, 4);
      Ty* v4f32 = llvm::FixedVectorType::get(u.b.getFloatTy(), 4);
      auto* idx32 = u.b.CreateLoad(
          v4i32, u.b.CreateInBoundsGEP(u.i32, gv, u.Shl(mask64, u.I64(2))));
      idx32->setAlignment(llvm::Align(16));
      Val* perm = u.b.CreateCall(
          u.Intrinsic(llvm::Intrinsic::x86_avx_vpermilvar_ps, {}),
          {u.b.CreateBitCast(vec, v4f32), idx32});
      auto* st = u.b.CreateStore(u.b.CreateBitCast(perm, v4i32), dst_ptr);
      st->setAlignment(llvm::Align(4));
      return;
    }
    Ty* v8i32 = llvm::FixedVectorType::get(u.i32, 8);
    if (!is_64) {
      array<uint8_t, 256 * 8> lut{};
      for (unsigned m = 0; m < 256; ++m) {
        unsigned p = 0;
        for (unsigned j = 0; j < 8; ++j) {
          if (m & (1U << j)) lut[m * 8 + p++] = static_cast<uint8_t>(j);
        }
      }
      auto* gv = get_lut_gv("lamb.m9.i32.lut8",
                            llvm::ConstantDataArray::get(*u.ctx, lut));
      Ty* v8i8 = llvm::FixedVectorType::get(u.i8, 8);
      auto* idx8 = u.b.CreateLoad(
          v8i8, u.b.CreateInBoundsGEP(u.i8, gv, u.Shl(mask64, u.I64(3))));
      idx8->setAlignment(llvm::Align(8));
      Val* perm =
          u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::x86_avx2_permd, {}),
                         {vec, u.b.CreateZExt(idx8, v8i32)});
      auto* st = u.b.CreateStore(perm, dst_ptr);
      st->setAlignment(llvm::Align(4));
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
      auto* gv = get_lut_gv("lamb.m9.i64.lut4",
                            llvm::ConstantDataArray::get(*u.ctx, lut));
      auto* idx32 = u.b.CreateLoad(
          v8i32, u.b.CreateInBoundsGEP(u.i32, gv, u.Shl(mask64, u.I64(3))));
      idx32->setAlignment(llvm::Align(16));
      Val* as32 = u.b.CreateBitCast(vec, v8i32);
      Val* perm = u.b.CreateCall(
          u.Intrinsic(llvm::Intrinsic::x86_avx2_permd, {}), {as32, idx32});
      auto* st = u.b.CreateStore(perm, dst_ptr);
      st->setAlignment(llvm::Align(8));
    }
    return;
  }
#endif
  BB* pre = u.b.GetInsertBlock();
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
      u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}), {m_phi, u.b.getTrue()});
  Val* ev = u.b.CreateExtractElement(vec, u.b.CreateTrunc(bit, u.i32));
  auto* st =
      u.b.CreateStore(ev, u.b.CreateInBoundsGEP(elem_ty, dst_base, c_phi));
  st->setAlignment(llvm::Align(elem_bytes));
  m_phi->addIncoming(u.And(m_phi, u.Sub(m_phi, u.I64(1))), body);
  c_phi->addIncoming(u.b.CreateAdd(c_phi, u.I64(1), "", true, false), body);
  Br(u, hdr);
  SetIP(u, done);
}

// E7a: constant <= 16-slot LUT for pure simple CASE on INT64 key. Uses
// SSSE3/AVX2 pshufb or NEON tbl1 for byte values (portable fallback otherwise),
// keeping ELSE/NULL slots separate and returning ELSE when key is NULL.
SsaLane EmitCaseLut(IrUnit& u, const LambScalar::CaseLutView& h,
                    const SsaLane& key) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  Val* rel = u.Sub(key.bits, u.I64(U64(h.base)));
  Val* in_rng = u.And(u.Not(key.is_null),
                      u.Ult(rel, u.I64(static_cast<uint64_t>(h.span))));
  Val* idx = u.Sel(in_rng, rel, u.I64(0));
  Val* lut_val = nullptr;
  if (h.all_byte_values) {
    array<uint8_t, 16> bytes{};
    for (uint8_t s = 0; s < 16; ++s) {
      bytes[s] = static_cast<uint8_t>(h.values[s] & 0xFF);
    }
    const auto feats = jit_detail::TryGetHostTargetFeaturesLE();
    Val* picked =
        u.TryEmitSimdByteLut16(bytes, idx, feats ? *feats : std::string_view{});
    if (!picked) {
      auto* init = llvm::ConstantDataArray::get(*u.ctx, bytes);
      auto* gv = new llvm::GlobalVariable(
          *fn->getParent(), init->getType(), /*isConstant=*/true,
          llvm::GlobalValue::PrivateLinkage, init, "lamb.case.lut8");
      gv->setAlignment(llvm::Align(16));
      gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      picked = u.LoadAt(u.i8, gv, idx);
    }
    lut_val = u.Z64(picked);
  } else {
    array<uint64_t, 17> table{};
    for (uint8_t s = 0; s < 16; ++s) table[s] = U64(h.values[s]);
    table[16] = U64(h.else_val);
    auto* init = llvm::ConstantDataArray::get(*u.ctx, table);
    auto* gv = new llvm::GlobalVariable(
        *fn->getParent(), init->getType(), /*isConstant=*/true,
        llvm::GlobalValue::PrivateLinkage, init, "lamb.case.lut64");
    gv->setAlignment(llvm::Align(alignof(int64_t)));
    gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
    Val* safe_idx = u.Sel(in_rng, rel, u.I64(16));
    lut_val = u.LoadAt(u.i64, gv, safe_idx);
  }
  Val* final_bits = u.Sel(in_rng, lut_val, u.I64(U64(h.else_val)));
  Val* slot_null =
      u.Ne(u.And(u.LShr(u.I64(h.null_mask), idx), u.I64(1)), u.I64(0));
  Val* final_null = u.Sel(in_rng, slot_null, u.b.getInt1(h.else_is_null));
  return {final_bits, final_null, false};
}

// Exact signed high 64 bits of `a * b` on `<W x i64>` via four unsigned
// 32x32->64 products plus Hacker's Delight §8-2 signed correction. Avoids
// `<W x i128>` multiplies, which LLVM scalarizes on x86-64 into per-lane
// `vpextrq`/`mulxq`/`imulq`/`vmovq` sequences with heavy GPR spilling and
// backend compile bloat (lowers to `vpmuludq` on AVX2/AVX-512, `umull` on
// NEON).
Val* EmitSignedMulHi64Vec(IrUnit& u, Val* a, Val* b, unsigned width) {
  auto splat = [&](uint64_t c) {
    return u.b.CreateVectorSplat(width, u.I64(c));
  };
  Val* lo_mask = splat(0xFFFFFFFFULL);
  Val* s32 = splat(32);
  Val* s63 = splat(63);
  Val* a_lo = u.b.CreateAnd(a, lo_mask);
  Val* a_hi = u.b.CreateLShr(a, s32);
  Val* b_lo = u.b.CreateAnd(b, lo_mask);
  Val* b_hi = u.b.CreateLShr(b, s32);
  Val* p00 = u.b.CreateMul(a_lo, b_lo);
  Val* p01 = u.b.CreateMul(a_lo, b_hi);
  Val* p10 = u.b.CreateMul(a_hi, b_lo);
  Val* p11 = u.b.CreateMul(a_hi, b_hi);
  Val* mid = u.b.CreateAdd(
      u.b.CreateAdd(u.b.CreateLShr(p00, s32), u.b.CreateAnd(p01, lo_mask)),
      u.b.CreateAnd(p10, lo_mask));
  Val* uhi = u.b.CreateAdd(
      u.b.CreateAdd(p11, u.b.CreateLShr(p01, s32)),
      u.b.CreateAdd(u.b.CreateLShr(p10, s32), u.b.CreateLShr(mid, s32)));
  Val* a_neg = u.b.CreateAnd(u.b.CreateAShr(a, s63), b);
  Val* b_neg = u.b.CreateAnd(u.b.CreateAShr(b, s63), a);
  return u.b.CreateSub(u.b.CreateSub(uhi, a_neg), b_neg);
}

// Direct unsigned lexicographic comparison of two 16B zero-padded StringSlice
// descriptors (8B-aligned, active non-NULL lanes only). When `*_ext_base` is
// non-null (a `kSliceHeader8` frame-resident descriptor), offset 8 holds an
// `i64` copy-relocatable body word offset into `*_ext_base` for `len > 12`
// instead of a raw `ptr`, avoiding mixed `i64`/`ptr` allocas and SROA
// `inttoptr` casts.
Val* EmitStringSliceComparison(IrUnit& u, BO op, Val* lhs_slot, Val* rhs_slot,
                               Val* lhs_ext_base, Val* rhs_ext_base) {
  static_assert(sizeof(StringSlice) == 16 && alignof(StringSlice) == 8 &&
                offsetof(StringSlice, length) == 0 &&
                offsetof(StringSlice, prefix) == 4 &&
                offsetof(StringSlice, tail) == 8 &&
                StringSlice::kInlineLimit == 12);
  static_assert(std::endian::native == std::endian::little ||
                std::endian::native == std::endian::big);
  auto load_ext_ptr = [&](Val* tail, Val* ext_base) -> Val* {
    if (ext_base != nullptr) {
      Val* body_off = u.Load(u.i64, tail);
      return Gep(u, u.i64, ext_base, u.Add(body_off, u.I64(1)));
    }
    return u.Load(u.ptr, tail);
  };
  if (op == BO::kEquals || op == BO::kNotEquals) {
    // Word 0 holds {uint32_t length, char prefix[4]} (zero-padded).
    Val* l_w0 = u.Load(u.i64, lhs_slot);
    Val* r_w0 = u.Load(u.i64, rhs_slot);
    Val* eq = u.IfElse(
        u.Eq(l_w0, r_w0), "slice.eq.head",
        [&]() -> Val* {
          Val* len = u.Load(u.i32, lhs_slot);
          Val* l_tail = Gep(u, u.i8, lhs_slot, u.I64(8));
          Val* r_tail = Gep(u, u.i8, rhs_slot, u.I64(8));
          return u.IfElse(
              u.Ule(len, u.I32(StringSlice::kInlineLimit)), "slice.eq.inline",
              [&]() -> Val* {
                // Zero-padded inlined_tail[8] compares in one 8B word.
                return u.Eq(u.Load(u.i64, l_tail), u.Load(u.i64, r_tail));
              },
              [&]() -> Val* {
                // len > 12 => len - 4 >= 9 > 0; prefix[0..3] already matched.
                Val* lp =
                    Gep(u, u.i8, load_ext_ptr(l_tail, lhs_ext_base), u.I64(4));
                Val* rp =
                    Gep(u, u.i8, load_ext_ptr(r_tail, rhs_ext_base), u.I64(4));
                return u.Eq(EmitMemcmp(u, lp, rp, u.Sub(len, u.I32(4))),
                            u.I32(0));
              });
        },
        [&]() -> Val* { return BFalse(u); });
    return u.Z64(op == BO::kEquals ? eq : u.Not(eq));
  }
  auto to_be = [&](Val* v) -> Val* {
    if constexpr (std::endian::native == std::endian::little) {
      return u.b.CreateCall(u.Intrinsic(Intr::bswap, {v->getType()}), {v});
    }
    return v;
  };
  const auto spred = *CmpPred(op);
  const auto upred = *UCmpPred(op);
  // Zero-padded prefix[4] (and inlined_tail[8] below): if the first differing
  // byte index k >= min(ll, rl), the shorter side holds 0x00 at k while the
  // longer side holds a non-zero byte, so unsigned big-endian order still
  // yields shorter < longer. Ties break on length to handle embedded NULs.
  Val* lp = to_be(u.Load(u.i32, Gep(u, u.i8, lhs_slot, u.I64(4))));
  Val* rp = to_be(u.Load(u.i32, Gep(u, u.i8, rhs_slot, u.I64(4))));
  Val* res = u.IfElse(
      u.Ne(lp, rp), "slice.ord.pfx",
      [&]() -> Val* { return u.b.CreateICmp(upred, lp, rp); },
      [&]() -> Val* {
        Val* ll = u.Load(u.i32, lhs_slot);
        Val* rl = u.Load(u.i32, rhs_slot);
        Val* min_len = u.Sel(u.Ule(ll, rl), ll, rl);
        return u.IfElse(
            u.Ule(min_len, u.I32(4)), "slice.ord.short",
            [&]() -> Val* { return u.b.CreateICmp(upred, ll, rl); },
            [&]() -> Val* {
              Val* l_inl = u.Ule(ll, u.I32(StringSlice::kInlineLimit));
              Val* r_inl = u.Ule(rl, u.I32(StringSlice::kInlineLimit));
              Val* l_tail = Gep(u, u.i8, lhs_slot, u.I64(8));
              Val* r_tail = Gep(u, u.i8, rhs_slot, u.I64(8));
              return u.IfElse(
                  u.And(l_inl, r_inl), "slice.ord.inline",
                  [&]() -> Val* {
                    Val* lt = to_be(u.Load(u.i64, l_tail));
                    Val* rt = to_be(u.Load(u.i64, r_tail));
                    return u.Sel(u.Eq(lt, rt), u.b.CreateICmp(upred, ll, rl),
                                 u.b.CreateICmp(upred, lt, rt));
                  },
                  [&]() -> Val* {
                    // min_len > 4 => min_len - 4 >= 1. Non-inbounds GEP on
                    // the unselected inline tail is never dereferenced.
                    Val* l_rest =
                        u.Sel(l_inl, l_tail,
                              Gep(u, u.i8, load_ext_ptr(l_tail, lhs_ext_base),
                                  u.I64(4)));
                    Val* r_rest =
                        u.Sel(r_inl, r_tail,
                              Gep(u, u.i8, load_ext_ptr(r_tail, rhs_ext_base),
                                  u.I64(4)));
                    Val* cmp =
                        EmitMemcmp(u, l_rest, r_rest, u.Sub(min_len, u.I32(4)));
                    return u.Sel(u.Eq(cmp, u.I32(0)),
                                 u.b.CreateICmp(upred, ll, rl),
                                 u.b.CreateICmp(spred, cmp, u.I32(0)));
                  });
            });
      });
  return u.Z64(res);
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
    if (expected == ValueType::kNumeric) {
      if (out_slot != nullptr) {
        *out_slot = value.AsNumeric();
        return {0, 0};
      }
      const auto* stored = arena->StoreNumeric(value.AsNumeric());
      if (!stored) return {0, 2};
      return {std::bit_cast<uint64_t>(stored), 0};
    }
    if (expected == ValueType::kDouble)
      return {std::bit_cast<uint64_t>(value.value.double_value), 0};
    if (expected == ValueType::kDate)
      return {std::bit_cast<uint64_t>(value.DateDays()), 0};
    if (expected == ValueType::kTime)
      return {std::bit_cast<uint64_t>(value.AsTimeNanos()), 0};
    if (expected == ValueType::kInt64)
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
  if (lit_scale <= col_scale) {
    const uint64_t diff = col_scale - lit_scale;
    if (l_int == 0) {
      q = 0;
    } else if (diff > 18) {
      dir = l_int > 0 ? 1 : -1;
    } else if (l_int > kI64Max128) {
      dir = 1;
    } else if (l_int < kI64Min128) {
      dir = -1;
    } else {
      const __int128 t = l_int * static_cast<__int128>(pow10_u128(diff));
      if (t > kI64Max128) {
        dir = 1;
      } else if (t < kI64Min128) {
        dir = -1;
      } else {
        q = static_cast<int64_t>(t);
      }
    }
  } else {
    const uint64_t diff = lit_scale - col_scale;
    const auto p = static_cast<__int128>(pow10_u128(diff));
    __int128 q128 = l_int / p;
    __int128 r128 = l_int % p;
    if (r128 < 0) {
      q128 -= 1;
      r128 += p;
    }
    exact = (r128 == 0);
    if (q128 > kI64Max128) {
      dir = 1;
    } else if (q128 < kI64Min128) {
      dir = -1;
    } else {
      q = static_cast<int64_t>(q128);
    }
  }
  const BO cmp_op = LambScalar::IsDistinct(op) ? BO::kEquals : op;
  if (cmp_op == BO::kEquals) {
    return (dir == 0 && exact) ? JitWordResult{U64(q), kDec64CmpEq}
                               : JitWordResult{0, kDec64CmpAlwaysFalse};
  }
  if (cmp_op == BO::kNotEquals) {
    return (dir == 0 && exact) ? JitWordResult{U64(q), kDec64CmpNe}
                               : JitWordResult{0, kDec64CmpAlwaysTrue};
  }
  const bool want_gt =
      cmp_op == BO::kGreaterThan || cmp_op == BO::kGreaterThanEquals;
  const bool strict_le =
      cmp_op == BO::kLessThan || cmp_op == BO::kGreaterThanEquals;
  uint64_t mode = kDec64CmpAlwaysFalse;
  int64_t bound = 0;
  if (dir > 0) {
    mode = kDec64CmpAlwaysTrue;
  } else if (dir < 0) {
    mode = kDec64CmpAlwaysFalse;
  } else if (!exact) {
    mode = kDec64CmpLe;
    bound = q;
  } else if (!strict_le) {
    mode = kDec64CmpLe;
    bound = q;
  } else if (q == std::numeric_limits<int64_t>::min()) {
    mode = kDec64CmpAlwaysFalse;
  } else {
    mode = kDec64CmpLe;
    bound = q - 1;
  }
  if (want_gt) {
    if (mode == kDec64CmpAlwaysTrue) {
      mode = kDec64CmpAlwaysFalse;
    } else if (mode == kDec64CmpAlwaysFalse) {
      mode = kDec64CmpAlwaysTrue;
    } else {
      mode = kDec64CmpGt;
    }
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
    inst.arity = second == ValueType::kNull ? 1 : 2;
  }
  auto read = [](ValueType type, uint64_t word, bool missing) {
    if (missing || type == ValueType::kNull) return Value();
    if (type == ValueType::kNumeric)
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
  if ((result == ValueType::kNumeric) != want_ptr_result) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return {0, 2};
  }
  if ((first == ValueType::kNumeric && !lhs_null &&
       l_scale > Numeric128::kMaxScale) ||
      (second == ValueType::kNumeric && !rhs_null &&
       r_scale > Numeric128::kMaxScale)) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return {0, 2};
  }
  Numeric128 l_num{};
  Numeric128 r_num{};
  uint64_t lhs_word = l_lo;
  uint64_t rhs_word = r_lo;
  if (!lhs_null && first == ValueType::kNumeric) {
    l_num = Numeric128::FromRaw(l_hi, l_lo, static_cast<uint8_t>(l_scale));
    lhs_word = std::bit_cast<uint64_t>(&l_num);
  }
  if (!rhs_null && second == ValueType::kNumeric) {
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
  if (result == ValueType::kNumeric) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return {0, 2};
  }
  return FixedResult(result, arena, [&] {
    auto view = [&](const void* ptr, unsigned i) {
      return StageTextView(ptr, tag & (1u << (16 + i)));
    };
    if (LambScalar::SliceInput(first)) {
      const std::string_view in_sv = view(p0, 0);
      if (id == ScalarFunctionId::kRegexpContains &&
          first == ValueType::kVarChar && second == ValueType::kVarChar &&
          result == ValueType::kInt64 && p1 != nullptr &&
          IsValidUtf8Text(in_sv)) {
        const std::string_view pat = view(p1, 1);
        const std::string_view lit = ExtractRequiredRegexLiteral(pat);
        if (!lit.empty() && in_sv.find(lit) == std::string_view::npos) {
          return StatusOr<Value>(Value(false));
        }
      }
      return ExecuteSliceBuiltin(
          id, first == ValueType::kBytes, in_sv,
          p1 != nullptr ? view(p1, 1) : std::string_view{},
          last == ValueType::kInt64 ? std::bit_cast<int64_t>(third) : 1);
    }
    if (id == ScalarFunctionId::kDateTrunc && first == ValueType::kDate &&
        second == ValueType::kVarChar && last == ValueType::kNull &&
        p1 != nullptr) {
      if (auto truncated = TryTruncDateByUnit(std::bit_cast<int64_t>(lhs),
                                              ParseDatePartUnit(view(p1, 1)))) {
        return StatusOr<Value>(Value::DateFromDays(*truncated));
      }
    }
    auto read = [&](ValueType type, uint64_t word, const void* ptr,
                    unsigned i) {
      if (type == ValueType::kNull) return Value();
      if (!LambScalar::SliceInput(type))
        return LambScalar::FixedValue(type, std::bit_cast<int64_t>(word));
      if (ptr == nullptr) return Value();
      auto data = view(ptr, i);
      return type == ValueType::kBytes ? Value::Bytes(data)
                                       : Value(std::string(data));
    };
    const Value args[] = {read(first, lhs, p0, 0), read(second, rhs, p1, 1),
                          read(last, third, p2, 2)};
    return ExecuteFixedBuiltin(id, {args, last != ValueType::kNull     ? 3U
                                          : second != ValueType::kNull ? 2U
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

// E13 + E17: EXTRACT(part FROM c) for a TIME or DATE lane group. `in_range`
// means the payload is already proven inside its type's domain.
SsaLane EmitDatePartSsa(IrUnit& u, ScalarFunctionId part, bool from_time,
                        const SsaLane& c, bool in_range, uint64_t cache_key,
                        CivilCache& cache, Val** err) {
  using enum ScalarFunctionId;
  Val *nn = u.Not(c.is_null), *zero = LaneC(c.bits, 0);
  auto outside = [&](int64_t lo, int64_t hi) {
    Val* oob =
        in_range ? LaneB(c.is_null, false) : EmitOutside(u, c.bits, lo, hi);
    *err = u.And(nn, oob);
    return oob;
  };
  auto sanitize = [&](Val* oob) {
    return u.Sel(u.Or(c.is_null, oob), zero, c.bits);
  };
  auto plus = [&](Val* v, uint64_t k) { return u.Add(v, LaneC(v, k)); };
  if (from_time) {
    Val* safe = sanitize(outside(kTimeMinNanos, kTimeMaxNanos));
    return {EmitTimePartMulhi(u, safe, part), c.is_null};
  }
  // DATE has midnight clock fields. Keep the input NULL and failure masks.
  if (LambScalar::IsTimeClockPart(part)) {
    (void)outside(kDateMinDays, kDateMaxDays);
    return {zero, c.is_null};
  }
  if (part == kExtractIsoyear || part == kExtractIsoweek) {
    Val* safe = sanitize(outside(kDateMinDays, kDateMaxDays));
    const CivilPartsIr cp = EmitNeriSchneiderCivil(
        u, u.Sub(plus(safe, 3), EmitWeekdayMulhi(u, safe, 3U)));
    return {part == kExtractIsoyear ? cp.y : plus(EmitDiv7Small(u, cp.ord), 1),
            c.is_null};
  }
  auto [it, fresh] = cache.try_emplace(cache_key);
  if (fresh) {
    Val* oob = outside(kDateMinDays, kDateMaxDays);
    Val* safe = sanitize(oob);
    const CivilPartsIr cp = EmitNeriSchneiderCivil(u, safe);
    Val* wd3 = EmitWeekdayMulhi(u, safe, 3U);
    it->second = CivilDateIr{oob, cp, wd3, EmitWeekdayMulhi(u, safe, 4U)};
  }
  const CivilDateIr& cv = it->second;
  *err = u.And(nn, cv.oob);
  switch (part) {
    case kExtractYear:
      return {cv.cp.y, c.is_null};
    case kExtractMonth:
      return {cv.cp.m, c.is_null};
    case kExtractDay:
      return {cv.cp.d, c.is_null};
    case kExtractQuarter:
      return {cv.cp.q, c.is_null};
    case kExtractDayofyear:
      return {plus(cv.cp.ord, 1), c.is_null};
    case kExtractDayofweek:
      return {plus(cv.weekday4, 1), c.is_null};
    case kExtractWeekday:
      return {plus(cv.weekday3, 1), c.is_null};
    default:
      return {EmitDiv7Small(u, u.Sub(plus(cv.cp.ord, 7), cv.weekday4)),
              c.is_null};
  }
}

// CAST / SAFE_CAST among BOOL, INT64, DATE, and DOUBLE. A DOUBLE result is
// returned in its floating type. `in_range` skips the DATE domain check.
SsaLane EmitFixedCastSsa(IrUnit& u, const LambScalar::Inst& inst,
                         const LambScalar::Inst& source, const SsaLane& arg,
                         bool in_range, Val** err) {
  auto result = [&](Val* bits, Val* invalid) -> SsaLane {
    if (inst.kind == LambScalar::Kind::kSafeCast) {
      return {bits, u.Or(arg.is_null, invalid)};
    }
    *err = invalid;
    return {bits, arg.is_null};
  };
  if (inst.predicate_result) {
    // NaN is true. Both signs of floating zero are false.
    Val* nonzero = nullptr;
    if (arg.is_double) {
      Val* f = EmitLaneToF64(u, arg);
      nonzero = u.b.CreateFCmpUNE(f, llvm::ConstantFP::get(f->getType(), 0.0));
    } else {
      nonzero = u.Ne(arg.bits, LaneC(arg.bits, 0));
    }
    return {LaneZ(u, nonzero, arg.bits), arg.is_null};
  }
  // An explicit BOOL -> INT64 drops the predicate domain but keeps the
  // physical word, including UNKNOWN's null flag.
  if (source.type == inst.type ||
      (LambScalar::Predicate(source) && inst.type == ValueType::kInt64)) {
    return arg;
  }
  if (source.type == ValueType::kDate || inst.type == ValueType::kDate) {
    // DATE stores signed epoch days. Only the integer-to-DATE direction
    // requires a positive year (TryFormatDateDays).
    if (inst.type != ValueType::kDate || in_range) return arg;
    using namespace std::chrono;
    constexpr auto first =
        sys_days{year{1} / January / 1}.time_since_epoch().count();
    return result(arg.bits,
                  u.And(u.Not(arg.is_null),
                        EmitOutside(u, arg.bits, first, kDateMaxDays)));
  }
  Val* number = EmitLaneToF64(u, arg);
  if (inst.type == ValueType::kDouble) return {number, arg.is_null, true};
  // CastToInteger rounds ties away from zero. Ordered comparisons also reject
  // NaN. Keep poison out of FPToSI even in skipped arms.
  Ty* fty = number->getType();
  Val* zero = llvm::ConstantFP::get(fty, 0.0);
  Val* rounded = u.b.CreateCall(u.Intrinsic(Intr::round, {fty}),
                                {u.Sel(arg.is_null, zero, number)});
  Val* valid =
      u.And(u.b.CreateFCmpOGE(rounded, llvm::ConstantFP::get(fty, -0x1p63)),
            u.b.CreateFCmpOLT(rounded, llvm::ConstantFP::get(fty, 0x1p63)));
  return result(
      u.b.CreateFPToSI(u.Sel(valid, rounded, zero), LaneTy(number, u.i64)),
      u.Not(valid));
}

// E4 + E19: INT64 DIV / MOD by a compile-time constant (`nonneg`: dividend is
// known >= 0; `fits_i32`: dividend is known to fit in i32).
SsaLane EmitDivModByImm(IrUnit& u, bool is_mod, int64_t d, const SsaLane& l,
                        Val* en, bool nonneg, bool fits_i32, Val** err) {
  Val *x = l.bits, *nn = u.Not(en);
  auto k = [&](uint64_t v) { return LaneC(x, v); };
  auto from_quotient = [&](Val* q) -> SsaLane {
    return {is_mod ? u.Sub(x, u.Mul(q, k(U64(d)))) : q, en};
  };
  const SignedDivMagicI64 magic = ComputeSignedDivMagicI64(d);
  const uint64_t flags = magic.shift_and_flags;
  const uint64_t s = flags & LambScalar::kDivMagicShiftMask;
  *err = LaneB(en, false);
  switch (ClassifyDivMagic(flags)) {
    case DivClass::kZero:
      *err = nn;
      return {k(0), en};
    case DivClass::kPosOne:
      return {is_mod ? k(0) : x, en};
    case DivClass::kNegOne:
      *err = u.And(nn, u.Eq(x, k(U64(kI64Min))));
      return {is_mod ? k(0) : u.b.CreateNeg(x), en};
    case DivClass::kPow2Pos: {
      if (nonneg) {
        return {is_mod ? u.And(x, k((uint64_t{2} << s) - 1U))
                       : u.LShr(x, k(s + 1U)),
                en};
      }
      Val* adj = u.LShr(u.b.CreateAShr(x, k(s)), k(63U - s));
      Val* q = u.b.CreateAShr(u.Add(x, adj), k(s + 1U));
      return {is_mod ? u.Sub(x, u.Shl(q, k(s + 1U))) : q, en};
    }
    case DivClass::kPow2Neg: {
      const auto sh =
          static_cast<unsigned>(std::countr_zero(uint64_t{0} - U64(d)));
      if (sh == 63U) {
        Val* is_min = u.Eq(x, k(U64(kI64Min)));
        return {is_mod ? u.Sel(is_min, k(0), x) : LaneZ(u, is_min, x), en};
      }
      if (nonneg) {
        return {is_mod ? u.And(x, k((uint64_t{1} << sh) - 1U))
                       : u.b.CreateNeg(u.LShr(x, k(sh))),
                en};
      }
      Val* adj = u.LShr(u.b.CreateAShr(x, k(sh - 1U)), k(64U - sh));
      Val* q_pos = u.b.CreateAShr(u.Add(x, adj), k(sh));
      return {is_mod ? u.Sub(x, u.Shl(q_pos, k(sh))) : u.b.CreateNeg(q_pos),
              en};
    }
    case DivClass::kI32Magic:
      if (fits_i32) {
        const auto s32 = (flags & LambScalar::kDivMagicI32ShiftMask) >>
                         LambScalar::kDivMagicI32ShiftOff;
        const auto mul32 = std::bit_cast<int32_t>(
            static_cast<uint32_t>(flags >> LambScalar::kDivMagicI32MulOff));
        Ty* t32 = LaneTy(x, u.i32);
        Val* x32 = u.b.CreateTrunc(x, t32);
        Val* prod = u.Mul(u.b.CreateSExt(x32, x->getType()),
                          k(U64(static_cast<int64_t>(mul32))));
        Val* q32 = u.b.CreateTrunc(u.LShr(prod, k(32)), t32);
        if ((flags & LambScalar::kDivMagicI32Add) != 0) q32 = u.Add(q32, x32);
        if ((flags & LambScalar::kDivMagicI32Sub) != 0) q32 = u.Sub(q32, x32);
        if (s32 > 0) q32 = u.b.CreateAShr(q32, LaneC(q32, s32));
        q32 = u.Add(q32, u.LShr(q32, LaneC(q32, 31)));
        return from_quotient(u.b.CreateSExt(q32, x->getType()));
      }
      [[fallthrough]];
    default: {
      Val* q = EmitSignedMulHi64(u, x, k(U64(magic.mul)));
      if ((flags & LambScalar::kDivMagicAdd) != 0) q = u.Add(q, x);
      if ((flags & LambScalar::kDivMagicSub) != 0) q = u.Sub(q, x);
      if (s > 0) q = u.b.CreateAShr(q, k(s));
      return from_quotient(u.Add(q, u.LShr(q, k(63))));
    }
  }
}

// Inputs are already typed by LambScalar. Only errors produced here can be
// absorbed by SAFE_* functions. The enclosing stage propagates child errors.
// `checked == false` drops the overflow check of ABS. DOUBLE results are
// returned in their floating type.
optional<SsaLane> EmitNumericBuiltin(IrUnit& u, ScalarFunctionId id,
                                     const SsaLane& arg, const SsaLane* right,
                                     bool floating, Val** failed,
                                     bool checked) {
  using enum ScalarFunctionId;
  Val* zero = LaneC(arg.bits, 0);
  auto fconst = [](const Val* like, double v) {
    return llvm::ConstantFP::get(like->getType(), v);
  };
  auto either_null = [&] { return u.Or(arg.is_null, right->is_null); };
  switch (id) {
    case kGreatest:
    case kLeast: {
      const auto& other = right ? *right : arg;
      Val* missing = u.Or(arg.is_null, other.is_null);
      if (!floating) {
        Val* take = id == kGreatest ? u.Sgt(other.bits, arg.bits)
                                    : u.Slt(other.bits, arg.bits);
        return SsaLane{u.Sel(take, other.bits, arg.bits), missing};
      }
      Val *lhs = EmitLaneToF64(u, arg), *rhs = EmitLaneToF64(u, other);
      Val* take = id == kGreatest ? u.b.CreateFCmpOGT(rhs, lhs)
                                  : u.b.CreateFCmpOLT(rhs, lhs);
      Val* nan = fconst(lhs, std::numeric_limits<double>::quiet_NaN());
      return SsaLane{
          u.Sel(u.b.CreateFCmpUNO(lhs, rhs), nan, u.Sel(take, rhs, lhs)),
          missing, true};
    }
    case kSafeAdd:
    case kSafeSubtract:
    case kSafeMultiply:
    case kSafeDivide: {
      const auto op = id == kSafeAdd        ? BO::kAdd
                      : id == kSafeSubtract ? BO::kSubtract
                      : id == kSafeMultiply ? BO::kMultiply
                                            : BO::kDivide;
      Val* invalid = LaneB(arg.is_null, false);
      auto result = floating ? EmitBinaryDoubleSsa(u, op, arg, *right, &invalid)
                             : EmitBinarySsa(u, op, arg, *right, {}, &invalid);
      result.is_null = u.Or(result.is_null, invalid);
      return result;
    }
    case kSafeNegate: {
      if (arg.is_double) return EmitUnaryDoubleSsa(u, UO::kMinus, arg);
      Val* invalid = LaneB(arg.is_null, false);
      auto result = EmitUnarySsa(u, UO::kMinus, arg, true, &invalid);
      result.is_null = u.Or(result.is_null, invalid);
      return result;
    }
    case kAbs:
      if (arg.is_double) {
        Val* x = EmitLaneToF64(u, arg);
        return SsaLane{
            u.b.CreateCall(u.Intrinsic(Intr::fabs, {x->getType()}), {x}),
            arg.is_null, true};
      }
      if (checked) {
        *failed = u.And(u.Not(arg.is_null),
                        u.Eq(arg.bits, LaneC(arg.bits, U64(kI64Min))));
      }
      return SsaLane{
          u.Sel(u.Slt(arg.bits, zero), u.b.CreateNeg(arg.bits), arg.bits),
          arg.is_null};
    case kSign: {
      if (!arg.is_double) {
        return SsaLane{u.Sub(LaneZ(u, u.Sgt(arg.bits, zero), arg.bits),
                             LaneZ(u, u.Slt(arg.bits, zero), arg.bits)),
                       arg.is_null};
      }
      Val *x = EmitLaneToF64(u, arg), *z = fconst(x, 0.0);
      Val* v = u.Sel(u.b.CreateFCmpOGT(x, z), fconst(x, 1.0),
                     u.Sel(u.b.CreateFCmpOLT(x, z), fconst(x, -1.0), z));
      return SsaLane{u.Sel(u.b.CreateFCmpUNO(x, x), x, v), arg.is_null, true};
    }
    case kIsInf:
    case kIsNan: {
      if (!arg.is_double) return SsaLane{zero, arg.is_null};
      Val* x = EmitLaneToF64(u, arg);
      Val* hit = id == kIsNan
                     ? u.b.CreateFCmpUNO(x, x)
                     : u.b.CreateFCmpOEQ(
                           u.b.CreateCall(
                               u.Intrinsic(Intr::fabs, {x->getType()}), {x}),
                           fconst(x, std::numeric_limits<double>::infinity()));
      return SsaLane{LaneZ(u, hit, arg.bits), arg.is_null};
    }
    case kRound:
    case kTrunc:
    case kTruncate:
    case kCeil:
    case kCeiling:
    case kFloor: {
      // A supplied precision requires the checked decimal scaling routine.
      if (right) return {};
      if (!arg.is_double) return arg;
      Val* x = EmitLaneToF64(u, arg);
      const auto op = id == kFloor                      ? Intr::floor
                      : id == kRound                    ? Intr::round
                      : id == kTrunc || id == kTruncate ? Intr::trunc
                                                        : Intr::ceil;
      Val* res = u.b.CreateCall(u.Intrinsic(op, {x->getType()}), {x});
      if (op == Intr::round || op == Intr::trunc)
        res = u.Sel(u.b.CreateFCmpUNO(x, x), x, res);
      return SsaLane{res, arg.is_null, true};
    }
    case kInternalBitAnd:
      return SsaLane{u.And(arg.bits, right->bits), either_null()};
    case kInternalBitOr:
      return SsaLane{u.Or(arg.bits, right->bits), either_null()};
    case kInternalBitXor:
      return SsaLane{u.Xor(arg.bits, right->bits), either_null()};
    case kInternalShiftLeft:
    case kInternalShiftRight:
    case kDiv:
    case kMod: {
      // Only signed DIV uses integer division. Ordinary / produces DOUBLE.
      const auto op = id == kDiv                 ? BO::kDivide
                      : id == kMod               ? BO::kModulo
                      : id == kInternalShiftLeft ? BO::kShiftLeft
                                                 : BO::kShiftRight;
      return EmitBinarySsa(u, op, arg, *right, {}, failed);
    }
    case kBitCount: {
      auto* call = u.b.CreateCall(
          u.Intrinsic(Intr::ctpop, {arg.bits->getType()}), {arg.bits});
      if (!call->getType()->isVectorTy())
        jit_detail::SetSignedRangeMetadata(call, 0, 64);
      return SsaLane{call, arg.is_null};
    }
    case kSqrt: {
      if (right) return {};
      Val *x = EmitLaneToF64(u, arg), *z = fconst(x, 0.0);
      Val* neg = u.b.CreateFCmpOLT(x, z);
      *failed = u.And(u.Not(arg.is_null), neg);
      // llvm.sqrt returns poison for strictly negative operands (< -0.0);
      // -0.0 and NaN are preserved (-0.0 is not < 0.0).
      Val* safe_x = u.Sel(u.Or(arg.is_null, neg), z, x);
      return SsaLane{
          u.b.CreateCall(u.Intrinsic(Intr::sqrt, {x->getType()}), {safe_x}),
          arg.is_null, true};
    }
    case kIeeeDivide: {
      if (!right) return {};
      // IEEE_DIVIDE follows IEEE-754 directly without raising on 0 or overflow.
      Val *lhs = EmitLaneToF64(u, arg), *rhs = EmitLaneToF64(u, *right);
      return SsaLane{u.b.CreateFDiv(lhs, rhs), either_null(), true};
    }
    default:
      return {};
  }
}

// Appends the rows `first_row + k` of every lane `k` set in `keep` to
// `rows_out[cursor..)` and returns the advanced cursor. Callers guarantee
// `cursor + width <= capacity`.
Val* EmitAppendRows(IrUnit& u, LFn* fn, Val* keep, Val* first_row,
                    Val* rows_out, Val* cursor, unsigned width,
                    string_view target_features) {
  if (width == 1U) {
    // Rejected lanes overwrite only the unpublished tail.
    u.StoreAt(u.i32, u.b.CreateTrunc(first_row, u.i32), rows_out, cursor,
              alignof(uint32_t), true);
    return u.b.CreateAdd(cursor, u.Z64(keep), "", true, false);
  }
  Ty* mask_ty = u.b.getIntNTy(width);
  Val* mask = u.b.CreateBitCast(keep, mask_ty);
  const bool use_compress =
      width <= 8U ||
      (width == 16U && target_features.find("+avx512f") != string_view::npos);
  if (use_compress) {
    llvm::SmallVector<llvm::Constant*, 16> ramp;
    for (unsigned k = 0; k < width; ++k) ramp.push_back(u.I32(k));
    Val* rows =
        u.Add(u.b.CreateVectorSplat(width, u.b.CreateTrunc(first_row, u.i32)),
              llvm::ConstantVector::get(ramp));
    EmitCompressStore(u, fn, rows, rows_out, cursor, keep, width,
                      /*is_64=*/false, target_features);
    Val* n = u.b.CreateCall(u.Intrinsic(Intr::ctpop, {mask_ty}), {mask});
    return u.b.CreateAdd(cursor, u.Z64(n), "", true, false);
  }
  // C4 narrow groups (16..64 lanes): enumerate the set bits.
  BB* pre = u.b.GetInsertBlock();
  BB* hdr = u.BB(fn, "ar.h");
  BB* body = u.BB(fn, "ar.b");
  BB* done = u.BB(fn, "ar.d");
  Val* bits = u.Z64(mask);
  Br(u, hdr);
  SetIP(u, hdr);
  auto* m = u.b.CreatePHI(u.i64, 2, "ar.m");
  auto* c = u.b.CreatePHI(u.i64, 2, "ar.c");
  m->addIncoming(bits, pre);
  c->addIncoming(cursor, pre);
  CBr(u, u.Ne(m, u.I64(0)), body, done);
  SetIP(u, body);
  u.StoreAt(u.i32, u.b.CreateTrunc(u.Add(first_row, u.Cttz(m)), u.i32),
            rows_out, c, alignof(uint32_t), true);
  m->addIncoming(u.And(m, u.Sub(m, u.I64(1))), body);
  c->addIncoming(u.b.CreateAdd(c, u.I64(1), "", true, false), body);
  Br(u, hdr);
  SetIP(u, done);
  return c;
}

// ---- Codes of `width` consecutive rows from `row`, for any lane width -----

// L21: FastLanes 1024-row transposed layout (contiguous loads, zero gathers).
// `bits` is in [1, 31] (`small`, i32 lanes) or [33, 63] (i64 lanes).
Val* EmitFastLanesCodes(IrUnit& u, Val* base, Val* row, Val* bits, bool small,
                        unsigned width, llvm::MDNode* scope,
                        llvm::MDNode* noalias) {
  const unsigned lane_bits = small ? 32U : 64U;
  const uint64_t rows_per_step = 1024U / lane_bits;
  Ty* et = small ? u.i32 : u.i64;
  Ty* vt = width > 1U ? llvm::FixedVectorType::get(et, width) : et;
  auto log2 = [&](uint64_t v) {
    return u.I64(static_cast<uint64_t>(std::countr_zero(v)));
  };
  Val* step = u.LShr(row, log2(rows_per_step));
  Val* lane_off =
      u.Shl(u.And(row, u.I64(rows_per_step - 1U)), log2(lane_bits / 8U));
  Val* bit_pos = u.Mul(step, bits);
  Val* bit_off = u.And(bit_pos, u.I64(lane_bits - 1U));
  // Each step's lanes occupy one 128-byte transposed word group.
  Val* byte_off =
      u.Or(u.Shl(u.LShr(bit_pos, log2(lane_bits)), u.I64(7)), lane_off);
  auto load_words = [&](Val* off) -> Val* {
    auto* ld = u.Load(vt, u.b.CreateInBoundsGEP(u.i8, base, off), 1);
    if (scope != nullptr) {
      ld->setMetadata(llvm::LLVMContext::MD_alias_scope, scope);
      ld->setMetadata(llvm::LLVMContext::MD_noalias, noalias);
    }
    if constexpr (std::endian::native == std::endian::big) {
      return u.b.CreateCall(u.Intrinsic(Intr::bswap, {vt}), {ld});
    }
    return ld;
  };
  Val* sh = u.b.CreateTrunc(bit_off, et);
  if (width > 1U) sh = u.b.CreateVectorSplat(width, sh);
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
  Val* mask = u.b.CreateTrunc(u.Sub(u.Shl(u.I64(1), bits), u.I64(1)), et);
  return u.And(q, width > 1U ? u.b.CreateVectorSplat(width, mask) : mask);
}

// Codes of 8/16/32/64 bits, returned in lanes of their own width.
Val* EmitByteAlignedCodes(IrUnit& u, Val* base, Val* row, uint8_t bits,
                          unsigned width, bool swap, llvm::MDNode* scope,
                          llvm::MDNode* noalias) {
  Ty* et = u.b.getIntNTy(bits);
  Ty* vt = width > 1U ? llvm::FixedVectorType::get(et, width) : et;
  auto* ld = u.Load(vt, u.b.CreateInBoundsGEP(et, base, row), 1);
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
                       bool msb_first) {
  const unsigned n = (bits + 7U) / 8U;
  Ty* wide = n < 8U ? u.i64 : u.i128;
  Val* bit_pos = u.Mul(row, u.I64(bits));
  Val* at = u.LShr(bit_pos, u.I64(3));
  Val* bit_off = u.And(bit_pos, u.I64(7));
  auto byte_at = [&](Val* off, unsigned pos) -> Val* {
    Val* b = u.b.CreateZExt(u.LoadAt(u.i8, base, off, 1, true), wide);
    return u.Shl(b, llvm::ConstantInt::get(wide, pos));
  };
  Val* spills = u.Ult(u.I64(uint64_t{n} * 8U), u.Add(bit_off, u.I64(bits)));
  Val* acc = u.Sel(
      spills,
      byte_at(u.Sel(spills, u.Add(at, u.I64(n)), at), msb_first ? 0U : n * 8U),
      llvm::ConstantInt::get(wide, 0));
  for (unsigned k = 0; k < n; ++k)
    acc = u.Or(acc, byte_at(u.Add(at, u.I64(k)), (msb_first ? n - k : k) * 8U));
  Val* sh =
      msb_first ? u.Sub(u.I64(uint64_t{n} * 8U + 8U - bits), bit_off) : bit_off;
  Val* code = u.b.CreateTrunc(u.LShr(acc, u.b.CreateZExt(sh, wide)), u.i64);
  return u.And(code,
               u.I64(bits == 64U ? ~uint64_t{0} : (uint64_t{1} << bits) - 1U));
}

// Frame-of-reference values `ref + code * stride` in `elem` lanes. Densely
// packed widths that are not byte-aligned support one lane only.
Val* EmitForBpLanes(IrUnit& u, const StageProgram::EncodedReadSpec& spec,
                    Val* data, Val* ref, Val* stride, Val* row, unsigned width,
                    Ty* elem) {
  const uint8_t bits = spec.width_spec;
  auto splat = [&](Val* v) -> Val* {
    v = u.b.CreateTrunc(v, elem);
    return width > 1U ? u.b.CreateVectorSplat(width, v) : v;
  };
  if (bits == 0U) return splat(ref);
  Val* code = nullptr;
  if (spec.fastlanes && bits != 32U && bits != 64U) {
    code = EmitFastLanesCodes(u, data, row, u.I64(bits), bits <= 31U, width);
  } else if (IsByteAlignedWidth(bits)) {
    code = EmitByteAlignedCodes(u, data, row, bits, width, spec.msb_first);
  } else {
    CHECK_MSG(width == 1U, "dense bit-packed codes are read one at a time");
    code = EmitBitPackedCode(u, data, row, bits, spec.msb_first);
  }
  code = u.b.CreateZExtOrTrunc(code, LaneTy(code, elem));
  return u.Add(splat(ref), u.Mul(code, splat(stride)));
}

// ---- Shared frame evaluator ------------------------------------------------

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambExactAddWindow3(ExactF64Sum* dst, int32_t w0, int64_t l0, int64_t l1,
                        int64_t l2, uint32_t flags) noexcept {
  return ExactF64Sum::TryAddWindow3(dst, static_cast<int>(w0), l0, l1, l2,
                                    static_cast<uint8_t>(flags));
}

K5bWindowState MakeZeroK5bState(IrUnit& u, unsigned W) {
  Val* z64 = W > 1 ? u.b.CreateVectorSplat(W, u.I64(0)) : u.I64(0);
  Val* z1 = W > 1 ? u.b.CreateVectorSplat(W, BFalse(u)) : BFalse(u);
  return {z64, z64, z64, z1, z1, z1};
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
    return W > 1 ? u.b.CreateVectorSplat(W, u.I64(v)) : u.I64(v);
  };
  auto w0v = W > 1 ? u.b.CreateVectorSplat(W, w0_i64) : w0_i64;
  Val* exp = u.b.CreateAnd(u.b.CreateLShr(bits, c64(52)), c64(0x7FFULL));
  Val* base_exp = u.b.CreateAdd(u.b.CreateShl(w0v, c64(5)), c64(1));
  Val* rel = u.b.CreateSub(exp, base_exp);
  Val* in_win = u.b.CreateICmpULE(rel, c64(two_limb ? 31ULL : 63ULL));
  Val* is_zero =
      u.b.CreateICmpEQ(u.b.CreateAnd(bits, c64(0x7FFFFFFFFFFFFFFFULL)), c64(0));
  Val* off = u.b.CreateAnd(rel, c64(31));
  Val* inv_off = u.b.CreateSub(c64(32), off);
  Val* m = u.b.CreateOr(u.b.CreateAnd(bits, c64((uint64_t{1} << 52) - 1)),
                        c64(uint64_t{1} << 52));
  Val* u_low = u.b.CreateAnd(u.b.CreateShl(m, off), c64(0xFFFFFFFFULL));
  Val* u_high = u.b.CreateLShr(m, inv_off);
  Val* neg = u.b.CreateICmpSLT(bits, c64(0));
  Val* s_low = u.b.CreateSelect(neg, u.b.CreateNeg(u_low), u_low);
  Val* s_high = u.b.CreateSelect(neg, u.b.CreateNeg(u_high), u_high);
  // Use CreateLogicalAnd so poison in inactive/NULL `bits` lanes cannot leak
  // into `act`, `seen`, `nnz`, or `oow` (TileView allows uninitialized NULLs).
  Val* act = u.b.CreateLogicalAnd(keep, in_win);
  Val* new_l0 = nullptr;
  Val* new_l1 = nullptr;
  Val* new_l2 = st.l2;
  if (two_limb) {
    new_l0 = u.b.CreateAdd(st.l0, u.b.CreateSelect(act, s_low, c64(0)));
    new_l1 = u.b.CreateAdd(st.l1, u.b.CreateSelect(act, s_high, c64(0)));
  } else {
    Val* is_hi = u.b.CreateICmpNE(u.b.CreateAnd(rel, c64(32)), c64(0));
    Val* add0 = u.b.CreateSelect(
        u.b.CreateLogicalAnd(act, u.b.CreateNot(is_hi)), s_low, c64(0));
    Val* add1 =
        u.b.CreateSelect(act, u.b.CreateSelect(is_hi, s_low, s_high), c64(0));
    Val* add2 =
        u.b.CreateSelect(u.b.CreateLogicalAnd(act, is_hi), s_high, c64(0));
    new_l0 = u.b.CreateAdd(st.l0, add0);
    new_l1 = u.b.CreateAdd(st.l1, add1);
    new_l2 = u.b.CreateAdd(st.l2, add2);
  }
  Val* nnz_bit = u.b.CreateICmpNE(bits, c64(0x8000000000000000ULL));
  Val* step_oow = u.b.CreateLogicalAnd(
      keep, u.b.CreateAnd(u.b.CreateNot(is_zero), u.b.CreateNot(in_win)));
  Val* seen_mask =
      split_oow ? u.b.CreateLogicalAnd(keep, u.b.CreateOr(in_win, is_zero))
                : keep;
  return {
      new_l0,
      new_l1,
      new_l2,
      u.b.CreateOr(st.seen, seen_mask),
      u.b.CreateOr(st.nnz, u.b.CreateLogicalAnd(seen_mask, nnz_bit)),
      split_oow ? step_oow : u.b.CreateOr(st.oow, step_oow),
  };
}

K5bWindowState EmitK5bWindow3Step(IrUnit& u, unsigned W, Val* bits, Val* keep,
                                  Val* w0_i64, const K5bWindowState& st) {
  return EmitK5bWindowStep(u, W, bits, keep, w0_i64, st, /*two_limb=*/false,
                           /*split_oow=*/false);
}

// Adds one K5b window to `dst`; branches to `oom_bb` on allocation failure.
void EmitExactAddWindow(IrUnit& u, LFn* fn, Val* dst, Val* w0, Val* l0, Val* l1,
                        Val* l2, Val* flags, BB* oom_bb) {
  const auto exact_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef);
  auto* callee = u.DeclareHelper("TinylambExactAddWindow3", u.i64,
                                 {u.ptr, u.i32, u.i64, u.i64, u.i64, u.i32},
                                 exact_mem, {}, {0}, false, true);
  Val* ok = u.b.CreateCall(
      callee, {dst, u.b.CreateTrunc(w0, u.i32), l0, l1, l2, flags});
  BB* added = u.BB(fn, "k5b.added");
  CBr(u, u.Eq(ok, u.I64(0)), oom_bb, added, u.UnlikelyWeights());
  SetIP(u, added);
}

// Emits tile-end flush for K5b window state: when `oow == 0 && seen != 0`,
// calls `TinylambExactAddWindow3(dst, w0, l0, l1, l2, flags)`; when
// `oow != 0`, invokes `emit_replay()` (calling `TinylambExactAddBits` without
// committing `l0..l2` so there is zero double-add). Branches to `oom_bb` on

// Strict `a` beats `b` for MIN/MAX over raw 64-bit lanes. Doubles compare
// ordered, so the first-seen zero sign survives {-0.0, +0.0} ties.
Val* EmitExtremeBetter(IrUnit& u, JitStageAggKind kind, Val* a, Val* b) {
  if (kind == JitStageAggKind::kMinInt64) return u.Slt(a, b);
  if (kind == JitStageAggKind::kMaxInt64) return u.Sgt(a, b);
  Ty* f64 = u.b.getDoubleTy();
  Val *af = u.b.CreateBitCast(a, f64), *bf = u.b.CreateBitCast(b, f64);
  return kind == JitStageAggKind::kMinDouble ? u.b.CreateFCmpOLT(af, bf)
                                             : u.b.CreateFCmpOGT(af, bf);
}
// Knuth TwoSum step of an inline-lazy SUM(DOUBLE): the raw bits of `cur + x`
// (or `x` when `is_empty`), and whether they are finite and exact.
Val* EmitIsFiniteBits(IrUnit& u, Val* bits) {
  return u.Ne(u.And(bits, LaneC(bits, 0x7FF0000000000000ULL)),
              LaneC(bits, 0x7FF0000000000000ULL));
}
std::pair<Val*, Val*> EmitInlineSumStep(IrUnit& u, Val* cur, Val* x,
                                        Val* is_empty) {
  Ty* f64 = u.b.getDoubleTy();
  Val *cur_f = u.b.CreateBitCast(cur, f64), *x_f = u.b.CreateBitCast(x, f64);
  Val* sum = u.b.CreateFAdd(cur_f, x_f);
  Val* bb = u.b.CreateFSub(sum, cur_f);
  Val* err = u.b.CreateFAdd(u.b.CreateFSub(cur_f, u.b.CreateFSub(sum, bb)),
                            u.b.CreateFSub(x_f, bb));
  Val* exact = u.b.CreateFCmpOEQ(err, llvm::ConstantFP::get(f64, 0.0));
  Val* bits = u.b.CreateBitCast(sum, u.i64);
  if (is_empty != nullptr) {
    bits = u.Sel(is_empty, x, bits);
    exact = u.b.CreateLogicalOr(is_empty, exact);
  }
  return {bits, u.b.CreateLogicalAnd(EmitIsFiniteBits(u, bits), exact)};
}

// kHash: canonical K14 `HashInt64(key, 0)` == SplitMix64Finalizer(key).
Val* EmitHashInt64(IrUnit& u, Val* k) {
  Val* z = u.Mul(u.Xor(k, u.LShr(k, u.I64(30))), u.I64(0xBF58476D1CE4E5B9ULL));
  z = u.Mul(u.Xor(z, u.LShr(z, u.I64(27))), u.I64(0x94D049BB133111EBULL));
  return u.Xor(z, u.LShr(z, u.I64(31)));
}
// Matches `HashCombine64` in `common/hash.hpp`.
Val* EmitHashCombine64(IrUnit& u, Val* h1, Val* h2) {
  Val* mix = u.Add(u.Add(h2, u.I64(0x9E3779B97F4A7C15ULL)),
                   u.Add(u.Shl(h1, u.I64(6)), u.LShr(h1, u.I64(2))));
  return u.Xor(h1, mix);
}
// `&base[index]` for the 16-byte slot/entry records, plus `off` bytes.
Val* EmitRecord16(IrUnit& u, Val* base, Val* index, uint64_t off) {
  Val* p = u.b.CreateInBoundsGEP(u.i8, base, u.Shl(index, u.I64(4)));
  return off == 0 ? p : u.b.CreateInBoundsGEP(u.i8, p, u.I64(off));
}

void CodegenBuilder::EmitBailIf(LFn* fn, Val* bad, BB* bail_bb,
                                const char* tag) {
  BB* ok = u.BB(fn, tag);
  CBr(u, bad->getType()->isVectorTy() ? u.b.CreateOrReduce(bad) : bad, bail_bb,
      ok, u.UnlikelyWeights());
  SetIP(u, ok);
}

void CodegenBuilder::EmitSoaSlotUpdate(LFn* fn, Val* group,
                                       const SoaAggSlot& sl,
                                       JitStageAggKind kind, Val* valid,
                                       Val* raw, const K5bWindowState* k5b,
                                       Val* k5b_meta, BB* bail_bb,
                                       const char* tag) {
  auto word = [&](size_t w) { return Gep(u, u.i64, group, u.I64(sl.off + w)); };
  auto bump = [&](size_t w, Val* d) {
    Val* p = word(w);
    u.Store(u.Add(u.Load(u.i64, p), d), p);
  };
  if (sl.window_sum) {
    bump(0, k5b->l0);
    bump(1, k5b->l1);
    bump(2, k5b->l2);
    bump(3, k5b_meta);
    return;
  }
  if (sl.inline_sum) {
    BB* done = valid ? u.BB(fn, string(tag) + ".d") : nullptr;
    if (valid) {
      BB* add = u.BB(fn, tag);
      CBr(u, valid, add, done, u.LikelyWeights());
      SetIP(u, add);
    }
    const auto [sum, exact] =
        EmitInlineSumStep(u, u.Load(u.i64, word(0)), raw, nullptr);
    EmitBailIf(fn, u.Not(exact), bail_bb, (string(tag) + ".ok").c_str());
    u.Store(sum, word(0));
    bump(3, u.I64(1));
    if (done != nullptr) {
      Br(u, done);
      SetIP(u, done);
    }
    return;
  }
  if (kind == JitStageAggKind::kSumInt64) {
    Val* p = word(0);
    const llvm::Align kAlign(alignof(int64_t));
    Val* sum = u.b.CreateAdd(
        u.b.CreateAlignedLoad(u.i128, p, kAlign),
        u.b.CreateSExt(valid ? u.Sel(valid, raw, u.I64(0)) : raw, u.i128));
    u.b.CreateAlignedStore(sum, p, kAlign);
  } else if (IsAggExtreme(kind)) {
    Val* cur = u.Load(u.i64, word(0));
    Val* take = u.Or(u.Eq(u.Load(u.i64, word(1)), u.I64(0)),
                     EmitExtremeBetter(u, kind, raw, cur));
    u.Store(u.Sel(valid ? u.And(valid, take) : take, raw, cur), word(0));
  }
  bump(sl.count_word, valid ? u.Z64(valid) : u.I64(1));
}

void CodegenBuilder::EmitMissRowAppend(LFn* fn, Val* row_idx, Val* miss_rows,
                                       Val* miss_count, Val* miss_cap,
                                       BB* bail_bb, BB* cont_bb,
                                       const char* tag) {
  Val* mc = u.Load(u.i32, miss_count);
  Val* mc64 = u.Z64(mc);
  EmitBailIf(fn,
             u.Or(u.b.CreateICmpUGE(mc64, miss_cap),
                  u.b.CreateICmpUGT(row_idx, u.I64(UINT16_MAX))),
             bail_bb, tag);
  u.Store(u.b.CreateTrunc(row_idx, u.i16), Gep(u, u.i16, miss_rows, mc64));
  u.Store(u.b.CreateAdd(mc, u.I32(1)), miss_count);
  Br(u, cont_bb);
}

Val* CodegenBuilder::EmitFlatAoS16Lookup(LFn* fn, Val* table, Val* mask,
                                         Val* key, Val* start,
                                         bool check_wrap) {
  static_assert(sizeof(FlatAoS16Slot) == 16 &&
                offsetof(FlatAoS16Slot, key) == 0 &&
                offsetof(FlatAoS16Slot, head) == 8);
  constexpr uint64_t kEmpty = FlatAoS16Slot::kEmpty;
  BB* pre = u.b.GetInsertBlock();
  BB* slot = u.BB(fn, "htp.slot");
  BB* check = u.BB(fn, "htp.key");
  BB* next = u.BB(fn, "htp.next");
  BB* done = u.BB(fn, "htp.done");
  Br(u, slot);
  SetIP(u, slot);
  auto* pos = u.b.CreatePHI(u.i64, 2, "htp.pos");
  pos->addIncoming(start, pre);
  Val* head = u.Load(u.i64, EmitRecord16(u, table, pos, 8), 8);
  CBr(u, u.Eq(head, u.I64(kEmpty)), done, check,
      check_wrap ? nullptr : u.UnlikelyWeights());
  SetIP(u, check);
  CBr(u, u.Eq(u.Load(u.i64, EmitRecord16(u, table, pos), 16), key), done, next,
      check_wrap ? nullptr : u.LikelyWeights());
  SetIP(u, next);
  Val* wrapped = u.And(u.Add(pos, u.I64(1)), mask);
  pos->addIncoming(wrapped, next);
  if (check_wrap) {
    CBr(u, u.Eq(wrapped, start), done, slot, u.UnlikelyWeights());
  } else {
    Br(u, slot);
  }
  SetIP(u, done);
  auto* res = u.b.CreatePHI(u.i64, check_wrap ? 3 : 2, "htp.res");
  res->addIncoming(u.I64(kEmpty), slot);
  res->addIncoming(head, check);
  if (check_wrap) res->addIncoming(u.I64(kEmpty), next);
  return res;
}

Val* CodegenBuilder::EmitHtLookupScalar(LFn* fn, StageProgram::HtLayout layout,
                                        Val* table, Val* p0, Val* p1, Val* key,
                                        Val* start_hash, bool inbounds,
                                        bool check_wrap) {
  constexpr uint64_t kEmpty = FlatAoS16Slot::kEmpty;
  static_assert(kEmpty == ~uint64_t{0});
  using Layout = StageProgram::HtLayout;
  auto in_span = [&](auto&& load) -> Val* {
    Val* slot = u.Sub(key, p0);
    return u.IfElse(
        u.Ule(slot, p1), "htp.in", [&]() -> Val* { return load(slot); },
        [&]() -> Val* { return u.I64(kEmpty); });
  };
  switch (layout) {
    case Layout::kFlatAoS16:
      return EmitFlatAoS16Lookup(fn, table, p0, key, start_hash, check_wrap);
    case Layout::kDirectArray:
      return in_span([&](Val* slot) -> Val* {
        Val* head = u.LoadAt(u.i32, table, slot, alignof(uint32_t), inbounds);
        return u.b.CreateSExt(head, u.i64);
      });
    case Layout::kBitset:
      return in_span([&](Val* slot) -> Val* {
        return u.Sel(IsNull(table, slot, nullptr, nullptr, inbounds), u.I64(0),
                     u.I64(kEmpty));
      });
    case Layout::kSingleton:
      return u.Sel(u.Eq(key, p0), p1 != nullptr ? p1 : u.I64(0), u.I64(kEmpty));
    case Layout::kSwiss16:
      return u.I64(kEmpty);
  }
  return u.I64(kEmpty);
}

void CodegenBuilder::EmitSoaInitLoop(LFn* fn, Val* num_groups, Val* soa_buf,
                                     Val* state_buf,
                                     const AggStateLayout& layout,
                                     span<const JitGroupAggSpec> specs,
                                     span<const SoaAggSlot> slots,
                                     size_t stride, unsigned W) {
  EmitLoopRegion<1U>(
      fn, u.I64(0), num_groups, {}, "soa.z",
      [&](Val* g, const auto&) -> vector<Val*> {
        Val* p = Gep(u, u.i64, soa_buf, u.Mul(g, u.I64(stride)));
        for (size_t w = 0; w < stride;) {
          const size_t n = std::min<size_t>(W, std::bit_floor(stride - w));
          Ty* ty = n > 1U ? llvm::FixedVectorType::get(u.i64, n) : u.i64;
          u.b.CreateAlignedStore(llvm::Constant::getNullValue(ty),
                                 Gep(u, u.i64, p, u.I64(w)),
                                 llvm::Align(alignof(int64_t)));
          w += n;
        }
        const AggRecordIr rec{
            u, layout,
            Gep(u, u.i8, state_buf, u.Mul(g, u.I64(layout.record_bytes)))};
        for (size_t a = 0; a < specs.size(); ++a) {
          if (!slots[a].inline_sum) continue;
          const auto& f = layout.fields[a];
          Val* empty =
              rec.Empty(f, rec.Tag(f),
                        f.has_count ? rec.Load64(f.count_offset) : nullptr);
          u.Store(u.Sel(empty, u.I64(0x8000000000000000ULL),
                        rec.Load64(f.value_offset)),
                  Gep(u, u.i64, p, u.I64(slots[a].off)));
        }
        return {};
      });
}

void CodegenBuilder::EmitSoaCommitLoop(LFn* fn, Val* num_groups, Val* soa_buf,
                                       Val* state_buf,
                                       const AggStateLayout& layout,
                                       span<const JitGroupAggSpec> specs,
                                       span<const SoaAggSlot> slots,
                                       size_t stride, Val* w0_per_agg,
                                       Val* col_scales_ptr, BB* oom_bb) {
  EmitLoopRegion<1U>(
      fn, u.I64(0), num_groups, {}, "soa.cm",
      [&](Val* g, const auto&) -> vector<Val*> {
        Val* scratch = Gep(u, u.i64, soa_buf, u.Mul(g, u.I64(stride)));
        const AggRecordIr rec{
            u, layout,
            Gep(u, u.i8, state_buf, u.Mul(g, u.I64(layout.record_bytes)))};
        for (size_t a = 0; a < specs.size(); ++a) {
          const auto& f = layout.fields[a];
          const JitStageAggKind kind = specs[a].kind;
          auto word = [&](size_t w) {
            return u.LoadAt(u.i64, scratch, u.I64(slots[a].off + w));
          };
          Val* meta = word(slots[a].count_word);
          Val* rows =
              slots[a].window_sum ? u.And(meta, u.I64(UINT32_MAX)) : meta;
          Val* prior_count = nullptr;
          if (f.has_count) {
            prior_count = rec.Load64(f.count_offset);
            u.Store(u.Add(prior_count, rows), rec.At(f.count_offset));
          }
          if (!ReadsAggValue(kind)) continue;
          BB* act = u.BB(fn, "soa.cm.act");
          BB* next = u.BB(fn, "soa.cm.nx");
          CBr(u, u.Ne(rows, u.I64(0)), act, next, u.LikelyWeights());
          SetIP(u, act);
          if (slots[a].inline_sum) {
            rec.StoreInlineSum(f, word(0));
          } else if (slots[a].window_sum) {
            Val* flags =
                u.Or(u.I32(ExactF64Sum::kFlagSeen),
                     u.Sel(u.Ne(u.LShr(meta, u.I64(32)), u.I64(0)),
                           u.I32(ExactF64Sum::kFlagNonNegativeZero), u.I32(0)));
            Val* w0_val = u.LoadAt(u.i64, w0_per_agg, u.I64(a));
            EmitExactAddWindow(u, fn, u.Load(u.ptr, rec.At(f.value_offset)),
                               w0_val, word(0), word(1), word(2), flags,
                               oom_bb);
            rec.MarkNonEmpty(f, BTrue(u));
          } else {
            Val* tag = rec.Tag(f);
            Val* first = rec.Empty(f, tag, prior_count);
            const bool is_sum = kind == JitStageAggKind::kSumInt64;
            Val* payload =
                is_sum
                    ? u.b.CreateAlignedLoad(
                          u.i128, Gep(u, u.i64, scratch, u.I64(slots[a].off)),
                          llvm::Align(alignof(int64_t)))
                    : word(0);
            Val* in_sc = (is_sum && IsDec64SumSpec(specs[a]))
                             ? u.LoadAt(u.i8, col_scales_ptr, u.I64(a))
                             : nullptr;
            rec.StoreSumOrExtreme(f, specs[a], payload, nullptr, tag, first,
                                  in_sc, /*is_delta128=*/is_sum);
          }
          Br(u, next);
          SetIP(u, next);
        }
        return {};
      });
}

Val* EmitIsInfBits(IrUnit& u, Val* bits) {
  return u.Eq(u.And(bits, LaneC(bits, 0x7FFFFFFFFFFFFFFFULL)),
              LaneC(bits, 0x7FF0000000000000ULL));
}
Val* EmitLaneToF64(IrUnit& u, const SsaLane& lane) {
  Ty* ty = lane.bits->getType();
  if (ty->isFPOrFPVectorTy()) return lane.bits;
  Ty* f64 = ty->getWithNewType(u.b.getDoubleTy());
  return lane.is_double ? u.b.CreateBitCast(lane.bits, f64)
                        : u.b.CreateSIToFP(lane.bits, f64);
}
SsaLane EmitUnaryDoubleSsa(IrUnit& u, UO op, const SsaLane& c) {
  using enum UO;
  if (op == kIsNull || op == kIsNotNull) {
    return {LaneZ(u, op == kIsNull ? c.is_null : u.Not(c.is_null), c.bits),
            LaneB(c.is_null, false), false};
  }
  return {u.b.CreateFNeg(EmitLaneToF64(u, c)), c.is_null, true};
}
SsaLane EmitBinaryDoubleSsa(IrUnit& u, BO op, const SsaLane& l,
                            const SsaLane& r, Val** err, bool unchecked) {
  using enum BO;
  Val *en = u.Or(l.is_null, r.is_null), *nn = u.Not(en);
  Val *lf = EmitLaneToF64(u, l), *rf = EmitLaneToF64(u, r);
  if (LambScalar::IsDistinct(op)) {
    // EvalDistinctBinary groups all NaNs together, regardless of payload.
    // Ordered equality handles signed zeros and equal infinities.
    auto* both_nan =
        u.And(u.b.CreateFCmpUNO(lf, lf), u.b.CreateFCmpUNO(rf, rf));
    return EmitDistinctSsa(u, op, l, r,
                           u.Or(u.b.CreateFCmpOEQ(lf, rf), both_nan));
  }
  if (IsComparison(op)) {
    using P = llvm::CmpInst::Predicate;
    static constexpr array<P, 6> kPred = {P::FCMP_OEQ, P::FCMP_UNE,
                                          P::FCMP_OLT, P::FCMP_OLE,
                                          P::FCMP_OGT, P::FCMP_OGE};
    const P pred =
        kPred[static_cast<size_t>(op) - static_cast<size_t>(kEquals)];
    return {LaneZ(u, u.b.CreateFCmp(pred, lf, rf), l.bits), en, false};
  }
  Ty* ity = LaneC(lf, 0)->getType();
  Val *lfb = u.b.CreateBitCast(lf, ity), *rfb = u.b.CreateBitCast(rf, ity);
  Val* d = nullptr;
  Val* div_zero = LaneB(en, false);
  if (op == kAdd) {
    d = u.b.CreateFAdd(lf, rf);
  } else if (op == kSubtract) {
    d = u.b.CreateFSub(lf, rf);
  } else if (op == kMultiply) {
    d = u.b.CreateFMul(lf, rf);
  } else if (op == kDivide) {
    div_zero = u.b.CreateFCmpOEQ(rf, llvm::ConstantFP::get(rf->getType(), 0.0));
    Val* safe_r = u.Sel(u.Or(en, div_zero),
                        llvm::ConstantFP::get(rf->getType(), 1.0), rf);
    d = u.b.CreateFDiv(lf, safe_r);
  } else {
    *err = LaneB(en, true);
    return {LaneC(lf, 0), LaneB(en, true), true};
  }
  Val* db = u.b.CreateBitCast(d, ity);
  if (unchecked && op != kDivide) {
    *err = LaneB(en, false);
    return {d, en, true};
  }
  Val* ovf = u.And(u.And(EmitIsFiniteBits(u, lfb), EmitIsFiniteBits(u, rfb)),
                   EmitIsInfBits(u, db));
  *err = u.And(nn, u.Or(div_zero, ovf));
  return {d, en, true};
}
CivilPartsIr EmitNeriSchneiderCivil(IrUnit& u, Val* safe_i64) {
  Ty *t32 = LaneTy(safe_i64, u.i32), *t64 = LaneTy(safe_i64, u.i64);
  auto c32 = [&](uint32_t v) { return llvm::ConstantInt::get(t32, v); };
  auto c64 = [&](uint64_t v) { return llvm::ConstantInt::get(t64, v); };
  // Shift by 719468 + 72 * 146097 = 11,238,452 so r0 in [238449, 22238455].
  Val* r0 = u.b.CreateAdd(u.b.CreateTrunc(safe_i64, t32), c32(11238452U));
  Val* n1 = u.b.CreateAdd(u.b.CreateShl(r0, c32(2U)), c32(3U));
  Val* q1 = u.b.CreateTrunc(
      u.b.CreateLShr(u.b.CreateMul(u.b.CreateZExt(n1, t64), c64(963315389ULL)),
                     c64(47U)),
      t32);
  Val* r1 = u.b.CreateSub(n1, u.b.CreateMul(q1, c32(146097U)));
  Val* n2 = u.b.CreateOr(r1, c32(3U));
  Val* q2 = u.b.CreateTrunc(
      u.b.CreateLShr(u.b.CreateMul(u.b.CreateZExt(n2, t64), c64(2939745ULL)),
                     c64(32U)),
      t32);
  Val* r2 = u.b.CreateSub(n2, u.b.CreateMul(q2, c32(1461U)));
  Val* doy_mar = u.b.CreateLShr(r2, c32(2U));
  Val* n3 = u.b.CreateAdd(u.b.CreateMul(doy_mar, c32(2141U)), c32(197913U));
  Val* m_mar = u.b.CreateLShr(n3, c32(16U));
  Val* day = u.b.CreateAdd(
      u.b.CreateLShr(
          u.b.CreateMul(u.b.CreateAnd(n3, c32(0xFFFFU)), c32(31345U)),
          c32(26U)),
      c32(1U));
  Val* jan_feb = u.b.CreateICmpUGE(doy_mar, c32(306U));
  Val* m = u.b.CreateSelect(jan_feb, u.b.CreateSub(m_mar, c32(12U)), m_mar);
  Val* y_mar = u.b.CreateAdd(u.b.CreateMul(q1, c32(100U)), q2);
  Val* y = u.b.CreateSub(u.b.CreateAdd(y_mar, u.b.CreateZExt(jan_feb, t32)),
                         c32(28800U));
  Val* q = u.b.CreateLShr(u.b.CreateMul(u.b.CreateAdd(m, c32(2U)), c32(11U)),
                          c32(5U));
  Val* q2_div4 = u.b.CreateICmpEQ(u.b.CreateAnd(q2, c32(3U)), c32(0U));
  Val* q2_nz = u.b.CreateICmpNE(q2, c32(0U));
  Val* q1_div4 = u.b.CreateICmpEQ(u.b.CreateAnd(q1, c32(3U)), c32(0U));
  Val* leap = u.b.CreateAnd(q2_div4, u.b.CreateOr(q2_nz, q1_div4));
  Val* ord = u.b.CreateSelect(
      jan_feb, u.b.CreateSub(doy_mar, c32(306U)),
      u.b.CreateAdd(doy_mar,
                    u.b.CreateAdd(c32(59U), u.b.CreateZExt(leap, t32))));
  return CivilPartsIr{
      .y = u.b.CreateSExt(y, t64),
      .m = u.b.CreateZExt(m, t64),
      .d = u.b.CreateZExt(day, t64),
      .q = u.b.CreateZExt(q, t64),
      .ord = u.b.CreateZExt(ord, t64),
  };
}

Val* EmitWeekdayMulhi(IrUnit& u, Val* safe_i64, uint32_t epoch_offset) {
  constexpr uint32_t kShift7 =
      static_cast<uint32_t>(((-kDateMinDays + 6) / 7) * 7);
  Ty *t32 = LaneTy(safe_i64, u.i32), *t64 = LaneTy(safe_i64, u.i64);
  auto c32 = [&](uint32_t v) { return llvm::ConstantInt::get(t32, v); };
  auto c64 = [&](uint64_t v) { return llvm::ConstantInt::get(t64, v); };
  Val* x = u.b.CreateAdd(u.b.CreateTrunc(safe_i64, t32),
                         c32(kShift7 + epoch_offset));
  Val* q = u.b.CreateTrunc(
      u.b.CreateLShr(u.b.CreateMul(u.b.CreateZExt(x, t64), c64(613566757ULL)),
                     c64(32U)),
      t32);
  return u.b.CreateZExt(u.b.CreateSub(x, u.b.CreateMul(q, c32(7U))), t64);
}

Val* EmitDiv7Small(IrUnit& u, Val* v_i64) {
  Ty *t32 = LaneTy(v_i64, u.i32), *t64 = LaneTy(v_i64, u.i64);
  auto c32 = [&](uint32_t v) { return llvm::ConstantInt::get(t32, v); };
  Val* v32 = u.b.CreateTrunc(v_i64, t32);
  return u.b.CreateZExt(
      u.b.CreateLShr(u.b.CreateMul(v32, c32(9363U)), c32(16U)), t64);
}

Val* EmitTimePartMulhi(IrUnit& u, Val* safe_ns_i64, ScalarFunctionId part) {
  using enum ScalarFunctionId;
  Ty *t32 = LaneTy(safe_ns_i64, u.i32), *t64 = LaneTy(safe_ns_i64, u.i64);
  auto c32 = [&](uint32_t v) { return llvm::ConstantInt::get(t32, v); };
  auto c64 = [&](uint64_t v) { return llvm::ConstantInt::get(t64, v); };
  // Exact 1-step mulhi division by 10^9 = 2^9 * 1,953,125 over [0, 86400e9-1].
  Val* x = u.b.CreateLShr(safe_ns_i64, c64(9U));
  Val* q0 = u.b.CreateLShr(
      u.b.CreateMul(u.b.CreateLShr(x, c64(16U)), c64(144115188ULL)), c64(32U));
  Val* rem = u.b.CreateSub(x, u.b.CreateMul(q0, c64(1953125ULL)));
  Val* corr = u.b.CreateZExt(u.b.CreateICmpUGE(rem, c64(1953125ULL)), t64);
  Val* sec64 = u.b.CreateAdd(q0, corr);
  Val* sec = u.b.CreateTrunc(sec64, t32);
  if (part == kExtractHour || part == kExtractMinute ||
      part == kExtractSecond) {
    Val* hr = u.b.CreateTrunc(
        u.b.CreateLShr(u.b.CreateMul(u.b.CreateZExt(sec, t64), c64(1193047ULL)),
                       c64(32U)),
        t32);
    if (part == kExtractHour) return u.b.CreateZExt(hr, t64);
    Val* rem_s = u.b.CreateSub(sec, u.b.CreateMul(hr, c32(3600U)));
    Val* mn = u.b.CreateTrunc(
        u.b.CreateLShr(
            u.b.CreateMul(u.b.CreateZExt(rem_s, t64), c64(71582789ULL)),
            c64(32U)),
        t32);
    if (part == kExtractMinute) return u.b.CreateZExt(mn, t64);
    return u.b.CreateZExt(u.b.CreateSub(rem_s, u.b.CreateMul(mn, c32(60U))),
                          t64);
  }
  Val* sub_ns = u.b.CreateTrunc(
      u.b.CreateSub(safe_ns_i64, u.b.CreateMul(sec64, c64(1000000000ULL))),
      t32);
  if (part == kExtractNanosecond) return u.b.CreateZExt(sub_ns, t64);
  if (part == kExtractMillisecond) {
    return u.b.CreateLShr(
        u.b.CreateMul(u.b.CreateZExt(u.b.CreateLShr(sub_ns, c32(6U)), t64),
                      c64(17592187ULL)),
        c64(38U));
  }
  return u.b.CreateLShr(
      u.b.CreateMul(u.b.CreateZExt(u.b.CreateLShr(sub_ns, c32(3U)), t64),
                    c64(137438954ULL)),
      c64(34U));
}

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambExactAddBits(ExactF64Sum* dst, uint64_t bits, uint64_t valid) noexcept {
  return ExactF64Sum::TryAddBits(dst, bits, valid);
}

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambExactRoundBits(const ExactF64Sum* src) noexcept {
  return std::bit_cast<uint64_t>(src->Round());
}

// Update the mutable integer digits of an exact sum after the commit
// barrier. Window changes, carries and exceptional inputs stay in the
// accumulator runtime. No SQL operand or group cardinality is inspected.
void EmitExactAdd(IrUnit& u, LFn* fn, Val* state, Val* bits, Val* valid) {
  using L = ExactF64Sum::Layout;
  auto* start = u.BB(fn, "exact.valid");
  auto* update = u.BB(fn, "exact.add");
  auto* zero_chk = u.BB(fn, "exact.zchk");
  auto* zero_bb = u.BB(fn, "exact.zero");
  auto* runtime = u.BB(fn, "exact.maintain");
  auto* fail = u.BB(fn, "allocation_failed");
  auto* next = u.BB(fn, "continue_commit");
  CBr(u, valid, start, next);
  SetIP(u, start);
  auto at = [&](size_t off) { return Gep(u, u.i8, state, u.I64(off)); };
  auto* shift = u.Sub(u.And(u.LShr(bits, u.I64(52)), u.I64(2047)), u.I64(1));
  auto* word = u.LShr(shift, u.I64(5));
  auto* base = u.Z64(u.Load(u.i8, at(L::base)));
  auto* last = u.Z64(u.Load(u.i8, at(L::last)));
  auto* count = u.Load(u.i32, at(L::pending));
  auto* inside = u.And(u.Ule(base, word), u.Ule(word, last));
  // Zero/subnormal exponents underflow the unsigned shift. An empty
  // window has base 255 so cannot pass this check.
  auto* regular =
      u.And(u.Ult(shift, u.I64(2046)), u.Ult(count, u.I32(L::carry - 1)));
  CBr(u, u.And(inside, regular), update, zero_chk, u.LikelyWeights());
  SetIP(u, update);
  auto* wide = u.Load(u.ptr, at(L::wide));
  auto* digits =
      u.Sel(u.Eq(wide, llvm::ConstantPointerNull::get(u.b.getPtrTy())),
            at(L::digits), wide);
  auto* addr = Gep(u, u.i64, digits, u.Sub(word, base));
  auto* upper = Gep(u, u.i64, addr, u.I64(1));
  auto* m = u.Or(u.And(bits, u.I64((uint64_t{1} << 52) - 1)),
                 u.I64(uint64_t{1} << 52));
  auto* signed_m = u.Sel(u.Slt(bits, u.I64(0)), u.b.CreateNeg(m), m);
  auto* off = u.And(shift, u.I64(31));
  auto* low = u.And(u.Shl(signed_m, off), u.I64(0xffffffffULL));
  auto* high = u.b.CreateAShr(signed_m, u.Sub(u.I64(32), off));
  u.Store(u.Add(u.Load(u.i64, addr), low), addr);
  u.Store(u.Add(u.Load(u.i64, upper), high), upper);
  u.Store(u.Add(count, u.I32(1)), at(L::pending));
  auto* flags = at(L::flags);
  u.Store(u.Or(u.Load(u.i8, flags), I8(u, L::finite)), flags);
  Br(u, next);
  SetIP(u, zero_chk);
  // Handle ±0.0 inline (matches ExactF64Sum::TryAddBits) without calling
  // TinylambExactAddBits; normal in-window values still take only 1 branch.
  CBr(u, u.Eq(u.Shl(bits, u.I64(1)), u.I64(0)), zero_bb, runtime);
  SetIP(u, zero_bb);
  auto* zflag =
      u.Sel(u.Slt(bits, u.I64(0)), I8(u, ExactF64Sum::kFlagSeen),
            I8(u, ExactF64Sum::kFlagSeen | ExactF64Sum::kFlagNonNegativeZero));
  auto* zflags = at(L::flags);
  u.Store(u.Or(u.Load(u.i8, zflags), zflag), zflags);
  Br(u, next);
  SetIP(u, runtime);
  // EmitExactAdd reads/writes dst->wide_->digits in IR, so Other stays ModRef
  // (and Wide touches ProcessMemoryBudget atomics / may free on bad_alloc);
  // ErrnoMem and TargetMem are never touched.
  const auto ga_exact_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef);
  auto* callee =
      u.DeclareHelper("TinylambExactAddBits", u.i64, {u.ptr, u.i64, u.i64},
                      ga_exact_mem, {}, {0}, false, true);
  auto* ok = u.b.CreateCall(callee, {state, bits, u.I64(1)});
  ok->addFnAttr(llvm::Attribute::Cold);
  CBr(u, u.Eq(ok, u.I64(0)), fail, next, u.UnlikelyWeights());
  SetIP(u, fail);
  Ret(u, u.I64(UINT64_MAX));
  SetIP(u, next);
}

void EmitPrefetch(IrUnit& u, Val* p, bool for_write) {
  u.b.CreateCall(u.Intrinsic(Intr::prefetch, {u.ptr}),
                 {p, u.I32(for_write ? 1 : 0), u.I32(1), u.I32(1)});
}

LFn* CodegenBuilder::OpenDescFn(Ty* ret, string_view name, size_t desc_bytes,
                                jit_detail::JitCompileTier tier,
                                size_t state_bytes) {
  LFn* fn = state_bytes > 0 ? u.CreateFn(ret, {u.ptr, u.ptr}, name)
                            : u.CreateFn(ret, {u.ptr}, name);
  fn->addFnAttr(llvm::Attribute::NoUnwind);
  fn->addFnAttr(llvm::Attribute::WillReturn);
  if (tier != jit_detail::JitCompileTier::kTierD) {
    jit_detail::AddNoCaptureParamAttr(fn, 0U);
    fn->addParamAttr(0U, llvm::Attribute::ReadOnly);
    if (desc_bytes > 0) {
      jit_detail::SetParamNonNullAlignDeref(fn, 0U, alignof(void*), desc_bytes);
    } else {
      fn->addParamAttr(0U, llvm::Attribute::NonNull);
      fn->addParamAttr(0U, llvm::Attribute::getWithAlignment(
                               *u.ctx, llvm::Align(alignof(void*))));
    }
    if (state_bytes > 0) {
      jit_detail::AddNoCaptureParamAttr(fn, 1U);
      fn->addParamAttr(1U, llvm::Attribute::NoAlias);
      jit_detail::SetParamNonNullAlignDeref(fn, 1U, alignof(uint64_t),
                                            state_bytes);
    }
  }
  u.Entry(fn);
  return fn;
}

Val* CodegenBuilder::EmitAppendPair(LFn* fn, Val* keep, Ty* row_ty, Val* row,
                                    Val* rows_out, Val* build, Val* build_out,
                                    bool build_optional, Val* n) {
  BB* pre = u.b.GetInsertBlock();
  BB* hit = u.BB(fn, "ap.hit");
  BB* join = u.BB(fn, "ap.join");
  CBr(u, keep, hit, join);
  SetIP(u, hit);
  u.StoreAt(row_ty, u.b.CreateTrunc(row, row_ty), rows_out, n,
            row_ty->getIntegerBitWidth() / 8U, true);
  if (build_out != nullptr) {
    BB* write = build_optional ? u.BB(fn, "ap.wb") : nullptr;
    BB* written = build_optional ? u.BB(fn, "ap.wbj") : nullptr;
    if (build_optional) {
      CBr(u, u.b.CreateIsNotNull(build_out), write, written);
      SetIP(u, write);
    }
    u.StoreAt(u.i32, build, build_out, n, alignof(uint32_t), true);
    if (build_optional) {
      Br(u, written);
      SetIP(u, written);
    }
  }
  BB* kept = u.b.GetInsertBlock();
  Val* n1 = u.b.CreateAdd(n, u.I64(1), "", /*HasNUW=*/true);
  Br(u, join);
  SetIP(u, join);
  return u.Phi2(u.i64, n, pre, n1, kept, "ap.n");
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
  add("TinylambCompareTextOrd", &TinylambCompareText);
  add("TinylambCastScalarText", &TinylambCastScalarText);
  add("TinylambCastScalarTextNumeric", &TinylambCastScalarTextNumeric);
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
