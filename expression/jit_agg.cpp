/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/jit_internal.hpp"
#include "expression/lamb_ssa.hpp"
#include "expression/lamb_ssa_codegen.hpp"

#ifdef __clang__
#pragma clang diagnostic push
#if __has_warning("-Wanalyzer-security.ArrayBound")
#pragma clang diagnostic ignored "-Wanalyzer-security.ArrayBound"
#endif
#endif

namespace tinylamb {
using namespace jit_detail;

#ifdef TINYLAMB_HAS_LLVM
namespace {

enum class GroupAggMode : uint8_t {
  kEntry = 0,
  kSingle = 1,
  kGen = 2,
  kWeighted = 3,
  kDenseKey = 4,
  kSoa = 5,
  kSoaInl = 6,
  kDenseSoa = 7,
  kDenseSoaInl = 8,
  kSoaSparse = 9,
  kSoaInlSparse = 10,
  kDenseSoaSparse = 11,
  kDenseSoaInlSparse = 12,
};

struct AggExactSpecs {
  uint32_t add_bc{UINT32_MAX};
  uint32_t add_cold{UINT32_MAX};
  uint32_t win3_bc{UINT32_MAX};
};

AggExactSpecs RegisterAggExactSpecs(LambSsaBuilder& b, uint8_t dom_exact) {
  AggExactSpecs s;
  s.add_bc = b.AddCallSpec(SsaExternalCallSpec{
      .name = "TinylambBcExactAddBits",
      .fallback_name = "TinylambExactAddBits",
      .ret_type = SsaType::I64(),
      .arg_types = {SsaType::Ptr(dom_exact), SsaType::I64(), SsaType::I64()},
      .is_bc = true,
      .preserve_most = true,
      .readonly = false,
      .no_sync_no_free = false,
      .alias_group = dom_exact,
      .readonly_args = {},
      .nonnull_args = {0},
  });
  s.add_cold = b.AddCallSpec(SsaExternalCallSpec{
      .name = "TinylambExactAddBits",
      .fallback_name = {},
      .ret_type = SsaType::I64(),
      .arg_types = {SsaType::Ptr(dom_exact), SsaType::I64(), SsaType::I64()},
      .is_bc = false,
      .preserve_most = true,
      .readonly = false,
      .no_sync_no_free = false,
      .alias_group = dom_exact,
      .readonly_args = {},
      .nonnull_args = {0},
  });
  // `ExactAddWindow3` runs once per 1,024-row tile (cold post-loop finalize);
  // keep it an external `preserve_most` call so multi-SUM SoA modules do not
  // inline 7+ copies of its 150-line carry/normalize body (compile-time bloat).
  s.win3_bc = b.AddCallSpec(SsaExternalCallSpec{
      .name = "TinylambExactAddWindow3",
      .fallback_name = {},
      .ret_type = SsaType::I64(),
      .arg_types = {SsaType::Ptr(dom_exact), SsaType::I32(), SsaType::I64(),
                    SsaType::I64(), SsaType::I64(), SsaType::I32()},
      .is_bc = false,
      .preserve_most = true,
      .readonly = false,
      .no_sync_no_free = false,
      .alias_group = dom_exact,
      .readonly_args = {},
      .nonnull_args = {0},
  });
  return s;
}

bool IsConstBool(const LambSsaBuilder& b, SsaValueId v, bool expected) {
  if (v == kInvalidSsaValue) return false;
  const auto& in = b.Program().insts[v];
  return in.op == SsaOp::kConstInt && (in.imm != 0) == expected;
}

SsaValueId SsaLAnd(LambSsaBuilder& b, SsaValueId a, SsaValueId c) {
  if (IsConstBool(b, a, true)) return c;
  if (IsConstBool(b, c, true)) return a;
  if (IsConstBool(b, a, false) || IsConstBool(b, c, false)) {
    return b.ConstBool(false);
  }
  return b.Select(a, c, b.ConstBool(false));
}

SsaValueId SsaLOr(LambSsaBuilder& b, SsaValueId a, SsaValueId c) {
  if (IsConstBool(b, a, false)) return c;
  if (IsConstBool(b, c, false)) return a;
  if (IsConstBool(b, a, true) || IsConstBool(b, c, true)) {
    return b.ConstBool(true);
  }
  return b.Select(a, b.ConstBool(true), c);
}

SsaValueId EmitConstU128Ssa(LambSsaBuilder& b, platform::UInt128 v) {
  const auto lo = static_cast<int64_t>(static_cast<uint64_t>(v));
  const auto hi = static_cast<int64_t>(static_cast<uint64_t>(v >> 64U));
  return b.Or(b.Shl(b.ZExt(b.ConstI64(hi), SsaType::I128()),
                    b.ConstI(SsaType::I128(), 64)),
              b.ZExt(b.ConstI64(lo), SsaType::I128()));
}

SsaValueId EmitPackI128Ssa(LambSsaBuilder& b, SsaValueId lo, SsaValueId hi,
                           bool sext_hi = false) {
  const SsaValueId h =
      sext_hi ? b.SExt(hi, SsaType::I128()) : b.ZExt(hi, SsaType::I128());
  return b.Or(b.Shl(h, b.ConstI(SsaType::I128(), 64)),
              b.ZExt(lo, SsaType::I128()));
}

SsaValueId EmitLaneCountSsa(LambSsaBuilder& b, SsaValueId mask, uint8_t width) {
  if (width <= 1U) return b.ZExt(mask, SsaType::I64());
  return b.Popcnt(b.BitMask(mask, SsaType::I64()));
}

SsaValueId EmitExtremeBetterSsa(LambSsaBuilder& b, JitStageAggKind kind,
                                SsaValueId a, SsaValueId c) {
  if (kind == Agg::kMinInt64) return b.ICmp(SsaCmpPred::kSLt, a, c);
  if (kind == Agg::kMaxInt64) return b.ICmp(SsaCmpPred::kSGt, a, c);
  const SsaValueId af = b.BitCast(a, SsaType::F64());
  const SsaValueId cf = b.BitCast(c, SsaType::F64());
  return b.FCmp(kind == Agg::kMinDouble ? SsaCmpPred::kOLt : SsaCmpPred::kOGt,
                af, cf);
}

pair<SsaValueId, SsaValueId> EmitInlineSumStepSsa(LambSsaBuilder& b,
                                                  SsaValueId cur, SsaValueId x,
                                                  SsaValueId is_empty) {
  const auto [sum_bits, ts_ok] = b.TwoSumAddPair(b.BitCast(cur, SsaType::F64()),
                                                 b.BitCast(x, SsaType::F64()));
  if (is_empty == kInvalidSsaValue) {
    return {sum_bits, ts_ok};
  }
  const SsaValueId bits = b.Select(is_empty, x, sum_bits);
  const SsaValueId ok =
      SsaLAnd(b, b.IsFinite(bits), SsaLOr(b, is_empty, ts_ok));
  return {bits, ok};
}

SsaValueId EmitHorizontalSum128Ssa(LambSsaBuilder& b, SsaValueId lo,
                                   SsaValueId hi, uint8_t width) {
  auto at = [&](SsaValueId v, uint8_t k) {
    return width > 1U ? b.ExtractLane(v, k, SsaType::I64()) : v;
  };
  SsaValueId sum = b.ConstI(SsaType::I128(), 0);
  for (uint8_t k = 0; k < width; ++k) {
    sum =
        b.Add(sum, EmitPackI128Ssa(b, at(lo, k), at(hi, k), /*sext_hi=*/true));
  }
  return sum;
}

SsaValueId EmitHorizontalExtremeSsa(LambSsaBuilder& b, JitStageAggKind kind,
                                    SsaValueId v, uint8_t width) {
  const bool is_fp = AggStateLayout::IsDoubleExtreme(kind);
  const SsaType ety = is_fp ? SsaType::F64() : SsaType::I64();
  auto at = [&](uint8_t k) {
    return width > 1U ? b.ExtractLane(v, k, ety) : v;
  };
  const bool is_min = kind == Agg::kMinInt64 || kind == Agg::kMinDouble;
  SsaValueId best = at(0);
  for (uint8_t k = 1; k < width; ++k) {
    const SsaValueId x = at(k);
    const SsaValueId better =
        is_fp ? b.FCmp(is_min ? SsaCmpPred::kOLt : SsaCmpPred::kOGt, x, best)
              : b.ICmp(is_min ? SsaCmpPred::kSLt : SsaCmpPred::kSGt, x, best);
    best = b.Select(better, x, best);
  }
  return best;
}

void EmitBailRetSsa(LambSsaBuilder& b, SsaValueId bad, int64_t ret_val,
                    const char* tag) {
  if (IsConstBool(b, bad, false)) return;
  const SsaValueId any =
      b.Program().insts[bad].type.IsVector() ? b.ReduceOr(bad) : bad;
  auto ifh = b.BeginIf(tag, any, {}, SsaBranchHint::kUnlikely);
  b.Return(b.ConstI64(ret_val));
  b.EndIf(ifh);
}

void EmitColdExactAddSsa(LambSsaBuilder& b, const AggExactSpecs& ex,
                         uint8_t dom_exact, SsaValueId value_ptr,
                         SsaValueId raw) {
  const SsaValueId dst = b.Load(value_ptr, SsaType::Ptr(dom_exact), 8);
  const SsaValueId ok =
      b.CallCold(ex.add_cold, std::array{dst, raw, b.ConstI64(1)});
  EmitBailRetSsa(b, b.ICmp(SsaCmpPred::kEq, ok, b.ConstI64(0)),
                 static_cast<int64_t>(UINT64_MAX), "allocation_failed");
}

void EmitHotExactAddSsa(LambSsaBuilder& b, const AggExactSpecs& ex,
                        SsaValueId dst_ptr, SsaValueId raw, SsaValueId valid) {
  auto body = [&]() {
    const SsaValueId ok =
        b.CallBc(ex.add_bc, std::array{dst_ptr, raw, b.ConstI64(1)});
    EmitBailRetSsa(b, b.ICmp(SsaCmpPred::kEq, ok, b.ConstI64(0)),
                   static_cast<int64_t>(UINT64_MAX), "allocation_failed");
  };
  if (valid == kInvalidSsaValue || IsConstBool(b, valid, true)) {
    body();
    return;
  }
  auto ifh = b.BeginIf("exact.valid", valid);
  body();
  b.EndIf(ifh);
}

// Compact inline fixed-exponent window update for an already-promoted
// `ExactF64Sum*`: checks `shift < 2046 && word - base <= last - base &&
// pending < 1023` (1 branch, zero FMF, zero `±0.0` branch bloat) and delegates
// OOW / `±0.0` / `NaN` / `±Inf` / subnormals / empty / carry flush to the cold
// `preserve_most` `TinylambExactAddBits` helper.
void EmitInlineExactWinSsa(LambSsaBuilder& b, const AggExactSpecs& ex,
                           uint8_t dom_exact, SsaValueId dst, SsaValueId raw) {
  static_assert(ExactF64Sum::Layout::digits == 0);
  const SsaValueId shift = b.Sub(
      b.And(b.LShr(raw, b.ConstI64(52)), b.ConstI64(0x7FF)), b.ConstI64(1));
  const SsaValueId word = b.LShr(shift, b.ConstI64(5));
  const SsaValueId base =
      b.ZExt(b.Load(b.Gep(dst, b.ConstI64(ExactF64Sum::Layout::base), 1),
                    SsaType::U8(), 1),
             SsaType::I64());
  const SsaValueId last =
      b.ZExt(b.Load(b.Gep(dst, b.ConstI64(ExactF64Sum::Layout::last), 1),
                    SsaType::U8(), 1),
             SsaType::I64());
  const SsaValueId pend_ptr =
      b.Gep(dst, b.ConstI64(ExactF64Sum::Layout::pending), 1);
  const SsaValueId pending = b.Load(pend_ptr, SsaType::U32(), 4);
  const SsaValueId in_win = b.And(
      b.And(b.ICmp(SsaCmpPred::kULt, shift, b.ConstI64(2046)),
            b.ICmp(SsaCmpPred::kULe, b.Sub(word, base), b.Sub(last, base))),
      b.ICmp(SsaCmpPred::kULt, pending,
             b.ConstI(SsaType::U32(), ExactF64Sum::Layout::carry - 1U)));
  auto win_if = b.BeginIf("ex.win", in_win, {}, SsaBranchHint::kLikely);
  b.Store(pend_ptr, b.Add(pending, b.ConstI(SsaType::U32(), 1)), 4);
  const SsaValueId flags_ptr =
      b.Gep(dst, b.ConstI64(ExactF64Sum::Layout::flags), 1);
  b.Store(flags_ptr,
          b.Or(b.Load(flags_ptr, SsaType::U8(), 1),
               b.ConstU8(ExactF64Sum::Layout::finite)),
          1);
  const SsaValueId wide =
      b.Load(b.Gep(dst, b.ConstI64(ExactF64Sum::Layout::wide), 1),
             SsaType::Ptr(dom_exact), 8);
  const SsaValueId digits = b.Select(b.IsNullPtr(wide), dst, wide);
  const SsaValueId limb_p = b.Gep(digits, b.Sub(word, base), 8);
  const SsaValueId m = b.Or(
      b.And(raw, b.ConstI64(static_cast<int64_t>((uint64_t{1} << 52) - 1U))),
      b.ConstI64(static_cast<int64_t>(uint64_t{1} << 52)));
  const SsaValueId sign_mask = b.AShr(raw, b.ConstI64(63));
  const SsaValueId signed_m = b.Sub(b.Xor(m, sign_mask), sign_mask);
  const SsaValueId off = b.And(shift, b.ConstI64(31));
  const SsaValueId add0 =
      b.ZExt(b.Trunc(b.Shl(signed_m, off), SsaType::U32()), SsaType::I64());
  const SsaValueId add1 = b.AShr(signed_m, b.Sub(b.ConstI64(32), off));
  b.Store(limb_p, b.Add(b.Load(limb_p, SsaType::I64(), 8), add0), 8);
  const SsaValueId limb1_p = b.Gep(limb_p, b.ConstI64(1), 8);
  b.Store(limb1_p, b.Add(b.Load(limb1_p, SsaType::I64(), 8), add1), 8);
  b.BeginElse(win_if);
  const SsaValueId ok =
      b.CallCold(ex.add_cold, std::array{dst, raw, b.ConstI64(1)});
  EmitBailRetSsa(b, b.ICmp(SsaCmpPred::kEq, ok, b.ConstI64(0)),
                 static_cast<int64_t>(UINT64_MAX), "allocation_failed");
  b.EndIf(win_if);
}

void EmitExactAddWindowSsa(LambSsaBuilder& b, const AggExactSpecs& ex,
                           SsaValueId dst_ptr, SsaValueId w0, SsaValueId l0,
                           SsaValueId l1, SsaValueId l2, SsaValueId flags) {
  const SsaValueId ok = b.CallBc(
      ex.win3_bc,
      std::array{dst_ptr, b.Trunc(w0, SsaType::I32()), l0, l1, l2, flags});
  EmitBailRetSsa(b, b.ICmp(SsaCmpPred::kEq, ok, b.ConstI64(0)),
                 static_cast<int64_t>(UINT64_MAX), "k5b.oom");
}

struct SsaAggRecord {
  LambSsaBuilder& b;
  const AggStateLayout& layout;
  SsaValueId rec;

  SsaValueId At(uint32_t off) const {
    return off == 0U ? rec : b.Gep(rec, b.ConstI64(off), 1);
  }
  SsaValueId Load64(uint32_t off) const {
    return b.Load(At(off), SsaType::I64(), 8);
  }
  SsaValueId Bit(uint32_t base, uint16_t bit) const {
    return b.ICmp(
        SsaCmpPred::kNe,
        b.And(Load64(base + uint32_t{bit} / 64U * 8U),
              b.ConstI64(static_cast<int64_t>(uint64_t{1} << (bit & 63U)))),
        b.ConstI64(0));
  }
  SsaValueId Tag(const AggFieldLayout& f) const {
    return f.has_tag ? b.Load(At(f.tag_offset), SsaType::U8(), 1)
                     : kInvalidSsaValue;
  }
  SsaValueId TagIs(SsaValueId tag, uint8_t kind) const {
    return b.ICmp(SsaCmpPred::kEq, b.And(tag, b.ConstU8(kAggKindMask)),
                  b.ConstU8(kind));
  }
  SsaValueId Empty(const AggFieldLayout& f, SsaValueId tag,
                   SsaValueId count) const {
    if (tag != kInvalidSsaValue) return TagIs(tag, 0);
    if (f.has_count) return b.ICmp(SsaCmpPred::kEq, count, b.ConstI64(0));
    return b.Not(Bit(layout.non_empty_offset, f.non_empty_bit));
  }
  SsaValueId IsExact(const AggFieldLayout& f, SsaValueId tag) const {
    return tag != kInvalidSsaValue ? TagIs(tag, 5)
                                   : Bit(layout.exact_offset, f.exact_bit);
  }
  SsaValueId SawNan(const AggFieldLayout& f, SsaValueId tag) const {
    if (f.has_nan_bit) return Bit(layout.nan_offset, f.nan_bit);
    return tag != kInvalidSsaValue ? TagIs(tag, 4) : b.ConstBool(false);
  }
  void MarkNonEmpty(const AggFieldLayout& f, SsaValueId cond) const {
    if (!f.needs_non_empty_bit) return;
    const SsaValueId p =
        At(layout.non_empty_offset + uint32_t{f.non_empty_bit} / 64U * 8U);
    const SsaValueId bit = b.ConstI64(
        static_cast<int64_t>(uint64_t{1} << (f.non_empty_bit & 63U)));
    const SsaValueId add_bit =
        IsConstBool(b, cond, true) ? bit : b.Select(cond, bit, b.ConstI64(0));
    b.Store(p, b.Or(b.Load(p, SsaType::I64(), 8), add_bit), 8);
  }
  void MarkSeen(const AggFieldLayout& f, uint8_t kind, SsaValueId tag,
                SsaValueId first, SsaValueId cond) const {
    if (tag != kInvalidSsaValue && kind != 0U) {
      const SsaValueId set =
          IsConstBool(b, cond, true) ? first : b.And(cond, first);
      b.Store(At(f.tag_offset), b.Select(set, b.ConstU8(kind), tag), 1);
    } else {
      MarkNonEmpty(f, cond);
    }
  }
  void StoreInlineSum(const AggFieldLayout& f, SsaValueId bits_or_f64) const {
    b.Store(At(f.value_offset), bits_or_f64, 8);
    if (f.has_tag) {
      b.Store(At(f.tag_offset), b.ConstU8(3), 1);
    } else {
      MarkNonEmpty(f, b.ConstBool(true));
    }
  }
  SsaValueId Load128(const AggFieldLayout& f) const {
    return EmitPackI128Ssa(b, Load64(f.value_offset), Load64(f.high_offset),
                           /*sext_hi=*/false);
  }
  void Store128(const AggFieldLayout& f, SsaValueId total) const {
    b.Store(At(f.value_offset), b.Trunc(total, SsaType::I64()), 8);
    b.Store(
        At(f.high_offset),
        b.Trunc(b.LShr(total, b.ConstI(SsaType::I128(), 64)), SsaType::I64()),
        8);
  }
  void StoreSumOrExtreme(const AggFieldLayout& f, const JitGroupAggSpec& spec,
                         SsaValueId raw_or_delta, SsaValueId valid,
                         SsaValueId tag, SsaValueId first,
                         SsaValueId scale_i8 = kInvalidSsaValue,
                         bool is_delta128 = false,
                         SsaValueId weight = kInvalidSsaValue) const {
    const bool cond = valid != kInvalidSsaValue && !IsConstBool(b, valid, true);
    if (spec.kind == Agg::kSumInt64) {
      const SsaValueId prior = Load128(f);
      SsaValueId delta =
          is_delta128 ? raw_or_delta : b.SExt(raw_or_delta, SsaType::I128());
      if (weight != kInvalidSsaValue) {
        delta = b.Mul(delta, b.ZExt(weight, SsaType::I128()));
      }
      const SsaValueId base =
          b.Select(first, b.ConstI(SsaType::I128(), 0), prior);
      const SsaValueId sum = b.Add(base, delta);
      Store128(f, cond ? b.Select(valid, sum, prior) : sum);
      if (scale_i8 != kInvalidSsaValue) {
        const SsaValueId set_sc = cond ? b.And(valid, first) : first;
        b.Store(At(f.scale_offset),
                b.Select(set_sc, scale_i8,
                         b.Load(At(f.scale_offset), SsaType::U8(), 1)),
                1);
      }
    } else if (IsAggExtreme(spec.kind)) {
      const SsaValueId old = Load64(f.value_offset);
      const SsaValueId better =
          EmitExtremeBetterSsa(b, spec.kind, raw_or_delta, old);
      const SsaValueId take = cond ? SsaLAnd(b, valid, SsaLOr(b, first, better))
                                   : b.Or(first, better);
      b.Store(At(f.value_offset), b.Select(take, raw_or_delta, old), 8);
    }
    MarkSeen(f, spec.meta_kind_byte, tag, first,
             cond ? valid : b.ConstBool(true));
  }
};

struct SsaAggColumns {
  SsaAggColumns(LambSsaBuilder& builder, SsaValueId d, uint8_t dom,
                span<const JitGroupAggSpec> sp)
      : b(builder), desc(d), dom_in(dom), specs(sp) {}

  LambSsaBuilder& b;
  SsaValueId desc;
  uint8_t dom_in;
  span<const JitGroupAggSpec> specs;
  vector<SsaValueId> val;
  vector<SsaValueId> null;

  SsaValueId Elem(uint64_t word, size_t a, SsaType ty) const {
    const SsaValueId arr = b.DescLoad(desc, static_cast<uint32_t>(word * 8U),
                                      SsaType::Ptr(dom_in));
    return b.LoadAt(arr, b.ConstI64(static_cast<int64_t>(a)), ty, 8);
  }
  [[nodiscard]] bool HasNulls(size_t a) const {
    return specs[a].nullable && specs[a].kind != Agg::kCountStar;
  }
  void Hoist() {
    val.assign(specs.size(), kInvalidSsaValue);
    null.assign(specs.size(), kInvalidSsaValue);
    for (size_t a = 0; a < specs.size(); ++a) {
      if (HasNulls(a)) null[a] = Elem(1, a, SsaType::Ptr(dom_in));
      if (ReadsAggValue(specs[a].kind)) {
        val[a] = Elem(0, a, SsaType::Ptr(dom_in));
      }
    }
  }
  void HoistSubset(span<const size_t> indices) {
    val.assign(specs.size(), kInvalidSsaValue);
    null.assign(specs.size(), kInvalidSsaValue);
    for (const size_t a : indices) {
      if (HasNulls(a)) null[a] = Elem(1, a, SsaType::Ptr(dom_in));
      if (ReadsAggValue(specs[a].kind)) {
        val[a] = Elem(0, a, SsaType::Ptr(dom_in));
      }
    }
  }
  SsaValueId Values(size_t a) const {
    return (val.empty() || val[a] == kInvalidSsaValue)
               ? Elem(0, a, SsaType::Ptr(dom_in))
               : val[a];
  }
  SsaValueId Nulls(size_t a) const {
    return (null.empty() || null[a] == kInvalidSsaValue)
               ? Elem(1, a, SsaType::Ptr(dom_in))
               : null[a];
  }
};

struct GroupAggFnEnv {
  LambSsaBuilder b;
  uint8_t dom_in{0};
  uint8_t dom_desc{0};
  uint8_t dom_cold{0};
  uint8_t dom_state{0};
  uint8_t dom_scr{0};
  uint8_t dom_undo{0};
  uint8_t dom_miss{0};
  uint8_t dom_exact{0};
  SsaValueId arg_gids{kInvalidSsaValue};
  SsaValueId count{kInvalidSsaValue};
  SsaValueId desc{kInvalidSsaValue};
  SsaValueId cold_ctx{kInvalidSsaValue};
  SsaValueId state_buf{kInvalidSsaValue};
  SsaValueId tile_gids{kInvalidSsaValue};
  AggExactSpecs ex{};

  GroupAggFnEnv(std::string name, std::string alias_dom)
      : b(std::move(name), SsaType::I64(), std::move(alias_dom)) {}
};

GroupAggFnEnv OpenGroupAggSsa(string_view name, size_t desc_bytes,
                              const AggStateLayout& layout, bool has_exact_sum,
                              bool other_writes, bool prefetches,
                              uint16_t prefer_w, std::string alias_dom,
                              bool is_explicit_simd, bool need_scr = false,
                              bool need_undo = false, bool need_miss = false,
                              size_t cold_ctx_bytes = 0,
                              size_t tile_gids_bytes = 0) {
  GroupAggFnEnv env(string(name), std::move(alias_dom));
  env.b.Program().is_explicit_simd = is_explicit_simd;
  env.b.Program().prefer_vec_width = prefer_w;
  env.b.Program().is_explicit_simd = true;
  if (!has_exact_sum) {
    env.b.Program().fn_mem_mode =
        static_cast<uint8_t>((other_writes ? 2U : 1U) + (prefetches ? 2U : 0U));
    env.b.Program().no_sync_no_free = true;
  }
  env.dom_in = env.b.AddAliasDomain("in", /*readonly=*/true);
  if (cold_ctx_bytes > 0U) {
    env.dom_desc = env.b.AddAliasDomain("desc", /*readonly=*/true);
    env.dom_cold = env.b.AddAliasDomain("cold", /*readonly=*/true);
  }
  env.dom_state = env.b.AddAliasDomain("state", /*readonly=*/false);
  if (need_scr) env.dom_scr = env.b.AddAliasDomain("scr", /*readonly=*/false);
  if (need_undo) {
    env.dom_undo = env.b.AddAliasDomain("undo", /*readonly=*/false);
  }
  if (need_miss) {
    env.dom_miss = env.b.AddAliasDomain("miss", /*readonly=*/false);
  }
  env.dom_exact = env.b.AddAliasDomain("exact", /*readonly=*/false,
                                       /*exact_call_group=*/true);
  env.arg_gids = env.b.AddParam(SsaParam{
      .name = "gids",
      .type = SsaType::Ptr(env.dom_in),
      .readonly = true,
      .nocapture = true,
  });
  env.count = env.b.AddParam(SsaParam{
      .name = "count",
      .type = SsaType::I64(),
      .no_undef = true,
  });
  env.desc = env.b.AddParam(SsaParam{
      .name = "desc",
      .type = SsaType::Ptr(cold_ctx_bytes > 0U ? env.dom_desc : env.dom_in),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(desc_bytes),
      .nonnull = true,
      .noalias = cold_ctx_bytes > 0U,
      .readonly = true,
      .nocapture = true,
  });
  if (cold_ctx_bytes > 0U) {
    env.cold_ctx = env.b.AddParam(SsaParam{
        .name = "cold_ctx",
        .type = SsaType::Ptr(env.dom_cold),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(cold_ctx_bytes),
        .nonnull = true,
        .noalias = true,
        .readonly = true,
        .nocapture = true,
    });
  }
  env.state_buf = env.b.AddParam(SsaParam{
      .name = "state_buf",
      .type = SsaType::Ptr(env.dom_state),
      .align = 1,
      .deref_bytes = static_cast<uint32_t>(layout.record_bytes),
      .nonnull = true,
      .noalias = true,
      .nocapture = true,
  });
  if (tile_gids_bytes > 0U) {
    env.tile_gids = env.b.AddParam(SsaParam{
        .name = "tile_gids",
        .type = SsaType::Ptr(env.dom_scr),
        .align = 64,
        .deref_bytes = static_cast<uint32_t>(tile_gids_bytes),
        .nonnull = true,
        .noalias = true,
        .nocapture = true,
    });
  }
  if (has_exact_sum) {
    env.ex = RegisterAggExactSpecs(env.b, env.dom_exact);
  }
  return env;
}

void EmitPrefetchRecordSsa(LambSsaBuilder& b, const SsaAggRecord& rec) {
  b.Prefetch(rec.rec, /*for_write=*/true, /*locality=*/3);
  if (rec.layout.record_bytes > 64) {
    b.Prefetch(rec.At(static_cast<uint32_t>(rec.layout.record_bytes - 1)),
               /*for_write=*/true, /*locality=*/3);
  }
}

void EmitDenseKeyUpsertHitOrBailSsa(
    LambSsaBuilder& b, uint8_t W, SsaValueId count, SsaValueId offset,
    SsaValueId dense_gids, SsaValueId dense_keys, SsaValueId dense_key_nulls,
    SsaValueId dense_base, SsaValueId dense_span, SsaValueId dense_null_gid,
    SsaValueId tile_gids) {
  const SsaValueId null_gid = b.Trunc(dense_null_gid, SsaType::U32());
  const SsaValueId vec_len =
      b.And(count, b.ConstI64(~static_cast<int64_t>(W - 1U)));

  auto require_or_bail = [&](SsaValueId ok) {
    const SsaValueId all_ok =
        b.Program().insts[ok].type.IsVector() ? b.ReduceAnd(ok) : ok;
    auto ifh =
        b.BeginIf("dk.miss", b.Not(all_ok), {}, SsaBranchHint::kUnlikely);
    b.Return(b.ConstI64(0));
    b.EndIf(ifh);
  };
  auto probe = [&](uint8_t width, bool nullable, SsaValueId begin,
                   SsaValueId end, const char* tag) {
    auto splat = [&](SsaValueId v) {
      return width > 1U ? b.Splat(v, width) : v;
    };
    const SsaValueId keys =
        nullable ? dense_keys : b.Gep(dense_keys, offset, 8);
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, tag, begin, end, {}, width);
    const SsaValueId row = nullable ? b.Add(offset, lp.iv) : lp.iv;
    const SsaValueId is_null =
        nullable ? b.LoadBit(dense_key_nulls, row, width) : kInvalidSsaValue;
    const SsaValueId slot =
        b.Sub(b.LoadAt(keys, row, SsaType::I64(width), 8), splat(dense_base));
    const SsaValueId in_span =
        b.ICmp(SsaCmpPred::kULt, slot, splat(dense_span));
    require_or_bail(nullable ? b.Or(is_null, in_span) : in_span);
    SsaValueId gid = kInvalidSsaValue;
    if (width == 1U) {
      if (nullable) {
        auto nif = b.BeginIf("dk.n", is_null, std::array{SsaType::U32()});
        b.BeginElse(nif, std::array{null_gid});
        const SsaValueId g = b.LoadAt(dense_gids, slot, SsaType::U32(), 4);
        gid = b.EndIf(nif, std::array{g})[0];
      } else {
        gid = b.LoadAt(dense_gids, slot, SsaType::U32(), 4);
      }
    } else {
      const SsaValueId safe_slot =
          nullable ? b.Select(is_null, b.ConstI64(0, width), slot) : slot;
      const SsaValueId mask =
          nullable ? b.Not(is_null) : b.ConstBool(true, width);
      const SsaValueId pass = nullable
                                  ? splat(null_gid)
                                  : b.ConstI(SsaType::U32(width), UINT32_MAX);
      gid = b.Gather(dense_gids, safe_slot, mask, pass, SsaType::U32(width));
    }
    require_or_bail(b.ICmp(SsaCmpPred::kNe, gid,
                           b.ConstI(SsaType::U32(width), UINT32_MAX)));
    b.StoreAt(tile_gids, lp.iv, gid, alignof(uint32_t));
    b.EndLoop(lp, {});
  };

  auto nif = b.BeginIf("dk.null", b.IsNotNullPtr(dense_key_nulls), {},
                       SsaBranchHint::kUnlikely);
  probe(W, /*nullable=*/true, b.ConstI64(0), vec_len, "dk.nv");
  probe(1U, /*nullable=*/true, vec_len, count, "dk.nt");
  b.BeginElse(nif);
  probe(W, /*nullable=*/false, b.ConstI64(0), vec_len, "dk.fv");
  probe(1U, /*nullable=*/false, vec_len, count, "dk.ft");
  b.EndIf(nif);
}

std::optional<LambSsaProgram> BuildGroupedAggSoaSsa(
    span<const JitGroupAggSpec> specs, const AggStateLayout& layout,
    string_view fn_name, unsigned simd_width, uint32_t inline_mask,
    bool is_dense_key, bool sparse_touched, uint16_t prefer_w) {
  if (simd_width < 2U || simd_width > 8U || specs.empty() ||
      specs.size() > 32U) {
    return std::nullopt;
  }
  const auto W = static_cast<uint8_t>(simd_width);
  vector<SoaAggSlot> slots(specs.size());
  const SoaSlotLayout sl = BuildSoaAggSlots(
      specs.size(), [&](size_t a) -> const auto& { return specs[a]; },
      inline_mask, slots.data());
  if (!sl.ok) return std::nullopt;

  GroupAggFnEnv env = OpenGroupAggSsa(
      fn_name, sizeof(JitInt64Kernels::Impl::GroupAggSoaDesc), layout,
      /*has_exact_sum=*/sl.num_k5b > 0U, /*other_writes=*/true,
      /*prefetches=*/false, prefer_w, "tinylamb.group_agg_soa",
      /*is_explicit_simd=*/true, /*need_scr=*/true, /*need_undo=*/false,
      /*need_miss=*/sl.num_k5b > 0U &&
          std::ranges::none_of(specs,
                               [](const auto& s) {
                                 return AggStateLayout::IsDoubleExtreme(s.kind);
                               }) &&
          sl.num_inl == 0U);
  LambSsaBuilder& b = env.b;
  b.Program().disable_loop_vec = true;

  EmitBailRetSsa(b, b.ICmp(SsaCmpPred::kEq, env.count, b.ConstI64(0)), 0,
                 "soa.empty");

  const SsaValueId offset = b.DescLoad(env.desc, 2U * 8U, SsaType::I64());
  SsaValueId gids = env.arg_gids;
  if (is_dense_key) {
    gids = b.DescLoad(env.desc, 6U * 8U, SsaType::Ptr(env.dom_scr));
    const SsaValueId keys =
        b.DescLoad(env.desc, 7U * 8U, SsaType::Ptr(env.dom_in));
    const SsaValueId key_nulls =
        b.DescLoad(env.desc, 8U * 8U, SsaType::Ptr(env.dom_in));
    EmitDenseKeyUpsertHitOrBailSsa(
        b, W, env.count, offset, env.arg_gids, keys, key_nulls,
        b.DescLoad(env.desc, 9U * 8U, SsaType::I64()),
        b.DescLoad(env.desc, 10U * 8U, SsaType::I64()),
        b.DescLoad(env.desc, 11U * 8U, SsaType::I64()), gids);
  }

  // Phase 1: zero-init `soa_buf` and seed inline sums from `state_buf`.
  // For `num_groups > kSoaSparseMinGroups` (K16), track distinct touched gids
  // in `touched_meta` so Phase 1 and Phase 3 only touch active groups instead
  // of all `0..num_groups` every tile.
  // For tiny NDV (`1 <= G <= kSoaSparseMinGroups`, L9), replicate slots
  // updated by a width-W SIMD `soa.v` loop across 2 independent banks to break
  // back-to-back store-to-load forwarding stalls on repeated gids with
  // compile-time constant bank offsets (zero extra registers in scalar loops,
  // keeping `ExactF64Sum` limbs bit-exact and `inline_sum` / FP extremes on
  // lane 0).
  using Impl = JitInt64Kernels::Impl;
  const bool hoist_col_ptrs = sl.col_ptrs <= 3U;
  const bool hoist_vec_all =
      hoist_col_ptrs && sl.num_inl == 0U && sl.num_k5b > 0U;
  const bool any_fp_extreme = std::ranges::any_of(specs, [](const auto& s) {
    return AggStateLayout::IsDoubleExtreme(s.kind);
  });
  // Without inline TwoSum or FP-extreme slots, nothing later in Phase 2 can
  // bail with `return 0` to replay the tile, so out-of-window / special K5b
  // lanes set a caller-owned flag word (`touched_meta[kSoaOowFlagWordOff]`,
  // disjoint from `soa_buf` and `touched_meta[0..67]`) inside an unlikely cold
  // branch — zero PHIs, zero calls, and zero extra live registers in Phase 2.
  const bool no_other_bail = sl.num_inl == 0U && !any_fp_extreme;
  const bool track_oow = no_other_bail && sl.num_k5b > 0U;
  auto flag_oow = [&](SsaValueId oow) {
    if (IsConstBool(b, oow, false)) return;
    const SsaValueId any =
        b.Program().insts[oow].type.IsVector() ? b.ReduceOr(oow) : oow;
    auto ifh = b.BeginIf("soa.oow.f", any, {}, SsaBranchHint::kUnlikely);
    const SsaValueId meta_ptr =
        b.DescLoad(env.desc, 13U * 8U, SsaType::Ptr(env.dom_miss));
    b.StoreAt(meta_ptr,
              b.ConstI64(static_cast<int64_t>(Impl::kSoaOowFlagWordOff)),
              b.ConstI64(1), alignof(uint64_t));
    b.EndIf(ifh);
  };
  auto slot_is_laned = [&](size_t a) {
    if (slots[a].inline_sum || AggStateLayout::IsDoubleExtreme(specs[a].kind)) {
      return false;
    }
    return hoist_vec_all || slots[a].window_sum;
  };
  bool any_laned = false;
  for (size_t a = 0; a < specs.size(); ++a) any_laned |= slot_is_laned(a);
  size_t soa_lanes = 1U;
  if (!sparse_touched && any_laned && W >= 2U &&
      sl.stride * Impl::kSoaSparseMinGroups * 2U <= Impl::kSoaScratchWords) {
    soa_lanes = 2U;
  }
  const uint32_t group_stride_bytes =
      static_cast<uint32_t>(sl.stride * soa_lanes * 8U);
  const SsaValueId num_groups = b.DescLoad(env.desc, 3U * 8U, SsaType::I64());
  const SsaValueId soa_buf =
      b.DescLoad(env.desc, 4U * 8U, SsaType::Ptr(env.dom_scr));
  auto scratch_of = [&](SsaValueId g) {
    return b.Gep(soa_buf, g, group_stride_bytes);
  };
  auto zero_words = [&](SsaValueId p) {
    for (size_t w = 0; w < sl.stride;) {
      const size_t n = std::min<size_t>(W, std::bit_floor(sl.stride - w));
      b.StoreAt(p, b.ConstI64(static_cast<int64_t>(w)),
                b.ConstI(SsaType::I64(static_cast<uint8_t>(n)), 0),
                alignof(int64_t));
      w += n;
    }
  };
  auto seed_inline_sums = [&](SsaValueId g) {
    if (sl.num_inl == 0U) return;
    const SsaValueId p = scratch_of(g);
    const SsaAggRecord rec{
        b, layout,
        b.Gep(env.state_buf, g, static_cast<uint32_t>(layout.record_bytes))};
    for (size_t a = 0; a < specs.size(); ++a) {
      if (!slots[a].inline_sum) continue;
      const auto& f = layout.fields[a];
      const SsaValueId empty = rec.Empty(
          f, rec.Tag(f),
          f.has_count ? rec.Load64(f.count_offset) : kInvalidSsaValue);
      b.StoreAt(
          p, b.ConstI64(static_cast<int64_t>(slots[a].off)),
          b.Select(empty,
                   b.ConstI64(static_cast<int64_t>(0x8000000000000000ULL)),
                   rec.Load64(f.value_offset)),
          8);
    }
  };
  auto zero_and_seed_group = [&](SsaValueId g) {
    zero_words(scratch_of(g));
    seed_inline_sums(g);
  };
  SsaValueId cm_end = num_groups;
  if (sparse_touched) {
    const SsaValueId touched_meta =
        b.DescLoad(env.desc, 13U * 8U, SsaType::Ptr(env.dom_scr));
    const SsaValueId bm_words =
        b.LShr(b.Add(num_groups, b.ConstI64(63)), b.ConstI64(6));
    auto bz = b.BeginLoop(SsaRegionKind::kLoopVec, "soa.bmz", b.ConstI64(0),
                          bm_words, {}, 1);
    b.StoreAt(touched_meta, bz.iv, b.ConstI64(0), alignof(uint64_t));
    b.EndLoop(bz, {});
    const SsaValueId touched_list =
        b.Gep(touched_meta,
              b.ConstI64(static_cast<int64_t>(Impl::kSoaTouchedListWordOff)),
              alignof(uint64_t));
    auto tlp = b.BeginLoop(SsaRegionKind::kLoopVec, "soa.touch", b.ConstI64(0),
                           env.count, std::array{b.ConstI64(0)}, 1);
    const SsaValueId gid =
        b.ZExt(b.LoadAt(gids, tlp.iv, SsaType::U32(), alignof(uint32_t)),
               SsaType::I64());
    const SsaValueId word_idx = b.LShr(gid, b.ConstI64(6));
    const SsaValueId bit_mask =
        b.Shl(b.ConstI64(1), b.And(gid, b.ConstI64(63)));
    const SsaValueId bm_val =
        b.LoadAt(touched_meta, word_idx, SsaType::I64(), alignof(uint64_t));
    const SsaValueId first_touch =
        b.ICmp(SsaCmpPred::kEq, b.And(bm_val, bit_mask), b.ConstI64(0));
    auto ft_if = b.BeginIf("soa.ft", first_touch, std::array{SsaType::I64()},
                           SsaBranchHint::kUnlikely);
    b.StoreAt(touched_meta, word_idx, b.Or(bm_val, bit_mask),
              alignof(uint64_t));
    b.StoreAt(touched_list, tlp.carried[0], b.Trunc(gid, SsaType::U16()),
              alignof(uint16_t));
    zero_and_seed_group(gid);
    b.BeginElse(ft_if, std::array{b.Add(tlp.carried[0], b.ConstI64(1))});
    const SsaValueId next_tc = b.EndIf(ft_if, std::array{tlp.carried[0]})[0];
    cm_end = b.EndLoop(tlp, std::array{next_tc})[0];
  } else if (soa_lanes > 1U) {
    auto zlp = b.BeginLoop(SsaRegionKind::kLoopVec, "soa.z", b.ConstI64(0),
                           num_groups, {}, 1);
    const SsaValueId gbase = scratch_of(zlp.iv);
    for (size_t l = 0; l < soa_lanes; ++l) {
      zero_words(
          l == 0U ? gbase
                  : b.Gep(gbase,
                          b.ConstI64(static_cast<int64_t>(l * sl.stride)), 8));
    }
    seed_inline_sums(zlp.iv);
    b.EndLoop(zlp, {});
  } else {
    auto zlp = b.BeginLoop(SsaRegionKind::kLoopVec, "soa.z", b.ConstI64(0),
                           num_groups, {}, 1);
    zero_and_seed_group(zlp.iv);
    b.EndLoop(zlp, {});
  }

  // Phase 2: accumulate into `soa_buf`.
  SsaAggColumns cols{b, env.desc, env.dom_in, specs};
  const bool folded_offset = hoist_col_ptrs && !sl.any_nullable;
  vector<SsaValueId> w0(specs.size(), kInvalidSsaValue);
  if (hoist_col_ptrs) {
    cols.Hoist();
    for (size_t a = 0; a < specs.size(); ++a) {
      if (folded_offset && cols.val[a] != kInvalidSsaValue) {
        cols.val[a] = b.Gep(cols.val[a], offset, 8);
      }
      if (slots[a].window_sum) w0[a] = cols.Elem(5, a, SsaType::I64());
    }
  }
  auto window_base = [&](size_t a) {
    return w0[a] != kInvalidSsaValue ? w0[a] : cols.Elem(5, a, SsaType::I64());
  };

  struct Lanes {
    SsaValueId valid{kInvalidSsaValue};
    SsaValueId raw{kInvalidSsaValue};
    std::array<SsaValueId, 6> k5b{};
    SsaValueId meta{kInvalidSsaValue};
  };
  auto read_lanes = [&](size_t a, uint8_t width, SsaValueId row) -> Lanes {
    Lanes x;
    const Agg kind = specs[a].kind;
    if (cols.HasNulls(a)) {
      x.valid = b.Not(b.LoadBit(cols.Nulls(a), row, width, true));
    }
    if (!ReadsAggValue(kind)) return x;
    x.raw = b.LoadAt(cols.Values(a), row, SsaType::I64(width), 8);
    if (AggStateLayout::IsDoubleExtreme(kind)) {
      const SsaValueId nan = b.IsNaN(b.BitCast(x.raw, SsaType::F64(width)));
      EmitBailRetSsa(b, x.valid != kInvalidSsaValue ? b.And(x.valid, nan) : nan,
                     0, "soa.ord");
    } else if (slots[a].window_sum) {
      const SsaValueId z64 = b.ConstI64(0, width);
      const SsaValueId z1 = b.ConstBool(false, width);
      const std::array<SsaValueId, 6> zero_st{z64, z64, z64, z1, z1, z1};
      const SsaValueId keep =
          x.valid != kInvalidSsaValue ? x.valid : b.ConstBool(true, width);
      x.k5b =
          b.ExactF64WinStep(x.raw, keep, window_base(a), zero_st,
                            /*two_limb=*/false, /*split_oow=*/no_other_bail);
      if (!no_other_bail) EmitBailRetSsa(b, x.k5b[5], 0, "soa.win");
      const SsaValueId seen_or_oow = no_other_bail ? keep : x.k5b[3];
      x.meta = b.Or(
          b.ZExt(seen_or_oow, SsaType::I64(width)),
          b.Select(x.k5b[4],
                   b.ConstI64(static_cast<int64_t>(uint64_t{1} << 32), width),
                   z64));
    }
    return x;
  };

  auto commit_lane = [&](size_t a, const Lanes& x, uint8_t k, size_t lane,
                         SsaValueId group) {
    auto extract = [&](SsaValueId v) -> SsaValueId {
      if (v == kInvalidSsaValue) return kInvalidSsaValue;
      const SsaType ty = b.Program().insts[v].type;
      return ty.IsVector() ? b.ExtractLane(v, k, ty.Scalar()) : v;
    };
    const SoaAggSlot& slot = slots[a];
    const Agg kind = specs[a].kind;
    const size_t lane_off = slot_is_laned(a) ? lane * sl.stride : 0U;
    auto word_ptr = [&](size_t off) {
      return b.Gep(group,
                   b.ConstI64(static_cast<int64_t>(lane_off + slot.off + off)),
                   8);
    };
    auto bump = [&](size_t off, SsaValueId d) {
      const SsaValueId p = word_ptr(off);
      b.Store(p, b.Add(b.Load(p, SsaType::I64(), 8), d), 8);
    };
    if (slot.window_sum) {
      bump(0, extract(x.k5b[0]));
      bump(1, extract(x.k5b[1]));
      bump(2, extract(x.k5b[2]));
      bump(3, extract(x.meta));
      return;
    }
    const SsaValueId valid = extract(x.valid);
    const SsaValueId raw = extract(x.raw);
    if (slot.inline_sum) {
      auto apply_inl = [&]() {
        const SsaValueId p0 = word_ptr(0);
        const auto [sum, exact] = EmitInlineSumStepSsa(
            b, b.Load(p0, SsaType::I64(), 8), raw, kInvalidSsaValue);
        EmitBailRetSsa(b, b.Not(exact), 0, "soa.sum.ok");
        b.Store(p0, sum, 8);
        bump(3, b.ConstI64(1));
      };
      if (valid != kInvalidSsaValue) {
        auto ifh = b.BeginIf("soa.sum", valid, {}, SsaBranchHint::kLikely);
        apply_inl();
        b.EndIf(ifh);
      } else {
        apply_inl();
      }
      return;
    }
    if (kind == Agg::kSumInt64) {
      const SsaValueId p = word_ptr(0);
      const SsaValueId delta =
          valid != kInvalidSsaValue ? b.Select(valid, raw, b.ConstI64(0)) : raw;
      b.Store(
          p,
          b.Add(b.Load(p, SsaType::I128(), 8), b.SExt(delta, SsaType::I128())),
          8);
    } else if (IsAggExtreme(kind)) {
      const SsaValueId p0 = word_ptr(0);
      const SsaValueId cur = b.Load(p0, SsaType::I64(), 8);
      const SsaValueId take =
          b.Or(b.ICmp(SsaCmpPred::kEq, b.Load(word_ptr(1), SsaType::I64(), 8),
                      b.ConstI64(0)),
               EmitExtremeBetterSsa(b, kind, raw, cur));
      b.Store(p0,
              b.Select(valid != kInvalidSsaValue ? b.And(valid, take) : take,
                       raw, cur),
              8);
    }
    bump(slot.count_word, valid != kInvalidSsaValue
                              ? b.ZExt(valid, SsaType::I64())
                              : b.ConstI64(1));
  };

  auto accumulate = [&](uint8_t width, SsaValueId begin, SsaValueId end,
                        const char* tag, span<const vector<size_t>> batches) {
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, tag, begin, end, {}, width);
    const SsaValueId row = folded_offset ? lp.iv : b.Add(offset, lp.iv);
    const SsaValueId gid = b.LoadAt(gids, lp.iv, SsaType::U32(width), 4);
    const SsaValueId single_grp = width == 1U
                                      ? scratch_of(b.ZExt(gid, SsaType::I64()))
                                      : kInvalidSsaValue;
    for (const auto& batch : batches) {
      vector<Lanes> x;
      x.reserve(batch.size());
      for (const size_t a : batch) x.push_back(read_lanes(a, width, row));
      for (uint8_t k = 0; k < width; ++k) {
        const size_t lane = width == 1U ? 0U : (size_t{k} & (soa_lanes - 1U));
        const SsaValueId group =
            single_grp != kInvalidSsaValue
                ? single_grp
                : scratch_of(b.ZExt(b.ExtractLane(gid, k, SsaType::U32()),
                                    SsaType::I64()));
        for (size_t i = 0; i < batch.size(); ++i) {
          commit_lane(batch[i], x[i], k, lane, group);
        }
      }
      if (track_oow) {
        for (size_t i = 0; i < batch.size(); ++i) {
          if (slots[batch[i]].window_sum) flag_oow(x[i].k5b[5]);
        }
      }
    }
    b.EndLoop(lp, {});
  };

  if (hoist_col_ptrs) {
    vector<vector<size_t>> singles;
    for (size_t a = 0; a < specs.size(); ++a) singles.push_back({a});
    SsaValueId vec_end = b.ConstI64(0);
    if (sl.num_inl == 0U && sl.num_k5b > 0U) {
      vector<vector<size_t>> batches;
      auto& all = batches.emplace_back();
      for (size_t a = 0; a < specs.size(); ++a) all.push_back(a);
      vec_end = b.And(env.count, b.ConstI64(~static_cast<int64_t>(W - 1U)));
      accumulate(W, b.ConstI64(0), vec_end, "soa.v", batches);
    }
    accumulate(1U, vec_end, env.count, "soa.s", singles);
  } else {
    const vector<vector<size_t>> chunks = PlanAggPointerChunks(
        specs.size(), 3U,
        [&](size_t a) {
          return size_t{cols.HasNulls(a)} +
                 size_t{ReadsAggValue(specs[a].kind)} +
                 size_t{slots[a].window_sum};
        },
        [&](size_t a) { return slots[a].window_sum; });
    // Fold >=3 homogeneous single-aggregate K5b window chunks into a single
    // loop indexed by a constant `(agg_idx, slot_word_off)` table so wide
    // multi-SUM(DOUBLE) queries (e.g. 7x SUM in TPC-DS q2/q59) emit ONE
    // AVX/scalar K5b loop instead of N copies (7x lower compile latency and
    // smaller I-cache footprint while staying a single-function module).
    auto emit_homog_k5b_loop = [&](span<const size_t> aggs, bool has_nulls,
                                   const char* tag) {
      // Interleave `(agg_idx, slot_word_off)` into a single constant table and
      // load the per-aggregate array bases inside `klp` (1x per 1024-row tile)
      // so the inner AVX/scalar K5b loops keep 4 fewer outer pointers live.
      vector<uint64_t> pair_tbl;
      pair_tbl.reserve(aggs.size() * 2U);
      for (const size_t a : aggs) {
        pair_tbl.push_back(static_cast<uint64_t>(a));
        pair_tbl.push_back(static_cast<uint64_t>(slots[a].off));
      }
      const uint32_t pair_tid =
          b.AddConstTable64("soa.k5b.tbl", std::move(pair_tbl), env.dom_in);
      const SsaValueId pair_ptr = b.ConstTablePtr(pair_tid, env.dom_in);
      const SsaValueId ve =
          b.And(env.count, b.ConstI64(~static_cast<int64_t>(W - 1U)));

      auto klp = b.BeginLoop(SsaRegionKind::kLoopVec, tag, b.ConstI64(0),
                             b.ConstI64(static_cast<int64_t>(aggs.size())), {},
                             1, 0, 0,
                             /*nuw_step=*/true, /*disable_vec_unroll=*/true);
      const SsaValueId pair_off = b.Shl(klp.iv, b.ConstI64(1));
      const SsaValueId a_idx = b.LoadAt(pair_ptr, pair_off, SsaType::I64(), 8);
      const SsaValueId s_off =
          b.LoadAt(pair_ptr, b.Or(pair_off, b.ConstI64(1)), SsaType::I64(), 8);
      const SsaValueId vals_arr =
          b.DescLoad(env.desc, 0U, SsaType::Ptr(env.dom_in));
      SsaValueId col_val =
          b.LoadAt(vals_arr, a_idx, SsaType::Ptr(env.dom_in), 8);
      const SsaValueId col_null =
          has_nulls
              ? b.LoadAt(b.DescLoad(env.desc, 8U, SsaType::Ptr(env.dom_in)),
                         a_idx, SsaType::Ptr(env.dom_in), 8)
              : kInvalidSsaValue;
      const SsaValueId col_w0 =
          b.LoadAt(b.DescLoad(env.desc, 5U * 8U, SsaType::Ptr(env.dom_in)),
                   a_idx, SsaType::I64(), 8);
      col_val = b.Gep(col_val, offset, 8);

      const SsaValueId col_soa = b.Gep(soa_buf, s_off, 8);
      auto run_k5b_pass = [&](uint8_t width, SsaValueId begin, SsaValueId end,
                              const char* ptag) {
        auto lp =
            b.BeginLoop(SsaRegionKind::kLoopVec, ptag, begin, end, {}, width);
        const SsaValueId row = has_nulls ? b.Add(offset, lp.iv) : lp.iv;
        const SsaValueId gid = b.LoadAt(gids, lp.iv, SsaType::U32(width), 4);
        const SsaValueId valid =
            has_nulls ? b.Not(b.LoadBit(col_null, row, width, true))
                      : kInvalidSsaValue;
        const SsaValueId raw = b.LoadAt(col_val, lp.iv, SsaType::I64(width), 8);
        const SsaValueId z64 = b.ConstI64(0, width);
        const SsaValueId z1 = b.ConstBool(false, width);
        const std::array<SsaValueId, 6> zero_st{z64, z64, z64, z1, z1, z1};
        const SsaValueId keep =
            valid != kInvalidSsaValue ? valid : b.ConstBool(true, width);
        // Homogeneous nullable K5b loops already carry `col_null`, `offset`,
        // `row`, and the `maybe_absent` zero-word pointer alongside `pair_ptr`;
        // keep `soa.win` bail there so `env.desc` is not kept live/spilled
        // across `soa.v`/`soa.s` (avoiding >8% `%rsp` pressure).
        const bool k5b_non_bail = track_oow && !has_nulls;
        const auto k5b = b.ExactF64WinStep(raw, keep, col_w0, zero_st,
                                           /*two_limb=*/false,
                                           /*split_oow=*/k5b_non_bail);
        if (k5b_non_bail) {
          flag_oow(k5b[5]);
        } else {
          EmitBailRetSsa(b, k5b[5], 0, "soa.win");
        }
        const SsaValueId seen_or_oow = k5b_non_bail ? keep : k5b[3];
        const SsaValueId meta = b.Or(
            b.ZExt(seen_or_oow, SsaType::I64(width)),
            b.Select(k5b[4],
                     b.ConstI64(static_cast<int64_t>(uint64_t{1} << 32), width),
                     z64));
        auto extract = [&](SsaValueId v, uint8_t k) -> SsaValueId {
          const SsaType ty = b.Program().insts[v].type;
          return ty.IsVector() ? b.ExtractLane(v, k, ty.Scalar()) : v;
        };
        const SsaValueId single_base =
            width == 1U ? b.Gep(col_soa, b.ZExt(gid, SsaType::I64()),
                                group_stride_bytes)
                        : kInvalidSsaValue;
        for (uint8_t k = 0; k < width; ++k) {
          const size_t lane = width == 1U ? 0U : (size_t{k} & (soa_lanes - 1U));
          const SsaValueId gbase =
              single_base != kInvalidSsaValue
                  ? single_base
                  : b.Gep(col_soa,
                          b.ZExt(b.ExtractLane(gid, k, SsaType::U32()),
                                 SsaType::I64()),
                          group_stride_bytes);
          const SsaValueId base =
              lane == 0U
                  ? gbase
                  : b.Gep(gbase,
                          b.ConstI64(static_cast<int64_t>(lane * sl.stride)),
                          8);
          auto bump = [&](size_t woff, SsaValueId d) {
            const SsaValueId p =
                woff == 0U
                    ? base
                    : b.Gep(base, b.ConstI64(static_cast<int64_t>(woff)), 8);
            b.Store(p, b.Add(b.Load(p, SsaType::I64(), 8), d), 8);
          };
          bump(0, extract(k5b[0], k));
          bump(1, extract(k5b[1], k));
          bump(2, extract(k5b[2], k));
          bump(3, extract(meta, k));
        }
        b.EndLoop(lp, {});
      };
      run_k5b_pass(W, b.ConstI64(0), ve, "soa.v");
      run_k5b_pass(1U, ve, env.count, "soa.s");
      b.EndLoop(klp, {});
    };

    vector<size_t> k5b_null_aggs;
    vector<size_t> k5b_nn_aggs;
    vector<vector<size_t>> rem_chunks;
    for (const auto& chunk : chunks) {
      if (chunk.size() == 1U && slots[chunk[0]].window_sum &&
          !slots[chunk[0]].inline_sum) {
        if (cols.HasNulls(chunk[0])) {
          k5b_null_aggs.push_back(chunk[0]);
        } else {
          k5b_nn_aggs.push_back(chunk[0]);
        }
      } else {
        rem_chunks.push_back(chunk);
      }
    }
    if (k5b_null_aggs.size() >= 3U) {
      emit_homog_k5b_loop(k5b_null_aggs, /*has_nulls=*/true, "soa.k5b.n");
    } else {
      for (const size_t a : k5b_null_aggs) rem_chunks.push_back({a});
    }
    if (k5b_nn_aggs.size() >= 3U) {
      emit_homog_k5b_loop(k5b_nn_aggs, /*has_nulls=*/false, "soa.k5b.d");
    } else {
      for (const size_t a : k5b_nn_aggs) rem_chunks.push_back({a});
    }
    if (!sparse_touched) {
      // Horizontally pack non-K5b, non-inline_sum aggregates across K5b
      // boundaries so tiny-NDV kernels do fewer passes over `gids[]`, and keep
      // `inline_sum` isolated so sibling aggregates stay on the width-W loop.
      vector<vector<size_t>> packed;
      vector<size_t> inl_chunks;
      vector<size_t> cur_pack;
      size_t cur_ptrs = 0;
      for (const auto& chunk : rem_chunks) {
        for (const size_t a : chunk) {
          if (slots[a].inline_sum) {
            inl_chunks.push_back(a);
            continue;
          }
          if (slots[a].window_sum) {
            packed.push_back({a});
            continue;
          }
          const size_t ap =
              size_t{cols.HasNulls(a)} + size_t{ReadsAggValue(specs[a].kind)};
          if (!cur_pack.empty() && cur_ptrs + ap > 3U) {
            packed.push_back(std::move(cur_pack));
            cur_pack.clear();
            cur_ptrs = 0;
          }
          cur_pack.push_back(a);
          cur_ptrs += ap;
        }
      }
      if (!cur_pack.empty()) packed.push_back(std::move(cur_pack));
      for (const size_t a : inl_chunks) packed.push_back({a});
      rem_chunks = std::move(packed);
    }
    for (const auto& chunk : rem_chunks) {
      cols.HoistSubset(chunk);
      std::ranges::fill(w0, kInvalidSsaValue);
      bool chunk_inl = false;
      bool chunk_k5b = false;
      for (const size_t a : chunk) {
        chunk_inl |= slots[a].inline_sum;
        chunk_k5b |= slots[a].window_sum;
        if (slots[a].window_sum) w0[a] = cols.Elem(5, a, SsaType::I64());
      }
      SsaValueId cur = b.ConstI64(0);
      if (!chunk_inl && chunk_k5b) {
        const SsaValueId ve =
            b.And(env.count, b.ConstI64(~static_cast<int64_t>(W - 1U)));
        const vector<vector<size_t>> vb = {chunk};
        accumulate(W, b.ConstI64(0), ve, "soa.v", vb);
        cur = ve;
      }
      vector<vector<size_t>> sb;
      for (const size_t a : chunk) sb.push_back({a});
      accumulate(1U, cur, env.count, "soa.s", sb);
    }
  }

  // Phase 3: commit every touched group's tile deltas to `state_buf`.
  const SsaValueId col_scales_ptr =
      sl.any_dec64 ? b.DescLoad(env.desc, 12U * 8U, SsaType::Ptr(env.dom_in))
                   : kInvalidSsaValue;
  vector<SsaValueId> hoisted_col_scales(specs.size(), kInvalidSsaValue);
  if (col_scales_ptr != kInvalidSsaValue) {
    for (size_t a = 0; a < specs.size(); ++a) {
      if (IsDec64SumSpec(specs[a])) {
        hoisted_col_scales[a] =
            b.LoadAt(col_scales_ptr, b.ConstI64(static_cast<int64_t>(a)),
                     SsaType::U8(), 1);
      }
    }
  }
  const SsaValueId w0_per_agg =
      sl.num_k5b > 0U ? b.DescLoad(env.desc, 5U * 8U, SsaType::Ptr(env.dom_in))
                      : kInvalidSsaValue;
  {
    // Reload `touched_meta` only in the sparse variant so neither it nor a
    // runtime `is_sparse` flag consumes a register across Phase 2 or in the
    // tiny-NDV (`G <= 16`) dense kernel.
    const SsaValueId touched_list_cm =
        sparse_touched
            ? b.Gep(b.DescLoad(env.desc, 13U * 8U, SsaType::Ptr(env.dom_scr)),
                    b.ConstI64(
                        static_cast<int64_t>(Impl::kSoaTouchedListWordOff)),
                    alignof(uint64_t))
            : kInvalidSsaValue;
    auto clp = b.BeginLoop(SsaRegionKind::kLoopVec, "soa.cm", b.ConstI64(0),
                           cm_end, {}, 1);
    const SsaValueId g_idx =
        sparse_touched ? b.ZExt(b.LoadAt(touched_list_cm, clp.iv,
                                         SsaType::U16(), alignof(uint16_t)),
                                SsaType::I64())
                       : clp.iv;
    const SsaValueId scratch = scratch_of(g_idx);
    const SsaAggRecord rec{b, layout,
                           b.Gep(env.state_buf, g_idx,
                                 static_cast<uint32_t>(layout.record_bytes))};
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& f = layout.fields[a];
      const JitStageAggKind kind = specs[a].kind;
      const size_t reduce_lanes = slot_is_laned(a) ? soa_lanes : 1U;
      auto word_at = [&](size_t lane, size_t off) {
        return b.LoadAt(scratch,
                        b.ConstI64(static_cast<int64_t>(lane * sl.stride +
                                                        slots[a].off + off)),
                        SsaType::I64(), 8);
      };
      auto word = [&](size_t off) { return word_at(0U, off); };
      SsaValueId meta = word(slots[a].count_word);
      SsaValueId win_l0 = kInvalidSsaValue;
      SsaValueId win_l1 = kInvalidSsaValue;
      SsaValueId win_l2 = kInvalidSsaValue;
      SsaValueId sum128_red = kInvalidSsaValue;
      SsaValueId ext_red = kInvalidSsaValue;
      if (slots[a].window_sum) {
        win_l0 = word(0);
        win_l1 = word(1);
        win_l2 = word(2);
        for (size_t l = 1; l < reduce_lanes; ++l) {
          win_l0 = b.Add(win_l0, word_at(l, 0));
          win_l1 = b.Add(win_l1, word_at(l, 1));
          win_l2 = b.Add(win_l2, word_at(l, 2));
          meta = b.Add(meta, word_at(l, slots[a].count_word));
        }
      } else if (kind == Agg::kSumInt64) {
        sum128_red = b.Load(
            b.Gep(scratch, b.ConstI64(static_cast<int64_t>(slots[a].off)), 8),
            SsaType::I128(), 8);
        for (size_t l = 1; l < reduce_lanes; ++l) {
          sum128_red =
              b.Add(sum128_red, b.Load(b.Gep(scratch,
                                             b.ConstI64(static_cast<int64_t>(
                                                 l * sl.stride + slots[a].off)),
                                             8),
                                       SsaType::I128(), 8));
          meta = b.Add(meta, word_at(l, slots[a].count_word));
        }
      } else if (IsAggExtreme(kind) && !AggStateLayout::IsDoubleExtreme(kind)) {
        ext_red = word(0);
        for (size_t l = 1; l < reduce_lanes; ++l) {
          const SsaValueId lv = word_at(l, 0);
          const SsaValueId lc = word_at(l, slots[a].count_word);
          const SsaValueId take =
              b.And(b.ICmp(SsaCmpPred::kNe, lc, b.ConstI64(0)),
                    b.Or(b.ICmp(SsaCmpPred::kEq, meta, b.ConstI64(0)),
                         EmitExtremeBetterSsa(b, kind, lv, ext_red)));
          ext_red = b.Select(take, lv, ext_red);
          meta = b.Add(meta, lc);
        }
      } else if (!ReadsAggValue(kind)) {
        for (size_t l = 1; l < reduce_lanes; ++l) {
          meta = b.Add(meta, word_at(l, slots[a].count_word));
        }
      }
      const SsaValueId rows =
          slots[a].window_sum
              ? b.And(meta, b.ConstI64(static_cast<int64_t>(UINT32_MAX)))
              : meta;
      SsaValueId prior_count = kInvalidSsaValue;
      if (f.has_count) {
        prior_count = rec.Load64(f.count_offset);
        b.Store(rec.At(f.count_offset), b.Add(prior_count, rows), 8);
      }
      if (!ReadsAggValue(kind)) continue;
      auto act_if =
          b.BeginIf("soa.cm.act", b.ICmp(SsaCmpPred::kNe, rows, b.ConstI64(0)),
                    {}, SsaBranchHint::kLikely);
      if (slots[a].inline_sum) {
        rec.StoreInlineSum(f, word(0));
      } else if (slots[a].window_sum) {
        const SsaValueId flags =
            b.Or(b.ConstI32(ExactF64Sum::kFlagSeen),
                 b.Select(b.ICmp(SsaCmpPred::kNe, b.LShr(meta, b.ConstI64(32)),
                                 b.ConstI64(0)),
                          b.ConstI32(ExactF64Sum::kFlagNonNegativeZero),
                          b.ConstI32(0)));
        const SsaValueId w0_val = b.LoadAt(
            w0_per_agg, b.ConstI64(static_cast<int64_t>(a)), SsaType::I64(), 8);
        const SsaValueId dst =
            b.Load(rec.At(f.value_offset), SsaType::Ptr(env.dom_exact), 8);
        EmitExactAddWindowSsa(b, env.ex, dst, w0_val, win_l0, win_l1, win_l2,
                              flags);
        rec.MarkNonEmpty(f, b.ConstBool(true));
      } else {
        const SsaValueId tag = rec.Tag(f);
        const SsaValueId first = rec.Empty(f, tag, prior_count);
        const bool is_sum = kind == Agg::kSumInt64;
        const SsaValueId payload =
            is_sum ? sum128_red
                   : (ext_red != kInvalidSsaValue ? ext_red : word(0));
        const SsaValueId in_sc = (is_sum && IsDec64SumSpec(specs[a]))
                                     ? hoisted_col_scales[a]
                                     : kInvalidSsaValue;
        rec.StoreSumOrExtreme(f, specs[a], payload, kInvalidSsaValue, tag,
                              first, in_sc, /*is_delta128=*/is_sum);
      }
      b.EndIf(act_if);
    }
    b.EndLoop(clp, {});
  }
  b.Return(env.count);
  return std::move(b).Finish();
}

// Computes overflow-safe `num_groups * stride_bytes` (saturating to
// UINT64_MAX) from `GroupAggDesc::flags >> 2` in the caller's outer region.
[[nodiscard]] SsaValueId EmitGroupAggWorkingSetBytesSsa(LambSsaBuilder& b,
                                                        SsaValueId flags_val,
                                                        uint64_t stride_bytes) {
  if (stride_bytes == 0U) return b.ConstI64(0);
  const SsaValueId num_groups = b.LShr(flags_val, b.ConstI64(2));
  const SsaValueId max_groups = b.ConstI64(static_cast<int64_t>(
      std::numeric_limits<uint64_t>::max() / stride_bytes));
  const SsaValueId prod =
      b.Mul(num_groups, b.ConstI64(static_cast<int64_t>(stride_bytes)));
  const SsaValueId ovf = b.ICmp(SsaCmpPred::kUGt, num_groups, max_groups);
  return b.Select(ovf, b.ConstI64(-1), prod);
}

// Longest lazy list whose per-row steps are emitted straight-line.
constexpr size_t kMaxUnrolledLazySums = 8;
// Widest lazy SUM(DOUBLE) list where `EmitInlineExactWinSsa` is inlined; wider
// kernels keep `ga.ul.ae` / rolled `ga.ul.xw` and call `EmitColdExactAddSsa`
// so ISel/RegAlloc compile time stays bounded.
constexpr size_t kMaxInlineExactWinSums = 4U;

SsaValueId EmitRowAtomicLazySumsSsa(GroupAggFnEnv& env,
                                    span<const JitGroupAggSpec> specs,
                                    const AggStateLayout& layout,
                                    span<const size_t> lazy, SsaValueId count,
                                    SsaValueId gid_base, bool is_entry,
                                    bool has_fallback, uint32_t ct_fbmax) {
  LambSsaBuilder& b = env.b;
  const bool unrolled = lazy.size() <= kMaxUnrolledLazySums;

  struct PerSum {
    vector<uint64_t> v;
    unsigned shift{0};
    unsigned width{0};
    bool affine{true};
  };
  SsaValueId meta = kInvalidSsaValue;
  vector<uint64_t> meta_words(lazy.size(), 0);
  bool use_meta = false;
  auto per_sum = [&](unsigned shift, unsigned width, auto&& of) {
    PerSum c{.v = {}, .shift = shift, .width = width};
    for (const size_t a : lazy) c.v.push_back(of(a));
    for (size_t j = 0; j < c.v.size(); ++j) {
      CHECK_MSG((c.v[j] >> width) == 0U, "per-sum constant out of range");
      meta_words[j] |= c.v[j] << c.shift;
      if (j >= 2U && c.v[j] - c.v[j - 1U] != c.v[1] - c.v[0]) c.affine = false;
    }
    use_meta |= !unrolled && !c.affine;
    return c;
  };
  auto at_sum = [&](const PerSum& c, SsaValueId j,
                    size_t const_j) -> SsaValueId {
    if (unrolled) return b.ConstI64(static_cast<int64_t>(c.v[const_j]));
    if (c.affine) {
      return b.Add(b.Mul(j, b.ConstI64(static_cast<int64_t>(c.v[1] - c.v[0]))),
                   b.ConstI64(static_cast<int64_t>(c.v[0])));
    }
    return b.And(
        b.LShr(meta, b.ConstI64(c.shift)),
        b.ConstI64(static_cast<int64_t>((uint64_t{1} << c.width) - 1U)));
  };

  const auto& fields = layout.fields;
  const PerSum value_off =
      per_sum(0, 16, [&](size_t a) { return fields[a].value_offset; });
  unsigned flag_bit = 16;
  const PerSum count_off = per_sum(32, 16, [&](size_t a) {
    return fields[a].has_count ? fields[a].count_offset
                               : fields[a].value_offset;
  });
  const PerSum col = per_sum(48, 16, [](size_t a) { return a; });
  const PerSum non_empty_bit =
      per_sum(24, 8, [&](size_t a) { return fields[a].non_empty_bit; });

  auto test_bit = [&](SsaValueId mask, SsaValueId j) {
    return b.ICmp(SsaCmpPred::kNe, b.And(b.LShr(mask, j), b.ConstI64(1)),
                  b.ConstI64(0));
  };

  struct SumSet {
    uint64_t mask{0};
    bool none{true};
    bool all{true};
    unsigned meta_bit{0};
  };
  auto sums_where = [&](auto&& pred) {
    SumSet set;
    set.meta_bit = flag_bit++;
    for (size_t j = 0; j < lazy.size(); ++j) {
      const bool in = pred(lazy[j]);
      set.mask |= uint64_t{in} << j;
      meta_words[j] |= uint64_t{in} << set.meta_bit;
      set.none &= !in;
      set.all &= in;
    }
    return set;
  };
  auto in_set = [&](const SumSet& set, SsaValueId j) -> SsaValueId {
    if (set.none || set.all) return b.ConstBool(set.all);
    return use_meta ? test_bit(meta, b.ConstI64(set.meta_bit))
                    : test_bit(b.ConstI64(static_cast<int64_t>(set.mask)), j);
  };

  const SumSet nullable =
      sums_where([&](size_t a) { return specs[a].nullable; });
  const SumSet logical_in =
      sums_where([&](size_t a) { return is_entry || specs[a].logical; });
  const SumSet counted =
      sums_where([&](size_t a) { return fields[a].has_count; });
  const bool dense_bits = counted.none && non_empty_bit.affine &&
                          non_empty_bit.v[1] - non_empty_bit.v[0] == 1U;
  const bool carry_hdr = !dense_bits && !counted.all;
  // Emit `ct_meta` whenever `!unrolled` so `ga.ul.xw` can always look up
  // `(value_off, col, logical)` even when every `per_sum` array is affine.
  const uint32_t ct_meta =
      (use_meta || !unrolled)
          ? b.AddConstTable64("ga.lz", meta_words, env.dom_in,
                              /*is_mutable=*/true)
          : UINT32_MAX;

  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId vals_arr =
      unrolled ? b.DescLoad(env.desc, 0, SsaType::Ptr(env.dom_in))
               : kInvalidSsaValue;
  const SsaValueId nulls_arr =
      (unrolled && !nullable.none)
          ? b.DescLoad(env.desc, 8, SsaType::Ptr(env.dom_in))
          : kInvalidSsaValue;
  const bool has_compact_log = !is_entry && !logical_in.none;
  const SsaValueId mapping =
      (logical_in.all && !has_compact_log)
          ? kInvalidSsaValue
          : b.DescLoad(env.desc, 16, SsaType::Ptr(env.dom_in));
  const SsaValueId compact_log =
      has_compact_log ? b.ICmp(SsaCmpPred::kNe,
                               b.And(b.DescLoad(env.desc, 40, SsaType::I64()),
                                     b.ConstI64(1)),
                               zero)
                      : kInvalidSsaValue;
  const SsaValueId offset = b.DescLoad(env.desc, 32, SsaType::I64());
  const SsaValueId row_end = b.Add(offset, count);
  SsaValueId pf_end = kInvalidSsaValue;
  if (is_entry) {
    const SsaValueId can_pf = b.ICmp(
        SsaCmpPred::kNe,
        b.And(b.DescLoad(env.desc, 40, SsaType::I64()), b.ConstI64(2)), zero);
    pf_end =
        b.Select(b.And(can_pf, b.ICmp(SsaCmpPred::kULt, b.ConstI64(8), count)),
                 b.Sub(row_end, b.ConstI64(8)), offset);
  }
  auto record_of = [&](SsaValueId gid) {
    return SsaAggRecord{
        b, layout,
        b.Gep(env.state_buf, gid, static_cast<uint32_t>(layout.record_bytes))};
  };
  auto load_gid = [&](SsaValueId row) {
    return b.ZExt(b.LoadAt(gid_base, row, SsaType::U32(), 4), SsaType::I64());
  };

  // `kUGe` keeps `logical` as the native induction variable instead of letting
  // LSR rewrite it to `0..count` and spill `offset * 8` across all sums.
  auto outer = b.BeginWhile("ga.ul", std::array{offset});
  const SsaValueId logical = outer.carried[0];
  b.BreakIf(b.ICmp(SsaCmpPred::kUGe, logical, row_end), std::array{logical});

  SsaValueId physical = logical;
  if (!logical_in.all && mapping != kInvalidSsaValue) {
    auto mif =
        b.BeginIf("row", b.IsNullPtr(mapping), std::array{SsaType::I64()});
    b.BeginElse(mif, std::array{logical});
    const SsaValueId pr =
        b.ZExt(b.LoadAt(mapping, logical, SsaType::U32(), 4), SsaType::I64());
    physical = b.EndIf(mif, std::array{pr})[0];
  }
  SsaValueId logical_row = logical;
  if (compact_log != kInvalidSsaValue) {
    auto cl_if = b.BeginIf("ga.cl", compact_log, std::array{SsaType::I64()});
    const SsaValueId lr = b.ZExt(
        b.LoadAt(mapping,
                 b.Add(logical, b.ConstI64(static_cast<int64_t>(
                                    JitInt64Kernels::Impl::kSoaTileRows))),
                 SsaType::U32(), 4),
        SsaType::I64());
    b.BeginElse(cl_if, std::array{lr});
    logical_row = b.EndIf(cl_if, std::array{logical})[0];
  }
  auto row_of = [&](SsaValueId j) -> SsaValueId {
    if (logical_in.none) return physical;
    if (logical_in.all) return logical_row;
    return b.Select(in_set(logical_in, j), logical_row, physical);
  };
  const SsaAggRecord rec = record_of(load_gid(logical));
  if (pf_end != kInvalidSsaValue) {
    auto pf_if = b.BeginIf("ga.pf", b.ICmp(SsaCmpPred::kULt, logical, pf_end));
    EmitPrefetchRecordSsa(b,
                          record_of(load_gid(b.Add(logical, b.ConstI64(8)))));
    b.EndIf(pf_if);
  }

  auto load_col_ptr = [&](SsaValueId arr, uint32_t desc_off, SsaValueId j,
                          size_t cj) {
    const SsaValueId base =
        arr != kInvalidSsaValue
            ? arr
            : b.DescLoad(env.desc, desc_off, SsaType::Ptr(env.dom_in));
    return b.LoadAt(base, at_sum(col, j, cj), SsaType::Ptr(env.dom_in), 8);
  };
  auto field_ptr = [&](const PerSum& off, SsaValueId j, size_t cj) {
    return b.Gep(rec.rec, at_sum(off, j, cj), 1);
  };
  auto raw_of = [&](SsaValueId j, size_t cj) {
    return b.LoadAt(load_col_ptr(vals_arr, 0, j, cj), row_of(j), SsaType::I64(),
                    8);
  };
  SsaValueId hdr = rec.Load64(0);
  const uint64_t exact_bit0 = fields[lazy[0]].exact_bit;
  auto is_exact = [&](SsaValueId h, SsaValueId j) {
    return test_bit(h, b.Add(j, b.ConstI64(static_cast<int64_t>(exact_bit0))));
  };
  auto count_of = [&](SsaValueId j, size_t cj) -> SsaValueId {
    return counted.none
               ? kInvalidSsaValue
               : b.Load(field_ptr(count_off, j, cj), SsaType::I64(), 8);
  };
  auto is_empty = [&](SsaValueId h, SsaValueId j, size_t cj,
                      SsaValueId cnt) -> SsaValueId {
    if (counted.all) return b.ICmp(SsaCmpPred::kEq, cnt, zero);
    const SsaValueId unset = b.Not(test_bit(h, at_sum(non_empty_bit, j, cj)));
    if (counted.none) return unset;
    return b.Select(in_set(counted, j), b.ICmp(SsaCmpPred::kEq, cnt, zero),
                    unset);
  };
  auto not_null = [&](SsaValueId j, size_t cj) {
    return b.Not(b.LoadBit(load_col_ptr(nulls_arr, 8, j, cj), row_of(j), 1,
                           /*maybe_absent=*/false, /*rotate=*/false));
  };
  auto valid_of = [&](SsaValueId j, size_t cj) -> SsaValueId {
    if (nullable.none) return b.ConstBool(true);
    if (nullable.all) return not_null(j, cj);
    auto nif =
        b.BeginIf("ga.ul.nn", in_set(nullable, j), std::array{SsaType::Bool()});
    const SsaValueId nn = not_null(j, cj);
    b.BeginElse(nif, std::array{nn});
    return b.EndIf(nif, std::array{b.ConstBool(true)})[0];
  };

  auto for_each_sum = [&](vector<SsaValueId> state, const char* tag,
                          auto&& body) -> vector<SsaValueId> {
    if (unrolled) {
      for (size_t j = 0; j < lazy.size(); ++j) {
        state = body(b.ConstI64(static_cast<int64_t>(j)), j, state, false);
      }
      return state;
    }
    vector<SsaValueId> while_inits = state;
    while_inits.push_back(b.ConstI64(0));
    // Use `BeginWhile` instead of `BeginLoop` so LLVM does not classify the
    // constant-trip branched loop as `kTinyConstTrip` and unroll it 4x.
    auto lp = b.BeginWhile(tag, while_inits, /*trip_hint=*/0,
                           /*disable_vec_unroll=*/true);
    const SsaValueId j = lp.carried.back();
    b.BreakIf(b.ICmp(SsaCmpPred::kUGe, j,
                     b.ConstI64(static_cast<int64_t>(lazy.size()))),
              lp.carried);
    if (ct_meta != UINT32_MAX) {
      meta =
          b.LoadAt(b.ConstTablePtr(ct_meta, env.dom_in), j, SsaType::I64(), 8);
    }
    auto nxt = body(j, 0U, lp.carried, true);
    nxt.push_back(b.Add(j, b.ConstI64(1)));
    auto res = b.EndLoop(lp, nxt);
    res.pop_back();
    return res;
  };

  // Fast path when every lazy sum in the group is already promoted to
  // `ExactF64Sum*` (steady state for real queries): skip per-sum `is_exact`,
  // `is_empty`, and Knuth TwoSum checks and jump straight to the single rolled
  // inline fixed-exponent window loop (`ga.ul.xw`).
  const bool use_all_exact_fast = dense_bits && unrolled;
  auto emit_p1_p2 = [&]() -> SsaValueId {
    // Phase 1: validate every lazy sum for this row.
    SsaValueId valid_mask = zero;
    SsaValueId rejected = b.ConstBool(false);
    if (unrolled) {
      // 1-shot structured early-exit block: breaks straight to `reject` on
      // the first failing sum with zero nested `ok` PHIs across steps.
      auto p1w = b.BeginWhile("ga.ul.p1", std::array{zero, b.ConstBool(false)});
      SsaValueId vm = zero;
      for (size_t cj = 0; cj < lazy.size(); ++cj) {
        const SsaValueId j = b.ConstI64(static_cast<int64_t>(cj));
        auto vif =
            b.BeginIf("ga.ul.v", valid_of(j, cj), std::array{SsaType::I64()});
        const SsaValueId cnt = count_of(j, cj);
        auto xif =
            b.BeginIf("ga.ul.x", is_exact(hdr, j), std::array{SsaType::Bool()});
        b.BeginElse(xif, std::array{b.ConstBool(true)});
        const SsaValueId raw = raw_of(j, cj);
        auto eif = b.BeginIf("ga.ul.e", is_empty(hdr, j, cj, cnt),
                             std::array{SsaType::Bool()});
        const SsaValueId fin = b.IsFinite(raw);
        b.BeginElse(eif, std::array{fin});
        const auto [_s, ts_ok] = EmitInlineSumStepSsa(
            b, b.Load(field_ptr(value_off, j, cj), SsaType::I64(), 8), raw,
            kInvalidSsaValue);
        const SsaValueId inline_ok = b.EndIf(eif, std::array{ts_ok})[0];
        SsaValueId ok = b.EndIf(xif, std::array{inline_ok})[0];
        if (cnt != kInvalidSsaValue) {
          const SsaValueId full =
              b.And(in_set(counted, j),
                    b.ICmp(SsaCmpPred::kSLt, b.Add(cnt, b.ConstI64(1)), zero));
          ok = b.And(ok, b.Not(full));
        }
        b.BreakIf(b.Not(ok), std::array{vm, b.ConstBool(true)});
        b.BeginElse(vif, std::array{b.Or(vm, b.Shl(b.ConstI64(1), j))});
        vm = b.EndIf(vif, std::array{vm})[0];
      }
      b.BreakIf(b.ConstBool(true), std::array{vm, b.ConstBool(false)});
      const auto p1 = b.EndLoop(p1w, std::array{vm, b.ConstBool(false)});
      valid_mask = p1[0];
      rejected = p1[1];
    } else {
      auto p1 = for_each_sum(
          {zero, b.ConstBool(false)}, "ga.ul.p1",
          [&](SsaValueId j, size_t cj, const vector<SsaValueId>& st,
              bool in_loop) -> vector<SsaValueId> {
            (void)in_loop;
            auto vif = b.BeginIf("ga.ul.v", valid_of(j, cj),
                                 std::array{SsaType::I64()});
            const SsaValueId cnt = count_of(j, cj);
            auto xif = b.BeginIf("ga.ul.x", is_exact(hdr, j),
                                 std::array{SsaType::Bool()});
            b.BeginElse(xif, std::array{b.ConstBool(true)});
            const SsaValueId raw = raw_of(j, cj);
            auto eif = b.BeginIf("ga.ul.e", is_empty(hdr, j, cj, cnt),
                                 std::array{SsaType::Bool()});
            const SsaValueId fin = b.IsFinite(raw);
            b.BeginElse(eif, std::array{fin});
            const auto [_s, ts_ok] = EmitInlineSumStepSsa(
                b, b.Load(field_ptr(value_off, j, cj), SsaType::I64(), 8), raw,
                kInvalidSsaValue);
            const SsaValueId inline_ok = b.EndIf(eif, std::array{ts_ok})[0];
            SsaValueId ok = b.EndIf(xif, std::array{inline_ok})[0];
            if (cnt != kInvalidSsaValue) {
              const SsaValueId full = b.And(
                  in_set(counted, j),
                  b.ICmp(SsaCmpPred::kSLt, b.Add(cnt, b.ConstI64(1)), zero));
              ok = b.And(ok, b.Not(full));
            }
            b.BreakIf(b.Not(ok), std::array{st[0], b.ConstBool(true), j});
            b.BeginElse(vif, std::array{b.Or(st[0], b.Shl(b.ConstI64(1), j))});
            return {b.EndIf(vif, std::array{st[0]})[0], b.ConstBool(false)};
          });
      valid_mask = p1[0];
      rejected = p1[1];
    }

    auto rej_if = b.BeginIf("reject", rejected, std::array{SsaType::I64()},
                            SsaBranchHint::kUnlikely);
    if (has_fallback) {
      constexpr uint64_t kMax = JitInt64Kernels::Impl::kMaxFallbackRows;
      const SsaValueId list =
          b.DescLoad(env.desc, 8U * 8U, SsaType::Ptr(env.dom_miss));
      const SsaValueId used_ptr = b.Select(
          b.IsNullPtr(list), b.ConstTablePtr(ct_fbmax, env.dom_miss), list);
      const SsaValueId used = b.Load(used_ptr, SsaType::I64(), 8);
      b.BreakIf(b.Not(b.ICmp(SsaCmpPred::kULt, used,
                             b.ConstI64(static_cast<int64_t>(kMax)))),
                std::array{logical});
      const SsaValueId slot = b.Add(used, b.ConstI64(1));
      const SsaValueId cold_off = b.DescLoad(env.desc, 4U * 8U, SsaType::I64());
      b.StoreAt(list, slot, b.Sub(logical, cold_off), 8);
      b.Store(list, slot, 8);
    } else {
      b.BreakIf(b.ConstBool(true), std::array{logical});
    }
    b.BeginElse(rej_if, std::array{zero});
    auto cm_if =
        b.BeginIf("ga.ul.p2e", b.ICmp(SsaCmpPred::kNe, valid_mask, zero),
                  std::array{SsaType::I64()});
    const auto hdr_out = for_each_sum(
        carry_hdr ? vector<SsaValueId>{hdr} : vector<SsaValueId>{}, "ga.ul.p2",
        [&](SsaValueId j, size_t cj, const vector<SsaValueId>& st,
            bool) -> vector<SsaValueId> {
          const SsaValueId cur = carry_hdr ? st[0] : hdr;
          auto aif = b.BeginIf("ga.ul.a", test_bit(valid_mask, j),
                               std::array{SsaType::I64()});
          const SsaValueId cnt = count_of(j, cj);
          auto stif = b.BeginIf("ga.ul.st", b.Not(is_exact(cur, j)));
          const SsaValueId raw = raw_of(j, cj);
          const SsaValueId p = field_ptr(value_off, j, cj);
          const SsaValueId sum = b.FAdd(b.Load(p, SsaType::F64(), 8),
                                        b.BitCast(raw, SsaType::F64()));
          b.Store(p,
                  b.Select(is_empty(cur, j, cj, cnt), raw,
                           b.BitCast(sum, SsaType::I64())),
                  8);
          b.EndIf(stif);
          auto cif = b.BeginIf("ga.ul.c", in_set(counted, j),
                               std::array{SsaType::I64()});
          if (cnt != kInvalidSsaValue) {
            b.Store(field_ptr(count_off, j, cj), b.Add(cnt, b.ConstI64(1)), 8);
          }
          b.BeginElse(cif, std::array{cur});
          const SsaValueId next_h = b.EndIf(
              cif,
              std::array{b.Or(
                  cur, b.Shl(b.ConstI64(1), at_sum(non_empty_bit, j, cj)))})[0];
          b.BeginElse(aif, std::array{next_h});
          const SsaValueId out_h = b.EndIf(aif, std::array{cur})[0];
          return carry_hdr ? vector<SsaValueId>{out_h} : vector<SsaValueId>{};
        });
    if (carry_hdr) hdr = hdr_out[0];
    if (dense_bits) {
      b.Store(rec.rec,
              b.Or(hdr, b.Shl(valid_mask, b.ConstI64(static_cast<int64_t>(
                                              non_empty_bit.v[0])))),
              8);
    } else if (carry_hdr) {
      b.Store(rec.rec, hdr, 8);
    }
    const SsaValueId em = b.And(
        valid_mask, b.LShr(hdr, b.ConstI64(static_cast<int64_t>(exact_bit0))));
    b.BeginElse(cm_if, std::array{em});
    const SsaValueId cm_em = b.EndIf(cm_if, std::array{zero})[0];
    return b.EndIf(rej_if, std::array{cm_em})[0];
  };

  SsaValueId exact_mask = zero;
  if (use_all_exact_fast) {
    CHECK_MSG(exact_bit0 + lazy.size() <= 64U, "exact_bit mask overflow");
    const uint64_t all_exact_bits = ((uint64_t{1} << lazy.size()) - 1ULL)
                                    << exact_bit0;
    const SsaValueId all_ex_mask =
        b.ConstI64(static_cast<int64_t>(all_exact_bits));
    auto ae_if =
        b.BeginIf("ga.ul.ae",
                  b.ICmp(SsaCmpPred::kEq, b.And(hdr, all_ex_mask), all_ex_mask),
                  std::array{SsaType::I64()}, SsaBranchHint::kLikely);
    SsaValueId ae_vm = zero;
    if (nullable.none) {
      ae_vm =
          b.ConstI64(static_cast<int64_t>((uint64_t{1} << lazy.size()) - 1ULL));
    } else {
      for (size_t cj = 0; cj < lazy.size(); ++cj) {
        const SsaValueId j = b.ConstI64(static_cast<int64_t>(cj));
        const SsaValueId bit =
            b.ConstI64(static_cast<int64_t>(uint64_t{1} << cj));
        ae_vm = b.Or(ae_vm, b.Select(valid_of(j, cj), bit, zero));
      }
    }
    const SsaValueId ne_bits =
        b.Shl(ae_vm, b.ConstI64(static_cast<int64_t>(non_empty_bit.v[0])));
    if (nullable.none) {
      b.Store(rec.rec, b.Or(hdr, ne_bits), 8);
    } else {
      auto ne_if =
          b.BeginIf("ga.ul.aene", b.ICmp(SsaCmpPred::kNe, ae_vm, zero));
      b.Store(rec.rec, b.Or(hdr, ne_bits), 8);
      b.EndIf(ne_if);
    }
    b.BeginElse(ae_if, std::array{ae_vm});
    const SsaValueId slow_em = emit_p1_p2();
    exact_mask = b.EndIf(ae_if, std::array{slow_em})[0];
  } else {
    exact_mask = emit_p1_p2();
  }

  // Single rolled loop over set bits of `exact_mask` (`EmitInlineExactWinSsa`
  // only up to `kMaxInlineExactWinSums`, `EmitColdExactAddSsa` otherwise).
  uint32_t ct_xa = UINT32_MAX;
  if (unrolled) {
    vector<uint64_t> xa_words;
    xa_words.reserve(lazy.size());
    for (const size_t a : lazy) {
      xa_words.push_back(uint64_t{fields[a].value_offset} |
                         (uint64_t{a} << 16U) |
                         (uint64_t{specs[a].logical} << 32U));
    }
    ct_xa = b.AddConstTable64("ga.xa", std::move(xa_words), env.dom_in,
                              /*is_mutable=*/true);
  }
  const SsaValueId xa_vals =
      vals_arr != kInvalidSsaValue
          ? vals_arr
          : b.DescLoad(env.desc, 0, SsaType::Ptr(env.dom_in));
  auto xa_if = b.BeginIf("ga.ul.xa", b.ICmp(SsaCmpPred::kNe, exact_mask, zero));
  const SsaValueId xa_tbl =
      b.ConstTablePtr(unrolled ? ct_xa : ct_meta, env.dom_in);
  auto xw = b.BeginWhile("ga.ul.xw", std::array{exact_mask});
  const SsaValueId rem_m = xw.carried[0];
  b.BreakIf(b.ICmp(SsaCmpPred::kEq, rem_m, zero), std::array{rem_m});
  const SsaValueId xj = b.Cttz(rem_m, /*is_zero_undef=*/true);
  const SsaValueId xmeta = b.LoadAt(xa_tbl, xj, SsaType::I64(), 8);
  const SsaValueId xvoff = b.And(xmeta, b.ConstI64(0xFFFF));
  const SsaValueId xcol =
      unrolled ? b.And(b.LShr(xmeta, b.ConstI64(16)), b.ConstI64(0xFFFF))
               : b.And(b.LShr(xmeta, b.ConstI64(48)), b.ConstI64(0xFFFF));
  SsaValueId xrow = physical;
  if (logical_in.all) {
    xrow = logical_row;
  } else if (!logical_in.none) {
    const SsaValueId xis_log =
        unrolled
            ? b.ICmp(SsaCmpPred::kNe,
                     b.And(b.LShr(xmeta, b.ConstI64(32)), b.ConstI64(1)), zero)
            : b.ICmp(SsaCmpPred::kNe,
                     b.And(b.LShr(xmeta, b.ConstI64(logical_in.meta_bit)),
                           b.ConstI64(1)),
                     zero);
    xrow = b.Select(xis_log, logical_row, physical);
  }
  const SsaValueId xraw =
      b.LoadAt(b.LoadAt(xa_vals, xcol, SsaType::Ptr(env.dom_in), 8), xrow,
               SsaType::I64(), 8);
  if (unrolled && counted.none && lazy.size() <= kMaxInlineExactWinSums) {
    const SsaValueId xdst =
        b.Load(b.Gep(rec.rec, xvoff, 1), SsaType::Ptr(env.dom_exact), 8);
    EmitInlineExactWinSsa(b, env.ex, env.dom_exact, xdst, xraw);
  } else {
    EmitColdExactAddSsa(b, env.ex, env.dom_exact, b.Gep(rec.rec, xvoff, 1),
                        xraw);
  }
  b.EndLoop(xw, std::array{b.And(rem_m, b.Sub(rem_m, b.ConstI64(1)))});
  b.EndIf(xa_if);

  return b.EndLoop(outer, std::array{b.Add(logical, b.ConstI64(1))})[0];
}

std::optional<LambSsaProgram> BuildSingleGroupAggSsa(
    span<const JitGroupAggSpec> specs, const AggStateLayout& layout,
    string_view fn_name, unsigned simd_width, uint16_t prefer_w) {
  constexpr uint32_t kTileRows = 1024;
  const bool has_sum_double = std::ranges::any_of(
      specs, [](const auto& s) { return s.kind == Agg::kSumDouble; });
  GroupAggFnEnv env =
      OpenGroupAggSsa(fn_name, sizeof(JitInt64Kernels::Impl::GroupAggDesc),
                      layout, has_sum_double, /*other_writes=*/false,
                      /*prefetches=*/false, prefer_w, "tinylamb.group_agg",
                      /*is_explicit_simd=*/true);
  LambSsaBuilder& b = env.b;
  b.Program().disable_loop_vec = true;

  SsaAggColumns cols{b, env.desc, env.dom_in, specs};
  cols.Hoist();
  const SsaValueId offset = b.DescLoad(env.desc, 4U * 8U, SsaType::I64());
  const SsaAggRecord rec{b, layout, env.state_buf};

  struct Prior {
    SsaValueId count{kInvalidSsaValue};
    SsaValueId tag{kInvalidSsaValue};
    SsaValueId empty{kInvalidSsaValue};
    SsaValueId is_exact{kInvalidSsaValue};
    SsaValueId value{kInvalidSsaValue};
  };
  vector<Prior> prior(specs.size());
  SsaValueId eligible = b.ConstBool(true);
  SsaValueId any_exact = b.ConstBool(false);
  SsaValueId can_reject = b.ConstBool(false);
  size_t non_count_star = 0;
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const auto& f = layout.fields[a];
    Prior& p = prior[a];
    p.count = b.ConstI64(0);
    if (f.has_count) {
      p.count = rec.Load64(f.count_offset);
      eligible = b.And(eligible,
                       b.And(b.ICmp(SsaCmpPred::kSGe, p.count, b.ConstI64(0)),
                             b.ICmp(SsaCmpPred::kULe, env.count,
                                    b.Sub(b.ConstI64(kI64Max), p.count))));
    }
    if (spec.kind == Agg::kCountStar) continue;
    ++non_count_star;
    if (spec.kind == Agg::kCountExpr) continue;
    p.tag = rec.Tag(f);
    p.empty = rec.Empty(f, p.tag, p.count);
    if (spec.kind == Agg::kSumDouble) {
      p.is_exact =
          spec.lazy_exact_f64 ? rec.IsExact(f, p.tag) : b.ConstBool(true);
      any_exact = b.Or(any_exact, p.is_exact);
      can_reject = b.Or(can_reject, b.Not(p.is_exact));
    } else if (spec.kind == Agg::kSumInt64) {
      p.value = b.Select(p.empty, b.ConstI(SsaType::I128(), 0), rec.Load128(f));
    } else {
      p.value = rec.Load64(f.value_offset);
    }
    if (AggStateLayout::IsDoubleExtreme(spec.kind)) {
      can_reject = b.ConstBool(true);
      eligible = b.And(eligible, b.Not(rec.SawNan(f, p.tag)));
    }
  }
  eligible = b.And(eligible, b.Not(b.And(any_exact, can_reject)));
  const bool window_sum = simd_width >= 2U && specs.size() == 1U &&
                          specs[0].kind == Agg::kSumDouble;
  if (window_sum) {
    eligible = b.And(eligible, prior[0].is_exact);
  }
  EmitBailRetSsa(b, b.Not(eligible), 0, "single.fallback");

  if (non_count_star == 0U) {
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& f = layout.fields[a];
      b.Store(rec.At(f.count_offset), b.Add(prior[a].count, env.count), 8);
    }
    b.Return(env.count);
    return std::move(b).Finish();
  }

  if (window_sum) {
    const auto W = static_cast<uint8_t>(simd_width);
    const auto& f = layout.fields[0];
    const SsaValueId dst =
        b.Load(rec.At(f.value_offset), SsaType::Ptr(env.dom_exact), 8);
    const SsaValueId w0 = b.ConstI64(31);
    auto store_count = [&](SsaValueId rows) {
      if (f.has_count) b.Store(rec.At(f.count_offset), rows, 8);
      rec.MarkNonEmpty(f, b.ICmp(SsaCmpPred::kNe, rows, b.ConstI64(0)));
    };
    const SsaValueId vec_end =
        b.And(env.count, b.ConstI64(~static_cast<int64_t>(W - 1U)));
    auto tlp = b.BeginLoop(
        SsaRegionKind::kLoopTile, "ga.k5b.tile", b.ConstI64(0), vec_end,
        std::array{prior[0].count}, 1,
        static_cast<uint32_t>(ExactF64Sum::kWindowMaxRows), 0, false);
    const SsaValueId rem = b.Sub(vec_end, tlp.iv);
    const SsaValueId tlen = b.Select(
        b.ICmp(SsaCmpPred::kULt, rem,
               b.ConstI64(static_cast<int64_t>(ExactF64Sum::kWindowMaxRows))),
        rem, b.ConstI64(static_cast<int64_t>(ExactF64Sum::kWindowMaxRows)));
    const SsaValueId tend = b.Add(tlp.iv, tlen, SsaCheckMode::kNuw);

    auto clp = b.BeginWhile("ga.k5b.chunk", std::array{tlp.iv, tlp.carried[0]});
    const SsaValueId chunk_iv = clp.carried[0];
    const SsaValueId chunk_cnt = clp.carried[1];
    b.BreakIf(b.ICmp(SsaCmpPred::kUGe, chunk_iv, tend),
              std::array{chunk_iv, chunk_cnt});

    const SsaValueId z64 = b.ConstI64(0, W);
    const SsaValueId z1 = b.ConstBool(false, W);
    const std::array<SsaValueId, 8> v_inits{
        b.ConstI64(0), z64, z64, z64, z1, z1, b.ConstI64(0), tend};
    auto vlp = b.BeginLoop(SsaRegionKind::kLoopVec, "ga.k5b.vec", chunk_iv,
                           tend, v_inits, W);
    const SsaValueId row = b.Add(vlp.iv, offset);
    const SsaValueId valid = cols.HasNulls(0)
                                 ? b.Not(b.LoadBit(cols.Nulls(0), row, W, true))
                                 : b.ConstBool(true, W);
    const SsaValueId rows_in = EmitLaneCountSsa(b, valid, W);
    const SsaValueId raw_vec =
        b.LoadAt(cols.Values(0), row, SsaType::I64(W), 8);
    const auto k =
        b.ExactF64WinStep(raw_vec, valid, w0,
                          {vlp.carried[1], vlp.carried[2], vlp.carried[3],
                           vlp.carried[4], vlp.carried[5], z1},
                          /*two_limb=*/false, /*split_oow=*/true);
    const SsaValueId next_rows = b.Add(vlp.carried[0], rows_in);
    const SsaValueId oow_bits = b.BitMask(k[5], SsaType::I64());
    // Flush out-of-window lanes outside `ga.k5b.vec` so the inner SIMD loop
    // stays completely call-free with zero vector register spills.
    b.BreakIf(b.ICmp(SsaCmpPred::kNe, oow_bits, b.ConstI64(0)),
              std::array{next_rows, k[0], k[1], k[2], k[3], k[4], oow_bits,
                         b.Add(vlp.iv, b.ConstI64(W), SsaCheckMode::kNuw)});
    const auto vr = b.EndLoop(vlp, std::array{next_rows, k[0], k[1], k[2], k[3],
                                              k[4], b.ConstI64(0), tend});
    const SsaValueId l0 = b.ReduceAdd(vr[1]);
    const SsaValueId l1 = b.ReduceAdd(vr[2]);
    const SsaValueId l2 = b.ReduceAdd(vr[3]);
    const SsaValueId seen = b.ReduceOr(vr[4]);
    const SsaValueId nnz = b.ReduceOr(vr[5]);
    const SsaValueId tile_oow = vr[6];
    const SsaValueId next_iv = vr[7];

    auto seen_if = b.BeginIf("ga.k5b.seen", seen);
    const SsaValueId flags =
        b.Or(b.ConstI32(ExactF64Sum::kFlagSeen),
             b.Select(nnz, b.ConstI32(ExactF64Sum::kFlagNonNegativeZero),
                      b.ConstI32(0)));
    EmitExactAddWindowSsa(b, env.ex, dst, w0, l0, l1, l2, flags);
    b.EndIf(seen_if);
    auto oow_if = b.BeginIf("ga.k5b.oow",
                            b.ICmp(SsaCmpPred::kNe, tile_oow, b.ConstI64(0)),
                            {}, SsaBranchHint::kUnlikely);
    const SsaValueId oow_row = b.Add(b.Sub(next_iv, b.ConstI64(W)), offset);
    auto wlp =
        b.BeginWhile("ga.k5b.oow.l", std::array{tile_oow, b.ConstI64(0)});
    const SsaValueId mask = wlp.carried[0];
    const SsaValueId lane = wlp.carried[1];
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, mask, b.ConstI64(0)),
              std::array{mask, lane});
    auto lif = b.BeginIf(
        "ga.k5b.oow.b",
        b.ICmp(SsaCmpPred::kNe, b.And(mask, b.ConstI64(1)), b.ConstI64(0)), {},
        SsaBranchHint::kUnlikely);
    const SsaValueId ok = b.CallCold(
        env.ex.add_cold,
        std::array{
            dst,
            b.LoadAt(cols.Values(0), b.Add(oow_row, lane), SsaType::I64(), 8),
            b.ConstI64(1)});
    EmitBailRetSsa(b, b.ICmp(SsaCmpPred::kEq, ok, b.ConstI64(0)),
                   static_cast<int64_t>(UINT64_MAX), "k5b.oow.oom");
    b.EndIf(lif);
    b.EndLoop(wlp, std::array{b.LShr(mask, b.ConstI64(1)),
                              b.Add(lane, b.ConstI64(1))});
    b.EndIf(oow_if);
    const SsaValueId chunk_out_cnt =
        b.EndLoop(clp, std::array{next_iv, b.Add(chunk_cnt, vr[0])})[1];
    const SsaValueId total = b.EndLoop(tlp, std::array{chunk_out_cnt})[0];
    store_count(total);
    b.Return(vec_end);
    return std::move(b).Finish();
  }

  // W-lane SIMD single-group reduction for COUNT/SUM(INT64)/MIN/MAX.
  bool any_single_work = false;
  for (size_t a = 0; a < specs.size(); ++a) {
    any_single_work |= cols.HasNulls(a) || ReadsAggValue(specs[a].kind);
  }
  const bool simd_basic =
      simd_width >= 2U && non_count_star >= 1U && any_single_work &&
      std::ranges::all_of(specs, [](const JitGroupAggSpec& s) {
        return s.kind == Agg::kCountStar || s.kind == Agg::kCountExpr ||
               (s.kind == Agg::kSumInt64 && !IsDec64SumSpec(s)) ||
               s.kind == Agg::kMinInt64 || s.kind == Agg::kMaxInt64 ||
               AggStateLayout::IsDoubleExtreme(s.kind);
      });
  if (simd_basic) {
    const auto W = static_cast<uint8_t>(simd_width);
    const bool any_fp_ext = std::ranges::any_of(specs, [](const auto& s) {
      return AggStateLayout::IsDoubleExtreme(s.kind);
    });
    struct SimdRes {
      SsaValueId reject{kInvalidSsaValue};
      vector<SsaValueId> count;
      vector<SsaValueId> val;
      vector<SsaValueId> seen;
    };
    auto run_pass = [&](uint8_t width, SsaValueId begin, SsaValueId end,
                        const char* tag) -> SimdRes {
      const bool vec = width > 1U;
      auto ci = [&](int64_t v) { return b.ConstI64(v, width); };
      vector<SsaValueId> inits;
      const size_t rej_idx = any_fp_ext ? inits.size() : SIZE_MAX;
      if (any_fp_ext) inits.push_back(b.ConstBool(false, width));
      vector<size_t> cnt_idx(specs.size(), SIZE_MAX);
      vector<size_t> val_idx(specs.size(), SIZE_MAX);
      for (size_t a = 0; a < specs.size(); ++a) {
        const Agg kind = specs[a].kind;
        if (cols.HasNulls(a)) {
          cnt_idx[a] = inits.size();
          inits.push_back(b.ConstI64(0));
        }
        if (kind == Agg::kSumInt64) {
          val_idx[a] = inits.size();
          inits.push_back(ci(0));
          inits.push_back(ci(0));
        } else if (kind == Agg::kMinInt64 || kind == Agg::kMaxInt64) {
          val_idx[a] = inits.size();
          inits.push_back(ci(kind == Agg::kMinInt64 ? kI64Max : kI64Min));
        } else if (AggStateLayout::IsDoubleExtreme(kind)) {
          val_idx[a] = inits.size();
          const double inf = std::numeric_limits<double>::infinity();
          inits.push_back(
              b.ConstF64(kind == Agg::kMinDouble ? inf : -inf, width));
        }
      }
      auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, tag, begin, end, inits,
                            width, 0, 0, true, /*disable_vec_unroll=*/!vec);
      vector<SsaValueId> s = lp.carried;
      const SsaValueId row = b.Add(lp.iv, offset);
      for (size_t a = 0; a < specs.size(); ++a) {
        const Agg kind = specs[a].kind;
        if (kind == Agg::kCountStar) continue;
        SsaValueId valid = kInvalidSsaValue;
        if (cols.HasNulls(a)) {
          valid = b.Not(b.LoadBit(cols.Nulls(a), row, width, true));
          s[cnt_idx[a]] =
              b.Add(s[cnt_idx[a]], EmitLaneCountSsa(b, valid, width),
                    SsaCheckMode::kNuw);
        }
        if (!ReadsAggValue(kind)) continue;
        const SsaValueId raw =
            b.LoadAt(cols.Values(a), row, SsaType::I64(width), 8);
        const size_t vi = val_idx[a];
        if (kind == Agg::kSumInt64) {
          const SsaValueId x =
              valid != kInvalidSsaValue ? b.Select(valid, raw, ci(0)) : raw;
          const SsaValueId lo = s[vi];
          const SsaValueId sum = b.Add(lo, x);
          const SsaValueId carry =
              b.ZExt(b.ICmp(SsaCmpPred::kULt, sum, lo), SsaType::I64(width));
          const SsaValueId sign = b.Sub(ci(0), b.LShr(x, ci(63)));
          s[vi] = sum;
          s[vi + 1U] = b.Add(b.Add(s[vi + 1U], sign), carry);
        } else if (kind == Agg::kMinInt64 || kind == Agg::kMaxInt64) {
          const SsaValueId better = b.ICmp(
              kind == Agg::kMinInt64 ? SsaCmpPred::kSLt : SsaCmpPred::kSGt, raw,
              s[vi]);
          const SsaValueId take =
              valid != kInvalidSsaValue ? b.And(valid, better) : better;
          s[vi] = b.Select(take, raw, s[vi]);
        } else {
          const SsaValueId f = b.BitCast(raw, SsaType::F64(width));
          const SsaValueId bad =
              b.Or(b.IsNaN(f),
                   b.ICmp(SsaCmpPred::kEq, raw,
                          ci(static_cast<int64_t>(0x8000000000000000ULL))));
          s[rej_idx] = b.Or(
              s[rej_idx], valid != kInvalidSsaValue ? b.And(valid, bad) : bad);
          const SsaValueId better = b.FCmp(
              kind == Agg::kMinDouble ? SsaCmpPred::kOLt : SsaCmpPred::kOGt, f,
              s[vi]);
          const SsaValueId take =
              valid != kInvalidSsaValue ? b.And(valid, better) : better;
          s[vi] = b.Select(take, f, s[vi]);
        }
      }
      const auto out = b.EndLoop(lp, s);
      const SsaValueId span_len = b.Sub(end, begin);
      SimdRes r;
      r.reject = any_fp_ext ? (vec ? b.ReduceOr(out[rej_idx]) : out[rej_idx])
                            : b.ConstBool(false);
      r.count.resize(specs.size());
      r.val.resize(specs.size(), kInvalidSsaValue);
      r.seen.resize(specs.size(), kInvalidSsaValue);
      for (size_t a = 0; a < specs.size(); ++a) {
        const Agg kind = specs[a].kind;
        r.count[a] = cols.HasNulls(a) ? out[cnt_idx[a]] : span_len;
        r.seen[a] = b.ICmp(SsaCmpPred::kNe, r.count[a], b.ConstI64(0));
        if (!ReadsAggValue(kind)) continue;
        const size_t vi = val_idx[a];
        if (kind == Agg::kSumInt64) {
          r.val[a] = EmitHorizontalSum128Ssa(b, out[vi], out[vi + 1U], width);
        } else {
          const SsaValueId best =
              EmitHorizontalExtremeSsa(b, kind, out[vi], width);
          r.val[a] = AggStateLayout::IsDoubleExtreme(kind)
                         ? b.BitCast(best, SsaType::I64())
                         : best;
        }
      }
      return r;
    };

    const SsaValueId vec_end =
        b.And(env.count, b.ConstI64(~static_cast<int64_t>(W - 1U)));
    const SimdRes vr = run_pass(W, b.ConstI64(0), vec_end, "single.v");
    const SimdRes tr = run_pass(1U, vec_end, env.count, "single.t");
    if (any_fp_ext) {
      EmitBailRetSsa(b, b.Or(vr.reject, tr.reject), 0, "single.fp.rej");
    }
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      const SsaValueId delta = b.Add(vr.count[a], tr.count[a]);
      const SsaValueId rows =
          f.has_count
              ? b.Add(prior[a].count, delta, SsaCheckMode::kNsw)
              : b.Or(prior[a].count,
                     b.ZExt(b.ICmp(SsaCmpPred::kNe, delta, b.ConstI64(0)),
                            SsaType::I64()));
      if (f.has_count) b.Store(rec.At(f.count_offset), rows, 8);
      if (!ReadsAggValue(spec.kind)) continue;
      auto sif = b.BeginIf("single.commit",
                           b.ICmp(SsaCmpPred::kNe, delta, b.ConstI64(0)));
      if (spec.kind == Agg::kSumInt64) {
        rec.Store128(f, b.Add(prior[a].value, b.Add(vr.val[a], tr.val[a])));
      } else {
        const SsaValueId both = b.Select(
            b.And(tr.seen[a], b.Or(b.Not(vr.seen[a]),
                                   EmitExtremeBetterSsa(b, spec.kind, tr.val[a],
                                                        vr.val[a]))),
            tr.val[a], vr.val[a]);
        const SsaValueId merged = b.Select(
            b.Or(prior[a].empty,
                 EmitExtremeBetterSsa(b, spec.kind, both, prior[a].value)),
            both, prior[a].value);
        b.Store(rec.At(f.value_offset), merged, 8);
      }
      rec.MarkSeen(f, spec.meta_kind_byte, prior[a].tag, prior[a].empty,
                   b.ConstBool(true));
      b.EndIf(sif);
    }
    b.Return(env.count);
    return std::move(b).Finish();
  }

  // General single-group tiled loop (K5a i64->i128 replay, K=2 interleave,
  // lazy/exact SUM(DOUBLE)).
  struct Running {
    size_t count{0};
    size_t value{0};
    size_t empty{0};
  };
  vector<Running> run(specs.size());
  vector<SsaValueId> run_init;
  auto carry = [](vector<SsaValueId>& to, SsaValueId v) {
    to.push_back(v);
    return to.size() - 1U;
  };
  // Slot 0 of the tile loop's carried state tracks `committed_rows`.
  carry(run_init, b.ConstI64(0));
  vector<SsaValueId> exact_ptr(specs.size(), kInvalidSsaValue);
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const Prior& p = prior[a];
    run[a].count = carry(run_init, p.count);
    if (!ReadsAggValue(spec.kind)) continue;
    if (spec.kind != Agg::kSumDouble) {
      run[a].value = carry(run_init, p.value);
      continue;
    }
    const SsaValueId value_ptr = rec.At(layout.fields[a].value_offset);
    if (!spec.lazy_exact_f64) {
      exact_ptr[a] = b.Load(value_ptr, SsaType::Ptr(env.dom_exact), 8);
      continue;
    }
    auto ep_if = b.BeginIf("exact.ptr", p.is_exact,
                           std::array{SsaType::Ptr(env.dom_exact)});
    const SsaValueId loaded_ep =
        b.Load(value_ptr, SsaType::Ptr(env.dom_exact), 8);
    b.BeginElse(ep_if, std::array{loaded_ep});
    exact_ptr[a] = b.EndIf(ep_if, std::array{b.ConstNullPtr(env.dom_exact)})[0];
    auto inl_if =
        b.BeginIf("inline.lo", p.is_exact, std::array{SsaType::I64()});
    b.BeginElse(inl_if, std::array{b.ConstI64(0)});
    const SsaValueId loaded_v = b.Load(value_ptr, SsaType::I64(), 8);
    run[a].value = carry(run_init, b.EndIf(inl_if, std::array{loaded_v})[0]);
    run[a].empty = carry(run_init, p.empty);
  }

  auto valid_at = [&](size_t a, SsaValueId row) -> SsaValueId {
    return cols.HasNulls(a) ? b.Not(b.LoadBit(cols.Nulls(a), row, 1))
                            : b.ConstBool(true);
  };
  const bool interleave =
      non_count_star <= 1U &&
      std::ranges::none_of(specs, [](const JitGroupAggSpec& s) {
        return s.kind == Agg::kSumDouble ||
               AggStateLayout::IsDoubleExtreme(s.kind);
      });
  const size_t num_acc = interleave ? 2U : 1U;
  struct Tile {
    array<size_t, 2> count{};
    array<size_t, 2> value{};
    array<size_t, 2> seen{};
    size_t overflow{0};
    size_t empty{0};
  };
  constexpr size_t kReject = 0;

  auto tlp = b.BeginLoop(SsaRegionKind::kLoopTile, "single.tile", b.ConstI64(0),
                         env.count, run_init, 1, kTileRows, 0, false);
  const SsaValueId tile_start = tlp.iv;
  const SsaValueId rem = b.Sub(env.count, tile_start);
  const SsaValueId tile_len =
      b.Select(b.ICmp(SsaCmpPred::kULt, rem, b.ConstI64(kTileRows)), rem,
               b.ConstI64(kTileRows));
  const SsaValueId tile_end = b.Add(tile_start, tile_len, SsaCheckMode::kNuw);
  const vector<SsaValueId>& st = tlp.carried;

  vector<Tile> tile(specs.size());
  vector<SsaValueId> init;
  carry(init, b.ConstBool(false));
  for (size_t a = 0; a < specs.size(); ++a) {
    const Agg kind = specs[a].kind;
    Tile& t = tile[a];
    if (kind == Agg::kCountStar) continue;
    for (size_t k = 0; k < num_acc; ++k) {
      t.count[k] = carry(init, b.ConstI64(0));
      if (kind == Agg::kSumInt64) t.value[k] = carry(init, b.ConstI64(0));
      if (!IsAggExtreme(kind)) continue;
      t.seen[k] =
          carry(init, k == 0 ? b.Or(b.Not(prior[a].empty),
                                    b.ICmp(SsaCmpPred::kNe, st[run[a].count],
                                           b.ConstI64(0)))
                             : b.ConstBool(false));
      t.value[k] = carry(init, k == 0 ? st[run[a].value] : b.ConstI64(0));
    }
    if (kind == Agg::kSumInt64) t.overflow = carry(init, b.ConstBool(false));
    if (kind == Agg::kSumDouble && specs[a].lazy_exact_f64) {
      t.value[0] = carry(init, st[run[a].value]);
      t.empty = carry(init, st[run[a].empty]);
    }
  }

  auto step = [&](SsaValueId idx, size_t k, vector<SsaValueId>& s) {
    const SsaValueId row = b.Add(idx, offset);
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      if (spec.kind == Agg::kCountStar) continue;
      const Tile& t = tile[a];
      const SsaValueId valid = valid_at(a, row);
      s[t.count[k]] = b.Add(s[t.count[k]], b.ZExt(valid, SsaType::I64()),
                            SsaCheckMode::kNuw);
      if (spec.kind == Agg::kCountExpr) continue;
      const SsaValueId raw = b.LoadAt(cols.Values(a), row, SsaType::I64(), 8);
      SsaValueId& value = s[t.value[k]];
      if (spec.kind == Agg::kSumInt64) {
        const SsaValueId sum = b.Add(value, b.Select(valid, raw, b.ConstI64(0)),
                                     SsaCheckMode::kCheckedOvf);
        const SsaValueId ovf = b.RegionResult(sum, 1, SsaType::Bool());
        value = sum;
        s[t.overflow] = b.Or(s[t.overflow], ovf);
      } else if (IsAggExtreme(spec.kind)) {
        if (AggStateLayout::IsDoubleExtreme(spec.kind)) {
          const SsaValueId nan = b.IsNaN(b.BitCast(raw, SsaType::F64()));
          s[kReject] = b.Or(s[kReject], SsaLAnd(b, valid, nan));
        }
        SsaValueId& seen = s[t.seen[k]];
        value = b.Select(
            SsaLAnd(b, valid,
                    SsaLOr(b, b.Not(seen),
                           EmitExtremeBetterSsa(b, spec.kind, raw, value))),
            raw, value);
        seen = b.Or(seen, valid);
      } else if (!spec.lazy_exact_f64) {
        EmitHotExactAddSsa(b, env.ex, exact_ptr[a], raw, valid);
      } else {
        SsaValueId& empty = s[t.empty];
        const std::array<SsaType, 3> kLzTys{SsaType::Bool(), SsaType::I64(),
                                            SsaType::Bool()};
        auto lif = b.BeginIf("slazy", prior[a].is_exact, kLzTys);
        EmitHotExactAddSsa(b, env.ex, exact_ptr[a], raw, valid);
        b.BeginElse(lif, std::array{s[kReject], value, empty});
        const auto [cand, exact] = EmitInlineSumStepSsa(b, value, raw, empty);
        const SsaValueId rej =
            b.Or(s[kReject], SsaLAnd(b, valid, b.Not(exact)));
        const SsaValueId nxt_v = b.Select(valid, cand, value);
        const SsaValueId nxt_e = b.And(empty, b.Not(valid));
        const auto m = b.EndIf(lif, std::array{rej, nxt_v, nxt_e});
        s[kReject] = m[0];
        value = m[1];
        empty = m[2];
      }
    }
  };

  vector<SsaValueId> cur;
  if (!interleave) {
    auto ilp = b.BeginLoop(SsaRegionKind::kLoopVec, "single.k1", tile_start,
                           tile_end, init, 1);
    vector<SsaValueId> s = ilp.carried;
    step(ilp.iv, 0, s);
    cur = b.EndLoop(ilp, s);
  } else {
    const SsaValueId pair_end =
        b.Add(tile_start, b.And(tile_len, b.ConstI64(~int64_t{1})));
    auto ilp = b.BeginLoop(SsaRegionKind::kLoopVec, "single.k2", tile_start,
                           pair_end, init, 2);
    vector<SsaValueId> s = ilp.carried;
    step(ilp.iv, 0, s);
    step(b.Add(ilp.iv, b.ConstI64(1), SsaCheckMode::kNuw), 1, s);
    cur = b.EndLoop(ilp, s);
    vector<SsaType> cur_tys;
    cur_tys.reserve(cur.size());
    for (const SsaValueId v : cur) cur_tys.push_back(b.Program().insts[v].type);
    auto oif = b.BeginIf("single.odd",
                         b.ICmp(SsaCmpPred::kULt, pair_end, tile_end), cur_tys);
    vector<SsaValueId> s_odd = cur;
    step(pair_end, 0, s_odd);
    b.BeginElse(oif, s_odd);
    cur = b.EndIf(oif, cur);
  }

  // On rejection, exit `single.tile` leaving prior committed state &
  // tile_start.
  vector<SsaValueId> bail_yields = st;
  bail_yields[0] = tile_start;
  b.BreakIf(cur[kReject], bail_yields);

  vector<SsaValueId> next = st;
  next[0] = tile_end;
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const Tile& t = tile[a];
    SsaValueId& rows = next[run[a].count];
    SsaValueId delta = tile_len;
    if (spec.kind != Agg::kCountStar) {
      delta = cur[t.count[0]];
      if (interleave) delta = b.Add(delta, cur[t.count[1]]);
    }
    rows =
        layout.fields[a].has_count
            ? b.Add(rows, delta, SsaCheckMode::kNsw)
            : b.Or(rows, b.ZExt(b.ICmp(SsaCmpPred::kNe, delta, b.ConstI64(0)),
                                SsaType::I64()));
    if (!ReadsAggValue(spec.kind) ||
        (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64)) {
      continue;
    }
    SsaValueId& value = next[run[a].value];
    if (spec.kind == Agg::kSumInt64) {
      SsaValueId sum = b.SExt(cur[t.value[0]], SsaType::I128());
      if (interleave) {
        sum = b.Add(sum, b.SExt(cur[t.value[1]], SsaType::I128()));
      }
      const SsaValueId before = value;
      auto ovf_if =
          b.BeginIf("k5a.ovf", cur[t.overflow], std::array{SsaType::I128()},
                    SsaBranchHint::kUnlikely);
      auto rlp = b.BeginLoop(SsaRegionKind::kLoopVec, "k5a.replay", tile_start,
                             tile_end, std::array{before}, 1);
      const SsaValueId rrow = b.Add(rlp.iv, offset);
      const SsaValueId raw = b.LoadAt(cols.Values(a), rrow, SsaType::I64(), 8);
      const SsaValueId rsum =
          b.Add(rlp.carried[0],
                b.Select(valid_at(a, rrow), b.SExt(raw, SsaType::I128()),
                         b.ConstI(SsaType::I128(), 0)));
      const SsaValueId replayed = b.EndLoop(rlp, std::array{rsum})[0];
      b.BeginElse(ovf_if, std::array{replayed});
      value = b.EndIf(ovf_if, std::array{b.Add(before, sum)})[0];
    } else if (IsAggExtreme(spec.kind) && interleave) {
      const SsaValueId v0 = cur[t.value[0]];
      const SsaValueId v1 = cur[t.value[1]];
      value =
          b.Select(SsaLAnd(b, cur[t.seen[1]],
                           SsaLOr(b, b.Not(cur[t.seen[0]]),
                                  EmitExtremeBetterSsa(b, spec.kind, v1, v0))),
                   v1, v0);
    } else {
      value = cur[t.value[0]];
      if (spec.kind == Agg::kSumDouble) next[run[a].empty] = cur[t.empty];
    }
  }
  const auto committed = b.EndLoop(tlp, next);

  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const auto& f = layout.fields[a];
    const SsaValueId rows = committed[run[a].count];
    if (f.has_count) b.Store(rec.At(f.count_offset), rows, 8);
    if (!ReadsAggValue(spec.kind)) continue;
    const SsaValueId changed = b.ICmp(SsaCmpPred::kNe, rows, prior[a].count);
    if (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64) {
      rec.MarkNonEmpty(f, changed);
      continue;
    }
    auto sif =
        b.BeginIf("single.store", spec.kind == Agg::kSumDouble
                                      ? b.And(changed, b.Not(prior[a].is_exact))
                                      : changed);
    const SsaValueId value = committed[run[a].value];
    if (spec.kind == Agg::kSumDouble) {
      rec.StoreInlineSum(f, value);
    } else {
      if (spec.kind == Agg::kSumInt64) {
        rec.Store128(f, value);
      } else {
        b.Store(rec.At(f.value_offset), value, 8);
      }
      rec.MarkSeen(f, spec.meta_kind_byte, prior[a].tag, prior[a].empty,
                   b.ConstBool(true));
    }
    b.EndIf(sif);
  }
  b.Return(committed[0]);
  return std::move(b).Finish();
}

std::optional<LambSsaProgram> BuildGroupedAggStageSsa(
    span<const JitGroupAggSpec> specs, string_view fn_name, unsigned simd_width,
    GroupAggMode mode, uint32_t soa_inline_mask, uint16_t prefer_w) {
  const AggStateLayout layout = AggStateLayout::Build(specs);
  if (layout.record_bytes == 0 || layout.fields.size() != specs.size()) {
    return std::nullopt;
  }
  if (mode == GroupAggMode::kSoa || mode == GroupAggMode::kSoaInl ||
      mode == GroupAggMode::kDenseSoa || mode == GroupAggMode::kDenseSoaInl ||
      mode == GroupAggMode::kSoaSparse || mode == GroupAggMode::kSoaInlSparse ||
      mode == GroupAggMode::kDenseSoaSparse ||
      mode == GroupAggMode::kDenseSoaInlSparse) {
    const bool is_inl = mode == GroupAggMode::kSoaInl ||
                        mode == GroupAggMode::kDenseSoaInl ||
                        mode == GroupAggMode::kSoaInlSparse ||
                        mode == GroupAggMode::kDenseSoaInlSparse;
    const uint32_t eff_mask = is_inl ? soa_inline_mask : 0U;
    const bool is_dense = mode == GroupAggMode::kDenseSoa ||
                          mode == GroupAggMode::kDenseSoaInl ||
                          mode == GroupAggMode::kDenseSoaSparse ||
                          mode == GroupAggMode::kDenseSoaInlSparse;
    const bool sparse_touched = mode == GroupAggMode::kSoaSparse ||
                                mode == GroupAggMode::kSoaInlSparse ||
                                mode == GroupAggMode::kDenseSoaSparse ||
                                mode == GroupAggMode::kDenseSoaInlSparse;
    return BuildGroupedAggSoaSsa(specs, layout, fn_name, simd_width, eff_mask,
                                 is_dense, sparse_touched, prefer_w);
  }
  if (mode == GroupAggMode::kSingle) {
    return BuildSingleGroupAggSsa(specs, layout, fn_name, simd_width, prefer_w);
  }

  const bool is_entry = mode == GroupAggMode::kEntry;
  const bool weighted = mode == GroupAggMode::kWeighted;
  const bool is_dense_mode = mode == GroupAggMode::kDenseKey;
  const bool defer_exact = specs.size() > 4U;
  const bool has_sum_double = std::ranges::any_of(
      specs, [](const auto& s) { return s.kind == Agg::kSumDouble; });
  const bool any_dec64 = std::ranges::any_of(specs, IsDec64SumSpec);
  vector<size_t> lazy_indices;
  vector<size_t> non_lazy_indices;
  for (size_t a = 0; a < specs.size(); ++a) {
    if (specs[a].kind == Agg::kSumDouble && specs[a].lazy_exact_f64) {
      lazy_indices.push_back(a);
    } else {
      non_lazy_indices.push_back(a);
    }
  }
  const bool any_lazy_sum = !lazy_indices.empty();
  const bool any_fp_extreme = std::ranges::any_of(specs, [](const auto& s) {
    return AggStateLayout::IsDoubleExtreme(s.kind);
  });
  size_t col_ptrs = 0;
  for (size_t a = 0; a < specs.size(); ++a) {
    col_ptrs += size_t{specs[a].nullable && specs[a].kind != Agg::kCountStar} +
                size_t{ReadsAggValue(specs[a].kind)};
  }
  using Impl = JitInt64Kernels::Impl;
  const bool hoist_all = col_ptrs < (is_dense_mode ? 3U : 4U) &&
                         !(!is_entry && !weighted && !is_dense_mode &&
                           specs.size() >= 4U && col_ptrs >= 3U);
  const bool tile_split_lazy = !hoist_all && !weighted && !is_dense_mode &&
                               !any_dec64 && defer_exact && any_lazy_sum &&
                               lazy_indices.size() <= Impl::kMaxTileLazySums;
  const bool has_fallback =
      defer_exact && !is_dense_mode && !weighted && !any_fp_extreme;
  const bool row_atomic_lazy =
      !weighted && !is_dense_mode && !any_dec64 &&
      lazy_indices.size() > Impl::kMaxTileLazySums &&
      layout.non_empty_offset == 0U && layout.exact_offset == 0U &&
      layout.non_empty_words == 1U && layout.exact_words == 0U &&
      std::ranges::none_of(lazy_indices,
                           [&](size_t a) { return layout.fields[a].has_tag; });
  const bool tile_split = !hoist_all && !weighted && !is_dense_mode &&
                          !any_dec64 &&
                          (!is_entry || !any_fp_extreme || specs.size() > 4U) &&
                          (!any_lazy_sum || tile_split_lazy || row_atomic_lazy);

  const bool has_l26_ws = tile_split && is_entry;
  GroupAggFnEnv env = OpenGroupAggSsa(
      fn_name,
      is_dense_mode ? sizeof(Impl::GroupAggDenseHotDesc)
                    : sizeof(Impl::GroupAggDesc),
      layout, has_sum_double,
      /*other_writes=*/is_dense_mode || defer_exact || has_l26_ws,
      /*prefetches=*/is_entry, prefer_w, "tinylamb.group_agg",
      /*is_explicit_simd=*/true, /*need_scr=*/has_l26_ws || is_dense_mode,
      /*need_undo=*/tile_split_lazy,
      /*need_miss=*/has_fallback,
      /*cold_ctx_bytes=*/
      is_dense_mode ? sizeof(Impl::GroupAggDenseColdCtx) : 0U,
      /*tile_gids_bytes=*/
      is_dense_mode ? Impl::kDenseTileRows * 2U * sizeof(uint32_t) : 0U);
  LambSsaBuilder& b = env.b;
  uint32_t dense_miss_helper_idx = UINT32_MAX;
  if (is_dense_mode) {
    LambSsaBuilder mb("dk.miss.slow", SsaType::Bool(),
                      "tinylamb.group_agg_dense.miss");
    mb.Program().is_internal = true;
    mb.Program().cold = true;
    mb.Program().preserve_most = true;
    mb.Program().fn_mem_mode = 2U;
    mb.Program().no_sync_no_free = true;
    const uint8_t m_cold_a = mb.AddAliasDomain("cold", /*readonly=*/true);
    const uint8_t m_miss_a = mb.AddAliasDomain("miss", /*readonly=*/false);
    const SsaValueId m_cold = mb.AddParam(SsaParam{
        .name = "cold_ctx",
        .type = SsaType::Ptr(m_cold_a),
        .align = alignof(Impl::GroupAggDenseColdCtx),
        .deref_bytes = sizeof(Impl::GroupAggDenseColdCtx),
        .nonnull = true,
        .noalias = true,
        .readonly = true,
        .nocapture = true,
    });
    const SsaValueId m_ri = mb.AddParam(SsaParam{
        .name = "ri",
        .type = SsaType::I64(),
        .no_undef = true,
    });
    const SsaValueId mcap = mb.DescLoad(
        m_cold, offsetof(Impl::GroupAggDenseColdCtx, miss_cap), SsaType::I64());
    auto mc0 =
        mb.BeginIf("dkm.cap0", mb.ICmp(SsaCmpPred::kEq, mcap, mb.ConstI64(0)),
                   {}, SsaBranchHint::kUnlikely);
    mb.Return(mb.ConstBool(false));
    mb.EndIf(mc0);
    const SsaValueId mcnt =
        mb.DescLoad(m_cold, offsetof(Impl::GroupAggDenseColdCtx, miss_count),
                    SsaType::Ptr(m_miss_a));
    const SsaValueId mrows =
        mb.DescLoad(m_cold, offsetof(Impl::GroupAggDenseColdCtx, miss_rows),
                    SsaType::Ptr(m_miss_a));
    const SsaValueId mc = mb.Load(mcnt, SsaType::U32(), 4);
    const SsaValueId mc64 = mb.ZExt(mc, SsaType::I64());
    auto mst = mb.BeginIf(
        "dkm.full",
        mb.Or(mb.ICmp(SsaCmpPred::kUGe, mc64, mcap),
              mb.ICmp(SsaCmpPred::kUGt, m_ri, mb.ConstI64(UINT16_MAX))),
        {}, SsaBranchHint::kUnlikely);
    mb.Return(mb.ConstBool(false));
    mb.EndIf(mst);
    mb.StoreAt(mrows, mc64, mb.Trunc(m_ri, SsaType::U16()), 2);
    mb.Store(mcnt, mb.Add(mc, mb.ConstI(SsaType::U32(), 1)), 4);
    mb.Return(mb.ConstBool(true));
    dense_miss_helper_idx = b.AddHelper(std::move(mb).Finish());
  }
  const uint32_t ct_fbmax =
      has_fallback ? b.AddConstTable64("ga.fbmax", {Impl::kMaxFallbackRows},
                                       env.dom_miss)
                   : UINT32_MAX;
  const uint32_t ct_fb0 =
      (row_atomic_lazy && has_fallback)
          ? b.AddConstTable64("ga.fb0", {0ULL}, env.dom_miss)
          : UINT32_MAX;

  const SsaValueId gids = env.arg_gids;
  const SsaValueId count = env.count;
  const SsaValueId desc = env.desc;
  const SsaValueId state_buf = env.state_buf;
  const SsaValueId weights =
      weighted ? b.DescLoad(desc, 3U * 8U, SsaType::Ptr(env.dom_in))
               : kInvalidSsaValue;
  SsaValueId mapping =
      is_entry ? kInvalidSsaValue
               : b.DescLoad(desc, 2U * 8U, SsaType::Ptr(env.dom_in));
  const SsaValueId col_scales_ptr =
      (any_dec64 && !is_dense_mode)
          ? b.DescLoad(desc, 6U * 8U, SsaType::Ptr(env.dom_in))
          : kInvalidSsaValue;

  SsaAggColumns cols{b, desc, env.dom_in, specs};
  if (!tile_split && !is_dense_mode) {
    if (hoist_all) {
      cols.Hoist();
    }
  }

  array<SsaValueId, 4> dense_word{kInvalidSsaValue, kInvalidSsaValue,
                                  kInvalidSsaValue, kInvalidSsaValue};
  auto dense_key_word = [&](size_t i) {
    if (dense_word[i] != kInvalidSsaValue) return dense_word[i];
    static constexpr array<uint32_t, 4> kOffs{
        offsetof(Impl::GroupAggDenseHotDesc, dense_keys),
        offsetof(Impl::GroupAggDenseHotDesc, dense_key_nulls),
        offsetof(Impl::GroupAggDenseHotDesc, dense_base),
        offsetof(Impl::GroupAggDenseHotDesc, dense_span),
    };
    return b.DescLoad(desc, kOffs[i],
                      i < 2U ? SsaType::Ptr(env.dom_in) : SsaType::I64());
  };

  const SsaValueId offset = is_dense_mode
                                ? kInvalidSsaValue
                                : b.DescLoad(desc, 4U * 8U, SsaType::I64());
  const SsaValueId flags =
      ((is_entry && (!row_atomic_lazy || tile_split)) || weighted)
          ? b.DescLoad(desc, 5U * 8U, SsaType::I64())
          : kInvalidSsaValue;
  const SsaValueId ws_bytes =
      (has_l26_ws && flags != kInvalidSsaValue)
          ? EmitGroupAggWorkingSetBytesSsa(
                b, flags, static_cast<uint64_t>(layout.record_bytes))
          : kInvalidSsaValue;
  const SsaValueId amac_scratch =
      ws_bytes != kInvalidSsaValue
          ? b.DescLoad(desc, 9U * 8U, SsaType::Ptr(env.dom_scr))
          : kInvalidSsaValue;
  const SsaValueId packed_runs =
      weighted
          ? b.ICmp(SsaCmpPred::kNe, b.And(flags, b.ConstI64(1)), b.ConstI64(0))
          : kInvalidSsaValue;
  const SsaValueId is_single =
      (is_entry || is_dense_mode) ? b.ConstBool(false) : b.IsNullPtr(gids);
  const SsaValueId identity_rows =
      is_entry ? b.ConstBool(true) : b.IsNullPtr(mapping);
  const SsaValueId can_pf =
      (is_entry && !row_atomic_lazy)
          ? b.ICmp(SsaCmpPred::kNe, b.And(flags, b.ConstI64(2)), b.ConstI64(0))
          : kInvalidSsaValue;
  auto record_of = [&](SsaValueId gid) {
    return SsaAggRecord{
        b, layout,
        b.Gep(state_buf, gid, static_cast<uint32_t>(layout.record_bytes))};
  };
  auto phys_row = [&](SsaValueId rows_ptr, SsaValueId idx) {
    return b.ZExt(b.LoadAt(rows_ptr, idx, SsaType::U32(), 4), SsaType::I64());
  };

  if (tile_split) {
    EmitBailRetSsa(b, b.ICmp(SsaCmpPred::kEq, count, b.ConstI64(0)), 0,
                   "ga.tile.empty");
    SsaValueId undo_buf = kInvalidSsaValue;
    if (tile_split_lazy) {
      undo_buf = b.DescLoad(desc, 7U * 8U, SsaType::Ptr(env.dom_undo));
      EmitBailRetSsa(b,
                     b.Or(b.IsNullPtr(undo_buf),
                          b.ICmp(SsaCmpPred::kULt,
                                 b.ConstI64(Impl::kLazyUndoRows), count)),
                     0, "ga.tile.undo.rej");
    }
    const auto raw_chunks = PlanAggPointerChunks(
        non_lazy_indices.size(), 3U,
        [&](size_t pos) {
          const size_t a = non_lazy_indices[pos];
          return size_t{cols.HasNulls(a)} +
                 size_t{ReadsAggValue(specs[a].kind)};
        },
        [](size_t) { return false; });
    vector<vector<size_t>> chunks;
    chunks.reserve(raw_chunks.size());
    for (const auto& rc : raw_chunks) {
      vector<size_t> c;
      c.reserve(rc.size());
      for (const size_t pos : rc) c.push_back(non_lazy_indices[pos]);
      chunks.push_back(std::move(c));
    }
    vector<size_t> checked_cnts;
    for (size_t a = 0; a < specs.size(); ++a) {
      if (layout.fields[a].has_count &&
          !(row_atomic_lazy && layout.fields[a].has_exact_bit)) {
        checked_cnts.push_back(a);
      }
    }
    SsaValueId gid_base = kInvalidSsaValue;
    if (row_atomic_lazy) {
      gid_base = b.Gep(gids, b.Sub(b.ConstI64(0), offset), 4,
                       /*non_inbounds_freeze=*/true);
    }
    auto load_gid = [&](SsaValueId logical) {
      return b.ZExt(b.LoadAt(gid_base, logical, SsaType::U32(), 4),
                    SsaType::I64());
    };
    auto load_row_gid = [&](SsaValueId idx) {
      if (row_atomic_lazy) return load_gid(b.Add(idx, offset));
      if (IsConstBool(b, is_single, false)) {
        return b.ZExt(b.LoadAt(gids, idx, SsaType::U32(), 4), SsaType::I64());
      }
      auto gif = b.BeginIf("gid", is_single, std::array{SsaType::I64()});
      b.BeginElse(gif, std::array{b.ConstI64(0)});
      const SsaValueId g =
          b.ZExt(b.LoadAt(gids, idx, SsaType::U32(), 4), SsaType::I64());
      return b.EndIf(gif, std::array{g})[0];
    };

    auto emit_tile_loop = [&](SsaValueId id_flag) {
      const bool id_false = IsConstBool(b, id_flag, false);
      const SsaValueId map_base =
          id_false ? b.Gep(mapping, offset, 4) : kInvalidSsaValue;
      auto load_phys = [&](SsaValueId idx, SsaValueId logical,
                           SsaValueId cur_map,
                           SsaValueId cur_id_flag) -> SsaValueId {
        if (IsConstBool(b, cur_id_flag, true)) return logical;
        if (IsConstBool(b, cur_id_flag, false) &&
            map_base != kInvalidSsaValue && cur_map == mapping) {
          return phys_row(map_base, idx);
        }
        auto rif = b.BeginIf("row", cur_id_flag, std::array{SsaType::I64()});
        b.BeginElse(rif, std::array{logical});
        const SsaValueId pr = phys_row(cur_map, logical);
        return b.EndIf(rif, std::array{pr})[0];
      };

      if (!checked_cnts.empty()) {
        const SsaValueId max_ok = b.Sub(b.ConstI64(kI64Max), count);
        auto clp = b.BeginLoop(SsaRegionKind::kLoopVec, "ga.chk", b.ConstI64(0),
                               count, std::array{b.ConstBool(false)}, 1);
        if (ws_bytes != kInvalidSsaValue) {
          auto& reg = b.Program().regions[clp.region];
          reg.working_set_bytes_val = ws_bytes;
          reg.l3_per_core_bytes = kDefaultL3PerCoreBytes;
          reg.amac_scratch_base = amac_scratch;
          reg.amac_scratch_capacity =
              static_cast<uint32_t>(Impl::kGroupAggAmacScratchBytes);
          reg.amac_scratch_alias = env.dom_scr;
        }
        const SsaAggRecord rec = record_of(load_row_gid(clp.iv));
        SsaValueId bad = clp.carried[0];
        for (const size_t a : checked_cnts) {
          bad = b.Or(bad,
                     b.ICmp(SsaCmpPred::kSGt,
                            rec.Load64(layout.fields[a].count_offset), max_ok));
        }
        const SsaValueId any_bad = b.EndLoop(clp, std::array{bad})[0];
        EmitBailRetSsa(b, any_bad, 0, "ga.tile.rej");
      }

      const bool any_logical_spec =
          std::ranges::any_of(specs, [](const auto& s) { return s.logical; });
      const SsaValueId compact_log =
          (!is_entry && !weighted && !is_dense_mode && any_logical_spec)
              ? b.ICmp(SsaCmpPred::kNe,
                       b.And(b.DescLoad(desc, 5U * 8U, SsaType::I64()),
                             b.ConstI64(1)),
                       b.ConstI64(0))
              : kInvalidSsaValue;
      auto load_logical_row = [&](SsaValueId map_ptr,
                                  SsaValueId log_idx) -> SsaValueId {
        if (compact_log == kInvalidSsaValue) return log_idx;
        auto cl_if =
            b.BeginIf("ga.cl", compact_log, std::array{SsaType::I64()});
        const SsaValueId lr =
            b.ZExt(b.LoadAt(map_ptr,
                            b.Add(log_idx, b.ConstI64(static_cast<int64_t>(
                                               Impl::kSoaTileRows))),
                            SsaType::U32(), 4),
                   SsaType::I64());
        b.BeginElse(cl_if, std::array{lr});
        return b.EndIf(cl_if, std::array{log_idx})[0];
      };
      SsaValueId rows = count;
      if (any_fp_extreme) {
        auto emit_fp_check_one = [&](size_t a) {
          const array<size_t, 1> one{a};
          cols.HoistSubset(one);
          const auto& spec = specs[a];
          const auto& f = layout.fields[a];
          auto flp = b.BeginLoop(SsaRegionKind::kLoopVec, "ga.chk.fp",
                                 b.ConstI64(0), rows, std::array{rows}, 1);
          const SsaValueId logical = (spec.logical || !id_false)
                                         ? b.Add(flp.iv, offset)
                                         : kInvalidSsaValue;
          const SsaValueId r =
              spec.logical ? load_logical_row(mapping, logical)
                           : load_phys(flp.iv, logical, mapping, id_flag);
          const SsaValueId valid =
              cols.HasNulls(a)
                  ? b.Not(b.LoadBit(cols.Nulls(a), r, 1, false, false))
                  : b.ConstBool(true);
          const SsaAggRecord rec = record_of(load_row_gid(flp.iv));
          const SsaValueId v = b.BitCast(
              b.LoadAt(cols.Values(a), r, SsaType::I64(), 8), SsaType::F64());
          const SsaValueId fresh_nan = SsaLAnd(
              b, valid, b.And(b.IsNaN(v), b.Not(rec.SawNan(f, rec.Tag(f)))));
          const SsaValueId nxt =
              b.Select(b.And(fresh_nan,
                             b.ICmp(SsaCmpPred::kULt, flp.iv, flp.carried[0])),
                       flp.iv, flp.carried[0]);
          rows = b.EndLoop(flp, std::array{nxt})[0];
        };
        // Group >=3 homogeneous FP-extreme checks into one outer loop over a
        // constant table (mirroring `emit_homog_k5b_loop`) to curb IR bloat,
        // compile latency, and `rows` register spills on wide MIN/MAX(DOUBLE).
        array<vector<size_t>, 12> fp_buckets;
        for (size_t a = 0; a < specs.size(); ++a) {
          if (!AggStateLayout::IsDoubleExtreme(specs[a].kind)) continue;
          const auto& f = layout.fields[a];
          const size_t nan_mode = f.has_nan_bit ? 1U : (f.has_tag ? 2U : 0U);
          const size_t bidx =
              (size_t{cols.HasNulls(a)} * 2U + size_t{specs[a].logical}) * 3U +
              nan_mode;
          fp_buckets[bidx].push_back(a);
        }
        for (size_t bidx = 0; bidx < fp_buckets.size(); ++bidx) {
          const auto& bucket = fp_buckets[bidx];
          if (bucket.empty()) continue;
          if (bucket.size() < 3U) {
            for (const size_t a : bucket) emit_fp_check_one(a);
            continue;
          }
          const size_t nan_mode = bidx % 3U;
          const bool is_logical = ((bidx / 3U) & 1U) != 0U;
          const bool has_nulls = ((bidx / 6U) & 1U) != 0U;
          vector<uint64_t> tbl;
          tbl.reserve(bucket.size() * 2U);
          for (const size_t a : bucket) {
            const auto& f = layout.fields[a];
            const uint32_t meta_off =
                nan_mode == 1U
                    ? layout.nan_offset + uint32_t{f.nan_bit} / 64U * 8U
                    : (nan_mode == 2U ? f.tag_offset : 0U);
            const uint64_t nan_mask =
                nan_mode == 1U ? (uint64_t{1} << (f.nan_bit & 63U)) : 0ULL;
            tbl.push_back(uint64_t{a} | (uint64_t{meta_off} << 32U));
            tbl.push_back(nan_mask);
          }
          const uint32_t tid =
              b.AddConstTable64("ga.fp.tbl", std::move(tbl), env.dom_in);
          const SsaValueId tbl_ptr = b.ConstTablePtr(tid, env.dom_in);
          const SsaValueId vals_arr =
              b.DescLoad(desc, 0U, SsaType::Ptr(env.dom_in));
          const SsaValueId nulls_arr =
              has_nulls ? b.DescLoad(desc, 8U, SsaType::Ptr(env.dom_in))
                        : kInvalidSsaValue;
          auto klp =
              b.BeginWhile("ga.chk.fpk", std::array{b.ConstI64(0), rows});
          const SsaValueId ki = klp.carried[0];
          const SsaValueId cur_rows = klp.carried[1];
          b.BreakIf(b.ICmp(SsaCmpPred::kUGe, ki,
                           b.ConstI64(static_cast<int64_t>(bucket.size()))),
                    std::array{ki, cur_rows});
          const SsaValueId eoff = b.Shl(ki, b.ConstI64(1));
          const SsaValueId w0 = b.LoadAt(tbl_ptr, eoff, SsaType::I64(), 8);
          const SsaValueId nan_mask =
              nan_mode == 1U ? b.LoadAt(tbl_ptr, b.Or(eoff, b.ConstI64(1)),
                                        SsaType::I64(), 8)
                             : kInvalidSsaValue;
          const SsaValueId a_idx = b.And(w0, b.ConstI64(0xFFFFFFFFLL));
          const SsaValueId meta_off = b.LShr(w0, b.ConstI64(32));
          const SsaValueId col_val =
              b.LoadAt(vals_arr, a_idx, SsaType::Ptr(env.dom_in), 8);
          const SsaValueId col_null =
              has_nulls
                  ? b.LoadAt(nulls_arr, a_idx, SsaType::Ptr(env.dom_in), 8)
                  : kInvalidSsaValue;
          auto flp = b.BeginLoop(SsaRegionKind::kLoopVec, "ga.chk.fp",
                                 b.ConstI64(0), cur_rows, std::array{cur_rows},
                                 1, 0, 0, /*nuw_step=*/true,
                                 /*disable_vec_unroll=*/true);
          const SsaValueId logical = (is_logical || !id_false)
                                         ? b.Add(flp.iv, offset)
                                         : kInvalidSsaValue;
          const SsaValueId r =
              is_logical ? load_logical_row(mapping, logical)
                         : load_phys(flp.iv, logical, mapping, id_flag);
          const SsaValueId valid =
              has_nulls ? b.Not(b.LoadBit(col_null, r, 1, false, false))
                        : b.ConstBool(true);
          const SsaAggRecord rec = record_of(load_row_gid(flp.iv));
          SsaValueId saw_nan = b.ConstBool(false);
          if (nan_mode == 1U) {
            saw_nan = b.ICmp(
                SsaCmpPred::kNe,
                b.And(b.Load(b.Gep(rec.rec, meta_off, 1), SsaType::I64(), 8),
                      nan_mask),
                b.ConstI64(0));
          } else if (nan_mode == 2U) {
            saw_nan = b.ICmp(
                SsaCmpPred::kEq,
                b.And(b.Load(b.Gep(rec.rec, meta_off, 1), SsaType::U8(), 1),
                      b.ConstU8(kAggKindMask)),
                b.ConstU8(4));
          }
          const SsaValueId v = b.BitCast(
              b.LoadAt(col_val, r, SsaType::I64(), 8), SsaType::F64());
          const SsaValueId fresh_nan =
              SsaLAnd(b, valid, b.And(b.IsNaN(v), b.Not(saw_nan)));
          const SsaValueId nxt =
              b.Select(b.And(fresh_nan,
                             b.ICmp(SsaCmpPred::kULt, flp.iv, flp.carried[0])),
                       flp.iv, flp.carried[0]);
          const SsaValueId next_rows = b.EndLoop(flp, std::array{nxt})[0];
          rows = b.EndLoop(klp,
                           std::array{b.Add(ki, b.ConstI64(1)), next_rows})[1];
        }
        EmitBailRetSsa(b, b.ICmp(SsaCmpPred::kEq, rows, b.ConstI64(0)), 0,
                       "ga.tile.fp.rej");
      }

      if (tile_split_lazy) {
        const size_t L = lazy_indices.size();
        auto undo_base_of = [&](size_t li) {
          const SsaValueId ubuf =
              b.DescLoad(desc, 7U * 8U, SsaType::Ptr(env.dom_undo));
          return li == 0U ? ubuf
                          : b.Gep(ubuf,
                                  b.ConstI64(static_cast<int64_t>(
                                      li * Impl::kLazyUndoRows *
                                      Impl::kLazyUndoWords)),
                                  8);
        };
        auto emit_unwind_one = [&](SsaValueId ubuf, size_t li,
                                   SsaValueId end_cnt) {
          const size_t a = lazy_indices[li];
          const auto& f = layout.fields[a];
          const uint32_t ne_off =
              layout.non_empty_offset + uint32_t{f.non_empty_bit} / 64U * 8U;
          const SsaValueId ubase =
              li == 0U
                  ? ubuf
                  : b.Gep(ubuf,
                          b.ConstI64(static_cast<int64_t>(
                              li * Impl::kLazyUndoRows * Impl::kLazyUndoWords)),
                          8);
          auto ulp = b.BeginLoop(SsaRegionKind::kLoopVec, "ga.undo.lp",
                                 b.ConstI64(0), end_cnt, {}, 1, 0, 0, true,
                                 /*disable_vec_unroll=*/true);
          const SsaValueId rev = b.Sub(b.Sub(end_cnt, b.ConstI64(1)), ulp.iv);
          const SsaValueId slot = b.Gep(ubase, b.Shl(rev, b.ConstI64(2)), 8);
          const SsaValueId gid = b.Load(slot, SsaType::I64(), 8);
          auto vif =
              b.BeginIf("ga.undo.v",
                        b.ICmp(SsaCmpPred::kNe, gid,
                               b.ConstI64(static_cast<int64_t>(UINT64_MAX))));
          const SsaAggRecord rec = record_of(gid);
          b.Store(rec.At(f.value_offset),
                  b.LoadAt(slot, b.ConstI64(1), SsaType::I64(), 8), 8);
          if (f.has_tag) {
            b.Store(rec.At(f.tag_offset),
                    b.Trunc(b.LoadAt(slot, b.ConstI64(2), SsaType::I64(), 8),
                            SsaType::U8()),
                    1);
          } else if (f.needs_non_empty_bit) {
            b.Store(rec.At(ne_off),
                    b.LoadAt(slot, b.ConstI64(2), SsaType::I64(), 8), 8);
          }
          if (f.has_count) {
            b.Store(rec.At(f.count_offset),
                    b.LoadAt(slot, b.ConstI64(3), SsaType::I64(), 8), 8);
          }
          b.EndIf(vif);
          b.EndLoop(ulp, {});
        };

        // Flat 1-shot sequence over the lazy sums: `ga.lazy` carries only
        // `{any_ex, failed_bool}` (no 64-bit `UINT64_MAX` PHI); `fail_idx` is
        // already persisted in `undo_buf[kLazyUndoFailWord]`.
        auto lseq = b.BeginWhile(
            "ga.lz.seq", std::array{b.ConstBool(false),
                                    b.ConstI64(static_cast<int64_t>(L))});
        SsaValueId cur_ex = b.ConstBool(false);
        for (size_t li = 0; li < L; ++li) {
          const size_t a = lazy_indices[li];
          const array<size_t, 1> one{a};
          cols.HoistSubset(one);
          const auto& spec = specs[a];
          const auto& f = layout.fields[a];
          const uint32_t ne_off =
              layout.non_empty_offset + uint32_t{f.non_empty_bit} / 64U * 8U;
          const SsaValueId ubase = undo_base_of(li);
          auto lp = b.BeginLoop(
              SsaRegionKind::kLoopVec, "ga.lazy", b.ConstI64(0), rows,
              std::array{cur_ex, b.ConstBool(false)}, 1, 0, 0, true,
              /*disable_vec_unroll=*/true);
          const SsaValueId idx = lp.iv;
          const SsaValueId logical = (spec.logical || !id_false)
                                         ? b.Add(idx, offset)
                                         : kInvalidSsaValue;
          const SsaValueId r = spec.logical
                                   ? load_logical_row(mapping, logical)
                                   : load_phys(idx, logical, mapping, id_flag);
          const SsaValueId slot = b.Gep(ubase, b.Shl(idx, b.ConstI64(2)), 8);
          auto skip_row = [&](SsaValueId is_ex) {
            b.Store(slot, b.ConstI64(static_cast<int64_t>(UINT64_MAX)), 8);
            return is_ex;
          };
          auto valid_row = [&]() -> SsaValueId {
            const SsaValueId gid = load_row_gid(idx);
            const SsaAggRecord rec = record_of(gid);
            const SsaValueId tag = rec.Tag(f);
            auto exif = b.BeginIf("ga.lazy.ex", rec.IsExact(f, tag),
                                  std::array{SsaType::Bool()});
            const SsaValueId sk = skip_row(b.ConstBool(true));
            b.BeginElse(exif, std::array{sk});
            const SsaValueId old_cnt =
                f.has_count ? rec.Load64(f.count_offset) : kInvalidSsaValue;
            const SsaValueId is_empty = rec.Empty(f, tag, old_cnt);
            const SsaValueId old_val = rec.Load64(f.value_offset);
            b.Store(slot, gid, 8);
            b.StoreAt(slot, b.ConstI64(1), old_val, 8);
            if (f.has_tag) {
              b.StoreAt(slot, b.ConstI64(2), b.ZExt(tag, SsaType::I64()), 8);
            } else if (f.needs_non_empty_bit) {
              b.StoreAt(slot, b.ConstI64(2), rec.Load64(ne_off), 8);
            }
            if (f.has_count) b.StoreAt(slot, b.ConstI64(3), old_cnt, 8);
            const SsaValueId raw =
                b.LoadAt(cols.Values(a), r, SsaType::I64(), 8);
            const auto [cand, exact] =
                EmitInlineSumStepSsa(b, old_val, raw, is_empty);
            auto fl_if = b.BeginIf("ga.lazy.fail", b.Not(exact), {},
                                   SsaBranchHint::kUnlikely);
            const SsaValueId fail_ubuf =
                b.DescLoad(desc, 7U * 8U, SsaType::Ptr(env.dom_undo));
            b.StoreAt(fail_ubuf, b.ConstI64(Impl::kLazyUndoFailWord), idx, 8);
            b.BreakIf(b.ConstBool(true),
                      std::array{lp.carried[0], b.ConstBool(true)});
            b.EndIf(fl_if);
            if (f.has_count) {
              b.Store(rec.At(f.count_offset), b.Add(old_cnt, b.ConstI64(1)), 8);
            }
            rec.StoreInlineSum(f, b.BitCast(cand, SsaType::F64()));
            return b.EndIf(exif, std::array{b.ConstBool(false)})[0];
          };
          SsaValueId is_ex = kInvalidSsaValue;
          if (cols.HasNulls(a)) {
            auto nif = b.BeginIf("ga.lazy.n",
                                 b.LoadBit(cols.Nulls(a), r, 1, false, false),
                                 std::array{SsaType::Bool()});
            const SsaValueId sk = skip_row(b.ConstBool(false));
            b.BeginElse(nif, std::array{sk});
            const SsaValueId vr = valid_row();
            is_ex = b.EndIf(nif, std::array{vr})[0];
          } else {
            is_ex = valid_row();
          }
          const auto lout = b.EndLoop(
              lp, std::array{b.Or(lp.carried[0], is_ex), b.ConstBool(false)});
          cur_ex = lout[0];
          b.BreakIf(lout[1],
                    std::array{cur_ex, b.ConstI64(static_cast<int64_t>(li))});
        }
        b.BreakIf(b.ConstBool(true),
                  std::array{cur_ex, b.ConstI64(static_cast<int64_t>(L))});
        const auto lres = b.EndLoop(
            lseq, std::array{cur_ex, b.ConstI64(static_cast<int64_t>(L))});
        const SsaValueId any_exact = lres[0];
        const SsaValueId fail_li = lres[1];
        auto uif = b.BeginIf("ga.undo",
                             b.ICmp(SsaCmpPred::kULt, fail_li,
                                    b.ConstI64(static_cast<int64_t>(L))),
                             {}, SsaBranchHint::kUnlikely);
        const SsaValueId cold_ubuf =
            b.DescLoad(desc, 7U * 8U, SsaType::Ptr(env.dom_undo));
        const SsaValueId fail_idx = b.LoadAt(
            cold_ubuf, b.ConstI64(Impl::kLazyUndoFailWord), SsaType::I64(), 8);
        for (size_t lj = L; lj-- > 0;) {
          auto ul_if =
              b.BeginIf("ga.ul" + std::to_string(lj),
                        b.ICmp(SsaCmpPred::kULe,
                               b.ConstI64(static_cast<int64_t>(lj)), fail_li));
          const SsaValueId end_cnt =
              b.Select(b.ICmp(SsaCmpPred::kEq,
                              b.ConstI64(static_cast<int64_t>(lj)), fail_li),
                       fail_idx, rows);
          emit_unwind_one(cold_ubuf, lj, end_cnt);
          b.EndIf(ul_if);
        }
        b.Return(b.ConstI64(0));
        b.EndIf(uif);

        auto ex_if = b.BeginIf("ga.lx", any_exact);
        for (const size_t a : lazy_indices) {
          const array<size_t, 1> one{a};
          cols.HoistSubset(one);
          const auto& spec = specs[a];
          const auto& f = layout.fields[a];
          auto xlp = b.BeginLoop(SsaRegionKind::kLoopVec, "ga.lx",
                                 b.ConstI64(0), rows, {}, 1, 0, 0, true,
                                 /*disable_vec_unroll=*/true);
          const SsaValueId logical = (spec.logical || !id_false)
                                         ? b.Add(xlp.iv, offset)
                                         : kInvalidSsaValue;
          const SsaValueId r =
              spec.logical ? load_logical_row(mapping, logical)
                           : load_phys(xlp.iv, logical, mapping, id_flag);
          const SsaAggRecord rec = record_of(load_row_gid(xlp.iv));
          const SsaValueId is_ex = rec.IsExact(f, rec.Tag(f));
          const SsaValueId take =
              cols.HasNulls(a)
                  ? SsaLAnd(b, is_ex,
                            b.Not(b.LoadBit(cols.Nulls(a), r, 1, false, false)))
                  : is_ex;
          auto tv_if = b.BeginIf("ga.lx.v", take);
          if (f.has_count) {
            const SsaValueId cnt_p = rec.At(f.count_offset);
            b.Store(cnt_p,
                    b.Add(b.Load(cnt_p, SsaType::I64(), 8), b.ConstI64(1)), 8);
          }
          EmitColdExactAddSsa(b, env.ex, env.dom_exact, rec.At(f.value_offset),
                              b.LoadAt(cols.Values(a), r, SsaType::I64(), 8));
          b.EndIf(tv_if);
          b.EndLoop(xlp, {});
        }
        b.EndIf(ex_if);
      }

      auto tile_offset = [&]() {
        return b.DescLoad(desc, 4U * 8U, SsaType::I64());
      };
      SsaValueId queued_before = kInvalidSsaValue;
      SsaValueId fallback_list = kInvalidSsaValue;
      if (row_atomic_lazy) {
        if (has_fallback) {
          fallback_list = b.DescLoad(desc, 8U * 8U, SsaType::Ptr(env.dom_miss));
          const SsaValueId used_ptr =
              b.Select(b.IsNullPtr(fallback_list),
                       b.ConstTablePtr(ct_fb0, env.dom_miss), fallback_list);
          queued_before = b.Load(used_ptr, SsaType::I64(), 8);
        }
        rows = EmitRowAtomicLazySumsSsa(env, specs, layout, lazy_indices, rows,
                                        gid_base, is_entry, has_fallback,
                                        ct_fbmax);
      }

      auto emit_chunk = [&](const vector<size_t>& chunk, SsaValueId begin,
                            SsaValueId end) {
        cols.HoistSubset(chunk);
        SsaValueId cur_map = mapping;
        SsaValueId cur_id = id_flag;
        if (row_atomic_lazy && !is_entry) {
          cur_map = b.DescLoad(desc, 2U * 8U, SsaType::Ptr(env.dom_in));
          cur_id = b.IsNullPtr(cur_map);
        }
        auto clp =
            b.BeginLoop(SsaRegionKind::kLoopVec, "ga.ck", begin, end, {}, 1);
        if (ws_bytes != kInvalidSsaValue) {
          auto& reg = b.Program().regions[clp.region];
          reg.working_set_bytes_val = ws_bytes;
          reg.l3_per_core_bytes = kDefaultL3PerCoreBytes;
          reg.amac_scratch_base = amac_scratch;
          reg.amac_scratch_capacity =
              static_cast<uint32_t>(Impl::kGroupAggAmacScratchBytes);
          reg.amac_scratch_alias = env.dom_scr;
        }
        const SsaValueId logical =
            row_atomic_lazy
                ? clp.iv
                : ((any_logical_spec || !id_false) ? b.Add(clp.iv, offset)
                                                   : kInvalidSsaValue);
        const SsaValueId physical = load_phys(clp.iv, logical, cur_map, cur_id);
        const SsaValueId logical_row =
            any_logical_spec ? load_logical_row(cur_map, logical) : logical;
        const SsaAggRecord rec = record_of(
            row_atomic_lazy ? load_gid(logical) : load_row_gid(clp.iv));
        for (const size_t a : chunk) {
          const auto& spec = specs[a];
          const auto& f = layout.fields[a];
          const SsaValueId r = spec.logical ? logical_row : physical;
          SsaValueId valid =
              cols.HasNulls(a)
                  ? b.Not(b.LoadBit(cols.Nulls(a), r, 1, false, false))
                  : b.ConstBool(true);
          SsaValueId cnt = kInvalidSsaValue;
          if (f.has_count) {
            cnt = rec.Load64(f.count_offset);
            b.Store(rec.At(f.count_offset),
                    b.Add(cnt, b.ZExt(valid, SsaType::I64())), 8);
          }
          if (!ReadsAggValue(spec.kind)) continue;
          const SsaValueId raw = b.LoadAt(cols.Values(a), r, SsaType::I64(), 8);
          if (spec.kind == Agg::kSumDouble) {
            auto do_ex = [&]() {
              const SsaValueId dst = b.Load(rec.At(f.value_offset),
                                            SsaType::Ptr(env.dom_exact), 8);
              rec.MarkNonEmpty(f, b.ConstBool(true));
              EmitHotExactAddSsa(b, env.ex, dst, raw, b.ConstBool(true));
            };
            if (IsConstBool(b, valid, true)) {
              do_ex();
            } else {
              auto exv = b.BeginIf("exact.valid", valid);
              do_ex();
              b.EndIf(exv);
            }
            continue;
          }
          const SsaValueId tag = rec.Tag(f);
          if (AggStateLayout::IsDoubleExtreme(spec.kind)) {
            valid = b.And(valid, b.Not(rec.SawNan(f, tag)));
          }
          rec.StoreSumOrExtreme(f, spec, raw, valid, tag,
                                rec.Empty(f, tag, cnt));
        }
        b.EndLoop(clp, {});
      };
      auto emit_chunks = [&](SsaValueId begin, SsaValueId end) {
        for (const auto& chunk : chunks) emit_chunk(chunk, begin, end);
      };

      if (!row_atomic_lazy) {
        emit_chunks(b.ConstI64(0), rows);
      } else {
        if (queued_before == kInvalidSsaValue) {
          emit_chunks(tile_offset(), rows);
        } else if (!chunks.empty()) {
          auto rwh =
              b.BeginWhile("ga.run", std::array{tile_offset(), queued_before});
          const SsaValueId rbegin = rwh.carried[0];
          const SsaValueId rk = rwh.carried[1];
          const SsaValueId list = fallback_list;
          auto qif = b.BeginIf("ga.run.q", b.IsNullPtr(list),
                               std::array{SsaType::Bool()});
          b.BeginElse(qif, std::array{b.ConstBool(false)});
          const SsaValueId has_more =
              b.ICmp(SsaCmpPred::kULt, rk, b.Load(list, SsaType::I64(), 8));
          const SsaValueId more = b.EndIf(qif, std::array{has_more})[0];
          auto eif = b.BeginIf("ga.run.e", more, std::array{SsaType::I64()});
          const SsaValueId q_end =
              b.Add(b.LoadAt(list, b.Add(rk, b.ConstI64(1)), SsaType::I64(), 8),
                    tile_offset());
          b.BeginElse(eif, std::array{q_end});
          const SsaValueId rend = b.EndIf(eif, std::array{rows})[0];
          emit_chunks(rbegin, rend);
          b.BreakIf(b.Not(b.ICmp(SsaCmpPred::kULt, rend, rows)),
                    std::array{rbegin, rk});
          (void)b.EndLoop(rwh, std::array{b.Add(rend, b.ConstI64(1)),
                                          b.Add(rk, b.ConstI64(1))});
        }
        rows = b.Sub(rows, tile_offset());
      }
      b.Return(rows);
    };

    if (row_atomic_lazy || tile_split_lazy) {
      emit_tile_loop(identity_rows);
    } else if (!is_entry) {
      auto id_if = b.BeginIf("ga.tid", identity_rows);
      emit_tile_loop(b.ConstBool(true));
      b.BeginElse(id_if);
      emit_tile_loop(b.ConstBool(false));
      b.EndIf(id_if);
    } else {
      emit_tile_loop(b.ConstBool(true));
    }
    return std::move(b).Finish();
  }

  auto emit_row_body =
      [&](SsaValueId gid, SsaValueId physical, SsaValueId logical_row,
          SsaValueId cur_i_val, SsaValueId weight, SsaValueId failed,
          SsaValueId pf_iv = kInvalidSsaValue,
          SsaValueId pf_end = kInvalidSsaValue,
          SsaValueId gid_base = kInvalidSsaValue,
          SsaValueId row_col_scales = kInvalidSsaValue) -> bool {
    const SsaValueId eff_col_scales =
        row_col_scales != kInvalidSsaValue ? row_col_scales : col_scales_ptr;
    const SsaAggRecord rec = record_of(gid);
    if (can_pf != kInvalidSsaValue && pf_iv != kInvalidSsaValue) {
      const SsaValueId pf_cond =
          pf_end != kInvalidSsaValue
              ? b.ICmp(SsaCmpPred::kULt, pf_iv, pf_end)
              : b.And(can_pf, b.ICmp(SsaCmpPred::kULt, b.ConstI64(8),
                                     b.Sub(count, pf_iv)));
      auto pf_if = b.BeginIf("ga.pf", pf_cond);
      const SsaValueId next_g =
          b.ZExt(b.LoadAt(gid_base != kInvalidSsaValue ? gid_base : gids,
                          b.Add(pf_iv, b.ConstI64(8)), SsaType::U32(), 4),
                 SsaType::I64());
      EmitPrefetchRecordSsa(b, record_of(next_g));
      b.EndIf(pf_if);
    }
    auto row_of = [&](size_t a) {
      return specs[a].logical ? logical_row : physical;
    };
    auto valid_of = [&](size_t a) {
      return cols.HasNulls(a)
                 ? b.Not(b.LoadBit(cols.Nulls(a), row_of(a), 1,
                                   /*maybe_absent=*/false, /*rotate=*/false))
                 : b.ConstBool(true);
    };
    auto raw_of = [&](size_t a) {
      return b.LoadAt(cols.Values(a), row_of(a), SsaType::I64(), 8);
    };
    const SsaValueId zero128 =
        any_dec64 ? b.ConstI(SsaType::I128(), 0) : kInvalidSsaValue;
    vector<SsaValueId> inline_sum(specs.size(), kInvalidSsaValue);
    vector<SsaValueId> phase1_fp(specs.size(), kInvalidSsaValue);
    vector<SsaValueId> phase1_valid(specs.size(), kInvalidSsaValue);

    SsaValueId row_failed = failed;
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      if (weighted && spec.kind == Agg::kSumDouble) {
        row_failed =
            b.Or(row_failed, b.ICmp(SsaCmpPred::kNe, weight, b.ConstI64(1)));
      }
      const bool fp_extreme = AggStateLayout::IsDoubleExtreme(spec.kind);
      const bool lazy_sum = spec.kind == Agg::kSumDouble && spec.lazy_exact_f64;
      const bool is_dec64 = IsDec64SumSpec(spec);
      if (!f.has_count && !fp_extreme && !lazy_sum && !is_dec64) continue;
      const SsaValueId valid = valid_of(a);
      phase1_valid[a] = valid;
      SsaValueId cnt = kInvalidSsaValue;
      if (f.has_count) {
        cnt = rec.Load64(f.count_offset);
        const SsaValueId cnt_ovf =
            weighted ? b.ICmp(SsaCmpPred::kSGt, cnt,
                              b.Sub(b.ConstI64(kI64Max), weight))
                     : b.ICmp(SsaCmpPred::kSLt, b.Add(cnt, b.ConstI64(1)),
                              b.ConstI64(0));
        row_failed = b.Or(row_failed, b.And(valid, cnt_ovf));
      }
      if (is_dec64) {
        // Fast imm32 high-limb interior test (`|next| < 2^94 ~= 1.98e28`)
        // uses zero 64-bit `movabs` GPRs in the hot loop; values outside
        // `[-2^94, 2^94)` check exact `|next| < 10^38` in the cold branch.
        // Do not carry 128-bit `next` (2 GPRs) across `reject` into Phase 2.
        constexpr int64_t kImmHiHalf = int64_t{1} << 30U;
        constexpr int64_t kImmHiSpan = (int64_t{1} << 31U) - 1;
        auto eval_dec64_p1 = [&]() -> SsaValueId {
          const SsaValueId tag = rec.Tag(f);
          const SsaValueId is_empty = rec.Empty(f, tag, cnt);
          const SsaValueId is_d64 = rec.TagIs(tag, kAggKindDec64);
          const SsaValueId in_sc =
              b.LoadAt(eff_col_scales, b.ConstI64(static_cast<int64_t>(a)),
                       SsaType::U8(), 1);
          const SsaValueId rec_sc =
              b.Load(rec.At(f.scale_offset), SsaType::U8(), 1);
          const SsaValueId sc_ok = b.Or(
              is_empty, b.And(is_d64, b.ICmp(SsaCmpPred::kEq, rec_sc, in_sc)));
          auto sc_if = b.BeginIf("d64.sc", sc_ok, std::array{SsaType::Bool()},
                                 SsaBranchHint::kLikely);
          const SsaValueId prior = b.Select(is_empty, zero128, rec.Load128(f));
          SsaValueId delta = b.SExt(raw_of(a), SsaType::I128());
          if (weighted) {
            delta = b.Mul(delta, b.ZExt(weight, SsaType::I128()));
          }
          const SsaValueId next =
              b.Add(prior, delta, SsaCheckMode::kCheckedOvf);
          const SsaValueId ovf = b.RegionResult(next, 1, SsaType::Bool());
          const SsaValueId next_hi32 =
              b.AShr(b.Trunc(b.LShr(next, b.ConstI(SsaType::I128(), 64)),
                             SsaType::I64()),
                     b.ConstI64(32));
          const SsaValueId fast_ok =
              b.And(b.Not(ovf), b.ICmp(SsaCmpPred::kULt,
                                       b.Add(next_hi32, b.ConstI64(kImmHiHalf)),
                                       b.ConstI64(kImmHiSpan)));
          auto edge_if =
              b.BeginIf("d64.hi.ok", fast_ok, std::array{SsaType::Bool()},
                        SsaBranchHint::kLikely);
          b.BeginElse(edge_if, std::array{b.ConstBool(true)});
          const SsaValueId mag_exact = b.And(
              b.Not(ovf),
              b.ICmp(SsaCmpPred::kULt,
                     b.Add(next,
                           EmitConstU128Ssa(b, kNumericUnscaledBound128 - 1U)),
                     EmitConstU128Ssa(b, 2U * kNumericUnscaledBound128 - 1U)));
          const SsaValueId mag_ok = b.EndIf(edge_if, std::array{mag_exact})[0];
          b.BeginElse(sc_if, std::array{b.Or(row_failed, b.Not(mag_ok))});
          return b.EndIf(sc_if, std::array{b.ConstBool(true)})[0];
        };
        if (IsConstBool(b, valid, true)) {
          row_failed = eval_dec64_p1();
        } else {
          auto d_if = b.BeginIf("d64.p1", valid, std::array{SsaType::Bool()},
                                SsaBranchHint::kLikely);
          const SsaValueId rf1 = eval_dec64_p1();
          b.BeginElse(d_if, std::array{rf1});
          row_failed = b.EndIf(d_if, std::array{row_failed})[0];
        }
      } else if (fp_extreme) {
        const SsaValueId v =
            b.LoadAt(cols.Values(a), row_of(a), SsaType::F64(), 8);
        phase1_fp[a] = v;
        row_failed =
            b.Or(row_failed,
                 SsaLAnd(b, valid,
                         SsaLOr(b, rec.SawNan(f, rec.Tag(f)), b.IsNaN(v))));
      } else if (lazy_sum) {
        const SsaValueId tag = rec.Tag(f);
        const SsaValueId is_exact = rec.IsExact(f, tag);
        const SsaValueId is_empty = rec.Empty(f, tag, cnt);
        const std::array<SsaType, 2> kTys{SsaType::Bool(), SsaType::F64()};
        auto ts_if =
            b.BeginIf("twosum.p1", b.And(valid, b.Not(is_exact)), kTys);
        const auto [cand, exact] = EmitInlineSumStepSsa(
            b, rec.Load64(f.value_offset), raw_of(a), is_empty);
        const SsaValueId cand_f = b.BitCast(cand, SsaType::F64());
        const SsaValueId bad = b.Or(row_failed, b.Not(exact));
        b.BeginElse(ts_if, std::array{bad, cand_f});
        const auto res =
            b.EndIf(ts_if, std::array{row_failed, b.ConstF64(0.0)});
        row_failed = res[0];
        inline_sum[a] = res[1];
      }
    }

    auto rf_if = b.BeginIf("reject", row_failed, {}, SsaBranchHint::kUnlikely);
    if (has_fallback) {
      constexpr uint64_t kMax = Impl::kMaxFallbackRows;
      const SsaValueId list =
          b.DescLoad(desc, 8U * 8U, SsaType::Ptr(env.dom_miss));
      const SsaValueId used_ptr = b.Select(
          b.IsNullPtr(list), b.ConstTablePtr(ct_fbmax, env.dom_miss), list);
      const SsaValueId used = b.Load(used_ptr, SsaType::I64(), 8);
      auto stop_if =
          b.BeginIf("reject.stop",
                    b.Not(b.ICmp(SsaCmpPred::kULt, used,
                                 b.ConstI64(static_cast<int64_t>(kMax)))),
                    {}, SsaBranchHint::kUnlikely);
      b.Return(cur_i_val);
      b.EndIf(stop_if);
      const SsaValueId slot = b.Add(used, b.ConstI64(1));
      b.StoreAt(list, slot, cur_i_val, 8);
      b.Store(list, slot, 8);
    } else {
      b.Return(cur_i_val);
    }
    b.BeginElse(rf_if);
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      const SsaValueId valid =
          phase1_valid[a] != kInvalidSsaValue ? phase1_valid[a] : valid_of(a);
      SsaValueId cnt = kInvalidSsaValue;
      if (f.has_count) {
        cnt = rec.Load64(f.count_offset);
        b.Store(rec.At(f.count_offset),
                b.Add(cnt, b.Select(valid, weight, b.ConstI64(0))), 8);
      }
      if (!ReadsAggValue(spec.kind)) continue;
      if (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64) {
        auto do_exact = [&]() {
          const SsaValueId dst =
              b.Load(rec.At(f.value_offset), SsaType::Ptr(env.dom_exact), 8);
          rec.MarkNonEmpty(f, b.ConstBool(true));
          EmitHotExactAddSsa(b, env.ex, dst, raw_of(a), b.ConstBool(true));
        };
        if (IsConstBool(b, valid, true)) {
          do_exact();
        } else {
          auto exv_if = b.BeginIf("exact.valid", valid);
          do_exact();
          b.EndIf(exv_if);
        }
        continue;
      }
      if (spec.kind == Agg::kSumDouble && (defer_exact || is_dense_mode)) {
        auto inl_if = b.BeginIf(
            "lazy.inline", b.And(valid, b.Not(rec.IsExact(f, rec.Tag(f)))));
        rec.StoreInlineSum(f, inline_sum[a]);
        b.EndIf(inl_if);
        continue;
      }
      if (spec.kind == Agg::kSumDouble) {
        auto v_if = b.BeginIf("lazy.valid", valid);
        auto ex_if = b.BeginIf("lazy.exact", rec.IsExact(f, rec.Tag(f)), {},
                               SsaBranchHint::kUnlikely);
        // Keep external `preserve_most` cold call in narrow non-tile-split
        // loops so inlining `TinylambBcExactAddBits` does not spill live loop
        // GPRs past G5's 8% %rsp budget.
        EmitColdExactAddSsa(b, env.ex, env.dom_exact, rec.At(f.value_offset),
                            raw_of(a));
        b.BeginElse(ex_if);
        rec.StoreInlineSum(f, inline_sum[a]);
        b.EndIf(ex_if);
        b.EndIf(v_if);
        continue;
      }
      if (spec.kind != Agg::kSumInt64 && !IsAggExtreme(spec.kind)) {
        return false;
      }
      if (phase1_fp[a] != kInvalidSsaValue) {
        const SsaValueId tag = rec.Tag(f);
        const SsaValueId first = rec.Empty(f, tag, cnt);
        const SsaValueId new_f = phase1_fp[a];
        const SsaValueId old_f =
            b.Load(rec.At(f.value_offset), SsaType::F64(), 8);
        const SsaValueId better =
            EmitExtremeBetterSsa(b, spec.kind, b.BitCast(new_f, SsaType::I64()),
                                 b.BitCast(old_f, SsaType::I64()));
        const SsaValueId take = SsaLAnd(b, valid, SsaLOr(b, first, better));
        b.Store(rec.At(f.value_offset), b.Select(take, new_f, old_f), 8);
        rec.MarkSeen(f, spec.meta_kind_byte, tag, first, valid);
        continue;
      }
      const SsaValueId tag = rec.Tag(f);
      const SsaValueId in_sc =
          (spec.kind == Agg::kSumInt64 && IsDec64SumSpec(spec))
              ? b.LoadAt(eff_col_scales, b.ConstI64(static_cast<int64_t>(a)),
                         SsaType::U8(), 1)
              : kInvalidSsaValue;
      rec.StoreSumOrExtreme(
          f, spec, raw_of(a), valid, tag, rec.Empty(f, tag, cnt), in_sc,
          /*is_delta128=*/false, weighted ? weight : kInvalidSsaValue);
    }
    if (defer_exact || is_dense_mode) {
      for (const size_t a : lazy_indices) {
        const auto& f = layout.fields[a];
        auto ex_if = b.BeginIf(
            "lazy.exact", b.And(phase1_valid[a], rec.IsExact(f, rec.Tag(f))),
            {}, SsaBranchHint::kUnlikely);
        if (is_dense_mode && lazy_indices.size() <= kMaxInlineExactWinSums) {
          const SsaValueId xdst =
              b.Load(rec.At(f.value_offset), SsaType::Ptr(env.dom_exact), 8);
          EmitInlineExactWinSsa(b, env.ex, env.dom_exact, xdst, raw_of(a));
        } else {
          // Keep external `preserve_most` cold call in narrow non-tile-split
          // loops so inlining `TinylambBcExactAddBits` does not spill live loop
          // GPRs past G5's 8% %rsp budget.
          EmitColdExactAddSsa(b, env.ex, env.dom_exact, rec.At(f.value_offset),
                              raw_of(a));
        }
        b.EndIf(ex_if);
      }
    }
    b.EndIf(rf_if);
    return true;
  };

  if (is_dense_mode) {
    // 2-phase L1 tile kernel (M14): caller loops in `kDenseTileRows` chunks so
    // there is no outer loop in LLVM IR for LICM to hoist Phase 2 pointers
    // across Phase 1. Phase 1 resolves `dense_keys -> tile_gids` and
    // `tile_phys` (`lp.iv` for identity rows so 64-bit offsets never truncate,
    // `mapping[p1_off + lp.iv]` otherwise) and releases all `dense_*` / `gids`
    // registers before the single shared Phase 2 loop updates agg state and
    // calls `dk.miss.slow(cold_ctx, ri)` only on misses.
    EmitBailRetSsa(b, b.ICmp(SsaCmpPred::kEq, count, b.ConstI64(0)), 0,
                   "dk.empty");
    const bool any_logical_spec =
        std::ranges::any_of(specs, [](const auto& s) { return s.logical; });
    const SsaValueId tile_gids = env.tile_gids;
    const SsaValueId tile_phys = b.Gep(
        tile_gids, b.ConstI64(static_cast<int64_t>(Impl::kDenseTileRows)), 4);
    const SsaValueId u32_max = b.ConstI(SsaType::U32(), UINT32_MAX);
    auto load_off = [&]() {
      return b.DescLoad(desc, offsetof(Impl::GroupAggDenseHotDesc, offset),
                        SsaType::I64());
    };
    auto emit_dense_phase1 = [&](bool id_map, bool has_nulls) {
      const SsaValueId p1_off = load_off();
      const SsaValueId map_base =
          id_map ? kInvalidSsaValue : b.Gep(mapping, p1_off, 4);
      const SsaValueId dense_keys = dense_key_word(0);
      const SsaValueId key_nulls =
          has_nulls ? dense_key_word(1) : kInvalidSsaValue;
      const SsaValueId dense_base = dense_key_word(2);
      const SsaValueId dense_span = dense_key_word(3);
      const SsaValueId null_gid32 =
          has_nulls ? b.Trunc(b.DescLoad(env.cold_ctx,
                                         offsetof(Impl::GroupAggDenseColdCtx,
                                                  dense_null_gid),
                                         SsaType::I64()),
                              SsaType::U32())
                    : kInvalidSsaValue;
      auto lp =
          b.BeginLoop(SsaRegionKind::kLoopVec, has_nulls ? "dk.p1n" : "dk.p1f",
                      b.ConstI64(0), count, {}, 1);
      const SsaValueId phys =
          id_map ? b.Add(p1_off, lp.iv) : phys_row(map_base, lp.iv);
      auto lookup_key = [&]() -> SsaValueId {
        const SsaValueId slot =
            b.Sub(b.LoadAt(dense_keys, phys, SsaType::I64(), 8), dense_base);
        auto in_if =
            b.BeginIf("dk.in", b.ICmp(SsaCmpPred::kULt, slot, dense_span),
                      std::array{SsaType::U32()}, SsaBranchHint::kLikely);
        const SsaValueId dg = b.LoadAt(gids, slot, SsaType::U32(), 4);
        b.BeginElse(in_if, std::array{dg});
        return b.EndIf(in_if, std::array{u32_max})[0];
      };
      SsaValueId gid32 = kInvalidSsaValue;
      if (has_nulls) {
        const SsaValueId is_kn = b.LoadBit(key_nulls, phys, 1, false, false);
        auto k_if = b.BeginIf("dk.k", is_kn, std::array{SsaType::U32()},
                              SsaBranchHint::kUnlikely);
        b.BeginElse(k_if, std::array{null_gid32});
        const SsaValueId nn_gid = lookup_key();
        gid32 = b.EndIf(k_if, std::array{nn_gid})[0];
      } else {
        gid32 = lookup_key();
      }
      b.StoreAt(tile_gids, lp.iv, gid32, alignof(uint32_t));
      b.StoreAt(tile_phys, lp.iv,
                b.Trunc(id_map ? lp.iv : phys, SsaType::U32()),
                alignof(uint32_t));
      b.EndLoop(lp, {});
    };

    auto emit_dense_phase1_null_split = [&](bool id_map) {
      const SsaValueId kn_ptr = dense_key_word(1);
      auto kn_if =
          b.BeginIf("dk.nn", b.IsNullPtr(kn_ptr), {}, SsaBranchHint::kLikely);
      emit_dense_phase1(id_map, /*has_nulls=*/false);
      b.BeginElse(kn_if);
      emit_dense_phase1(id_map, /*has_nulls=*/true);
      b.EndIf(kn_if);
    };

    auto id_if = b.BeginIf("ga.id", identity_rows);
    emit_dense_phase1_null_split(/*id_map=*/true);
    b.BeginElse(id_if);
    emit_dense_phase1_null_split(/*id_map=*/false);
    b.EndIf(id_if);

    const SsaValueId p2_off = load_off();
    const SsaValueId p2_base = b.Select(identity_rows, p2_off, b.ConstI64(0));
    const SsaValueId p2_col_scales =
        any_dec64 ? b.DescLoad(env.cold_ctx,
                               offsetof(Impl::GroupAggDenseColdCtx, col_scales),
                               SsaType::Ptr(env.dom_in))
                  : kInvalidSsaValue;
    if (hoist_all) cols.Hoist();
    auto p2 = b.BeginLoop(SsaRegionKind::kLoopVec, "dk.p2", b.ConstI64(0),
                          count, {}, 1);
    const SsaValueId ri = p2.iv;
    const SsaValueId logical =
        any_logical_spec ? b.Add(p2_off, ri) : kInvalidSsaValue;
    const SsaValueId phys =
        b.Add(p2_base,
              b.ZExt(b.LoadAt(tile_phys, ri, SsaType::U32(), alignof(uint32_t)),
                     SsaType::I64()));
    const SsaValueId gid =
        b.ZExt(b.LoadAt(tile_gids, ri, SsaType::U32(), alignof(uint32_t)),
               SsaType::I64());
    auto m_if = b.BeginIf("dk.miss",
                          b.ICmp(SsaCmpPred::kEq, gid, b.ConstI64(UINT32_MAX)),
                          {}, SsaBranchHint::kUnlikely);
    const SsaValueId miss_ok = b.CallInternal(
        dense_miss_helper_idx, std::array{env.cold_ctx, ri}, SsaType::Bool());
    auto mst =
        b.BeginIf("dk.mst", b.Not(miss_ok), {}, SsaBranchHint::kUnlikely);
    b.Return(ri);
    b.EndIf(mst);
    b.BeginElse(m_if);
    if (!emit_row_body(gid, phys, logical, ri, b.ConstI64(1),
                       b.ConstBool(false), kInvalidSsaValue, kInvalidSsaValue,
                       kInvalidSsaValue, p2_col_scales)) {
      return std::nullopt;
    }
    b.EndIf(m_if);
    b.EndLoop(p2, {});

    b.Return(count);
    return std::move(b).Finish();
  }

  // Non-tile-split loop over logical rows (`kEntry`/`kGen`/`kWeighted`).
  auto emit_main_loop = [&](SsaValueId id_flag) -> bool {
    const bool any_logical_spec =
        std::ranges::any_of(specs, [](const auto& s) { return s.logical; });
    const bool id_true = IsConstBool(b, id_flag, true);
    const bool id_false = IsConstBool(b, id_flag, false);
    // Wide non-hoisted `kEntry` loops iterate `iv` directly over
    // `[offset, offset + count)` with a frozen `gid_base = gids - 4*offset`
    // and non-zero `pf_end` empty bound `offset` so `offset`, `count`, and
    // `count - iv` do not occupy 3 extra live GPRs across the row body.
    const bool entry_id_iv = is_entry && (!hoist_all || any_dec64);
    const SsaValueId map_base =
        id_false ? b.Gep(mapping, offset, 4) : kInvalidSsaValue;
    const SsaValueId gid_base =
        entry_id_iv ? b.Gep(gids, b.Sub(b.ConstI64(0), offset), 4,
                            /*non_inbounds_freeze=*/true)
                    : kInvalidSsaValue;
    const SsaValueId iv_start =
        entry_id_iv ? b.DescLoad(desc, 4U * 8U, SsaType::I64()) : b.ConstI64(0);
    const SsaValueId row_end =
        entry_id_iv ? b.Add(iv_start, count) : kInvalidSsaValue;
    const SsaValueId pf_end =
        (entry_id_iv && can_pf != kInvalidSsaValue)
            ? b.Select(
                  b.And(can_pf, b.ICmp(SsaCmpPred::kULt, b.ConstI64(8), count)),
                  b.Sub(row_end, b.ConstI64(8)), iv_start)
            : kInvalidSsaValue;

    auto wh = b.BeginWhile(weighted ? "loop.w" : "loop", std::array{iv_start});
    const SsaValueId iv = wh.carried[0];
    b.BreakIf(entry_id_iv ? b.ICmp(SsaCmpPred::kUGe, iv, row_end)
                          : b.Not(b.ICmp(SsaCmpPred::kULt, iv, count)),
              std::array{iv});

    auto cur_i = [&]() {
      if (entry_id_iv) {
        return b.Sub(iv, b.DescLoad(desc, 4U * 8U, SsaType::I64()));
      }
      return iv;
    };
    const SsaValueId logical =
        entry_id_iv ? iv
                    : ((any_logical_spec || !id_false) ? b.Add(iv, offset)
                                                       : kInvalidSsaValue);
    SsaValueId physical = logical;
    if (id_false) {
      physical = phys_row(map_base, iv);
    } else if (!id_true) {
      auto rif = b.BeginIf("row", id_flag, std::array{SsaType::I64()});
      b.BeginElse(rif, std::array{logical});
      const SsaValueId pr = phys_row(mapping, logical);
      physical = b.EndIf(rif, std::array{pr})[0];
    }

    SsaValueId weight = b.ConstI64(1);
    SsaValueId step = b.ConstI64(1);
    SsaValueId failed = b.ConstBool(false);
    if (weighted) {
      weight = b.ZExt(b.LoadAt(weights, iv, SsaType::U32(), 4), SsaType::I64());
      step = b.Select(packed_runs, b.ConstI64(1), weight);
      failed = b.Or(b.ICmp(SsaCmpPred::kEq, weight, b.ConstI64(0)),
                    b.ICmp(SsaCmpPred::kULt, b.Sub(count, iv), step));
    }

    const SsaValueId compact_log =
        (!is_entry && !weighted && any_logical_spec)
            ? b.ICmp(SsaCmpPred::kNe,
                     b.And(b.DescLoad(desc, 5U * 8U, SsaType::I64()),
                           b.ConstI64(1)),
                     b.ConstI64(0))
            : kInvalidSsaValue;
    SsaValueId logical_row = logical;
    if (compact_log != kInvalidSsaValue) {
      auto cl_if = b.BeginIf("ga.cl", compact_log, std::array{SsaType::I64()});
      const SsaValueId lr = b.ZExt(
          b.LoadAt(mapping,
                   b.Add(logical,
                         b.ConstI64(static_cast<int64_t>(Impl::kSoaTileRows))),
                   SsaType::U32(), 4),
          SsaType::I64());
      b.BeginElse(cl_if, std::array{lr});
      logical_row = b.EndIf(cl_if, std::array{logical})[0];
    }

    SsaValueId gid = kInvalidSsaValue;
    const SsaValueId gid_src = entry_id_iv ? gid_base : gids;
    if (IsConstBool(b, is_single, false)) {
      gid = b.ZExt(b.LoadAt(gid_src, iv, SsaType::U32(), 4), SsaType::I64());
    } else {
      auto gif = b.BeginIf("gid", is_single, std::array{SsaType::I64()});
      b.BeginElse(gif, std::array{b.ConstI64(0)});
      const SsaValueId g =
          b.ZExt(b.LoadAt(gid_src, iv, SsaType::U32(), 4), SsaType::I64());
      gid = b.EndIf(gif, std::array{g})[0];
    }
    if (!emit_row_body(gid, physical, logical_row, cur_i(), weight, failed,
                       can_pf != kInvalidSsaValue ? iv : kInvalidSsaValue,
                       pf_end, gid_base)) {
      return false;
    }

    const auto wh_out = b.EndLoop(wh, std::array{b.Add(iv, step)});
    b.Return(entry_id_iv
                 ? b.Sub(wh_out[0], b.DescLoad(desc, 4U * 8U, SsaType::I64()))
                 : count);
    return true;
  };

  if (!is_entry && !weighted) {
    auto id_if = b.BeginIf("ga.id", identity_rows);
    if (!emit_main_loop(b.ConstBool(true))) return std::nullopt;
    b.BeginElse(id_if);
    if (!emit_main_loop(b.ConstBool(false))) return std::nullopt;
    b.EndIf(id_if);
  } else {
    if (!emit_main_loop(identity_rows)) return std::nullopt;
  }
  return std::move(b).Finish();
}

}  // namespace
#endif  // TINYLAMB_HAS_LLVM
#ifndef TINYLAMB_HAS_LLVM
optional<JitInt64Kernels> JitInt64Kernels::CompileGroupedAggStage(
    span<const JitGroupAggSpec>) {
  return std::nullopt;
}
optional<JitInt64Kernels> JitInt64Kernels::LookupGroupedAggStage(
    span<const JitGroupAggSpec>) {
  return std::nullopt;
}
#else
namespace {
string BuildGroupAggCacheKey(span<const JitGroupAggSpec> specs,
                             JitCompileTier tier, uint16_t prefer_w,
                             bool include_logical = true) {
  string key = (include_logical ? "GA;t=" : "GAE;t=") + Str(tier) +
               ";no=" + (IsJitOptDisabled() ? '1' : '0') +
               ";pw=" + static_cast<char>('0' + PreferWidthCacheTag(prefer_w)) +
               ";";
  key.reserve(specs.size() * 12 + 16);
  for (const auto& sp : specs) {
    key.append(Str(sp.kind) + ":" + Str(sp.meta_kind_byte) + ":" +
               (sp.nullable ? '1' : '0') +
               (include_logical ? (sp.logical ? '1' : '0') : 'X') +
               (sp.lazy_exact_f64 ? '1' : '0') + (sp.needs_count ? '1' : '0') +
               (sp.polymorphic ? '1' : '0') + (sp.needs_scale ? '1' : '0') +
               ';');
  }
  return key;
}
bool GroupAggEnableSingle(span<const JitGroupAggSpec> specs) noexcept {
  bool has_sum_double = false;
  size_t non_cs_count = 0;
  for (const auto& sp : specs) {
    if (sp.needs_scale) return false;
    has_sum_double |= sp.kind == Agg::kSumDouble;
    if (sp.kind != Agg::kCountStar) ++non_cs_count;
  }
  return non_cs_count <= 1 && (!has_sum_double || specs.size() == 1);
}
}  // namespace

void* JitInt64Kernels::Impl::EnsureGroupAggVariant(
    GroupAggVariant v, uint32_t soa_inline_mask) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kGroupAggVariantCount) return nullptr;
  using M = GroupAggMode;
  struct Info {
    const char* sym;
    M mode;
    bool uses_simd;
  };
  static constexpr array<Info, kGroupAggVariantCount> kInfo{{
      {"tinylamb_group_agg_exec", M::kEntry, false},
      {"tinylamb_group_agg_exec_weighted_cold", M::kWeighted, false},
      {"tinylamb_group_agg_exec_gen", M::kGen, false},
      {"tinylamb_group_agg_exec_single", M::kSingle, true},
      {"tinylamb_group_agg_dense", M::kDenseKey, false},
      {"tinylamb_group_agg_soa", M::kSoa, true},
      {"tinylamb_group_agg_soa_inl", M::kSoaInl, true},
      {"tinylamb_group_agg_dense_soa", M::kDenseSoa, true},
      {"tinylamb_group_agg_dense_soa_inl", M::kDenseSoaInl, true},
      {"tinylamb_group_agg_soa_sparse", M::kSoaSparse, true},
      {"tinylamb_group_agg_soa_inl_sparse", M::kSoaInlSparse, true},
      {"tinylamb_group_agg_dense_soa_sparse", M::kDenseSoaSparse, true},
      {"tinylamb_group_agg_dense_soa_inl_sparse", M::kDenseSoaInlSparse, true},
  }};
  const Info& info = kInfo[vidx];
  return EnsureCompiledSlot(
      group_agg_fns[vidx], group_agg_failed_epoch[vidx], group_agg_jits[vidx],
      group_agg_mu_, /*block_if_busy=*/true, /*check_budget_cancel=*/true,
      [&]() -> CompiledSlotResult<void*> {
        const span<const JitGroupAggSpec> specs(group_agg_specs.data(),
                                                group_agg_count);
        const unsigned simd_w = info.uses_simd ? group_agg_simd_w : 0U;
        auto compile_ga = [&]() -> CompiledModPtr {
          auto prog =
              BuildGroupedAggStageSsa(specs, info.sym, simd_w, info.mode,
                                      soa_inline_mask, group_agg_prefer_w);
          LambSsaOptOptions opt;
          opt.allow_stack_scratch = false;
          return prog ? CompileLambSsaProgram(*prog, tier, "tinylamb_group_agg",
                                              opt)
                      : nullptr;
        };
        bool exec_hit = false;
        CompiledModPtr handle =
            v == GroupAggVariant::kExec
                ? GroupAggExecCacheInst().GetOrCompile(
                      BuildGroupAggCacheKey(specs, tier, group_agg_prefer_w,
                                            /*include_logical=*/false),
                      compile_ga, kChargedBytesOf, &exec_hit)
                : compile_ga();
        if (!handle) return {};
        if (vidx >= static_cast<size_t>(GroupAggVariant::kSoaSparse)) {
          RecordSparseTouchedSoaStats(handle, 1);
        }
        void* fn = v == GroupAggVariant::kDense
                       ? reinterpret_cast<void*>(
                             handle->Lookup<GroupAggDenseFn>(info.sym))
                       : (vidx >= static_cast<size_t>(GroupAggVariant::kSoa)
                              ? reinterpret_cast<void*>(
                                    handle->Lookup<GroupAggSoaFn>(info.sym))
                              : reinterpret_cast<void*>(
                                    handle->Lookup<GroupAggFn>(info.sym)));
        if (fn == nullptr) return {nullptr, {}, 0, true};
        const size_t charged =
            v == GroupAggVariant::kExec ? 0 : handle->ChargedBytes();
        return {fn, std::move(handle), charged, false};
      },
      GroupAggCacheInst(), group_agg_cache_key, this, &compile_ms);
}

optional<JitInt64Kernels> JitInt64Kernels::LookupGroupedAggStage(
    span<const JitGroupAggSpec> specs) {
  if (specs.empty() || specs.size() > 32) {
    return std::nullopt;
  }
  const auto tier = ResolveJitCompileTier(JitCompileTier::kTierA);
  const uint16_t prefer_w = PreferJitVectorWidth();
  auto impl =
      GroupAggCacheInst().Lookup(BuildGroupAggCacheKey(specs, tier, prefer_w));
  return Impl::Wrap(std::move(impl), /*cache_hit=*/true);
}

optional<JitInt64Kernels> JitInt64Kernels::CompileGroupedAggStage(
    span<const JitGroupAggSpec> specs) {
  if (specs.empty() || specs.size() > 32) {
    return std::nullopt;
  }
  for (const auto& sp : specs) {
    if (static_cast<uint8_t>(sp.kind) > static_cast<uint8_t>(Agg::kMaxDouble) ||
        (sp.needs_scale && !IsDec64SumSpec(sp))) {
      return std::nullopt;
    }
  }
  const auto tier = ResolveJitCompileTier(JitCompileTier::kTierA);
  const uint16_t prefer_w = PreferJitVectorWidth();
  const string key = BuildGroupAggCacheKey(specs, tier, prefer_w);
  bool cache_hit = false;
  auto impl = GroupAggCacheInst().GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        vector<uint32_t> direct_exprs(specs.size(),
                                      StageAggBinding::kDirectInput);
        StageProgram stage = StageProgram::BuildReduce(
            nullptr, {}, direct_exprs, /*grouped=*/true);
        if (!stage.ValidFor(nullptr, {}, specs.size(), /*grouped=*/true) ||
            !std::ranges::all_of(stage.ops, [](const StageProgram::Op& op) {
              return StageProgram::IsLoopFusable(op.kind);
            })) {
          return nullptr;
        }
        const AggStateLayout layout = AggStateLayout::Build(specs);
        if (layout.record_bytes == 0 || layout.fields.size() != specs.size()) {
          return nullptr;
        }
        unsigned ga_simd_w = 0;
        if (tier != JitCompileTier::kTierD) {
          InitializeLlvm();
          if (const auto feats = TryGetHostTargetFeaturesLE())
            ga_simd_w = SimdLaneWidth64(*feats, prefer_w);
        }
        auto out = std::make_shared<Impl>();
        out->group_agg_cache_key = key;
        out->group_agg_simd_w = ga_simd_w;
        out->group_agg_prefer_w = prefer_w;
        out->group_agg_enable_single = GroupAggEnableSingle(specs);
        out->group_agg_layout = layout;
        out->group_agg_count = specs.size();
        size_t soa_stride = 0;
        for (const auto& sp : specs)
          soa_stride += Impl::SoaWordsForAgg(sp.kind);
        out->group_agg_soa_stride = soa_stride;
        out->group_agg_uses_two_sum =
            std::ranges::any_of(specs, &JitGroupAggSpec::lazy_exact_f64);
        std::copy(specs.begin(), specs.end(), out->group_agg_specs.begin());
        out->tier = tier;
        return out;
      },
      [](const KernelImplPtr&) { return size_t{0}; }, &cache_hit);
  return Impl::Wrap(std::move(impl), cache_hit);
}
#endif

namespace {
// Packs `(base_flags & 3)` together with `num_groups` (clamped to 62 bits) in
// `GroupAggDesc::flags` bits [2, 64) for L26 runtime working-set dispatch.
[[nodiscard]] uint64_t PackGroupAggFlags(uint64_t base_flags,
                                         size_t state_bytes,
                                         size_t record_bytes) noexcept {
  constexpr uint64_t kMaxPackedGroups = (uint64_t{1} << 62U) - 1U;
  const uint64_t num_groups =
      record_bytes > 0U
          ? std::min<uint64_t>(state_bytes / record_bytes, kMaxPackedGroups)
          : 0ULL;
  return (base_flags & 3ULL) | (num_groups << 2U);
}

struct SoaInspectResult {
  bool can_soa{true};
  bool any_mixed_lazy{false};
  uint32_t inline_mask{0};
  uint32_t mixed_mask{0};
};
template <typename SpecAt, typename W0Fn>
[[nodiscard]] SoaInspectResult InspectSoaGroupStates(
    const AggStateLayout& layout, size_t na, SpecAt&& spec_at,
    const uint8_t* state_buf, size_t num_groups, size_t count,
    const uint8_t* col_scales, bool check_tags, W0Fn&& pick_w0,
    uint64_t* w0_arr) noexcept {
  SoaInspectResult r;
  for (size_t a = 0; a < na && r.can_soa; ++a) {
    const JitGroupAggSpec& sp = spec_at(a);
    const auto& f = layout.fields[a];
    const bool is_dec64 = IsDec64SumSpec(sp);
    if (is_dec64 && count > 1'000'000'000'000'000'000ULL) {
      r.can_soa = false;
      break;
    }
    const uint8_t dec_sc = is_dec64 ? col_scales[a] : uint8_t{0};
    bool seen_exact = false, seen_inline = false;
    for (size_t g = 0; g < num_groups; ++g) {
      const uint8_t* rec = state_buf + g * layout.record_bytes;
      if (f.has_count) {
        const int64_t cnt = AggStateLayout::LoadI64(rec, f.count_offset);
        if (cnt < 0 || count > static_cast<size_t>(
                                   std::numeric_limits<int64_t>::max() - cnt)) {
          r.can_soa = false;
          break;
        }
      }
      if (is_dec64) {
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U &&
            (tag != kAggKindDec64 || rec[f.scale_offset] != dec_sc ||
             AbsInt128(AggStateLayout::LoadInt128(rec, f)) >=
                 kNumericSafePriorBound128)) {
          r.can_soa = false;
          break;
        }
      } else if (AggStateLayout::IsDoubleExtreme(sp.kind)) {
        const uint8_t tag = f.has_tag ? (rec[f.tag_offset] & kAggKindMask) : 0U;
        if ((check_tags && f.has_tag && tag != 0U &&
             tag != sp.meta_kind_byte) ||
            AggFieldSawNan(layout, f, rec)) {
          r.can_soa = false;
          break;
        }
      } else if (sp.kind == Agg::kSumDouble) {
        if (check_tags && f.has_tag) {
          const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
          if (tag != 0U && tag != 3U && tag != 5U) {
            r.can_soa = false;
            break;
          }
        }
        const bool is_exact = AggFieldIsExact(layout, f, sp, rec);
        seen_exact |= is_exact;
        seen_inline |= !is_exact;
      } else if (check_tags && f.has_tag && ReadsAggValue(sp.kind)) {
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U && tag != sp.meta_kind_byte) {
          r.can_soa = false;
          break;
        }
      }
    }
    if (r.can_soa && sp.kind == Agg::kSumDouble) {
      if (seen_exact && seen_inline) {
        r.any_mixed_lazy = true;
        r.mixed_mask |= (uint32_t{1} << a);
      } else if (seen_exact) {
        w0_arr[a] = pick_w0(a);
      } else {
        r.inline_mask |= (uint32_t{1} << a);
      }
    }
  }
  return r;
}
[[nodiscard]] uint64_t PickSoaW0(const int64_t* vals, const uint64_t* nulls,
                                 size_t offset, size_t count) noexcept {
  const int32_t w0 = AutoPickW0FromDirect(vals, nulls, nullptr, count, offset);
  return w0 >= 0 ? U64(w0) : 31ULL;
}

void AggFieldPromoteExact(const AggStateLayout& layout, const AggFieldLayout& f,
                          uint8_t* rec, ExactF64Sum* dst) noexcept {
  std::memcpy(rec + f.value_offset, &dst, sizeof(dst));
  if (f.has_tag) {
    rec[f.tag_offset] = 5U;
    return;
  }
  if (f.needs_non_empty_bit) {
    AggStateLayout::SetBit(rec, layout.non_empty_offset, f.non_empty_bit);
  }
  if (f.has_exact_bit) {
    AggStateLayout::SetBit(rec, layout.exact_offset, f.exact_bit);
  }
  if (f.has_nan_bit) {
    AggStateLayout::ClearBit(rec, layout.nan_offset, f.nan_bit);
  }
}

enum class RowApplyResult : uint8_t { kApplied, kBail, kOom };

// 2-phase row-atomic update for a single logical row `idx` in `[0, args.count)`
// (respecting `args.mapping` and `spec.logical`). When `args.alloc_exact_sums`
// is non-null, lazily promotes `kSumDouble` fields needing `ExactF64Sum`
// (inexact TwoSum or non-finite input) in one all-or-nothing callback before
// mutating `rec`. When `require_promotion` is true, returns `kBail` without
// mutating `rec` if no `kSumDouble` field needed promotion.
[[nodiscard]] RowApplyResult ApplyGroupedAggRow(
    const AggStateLayout& layout, span<const JitGroupAggSpec> specs,
    const JitInt64Kernels::GroupedAggStageArgs& args, size_t idx,
    bool is_dense_key, uint64_t eff_span, uint32_t eff_miss_cap,
    uint32_t fixed_gid, bool require_promotion,
    bool* promoted_any = nullptr) noexcept {
  const size_t logical_row = args.offset + idx;
  const size_t phys_row =
      args.mapping != nullptr ? size_t{args.mapping[logical_row]} : logical_row;
  uint32_t gid = fixed_gid;
  if (gid == UINT32_MAX) {
    if (is_dense_key) {
      if (BitmapBit(args.dense_key_nulls, phys_row)) {
        gid = args.dense_null_gid;
      } else {
        const uint64_t koff =
            U64(args.dense_keys[phys_row]) - U64(args.dense_base);
        gid = koff < eff_span ? args.dense_gids[koff] : UINT32_MAX;
      }
      if (gid == UINT32_MAX) {
        if (!require_promotion && idx <= UINT16_MAX && eff_miss_cap > 0 &&
            args.miss_count != nullptr && *args.miss_count < eff_miss_cap) {
          args.miss_rows[(*args.miss_count)++] = static_cast<uint16_t>(idx);
          return RowApplyResult::kApplied;
        }
        return RowApplyResult::kBail;
      }
    } else {
      gid = args.gids != nullptr ? args.gids[idx] : 0U;
    }
  }
  const size_t na = specs.size();
  // Uninitialized stack scratch; Phase 1 writes every active `[0, na)` /
  // `[0, need_promote)` slot before Phase 1.5/2 reads it (avoids ~900 B of
  // per-row zeroing on narrow aggregate lists).
  array<double, 32> cand_f;
  array<uint8_t, 32> row_valid;
  array<uint8_t, 32> row_is_exact;
  array<uint8_t, 32> row_promote;
  array<uint8_t, 32> row_was_empty;
  array<uint8_t, 32> promote_list;
  size_t need_promote = 0;
  uint8_t* rec = args.state_buf + size_t{gid} * layout.record_bytes;
  // Phase 1: validate all fallible transitions before mutating `rec`.
  for (size_t a = 0; a < na; ++a) {
    const auto& spec = specs[a];
    const auto& f = layout.fields[a];
    const size_t row = spec.logical ? logical_row : phys_row;
    const uint64_t* nulls =
        args.col_nulls != nullptr ? args.col_nulls[a] : nullptr;
    const bool valid = !(spec.nullable && spec.kind != Agg::kCountStar &&
                         BitmapBit(nulls, row));
    row_valid[a] = valid ? 1U : 0U;
    if (!valid) continue;
    int64_t cnt = 0;
    if (f.has_count) {
      cnt = AggStateLayout::LoadI64(rec, f.count_offset);
      if (cnt == std::numeric_limits<int64_t>::max()) {
        return RowApplyResult::kBail;
      }
    }
    if (IsDec64SumSpec(spec)) {
      if (args.col_scales == nullptr) return RowApplyResult::kBail;
      const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
      if (tag != 0U &&
          (tag != kAggKindDec64 || rec[f.scale_offset] != args.col_scales[a])) {
        return RowApplyResult::kBail;
      }
      const platform::Int128 prior = tag == kAggKindDec64
                                         ? AggStateLayout::LoadInt128(rec, f)
                                         : platform::Int128{0};
      platform::Int128 next = 0;
      if (__builtin_add_overflow(
              prior, static_cast<platform::Int128>(args.col_vals[a][row]),
              &next) ||
          AbsInt128(next) >= kNumericUnscaledBound128) {
        return RowApplyResult::kBail;
      }
    } else if (AggStateLayout::IsDoubleExtreme(spec.kind)) {
      if (f.has_tag && spec.meta_kind_byte != 0U) {
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U && tag != spec.meta_kind_byte) {
          return RowApplyResult::kBail;
        }
      }
      if (AggFieldSawNan(layout, f, rec) ||
          std::isnan(std::bit_cast<double>(args.col_vals[a][row]))) {
        return RowApplyResult::kBail;
      }
    } else if (spec.kind == Agg::kSumDouble) {
      if (f.has_tag) {
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U && tag != 3U && tag != 5U) return RowApplyResult::kBail;
      }
      const bool is_exact = AggFieldIsExact(layout, f, spec, rec);
      row_is_exact[a] = is_exact ? 1U : 0U;
      if (!is_exact) {
        const bool is_empty = AggFieldIsEmpty(
            layout, f, rec, static_cast<uint64_t>(cnt), /*have_count=*/true);
        const double x = std::bit_cast<double>(args.col_vals[a][row]);
        const double cur =
            std::bit_cast<double>(AggStateLayout::LoadI64(rec, f.value_offset));
        const double sum = cur + x;
        const double bb = sum - cur;
        const double err = (cur - (sum - bb)) + (x - bb);
        const double cand = is_empty ? x : sum;
        if (std::isfinite(cand) && (is_empty || err == 0.0)) {
          row_promote[a] = 0U;
          cand_f[a] = cand;
        } else {
          if (args.alloc_exact_sums == nullptr) return RowApplyResult::kBail;
          row_promote[a] = 1U;
          row_was_empty[a] = is_empty ? 1U : 0U;
          promote_list[need_promote++] = static_cast<uint8_t>(a);
        }
      }
    } else if (ReadsAggValue(spec.kind) && f.has_tag &&
               spec.meta_kind_byte != 0U) {
      const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
      if (tag != 0U && tag != spec.meta_kind_byte) {
        return RowApplyResult::kBail;
      }
    }
  }
  if (require_promotion && need_promote == 0U) return RowApplyResult::kBail;
  // Phase 1.5: allocate and seed promoted ExactF64Sum slots before mutating.
  array<ExactF64Sum*, 32> fresh;
  if (need_promote > 0U) {
    if (!args.alloc_exact_sums(args.alloc_exact_sums_ctx, need_promote,
                               fresh.data())) {
      return RowApplyResult::kBail;
    }
    for (size_t p = 0; p < need_promote; ++p) {
      if (fresh[p] == nullptr) return RowApplyResult::kBail;
    }
    for (size_t p = 0; p < need_promote; ++p) {
      const size_t a = promote_list[p];
      const auto& f = layout.fields[a];
      const size_t row = specs[a].logical ? logical_row : phys_row;
      if (row_was_empty[a] == 0U) {
        const uint64_t prior_bits =
            U64(AggStateLayout::LoadI64(rec, f.value_offset));
        if (ExactF64Sum::TryAddBits(fresh[p], prior_bits, 1) == 0) {
          return RowApplyResult::kOom;
        }
      }
      if (ExactF64Sum::TryAddBits(fresh[p], U64(args.col_vals[a][row]), 1) ==
          0) {
        return RowApplyResult::kOom;
      }
    }
  }
  // Phase 2: commit all validated updates for row `idx`.
  size_t promote_idx = 0;
  for (size_t a = 0; a < na; ++a) {
    if (row_valid[a] == 0U) continue;
    const auto& spec = specs[a];
    const auto& f = layout.fields[a];
    const size_t row = spec.logical ? logical_row : phys_row;
    int64_t old_cnt = 0;
    if (f.has_count) {
      old_cnt = AggStateLayout::LoadI64(rec, f.count_offset);
      AggStateLayout::StoreI64(rec, f.count_offset, old_cnt + 1);
    }
    if (!ReadsAggValue(spec.kind)) continue;
    const bool first = AggFieldIsEmpty(
        layout, f, rec, static_cast<uint64_t>(old_cnt), /*have_count=*/true);
    if (spec.kind == Agg::kSumDouble) {
      if (row_is_exact[a] != 0U) {
        ExactF64Sum* dst = nullptr;
        std::memcpy(&dst, rec + f.value_offset, sizeof(dst));
        if (dst == nullptr ||
            ExactF64Sum::TryAddBits(dst, U64(args.col_vals[a][row]), 1) == 0) {
          return RowApplyResult::kOom;
        }
        AggFieldMarkNonEmpty(layout, f, rec);
      } else if (row_promote[a] != 0U) {
        AggFieldPromoteExact(layout, f, rec, fresh[promote_idx++]);
        if (promoted_any != nullptr) *promoted_any = true;
      } else {
        AggFieldStoreInlineSum(layout, f, rec,
                               std::bit_cast<int64_t>(cand_f[a]));
      }
      continue;
    }
    AggFieldMergeSumOrExtreme(f, spec.kind, rec, first, args.col_vals[a][row]);
    if (IsDec64SumSpec(spec) && first) rec[f.scale_offset] = args.col_scales[a];
    AggFieldMarkSeen(layout, f, spec.meta_kind_byte, rec, first);
  }
  return RowApplyResult::kApplied;
}

// 2-phase row-atomic exact fallback for low/mid-NDV SoA tiles (inline-lazy
// promotion prefix, dense miss tiles, K5b OOW / NaN / Int64-overflow tiles).
// Returns processed row count in `[0, max_rows]`, or `SIZE_MAX` on OOM.
[[nodiscard]] size_t RunGroupedAggExactRowFallback(
    const AggStateLayout& layout, span<const JitGroupAggSpec> specs,
    const JitInt64Kernels::GroupedAggStageArgs& args, size_t start_pos,
    size_t max_rows, bool is_dense_key, uint64_t eff_span,
    uint32_t eff_miss_cap, bool* promoted_any = nullptr) noexcept {
  for (size_t k = 0; k < max_rows; ++k) {
    const RowApplyResult res =
        ApplyGroupedAggRow(layout, specs, args, start_pos + k, is_dense_key,
                           eff_span, eff_miss_cap, /*fixed_gid=*/UINT32_MAX,
                           /*require_promotion=*/false, promoted_any);
    if (res == RowApplyResult::kOom) return SIZE_MAX;
    if (res == RowApplyResult::kBail) return k;
  }
  return max_rows;
}

// Flushes out-of-window / subnormal / NaN / +/-Inf K5b lanes for a tile whose
// in-window lanes, counts, and non-K5b aggregates were already committed by
// `BuildGroupedAggSoaSsa` (`touched_meta[kSoaOowFlagWordOff]`).
[[nodiscard]] bool FlushSoaOowLanes(
    const AggStateLayout& layout, span<const JitGroupAggSpec> specs,
    const JitInt64Kernels::GroupedAggStageArgs& args, size_t pos, size_t chunk,
    bool is_dense_req, const uint32_t* tile_gids,
    const uint64_t* w0_arr) noexcept {
  const uint32_t* gids = is_dense_req ? tile_gids : (args.gids + pos);
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    if (spec.kind != Agg::kSumDouble) continue;
    const auto& f = layout.fields[a];
    const int64_t base_exp = (static_cast<int64_t>(w0_arr[a]) << 5) + 1;
    const int64_t* vals = args.col_vals[a];
    const uint64_t* nulls = (spec.nullable && args.col_nulls != nullptr)
                                ? args.col_nulls[a]
                                : nullptr;
    for (size_t i = 0; i < chunk; ++i) {
      const size_t row = args.offset + pos + i;
      if (nulls != nullptr && BitmapBit(nulls, row)) continue;
      const uint64_t raw = U64(vals[row]);
      if ((raw & 0x7FFFFFFFFFFFFFFFULL) == 0ULL) continue;
      const uint64_t exp = (raw >> 52U) & 0x7FFULL;
      const uint64_t rel = exp - static_cast<uint64_t>(base_exp);
      if (rel <= 63ULL) continue;
      uint8_t* rec = args.state_buf + size_t{gids[i]} * layout.record_bytes;
      ExactF64Sum* dst = nullptr;
      std::memcpy(&dst, rec + f.value_offset, sizeof(dst));
      if (dst == nullptr || ExactF64Sum::TryAddBits(dst, raw, 1) == 0) {
        return false;
      }
    }
  }
  return true;
}

}  // namespace

size_t JitInt64Kernels::RunGroupedAggStage(
    const GroupedAggStageArgs& args) const noexcept {
  const auto reset_miss = [&]() noexcept {
    if (args.dense_keys != nullptr && args.miss_count != nullptr) {
      *args.miss_count = 0;
    }
  };
  const auto fail = [&]() noexcept {
    reset_miss();
    return size_t{0};
  };
  if (args.count == 0 || !impl_ || impl_->group_agg_count == 0 ||
      args.state_buf == nullptr ||
      (args.state_bytes > 0 &&
       args.state_bytes < impl_->group_agg_layout.record_bytes)) {
    return fail();
  }
  // A cached kernel can run on a different worker than the compiler.
  // Reject before the first commit so scalar replay starts at row zero.
  if (impl_->group_agg_uses_two_sum && !ExactF64Sum::CanUseTwoSum()) {
    return fail();
  }
  const auto specs =
      span(impl_->group_agg_specs.data(), impl_->group_agg_count);
  for (size_t a = 0; a < specs.size(); ++a) {
    if (IsDec64SumSpec(specs[a]) &&
        (args.col_scales == nullptr ||
         args.col_scales[a] > Numeric128::kMaxScale)) {
      return fail();
    }
  }
  auto resolve_fn = [&](Impl::GroupAggVariant v,
                        uint32_t inl_mask = 0) noexcept -> void* {
    const auto idx = static_cast<size_t>(v);
    if (void* fn = impl_->group_agg_fns[idx].load(kAcq)) {
      return fn;
    }
#ifdef TINYLAMB_HAS_LLVM
    return impl_->EnsureGroupAggVariant(v, inl_mask);
#else
    (void)inl_mask;
    return nullptr;
#endif
  };
  auto record_exec = [&](Impl::GroupAggVariant v, size_t rows) noexcept {
#ifdef TINYLAMB_HAS_LLVM
    const auto idx = static_cast<size_t>(v);
    if (impl_->group_agg_jits[idx]) {
      impl_->group_agg_jits[idx]->RecordExecution(rows);
    }
#else
    (void)v;
    (void)rows;
#endif
  };
  // D5 + F1: Low/Mid-NDV SoA Vectorized GroupAgg (`1 <= G <= 256`, Tiny-NDV
  // `G <= W` SSA vector-register promotion, Mid-NDV L1 SoA arrays, and inline
  // SIMD `DenseKey` `HT.upsert_hit`).
  const AggStateLayout& layout = impl_->group_agg_layout;
  const bool is_dense_req = args.dense_keys != nullptr;
  const bool valid_dense_req =
      is_dense_req && args.gids == nullptr && args.multiplicities == nullptr &&
      args.dense_gids != nullptr && args.dense_span > 0;
  const bool valid_gid_req =
      !is_dense_req && args.gids != nullptr && args.multiplicities == nullptr;
  if (impl_->tier != JitCompileTier::kTierD && impl_->group_agg_simd_w >= 2U &&
      args.mapping == nullptr && (valid_dense_req || valid_gid_req) &&
      args.state_bytes >= layout.record_bytes &&
      (args.state_bytes % layout.record_bytes) == 0) {
    const size_t num_groups = args.state_bytes / layout.record_bytes;
    if (num_groups >= 1U && num_groups <= Impl::kSoaMaxGroups &&
        impl_->group_agg_soa_stride > 0U &&
        num_groups * impl_->group_agg_soa_stride <= Impl::kSoaScratchWords) {
      const uint64_t eff_span =
          is_dense_req ? ClampDenseSpan(args.dense_base, args.dense_span)
                       : 0ULL;
      const uint32_t eff_miss_cap =
          is_dense_req
              ? EffMissCap(args.miss_rows, args.miss_count, args.miss_cap)
              : 0U;
      alignas(64) array<uint64_t, 32> w0_arr{};
      const SoaInspectResult insp = InspectSoaGroupStates(
          layout, specs.size(),
          [&](size_t a) -> const auto& { return specs[a]; }, args.state_buf,
          num_groups, args.count, args.col_scales, /*check_tags=*/false,
          [&](size_t a) {
            return PickSoaW0(args.col_vals[a],
                             specs[a].nullable ? args.col_nulls[a] : nullptr,
                             args.offset, args.count);
          },
          w0_arr.data());
      const bool can_soa = insp.can_soa;
      const bool any_mixed_lazy = insp.any_mixed_lazy;
      const uint32_t inline_mask = insp.inline_mask;
      if (can_soa && any_mixed_lazy) {
        // Transiently mixed inline/exact groups (e.g. first ~6 rows while
        // promoting to ExactF64Sum*): handle via exact row fallback without
        // compiling `kExec` / `kDense`. When `alloc_exact_sums` is supplied,
        // promote inline and cover the entire batch in one call.
        reset_miss();
        const size_t fb_limit =
            args.alloc_exact_sums != nullptr
                ? args.count
                : std::min<size_t>(args.count, Impl::kSoaTileRows);
        return RunGroupedAggExactRowFallback(layout, specs, args, 0, fb_limit,
                                             is_dense_req, eff_span,
                                             eff_miss_cap);
      }
      if (can_soa) {
        reset_miss();
        size_t pos = 0;
        uint32_t target_inl_mask = 0;
        bool use_row_fallback = false;
        auto can_switch_to_k5b = [&](size_t from_pos) {
          const SoaInspectResult post = InspectSoaGroupStates(
              layout, specs.size(),
              [&](size_t a) -> const auto& { return specs[a]; }, args.state_buf,
              num_groups, args.count - from_pos, args.col_scales,
              /*check_tags=*/false,
              [&](size_t a) {
                return PickSoaW0(args.col_vals[a],
                                 specs[a].nullable && args.col_nulls != nullptr
                                     ? args.col_nulls[a]
                                     : nullptr,
                                 args.offset + from_pos, args.count - from_pos);
              },
              w0_arr.data());
          return post.can_soa && !post.any_mixed_lazy && post.inline_mask == 0U;
        };
        if (inline_mask != 0U) {
          auto& mask_slot =
              is_dense_req ? impl_->dense_soa_inl_mask : impl_->soa_inl_mask;
          uint32_t compiled_mask = mask_slot.load(kAcq);
          bool probe_promoted = false;
          if (compiled_mask == 0U) {
            // Probe up to 64 rows before compiling `kSoaInl`: non-exact decimal
            // inputs fail TwoSum within a few rows and promote to
            // `ExactF64Sum*` so only the K5b variant is ever compiled; exact
            // doubles confirm `inline_mask` and specialize directly to it.
            const size_t probe_len = std::min<size_t>(args.count, 64U);
            const size_t probe_done = RunGroupedAggExactRowFallback(
                layout, specs, args, 0, probe_len, is_dense_req, eff_span,
                eff_miss_cap, &probe_promoted);
            if (probe_done == SIZE_MAX) return SIZE_MAX;
            if (probe_done < probe_len || probe_done == args.count) {
              return probe_done;
            }
            pos = probe_done;
            if (probe_promoted) {
              // At least one group promoted to ExactF64Sum*; do not latch
              // `kSoaInl`. If all groups are now exact, enter K5b `kSoa`.
              if (can_switch_to_k5b(pos)) {
                target_inl_mask = 0;
              } else {
                use_row_fallback = true;
              }
            } else {
              compiled_mask = CasInlineMask(mask_slot, inline_mask);
            }
          }
          if (!probe_promoted) {
            if (compiled_mask != inline_mask) {
              use_row_fallback = true;
            } else {
              target_inl_mask = compiled_mask;
            }
          }
        }
        if (use_row_fallback) {
          const size_t fb_len =
              args.alloc_exact_sums != nullptr
                  ? (args.count - pos)
                  : std::min<size_t>(args.count - pos, Impl::kSoaTileRows);
          const size_t fb = RunGroupedAggExactRowFallback(
              layout, specs, args, pos, fb_len, is_dense_req, eff_span,
              eff_miss_cap);
          if (fb == SIZE_MAX) return SIZE_MAX;
          return pos + fb;
        }
        const bool use_sparse = num_groups > Impl::kSoaSparseMinGroups;
        auto select_soa_var = [&](uint32_t inl_mask) {
          return is_dense_req
                     ? (inl_mask != 0U
                            ? (use_sparse
                                   ? Impl::GroupAggVariant::kDenseSoaInlSparse
                                   : Impl::GroupAggVariant::kDenseSoaInl)
                            : (use_sparse
                                   ? Impl::GroupAggVariant::kDenseSoaSparse
                                   : Impl::GroupAggVariant::kDenseSoa))
                     : (inl_mask != 0U
                            ? (use_sparse ? Impl::GroupAggVariant::kSoaInlSparse
                                          : Impl::GroupAggVariant::kSoaInl)
                            : (use_sparse ? Impl::GroupAggVariant::kSoaSparse
                                          : Impl::GroupAggVariant::kSoa));
        };
        Impl::GroupAggVariant soa_var = select_soa_var(target_inl_mask);
        auto soa_fn = reinterpret_cast<Impl::GroupAggSoaFn>(
            resolve_fn(soa_var, target_inl_mask));
        if (soa_fn != nullptr) {
          alignas(64) array<int64_t, Impl::kSoaScratchWords> soa_buf{};
          alignas(64) array<uint32_t, Impl::kSoaTileRows> tile_gids{};
          alignas(64) array<uint64_t, Impl::kSoaMetaAllocWords> touched_meta{};
          while (pos < args.count) {
            const size_t chunk =
                std::min<size_t>(args.count - pos, Impl::kSoaTileRows);
            touched_meta[Impl::kSoaOowFlagWordOff] = 0;
            const Impl::GroupAggSoaDesc desc{
                .values = args.col_vals,
                .nulls = args.col_nulls,
                .offset = U64(args.offset + pos),
                .num_groups = U64(num_groups),
                .soa_buf = soa_buf.data(),
                .w0_per_agg = w0_arr.data(),
                .tile_gids = is_dense_req ? tile_gids.data() : nullptr,
                .dense_keys = args.dense_keys,
                .dense_key_nulls = args.dense_key_nulls,
                .dense_base = args.dense_base,
                .dense_span = eff_span,
                .dense_null_gid = uint64_t{args.dense_null_gid},
                .col_scales = args.col_scales,
                .touched_meta = touched_meta.data(),
            };
            record_exec(soa_var, chunk);
            const uint32_t* arg0 =
                is_dense_req ? args.dense_gids : (args.gids + pos);
            const uint64_t done =
                CallJit(soa_fn, arg0, U64(chunk), &desc, args.state_buf);
            if (done == UINT64_MAX) return SIZE_MAX;
            if (done == chunk) {
              if (touched_meta[Impl::kSoaOowFlagWordOff] != 0ULL &&
                  !FlushSoaOowLanes(layout, specs, args, pos, chunk,
                                    is_dense_req, tile_gids.data(),
                                    w0_arr.data())) {
                return SIZE_MAX;
              }
              pos += chunk;
              continue;
            }
            pos += static_cast<size_t>(done);
            // Exact replay of the failing tile (dense miss, K5b OOW,
            // TwoSum promotion, NaN, or i64 overflow).
            const size_t fb_len = chunk - static_cast<size_t>(done);
            bool fb_promoted = false;
            const size_t fb = RunGroupedAggExactRowFallback(
                layout, specs, args, pos, fb_len, is_dense_req, eff_span,
                eff_miss_cap, &fb_promoted);
            if (fb == SIZE_MAX) return SIZE_MAX;
            pos += fb;
            if (fb < fb_len) return pos;
            if (fb_promoted && target_inl_mask != 0U) {
              // If every group is now promoted to ExactF64Sum*, switch to K5b
              // SoA instead of finishing the rest of the batch in row fallback.
              if (pos < args.count && can_switch_to_k5b(pos)) {
                target_inl_mask = 0;
                soa_var = select_soa_var(0);
                soa_fn =
                    reinterpret_cast<Impl::GroupAggSoaFn>(resolve_fn(soa_var));
                if (soa_fn != nullptr) continue;
              }
              break;
            }
          }
          if (pos < args.count) {
            const size_t rem = RunGroupedAggExactRowFallback(
                layout, specs, args, pos, args.count - pos, is_dense_req,
                eff_span, eff_miss_cap);
            if (rem == SIZE_MAX) return SIZE_MAX;
            pos += rem;
          }
          return pos;
        }
        if (pos > 0) return pos;
      }
    }
  }
  const auto num_lazy =
      static_cast<size_t>(std::ranges::count_if(specs, [](const auto& s) {
        return s.kind == JitStageAggKind::kSumDouble && s.lazy_exact_f64;
      }));
  const bool need_undo = [&] {
    if (args.multiplicities != nullptr || specs.size() <= 4U) return false;
    size_t col_ptrs = 0;
    for (const auto& s : specs) {
      if (IsDec64SumSpec(s)) return false;
      col_ptrs += size_t{s.nullable && s.kind != JitStageAggKind::kCountStar} +
                  size_t{s.kind != JitStageAggKind::kCountStar &&
                         s.kind != JitStageAggKind::kCountExpr};
    }
    return num_lazy > 0U && num_lazy <= Impl::kMaxTileLazySums &&
           col_ptrs >= 3U;
  }();
  // Runs one tile and returns its committed prefix. A `tile_split_lazy` kernel
  // rolls the whole tile back when a lazy SUM must be promoted; replay only the
  // rows before the reported one so a promotion costs O(#lazy sums) calls
  // instead of one call per preceding row.
  auto call_undo_tile = [&](Impl::GroupAggFn f, Impl::GroupAggVariant var,
                            const uint32_t* gids, size_t rows,
                            const Impl::GroupAggDesc& desc) -> uint64_t {
    uint64_t* const fail_row = desc.undo_buf != nullptr
                                   ? desc.undo_buf + Impl::kLazyUndoFailWord
                                   : nullptr;
    for (;;) {
      if (fail_row != nullptr) *fail_row = 0;
      record_exec(var, rows);
      const uint64_t d = CallJit(f, gids, U64(rows), &desc, args.state_buf);
      if (d != 0 || fail_row == nullptr || *fail_row == 0) return d;
      rows = static_cast<size_t>(*fail_row);
    }
  };
  if (args.dense_keys != nullptr) {
    if (args.gids != nullptr || args.multiplicities != nullptr ||
        (args.dense_span > 0 && args.dense_gids == nullptr)) {
      reset_miss();
      return 0;
    }
    const uint64_t eff_span = ClampDenseSpan(args.dense_base, args.dense_span);
    const uint32_t eff_miss_cap =
        EffMissCap(args.miss_rows, args.miss_count, args.miss_cap);
    if (impl_->tier == JitCompileTier::kTierD &&
        !CheckGroupAggDenseDisjoint(impl_->group_agg_layout, specs, args,
                                    eff_span, eff_miss_cap)) {
      return 0;
    }
    if (specs.size() > 4U) {
      // Wide dense-key lists (>4 aggs): resolve dense gids into an L1-resident
      // tile (mirroring `kDenseSoa`) and delegate hits to `kExec`/`kGen` so
      // `dense_*`, `key_nulls`, and `miss_*` do not spill wide agg loops.
      // When any spec is `logical` and `offset + count <= UINT32_MAX`, pack
      // physical indices in `tile_rows[0..kTile)` and logical indices in
      // `tile_rows[kTile..2*kTile)` with `flags |= 1` (`compact_logical` in
      // `kGen`) so scattered hits run in ONE JIT call instead of per-run.
      const bool any_logical =
          std::ranges::any_of(specs, &JitGroupAggSpec::logical);
      const bool u32_logical = args.count <= UINT32_MAX &&
                               args.offset <= size_t{UINT32_MAX} - args.count;
      const bool by_runs =
          !u32_logical && (any_logical || args.mapping == nullptr);
      // A row needing scalar fallback (TwoSum promotion, ...) is handed back
      // through `miss_rows` like an unseen key so the tile continues past it.
      // DOUBLE MIN/MAX keep the first-seen zero sign and must stay in row
      // order; the per-tile cap bounds how long a group waits for promotion.
      // When `alloc_exact_sums` is supplied, promote in place in exact row
      // order instead of deferring promotions into `miss_rows`.
      const bool promote_inline =
          num_lazy > 0U && args.alloc_exact_sums != nullptr;
      const bool defer_fallback =
          !promote_inline &&
          std::ranges::none_of(specs, [](const JitGroupAggSpec& s) {
            return AggStateLayout::IsDoubleExtreme(s.kind);
          });
      // `[0]` = slots in use, then tile rows (see `GroupAggDesc::fallback`).
      array<uint64_t, 1U + Impl::kMaxFallbackRows> fallback;
      fallback[0] = 0;
      reset_miss();
      constexpr size_t kTile = Impl::kSoaTileRows;
      const size_t tile_cap = need_undo ? Impl::kLazyUndoRows : kTile;
      alignas(64) array<uint32_t, kTile> tile_gids{};
      alignas(64) array<uint32_t, kTile * 2U> tile_rows;
      array<size_t, kTile> tile_orig{};
      array<size_t, kTile> tile_miss{};
      alignas(64) array<uint64_t, Impl::kLazyUndoBufWords> undo_buf;
      alignas(64) array<uint8_t, Impl::kGroupAggAmacScratchBytes> amac_scratch;
      const uint64_t pf_flag =
          args.state_bytes > TileSizingOptions::kDefaultL2PerCoreBytes ? 2ULL
                                                                       : 0ULL;
      const uint64_t packed_flags =
          PackGroupAggFlags(pf_flag, args.state_bytes, layout.record_bytes);
      size_t pos = 0;
      uint32_t total_miss = 0;
      while (pos < args.count) {
        const size_t chunk = std::min<size_t>(args.count - pos, tile_cap);
        size_t n_hit = 0;
        size_t n_miss = 0;
        size_t stop_local = chunk;
        for (size_t j = 0; j < chunk; ++j) {
          const size_t orig = pos + j;
          const size_t phys = args.mapping != nullptr
                                  ? size_t{args.mapping[args.offset + orig]}
                                  : (args.offset + orig);
          uint32_t gid = UINT32_MAX;
          if (args.dense_key_nulls != nullptr &&
              ((args.dense_key_nulls[phys >> 6U] >> (phys & 63U)) & 1U) != 0U) {
            gid = args.dense_null_gid;
          } else {
            const uint64_t off = U64(args.dense_keys[phys]) - args.dense_base;
            if (off < eff_span) gid = args.dense_gids[off];
          }
          if (gid == UINT32_MAX) {
            if (total_miss + n_miss >= eff_miss_cap || orig > 65535U) {
              stop_local = j;
              break;
            }
            tile_miss[n_miss++] = orig;
          } else {
            tile_gids[n_hit] = gid;
            if (!by_runs) {
              tile_rows[n_hit] = static_cast<uint32_t>(phys);
              if (any_logical) {
                tile_rows[kTile + n_hit] =
                    static_cast<uint32_t>(args.offset + orig);
              }
            }
            tile_orig[n_hit] = orig;
            ++n_hit;
          }
        }
        const bool compact = !by_runs && n_miss > 0;
        const uint64_t call_flags =
            packed_flags | ((compact && any_logical) ? 1ULL : 0ULL);
        const Impl::GroupAggVariant var = compact || args.mapping != nullptr
                                              ? Impl::GroupAggVariant::kGen
                                              : Impl::GroupAggVariant::kExec;
        auto fn = n_hit > 0
                      ? reinterpret_cast<Impl::GroupAggFn>(resolve_fn(var))
                      : nullptr;
        size_t done_hits = 0;
        const size_t fallback_room =
            (defer_fallback && pos + chunk <= size_t{UINT16_MAX} + 1U)
                ? std::min<size_t>(Impl::kMaxFallbackRows,
                                   eff_miss_cap - total_miss - n_miss)
                : 0U;
        const size_t fallback_begin = Impl::kMaxFallbackRows - fallback_room;
        fallback[0] = fallback_begin;
        while (fn != nullptr && done_hits < n_hit) {
          const size_t first = tile_orig[done_hits];
          size_t len = n_hit - done_hits;
          if (by_runs) {
            len = 1;
            while (done_hits + len < n_hit &&
                   tile_orig[done_hits + len] == first + len) {
              ++len;
            }
          }
          const Impl::GroupAggDesc desc{
              .values = args.col_vals,
              .nulls = args.col_nulls,
              .mapping = compact ? tile_rows.data() : args.mapping,
              .weights = nullptr,
              // Kernels read `mapping[offset + i]` for the hit at `gids[i]`.
              .offset = U64(compact ? done_hits : args.offset + first),
              .flags = call_flags,
              .col_scales = args.col_scales,
              .undo_buf = need_undo ? undo_buf.data() : nullptr,
              .fallback = fallback.data(),
              .amac_scratch = amac_scratch.data(),
          };
          const size_t run_begin = done_hits;
          const size_t queued = fallback[0];
          const uint64_t d =
              call_undo_tile(fn, var, tile_gids.data() + done_hits, len, desc);
          if (d == UINT64_MAX) return SIZE_MAX;
          done_hits += static_cast<size_t>(d);
          for (size_t f = queued; f < fallback[0]; ++f)
            fallback[1U + f] = tile_orig[run_begin + fallback[1U + f]];
          if (d == len) continue;
          if (promote_inline) {
            const RowApplyResult res = ApplyGroupedAggRow(
                layout, specs, args, tile_orig[done_hits],
                /*is_dense_key=*/false, /*eff_span=*/0ULL, /*eff_miss_cap=*/0U,
                /*fixed_gid=*/tile_gids[done_hits], /*require_promotion=*/true);
            if (res == RowApplyResult::kOom) return SIZE_MAX;
            if (res == RowApplyResult::kApplied) {
              ++done_hits;
              continue;
            }
            break;
          }
          if (fallback[0] == Impl::kMaxFallbackRows) break;
          fallback[++fallback[0]] = tile_orig[done_hits++];
        }
        const size_t stop_orig =
            done_hits < n_hit ? tile_orig[done_hits] : (pos + stop_local);
        for (size_t m = 0; m < n_miss && tile_miss[m] < stop_orig; ++m) {
          args.miss_rows[total_miss++] = static_cast<uint16_t>(tile_miss[m]);
        }
        for (size_t f = fallback_begin; f < fallback[0]; ++f) {
          args.miss_rows[total_miss++] =
              static_cast<uint16_t>(fallback[1U + f]);
        }
        if (args.miss_count != nullptr) *args.miss_count = total_miss;
        pos = stop_orig;
        if (done_hits < n_hit || stop_local < chunk) break;
      }
      return pos;
    }
    auto dense_fn = reinterpret_cast<Impl::GroupAggDenseFn>(
        resolve_fn(Impl::GroupAggVariant::kDense));
    if (dense_fn == nullptr) {
      reset_miss();
      return 0;
    }
    reset_miss();
    // First half holds `tile_gids`, second half holds `tile_phys`.
    alignas(64) array<uint32_t, Impl::kDenseTileRows * 2U> tile_buf;
    const bool promote_inline =
        num_lazy > 0U && args.alloc_exact_sums != nullptr;
    size_t pos = 0;
    uint32_t total_miss = 0;
    while (pos < args.count) {
      const bool can_record_miss = eff_miss_cap > 0 && pos <= UINT16_MAX;
      const size_t chunk = std::min<size_t>(
          args.count - pos,
          can_record_miss ? std::min<size_t>(Impl::kDenseTileRows,
                                             size_t{UINT16_MAX} + 1U - pos)
                          : Impl::kDenseTileRows);
      uint32_t iter_miss = 0;
      const Impl::GroupAggDenseHotDesc hot_desc{
          .values = args.col_vals,
          .nulls = args.col_nulls,
          .mapping = args.mapping,
          .offset = U64(args.offset + pos),
          .dense_keys = args.dense_keys,
          .dense_key_nulls = args.dense_key_nulls,
          .dense_base = args.dense_base,
          .dense_span = eff_span,
      };
      const Impl::GroupAggDenseColdCtx cold_ctx{
          .miss_rows =
              can_record_miss ? (args.miss_rows + total_miss) : nullptr,
          .miss_count = can_record_miss ? &iter_miss : nullptr,
          .miss_cap =
              can_record_miss ? uint64_t{eff_miss_cap - total_miss} : 0ULL,
          .dense_null_gid = uint64_t{args.dense_null_gid},
          .col_scales = args.col_scales,
      };
      record_exec(Impl::GroupAggVariant::kDense, chunk);
      const uint64_t d =
          CallJit(dense_fn, args.dense_gids, U64(chunk), &hot_desc, &cold_ctx,
                  args.state_buf, tile_buf.data());
      if (d == UINT64_MAX) return SIZE_MAX;
      for (uint32_t m = 0; m < iter_miss; ++m) {
        args.miss_rows[total_miss + m] =
            static_cast<uint16_t>(size_t{args.miss_rows[total_miss + m]} + pos);
      }
      total_miss += iter_miss;
      if (args.miss_count != nullptr) *args.miss_count = total_miss;
      pos += static_cast<size_t>(d);
      if (d < chunk) {
        if (!promote_inline) return pos;
        const RowApplyResult res = ApplyGroupedAggRow(
            layout, specs, args, pos, /*is_dense_key=*/true, eff_span,
            /*eff_miss_cap=*/0U, /*fixed_gid=*/UINT32_MAX,
            /*require_promotion=*/true);
        if (res == RowApplyResult::kOom) return SIZE_MAX;
        if (res != RowApplyResult::kApplied) return pos;
        ++pos;
      }
    }
    return pos;
  }
  if (impl_->tier == JitCompileTier::kTierD &&
      !CheckGroupAggDisjoint(impl_->group_agg_layout, specs, args.gids,
                             args.count, args.col_vals, args.col_nulls,
                             args.state_buf, args.mapping, args.offset,
                             args.multiplicities, args.encoding)) {
    return 0;
  }
  const uint64_t pf_flag =
      args.state_bytes > TileSizingOptions::kDefaultL2PerCoreBytes ? 2ULL
                                                                   : 0ULL;
  const uint64_t enc_flag =
      args.multiplicities != nullptr ? U64(args.encoding) : 0ULL;
  const uint64_t flags = PackGroupAggFlags(enc_flag | pf_flag, args.state_bytes,
                                           layout.record_bytes);
  Impl::GroupAggVariant variant = Impl::GroupAggVariant::kExec;
  if (args.multiplicities != nullptr) {
    variant = Impl::GroupAggVariant::kWeighted;
  } else if (args.gids == nullptr && args.mapping == nullptr &&
             impl_->group_agg_enable_single) {
    variant = Impl::GroupAggVariant::kSingle;
  } else if (args.mapping != nullptr || args.gids == nullptr) {
    variant = Impl::GroupAggVariant::kGen;
  }
  auto fn = reinterpret_cast<Impl::GroupAggFn>(resolve_fn(variant));
  if (fn == nullptr) {
    reset_miss();
    return 0;
  }
  alignas(64) array<uint64_t, Impl::kLazyUndoBufWords> undo_buf;
  uint64_t* const undo_ptr = need_undo ? undo_buf.data() : nullptr;
  const bool can_promote_inline = num_lazy > 0U &&
                                  args.alloc_exact_sums != nullptr &&
                                  args.multiplicities == nullptr;
  auto try_promote_row = [&](Impl::GroupAggVariant var,
                             size_t idx) noexcept -> RowApplyResult {
    if (!can_promote_inline || var == Impl::GroupAggVariant::kSingle) {
      return RowApplyResult::kBail;
    }
    return ApplyGroupedAggRow(layout, specs, args, idx, /*is_dense_key=*/false,
                              /*eff_span=*/0ULL, /*eff_miss_cap=*/0U,
                              /*fixed_gid=*/UINT32_MAX,
                              /*require_promotion=*/true);
  };
  auto run_non_dense = [&](Impl::GroupAggFn f, Impl::GroupAggVariant var,
                           size_t start, size_t total) -> uint64_t {
    alignas(64) array<uint8_t, Impl::kGroupAggAmacScratchBytes> amac_scratch;
    if (undo_ptr == nullptr || (var != Impl::GroupAggVariant::kExec &&
                                var != Impl::GroupAggVariant::kGen)) {
      record_exec(var, total);
      // Row-atomic kernels (`row_atomic_lazy`) index `gids` without a test.
      static constexpr array<uint32_t, 1024> kZeroGids{};
      const bool zero_gids = args.gids == nullptr &&
                             var == Impl::GroupAggVariant::kGen &&
                             num_lazy > Impl::kMaxTileLazySums;
      size_t pos = 0;
      while (pos < total) {
        const size_t chunk =
            zero_gids ? std::min(total - pos, kZeroGids.size()) : (total - pos);
        const Impl::GroupAggDesc d{args.col_vals,
                                   args.col_nulls,
                                   args.mapping,
                                   args.multiplicities,
                                   U64(args.offset + start + pos),
                                   flags,
                                   args.col_scales,
                                   nullptr,
                                   nullptr,
                                   amac_scratch.data()};
        const uint32_t* g = zero_gids              ? kZeroGids.data()
                            : args.gids != nullptr ? (args.gids + start + pos)
                                                   : nullptr;
        const uint64_t cd = CallJit(f, g, U64(chunk), &d, args.state_buf);
        if (cd == UINT64_MAX) return cd;
        pos += static_cast<size_t>(cd);
        if (cd < chunk) {
          const RowApplyResult res = try_promote_row(var, start + pos);
          if (res == RowApplyResult::kOom) return UINT64_MAX;
          if (res != RowApplyResult::kApplied) return U64(pos);
          ++pos;
        }
      }
      return U64(pos);
    }
    size_t pos = 0;
    while (pos < total) {
      const size_t chunk = std::min<size_t>(total - pos, Impl::kLazyUndoRows);
      const Impl::GroupAggDesc d{args.col_vals,
                                 args.col_nulls,
                                 args.mapping,
                                 args.multiplicities,
                                 U64(args.offset + start + pos),
                                 flags,
                                 args.col_scales,
                                 undo_ptr,
                                 nullptr,
                                 amac_scratch.data()};
      const uint32_t* g =
          args.gids != nullptr ? (args.gids + start + pos) : nullptr;
      const uint64_t cd = call_undo_tile(f, var, g, chunk, d);
      if (cd == UINT64_MAX) return UINT64_MAX;
      pos += static_cast<size_t>(cd);
      if (cd < chunk) {
        const RowApplyResult res = try_promote_row(var, start + pos);
        if (res == RowApplyResult::kOom) return UINT64_MAX;
        if (res != RowApplyResult::kApplied) break;
        ++pos;
      }
    }
    return U64(pos);
  };
  const uint64_t done = run_non_dense(fn, variant, 0, args.count);
  if (variant == Impl::GroupAggVariant::kSingle && done != UINT64_MAX &&
      done < args.count) {
    auto gen_fn = reinterpret_cast<Impl::GroupAggFn>(
        resolve_fn(Impl::GroupAggVariant::kGen));
    if (gen_fn == nullptr) {
      return static_cast<size_t>(done);
    }
    const size_t rem = args.count - static_cast<size_t>(done);
    const uint64_t rem_done = run_non_dense(gen_fn, Impl::GroupAggVariant::kGen,
                                            static_cast<size_t>(done), rem);
    return rem_done == UINT64_MAX ? SIZE_MAX
                                  : static_cast<size_t>(done + rem_done);
  }
  return static_cast<size_t>(done);
}

const AggStateLayout& JitInt64Kernels::AggLayout() const noexcept {
  static const AggStateLayout kEmpty{};
  return impl_ ? impl_->group_agg_layout : kEmpty;
}

#ifdef TINYLAMB_HAS_LLVM
namespace {

size_t FusedTileWordsFor(size_t num_keys, size_t num_star_steps,
                         bool is_hash_var, bool any_sum_double) noexcept {
  const bool split_star_p0 =
      num_star_steps >= 2U || (num_star_steps == 1U && is_hash_var &&
                               (num_keys != 1U || any_sum_double));
  const bool split_hash_p1 =
      is_hash_var && (num_star_steps == 0U || split_star_p0);
  const size_t tile_planes = (split_star_p0 ? 3U : 2U) + num_star_steps +
                             (split_hash_p1 ? (4U + 2U * num_keys) : 0U);
  return JitInt64Kernels::Impl::kFusedTileRows * tile_planes;
}

}  // namespace
#endif

size_t JitInt64Kernels::FusedGroupedAggTileWords(bool is_dense) const noexcept {
#ifndef TINYLAMB_HAS_LLVM
  (void)is_dense;
  return 0;
#else
  if (!impl_ || !impl_->is_fused_grouped ||
      impl_->tier == JitCompileTier::kTierD) {
    return 0;
  }
  const bool any_sum_double =
      std::ranges::any_of(impl_->reduce_aggs, [](const StageAggBinding& ab) {
        return ab.spec.kind == JitStageAggKind::kSumDouble;
      });
  return FusedTileWordsFor(impl_->fused_group_keys.size(),
                           impl_->fused_star_steps.size(), !is_dense,
                           any_sum_double);
#endif
}

size_t JitInt64Kernels::RunFusedGroupedAggStage(
    const FusedGroupedAggArgs& args) const noexcept {
  auto reset_miss = [&]() noexcept {
    if (args.miss_count != nullptr) *args.miss_count = 0U;
    if (args.out_step_hits != nullptr) {
      std::fill_n(args.out_step_hits, args.num_star_steps, uint64_t{0});
    }
    if (args.out_step_null_rej != nullptr) {
      std::fill_n(args.out_step_null_rej, args.num_star_steps, uint64_t{0});
    }
  };
  reset_miss();
#ifndef TINYLAMB_HAS_LLVM
  (void)args;
  return 0;
#else
  if (!impl_ || !impl_->is_fused_grouped ||
      impl_->tier == JitCompileTier::kTierD || args.count == 0 ||
      args.count > Impl::kSoaTileRows || args.state_buf == nullptr ||
      args.num_groups == 0 || args.num_groups > Impl::kSoaMaxGroups ||
      impl_->fused_soa_stride == 0 ||
      args.num_groups * impl_->fused_soa_stride > Impl::kSoaScratchWords) {
    return 0;
  }
  const auto& keys = impl_->fused_group_keys;
  const auto& aggs = impl_->reduce_aggs;
  const auto& star_specs = impl_->fused_star_steps;
  const AggStateLayout& layout = impl_->group_agg_layout;
  if (args.num_star_steps != star_specs.size()) return 0;
  if (!star_specs.empty()) {
    if (args.star_steps == nullptr) return 0;
    for (size_t s = 0; s < star_specs.size(); ++s) {
      const auto& sp = star_specs[s];
      const auto& rt = args.star_steps[s];
      if (rt.keys == nullptr) return 0;
      if (sp.layout != StageProgram::HtLayout::kSingleton &&
          rt.table_ptr == nullptr) {
        return 0;
      }
      if (sp.layout == StageProgram::HtLayout::kFlatAoS16 &&
          (rt.param0 & (rt.param0 + 1ULL)) != 0ULL) {
        return 0;
      }
    }
  }
  if (impl_->reduce_expr_count > 0 && args.expr_inputs == nullptr &&
      args.expr_literals == nullptr) {
    return 0;
  }
  if (!impl_->e16_slot_eqs.empty()) {
    const int64_t* eq_lits =
        (!impl_->filtered && impl_->reduce_expr_count > 0 &&
         args.expr_literals != nullptr)
            ? args.expr_literals[0]
            : nullptr;
    if (eq_lits == nullptr ||
        std::ranges::any_of(impl_->e16_slot_eqs, [&](const auto& p) {
          return eq_lits[p.first] != eq_lits[p.second];
        })) {
      return 0;
    }
  }
  if (args.is_dense) {
    if (keys.size() != 1U || keys[0].is_double || args.dense_gids == nullptr ||
        args.dense_span == 0) {
      return 0;
    }
  } else {
    if (args.buckets == nullptr || args.bucket_mask == 0 ||
        (args.bucket_mask & (args.bucket_mask + 1ULL)) != 0ULL ||
        args.stored_keys == nullptr || args.stored_key_nulls == nullptr) {
      return 0;
    }
  }
  for (size_t k = 0; k < keys.size(); ++k) {
    if (keys[k].expr_index == StageGroupKeyBinding::kDirectInput) {
      if (args.direct_key_vals == nullptr ||
          args.direct_key_vals[k] == nullptr ||
          (keys[k].nullable && args.direct_key_nulls == nullptr)) {
        return 0;
      }
    }
  }
  for (size_t a = 0; a < aggs.size(); ++a) {
    const auto& sp = aggs[a].spec;
    if (IsDec64SumSpec(sp) &&
        (args.agg_col_scales == nullptr ||
         args.agg_col_scales[a] > Numeric128::kMaxScale)) {
      return 0;
    }
    if (aggs[a].expr_index == StageAggBinding::kDirectInput) {
      if (ReadsAggValue(sp.kind) && (args.direct_agg_vals == nullptr ||
                                     args.direct_agg_vals[a] == nullptr)) {
        return 0;
      }
      if (sp.nullable && sp.kind != Agg::kCountStar &&
          args.direct_agg_nulls == nullptr) {
        return 0;
      }
    }
  }
  if (impl_->group_agg_uses_two_sum && !ExactF64Sum::CanUseTwoSum()) {
    return 0;
  }
  alignas(64) array<uint64_t, kMaxReduceStageAggs> w0_arr{};
  auto pick_w0 = [&](size_t a) {
    return (aggs[a].expr_index == StageAggBinding::kDirectInput &&
            args.selection == nullptr && star_specs.empty())
               ? PickSoaW0(
                     args.direct_agg_vals[a],
                     aggs[a].spec.nullable ? args.direct_agg_nulls[a] : nullptr,
                     0, args.count)
               : 31ULL;
  };
  const SoaInspectResult insp = InspectSoaGroupStates(
      layout, aggs.size(),
      [&](size_t a) -> const auto& { return aggs[a].spec; }, args.state_buf,
      args.num_groups, args.count, args.agg_col_scales, /*check_tags=*/true,
      pick_w0, w0_arr.data());
  if (!insp.can_soa) return 0;
  if (insp.any_mixed_lazy && args.alloc_exact_sums == nullptr) return 0;
  uint32_t target_inl_mask = 0;
  uint32_t promote_mask = insp.mixed_mask;
  if (insp.inline_mask != 0U) {
    auto& mask_slot = impl_->fused_group_inl_mask[args.is_dense ? 1U : 0U];
    uint32_t compiled = mask_slot.load(kAcq);
    if (compiled == 0U) compiled = CasInlineMask(mask_slot, insp.inline_mask);
    if (compiled != insp.inline_mask) {
      if (args.alloc_exact_sums == nullptr) return 0;
      promote_mask |= insp.inline_mask;
    } else {
      target_inl_mask = compiled;
    }
  }
  if (promote_mask != 0U) {
    for (size_t a = 0; a < aggs.size(); ++a) {
      if ((promote_mask & (uint32_t{1} << a)) != 0U) {
        w0_arr[a] = pick_w0(a);
      }
    }
  }
  bool all_nonnull = true;
  if (impl_->recipe) {
    for (size_t e = 0; e < impl_->reduce_expr_count && all_nonnull; ++e) {
      if (args.expr_inputs == nullptr || args.expr_inputs[e] == nullptr) {
        continue;
      }
      const uint32_t ni = impl_->recipe->programs[e].num_inputs;
      for (uint32_t s = 0; s < ni; ++s) {
        if (args.expr_inputs[e][s].nulls != nullptr) {
          all_nonnull = false;
          break;
        }
      }
    }
  }
  for (size_t k = 0; k < keys.size() && all_nonnull; ++k) {
    if (keys[k].expr_index == StageGroupKeyBinding::kDirectInput &&
        keys[k].nullable && args.direct_key_nulls[k] != nullptr) {
      all_nonnull = false;
    }
  }
  for (size_t a = 0; a < aggs.size() && all_nonnull; ++a) {
    if (aggs[a].expr_index == StageAggBinding::kDirectInput &&
        aggs[a].spec.nullable && aggs[a].spec.kind != Agg::kCountStar &&
        args.direct_agg_nulls[a] != nullptr) {
      all_nonnull = false;
    }
  }
  for (size_t s = 0; s < star_specs.size() && all_nonnull; ++s) {
    if (star_specs[s].key_nullable && args.star_steps[s].key_nulls != nullptr) {
      all_nonnull = false;
    }
  }
  if (all_nonnull && args.selection != nullptr && !star_specs.empty()) {
    for (size_t i = 0; i < args.count; ++i) {
      if (args.selection[i] == kNullRowIndex) {
        all_nonnull = false;
        break;
      }
    }
  }
  const uint8_t var_idx =
      static_cast<uint8_t>((all_nonnull ? 4U : 0U) | (args.is_dense ? 2U : 0U) |
                           (target_inl_mask != 0U ? 1U : 0U));
  const auto var = static_cast<Impl::FusedGroupAggVariant>(var_idx);
  const size_t vidx = static_cast<size_t>(var);
  Impl::FusedGroupAggFn fn = impl_->fused_group_fns[vidx].load(kAcq);
  if (fn == nullptr) {
    fn = impl_->EnsureFusedGroupAggFn(var, target_inl_mask);
    if (fn == nullptr) return 0;
  }
  if (impl_->fused_group_jits[vidx]) {
    impl_->fused_group_jits[vidx]->RecordExecution(args.count);
  }
  const size_t stride = impl_->fused_soa_stride;
  alignas(64) array<uint64_t, Impl::kSoaScratchWords> soa_buf;
  std::memset(soa_buf.data(), 0, args.num_groups * stride * sizeof(uint64_t));
  array<SoaAggSlot, kMaxReduceStageAggs> slots{};
  const SoaSlotLayout sl = BuildSoaAggSlots(
      aggs.size(), [&](size_t a) -> const auto& { return aggs[a].spec; },
      target_inl_mask, slots.data());
  if (sl.num_inl > 0U) {
    for (size_t g = 0; g < args.num_groups; ++g) {
      uint64_t* p = soa_buf.data() + g * stride;
      const uint8_t* rec = args.state_buf + g * layout.record_bytes;
      for (size_t a = 0; a < aggs.size(); ++a) {
        if (!slots[a].inline_sum) continue;
        const auto& f = layout.fields[a];
        p[slots[a].off] =
            AggFieldIsEmpty(layout, f, rec)
                ? 0x8000000000000000ULL
                : U64(AggStateLayout::LoadI64(rec, f.value_offset));
      }
    }
  }
  const uint32_t eff_miss_cap =
      EffMissCap(args.miss_rows, args.miss_count, args.miss_cap);
  const Impl::FusedMissDesc miss_desc{
      .rows = eff_miss_cap > 0 ? args.miss_rows : nullptr,
      .count = eff_miss_cap > 0 ? args.miss_count : nullptr,
      .cap = uint64_t{eff_miss_cap},
  };
  const Impl::FusedTableDesc table_desc{
      .dense_gids = args.dense_gids,
      .dense_base = args.dense_base,
      .dense_span = args.dense_gids != nullptr
                        ? ClampDenseSpan(args.dense_base, args.dense_span)
                        : 0ULL,
      .dense_null_gid = uint64_t{args.dense_null_gid},
      .buckets = args.buckets,
      .bucket_mask = args.bucket_mask,
      .stored_keys = args.stored_keys,
      .stored_key_nulls = args.stored_key_nulls,
  };
  const Impl::FusedGroupAggHotDesc hot_desc{
      .expr_inputs = args.expr_inputs,
      .expr_literals = args.expr_literals,
      .direct_key_vals = args.direct_key_vals,
      .direct_key_nulls = args.direct_key_nulls,
      .direct_agg_vals = args.direct_agg_vals,
      .direct_agg_nulls = args.direct_agg_nulls,
      .agg_col_scales = args.agg_col_scales,
      .selection = args.selection,
      .table = &table_desc,
      .w0_per_agg = w0_arr.data(),
      .star_steps = star_specs.empty() ? nullptr : args.star_steps,
  };
  const Impl::FusedGroupAggColdCtx cold_ctx{
      .miss = eff_miss_cap > 0 ? &miss_desc : nullptr,
      .out_step_hits = star_specs.empty() ? nullptr : args.out_step_hits,
      .out_step_null_rej =
          star_specs.empty() ? nullptr : args.out_step_null_rej,
  };
  const bool is_hash_var = (vidx & 2U) == 0U;
  const bool any_sum_double =
      std::ranges::any_of(aggs, [](const StageAggBinding& ab) {
        return ab.spec.kind == JitStageAggKind::kSumDouble;
      });
  const size_t tile_words = FusedTileWordsFor(keys.size(), star_specs.size(),
                                              is_hash_var, any_sum_double);
  struct alignas(64) TileLine {
    uint32_t w[16];
  };
  static_assert(sizeof(TileLine) == 64 && alignof(TileLine) == 64);
  alignas(64) array<uint32_t, Impl::kFusedTileRows * 2U> inline_tile_buf;
  std::unique_ptr<TileLine[]> heap_tile_buf;
  uint32_t* tile_buf = nullptr;
  if (args.tile_scratch != nullptr && args.tile_scratch_words >= tile_words &&
      (reinterpret_cast<uintptr_t>(args.tile_scratch) % 64U) == 0U) {
    tile_buf = args.tile_scratch;
  } else if (tile_words <= inline_tile_buf.size()) {
    tile_buf = inline_tile_buf.data();
  } else {
    try {
      heap_tile_buf =
          std::make_unique_for_overwrite<TileLine[]>((tile_words + 15U) / 16U);
    } catch (const std::bad_alloc&) {
      reset_miss();
      return SIZE_MAX;
    }
    tile_buf = heap_tile_buf.get()->w;
  }
  const uint64_t done = CallJit(fn, &hot_desc, &cold_ctx, soa_buf.data(),
                                tile_buf, U64(args.count));
  if (done != U64(args.count)) {
    reset_miss();
    return 0;
  }
  array<ExactF64Sum*, 256> inline_promoted{};
  vector<ExactF64Sum*> heap_promoted;
  ExactF64Sum** promoted = nullptr;
  if (promote_mask != 0U) {
    size_t need = 0;
    for (size_t g = 0; g < args.num_groups; ++g) {
      const uint64_t* scratch = soa_buf.data() + g * stride;
      const uint8_t* rec = args.state_buf + g * layout.record_bytes;
      for (size_t a = 0; a < aggs.size(); ++a) {
        if ((promote_mask & (uint32_t{1} << a)) == 0U) continue;
        const uint64_t rows =
            scratch[slots[a].off + slots[a].count_word] & UINT32_MAX;
        if (rows > 0ULL &&
            !AggFieldIsExact(layout, layout.fields[a], aggs[a].spec, rec)) {
          ++need;
        }
      }
    }
    if (need > 0U) {
      if (need <= inline_promoted.size()) {
        promoted = inline_promoted.data();
      } else {
        try {
          heap_promoted.resize(need, nullptr);
        } catch (const std::bad_alloc&) {
          reset_miss();
          return SIZE_MAX;
        }
        promoted = heap_promoted.data();
      }
      if (!args.alloc_exact_sums(args.alloc_exact_sums_ctx, need, promoted)) {
        reset_miss();
        return 0;
      }
      size_t pi = 0;
      for (size_t g = 0; g < args.num_groups; ++g) {
        const uint64_t* scratch = soa_buf.data() + g * stride;
        const uint8_t* rec = args.state_buf + g * layout.record_bytes;
        for (size_t a = 0; a < aggs.size(); ++a) {
          if ((promote_mask & (uint32_t{1} << a)) == 0U) continue;
          const auto& f = layout.fields[a];
          const uint64_t rows =
              scratch[slots[a].off + slots[a].count_word] & UINT32_MAX;
          if (rows == 0ULL || AggFieldIsExact(layout, f, aggs[a].spec, rec)) {
            continue;
          }
          ExactF64Sum* dst = promoted[pi++];
          if (dst == nullptr) {
            reset_miss();
            return 0;
          }
          if (!AggFieldIsEmpty(layout, f, rec)) {
            const uint64_t prior_bits =
                U64(AggStateLayout::LoadI64(rec, f.value_offset));
            if (ExactF64Sum::TryAddBits(dst, prior_bits, 1) == 0) {
              reset_miss();
              return SIZE_MAX;
            }
          }
        }
      }
    }
  }
  size_t promote_idx = 0;
  for (size_t g = 0; g < args.num_groups; ++g) {
    const uint64_t* scratch = soa_buf.data() + g * stride;
    uint8_t* rec = args.state_buf + g * layout.record_bytes;
    for (size_t a = 0; a < aggs.size(); ++a) {
      const auto& sp = aggs[a].spec;
      const auto& f = layout.fields[a];
      const uint64_t* w = scratch + slots[a].off;
      const uint64_t meta = w[slots[a].count_word];
      const uint64_t rows = slots[a].window_sum ? (meta & UINT32_MAX) : meta;
      uint64_t prior_count = 0;
      if (f.has_count) {
        prior_count = U64(AggStateLayout::LoadI64(rec, f.count_offset));
        AggStateLayout::StoreI64(rec, f.count_offset,
                                 static_cast<int64_t>(prior_count + rows));
      }
      if (!ReadsAggValue(sp.kind) || rows == 0ULL) continue;
      if (slots[a].inline_sum) {
        AggFieldStoreInlineSum(layout, f, rec, static_cast<int64_t>(w[0]));
      } else if (slots[a].window_sum) {
        const auto flags = static_cast<uint8_t>(
            ExactF64Sum::kFlagSeen |
            ((meta >> 32) != 0ULL ? ExactF64Sum::kFlagNonNegativeZero : 0U));
        ExactF64Sum* dst = nullptr;
        if ((promote_mask & (uint32_t{1} << a)) != 0U &&
            !AggFieldIsExact(layout, f, sp, rec)) {
          dst = promoted[promote_idx++];
          AggFieldPromoteExact(layout, f, rec, dst);
        } else {
          std::memcpy(&dst, rec + f.value_offset, sizeof(dst));
        }
        if (!ExactF64Sum::TryAddWindow3(dst, static_cast<int>(w0_arr[a]),
                                        static_cast<int64_t>(w[0]),
                                        static_cast<int64_t>(w[1]),
                                        static_cast<int64_t>(w[2]), flags)) {
          return SIZE_MAX;
        }
        AggFieldMarkNonEmpty(layout, f, rec);
      } else {
        const bool first =
            AggFieldIsEmpty(layout, f, rec, prior_count, /*have_count=*/true);
        const bool is_sum = sp.kind == Agg::kSumInt64;
        platform::Int128 delta = 0;
        if (is_sum) std::memcpy(&delta, w, sizeof(delta));
        AggFieldMergeSumOrExtreme(f, sp.kind, rec, first,
                                  static_cast<int64_t>(w[0]), delta, is_sum);
        if (IsDec64SumSpec(sp) && first)
          rec[f.scale_offset] = args.agg_col_scales[a];
        AggFieldMarkSeen(layout, f, sp.meta_kind_byte, rec, first);
      }
    }
  }
  return args.count;
#endif
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
