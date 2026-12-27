/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "expression/jit_internal.hpp"
#include "expression/lamb_ssa.hpp"
#include "expression/lamb_ssa_codegen.hpp"

namespace tinylamb {
using namespace jit_detail;

#ifdef TINYLAMB_HAS_LLVM
namespace jit_detail {
namespace {

using LK = LambScalar::Kind;
using DK = LambScalar::DerivedKind;
using BO = BinaryOperation;
using UO = UnaryOperation;
using SF = ScalarFunctionId;
using VT = ValueType;
using FS = FactStrength;
using Agg = JitStageAggKind;

// ---------------------------------------------------------------------------
// Shared LambSSA Value & Control Helpers
// ---------------------------------------------------------------------------

inline SsaValueId EmitIfElse1(LambSsaBuilder& b, SsaValueId cond,
                              std::string tag, SsaType ty,
                              const std::function<SsaValueId()>& then_fn,
                              const std::function<SsaValueId()>& else_fn,
                              SsaBranchHint hint = SsaBranchHint::kNone) {
  const std::array<SsaType, 1> rts{ty};
  auto ih = b.BeginIf(std::move(tag), cond, rts, hint);
  const SsaValueId tv = then_fn();
  const std::array<SsaValueId, 1> tyields{tv};
  b.BeginElse(ih, tyields);
  const SsaValueId fv = else_fn();
  const std::array<SsaValueId, 1> fyields{fv};
  return b.EndIf(ih, fyields)[0];
}

inline void EmitIfThen(LambSsaBuilder& b, SsaValueId cond, std::string tag,
                       const std::function<void()>& body_fn,
                       SsaBranchHint hint = SsaBranchHint::kNone) {
  auto ih = b.BeginIf(std::move(tag), cond, {}, hint);
  body_fn();
  b.EndIf(ih);
}

inline void EmitBailIf(LambSsaBuilder& b, SsaValueId cond,
                       SsaValueId bail_ret) {
  const SsaValueId scalar_cond =
      b.Program().insts[cond].type.IsVector() ? b.ReduceOr(cond) : cond;
  const std::array<SsaValueId, 2> ops{scalar_cond, bail_ret};
  (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(), ops);
}

inline SsaValueId EmitConstI128(LambSsaBuilder& b, platform::UInt128 v) {
  const uint64_t lo = static_cast<uint64_t>(v);
  const uint64_t hi = static_cast<uint64_t>(v >> 64U);
  if (hi == 0ULL && lo <= static_cast<uint64_t>(INT64_MAX)) {
    return b.ConstI(SsaType::I128(), static_cast<int64_t>(lo));
  }
  return b.Or(
      b.Shl(b.ZExt(b.ConstI64(std::bit_cast<int64_t>(hi)), SsaType::I128()),
            b.ConstI(SsaType::I128(), 64)),
      b.ZExt(b.ConstI64(std::bit_cast<int64_t>(lo)), SsaType::I128()));
}

inline SsaValueId EmitPackI128(LambSsaBuilder& b, SsaValueId lo, SsaValueId hi,
                               bool sext_hi = false) {
  const SsaValueId h =
      sext_hi ? b.SExt(hi, SsaType::I128()) : b.ZExt(hi, SsaType::I128());
  return b.Or(b.Shl(h, b.ConstI(SsaType::I128(), 64)),
              b.ZExt(lo, SsaType::I128()));
}

inline std::pair<SsaValueId, SsaValueId> EmitUnpackI128(LambSsaBuilder& b,
                                                        SsaValueId v) {
  return {b.Trunc(v, SsaType::I64()),
          b.Trunc(b.LShr(v, b.ConstI(SsaType::I128(), 64)), SsaType::I64())};
}

inline bool IsConstBoolValue(const LambSsaProgram& p, SsaValueId v,
                             bool expected) noexcept {
  if (v == kInvalidSsaValue || v >= p.insts.size()) return false;
  const auto& in = p.insts[v];
  return in.op == SsaOp::kConstInt && in.type.kind == SsaScalarKind::kBool &&
         (in.imm != 0) == expected;
}

inline bool IsConstFalse(const LambSsaProgram& p, SsaValueId v) noexcept {
  return IsConstBoolValue(p, v, false);
}

inline bool IsConstTrue(const LambSsaProgram& p, SsaValueId v) noexcept {
  return IsConstBoolValue(p, v, true);
}

inline std::optional<SsaCmpPred> ToSsaCmpPred(
    BO op, bool is_unsigned = false) noexcept {
  switch (op) {
    case BO::kEquals:
      return SsaCmpPred::kEq;
    case BO::kNotEquals:
      return SsaCmpPred::kNe;
    case BO::kLessThan:
      return is_unsigned ? SsaCmpPred::kULt : SsaCmpPred::kSLt;
    case BO::kLessThanEquals:
      return is_unsigned ? SsaCmpPred::kULe : SsaCmpPred::kSLe;
    case BO::kGreaterThan:
      return is_unsigned ? SsaCmpPred::kUGt : SsaCmpPred::kSGt;
    case BO::kGreaterThanEquals:
      return is_unsigned ? SsaCmpPred::kUGe : SsaCmpPred::kSGe;
    default:
      return std::nullopt;
  }
}

inline SsaCmpPred ToSsaFCmpPred(BO op) noexcept {
  switch (op) {
    case BO::kEquals:
      return SsaCmpPred::kOEq;
    case BO::kNotEquals:
      return SsaCmpPred::kUNe;
    case BO::kLessThan:
      return SsaCmpPred::kOLt;
    case BO::kLessThanEquals:
      return SsaCmpPred::kOLe;
    case BO::kGreaterThan:
      return SsaCmpPred::kOGt;
    case BO::kGreaterThanEquals:
      return SsaCmpPred::kOGe;
    default:
      return SsaCmpPred::kOEq;
  }
}

// ---------------------------------------------------------------------------
// Unified Lane-Polymorphic `LambScalar` -> `LambSSA` Lowering Context
// ---------------------------------------------------------------------------

struct SsaDecReg {
  SsaValueId i128_val{kInvalidSsaValue};
  SsaValueId scale_i64{kInvalidSsaValue};
  std::optional<uint8_t> static_scale{};
  SsaValueId i64_val{kInvalidSsaValue};
  SsaValueId arena_ptr{kInvalidSsaValue};
  SsaValueId leaf_base{kInvalidSsaValue};
  SsaValueId leaf_row{kInvalidSsaValue};
};

struct SsaExprLane {
  SsaValueId bits{kInvalidSsaValue};
  SsaValueId is_null{kInvalidSsaValue};
  bool is_double{false};
  bool is_slice{false};
  SsaValueId slice_hi{kInvalidSsaValue};
  SsaValueId slice_base{kInvalidSsaValue};
  SsaValueId slice_lit_inl{kInvalidSsaValue};
  bool slice_always_inl{false};
  bool slice_never_inl{false};
};

struct SsaExprVal {
  SsaExprLane value;
  SsaValueId failed{kInvalidSsaValue};
  SsaDecReg dec{};
  std::optional<Proven<IntRange>> range{};
};

struct SsaInputBinding {
  SsaValueId data{kInvalidSsaValue};
  SsaValueId bitmap{kInvalidSsaValue};
  SsaValueId inputs_base{kInvalidSsaValue};
  uint32_t col_idx{0};
  bool is_slice{false};
  LambScalar::DecimalInput decimal{};
  size_t out_slot{SIZE_MAX};
};

struct SsaDerivedBinding {
  SsaValueId w0{kInvalidSsaValue};
  SsaValueId w1{kInvalidSsaValue};
  SsaValueId in_view{kInvalidSsaValue};
  uint64_t lazy_off{0};
  SsaValueId shift{kInvalidSsaValue};
  SsaValueId is_zero{kInvalidSsaValue};
  SsaValueId is_err_replay{kInvalidSsaValue};
  SsaValueId is_add{kInvalidSsaValue};
  SsaValueId is_sub{kInvalidSsaValue};
  SsaValueId is_pos1{kInvalidSsaValue};
  SsaValueId is_neg1{kInvalidSsaValue};
  SsaValueId is_pow2{kInvalidSsaValue};
};

using SsaDerivedMap = std::unordered_map<uint64_t, SsaDerivedBinding>;

struct SsaHoistedNumLit {
  SsaValueId i128_val{kInvalidSsaValue};
  SsaValueId scale_i64{kInvalidSsaValue};
  SsaValueId bad_scale{kInvalidSsaValue};
};

struct SsaCivilParts {
  SsaValueId y{kInvalidSsaValue};
  SsaValueId m{kInvalidSsaValue};
  SsaValueId d{kInvalidSsaValue};
  SsaValueId q{kInvalidSsaValue};
  SsaValueId ord{kInvalidSsaValue};
};

struct SsaCivilDate {
  SsaValueId oob{kInvalidSsaValue};
  SsaCivilParts cp{};
  SsaValueId weekday3{kInvalidSsaValue};
  SsaValueId weekday4{kInvalidSsaValue};
};

using SsaCivilCache = std::unordered_map<uint64_t, SsaCivilDate>;

struct SsaSliceView {
  SsaValueId length{kInvalidSsaValue};
  SsaValueId data{kInvalidSsaValue};
};

struct SsaLaneFacts {
  bool checked{true};
  bool l_canonical{false};
  bool r_canonical{false};
  bool true_only{false};
  bool shift_in_range{false};
  bool unsigned_lanes{false};
};

struct SsaExprEnv {
  LambSsaBuilder& b;
  uint8_t in_alias{0};
  uint8_t arena_alias{0};
  SsaValueId arena_val{kInvalidSsaValue};
  SsaValueId outer_outputs{kInvalidSsaValue};
  SsaValueId bail_ret{kInvalidSsaValue};
  SsaValueId deopt_ret{kInvalidSsaValue};
  bool derived_err_free{false};
  bool dm_normal_only{false};
  bool defer_div_magic{false};
  bool defer_num_lits{false};
  bool inline_like_desc{true};
  bool inline_str_cmp{true};
  bool in_shared_slice{false};
  bool is_any_agg{false};
  bool is_single_hot{false};
  bool is_single_warm{false};
  bool has_filter{false};
  bool is_packed{false};
  bool is_escape_region{false};
  bool use_opt_facts{true};
  uint8_t simd_width{0};
  size_t total_in_sets{0};
  std::unordered_map<uint32_t, SsaValueId> literal_bits;
  std::unordered_map<std::string, uint32_t> call_spec_cache;
  uint32_t pow10_i64_tbl{UINT32_MAX};
  uint32_t pow10_f64_tbl{UINT32_MAX};
  std::vector<SsaValueId> zero_i64_cache;

  uint32_t GetCallSpec(std::string_view key, SsaExternalCallSpec spec) {
    const std::string k(key);
    if (const auto it = call_spec_cache.find(k); it != call_spec_cache.end()) {
      return it->second;
    }
    const uint32_t id = b.AddCallSpec(std::move(spec));
    call_spec_cache.emplace(k, id);
    return id;
  }

  SsaValueId NullPtr(uint8_t alias = 0) { return b.ConstNullPtr(alias); }

  SsaValueId Band(SsaValueId a, SsaValueId c) {
    if (IsConstFalse(b.Program(), a) || IsConstFalse(b.Program(), c)) {
      return b.ConstBool(false, b.Program().insts[a].type.lanes);
    }
    if (IsConstTrue(b.Program(), a)) return c;
    if (IsConstTrue(b.Program(), c)) return a;
    return b.And(a, c);
  }

  SsaValueId Bor(SsaValueId a, SsaValueId c) {
    if (IsConstTrue(b.Program(), a) || IsConstTrue(b.Program(), c)) {
      return b.ConstBool(true, b.Program().insts[a].type.lanes);
    }
    if (IsConstFalse(b.Program(), a)) return c;
    if (IsConstFalse(b.Program(), c)) return a;
    return b.Or(a, c);
  }

  SsaValueId Bnot(SsaValueId a) {
    const uint8_t w = b.Program().insts[a].type.lanes;
    if (IsConstFalse(b.Program(), a)) return b.ConstBool(true, w);
    if (IsConstTrue(b.Program(), a)) return b.ConstBool(false, w);
    return b.Not(a);
  }

  SsaValueId Sel(SsaValueId c, SsaValueId t, SsaValueId f) {
    if (t == f || IsConstTrue(b.Program(), c)) return t;
    if (IsConstFalse(b.Program(), c)) return f;
    return b.Select(c, t, f);
  }

  SsaValueId ZExtTo(SsaValueId m, SsaType dst) {
    if (IsConstFalse(b.Program(), m)) return b.ConstI(dst, 0);
    if (IsConstTrue(b.Program(), m)) return b.ConstI(dst, 1);
    return b.ZExt(m, dst);
  }

  SsaValueId LoadPow10I64(SsaValueId exp_i64) {
    if (pow10_i64_tbl == UINT32_MAX) {
      std::vector<uint64_t> t(19);
      for (unsigned i = 0; i < 19U; ++i) t[i] = U64(Pow10U128(i));
      pow10_i64_tbl =
          b.AddConstTable64("lamb.pow10.i64", std::move(t), in_alias);
    }
    return b.LoadAt(b.ConstTablePtr(pow10_i64_tbl, in_alias), exp_i64,
                    SsaType::I64());
  }

  SsaValueId LoadPow10F64(SsaValueId exp_i64) {
    if (pow10_f64_tbl == UINT32_MAX) {
      std::vector<double> t = {1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,
                               1e8,  1e9,  1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
                               1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
      pow10_f64_tbl =
          b.AddConstTableF64("lamb.pow10.f64", std::move(t), in_alias);
    }
    return b.LoadAt(b.ConstTablePtr(pow10_f64_tbl, in_alias), exp_i64,
                    SsaType::F64());
  }

  SsaValueId LaneToF64(const SsaExprLane& lane) {
    const SsaType ty = b.Program().insts[lane.bits].type;
    if (ty.kind == SsaScalarKind::kF64) return lane.bits;
    const SsaType fty = SsaType::F64(ty.lanes);
    return lane.is_double ? b.BitCast(lane.bits, fty)
                          : b.SIToFP(lane.bits, fty);
  }

  SsaValueId LaneToBits(SsaValueId v) {
    const SsaType ty = b.Program().insts[v].type;
    if (ty.kind == SsaScalarKind::kF64) {
      return b.BitCast(v, SsaType::I64(ty.lanes));
    }
    return v;
  }

  SsaValueId EmitOutside(SsaValueId bits, int64_t lo, int64_t hi) {
    const SsaType ty = b.Program().insts[bits].type;
    return Bor(b.ICmp(SsaCmpPred::kSLt, bits, b.ConstI(ty, lo)),
               b.ICmp(SsaCmpPred::kSGt, bits, b.ConstI(ty, hi)));
  }

  SsaValueId EmitNonBool(const SsaExprLane& l) {
    const SsaType ty = b.Program().insts[l.bits].type;
    return Band(Bnot(l.is_null),
                Bnot(b.ICmp(SsaCmpPred::kULe, l.bits, b.ConstI(ty, 1))));
  }

  SsaValueId EmitMaskCond(LambScalar::MaskOp op, const SsaExprLane& src,
                          SsaValueId failed) {
    using MO = LambScalar::MaskOp;
    const SsaType ty = b.Program().insts[src.bits].type;
    const SsaValueId zero = b.ConstI(ty, 0);
    const SsaValueId ok = Bnot(failed);
    switch (op) {
      case MO::kIsTrue:
        return Band(ok, Band(Bnot(src.is_null),
                             b.ICmp(SsaCmpPred::kNe, src.bits, zero)));
      case MO::kIsNotTrue:
      case MO::kOrRight:
        return Band(ok,
                    Bor(src.is_null, b.ICmp(SsaCmpPred::kEq, src.bits, zero)));
      case MO::kIsNull:
        return Band(ok, src.is_null);
      case MO::kAndRight:
        return Band(ok,
                    Bor(src.is_null, b.ICmp(SsaCmpPred::kNe, src.bits, zero)));
      case MO::kOnOk:
        return ok;
      case MO::kOnError:
        return failed;
    }
    return ok;
  }

  SsaExprLane EmitDistinct(BO op, const SsaExprLane& l, const SsaExprLane& r,
                           SsaValueId equal) {
    const SsaType ty = b.Program().insts[l.bits].type;
    const uint8_t w = ty.lanes;
    const SsaType out_ty =
        ty.kind == SsaScalarKind::kPtr ? SsaType::I64(w) : SsaType::I64(w);
    const SsaValueId same =
        Sel(Bor(l.is_null, r.is_null), Band(l.is_null, r.is_null), equal);
    return {ZExtTo(op == BO::kIsNotDistinctFrom ? same : Bnot(same), out_ty),
            b.ConstBool(false, w), false};
  }

  SsaExprLane EmitUnaryInt(UO op, const SsaExprLane& c, bool checked,
                           bool canon, SsaValueId* err) {
    const SsaType ty = b.Program().insts[c.bits].type;
    const uint8_t w = ty.lanes;
    const SsaValueId zero = b.ConstI(ty, 0);
    const SsaValueId one = b.ConstI(ty, 1);
    const SsaValueId nn = Bnot(c.is_null);
    if (op == UO::kIsNull || op == UO::kIsNotNull) {
      return {ZExtTo(op == UO::kIsNull ? c.is_null : nn, ty),
              b.ConstBool(false, w), false};
    }
    if (op == UO::kBitwiseNot) {
      return {b.Not(c.bits), c.is_null, false};
    }
    if (op == UO::kMinus) {
      if (!checked) return {b.Neg(c.bits), c.is_null, false};
      const SsaValueId v = b.Sub(zero, c.bits, SsaCheckMode::kCheckedOvf);
      const SsaValueId ovf = b.RegionResult(v, 1, SsaType::Bool(w));
      *err = Band(nn, ovf);
      return {v, c.is_null, false};
    }
    SsaValueId bt = b.ConstBool(false, w);
    if (canon) {
      bt = b.ICmp(SsaCmpPred::kNe, c.bits, zero);
    } else {
      *err = EmitNonBool(c);
      bt = Band(b.ICmp(SsaCmpPred::kNe, c.bits, zero),
                b.ICmp(SsaCmpPred::kULe, c.bits, one));
    }
    if (op == UO::kNot) {
      return {ZExtTo(Bnot(bt), ty), c.is_null, false};
    }
    const SsaValueId hit =
        Band(nn, (op == UO::kIsTrue || op == UO::kIsNotTrue) ? bt : Bnot(bt));
    return {ZExtTo((op == UO::kIsNotTrue || op == UO::kIsNotFalse) ? Bnot(hit)
                                                                   : hit,
                   ty),
            b.ConstBool(false, w), false};
  }

  SsaExprLane EmitUnaryDouble(UO op, const SsaExprLane& c) {
    const uint8_t w = b.Program().insts[c.bits].type.lanes;
    if (op == UO::kIsNull || op == UO::kIsNotNull) {
      return {ZExtTo(op == UO::kIsNull ? c.is_null : Bnot(c.is_null),
                     SsaType::I64(w)),
              b.ConstBool(false, w), false};
    }
    return {b.FNeg(LaneToF64(c)), c.is_null, true};
  }

  SsaExprLane EmitBinaryInt(BO op, const SsaExprLane& l, const SsaExprLane& r,
                            const SsaLaneFacts& facts, SsaValueId* err) {
    const SsaType ty = b.Program().insts[l.bits].type;
    const uint8_t w = ty.lanes;
    const SsaValueId zero = b.ConstI(ty, 0);
    const SsaValueId one = b.ConstI(ty, 1);
    const SsaValueId none = b.ConstBool(false, w);
    const SsaValueId en = Bor(l.is_null, r.is_null);
    const SsaValueId nn = Bnot(en);
    if (const auto pred = ToSsaCmpPred(op, facts.unsigned_lanes)) {
      return {ZExtTo(b.ICmp(*pred, l.bits, r.bits), ty), en, false};
    }
    if (op == BO::kAnd || op == BO::kOr || op == BO::kXor) {
      const SsaValueId lnz = b.ICmp(SsaCmpPred::kNe, l.bits, zero);
      const SsaValueId rnz = b.ICmp(SsaCmpPred::kNe, r.bits, zero);
      const SsaValueId l_bad = facts.l_canonical ? none : EmitNonBool(l);
      if (op == BO::kXor) {
        *err = Bor(l_bad, facts.r_canonical ? none : EmitNonBool(r));
        return {ZExtTo(b.Xor(lnz, rnz), ty), en, false};
      }
      const bool is_and = op == BO::kAnd;
      if (facts.r_canonical) {
        *err = l_bad;
      } else {
        const SsaValueId rhs_act = Bor(l.is_null, is_and ? lnz : Bnot(lnz));
        *err = Bor(l_bad, Sel(rhs_act, EmitNonBool(r), none));
      }
      if (IsConstFalse(b.Program(), l.is_null) &&
          IsConstFalse(b.Program(), r.is_null)) {
        return {ZExtTo(is_and ? Band(lnz, rnz) : Bor(lnz, rnz), ty), none,
                false};
      }
      const SsaValueId lt = Band(Bnot(l.is_null), lnz);
      const SsaValueId rt = Band(Bnot(r.is_null), rnz);
      const SsaValueId rb = is_and ? Band(lt, rt) : Bor(lt, rt);
      if (facts.true_only) return {ZExtTo(rb, ty), none, false};
      const SsaValueId rn = is_and ? Bor(Band(l.is_null, Bor(r.is_null, rnz)),
                                         Band(lt, r.is_null))
                                   : Band(Bnot(rb), en);
      return {ZExtTo(rb, ty), rn, false};
    }
    if (LambScalar::IsDistinct(op)) {
      return EmitDistinct(op, l, r, b.ICmp(SsaCmpPred::kEq, l.bits, r.bits));
    }
    if (op == BO::kAdd || op == BO::kSubtract || op == BO::kMultiply) {
      if (!facts.checked) {
        const SsaValueId res = op == BO::kAdd        ? b.Add(l.bits, r.bits)
                               : op == BO::kSubtract ? b.Sub(l.bits, r.bits)
                                                     : b.Mul(l.bits, r.bits);
        return {res, en, false};
      }
      const SsaValueId v =
          op == BO::kAdd
              ? b.Add(l.bits, r.bits, SsaCheckMode::kCheckedOvf)
              : (op == BO::kSubtract
                     ? b.Sub(l.bits, r.bits, SsaCheckMode::kCheckedOvf)
                     : b.Mul(l.bits, r.bits, SsaCheckMode::kCheckedOvf));
      const SsaValueId ovf = b.RegionResult(v, 1, SsaType::Bool(w));
      *err = Band(nn, ovf);
      return {v, en, false};
    }
    if (op == BO::kShiftLeft || op == BO::kShiftRight) {
      if (facts.shift_in_range) {
        const SsaValueId amt = b.And(r.bits, b.ConstI(ty, 63));
        return {op == BO::kShiftLeft ? b.Shl(l.bits, amt) : b.LShr(l.bits, amt),
                en, false};
      }
      *err = Band(nn, b.ICmp(SsaCmpPred::kSLt, r.bits, zero));
      const SsaValueId amt = b.And(r.bits, b.ConstI(ty, 63));
      const SsaValueId sh =
          op == BO::kShiftLeft ? b.Shl(l.bits, amt) : b.LShr(l.bits, amt);
      return {Sel(b.ICmp(SsaCmpPred::kULt, r.bits, b.ConstI(ty, 64)), sh, zero),
              en, false};
    }
    if (op == BO::kModulo || op == BO::kDivide) {
      const SsaValueId m1 = b.ConstI(ty, -1);
      const SsaValueId min_v = b.ConstI(ty, kI64Min);
      const SsaValueId bad = Bor(b.ICmp(SsaCmpPred::kEq, r.bits, zero),
                                 Band(b.ICmp(SsaCmpPred::kEq, l.bits, min_v),
                                      b.ICmp(SsaCmpPred::kEq, r.bits, m1)));
      if (facts.checked) *err = Band(nn, bad);
      const SsaValueId div_v = Sel(Bor(en, bad), one, r.bits);
      return {op == BO::kModulo ? b.SRem(l.bits, div_v) : b.SDiv(l.bits, div_v),
              en, false};
    }
    *err = b.ConstBool(true, w);
    return {zero, b.ConstBool(true, w), false};
  }

  SsaExprLane EmitBinaryDouble(BO op, const SsaExprLane& l,
                               const SsaExprLane& r, bool unchecked,
                               SsaValueId* err) {
    const uint8_t w = b.Program().insts[l.bits].type.lanes;
    const SsaValueId en = Bor(l.is_null, r.is_null);
    const SsaValueId nn = Bnot(en);
    const SsaValueId lf = LaneToF64(l);
    const SsaValueId rf = LaneToF64(r);
    if (LambScalar::IsDistinct(op)) {
      const SsaValueId both_nan = Band(b.IsNaN(lf), b.IsNaN(rf));
      return EmitDistinct(op, l, r,
                          Bor(b.FCmp(SsaCmpPred::kOEq, lf, rf), both_nan));
    }
    if (IsComparison(op)) {
      return {ZExtTo(b.FCmp(ToSsaFCmpPred(op), lf, rf), SsaType::I64(w)), en,
              false};
    }
    const SsaValueId fz = b.ConstF64(0.0, w);
    const SsaValueId f1 = b.ConstF64(1.0, w);
    SsaValueId d = fz;
    SsaValueId div0 = b.ConstBool(false, w);
    if (op == BO::kAdd) {
      d = b.FAdd(lf, rf);
    } else if (op == BO::kSubtract) {
      d = b.FSub(lf, rf);
    } else if (op == BO::kMultiply) {
      d = b.FMul(lf, rf);
    } else if (op == BO::kDivide) {
      div0 = b.FCmp(SsaCmpPred::kOEq, rf, fz);
      const SsaValueId safe_r = Sel(Bor(en, div0), f1, rf);
      d = b.FDiv(lf, safe_r);
    } else {
      *err = b.ConstBool(true, w);
      return {fz, b.ConstBool(true, w), true};
    }
    if (unchecked && op != BO::kDivide) {
      *err = b.ConstBool(false, w);
      return {d, en, true};
    }
    const SsaValueId ovf =
        Band(Band(b.IsFinite(LaneToBits(lf)), b.IsFinite(LaneToBits(rf))),
             b.IsInf(LaneToBits(d)));
    *err = Band(nn, Bor(div0, ovf));
    return {d, en, true};
  }

  SsaExprLane EmitFixedCast(const LambScalar::Inst& inst,
                            const LambScalar::Inst& source,
                            const SsaExprLane& arg, bool in_range,
                            SsaValueId* err) {
    const uint8_t w = b.Program().insts[arg.bits].type.lanes;
    const SsaType i64_ty = SsaType::I64(w);
    auto result = [&](SsaValueId bits, SsaValueId invalid) -> SsaExprLane {
      if (inst.kind == LK::kSafeCast) return {bits, Bor(arg.is_null, invalid)};
      *err = invalid;
      return {bits, arg.is_null};
    };
    if (inst.predicate_result) {
      SsaValueId nonzero = kInvalidSsaValue;
      if (arg.is_double) {
        nonzero = b.FCmp(SsaCmpPred::kUNe, LaneToF64(arg), b.ConstF64(0.0, w));
      } else {
        nonzero = b.ICmp(SsaCmpPred::kNe, arg.bits, b.ConstI64(0, w));
      }
      return {ZExtTo(nonzero, i64_ty), arg.is_null, false};
    }
    if (source.type == inst.type ||
        (LambScalar::Predicate(source) && inst.type == VT::kInt64)) {
      return arg;
    }
    if (source.type == VT::kDate || inst.type == VT::kDate) {
      if (inst.type != VT::kDate || in_range) return arg;
      using namespace std::chrono;
      constexpr int64_t kFirst =
          sys_days{year{1} / January / 1}.time_since_epoch().count();
      return result(
          arg.bits,
          Band(Bnot(arg.is_null), EmitOutside(arg.bits, kFirst, kDateMaxDays)));
    }
    const SsaValueId number = LaneToF64(arg);
    if (inst.type == VT::kDouble) return {number, arg.is_null, true};
    const SsaValueId fz = b.ConstF64(0.0, w);
    const SsaValueId rounded = b.FRound(Sel(arg.is_null, fz, number));
    const SsaValueId valid =
        Band(b.FCmp(SsaCmpPred::kOGe, rounded, b.ConstF64(-0x1p63, w)),
             b.FCmp(SsaCmpPred::kOLt, rounded, b.ConstF64(0x1p63, w)));
    return result(b.FPToSI(Sel(valid, rounded, fz), i64_ty), Bnot(valid));
  }

  SsaExprLane EmitDivModByImm(bool is_mod, int64_t d, const SsaExprLane& l,
                              SsaValueId en, bool nonneg, bool fits_i32,
                              SsaValueId* err) {
    const uint8_t w = b.Program().insts[l.bits].type.lanes;
    const SsaType i64_ty = SsaType::I64(w);
    const SsaType i32_ty = SsaType::I32(w);
    const SsaValueId x = l.bits;
    const SsaValueId nn = Bnot(en);
    auto k = [&](uint64_t v) {
      return b.ConstI(i64_ty, std::bit_cast<int64_t>(v));
    };
    auto from_q = [&](SsaValueId q) -> SsaExprLane {
      return {is_mod ? b.Sub(x, b.Mul(q, k(U64(d)))) : q, en, false};
    };
    const SignedDivMagicI64 magic = ComputeSignedDivMagicI64(d);
    const uint64_t flags = magic.shift_and_flags;
    const uint64_t s = flags & LambScalar::kDivMagicShiftMask;
    *err = b.ConstBool(false, w);
    switch (ClassifyDivMagic(flags)) {
      case DivClass::kZero:
        *err = nn;
        return {k(0), en, false};
      case DivClass::kPosOne:
        return {is_mod ? k(0) : x, en, false};
      case DivClass::kNegOne:
        *err = Band(nn, b.ICmp(SsaCmpPred::kEq, x, k(U64(kI64Min))));
        return {is_mod ? k(0) : b.Neg(x), en, false};
      case DivClass::kPow2Pos: {
        if (nonneg) {
          return {is_mod ? b.And(x, k((uint64_t{2} << s) - 1U))
                         : b.LShr(x, k(s + 1U)),
                  en, false};
        }
        const SsaValueId adj = b.LShr(b.AShr(x, k(s)), k(63U - s));
        const SsaValueId q = b.AShr(b.Add(x, adj), k(s + 1U));
        return {is_mod ? b.Sub(x, b.Shl(q, k(s + 1U))) : q, en, false};
      }
      case DivClass::kPow2Neg: {
        const auto sh =
            static_cast<unsigned>(std::countr_zero(uint64_t{0} - U64(d)));
        if (sh == 63U) {
          const SsaValueId is_min = b.ICmp(SsaCmpPred::kEq, x, k(U64(kI64Min)));
          return {is_mod ? Sel(is_min, k(0), x) : ZExtTo(is_min, i64_ty), en,
                  false};
        }
        if (nonneg) {
          return {is_mod ? b.And(x, k((uint64_t{1} << sh) - 1U))
                         : b.Neg(b.LShr(x, k(sh))),
                  en, false};
        }
        const SsaValueId adj = b.LShr(b.AShr(x, k(sh - 1U)), k(64U - sh));
        const SsaValueId q_pos = b.AShr(b.Add(x, adj), k(sh));
        return {is_mod ? b.Sub(x, b.Shl(q_pos, k(sh))) : b.Neg(q_pos), en,
                false};
      }
      case DivClass::kI32Magic:
        if (fits_i32) {
          const auto s32 = (flags & LambScalar::kDivMagicI32ShiftMask) >>
                           LambScalar::kDivMagicI32ShiftOff;
          const auto mul32 = std::bit_cast<int32_t>(
              static_cast<uint32_t>(flags >> LambScalar::kDivMagicI32MulOff));
          const SsaValueId x32 = b.Trunc(x, i32_ty);
          const SsaValueId prod =
              b.Mul(b.SExt(x32, i64_ty), k(U64(static_cast<int64_t>(mul32))));
          SsaValueId q32 = b.Trunc(b.LShr(prod, k(32)), i32_ty);
          if ((flags & LambScalar::kDivMagicI32Add) != 0) q32 = b.Add(q32, x32);
          if ((flags & LambScalar::kDivMagicI32Sub) != 0) q32 = b.Sub(q32, x32);
          if (s32 > 0)
            q32 = b.AShr(q32, b.ConstI(i32_ty, static_cast<int64_t>(s32)));
          q32 = b.Add(q32, b.LShr(q32, b.ConstI(i32_ty, 31)));
          return from_q(b.SExt(q32, i64_ty));
        }
        [[fallthrough]];
      default: {
        SsaValueId q = b.SignedMulHi64(x, k(U64(magic.mul)));
        if ((flags & LambScalar::kDivMagicAdd) != 0) q = b.Add(q, x);
        if ((flags & LambScalar::kDivMagicSub) != 0) q = b.Sub(q, x);
        if (s > 0) q = b.AShr(q, k(s));
        return from_q(b.Add(q, b.LShr(q, k(63))));
      }
    }
  }

  SsaCivilParts EmitNeriSchneiderCivil(SsaValueId safe_i64) {
    const uint8_t w = b.Program().insts[safe_i64].type.lanes;
    const SsaType t32 = SsaType::I32(w);
    const SsaType t64 = SsaType::I64(w);
    auto c32 = [&](uint32_t v) {
      return b.ConstI(t32, static_cast<int64_t>(v));
    };
    auto c64 = [&](uint64_t v) {
      return b.ConstI(t64, std::bit_cast<int64_t>(v));
    };
    const SsaValueId r0 = b.Add(b.Trunc(safe_i64, t32), c32(11238452U));
    const SsaValueId n1 = b.Add(b.Shl(r0, c32(2U)), c32(3U));
    const SsaValueId q1 = b.Trunc(
        b.LShr(b.Mul(b.ZExt(n1, t64), c64(963315389ULL)), c64(47U)), t32);
    const SsaValueId r1 = b.Sub(n1, b.Mul(q1, c32(146097U)));
    const SsaValueId n2 = b.Or(r1, c32(3U));
    const SsaValueId q2 =
        b.Trunc(b.LShr(b.Mul(b.ZExt(n2, t64), c64(2939745ULL)), c64(32U)), t32);
    const SsaValueId r2 = b.Sub(n2, b.Mul(q2, c32(1461U)));
    const SsaValueId doy_mar = b.LShr(r2, c32(2U));
    const SsaValueId n3 = b.Add(b.Mul(doy_mar, c32(2141U)), c32(197913U));
    const SsaValueId m_mar = b.LShr(n3, c32(16U));
    const SsaValueId day = b.Add(
        b.LShr(b.Mul(b.And(n3, c32(0xFFFFU)), c32(31345U)), c32(26U)), c32(1U));
    const SsaValueId jan_feb = b.ICmp(SsaCmpPred::kUGe, doy_mar, c32(306U));
    const SsaValueId m = Sel(jan_feb, b.Sub(m_mar, c32(12U)), m_mar);
    const SsaValueId y_mar = b.Add(b.Mul(q1, c32(100U)), q2);
    const SsaValueId y = b.Sub(b.Add(y_mar, ZExtTo(jan_feb, t32)), c32(28800U));
    const SsaValueId q = b.LShr(b.Mul(b.Add(m, c32(2U)), c32(11U)), c32(5U));
    const SsaValueId q2_div4 =
        b.ICmp(SsaCmpPred::kEq, b.And(q2, c32(3U)), c32(0U));
    const SsaValueId q2_nz = b.ICmp(SsaCmpPred::kNe, q2, c32(0U));
    const SsaValueId q1_div4 =
        b.ICmp(SsaCmpPred::kEq, b.And(q1, c32(3U)), c32(0U));
    const SsaValueId leap = Band(q2_div4, Bor(q2_nz, q1_div4));
    const SsaValueId ord =
        Sel(jan_feb, b.Sub(doy_mar, c32(306U)),
            b.Add(doy_mar, b.Add(c32(59U), ZExtTo(leap, t32))));
    return {.y = b.SExt(y, t64),
            .m = b.ZExt(m, t64),
            .d = b.ZExt(day, t64),
            .q = b.ZExt(q, t64),
            .ord = b.ZExt(ord, t64)};
  }

  SsaValueId EmitWeekdayMulhi(SsaValueId safe_i64, uint32_t epoch_offset) {
    constexpr uint32_t kShift7 =
        static_cast<uint32_t>(((-kDateMinDays + 6) / 7) * 7);
    const uint8_t w = b.Program().insts[safe_i64].type.lanes;
    const SsaType t32 = SsaType::I32(w);
    const SsaType t64 = SsaType::I64(w);
    const SsaValueId x =
        b.Add(b.Trunc(safe_i64, t32), b.ConstI(t32, kShift7 + epoch_offset));
    const SsaValueId q =
        b.Trunc(b.LShr(b.Mul(b.ZExt(x, t64), b.ConstI(t64, 613566757ULL)),
                       b.ConstI(t64, 32)),
                t32);
    return b.ZExt(b.Sub(x, b.Mul(q, b.ConstI(t32, 7U))), t64);
  }

  SsaValueId EmitDiv7Small(SsaValueId v_i64) {
    const uint8_t w = b.Program().insts[v_i64].type.lanes;
    const SsaType t32 = SsaType::I32(w);
    const SsaType t64 = SsaType::I64(w);
    const SsaValueId v32 = b.Trunc(v_i64, t32);
    return b.ZExt(b.LShr(b.Mul(v32, b.ConstI(t32, 9363U)), b.ConstI(t32, 16U)),
                  t64);
  }

  SsaValueId EmitTimePartMulhi(SsaValueId safe_ns_i64, SF part) {
    const uint8_t w = b.Program().insts[safe_ns_i64].type.lanes;
    const SsaType t32 = SsaType::I32(w);
    const SsaType t64 = SsaType::I64(w);
    auto c32 = [&](uint32_t v) {
      return b.ConstI(t32, static_cast<int64_t>(v));
    };
    auto c64 = [&](uint64_t v) {
      return b.ConstI(t64, std::bit_cast<int64_t>(v));
    };
    const SsaValueId x = b.LShr(safe_ns_i64, c64(9U));
    const SsaValueId q0 =
        b.LShr(b.Mul(b.LShr(x, c64(16U)), c64(144115188ULL)), c64(32U));
    const SsaValueId rem = b.Sub(x, b.Mul(q0, c64(1953125ULL)));
    const SsaValueId corr =
        ZExtTo(b.ICmp(SsaCmpPred::kUGe, rem, c64(1953125ULL)), t64);
    const SsaValueId sec64 = b.Add(q0, corr);
    const SsaValueId sec = b.Trunc(sec64, t32);
    if (part == SF::kExtractHour || part == SF::kExtractMinute ||
        part == SF::kExtractSecond) {
      const SsaValueId hr = b.Trunc(
          b.LShr(b.Mul(b.ZExt(sec, t64), c64(1193047ULL)), c64(32U)), t32);
      if (part == SF::kExtractHour) return b.ZExt(hr, t64);
      const SsaValueId rem_s = b.Sub(sec, b.Mul(hr, c32(3600U)));
      const SsaValueId mn = b.Trunc(
          b.LShr(b.Mul(b.ZExt(rem_s, t64), c64(71582789ULL)), c64(32U)), t32);
      if (part == SF::kExtractMinute) return b.ZExt(mn, t64);
      return b.ZExt(b.Sub(rem_s, b.Mul(mn, c32(60U))), t64);
    }
    const SsaValueId sub_ns =
        b.Trunc(b.Sub(safe_ns_i64, b.Mul(sec64, c64(1000000000ULL))), t32);
    if (part == SF::kExtractNanosecond) return b.ZExt(sub_ns, t64);
    if (part == SF::kExtractMillisecond) {
      return b.LShr(
          b.Mul(b.ZExt(b.LShr(sub_ns, c32(6U)), t64), c64(17592187ULL)),
          c64(38U));
    }
    return b.LShr(
        b.Mul(b.ZExt(b.LShr(sub_ns, c32(3U)), t64), c64(137438954ULL)),
        c64(34U));
  }

  SsaExprLane EmitDatePart(SF part, bool from_time, const SsaExprLane& c,
                           bool in_range, uint64_t cache_key,
                           SsaCivilCache& cache, SsaValueId* err) {
    const uint8_t w = b.Program().insts[c.bits].type.lanes;
    const SsaType i64_ty = SsaType::I64(w);
    const SsaValueId nn = Bnot(c.is_null);
    const SsaValueId zero = b.ConstI64(0, w);
    auto outside = [&](int64_t lo, int64_t hi) {
      const SsaValueId oob =
          in_range ? b.ConstBool(false, w) : EmitOutside(c.bits, lo, hi);
      *err = Band(nn, oob);
      return oob;
    };
    auto sanitize = [&](SsaValueId oob) {
      return Sel(Bor(c.is_null, oob), zero, c.bits);
    };
    auto plus = [&](SsaValueId v, int64_t k) {
      return b.Add(v, b.ConstI(i64_ty, k));
    };
    if (from_time) {
      const SsaValueId safe = sanitize(outside(kTimeMinNanos, kTimeMaxNanos));
      return {EmitTimePartMulhi(safe, part), c.is_null, false};
    }
    if (LambScalar::IsTimeClockPart(part)) {
      (void)outside(kDateMinDays, kDateMaxDays);
      return {zero, c.is_null, false};
    }
    if (part == SF::kExtractIsoyear || part == SF::kExtractIsoweek) {
      const SsaValueId safe = sanitize(outside(kDateMinDays, kDateMaxDays));
      const SsaCivilParts cp = EmitNeriSchneiderCivil(
          b.Sub(plus(safe, 3), EmitWeekdayMulhi(safe, 3U)));
      return {
          part == SF::kExtractIsoyear ? cp.y : plus(EmitDiv7Small(cp.ord), 1),
          c.is_null, false};
    }
    auto [it, fresh] = cache.try_emplace(cache_key);
    if (fresh) {
      const SsaValueId oob = outside(kDateMinDays, kDateMaxDays);
      const SsaValueId safe = sanitize(oob);
      const SsaCivilParts cp = EmitNeriSchneiderCivil(safe);
      const SsaValueId wd3 = EmitWeekdayMulhi(safe, 3U);
      it->second = SsaCivilDate{oob, cp, wd3, EmitWeekdayMulhi(safe, 4U)};
    }
    const SsaCivilDate& cv = it->second;
    *err = Band(nn, cv.oob);
    switch (part) {
      case SF::kExtractYear:
        return {cv.cp.y, c.is_null, false};
      case SF::kExtractMonth:
        return {cv.cp.m, c.is_null, false};
      case SF::kExtractDay:
        return {cv.cp.d, c.is_null, false};
      case SF::kExtractQuarter:
        return {cv.cp.q, c.is_null, false};
      case SF::kExtractDayofyear:
        return {plus(cv.cp.ord, 1), c.is_null, false};
      case SF::kExtractDayofweek:
        return {plus(cv.weekday4, 1), c.is_null, false};
      case SF::kExtractWeekday:
        return {plus(cv.weekday3, 1), c.is_null, false};
      default:
        return {EmitDiv7Small(b.Sub(plus(cv.cp.ord, 7), cv.weekday4)),
                c.is_null, false};
    }
  }

  std::optional<SsaExprLane> EmitNumericBuiltin(SF id, const SsaExprLane& arg,
                                                const SsaExprLane* right,
                                                bool floating, bool checked,
                                                SsaValueId* failed) {
    const uint8_t w = b.Program().insts[arg.bits].type.lanes;
    const SsaType i64_ty = SsaType::I64(w);
    const SsaValueId zero = b.ConstI64(0, w);
    auto either_null = [&] { return Bor(arg.is_null, right->is_null); };
    switch (id) {
      case SF::kGreatest:
      case SF::kLeast: {
        const auto& other = right != nullptr ? *right : arg;
        const SsaValueId missing = Bor(arg.is_null, other.is_null);
        if (!floating) {
          const SsaValueId take =
              id == SF::kGreatest
                  ? b.ICmp(SsaCmpPred::kSGt, other.bits, arg.bits)
                  : b.ICmp(SsaCmpPred::kSLt, other.bits, arg.bits);
          return SsaExprLane{Sel(take, other.bits, arg.bits), missing, false};
        }
        const SsaValueId lhs = LaneToF64(arg);
        const SsaValueId rhs = LaneToF64(other);
        const SsaValueId take = id == SF::kGreatest
                                    ? b.FCmp(SsaCmpPred::kOGt, rhs, lhs)
                                    : b.FCmp(SsaCmpPred::kOLt, rhs, lhs);
        const SsaValueId nan =
            b.ConstF64(std::numeric_limits<double>::quiet_NaN(), w);
        return SsaExprLane{
            Sel(b.FCmp(SsaCmpPred::kUno, lhs, rhs), nan, Sel(take, rhs, lhs)),
            missing, true};
      }
      case SF::kSafeAdd:
      case SF::kSafeSubtract:
      case SF::kSafeMultiply:
      case SF::kSafeDivide: {
        const BO op = id == SF::kSafeAdd        ? BO::kAdd
                      : id == SF::kSafeSubtract ? BO::kSubtract
                      : id == SF::kSafeMultiply ? BO::kMultiply
                                                : BO::kDivide;
        SsaValueId inv = b.ConstBool(false, w);
        SsaExprLane res = floating
                              ? EmitBinaryDouble(op, arg, *right, false, &inv)
                              : EmitBinaryInt(op, arg, *right, {}, &inv);
        res.is_null = Bor(res.is_null, inv);
        return res;
      }
      case SF::kSafeNegate: {
        if (arg.is_double) return EmitUnaryDouble(UO::kMinus, arg);
        SsaValueId inv = b.ConstBool(false, w);
        SsaExprLane res = EmitUnaryInt(UO::kMinus, arg, true, false, &inv);
        res.is_null = Bor(res.is_null, inv);
        return res;
      }
      case SF::kAbs:
        if (arg.is_double) {
          return SsaExprLane{b.FAbs(LaneToF64(arg)), arg.is_null, true};
        }
        if (checked) {
          *failed = Band(Bnot(arg.is_null), b.ICmp(SsaCmpPred::kEq, arg.bits,
                                                   b.ConstI64(kI64Min, w)));
        }
        return SsaExprLane{Sel(b.ICmp(SsaCmpPred::kSLt, arg.bits, zero),
                               b.Neg(arg.bits), arg.bits),
                           arg.is_null, false};
      case SF::kSign: {
        if (!arg.is_double) {
          return SsaExprLane{
              b.Sub(ZExtTo(b.ICmp(SsaCmpPred::kSGt, arg.bits, zero), i64_ty),
                    ZExtTo(b.ICmp(SsaCmpPred::kSLt, arg.bits, zero), i64_ty)),
              arg.is_null, false};
        }
        const SsaValueId x = LaneToF64(arg);
        const SsaValueId fz = b.ConstF64(0.0, w);
        const SsaValueId v =
            Sel(b.FCmp(SsaCmpPred::kOGt, x, fz), b.ConstF64(1.0, w),
                Sel(b.FCmp(SsaCmpPred::kOLt, x, fz), b.ConstF64(-1.0, w), fz));
        return SsaExprLane{Sel(b.IsNaN(x), x, v), arg.is_null, true};
      }
      case SF::kIsInf:
      case SF::kIsNan: {
        if (!arg.is_double) return SsaExprLane{zero, arg.is_null, false};
        const SsaValueId x = LaneToF64(arg);
        const SsaValueId hit =
            id == SF::kIsNan
                ? b.IsNaN(x)
                : b.FCmp(
                      SsaCmpPred::kOEq, b.FAbs(x),
                      b.ConstF64(std::numeric_limits<double>::infinity(), w));
        return SsaExprLane{ZExtTo(hit, i64_ty), arg.is_null, false};
      }
      case SF::kRound:
      case SF::kTrunc:
      case SF::kTruncate:
      case SF::kCeil:
      case SF::kCeiling:
      case SF::kFloor: {
        if (right != nullptr) return std::nullopt;
        if (!arg.is_double) return arg;
        const SsaValueId x = LaneToF64(arg);
        SsaValueId res = id == SF::kFloor   ? b.FFloor(x)
                         : id == SF::kRound ? b.FRound(x)
                         : (id == SF::kTrunc || id == SF::kTruncate)
                             ? b.FTrunc(x)
                             : b.FCeil(x);
        if (id == SF::kRound || id == SF::kTrunc || id == SF::kTruncate) {
          res = Sel(b.IsNaN(x), x, res);
        }
        return SsaExprLane{res, arg.is_null, true};
      }
      case SF::kInternalBitAnd:
        return SsaExprLane{b.And(arg.bits, right->bits), either_null(), false};
      case SF::kInternalBitOr:
        return SsaExprLane{b.Or(arg.bits, right->bits), either_null(), false};
      case SF::kInternalBitXor:
        return SsaExprLane{b.Xor(arg.bits, right->bits), either_null(), false};
      case SF::kInternalShiftLeft:
      case SF::kInternalShiftRight:
      case SF::kDiv:
      case SF::kMod: {
        const BO op = id == SF::kDiv                 ? BO::kDivide
                      : id == SF::kMod               ? BO::kModulo
                      : id == SF::kInternalShiftLeft ? BO::kShiftLeft
                                                     : BO::kShiftRight;
        return EmitBinaryInt(op, arg, *right, {}, failed);
      }
      case SF::kBitCount:
        return SsaExprLane{b.Popcnt(arg.bits), arg.is_null, false};
      case SF::kSqrt: {
        if (right != nullptr) return std::nullopt;
        const SsaValueId x = LaneToF64(arg);
        const SsaValueId fz = b.ConstF64(0.0, w);
        const SsaValueId neg = b.FCmp(SsaCmpPred::kOLt, x, fz);
        *failed = Band(Bnot(arg.is_null), neg);
        const SsaValueId safe_x = Sel(Bor(arg.is_null, neg), fz, x);
        return SsaExprLane{b.FSqrt(safe_x), arg.is_null, true};
      }
      case SF::kIeeeDivide: {
        if (right == nullptr) return std::nullopt;
        return SsaExprLane{b.FDiv(LaneToF64(arg), LaneToF64(*right)),
                           either_null(), true};
      }
      default:
        return std::nullopt;
    }
  }

  SsaExprLane EmitCaseLut(const LambScalar::CaseLutView& h,
                          const SsaExprLane& key) {
    const uint8_t w = b.Program().insts[key.bits].type.lanes;
    const SsaType i64_ty = SsaType::I64(w);
    const SsaValueId rel = b.Sub(key.bits, b.ConstI64(h.base, w));
    const SsaValueId in_rng = Band(
        Bnot(key.is_null), b.ICmp(SsaCmpPred::kULt, rel,
                                  b.ConstI64(static_cast<int64_t>(h.span), w)));
    if (w == 1U && h.all_byte_values) {
      const SsaValueId idx = Sel(in_rng, rel, b.ConstI64(0));
      std::vector<uint8_t> bytes(16, 0U);
      for (uint8_t s = 0; s < 16U; ++s) {
        bytes[s] = static_cast<uint8_t>(h.values[s] & 0xFF);
      }
      const uint32_t tbl_id =
          b.AddConstTableBytes("lamb.case.lut8", std::move(bytes), in_alias);
      const SsaValueId picked =
          b.LoadAt(b.ConstTablePtr(tbl_id, in_alias), idx, SsaType::U8());
      const SsaValueId slot_null = b.ICmp(
          SsaCmpPred::kNe,
          b.And(b.LShr(b.ConstI64(static_cast<int64_t>(h.null_mask)), idx),
                b.ConstI64(1)),
          b.ConstI64(0));
      return {
          Sel(in_rng, b.ZExt(picked, SsaType::I64()), b.ConstI64(h.else_val)),
          Sel(in_rng, slot_null, b.ConstBool(h.else_is_null)), false};
    }
    const SsaValueId safe_idx = Sel(in_rng, rel, b.ConstI64(16, w));
    std::vector<uint64_t> tbl(17);
    for (uint8_t s = 0; s < 16U; ++s) tbl[s] = U64(h.values[s]);
    tbl[16] = U64(h.else_val);
    const uint32_t tbl_id =
        b.AddConstTable64("lamb.case.lut64", std::move(tbl), in_alias);
    const SsaValueId tbl_ptr = b.ConstTablePtr(tbl_id, in_alias);
    const SsaValueId out_v =
        w > 1U ? b.Gather(tbl_ptr, safe_idx, b.ConstBool(true, w),
                          b.ConstI64(0, w), i64_ty)
               : b.LoadAt(tbl_ptr, safe_idx, SsaType::I64());
    const uint64_t nm =
        U64(h.null_mask) | (h.else_is_null ? (uint64_t{1} << 16U) : 0ULL);
    const SsaValueId out_n = b.ICmp(
        SsaCmpPred::kNe,
        b.And(b.LShr(b.ConstI64(std::bit_cast<int64_t>(nm), w), safe_idx),
              b.ConstI64(1, w)),
        b.ConstI64(0, w));
    return {out_v, out_n, false};
  }

  // ---- Slice / LIKE / Memcmp Helpers (Scalar) -----------------------------

  SsaValueId EmitMemcmp(SsaValueId lhs, SsaValueId rhs, SsaValueId len) {
    const uint32_t sp = GetCallSpec(
        "TinylambMemcmp",
        SsaExternalCallSpec{
            .name = "TinylambMemcmp",
            .ret_type = SsaType::I32(),
            .arg_types = {SsaType::Ptr(), SsaType::Ptr(), SsaType::I64()},
            .preserve_most = true,
            .readonly = true,
            .no_sync_no_free = true,
            .readonly_args = {0, 1},
            .nocapture_args = {0, 1},
        });
    const SsaValueId len64 = b.Program().insts[len].type.ScalarBits() == 64U
                                 ? len
                                 : b.ZExt(len, SsaType::I64());
    const std::array<SsaValueId, 3> args{lhs, rhs, len64};
    return b.CallCold(sp, args);
  }

  SsaSliceView EmitSliceView(SsaValueId slot, bool literal) {
    if (literal) {
      return {b.Load(slot, SsaType::I64()), b.Gep(slot, b.ConstI64(1), 8)};
    }
    const SsaValueId len = b.ZExt(b.Load(slot, SsaType::U32()), SsaType::I64());
    const SsaValueId pfx =
        b.Gep(slot, b.ConstI64(offsetof(StringSlice, prefix)), 1);
    const SsaValueId tail =
        b.Gep(slot, b.ConstI64(offsetof(StringSlice, tail)), 1);
    const SsaValueId data = Sel(
        b.ICmp(SsaCmpPred::kULe, len, b.ConstI64(StringSlice::kInlineLimit)),
        pfx, b.Load(tail, SsaType::Ptr(in_alias)));
    return {len, data};
  }

  SsaValueId EmitCharacterCount(SsaSliceView text) {
    const SsaValueId end = b.And(text.length, b.ConstI64(~int64_t{7}));
    const std::array<SsaValueId, 1> inits{text.length};
    auto wl = b.BeginLoop(SsaRegionKind::kLoopVec, "utf8.words", b.ConstI64(0),
                          end, inits, 8);
    const SsaValueId w =
        b.Load(b.Gep(text.data, wl.iv, 1), SsaType::I64(), /*align=*/1);
    const SsaValueId cont =
        b.And(b.And(w, b.Not(b.Shl(w, b.ConstI64(1)))),
              b.ConstI64(std::bit_cast<int64_t>(0x8080808080808080ULL)));
    const std::array<SsaValueId, 1> wnext{b.Sub(wl.carried[0], b.Popcnt(cont))};
    const auto wout = b.EndLoop(wl, wnext);

    auto tl = b.BeginLoop(SsaRegionKind::kLoopVec, "utf8.tail", end,
                          text.length, wout, 1);
    const SsaValueId ch = b.LoadAt(text.data, tl.iv, SsaType::U8());
    const SsaValueId is_c =
        b.ICmp(SsaCmpPred::kEq, b.And(ch, b.ConstU8(0xC0)), b.ConstU8(0x80));
    const std::array<SsaValueId, 1> tnext{
        b.Sub(tl.carried[0], b.ZExt(is_c, SsaType::I64()))};
    return b.EndLoop(tl, tnext)[0];
  }

  SsaValueId EmitAffixMatch(SsaSliceView text, SsaSliceView needle, bool suffix,
                            SsaValueId exact = kInvalidSsaValue) {
    SsaValueId fits = b.ICmp(SsaCmpPred::kULe, needle.length, text.length);
    if (exact != kInvalidSsaValue) {
      fits =
          Sel(exact, b.ICmp(SsaCmpPred::kEq, needle.length, text.length), fits);
    }
    return EmitIfElse1(
        b, fits, "affix", SsaType::I64(),
        [&]() -> SsaValueId {
          const SsaValueId start =
              suffix ? b.Gep(text.data, b.Sub(text.length, needle.length), 1)
                     : text.data;
          const SsaValueId end = b.And(needle.length, b.ConstI64(~int64_t{7}));
          const std::array<SsaValueId, 1> ok_init{b.ConstBool(true)};
          auto l8 = b.BeginLoop(SsaRegionKind::kLoopVec, "affix.w8",
                                b.ConstI64(0), end, ok_init, 8);
          const SsaValueId l =
              b.Load(b.Gep(start, l8.iv, 1), SsaType::I64(), 1);
          const SsaValueId r =
              b.Load(b.Gep(needle.data, l8.iv, 1), SsaType::I64(), 1);
          const std::array<SsaValueId, 1> f_y{b.ConstBool(false)};
          b.BreakIf(b.ICmp(SsaCmpPred::kNe, l, r), f_y);
          const auto r8 = b.EndLoop(l8, l8.carried);

          return EmitIfElse1(
              b, r8[0], "affix.t", SsaType::I64(),
              [&]() -> SsaValueId {
                auto l1 = b.BeginLoop(SsaRegionKind::kLoopVec, "affix.w1", end,
                                      needle.length, ok_init, 1);
                const SsaValueId lb = b.LoadAt(start, l1.iv, SsaType::U8());
                const SsaValueId rb =
                    b.LoadAt(needle.data, l1.iv, SsaType::U8());
                b.BreakIf(b.ICmp(SsaCmpPred::kNe, lb, rb), f_y);
                const auto r1 = b.EndLoop(l1, l1.carried);
                return b.ZExt(r1[0], SsaType::I64());
              },
              [&] { return b.ConstI64(0); });
        },
        [&] { return b.ConstI64(0); });
  }

  SsaValueId EmitFixedLenBytesEq(SsaSliceView var, std::string_view imm,
                                 bool negate) {
    const SsaValueId same = EmitIfElse1(
        b,
        b.ICmp(SsaCmpPred::kEq, var.length,
               b.ConstI64(static_cast<int64_t>(imm.size()))),
        "flcmp", SsaType::I64(),
        [&]() -> SsaValueId {
          size_t off = 0;
          SsaValueId ok = b.ConstBool(true);
          while (off + 8U <= imm.size()) {
            uint64_t exp = 0;
            std::memcpy(&exp, imm.data() + off, 8);
            const SsaValueId got = b.Load(
                b.Gep(var.data, b.ConstI64(static_cast<int64_t>(off)), 1),
                SsaType::I64(), 1);
            ok = Band(ok, b.ICmp(SsaCmpPred::kEq, got,
                                 b.ConstI64(std::bit_cast<int64_t>(exp))));
            off += 8U;
          }
          if (off + 4U <= imm.size()) {
            uint32_t exp = 0;
            std::memcpy(&exp, imm.data() + off, 4);
            const SsaValueId got = b.Load(
                b.Gep(var.data, b.ConstI64(static_cast<int64_t>(off)), 1),
                SsaType::U32(), 1);
            ok = Band(ok, b.ICmp(SsaCmpPred::kEq, got,
                                 b.ConstI(SsaType::U32(), exp)));
            off += 4U;
          }
          if (off + 2U <= imm.size()) {
            uint16_t exp = 0;
            std::memcpy(&exp, imm.data() + off, 2);
            const SsaValueId got = b.Load(
                b.Gep(var.data, b.ConstI64(static_cast<int64_t>(off)), 1),
                SsaType::U16(), 1);
            ok = Band(ok, b.ICmp(SsaCmpPred::kEq, got,
                                 b.ConstI(SsaType::U16(), exp)));
            off += 2U;
          }
          if (off < imm.size()) {
            const auto exp = static_cast<uint8_t>(imm[off]);
            const SsaValueId got = b.LoadAt(
                var.data, b.ConstI64(static_cast<int64_t>(off)), SsaType::U8());
            ok = Band(ok, b.ICmp(SsaCmpPred::kEq, got, b.ConstU8(exp)));
          }
          return b.ZExt(ok, SsaType::I64());
        },
        [&] { return b.ConstI64(0); });
    return negate ? b.Xor(same, b.ConstI64(1)) : same;
  }

  SsaValueId EmitBytesComparison(BO op, SsaSliceView left, SsaSliceView right) {
    if (op == BO::kEquals || op == BO::kNotEquals) {
      const SsaValueId same =
          EmitAffixMatch(left, right, false, b.ConstBool(true));
      return op == BO::kEquals ? same : b.Xor(same, b.ConstI64(1));
    }
    const SsaValueId n =
        Sel(b.ICmp(SsaCmpPred::kULe, left.length, right.length), left.length,
            right.length);
    const SsaValueId cmp = EmitIfElse1(
        b, b.ICmp(SsaCmpPred::kEq, n, b.ConstI64(0)), "bytes.empty",
        SsaType::I32(), [&] { return b.ConstI32(0); },
        [&] { return EmitMemcmp(left.data, right.data, n); });
    const SsaCmpPred spred = *ToSsaCmpPred(op, false);
    const SsaCmpPred upred = *ToSsaCmpPred(op, true);
    const SsaValueId zero = b.ConstI32(0);
    return b.ZExt(
        Sel(b.ICmp(SsaCmpPred::kEq, cmp, zero),
            b.ICmp(upred, left.length, right.length), b.ICmp(spred, cmp, zero)),
        SsaType::I64());
  }

  SsaValueId EmitStringSliceComparison(BO op, SsaValueId lhs_slot,
                                       SsaValueId rhs_slot,
                                       SsaValueId lhs_ext_base,
                                       SsaValueId rhs_ext_base) {
    auto load_ext_ptr = [&](SsaValueId tail, SsaValueId ext_base) {
      if (ext_base != kInvalidSsaValue) {
        const SsaValueId body_off = b.Load(tail, SsaType::I64());
        return b.Gep(ext_base, b.Add(body_off, b.ConstI64(1)), 8);
      }
      return b.Load(tail, SsaType::Ptr(in_alias));
    };
    if (op == BO::kEquals || op == BO::kNotEquals) {
      const SsaValueId lw0 = b.Load(lhs_slot, SsaType::I64());
      const SsaValueId rw0 = b.Load(rhs_slot, SsaType::I64());
      const SsaValueId eq = EmitIfElse1(
          b, b.ICmp(SsaCmpPred::kEq, lw0, rw0), "slice.eq.head",
          SsaType::Bool(),
          [&]() -> SsaValueId {
            const SsaValueId len = b.Load(lhs_slot, SsaType::U32());
            const SsaValueId l_tail = b.Gep(lhs_slot, b.ConstI64(8), 1);
            const SsaValueId r_tail = b.Gep(rhs_slot, b.ConstI64(8), 1);
            return EmitIfElse1(
                b,
                b.ICmp(SsaCmpPred::kULe, len,
                       b.ConstI(SsaType::U32(), StringSlice::kInlineLimit)),
                "slice.eq.inl", SsaType::Bool(),
                [&] {
                  return b.ICmp(SsaCmpPred::kEq, b.Load(l_tail, SsaType::I64()),
                                b.Load(r_tail, SsaType::I64()));
                },
                [&] {
                  const SsaValueId lp = b.Gep(
                      load_ext_ptr(l_tail, lhs_ext_base), b.ConstI64(4), 1);
                  const SsaValueId rp = b.Gep(
                      load_ext_ptr(r_tail, rhs_ext_base), b.ConstI64(4), 1);
                  return b.ICmp(
                      SsaCmpPred::kEq,
                      EmitMemcmp(lp, rp,
                                 b.Sub(len, b.ConstI(SsaType::U32(), 4))),
                      b.ConstI32(0));
                });
          },
          [&] { return b.ConstBool(false); });
      return b.ZExt(op == BO::kEquals ? eq : Bnot(eq), SsaType::I64());
    }
    auto to_be = [&](SsaValueId v) {
      if constexpr (std::endian::native == std::endian::little) {
        return b.ByteSwap(v);
      }
      return v;
    };
    const SsaCmpPred spred = *ToSsaCmpPred(op, false);
    const SsaCmpPred upred = *ToSsaCmpPred(op, true);
    const SsaValueId lp =
        to_be(b.Load(b.Gep(lhs_slot, b.ConstI64(4), 1), SsaType::U32()));
    const SsaValueId rp =
        to_be(b.Load(b.Gep(rhs_slot, b.ConstI64(4), 1), SsaType::U32()));
    const SsaValueId res = EmitIfElse1(
        b, b.ICmp(SsaCmpPred::kNe, lp, rp), "slice.ord.pfx", SsaType::Bool(),
        [&] { return b.ICmp(upred, lp, rp); },
        [&]() -> SsaValueId {
          const SsaValueId ll = b.Load(lhs_slot, SsaType::U32());
          const SsaValueId rl = b.Load(rhs_slot, SsaType::U32());
          const SsaValueId min_len =
              Sel(b.ICmp(SsaCmpPred::kULe, ll, rl), ll, rl);
          return EmitIfElse1(
              b, b.ICmp(SsaCmpPred::kULe, min_len, b.ConstI(SsaType::U32(), 4)),
              "slice.ord.short", SsaType::Bool(),
              [&] { return b.ICmp(upred, ll, rl); },
              [&]() -> SsaValueId {
                const SsaValueId l_inl =
                    b.ICmp(SsaCmpPred::kULe, ll,
                           b.ConstI(SsaType::U32(), StringSlice::kInlineLimit));
                const SsaValueId r_inl =
                    b.ICmp(SsaCmpPred::kULe, rl,
                           b.ConstI(SsaType::U32(), StringSlice::kInlineLimit));
                const SsaValueId l_tail = b.Gep(lhs_slot, b.ConstI64(8), 1);
                const SsaValueId r_tail = b.Gep(rhs_slot, b.ConstI64(8), 1);
                return EmitIfElse1(
                    b, Band(l_inl, r_inl), "slice.ord.inl", SsaType::Bool(),
                    [&] {
                      const SsaValueId lt =
                          to_be(b.Load(l_tail, SsaType::U64()));
                      const SsaValueId rt =
                          to_be(b.Load(r_tail, SsaType::U64()));
                      return Sel(b.ICmp(SsaCmpPred::kEq, lt, rt),
                                 b.ICmp(upred, ll, rl), b.ICmp(upred, lt, rt));
                    },
                    [&] {
                      const SsaValueId l_rest =
                          Sel(l_inl, l_tail,
                              b.Gep(load_ext_ptr(l_tail, lhs_ext_base),
                                    b.ConstI64(4), 1));
                      const SsaValueId r_rest =
                          Sel(r_inl, r_tail,
                              b.Gep(load_ext_ptr(r_tail, rhs_ext_base),
                                    b.ConstI64(4), 1));
                      const SsaValueId cmp = EmitMemcmp(
                          l_rest, r_rest,
                          b.Sub(min_len, b.ConstI(SsaType::U32(), 4)));
                      return Sel(b.ICmp(SsaCmpPred::kEq, cmp, b.ConstI32(0)),
                                 b.ICmp(upred, ll, rl),
                                 b.ICmp(spred, cmp, b.ConstI32(0)));
                    });
              });
        });
    return b.ZExt(res, SsaType::I64());
  }

  SsaValueId EmitRare2ByteContainsPrefilter(SsaSliceView text, SsaValueId b0,
                                            SsaValueId b1, SsaValueId off_diff,
                                            SsaValueId min_len) {
    return EmitIfElse1(
        b, b.ICmp(SsaCmpPred::kUGe, text.length, min_len), "like2b.scan",
        SsaType::I64(),
        [&]() -> SsaValueId {
          const SsaValueId limit = b.Sub(text.length, off_diff);
          const SsaValueId vec_lim =
              Sel(b.ICmp(SsaCmpPred::kUGe, limit, b.ConstI64(16)),
                  b.Sub(limit, b.ConstI64(15)), b.ConstI64(0));
          const SsaValueId b0_8 = b.Trunc(b0, SsaType::U8());
          const SsaValueId b1_8 = b.Trunc(b1, SsaType::U8());
          const SsaValueId vb0 = b.Splat(b0_8, 16);
          const SsaValueId vb1 = b.Splat(b1_8, 16);
          const std::array<SsaValueId, 1> init0{b.ConstBool(false)};
          const std::array<SsaValueId, 1> hit1{b.ConstBool(true)};

          auto vl = b.BeginLoop(SsaRegionKind::kLoopVec, "like2b.vec",
                                b.ConstI64(0), vec_lim, init0, 16);
          const SsaValueId ld0 =
              b.Load(b.Gep(text.data, vl.iv, 1), SsaType::U8(16), 1);
          const SsaValueId ld1 = b.Load(
              b.Gep(text.data, b.Add(vl.iv, off_diff), 1), SsaType::U8(16), 1);
          const SsaValueId any =
              b.ReduceOr(b.And(b.ICmp(SsaCmpPred::kEq, ld0, vb0),
                               b.ICmp(SsaCmpPred::kEq, ld1, vb1)));
          b.BreakIf(any, hit1);
          const auto vout = b.EndLoop(vl, vl.carried);

          return EmitIfElse1(
              b, vout[0], "like2b.vh", SsaType::I64(),
              [&] { return b.ConstI64(1); },
              [&]() -> SsaValueId {
                const SsaValueId tail_start = b.And(
                    b.Add(vec_lim, b.ConstI64(15)), b.ConstI64(~int64_t{15}));
                auto tl = b.BeginLoop(SsaRegionKind::kLoopVec, "like2b.tail",
                                      tail_start, limit, init0, 1);
                const SsaValueId c0 = b.LoadAt(text.data, tl.iv, SsaType::U8());
                const SsaValueId c1 =
                    b.LoadAt(text.data, b.Add(tl.iv, off_diff), SsaType::U8());
                b.BreakIf(Band(b.ICmp(SsaCmpPred::kEq, c0, b0_8),
                               b.ICmp(SsaCmpPred::kEq, c1, b1_8)),
                          hit1);
                const auto tout = b.EndLoop(tl, tl.carried);
                return b.ZExt(tout[0], SsaType::I64());
              });
        },
        [&] { return b.ConstI64(0); });
  }

  std::pair<SsaValueId, SsaValueId> EmitContainsExactMatch(
      SsaSliceView text, SsaSliceView needle, SsaValueId b0, SsaValueId b1,
      SsaValueId off_diff) {
    const std::array<SsaType, 2> rts{SsaType::I64(), SsaType::Bool()};
    auto ih =
        b.BeginIf("likecnt.scan",
                  b.ICmp(SsaCmpPred::kUGe, text.length, needle.length), rts);
    const SsaValueId limit = b.Sub(text.length, off_diff);
    const SsaValueId vec_lim =
        Sel(b.ICmp(SsaCmpPred::kUGe, limit, b.ConstI64(16)),
            b.Sub(limit, b.ConstI64(15)), b.ConstI64(0));
    const SsaValueId b0_8 = b.Trunc(b0, SsaType::U8());
    const SsaValueId b1_8 = b.Trunc(b1, SsaType::U8());
    const SsaValueId vb0 = b.Splat(b0_8, 16);
    const SsaValueId vb1 = b.Splat(b1_8, 16);
    const SsaValueId len_le2 =
        b.ICmp(SsaCmpPred::kULe, needle.length, b.ConstI64(2));

    // Loop 1: 16-byte SIMD scan tracking {found, vhi, next_iv}.
    const std::array<SsaValueId, 3> v_inits{b.ConstBool(false),
                                            b.ConstU8(0, 16), b.ConstI64(0)};
    auto vl = b.BeginLoop(SsaRegionKind::kLoopVec, "likecnt.vec", b.ConstI64(0),
                          vec_lim, v_inits, 16);
    const SsaValueId ld0 =
        b.Load(b.Gep(text.data, vl.iv, 1), SsaType::U8(16), 1);
    const SsaValueId ld1 =
        b.Load(b.Gep(text.data, b.Add(vl.iv, off_diff), 1), SsaType::U8(16), 1);
    const SsaValueId next_vhi = b.Or(vl.carried[1], ld0);
    const SsaValueId mask16 =
        b.BitMask(b.And(b.ICmp(SsaCmpPred::kEq, ld0, vb0),
                        b.ICmp(SsaCmpPred::kEq, ld1, vb1)),
                  SsaType::U16());
    const SsaValueId v_hit = EmitIfElse1(
        b, b.ICmp(SsaCmpPred::kNe, mask16, b.ConstI(SsaType::U16(), 0)),
        "likecnt.vchk", SsaType::Bool(),
        [&]() -> SsaValueId {
          const std::array<SsaValueId, 2> m_inits{mask16, b.ConstBool(false)};
          auto mw = b.BeginWhile("likecnt.m", m_inits);
          const SsaValueId bit16 = b.Cttz(mw.carried[0], true);
          const SsaValueId pos = b.Add(vl.iv, b.ZExt(bit16, SsaType::I64()));
          const SsaValueId matched = EmitIfElse1(
              b, len_le2, "likecnt.v2", SsaType::I64(),
              [&] { return b.ConstI64(1); },
              [&] {
                return EmitAffixMatch({needle.length, b.Gep(text.data, pos, 1)},
                                      needle, false);
              });
          const SsaValueId ok = b.ICmp(SsaCmpPred::kNe, matched, b.ConstI64(0));
          const std::array<SsaValueId, 2> hit_y{mw.carried[0],
                                                b.ConstBool(true)};
          b.BreakIf(ok, hit_y);
          const SsaValueId rem = b.Blsr(mw.carried[0]);
          const std::array<SsaValueId, 2> miss_y{rem, b.ConstBool(false)};
          b.BreakIf(b.ICmp(SsaCmpPred::kEq, rem, b.ConstI(SsaType::U16(), 0)),
                    miss_y);
          return b.EndLoop(mw, miss_y)[1];
        },
        [&] { return b.ConstBool(false); });
    const SsaValueId next_iv = b.Add(vl.iv, b.ConstI64(16), SsaCheckMode::kNuw);
    const std::array<SsaValueId, 3> v_hit_y{b.ConstBool(true), next_vhi,
                                            next_iv};
    b.BreakIf(v_hit, v_hit_y);
    const std::array<SsaValueId, 3> v_next{b.ConstBool(false), next_vhi,
                                           next_iv};
    const auto vout = b.EndLoop(vl, v_next);

    const SsaValueId init_shi = b.ReduceOr(vout[1]);
    const std::array<SsaType, 2> trts{SsaType::I64(), SsaType::Bool()};
    auto tih = b.BeginIf("likecnt.vh", vout[0], trts);
    const SsaValueId v_na =
        b.ICmp(SsaCmpPred::kNe, b.And(init_shi, b.ConstU8(0x80)), b.ConstU8(0));
    const std::array<SsaValueId, 2> v_res{b.ConstI64(1), v_na};
    b.BeginElse(tih, v_res);
    const std::array<SsaValueId, 2> t_inits{b.ConstBool(false), init_shi};
    auto tl = b.BeginLoop(SsaRegionKind::kLoopVec, "likecnt.tail", vout[2],
                          limit, t_inits, 1);
    const SsaValueId c0 = b.LoadAt(text.data, tl.iv, SsaType::U8());
    const SsaValueId c1 =
        b.LoadAt(text.data, b.Add(tl.iv, off_diff), SsaType::U8());
    const SsaValueId next_shi = b.Or(tl.carried[1], c0);
    const SsaValueId t_hit = EmitIfElse1(
        b,
        Band(b.ICmp(SsaCmpPred::kEq, c0, b0_8),
             b.ICmp(SsaCmpPred::kEq, c1, b1_8)),
        "likecnt.tchk", SsaType::Bool(),
        [&]() -> SsaValueId {
          const SsaValueId m = EmitIfElse1(
              b, len_le2, "likecnt.t2", SsaType::I64(),
              [&] { return b.ConstI64(1); },
              [&] {
                return EmitAffixMatch(
                    {needle.length, b.Gep(text.data, tl.iv, 1)}, needle, false);
              });
          return b.ICmp(SsaCmpPred::kNe, m, b.ConstI64(0));
        },
        [&] { return b.ConstBool(false); });
    const std::array<SsaValueId, 2> t_hy{b.ConstBool(true), next_shi};
    b.BreakIf(t_hit, t_hy);
    const std::array<SsaValueId, 2> t_ny{b.ConstBool(false), next_shi};
    const auto tout = b.EndLoop(tl, t_ny);
    const SsaValueId t_na =
        b.ICmp(SsaCmpPred::kNe, b.And(tout[1], b.ConstU8(0x80)), b.ConstU8(0));
    const std::array<SsaValueId, 2> t_res{b.ZExt(tout[0], SsaType::I64()),
                                          t_na};
    const auto scan_res = b.EndIf(tih, t_res);
    b.BeginElse(ih, scan_res);
    const std::array<SsaValueId, 2> short_res{b.ConstI64(0),
                                              b.ConstBool(false)};
    const auto final_res = b.EndIf(ih, short_res);
    return {final_res[0], final_res[1]};
  }

  // ---- CompiledInPhysicalView Probe (Lane-Polymorphic) --------------------

  SsaValueId EmitInViewInlineKeys(SsaValueId view, SsaValueId x,
                                  SsaValueId len) {
    using View = CompiledInPhysicalView;
    const uint8_t w = b.Program().insts[x].type.lanes;
    auto word = [&](size_t byte_off) {
      const SsaValueId v =
          b.DescLoad(view, static_cast<uint32_t>(byte_off), SsaType::I64());
      return w > 1U ? b.Splat(v, w) : v;
    };
    const SsaValueId count = word(offsetof(View, mask_or_count));
    SsaValueId hit = b.ConstBool(false, w);
    for (size_t k = 0; k < View::kMaxInlineKeys; ++k) {
      SsaValueId eq =
          Band(b.ICmp(SsaCmpPred::kULt, b.ConstI64(static_cast<int64_t>(k), w),
                      count),
               b.ICmp(SsaCmpPred::kEq, x,
                      word(offsetof(View, inline_keys) + 8U * k)));
      if (len != kInvalidSsaValue) {
        SsaValueId kl = b.ZExt(
            b.DescLoad(view,
                       static_cast<uint32_t>(offsetof(View, inline_lens) + k),
                       SsaType::U8()),
            SsaType::I64());
        if (w > 1U) kl = b.Splat(kl, w);
        eq = Band(eq, b.ICmp(SsaCmpPred::kEq, len, kl));
      }
      hit = k == 0 ? eq : Bor(hit, eq);
    }
    return hit;
  }

  SsaValueId EmitInViewSmallStrings(SsaValueId view, SsaValueId len,
                                    SsaValueId raw8) {
    const uint8_t w = b.Program().insts[len].type.lanes;
    const SsaValueId eight = b.ConstI64(8, w);
    const SsaValueId sh = Sel(b.ICmp(SsaCmpPred::kULt, len, eight),
                              b.Shl(len, b.ConstI64(3, w)), b.ConstI64(0, w));
    const SsaValueId mask =
        Sel(b.ICmp(SsaCmpPred::kEq, len, eight), b.ConstI64(-1, w),
            b.Sub(b.Shl(b.ConstI64(1, w), sh), b.ConstI64(1, w)));
    return Band(b.ICmp(SsaCmpPred::kULe, len, eight),
                EmitInViewInlineKeys(view, b.And(raw8, mask), len));
  }

  SsaValueId EmitInViewMask64(SsaValueId view, SsaValueId x) {
    using View = CompiledInPhysicalView;
    const uint8_t w = b.Program().insts[x].type.lanes;
    auto word = [&](size_t byte_off) {
      const SsaValueId v =
          b.DescLoad(view, static_cast<uint32_t>(byte_off), SsaType::I64());
      return w > 1U ? b.Splat(v, w) : v;
    };
    const SsaValueId off = b.Sub(x, word(offsetof(View, min_val)));
    const SsaValueId in = b.ICmp(SsaCmpPred::kULt, off, b.ConstI64(64, w));
    const SsaValueId bits = b.LShr(word(offsetof(View, mask_or_count)),
                                   Sel(in, off, b.ConstI64(0, w)));
    return Band(in, b.ICmp(SsaCmpPred::kNe, b.And(bits, b.ConstI64(1, w)),
                           b.ConstI64(0, w)));
  }

  SsaValueId EmitInViewIntHashScalar(SsaValueId view, SsaValueId x) {
    using View = CompiledInPhysicalView;
    const SsaValueId min_v =
        b.DescLoad(view, offsetof(View, min_val), SsaType::I64());
    const SsaValueId max_v =
        b.DescLoad(view, offsetof(View, max_val), SsaType::I64());
    const SsaValueId mask =
        b.DescLoad(view, offsetof(View, mask_or_count), SsaType::I64());
    const SsaValueId in =
        b.ICmp(SsaCmpPred::kULe, b.Sub(x, min_v), b.Sub(max_v, min_v));
    return EmitIfElse1(
        b, in, "pin.ht", SsaType::Bool(),
        [&]() -> SsaValueId {
          const SsaValueId keys = b.DescLoad(view, offsetof(View, hash_keys),
                                             SsaType::Ptr(in_alias));
          const SsaValueId occ = b.DescLoad(view, offsetof(View, hash_occupied),
                                            SsaType::Ptr(in_alias));
          SsaValueId h = b.Xor(x, b.LShr(x, b.ConstI64(33)));
          h = b.Mul(h,
                    b.ConstI64(std::bit_cast<int64_t>(0xFF51AFD7ED558CCDULL)));
          h = b.Mul(b.Xor(h, b.LShr(h, b.ConstI64(33))),
                    b.ConstI64(std::bit_cast<int64_t>(0xC4CEB9FE1A85EC53ULL)));
          h = b.Xor(h, b.LShr(h, b.ConstI64(33)));
          const std::array<SsaValueId, 2> inits{b.And(h, mask),
                                                b.ConstBool(false)};
          auto wh = b.BeginWhile("pin.htl", inits);
          const SsaValueId slot = wh.carried[0];
          const SsaValueId has =
              b.ICmp(SsaCmpPred::kNe, b.LoadAt(occ, slot, SsaType::U8()),
                     b.ConstU8(0));
          const std::array<SsaValueId, 2> miss_y{slot, b.ConstBool(false)};
          b.BreakIf(Bnot(has), miss_y);
          const SsaValueId eq =
              b.ICmp(SsaCmpPred::kEq, b.LoadAt(keys, slot, SsaType::I64()), x);
          const std::array<SsaValueId, 2> hit_y{slot, b.ConstBool(true)};
          b.BreakIf(eq, hit_y);
          const std::array<SsaValueId, 2> next{
              b.And(b.Add(slot, b.ConstI64(1)), mask), b.ConstBool(false)};
          return b.EndLoop(wh, next)[1];
        },
        [&] { return b.ConstBool(false); });
  }

  // ---- Scalar Descriptor & Frame Initialization Helpers -------------------

  SsaValueId CallStoreNumericParts(SsaValueId hi, SsaValueId lo,
                                   SsaValueId scale) {
    const uint32_t sp =
        GetCallSpec("TinylambStoreNumericParts",
                    SsaExternalCallSpec{
                        .name = "TinylambStoreNumericParts",
                        .ret_type = SsaType::Ptr(arena_alias),
                        .arg_types = {SsaType::Ptr(), SsaType::I64(),
                                      SsaType::I64(), SsaType::I64()},
                        .preserve_most = true,
                        .no_sync_no_free = false,
                        .mem_mode = 5U,
                        .nocapture_args = {0},
                        .noalias_outputs = true,
                    });
    const std::array<SsaValueId, 4> args{arena_val, hi, lo, scale};
    return b.CallCold(sp, args);
  }

  std::vector<SsaInputBinding> LoadInputs(
      const LambScalar& program, SsaValueId inputs_ptr,
      span<const uint32_t> sources,
      span<const LambScalar::DecimalInput> dec_specs, bool defer_in_ptrs,
      bool hoist_nonnull, span<const uint8_t> needed = {},
      size_t out_slot = SIZE_MAX) {
    std::vector<SsaInputBinding> cols;
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (inst.kind != LK::kInput) continue;
      if (inst.lhs >= cols.size()) cols.resize(inst.lhs + 1U);
      if (!sources.empty() && sources[id] != 0U) continue;
      if (cols[inst.lhs].data != kInvalidSsaValue ||
          cols[inst.lhs].inputs_base != kInvalidSsaValue) {
        continue;
      }
      const auto dec = inst.lhs < dec_specs.size() ? dec_specs[inst.lhs]
                                                   : LambScalar::DecimalInput{};
      if (defer_in_ptrs) {
        cols[inst.lhs] = {.data = kInvalidSsaValue,
                          .bitmap = kInvalidSsaValue,
                          .inputs_base = inputs_ptr,
                          .col_idx = inst.lhs,
                          .is_slice = LambScalar::SliceInput(inst.type),
                          .decimal = dec,
                          .out_slot = out_slot};
      } else {
        const uint64_t base = uint64_t{inst.lhs} * 2U;
        const SsaValueId data =
            b.LoadAt(inputs_ptr, b.ConstI64(static_cast<int64_t>(base)),
                     SsaType::Ptr(in_alias));
        const SsaValueId bm =
            hoist_nonnull
                ? kInvalidSsaValue
                : b.LoadAt(inputs_ptr,
                           b.ConstI64(static_cast<int64_t>(base + 1U)),
                           SsaType::Ptr(in_alias));
        cols[inst.lhs] = {.data = data,
                          .bitmap = bm,
                          .inputs_base = kInvalidSsaValue,
                          .col_idx = inst.lhs,
                          .is_slice = LambScalar::SliceInput(inst.type),
                          .decimal = dec,
                          .out_slot = SIZE_MAX};
      }
    }
    return cols;
  }

  std::vector<SsaValueId> InitImmStrGlobals(const LambScalar& program,
                                            span<const uint8_t> needed = {}) {
    std::vector<SsaValueId> out;
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (inst.kind != LK::kImm || !LambScalar::SliceInput(inst.type)) continue;
      if (out.empty()) out.assign(program.code.size(), kInvalidSsaValue);
      const std::string_view text = program.ImmText(inst);
      std::vector<uint8_t> buf(sizeof(int64_t) + text.size(), 0U);
      const auto len = static_cast<int64_t>(text.size());
      std::memcpy(buf.data(), &len, sizeof(len));
      if (!text.empty()) {
        std::memcpy(buf.data() + sizeof(len), text.data(), text.size());
      }
      const uint32_t tid =
          b.AddConstTableBytes("lamb.imm.str", std::move(buf), in_alias);
      out[id] = b.ConstTablePtr(tid, in_alias);
    }
    return out;
  }

  std::vector<SsaHoistedNumLit> InitHoistedNumLits(
      const LambScalar& program, SsaValueId lits,
      span<const uint8_t> needed = {}) {
    std::vector<SsaHoistedNumLit> out;
    if (lits == kInvalidSsaValue) return out;
    std::unordered_map<uint32_t, SsaHoistedNumLit> by_slot;
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (inst.kind != LK::kFrameSlot || inst.type != VT::kNumeric ||
          program.MaskOf(id) != LambScalar::kRootMask) {
        continue;
      }
      if (out.empty()) out.resize(program.code.size());
      auto [it, fresh] = by_slot.try_emplace(inst.lhs);
      if (fresh) {
        const SsaValueId off = b.LoadAt(
            lits, b.ConstI64(static_cast<int64_t>(inst.lhs)), SsaType::I64());
        const SsaValueId body = b.Gep(lits, off, 8);
        const SsaValueId hi = b.LoadAt(body, b.ConstI64(0), SsaType::I64());
        const SsaValueId lo = b.LoadAt(body, b.ConstI64(1), SsaType::I64());
        const SsaValueId sc = b.LoadAt(body, b.ConstI64(2), SsaType::I64());
        const SsaValueId v128 = EmitPackI128(b, lo, hi);
        const SsaValueId bad =
            b.ICmp(SsaCmpPred::kULt, b.ConstI64(Numeric128::kMaxScale), sc);
        it->second = {v128, sc, bad};
      }
      out[id] = it->second;
    }
    return out;
  }

  SsaDerivedBinding UnpackDivMagic(SsaValueId lits, uint64_t off) {
    const SsaValueId w0 =
        b.LoadAt(lits, b.ConstI64(static_cast<int64_t>(off)), SsaType::I64());
    const SsaValueId w1 = b.LoadAt(
        lits, b.ConstI64(static_cast<int64_t>(off + 1U)), SsaType::I64());
    SsaDerivedBinding db;
    db.w0 = w0;
    db.w1 = w1;
    db.shift = b.And(w1, b.ConstI64(LambScalar::kDivMagicShiftMask));
    if (!dm_normal_only && defer_div_magic && simd_width == 0U) {
      constexpr uint64_t kSpecialMask = LambScalar::kDivMagicErrMask |
                                        LambScalar::kDivMagicPosOne |
                                        LambScalar::kDivMagicNegOne;
      EmitBailIf(
          b,
          b.ICmp(SsaCmpPred::kNe,
                 b.And(w1, b.ConstI64(std::bit_cast<int64_t>(kSpecialMask))),
                 b.ConstI64(0)),
          bail_ret);
      db.is_zero = b.ConstBool(false);
      db.is_err_replay = b.ConstBool(false);
      db.is_pos1 = b.ConstBool(false);
      db.is_neg1 = b.ConstBool(false);
    } else if (!dm_normal_only) {
      const SsaValueId et = b.And(w1, b.ConstI64(LambScalar::kDivMagicErrMask));
      db.is_zero = b.ICmp(
          SsaCmpPred::kEq, et,
          b.ConstI64(static_cast<int64_t>(uint64_t{LambScalar::kDerivedErrSql}
                                          << LambScalar::kDivMagicErrShift)));
      db.is_err_replay =
          Band(b.ICmp(SsaCmpPred::kNe, et, b.ConstI64(0)), Bnot(db.is_zero));
      db.is_pos1 = b.ICmp(SsaCmpPred::kNe,
                          b.And(w1, b.ConstI64(LambScalar::kDivMagicPosOne)),
                          b.ConstI64(0));
      db.is_neg1 = b.ICmp(SsaCmpPred::kNe,
                          b.And(w1, b.ConstI64(LambScalar::kDivMagicNegOne)),
                          b.ConstI64(0));
    } else {
      db.is_zero = b.ConstBool(false);
      db.is_err_replay = b.ConstBool(false);
      db.is_pos1 = b.ConstBool(false);
      db.is_neg1 = b.ConstBool(false);
    }
    db.is_add =
        b.ICmp(SsaCmpPred::kNe, b.And(w1, b.ConstI64(LambScalar::kDivMagicAdd)),
               b.ConstI64(0));
    db.is_sub =
        b.ICmp(SsaCmpPred::kNe, b.And(w1, b.ConstI64(LambScalar::kDivMagicSub)),
               b.ConstI64(0));
    db.is_pow2 = Band(
        b.ICmp(SsaCmpPred::kNe,
               b.And(w1, b.ConstI64(LambScalar::kDivMagicPow2)), b.ConstI64(0)),
        b.ICmp(SsaCmpPred::kULe, db.shift, b.ConstI64(62)));
    return db;
  }

  SsaDerivedMap InitDerived(const LambScalar& program, SsaValueId literals,
                            span<const uint8_t> needed = {}) {
    SsaDerivedMap out;
    if (program.num_derived == 0U || literals == kInvalidSsaValue) return out;
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (inst.kind != LK::kDerivedFrame) continue;
      const DK dk = inst.GetDerivedKind();
      const uint64_t key = LambScalar::DerivedUseKey(dk, inst.rhs);
      if (out.contains(key)) continue;
      const uint64_t off = program.DerivedWordOffset(inst.lhs);
      if (dk == DK::kSliceHeader8) {
        const SsaValueId slot =
            b.Gep(literals, b.ConstI64(static_cast<int64_t>(off)), 8);
        out.emplace(key, SsaDerivedBinding{.w0 = slot, .w1 = literals});
      } else if (dk == DK::kDivMagicI64) {
        if (defer_div_magic) {
          out.emplace(key, SsaDerivedBinding{.w0 = kInvalidSsaValue,
                                             .w1 = literals,
                                             .lazy_off = off});
        } else {
          out.emplace(key, UnpackDivMagic(literals, off));
        }
      } else if (dk == DK::kInSetDesc) {
        bool is_str_set = false;
        for (const auto& ci : program.code) {
          if (ci.kind == LK::kInSet && ci.rhs == inst.rhs &&
              program.code[ci.lhs].type == VT::kVarChar) {
            is_str_set = true;
            break;
          }
        }
        if ((total_in_sets <= 1U && !is_str_set) ||
            (simd_width >= 2U && total_in_sets <= kMaxSimdInSets)) {
          const SsaValueId w0 =
              b.LoadAt(literals, b.ConstI64(static_cast<int64_t>(off)),
                       SsaType::Ptr(in_alias));
          const SsaValueId w1 =
              b.LoadAt(literals, b.ConstI64(static_cast<int64_t>(off + 1U)),
                       SsaType::I64());
          SsaDerivedBinding db{.w0 = w0, .w1 = w1};
          const uint32_t view_sp = GetCallSpec(
              "TinylambInSetView", SsaExternalCallSpec{
                                       .name = "TinylambInSetView",
                                       .ret_type = SsaType::Ptr(in_alias),
                                       .arg_types = {SsaType::Ptr()},
                                       .preserve_most = true,
                                       .readonly = true,
                                       .no_sync_no_free = true,
                                       .mem_mode = 1U,
                                   });
          const std::array<SsaValueId, 1> vargs{w0};
          if (derived_err_free) {
            db.in_view = b.CallCold(view_sp, vargs);
          } else {
            const SsaValueId valid = Band(
                b.ICmp(SsaCmpPred::kEq, w1, b.ConstI64(0)), b.IsNotNullPtr(w0));
            db.in_view = EmitIfElse1(
                b, valid, "inview", SsaType::Ptr(in_alias),
                [&] { return b.CallCold(view_sp, vargs); },
                [&] { return NullPtr(in_alias); });
          }
          out.emplace(key, db);
        } else {
          SsaDerivedBinding db{};
          db.lazy_off = off;
          out.emplace(key, db);
        }
      } else {
        const SsaValueId w0 = b.LoadAt(
            literals, b.ConstI64(static_cast<int64_t>(off)), SsaType::I64());
        const SsaValueId w1 =
            b.LoadAt(literals, b.ConstI64(static_cast<int64_t>(off + 1U)),
                     SsaType::I64());
        out.emplace(key, SsaDerivedBinding{.w0 = w0, .w1 = w1});
      }
    }
    return out;
  }

  // ---- Complete Scalar `LambScalar` DAG Evaluator -------------------------

  struct EvalScalarArgs {
    const LambScalar& program;
    span<const SsaInputBinding> cols;
    SsaValueId literals{kInvalidSsaValue};
    const SsaDerivedMap& derived;
    span<const SsaValueId> imm_str_globals{};
    span<const SsaHoistedNumLit> hoisted_num_lits{};
    SsaValueId physical{kInvalidSsaValue};
    span<const SsaExprVal> cached{};
    span<const uint8_t> hoist{};
    const SsaExprLane* decoded{nullptr};
    span<const uint8_t> input_columns{};
    SsaValueId invalid_code{kInvalidSsaValue};
    span<const SsaExprVal> passing{};
    span<const uint32_t> sources{};
    SsaValueId* arena_dirty{nullptr};
    SsaValueId* err_io{nullptr};
    bool assume_nonnull{false};
    const StageOptResult* opt{nullptr};
    span<const std::pair<SsaValueId, SsaValueId>> blk_bm_words{};
    span<const uint8_t> needed{};
    span<const size_t> only_roots{};
    span<const SsaValueId> col_rows{};
    size_t lit_out_slot{SIZE_MAX};
  };

  std::vector<SsaExprVal> EvaluateScalar(const EvalScalarArgs& a) {
    const LambScalar& program = a.program;
    auto has_call_prog = [](const LambScalar& p) {
      for (size_t i = 0; i < p.code.size(); ++i) {
        const auto& ins = p.code[i];
        if ((ins.kind == LK::kCallBuiltin &&
             !p.IsInlineBuiltin(static_cast<uint32_t>(i))) ||
            ins.kind == LK::kInSet || ins.type == VT::kNumeric ||
            LambScalar::SliceInput(ins.type)) {
          return true;
        }
      }
      return false;
    };
    auto literal_like = [](const LambScalar& p, const LambScalar::Inst& ins) {
      return ins.kind == LK::kBinary && LambScalar::IsLike(ins.op) &&
             p.code[ins.rhs].kind == LK::kFrameSlot;
    };
    auto const_shift_width = [&](uint32_t rhs_id) -> std::optional<uint64_t> {
      if (a.opt == nullptr) return std::nullopt;
      const auto& ri = program.code[rhs_id];
      if (ri.kind != LK::kImm || ri.type != VT::kInt64) return std::nullopt;
      const int64_t v = program.imm_words[ri.lhs];
      if (v < 0 || v >= 64) return std::nullopt;
      return static_cast<uint64_t>(v);
    };

    const SsaValueId bfalse = b.ConstBool(false);
    const SsaValueId btrue = b.ConstBool(true);
    const SsaValueId z64 = b.ConstI64(0);
    const SsaValueId z128 = b.ConstI(SsaType::I128(), 0);
    const SsaValueId nptr = NullPtr();

    const bool prog_calls = has_call_prog(program);
    const bool has_sc = program.HasShortCircuit();
    SsaValueId uncaught_error = bfalse;
    const auto meta =
        prog_calls ? program.Analyze() : std::vector<LambScalar::InstMeta>{};
    std::vector<uint8_t> is_root;
    if (!program.outputs.empty() && prog_calls) {
      is_root.assign(program.code.size(), 0);
      for (const uint32_t r : program.outputs) is_root[r] = 1;
    }
    auto note_uncaught = [&](size_t id, SsaValueId err) {
      if (!has_sc || (!is_root.empty() && is_root[id] != 0U)) {
        uncaught_error = Bor(uncaught_error, err);
      }
    };
    auto raw_literal = [&](uint32_t operand) {
      return LambScalar::IsLiteralLeaf(program.code[operand].kind) &&
             (meta.empty() || !meta[operand].NeedsSliceDesc());
    };
    SsaValueId runtime_failure = bfalse;
    const bool bail_early = in_shared_slice && a.hoist.empty();
    const bool bail_errors =
        bail_early && std::ranges::none_of(program.code, [](const auto& ins) {
          return LambScalar::HandlesError(ins.kind);
        });
    auto note_runtime_failure = [&](SsaValueId bad) {
      if (bail_early) {
        EmitBailIf(b, bad, bail_ret);
      } else {
        runtime_failure = Bor(runtime_failure, bad);
      }
    };
    auto note_call_status = [&](SsaValueId code,
                                SsaValueId child_failed) -> SsaValueId {
      if (bail_errors) {
        note_runtime_failure(b.ICmp(SsaCmpPred::kULt,
                                    b.Sub(code, b.ConstI64(1)), b.ConstI64(2)));
        return child_failed;
      }
      note_runtime_failure(b.ICmp(SsaCmpPred::kEq, code, b.ConstI64(2)));
      return Bor(child_failed, b.ICmp(SsaCmpPred::kEq, code, b.ConstI64(1)));
    };
    SsaValueId pure_replay = bfalse;
    const size_t count = a.hoist.empty() ? program.code.size() : a.hoist.size();

    // E12 concat fusion & deferred numeric leaf tracking.
    std::vector<uint32_t> use_counts;
    std::vector<uint8_t> fused_inner_concat;
    std::vector<uint8_t> defer_num_leaf;
    if (a.hoist.empty()) {
      const bool has_concat =
          std::ranges::any_of(program.code, [](const auto& ins) {
            return ins.kind == LK::kCallBuiltin && ins.builtin == SF::kConcat &&
                   ins.arity == 2U;
          });
      const bool can_defer_num_leaf =
          a.err_io == nullptr && !is_any_agg && defer_num_lits &&
          std::ranges::any_of(program.code, [](const auto& ins) {
            return ins.kind == LK::kInput && ins.type == VT::kNumeric;
          });
      if (has_concat || can_defer_num_leaf) {
        use_counts.assign(count, 0U);
        if (program.outputs.empty()) {
          use_counts[count - 1U] += 2U;
        } else {
          for (const uint32_t r : program.outputs) use_counts[r] += 2U;
        }
        for (uint32_t i = 0; i < count; ++i) {
          program.ForEachOperand(
              i, [&](uint32_t c, LambScalar::Mask) { ++use_counts[c]; });
        }
      }
      if (can_defer_num_leaf) {
        defer_num_leaf.assign(count, 0U);
        for (uint32_t i = 0; i < count; ++i) {
          const auto& ui = program.code[i];
          if (ui.kind != LK::kBinary || ui.type != VT::kNumeric ||
              (ui.op != BO::kAdd && ui.op != BO::kSubtract &&
               ui.op != BO::kMultiply)) {
            continue;
          }
          const auto& li = program.code[ui.lhs];
          if (li.kind == LK::kInput && li.type == VT::kNumeric &&
              use_counts[ui.lhs] == 1U && ui.lhs != ui.rhs &&
              ui.rhs > ui.lhs + 1U &&
              program.MaskOf(i) == program.MaskOf(ui.lhs)) {
            defer_num_leaf[ui.lhs] = 1U;
          }
        }
      }
      if (has_concat) {
        fused_inner_concat.assign(count, 0U);
        for (uint32_t i = 0; i < count; ++i) {
          const auto& oc = program.code[i];
          if (oc.kind != LK::kCallBuiltin || oc.builtin != SF::kConcat ||
              oc.arity != 2U || fused_inner_concat[i] != 0U) {
            continue;
          }
          const auto& ic = program.code[oc.lhs];
          if (ic.kind == LK::kCallBuiltin && ic.builtin == SF::kConcat &&
              ic.arity == 2U && use_counts[oc.lhs] == 1U &&
              fused_inner_concat[oc.lhs] == 0U &&
              fused_inner_concat[oc.rhs] == 0U &&
              fused_inner_concat[ic.lhs] == 0U &&
              fused_inner_concat[ic.rhs] == 0U &&
              program.MaskOf(i) == program.MaskOf(oc.lhs) &&
              ic.type == oc.type && program.code[oc.rhs].type == oc.type) {
            fused_inner_concat[oc.lhs] = 1U;
          }
        }
      }
    }

    SsaCivilCache civil_cache;
    std::vector<SsaExprVal> values;
    values.reserve(count);
    std::vector<SsaValueId> mask_vals(program.masks.empty() ? 0 : count,
                                      kInvalidSsaValue);
    auto mask_of = [&](size_t id) -> SsaValueId {
      const uint32_t m = program.MaskOf(id);
      return m == LambScalar::kRootMask ? btrue : mask_vals[m - 1U];
    };
    auto call_active = [&](SsaValueId missing_arg,
                           SsaValueId child_failed) -> SsaValueId {
      SsaValueId act =
          Band(mask_of(values.size()),
               Bnot(Bor(missing_arg, Bor(child_failed, uncaught_error))));
      act = Band(act, Bnot(runtime_failure));
      if (a.invalid_code != kInvalidSsaValue) {
        act = Band(act, Bnot(a.invalid_code));
      }
      return act;
    };
    auto mark_arena_dirty = [&](SsaValueId act) {
      if (a.arena_dirty != nullptr) *a.arena_dirty = Bor(*a.arena_dirty, act);
    };
    auto clamp_scale_6 = [&](SsaValueId sc) {
      return Sel(
          b.ICmp(SsaCmpPred::kULe, sc, b.ConstI64(Numeric128::kMaxScale)), sc,
          b.ConstI64(63));
    };
    auto unpack_dec_args = [&](const SsaDecReg& d)
        -> std::tuple<SsaValueId, SsaValueId, SsaValueId> {
      if (d.i128_val == kInvalidSsaValue) return {z64, z64, z64};
      const auto [lo, hi] = EmitUnpackI128(b, d.i128_val);
      return {hi, lo, clamp_scale_6(d.scale_i64)};
    };
    auto load_num128 =
        [&](SsaValueId ptr) -> std::pair<SsaValueId, SsaValueId> {
      const SsaValueId hi = b.Load(ptr, SsaType::I64());
      const SsaValueId lo =
          b.Load(b.Gep(ptr, b.ConstI64(8), 1), SsaType::I64());
      const SsaValueId sc = b.ZExt(
          b.Load(b.Gep(ptr, b.ConstI64(16), 1), SsaType::U8()), SsaType::I64());
      return {EmitPackI128(b, lo, hi), sc};
    };
    auto unpack_ptr_dec = [&](SsaValueId ptr_val, SsaValueId code_val,
                              std::string tag) -> SsaDecReg {
      const SsaValueId is_ok =
          Band(b.ICmp(SsaCmpPred::kEq, code_val, z64), b.IsNotNullPtr(ptr_val));
      const std::array<SsaType, 2> rts{SsaType::I128(), SsaType::I64()};
      auto ih = b.BeginIf(std::move(tag), is_ok, rts, SsaBranchHint::kLikely);
      const auto [rv128, rsc64] = load_num128(ptr_val);
      const std::array<SsaValueId, 2> ok_y{rv128, rsc64};
      b.BeginElse(ih, ok_y);
      const std::array<SsaValueId, 2> bad_y{z128, z64};
      const auto res = b.EndIf(ih, bad_y);
      return {.i128_val = res[0],
              .scale_i64 = res[1],
              .arena_ptr = Sel(is_ok, ptr_val, NullPtr(arena_alias))};
    };
    auto read_numeric_leaf =
        [&](SsaValueId base, SsaValueId index,
            SsaValueId missing) -> std::pair<SsaExprLane, SsaDecReg> {
      const SsaValueId active = call_active(missing, bfalse);
      const uint32_t nl_sp = GetCallSpec(
          "TinylambReadNumericLeaf",
          SsaExternalCallSpec{
              .name = "TinylambReadNumericLeaf",
              .ret_type = SsaType::Ptr(arena_alias),
              .arg_types = {SsaType::Ptr(), SsaType::Ptr(), SsaType::I64()},
              .preserve_most = true,
              .no_sync_no_free = false,
              .readonly_args = {1},
              .mem_mode = 4U,
              .nocapture_args = {0},
              .noalias_outputs = true,
          });
      if (a.err_io == nullptr) {
        const std::array<SsaType, 2> rts{SsaType::I128(), SsaType::I64()};
        auto ih = b.BeginIf("numeric_leaf", active, rts);
        const std::array<SsaValueId, 3> nl_args{arena_val, base, index};
        const SsaValueId num_ptr = b.CallCold(nl_sp, nl_args);
        EmitBailIf(b, b.IsNullPtr(num_ptr), bail_ret);
        const auto [v128, sc] = load_num128(num_ptr);
        const std::array<SsaValueId, 2> ok_y{v128, sc};
        b.BeginElse(ih, ok_y);
        const std::array<SsaValueId, 2> skip_y{z128, z64};
        const auto res = b.EndIf(ih, skip_y);
        return {{z64, missing, false},
                {.i128_val = res[0], .scale_i64 = res[1]}};
      }
      const std::array<SsaType, 3> rts{SsaType::Bool(), SsaType::I128(),
                                       SsaType::I64()};
      auto ih = b.BeginIf("numeric_leaf", active, rts);
      const std::array<SsaValueId, 3> nl_args{arena_val, base, index};
      const SsaValueId num_ptr = b.CallCold(nl_sp, nl_args);
      auto ok_if = b.BeginIf("numeric_leaf.ok", b.IsNotNullPtr(num_ptr), rts,
                             SsaBranchHint::kLikely);
      const auto [v128, sc] = load_num128(num_ptr);
      const std::array<SsaValueId, 3> ok_y{bfalse, v128, sc};
      b.BeginElse(ok_if, ok_y);
      const std::array<SsaValueId, 3> fail_y{btrue, z128, z64};
      const auto ld_res = b.EndIf(ok_if, fail_y);
      b.BeginElse(ih, ld_res);
      const std::array<SsaValueId, 3> skip_y{bfalse, z128, z64};
      const auto res = b.EndIf(ih, skip_y);
      runtime_failure = Bor(runtime_failure, res[0]);
      return {{z64, Bor(missing, res[0]), false},
              {.i128_val = res[1], .scale_i64 = res[2]}};
    };

    auto emit_dec_to_double = [&](const SsaDecReg& dreg,
                                  SsaValueId skip) -> SsaValueId {
      const SsaValueId lo = dreg.i64_val != kInvalidSsaValue
                                ? dreg.i64_val
                                : b.Trunc(dreg.i128_val, SsaType::I64());
      const SsaValueId hi = b.Trunc(
          b.LShr(dreg.i128_val, b.ConstI(SsaType::I128(), 64)), SsaType::I64());
      const SsaValueId fits64 =
          dreg.i64_val != kInvalidSsaValue
              ? btrue
              : b.ICmp(SsaCmpPred::kEq, hi, b.AShr(lo, b.ConstI64(63)));
      constexpr int64_t kHalf54 = int64_t{1} << 53U;
      constexpr int64_t kSpan54 = int64_t{1} << 54U;
      const SsaValueId in_53 =
          b.ICmp(SsaCmpPred::kULe, b.Add(lo, b.ConstI64(kHalf54)),
                 b.ConstI64(kSpan54));
      const bool static_sc = dreg.static_scale.has_value();
      const SsaValueId sc_ok =
          static_sc ? (*dreg.static_scale <= 22U ? btrue : bfalse)
                    : b.ICmp(SsaCmpPred::kULe, dreg.scale_i64, b.ConstI64(22));
      const SsaValueId fast = b.LOr(skip, b.LAnd(b.LAnd(fits64, in_53), sc_ok));
      auto call_slow = [&]() -> SsaValueId {
        const uint32_t sp = GetCallSpec(
            "TinylambNumericToDouble",
            SsaExternalCallSpec{
                .name = "TinylambNumericToDouble",
                .ret_type = SsaType::F64(),
                .arg_types = {SsaType::I64(), SsaType::I64(), SsaType::I64()},
                .preserve_most = true,
                .readonly = true,
                .no_sync_no_free = true,
                .mem_mode = 1U,
            });
        const std::array<SsaValueId, 3> args{hi, lo, dreg.scale_i64};
        return b.CallCold(sp, args);
      };
      if (IsConstFalse(b.Program(), fast)) return call_slow();
      return EmitIfElse1(
          b, fast, "dec2dbl", SsaType::F64(),
          [&]() -> SsaValueId {
            const SsaValueId df = b.SIToFP(Sel(skip, z64, lo), SsaType::F64());
            if (static_sc) {
              if (*dreg.static_scale == 0U || *dreg.static_scale > 22U) {
                return df;
              }
              double p10 = 1.0;
              for (uint8_t k = 0; k < *dreg.static_scale; ++k) p10 *= 10.0;
              return b.FDiv(df, b.ConstF64(p10));
            }
            return b.FDiv(df, LoadPow10F64(Sel(skip, z64, dreg.scale_i64)));
          },
          call_slow, SsaBranchHint::kLikely);
    };

    const SsaValueId num_bound =
        EmitConstI128(b, Pow10U128(Numeric128::kMaxPrecision));

    auto align_i128_pair = [&](SsaValueId lv, SsaValueId lsc, SsaValueId rv,
                               SsaValueId rsc) -> std::array<SsaValueId, 4> {
      const SsaValueId l_ge_r = b.ICmp(SsaCmpPred::kUGe, lsc, rsc);
      const SsaValueId common = Sel(l_ge_r, lsc, rsc);
      const SsaValueId diff = Sel(l_ge_r, b.Sub(lsc, rsc), b.Sub(rsc, lsc));
      const SsaValueId small_diff =
          b.ICmp(SsaCmpPred::kULe, diff, b.ConstI64(18));
      const std::array<SsaType, 3> rts{SsaType::Bool(), SsaType::I128(),
                                       SsaType::I128()};
      auto ih = b.BeginIf("num.align", small_diff, rts);
      const SsaValueId fac = b.ZExt(LoadPow10I64(diff), SsaType::I128());
      const SsaValueId target = Sel(l_ge_r, rv, lv);
      const SsaValueId t_ext =
          b.SExt(b.Trunc(target, SsaType::I64()), SsaType::I128());
      const SsaValueId prod = b.Mul(t_ext, fac, SsaCheckMode::kNsw);
      const SsaValueId ok = b.ICmp(SsaCmpPred::kEq, t_ext, target);
      const SsaValueId al = Sel(l_ge_r, lv, prod);
      const SsaValueId ar = Sel(l_ge_r, prod, rv);
      const std::array<SsaValueId, 3> ok_y{ok, al, ar};
      b.BeginElse(ih, ok_y);
      const std::array<SsaValueId, 3> bad_y{bfalse, lv, rv};
      const auto res = b.EndIf(ih, bad_y);
      return {res[0], res[1], res[2], common};
    };

    auto try_div_mod_magic =
        [&](bool is_mod, uint32_t lhs_id, uint32_t rhs_id,
            const SsaExprLane& lv, const SsaExprLane& rv, SsaValueId* err_out,
            SsaValueId* replay_out) -> std::optional<SsaExprLane> {
      const auto& li = program.code[lhs_id];
      const auto& ri = program.code[rhs_id];
      if (li.type != VT::kInt64 || ri.type != VT::kInt64) return std::nullopt;
      const SsaValueId en = Bor(lv.is_null, rv.is_null);
      const SsaValueId nn = Bnot(en);
      if (ri.kind == LK::kImm) {
        const ScalarInstFacts* lf =
            (a.opt != nullptr && lhs_id < a.opt->facts.size())
                ? &a.opt->facts[lhs_id]
                : nullptr;
        const bool lhs_nn = lf != nullptr && lf->range_strength != FS::kNone &&
                            !lf->int_range.is_empty && lf->int_range.lo >= 0;
        const bool lhs_i32 = lf != nullptr && lf->narrow_signed_bits > 0 &&
                             lf->narrow_signed_bits <= 32 &&
                             lf->range_strength == FS::kProven;
        return EmitDivModByImm(is_mod, program.imm_words[ri.lhs], lv, en,
                               lhs_nn, lhs_i32, err_out);
      }
      if (ri.kind == LK::kFrameSlot) {
        const auto it =
            a.derived.find(LambScalar::DerivedUseKey(DK::kDivMagicI64, ri.lhs));
        if (it == a.derived.end()) return std::nullopt;
        const SsaDerivedBinding dm =
            it->second.w0 != kInvalidSsaValue
                ? it->second
                : UnpackDivMagic(it->second.w1, it->second.lazy_off);
        SsaValueId q = b.SignedMulHi64(lv.bits, dm.w0);
        q = Sel(dm.is_add, b.Add(q, lv.bits), q);
        q = Sel(dm.is_sub, b.Sub(q, lv.bits), q);
        q = b.AShr(q, dm.shift);
        q = b.Add(q, b.LShr(q, b.ConstI64(63)));
        q = Sel(dm.is_pos1, lv.bits, q);
        q = Sel(dm.is_neg1, b.Neg(lv.bits), q);
        const SsaValueId neg1_ovf = Band(
            dm.is_neg1, b.ICmp(SsaCmpPred::kEq, lv.bits, b.ConstI64(kI64Min)));
        *err_out = Band(nn, Bor(dm.is_zero, neg1_ovf));
        if (replay_out != nullptr) *replay_out = Band(nn, dm.is_err_replay);
        return SsaExprLane{is_mod ? b.Sub(lv.bits, b.Mul(q, rv.bits)) : q, en,
                           false};
      }
      return std::nullopt;
    };

    for (size_t id = 0; id < count; ++id) {
      if (!a.needed.empty() && a.needed[id] == 0U) {
        values.push_back({{z64, bfalse, false}, bfalse});
        continue;
      }
      if (!a.hoist.empty() && a.hoist[id] == 0U) {
        values.push_back({});
        continue;
      }
      if (id < a.cached.size() && a.cached[id].failed != kInvalidSsaValue) {
        values.push_back(a.cached[id]);
        note_uncaught(id, a.cached[id].failed);
        continue;
      }
      const auto& inst = program.code[id];
      if (!fused_inner_concat.empty() && fused_inner_concat[id] != 0U) {
        values.push_back({});
        continue;
      }
      if (!a.sources.empty() && a.sources[values.size()] != 0U) {
        values.push_back(a.passing[a.sources[values.size()] - 1U]);
        continue;
      }

      SsaExprLane value{z64, bfalse, false};
      SsaValueId failed = bfalse;
      SsaDecReg dec{};
      std::optional<Proven<IntRange>> range;
      bool date_in_range = false;

      auto apply_nullif = [&] {
        const SsaValueId eq =
            Band(Bnot(value.is_null), b.ICmp(SsaCmpPred::kNe, value.bits, z64));
        value = values[inst.lhs].value;
        value.is_null = Bor(value.is_null, eq);
        dec = values[inst.lhs].dec;
      };
      auto push_res = [&](SsaExprLane v, SsaValueId f, SsaDecReg d = {}) {
        note_uncaught(id, f);
        values.push_back({v, f, d});
      };
      auto abs_i128 = [&](SsaValueId v) {
        return Sel(b.ICmp(SsaCmpPred::kSLt, v, z128), b.Neg(v), v);
      };

      const bool two_args = inst.kind == LK::kBinary ||
                            inst.kind == LK::kNullIf ||
                            (inst.kind == LK::kCallBuiltin && inst.arity == 2U);
      if ((two_args || inst.kind == LK::kUnary ||
           LambScalar::IsCast(inst.kind) || inst.kind == LK::kCallBuiltin) &&
          program.code[inst.lhs].type != VT::kVarChar &&
          (inst.type == VT::kNumeric ||
           program.code[inst.lhs].type == VT::kNumeric ||
           (two_args && program.code[inst.rhs].type == VT::kNumeric))) {
        const auto& left = values[inst.lhs];
        const auto& right = two_args ? values[inst.rhs] : left;
        const SsaValueId child_failed = Bor(left.failed, right.failed);
        const ValueType l_ty = program.code[inst.lhs].type;
        const ValueType r_ty =
            two_args ? program.code[inst.rhs].type : VT::kNull;
        auto finish_cast_valid = [&](SsaValueId valid, SsaDecReg d) {
          const SsaValueId inv = Band(Bnot(left.value.is_null), Bnot(valid));
          const bool safe = inst.kind == LK::kSafeCast;
          push_res(
              {z64, safe ? Bor(left.value.is_null, inv) : left.value.is_null,
               false},
              safe ? left.failed : Bor(left.failed, inv), d);
        };
        auto call_num_reg =
            [&](bool arith, SsaValueId meta_w, SsaValueId lh, SsaValueId ll,
                SsaValueId rh,
                SsaValueId rl) -> std::pair<SsaValueId, SsaValueId> {
          const uint32_t sp = GetCallSpec(
              arith ? "TinylambNumericOpRegsArith" : "TinylambNumericOpRegs",
              SsaExternalCallSpec{
                  .name = arith ? "TinylambNumericOpRegsArith"
                                : "TinylambNumericOpRegs",
                  .ret_type =
                      arith ? SsaType::Ptr(arena_alias) : SsaType::I64(),
                  .arg_types = {SsaType::I64(), SsaType::I64(), SsaType::I64(),
                                SsaType::I64(), SsaType::I64(), SsaType::Ptr()},
                  .preserve_most = true,
                  .no_sync_no_free = false,
                  .ret_type2 = SsaType::I64(),
                  .mem_mode = arith ? uint8_t{5} : uint8_t{4},
                  .nocapture_args = {5},
                  .noalias_outputs = true,
              });
          const std::array<SsaValueId, 6> args{meta_w, lh, ll,
                                               rh,     rl, arena_val};
          return b.CallCold2(sp, args);
        };

        if (inst.kind == LK::kUnary &&
            (inst.unary == UO::kIsNull || inst.unary == UO::kIsNotNull)) {
          push_res({ZExtTo(inst.unary == UO::kIsNull ? left.value.is_null
                                                     : Bnot(left.value.is_null),
                           SsaType::I64()),
                    bfalse, false},
                   left.failed);
          continue;
        }
        if (inst.kind == LK::kUnary && inst.unary == UO::kMinus &&
            l_ty == VT::kNumeric && left.dec.i128_val != kInvalidSsaValue) {
          push_res({z64, left.value.is_null, false}, left.failed,
                   {.i128_val = b.Neg(left.dec.i128_val),
                    .scale_i64 = left.dec.scale_i64,
                    .static_scale = left.dec.static_scale});
          continue;
        }
        if (inst.kind == LK::kCallBuiltin && inst.builtin == SF::kAbs &&
            inst.arity == 1U && l_ty == VT::kNumeric &&
            left.dec.i128_val != kInvalidSsaValue) {
          push_res({z64, left.value.is_null, false}, left.failed,
                   {.i128_val = abs_i128(left.dec.i128_val),
                    .scale_i64 = left.dec.scale_i64,
                    .static_scale = left.dec.static_scale});
          continue;
        }
        if (inst.kind == LK::kPromoteNumeric && l_ty == VT::kInt64) {
          push_res({z64, left.value.is_null, false}, left.failed,
                   {.i128_val = b.SExt(left.value.bits, SsaType::I128()),
                    .scale_i64 = z64,
                    .static_scale = uint8_t{0},
                    .i64_val = left.value.bits});
          continue;
        }
        if ((inst.kind == LK::kCast || inst.kind == LK::kSafeCast) &&
            inst.predicate_result && l_ty == VT::kNumeric &&
            left.dec.i128_val != kInvalidSsaValue) {
          push_res({b.ZExt(b.ICmp(SsaCmpPred::kNe, left.dec.i128_val, z128),
                           SsaType::I64()),
                    left.value.is_null, false},
                   left.failed);
          continue;
        }
        if ((inst.kind == LK::kCast || inst.kind == LK::kSafeCast) &&
            inst.type == VT::kNumeric && l_ty == VT::kInt64) {
          const NumericCastSpec spec = NumericCastSpec::Decode(inst.rhs);
          const uint8_t s = spec.scale;
          const uint8_t int_digits = static_cast<uint8_t>(spec.precision - s);
          const SsaValueId x64 = left.value.bits;
          const SsaValueId x128 = b.SExt(x64, SsaType::I128());
          const SsaValueId valid =
              int_digits == 0U
                  ? b.ICmp(SsaCmpPred::kEq, x64, z64)
                  : (int_digits < 20U
                         ? b.ICmp(SsaCmpPred::kULt, abs_i128(x128),
                                  EmitConstI128(b, Pow10U128(int_digits)))
                         : btrue);
          const SsaValueId safe_x = Sel(valid, x128, z128);
          const SsaValueId unscaled =
              s == 0U ? safe_x : b.Mul(safe_x, EmitConstI128(b, Pow10U128(s)));
          finish_cast_valid(valid, {.i128_val = unscaled,
                                    .scale_i64 = b.ConstI64(s),
                                    .static_scale = s,
                                    .i64_val = s == 0U ? Sel(valid, x64, z64)
                                                       : kInvalidSsaValue});
          continue;
        }
        if ((inst.kind == LK::kCast || inst.kind == LK::kSafeCast) &&
            !inst.predicate_result && inst.type == VT::kDouble &&
            l_ty == VT::kNumeric && left.dec.i128_val != kInvalidSsaValue) {
          const SsaValueId d = emit_dec_to_double(
              left.dec, Bor(left.value.is_null, left.failed));
          push_res({b.BitCast(d, SsaType::I64()), left.value.is_null, true},
                   left.failed);
          continue;
        }
        if (inst.kind == LK::kBinary && inst.type == VT::kDouble &&
            (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
             inst.op == BO::kMultiply || inst.op == BO::kDivide) &&
            ((l_ty == VT::kNumeric && r_ty == VT::kDouble &&
              left.dec.i128_val != kInvalidSsaValue) ||
             (l_ty == VT::kDouble && r_ty == VT::kNumeric &&
              right.dec.i128_val != kInvalidSsaValue))) {
          const SsaValueId en = Bor(left.value.is_null, right.value.is_null);
          const SsaValueId skip_op = Bor(en, child_failed);
          SsaExprLane dl = left.value;
          SsaExprLane dr = right.value;
          if (l_ty == VT::kNumeric) {
            dl = {b.BitCast(emit_dec_to_double(left.dec, skip_op),
                            SsaType::I64()),
                  left.value.is_null, true};
          } else {
            dr = {b.BitCast(emit_dec_to_double(right.dec, skip_op),
                            SsaType::I64()),
                  right.value.is_null, true};
          }
          SsaValueId op_err = bfalse;
          value = EmitBinaryDouble(inst.op, dl, dr, false, &op_err);
          value.bits = LaneToBits(value.bits);
          push_res(value, Bor(child_failed, op_err));
          continue;
        }
        if ((inst.kind == LK::kBinary || inst.kind == LK::kNullIf) &&
            LambScalar::IsComparisonPredicate(inst.op) &&
            ((l_ty == VT::kNumeric && r_ty == VT::kDouble &&
              left.dec.i128_val != kInvalidSsaValue) ||
             (l_ty == VT::kDouble && r_ty == VT::kNumeric &&
              right.dec.i128_val != kInvalidSsaValue))) {
          const bool l_dbl = (l_ty == VT::kDouble);
          const SsaDecReg& ndec = l_dbl ? right.dec : left.dec;
          const SsaValueId dv = LaneToF64(l_dbl ? left.value : right.value);
          const SsaValueId en = Bor(left.value.is_null, right.value.is_null);
          const SsaValueId skip_cmp = Bor(en, child_failed);
          const SsaValueId nv = emit_dec_to_double(ndec, skip_cmp);
          const SsaValueId d_nan = b.IsNaN(dv);
          const SsaValueId lt = b.FCmp(SsaCmpPred::kOLt, nv, dv);
          const SsaValueId gt = b.FCmp(SsaCmpPred::kOGt, nv, dv);
          const SsaValueId need_tie =
              b.LAnd(Bnot(skip_cmp), b.LAnd(Bnot(d_nan), Bnot(Bor(lt, gt))));
          const SsaValueId fast_cmp = Sel(lt, b.ConstI64(-1), b.ConstI64(1));
          const SsaValueId num_vs_d = EmitIfElse1(
              b, need_tie, "num.cmp.tie", SsaType::I64(),
              [&]() -> SsaValueId {
                const SsaValueId hi = b.Trunc(
                    b.LShr(ndec.i128_val, b.ConstI(SsaType::I128(), 64)),
                    SsaType::I64());
                const SsaValueId lo =
                    ndec.i64_val != kInvalidSsaValue
                        ? ndec.i64_val
                        : b.Trunc(ndec.i128_val, SsaType::I64());
                const uint32_t sp = GetCallSpec(
                    "TinylambNumericCmpDouble",
                    SsaExternalCallSpec{
                        .name = "TinylambNumericCmpDouble",
                        .ret_type = SsaType::I64(),
                        .arg_types = {SsaType::I64(), SsaType::I64(),
                                      SsaType::I64(), SsaType::F64()},
                        .preserve_most = true,
                        .readonly = true,
                        .no_sync_no_free = true,
                        .mem_mode = 1U,
                    });
                const std::array<SsaValueId, 4> args{hi, lo, ndec.scale_i64,
                                                     dv};
                return b.CallCold(sp, args);
              },
              [&] { return fast_cmp; }, SsaBranchHint::kUnlikely);
          const SsaValueId cmp = l_dbl ? b.Neg(num_vs_d) : num_vs_d;
          if (LambScalar::IsDistinct(inst.op)) {
            value = EmitDistinct(
                inst.op, left.value, right.value,
                Band(Bnot(d_nan), b.ICmp(SsaCmpPred::kEq, cmp, z64)));
          } else {
            const SsaValueId ord = b.ICmp(*ToSsaCmpPred(inst.op), cmp, z64);
            const SsaValueId res_b =
                Sel(d_nan, inst.op == BO::kNotEquals ? btrue : bfalse, ord);
            value = {ZExtTo(res_b, SsaType::I64()), en, false};
          }
          failed = child_failed;
          if (inst.kind == LK::kNullIf) apply_nullif();
          push_res(value, failed, dec);
          continue;
        }
        if ((inst.kind == LK::kCast || inst.kind == LK::kSafeCast) &&
            inst.type == VT::kNumeric && l_ty == VT::kNumeric &&
            left.dec.i128_val != kInvalidSsaValue &&
            left.dec.static_scale.has_value()) {
          const NumericCastSpec spec = NumericCastSpec::Decode(inst.rhs);
          if (*left.dec.static_scale == spec.scale) {
            const SsaValueId lv = left.dec.i128_val;
            const SsaValueId valid =
                spec.precision < Numeric128::kMaxPrecision
                    ? b.ICmp(SsaCmpPred::kULt, abs_i128(lv),
                             EmitConstI128(b, Pow10U128(spec.precision)))
                    : btrue;
            finish_cast_valid(valid, left.dec);
            continue;
          }
        }

        auto as_dec_reg =
            [&](size_t op_id,
                const SsaExprVal& ch) -> std::optional<SsaDecReg> {
          const auto& op_inst = program.code[op_id];
          if (op_inst.type == VT::kNumeric) {
            if (ch.dec.i128_val != kInvalidSsaValue) return ch.dec;
            if (ch.dec.leaf_base != kInvalidSsaValue) {
              return read_numeric_leaf(ch.dec.leaf_base, ch.dec.leaf_row,
                                       ch.value.is_null)
                  .second;
            }
            return std::nullopt;
          }
          if (op_inst.type == VT::kInt64 && !LambScalar::Predicate(op_inst)) {
            return SsaDecReg{.i128_val = b.SExt(ch.value.bits, SsaType::I128()),
                             .scale_i64 = z64,
                             .static_scale = uint8_t{0},
                             .i64_val = ch.value.bits};
          }
          return std::nullopt;
        };
        const bool is_num_bin =
            (inst.kind == LK::kBinary || inst.kind == LK::kNullIf);
        const bool is_num_cmp =
            is_num_bin && LambScalar::IsComparisonPredicate(inst.op);
        const bool is_num_arith =
            inst.kind == LK::kBinary && inst.type == VT::kNumeric &&
            (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
             inst.op == BO::kMultiply);
        const std::optional<SsaDecReg> ldec = (is_num_cmp || is_num_arith)
                                                  ? as_dec_reg(inst.lhs, left)
                                                  : std::nullopt;
        const std::optional<SsaDecReg> rdec = (is_num_cmp || is_num_arith)
                                                  ? as_dec_reg(inst.rhs, right)
                                                  : std::nullopt;
        if (ldec.has_value() && rdec.has_value()) {
          const SsaValueId missing_lr =
              Bor(left.value.is_null, right.value.is_null);
          if (ldec->static_scale.has_value() &&
              rdec->static_scale.has_value()) {
            const uint8_t lsc = *ldec->static_scale;
            const uint8_t rsc = *rdec->static_scale;
            const uint8_t common_sc = std::max(lsc, rsc);
            const uint8_t diff = lsc >= rsc ? static_cast<uint8_t>(lsc - rsc)
                                            : static_cast<uint8_t>(rsc - lsc);
            const bool small_fits_i64 =
                diff == 0U || (lsc < rsc ? ldec->i64_val != kInvalidSsaValue
                                         : rdec->i64_val != kInvalidSsaValue);
            auto align_static = [&]() -> std::pair<SsaValueId, SsaValueId> {
              return {
                  lsc < rsc
                      ? b.Mul(ldec->i128_val, EmitConstI128(b, Pow10U128(diff)))
                      : ldec->i128_val,
                  rsc < lsc
                      ? b.Mul(rdec->i128_val, EmitConstI128(b, Pow10U128(diff)))
                      : rdec->i128_val};
            };
            if (is_num_cmp && (diff == 0U || (diff <= 18U && small_fits_i64))) {
              const BO cmp_op =
                  LambScalar::IsDistinct(inst.op) ? BO::kEquals : inst.op;
              SsaValueId c_i1 = kInvalidSsaValue;
              if (diff == 0U && ldec->i64_val != kInvalidSsaValue &&
                  rdec->i64_val != kInvalidSsaValue) {
                c_i1 =
                    b.ICmp(*ToSsaCmpPred(cmp_op), ldec->i64_val, rdec->i64_val);
              } else {
                const auto [al, ar] = align_static();
                c_i1 = b.ICmp(*ToSsaCmpPred(cmp_op), al, ar);
              }
              failed = child_failed;
              value = LambScalar::IsDistinct(inst.op)
                          ? EmitDistinct(inst.op, left.value, right.value, c_i1)
                          : SsaExprLane{ZExtTo(c_i1, SsaType::I64()),
                                        missing_lr, false};
              if (inst.kind == LK::kNullIf) apply_nullif();
              push_res(value, failed, dec);
              continue;
            }
            if (is_num_arith &&
                (inst.op == BO::kAdd || inst.op == BO::kSubtract) &&
                ldec->i64_val != kInvalidSsaValue &&
                rdec->i64_val != kInvalidSsaValue &&
                lsc <= Numeric128::kMaxNumericScale &&
                rsc <= Numeric128::kMaxNumericScale) {
              const auto [al, ar] = align_static();
              const SsaValueId sum =
                  inst.op == BO::kAdd ? b.Add(al, ar) : b.Sub(al, ar);
              push_res({z64, missing_lr, false}, child_failed,
                       {.i128_val = sum,
                        .scale_i64 = b.ConstI64(common_sc),
                        .static_scale = common_sc});
              continue;
            }
            if (is_num_arith && inst.op == BO::kMultiply &&
                ldec->i64_val != kInvalidSsaValue &&
                rdec->i64_val != kInvalidSsaValue &&
                static_cast<unsigned>(lsc) + rsc <= Numeric128::kMaxScale) {
              const auto sum_sc = static_cast<uint8_t>(lsc + rsc);
              push_res({z64, missing_lr, false}, child_failed,
                       {.i128_val = b.Mul(ldec->i128_val, rdec->i128_val),
                        .scale_i64 = b.ConstI64(sum_sc),
                        .static_scale = sum_sc});
              continue;
            }
          }

          bool deopt_num_fb =
              is_num_arith && (is_single_hot || is_single_warm) &&
              !is_any_agg && !has_filter && !is_packed && !is_escape_region &&
              deopt_ret != kInvalidSsaValue;
          if (deopt_num_fb) {
            size_t num_arith_ops = 0;
            for (size_t i = 0; i < program.code.size(); ++i) {
              if (!a.needed.empty() && a.needed[i] == 0U) continue;
              const auto& ci = program.code[i];
              if (ci.kind == LK::kBinary && ci.type == VT::kNumeric &&
                  (ci.op == BO::kAdd || ci.op == BO::kSubtract ||
                   ci.op == BO::kMultiply)) {
                ++num_arith_ops;
              }
            }
            deopt_num_fb = num_arith_ops >= 2U;
          }

          const SsaValueId active = call_active(missing_lr, child_failed);
          const std::array<SsaType, 5> rts{SsaType::I64(), SsaType::I64(),
                                           SsaType::Bool(), SsaType::I128(),
                                           SsaType::I64()};
          auto act_if = b.BeginIf("num.fast", active, rts);
          const SsaValueId lv = ldec->i128_val;
          const SsaValueId lsc = ldec->scale_i64;
          const SsaValueId rv = rdec->i128_val;
          const SsaValueId rsc = rdec->scale_i64;
          SsaValueId fast_ok = bfalse;
          SsaValueId fast_bits = z64;
          SsaValueId fast_v128 = z128;
          SsaValueId fast_sc = z64;
          auto align_regs = [&]() -> std::array<SsaValueId, 4> {
            if (ldec->static_scale.has_value() &&
                rdec->static_scale.has_value()) {
              const uint8_t ls = *ldec->static_scale;
              const uint8_t rs = *rdec->static_scale;
              const uint8_t cs = std::max(ls, rs);
              const uint8_t d = ls >= rs ? static_cast<uint8_t>(ls - rs)
                                         : static_cast<uint8_t>(rs - ls);
              if (d == 0U) return {btrue, lv, rv, b.ConstI64(cs)};
              if (d <= 18U) {
                const bool l_small = ls < rs;
                const SsaValueId target = l_small ? lv : rv;
                const SsaValueId t_ext =
                    b.SExt(b.Trunc(target, SsaType::I64()), SsaType::I128());
                const SsaValueId prod = b.Mul(
                    t_ext, EmitConstI128(b, Pow10U128(d)), SsaCheckMode::kNsw);
                return {b.ICmp(SsaCmpPred::kEq, t_ext, target),
                        l_small ? prod : lv, l_small ? rv : prod,
                        b.ConstI64(cs)};
              }
              return {bfalse, lv, rv, b.ConstI64(cs)};
            }
            return align_i128_pair(lv, lsc, rv, rsc);
          };
          if (is_num_cmp) {
            const auto [al_ok, al, ar, _] = align_regs();
            const BO cmp_op =
                LambScalar::IsDistinct(inst.op) ? BO::kEquals : inst.op;
            fast_ok = al_ok;
            fast_bits =
                ZExtTo(b.ICmp(*ToSsaCmpPred(cmp_op), al, ar), SsaType::I64());
          } else if (inst.op == BO::kAdd || inst.op == BO::kSubtract) {
            const auto [al_ok, al, ar, common] = align_regs();
            const SsaValueId sum =
                inst.op == BO::kAdd ? b.Add(al, ar, SsaCheckMode::kCheckedOvf)
                                    : b.Sub(al, ar, SsaCheckMode::kCheckedOvf);
            const SsaValueId ovf = b.RegionResult(sum, 1, SsaType::Bool());
            const SsaValueId mag = abs_i128(sum);
            fast_ok =
                Band(al_ok,
                     Band(Bnot(ovf), b.ICmp(SsaCmpPred::kULt, mag, num_bound)));
            fast_v128 = sum;
            fast_sc = common;
          } else {
            const SsaValueId sum_sc = b.Add(lsc, rsc);
            const SsaValueId sc_ok = b.ICmp(SsaCmpPred::kULe, sum_sc,
                                            b.ConstI64(Numeric128::kMaxScale));
            const SsaValueId l_ext =
                b.SExt(b.Trunc(lv, SsaType::I64()), SsaType::I128());
            const SsaValueId r_ext =
                b.SExt(b.Trunc(rv, SsaType::I64()), SsaType::I128());
            const SsaValueId fits64 = Band(b.ICmp(SsaCmpPred::kEq, l_ext, lv),
                                           b.ICmp(SsaCmpPred::kEq, r_ext, rv));
            fast_ok = Band(sc_ok, fits64);
            fast_v128 = b.Mul(l_ext, r_ext, SsaCheckMode::kNsw);
            fast_sc = sum_sc;
          }

          std::vector<SsaValueId> act_res;
          if (deopt_num_fb) {
            EmitBailIf(b, Bnot(fast_ok), deopt_ret);
            act_res = {fast_bits, z64, bfalse, fast_v128, fast_sc};
          } else {
            auto ok_if =
                b.BeginIf("num.ok", fast_ok, rts, SsaBranchHint::kLikely);
            const std::array<SsaValueId, 5> fy{fast_bits, z64, bfalse,
                                               fast_v128, fast_sc};
            b.BeginElse(ok_if, fy);
            const auto [l_hi, l_lo, l_sc6] = unpack_dec_args(*ldec);
            const auto [r_hi, r_lo, r_sc6] = unpack_dec_args(*rdec);
            const BO fb_op = (is_num_cmp && LambScalar::IsDistinct(inst.op))
                                 ? BO::kEquals
                                 : inst.op;
            const auto kind =
                inst.kind == LK::kNullIf ? LK::kBinary : inst.kind;
            const uint32_t tags = static_cast<uint32_t>(kind) |
                                  (static_cast<uint32_t>(fb_op) << 8U);
            const uint32_t signature =
                FixedSignature(
                    VT::kNumeric, VT::kNumeric,
                    inst.kind == LK::kNullIf ? VT::kInt64 : inst.type) |
                (inst.predicate_result ? kPredicateCast : 0U);
            const uint64_t base_meta =
                uint64_t{tags & 0xFFFFU} | (uint64_t{signature} << 32U);
            const SsaValueId reg_meta =
                b.Or(b.ConstI64(std::bit_cast<int64_t>(base_meta)),
                     b.Or(b.Shl(l_sc6, b.ConstI64(16)),
                          b.Shl(r_sc6, b.ConstI64(26))));
            const auto [r0, fb_code] =
                call_num_reg(is_num_arith, reg_meta, l_hi, l_lo, r_hi, r_lo);
            SsaValueId fb_bits = z64;
            SsaValueId fb_v128 = z128;
            SsaValueId fb_sc = z64;
            if (is_num_arith) {
              const SsaDecReg fd = unpack_ptr_dec(r0, fb_code, "num.fb");
              fb_v128 = fd.i128_val;
              fb_sc = fd.scale_i64;
            } else {
              fb_bits = r0;
            }
            const std::array<SsaValueId, 5> sby{fb_bits, fb_code,
                                                is_num_arith ? btrue : bfalse,
                                                fb_v128, fb_sc};
            act_res = b.EndIf(ok_if, sby);
          }
          b.BeginElse(act_if, act_res);
          const std::array<SsaValueId, 5> skip_y{z64, b.ConstI64(3), bfalse,
                                                 z128, z64};
          const auto merged = b.EndIf(act_if, skip_y);

          if (is_num_arith) {
            dec = {.i128_val = merged[3], .scale_i64 = merged[4]};
            mark_arena_dirty(merged[2]);
          }
          note_runtime_failure(
              b.ICmp(SsaCmpPred::kEq, merged[1], b.ConstI64(2)));
          failed = Bor(child_failed,
                       b.ICmp(SsaCmpPred::kEq, merged[1], b.ConstI64(1)));
          value = {merged[0], b.ICmp(SsaCmpPred::kEq, merged[1], b.ConstI64(3)),
                   false};
          if (is_num_cmp && LambScalar::IsDistinct(inst.op)) {
            value =
                EmitDistinct(inst.op, left.value, right.value,
                             b.ICmp(SsaCmpPred::kEq, merged[0], b.ConstI64(1)));
          }
          if (inst.kind == LK::kNullIf) apply_nullif();
          push_res(value, failed, dec);
          continue;
        }

        // Fallback to TinylambNumericOpRegs{Arith}.
        const uint32_t opcode = LambScalar::IsCast(inst.kind) ? inst.rhs
                                : inst.kind == LK::kCallBuiltin
                                    ? static_cast<uint32_t>(inst.builtin)
                                : inst.kind == LK::kUnary
                                    ? static_cast<uint32_t>(inst.unary)
                                    : static_cast<uint32_t>(inst.op);
        const auto kind = inst.kind == LK::kNullIf ? LK::kBinary : inst.kind;
        const uint32_t tags = static_cast<uint32_t>(kind) | (opcode << 8U);
        const uint32_t signature =
            FixedSignature(l_ty, two_args ? r_ty : VT::kNull,
                           inst.kind == LK::kNullIf ? VT::kInt64 : inst.type) |
            (inst.predicate_result ? kPredicateCast : 0U);
        const bool allocates_numeric =
            inst.kind != LK::kNullIf && inst.type == VT::kNumeric;
        const SsaValueId active = call_active(bfalse, child_failed);
        if (allocates_numeric) mark_arena_dirty(active);
        SsaValueId l_hi = z64;
        SsaValueId l_lo = left.value.bits;
        SsaValueId l_sc6 = z64;
        if (l_ty == VT::kNumeric) {
          std::tie(l_hi, l_lo, l_sc6) = unpack_dec_args(left.dec);
        }
        SsaValueId r_hi = z64;
        SsaValueId r_lo = two_args ? right.value.bits : z64;
        SsaValueId r_sc6 = z64;
        if (two_args && r_ty == VT::kNumeric) {
          std::tie(r_hi, r_lo, r_sc6) = unpack_dec_args(right.dec);
        }
        const uint64_t base_meta =
            uint64_t{tags & 0xFFFFU} | (uint64_t{signature} << 32U);
        const SsaValueId reg_meta = b.Or(
            b.ConstI64(std::bit_cast<int64_t>(base_meta)),
            b.Or(b.Shl(l_sc6, b.ConstI64(16)),
                 b.Or(b.Shl(r_sc6, b.ConstI64(26)),
                      b.Or(b.Shl(b.ZExt(left.value.is_null, SsaType::I64()),
                                 b.ConstI64(24)),
                           b.Shl(b.ZExt(right.value.is_null, SsaType::I64()),
                                 b.ConstI64(25))))));
        const SsaType r0_ty =
            allocates_numeric ? SsaType::Ptr(arena_alias) : SsaType::I64();
        const std::array<SsaType, 2> rts{r0_ty, SsaType::I64()};
        auto ih = b.BeginIf("numeric_op", active, rts);
        const auto [r0, r1] =
            call_num_reg(allocates_numeric, reg_meta, l_hi, l_lo, r_hi, r_lo);
        const std::array<SsaValueId, 2> ty_y{r0, r1};
        b.BeginElse(ih, ty_y);
        const std::array<SsaValueId, 2> fy_y{
            allocates_numeric ? NullPtr(arena_alias) : z64, b.ConstI64(3)};
        const auto res = b.EndIf(ih, fy_y);
        if (allocates_numeric) {
          dec = unpack_ptr_dec(res[0], res[1], "numop");
          value = {z64, b.ICmp(SsaCmpPred::kEq, res[1], b.ConstI64(3)), false};
        } else {
          value = {res[0], b.ICmp(SsaCmpPred::kEq, res[1], b.ConstI64(3)),
                   inst.type == VT::kDouble};
        }
        note_runtime_failure(b.ICmp(SsaCmpPred::kEq, res[1], b.ConstI64(2)));
        failed =
            Bor(child_failed, b.ICmp(SsaCmpPred::kEq, res[1], b.ConstI64(1)));
        if (inst.kind == LK::kNullIf) apply_nullif();
        push_res(value, failed, dec);
        continue;
      }

      auto apply_div_mod_magic =
          [&](bool is_mod, uint32_t lid, uint32_t rid, const SsaExprLane& lv,
              const SsaExprLane& rv, SsaValueId child_f) -> bool {
        SsaValueId replay = bfalse;
        if (auto mr =
                try_div_mod_magic(is_mod, lid, rid, lv, rv, &failed, &replay)) {
          pure_replay =
              Bor(pure_replay, Band(mask_of(id), Band(Bnot(child_f), replay)));
          value = *mr;
          failed = Bor(child_f, failed);
          return true;
        }
        return false;
      };

      switch (inst.kind) {
        case LK::kInput: {
          if (a.decoded != nullptr) {
            value = a.decoded[a.input_columns[inst.lhs]];
            break;
          }
          const auto& in_col = a.cols[inst.lhs];
          SsaValueId data = in_col.data;
          SsaValueId bitmap = in_col.bitmap;
          if (data == kInvalidSsaValue &&
              in_col.inputs_base != kInvalidSsaValue) {
            const SsaValueId in_arr =
                in_col.out_slot != SIZE_MAX
                    ? b.LoadAt(in_col.inputs_base,
                               b.ConstI64(
                                   static_cast<int64_t>(4U * in_col.out_slot)),
                               SsaType::Ptr(in_alias))
                    : in_col.inputs_base;
            const uint64_t base_slot = uint64_t{in_col.col_idx} * 2U;
            data = b.LoadAt(in_arr, b.ConstI64(static_cast<int64_t>(base_slot)),
                            SsaType::Ptr(in_alias));
            if (!a.assume_nonnull) {
              bitmap = b.LoadAt(
                  in_arr, b.ConstI64(static_cast<int64_t>(base_slot + 1U)),
                  SsaType::Ptr(in_alias));
            }
          }
          SsaValueId hoisted_bm_word = kInvalidSsaValue;
          if (!a.assume_nonnull && !a.blk_bm_words.empty()) {
            for (const auto& [bm, word] : a.blk_bm_words) {
              if (bm == bitmap) {
                hoisted_bm_word = word;
                break;
              }
            }
          }
          const SsaValueId in_row =
              (!a.col_rows.empty() && inst.lhs < a.col_rows.size() &&
               a.col_rows[inst.lhs] != kInvalidSsaValue)
                  ? a.col_rows[inst.lhs]
                  : a.physical;
          const SsaValueId slice_ptr =
              LambScalar::SliceInput(inst.type)
                  ? b.Gep(data, in_row, sizeof(StringSlice))
                  : kInvalidSsaValue;
          const SsaValueId missing =
              a.assume_nonnull
                  ? bfalse
                  : (hoisted_bm_word != kInvalidSsaValue
                         ? b.Trunc(b.LShr(hoisted_bm_word,
                                          b.And(in_row, b.ConstI64(63))),
                                   SsaType::Bool())
                         : (bitmap == kInvalidSsaValue
                                ? bfalse
                                : b.LoadBit(bitmap, in_row, 1,
                                            /*maybe_absent=*/true,
                                            /*rotate=*/in_shared_slice)));
          if (inst.type == VT::kNumeric) {
            if (in_col.decimal.layout == DecimalLayout::kNone) {
              if (!defer_num_leaf.empty() && defer_num_leaf[id] != 0U) {
                value = {z64, missing, false};
                dec = {.leaf_base = data, .leaf_row = in_row};
              } else {
                auto [lane, dreg] = read_numeric_leaf(data, in_row, missing);
                value = lane;
                dec = dreg;
              }
            } else {
              if (in_col.decimal.layout == DecimalLayout::kDec64) {
                const SsaValueId lo =
                    a.assume_nonnull
                        ? b.LoadAt(data, in_row, SsaType::I64())
                        : EmitIfElse1(
                              b, call_active(missing, bfalse), "dec64.ld",
                              SsaType::I64(),
                              [&] {
                                return b.LoadAt(data, in_row, SsaType::I64());
                              },
                              [&] { return z64; });
                dec = {.i128_val = b.SExt(lo, SsaType::I128()),
                       .scale_i64 = b.ConstI64(in_col.decimal.scale),
                       .static_scale = in_col.decimal.scale,
                       .i64_val = lo};
              } else {
                const SsaValueId v128 =
                    a.assume_nonnull
                        ? [&] {
                            const SsaValueId idx2 =
                                b.Shl(in_row, b.ConstI64(1));
                            return EmitPackI128(
                                b, b.LoadAt(data, idx2, SsaType::I64()),
                                b.LoadAt(data, b.Or(idx2, b.ConstI64(1)),
                                         SsaType::I64()));
                          }()
                        : EmitIfElse1(
                              b, call_active(missing, bfalse), "dec128.ld",
                              SsaType::I128(),
                              [&] {
                                const SsaValueId idx2 =
                                    b.Shl(in_row, b.ConstI64(1));
                                return EmitPackI128(
                                    b, b.LoadAt(data, idx2, SsaType::I64()),
                                    b.LoadAt(data, b.Or(idx2, b.ConstI64(1)),
                                             SsaType::I64()));
                              },
                              [&] { return z128; });
                dec = {.i128_val = v128,
                       .scale_i64 = b.ConstI64(in_col.decimal.scale),
                       .static_scale = in_col.decimal.scale};
              }
              value = {z64, missing, false};
            }
            break;
          }
          if (LambScalar::SliceInput(inst.type)) {
            value = {slice_ptr, missing, false, true};
            break;
          }
          if (a.assume_nonnull && inst.type == VT::kDouble && use_opt_facts &&
              a.opt != nullptr && id < a.opt->facts.size() &&
              a.opt->facts[id].range_strength != FS::kNone &&
              a.opt->facts[id].double_range.IsFiniteNoNan() &&
              IsFpRoleInput(program, id)) {
            const SsaValueId ld =
                b.LoadAt(data, in_row, SsaType::F64(), 0, false,
                         /*nofpclass=*/true);
            value = {b.BitCast(ld, SsaType::I64()), missing, true};
          } else {
            value = {b.LoadAt(data, in_row, SsaType::I64()), missing,
                     inst.type == VT::kDouble};
          }
          break;
        }
        case LK::kFrameSlot:
        case LK::kImm: {
          const bool is_imm = inst.kind == LK::kImm;
          if (inst.type == VT::kNumeric) {
            if (is_imm) {
              const uint64_t hi =
                  std::bit_cast<uint64_t>(program.imm_words[inst.lhs]);
              const uint64_t lo =
                  std::bit_cast<uint64_t>(program.imm_words[inst.lhs + 1U]);
              const auto sc =
                  static_cast<uint8_t>(program.imm_words[inst.lhs + 2U]);
              const SsaValueId v128 =
                  EmitPackI128(b, b.ConstI64(std::bit_cast<int64_t>(lo)),
                               b.ConstI64(std::bit_cast<int64_t>(hi)));
              const bool fits64 =
                  static_cast<int64_t>(hi) ==
                  (static_cast<int64_t>(lo) < 0 ? int64_t{-1} : int64_t{0});
              dec = {.i128_val = v128,
                     .scale_i64 = b.ConstI64(sc),
                     .static_scale = sc,
                     .i64_val = fits64 ? b.ConstI64(std::bit_cast<int64_t>(lo))
                                       : kInvalidSsaValue};
              value = {z64, bfalse, false};
              break;
            }
            const SsaValueId active = call_active(bfalse, bfalse);
            SsaValueId v128 = z128;
            SsaValueId sc = z64;
            SsaValueId bad_active = bfalse;
            if (id < a.hoisted_num_lits.size() &&
                a.hoisted_num_lits[id].i128_val != kInvalidSsaValue) {
              v128 = a.hoisted_num_lits[id].i128_val;
              sc = a.hoisted_num_lits[id].scale_i64;
              bad_active = Band(active, a.hoisted_num_lits[id].bad_scale);
            } else {
              const std::array<SsaType, 3> rts{SsaType::I128(), SsaType::I64(),
                                               SsaType::Bool()};
              auto ih = b.BeginIf("numeric_lit", active, rts);
              const SsaValueId lit_ptr =
                  (defer_num_lits && a.lit_out_slot != SIZE_MAX)
                      ? b.LoadAt(outer_outputs,
                                 b.ConstI64(static_cast<int64_t>(
                                     4U * a.lit_out_slot + 1U)),
                                 SsaType::Ptr(in_alias))
                      : a.literals;
              const SsaValueId off =
                  b.LoadAt(lit_ptr, b.ConstI64(static_cast<int64_t>(inst.lhs)),
                           SsaType::I64());
              const SsaValueId body = b.Gep(lit_ptr, off, 8);
              const SsaValueId hi = b.LoadAt(body, z64, SsaType::I64());
              const SsaValueId lo =
                  b.LoadAt(body, b.ConstI64(1), SsaType::I64());
              const SsaValueId sc_ld =
                  b.LoadAt(body, b.ConstI64(2), SsaType::I64());
              const SsaValueId v_ld = EmitPackI128(b, lo, hi);
              const SsaValueId bad_ld = b.ICmp(
                  SsaCmpPred::kULt, b.ConstI64(Numeric128::kMaxScale), sc_ld);
              const std::array<SsaValueId, 3> ty_y{v_ld, sc_ld, bad_ld};
              b.BeginElse(ih, ty_y);
              const std::array<SsaValueId, 3> fy_y{z128, z64, bfalse};
              const auto res = b.EndIf(ih, fy_y);
              v128 = res[0];
              sc = res[1];
              bad_active = res[2];
            }
            EmitIfThen(
                b, bad_active, "numeric_lit.bad",
                [&] {
                  (void)CallStoreNumericParts(z64, z64, b.ConstI64(0xFF));
                },
                SsaBranchHint::kUnlikely);
            runtime_failure = Bor(runtime_failure, bad_active);
            dec = {.i128_val = v128, .scale_i64 = sc};
            value = {z64, bad_active, false};
            break;
          }
          const auto lit_it =
              is_imm ? literal_bits.end() : literal_bits.find(inst.lhs);
          const SsaValueId hoisted_lit =
              lit_it != literal_bits.end() ? lit_it->second : kInvalidSsaValue;
          if (LambScalar::SliceInput(inst.type)) {
            const SsaValueId body =
                is_imm ? a.imm_str_globals[id]
                : hoisted_lit != kInvalidSsaValue
                    ? hoisted_lit
                    : b.Gep(a.literals,
                            b.LoadAt(a.literals,
                                     b.ConstI64(static_cast<int64_t>(inst.lhs)),
                                     SsaType::I64()),
                            8);
            value = {body, bfalse, false, true};
            if (!meta.empty() && meta[id].NeedsSliceDesc()) {
              const SsaValueId active = call_active(value.is_null, failed);
              mark_arena_dirty(active);
              const uint32_t ls_sp =
                  GetCallSpec("TinylambLiteralSlice",
                              SsaExternalCallSpec{
                                  .name = "TinylambLiteralSlice",
                                  .ret_type = SsaType::Ptr(arena_alias),
                                  .arg_types = {SsaType::Ptr(), SsaType::Ptr()},
                                  .preserve_most = true,
                                  .no_sync_no_free = false,
                                  .readonly_args = {1},
                                  .mem_mode = 5U,
                                  .nocapture_args = {0},
                                  .noalias_outputs = true,
                              });
              const SsaValueId slice = EmitIfElse1(
                  b, active, "literal_slice", SsaType::Ptr(arena_alias),
                  [&] {
                    const std::array<SsaValueId, 2> args{arena_val, value.bits};
                    return b.CallCold(ls_sp, args);
                  },
                  [&] { return NullPtr(arena_alias); });
              const SsaValueId absent = b.IsNullPtr(slice);
              note_runtime_failure(Band(active, absent));
              value = {slice, absent, false, true};
            }
            break;
          }
          const SsaValueId bits =
              is_imm ? b.ConstI64(program.imm_words[inst.lhs])
              : hoisted_lit != kInvalidSsaValue
                  ? hoisted_lit
                  : b.LoadAt(a.literals,
                             b.ConstI64(static_cast<int64_t>(inst.lhs)),
                             SsaType::I64());
          value = {bits, bfalse, inst.type == VT::kDouble};
          break;
        }
        case LK::kNull:
          value = {LambScalar::SliceInput(inst.type) ? nptr : z64, btrue,
                   inst.type == VT::kDouble, LambScalar::SliceInput(inst.type)};
          if (inst.type == VT::kNumeric) {
            dec = {.i128_val = z128,
                   .scale_i64 = z64,
                   .static_scale = uint8_t{0},
                   .i64_val = z64};
          }
          break;
        case LK::kPromoteNumeric:
        case LK::kCast:
        case LK::kSafeCast: {
          const auto& child = values[inst.lhs];
          const auto& arg = child.value;
          failed = child.failed;
          const auto& source = program.code[inst.lhs];
          if (source.type == VT::kVarChar) {
            const bool allocates_numeric = inst.type == VT::kNumeric;
            const SsaValueId active = call_active(arg.is_null, failed);
            const uint32_t target_word =
                static_cast<uint32_t>(inst.type) | (inst.rhs << 8U) |
                (inst.predicate_result ? kPredicateCast : 0U);
            if (allocates_numeric) mark_arena_dirty(active);
            const uint32_t ct_sp = GetCallSpec(
                allocates_numeric ? "TinylambCastScalarTextNumeric"
                                  : "TinylambCastScalarText",
                SsaExternalCallSpec{
                    .name = allocates_numeric ? "TinylambCastScalarTextNumeric"
                                              : "TinylambCastScalarText",
                    .ret_type = allocates_numeric ? SsaType::Ptr(arena_alias)
                                                  : SsaType::I64(),
                    .arg_types = {SsaType::Ptr(), SsaType::I32(),
                                  SsaType::I32(), SsaType::Ptr()},
                    .preserve_most = true,
                    .no_sync_no_free = false,
                    .readonly_args = {0},
                    .ret_type2 = SsaType::I64(),
                    .mem_mode = allocates_numeric ? uint8_t{6} : uint8_t{3},
                    .nocapture_args = {0, 3},
                    .noalias_outputs = true,
                });
            const SsaType r0_ty =
                allocates_numeric ? SsaType::Ptr(arena_alias) : SsaType::I64();
            const std::array<SsaType, 2> rts{r0_ty, SsaType::I64()};
            auto ih = b.BeginIf(
                allocates_numeric ? "cast_text_num" : "cast_text", active, rts);
            const std::array<SsaValueId, 4> cargs{
                arg.bits, b.ConstI32(raw_literal(inst.lhs) ? 1 : 0),
                b.ConstI32(static_cast<int32_t>(target_word)), arena_val};
            const auto [r0, r1] = b.CallCold2(ct_sp, cargs);
            const std::array<SsaValueId, 2> ty_y{r0, r1};
            b.BeginElse(ih, ty_y);
            const std::array<SsaValueId, 2> fy_y{
                allocates_numeric ? NullPtr(arena_alias) : z64, z64};
            const auto res = b.EndIf(ih, fy_y);
            const SsaValueId out_null = Bor(
                arg.is_null, b.ICmp(SsaCmpPred::kEq, res[1], b.ConstI64(3)));
            if (allocates_numeric) {
              dec = unpack_ptr_dec(res[0], res[1], "castnum");
              value = {z64, out_null, false};
            } else {
              value = {res[0], out_null, inst.type == VT::kDouble};
            }
            note_runtime_failure(
                b.ICmp(SsaCmpPred::kEq, res[1], b.ConstI64(2)));
            const SsaValueId inv =
                b.ICmp(SsaCmpPred::kEq, res[1], b.ConstI64(1));
            if (inst.kind == LK::kSafeCast) {
              value.is_null = Bor(value.is_null, inv);
            } else {
              failed = Bor(failed, inv);
            }
            break;
          }
          SsaValueId cast_err = bfalse;
          const ScalarInstFacts* sf =
              (a.opt != nullptr && id < a.opt->facts.size()) ? &a.opt->facts[id]
                                                             : nullptr;
          date_in_range = inst.type == VT::kDate && sf != nullptr &&
                          sf->unchecked != FS::kNone;
          value = EmitFixedCast(inst, source, arg, date_in_range, &cast_err);
          failed = Bor(failed, cast_err);
          break;
        }
        case LK::kCallBuiltin: {
          const auto& arg = values[inst.lhs];
          if (IsIntegerDatePart(inst.builtin)) {
            const ScalarInstFacts* sf =
                (a.opt != nullptr && id < a.opt->facts.size())
                    ? &a.opt->facts[id]
                    : nullptr;
            value = EmitDatePart(
                inst.builtin, program.code[inst.lhs].type == VT::kTime,
                arg.value, sf != nullptr && sf->unchecked != FS::kNone,
                (uint64_t{program.MaskOf(id)} << 32U) | inst.lhs, civil_cache,
                &failed);
            failed = Bor(arg.failed, failed);
            break;
          }
          if (inst.builtin == SF::kUnixDate &&
              program.code[inst.lhs].type == VT::kDate) {
            value = {arg.value.bits, arg.value.is_null, false};
            failed = arg.failed;
            break;
          }
          if (inst.builtin == SF::kDateFromUnixDate &&
              program.code[inst.lhs].type == VT::kInt64) {
            const SsaValueId nn = Bnot(arg.value.is_null);
            const SsaValueId oob =
                EmitOutside(arg.value.bits, kDateMinDays, kDateMaxDays);
            const SsaValueId safe =
                Sel(Bor(arg.value.is_null, oob), z64, arg.value.bits);
            value = {safe, arg.value.is_null, false};
            failed = Bor(arg.failed, Band(nn, oob));
            break;
          }
          const uint32_t arg1_id =
              inst.arity >= 2U ? program.CallArg(id, 1) : 0U;
          const uint32_t arg2_id =
              inst.arity == 3U ? program.CallArg(id, 2) : 0U;
          auto finish_ptr_res = [&](SsaValueId ptr, SsaValueId code,
                                    SsaValueId child_f) {
            failed = note_call_status(code, child_f);
            if (bail_errors) {
              value = {ptr, b.IsNullPtr(ptr), false, true};
              return;
            }
            const SsaValueId absent = b.ICmp(SsaCmpPred::kNe, code, z64);
            value = {Sel(absent, NullPtr(arena_alias), ptr), absent, false,
                     true};
          };
          const bool fused_c3 =
              !fused_inner_concat.empty() && inst.builtin == SF::kConcat &&
              inst.arity == 2U && fused_inner_concat[inst.lhs] != 0U;
          if (fused_c3 || (inst.builtin == SF::kConcat && inst.arity >= 3U)) {
            std::vector<uint32_t> cargs;
            if (fused_c3) {
              const auto& ic = program.code[inst.lhs];
              cargs = {ic.lhs, ic.rhs, arg1_id};
            } else {
              cargs.reserve(inst.arity);
              for (uint8_t k = 0; k < inst.arity; ++k) {
                cargs.push_back(program.CallArg(id, k));
              }
            }
            SsaValueId miss_n = bfalse;
            SsaValueId fail_n = bfalse;
            for (const uint32_t aid : cargs) {
              miss_n = Bor(miss_n, values[aid].value.is_null);
              fail_n = Bor(fail_n, values[aid].failed);
            }
            const SsaValueId act_n = call_active(miss_n, fail_n);
            mark_arena_dirty(act_n);
            const std::array<SsaType, 2> rts{SsaType::Ptr(arena_alias),
                                             SsaType::I64()};
            auto ih = b.BeginIf(cargs.size() == 3U ? "concat3" : "concat_n",
                                act_n, rts);
            std::pair<SsaValueId, SsaValueId> cres;
            if (cargs.size() == 3U) {
              const uint32_t f3 = (raw_literal(cargs[0]) ? 1U : 0U) |
                                  (raw_literal(cargs[1]) ? 2U : 0U) |
                                  (raw_literal(cargs[2]) ? 4U : 0U);
              const uint32_t c3_sp =
                  GetCallSpec("TinylambConcat3",
                              SsaExternalCallSpec{
                                  .name = "TinylambConcat3",
                                  .ret_type = SsaType::Ptr(arena_alias),
                                  .arg_types = {SsaType::Ptr(), SsaType::I32(),
                                                SsaType::Ptr(), SsaType::Ptr(),
                                                SsaType::Ptr()},
                                  .preserve_most = true,
                                  .no_sync_no_free = false,
                                  .readonly_args = {2, 3, 4},
                                  .ret_type2 = SsaType::I64(),
                                  .mem_mode = 5U,
                                  .nocapture_args = {0},
                                  .noalias_outputs = true,
                              });
              const std::array<SsaValueId, 5> args{
                  arena_val, b.ConstI32(static_cast<int32_t>(f3)),
                  values[cargs[0]].value.bits, values[cargs[1]].value.bits,
                  values[cargs[2]].value.bits};
              cres = b.CallCold2(c3_sp, args);
            } else {
              std::vector<uint8_t> lf(cargs.size(), 0U);
              for (size_t k = 0; k < cargs.size(); ++k) {
                lf[k] = raw_literal(cargs[k]) ? 1U : 0U;
              }
              const uint32_t lf_tid = b.AddConstTableBytes(
                  "lamb.concat.lf", std::move(lf), in_alias);
              const SsaValueId ptr_buf = b.AllocaScratch(
                  SsaType::Ptr(), static_cast<uint32_t>(cargs.size()),
                  arena_alias);
              for (size_t k = 0; k < cargs.size(); ++k) {
                b.StoreAt(ptr_buf, b.ConstI64(static_cast<int64_t>(k)),
                          values[cargs[k]].value.bits, alignof(void*));
              }
              const uint32_t cn_sp =
                  GetCallSpec("TinylambConcatN",
                              SsaExternalCallSpec{
                                  .name = "TinylambConcatN",
                                  .ret_type = SsaType::Ptr(arena_alias),
                                  .arg_types = {SsaType::Ptr(), SsaType::I32(),
                                                SsaType::Ptr(), SsaType::Ptr()},
                                  .preserve_most = true,
                                  .no_sync_no_free = false,
                                  .readonly_args = {2, 3},
                                  .ret_type2 = SsaType::I64(),
                                  .mem_mode = 5U,
                                  .nocapture_args = {0, 2, 3},
                                  .noalias_outputs = true,
                              });
              const std::array<SsaValueId, 4> args{
                  arena_val, b.ConstI32(static_cast<int32_t>(inst.arity)),
                  b.ConstTablePtr(lf_tid, in_alias), ptr_buf};
              cres = b.CallCold2(cn_sp, args);
            }
            const std::array<SsaValueId, 2> ty_y{cres.first, cres.second};
            b.BeginElse(ih, ty_y);
            const std::array<SsaValueId, 2> fy_y{NullPtr(arena_alias),
                                                 b.ConstI64(3)};
            const auto res = b.EndIf(ih, fy_y);
            finish_ptr_res(res[0], res[1], fail_n);
            break;
          }
          if (inst.builtin == SF::kGreatest || inst.builtin == SF::kLeast) {
            const bool flt_mm = inst.type == VT::kDouble;
            SsaValueId mm_fail = arg.failed;
            SsaExprLane acc = *EmitNumericBuiltin(
                inst.builtin, arg.value, nullptr, flt_mm, true, &failed);
            for (uint8_t k = 1; k < inst.arity; ++k) {
              const auto& rk = values[program.CallArg(id, k)];
              mm_fail = Bor(mm_fail, rk.failed);
              acc = *EmitNumericBuiltin(inst.builtin, acc, &rk.value, flt_mm,
                                        true, &failed);
            }
            value = acc;
            failed = mm_fail;
            break;
          }
          SsaValueId missing_arg = arg.value.is_null;
          SsaValueId child_failed = arg.failed;
          if (inst.arity >= 2U) {
            const auto& right = values[arg1_id];
            if (inst.builtin != SF::kDateTrunc) {
              missing_arg = Bor(missing_arg, right.value.is_null);
            }
            child_failed = Bor(child_failed, right.failed);
          }
          const SsaExprVal* third =
              inst.arity == 3U ? &values[arg2_id] : nullptr;
          if (third != nullptr) {
            if (inst.builtin != SF::kDateDiff) {
              missing_arg = Bor(missing_arg, third->value.is_null);
            }
            child_failed = Bor(child_failed, third->failed);
          }
          if (inst.arity == 2U &&
              (inst.builtin == SF::kDiv || inst.builtin == SF::kMod) &&
              apply_div_mod_magic(inst.builtin == SF::kMod, inst.lhs, arg1_id,
                                  arg.value, values[arg1_id].value,
                                  child_failed)) {
            break;
          }
          if (inst.arity == 2U && (inst.builtin == SF::kInternalShiftLeft ||
                                   inst.builtin == SF::kInternalShiftRight)) {
            if (const auto sh = const_shift_width(arg1_id)) {
              const SsaValueId amt = b.ConstI64(static_cast<int64_t>(*sh));
              value = {inst.builtin == SF::kInternalShiftLeft
                           ? b.Shl(arg.value.bits, amt)
                           : b.LShr(arg.value.bits, amt),
                       Bor(arg.value.is_null, values[arg1_id].value.is_null),
                       false};
              failed = child_failed;
              break;
            }
          }
          if (auto direct = EmitNumericBuiltin(
                  inst.builtin, arg.value,
                  inst.arity >= 2U ? &values[arg1_id].value : nullptr,
                  inst.type == VT::kDouble, true, &failed)) {
            value = *direct;
            failed = Bor(child_failed, failed);
            break;
          }
          const SsaValueId active = call_active(missing_arg, child_failed);
          const ValueType source = program.code[inst.lhs].type;
          auto fixed_call = [&] {
            const std::array<SsaType, 2> rts{SsaType::I64(), SsaType::I64()};
            auto ih = b.BeginIf("call_builtin", active, rts);
            uint32_t tag = static_cast<uint32_t>(inst.builtin);
            const uint32_t ids[3] = {inst.lhs, arg1_id, arg2_id};
            SsaValueId words[3] = {z64, z64, z64};
            SsaType arg_tys[3] = {SsaType::I64(), SsaType::I64(),
                                  SsaType::I64()};
            std::vector<uint8_t> ro_args;
            std::vector<uint8_t> nc_args{4};
            unsigned ptr_mask = 0;
            for (unsigned i = 0; i < inst.arity; ++i) {
              const auto& ln = values[ids[i]].value;
              words[i] = ln.bits;
              if (!LambScalar::SliceInput(program.code[ids[i]].type)) continue;
              if (raw_literal(ids[i])) tag |= 1U << (16U + i);
              ptr_mask |= 1U << i;
              arg_tys[i] = SsaType::Ptr();
              ro_args.push_back(static_cast<uint8_t>(i + 1U));
              nc_args.push_back(static_cast<uint8_t>(i + 1U));
              words[i] = Sel(ln.is_null, nptr, ln.bits);
            }
            static constexpr const char* kFbNames[8] = {
                "TinylambFixedBuiltin",   "TinylambFixedBuiltinP1",
                "TinylambFixedBuiltinP2", "TinylambFixedBuiltinP3",
                "TinylambFixedBuiltinP4", "TinylambFixedBuiltinP5",
                "TinylambFixedBuiltinP6", "TinylambFixedBuiltinP7",
            };
            const uint32_t fb_sp = GetCallSpec(
                kFbNames[ptr_mask],
                SsaExternalCallSpec{
                    .name = kFbNames[ptr_mask],
                    .ret_type = SsaType::I64(),
                    .arg_types = {SsaType::I64(), arg_tys[0], arg_tys[1],
                                  arg_tys[2], SsaType::Ptr()},
                    .preserve_most = true,
                    .no_sync_no_free = false,
                    .readonly_args = std::move(ro_args),
                    .ret_type2 = SsaType::I64(),
                    .mem_mode = 3U,
                    .nocapture_args = std::move(nc_args),
                });
            const ValueType second =
                inst.arity >= 2U ? program.code[arg1_id].type : VT::kNull;
            const ValueType last =
                third != nullptr ? program.code[arg2_id].type : VT::kNull;
            const uint32_t sig = FixedSignature(source, second, inst.type) |
                                 (static_cast<uint32_t>(last) << 24U);
            const uint64_t tag_and_sig = uint64_t{tag} | (uint64_t{sig} << 32U);
            const std::array<SsaValueId, 5> fargs{
                b.ConstI64(std::bit_cast<int64_t>(tag_and_sig)), words[0],
                words[1], words[2], arena_val};
            const auto [r0, r1] = b.CallCold2(fb_sp, fargs);
            const std::array<SsaValueId, 2> ty_y{r0, r1};
            b.BeginElse(ih, ty_y);
            const std::array<SsaValueId, 2> fy_y{z64, b.ConstI64(3)};
            const auto res = b.EndIf(ih, fy_y);
            failed = note_call_status(res[1], child_failed);
            value = {res[0], b.ICmp(SsaCmpPred::kNe, res[1], z64),
                     inst.type == VT::kDouble};
          };
          if (LambScalar::SliceInput(source)) {
            const uint32_t flags =
                (raw_literal(inst.lhs) ? 1U : 0U) |
                (inst.arity >= 2U && raw_literal(arg1_id) ? 2U : 0U) |
                (source == VT::kBytes ? 4U : 0U);
            if (LambScalar::SliceInput(inst.type)) {
              const bool text_rhs =
                  inst.arity >= 2U &&
                  LambScalar::SliceInput(program.code[arg1_id].type);
              const bool text_third =
                  third != nullptr &&
                  LambScalar::SliceInput(program.code[arg2_id].type);
              const uint32_t third_flags =
                  text_third ? (raw_literal(arg2_id) ? 16U : 0U)
                             : (third != nullptr ? 8U : 0U);
              mark_arena_dirty(active);
              const uint32_t tr_sp =
                  GetCallSpec("TinylambTextResult",
                              SsaExternalCallSpec{
                                  .name = "TinylambTextResult",
                                  .ret_type = SsaType::Ptr(arena_alias),
                                  .arg_types = {SsaType::Ptr(), SsaType::I32(),
                                                SsaType::I32(), SsaType::Ptr(),
                                                SsaType::Ptr(), SsaType::I64(),
                                                SsaType::I64(), SsaType::Ptr()},
                                  .preserve_most = true,
                                  .no_sync_no_free = false,
                                  .readonly_args = {3, 4, 7},
                                  .ret_type2 = SsaType::I64(),
                                  .mem_mode = 6U,
                                  .nocapture_args = {0},
                                  .noalias_outputs = true,
                              });
              const std::array<SsaType, 2> rts{SsaType::Ptr(arena_alias),
                                               SsaType::I64()};
              auto ih = b.BeginIf("text_result", active, rts);
              const std::array<SsaValueId, 8> targs{
                  arena_val,
                  b.ConstI32(static_cast<int32_t>(inst.builtin)),
                  b.ConstI32(static_cast<int32_t>(flags | third_flags)),
                  arg.value.bits,
                  text_rhs ? values[arg1_id].value.bits : nptr,
                  inst.arity >= 2U && !text_rhs ? values[arg1_id].value.bits
                                                : z64,
                  third != nullptr && !text_third ? third->value.bits : z64,
                  text_third ? third->value.bits : nptr};
              const auto [r0, r1] = b.CallCold2(tr_sp, targs);
              const std::array<SsaValueId, 2> ty_y{r0, r1};
              b.BeginElse(ih, ty_y);
              const std::array<SsaValueId, 2> fy_y{NullPtr(arena_alias),
                                                   b.ConstI64(3)};
              const auto res = b.EndIf(ih, fy_y);
              finish_ptr_res(res[0], res[1], child_failed);
              break;
            }
            const bool byte_length =
                LambScalar::ByteLength(inst.builtin, source);
            const bool characters = inst.builtin == SF::kLength ||
                                    inst.builtin == SF::kCharLength ||
                                    inst.builtin == SF::kCharacterLength;
            const bool affix = inst.builtin == SF::kStartsWith ||
                               inst.builtin == SF::kEndsWith;
            if (!byte_length && !characters && !affix &&
                inst.builtin != SF::kAscii) {
              fixed_call();
              break;
            }
            const SsaValueId result = EmitIfElse1(
                b, active, "slice_builtin", SsaType::I64(),
                [&]() -> SsaValueId {
                  const SsaSliceView text =
                      EmitSliceView(arg.value.bits, (flags & 1U) != 0U);
                  if (byte_length) return text.length;
                  if (characters) return EmitCharacterCount(text);
                  if (affix) {
                    return EmitAffixMatch(
                        text,
                        EmitSliceView(values[inst.rhs].value.bits,
                                      (flags & 2U) != 0U),
                        inst.builtin == SF::kEndsWith);
                  }
                  return EmitIfElse1(
                      b, b.ICmp(SsaCmpPred::kEq, text.length, z64),
                      "ascii.empty", SsaType::I64(), [&] { return z64; },
                      [&] {
                        return b.ZExt(b.Load(text.data, SsaType::U8()),
                                      SsaType::I64());
                      });
                },
                [&] { return z64; });
            value = {result, missing_arg, false};
            failed = child_failed;
            if (inst.builtin == SF::kAscii && source != VT::kBytes) {
              failed = Bor(failed,
                           b.ICmp(SsaCmpPred::kULt, b.ConstI64(127), result));
            }
            break;
          }
          fixed_call();
          break;
        }
        case LK::kUnary: {
          const auto& child = values[inst.lhs];
          const ScalarInstFacts* sf =
              (a.opt != nullptr && id < a.opt->facts.size()) ? &a.opt->facts[id]
                                                             : nullptr;
          if (!child.value.is_double && inst.unary == UO::kMinus &&
              sf != nullptr && sf->unchecked != FS::kNone) {
            const bool root_nn = program.MaskOf(static_cast<uint32_t>(id)) ==
                                     LambScalar::kRootMask &&
                                 IsConstFalse(b.Program(), child.value.is_null);
            value = {b.Sub(z64, child.value.bits,
                           root_nn ? SsaCheckMode::kNsw : SsaCheckMode::kWrap),
                     child.value.is_null, false};
          } else {
            value = child.value.is_double
                        ? EmitUnaryDouble(inst.unary, child.value)
                        : EmitUnaryInt(inst.unary, child.value, true, false,
                                       &failed);
          }
          failed = Bor(child.failed, failed);
          break;
        }
        case LK::kDerivedFrame:
          values.push_back({{z64, bfalse, false}, bfalse});
          continue;
        case LK::kMask: {
          if (!mask_vals.empty()) {
            const auto& src = values[inst.lhs];
            mask_vals[id] =
                Band(mask_of(id),
                     EmitMaskCond(inst.GetMaskOp(), src.value, src.failed));
          }
          values.push_back({{z64, bfalse, false}, bfalse});
          continue;
        }
        case LK::kCheckBool: {
          const auto& input = values[inst.lhs];
          failed = Bor(input.failed, EmitNonBool(input.value));
          value = {b.And(input.value.bits, b.ConstI64(1)), input.value.is_null,
                   false};
          break;
        }
        case LK::kEmptyIn:
          value = {z64, bfalse, false};
          failed = values[inst.lhs].failed;
          break;
        case LK::kInSet: {
          const auto& child = values[inst.lhs];
          const auto& db =
              a.derived.at(LambScalar::DerivedUseKey(DK::kInSetDesc, inst.rhs));
          const bool is_str = program.code[inst.lhs].type == VT::kVarChar;
          const SsaValueId hit = EmitIfElse1(
              b, call_active(child.value.is_null, child.failed), "probe_in",
              SsaType::I64(),
              [&]() -> SsaValueId {
                const SsaValueId probe_set =
                    db.w0 != kInvalidSsaValue
                        ? db.w0
                        : b.LoadAt(
                              a.literals,
                              b.ConstI64(static_cast<int64_t>(db.lazy_off)),
                              SsaType::Ptr(in_alias));
                auto run_probe = [&]() -> SsaValueId {
                  auto call_probe = [&]() -> SsaValueId {
                    if (is_str) {
                      const uint32_t sp = GetCallSpec(
                          "TinylambProbeInSlice",
                          SsaExternalCallSpec{
                              .name = "TinylambProbeInSlice",
                              .ret_type = SsaType::I64(),
                              .arg_types = {SsaType::Ptr(), SsaType::Ptr()},
                              .preserve_most = true,
                              .readonly = true,
                              .no_sync_no_free = true,
                              .readonly_args = {0, 1},
                              .mem_mode = 2U,
                              .nocapture_args = {0, 1},
                          });
                      const std::array<SsaValueId, 2> args{probe_set,
                                                           child.value.bits};
                      return b.CallCold(sp, args);
                    }
                    const uint32_t sp = GetCallSpec(
                        "TinylambProbeIn",
                        SsaExternalCallSpec{
                            .name = "TinylambProbeIn",
                            .ret_type = SsaType::I64(),
                            .arg_types = {SsaType::Ptr(), SsaType::I64()},
                            .preserve_most = true,
                            .readonly = true,
                            .no_sync_no_free = true,
                            .readonly_args = {0},
                            .mem_mode = 2U,
                            .nocapture_args = {0},
                        });
                    const std::array<SsaValueId, 2> args{probe_set,
                                                         child.value.bits};
                    return b.CallCold(sp, args);
                  };
                  if (db.in_view == kInvalidSsaValue) return call_probe();
                  using IV = CompiledInPhysicalView;
                  const SsaValueId view = db.in_view;
                  const SsaValueId kind = b.DescLoad(view, 0, SsaType::I64());
                  const SsaValueId has_null = b.ICmp(
                      SsaCmpPred::kNe,
                      b.DescLoad(view, offsetof(IV, has_null), SsaType::I64()),
                      z64);
                  const SsaValueId miss = Sel(has_null, b.ConstI64(-1), z64);
                  auto result = [&](SsaValueId found) {
                    return Sel(found, b.ConstI64(1), miss);
                  };
                  const SsaValueId x = child.value.bits;
                  if (is_str) {
                    return EmitIfElse1(
                        b,
                        b.ICmp(SsaCmpPred::kEq, kind,
                               b.ConstI64(IV::kInlineSmallStr)),
                        "pin.ss", SsaType::I64(),
                        [&] {
                          const SsaValueId len =
                              b.ZExt(b.Load(x, SsaType::U32()), SsaType::I64());
                          const SsaValueId pfx = b.Gep(
                              x, b.ConstI64(offsetof(StringSlice, prefix)), 1);
                          return result(EmitInViewSmallStrings(
                              view, len, b.Load(pfx, SsaType::I64(), 1)));
                        },
                        call_probe);
                  }
                  return EmitIfElse1(
                      b, b.ICmp(SsaCmpPred::kEq, kind, b.ConstI64(IV::kMask64)),
                      "pin.m64", SsaType::I64(),
                      [&] { return result(EmitInViewMask64(view, x)); },
                      [&] {
                        return EmitIfElse1(
                            b,
                            b.ICmp(SsaCmpPred::kEq, kind,
                                   b.ConstI64(IV::kInlineInt)),
                            "pin.inl", SsaType::I64(),
                            [&] {
                              return result(EmitInViewInlineKeys(
                                  view, x, kInvalidSsaValue));
                            },
                            [&] {
                              return EmitIfElse1(
                                  b,
                                  b.ICmp(SsaCmpPred::kEq, kind,
                                         b.ConstI64(IV::kBitset)),
                                  "pin.bs", SsaType::I64(),
                                  [&] {
                                    const SsaValueId min_v =
                                        b.DescLoad(view, offsetof(IV, min_val),
                                                   SsaType::I64());
                                    const SsaValueId max_v =
                                        b.DescLoad(view, offsetof(IV, max_val),
                                                   SsaType::I64());
                                    const SsaValueId off = b.Sub(x, min_v);
                                    const SsaValueId in =
                                        b.ICmp(SsaCmpPred::kULe, off,
                                               b.Sub(max_v, min_v));
                                    const SsaValueId words =
                                        b.DescLoad(view, offsetof(IV, bitset),
                                                   SsaType::Ptr(in_alias));
                                    const SsaValueId wd = EmitIfElse1(
                                        b, in, "pin.bsw", SsaType::I64(),
                                        [&] {
                                          return b.LoadAt(
                                              words, b.LShr(off, b.ConstI64(6)),
                                              SsaType::I64());
                                        },
                                        [&] { return z64; });
                                    const SsaValueId bit = b.And(
                                        b.LShr(wd, b.And(off, b.ConstI64(63))),
                                        b.ConstI64(1));
                                    return result(Band(
                                        in, b.ICmp(SsaCmpPred::kNe, bit, z64)));
                                  },
                                  [&] {
                                    return EmitIfElse1(
                                        b,
                                        b.ICmp(SsaCmpPred::kEq, kind,
                                               b.ConstI64(IV::kIntHash)),
                                        "pin.ih", SsaType::I64(),
                                        [&] {
                                          return result(
                                              EmitInViewIntHashScalar(view, x));
                                        },
                                        call_probe);
                                  });
                            });
                      });
                };
                if (derived_err_free) return run_probe();
                const SsaValueId probe_err =
                    db.w1 != kInvalidSsaValue
                        ? db.w1
                        : b.LoadAt(a.literals,
                                   b.ConstI64(
                                       static_cast<int64_t>(db.lazy_off + 1U)),
                                   SsaType::I64());
                const SsaValueId bad =
                    Bor(b.ICmp(SsaCmpPred::kNe, probe_err, z64),
                        b.IsNullPtr(probe_set));
                return EmitIfElse1(
                    b, bad, "probe_in.bad", SsaType::I64(),
                    [&] { return b.ConstI64(2); }, run_probe,
                    SsaBranchHint::kUnlikely);
              },
              [&] { return b.ConstI64(-1); });
          if (!derived_err_free) {
            note_runtime_failure(b.ICmp(SsaCmpPred::kEq, hit, b.ConstI64(2)));
          }
          value = {ZExtTo(b.ICmp(SsaCmpPred::kEq, hit, b.ConstI64(1)),
                          SsaType::I64()),
                   b.ICmp(SsaCmpPred::kEq, hit, b.ConstI64(-1)), false};
          failed = child.failed;
          break;
        }
        case LK::kIsError:
          value = {ZExtTo(values[inst.lhs].failed, SsaType::I64()), bfalse,
                   false};
          break;
        case LK::kNullIfError: {
          const auto& input = values[inst.lhs];
          value = input.value;
          value.is_null = Bor(value.is_null, input.failed);
          dec = input.dec;
          break;
        }
        case LK::kInRange: {
          const auto& xv = values[inst.lhs].value;
          const auto& lov = values[program.InRangeLo(id)].value;
          const auto& hiv = values[program.InRangeHi(id)].value;
          value = {ZExtTo(b.InRange(xv.bits, lov.bits, hiv.bits,
                                    inst.InRangeFlags()),
                          SsaType::I64()),
                   xv.is_null, false};
          failed = values[inst.lhs].failed;
          break;
        }
        case LK::kCaseLut:
          value =
              EmitCaseLut(program.DecodeCaseLut(inst), values[inst.lhs].value);
          failed = values[inst.lhs].failed;
          break;
        case LK::kIfError:
        case LK::kSelect:
        case LK::kCoalesce: {
          const auto& lhs = values[inst.lhs];
          const bool is_sel = inst.kind == LK::kSelect;
          const bool recover = inst.kind == LK::kIfError;
          const auto& yes = is_sel ? values[program.SelectThen(id)] : lhs;
          const auto& no =
              is_sel ? values[program.SelectElse(id)] : values[inst.rhs];
          SsaValueId take = Bnot(recover ? lhs.failed : lhs.value.is_null);
          if (is_sel) {
            take = Band(take, b.ICmp(SsaCmpPred::kNe, lhs.value.bits, z64));
          }
          const bool floating = inst.type == VT::kDouble;
          auto bits = [&](const SsaExprLane& arm) {
            return floating && !arm.is_double
                       ? b.BitCast(LaneToF64(arm), SsaType::I64())
                       : arm.bits;
          };
          if (inst.type == VT::kNumeric) {
            const SsaValueId yv =
                yes.dec.i128_val != kInvalidSsaValue ? yes.dec.i128_val : z128;
            const SsaValueId nv =
                no.dec.i128_val != kInvalidSsaValue ? no.dec.i128_val : z128;
            const SsaValueId ys =
                yes.dec.scale_i64 != kInvalidSsaValue ? yes.dec.scale_i64 : z64;
            const SsaValueId ns =
                no.dec.scale_i64 != kInvalidSsaValue ? no.dec.scale_i64 : z64;
            const bool same_sc = yes.dec.static_scale.has_value() &&
                                 no.dec.static_scale.has_value() &&
                                 *yes.dec.static_scale == *no.dec.static_scale;
            dec = {
                .i128_val = Sel(take, yv, nv),
                .scale_i64 = Sel(take, ys, ns),
                .static_scale = same_sc ? yes.dec.static_scale : std::nullopt,
                .i64_val = (yes.dec.i64_val != kInvalidSsaValue &&
                            no.dec.i64_val != kInvalidSsaValue)
                               ? Sel(take, yes.dec.i64_val, no.dec.i64_val)
                               : kInvalidSsaValue,
                .arena_ptr =
                    (yes.dec.arena_ptr != kInvalidSsaValue &&
                     no.dec.arena_ptr != kInvalidSsaValue)
                        ? Sel(take, yes.dec.arena_ptr, no.dec.arena_ptr)
                        : kInvalidSsaValue};
            value = {z64, Sel(take, yes.value.is_null, no.value.is_null),
                     false};
          } else {
            value = {Sel(take, bits(yes.value), bits(no.value)),
                     Sel(take, yes.value.is_null, no.value.is_null), floating,
                     LambScalar::SliceInput(inst.type)};
          }
          failed = recover ? Band(lhs.failed, no.failed)
                           : Bor(lhs.failed, Sel(take, yes.failed, no.failed));
          break;
        }
        case LK::kNullIf:
        case LK::kBinary: {
          const auto& lhs = values[inst.lhs].value;
          const auto& rhs = values[inst.rhs].value;
          if (LambScalar::SliceInput(program.code[inst.lhs].type)) {
            const SsaValueId missing = Bor(lhs.is_null, rhs.is_null);
            const SsaValueId child_failed =
                Bor(values[inst.lhs].failed, values[inst.rhs].failed);
            const SsaValueId active = call_active(missing, child_failed);
            const uint32_t mask = (raw_literal(inst.lhs) ? 1U : 0U) |
                                  (raw_literal(inst.rhs) ? 2U : 0U);
            const bool distinct = LambScalar::IsDistinct(inst.op);
            const BO compare = distinct ? BO::kEquals : inst.op;
            auto runtime_compare_op = [&](BO cmp_op) -> SsaValueId {
              const bool is_ord =
                  IsComparison(cmp_op) && !LambScalar::IsLike(cmp_op);
              const uint32_t sp = GetCallSpec(
                  is_ord ? "TinylambCompareTextOrd" : "TinylambCompareText",
                  SsaExternalCallSpec{
                      .name = is_ord ? "TinylambCompareTextOrd"
                                     : "TinylambCompareText",
                      .ret_type = SsaType::I64(),
                      .arg_types = {SsaType::I32(), SsaType::Ptr(),
                                    SsaType::Ptr()},
                      .preserve_most = true,
                      .readonly = is_ord,
                      .no_sync_no_free = is_ord,
                      .readonly_args = {1, 2},
                      .mem_mode = is_ord ? uint8_t{2} : uint8_t{3},
                      .nocapture_args = {1, 2},
                  });
              const uint32_t op_and_mask =
                  (static_cast<uint32_t>(cmp_op) & 0xFFFFU) | (mask << 16U);
              const std::array<SsaValueId, 3> args{
                  b.ConstI32(static_cast<int32_t>(op_and_mask)), lhs.bits,
                  rhs.bits};
              return b.CallCold(sp, args);
            };
            auto runtime_compare = [&] { return runtime_compare_op(compare); };
            auto runtime_compare_pos = [&] {
              return runtime_compare_op(BO::kLike);
            };
            SsaValueId like_len = kInvalidSsaValue;
            SsaValueId like_err = kInvalidSsaValue;
            if (inline_like_desc && literal_like(program, inst)) {
              if (const auto it = a.derived.find(LambScalar::DerivedUseKey(
                      DK::kLikeDesc, program.code[inst.rhs].lhs));
                  it != a.derived.end()) {
                like_len = it->second.w0;
                like_err = it->second.w1;
              }
            }
            const bool direct_slice_cmp =
                program.code[inst.lhs].type == VT::kBytes ||
                (inline_str_cmp && !LambScalar::IsLike(compare));
            const SsaValueId result = EmitIfElse1(
                b, active, "compare_text", SsaType::I64(),
                [&]() -> SsaValueId {
                  if (direct_slice_cmp) {
                    const auto& ri = program.code[inst.rhs];
                    if (a.opt != nullptr && inst.kind == LK::kBinary &&
                        (compare == BO::kEquals || compare == BO::kNotEquals) &&
                        ri.kind == LK::kImm &&
                        ClassifySliceLen(ri.rhs) != SliceLenClass::kLong &&
                        LambScalar::SliceInput(ri.type)) {
                      return EmitFixedLenBytesEq(
                          EmitSliceView(lhs.bits, (mask & 1U) != 0U),
                          program.ImmText(ri), compare == BO::kNotEquals);
                    }
                    SsaValueId cmp_lhs = lhs.bits;
                    SsaValueId cmp_rhs = rhs.bits;
                    SsaValueId lhs_ext = kInvalidSsaValue;
                    SsaValueId rhs_ext = kInvalidSsaValue;
                    uint32_t cmp_mask = mask;
                    auto try_hdr = [&](uint32_t operand, uint32_t bit,
                                       SsaValueId& ptr, SsaValueId& ext_base) {
                      if ((cmp_mask & bit) != 0U &&
                          program.code[operand].kind == LK::kFrameSlot) {
                        if (const auto it =
                                a.derived.find(LambScalar::DerivedUseKey(
                                    DK::kSliceHeader8,
                                    program.code[operand].lhs));
                            it != a.derived.end()) {
                          ptr = it->second.w0;
                          ext_base = it->second.w1;
                          cmp_mask &= ~bit;
                        }
                      }
                    };
                    try_hdr(inst.lhs, 1U, cmp_lhs, lhs_ext);
                    try_hdr(inst.rhs, 2U, cmp_rhs, rhs_ext);
                    if (cmp_mask == 0U) {
                      return EmitStringSliceComparison(
                          compare, cmp_lhs, cmp_rhs, lhs_ext, rhs_ext);
                    }
                    return EmitBytesComparison(
                        compare, EmitSliceView(lhs.bits, (mask & 1U) != 0U),
                        EmitSliceView(rhs.bits, (mask & 2U) != 0U));
                  }
                  if (like_len == kInvalidSsaValue) return runtime_compare();
                  auto run_like = [&]() -> SsaValueId {
                    const SsaValueId like_kind =
                        b.And(b.LShr(like_err, b.ConstI64(kLikeDescKindShift)),
                              b.ConstI64(3));
                    return EmitIfElse1(
                        b, b.ICmp(SsaCmpPred::kEq, like_len, b.ConstI64(-1)),
                        "like.rt", SsaType::I64(), runtime_compare,
                        [&]() -> SsaValueId {
                          const SsaSliceView text =
                              EmitSliceView(lhs.bits, (mask & 1U) != 0U);
                          const SsaSliceView pattern =
                              EmitSliceView(rhs.bits, (mask & 2U) != 0U);
                          const SsaValueId kh = EmitIfElse1(
                              b,
                              b.ICmp(SsaCmpPred::kEq, like_kind,
                                     b.ConstI64(kLikeDescKindSuffix)),
                              "like.suf", SsaType::I64(),
                              [&] {
                                const SsaValueId suf_d =
                                    b.Gep(pattern.data,
                                          b.Sub(pattern.length, like_len), 1);
                                return EmitAffixMatch(text, {like_len, suf_d},
                                                      true);
                              },
                              [&] {
                                return EmitIfElse1(
                                    b,
                                    b.ICmp(SsaCmpPred::kEq, like_kind,
                                           b.ConstI64(kLikeDescKindContains)),
                                    "like.cnt", SsaType::I64(),
                                    [&] {
                                      auto byte = [&](int64_t sh) {
                                        return b.And(
                                            b.LShr(like_err, b.ConstI64(sh)),
                                            b.ConstI64(0xFF));
                                      };
                                      const SsaValueId b0 = byte(16);
                                      const SsaValueId b1 = byte(24);
                                      const SsaValueId od = byte(32);
                                      const SsaValueId is_ascii = b.ICmp(
                                          SsaCmpPred::kNe,
                                          b.And(like_err,
                                                b.ConstI64(
                                                    kLikeDescAsciiLiteral)),
                                          z64);
                                      return EmitIfElse1(
                                          b, is_ascii, "like.cnt.a",
                                          SsaType::I64(),
                                          [&] {
                                            const SsaValueId lo = b.LShr(
                                                like_err,
                                                b.ConstI64(
                                                    kLikeDescContainsOffShift));
                                            const auto [fast, na] =
                                                EmitContainsExactMatch(
                                                    text,
                                                    {like_len,
                                                     b.Gep(pattern.data, lo,
                                                           1)},
                                                    b0, b1, od);
                                            return EmitIfElse1(
                                                b, na, "like.cnt.u8",
                                                SsaType::I64(),
                                                runtime_compare_pos,
                                                [&] { return fast; });
                                          },
                                          [&] {
                                            const SsaValueId cand =
                                                EmitRare2ByteContainsPrefilter(
                                                    text, b0, b1, od, like_len);
                                            return EmitIfElse1(
                                                b,
                                                b.ICmp(SsaCmpPred::kNe, cand,
                                                       z64),
                                                "like.cnt.ex", SsaType::I64(),
                                                runtime_compare_pos,
                                                [&] { return z64; });
                                          });
                                    },
                                    [&] {
                                      return EmitIfElse1(
                                          b,
                                          b.ICmp(
                                              SsaCmpPred::kEq, like_kind,
                                              b.ConstI64(kLikeDescKindAffix)),
                                          "like.aff", SsaType::I64(),
                                          [&] {
                                            const SsaValueId hlen =
                                                b.And(like_len,
                                                      b.ConstI64(0xFFFFFFFFLL));
                                            const SsaValueId tlen = b.LShr(
                                                like_len, b.ConstI64(32));
                                            const SsaValueId both = EmitIfElse1(
                                                b,
                                                b.ICmp(SsaCmpPred::kUGe,
                                                       text.length,
                                                       b.Add(hlen, tlen)),
                                                "like.aff.ht", SsaType::I64(),
                                                [&] {
                                                  const SsaValueId hh =
                                                      EmitAffixMatch(
                                                          text,
                                                          {hlen, pattern.data},
                                                          false);
                                                  return EmitIfElse1(
                                                      b,
                                                      b.ICmp(SsaCmpPred::kNe,
                                                             hh, z64),
                                                      "like.aff.t",
                                                      SsaType::I64(),
                                                      [&] {
                                                        return EmitAffixMatch(
                                                            text,
                                                            {tlen,
                                                             b.Gep(
                                                                 pattern.data,
                                                                 b.Sub(
                                                                     pattern
                                                                         .length,
                                                                     tlen),
                                                                 1)},
                                                            true);
                                                      },
                                                      [&] { return z64; });
                                                },
                                                [&] { return z64; });
                                            const SsaValueId has_int = b.ICmp(
                                                SsaCmpPred::kNe,
                                                b.And(
                                                    like_err,
                                                    b.ConstI64(
                                                        kLikeDescAffixHasInterior)),
                                                z64);
                                            return EmitIfElse1(
                                                b,
                                                Band(b.ICmp(SsaCmpPred::kNe,
                                                            both, z64),
                                                     has_int),
                                                "like.aff.int", SsaType::I64(),
                                                runtime_compare_pos,
                                                [&] { return both; });
                                          },
                                          [&] {
                                            return EmitAffixMatch(
                                                text, {like_len, pattern.data},
                                                false,
                                                b.ICmp(SsaCmpPred::kEq,
                                                       like_len,
                                                       pattern.length));
                                          });
                                    });
                              });
                          return compare == BO::kNotLike
                                     ? Sel(b.ICmp(SsaCmpPred::kULt, kh,
                                                  b.ConstI64(2)),
                                           b.Xor(kh, b.ConstI64(1)), kh)
                                     : kh;
                        });
                  };
                  if (derived_err_free) return run_like();
                  const SsaValueId let = b.And(like_err, b.ConstI64(3));
                  return EmitIfElse1(
                      b, b.ICmp(SsaCmpPred::kNe, let, z64), "like.err",
                      SsaType::I64(),
                      [&] {
                        return Sel(
                            b.ICmp(SsaCmpPred::kEq, let,
                                   b.ConstI64(LambScalar::kDerivedErrSql)),
                            b.ConstI64(3), b.ConstI64(2));
                      },
                      run_like, SsaBranchHint::kUnlikely);
                },
                [&] { return z64; });
            if (direct_slice_cmp) {
              failed = child_failed;
            } else {
              const bool total =
                  IsComparison(compare) && !LambScalar::IsLike(compare);
              note_runtime_failure(
                  total ? b.ICmp(SsaCmpPred::kULt, b.ConstI64(1), result)
                        : b.ICmp(SsaCmpPred::kEq, result, b.ConstI64(2)));
              failed = total ? child_failed
                             : Bor(child_failed, b.ICmp(SsaCmpPred::kEq, result,
                                                        b.ConstI64(3)));
            }
            value =
                distinct
                    ? EmitDistinct(
                          inst.op, lhs, rhs,
                          b.ICmp(SsaCmpPred::kEq, result, b.ConstI64(1)))
                    : SsaExprLane{b.And(result, b.ConstI64(1)), missing, false};
            break;
          }
          if (inst.op == BO::kShiftLeft || inst.op == BO::kShiftRight) {
            const SsaValueId cf =
                Bor(values[inst.lhs].failed, values[inst.rhs].failed);
            const auto sh = const_shift_width(inst.rhs);
            const ScalarInstFacts* sh_sf =
                (a.opt != nullptr && id < a.opt->facts.size())
                    ? &a.opt->facts[id]
                    : nullptr;
            if (sh.has_value() ||
                (sh_sf != nullptr && sh_sf->unchecked != FS::kNone)) {
              const SsaValueId amt = sh.has_value()
                                         ? b.ConstI64(static_cast<int64_t>(*sh))
                                         : b.And(rhs.bits, b.ConstI64(63));
              value = {inst.op == BO::kShiftLeft ? b.Shl(lhs.bits, amt)
                                                 : b.LShr(lhs.bits, amt),
                       Bor(lhs.is_null, rhs.is_null), false};
              failed = cf;
              break;
            }
          }
          if (inst.op == BO::kModulo &&
              apply_div_mod_magic(
                  true, inst.lhs, inst.rhs, lhs, rhs,
                  Bor(values[inst.lhs].failed, values[inst.rhs].failed))) {
            break;
          }
          const bool floating =
              inst.type == VT::kDouble || lhs.is_double || rhs.is_double;
          const ScalarInstFacts* sf =
              (a.opt != nullptr && id < a.opt->facts.size()) ? &a.opt->facts[id]
                                                             : nullptr;
          const bool root_nn = program.MaskOf(static_cast<uint32_t>(id)) ==
                                   LambScalar::kRootMask &&
                               IsConstFalse(b.Program(), lhs.is_null) &&
                               IsConstFalse(b.Program(), rhs.is_null);
          bool handled_arith = false;
          if (!floating && (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                            inst.op == BO::kMultiply)) {
            std::optional<Proven<IntRange>> proven;
            if (root_nn && values[inst.lhs].range.has_value() &&
                values[inst.rhs].range.has_value()) {
              const IntRange& lr = values[inst.lhs].range->value;
              const IntRange& rr = values[inst.rhs].range->value;
              const CheckedIntRange cr =
                  inst.op == BO::kAdd        ? IntRange::Add(lr, rr)
                  : inst.op == BO::kSubtract ? IntRange::Sub(lr, rr)
                                             : IntRange::Mul(lr, rr);
              if (cr.overflow_free && !cr.is_empty) {
                proven = Proven<IntRange>{IntRange::FromChecked(cr)};
              }
            }
            if (proven.has_value() ||
                (sf != nullptr && sf->unchecked != FS::kNone)) {
              const SsaCheckMode cm =
                  root_nn ? SsaCheckMode::kNsw : SsaCheckMode::kWrap;
              const SsaValueId res =
                  inst.op == BO::kAdd        ? b.Add(lhs.bits, rhs.bits, cm)
                  : inst.op == BO::kSubtract ? b.Sub(lhs.bits, rhs.bits, cm)
                                             : b.Mul(lhs.bits, rhs.bits, cm);
              value = {res, Bor(lhs.is_null, rhs.is_null), false};
              range = proven;
              handled_arith = true;
              if (inst.type == VT::kDate &&
                  ((proven.has_value() &&
                    proven->value.Within(kDateMinDays, kDateMaxDays)) ||
                   (sf != nullptr && sf->date_range_check_free != FS::kNone))) {
                date_in_range = true;
              }
            }
          }
          if (!handled_arith) {
            const bool dbl_unchk =
                floating && sf != nullptr && sf->unchecked != FS::kNone;
            value = floating ? EmitBinaryDouble(inst.op, lhs, rhs, dbl_unchk,
                                                &failed)
                             : EmitBinaryInt(inst.op, lhs, rhs, {}, &failed);
          }
          if (inst.type == VT::kDate && !date_in_range) {
            const SsaValueId outside =
                EmitOutside(value.bits, kDateMinDays, kDateMaxDays);
            failed = Bor(failed, Band(Bnot(value.is_null), outside));
          }
          SsaValueId right_error = values[inst.rhs].failed;
          if (LambScalar::IsLogical(inst.op)) {
            const SsaValueId act =
                Bor(lhs.is_null, inst.op == BO::kAnd
                                     ? b.ICmp(SsaCmpPred::kNe, lhs.bits, z64)
                                     : b.ICmp(SsaCmpPred::kEq, lhs.bits, z64));
            right_error = Band(act, right_error);
          }
          failed = Bor(failed, Bor(values[inst.lhs].failed, right_error));
          break;
        }
      }

      if (value.bits != kInvalidSsaValue &&
          b.Program().insts[value.bits].type.kind == SsaScalarKind::kF64) {
        value.bits = b.BitCast(value.bits, SsaType::I64());
      }
      if (inst.kind == LK::kNullIf) apply_nullif();
      if (inst.type == VT::kDate) {
        const ScalarInstFacts* sf =
            (a.opt != nullptr && id < a.opt->facts.size()) ? &a.opt->facts[id]
                                                           : nullptr;
        const bool skip_clamp =
            date_in_range ||
            (sf != nullptr && sf->date_clamp_redundant != FS::kNone);
        if (!skip_clamp) {
          const SsaValueId lo = b.ConstI64(kDateMinDays);
          const SsaValueId hi = b.ConstI64(kDateMaxDays);
          value.bits = Sel(
              b.ICmp(SsaCmpPred::kSLt, value.bits, lo), lo,
              Sel(b.ICmp(SsaCmpPred::kSGt, value.bits, hi), hi, value.bits));
        }
        if (IsConstFalse(b.Program(), value.is_null) && !range.has_value()) {
          range =
              Proven<IntRange>{IntRange::Bounded(kDateMinDays, kDateMaxDays)};
        }
      } else if (IsConstFalse(b.Program(), value.is_null) &&
                 !range.has_value()) {
        if (inst.kind == LK::kImm && inst.type == VT::kInt64) {
          range = Proven<IntRange>{
              IntRange::Singleton(program.imm_words[inst.lhs])};
        } else if (inst.kind == LK::kCallBuiltin &&
                   inst.builtin == SF::kBitCount) {
          range = Proven<IntRange>{IntRange::Bounded(0, 64)};
        }
      }
      note_uncaught(id, failed);
      values.push_back({value, failed, dec, range});
    }

    if (!a.hoist.empty()) return values;
    SsaValueId sql_failed = bfalse;
    if (program.outputs.empty()) {
      sql_failed = values.back().failed;
    } else if (!a.only_roots.empty()) {
      for (const size_t ri : a.only_roots) {
        sql_failed = Bor(sql_failed, values[program.outputs[ri]].failed);
      }
    } else {
      for (const uint32_t root : program.outputs) {
        sql_failed = Bor(sql_failed, values[root].failed);
      }
    }
    const SsaValueId total_failed =
        Bor(Bor(runtime_failure, pure_replay), sql_failed);
    const SsaValueId row_failed = a.invalid_code != kInvalidSsaValue
                                      ? Bor(total_failed, a.invalid_code)
                                      : total_failed;
    if (a.err_io != nullptr && IsConstFalse(b.Program(), runtime_failure)) {
      *a.err_io = Bor(*a.err_io, row_failed);
      return values;
    }
    EmitBailIf(b, row_failed, bail_ret);
    return values;
  }

  std::vector<SsaExprVal> PrecomputeScalar(const LambScalar& program,
                                           SsaValueId literals,
                                           const StageOptResult* opt,
                                           span<const uint8_t> needed = {}) {
    auto mask = program.InvariantMask();
    if (!mask.empty() && !needed.empty()) {
      for (size_t id = 0; id < mask.size() && id < needed.size(); ++id) {
        if (needed[id] == 0U) mask[id] = 0U;
      }
    }
    if (mask.empty()) return {};
    const SsaDerivedMap empty_derived;
    return EvaluateScalar({.program = program,
                           .cols = {},
                           .literals = literals,
                           .derived = empty_derived,
                           .hoist = mask,
                           .opt = opt});
  }
};

// ---------------------------------------------------------------------------
// Slice 1 Helpers: Scalar HT Lookup & SoA Slot Updates in Pure LambSSA
// ---------------------------------------------------------------------------

SsaValueId EmitHtLookupScalarSsa(LambSsaBuilder& b,
                                 StageProgram::HtLayout layout,
                                 SsaValueId table, SsaValueId p0, SsaValueId p1,
                                 SsaValueId key, SsaValueId start_hash) {
  constexpr int64_t kEmpty = std::bit_cast<int64_t>(FlatAoS16Slot::kEmpty);
  const SsaValueId empty_v = b.ConstI64(kEmpty);
  using L = StageProgram::HtLayout;
  auto in_span = [&](const std::function<SsaValueId(SsaValueId)>& load_fn) {
    const SsaValueId slot = b.Sub(key, p0);
    return EmitIfElse1(
        b, b.ICmp(SsaCmpPred::kULe, slot, p1), "htp.in", SsaType::I64(),
        [&] { return load_fn(slot); }, [&] { return empty_v; });
  };
  switch (layout) {
    case L::kFlatAoS16: {
      static_assert(sizeof(FlatAoS16Slot) == 16 &&
                    offsetof(FlatAoS16Slot, key) == 0 &&
                    offsetof(FlatAoS16Slot, head) == 8);
      const std::array<SsaValueId, 2> inits{start_hash, empty_v};
      auto wh = b.BeginWhile("htp.slot", inits);
      const SsaValueId pos = wh.carried[0];
      const SsaValueId slot_p = b.Gep(table, pos, 16);
      const SsaValueId head =
          b.Load(b.Gep(slot_p, b.ConstI64(8), 1), SsaType::I64(), 8);
      const std::array<SsaValueId, 2> miss_y{pos, empty_v};
      b.BreakIf(b.ICmp(SsaCmpPred::kEq, head, empty_v), miss_y);
      const SsaValueId skey = b.Load(slot_p, SsaType::I64(), 16);
      const std::array<SsaValueId, 2> hit_y{pos, head};
      b.BreakIf(b.ICmp(SsaCmpPred::kEq, skey, key), hit_y);
      const std::array<SsaValueId, 2> next{b.And(b.Add(pos, b.ConstI64(1)), p0),
                                           empty_v};
      return b.EndLoop(wh, next)[1];
    }
    case L::kDirectArray:
      return in_span([&](SsaValueId slot) {
        return b.SExt(b.LoadAt(table, slot, SsaType::I32(), alignof(uint32_t)),
                      SsaType::I64());
      });
    case L::kBitset:
      return in_span([&](SsaValueId slot) {
        return b.Select(b.LoadBit(table, slot, 1, /*maybe_absent=*/false,
                                  /*rotate=*/false),
                        b.ConstI64(0), empty_v);
      });
    case L::kSingleton:
      return b.Select(b.ICmp(SsaCmpPred::kEq, key, p0),
                      p1 != kInvalidSsaValue ? p1 : b.ConstI64(0), empty_v);
    case L::kSwiss16:
      return empty_v;
  }
  return empty_v;
}

SsaValueId EmitExtremeBetterSsa(LambSsaBuilder& b, JitStageAggKind kind,
                                SsaValueId a, SsaValueId cur) {
  if (kind == Agg::kMinInt64) return b.ICmp(SsaCmpPred::kSLt, a, cur);
  if (kind == Agg::kMaxInt64) return b.ICmp(SsaCmpPred::kSGt, a, cur);
  const SsaValueId af = b.BitCast(a, SsaType::F64());
  const SsaValueId bf = b.BitCast(cur, SsaType::F64());
  return kind == Agg::kMinDouble ? b.FCmp(SsaCmpPred::kOLt, af, bf)
                                 : b.FCmp(SsaCmpPred::kOGt, af, bf);
}

void EmitSoaCheckAndUpdateSsa(LambSsaBuilder& b, SsaValueId group,
                              const SoaAggSlot& sl, JitStageAggKind kind,
                              SsaValueId valid, SsaValueId raw, SsaValueId w0,
                              SsaValueId bail_ret) {
  const SsaValueId z64 = b.ConstI64(0);
  const SsaValueId one64 = b.ConstI64(1);
  auto word = [&](size_t w) {
    return b.Gep(group, b.ConstI64(static_cast<int64_t>(sl.off + w)), 8);
  };
  auto bump = [&](size_t w, SsaValueId delta) {
    const SsaValueId p = word(w);
    b.Store(p, b.Add(b.Load(p, SsaType::I64()), delta));
  };

  if (AggStateLayout::IsDoubleExtreme(kind)) {
    const SsaValueId nan = b.IsNaN(b.BitCast(raw, SsaType::F64()));
    EmitBailIf(b, valid != kInvalidSsaValue ? b.And(valid, nan) : nan,
               bail_ret);
  }
  if (sl.window_sum) {
    const SsaValueId bfalse = b.ConstBool(false);
    const std::array<SsaValueId, 6> zst{z64, z64, z64, bfalse, bfalse, bfalse};
    const SsaValueId keep =
        valid != kInvalidSsaValue ? valid : b.ConstBool(true);
    const auto st = b.ExactF64WinStep(raw, keep, w0, zst,
                                      /*two_limb=*/false, /*split_oow=*/false);
    EmitBailIf(b, st[5], bail_ret);
    const SsaValueId meta =
        b.Or(b.ZExt(st[3], SsaType::I64()),
             b.Select(st[4], b.ConstI64(int64_t{1} << 32U), z64));
    bump(0, st[0]);
    bump(1, st[1]);
    bump(2, st[2]);
    bump(3, meta);
    return;
  }
  if (sl.inline_sum) {
    auto do_add = [&] {
      const SsaValueId p = word(0);
      const auto [sum_bits, ok] =
          b.TwoSumAddPair(b.BitCast(b.Load(p, SsaType::I64()), SsaType::F64()),
                          b.BitCast(raw, SsaType::F64()));
      EmitBailIf(b, b.Not(ok), bail_ret);
      b.Store(p, sum_bits);
      bump(3, one64);
    };
    if (valid != kInvalidSsaValue) {
      EmitIfThen(b, valid, "fg.sa", do_add, SsaBranchHint::kLikely);
    } else {
      do_add();
    }
    return;
  }
  if (kind == Agg::kSumInt64) {
    const SsaValueId p = word(0);
    const SsaValueId add_v =
        b.SExt(valid != kInvalidSsaValue ? b.Select(valid, raw, z64) : raw,
               SsaType::I128());
    const SsaValueId sum =
        b.Add(b.Load(p, SsaType::I128(), alignof(int64_t)), add_v);
    b.Store(p, sum, alignof(int64_t));
  } else if (IsAggExtreme(kind)) {
    const SsaValueId p = word(0);
    const SsaValueId cur = b.Load(p, SsaType::I64());
    const SsaValueId take =
        b.Or(b.ICmp(SsaCmpPred::kEq, b.Load(word(1), SsaType::I64()), z64),
             EmitExtremeBetterSsa(b, kind, raw, cur));
    b.Store(p, b.Select(valid != kInvalidSsaValue ? b.And(valid, take) : take,
                        raw, cur));
  }
  bump(sl.count_word,
       valid != kInvalidSsaValue ? b.ZExt(valid, SsaType::I64()) : one64);
}

}  // namespace

// ---------------------------------------------------------------------------
// Slice 1: Unified LambSSA Fused Star-Join + Grouped-Agg SoA Builder
// ---------------------------------------------------------------------------

LambSsaProgram BuildFusedGroupAggSsa(
    span<const LambScalar* const> programs,
    LambScalar::DecimalInputs decimal_inputs, const StageProgram& stage_ir,
    bool use_opt_facts, bool wp_all_unchecked,
    span<const StageOptResult> precomputed_proj_opts,
    span<const StageAggBinding> reduce_aggs,
    const StageGroupedConfig& grouped) {
  using FgDesc = JitInt64Kernels::Impl::FusedGroupAggDesc;
  using FgMiss = JitInt64Kernels::Impl::FusedMissDesc;
  using FgTab = JitInt64Kernels::Impl::FusedTableDesc;
  using StRt = JitInt64Kernels::StarProbeStepRuntime;

  std::vector<JitGroupAggSpec> fg_specs;
  fg_specs.reserve(reduce_aggs.size());
  bool reduce_any_sum_double = false;
  for (const auto& ab : reduce_aggs) {
    fg_specs.push_back(ab.spec);
    if (ab.spec.kind == Agg::kSumDouble) reduce_any_sum_double = true;
  }

  std::vector<SoaAggSlot> fg_slots(fg_specs.size());
  const size_t fg_stride =
      BuildSoaAggSlots(
          fg_specs.size(), [&](size_t a) -> const auto& { return fg_specs[a]; },
          grouped.inline_mask, fg_slots.data())
          .stride;

  auto has_call = [](const LambScalar* program) {
    if (program == nullptr) return false;
    for (size_t i = 0; i < program->code.size(); ++i) {
      const auto& inst = program->code[i];
      if ((inst.kind == LK::kCallBuiltin &&
           !program->IsInlineBuiltin(static_cast<uint32_t>(i))) ||
          inst.kind == LK::kInSet || inst.type == VT::kNumeric ||
          LambScalar::SliceInput(inst.type)) {
        return true;
      }
    }
    return false;
  };
  const bool any_call = std::any_of(programs.begin(), programs.end(), has_call);

  size_t total_in_sets = 0;
  size_t total_likes = 0;
  size_t total_div_magic = 0;
  size_t total_str_cmps = 0;
  size_t total_in_cols = 0;
  size_t total_frame_slots = 0;
  size_t total_masks_or_selects = 0;
  for (const LambScalar* p : programs) {
    if (p == nullptr) continue;
    std::unordered_set<uint32_t> seen_cols;
    std::unordered_set<uint32_t> seen_slots;
    for (const auto& inst : p->code) {
      if (inst.kind == LK::kInput) {
        seen_cols.insert(inst.lhs);
      } else if (inst.kind == LK::kFrameSlot) {
        seen_slots.insert(inst.lhs);
      } else if (inst.kind == LK::kMask || inst.kind == LK::kSelect) {
        ++total_masks_or_selects;
      } else if (inst.kind == LK::kDerivedFrame) {
        if (inst.GetDerivedKind() == DK::kInSetDesc) ++total_in_sets;
        if (inst.GetDerivedKind() == DK::kLikeDesc) ++total_likes;
        if (inst.GetDerivedKind() == DK::kDivMagicI64) ++total_div_magic;
      } else if (inst.kind == LK::kBinary &&
                 p->code[inst.lhs].type == VT::kVarChar &&
                 IsComparison(inst.op) && !LambScalar::IsLike(inst.op)) {
        ++total_str_cmps;
      }
    }
    total_in_cols += seen_cols.size();
    total_frame_slots += seen_slots.size();
  }

  const bool fg_assume_nn = grouped.assume_nonnull;
  const bool fg_defer_expr_stage =
      grouped.is_dense && !grouped.keys.empty() &&
      ((grouped.star_steps.empty() &&
        (fg_assume_nn || !grouped.keys[0].nullable) &&
        (reduce_any_sum_double || total_div_magic >= 2U ||
         total_in_cols >= 3U || total_frame_slots >= 3U ||
         (total_masks_or_selects > 0U &&
          total_in_cols + total_frame_slots >= 3U))) ||
       (!grouped.star_steps.empty() && reduce_any_sum_double));
  std::vector<uint8_t> fg_defer_expr(programs.size(), 0U);
  if (fg_defer_expr_stage) {
    for (size_t i = 0; i < programs.size(); ++i) {
      const bool is_key_expr = std::ranges::any_of(
          grouped.keys, [i](const auto& kb) { return kb.expr_index == i; });
      if (!is_key_expr && !programs[i]->NeedsArena()) fg_defer_expr[i] = 1U;
    }
  }

  std::vector<StageOptResult> proj_opts;
  if (use_opt_facts) {
    if (precomputed_proj_opts.size() == programs.size()) {
      proj_opts.assign(precomputed_proj_opts.begin(),
                       precomputed_proj_opts.end());
    } else {
      StageOptResult unused_flt;
      AnalyzeStageFrames(nullptr, programs, /*packed=*/false, {}, {}, {},
                         wp_all_unchecked, &unused_flt, &proj_opts);
    }
  }

  LambSsaBuilder b(grouped.sym_name, SsaType::I64(),
                   "tinylamb.group_agg_fused");
  b.Program().is_explicit_simd = true;
  b.Program().disable_loop_vec = true;
  if (!any_call) {
    b.Program().fn_mem_mode = 2U;  // ModRef / ModRef / NoModRef
    b.Program().no_sync_no_free = true;
  }

  const uint8_t in_a = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t scr_a = b.AddAliasDomain("scr", /*readonly=*/false);
  const uint8_t miss_a = b.AddAliasDomain("miss", /*readonly=*/false);
  const uint8_t cnt_a = b.AddAliasDomain("star_cnt", /*readonly=*/false);

  // Omit `deref_bytes` on fg_desc so LICM does not speculatively hoist cold
  // `miss`/`table`/`agg` descriptor loads across the fused row loop.
  const SsaValueId fg_desc = b.AddParam({.name = "fg_desc",
                                         .type = SsaType::Ptr(in_a),
                                         .align = alignof(FgDesc),
                                         .deref_bytes = 0,
                                         .nonnull = true,
                                         .noalias = false,
                                         .readonly = true,
                                         .nocapture = true});
  const SsaValueId soa_buf = b.AddParam(
      {.name = "soa_buf",
       .type = SsaType::Ptr(scr_a),
       .align = 64,
       .deref_bytes = static_cast<uint32_t>(fg_specs.size() * sizeof(uint64_t)),
       .nonnull = true,
       .noalias = true,
       .readonly = false,
       .nocapture = true});
  const SsaValueId count_arg =
      b.AddParam({.name = "count", .type = SsaType::I64(), .no_undef = true});

  const SsaValueId z64 = b.ConstI64(0);
  const SsaValueId one64 = b.ConstI64(1);
  const SsaValueId bfalse = b.ConstBool(false);
  const SsaValueId btrue = b.ConstBool(true);
  const SsaValueId u32_max =
      b.ConstI(SsaType::U32(), static_cast<int64_t>(UINT32_MAX));

  EmitBailIf(b, b.ICmp(SsaCmpPred::kEq, count_arg, z64), z64);

  SsaExprEnv env{.b = b};
  env.in_alias = in_a;
  env.arena_val = b.ConstNullPtr();
  env.bail_ret = z64;
  env.defer_div_magic = total_div_magic >= 2U;
  env.inline_like_desc = total_likes <= 1U && programs.size() <= 1U;
  env.inline_str_cmp = total_str_cmps <= 2U;
  env.is_any_agg = true;
  env.use_opt_facts = use_opt_facts;
  env.total_in_sets = total_in_sets;

  auto fg_ptr = [&](size_t off, uint8_t alias = 0) {
    return b.DescLoad(fg_desc, static_cast<uint32_t>(off),
                      SsaType::Ptr(alias != 0 ? alias : in_a));
  };
  auto ld_in = [&](SsaValueId base, size_t off, SsaType ty) {
    return b.DescLoad(base, static_cast<uint32_t>(off), ty);
  };
  auto ld_arr_ptr = [&](size_t arr_off, size_t idx) {
    return b.LoadAt(fg_ptr(arr_off), b.ConstI64(static_cast<int64_t>(idx)),
                    SsaType::Ptr(in_a));
  };
  auto frame_decimals = [&](size_t frame) {
    return FrameDecSpan(decimal_inputs, frame);
  };

  // Load non-deferred expression bindings once in entry.
  bool any_er = false;
  bool any_el = false;
  for (size_t i = 0; i < programs.size(); ++i) {
    if (fg_defer_expr[i] != 0U) continue;
    const auto req = programs[i]->RequiredBindings();
    any_er |= req.row;
    any_el |= req.query;
  }
  const SsaValueId expr_in_arr =
      any_er ? fg_ptr(offsetof(FgDesc, expr_inputs)) : kInvalidSsaValue;
  const SsaValueId expr_lit_arr =
      any_el ? fg_ptr(offsetof(FgDesc, expr_literals)) : kInvalidSsaValue;

  struct ExprFrame {
    std::vector<SsaInputBinding> cols;
    SsaValueId literals{kInvalidSsaValue};
    SsaDerivedMap derived;
    std::vector<SsaValueId> imm_str_globals;
    std::vector<SsaHoistedNumLit> hoisted_num_lits;
    std::vector<SsaExprVal> precomputed;
  };
  std::vector<ExprFrame> frames(programs.size());
  for (size_t i = 0; i < programs.size(); ++i) {
    frames[i].imm_str_globals = env.InitImmStrGlobals(*programs[i]);
    if (fg_defer_expr[i] != 0U) continue;
    const auto req = programs[i]->RequiredBindings();
    if (req.row) {
      const SsaValueId ei = b.LoadAt(
          expr_in_arr, b.ConstI64(static_cast<int64_t>(i)), SsaType::Ptr(in_a));
      frames[i].cols = env.LoadInputs(*programs[i], ei, {}, frame_decimals(i),
                                      /*defer_in_ptrs=*/true, fg_assume_nn);
    }
    if (req.query) {
      frames[i].literals =
          b.LoadAt(expr_lit_arr, b.ConstI64(static_cast<int64_t>(i)),
                   SsaType::Ptr(in_a));
      frames[i].hoisted_num_lits =
          env.InitHoistedNumLits(*programs[i], frames[i].literals);
      frames[i].derived = env.InitDerived(*programs[i], frames[i].literals);
    }
    frames[i].precomputed =
        env.PrecomputeScalar(*programs[i], frames[i].literals,
                             use_opt_facts ? &proj_opts[i] : nullptr);
  }

  const size_t ng = grouped.keys.size();
  const size_t k_star = grouped.star_steps.size();
  const SsaValueId sel_ptr = fg_ptr(offsetof(FgDesc, selection));

  bool fg_any_expr_dec64 = false;
  for (size_t a = 0; a < fg_specs.size(); ++a) {
    fg_any_expr_dec64 |=
        (reduce_aggs[a].expr_index != StageAggBinding::kDirectInput &&
         IsDec64SumSpec(fg_specs[a]));
  }
  const SsaValueId dec64_lim_minus_1 =
      fg_any_expr_dec64
          ? EmitConstI128(b, Pow10U128(kDecimal64MaxPrecision) - 1U)
          : kInvalidSsaValue;
  const SsaValueId dec64_span_2x =
      fg_any_expr_dec64
          ? EmitConstI128(b, (Pow10U128(kDecimal64MaxPrecision) - 1U) * 2U + 1U)
          : kInvalidSsaValue;

  SsaValueId star_hit_buf = kInvalidSsaValue;
  SsaValueId star_nrej_buf = kInvalidSsaValue;
  if (k_star > 0U) {
    star_hit_buf =
        b.AllocaScratch(SsaType::I64(), static_cast<uint32_t>(k_star), cnt_a);
    for (size_t s = 0; s < k_star; ++s) {
      b.StoreAt(star_hit_buf, b.ConstI64(static_cast<int64_t>(s)), z64);
    }
    if (!fg_assume_nn) {
      star_nrej_buf =
          b.AllocaScratch(SsaType::I64(), static_cast<uint32_t>(k_star), cnt_a);
      for (size_t s = 0; s < k_star; ++s) {
        b.StoreAt(star_nrej_buf, b.ConstI64(static_cast<int64_t>(s)), z64);
      }
    }
  }

  auto get_dk_v = [&](size_t k) {
    return ld_arr_ptr(offsetof(FgDesc, direct_key_vals), k);
  };
  auto get_dk_n = [&](size_t k) -> SsaValueId {
    return (fg_assume_nn || !grouped.keys[k].nullable)
               ? kInvalidSsaValue
               : ld_arr_ptr(offsetof(FgDesc, direct_key_nulls), k);
  };

  const bool fg_dense_nn = k_star == 0U && grouped.is_dense &&
                           (fg_assume_nn || !grouped.keys[0].nullable);
  const bool fg_hoist_dense = fg_dense_nn && total_div_magic < 2U;
  const SsaValueId fg_td_init =
      (k_star == 0U && (!grouped.is_dense || fg_hoist_dense))
          ? fg_ptr(offsetof(FgDesc, table))
          : kInvalidSsaValue;
  const SsaValueId fg_td =
      (fg_hoist_dense && reduce_any_sum_double) ? kInvalidSsaValue : fg_td_init;
  std::vector<SsaValueId> fg_dk_v(ng, kInvalidSsaValue);
  std::vector<SsaValueId> fg_dk_n(ng, kInvalidSsaValue);
  if (fg_hoist_dense) {
    for (size_t k = 0; k < ng; ++k) {
      if (grouped.keys[k].expr_index ==
          JitInt64Kernels::StageGroupKeyBinding::kDirectInput) {
        fg_dk_v[k] = get_dk_v(k);
        fg_dk_n[k] = get_dk_n(k);
      }
    }
  }
  const SsaValueId fg_dense_base =
      fg_hoist_dense
          ? ld_in(fg_td_init, offsetof(FgTab, dense_base), SsaType::I64())
          : kInvalidSsaValue;
  const SsaValueId fg_dense_span =
      fg_hoist_dense
          ? ld_in(fg_td_init, offsetof(FgTab, dense_span), SsaType::I64())
          : kInvalidSsaValue;

  auto read_bm_null = [&](SsaValueId bm, SsaValueId r) -> SsaValueId {
    return bm == kInvalidSsaValue
               ? bfalse
               : b.LoadBit(bm, r, 1, /*maybe_absent=*/true, /*rotate=*/false);
  };
  auto root_id_of = [&](uint32_t eidx, uint32_t ridx) -> uint32_t {
    const LambScalar& ep = *programs[eidx];
    return ep.outputs.empty() ? static_cast<uint32_t>(ep.code.size() - 1U)
                              : ep.outputs[ridx];
  };

  std::vector<StageProgram::Op> fg_ops;
  const bool has_deferred_fg_proj =
      fg_defer_expr_stage &&
      std::ranges::any_of(fg_defer_expr, [](uint8_t v) { return v != 0U; });
  if (k_star > 0U || has_deferred_fg_proj) {
    fg_ops.reserve(k_star + stage_ir.ops.size());
    for (size_t s = 0; s < k_star; ++s) {
      fg_ops.push_back(StageProgram::Op{
          .kind = StageProgram::OpKind::kHtProbe,
          .scalar_id = static_cast<uint32_t>(s),
          .aux = static_cast<uint32_t>(grouped.star_steps[s].layout),
      });
    }
    std::vector<StageProgram::Op> deferred_proj;
    bool saw_upsert = false;
    for (const auto& op : stage_ir.ops) {
      if (has_deferred_fg_proj && !saw_upsert &&
          op.kind == StageProgram::OpKind::kProject &&
          op.scalar_id < fg_defer_expr.size() &&
          fg_defer_expr[op.scalar_id] != 0U) {
        deferred_proj.push_back(op);
        continue;
      }
      fg_ops.push_back(op);
      if (op.kind == StageProgram::OpKind::kHtUpsertHit) {
        saw_upsert = true;
        fg_ops.insert(fg_ops.end(), deferred_proj.begin(), deferred_proj.end());
        deferred_proj.clear();
      }
    }
    fg_ops.insert(fg_ops.end(), deferred_proj.begin(), deferred_proj.end());
  }
  const span<const StageProgram::Op> ops =
      !fg_ops.empty() ? span<const StageProgram::Op>{fg_ops}
                      : span<const StageProgram::Op>{stage_ir.ops};

  auto bump_counter = [&](SsaValueId buf, size_t s) {
    const SsaValueId idx = b.ConstI64(static_cast<int64_t>(s));
    b.StoreAt(buf, idx, b.Add(b.LoadAt(buf, idx, SsaType::I64()), one64));
  };

  auto emit_fg_loop = [&](std::optional<bool> fixed_has_sel, std::string tag) {
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, std::move(tag), z64,
                          count_arg, {}, 1);
    // 1-shot while gives structured `continue` via BreakIf without loop
    // back-edges.
    auto row_w = b.BeginWhile("fg.row", {});
    const SsaValueId lane = lp.iv;
    const SsaValueId has_sel = fixed_has_sel.has_value()
                                   ? (*fixed_has_sel ? btrue : bfalse)
                                   : b.IsNotNullPtr(sel_ptr);
    const SsaValueId row =
        fixed_has_sel.has_value()
            ? (*fixed_has_sel ? b.ZExt(b.LoadAt(sel_ptr, lane, SsaType::U32()),
                                       SsaType::I64())
                              : lane)
            : EmitIfElse1(
                  b, has_sel, "fg.s", SsaType::I64(),
                  [&] {
                    return b.ZExt(b.LoadAt(sel_ptr, lane, SsaType::U32()),
                                  SsaType::I64());
                  },
                  [&] { return lane; });

    std::vector<SsaValueId> row_for_src(k_star + 1U, row);
    std::vector<SsaValueId> expr_col_rows;
    std::vector<std::vector<SsaExprVal>> evals(programs.size());
    std::vector<SsaValueId> keys;
    SsaValueId key_null_mask = kInvalidSsaValue;
    SsaValueId hash_v = kInvalidSsaValue;
    SsaValueId group_ptr = kInvalidSsaValue;

    for (const auto& op : ops) {
      switch (op.kind) {
        case StageProgram::OpKind::kHtProbe: {
          const size_t s = op.scalar_id;
          const auto& step = grouped.star_steps[s];
          const SsaValueId st_p =
              b.Gep(fg_ptr(offsetof(FgDesc, star_steps)),
                    b.ConstI64(static_cast<int64_t>(s * sizeof(StRt))), 1);
          const SsaValueId krow = row_for_src[step.key_source];
          SsaValueId key_is_null = bfalse;
          if (!fg_assume_nn && step.key_source == 0U) {
            key_is_null = env.Band(has_sel, b.ICmp(SsaCmpPred::kEq, krow,
                                                   b.ConstI64(kNullRowIndex)));
          }
          auto run_probe_body = [&]() -> SsaValueId {
            const SsaValueId key =
                b.LoadAt(ld_in(st_p, offsetof(StRt, keys), SsaType::Ptr(in_a)),
                         krow, SsaType::I64());
            const SsaValueId p0 =
                ld_in(st_p, offsetof(StRt, param0), SsaType::I64());
            const bool need_brow = !step.is_semi && !step.is_anti;
            using L = StageProgram::HtLayout;
            const SsaValueId tbl =
                step.layout != L::kSingleton
                    ? ld_in(st_p, offsetof(StRt, table_ptr), SsaType::Ptr(in_a))
                    : kInvalidSsaValue;
            const SsaValueId p1 =
                (step.layout == L::kDirectArray || step.layout == L::kBitset ||
                 (step.layout == L::kSingleton && need_brow))
                    ? ld_in(st_p, offsetof(StRt, param1), SsaType::I64())
                    : kInvalidSsaValue;
            const SsaValueId start = step.layout == L::kFlatAoS16
                                         ? b.And(b.HashInt64(key), p0)
                                         : kInvalidSsaValue;
            const SsaValueId head =
                EmitHtLookupScalarSsa(b, step.layout, tbl, p0, p1, key, start);
            const SsaValueId hit = b.ICmp(
                SsaCmpPred::kNe, head,
                b.ConstI64(std::bit_cast<int64_t>(FlatAoS16Slot::kEmpty)));
            const SsaValueId pass = step.is_anti ? b.Not(hit) : hit;
            b.BreakIf(b.Not(pass));
            bump_counter(star_hit_buf, s);
            if (!need_brow) return z64;
            SsaValueId brow = b.Trunc(head, SsaType::U32());
            if (step.layout == L::kFlatAoS16) {
              static_assert(sizeof(LowProbe::Entry) == 16 &&
                            offsetof(LowProbe::Entry, row) == 0);
              const SsaValueId ents =
                  ld_in(st_p, offsetof(StRt, entries), SsaType::Ptr(in_a));
              brow = EmitIfElse1(
                  b, b.IsNotNullPtr(ents), "fg.spe", SsaType::U32(),
                  [&] {
                    return b.Trunc(
                        b.Load(b.Gep(ents, head, 16), SsaType::I64()),
                        SsaType::U32());
                  },
                  [&] { return b.ConstI(SsaType::U32(), 0); });
            }
            return b.ZExt(brow, SsaType::I64());
          };

          if (!fg_assume_nn && (step.key_source == 0U || step.key_nullable)) {
            if (step.key_nullable) {
              const SsaValueId bm_null = EmitIfElse1(
                  b, key_is_null, "fg.skc", SsaType::Bool(),
                  [&] { return btrue; },
                  [&] {
                    return read_bm_null(ld_in(st_p, offsetof(StRt, key_nulls),
                                              SsaType::Ptr(in_a)),
                                        krow);
                  },
                  SsaBranchHint::kUnlikely);
              key_is_null = bm_null;
            }
            if (!step.is_anti) {
              EmitIfThen(
                  b, key_is_null, "fg.snull",
                  [&] {
                    bump_counter(star_nrej_buf, s);
                    b.BreakIf(btrue);
                  },
                  SsaBranchHint::kUnlikely);
              const SsaValueId brow64 = run_probe_body();
              if (!step.is_semi) row_for_src[s + 1U] = brow64;
            } else {
              (void)EmitIfElse1(
                  b, key_is_null, "fg.snull", SsaType::I64(),
                  [&] {
                    bump_counter(star_nrej_buf, s);
                    bump_counter(star_hit_buf, s);
                    return z64;
                  },
                  run_probe_body, SsaBranchHint::kUnlikely);
            }
          } else {
            const SsaValueId brow64 = run_probe_body();
            if (!step.is_semi && !step.is_anti) row_for_src[s + 1U] = brow64;
          }
          break;
        }
        case StageProgram::OpKind::kProject: {
          const size_t e = op.scalar_id;
          if (e == 0U && k_star > 0U && !grouped.expr_col_sources.empty() &&
              expr_col_rows.empty()) {
            expr_col_rows.reserve(grouped.expr_col_sources.size());
            for (const uint8_t src : grouped.expr_col_sources) {
              expr_col_rows.push_back(row_for_src[src]);
            }
          }
          const auto& fr = frames[e];
          std::vector<SsaInputBinding> local_cols;
          SsaDerivedMap local_derived;
          SsaValueId lit_ptr = fr.literals;
          const bool is_def =
              e < fg_defer_expr.size() && fg_defer_expr[e] != 0U;
          if (is_def) {
            const auto req = programs[e]->RequiredBindings();
            if (req.row) {
              const SsaValueId ei =
                  ld_arr_ptr(offsetof(FgDesc, expr_inputs), e);
              local_cols =
                  env.LoadInputs(*programs[e], ei, {}, frame_decimals(e),
                                 /*defer_in_ptrs=*/true, fg_assume_nn);
            }
            if (req.query) {
              lit_ptr = ld_arr_ptr(offsetof(FgDesc, expr_literals), e);
              local_derived = env.InitDerived(*programs[e], lit_ptr);
            }
          }
          evals[e] = env.EvaluateScalar(
              {.program = *programs[e],
               .cols = is_def ? local_cols : fr.cols,
               .literals = lit_ptr,
               .derived = is_def ? local_derived : fr.derived,
               .imm_str_globals = fr.imm_str_globals,
               .hoisted_num_lits = fr.hoisted_num_lits,
               .physical = row,
               .cached = fr.precomputed,
               .assume_nonnull = fg_assume_nn,
               .opt = use_opt_facts ? &proj_opts[e] : nullptr,
               .col_rows = (k_star > 0U && e == 0U)
                               ? span<const SsaValueId>{expr_col_rows}
                               : span<const SsaValueId>{}});
          break;
        }
        case StageProgram::OpKind::kKeyPack: {
          keys.assign(ng, kInvalidSsaValue);
          SsaValueId nm = b.ConstI(SsaType::U16(), 0);
          for (size_t k = 0; k < ng; ++k) {
            const auto& kb = grouped.keys[k];
            SsaValueId bits = kInvalidSsaValue;
            SsaValueId is_null = bfalse;
            if (kb.expr_index !=
                JitInt64Kernels::StageGroupKeyBinding::kDirectInput) {
              const auto& ln =
                  evals[kb.expr_index][root_id_of(kb.expr_index, kb.root_index)]
                      .value;
              bits = ln.bits;
              is_null = ln.is_null;
            } else {
              const SsaValueId kr =
                  k_star > 0U ? row_for_src[kb.row_source] : row;
              const SsaValueId dkn =
                  fg_dk_n[k] != kInvalidSsaValue ? fg_dk_n[k] : get_dk_n(k);
              is_null = read_bm_null(dkn, kr);
              if (IsConstFalse(b.Program(), is_null)) {
                const SsaValueId dkv =
                    fg_dk_v[k] != kInvalidSsaValue ? fg_dk_v[k] : get_dk_v(k);
                bits = b.LoadAt(dkv, kr, SsaType::I64());
              } else {
                bits = EmitIfElse1(
                    b, is_null, "fg.dk", SsaType::I64(), [&] { return z64; },
                    [&] {
                      const SsaValueId dkv = fg_dk_v[k] != kInvalidSsaValue
                                                 ? fg_dk_v[k]
                                                 : get_dk_v(k);
                      return b.LoadAt(dkv, kr, SsaType::I64());
                    });
              }
            }
            if (kb.is_double) {
              const SsaValueId mag =
                  b.And(bits, b.ConstI64(0x7FFFFFFFFFFFFFFFLL));
              bits = b.Select(
                  b.ICmp(SsaCmpPred::kUGt, mag,
                         b.ConstI64(0x7FF0000000000000LL)),
                  b.ConstI64(std::bit_cast<int64_t>(kCanonicalNanHashBits)),
                  b.Select(b.ICmp(SsaCmpPred::kEq, mag, z64), z64, bits));
            }
            keys[k] = env.Sel(is_null, z64, bits);
            nm = b.Or(nm, env.Sel(is_null,
                                  b.ConstI(SsaType::U16(),
                                           static_cast<int64_t>(1U << k)),
                                  b.ConstI(SsaType::U16(), 0)));
          }
          key_null_mask = nm;
          break;
        }
        case StageProgram::OpKind::kHash: {
          if (grouped.is_dense) break;
          SsaValueId h =
              b.Xor(b.ConstI64(std::bit_cast<int64_t>(0x9E3779B97F4A7C15ULL)),
                    b.ZExt(key_null_mask, SsaType::I64()));
          for (const SsaValueId kv : keys) {
            h = b.HashCombine64(h, b.HashInt64(kv));
          }
          hash_v = b.HashInt64(h);
          break;
        }
        case StageProgram::OpKind::kHtUpsertHit: {
          auto get_td = [&] {
            return fg_td != kInvalidSsaValue ? fg_td
                                             : fg_ptr(offsetof(FgDesc, table));
          };
          SsaValueId gid = kInvalidSsaValue;
          if (grouped.is_dense) {
            const SsaValueId k0 = keys[0];
            const SsaValueId is_n = b.ICmp(SsaCmpPred::kNe, key_null_mask,
                                           b.ConstI(SsaType::U16(), 0));
            auto dense_lookup = [&]() -> SsaValueId {
              const SsaValueId td = (fg_dense_base != kInvalidSsaValue &&
                                     fg_dense_span != kInvalidSsaValue)
                                        ? fg_td
                                        : get_td();
              const SsaValueId base =
                  fg_dense_base != kInvalidSsaValue
                      ? fg_dense_base
                      : ld_in(td, offsetof(FgTab, dense_base), SsaType::I64());
              const SsaValueId span_v =
                  fg_dense_span != kInvalidSsaValue
                      ? fg_dense_span
                      : ld_in(td, offsetof(FgTab, dense_span), SsaType::I64());
              const SsaValueId off = b.Sub(k0, base);
              return EmitIfElse1(
                  b, b.ICmp(SsaCmpPred::kULt, off, span_v), "fg.dr",
                  SsaType::U32(),
                  [&] {
                    const SsaValueId gtd =
                        td != kInvalidSsaValue ? td : get_td();
                    return b.LoadAt(ld_in(gtd, offsetof(FgTab, dense_gids),
                                          SsaType::Ptr(in_a)),
                                    off, SsaType::U32());
                  },
                  [&] { return u32_max; }, SsaBranchHint::kLikely);
            };
            gid =
                IsConstFalse(b.Program(), is_n)
                    ? dense_lookup()
                    : EmitIfElse1(
                          b, is_n, "fg.dn", SsaType::U32(),
                          [&] {
                            return b.Trunc(
                                ld_in(get_td(), offsetof(FgTab, dense_null_gid),
                                      SsaType::I64()),
                                SsaType::U32());
                          },
                          dense_lookup, SsaBranchHint::kUnlikely);
          } else {
            const SsaValueId td = get_td();
            const SsaValueId buckets =
                ld_in(td, offsetof(FgTab, buckets), SsaType::Ptr(in_a));
            const SsaValueId bmask =
                ld_in(td, offsetof(FgTab, bucket_mask), SsaType::I64());
            const SsaValueId salt =
                b.Trunc(b.LShr(hash_v, b.ConstI64(32)), SsaType::U16());
            const std::array<SsaValueId, 2> pinits{b.And(hash_v, bmask),
                                                   u32_max};
            auto pwh = b.BeginWhile("fg.p", pinits);
            const SsaValueId idx = pwh.carried[0];
            const SsaValueId ent = b.Gep(buckets, idx, 8);
            const SsaValueId ent_gid = b.Load(ent, SsaType::U32());
            const std::array<SsaValueId, 2> miss_y{idx, u32_max};
            b.BreakIf(b.ICmp(SsaCmpPred::kEq, ent_gid, u32_max), miss_y);
            const SsaValueId ent_salt =
                b.Load(b.Gep(ent, b.ConstI64(4), 1), SsaType::U16());
            EmitIfThen(
                b, b.ICmp(SsaCmpPred::kEq, ent_salt, salt), "fg.pk",
                [&] {
                  const SsaValueId skn =
                      ld_in(td, offsetof(FgTab, stored_key_nulls),
                            SsaType::Ptr(in_a));
                  const SsaValueId skv = ld_in(td, offsetof(FgTab, stored_keys),
                                               SsaType::Ptr(in_a));
                  const SsaValueId g64 = b.ZExt(ent_gid, SsaType::I64());
                  SsaValueId eq =
                      b.ICmp(SsaCmpPred::kEq,
                             b.LoadAt(skn, g64, SsaType::U16()), key_null_mask);
                  const SsaValueId kbase =
                      b.Mul(g64, b.ConstI64(static_cast<int64_t>(ng)));
                  for (size_t k = 0; k < ng; ++k) {
                    const SsaValueId sk = b.LoadAt(
                        skv, b.Add(kbase, b.ConstI64(static_cast<int64_t>(k))),
                        SsaType::I64());
                    eq = b.And(eq, b.ICmp(SsaCmpPred::kEq, sk, keys[k]));
                  }
                  const std::array<SsaValueId, 2> hit_y{idx, ent_gid};
                  b.BreakIf(eq, hit_y);
                },
                SsaBranchHint::kLikely);
            const std::array<SsaValueId, 2> pnext{
                b.And(b.Add(idx, one64), bmask), u32_max};
            gid = b.EndLoop(pwh, pnext)[1];
          }

          EmitIfThen(
              b, b.ICmp(SsaCmpPred::kEq, gid, u32_max), "fg.miss",
              [&] {
                const SsaValueId md = fg_ptr(offsetof(FgDesc, miss));
                EmitBailIf(b, b.IsNullPtr(md), z64);
                const SsaValueId mrows =
                    ld_in(md, offsetof(FgMiss, rows), SsaType::Ptr(miss_a));
                const SsaValueId mcnt =
                    ld_in(md, offsetof(FgMiss, count), SsaType::Ptr(miss_a));
                const SsaValueId mcap =
                    ld_in(md, offsetof(FgMiss, cap), SsaType::I64());
                EmitBailIf(b, b.Or(b.IsNullPtr(mrows), b.IsNullPtr(mcnt)), z64);
                const SsaValueId mc = b.Load(mcnt, SsaType::U32());
                const SsaValueId mc64 = b.ZExt(mc, SsaType::I64());
                EmitBailIf(b,
                           b.Or(b.ICmp(SsaCmpPred::kUGe, mc64, mcap),
                                b.ICmp(SsaCmpPred::kUGt, lane,
                                       b.ConstI64(UINT16_MAX))),
                           z64);
                b.StoreAt(mrows, mc64, b.Trunc(lane, SsaType::U16()));
                b.Store(mcnt, b.Add(mc, b.ConstI(SsaType::U32(), 1)));
                b.BreakIf(btrue);
              },
              SsaBranchHint::kUnlikely);
          group_ptr = b.Gep(soa_buf,
                            b.Mul(b.ZExt(gid, SsaType::I64()),
                                  b.ConstI64(static_cast<int64_t>(fg_stride))),
                            8);
          break;
        }
        case StageProgram::OpKind::kAggUpdate: {
          const size_t a = op.scalar_id;
          const auto& ab = reduce_aggs[a];
          const auto& sp = fg_specs[a];
          const auto& sl = fg_slots[a];
          SsaValueId valid = kInvalidSsaValue;
          SsaValueId raw = kInvalidSsaValue;
          if (ab.expr_index != StageAggBinding::kDirectInput) {
            const auto& ev =
                evals[ab.expr_index][root_id_of(ab.expr_index, ab.root_index)];
            valid = env.Bnot(ev.value.is_null);
            if (IsDec64SumSpec(sp)) {
              if (ev.dec.i128_val == kInvalidSsaValue) {
                EmitBailIf(b, valid, z64);
                raw = z64;
              } else {
                const SsaValueId exp_sc =
                    b.ZExt(b.LoadAt(fg_ptr(offsetof(FgDesc, agg_col_scales)),
                                    b.ConstI64(static_cast<int64_t>(a)),
                                    SsaType::U8()),
                           SsaType::I64());
                const SsaValueId in_rng = b.ICmp(
                    SsaCmpPred::kULt, b.Add(ev.dec.i128_val, dec64_lim_minus_1),
                    dec64_span_2x);
                EmitBailIf(b,
                           env.Band(valid, b.Not(b.And(
                                               b.ICmp(SsaCmpPred::kEq,
                                                      ev.dec.scale_i64, exp_sc),
                                               in_rng))),
                           z64);
                raw = b.Trunc(ev.dec.i128_val, SsaType::I64());
              }
            } else if (ReadsAggValue(sp.kind)) {
              raw = ev.value.bits;
            }
          } else if (sp.kind != Agg::kCountStar) {
            const SsaValueId ar =
                (k_star > 0U && a < grouped.direct_agg_sources.size())
                    ? row_for_src[grouped.direct_agg_sources[a]]
                    : row;
            if (!fg_assume_nn && sp.nullable) {
              const SsaValueId bm =
                  ld_arr_ptr(offsetof(FgDesc, direct_agg_nulls), a);
              valid = env.Bnot(read_bm_null(bm, ar));
            }
            if (ReadsAggValue(sp.kind)) {
              raw = b.LoadAt(ld_arr_ptr(offsetof(FgDesc, direct_agg_vals), a),
                             ar, SsaType::I64());
            }
          }
          const SsaValueId w0_val =
              sl.window_sum ? b.LoadAt(fg_ptr(offsetof(FgDesc, w0_per_agg)),
                                       b.ConstI64(static_cast<int64_t>(a)),
                                       SsaType::I64())
                            : kInvalidSsaValue;
          EmitSoaCheckAndUpdateSsa(b, group_ptr, sl, sp.kind, valid, raw,
                                   w0_val, z64);
          break;
        }
        default:
          break;
      }
    }
    b.BreakIf(btrue);
    (void)b.EndLoop(row_w, {});
    (void)b.EndLoop(lp, {});
  };

  if (fg_dense_nn && total_div_magic >= 2U) {
    auto ih =
        b.BeginIf("fg.nosel", b.IsNullPtr(sel_ptr), {}, SsaBranchHint::kLikely);
    emit_fg_loop(false, "fg.rn");
    b.BeginElse(ih);
    emit_fg_loop(true, "fg.rs");
    (void)b.EndIf(ih);
  } else {
    emit_fg_loop(std::nullopt, "fg.r");
  }

  auto flush_star_counts = [&](size_t field_off, SsaValueId buf,
                               std::string tag) {
    const SsaValueId out = fg_ptr(field_off, miss_a);
    EmitIfThen(b, b.IsNotNullPtr(out), std::move(tag), [&] {
      for (size_t s = 0; s < k_star; ++s) {
        const SsaValueId idx = b.ConstI64(static_cast<int64_t>(s));
        b.StoreAt(out, idx, b.LoadAt(buf, idx, SsaType::I64()));
      }
    });
  };
  if (k_star > 0U) {
    flush_star_counts(offsetof(FgDesc, out_step_hits), star_hit_buf, "fg.sh");
    if (!fg_assume_nn) {
      flush_star_counts(offsetof(FgDesc, out_step_null_rej), star_nrej_buf,
                        "fg.sn");
    }
  }
  b.Return(count_arg);
  return std::move(b).Finish();
}

}  // namespace jit_detail
#endif  // TINYLAMB_HAS_LLVM

}  // namespace tinylamb
