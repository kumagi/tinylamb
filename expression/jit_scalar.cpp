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

inline void EmitBailIf(LambSsaBuilder& b, SsaValueId cond, SsaValueId bail_ret,
                       bool per_lane_valid = false) {
  const SsaValueId scalar_cond =
      b.Program().insts[cond].type.IsVector() ? b.ReduceOr(cond) : cond;
  const std::array<SsaValueId, 2> ops{scalar_cond, bail_ret};
  (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(), ops, 0, 0,
               SsaCheckMode::kWrap, SsaCmpPred::kEq, SsaBranchHint::kNone,
               per_lane_valid ? uint8_t{1} : uint8_t{0});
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

constexpr size_t kMaxInlineStrCmps = 2U;
constexpr size_t kMaxInlineLitStrEqs = 16U;

struct StrCmpCounts {
  size_t general{0};
  size_t lit_eq{0};

  [[nodiscard]] bool InlineGeneral() const noexcept {
    return general <= kMaxInlineStrCmps;
  }
  [[nodiscard]] bool InlineLitEq() const noexcept {
    return lit_eq <= kMaxInlineLitStrEqs;
  }
};

inline bool IsShortImmSlice(const LambScalar::Inst& inst) noexcept {
  return inst.kind == LK::kImm && LambScalar::SliceInput(inst.type) &&
         ClassifySliceLen(inst.rhs) != SliceLenClass::kLong;
}

template <typename HasHeaderFn>
inline bool IsInlineLitStrEq(const LambScalar& program,
                             const LambScalar::Inst& inst, bool use_opt_facts,
                             HasHeaderFn&& has_slice_header) noexcept {
  if (inst.kind != LK::kBinary) return false;
  if (inst.op != BO::kEquals && inst.op != BO::kNotEquals) return false;
  const auto& li = program.code[inst.lhs];
  const auto& ri = program.code[inst.rhs];
  if (li.type != VT::kVarChar || ri.type != VT::kVarChar) return false;
  // Short/medium kImm literals (<= 16B) lower via loop-free EmitFixedLenBytesEq
  // when optimization facts are enabled.
  if (use_opt_facts && (IsShortImmSlice(ri) || IsShortImmSlice(li))) {
    return true;
  }
  // Frame-slot literals backed by a pre-packed 16B kSliceHeader8 lower via
  // loop-free EmitStringSliceComparison (8B len+prefix check + inline tail or
  // memcmp); reject un-headered raw-literal peers so we never emit looped
  // EmitBytesComparison under the higher literal-equality cap.
  const bool lhs_hdr = li.kind == LK::kFrameSlot && has_slice_header(li.lhs);
  const bool rhs_hdr = ri.kind == LK::kFrameSlot && has_slice_header(ri.lhs);
  if (!lhs_hdr && !rhs_hdr) return false;
  const bool lhs_ok = !LambScalar::IsLiteralLeaf(li.kind) || lhs_hdr;
  const bool rhs_ok = !LambScalar::IsLiteralLeaf(ri.kind) || rhs_hdr;
  return lhs_ok && rhs_ok;
}

inline void CountVarCharCmp(const LambScalar& program,
                            const LambScalar::Inst& inst, bool use_opt_facts,
                            StrCmpCounts& counts) noexcept {
  if (inst.kind != LK::kBinary || program.code[inst.lhs].type != VT::kVarChar ||
      !IsComparison(inst.op) || LambScalar::IsLike(inst.op)) {
    return;
  }
  auto has_hdr = [&](uint32_t slot) noexcept {
    if (program.num_derived == 0U) return false;
    return std::ranges::any_of(program.code, [slot](const auto& d) noexcept {
      return d.kind == LK::kDerivedFrame && d.rhs == slot &&
             d.GetDerivedKind() == DK::kSliceHeader8;
    });
  };
  if (IsInlineLitStrEq(program, inst, use_opt_facts, has_hdr)) {
    ++counts.lit_eq;
  } else {
    ++counts.general;
  }
}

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
  bool inline_lit_str_eq{true};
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
  span<const JitInt64Kernels::Impl::DerivedShapeSpec> shape_specs{};
  std::unordered_map<uint32_t, SsaValueId> literal_bits;
  std::unordered_map<std::string, uint32_t> call_spec_cache;
  uint32_t pow10_i64_tbl{UINT32_MAX};
  uint32_t pow10_f64_tbl{UINT32_MAX};
  std::vector<SsaValueId> zero_i64_cache;

  std::optional<uint8_t> FindShapeTag(uint32_t frame, uint32_t src_slot,
                                      DK dk) const noexcept {
    if (frame == UINT32_MAX) return std::nullopt;
    for (const auto& s : shape_specs) {
      if (s.frame == frame && s.src_slot == src_slot && s.kind == dk) {
        return s.shape_tag;
      }
    }
    return std::nullopt;
  }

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
    const SsaValueId nn = Bnot(c.is_null);
    if (op == UO::kIsNull || op == UO::kIsNotNull) {
      return {ZExtTo(op == UO::kIsNull ? c.is_null : nn, SsaType::I64(w)),
              b.ConstBool(false, w), false};
    }
    const SsaValueId zero = b.ConstI(ty, 0);
    const SsaValueId one = b.ConstI(ty, 1);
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
                               SsaValueId* err, bool l_known_fin = false,
                               bool r_known_fin = false) {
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
    const SsaValueId lf_ok =
        l_known_fin ? b.ConstBool(true, w) : b.IsFinite(LaneToBits(lf));
    const SsaValueId rf_ok =
        r_known_fin ? b.ConstBool(true, w) : b.IsFinite(LaneToBits(rf));
    const SsaValueId ovf = Band(Band(lf_ok, rf_ok), b.IsInf(LaneToBits(d)));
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
    const uint8_t slot_alias = b.Program().insts[slot].type.alias_set;
    const SsaValueId data = Sel(
        b.ICmp(SsaCmpPred::kULe, len, b.ConstI64(StringSlice::kInlineLimit)),
        pfx, b.Load(tail, SsaType::Ptr(slot_alias)));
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
          const std::array<SsaValueId, 1> f_y{b.ConstBool(false)};
          auto l8 = b.BeginLoop(SsaRegionKind::kLoopVec, "affix.w8",
                                b.ConstI64(0), end, ok_init, 8);
          const SsaValueId l =
              b.Load(b.Gep(start, l8.iv, 1), SsaType::I64(), 1);
          const SsaValueId r =
              b.Load(b.Gep(needle.data, l8.iv, 1), SsaType::I64(), 1);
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
    if (imm.empty()) {
      return b.ZExt(b.ICmp(negate ? SsaCmpPred::kNe : SsaCmpPred::kEq,
                           var.length, b.ConstI64(0)),
                    SsaType::I64());
    }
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
      if (lhs_ext_base == kInvalidSsaValue &&
          rhs_ext_base == kInvalidSsaValue) {
        const uint32_t sp =
            GetCallSpec("TinylambBcSliceEq",
                        SsaExternalCallSpec{
                            .name = "TinylambBcSliceEq",
                            .fallback_name = "TinylambSliceEq",
                            .ret_type = SsaType::I64(),
                            .arg_types = {SsaType::Ptr(), SsaType::Ptr()},
                            .is_bc = true,
                            .preserve_most = true,
                            .readonly = true,
                            .no_sync_no_free = true,
                            .readonly_args = {0, 1},
                            .nonnull_args = {0, 1},
                            .mem_mode = 2U,
                            .nocapture_args = {0, 1},
                        });
        const SsaValueId eq = b.CallBc(sp, std::array{lhs_slot, rhs_slot});
        return op == BO::kEquals ? eq : b.Xor(eq, b.ConstI64(1));
      }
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
    if (lhs_ext_base == kInvalidSsaValue && rhs_ext_base == kInvalidSsaValue) {
      const uint32_t sp =
          GetCallSpec("TinylambBcSliceCmp",
                      SsaExternalCallSpec{
                          .name = "TinylambBcSliceCmp",
                          .fallback_name = "TinylambSliceCmp",
                          .ret_type = SsaType::I32(),
                          .arg_types = {SsaType::Ptr(), SsaType::Ptr()},
                          .is_bc = true,
                          .preserve_most = true,
                          .readonly = true,
                          .no_sync_no_free = true,
                          .readonly_args = {0, 1},
                          .nonnull_args = {0, 1},
                          .mem_mode = 2U,
                          .nocapture_args = {0, 1},
                      });
      const SsaValueId cmp = b.CallBc(sp, std::array{lhs_slot, rhs_slot});
      const SsaCmpPred spred = *ToSsaCmpPred(op, false);
      return b.ZExt(b.ICmp(spred, cmp, b.ConstI32(0)), SsaType::I64());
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

  // Returns true iff one of the up to 3 bytes immediately before `pos` is a
  // UTF-8 lead byte whose `Utf8SequenceLength` reaches strictly past `pos` (so
  // `EscapedLikeMatchUtf8`'s `%` retry cursor could skip over `pos`). Always
  // false at every code-point boundary of valid UTF-8 text.
  SsaValueId EmitUtf8BoundaryMayBeSwallowed(SsaValueId data, SsaValueId pos) {
    auto in_lead = [&](SsaValueId off, uint8_t lo) {
      const SsaValueId ch = b.LoadAt(data, off, SsaType::U8());
      return b.ICmp(SsaCmpPred::kULe, b.Sub(ch, b.ConstU8(lo)),
                    b.ConstU8(static_cast<uint8_t>(0xF4U - lo)));
    };
    return EmitIfElse1(
        b, b.ICmp(SsaCmpPred::kUGe, pos, b.ConstI64(1)), "u8b.1",
        SsaType::Bool(),
        [&] {
          const SsaValueId b1 = in_lead(b.Sub(pos, b.ConstI64(1)), 0xC2U);
          const SsaValueId rest = EmitIfElse1(
              b, b.ICmp(SsaCmpPred::kUGe, pos, b.ConstI64(2)), "u8b.2",
              SsaType::Bool(),
              [&] {
                const SsaValueId b2 = in_lead(b.Sub(pos, b.ConstI64(2)), 0xE0U);
                const SsaValueId b3 = EmitIfElse1(
                    b, b.ICmp(SsaCmpPred::kUGe, pos, b.ConstI64(3)), "u8b.3",
                    SsaType::Bool(),
                    [&] { return in_lead(b.Sub(pos, b.ConstI64(3)), 0xF0U); },
                    [&] { return b.ConstBool(false); });
                return Bor(b2, b3);
              },
              [&] { return b.ConstBool(false); });
          return Bor(b1, rest);
        },
        [&] { return b.ConstBool(false); });
  }

  SsaValueId EmitSuffixBoundaryGuard(SsaSliceView text, SsaValueId hit,
                                     SsaValueId suffix_len, std::string tag) {
    return EmitIfElse1(
        b, b.ICmp(SsaCmpPred::kNe, hit, b.ConstI64(0)), std::move(tag),
        SsaType::Bool(),
        [&] {
          return EmitUtf8BoundaryMayBeSwallowed(text.data,
                                                b.Sub(text.length, suffix_len));
        },
        [&] { return b.ConstBool(false); });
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

    // Loop 1: 16-byte SIMD scan tracking {found, pos_or_next_iv}.
    const std::array<SsaType, 2> mrts{SsaType::Bool(), SsaType::I64()};
    const std::array<SsaValueId, 2> v_inits{b.ConstBool(false), b.ConstI64(0)};
    auto vl = b.BeginLoop(SsaRegionKind::kLoopVec, "likecnt.vec", b.ConstI64(0),
                          vec_lim, v_inits, 16);
    const SsaValueId ld0 =
        b.Load(b.Gep(text.data, vl.iv, 1), SsaType::U8(16), 1);
    const SsaValueId ld1 =
        b.Load(b.Gep(text.data, b.Add(vl.iv, off_diff), 1), SsaType::U8(16), 1);
    const SsaValueId mask16 =
        b.BitMask(b.And(b.ICmp(SsaCmpPred::kEq, ld0, vb0),
                        b.ICmp(SsaCmpPred::kEq, ld1, vb1)),
                  SsaType::U16());
    auto vchk = b.BeginIf(
        "likecnt.vchk",
        b.ICmp(SsaCmpPred::kNe, mask16, b.ConstI(SsaType::U16(), 0)), mrts);
    const std::array<SsaValueId, 3> m_inits{mask16, b.ConstBool(false),
                                            b.ConstI64(0)};
    auto mw = b.BeginWhile("likecnt.m", m_inits);
    const SsaValueId bit16 = b.Cttz(mw.carried[0], true);
    const SsaValueId pos = b.Add(vl.iv, b.ZExt(bit16, SsaType::I64()));
    const SsaValueId matched = EmitIfElse1(
        b, len_le2, "likecnt.v2", SsaType::I64(), [&] { return b.ConstI64(1); },
        [&] {
          return EmitAffixMatch({needle.length, b.Gep(text.data, pos, 1)},
                                needle, false);
        });
    const SsaValueId ok = b.ICmp(SsaCmpPred::kNe, matched, b.ConstI64(0));
    const std::array<SsaValueId, 3> hit_y{mw.carried[0], b.ConstBool(true),
                                          pos};
    b.BreakIf(ok, hit_y);
    const SsaValueId rem = b.Blsr(mw.carried[0]);
    const std::array<SsaValueId, 3> miss_y{rem, b.ConstBool(false),
                                           b.ConstI64(0)};
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, rem, b.ConstI(SsaType::U16(), 0)),
              miss_y);
    const auto mout = b.EndLoop(mw, miss_y);
    const std::array<SsaValueId, 2> vchk_t{mout[1], mout[2]};
    b.BeginElse(vchk, vchk_t);
    const std::array<SsaValueId, 2> vchk_f{b.ConstBool(false), b.ConstI64(0)};
    const auto vchk_out = b.EndIf(vchk, vchk_f);
    const std::array<SsaValueId, 2> v_hit_y{b.ConstBool(true), vchk_out[1]};
    b.BreakIf(vchk_out[0], v_hit_y);
    const SsaValueId next_iv = b.Add(vl.iv, b.ConstI64(16), SsaCheckMode::kNuw);
    const std::array<SsaValueId, 2> v_next{b.ConstBool(false), next_iv};
    const auto vout = b.EndLoop(vl, v_next);

    auto tih = b.BeginIf("likecnt.vh", vout[0], mrts);
    const std::array<SsaValueId, 2> v_res{b.ConstBool(true), vout[1]};
    b.BeginElse(tih, v_res);
    const std::array<SsaValueId, 2> t_inits{b.ConstBool(false), b.ConstI64(0)};
    auto tl = b.BeginLoop(SsaRegionKind::kLoopVec, "likecnt.tail", vout[1],
                          limit, t_inits, 1);
    const SsaValueId c0 = b.LoadAt(text.data, tl.iv, SsaType::U8());
    const SsaValueId c1 =
        b.LoadAt(text.data, b.Add(tl.iv, off_diff), SsaType::U8());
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
    const std::array<SsaValueId, 2> t_hy{b.ConstBool(true), tl.iv};
    b.BreakIf(t_hit, t_hy);
    const std::array<SsaValueId, 2> t_ny{b.ConstBool(false), b.ConstI64(0)};
    const auto tout = b.EndLoop(tl, t_ny);
    const auto match = b.EndIf(tih, tout);
    // A byte-level miss is always an exact miss; on a hit, only a malformed
    // UTF-8 lead byte reaching strictly past `match[1]` requires fallback.
    const SsaValueId bad = EmitIfElse1(
        b, match[0], "likecnt.u8", SsaType::Bool(),
        [&] { return EmitUtf8BoundaryMayBeSwallowed(text.data, match[1]); },
        [&] { return b.ConstBool(false); });
    const std::array<SsaValueId, 2> scan_res{b.ZExt(match[0], SsaType::I64()),
                                             bad};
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

  SsaDerivedBinding UnpackDivMagic(SsaValueId lits, uint64_t off,
                                   bool assume_normal = false) {
    const SsaValueId w0 =
        b.LoadAt(lits, b.ConstI64(static_cast<int64_t>(off)), SsaType::I64());
    const SsaValueId w1 = b.LoadAt(
        lits, b.ConstI64(static_cast<int64_t>(off + 1U)), SsaType::I64());
    SsaDerivedBinding db;
    db.w0 = w0;
    db.w1 = w1;
    db.shift = b.And(w1, b.ConstI64(LambScalar::kDivMagicShiftMask));
    const bool normal = dm_normal_only || assume_normal;
    if (!normal && defer_div_magic && simd_width == 0U) {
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
    } else if (!normal) {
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
    std::function<SsaExprLane(uint8_t, SsaValueId*)> decode_packed_col{};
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
    uint32_t frame_idx{UINT32_MAX};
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
    SsaValueId dyn_invalid_code = a.invalid_code;
    std::array<SsaExprLane, kMaxJitCols> lazy_decoded{};
    std::array<uint8_t, kMaxJitCols> lazy_decoded_ok{};
    auto call_active = [&](SsaValueId missing_arg,
                           SsaValueId child_failed) -> SsaValueId {
      SsaValueId act =
          Band(mask_of(values.size()),
               Bnot(Bor(missing_arg, Bor(child_failed, uncaught_error))));
      act = Band(act, Bnot(runtime_failure));
      if (dyn_invalid_code != kInvalidSsaValue) {
        act = Band(act, Bnot(dyn_invalid_code));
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
        const std::optional<uint8_t> spec_div_tag =
            FindShapeTag(a.frame_idx, ri.lhs, DK::kDivMagicI64);
        if (spec_div_tag.has_value()) {
          if (replay_out != nullptr) *replay_out = bfalse;
          *err_out = bfalse;
          const auto dc = static_cast<DivClass>(*spec_div_tag);
          if (dc == DivClass::kZero) {
            *err_out = nn;
            return SsaExprLane{z64, en, false};
          }
          if (dc == DivClass::kReplay) {
            if (replay_out != nullptr) *replay_out = nn;
            return SsaExprLane{z64, en, false};
          }
          if (dc == DivClass::kPosOne) {
            return SsaExprLane{is_mod ? z64 : lv.bits, en, false};
          }
          if (dc == DivClass::kNegOne) {
            *err_out =
                Band(nn, b.ICmp(SsaCmpPred::kEq, lv.bits, b.ConstI64(kI64Min)));
            return SsaExprLane{is_mod ? z64 : b.Neg(lv.bits), en, false};
          }
          const SsaDerivedBinding dm =
              it->second.w0 != kInvalidSsaValue
                  ? it->second
                  : UnpackDivMagic(it->second.w1, it->second.lazy_off,
                                   /*assume_normal=*/true);
          const ScalarInstFacts* lf =
              (a.opt != nullptr && lhs_id < a.opt->facts.size())
                  ? &a.opt->facts[lhs_id]
                  : nullptr;
          const bool lhs_nn = lf != nullptr &&
                              lf->range_strength != FS::kNone &&
                              !lf->int_range.is_empty && lf->int_range.lo >= 0;
          const bool lhs_i32 = lf != nullptr && lf->narrow_signed_bits > 0 &&
                               lf->narrow_signed_bits <= 32 &&
                               lf->range_strength == FS::kProven;
          const SsaValueId one = b.ConstI64(1);
          if (dc == DivClass::kPow2Pos) {
            if (lhs_nn) {
              return SsaExprLane{is_mod
                                     ? b.And(lv.bits, b.Sub(rv.bits, one))
                                     : b.LShr(b.LShr(lv.bits, dm.shift), one),
                                 en, false};
            }
            const SsaValueId neg = b.LShr(lv.bits, b.ConstI64(63));
            const SsaValueId adj = b.Sub(b.Shl(b.Shl(neg, dm.shift), one), neg);
            const SsaValueId q =
                b.AShr(b.AShr(b.Add(lv.bits, adj), dm.shift), one);
            return SsaExprLane{
                is_mod ? b.Sub(lv.bits, b.Shl(b.Shl(q, dm.shift), one)) : q, en,
                false};
          }
          if (dc == DivClass::kPow2Neg) {
            const SsaValueId out_bits = EmitIfElse1(
                b, b.ICmp(SsaCmpPred::kEq, rv.bits, b.ConstI64(kI64Min)),
                "dm.min", SsaType::I64(),
                [&] {
                  const SsaValueId is_min =
                      b.ICmp(SsaCmpPred::kEq, lv.bits, b.ConstI64(kI64Min));
                  return is_mod ? Sel(is_min, z64, lv.bits)
                                : ZExtTo(is_min, SsaType::I64());
                },
                [&] {
                  const SsaValueId sh = b.Cttz(rv.bits, /*is_zero_undef=*/true);
                  if (lhs_nn) {
                    return is_mod ? b.And(lv.bits, b.Sub(b.Shl(one, sh), one))
                                  : b.Neg(b.LShr(lv.bits, sh));
                  }
                  const SsaValueId adj = b.LShr(b.AShr(lv.bits, b.Sub(sh, one)),
                                                b.Sub(b.ConstI64(64), sh));
                  const SsaValueId q_pos = b.AShr(b.Add(lv.bits, adj), sh);
                  return is_mod ? b.Sub(lv.bits, b.Shl(q_pos, sh))
                                : b.Neg(q_pos);
                });
            return SsaExprLane{out_bits, en, false};
          }
          if (dc == DivClass::kI32Magic && lhs_i32) {
            const SsaValueId mul32_s = b.SExt(
                b.Trunc(
                    b.LShr(dm.w1, b.ConstI64(LambScalar::kDivMagicI32MulOff)),
                    SsaType::I32()),
                SsaType::I64());
            const SsaValueId s32_s = b.Trunc(
                b.LShr(
                    b.And(dm.w1, b.ConstI64(LambScalar::kDivMagicI32ShiftMask)),
                    b.ConstI64(LambScalar::kDivMagicI32ShiftOff)),
                SsaType::I32());
            const SsaValueId add32 = b.ICmp(
                SsaCmpPred::kNe,
                b.And(dm.w1, b.ConstI64(LambScalar::kDivMagicI32Add)), z64);
            const SsaValueId sub32 = b.ICmp(
                SsaCmpPred::kNe,
                b.And(dm.w1, b.ConstI64(LambScalar::kDivMagicI32Sub)), z64);
            const SsaValueId x32 = b.Trunc(lv.bits, SsaType::I32());
            const SsaValueId prod = b.Mul(b.SExt(x32, SsaType::I64()), mul32_s);
            SsaValueId q32 =
                b.Trunc(b.LShr(prod, b.ConstI64(32)), SsaType::I32());
            q32 = Sel(add32, b.Add(q32, x32), q32);
            q32 = Sel(sub32, b.Sub(q32, x32), q32);
            q32 = b.AShr(q32, s32_s);
            q32 = b.Add(q32, b.LShr(q32, b.ConstI32(31)));
            const SsaValueId q = b.SExt(q32, SsaType::I64());
            return SsaExprLane{is_mod ? b.Sub(lv.bits, b.Mul(q, rv.bits)) : q,
                               en, false};
          }
          SsaValueId q = b.SignedMulHi64(lv.bits, dm.w0);
          q = Sel(dm.is_add, b.Add(q, lv.bits), q);
          q = Sel(dm.is_sub, b.Sub(q, lv.bits), q);
          q = b.AShr(q, dm.shift);
          q = b.Add(q, b.LShr(q, b.ConstI64(63)));
          return SsaExprLane{is_mod ? b.Sub(lv.bits, b.Mul(q, rv.bits)) : q, en,
                             false};
        }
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
          if (a.decode_packed_col) {
            const uint8_t cidx = a.input_columns[inst.lhs];
            if (lazy_decoded_ok[cidx] == 0U) {
              lazy_decoded[cidx] = a.decode_packed_col(cidx, &dyn_invalid_code);
              lazy_decoded_ok[cidx] = 1U;
            }
            value = lazy_decoded[cidx];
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
                               SsaType::Ptr(in_alias), 8, false)
                    : in_col.inputs_base;
            const uint64_t base_slot = uint64_t{in_col.col_idx} * 2U;
            data = b.LoadAt(in_arr, b.ConstI64(static_cast<int64_t>(base_slot)),
                            SsaType::Ptr(in_alias), 8, false);
            if (!a.assume_nonnull) {
              bitmap = b.LoadAt(
                  in_arr, b.ConstI64(static_cast<int64_t>(base_slot + 1U)),
                  SsaType::Ptr(in_alias), 8, false);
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
              bool emitted_const_slice = false;
              if (is_imm && id < a.imm_str_globals.size() &&
                  a.imm_str_globals[id] != kInvalidSsaValue) {
                const std::string_view text = program.ImmText(inst);
                if (text.size() <= StringSlice::kInlineLimit) {
                  const StringSlice s = StringSlice::MakeInline(text);
                  std::vector<uint8_t> raw(sizeof(s), 0U);
                  std::memcpy(raw.data(), &s, sizeof(s));
                  const uint32_t tid = b.AddConstTableBytes(
                      "lamb.imm.slice", std::move(raw), in_alias);
                  value = {b.ConstTablePtr(tid, in_alias), bfalse, false, true};
                  emitted_const_slice = true;
                } else if (text.size() <= UINT32_MAX) {
                  const auto& ginst = b.Program().insts[a.imm_str_globals[id]];
                  if (ginst.op == SsaOp::kConstTablePtr) {
                    const std::array<uint8_t, 4> pfx{
                        static_cast<uint8_t>(text[0]),
                        static_cast<uint8_t>(text[1]),
                        static_cast<uint8_t>(text[2]),
                        static_cast<uint8_t>(text[3])};
                    const uint32_t tid = b.AddConstSlice(
                        "lamb.imm.slice", ginst.aux,
                        static_cast<uint32_t>(sizeof(int64_t)),
                        static_cast<uint32_t>(text.size()), pfx, in_alias);
                    value = {b.ConstTablePtr(tid, in_alias), bfalse, false,
                             true};
                    emitted_const_slice = true;
                  }
                }
              }
              if (!emitted_const_slice) {
                const SsaValueId active = call_active(value.is_null, failed);
                mark_arena_dirty(active);
                const uint32_t ls_sp = GetCallSpec(
                    "TinylambLiteralSlice",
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
                      const std::array<SsaValueId, 2> args{arena_val,
                                                           value.bits};
                      return b.CallCold(ls_sp, args);
                    },
                    [&] { return NullPtr(arena_alias); });
                const SsaValueId absent = b.IsNullPtr(slice);
                note_runtime_failure(Band(active, absent));
                value = {slice, absent, false, true};
              }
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
          if (inst.type == VT::kVarChar) {
            const SsaValueId active = call_active(arg.is_null, failed);
            mark_arena_dirty(active);
            const uint32_t ct_sp =
                GetCallSpec("TinylambCastScalarToText",
                            SsaExternalCallSpec{
                                .name = "TinylambCastScalarToText",
                                .ret_type = SsaType::Ptr(arena_alias),
                                .arg_types = {SsaType::Ptr(), SsaType::I32(),
                                              SsaType::I64()},
                                .preserve_most = true,
                                .no_sync_no_free = false,
                                .ret_type2 = SsaType::I64(),
                                .mem_mode = 6U,
                                .nocapture_args = {0},
                                .noalias_outputs = true,
                            });
            const std::array<SsaType, 2> rts{SsaType::Ptr(arena_alias),
                                             SsaType::I64()};
            auto ih = b.BeginIf("cast_to_text", active, rts);
            const SsaValueId raw_bits = LaneToBits(arg.bits);
            const std::array<SsaValueId, 3> cargs{
                arena_val, b.ConstI32(static_cast<int32_t>(source.type)),
                raw_bits};
            const auto [r0, r1] = b.CallCold2(ct_sp, cargs);
            const std::array<SsaValueId, 2> ty_y{r0, r1};
            b.BeginElse(ih, ty_y);
            const std::array<SsaValueId, 2> fy_y{NullPtr(arena_alias),
                                                 b.ConstI64(3)};
            const auto res = b.EndIf(ih, fy_y);
            const SsaValueId absent = b.ICmp(SsaCmpPred::kNe, res[1], z64);
            if (inst.kind == LK::kSafeCast) {
              note_runtime_failure(
                  b.ICmp(SsaCmpPred::kEq, res[1], b.ConstI64(2)));
              value = {Sel(absent, NullPtr(arena_alias), res[0]), absent, false,
                       true};
            } else {
              failed = note_call_status(res[1], failed);
              value = {Sel(absent, NullPtr(arena_alias), res[0]),
                       bail_errors ? b.IsNullPtr(res[0]) : absent, false, true};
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
                  const uint32_t sp = GetCallSpec(
                      "TinylambBcProbeInInt64",
                      SsaExternalCallSpec{
                          .name = "TinylambBcProbeInInt64",
                          .fallback_name = "TinylambProbeInInt64",
                          .ret_type = SsaType::I64(),
                          .arg_types = {SsaType::Ptr(in_alias), SsaType::I64()},
                          .is_bc = true,
                          .preserve_most = true,
                          .readonly = true,
                          .no_sync_no_free = true,
                          .readonly_args = {0},
                          .nonnull_args = {0},
                          .mem_mode = 2U,
                          .nocapture_args = {0},
                      });
                  const std::array<SsaValueId, 2> pargs{view, x};
                  const SsaValueId r = b.CallBc(sp, pargs);
                  return EmitIfElse1(
                      b, b.ICmp(SsaCmpPred::kEq, r, b.ConstI64(3)), "pin.fb",
                      SsaType::I64(), call_probe,
                      [&] {
                        return Sel(b.ICmp(SsaCmpPred::kEq, r, b.ConstI64(2)),
                                   b.ConstI64(-1), r);
                      },
                      SsaBranchHint::kUnlikely);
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
            const bool is_lit_eq =
                program.code[inst.lhs].type == VT::kVarChar &&
                IsInlineLitStrEq(
                    program, inst, a.opt != nullptr,
                    [&](uint32_t slot) noexcept {
                      return a.derived.contains(
                          LambScalar::DerivedUseKey(DK::kSliceHeader8, slot));
                    });
            const bool direct_slice_cmp =
                program.code[inst.lhs].type == VT::kBytes ||
                (!LambScalar::IsLike(compare) &&
                 (is_lit_eq ? inline_lit_str_eq : inline_str_cmp));
            const SsaValueId result = EmitIfElse1(
                b, active, "compare_text", SsaType::I64(),
                [&]() -> SsaValueId {
                  if (direct_slice_cmp) {
                    const auto& li = program.code[inst.lhs];
                    const auto& ri = program.code[inst.rhs];
                    if (a.opt != nullptr && inst.kind == LK::kBinary &&
                        (compare == BO::kEquals || compare == BO::kNotEquals)) {
                      if (IsShortImmSlice(ri)) {
                        return EmitFixedLenBytesEq(
                            EmitSliceView(lhs.bits, (mask & 1U) != 0U),
                            program.ImmText(ri), compare == BO::kNotEquals);
                      }
                      if (IsShortImmSlice(li)) {
                        return EmitFixedLenBytesEq(
                            EmitSliceView(rhs.bits, (mask & 2U) != 0U),
                            program.ImmText(li), compare == BO::kNotEquals);
                      }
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
                                const SsaValueId hit = EmitAffixMatch(
                                    text, {like_len, suf_d}, true);
                                const SsaValueId bad = EmitSuffixBoundaryGuard(
                                    text, hit, like_len, "like.suf.u8");
                                return EmitIfElse1(
                                    b, bad, "like.suf.rt", SsaType::I64(),
                                    runtime_compare_pos, [&] { return hit; },
                                    SsaBranchHint::kUnlikely);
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
                                                [&] { return fast; },
                                                SsaBranchHint::kUnlikely);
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
                                            const SsaValueId need_rt = EmitIfElse1(
                                                b,
                                                b.ICmp(SsaCmpPred::kNe, both,
                                                       z64),
                                                "like.aff.chk", SsaType::Bool(),
                                                [&] {
                                                  return EmitIfElse1(
                                                      b, has_int, "like.aff.u8",
                                                      SsaType::Bool(),
                                                      [&] {
                                                        return b.ConstBool(
                                                            true);
                                                      },
                                                      [&] {
                                                        return EmitUtf8BoundaryMayBeSwallowed(
                                                            text.data,
                                                            b.Sub(text.length,
                                                                  tlen));
                                                      });
                                                },
                                                [&] {
                                                  return b.ConstBool(false);
                                                });
                                            return EmitIfElse1(
                                                b, need_rt, "like.aff.int",
                                                SsaType::I64(),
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
            auto is_trivial_fin_type = [](VT t) noexcept {
              return t == VT::kInt64 || t == VT::kDate || t == VT::kTime;
            };
            auto is_double_range_fin = [&](size_t cid) noexcept {
              if (is_trivial_fin_type(program.code[cid].type)) return false;
              if (a.opt == nullptr || cid >= a.opt->facts.size()) return false;
              const auto& cf = a.opt->facts[cid];
              return cf.range_strength != FS::kNone &&
                     cf.double_range.IsFiniteNoNan();
            };
            const bool l_dr = is_double_range_fin(inst.lhs);
            const bool r_dr = is_double_range_fin(inst.rhs);
            const bool l_fin =
                is_trivial_fin_type(program.code[inst.lhs].type) || l_dr;
            const bool r_fin =
                is_trivial_fin_type(program.code[inst.rhs].type) || r_dr;
            const bool dbl_unchk =
                floating && sf != nullptr && sf->unchecked != FS::kNone;
            const bool checks_fin =
                floating && !LambScalar::IsDistinct(inst.op) &&
                !IsComparison(inst.op) &&
                !(dbl_unchk && inst.op != BO::kDivide) &&
                (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                 inst.op == BO::kMultiply || inst.op == BO::kDivide);
            if (checks_fin && use_opt_facts) {
              const auto tier = ResolveJitCompileTier(JitCompileTier::kTierB);
              RecordDoubleRangeProvenStats(
                  tier,
                  static_cast<uint64_t>(l_dr) + static_cast<uint64_t>(r_dr));
            }
            value = floating ? EmitBinaryDouble(inst.op, lhs, rhs, dbl_unchk,
                                                &failed, l_fin, r_fin)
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
    const SsaValueId row_failed = dyn_invalid_code != kInvalidSsaValue
                                      ? Bor(total_failed, dyn_invalid_code)
                                      : total_failed;
    if (a.err_io != nullptr && IsConstFalse(b.Program(), runtime_failure)) {
      *a.err_io = Bor(*a.err_io, row_failed);
      return values;
    }
    EmitBailIf(b, row_failed, bail_ret, /*per_lane_valid=*/true);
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
  ResetPendingDoubleRangeProvenStats();
  using FgHot = JitInt64Kernels::Impl::FusedGroupAggHotDesc;
  using FgCold = JitInt64Kernels::Impl::FusedGroupAggColdCtx;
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
  StrCmpCounts str_cmps;
  for (const LambScalar* p : programs) {
    if (p == nullptr) continue;
    for (const auto& inst : p->code) {
      if (inst.kind == LK::kDerivedFrame) {
        if (inst.GetDerivedKind() == DK::kInSetDesc) ++total_in_sets;
        if (inst.GetDerivedKind() == DK::kLikeDesc) ++total_likes;
        if (inst.GetDerivedKind() == DK::kDivMagicI64) ++total_div_magic;
      } else {
        CountVarCharCmp(*p, inst, use_opt_facts, str_cmps);
      }
    }
  }

  const bool fg_assume_nn = grouped.assume_nonnull;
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

  const uint8_t desc_a = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t cold_a = b.AddAliasDomain("cold", /*readonly=*/true);
  const uint8_t in_a = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t scr_a = b.AddAliasDomain("scr", /*readonly=*/false);
  const uint8_t tile_a = b.AddAliasDomain("tile", /*readonly=*/false);
  const uint8_t cnt_a = b.AddAliasDomain("star_cnt", /*readonly=*/false);

  // Hot/Cold ABI split (M14): `fg_desc` carries only immutable-during-call hot
  // pointers (`dereferenceable(sizeof(FgHot))`, `noalias`, `readonly`; per-call
  // stack struct so `immutable_lifetime=false`). Cold `miss` handling is
  // outlined into a `cold noinline preserve_most` helper taking `fg_cold` so
  // LICM cannot speculatively hoist `miss` into `err.ok` or spill hot GPRs.
  // Execution runs in 2-phase `kFusedTileRows` L1 micro-batches over
  // `tile_buf` so key/probe/miss state and agg update state never compete for
  // GPRs in the same loop.
  const SsaValueId fg_desc = b.AddParam({.name = "fg_desc",
                                         .type = SsaType::Ptr(desc_a),
                                         .align = alignof(FgHot),
                                         .deref_bytes = sizeof(FgHot),
                                         .nonnull = true,
                                         .noalias = true,
                                         .readonly = true,
                                         .nocapture = true});
  const SsaValueId fg_cold = b.AddParam({.name = "fg_cold",
                                         .type = SsaType::Ptr(cold_a),
                                         .align = alignof(FgCold),
                                         .deref_bytes = sizeof(FgCold),
                                         .nonnull = true,
                                         .noalias = true,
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
  const SsaValueId tile_buf =
      b.AddParam({.name = "tile_buf",
                  .type = SsaType::Ptr(tile_a),
                  .align = 64,
                  .deref_bytes = static_cast<uint32_t>(
                      JitInt64Kernels::Impl::kFusedTileRows * sizeof(uint32_t)),
                  .nonnull = true,
                  .noalias = true,
                  .readonly = false,
                  .nocapture = true});
  const SsaValueId count_arg =
      b.AddParam({.name = "count", .type = SsaType::I64(), .no_undef = true});

  LambSsaBuilder mb("fg.miss.slow", SsaType::Bool(),
                    "tinylamb.group_agg_fused.miss");
  mb.Program().is_internal = true;
  mb.Program().cold = true;
  mb.Program().preserve_most = true;
  mb.Program().fn_mem_mode = 2U;
  mb.Program().no_sync_no_free = true;
  const uint8_t m_cold_a = mb.AddAliasDomain("cold", /*readonly=*/true);
  const uint8_t m_miss_ro_a = mb.AddAliasDomain("miss_ro", /*readonly=*/true);
  const uint8_t m_miss_a = mb.AddAliasDomain("miss", /*readonly=*/false);
  const SsaValueId m_cold = mb.AddParam({.name = "fg_cold",
                                         .type = SsaType::Ptr(m_cold_a),
                                         .align = alignof(FgCold),
                                         .deref_bytes = sizeof(FgCold),
                                         .nonnull = true,
                                         .noalias = true,
                                         .readonly = true,
                                         .nocapture = true});
  const SsaValueId m_lane =
      mb.AddParam({.name = "lane", .type = SsaType::I64(), .no_undef = true});
  {
    const SsaValueId md =
        mb.DescLoad(m_cold, offsetof(FgCold, miss), SsaType::Ptr(m_miss_ro_a));
    auto m_ok_if =
        mb.BeginIf("fgm.null", mb.IsNullPtr(md), {}, SsaBranchHint::kUnlikely);
    mb.Return(mb.ConstBool(false));
    mb.EndIf(m_ok_if);
    const SsaValueId mrows =
        mb.DescLoad(md, offsetof(FgMiss, rows), SsaType::Ptr(m_miss_a));
    const SsaValueId mcnt =
        mb.DescLoad(md, offsetof(FgMiss, count), SsaType::Ptr(m_miss_a));
    const SsaValueId mcap =
        mb.DescLoad(md, offsetof(FgMiss, cap), SsaType::I64());
    auto m_ptr_if =
        mb.BeginIf("fgm.ptr", mb.Or(mb.IsNullPtr(mrows), mb.IsNullPtr(mcnt)),
                   {}, SsaBranchHint::kUnlikely);
    mb.Return(mb.ConstBool(false));
    mb.EndIf(m_ptr_if);
    const SsaValueId mc = mb.Load(mcnt, SsaType::U32());
    const SsaValueId mc64 = mb.ZExt(mc, SsaType::I64());
    auto m_cap_if = mb.BeginIf(
        "fgm.cap",
        mb.Or(mb.ICmp(SsaCmpPred::kUGe, mc64, mcap),
              mb.ICmp(SsaCmpPred::kUGt, m_lane, mb.ConstI64(UINT16_MAX))),
        {}, SsaBranchHint::kUnlikely);
    mb.Return(mb.ConstBool(false));
    mb.EndIf(m_cap_if);
    mb.StoreAt(mrows, mc64, mb.Trunc(m_lane, SsaType::U16()));
    mb.Store(mcnt, mb.Add(mc, mb.ConstI(SsaType::U32(), 1)));
    mb.Return(mb.ConstBool(true));
  }
  const uint32_t miss_helper_idx = b.AddHelper(std::move(mb).Finish());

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
  env.inline_str_cmp = str_cmps.InlineGeneral();
  env.inline_lit_str_eq = str_cmps.InlineLitEq();
  env.is_any_agg = true;
  env.use_opt_facts = use_opt_facts;
  env.total_in_sets = total_in_sets;

  auto fg_ptr = [&](size_t off, uint8_t alias = 0) {
    return b.DescLoad(fg_desc, static_cast<uint32_t>(off),
                      SsaType::Ptr(alias != 0 ? alias : in_a));
  };
  auto cold_ptr = [&](size_t off, uint8_t alias) {
    return b.DescLoad(fg_cold, static_cast<uint32_t>(off), SsaType::Ptr(alias));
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

  const size_t ng = grouped.keys.size();
  const size_t k_star = grouped.star_steps.size();
  constexpr uint64_t kTileRows = JitInt64Kernels::Impl::kFusedTileRows;

  std::vector<uint8_t> fg_in_p1(programs.size(), 0U);
  std::vector<uint8_t> fg_in_p2(programs.size(), 0U);
  std::vector<uint64_t> p1_root_mask(programs.size(), 0ULL);
  std::vector<uint64_t> p2_root_mask(programs.size(), 0ULL);
  for (const auto& kb : grouped.keys) {
    if (kb.expr_index != JitInt64Kernels::StageGroupKeyBinding::kDirectInput &&
        kb.expr_index < programs.size()) {
      fg_in_p1[kb.expr_index] = 1U;
      if (kb.root_index < 64U) {
        p1_root_mask[kb.expr_index] |= (uint64_t{1} << kb.root_index);
      }
    }
  }
  for (const auto& ab : reduce_aggs) {
    if (ab.expr_index != StageAggBinding::kDirectInput &&
        ab.expr_index < programs.size()) {
      fg_in_p2[ab.expr_index] = 1U;
      if (ab.root_index < 64U) {
        p2_root_mask[ab.expr_index] |= (uint64_t{1} << ab.root_index);
      }
    }
  }
  auto build_phase_cone = [&](size_t i, uint64_t rmask,
                              std::vector<uint8_t>* needed,
                              std::vector<size_t>* roots) {
    const LambScalar& p = *programs[i];
    if (p.outputs.empty() || rmask == 0ULL) return;
    *roots = RootIndicesFromMask(p.outputs.size(), rmask);
    if (roots->size() < p.outputs.size()) {
      *needed = ComputeRootCone(p, rmask);
    }
  };
  std::vector<std::vector<uint8_t>> p1_needed(programs.size());
  std::vector<std::vector<size_t>> p1_roots(programs.size());
  std::vector<std::vector<uint8_t>> p2_needed(programs.size());
  std::vector<std::vector<size_t>> p2_roots(programs.size());
  for (size_t i = 0; i < programs.size(); ++i) {
    if (fg_in_p1[i] != 0U) {
      build_phase_cone(i, p1_root_mask[i], &p1_needed[i], &p1_roots[i]);
    }
    if (fg_in_p2[i] != 0U) {
      build_phase_cone(i, p2_root_mask[i], &p2_needed[i], &p2_roots[i]);
    }
  }
  const bool split_star_p0 =
      k_star >= 2U || (k_star == 1U && !grouped.is_dense &&
                       (ng != 1U || reduce_any_sum_double));
  const bool split_hash_p1 =
      !grouped.is_dense && (k_star == 0U || split_star_p0);
  std::vector<uint8_t> need_src(k_star + 1U, 0U);
  for (size_t e = 0; e < programs.size(); ++e) {
    if (fg_in_p2[e] == 0U) continue;
    if (k_star > 0U && e == 0U && !grouped.expr_col_sources.empty()) {
      for (const uint8_t src : grouped.expr_col_sources) {
        if (src < need_src.size()) need_src[src] = 1U;
      }
    } else {
      need_src[0] = 1U;
    }
  }
  for (size_t a = 0; a < reduce_aggs.size(); ++a) {
    if (reduce_aggs[a].expr_index == StageAggBinding::kDirectInput &&
        fg_specs[a].kind != Agg::kCountStar) {
      const size_t src = (k_star > 0U && a < grouped.direct_agg_sources.size())
                             ? grouped.direct_agg_sources[a]
                             : 0U;
      if (src < need_src.size()) need_src[src] = 1U;
    }
  }

  struct ExprFrame {
    std::vector<SsaInputBinding> cols;
    SsaValueId literals{kInvalidSsaValue};
    SsaDerivedMap derived;
    std::vector<SsaValueId> imm_str_globals;
    std::vector<SsaHoistedNumLit> hoisted_num_lits;
    std::vector<SsaExprVal> precomputed;
  };
  auto needed_req = [&](size_t i, span<const uint8_t> needed) {
    if (needed.empty()) return programs[i]->RequiredBindings();
    LambScalar::Bindings req{};
    for (size_t id = 0; id < programs[i]->code.size(); ++id) {
      if (needed[id] == 0U) continue;
      const auto k = programs[i]->code[id].kind;
      if (k == LK::kInput) req.row = true;
      if (k == LK::kFrameSlot || k == LK::kDerivedFrame || k == LK::kInSet) {
        req.query = true;
      }
    }
    return req;
  };
  auto load_expr_frame = [&](size_t i, span<const uint8_t> needed,
                             ExprFrame* out) {
    const auto req = needed_req(i, needed);
    if (req.row) {
      const SsaValueId ei_arr = fg_ptr(offsetof(FgHot, expr_inputs));
      const SsaValueId ei = b.LoadAt(
          ei_arr, b.ConstI64(static_cast<int64_t>(i)), SsaType::Ptr(in_a));
      out->cols = env.LoadInputs(*programs[i], ei, {}, frame_decimals(i),
                                 /*defer_in_ptrs=*/false, fg_assume_nn, needed);
    }
    if (req.query) {
      const SsaValueId el_arr = fg_ptr(offsetof(FgHot, expr_literals));
      out->literals = b.LoadAt(el_arr, b.ConstI64(static_cast<int64_t>(i)),
                               SsaType::Ptr(in_a));
      out->hoisted_num_lits =
          env.InitHoistedNumLits(*programs[i], out->literals, needed);
      out->derived = env.InitDerived(*programs[i], out->literals, needed);
    }
    out->precomputed =
        env.PrecomputeScalar(*programs[i], out->literals,
                             use_opt_facts ? &proj_opts[i] : nullptr, needed);
  };
  std::vector<ExprFrame> p1_frames(programs.size());
  for (size_t i = 0; i < programs.size(); ++i) {
    p1_frames[i].imm_str_globals = env.InitImmStrGlobals(*programs[i]);
    if (!split_star_p0 && fg_in_p1[i] != 0U) {
      load_expr_frame(i, p1_needed[i], &p1_frames[i]);
    }
  }

  const SsaValueId sel_ptr = fg_ptr(offsetof(FgHot, selection));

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

  // When star steps run in decoupled P0 stage(s), write out_step_hits /
  // out_step_null_rej directly after each step loop exits (zero-initialized by
  // RunFusedGroupedAggStage::reset_miss) instead of holding loop-carried PHIs
  // or entry-hoisted cold pointers across P0.
  const bool direct_star_counts = split_star_p0;
  SsaValueId star_hit_buf = kInvalidSsaValue;
  SsaValueId star_nrej_buf = kInvalidSsaValue;
  if (k_star > 0U && !direct_star_counts) {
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
    return ld_arr_ptr(offsetof(FgHot, direct_key_vals), k);
  };
  auto get_dk_n = [&](size_t k) -> SsaValueId {
    return (fg_assume_nn || !grouped.keys[k].nullable)
               ? kInvalidSsaValue
               : ld_arr_ptr(offsetof(FgHot, direct_key_nulls), k);
  };

  struct P1TableState {
    SsaValueId td{kInvalidSsaValue};
    std::vector<SsaValueId> dk_v;
    std::vector<SsaValueId> dk_n;
    SsaValueId dense_base{kInvalidSsaValue};
    SsaValueId dense_span{kInvalidSsaValue};
    SsaValueId dense_gids{kInvalidSsaValue};
    SsaValueId dense_null_gid{kInvalidSsaValue};
    SsaValueId buckets{kInvalidSsaValue};
    SsaValueId bmask{kInvalidSsaValue};
    SsaValueId skn{kInvalidSsaValue};
    SsaValueId skv{kInvalidSsaValue};
  };
  auto load_p1_table = [&]() {
    P1TableState ts;
    ts.td = fg_ptr(offsetof(FgHot, table));
    ts.dk_v.assign(ng, kInvalidSsaValue);
    ts.dk_n.assign(ng, kInvalidSsaValue);
    for (size_t k = 0; k < ng; ++k) {
      if (grouped.keys[k].expr_index ==
          JitInt64Kernels::StageGroupKeyBinding::kDirectInput) {
        ts.dk_v[k] = get_dk_v(k);
        ts.dk_n[k] = get_dk_n(k);
      }
    }
    if (grouped.is_dense) {
      ts.dense_base = ld_in(ts.td, offsetof(FgTab, dense_base), SsaType::I64());
      ts.dense_span = ld_in(ts.td, offsetof(FgTab, dense_span), SsaType::I64());
      ts.dense_gids =
          ld_in(ts.td, offsetof(FgTab, dense_gids), SsaType::Ptr(in_a));
      if (!fg_assume_nn && grouped.keys[0].nullable) {
        ts.dense_null_gid =
            ld_in(ts.td, offsetof(FgTab, dense_null_gid), SsaType::I64());
      }
    } else {
      ts.buckets = ld_in(ts.td, offsetof(FgTab, buckets), SsaType::Ptr(in_a));
      ts.bmask = ld_in(ts.td, offsetof(FgTab, bucket_mask), SsaType::I64());
      ts.skn =
          ld_in(ts.td, offsetof(FgTab, stored_key_nulls), SsaType::Ptr(in_a));
      ts.skv = ld_in(ts.td, offsetof(FgTab, stored_keys), SsaType::Ptr(in_a));
    }
    return ts;
  };
  P1TableState entry_ts;
  if (!split_star_p0) entry_ts = load_p1_table();
  const SsaValueId fg_star_steps =
      k_star > 0U ? fg_ptr(offsetof(FgHot, star_steps)) : kInvalidSsaValue;
  bool fg_any_direct_agg_val = false;
  bool fg_any_direct_agg_null = false;
  bool fg_any_window_sum = false;
  for (size_t a = 0; a < reduce_aggs.size(); ++a) {
    if (reduce_aggs[a].expr_index == StageAggBinding::kDirectInput &&
        fg_specs[a].kind != Agg::kCountStar) {
      if (ReadsAggValue(fg_specs[a].kind)) fg_any_direct_agg_val = true;
      if (!fg_assume_nn && fg_specs[a].nullable) fg_any_direct_agg_null = true;
    }
    fg_any_window_sum |= fg_slots[a].window_sum;
  }
  const bool fg_dense_nn = k_star == 0U && grouped.is_dense &&
                           (fg_assume_nn || !grouped.keys[0].nullable);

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
  if (k_star > 0U) {
    fg_ops.reserve(k_star + stage_ir.ops.size());
    for (size_t s = 0; s < k_star; ++s) {
      fg_ops.push_back(StageProgram::Op{
          .kind = StageProgram::OpKind::kHtProbe,
          .scalar_id = static_cast<uint32_t>(s),
          .aux = static_cast<uint32_t>(grouped.star_steps[s].layout),
      });
    }
    fg_ops.insert(fg_ops.end(), stage_ir.ops.begin(), stage_ir.ops.end());
  }
  const span<const StageProgram::Op> ops =
      !fg_ops.empty() ? span<const StageProgram::Op>{fg_ops}
                      : span<const StageProgram::Op>{stage_ir.ops};

  // K7: compute cross-operator hash-reuse candidates once per stage.
  std::vector<uint32_t> hash_reuse;
  if (!grouped.is_dense && k_star > 0U) {
    std::vector<std::optional<HashEquivKey>> op_hash_keys(ops.size());
    for (size_t i = 0; i < ops.size(); ++i) {
      if (ops[i].kind == StageProgram::OpKind::kHtProbe) {
        const auto& step = grouped.star_steps[ops[i].scalar_id];
        if (step.layout == StageProgram::HtLayout::kFlatAoS16 &&
            !step.is_anti) {
          op_hash_keys[i] = HashEquivKey::Single(0, HashNormRule::kInt64Exact,
                                                 step.key_source, 64, false);
        }
      } else if (ops[i].kind == StageProgram::OpKind::kHash && ng == 1U) {
        const auto& kb = grouped.keys[0];
        if (kb.expr_index ==
            JitInt64Kernels::StageGroupKeyBinding::kDirectInput) {
          op_hash_keys[i] =
              HashEquivKey::Single(0,
                                   kb.is_double ? HashNormRule::kDoubleCanonical
                                                : HashNormRule::kInt64Exact,
                                   kb.row_source, 64, false);
        }
      }
    }
    if (!fg_ops.empty()) {
      StageProgram reuse_prog;
      reuse_prog.domains =
          stage_ir.domains.empty()
              ? std::vector<StageProgram::Domain>{{0, DomainKind::kBase,
                                                   LambScalar::kRootMask}}
              : stage_ir.domains;
      reuse_prog.ops = fg_ops;
      hash_reuse = PlanStageHashReuse(reuse_prog, op_hash_keys);
    } else {
      hash_reuse = PlanStageHashReuse(stage_ir, op_hash_keys);
    }
  }

  auto bump_counter = [&](SsaValueId buf, bool is_hits, size_t s) {
    const SsaValueId idx = b.ConstI64(static_cast<int64_t>(s));
    if (direct_star_counts) {
      const SsaValueId out =
          cold_ptr(is_hits ? offsetof(FgCold, out_step_hits)
                           : offsetof(FgCold, out_step_null_rej),
                   cnt_a);
      EmitIfThen(b, b.IsNotNullPtr(out), "fg.bc", [&] {
        b.StoreAt(out, idx, b.Add(b.LoadAt(out, idx, SsaType::I64()), one64));
      });
      return;
    }
    b.StoreAt(buf, idx, b.Add(b.LoadAt(buf, idx, SsaType::I64()), one64));
  };

  // P2-3: hoist loop-invariant `fg.hreuse` pointer-equality checks out of the
  // inner row loop under low register pressure (avoids keeping `dkv`,
  // `keys_ptr`, and the `i1` guard live across multi-step star probes or
  // `SUM(DOUBLE)` loops where x86-64 spills `%rsp` past G5's 8% ceiling).
  std::vector<SsaValueId> fg_hreuse_same_ptr(ng, kInvalidSsaValue);
  if (!grouped.is_dense && !reduce_any_sum_double && k_star == 1U && ng == 1U &&
      std::ranges::any_of(ops, [](const StageProgram::Op& op) {
        return op.kind == StageProgram::OpKind::kKeyPack;
      })) {
    for (size_t k = 0; k < ng; ++k) {
      const auto& kb = grouped.keys[k];
      if (kb.is_double ||
          kb.expr_index !=
              JitInt64Kernels::StageGroupKeyBinding::kDirectInput) {
        continue;
      }
      const HashEquivKey probe_target = HashEquivKey::Single(
          0, HashNormRule::kInt64Exact, kb.row_source, 64, false);
      for (size_t s = 0; s < k_star; ++s) {
        const auto& step = grouped.star_steps[s];
        if (step.is_anti || step.layout != StageProgram::HtLayout::kFlatAoS16) {
          continue;
        }
        const HashEquivKey step_key = HashEquivKey::Single(
            0, HashNormRule::kInt64Exact, step.key_source, 64, false);
        if (step_key.Matches(probe_target)) {
          const SsaValueId dkv = entry_ts.dk_v[k];
          const SsaValueId st_p =
              b.Gep(fg_star_steps,
                    b.ConstI64(static_cast<int64_t>(s * sizeof(StRt))), 1);
          const SsaValueId keys_ptr =
              ld_in(st_p, offsetof(StRt, keys), SsaType::Ptr(in_a));
          fg_hreuse_same_ptr[k] = b.ICmp(SsaCmpPred::kEq, dkv, keys_ptr);
          break;
        }
      }
    }
  }

  auto emit_fg_loop = [&](std::optional<bool> fixed_has_sel, std::string tag) {
    const SsaValueId tile_gids = tile_buf;
    // Semi/anti star steps never write `tile_src_ptrs[s + 1]`; skip reading or
    // propagating those slots so uninitialized `tile_buf` planes are never
    // read.
    auto is_live_src = [&](size_t s) noexcept {
      return s == 0U || (!grouped.star_steps[s - 1U].is_semi &&
                         !grouped.star_steps[s - 1U].is_anti);
    };
    std::vector<SsaValueId> tile_src_ptrs(k_star + 1U, kInvalidSsaValue);
    for (size_t s = 0; s < need_src.size(); ++s) {
      if (need_src[s] != 0U || split_star_p0) {
        tile_src_ptrs[s] = b.Gep(
            tile_buf, b.ConstI64(static_cast<int64_t>((1U + s) * kTileRows)),
            sizeof(uint32_t));
      }
    }
    const SsaValueId tile_lanes =
        split_star_p0
            ? b.Gep(tile_buf,
                    b.ConstI64(static_cast<int64_t>((2U + k_star) * kTileRows)),
                    sizeof(uint32_t))
            : kInvalidSsaValue;
    const size_t hash_u32_base =
        ((split_star_p0 ? 3U : 2U) + k_star) * static_cast<size_t>(kTileRows);
    const SsaValueId tile_hashes =
        split_hash_p1
            ? b.Gep(tile_buf, b.ConstI64(static_cast<int64_t>(hash_u32_base)),
                    sizeof(uint32_t))
            : kInvalidSsaValue;
    const SsaValueId tile_nms =
        split_hash_p1
            ? b.Gep(tile_buf,
                    b.ConstI64(static_cast<int64_t>(
                        hash_u32_base + 2U * static_cast<size_t>(kTileRows))),
                    sizeof(uint32_t))
            : kInvalidSsaValue;
    std::vector<SsaValueId> tile_key_ptrs(ng, kInvalidSsaValue);
    if (split_hash_p1) {
      for (size_t k = 0; k < ng; ++k) {
        tile_key_ptrs[k] =
            b.Gep(tile_buf,
                  b.ConstI64(static_cast<int64_t>(
                      hash_u32_base +
                      (4U + 2U * k) * static_cast<size_t>(kTileRows))),
                  sizeof(uint32_t));
      }
    }

    struct ProbedKeyHash {
      SsaValueId keys_ptr{kInvalidSsaValue};
      SsaValueId key_val{kInvalidSsaValue};
      SsaValueId hash_val{kInvalidSsaValue};
      HashEquivKey equiv{};
    };
    auto emit_star_probe_op = [&](size_t s, SsaValueId has_sel,
                                  std::vector<SsaValueId>& row_for_src,
                                  std::vector<ProbedKeyHash>& probed_hashes,
                                  SsaValueId cur_cnt) {
      const auto& step = grouped.star_steps[s];
      const SsaValueId st_p = b.Gep(
          fg_star_steps, b.ConstI64(static_cast<int64_t>(s * sizeof(StRt))), 1);
      const SsaValueId krow = row_for_src[step.key_source];
      SsaValueId key_is_null = bfalse;
      if (!fg_assume_nn && step.key_source == 0U) {
        key_is_null = env.Band(
            has_sel, b.ICmp(SsaCmpPred::kEq, krow, b.ConstI64(kNullRowIndex)));
      }
      auto run_probe_body = [&](SsaValueId* out_keys_ptr,
                                SsaValueId* out_key_val,
                                SsaValueId* out_hash) -> SsaValueId {
        const SsaValueId keys_ptr =
            ld_in(st_p, offsetof(StRt, keys), SsaType::Ptr(in_a));
        const SsaValueId key = b.LoadAt(keys_ptr, krow, SsaType::I64());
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
        const SsaValueId key_hash =
            step.layout == L::kFlatAoS16 ? b.HashInt64(key) : kInvalidSsaValue;
        const SsaValueId start = step.layout == L::kFlatAoS16
                                     ? b.And(key_hash, p0)
                                     : kInvalidSsaValue;
        if (out_keys_ptr != nullptr) *out_keys_ptr = keys_ptr;
        if (out_key_val != nullptr) *out_key_val = key;
        if (out_hash != nullptr) *out_hash = key_hash;
        const SsaValueId head =
            EmitHtLookupScalarSsa(b, step.layout, tbl, p0, p1, key, start);
        const SsaValueId hit =
            b.ICmp(SsaCmpPred::kNe, head,
                   b.ConstI64(std::bit_cast<int64_t>(FlatAoS16Slot::kEmpty)));
        const SsaValueId pass = step.is_anti ? b.Not(hit) : hit;
        b.BreakIf(b.Not(pass), std::array{cur_cnt});
        bump_counter(star_hit_buf, /*is_hits=*/true, s);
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
                return b.Trunc(b.Load(b.Gep(ents, head, 16), SsaType::I64()),
                               SsaType::U32());
              },
              [&] { return b.ConstI(SsaType::U32(), 0); });
        }
        return b.ZExt(brow, SsaType::I64());
      };

      SsaValueId probed_keys_ptr = kInvalidSsaValue;
      SsaValueId probed_key_val = kInvalidSsaValue;
      SsaValueId probed_hash = kInvalidSsaValue;
      if (!fg_assume_nn && (step.key_source == 0U || step.key_nullable)) {
        if (step.key_nullable) {
          const SsaValueId bm_null = EmitIfElse1(
              b, key_is_null, "fg.skc", SsaType::Bool(), [&] { return btrue; },
              [&] {
                return read_bm_null(
                    ld_in(st_p, offsetof(StRt, key_nulls), SsaType::Ptr(in_a)),
                    krow);
              },
              SsaBranchHint::kUnlikely);
          key_is_null = bm_null;
        }
        if (!step.is_anti) {
          EmitIfThen(
              b, key_is_null, "fg.snull",
              [&] {
                bump_counter(star_nrej_buf, /*is_hits=*/false, s);
                b.BreakIf(btrue, std::array{cur_cnt});
              },
              SsaBranchHint::kUnlikely);
          const SsaValueId brow64 =
              run_probe_body(&probed_keys_ptr, &probed_key_val, &probed_hash);
          if (!step.is_semi) row_for_src[s + 1U] = brow64;
        } else {
          (void)EmitIfElse1(
              b, key_is_null, "fg.snull", SsaType::I64(),
              [&] {
                bump_counter(star_nrej_buf, /*is_hits=*/false, s);
                bump_counter(star_hit_buf, /*is_hits=*/true, s);
                return z64;
              },
              [&] { return run_probe_body(nullptr, nullptr, nullptr); },
              SsaBranchHint::kUnlikely);
        }
      } else {
        const SsaValueId brow64 =
            run_probe_body(&probed_keys_ptr, &probed_key_val, &probed_hash);
        if (!step.is_semi && !step.is_anti) row_for_src[s + 1U] = brow64;
      }
      if (!grouped.is_dense && !step.is_anti &&
          step.layout == StageProgram::HtLayout::kFlatAoS16 &&
          probed_hash != kInvalidSsaValue) {
        probed_hashes.push_back(ProbedKeyHash{
            .keys_ptr = probed_keys_ptr,
            .key_val = probed_key_val,
            .hash_val = probed_hash,
            .equiv = HashEquivKey::Single(0, HashNormRule::kInt64Exact,
                                          step.key_source, 64, false),
        });
      }
    };

    auto emit_p1_and_p2 = [&](SsaValueId p1_count, bool from_p0) {
      const P1TableState ts = from_p0 ? load_p1_table() : entry_ts;
      if (from_p0) {
        for (size_t i = 0; i < programs.size(); ++i) {
          if (fg_in_p1[i] != 0U) {
            load_expr_frame(i, p1_needed[i], &p1_frames[i]);
          }
        }
      }
      SsaValueId n_hits = z64;
      if (split_hash_p1) {
        // Phase 1a (hash): load/eval keys, pack null mask, and hash into
        // `tile_buf` with zero HT/miss/cold live state.
        auto p1k = b.BeginLoop(SsaRegionKind::kLoopVec, tag + ".kk", z64,
                               p1_count, {}, 1);
        SsaValueId lane = p1k.iv;
        SsaValueId row = kInvalidSsaValue;
        std::vector<SsaValueId> row_for_src(k_star + 1U, z64);
        if (from_p0) {
          for (size_t s = 0; s < tile_src_ptrs.size(); ++s) {
            if (!is_live_src(s)) continue;
            row_for_src[s] = b.ZExt(b.LoadAt(tile_src_ptrs[s], p1k.iv,
                                             SsaType::U32(), sizeof(uint32_t)),
                                    SsaType::I64());
          }
          row = row_for_src[0];
        } else {
          const SsaValueId has_sel = fixed_has_sel.has_value()
                                         ? (*fixed_has_sel ? btrue : bfalse)
                                         : b.IsNotNullPtr(sel_ptr);
          row =
              fixed_has_sel.has_value()
                  ? (*fixed_has_sel
                         ? b.ZExt(b.LoadAt(sel_ptr, lane, SsaType::U32()),
                                  SsaType::I64())
                         : lane)
                  : EmitIfElse1(
                        b, has_sel, "fg.s", SsaType::I64(),
                        [&] {
                          return b.ZExt(b.LoadAt(sel_ptr, lane, SsaType::U32()),
                                        SsaType::I64());
                        },
                        [&] { return lane; });
          row_for_src.assign(k_star + 1U, row);
          if (tile_src_ptrs[0] != kInvalidSsaValue) {
            b.StoreAt(tile_src_ptrs[0], p1k.iv, b.Trunc(row, SsaType::U32()),
                      sizeof(uint32_t));
          }
        }
        std::vector<SsaValueId> expr_col_rows;
        std::vector<std::vector<SsaExprVal>> evals(programs.size());
        for (size_t e = 0; e < programs.size(); ++e) {
          if (fg_in_p1[e] == 0U) continue;
          if (e == 0U && k_star > 0U && !grouped.expr_col_sources.empty() &&
              expr_col_rows.empty()) {
            expr_col_rows.reserve(grouped.expr_col_sources.size());
            for (const uint8_t src : grouped.expr_col_sources) {
              expr_col_rows.push_back(row_for_src[src]);
            }
          }
          const auto& fr = p1_frames[e];
          evals[e] = env.EvaluateScalar(
              {.program = *programs[e],
               .cols = fr.cols,
               .literals = fr.literals,
               .derived = fr.derived,
               .imm_str_globals = fr.imm_str_globals,
               .hoisted_num_lits = fr.hoisted_num_lits,
               .physical = row,
               .cached = fr.precomputed,
               .assume_nonnull = fg_assume_nn,
               .opt = use_opt_facts ? &proj_opts[e] : nullptr,
               .needed = p1_needed[e],
               .only_roots = p1_roots[e],
               .col_rows = (k_star > 0U && e == 0U)
                               ? span<const SsaValueId>{expr_col_rows}
                               : span<const SsaValueId>{}});
        }
        std::vector<SsaValueId> keys(ng, kInvalidSsaValue);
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
            is_null = read_bm_null(ts.dk_n[k], kr);
            bits = IsConstFalse(b.Program(), is_null)
                       ? b.LoadAt(ts.dk_v[k], kr, SsaType::I64())
                       : EmitIfElse1(
                             b, is_null, "fg.dk", SsaType::I64(),
                             [&] { return z64; },
                             [&] {
                               return b.LoadAt(ts.dk_v[k], kr, SsaType::I64());
                             });
          }
          if (kb.is_double) {
            const SsaValueId mag =
                b.And(bits, b.ConstI64(0x7FFFFFFFFFFFFFFFLL));
            bits = b.Select(
                b.ICmp(SsaCmpPred::kUGt, mag, b.ConstI64(0x7FF0000000000000LL)),
                b.ConstI64(std::bit_cast<int64_t>(kCanonicalNanHashBits)),
                b.Select(b.ICmp(SsaCmpPred::kEq, mag, z64), z64, bits));
          }
          keys[k] = env.Sel(is_null, z64, bits);
          b.StoreAt(tile_key_ptrs[k], p1k.iv, keys[k], sizeof(uint64_t));
          nm = b.Or(nm, env.Sel(is_null,
                                b.ConstI(SsaType::U16(),
                                         static_cast<int64_t>(1U << k)),
                                b.ConstI(SsaType::U16(), 0)));
        }
        b.StoreAt(tile_nms, p1k.iv, b.ZExt(nm, SsaType::U32()),
                  sizeof(uint32_t));
        SsaValueId h =
            b.Xor(b.ConstI64(std::bit_cast<int64_t>(0x9E3779B97F4A7C15ULL)),
                  b.ZExt(nm, SsaType::I64()));
        HashEquivMap key_hashes;
        for (size_t k = 0; k < ng; ++k) {
          const auto& kb = grouped.keys[k];
          const HashNormRule norm = kb.is_double
                                        ? HashNormRule::kDoubleCanonical
                                        : HashNormRule::kInt64Exact;
          const HashEquivKey key_spec =
              HashEquivKey::Single(0, norm, keys[k], 64, false);
          SsaValueId kh = key_hashes.Lookup(key_spec);
          if (kh == HashEquivMap::kNoHashValue) {
            kh = b.HashInt64(keys[k]);
            (void)key_hashes.Record(key_spec, kh);
          }
          h = b.HashCombine64(h, kh);
        }
        b.StoreAt(tile_hashes, p1k.iv, b.HashInt64(h), sizeof(uint64_t));
        (void)b.EndLoop(p1k, {});

        // Phase 1b (hash): probe buckets/keys and outline cold misses.
        auto p1p = b.BeginLoop(SsaRegionKind::kLoopVec, tag + ".kp", z64,
                               p1_count, std::array{z64}, 1);
        auto pw = b.BeginWhile("fg.row", std::array{p1p.carried[0]});
        const SsaValueId cur_nhit = pw.carried[0];
        const SsaValueId lane_p =
            from_p0 ? b.ZExt(b.LoadAt(tile_lanes, p1p.iv, SsaType::U32(),
                                      sizeof(uint32_t)),
                             SsaType::I64())
                    : p1p.iv;
        const SsaValueId hash_v =
            b.LoadAt(tile_hashes, p1p.iv, SsaType::I64(), sizeof(uint64_t));
        const SsaValueId key_null_mask = b.Trunc(
            b.LoadAt(tile_nms, p1p.iv, SsaType::U32(), sizeof(uint32_t)),
            SsaType::U16());
        const SsaValueId salt =
            b.Trunc(b.LShr(hash_v, b.ConstI64(32)), SsaType::U16());
        const std::array<SsaValueId, 2> pinits{b.And(hash_v, ts.bmask),
                                               u32_max};
        auto pwh = b.BeginWhile("fg.p", pinits);
        const SsaValueId idx = pwh.carried[0];
        const SsaValueId ent = b.Gep(ts.buckets, idx, 8);
        const SsaValueId ent_gid = b.Load(ent, SsaType::U32());
        const std::array<SsaValueId, 2> miss_y{idx, u32_max};
        b.BreakIf(b.ICmp(SsaCmpPred::kEq, ent_gid, u32_max), miss_y);
        const SsaValueId ent_salt =
            b.Load(b.Gep(ent, b.ConstI64(4), 1), SsaType::U16());
        EmitIfThen(
            b, b.ICmp(SsaCmpPred::kEq, ent_salt, salt), "fg.pk",
            [&] {
              const SsaValueId g64 = b.ZExt(ent_gid, SsaType::I64());
              SsaValueId eq =
                  b.ICmp(SsaCmpPred::kEq, b.LoadAt(ts.skn, g64, SsaType::U16()),
                         key_null_mask);
              const SsaValueId kbase =
                  b.Mul(g64, b.ConstI64(static_cast<int64_t>(ng)));
              for (size_t k = 0; k < ng; ++k) {
                const SsaValueId kv = b.LoadAt(
                    tile_key_ptrs[k], p1p.iv, SsaType::I64(), sizeof(uint64_t));
                const SsaValueId sk = b.LoadAt(
                    ts.skv, b.Add(kbase, b.ConstI64(static_cast<int64_t>(k))),
                    SsaType::I64());
                eq = b.And(eq, b.ICmp(SsaCmpPred::kEq, sk, kv));
              }
              const std::array<SsaValueId, 2> hit_y{idx, ent_gid};
              b.BreakIf(eq, hit_y);
            },
            SsaBranchHint::kLikely);
        const std::array<SsaValueId, 2> pnext{
            b.And(b.Add(idx, one64), ts.bmask), u32_max};
        const SsaValueId gid = b.EndLoop(pwh, pnext)[1];
        EmitIfThen(
            b, b.ICmp(SsaCmpPred::kEq, gid, u32_max), "fg.miss",
            [&] {
              const SsaValueId ok =
                  b.CallInternal(miss_helper_idx, std::array{fg_cold, lane_p},
                                 SsaType::Bool());
              EmitBailIf(b, b.Not(ok), z64);
              b.BreakIf(btrue, std::array{cur_nhit});
            },
            SsaBranchHint::kUnlikely);
        b.StoreAt(tile_gids, cur_nhit, gid, sizeof(uint32_t));
        for (size_t s = 0; s < tile_src_ptrs.size(); ++s) {
          if (tile_src_ptrs[s] != kInvalidSsaValue && need_src[s] != 0U) {
            const SsaValueId sv = b.LoadAt(tile_src_ptrs[s], p1p.iv,
                                           SsaType::U32(), sizeof(uint32_t));
            b.StoreAt(tile_src_ptrs[s], cur_nhit, sv, sizeof(uint32_t));
          }
        }
        const SsaValueId next_nhit = b.Add(cur_nhit, one64);
        b.BreakIf(btrue, std::array{next_nhit});
        const SsaValueId tile_nhit = b.EndLoop(pw, std::array{next_nhit})[0];
        n_hits = b.EndLoop(p1p, std::array{tile_nhit})[0];
      } else {
        auto p1 = b.BeginLoop(SsaRegionKind::kLoopVec, tag + ".k", z64,
                              p1_count, std::array{z64}, 1);
        auto row_w = b.BeginWhile("fg.row", std::array{p1.carried[0]});
        const SsaValueId cur_nhit = row_w.carried[0];
        SsaValueId lane = p1.iv;
        SsaValueId has_sel = bfalse;
        SsaValueId row = kInvalidSsaValue;
        std::vector<SsaValueId> row_for_src(k_star + 1U, z64);
        if (from_p0) {
          lane = b.ZExt(
              b.LoadAt(tile_lanes, p1.iv, SsaType::U32(), sizeof(uint32_t)),
              SsaType::I64());
          for (size_t s = 0; s < tile_src_ptrs.size(); ++s) {
            if (!is_live_src(s)) continue;
            row_for_src[s] = b.ZExt(b.LoadAt(tile_src_ptrs[s], p1.iv,
                                             SsaType::U32(), sizeof(uint32_t)),
                                    SsaType::I64());
          }
          row = row_for_src[0];
        } else {
          has_sel = fixed_has_sel.has_value()
                        ? (*fixed_has_sel ? btrue : bfalse)
                        : b.IsNotNullPtr(sel_ptr);
          row =
              fixed_has_sel.has_value()
                  ? (*fixed_has_sel
                         ? b.ZExt(b.LoadAt(sel_ptr, lane, SsaType::U32()),
                                  SsaType::I64())
                         : lane)
                  : EmitIfElse1(
                        b, has_sel, "fg.s", SsaType::I64(),
                        [&] {
                          return b.ZExt(b.LoadAt(sel_ptr, lane, SsaType::U32()),
                                        SsaType::I64());
                        },
                        [&] { return lane; });
          row_for_src.assign(k_star + 1U, row);
        }

        std::vector<SsaValueId> expr_col_rows;
        std::vector<std::vector<SsaExprVal>> evals(programs.size());
        std::vector<ProbedKeyHash> probed_hashes;
        std::vector<SsaValueId> key_hashes_ready(ng, kInvalidSsaValue);
        std::vector<SsaValueId> keys;
        SsaValueId key_null_mask = kInvalidSsaValue;
        SsaValueId hash_v = kInvalidSsaValue;

        for (const auto& op : ops) {
          switch (op.kind) {
            case StageProgram::OpKind::kHtProbe: {
              if (!from_p0) {
                emit_star_probe_op(op.scalar_id, has_sel, row_for_src,
                                   probed_hashes, cur_nhit);
              }
              break;
            }
            case StageProgram::OpKind::kProject: {
              const size_t e = op.scalar_id;
              if (fg_in_p1[e] == 0U) break;
              if (e == 0U && k_star > 0U && !grouped.expr_col_sources.empty() &&
                  expr_col_rows.empty()) {
                expr_col_rows.reserve(grouped.expr_col_sources.size());
                for (const uint8_t src : grouped.expr_col_sources) {
                  expr_col_rows.push_back(row_for_src[src]);
                }
              }
              const auto& fr = p1_frames[e];
              evals[e] = env.EvaluateScalar(
                  {.program = *programs[e],
                   .cols = fr.cols,
                   .literals = fr.literals,
                   .derived = fr.derived,
                   .imm_str_globals = fr.imm_str_globals,
                   .hoisted_num_lits = fr.hoisted_num_lits,
                   .physical = row,
                   .cached = fr.precomputed,
                   .assume_nonnull = fg_assume_nn,
                   .opt = use_opt_facts ? &proj_opts[e] : nullptr,
                   .needed = p1_needed[e],
                   .only_roots = p1_roots[e],
                   .col_rows = (k_star > 0U && e == 0U)
                                   ? span<const SsaValueId>{expr_col_rows}
                                   : span<const SsaValueId>{}});
              break;
            }
            case StageProgram::OpKind::kKeyPack: {
              keys.assign(ng, kInvalidSsaValue);
              key_hashes_ready.assign(ng, kInvalidSsaValue);
              SsaValueId nm = b.ConstI(SsaType::U16(), 0);
              for (size_t k = 0; k < ng; ++k) {
                const auto& kb = grouped.keys[k];
                SsaValueId bits = kInvalidSsaValue;
                SsaValueId is_null = bfalse;
                if (kb.expr_index !=
                    JitInt64Kernels::StageGroupKeyBinding::kDirectInput) {
                  const auto& ln =
                      evals[kb.expr_index]
                           [root_id_of(kb.expr_index, kb.root_index)]
                               .value;
                  bits = ln.bits;
                  is_null = ln.is_null;
                } else {
                  const SsaValueId kr =
                      k_star > 0U ? row_for_src[kb.row_source] : row;
                  const SsaValueId dkn = ts.dk_n[k];
                  is_null = read_bm_null(dkn, kr);
                  const ProbedKeyHash* matched_ph = nullptr;
                  if (!grouped.is_dense && !kb.is_double &&
                      !probed_hashes.empty()) {
                    const HashEquivKey probe_target = HashEquivKey::Single(
                        0, HashNormRule::kInt64Exact, kb.row_source, 64, false);
                    for (const auto& ph : probed_hashes) {
                      if (ph.equiv.Matches(probe_target)) {
                        matched_ph = &ph;
                        break;
                      }
                    }
                  }
                  if (matched_ph != nullptr) {
                    const SsaValueId dkv = ts.dk_v[k];
                    const SsaValueId same_ptr =
                        fg_hreuse_same_ptr[k] != kInvalidSsaValue
                            ? fg_hreuse_same_ptr[k]
                            : b.ICmp(SsaCmpPred::kEq, dkv,
                                     matched_ph->keys_ptr);
                    const SsaValueId guard =
                        IsConstFalse(b.Program(), is_null)
                            ? same_ptr
                            : b.And(same_ptr, b.Not(is_null));
                    const std::array<SsaType, 2> rts{SsaType::I64(),
                                                     SsaType::I64()};
                    auto ih = b.BeginIf("fg.hreuse", guard, rts,
                                        SsaBranchHint::kLikely);
                    const std::array<SsaValueId, 2> ty{matched_ph->key_val,
                                                       matched_ph->hash_val};
                    b.BeginElse(ih, ty);
                    const SsaValueId loaded =
                        IsConstFalse(b.Program(), is_null)
                            ? b.LoadAt(dkv, kr, SsaType::I64())
                            : EmitIfElse1(
                                  b, is_null, "fg.dk", SsaType::I64(),
                                  [&] { return z64; },
                                  [&] {
                                    return b.LoadAt(dkv, kr, SsaType::I64());
                                  });
                    const std::array<SsaValueId, 2> fy{loaded,
                                                       b.HashInt64(loaded)};
                    const auto res = b.EndIf(ih, fy);
                    bits = res[0];
                    key_hashes_ready[k] = res[1];
                  } else if (IsConstFalse(b.Program(), is_null)) {
                    bits = b.LoadAt(ts.dk_v[k], kr, SsaType::I64());
                  } else {
                    bits = EmitIfElse1(
                        b, is_null, "fg.dk", SsaType::I64(),
                        [&] { return z64; },
                        [&] {
                          return b.LoadAt(ts.dk_v[k], kr, SsaType::I64());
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
              const size_t hash_op_idx = static_cast<size_t>(&op - ops.data());
              const bool use_prehashed =
                  hash_op_idx < hash_reuse.size() &&
                  hash_reuse[hash_op_idx] != HashEquivMap::kNoHashValue;
              SsaValueId h = b.Xor(
                  b.ConstI64(std::bit_cast<int64_t>(0x9E3779B97F4A7C15ULL)),
                  b.ZExt(key_null_mask, SsaType::I64()));
              HashEquivMap key_hashes;
              for (size_t k = 0; k < ng; ++k) {
                const auto& kb = grouped.keys[k];
                const HashNormRule norm = kb.is_double
                                              ? HashNormRule::kDoubleCanonical
                                              : HashNormRule::kInt64Exact;
                const HashEquivKey key_spec =
                    HashEquivKey::Single(0, norm, keys[k], 64, false);
                SsaValueId kh = key_hashes.Lookup(key_spec);
                if (kh == HashEquivMap::kNoHashValue) {
                  kh = ((use_prehashed || ng > 1U) &&
                        key_hashes_ready[k] != kInvalidSsaValue)
                           ? key_hashes_ready[k]
                           : b.HashInt64(keys[k]);
                  (void)key_hashes.Record(key_spec, kh);
                }
                h = b.HashCombine64(h, kh);
              }
              hash_v = b.HashInt64(h);
              break;
            }
            case StageProgram::OpKind::kHtUpsertHit: {
              SsaValueId gid = kInvalidSsaValue;
              if (grouped.is_dense) {
                const SsaValueId k0 = keys[0];
                const SsaValueId is_n = b.ICmp(SsaCmpPred::kNe, key_null_mask,
                                               b.ConstI(SsaType::U16(), 0));
                auto dense_lookup = [&]() -> SsaValueId {
                  const SsaValueId off = b.Sub(k0, ts.dense_base);
                  return EmitIfElse1(
                      b, b.ICmp(SsaCmpPred::kULt, off, ts.dense_span), "fg.dr",
                      SsaType::U32(),
                      [&] {
                        return b.LoadAt(ts.dense_gids, off, SsaType::U32());
                      },
                      [&] { return u32_max; }, SsaBranchHint::kLikely);
                };
                gid = (ts.dense_null_gid == kInvalidSsaValue ||
                       IsConstFalse(b.Program(), is_n))
                          ? dense_lookup()
                          : EmitIfElse1(
                                b, is_n, "fg.dn", SsaType::U32(),
                                [&] {
                                  return b.Trunc(ts.dense_null_gid,
                                                 SsaType::U32());
                                },
                                dense_lookup, SsaBranchHint::kUnlikely);
              } else {
                const SsaValueId salt =
                    b.Trunc(b.LShr(hash_v, b.ConstI64(32)), SsaType::U16());
                const std::array<SsaValueId, 2> pinits{b.And(hash_v, ts.bmask),
                                                       u32_max};
                auto pwh = b.BeginWhile("fg.p", pinits);
                const SsaValueId idx = pwh.carried[0];
                const SsaValueId ent = b.Gep(ts.buckets, idx, 8);
                const SsaValueId ent_gid = b.Load(ent, SsaType::U32());
                const std::array<SsaValueId, 2> miss_y{idx, u32_max};
                b.BreakIf(b.ICmp(SsaCmpPred::kEq, ent_gid, u32_max), miss_y);
                const SsaValueId ent_salt =
                    b.Load(b.Gep(ent, b.ConstI64(4), 1), SsaType::U16());
                EmitIfThen(
                    b, b.ICmp(SsaCmpPred::kEq, ent_salt, salt), "fg.pk",
                    [&] {
                      const SsaValueId g64 = b.ZExt(ent_gid, SsaType::I64());
                      SsaValueId eq = b.ICmp(
                          SsaCmpPred::kEq,
                          b.LoadAt(ts.skn, g64, SsaType::U16()), key_null_mask);
                      const SsaValueId kbase =
                          b.Mul(g64, b.ConstI64(static_cast<int64_t>(ng)));
                      for (size_t k = 0; k < ng; ++k) {
                        const SsaValueId sk = b.LoadAt(
                            ts.skv,
                            b.Add(kbase, b.ConstI64(static_cast<int64_t>(k))),
                            SsaType::I64());
                        eq = b.And(eq, b.ICmp(SsaCmpPred::kEq, sk, keys[k]));
                      }
                      const std::array<SsaValueId, 2> hit_y{idx, ent_gid};
                      b.BreakIf(eq, hit_y);
                    },
                    SsaBranchHint::kLikely);
                const std::array<SsaValueId, 2> pnext{
                    b.And(b.Add(idx, one64), ts.bmask), u32_max};
                gid = b.EndLoop(pwh, pnext)[1];
              }

              EmitIfThen(
                  b, b.ICmp(SsaCmpPred::kEq, gid, u32_max), "fg.miss",
                  [&] {
                    const SsaValueId ok = b.CallInternal(
                        miss_helper_idx, std::array{fg_cold, lane},
                        SsaType::Bool());
                    EmitBailIf(b, b.Not(ok), z64);
                    b.BreakIf(btrue, std::array{cur_nhit});
                  },
                  SsaBranchHint::kUnlikely);
              b.StoreAt(tile_gids, cur_nhit, gid, sizeof(uint32_t));
              for (size_t s = 0; s < tile_src_ptrs.size(); ++s) {
                if (tile_src_ptrs[s] != kInvalidSsaValue && need_src[s] != 0U) {
                  b.StoreAt(tile_src_ptrs[s], cur_nhit,
                            b.Trunc(row_for_src[s], SsaType::U32()),
                            sizeof(uint32_t));
                }
              }
              break;
            }
            default:
              break;
          }
        }
        const SsaValueId next_nhit = b.Add(cur_nhit, one64);
        b.BreakIf(btrue, std::array{next_nhit});
        const SsaValueId tile_nhit = b.EndLoop(row_w, std::array{next_nhit})[0];
        n_hits = b.EndLoop(p1, std::array{tile_nhit})[0];
      }

      // Phase 2: agg expressions (scoped strictly to agg roots) and SoA
      // updates over compacted hits `[0, n_hits)`.
      EmitIfThen(
          b, b.ICmp(SsaCmpPred::kNe, n_hits, z64), tag + ".p2",
          [&] {
            std::vector<ExprFrame> p2_frames(programs.size());
            for (size_t e = 0; e < programs.size(); ++e) {
              if (fg_in_p2[e] == 0U) continue;
              p2_frames[e].imm_str_globals = p1_frames[e].imm_str_globals;
              load_expr_frame(e, p2_needed[e], &p2_frames[e]);
            }
            const SsaValueId fg_agg_scales =
                fg_any_expr_dec64 ? fg_ptr(offsetof(FgHot, agg_col_scales))
                                  : kInvalidSsaValue;
            const SsaValueId fg_da_vals_arr =
                fg_any_direct_agg_val ? fg_ptr(offsetof(FgHot, direct_agg_vals))
                                      : kInvalidSsaValue;
            const SsaValueId fg_da_nulls_arr =
                fg_any_direct_agg_null
                    ? fg_ptr(offsetof(FgHot, direct_agg_nulls))
                    : kInvalidSsaValue;
            const SsaValueId fg_w0_arr =
                fg_any_window_sum ? fg_ptr(offsetof(FgHot, w0_per_agg))
                                  : kInvalidSsaValue;
            std::vector<SsaValueId> p2_da_vals(reduce_aggs.size(),
                                               kInvalidSsaValue);
            std::vector<SsaValueId> p2_da_nulls(reduce_aggs.size(),
                                                kInvalidSsaValue);
            std::vector<SsaValueId> p2_w0(reduce_aggs.size(), kInvalidSsaValue);
            for (size_t a = 0; a < reduce_aggs.size(); ++a) {
              if (reduce_aggs[a].expr_index == StageAggBinding::kDirectInput &&
                  fg_specs[a].kind != Agg::kCountStar) {
                if (!fg_assume_nn && fg_specs[a].nullable) {
                  p2_da_nulls[a] = b.LoadAt(fg_da_nulls_arr,
                                            b.ConstI64(static_cast<int64_t>(a)),
                                            SsaType::Ptr(in_a));
                }
                if (ReadsAggValue(fg_specs[a].kind)) {
                  p2_da_vals[a] = b.LoadAt(fg_da_vals_arr,
                                           b.ConstI64(static_cast<int64_t>(a)),
                                           SsaType::Ptr(in_a));
                }
              }
              if (fg_slots[a].window_sum) {
                p2_w0[a] =
                    b.LoadAt(fg_w0_arr, b.ConstI64(static_cast<int64_t>(a)),
                             SsaType::I64());
              }
            }
            auto p2 = b.BeginLoop(SsaRegionKind::kLoopVec, tag + ".a", z64,
                                  n_hits, {}, 1);
            const SsaValueId m = p2.iv;
            const SsaValueId gid =
                b.LoadAt(tile_gids, m, SsaType::U32(), sizeof(uint32_t));
            const SsaValueId group_ptr =
                b.Gep(soa_buf,
                      b.Mul(b.ZExt(gid, SsaType::I64()),
                            b.ConstI64(static_cast<int64_t>(fg_stride))),
                      8);
            std::vector<SsaValueId> p2_rows(k_star + 1U, z64);
            for (size_t s = 0; s < need_src.size(); ++s) {
              if (need_src[s] != 0U) {
                p2_rows[s] = b.ZExt(b.LoadAt(tile_src_ptrs[s], m,
                                             SsaType::U32(), sizeof(uint32_t)),
                                    SsaType::I64());
              }
            }
            std::vector<std::vector<SsaExprVal>> p2_evals(programs.size());
            std::vector<SsaValueId> p2_expr_col_rows;
            if (k_star > 0U && !grouped.expr_col_sources.empty() &&
                !programs.empty() && fg_in_p2[0] != 0U) {
              p2_expr_col_rows.reserve(grouped.expr_col_sources.size());
              for (const uint8_t src : grouped.expr_col_sources) {
                p2_expr_col_rows.push_back(p2_rows[src]);
              }
            }
            for (size_t e = 0; e < programs.size(); ++e) {
              if (fg_in_p2[e] == 0U) continue;
              const auto& fr = p2_frames[e];
              p2_evals[e] = env.EvaluateScalar(
                  {.program = *programs[e],
                   .cols = fr.cols,
                   .literals = fr.literals,
                   .derived = fr.derived,
                   .imm_str_globals = fr.imm_str_globals,
                   .hoisted_num_lits = fr.hoisted_num_lits,
                   .physical = p2_rows[0],
                   .cached = fr.precomputed,
                   .assume_nonnull = fg_assume_nn,
                   .opt = use_opt_facts ? &proj_opts[e] : nullptr,
                   .needed = p2_needed[e],
                   .only_roots = p2_roots[e],
                   .col_rows = (k_star > 0U && e == 0U)
                                   ? span<const SsaValueId>{p2_expr_col_rows}
                                   : span<const SsaValueId>{}});
            }
            for (const auto& op : ops) {
              if (op.kind != StageProgram::OpKind::kAggUpdate) continue;
              const size_t a = op.scalar_id;
              const auto& ab = reduce_aggs[a];
              const auto& sp = fg_specs[a];
              const auto& sl = fg_slots[a];
              SsaValueId valid = kInvalidSsaValue;
              SsaValueId raw = kInvalidSsaValue;
              if (ab.expr_index != StageAggBinding::kDirectInput) {
                const auto& ev = p2_evals[ab.expr_index][root_id_of(
                    ab.expr_index, ab.root_index)];
                valid = env.Bnot(ev.value.is_null);
                if (IsDec64SumSpec(sp)) {
                  if (ev.dec.i128_val == kInvalidSsaValue) {
                    EmitBailIf(b, valid, z64);
                    raw = z64;
                  } else {
                    const SsaValueId exp_sc =
                        b.ZExt(b.LoadAt(fg_agg_scales,
                                        b.ConstI64(static_cast<int64_t>(a)),
                                        SsaType::U8()),
                               SsaType::I64());
                    const SsaValueId in_rng =
                        b.ICmp(SsaCmpPred::kULt,
                               b.Add(ev.dec.i128_val, dec64_lim_minus_1),
                               dec64_span_2x);
                    EmitBailIf(
                        b,
                        env.Band(valid,
                                 b.Not(b.And(b.ICmp(SsaCmpPred::kEq,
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
                        ? p2_rows[grouped.direct_agg_sources[a]]
                        : p2_rows[0];
                if (!fg_assume_nn && sp.nullable) {
                  valid = env.Bnot(read_bm_null(p2_da_nulls[a], ar));
                }
                if (ReadsAggValue(sp.kind)) {
                  raw = b.LoadAt(p2_da_vals[a], ar, SsaType::I64());
                }
              }
              EmitSoaCheckAndUpdateSsa(b, group_ptr, sl, sp.kind, valid, raw,
                                       p2_w0[a], z64);
            }
            (void)b.EndLoop(p2, {});
          },
          SsaBranchHint::kLikely);
    };

    if (split_star_p0) {
      // Phase 0 (decoupled star steps): run one tight loop per star step with
      // all `StarProbeStepRuntime` fields hoisted, hit count held in a scalar
      // loop-carried PHI, and null-reject bumped directly in the cold null path
      // (zero-initialized by `RunFusedGroupedAggStage::reset_miss`).
      const SsaValueId sn_out_all =
          !fg_assume_nn ? cold_ptr(offsetof(FgCold, out_step_null_rej), cnt_a)
                        : kInvalidSsaValue;
      auto run_star_step_stage = [&](size_t s, SsaValueId in_n,
                                     auto&& cont) -> void {
        const auto& step = grouped.star_steps[s];
        const SsaValueId st_p =
            b.Gep(fg_star_steps,
                  b.ConstI64(static_cast<int64_t>(s * sizeof(StRt))), 1);
        const SsaValueId keys_ptr =
            ld_in(st_p, offsetof(StRt, keys), SsaType::Ptr(in_a));
        const SsaValueId p0_param =
            ld_in(st_p, offsetof(StRt, param0), SsaType::I64());
        const bool need_brow = !step.is_semi && !step.is_anti;
        using L = StageProgram::HtLayout;
        const SsaValueId tbl =
            step.layout != L::kSingleton
                ? ld_in(st_p, offsetof(StRt, table_ptr), SsaType::Ptr(in_a))
                : kInvalidSsaValue;
        const SsaValueId p1_param =
            (step.layout == L::kDirectArray || step.layout == L::kBitset ||
             (step.layout == L::kSingleton && need_brow))
                ? ld_in(st_p, offsetof(StRt, param1), SsaType::I64())
                : kInvalidSsaValue;
        const SsaValueId ents =
            (step.layout == L::kFlatAoS16 && need_brow)
                ? ld_in(st_p, offsetof(StRt, entries), SsaType::Ptr(in_a))
                : kInvalidSsaValue;
        const SsaValueId knulls =
            (!fg_assume_nn && step.key_nullable)
                ? ld_in(st_p, offsetof(StRt, key_nulls), SsaType::Ptr(in_a))
                : kInvalidSsaValue;
        const SsaValueId s_idx = b.ConstI64(static_cast<int64_t>(s));
        auto bump_null_rej = [&] {
          EmitIfThen(b, b.IsNotNullPtr(sn_out_all), "fg.sninc", [&] {
            const SsaValueId np = b.Gep(sn_out_all, s_idx, sizeof(uint64_t));
            b.Store(np, b.Add(b.Load(np, SsaType::I64()), one64));
          });
        };
        const std::array<SsaValueId, 1> inits{z64};
        auto lp =
            b.BeginLoop(SsaRegionKind::kLoopVec, tag + ".s" + std::to_string(s),
                        z64, in_n, inits, 1);
        auto sw = b.BeginWhile("fg.sp", lp.carried);
        const SsaValueId cur_out = sw.carried[0];
        const std::array<SsaValueId, 1> skip_y{cur_out};
        SsaValueId lane = lp.iv;
        const SsaValueId has_sel = fixed_has_sel.has_value()
                                       ? (*fixed_has_sel ? btrue : bfalse)
                                       : b.IsNotNullPtr(sel_ptr);
        SsaValueId row = kInvalidSsaValue;
        if (s == 0U) {
          row =
              fixed_has_sel.has_value()
                  ? (*fixed_has_sel
                         ? b.ZExt(b.LoadAt(sel_ptr, lane, SsaType::U32()),
                                  SsaType::I64())
                         : lane)
                  : EmitIfElse1(
                        b, has_sel, "fg.s", SsaType::I64(),
                        [&] {
                          return b.ZExt(b.LoadAt(sel_ptr, lane, SsaType::U32()),
                                        SsaType::I64());
                        },
                        [&] { return lane; });
        } else {
          row = b.ZExt(b.LoadAt(tile_src_ptrs[0], lp.iv, SsaType::U32(),
                                sizeof(uint32_t)),
                       SsaType::I64());
        }
        const SsaValueId krow =
            (s == 0U || step.key_source == 0U)
                ? row
                : b.ZExt(b.LoadAt(tile_src_ptrs[step.key_source], lp.iv,
                                  SsaType::U32(), sizeof(uint32_t)),
                         SsaType::I64());
        SsaValueId key_is_null = bfalse;
        if (!fg_assume_nn && step.key_source == 0U) {
          key_is_null = env.Band(has_sel, b.ICmp(SsaCmpPred::kEq, krow,
                                                 b.ConstI64(kNullRowIndex)));
        }
        if (!fg_assume_nn && step.key_nullable) {
          key_is_null = EmitIfElse1(
              b, key_is_null, "fg.skc", SsaType::Bool(), [&] { return btrue; },
              [&] {
                return EmitIfElse1(
                    b, b.IsNotNullPtr(knulls), "fg.skn", SsaType::Bool(),
                    [&] {
                      return b.LoadBit(knulls, krow, 1, /*maybe_absent=*/false,
                                       /*rotate=*/false);
                    },
                    [&] { return bfalse; });
              },
              SsaBranchHint::kUnlikely);
        }
        auto probe_step = [&]() -> SsaValueId {
          const SsaValueId key = b.LoadAt(keys_ptr, krow, SsaType::I64());
          const SsaValueId start = step.layout == L::kFlatAoS16
                                       ? b.And(b.HashInt64(key), p0_param)
                                       : kInvalidSsaValue;
          const SsaValueId head = EmitHtLookupScalarSsa(
              b, step.layout, tbl, p0_param, p1_param, key, start);
          const SsaValueId hit =
              b.ICmp(SsaCmpPred::kNe, head,
                     b.ConstI64(std::bit_cast<int64_t>(FlatAoS16Slot::kEmpty)));
          const SsaValueId pass = step.is_anti ? b.Not(hit) : hit;
          b.BreakIf(b.Not(pass), skip_y);
          if (!need_brow) return z64;
          if (step.layout == L::kFlatAoS16) {
            return b.ZExt(EmitIfElse1(
                              b, b.IsNotNullPtr(ents), "fg.spe", SsaType::U32(),
                              [&] {
                                return b.Trunc(b.Load(b.Gep(ents, head, 16),
                                                      SsaType::I64()),
                                               SsaType::U32());
                              },
                              [&] { return b.ConstI(SsaType::U32(), 0); }),
                          SsaType::I64());
          }
          return b.ZExt(b.Trunc(head, SsaType::U32()), SsaType::I64());
        };
        SsaValueId brow64 = z64;
        if (!fg_assume_nn && (step.key_source == 0U || step.key_nullable)) {
          if (!step.is_anti) {
            EmitIfThen(
                b, key_is_null, "fg.snull",
                [&] {
                  bump_null_rej();
                  b.BreakIf(btrue, skip_y);
                },
                SsaBranchHint::kUnlikely);
            brow64 = probe_step();
          } else {
            auto nif =
                b.BeginIf("fg.snull", key_is_null, std::array{SsaType::I64()},
                          SsaBranchHint::kUnlikely);
            bump_null_rej();
            b.BeginElse(nif, std::array{z64});
            const SsaValueId pr = probe_step();
            brow64 = b.EndIf(nif, std::array{pr})[0];
          }
        } else {
          brow64 = probe_step();
        }
        const SsaValueId lane_out =
            s == 0U ? lane
                    : b.ZExt(b.LoadAt(tile_lanes, lp.iv, SsaType::U32(),
                                      sizeof(uint32_t)),
                             SsaType::I64());
        b.StoreAt(tile_lanes, cur_out, b.Trunc(lane_out, SsaType::U32()),
                  sizeof(uint32_t));
        if (s == 0U) {
          b.StoreAt(tile_src_ptrs[0], cur_out, b.Trunc(row, SsaType::U32()),
                    sizeof(uint32_t));
        } else {
          for (size_t prev = 0; prev <= s; ++prev) {
            if (!is_live_src(prev)) continue;
            const SsaValueId pv = b.LoadAt(tile_src_ptrs[prev], lp.iv,
                                           SsaType::U32(), sizeof(uint32_t));
            b.StoreAt(tile_src_ptrs[prev], cur_out, pv, sizeof(uint32_t));
          }
        }
        if (need_brow) {
          b.StoreAt(tile_src_ptrs[s + 1U], cur_out,
                    b.Trunc(brow64, SsaType::U32()), sizeof(uint32_t));
        }
        const std::array<SsaValueId, 1> next_y{b.Add(cur_out, one64)};
        b.BreakIf(btrue, next_y);
        const auto sw_out = b.EndLoop(sw, next_y);
        const auto lp_out = b.EndLoop(lp, sw_out);
        const SsaValueId sh_out =
            cold_ptr(offsetof(FgCold, out_step_hits), cnt_a);
        EmitIfThen(b, b.IsNotNullPtr(sh_out), "fg.shw",
                   [&] { b.StoreAt(sh_out, s_idx, lp_out[0]); });
        if (s + 1U < k_star) {
          EmitIfThen(
              b, b.ICmp(SsaCmpPred::kNe, lp_out[0], z64),
              tag + ".n" + std::to_string(s + 1U),
              [&] { cont(s + 1U, lp_out[0]); }, SsaBranchHint::kLikely);
        } else {
          EmitIfThen(
              b, b.ICmp(SsaCmpPred::kNe, lp_out[0], z64), tag + ".p12",
              [&] { emit_p1_and_p2(lp_out[0], /*from_p0=*/true); },
              SsaBranchHint::kLikely);
        }
      };
      std::function<void(size_t, SsaValueId)> rec_step = [&](size_t s,
                                                             SsaValueId in_n) {
        run_star_step_stage(s, in_n, rec_step);
      };
      rec_step(0U, count_arg);
    } else {
      emit_p1_and_p2(count_arg, /*from_p0=*/false);
    }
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
    const SsaValueId out = cold_ptr(field_off, cnt_a);
    EmitIfThen(b, b.IsNotNullPtr(out), std::move(tag), [&] {
      for (size_t s = 0; s < k_star; ++s) {
        const SsaValueId idx = b.ConstI64(static_cast<int64_t>(s));
        b.StoreAt(out, idx, b.LoadAt(buf, idx, SsaType::I64()));
      }
    });
  };
  if (k_star > 0U && !direct_star_counts) {
    flush_star_counts(offsetof(FgCold, out_step_hits), star_hit_buf, "fg.sh");
    if (!fg_assume_nn) {
      flush_star_counts(offsetof(FgCold, out_step_null_rej), star_nrej_buf,
                        "fg.sn");
    }
  }
  b.Return(count_arg);
  return std::move(b).Finish();
}

// ---------------------------------------------------------------------------
// Reusable Lane-Polymorphic Vector (`W >= 2`) Expression Engine (Slices 2-4)
// ---------------------------------------------------------------------------

namespace {

using SsaBmWords = std::unordered_map<SsaValueId, SsaValueId>;

struct SsaVecLane {
  SsaValueId v{kInvalidSsaValue};
  SsaValueId is_null{kInvalidSsaValue};
  bool is_double{false};
  bool is_slice{false};
  SsaValueId slice_hi{kInvalidSsaValue};
  SsaValueId slice_base{kInvalidSsaValue};
  SsaValueId slice_lit_inl{kInvalidSsaValue};
  bool slice_always_inl{false};
  bool slice_never_inl{false};
};

struct SsaVecChecked {
  SsaVecLane value;
  SsaValueId failed{kInvalidSsaValue};
};

struct SsaSimdDecCmp {
  SsaValueId bound_vec{kInvalidSsaValue};
  SsaValueId is_const{kInvalidSsaValue};
  SsaValueId const_val{kInvalidSsaValue};
  SsaCmpPred pred{SsaCmpPred::kEq};
  bool lit_on_rhs{false};
  bool prepared{false};
};

struct SsaSimdDecOp {
  SsaValueId scale_i64{kInvalidSsaValue};
  std::optional<uint8_t> static_scale{};
  SsaValueId lit_vec{kInvalidSsaValue};
  SsaSimdDecCmp cmp{};
  SsaValueId l_mul_vec{kInvalidSsaValue};
  SsaValueId r_mul_vec{kInvalidSsaValue};
  bool needs_l_mul{false};
  bool needs_r_mul{false};
  bool is_dec_op{false};
};

struct SsaSimdDecFrame {
  std::vector<SsaSimdDecOp> ops;
  bool has_numeric{false};
  bool may_deopt_in_loop{false};
};

struct SsaSimdSliceLit {
  SsaValueId lo_vec{kInvalidSsaValue};
  SsaValueId hi_vec{kInvalidSsaValue};
  SsaValueId body_ptr{kInvalidSsaValue};
  SsaValueId is_inl_i1{kInvalidSsaValue};
  bool always_inl{false};
  bool never_inl{false};
  bool valid{false};
};

struct SsaSimdLikeInfo {
  std::optional<LikeShape> spec_shape{};
  SsaValueId needle_len{kInvalidSsaValue};
  SsaValueId needle_len32_v{kInvalidSsaValue};
  SsaValueId w1{kInvalidSsaValue};
  SsaValueId pat_len{kInvalidSsaValue};
  SsaValueId pat_data{kInvalidSsaValue};
  SsaValueId pfx_val_v{kInvalidSsaValue};
  SsaValueId pfx_mask_v{kInvalidSsaValue};
  SsaValueId hi_val_v{kInvalidSsaValue};
  SsaValueId hi_mask_v{kInvalidSsaValue};
  SsaValueId needle_le4{kInvalidSsaValue};
  SsaValueId needle_le12{kInvalidSsaValue};
  SsaValueId suf_data{kInvalidSsaValue};
  SsaValueId suf_val_v{kInvalidSsaValue};
  SsaValueId suf_mask_v{kInvalidSsaValue};
  SsaValueId needle_le8{kInvalidSsaValue};
  SsaValueId cnt_data{kInvalidSsaValue};
  SsaValueId b0{kInvalidSsaValue};
  SsaValueId b1{kInvalidSsaValue};
  SsaValueId off_diff{kInvalidSsaValue};
  SsaValueId like_kind{kInvalidSsaValue};
  SsaValueId is_exact{kInvalidSsaValue};
  SsaValueId pat_lo_vec{kInvalidSsaValue};
  SsaValueId pat_hi_vec{kInvalidSsaValue};
  SsaValueId pat_is_inl{kInvalidSsaValue};
};

struct SsaSimdSliceFrame {
  std::vector<SsaSimdSliceLit> lits;
  std::unordered_map<uint32_t, SsaSimdLikeInfo> likes;
  bool has_slice{false};
  bool may_deopt_in_loop{false};
};

struct SsaVecExprEnv {
  SsaExprEnv& senv;
  LambSsaBuilder& b;
  uint8_t W{1};
  SsaValueId deopt_ret{kInvalidSsaValue};
  const LambScalar* filter{nullptr};
  span<const LambScalar* const> programs{};
  span<const uint8_t> input_columns{};
  span<const JitInt64Kernels::Impl::DerivedShapeSpec> shape_specs{};

  SsaType V64() const noexcept { return SsaType::I64(W); }
  SsaType V32() const noexcept { return SsaType::I32(W); }
  SsaType VU32() const noexcept { return SsaType::U32(W); }
  SsaType VF64() const noexcept { return SsaType::F64(W); }
  SsaType V1() const noexcept { return SsaType::Bool(W); }

  SsaValueId Vi64(uint64_t c) {
    return b.ConstI64(std::bit_cast<int64_t>(c), W);
  }
  SsaValueId Vi32(uint32_t c) {
    return b.ConstI(V32(), static_cast<int64_t>(static_cast<int32_t>(c)));
  }
  SsaValueId Vi1(bool c) { return b.ConstBool(c, W); }
  SsaValueId Vf(double c) { return b.ConstF64(c, W); }
  SsaValueId Splat64(SsaValueId s) { return b.Splat(s, W); }
  SsaValueId Splat32(SsaValueId s) { return b.Splat(s, W); }
  SsaValueId Splat1(SsaValueId s) { return b.Splat(s, W); }
  SsaValueId SplatF(SsaValueId s) { return b.Splat(s, W); }

  std::optional<uint8_t> FindShapeTag(uint32_t frame, uint32_t src_slot,
                                      DK dk) const noexcept {
    for (const auto& s : shape_specs) {
      if (s.frame == frame && s.src_slot == src_slot && s.kind == dk) {
        return s.shape_tag;
      }
    }
    return std::nullopt;
  }

  void EmitDeoptIf(SsaValueId cond) {
    if (IsConstFalse(b.Program(), cond)) return;
    const SsaValueId sc =
        b.Program().insts[cond].type.IsVector() ? b.ReduceOr(cond) : cond;
    EmitIfThen(
        b, sc, "simd.deopt", [&] { b.Return(deopt_ret); },
        SsaBranchHint::kUnlikely);
  }

  SsaValueId ToVf64(const SsaVecLane& x) {
    return x.is_double ? x.v : b.SIToFP(x.v, VF64());
  }
  SsaExprLane ToSsa(const SsaVecLane& x) const noexcept {
    return {x.v, x.is_null, x.is_double};
  }
  SsaVecLane FromSsa(const SsaExprLane& x) {
    const bool is_fp_val =
        b.Program().insts[x.bits].type.kind == SsaScalarKind::kF64;
    const SsaValueId v =
        (x.is_double && !is_fp_val) ? b.BitCast(x.bits, VF64()) : x.bits;
    return {v, x.is_null, x.is_double};
  }
  SsaValueId AsI64(const SsaVecLane& x) {
    return x.is_double ? b.BitCast(x.v, V64()) : x.v;
  }
  SsaValueId AsBitsV(SsaValueId x) {
    return b.Program().insts[x].type.kind == SsaScalarKind::kF64
               ? b.BitCast(x, V64())
               : x;
  }
  SsaValueId IsInfF(SsaValueId f) {
    return b.FCmp(SsaCmpPred::kOEq, b.FAbs(f),
                  Vf(std::numeric_limits<double>::infinity()));
  }
  SsaValueId IsFinF(SsaValueId f) {
    return b.FCmp(SsaCmpPred::kOLt, b.FAbs(f),
                  Vf(std::numeric_limits<double>::infinity()));
  }
  SsaValueId PackMask(SsaValueId vkeep) {
    return b.BitMask(vkeep, SsaType::I64());
  }
  SsaValueId PopcntMask(SsaValueId vkeep) { return b.Popcnt(PackMask(vkeep)); }
  SsaValueId BmSlice(SsaValueId bm_word, SsaValueId bit_off) {
    if (bm_word == kInvalidSsaValue) return Vi1(false);
    return b.BitCast(b.LShr(bm_word, bit_off), V1());
  }
  SsaValueId LoadBmWord(SsaValueId bm, SsaValueId word_idx) {
    return EmitIfElse1(
        b, b.IsNullPtr(bm), "vbm.null", SsaType::I64(),
        [&] { return b.ConstI64(0); },
        [&] { return b.LoadAt(bm, word_idx, SsaType::I64()); });
  }
  SsaValueId LoadBmSliceAt(SsaValueId bm, SsaValueId lane_base) {
    return EmitIfElse1(
        b, b.IsNullPtr(bm), "rbm.0", V1(), [&] { return Vi1(false); },
        [&] {
          if (W <= 8U) {
            SsaValueId byte_v =
                b.LoadAt(bm, b.LShr(lane_base, b.ConstI64(3)), SsaType::U8());
            if (W < 8U) {
              const SsaValueId sh =
                  b.Trunc(b.And(lane_base, b.ConstI64(7)), SsaType::U8());
              byte_v = b.LShr(byte_v, sh);
            }
            return b.BitCast(byte_v, V1());
          }
          const SsaValueId wv =
              b.LoadAt(bm, b.LShr(lane_base, b.ConstI64(6)), SsaType::I64());
          return BmSlice(wv, b.And(lane_base, b.ConstI64(63)));
        });
  }
  SsaValueId LoadVecLane(bool flt, SsaValueId base, SsaValueId idx,
                         uint32_t align = alignof(int64_t),
                         bool nofpclass = false) {
    return b.LoadAt(base, idx, flt ? VF64() : V64(), align, false, nofpclass);
  }
  SsaValueId GatherVecLane(bool flt, SsaValueId base, SsaValueId rows,
                           SsaValueId mask) {
    return b.Gather(base, rows, mask, flt ? Vf(0.0) : Vi64(0),
                    flt ? VF64() : V64(), alignof(int64_t));
  }
  SsaValueId GatherBmAt(SsaValueId bm, SsaValueId rows, SsaValueId mask) {
    return EmitIfElse1(
        b, b.IsNullPtr(bm), "gbm.0", V1(), [&] { return Vi1(false); },
        [&] {
          const SsaValueId widx = b.LShr(rows, Vi64(6));
          const SsaValueId bidx = b.And(rows, Vi64(63));
          const SsaValueId words =
              b.Gather(bm, widx, mask, Vi64(0), V64(), alignof(uint64_t));
          const SsaValueId bit = b.And(b.LShr(words, bidx), Vi64(1));
          return b.ICmp(SsaCmpPred::kNe, bit, Vi64(0));
        });
  }
  std::tuple<SsaValueId, SsaValueId, SsaValueId> LoadSelectedRows(
      SsaValueId rows_ptr, SsaValueId idx, SsaValueId end, std::string tag) {
    const SsaValueId rem = b.Sub(end, idx);
    const SsaValueId is_full = b.ICmp(SsaCmpPred::kUGe, rem, b.ConstI64(W));
    const std::array<SsaType, 2> rts{VU32(), V1()};
    auto ih = b.BeginIf(std::move(tag), is_full, rts, SsaBranchHint::kLikely);
    const SsaValueId full_rows =
        b.LoadAt(rows_ptr, idx, VU32(), alignof(uint32_t));
    const std::array<SsaValueId, 2> full_y{full_rows, Vi1(true)};
    b.BeginElse(ih, full_y);
    const SsaValueId ramp = b.Iota(b.ConstI(SsaType::U32(), 0), VU32());
    const SsaValueId tail_mask = b.ICmp(
        SsaCmpPred::kULt, ramp, b.Splat(b.Trunc(rem, SsaType::U32()), W));
    const SsaValueId tail_rows =
        b.MaskedLoad(rows_ptr, idx, tail_mask, b.ConstI(VU32(), 0), VU32(),
                     alignof(uint32_t));
    const std::array<SsaValueId, 2> tail_y{tail_rows, tail_mask};
    const auto out = b.EndIf(ih, tail_y);
    return {b.ZExt(out[0], V64()), out[1],
            b.Select(is_full, b.ConstI64(W), rem)};
  }

  SsaValueId SliceLen32V(SsaValueId lo_v) {
    if constexpr (std::endian::native == std::endian::little) {
      return b.Trunc(lo_v, V32());
    } else {
      return b.Trunc(b.LShr(lo_v, Vi64(32)), V32());
    }
  }
  SsaValueId SlicePfxBe32V(SsaValueId lo_v) {
    if constexpr (std::endian::native == std::endian::little) {
      return b.ByteSwap(b.Trunc(b.LShr(lo_v, Vi64(32)), V32()));
    } else {
      return b.Trunc(lo_v, V32());
    }
  }
  SsaValueId SliceTailBe64V(SsaValueId hi_v) {
    if constexpr (std::endian::native == std::endian::little) {
      return b.ByteSwap(hi_v);
    } else {
      return hi_v;
    }
  }
  SsaValueId SwarAsciiCaseV(SsaValueId w, bool upper, uint64_t hi_mask) {
    const SsaValueId w_lo = b.And(w, Vi64(0x7F7F7F7F7F7F7F7FULL));
    const SsaValueId add_c =
        Vi64(upper ? 0x1F1F1F1F1F1F1F1FULL : 0x3F3F3F3F3F3F3F3FULL);
    const SsaValueId sub_c =
        Vi64(upper ? 0xFAFAFAFAFAFAFAFAULL : 0xDADADADADADADADAULL);
    const SsaValueId is_hit =
        b.And(b.And(b.And(b.Not(w), b.Add(w_lo, add_c)), b.Sub(sub_c, w_lo)),
              Vi64(hi_mask));
    const SsaValueId bit = b.LShr(is_hit, Vi64(2));
    return upper ? b.Xor(w, bit) : b.Or(w, bit);
  }

  SsaSimdDecFrame BuildSimdDecFrame(
      const LambScalar& program, span<const SsaInputBinding> cols,
      SsaValueId literals, span<const SsaHoistedNumLit> hoisted_lits,
      span<const uint8_t> needed = {},
      span<const LambScalar::DecimalInput> out_dec = {}) {
    SsaSimdDecFrame fr;
    const size_t n = program.code.size();
    for (size_t id = 0; id < n; ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      if (program.code[id].type == VT::kNumeric) {
        fr.has_numeric = true;
        break;
      }
    }
    if (!fr.has_numeric) return fr;
    fr.ops.resize(n);
    std::vector<uint8_t> non_cmp_user(n, 0);
    for (size_t i = 0; i < n; ++i) {
      if (!needed.empty() && needed[i] == 0U) continue;
      const auto& inst = program.code[i];
      if (inst.kind == LK::kMask || inst.kind == LK::kDerivedFrame) continue;
      const bool is_cmp_bin =
          (inst.kind == LK::kBinary || inst.kind == LK::kNullIf) &&
          LambScalar::IsComparisonPredicate(inst.op);
      if (is_cmp_bin) {
        if (inst.kind == LK::kNullIf) non_cmp_user[inst.lhs] = 1;
        continue;
      }
      program.ForEachOperand(
          static_cast<uint32_t>(i),
          [&](uint32_t c, LambScalar::Mask) { non_cmp_user[c] = 1; });
    }
    if (!out_dec.empty()) {
      auto mark_root = [&](size_t ri, size_t rid) {
        if (ri < out_dec.size() &&
            out_dec[ri].layout == DecimalLayout::kDec64 && rid < n &&
            (needed.empty() || needed[rid] != 0U)) {
          non_cmp_user[rid] = 1;
        }
      };
      if (program.outputs.empty()) {
        if (n > 0) mark_root(0U, n - 1U);
      } else {
        for (size_t ri = 0; ri < program.outputs.size(); ++ri) {
          mark_root(ri, program.outputs[ri]);
        }
      }
    }
    auto scale_of =
        [&](size_t idx) -> std::pair<SsaValueId, std::optional<uint8_t>> {
      const auto& c = program.code[idx];
      if (c.type == VT::kNumeric) {
        return {fr.ops[idx].scale_i64, fr.ops[idx].static_scale};
      }
      return {b.ConstI64(0), uint8_t{0}};
    };
    auto prepare_align = [&](size_t l_id, size_t r_id, SsaSimdDecOp& dst) {
      const auto [lsc, lstat] = scale_of(l_id);
      const auto [rsc, rstat] = scale_of(r_id);
      if (program.code[l_id].kind == LK::kNull) {
        dst.scale_i64 = rsc;
        dst.static_scale = rstat;
        return;
      }
      if (program.code[r_id].kind == LK::kNull) {
        dst.scale_i64 = lsc;
        dst.static_scale = lstat;
        return;
      }
      if (lstat.has_value() && rstat.has_value()) {
        const uint8_t ls = *lstat;
        const uint8_t rs = *rstat;
        const uint8_t cs = std::max(ls, rs);
        dst.scale_i64 = b.ConstI64(cs);
        dst.static_scale = cs;
        if (ls != rs) {
          const auto d = static_cast<uint8_t>(ls < rs ? rs - ls : ls - rs);
          if (d > 18U) {
            EmitDeoptIf(b.ConstBool(true));
            return;
          }
          SsaValueId& mul_v = ls < rs ? dst.l_mul_vec : dst.r_mul_vec;
          bool& need = ls < rs ? dst.needs_l_mul : dst.needs_r_mul;
          mul_v = Vi64(U64(Pow10U128(d)));
          need = true;
          fr.may_deopt_in_loop = true;
        }
        return;
      }
      const SsaValueId l_ge_r = b.ICmp(SsaCmpPred::kUGe, lsc, rsc);
      const SsaValueId common = b.Select(l_ge_r, lsc, rsc);
      const SsaValueId diff =
          b.Select(l_ge_r, b.Sub(lsc, rsc), b.Sub(rsc, lsc));
      EmitDeoptIf(b.ICmp(SsaCmpPred::kULt, b.ConstI64(18), diff));
      const SsaValueId fac = senv.LoadPow10I64(diff);
      const SsaValueId lm = b.Select(l_ge_r, b.ConstI64(1), fac);
      const SsaValueId rm = b.Select(l_ge_r, fac, b.ConstI64(1));
      dst.scale_i64 = common;
      dst.l_mul_vec = Splat64(lm);
      dst.r_mul_vec = Splat64(rm);
      dst.needs_l_mul = true;
      dst.needs_r_mul = true;
      fr.may_deopt_in_loop = true;
    };
    auto cmp_pred_for_dec = [](BO eff_op) noexcept -> SsaCmpPred {
      const BO mapped = eff_op == BO::kLessThan            ? BO::kLessThanEquals
                        : eff_op == BO::kGreaterThanEquals ? BO::kGreaterThan
                                                           : eff_op;
      return ToSsaCmpPred(mapped).value_or(SsaCmpPred::kEq);
    };
    for (size_t i = 0; i < n; ++i) {
      if (!needed.empty() && needed[i] == 0U) continue;
      const auto& inst = program.code[i];
      auto& op = fr.ops[i];
      if (inst.kind == LK::kMask || inst.kind == LK::kDerivedFrame) continue;
      if (!InstTouchesNumeric(program, i)) continue;
      op.is_dec_op = true;
      switch (inst.kind) {
        case LK::kInput: {
          const uint8_t sc = cols[inst.lhs].decimal.scale;
          op.scale_i64 = b.ConstI64(sc);
          op.static_scale = sc;
          break;
        }
        case LK::kNull:
        case LK::kPromoteNumeric:
          op.scale_i64 = b.ConstI64(0);
          op.static_scale = uint8_t{0};
          break;
        case LK::kImm: {
          const int64_t hi = program.imm_words[inst.lhs];
          const int64_t lo = program.imm_words[inst.lhs + 1];
          const auto sc = static_cast<uint8_t>(program.imm_words[inst.lhs + 2]);
          op.scale_i64 = b.ConstI64(sc);
          op.static_scale = sc;
          if (hi == (lo < 0 ? int64_t{-1} : int64_t{0}) && sc <= 18U) {
            op.lit_vec = Vi64(U64(lo));
          }
          break;
        }
        case LK::kFrameSlot: {
          if (non_cmp_user[i]) {
            const SsaValueId v128 = hoisted_lits[i].i128_val;
            const SsaValueId sc = hoisted_lits[i].scale_i64;
            const auto [lo, hi] = EmitUnpackI128(b, v128);
            const SsaValueId sign = b.AShr(lo, b.ConstI64(63));
            const SsaValueId bad =
                b.Or(b.ICmp(SsaCmpPred::kNe, hi, sign),
                     b.ICmp(SsaCmpPred::kULt, b.ConstI64(18), sc));
            EmitDeoptIf(bad);
            op.scale_i64 = sc;
            op.lit_vec = Splat64(lo);
          } else if (i < hoisted_lits.size() &&
                     hoisted_lits[i].bad_scale != kInvalidSsaValue) {
            EmitDeoptIf(hoisted_lits[i].bad_scale);
          }
          break;
        }
        case LK::kNullIfError:
        case LK::kUnary:
        case LK::kCallBuiltin:
          if (inst.type == VT::kNumeric) {
            op.scale_i64 = fr.ops[inst.lhs].scale_i64;
            op.static_scale = fr.ops[inst.lhs].static_scale;
            if ((inst.kind == LK::kUnary && inst.unary == UO::kMinus) ||
                (inst.kind == LK::kCallBuiltin && inst.builtin == SF::kAbs)) {
              fr.may_deopt_in_loop = true;
            }
          }
          break;
        case LK::kIfError:
        case LK::kSelect:
        case LK::kCoalesce: {
          const uint32_t y_id =
              inst.kind == LK::kSelect ? program.SelectThen(i) : inst.lhs;
          const uint32_t n_id =
              inst.kind == LK::kSelect ? program.SelectElse(i) : inst.rhs;
          prepare_align(y_id, n_id, op);
          break;
        }
        case LK::kNullIf:
        case LK::kBinary: {
          if (LambScalar::IsComparisonPredicate(inst.op)) {
            const auto& li = program.code[inst.lhs];
            const auto& ri = program.code[inst.rhs];
            const bool l_lit =
                li.type == VT::kNumeric &&
                (li.kind == LK::kFrameSlot || li.kind == LK::kImm);
            const bool r_lit =
                ri.type == VT::kNumeric &&
                (ri.kind == LK::kFrameSlot || ri.kind == LK::kImm);
            if (l_lit || r_lit) {
              const bool lit_rhs = r_lit;
              const uint32_t lit_id = lit_rhs ? inst.rhs : inst.lhs;
              const uint32_t col_id = lit_rhs ? inst.lhs : inst.rhs;
              const auto& lit_inst = program.code[lit_id];
              const BO eff_op =
                  LambScalar::IsDistinct(inst.op)
                      ? BO::kEquals
                      : (lit_rhs ? inst.op : FlipComparison(inst.op));
              const auto [col_sc, col_stat] = scale_of(col_id);
              SsaValueId bound_val = kInvalidSsaValue;
              SsaValueId mode_val = kInvalidSsaValue;
              if (lit_inst.kind == LK::kImm && col_stat.has_value()) {
                const auto r = PrepareDec64CmpExact(
                    program.imm_words[lit_inst.lhs],
                    std::bit_cast<uint64_t>(
                        program.imm_words[lit_inst.lhs + 1]),
                    U64(program.imm_words[lit_inst.lhs + 2]), *col_stat,
                    eff_op);
                bound_val = b.ConstI64(std::bit_cast<int64_t>(r.bits));
                mode_val = b.ConstI64(std::bit_cast<int64_t>(r.tag));
              } else if (lit_inst.kind == LK::kImm) {
                const uint32_t sp = senv.GetCallSpec(
                    "TinylambPrepareDec64CmpParts",
                    SsaExternalCallSpec{
                        .name = "TinylambPrepareDec64CmpParts",
                        .ret_type = SsaType::I64(),
                        .arg_types = {SsaType::I64(), SsaType::I64(),
                                      SsaType::I64(), SsaType::I64(),
                                      SsaType::I32()},
                        .preserve_most = true,
                        .readonly = true,
                        .no_sync_no_free = true,
                        .ret_type2 = SsaType::I64(),
                        .mem_mode = 1U,
                    });
                const std::array<SsaValueId, 5> args{
                    b.ConstI64(program.imm_words[lit_inst.lhs]),
                    b.ConstI64(program.imm_words[lit_inst.lhs + 1]),
                    b.ConstI64(program.imm_words[lit_inst.lhs + 2]), col_sc,
                    b.ConstI32(static_cast<int32_t>(eff_op))};
                std::tie(bound_val, mode_val) = b.CallCold2(sp, args);
              } else {
                const uint32_t sp = senv.GetCallSpec(
                    "TinylambPrepareDec64Cmp",
                    SsaExternalCallSpec{
                        .name = "TinylambPrepareDec64Cmp",
                        .ret_type = SsaType::I64(),
                        .arg_types = {SsaType::Ptr(), SsaType::I64(),
                                      SsaType::I64(), SsaType::I32()},
                        .preserve_most = true,
                        .readonly = true,
                        .no_sync_no_free = true,
                        .readonly_args = {0},
                        .ret_type2 = SsaType::I64(),
                        .nocapture_args = {0},
                    });
                const std::array<SsaValueId, 4> args{
                    literals, b.ConstI64(static_cast<int64_t>(lit_inst.lhs)),
                    col_sc, b.ConstI32(static_cast<int32_t>(eff_op))};
                std::tie(bound_val, mode_val) = b.CallCold2(sp, args);
              }
              EmitDeoptIf(
                  b.ICmp(SsaCmpPred::kEq, mode_val,
                         b.ConstI64(static_cast<int64_t>(kDec64CmpInvalid))));
              op.cmp.bound_vec = Splat64(bound_val);
              op.cmp.is_const = Splat1(b.ICmp(
                  SsaCmpPred::kULe, mode_val,
                  b.ConstI64(static_cast<int64_t>(kDec64CmpAlwaysTrue))));
              op.cmp.const_val = Splat1(b.ICmp(
                  SsaCmpPred::kEq, mode_val,
                  b.ConstI64(static_cast<int64_t>(kDec64CmpAlwaysTrue))));
              op.cmp.pred = cmp_pred_for_dec(eff_op);
              op.cmp.lit_on_rhs = lit_rhs;
              op.cmp.prepared = true;
            } else {
              prepare_align(inst.lhs, inst.rhs, op);
            }
            if (inst.kind == LK::kNullIf && inst.type == VT::kNumeric) {
              op.scale_i64 = fr.ops[inst.lhs].scale_i64;
              op.static_scale = fr.ops[inst.lhs].static_scale;
            }
          } else if (inst.op == BO::kAdd || inst.op == BO::kSubtract) {
            prepare_align(inst.lhs, inst.rhs, op);
            fr.may_deopt_in_loop = true;
          } else if (inst.op == BO::kMultiply) {
            const auto [lsc, lstat] = scale_of(inst.lhs);
            const auto [rsc, rstat] = scale_of(inst.rhs);
            if (lstat.has_value() && rstat.has_value()) {
              const auto sum_sc = static_cast<unsigned>(*lstat) + *rstat;
              if (sum_sc > Numeric128::kMaxScale) {
                EmitDeoptIf(b.ConstBool(true));
              }
              op.scale_i64 = b.ConstI64(static_cast<int64_t>(sum_sc));
              op.static_scale = static_cast<uint8_t>(sum_sc);
            } else {
              const SsaValueId sum_sc = b.Add(lsc, rsc);
              EmitDeoptIf(b.ICmp(SsaCmpPred::kULt,
                                 b.ConstI64(Numeric128::kMaxScale), sum_sc));
              op.scale_i64 = sum_sc;
            }
            fr.may_deopt_in_loop = true;
          }
          break;
        }
        default:
          break;
      }
    }
    if (!out_dec.empty()) {
      auto check_out_root = [&](size_t ri, size_t rid) {
        if (ri >= out_dec.size() ||
            out_dec[ri].layout != DecimalLayout::kDec64 || rid >= n ||
            (!needed.empty() && needed[rid] == 0U)) {
          return;
        }
        const auto& rop = fr.ops[rid];
        if (rop.static_scale.has_value()) {
          if (*rop.static_scale != out_dec[ri].scale) {
            EmitDeoptIf(b.ConstBool(true));
          }
        } else if (rop.scale_i64 != kInvalidSsaValue) {
          EmitDeoptIf(
              b.ICmp(SsaCmpPred::kNe, rop.scale_i64,
                     b.ConstI64(static_cast<int64_t>(out_dec[ri].scale))));
        } else {
          EmitDeoptIf(b.ConstBool(true));
        }
        fr.may_deopt_in_loop = true;
      };
      if (program.outputs.empty()) {
        if (n > 0) check_out_root(0U, n - 1U);
      } else {
        for (size_t ri = 0; ri < program.outputs.size(); ++ri) {
          check_out_root(ri, program.outputs[ri]);
        }
      }
    }
    return fr;
  }

  SsaSimdSliceFrame BuildSimdSliceFrame(uint32_t frame_idx,
                                        const LambScalar& program,
                                        SsaValueId literals,
                                        const SsaDerivedMap& derived,
                                        span<const SsaValueId> imm_str_globals,
                                        span<const uint8_t> needed = {}) {
    SsaSimdSliceFrame fr;
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (LambScalar::SliceInput(inst.type)) {
        fr.has_slice = true;
        if (inst.kind == LK::kCallBuiltin &&
            (inst.builtin == SF::kLower || inst.builtin == SF::kUpper)) {
          fr.may_deopt_in_loop = true;
        }
      }
    }
    if (!fr.has_slice) return fr;
    fr.lits.resize(program.code.size());
    std::unordered_map<uint32_t, SsaSimdSliceLit> by_slot;
    const SsaValueId z64 = b.ConstI64(0);
    const SsaValueId btrue = b.ConstBool(true);
    const SsaValueId bfalse = b.ConstBool(false);
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (!LambScalar::SliceInput(inst.type)) continue;
      if (inst.kind == LK::kImm) {
        const string_view text = program.ImmText(inst);
        uint64_t w0 = 0;
        uint64_t w1 = 0;
        SsaSimdSliceLit lit;
        if (text.size() <= StringSlice::kInlineLimit) {
          const StringSlice s = StringSlice::MakeInline(text);
          std::memcpy(&w0, &s, sizeof(w0));
          std::memcpy(&w1, reinterpret_cast<const char*>(&s) + 8, sizeof(w1));
          lit.always_inl = true;
          lit.is_inl_i1 = btrue;
        } else {
          const StringSlice s = StringSlice::MakePointer(
              text.data(), static_cast<uint32_t>(text.size()));
          std::memcpy(&w0, &s, sizeof(w0));
          lit.never_inl = true;
          lit.is_inl_i1 = bfalse;
        }
        lit.lo_vec = Vi64(w0);
        lit.hi_vec = Vi64(w1);
        lit.body_ptr = imm_str_globals[id];
        lit.valid = true;
        fr.lits[id] = lit;
      } else if (inst.kind == LK::kFrameSlot) {
        auto [it, fresh] = by_slot.try_emplace(inst.lhs);
        if (fresh) {
          SsaSimdSliceLit lit;
          const SsaValueId body_off =
              b.LoadAt(literals, b.ConstI64(static_cast<int64_t>(inst.lhs)),
                       SsaType::I64());
          const SsaValueId body = b.Gep(literals, body_off, 8);
          lit.body_ptr = body;
          SsaValueId w0 = kInvalidSsaValue;
          SsaValueId w1 = kInvalidSsaValue;
          SsaValueId len32 = kInvalidSsaValue;
          if (auto dit = derived.find(
                  LambScalar::DerivedUseKey(DK::kSliceHeader8, inst.lhs));
              dit != derived.end()) {
            const SsaValueId hdr_slot = dit->second.w0;
            w0 = b.LoadAt(hdr_slot, z64, SsaType::I64());
            w1 = b.LoadAt(hdr_slot, b.ConstI64(1), SsaType::I64());
            if constexpr (std::endian::native == std::endian::little) {
              len32 = b.Trunc(w0, SsaType::U32());
            } else {
              len32 = b.Trunc(b.LShr(w0, b.ConstI64(32)), SsaType::U32());
            }
            if (const auto st =
                    FindShapeTag(frame_idx, inst.lhs, DK::kSliceHeader8)) {
              const auto slc = static_cast<SliceLenClass>(*st);
              if (slc == SliceLenClass::kEmpty ||
                  slc == SliceLenClass::kTiny1To4 ||
                  slc == SliceLenClass::kInline5To12) {
                lit.always_inl = true;
              } else {
                lit.never_inl = true;
              }
            }
          } else {
            const SsaValueId len64 = b.LoadAt(body, z64, SsaType::I64());
            EmitDeoptIf(
                b.ICmp(SsaCmpPred::kULt, b.ConstI64(UINT32_MAX), len64));
            const uint32_t pack_sp =
                senv.GetCallSpec("TinylambPackSliceHeader",
                                 SsaExternalCallSpec{
                                     .name = "TinylambPackSliceHeader",
                                     .ret_type = SsaType::I64(),
                                     .arg_types = {SsaType::Ptr()},
                                     .preserve_most = true,
                                     .readonly = true,
                                     .no_sync_no_free = true,
                                     .readonly_args = {0},
                                     .ret_type2 = SsaType::I64(),
                                     .nocapture_args = {0},
                                 });
            const std::array<SsaValueId, 1> pargs{body};
            std::tie(w0, w1) = b.CallCold2(pack_sp, pargs);
            len32 = b.Trunc(len64, SsaType::U32());
          }
          lit.lo_vec = Splat64(w0);
          lit.hi_vec = Splat64(w1);
          lit.is_inl_i1 =
              lit.always_inl
                  ? btrue
                  : (lit.never_inl
                         ? bfalse
                         : b.ICmp(SsaCmpPred::kULe, len32,
                                  b.ConstI(SsaType::U32(),
                                           StringSlice::kInlineLimit)));
          lit.valid = true;
          it->second = lit;
        }
        fr.lits[id] = it->second;
      }
    }
    auto pack_needle_u64 =
        [&](SsaValueId ptr,
            SsaValueId nbytes) -> std::pair<SsaValueId, SsaValueId> {
      const std::array<SsaValueId, 1> inits{z64};
      auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "lk.pack", z64, nbytes,
                            inits, 1);
      const SsaValueId bv =
          b.ZExt(b.LoadAt(ptr, lp.iv, SsaType::U8()), SsaType::I64());
      const SsaValueId nxt =
          b.Or(lp.carried[0], b.Shl(bv, b.Shl(lp.iv, b.ConstI64(3))));
      const std::array<SsaValueId, 1> ny{nxt};
      const SsaValueId packed = b.EndLoop(lp, ny)[0];
      const SsaValueId sh_bits =
          b.And(b.Shl(nbytes, b.ConstI64(3)), b.ConstI64(63));
      const SsaValueId mask = b.Select(
          b.ICmp(SsaCmpPred::kEq, nbytes, b.ConstI64(8)), b.ConstI64(-1),
          b.Sub(b.Shl(b.ConstI64(1), sh_bits), b.ConstI64(1)));
      return {packed, mask};
    };
    for (const auto& inst : program.code) {
      if (inst.kind != LK::kDerivedFrame ||
          inst.GetDerivedKind() != DK::kLikeDesc) {
        continue;
      }
      const uint32_t src_slot = inst.rhs;
      if (fr.likes.contains(src_slot)) continue;
      const auto dit =
          derived.find(LambScalar::DerivedUseKey(DK::kLikeDesc, src_slot));
      const auto sit = by_slot.find(src_slot);
      if (dit == derived.end() || sit == by_slot.end()) continue;
      SsaSimdLikeInfo info;
      if (const auto st = FindShapeTag(frame_idx, src_slot, DK::kLikeDesc)) {
        const auto ls = static_cast<LikeShape>(*st);
        if (ls == LikeShape::kExact || ls == LikeShape::kPrefix ||
            ls == LikeShape::kSuffix || ls == LikeShape::kContains) {
          info.spec_shape = ls;
        }
      }
      if (!info.spec_shape.has_value() ||
          *info.spec_shape == LikeShape::kSuffix ||
          *info.spec_shape == LikeShape::kContains) {
        fr.may_deopt_in_loop = true;
      }
      info.needle_len = dit->second.w0;
      info.w1 = dit->second.w1;
      info.needle_len32_v = Splat32(b.Trunc(info.needle_len, SsaType::I32()));
      const SsaValueId body = sit->second.body_ptr;
      info.pat_len = b.LoadAt(body, z64, SsaType::I64());
      info.pat_data = b.Gep(body, b.ConstI64(8), 1);
      info.pat_lo_vec = sit->second.lo_vec;
      info.pat_hi_vec = sit->second.hi_vec;
      info.pat_is_inl = sit->second.is_inl_i1;
      if (!info.spec_shape.has_value()) {
        const SsaValueId err_tag = b.And(info.w1, b.ConstI64(3));
        const SsaValueId kind = b.And(
            b.LShr(info.w1, b.ConstI64(kLikeDescKindShift)), b.ConstI64(3));
        const SsaValueId is_cnt =
            b.ICmp(SsaCmpPred::kEq, kind, b.ConstI64(kLikeDescKindContains));
        const SsaValueId cnt_non_ascii = b.And(
            is_cnt,
            b.ICmp(SsaCmpPred::kEq,
                   b.And(info.w1, b.ConstI64(kLikeDescAsciiLiteral)), z64));
        const SsaValueId bad_shape =
            b.Or(b.ICmp(SsaCmpPred::kNe, err_tag, z64),
                 b.Or(b.ICmp(SsaCmpPred::kEq, info.needle_len, b.ConstI64(-1)),
                      b.Or(b.ICmp(SsaCmpPred::kEq, kind,
                                  b.ConstI64(kLikeDescKindAffix)),
                           cnt_non_ascii)));
        EmitDeoptIf(bad_shape);
        info.like_kind = kind;
        info.is_exact = b.ICmp(SsaCmpPred::kEq, info.needle_len, info.pat_len);
      }
      const bool need_pfx = !info.spec_shape.has_value() ||
                            *info.spec_shape == LikeShape::kPrefix;
      const bool need_suf = !info.spec_shape.has_value() ||
                            *info.spec_shape == LikeShape::kSuffix;
      const bool need_cnt = !info.spec_shape.has_value() ||
                            *info.spec_shape == LikeShape::kContains;
      if (need_pfx) {
        const SsaValueId safe_len =
            b.Select(b.ICmp(SsaCmpPred::kULe, info.needle_len, info.pat_len),
                     info.needle_len, z64);
        const SsaValueId pfx_n =
            b.Select(b.ICmp(SsaCmpPred::kULt, safe_len, b.ConstI64(4)),
                     safe_len, b.ConstI64(4));
        const auto [pv, pm] = pack_needle_u64(info.pat_data, pfx_n);
        info.pfx_val_v = Splat64(b.Shl(pv, b.ConstI64(32)));
        info.pfx_mask_v = Splat64(b.Shl(pm, b.ConstI64(32)));
        const SsaValueId has_hi =
            b.And(b.ICmp(SsaCmpPred::kULt, b.ConstI64(4), safe_len),
                  b.ICmp(SsaCmpPred::kULe, safe_len,
                         b.ConstI64(StringSlice::kInlineLimit)));
        const SsaValueId hi_n =
            b.Select(has_hi, b.Sub(safe_len, b.ConstI64(4)), z64);
        const auto [hv, hm] =
            pack_needle_u64(b.Gep(info.pat_data, b.ConstI64(4), 1), hi_n);
        info.hi_val_v = Splat64(hv);
        info.hi_mask_v = Splat64(hm);
        info.needle_le4 =
            b.ICmp(SsaCmpPred::kULe, info.needle_len, b.ConstI64(4));
        info.needle_le12 = b.ICmp(SsaCmpPred::kULe, info.needle_len,
                                  b.ConstI64(StringSlice::kInlineLimit));
      }
      if (need_suf) {
        const SsaValueId fits =
            b.ICmp(SsaCmpPred::kULe, info.needle_len, info.pat_len);
        const SsaValueId suf_off =
            b.Select(fits, b.Sub(info.pat_len, info.needle_len), z64);
        info.suf_data = b.Gep(info.pat_data, suf_off, 1);
        const SsaValueId suf_n = b.Select(
            b.And(fits,
                  b.ICmp(SsaCmpPred::kULe, info.needle_len, b.ConstI64(8))),
            info.needle_len, z64);
        const auto [sv, sm] = pack_needle_u64(info.suf_data, suf_n);
        info.suf_val_v = Splat64(sv);
        info.suf_mask_v = Splat64(sm);
        info.needle_le8 =
            b.ICmp(SsaCmpPred::kULe, info.needle_len, b.ConstI64(8));
      }
      if (need_cnt) {
        const SsaValueId lo =
            b.LShr(info.w1, b.ConstI64(kLikeDescContainsOffShift));
        info.cnt_data = b.Gep(info.pat_data, lo, 1);
        info.b0 = b.And(b.LShr(info.w1, b.ConstI64(16)), b.ConstI64(0xFF));
        info.b1 = b.And(b.LShr(info.w1, b.ConstI64(24)), b.ConstI64(0xFF));
        info.off_diff =
            b.And(b.LShr(info.w1, b.ConstI64(32)), b.ConstI64(0xFF));
      }
      fr.likes.emplace(src_slot, info);
    }
    return fr;
  }

  struct EvalVecArgs {
    const LambScalar& program;
    span<const SsaInputBinding> cols;
    SsaValueId literals{kInvalidSsaValue};
    const SsaDerivedMap& derived;
    const SsaBmWords& bm_words;
    SsaValueId lane_base{kInvalidSsaValue};
    SsaValueId bit_off{kInvalidSsaValue};
    bool all_nn{false};
    SsaValueId* err_out{nullptr};
    SsaValueId* replay_out{nullptr};
    const StageOptResult* opt{nullptr};
    span<const SsaVecLane> packed_decoded{};
    span<const uint8_t> needed{};
    span<const size_t> active_roots{};
    const SsaSimdDecFrame* dec_frame{nullptr};
    const SsaSimdSliceFrame* slice_frame{nullptr};
    uint32_t vec_align{alignof(int64_t)};
    SsaValueId gather_rows{kInvalidSsaValue};
    SsaValueId gather_mask{kInvalidSsaValue};
  };

  std::vector<SsaVecChecked> EvaluateVec(const EvalVecArgs& a) {
    const LambScalar& program = a.program;
    const size_t n = program.code.size();
    uint32_t frame_idx = UINT32_MAX;
    if (&program == filter) {
      frame_idx = 0U;
    } else {
      for (size_t pi = 0; pi < programs.size(); ++pi) {
        if (&program == programs[pi]) {
          frame_idx = static_cast<uint32_t>(pi + 1U);
          break;
        }
      }
    }
    const auto fact_at = [&](size_t id) noexcept -> const ScalarInstFacts* {
      return (a.opt != nullptr && id < a.opt->facts.size()) ? &a.opt->facts[id]
                                                            : nullptr;
    };
    const auto is_bool_canon = [&](size_t id) noexcept {
      const ScalarInstFacts* f = fact_at(id);
      return f != nullptr && f->bool_canonical != FS::kNone;
    };
    const auto is_err_never = [&](size_t id) noexcept {
      const ScalarInstFacts* f = fact_at(id);
      return f != nullptr && f->error_state == ErrorState::kNever &&
             f->error_strength != FS::kNone;
    };
    const auto is_trivial_fin_type = [](VT t) noexcept {
      return t == VT::kInt64 || t == VT::kDate || t == VT::kTime;
    };
    const auto is_double_range_fin = [&](size_t id) noexcept {
      if (is_trivial_fin_type(program.code[id].type)) return false;
      const ScalarInstFacts* f = fact_at(id);
      return f != nullptr && f->double_range.IsFiniteNoNan() &&
             f->range_strength != FS::kNone;
    };
    const auto is_known_fin = [&](size_t id) noexcept {
      return is_trivial_fin_type(program.code[id].type) ||
             is_double_range_fin(id);
    };
    const auto is_narrow_i32 = [&](size_t id) noexcept {
      const ScalarInstFacts* f = fact_at(id);
      return f != nullptr && f->narrow_signed_bits > 0 &&
             f->narrow_signed_bits <= 32 && f->range_strength != FS::kNone;
    };
    const auto is_nonneg = [&](size_t id) noexcept {
      const ScalarInstFacts* f = fact_at(id);
      return f != nullptr && f->range_strength != FS::kNone &&
             !f->int_range.is_empty && f->int_range.lo >= 0;
    };
    auto is_fp_chain_op = [](const LambScalar::Inst& inst) noexcept {
      return inst.kind == LK::kBinary && inst.type == VT::kDouble &&
             (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
              inst.op == BO::kMultiply);
    };

    // E20: single-use same-mask non-NULL finite-no-NaN FP overflow coalescing.
    std::vector<uint8_t> can_defer_fp_ovf(n, 0);
    if (a.opt != nullptr) {
      std::vector<uint32_t> use_cnt(n, 0);
      std::vector<uint32_t> sole_user(n, UINT32_MAX);
      std::vector<uint8_t> is_root(n, 0);
      std::vector<uint8_t> static_nn(n, 0);
      std::vector<uint8_t> fin_or_def(n, 0);
      if (program.outputs.empty()) {
        if (n > 0) is_root[n - 1] = 1;
      } else {
        for (const uint32_t r : program.outputs) is_root[r] = 1;
      }
      for (size_t i = 0; i < n; ++i) {
        const auto& inst = program.code[i];
        if (inst.kind == LK::kMask) {
          ++use_cnt[inst.lhs];
          is_root[inst.lhs] = 1;
          continue;
        }
        if (const uint32_t m = program.MaskOf(i); m != LambScalar::kRootMask) {
          ++use_cnt[m - 1U];
        }
        program.ForEachOperand(static_cast<uint32_t>(i),
                               [&](uint32_t c, LambScalar::Mask) {
                                 ++use_cnt[c];
                                 sole_user[c] = static_cast<uint32_t>(i);
                               });
        if (inst.kind == LK::kInput) {
          static_nn[i] = a.all_nn ? 1 : 0;
        } else if (inst.kind == LK::kImm || inst.kind == LK::kFrameSlot ||
                   inst.kind == LK::kEmptyIn || inst.kind == LK::kIsError) {
          static_nn[i] = 1;
        } else if (is_fp_chain_op(inst)) {
          static_nn[i] = (static_nn[inst.lhs] && static_nn[inst.rhs]) ? 1 : 0;
        }
        if (is_known_fin(i)) {
          fin_or_def[i] = 1;
        } else if (is_fp_chain_op(inst) && static_nn[i] &&
                   fin_or_def[inst.lhs] && fin_or_def[inst.rhs]) {
          fin_or_def[i] = 1;
        }
      }
      for (size_t i = 0; i < n; ++i) {
        const auto& inst = program.code[i];
        const ScalarInstFacts* sf = fact_at(i);
        if (!is_fp_chain_op(inst) || is_root[i] || use_cnt[i] != 1U ||
            !static_nn[i] || (sf && sf->unchecked != FS::kNone) ||
            !fin_or_def[inst.lhs] || !fin_or_def[inst.rhs]) {
          continue;
        }
        const uint32_t uid = sole_user[i];
        if (uid >= n || program.MaskOf(uid) != program.MaskOf(i)) continue;
        const auto& ui = program.code[uid];
        const ScalarInstFacts* uf = fact_at(uid);
        if (!is_fp_chain_op(ui) || !static_nn[uid] || is_err_never(uid) ||
            (uf && (uf->unchecked != FS::kNone || uf->error_suppressed))) {
          continue;
        }
        const uint32_t other = (ui.lhs == i) ? ui.rhs : ui.lhs;
        if (!fin_or_def[other]) continue;
        can_defer_fp_ovf[i] = 1;
      }
    }

    const SsaValueId z64 = b.ConstI64(0);
    const SsaValueId v_zero = Vi64(0);
    const SsaValueId v_one = Vi64(1);
    const SsaValueId v_false = Vi1(false);
    const SsaValueId v_true = Vi1(true);
    const SsaValueId v_fzero = Vf(0.0);

    std::vector<SsaVecChecked> vals;
    vals.reserve(n);
    SsaCivilCache vec_civil_cache;
    std::vector<SsaValueId> masks(program.masks.empty() ? 0 : n,
                                  kInvalidSsaValue);
    auto mask_of = [&](size_t id) -> SsaValueId {
      const uint32_t m = program.MaskOf(id);
      return m == LambScalar::kRootMask ? v_true : masks[m - 1];
    };
    SsaValueId replay_v = v_false;

    auto emit_div_magic_i32_v = [&](SsaValueId x64, SsaValueId mul32_64,
                                    SsaValueId s32_v, SsaValueId add_flag,
                                    SsaValueId sub_flag) -> SsaValueId {
      const SsaValueId x32 = b.Trunc(x64, V32());
      const SsaValueId prod = b.Mul(b.SExt(x32, V64()), mul32_64);
      SsaValueId q32 = b.Trunc(b.LShr(prod, Vi64(32)), V32());
      q32 = senv.Sel(add_flag, b.Add(q32, x32), q32);
      q32 = senv.Sel(sub_flag, b.Sub(q32, x32), q32);
      q32 = b.AShr(q32, s32_v);
      q32 = b.Add(q32, b.LShr(q32, Vi32(31)));
      return b.SExt(q32, V64());
    };

    auto try_div_mod_v = [&](bool is_mod, uint32_t lhs_id, uint32_t rhs_id,
                             const SsaVecLane& lv, const SsaVecLane& rv,
                             SsaValueId* e_out) -> std::optional<SsaVecLane> {
      const auto& ri = program.code[rhs_id];
      const SsaValueId en = senv.Bor(lv.is_null, rv.is_null);
      const SsaValueId nn = senv.Bnot(en);
      const bool lhs_i32 = is_narrow_i32(lhs_id);
      const bool lhs_nn = is_nonneg(lhs_id);
      if (ri.kind == LK::kImm) {
        return FromSsa(senv.EmitDivModByImm(is_mod, program.imm_words[ri.lhs],
                                            ToSsa(lv), en, lhs_nn, lhs_i32,
                                            e_out));
      }
      if (ri.kind == LK::kFrameSlot) {
        const auto it =
            a.derived.find(LambScalar::DerivedUseKey(DK::kDivMagicI64, ri.lhs));
        if (it == a.derived.end()) return std::nullopt;
        const std::optional<uint8_t> spec_div_tag =
            FindShapeTag(frame_idx, ri.lhs, DK::kDivMagicI64);
        if (spec_div_tag.has_value()) {
          const auto dc = static_cast<DivClass>(*spec_div_tag);
          if (dc == DivClass::kZero) {
            *e_out = nn;
            return SsaVecLane{v_zero, en, false};
          }
          if (dc == DivClass::kReplay) {
            *e_out = v_false;
            replay_v = senv.Bor(replay_v, senv.Band(mask_of(vals.size()), nn));
            return SsaVecLane{v_zero, en, false};
          }
          if (dc == DivClass::kPosOne) {
            *e_out = v_false;
            return SsaVecLane{is_mod ? v_zero : lv.v, en, false};
          }
          if (dc == DivClass::kNegOne) {
            *e_out = senv.Band(
                nn, b.ICmp(SsaCmpPred::kEq, lv.v, Vi64(U64(kI64Min))));
            return SsaVecLane{is_mod ? v_zero : b.Neg(lv.v), en, false};
          }
        }
        const SsaDerivedBinding dm =
            it->second.w0 != kInvalidSsaValue
                ? it->second
                : senv.UnpackDivMagic(it->second.w1, it->second.lazy_off,
                                      spec_div_tag.has_value());
        const SsaValueId sh_v = Splat64(dm.shift);
        auto emit_pow2_pos = [&]() -> SsaValueId {
          if (lhs_nn) {
            if (is_mod) return b.And(lv.v, b.Sub(rv.v, v_one));
            return b.LShr(b.LShr(lv.v, sh_v), v_one);
          }
          const SsaValueId neg = b.LShr(lv.v, Vi64(63));
          const SsaValueId adj = b.Sub(b.Shl(b.Shl(neg, sh_v), v_one), neg);
          const SsaValueId q = b.AShr(b.AShr(b.Add(lv.v, adj), sh_v), v_one);
          return is_mod ? b.Sub(lv.v, b.Shl(b.Shl(q, sh_v), v_one)) : q;
        };
        auto emit_pow2_neg = [&]() -> SsaValueId {
          const SsaValueId d_scalar =
              b.LoadAt(a.literals, b.ConstI64(ri.lhs), SsaType::I64());
          return EmitIfElse1(
              b, b.ICmp(SsaCmpPred::kEq, d_scalar, b.ConstI64(kI64Min)),
              "vdm.min", V64(),
              [&] {
                const SsaValueId is_min =
                    b.ICmp(SsaCmpPred::kEq, lv.v, Vi64(U64(kI64Min)));
                return is_mod ? senv.Sel(is_min, v_zero, lv.v)
                              : b.ZExt(is_min, V64());
              },
              [&] {
                const SsaValueId sh_s =
                    b.Cttz(d_scalar, /*is_zero_undef=*/true);
                const SsaValueId sh = Splat64(sh_s);
                if (lhs_nn) {
                  return is_mod ? b.And(lv.v, b.Sub(b.Shl(v_one, sh), v_one))
                                : b.Neg(b.LShr(lv.v, sh));
                }
                const SsaValueId adj =
                    b.LShr(b.AShr(lv.v, b.Sub(sh, v_one)), b.Sub(Vi64(64), sh));
                const SsaValueId q_pos = b.AShr(b.Add(lv.v, adj), sh);
                return is_mod ? b.Sub(lv.v, b.Shl(q_pos, sh)) : b.Neg(q_pos);
              });
        };
        auto emit_gm64 = [&]() -> SsaValueId {
          SsaValueId q = b.SignedMulHi64(lv.v, Splat64(dm.w0));
          q = senv.Sel(dm.is_add, b.Add(q, lv.v), q);
          q = senv.Sel(dm.is_sub, b.Sub(q, lv.v), q);
          q = b.AShr(q, sh_v);
          q = b.Add(q, b.LShr(q, Vi64(63)));
          if (!senv.dm_normal_only && !spec_div_tag.has_value()) {
            q = senv.Sel(dm.is_pos1, lv.v, q);
            q = senv.Sel(dm.is_neg1, b.Neg(lv.v), q);
          }
          return is_mod ? b.Sub(lv.v, b.Mul(q, rv.v)) : q;
        };
        auto emit_gm32 = [&]() -> SsaValueId {
          const SsaValueId mul32_s = b.SExt(
              b.Trunc(b.LShr(dm.w1, b.ConstI64(LambScalar::kDivMagicI32MulOff)),
                      SsaType::I32()),
              SsaType::I64());
          const SsaValueId s32_s = b.Trunc(
              b.LShr(
                  b.And(dm.w1, b.ConstI64(LambScalar::kDivMagicI32ShiftMask)),
                  b.ConstI64(LambScalar::kDivMagicI32ShiftOff)),
              SsaType::I32());
          const SsaValueId add32 = b.ICmp(
              SsaCmpPred::kNe,
              b.And(dm.w1, b.ConstI64(LambScalar::kDivMagicI32Add)), z64);
          const SsaValueId sub32 = b.ICmp(
              SsaCmpPred::kNe,
              b.And(dm.w1, b.ConstI64(LambScalar::kDivMagicI32Sub)), z64);
          const SsaValueId q = emit_div_magic_i32_v(
              lv.v, Splat64(mul32_s), Splat32(s32_s), add32, sub32);
          return is_mod ? b.Sub(lv.v, b.Mul(q, rv.v)) : q;
        };
        SsaValueId out_bits = kInvalidSsaValue;
        if (spec_div_tag.has_value() &&
            static_cast<DivClass>(*spec_div_tag) == DivClass::kPow2Pos) {
          out_bits = emit_pow2_pos();
        } else if (spec_div_tag.has_value() &&
                   static_cast<DivClass>(*spec_div_tag) == DivClass::kPow2Neg) {
          out_bits = emit_pow2_neg();
        } else if (spec_div_tag.has_value() &&
                   static_cast<DivClass>(*spec_div_tag) ==
                       DivClass::kI32Magic &&
                   lhs_i32) {
          out_bits = emit_gm32();
        } else if (spec_div_tag.has_value()) {
          out_bits = emit_gm64();
        } else {
          out_bits =
              EmitIfElse1(b, dm.is_pow2, "dm.pow2", V64(), emit_pow2_pos, [&] {
                if (!lhs_i32) return emit_gm64();
                const SsaValueId has_i32 = b.ICmp(
                    SsaCmpPred::kNe,
                    b.And(dm.w1, b.ConstI64(LambScalar::kDivMagicHasI32)), z64);
                return EmitIfElse1(b, has_i32, "dm.i32", V64(), emit_gm32,
                                   emit_gm64);
              });
        }
        if (senv.dm_normal_only || spec_div_tag.has_value()) {
          *e_out = v_false;
        } else {
          const SsaValueId neg1_ovf = senv.Sel(
              dm.is_neg1, b.ICmp(SsaCmpPred::kEq, lv.v, Vi64(U64(kI64Min))),
              v_false);
          *e_out = senv.Band(nn, senv.Sel(dm.is_zero, v_true, neg1_ovf));
          replay_v = senv.Bor(
              replay_v, senv.Sel(dm.is_err_replay,
                                 senv.Band(mask_of(vals.size()), nn), v_false));
        }
        return SsaVecLane{out_bits, en, false};
      }
      return std::nullopt;
    };

    auto mul_or_replay = [&](SsaValueId v, SsaValueId factor,
                             SsaValueId active) -> SsaValueId {
      const SsaValueId lo = b.Mul(v, factor);
      const SsaValueId hi = b.SignedMulHi64(v, factor);
      const SsaValueId ovf = b.ICmp(SsaCmpPred::kNe, hi, b.AShr(lo, Vi64(63)));
      replay_v = senv.Bor(replay_v, senv.Band(active, ovf));
      return lo;
    };

    auto emit_checked_fp_bin =
        [&](BO op, const SsaVecLane& l, const SsaVecLane& r, SsaValueId en,
            SsaValueId nn, SsaValueId* e_out, bool skip_check = false,
            bool defer_check = false, bool has_deferred_child = false,
            bool l_known_fin = false, bool r_known_fin = false,
            bool l_dr_fin = false, bool r_dr_fin = false) -> SsaVecLane {
      const SsaValueId lf = ToVf64(l);
      const SsaValueId rf = ToVf64(r);
      SsaValueId d = kInvalidSsaValue;
      SsaValueId div0 = v_false;
      if (op == BO::kAdd) {
        d = b.FAdd(lf, rf);
      } else if (op == BO::kSubtract) {
        d = b.FSub(lf, rf);
      } else if (op == BO::kMultiply) {
        d = b.FMul(lf, rf);
      } else {
        div0 = b.FCmp(SsaCmpPred::kOEq, rf, v_fzero);
        const SsaValueId safe_r =
            skip_check ? rf : senv.Sel(senv.Bor(en, div0), Vf(1.0), rf);
        d = b.FDiv(lf, safe_r);
      }
      if ((skip_check && !has_deferred_child) || defer_check) {
        *e_out = v_false;
      } else if (has_deferred_child && op != BO::kDivide) {
        *e_out = senv.Band(nn, senv.Bnot(IsFinF(d)));
      } else {
        if (senv.use_opt_facts && (l_dr_fin || r_dr_fin)) {
          const auto tier = ResolveJitCompileTier(JitCompileTier::kTierA);
          RecordDoubleRangeProvenStats(tier,
                                       static_cast<uint64_t>(l_dr_fin) +
                                           static_cast<uint64_t>(r_dr_fin));
        }
        const SsaValueId lf_ok = l_known_fin ? v_true : IsFinF(lf);
        const SsaValueId rf_ok = r_known_fin ? v_true : IsFinF(rf);
        const SsaValueId ovf = senv.Band(senv.Band(lf_ok, rf_ok), IsInfF(d));
        *e_out = senv.Band(nn, senv.Bor(div0, ovf));
      }
      return {d, en, true};
    };

    auto call_compare_slice_mask = [&](SsaValueId cand_mask,
                                       const SsaVecLane& l, const SsaVecLane& r,
                                       BO eff_op) -> SsaValueId {
      const uint32_t sp = senv.GetCallSpec(
          "TinylambCompareSliceMask",
          SsaExternalCallSpec{
              .name = "TinylambCompareSliceMask",
              .ret_type = SsaType::I64(),
              .arg_types = {SsaType::I64(), SsaType::Ptr(), SsaType::Ptr(),
                            SsaType::I64(), SsaType::I64()},
              .preserve_most = true,
              .readonly = true,
              .no_sync_no_free = true,
              .readonly_args = {1, 2},
              .mem_mode = 2U,
              .nocapture_args = {1, 2},
          });
      const uint64_t op_flags =
          (U64(eff_op) & 0xFFFFULL) |
          (l.slice_lit_inl != kInvalidSsaValue ? (uint64_t{1} << 16U) : 0ULL) |
          (r.slice_lit_inl != kInvalidSsaValue ? (uint64_t{1} << 17U) : 0ULL);
      const std::array<SsaValueId, 5> args{
          cand_mask, l.slice_base, r.slice_base, a.lane_base,
          b.ConstI64(std::bit_cast<int64_t>(op_flags))};
      return b.CallCold(sp, args);
    };

    for (size_t id = 0; id < n; ++id) {
      if (!a.needed.empty() && a.needed[id] == 0U) {
        vals.push_back({{v_zero, v_false, false}, v_false});
        continue;
      }
      const auto& inst = program.code[id];
      if (inst.kind == LK::kDerivedFrame) {
        vals.push_back({{v_zero, v_false, false}, v_false});
        continue;
      }
      if (inst.kind == LK::kMask) {
        if (!masks.empty()) {
          const auto& src = vals[inst.lhs];
          masks[id] =
              senv.Band(mask_of(id),
                        senv.EmitMaskCond(inst.GetMaskOp(),
                                          {AsI64(src.value), src.value.is_null},
                                          src.failed));
        }
        vals.push_back({{v_zero, v_false, false}, v_false});
        continue;
      }
      const bool flt_ty = inst.type == VT::kDouble;
      SsaVecLane value{flt_ty ? v_fzero : v_zero, v_false, flt_ty};
      SsaValueId failed = v_false;
      bool date_in_range = false;
      const ScalarInstFacts* sf = fact_at(id);
      switch (inst.kind) {
        case LK::kInput: {
          if (!a.packed_decoded.empty()) {
            value = a.packed_decoded[input_columns[inst.lhs]];
            break;
          }
          const auto& col = a.cols[inst.lhs];
          SsaValueId data = col.data;
          SsaValueId vnull = v_false;
          if (a.gather_rows != kInvalidSsaValue) {
            SsaValueId bm = col.bitmap;
            if (data == kInvalidSsaValue &&
                col.inputs_base != kInvalidSsaValue) {
              const auto base_slot = static_cast<int64_t>(col.col_idx) * 2;
              data = b.LoadAt(col.inputs_base, b.ConstI64(base_slot),
                              SsaType::Ptr(senv.in_alias));
              if (!a.all_nn) {
                bm = b.LoadAt(col.inputs_base, b.ConstI64(base_slot + 1),
                              SsaType::Ptr(senv.in_alias));
              }
            }
            const SsaValueId active_m =
                a.gather_mask != kInvalidSsaValue ? a.gather_mask : v_true;
            if (!a.all_nn && bm != kInvalidSsaValue) {
              vnull = GatherBmAt(bm, a.gather_rows, active_m);
            }
            value = {GatherVecLane(flt_ty, data, a.gather_rows, active_m),
                     vnull, flt_ty};
            break;
          }
          if (data == kInvalidSsaValue && col.inputs_base != kInvalidSsaValue) {
            const auto base_slot = static_cast<int64_t>(col.col_idx) * 2;
            data = b.LoadAt(col.inputs_base, b.ConstI64(base_slot),
                            SsaType::Ptr(senv.in_alias));
            if (!a.all_nn) {
              const SsaValueId bm =
                  b.LoadAt(col.inputs_base, b.ConstI64(base_slot + 1),
                           SsaType::Ptr(senv.in_alias));
              vnull = LoadBmSliceAt(bm, a.lane_base);
            }
          } else if (!a.all_nn) {
            if (const auto it = a.bm_words.find(col.bitmap);
                it != a.bm_words.end()) {
              vnull = BmSlice(it->second, a.bit_off);
            } else if (col.bitmap != kInvalidSsaValue) {
              vnull = LoadBmSliceAt(col.bitmap, a.lane_base);
            }
          }
          if (LambScalar::SliceInput(inst.type)) {
            const SsaValueId raw =
                b.LoadAt(data, b.Shl(a.lane_base, b.ConstI64(1)),
                         SsaType::I64(static_cast<uint8_t>(W * 2U)),
                         alignof(StringSlice));
            const SsaValueId v_lo = b.Deinterleave(raw, /*odd=*/false);
            const SsaValueId v_hi = b.Deinterleave(raw, /*odd=*/true);
            value = SsaVecLane{
                .v = v_lo,
                .is_null = vnull,
                .is_double = false,
                .is_slice = true,
                .slice_hi = v_hi,
                .slice_base = data,
            };
            break;
          }
          const bool set_nofp =
              a.all_nn && flt_ty && senv.use_opt_facts && sf != nullptr &&
              sf->range_strength != FS::kNone &&
              sf->double_range.IsFiniteNoNan() && IsFpRoleInput(program, id);
          value = {
              LoadVecLane(flt_ty, data, a.lane_base, a.vec_align, set_nofp),
              vnull, flt_ty};
          break;
        }
        case LK::kFrameSlot:
        case LK::kImm: {
          if (LambScalar::SliceInput(inst.type)) {
            const auto& sl = a.slice_frame->lits[id];
            value = SsaVecLane{
                .v = sl.lo_vec,
                .is_null = v_false,
                .is_double = false,
                .is_slice = true,
                .slice_hi = sl.hi_vec,
                .slice_base = sl.body_ptr,
                .slice_lit_inl = sl.is_inl_i1,
                .slice_always_inl = sl.always_inl,
                .slice_never_inl = sl.never_inl,
            };
            break;
          }
          if (inst.type == VT::kNumeric) {
            const SsaValueId lv =
                (a.dec_frame != nullptr && id < a.dec_frame->ops.size() &&
                 a.dec_frame->ops[id].lit_vec != kInvalidSsaValue)
                    ? a.dec_frame->ops[id].lit_vec
                    : v_zero;
            value = {lv, v_false, false};
            break;
          }
          if (inst.kind == LK::kFrameSlot) {
            const SsaValueId s =
                b.LoadAt(a.literals, b.ConstI64(static_cast<int64_t>(inst.lhs)),
                         flt_ty ? SsaType::F64() : SsaType::I64());
            value = {flt_ty ? SplatF(s) : Splat64(s), v_false, flt_ty};
          } else {
            const uint64_t raw = U64(program.imm_words[inst.lhs]);
            value = {flt_ty ? Vf(std::bit_cast<double>(raw)) : Vi64(raw),
                     v_false, flt_ty};
          }
          break;
        }
        case LK::kPromoteNumeric:
          value = vals[inst.lhs].value;
          failed = vals[inst.lhs].failed;
          break;
        case LK::kNull:
          if (LambScalar::SliceInput(inst.type)) {
            value = SsaVecLane{
                .v = v_zero,
                .is_null = v_true,
                .is_double = false,
                .is_slice = true,
                .slice_hi = v_zero,
                .slice_always_inl = true,
            };
          } else {
            value = {flt_ty ? v_fzero : v_zero, v_true, flt_ty};
          }
          break;
        case LK::kEmptyIn:
          value = {v_zero, v_false, false};
          break;
        case LK::kInSet: {
          const auto& child = vals[inst.lhs];
          const auto& db =
              a.derived.at(LambScalar::DerivedUseKey(DK::kInSetDesc, inst.rhs));
          const bool is_str = program.code[inst.lhs].type == VT::kVarChar;
          const SsaValueId act =
              senv.Band(mask_of(id), senv.Band(senv.Bnot(child.value.is_null),
                                               senv.Bnot(child.failed)));
          failed = child.failed;
          if (db.in_view == kInvalidSsaValue) {
            replay_v = senv.Bor(replay_v, act);
            value = {v_zero, v_true, false};
            break;
          }
          auto emit_in_view =
              [&]() -> std::tuple<SsaValueId, SsaValueId, SsaValueId> {
            using IV = CompiledInPhysicalView;
            const SsaValueId view = db.in_view;
            auto vw = [&](size_t byte_off) {
              return Splat64(b.LoadAt(
                  view, b.ConstI64(static_cast<int64_t>(byte_off / 8U)),
                  SsaType::I64()));
            };
            const SsaValueId x = child.value.v;
            const SsaValueId miss_null =
                Splat1(b.ICmp(SsaCmpPred::kNe,
                              b.LoadAt(view,
                                       b.ConstI64(static_cast<int64_t>(
                                           offsetof(IV, has_null) / 8U)),
                                       SsaType::I64()),
                              z64));
            auto null_of = [&](SsaValueId found) {
              return senv.Bor(child.value.is_null,
                              senv.Band(senv.Bnot(found), miss_null));
            };
            auto inline_keys = [&](SsaValueId xv,
                                   SsaValueId lenv) -> SsaValueId {
              const SsaValueId cnt = vw(offsetof(IV, mask_or_count));
              SsaValueId hit = v_false;
              for (size_t k = 0; k < IV::kMaxInlineKeys; ++k) {
                SsaValueId eq =
                    b.And(b.ICmp(SsaCmpPred::kULt, Vi64(k), cnt),
                          b.ICmp(SsaCmpPred::kEq, xv,
                                 vw(offsetof(IV, inline_keys) + 8U * k)));
                if (lenv != kInvalidSsaValue) {
                  const SsaValueId klen = Splat64(
                      b.ZExt(b.LoadAt(view,
                                      b.ConstI64(static_cast<int64_t>(
                                          offsetof(IV, inline_lens) + k)),
                                      SsaType::U8()),
                             SsaType::I64()));
                  eq = b.And(eq, b.ICmp(SsaCmpPred::kEq, lenv, klen));
                }
                hit = k == 0 ? eq : b.Or(hit, eq);
              }
              return hit;
            };
            auto small_str = [&]() -> SsaValueId {
              const SsaValueId len = b.ZExt(SliceLen32V(x), V64());
              const SsaValueId raw8 = b.Or(
                  b.LShr(x, Vi64(32)), b.Shl(child.value.slice_hi, Vi64(32)));
              const SsaValueId eight = Vi64(8);
              const SsaValueId shift =
                  b.Select(b.ICmp(SsaCmpPred::kULt, len, eight),
                           b.Shl(len, Vi64(3)), v_zero);
              const SsaValueId mask = b.Select(
                  b.ICmp(SsaCmpPred::kEq, len, eight), Vi64(~uint64_t{0}),
                  b.Sub(b.Shl(v_one, shift), v_one));
              return b.And(b.ICmp(SsaCmpPred::kULe, len, eight),
                           inline_keys(b.And(raw8, mask), len));
            };
            auto mask64 = [&]() -> SsaValueId {
              const SsaValueId off = b.Sub(x, vw(offsetof(IV, min_val)));
              const SsaValueId in = b.ICmp(SsaCmpPred::kULt, off, Vi64(64));
              const SsaValueId bits = b.LShr(vw(offsetof(IV, mask_or_count)),
                                             b.Select(in, off, v_zero));
              return b.And(in,
                           b.ICmp(SsaCmpPred::kNe, b.And(bits, v_one), v_zero));
            };
            auto bitset = [&]() -> SsaValueId {
              const SsaValueId min_v = vw(offsetof(IV, min_val));
              const SsaValueId off = b.Sub(x, min_v);
              const SsaValueId in =
                  b.ICmp(SsaCmpPred::kULe, off,
                         b.Sub(vw(offsetof(IV, max_val)), min_v));
              const SsaValueId words_p = b.LoadAt(
                  view,
                  b.ConstI64(static_cast<int64_t>(offsetof(IV, bitset) / 8U)),
                  SsaType::Ptr(senv.in_alias));
              const SsaValueId word =
                  b.Gather(words_p, b.LShr(off, Vi64(6)), b.And(act, in),
                           v_zero, V64(), alignof(uint64_t));
              return b.And(
                  in, b.ICmp(SsaCmpPred::kNe,
                             b.And(b.LShr(word, b.And(off, Vi64(63))), v_one),
                             v_zero));
            };
            if constexpr (std::endian::native != std::endian::little) {
              if (is_str) return {v_false, v_true, act};
            }
            if (const auto tag =
                    FindShapeTag(frame_idx, inst.rhs, DK::kInSetDesc)) {
              SsaValueId found = kInvalidSsaValue;
              switch (static_cast<InTier>(*tag)) {
                case InTier::kSmallStr:
                  if (is_str) found = small_str();
                  break;
                case InTier::kInline1To8:
                  if (!is_str) found = inline_keys(x, kInvalidSsaValue);
                  break;
                case InTier::kMask64:
                  if (!is_str) found = mask64();
                  break;
                case InTier::kBitset:
                  if (!is_str) found = bitset();
                  break;
                default:
                  break;
              }
              if (found != kInvalidSsaValue) {
                return {found, null_of(found), v_false};
              }
            }
            const SsaValueId kind = b.LoadAt(view, z64, SsaType::I64());
            if (is_str) {
              const SsaValueId known = b.ICmp(SsaCmpPred::kEq, kind,
                                              b.ConstI64(IV::kInlineSmallStr));
              const SsaValueId found =
                  EmitIfElse1(b, known, "vpin.ss", V1(), small_str,
                              [&] { return v_false; });
              return {found, null_of(found),
                      senv.Band(act, Splat1(b.Not(known)))};
            }
            const SsaValueId known =
                b.ICmp(SsaCmpPred::kULt,
                       b.Sub(kind, b.ConstI64(IV::kInlineInt)), b.ConstI64(3));
            const SsaValueId found = EmitIfElse1(
                b, b.ICmp(SsaCmpPred::kEq, kind, b.ConstI64(IV::kInlineInt)),
                "vpin.il", V1(),
                [&] { return inline_keys(x, kInvalidSsaValue); },
                [&] {
                  return EmitIfElse1(
                      b, b.ICmp(SsaCmpPred::kEq, kind, b.ConstI64(IV::kMask64)),
                      "vpin.m64", V1(), mask64, [&] {
                        return EmitIfElse1(b,
                                           b.ICmp(SsaCmpPred::kEq, kind,
                                                  b.ConstI64(IV::kBitset)),
                                           "vpin.bs", V1(), bitset,
                                           [&] { return v_false; });
                      });
                });
            return {found, null_of(found),
                    senv.Band(act, Splat1(b.Not(known)))};
          };
          SsaValueId hit = kInvalidSsaValue;
          SsaValueId is_null = kInvalidSsaValue;
          SsaValueId rep = kInvalidSsaValue;
          if (senv.derived_err_free) {
            std::tie(hit, is_null, rep) = emit_in_view();
          } else {
            const std::array<SsaType, 3> rts{V1(), V1(), V1()};
            auto ih = b.BeginIf("vpin.valid", b.IsNotNullPtr(db.in_view), rts,
                                SsaBranchHint::kLikely);
            auto [vh, vn, vr] = emit_in_view();
            const std::array<SsaValueId, 3> ty{vh, vn, vr};
            b.BeginElse(ih, ty);
            const std::array<SsaValueId, 3> fy{v_false, v_true, act};
            const auto out = b.EndIf(ih, fy);
            hit = out[0];
            is_null = out[1];
            rep = out[2];
          }
          replay_v = senv.Bor(replay_v, rep);
          value = {b.Select(hit, v_one, v_zero), is_null, false};
          break;
        }
        case LK::kCheckBool: {
          const auto& in = vals[inst.lhs];
          if (is_bool_canon(inst.lhs)) {
            value = in.value;
            failed = in.failed;
          } else {
            failed = senv.Bor(in.failed, senv.EmitNonBool(ToSsa(in.value)));
            value = {b.And(in.value.v, v_one), in.value.is_null, false};
          }
          break;
        }
        case LK::kIsError:
          value = {is_err_never(inst.lhs)
                       ? v_zero
                       : senv.ZExtTo(vals[inst.lhs].failed, V64()),
                   v_false, false};
          break;
        case LK::kNullIfError: {
          const auto& in = vals[inst.lhs];
          const SsaValueId nf =
              (is_err_never(inst.lhs) || (sf && !sf->error_suppressed &&
                                          IsConstFalse(b.Program(), in.failed)))
                  ? in.value.is_null
                  : senv.Bor(in.value.is_null, in.failed);
          value = {in.value.v, nf, in.value.is_double};
          break;
        }
        case LK::kInRange: {
          const auto& xv = vals[inst.lhs].value;
          const auto& lov = vals[program.InRangeLo(id)].value;
          const auto& hiv = vals[program.InRangeHi(id)].value;
          const SsaValueId in_rng =
              b.InRange(xv.v, lov.v, hiv.v, inst.InRangeFlags());
          value = {senv.ZExtTo(in_rng, V64()), xv.is_null, false};
          failed = vals[inst.lhs].failed;
          break;
        }
        case LK::kCaseLut: {
          const SsaExprLane r = senv.EmitCaseLut(program.DecodeCaseLut(inst),
                                                 ToSsa(vals[inst.lhs].value));
          value = {flt_ty ? b.BitCast(r.bits, VF64()) : r.bits, r.is_null,
                   flt_ty};
          failed = vals[inst.lhs].failed;
          break;
        }
        case LK::kIfError:
        case LK::kSelect:
        case LK::kCoalesce: {
          const auto& lhs = vals[inst.lhs];
          const bool is_sel = inst.kind == LK::kSelect;
          const bool is_rec = inst.kind == LK::kIfError;
          if (is_rec && is_err_never(inst.lhs) && inst.type != VT::kNumeric) {
            value = {flt_ty ? ToVf64(lhs.value) : lhs.value.v,
                     lhs.value.is_null, flt_ty};
            failed = v_false;
            break;
          }
          const auto& yes = is_sel ? vals[program.SelectThen(id)] : lhs;
          const auto& no =
              is_sel ? vals[program.SelectElse(id)] : vals[inst.rhs];
          SsaValueId take = senv.Bnot(is_rec ? lhs.failed : lhs.value.is_null);
          if (is_sel) {
            take =
                senv.Band(take, b.ICmp(SsaCmpPred::kNe, lhs.value.v, v_zero));
          }
          auto lane_of = [&](const SsaVecLane& arm) {
            return flt_ty ? ToVf64(arm) : arm.v;
          };
          SsaValueId yv = lane_of(yes.value);
          SsaValueId nv = lane_of(no.value);
          if (inst.type == VT::kNumeric && a.dec_frame != nullptr &&
              id < a.dec_frame->ops.size()) {
            const auto& dop = a.dec_frame->ops[id];
            if (dop.needs_l_mul) {
              yv = mul_or_replay(
                  yv, dop.l_mul_vec,
                  senv.Band(mask_of(id),
                            senv.Band(take, senv.Bnot(yes.value.is_null))));
            }
            if (dop.needs_r_mul) {
              nv = mul_or_replay(
                  nv, dop.r_mul_vec,
                  senv.Band(
                      mask_of(id),
                      senv.Band(senv.Bnot(take), senv.Bnot(no.value.is_null))));
            }
          }
          value = {senv.Sel(take, yv, nv),
                   senv.Sel(take, yes.value.is_null, no.value.is_null), flt_ty};
          failed = is_rec ? senv.Band(lhs.failed, no.failed)
                          : senv.Bor(lhs.failed,
                                     senv.Sel(take, yes.failed, no.failed));
          break;
        }
        case LK::kCast:
        case LK::kSafeCast: {
          const auto& src = program.code[inst.lhs];
          const auto& arg = vals[inst.lhs];
          SsaValueId e = v_false;
          date_in_range = inst.type == VT::kDate && src.type != VT::kDate &&
                          sf != nullptr && sf->unchecked != FS::kNone;
          value = FromSsa(senv.EmitFixedCast(inst, src, ToSsa(arg.value),
                                             date_in_range, &e));
          failed = senv.Bor(arg.failed, e);
          break;
        }
        case LK::kUnary: {
          const auto& ch = vals[inst.lhs];
          const auto& c = ch.value;
          const SsaValueId nn = senv.Bnot(c.is_null);
          SsaValueId e = v_false;
          if (inst.unary == UO::kMinus && inst.type == VT::kNumeric) {
            const SsaValueId neg =
                b.Sub(v_zero, c.v, SsaCheckMode::kCheckedOvf);
            const SsaValueId ovf = b.RegionResult(neg, 1, V1());
            replay_v =
                senv.Bor(replay_v, senv.Band(mask_of(id), senv.Band(nn, ovf)));
            value = {neg, c.is_null, false};
          } else if (inst.unary == UO::kMinus && !c.is_double &&
                     sf != nullptr && sf->unchecked != FS::kNone) {
            const bool has_nsw = a.all_nn &&
                                 program.MaskOf(id) == LambScalar::kRootMask &&
                                 IsConstFalse(b.Program(), c.is_null);
            value = {b.Sub(v_zero, c.v,
                           has_nsw ? SsaCheckMode::kNsw : SsaCheckMode::kWrap),
                     c.is_null, false};
          } else {
            value = FromSsa(
                c.is_double ? senv.EmitUnaryDouble(inst.unary, ToSsa(c))
                            : senv.EmitUnaryInt(inst.unary, ToSsa(c), true,
                                                is_bool_canon(inst.lhs), &e));
          }
          failed = senv.Bor(ch.failed, e);
          break;
        }
        case LK::kCallBuiltin: {
          const auto& arg0 = vals[inst.lhs];
          const uint32_t rhs_id = inst.arity >= 2 ? program.CallArg(id, 1) : 0;
          const auto* arg1 = inst.arity >= 2 ? &vals[rhs_id] : nullptr;
          SsaValueId child_f =
              arg1 ? senv.Bor(arg0.failed, arg1->failed) : arg0.failed;
          SsaValueId e = v_false;
          if (arg0.value.is_slice) {
            const VT src_t = program.code[inst.lhs].type;
            if (LambScalar::ByteLength(inst.builtin, src_t)) {
              value = {b.ZExt(SliceLen32V(arg0.value.v), V64()),
                       arg0.value.is_null, false};
            } else {
              const bool upper = inst.builtin == SF::kUpper;
              const uint64_t pfx_hi_mask =
                  std::endian::native == std::endian::little
                      ? 0x8080808000000000ULL
                      : 0x0000000080808080ULL;
              const SsaValueId len32 = SliceLen32V(arg0.value.v);
              SsaValueId bad = b.ICmp(SsaCmpPred::kUGt, len32,
                                      Vi32(StringSlice::kInlineLimit));
              if (src_t == VT::kVarChar) {
                const SsaValueId hi_bits = b.Or(
                    b.And(arg0.value.v, Vi64(pfx_hi_mask)),
                    b.And(arg0.value.slice_hi, Vi64(0x8080808080808080ULL)));
                bad = senv.Bor(bad, b.ICmp(SsaCmpPred::kNe, hi_bits, v_zero));
              }
              const SsaValueId act_nn =
                  senv.Band(mask_of(id), senv.Bnot(arg0.value.is_null));
              replay_v = senv.Bor(replay_v, senv.Band(act_nn, bad));
              value = SsaVecLane{
                  .v = SwarAsciiCaseV(arg0.value.v, upper, pfx_hi_mask),
                  .is_null = arg0.value.is_null,
                  .is_double = false,
                  .is_slice = true,
                  .slice_hi = SwarAsciiCaseV(arg0.value.slice_hi, upper,
                                             0x8080808080808080ULL),
                  .slice_always_inl = true,
              };
            }
            failed = child_f;
            break;
          }
          const bool unchecked = sf != nullptr && sf->unchecked != FS::kNone;
          if (IsIntegerDatePart(inst.builtin)) {
            value = FromSsa(senv.EmitDatePart(
                inst.builtin, program.code[inst.lhs].type == VT::kTime,
                ToSsa(arg0.value), unchecked,
                (uint64_t{program.MaskOf(id)} << 32U) | inst.lhs,
                vec_civil_cache, &e));
          } else if (inst.builtin == SF::kUnixDate) {
            value = {arg0.value.v, arg0.value.is_null, false};
          } else if (inst.builtin == SF::kDateFromUnixDate) {
            const SsaValueId oob =
                unchecked ? v_false
                          : senv.EmitOutside(arg0.value.v, kDateMinDays,
                                             kDateMaxDays);
            e = senv.Band(senv.Bnot(arg0.value.is_null), oob);
            value = {senv.Sel(senv.Bor(arg0.value.is_null, oob), v_zero,
                              arg0.value.v),
                     arg0.value.is_null, false};
          } else if (inst.builtin == SF::kAbs && inst.type == VT::kNumeric) {
            const SsaValueId ovf = senv.Band(
                mask_of(id), senv.Band(senv.Bnot(arg0.value.is_null),
                                       b.ICmp(SsaCmpPred::kEq, arg0.value.v,
                                              Vi64(U64(kI64Min)))));
            replay_v = senv.Bor(replay_v, ovf);
            value = FromSsa(*senv.EmitNumericBuiltin(
                inst.builtin, ToSsa(arg0.value), nullptr, false, false, &e));
          } else if (inst.builtin == SF::kAbs && !arg0.value.is_double &&
                     is_nonneg(inst.lhs)) {
            value = {arg0.value.v, arg0.value.is_null, false};
          } else if ((inst.builtin == SF::kIsInf ||
                      inst.builtin == SF::kIsNan) &&
                     is_known_fin(inst.lhs)) {
            if (senv.use_opt_facts && is_double_range_fin(inst.lhs)) {
              RecordDoubleRangeProvenStats(
                  ResolveJitCompileTier(JitCompileTier::kTierA), 1U);
            }
            value = {v_zero, arg0.value.is_null, false};
          } else if (inst.builtin == SF::kGreatest ||
                     inst.builtin == SF::kLeast) {
            SsaExprLane acc = ToSsa(arg0.value);
            for (uint8_t k = 1; k < inst.arity; ++k) {
              const auto& rk = vals[program.CallArg(id, k)];
              if (k >= 2) child_f = senv.Bor(child_f, rk.failed);
              const SsaExprLane rv = ToSsa(rk.value);
              acc = *senv.EmitNumericBuiltin(inst.builtin, acc, &rv, flt_ty,
                                             true, &e);
            }
            if (flt_ty) acc = {senv.LaneToF64(acc), acc.is_null, true};
            value = FromSsa(acc);
          } else {
            std::optional<SsaVecLane> magic;
            if (inst.builtin == SF::kDiv || inst.builtin == SF::kMod) {
              magic = try_div_mod_v(inst.builtin == SF::kMod, inst.lhs, rhs_id,
                                    arg0.value, arg1->value, &e);
            }
            const SsaExprLane bv =
                arg1 != nullptr ? ToSsa(arg1->value) : SsaExprLane{};
            value = magic ? *magic
                          : FromSsa(*senv.EmitNumericBuiltin(
                                inst.builtin, ToSsa(arg0.value),
                                arg1 != nullptr ? &bv : nullptr, flt_ty,
                                !unchecked, &e));
          }
          failed = senv.Bor(child_f, e);
          break;
        }
        case LK::kNullIf:
        case LK::kBinary: {
          const auto& l = vals[inst.lhs].value;
          const auto& r = vals[inst.rhs].value;
          const SsaValueId en = senv.Bor(l.is_null, r.is_null);
          const SsaValueId nn = senv.Bnot(en);
          SsaValueId e = v_false;
          if (l.is_slice) {
            const SsaValueId act_nn = senv.Band(mask_of(id), nn);
            if (LambScalar::IsLike(inst.op)) {
              const auto& lk =
                  a.slice_frame->likes.at(program.code[inst.rhs].lhs);
              const SsaValueId l_len = SliceLen32V(l.v);
              const SsaValueId l_inl = b.ICmp(SsaCmpPred::kULe, l_len,
                                              Vi32(StringSlice::kInlineLimit));
              auto run_cand_lanes =
                  [&](SsaValueId cand_mask, SsaValueId base_mask,
                      const std::function<std::pair<SsaValueId, SsaValueId>(
                          SsaSliceView)>& lane_fn)
                  -> std::pair<SsaValueId, SsaValueId> {
                const std::array<SsaType, 2> rts{SsaType::I64(),
                                                 SsaType::Bool()};
                auto ih = b.BeginIf("vlk.cand",
                                    b.ICmp(SsaCmpPred::kNe, cand_mask, z64),
                                    rts, SsaBranchHint::kUnlikely);
                const std::array<SsaValueId, 3> winits{cand_mask, base_mask,
                                                       b.ConstBool(false)};
                auto wh = b.BeginWhile("vlk.loop", winits);
                const SsaValueId rem = wh.carried[0];
                const SsaValueId acc = wh.carried[1];
                const SsaValueId na = wh.carried[2];
                const SsaValueId bit = b.Cttz(rem, /*is_zero_undef=*/true);
                const SsaValueId row_i = b.Add(a.lane_base, bit);
                const SsaValueId slice_ptr =
                    b.Gep(l.slice_base, b.Shl(row_i, b.ConstI64(4)), 1);
                const SsaSliceView sv = senv.EmitSliceView(slice_ptr, false);
                const auto [hit64, lane_na] = lane_fn(sv);
                const SsaValueId next_acc =
                    b.Or(acc, b.Shl(b.And(hit64, b.ConstI64(1)), bit));
                const SsaValueId next_na = senv.Bor(na, lane_na);
                const SsaValueId next_rem = b.Blsr(rem);
                const std::array<SsaValueId, 3> nxt{next_rem, next_acc,
                                                    next_na};
                b.BreakIf(b.ICmp(SsaCmpPred::kEq, next_rem, z64), nxt);
                const auto wout = b.EndLoop(wh, nxt);
                const std::array<SsaValueId, 2> ty{wout[1], wout[2]};
                b.BeginElse(ih, ty);
                const std::array<SsaValueId, 2> fy{base_mask,
                                                   b.ConstBool(false)};
                const auto fout = b.EndIf(ih, fy);
                return {b.BitCast(fout[0], V1()), fout[1]};
              };
              auto emit_like_exact =
                  [&]() -> std::pair<SsaValueId, SsaValueId> {
                const SsaValueId head_eq =
                    b.ICmp(SsaCmpPred::kEq, l.v, lk.pat_lo_vec);
                const SsaValueId hi_eq =
                    b.ICmp(SsaCmpPred::kEq, l.slice_hi, lk.pat_hi_vec);
                const SsaValueId inl_v = Splat1(lk.pat_is_inl);
                const SsaValueId fast_eq = b.And(head_eq, b.And(inl_v, hi_eq));
                const SsaValueId need_long =
                    b.And(act_nn, b.And(head_eq, b.Not(inl_v)));
                if (l.slice_base == kInvalidSsaValue) {
                  return {fast_eq, need_long};
                }
                const auto [mv, _na] = run_cand_lanes(
                    PackMask(need_long), PackMask(fast_eq),
                    [&](SsaSliceView sv) -> std::pair<SsaValueId, SsaValueId> {
                      return {senv.EmitAffixMatch(sv, {lk.pat_len, lk.pat_data},
                                                  false, b.ConstBool(true)),
                              b.ConstBool(false)};
                    });
                return {mv, v_false};
              };
              auto emit_like_prefix =
                  [&]() -> std::pair<SsaValueId, SsaValueId> {
                const SsaValueId len_ok =
                    b.ICmp(SsaCmpPred::kUGe, l_len, lk.needle_len32_v);
                const SsaValueId pfx_ok = b.ICmp(
                    SsaCmpPred::kEq, b.And(l.v, lk.pfx_mask_v), lk.pfx_val_v);
                const SsaValueId hi_ok =
                    b.ICmp(SsaCmpPred::kEq, b.And(l.slice_hi, lk.hi_mask_v),
                           lk.hi_val_v);
                const SsaValueId le4_v = Splat1(lk.needle_le4);
                const SsaValueId le12_v = Splat1(lk.needle_le12);
                const SsaValueId fast_done = b.Or(le4_v, b.And(le12_v, l_inl));
                const SsaValueId fast_hit =
                    b.And(len_ok,
                          b.And(pfx_ok, b.And(fast_done, b.Or(le4_v, hi_ok))));
                const SsaValueId need_long = b.And(
                    act_nn, b.And(len_ok, b.And(pfx_ok, b.Not(fast_done))));
                if (l.slice_base == kInvalidSsaValue) {
                  return {fast_hit, need_long};
                }
                const auto [mv, _na] = run_cand_lanes(
                    PackMask(need_long), PackMask(fast_hit),
                    [&](SsaSliceView sv) -> std::pair<SsaValueId, SsaValueId> {
                      return {senv.EmitAffixMatch(
                                  sv, {lk.needle_len, lk.pat_data}, false),
                              b.ConstBool(false)};
                    });
                return {mv, v_false};
              };
              auto emit_like_suffix =
                  [&]() -> std::pair<SsaValueId, SsaValueId> {
                constexpr uint64_t kPfxHiMask =
                    std::endian::native == std::endian::little
                        ? 0x8080808000000000ULL
                        : 0x0000000080808080ULL;
                const SsaValueId len_ok =
                    b.ICmp(SsaCmpPred::kUGe, l_len, lk.needle_len32_v);
                const SsaValueId inl_hi =
                    b.Or(b.And(l.v, Vi64(kPfxHiMask)),
                         b.And(l.slice_hi, Vi64(0x8080808080808080ULL)));
                const SsaValueId inl_na = b.And(
                    act_nn,
                    b.And(l_inl, b.ICmp(SsaCmpPred::kNe, inl_hi, v_zero)));
                const SsaValueId le8_v = Splat1(lk.needle_le8);
                const SsaValueId fast_ok = b.And(b.And(len_ok, l_inl), le8_v);
                const SsaValueId start_b = b.ZExt(
                    b.Select(len_ok, b.Sub(l_len, lk.needle_len32_v), Vi32(0)),
                    V64());
                const SsaValueId b0_7 =
                    b.Or(b.LShr(l.v, Vi64(32)), b.Shl(l.slice_hi, Vi64(32)));
                const SsaValueId b8_11 = b.LShr(l.slice_hi, Vi64(32));
                const SsaValueId lt8 =
                    b.ICmp(SsaCmpPred::kULt, start_b, Vi64(8));
                const SsaValueId sh_lo =
                    b.Shl(b.Select(lt8, start_b, v_zero), Vi64(3));
                const SsaValueId sh_hi = b.Shl(
                    b.Select(lt8, v_zero, b.Sub(start_b, Vi64(8))), Vi64(3));
                const SsaValueId from_lo = b.Fshr(b8_11, b0_7, sh_lo);
                const SsaValueId from_hi = b.LShr(b8_11, sh_hi);
                const SsaValueId got = b.Select(lt8, from_lo, from_hi);
                const SsaValueId fast_hit = b.And(
                    fast_ok, b.ICmp(SsaCmpPred::kEq, b.And(got, lk.suf_mask_v),
                                    lk.suf_val_v));
                const SsaValueId need_long =
                    b.And(act_nn, b.And(len_ok, b.Not(fast_ok)));
                const SsaValueId inl_check = b.And(fast_hit, inl_na);
                if (l.slice_base == kInvalidSsaValue) {
                  return {fast_hit, b.Or(inl_check, need_long)};
                }
                const auto [mv, long_na] = run_cand_lanes(
                    PackMask(b.Or(need_long, inl_check)), PackMask(fast_hit),
                    [&](SsaSliceView sv) -> std::pair<SsaValueId, SsaValueId> {
                      const SsaValueId hit = senv.EmitAffixMatch(
                          sv, {lk.needle_len, lk.suf_data}, /*suffix=*/true);
                      const SsaValueId bad = senv.EmitSuffixBoundaryGuard(
                          sv, hit, lk.needle_len, "vlk.sf.u8");
                      return {hit, bad};
                    });
                return {mv, Splat1(long_na)};
              };
              auto emit_like_contains =
                  [&]() -> std::pair<SsaValueId, SsaValueId> {
                const SsaValueId len_ok =
                    b.ICmp(SsaCmpPred::kUGe, l_len, lk.needle_len32_v);
                const SsaValueId cand = b.And(act_nn, len_ok);
                if (l.slice_base == kInvalidSsaValue) {
                  return {v_false, cand};
                }
                const auto [mv, long_na] = run_cand_lanes(
                    PackMask(cand), z64,
                    [&](SsaSliceView sv) -> std::pair<SsaValueId, SsaValueId> {
                      return senv.EmitContainsExactMatch(
                          sv, {lk.needle_len, lk.cnt_data}, lk.b0, lk.b1,
                          lk.off_diff);
                    });
                return {mv, Splat1(long_na)};
              };
              SsaValueId res_b = kInvalidSsaValue;
              SsaValueId lk_rep = v_false;
              if (lk.spec_shape.has_value()) {
                switch (*lk.spec_shape) {
                  case LikeShape::kExact:
                    std::tie(res_b, lk_rep) = emit_like_exact();
                    break;
                  case LikeShape::kPrefix:
                    std::tie(res_b, lk_rep) = emit_like_prefix();
                    break;
                  case LikeShape::kSuffix:
                    std::tie(res_b, lk_rep) = emit_like_suffix();
                    break;
                  case LikeShape::kContains:
                    std::tie(res_b, lk_rep) = emit_like_contains();
                    break;
                  default:
                    res_b = v_false;
                    lk_rep = act_nn;
                    break;
                }
              } else {
                const std::array<SsaType, 2> rts{V1(), V1()};
                auto ih_sf = b.BeginIf("vlk.sf",
                                       b.ICmp(SsaCmpPred::kEq, lk.like_kind,
                                              b.ConstI64(kLikeDescKindSuffix)),
                                       rts);
                auto [sf_r, sf_d] = emit_like_suffix();
                const std::array<SsaValueId, 2> sf_y{sf_r, sf_d};
                b.BeginElse(ih_sf, sf_y);
                auto ih_cn =
                    b.BeginIf("vlk.cn",
                              b.ICmp(SsaCmpPred::kEq, lk.like_kind,
                                     b.ConstI64(kLikeDescKindContains)),
                              rts);
                auto [cn_r, cn_d] = emit_like_contains();
                const std::array<SsaValueId, 2> cn_y{cn_r, cn_d};
                b.BeginElse(ih_cn, cn_y);
                auto ih_ex = b.BeginIf("vlk.ex", lk.is_exact, rts);
                auto [ex_r, ex_d] = emit_like_exact();
                const std::array<SsaValueId, 2> ex_y{ex_r, ex_d};
                b.BeginElse(ih_ex, ex_y);
                auto [pf_r, pf_d] = emit_like_prefix();
                const std::array<SsaValueId, 2> pf_y{pf_r, pf_d};
                const auto ep_out = b.EndIf(ih_ex, pf_y);
                const auto cn_out = b.EndIf(ih_cn, ep_out);
                const auto sf_out = b.EndIf(ih_sf, cn_out);
                res_b = sf_out[0];
                lk_rep = sf_out[1];
              }
              replay_v = senv.Bor(replay_v, lk_rep);
              if (inst.op == BO::kNotLike) res_b = b.Not(res_b);
              value = {senv.ZExtTo(res_b, V64()), en, false};
              failed = senv.Bor(vals[inst.lhs].failed, vals[inst.rhs].failed);
              break;
            }
            const bool is_eq_kind = inst.op == BO::kEquals ||
                                    inst.op == BO::kNotEquals ||
                                    LambScalar::IsDistinct(inst.op);
            auto eval_long_slice_mask = [&](SsaValueId base_v,
                                            SsaValueId need_long, BO cmp_op,
                                            std::string tag) -> SsaValueId {
              const SsaValueId base_mask = PackMask(base_v);
              const SsaValueId cand_mask = PackMask(need_long);
              const SsaValueId final_mask = EmitIfElse1(
                  b, b.ICmp(SsaCmpPred::kNe, cand_mask, z64), std::move(tag),
                  SsaType::I64(),
                  [&] {
                    const SsaValueId lm =
                        call_compare_slice_mask(cand_mask, l, r, cmp_op);
                    return b.Or(b.And(base_mask, b.Not(cand_mask)), lm);
                  },
                  [&] { return base_mask; }, SsaBranchHint::kUnlikely);
              return b.BitCast(final_mask, V1());
            };
            auto is_slice_inl = [&](const SsaVecLane& s, SsaValueId len) {
              return s.slice_always_inl  ? v_true
                     : s.slice_never_inl ? v_false
                     : s.slice_lit_inl != kInvalidSsaValue
                         ? Splat1(s.slice_lit_inl)
                         : b.ICmp(SsaCmpPred::kULe, len,
                                  Vi32(StringSlice::kInlineLimit));
            };
            if (is_eq_kind) {
              const SsaValueId head_eq = b.ICmp(SsaCmpPred::kEq, l.v, r.v);
              const SsaValueId hi_eq =
                  b.ICmp(SsaCmpPred::kEq, l.slice_hi, r.slice_hi);
              const bool always_inl = l.slice_always_inl || r.slice_always_inl;
              SsaValueId eq_v = kInvalidSsaValue;
              if (always_inl) {
                eq_v = b.And(head_eq, hi_eq);
              } else {
                const SsaValueId inl_v =
                    (l.slice_never_inl || r.slice_never_inl) ? v_false
                    : l.slice_lit_inl != kInvalidSsaValue
                        ? Splat1(l.slice_lit_inl)
                    : r.slice_lit_inl != kInvalidSsaValue
                        ? Splat1(r.slice_lit_inl)
                        : b.ICmp(SsaCmpPred::kULe, SliceLen32V(l.v),
                                 Vi32(StringSlice::kInlineLimit));
                eq_v = eval_long_slice_mask(
                    b.And(head_eq, b.And(inl_v, hi_eq)),
                    b.And(act_nn, b.And(head_eq, b.Not(inl_v))), BO::kEquals,
                    "sl.eq.long");
              }
              if (LambScalar::IsDistinct(inst.op)) {
                value = FromSsa(
                    senv.EmitDistinct(inst.op, ToSsa(l), ToSsa(r), eq_v));
              } else {
                const SsaValueId res_b =
                    inst.op == BO::kEquals ? eq_v : b.Not(eq_v);
                value = {senv.ZExtTo(res_b, V64()), en, false};
              }
            } else {
              const auto upred = *ToSsaCmpPred(inst.op, /*is_unsigned=*/true);
              const SsaValueId l_len = SliceLen32V(l.v);
              const SsaValueId r_len = SliceLen32V(r.v);
              const SsaValueId l_pfx = SlicePfxBe32V(l.v);
              const SsaValueId r_pfx = SlicePfxBe32V(r.v);
              const SsaValueId pfx_eq = b.ICmp(SsaCmpPred::kEq, l_pfx, r_pfx);
              const SsaValueId pfx_cmp = b.ICmp(upred, l_pfx, r_pfx);
              const SsaValueId len_cmp = b.ICmp(upred, l_len, r_len);
              const SsaValueId min_len = b.Select(
                  b.ICmp(SsaCmpPred::kULe, l_len, r_len), l_len, r_len);
              const SsaValueId short_cmp =
                  b.ICmp(SsaCmpPred::kULe, min_len, Vi32(4));
              const SsaValueId both_inl =
                  b.And(is_slice_inl(l, l_len), is_slice_inl(r, r_len));
              const SsaValueId l_t = SliceTailBe64V(l.slice_hi);
              const SsaValueId r_t = SliceTailBe64V(r.slice_hi);
              const SsaValueId tail_res =
                  b.Select(b.ICmp(SsaCmpPred::kEq, l_t, r_t), len_cmp,
                           b.ICmp(upred, l_t, r_t));
              const SsaValueId fast_res = b.Select(
                  pfx_eq, b.Select(short_cmp, len_cmp, tail_res), pfx_cmp);
              const SsaValueId need_long = senv.Band(
                  act_nn, senv.Band(pfx_eq, senv.Band(senv.Bnot(short_cmp),
                                                      senv.Bnot(both_inl))));
              SsaValueId res_v = fast_res;
              if (l.slice_base == kInvalidSsaValue ||
                  r.slice_base == kInvalidSsaValue) {
                replay_v = senv.Bor(replay_v, need_long);
              } else if (!IsConstFalse(b.Program(), need_long)) {
                res_v = eval_long_slice_mask(fast_res, need_long, inst.op,
                                             "sl.ord.long");
              }
              value = {senv.ZExtTo(res_v, V64()), en, false};
            }
            failed = senv.Bor(vals[inst.lhs].failed, vals[inst.rhs].failed);
            break;
          }
          if (a.dec_frame != nullptr && id < a.dec_frame->ops.size() &&
              a.dec_frame->ops[id].is_dec_op) {
            const auto& dop = a.dec_frame->ops[id];
            const SsaValueId act_nn = senv.Band(mask_of(id), nn);
            if (dop.cmp.prepared) {
              const SsaValueId xv = dop.cmp.lit_on_rhs ? l.v : r.v;
              const SsaValueId raw_c =
                  b.ICmp(dop.cmp.pred, xv, dop.cmp.bound_vec);
              const SsaValueId res_c =
                  b.Select(dop.cmp.is_const, dop.cmp.const_val, raw_c);
              if (LambScalar::IsDistinct(inst.op)) {
                value = FromSsa(
                    senv.EmitDistinct(inst.op, ToSsa(l), ToSsa(r), res_c));
              } else {
                value = {senv.ZExtTo(res_c, V64()), en, false};
              }
            } else if (inst.op == BO::kMultiply) {
              value = {mul_or_replay(l.v, r.v, act_nn), en, false};
            } else {
              SsaValueId al = l.v;
              SsaValueId ar = r.v;
              if (dop.needs_l_mul)
                al = mul_or_replay(al, dop.l_mul_vec, act_nn);
              if (dop.needs_r_mul)
                ar = mul_or_replay(ar, dop.r_mul_vec, act_nn);
              if (inst.op == BO::kAdd || inst.op == BO::kSubtract) {
                const SsaValueId v =
                    inst.op == BO::kAdd
                        ? b.Add(al, ar, SsaCheckMode::kCheckedOvf)
                        : b.Sub(al, ar, SsaCheckMode::kCheckedOvf);
                const SsaValueId ovf = b.RegionResult(v, 1, V1());
                replay_v = senv.Bor(replay_v, senv.Band(act_nn, ovf));
                value = {v, en, false};
              } else {
                value = FromSsa(senv.EmitBinaryInt(inst.op, {al, l.is_null},
                                                   {ar, r.is_null}, {}, &e));
              }
            }
            failed = senv.Bor(vals[inst.lhs].failed, vals[inst.rhs].failed);
            break;
          }
          const bool flt =
              inst.type == VT::kDouble || l.is_double || r.is_double;
          if (inst.op == BO::kModulo && !flt) {
            if (auto mr = try_div_mod_v(true, inst.lhs, inst.rhs, l, r, &e)) {
              value = *mr;
              failed = senv.Bor(
                  e, senv.Bor(vals[inst.lhs].failed, vals[inst.rhs].failed));
              break;
            }
          }
          if (flt) {
            if (LambScalar::IsComparisonPredicate(inst.op)) {
              value = FromSsa(senv.EmitBinaryDouble(inst.op, ToSsa(l), ToSsa(r),
                                                    false, &e));
            } else {
              const bool has_def_child = can_defer_fp_ovf[inst.lhs] != 0 ||
                                         can_defer_fp_ovf[inst.rhs] != 0;
              const bool skip_chk = sf != nullptr && sf->unchecked != FS::kNone;
              const bool l_dr = is_double_range_fin(inst.lhs);
              const bool r_dr = is_double_range_fin(inst.rhs);
              const bool l_fin =
                  is_trivial_fin_type(program.code[inst.lhs].type) || l_dr;
              const bool r_fin =
                  is_trivial_fin_type(program.code[inst.rhs].type) || r_dr;
              value =
                  emit_checked_fp_bin(inst.op, l, r, en, nn, &e, skip_chk,
                                      can_defer_fp_ovf[id] != 0, has_def_child,
                                      l_fin, r_fin, l_dr, r_dr);
            }
          } else if (const auto pred = ToSsaCmpPred(inst.op)) {
            const auto narrow_bits_of = [&](size_t cid) noexcept -> uint8_t {
              const ScalarInstFacts* cf = fact_at(cid);
              if (cf == nullptr || cf->range_strength == FS::kNone ||
                  cf->narrow_signed_bits == 0U ||
                  cf->narrow_signed_bits > 32U) {
                return 64U;
              }
              return cf->narrow_signed_bits;
            };
            const uint8_t ncmp_b =
                std::max(narrow_bits_of(inst.lhs), narrow_bits_of(inst.rhs));
            if (ncmp_b <= 32U) {
              const SsaType nvt =
                  ncmp_b <= 8U ? SsaType::I8(W)
                               : (ncmp_b <= 16U ? SsaType::I16(W) : V32());
              const SsaValueId cmp_v =
                  b.ICmp(*pred, b.Trunc(l.v, nvt), b.Trunc(r.v, nvt));
              value = {senv.ZExtTo(cmp_v, V64()), en, false};
            } else {
              value = {senv.ZExtTo(b.ICmp(*pred, l.v, r.v), V64()), en, false};
            }
          } else if (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                     inst.op == BO::kMultiply) {
            const bool date_sub_safe =
                inst.op == BO::kSubtract && inst.type == VT::kInt64 &&
                program.code[inst.lhs].type == VT::kDate &&
                program.code[inst.rhs].type == VT::kDate;
            if (date_sub_safe || (sf && sf->unchecked != FS::kNone)) {
              const bool has_nsw = a.all_nn &&
                                   program.MaskOf(static_cast<uint32_t>(id)) ==
                                       LambScalar::kRootMask &&
                                   IsConstFalse(b.Program(), l.is_null) &&
                                   IsConstFalse(b.Program(), r.is_null);
              const SsaCheckMode cm =
                  has_nsw ? SsaCheckMode::kNsw : SsaCheckMode::kWrap;
              SsaValueId res = kInvalidSsaValue;
              if (inst.op == BO::kAdd) {
                res = b.Add(l.v, r.v, cm);
              } else if (inst.op == BO::kSubtract) {
                res = b.Sub(l.v, r.v, cm);
              } else if (sf &&
                         sf->pow2_shift != ScalarInstFacts::kNoPow2Shift &&
                         inst.type == VT::kInt64) {
                const SsaValueId var = sf->pow2_from_lhs ? r.v : l.v;
                res = b.Shl(var, Vi64(sf->pow2_shift));
              } else if (is_narrow_i32(inst.lhs) && is_narrow_i32(inst.rhs) &&
                         inst.type == VT::kInt64) {
                if (sf && sf->narrow_signed_bits > 0U &&
                    sf->narrow_signed_bits <= 32U &&
                    sf->range_strength != FS::kNone) {
                  const uint8_t mb =
                      std::max({sf->narrow_signed_bits,
                                fact_at(inst.lhs)->narrow_signed_bits,
                                fact_at(inst.rhs)->narrow_signed_bits});
                  const SsaType mty = mb <= 16U ? SsaType::I16(W) : V32();
                  res = b.SExt(b.Mul(b.Trunc(l.v, mty), b.Trunc(r.v, mty), cm),
                               V64());
                } else {
                  res = b.Mul(b.SExt(b.Trunc(l.v, V32()), V64()),
                              b.SExt(b.Trunc(r.v, V32()), V64()), cm);
                }
              } else {
                res = b.Mul(l.v, r.v, cm);
              }
              value = {res, en, false};
              if (inst.type == VT::kDate && sf &&
                  sf->date_range_check_free != FS::kNone) {
                date_in_range = true;
              }
            } else {
              value = FromSsa(
                  senv.EmitBinaryInt(inst.op, ToSsa(l), ToSsa(r), {}, &e));
            }
          } else {
            const ScalarInstFacts* rf = fact_at(inst.rhs);
            const SsaLaneFacts facts{
                .l_canonical = is_bool_canon(inst.lhs),
                .r_canonical = is_bool_canon(inst.rhs),
                .true_only = sf != nullptr && sf->true_only,
                .shift_in_range =
                    (sf != nullptr && sf->unchecked != FS::kNone) ||
                    (rf != nullptr && rf->range_strength != FS::kNone &&
                     !rf->int_range.is_empty && rf->int_range.Within(0, 63)),
            };
            value = FromSsa(
                senv.EmitBinaryInt(inst.op, ToSsa(l), ToSsa(r), facts, &e));
          }
          if (inst.type == VT::kDate && !date_in_range) {
            e = senv.Bor(e, senv.Band(senv.Bnot(value.is_null),
                                      senv.EmitOutside(value.v, kDateMinDays,
                                                       kDateMaxDays)));
          }
          const SsaValueId l_err = vals[inst.lhs].failed;
          SsaValueId r_err = vals[inst.rhs].failed;
          if (LambScalar::IsLogical(inst.op)) {
            const SsaValueId lnz = b.ICmp(SsaCmpPred::kNe, l.v, v_zero);
            const SsaValueId act =
                senv.Bor(l.is_null, inst.op == BO::kAnd ? lnz : senv.Bnot(lnz));
            r_err = senv.Band(act, r_err);
          }
          failed = senv.Bor(e, senv.Bor(l_err, r_err));
          break;
        }
        default:
          break;
      }
      if (inst.kind == LK::kNullIf) {
        const SsaValueId hit = senv.Band(
            senv.Bnot(value.is_null), b.ICmp(SsaCmpPred::kNe, value.v, v_zero));
        const auto& src = vals[inst.lhs].value;
        value = {src.v, senv.Bor(src.is_null, hit), src.is_double};
      }
      if (inst.type == VT::kDate && !date_in_range &&
          !(sf && sf->date_clamp_redundant != FS::kNone)) {
        const SsaValueId lo = Vi64(U64(kDateMinDays));
        const SsaValueId hi = Vi64(U64(kDateMaxDays));
        value.v = b.Select(
            b.ICmp(SsaCmpPred::kSLt, value.v, lo), lo,
            b.Select(b.ICmp(SsaCmpPred::kSGt, value.v, hi), hi, value.v));
      }
      if (is_err_never(id) && can_defer_fp_ovf[id] == 0) {
        failed = v_false;
      }
      vals.push_back({value, failed});
    }
    if (!(a.opt != nullptr && a.opt->all_unchecked)) {
      SsaValueId sql_f = v_false;
      if (program.outputs.empty()) {
        sql_f = vals.back().failed;
      } else if (!a.active_roots.empty()) {
        for (const size_t ri : a.active_roots) {
          sql_f = senv.Bor(sql_f, vals[program.outputs[ri]].failed);
        }
      } else {
        for (const uint32_t root : program.outputs) {
          sql_f = senv.Bor(sql_f, vals[root].failed);
        }
      }
      *a.err_out = senv.Bor(*a.err_out, sql_f);
    }
    *a.replay_out = senv.Bor(*a.replay_out, replay_v);
    return vals;
  }
};

SsaValueId EmitHorizontalSum128Ssa(LambSsaBuilder& b, SsaValueId lo,
                                   SsaValueId hi, uint8_t width) {
  if (width == 1U) return EmitPackI128(b, lo, hi, /*sext_hi=*/true);
  SsaValueId sum = b.ConstI(SsaType::I128(), 0);
  for (uint8_t k = 0; k < width; ++k) {
    sum = b.Add(sum, EmitPackI128(b, b.ExtractLane(lo, k, SsaType::I64()),
                                  b.ExtractLane(hi, k, SsaType::I64()),
                                  /*sext_hi=*/true));
  }
  return sum;
}

SsaValueId EmitHorizontalExtremeSsa(LambSsaBuilder& b, JitStageAggKind kind,
                                    SsaValueId v, uint8_t width) {
  if (width == 1U) return v;
  switch (kind) {
    case Agg::kMinInt64:
      return b.ReduceSMin(v);
    case Agg::kMaxInt64:
      return b.ReduceSMax(v);
    case Agg::kMinDouble:
      return b.ReduceFMin(v);
    case Agg::kMaxDouble:
      return b.ReduceFMax(v);
    default:
      return b.ExtractLane(v, 0, SsaType::I64());
  }
}

}  // namespace

// ---------------------------------------------------------------------------
// Slice 2: Unified LambSSA Ungrouped Reduce Stage Builder (5 Variants x 2L/3L)
// ---------------------------------------------------------------------------

LambSsaProgram BuildReduceStageSsa(
    span<const LambScalar* const> programs, const LambScalar* filter,
    const StageProgram& stage_ir, bool use_opt_facts, bool wp_all_unchecked,
    const StageOptResult* precomputed_filter_opt,
    span<const StageOptResult> precomputed_proj_opts,
    span<const StageAggBinding> reduce_aggs, const StageReduceConfig& cfg) {
  ResetPendingDoubleRangeProvenStats();
  using RV = JitInt64Kernels::Impl::ReduceVariant;
  using ReduceDesc = JitInt64Kernels::Impl::ReduceExecDesc;
  using ReduceK5bOut = JitInt64Kernels::Impl::ReduceK5bOut;
  using enum JitStageAggKind;

  const bool is_dense_hot = cfg.variant == RV::kDenseHot;
  const bool is_dense_warm = cfg.variant == RV::kDenseWarm;
  const bool is_sel_hot = cfg.variant == RV::kSelHot;
  const bool is_sel_warm = cfg.variant == RV::kSelWarm;
  const bool is_gen = cfg.variant == RV::kGen;
  const bool is_sel_simd = is_sel_hot || is_sel_warm;
  const bool is_simd =
      (is_dense_hot || is_dense_warm || is_sel_simd) && cfg.simd_width >= 2U;
  const bool assume_nn = is_dense_hot || is_sel_hot;
  const uint8_t W = is_simd ? cfg.simd_width : uint8_t{1};
  const bool vec = W > 1U;
  const size_t na = reduce_aggs.size();

  std::vector<JitGroupAggSpec> specs;
  specs.reserve(na);
  bool any_sum_double = false;
  bool all_sum_double = true;
  for (const auto& ab : reduce_aggs) {
    specs.push_back(ab.spec);
    if (ab.spec.kind == kSumDouble) {
      any_sum_double = true;
    } else {
      all_sum_double = false;
    }
  }
  const AggStateLayout reduce_layout = AggStateLayout::Build(specs);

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
  const bool any_call = has_call(filter) ||
                        std::any_of(programs.begin(), programs.end(), has_call);

  size_t total_in_sets = 0;
  size_t total_likes = 0;
  StrCmpCounts str_cmps;
  size_t total_in_cols = 0;
  auto count_shape = [&](const LambScalar* p) {
    if (p == nullptr) return;
    std::unordered_set<uint32_t> seen_cols;
    for (const auto& inst : p->code) {
      if (inst.kind == LK::kInput) {
        seen_cols.insert(inst.lhs);
      } else if (inst.kind == LK::kDerivedFrame) {
        if (inst.GetDerivedKind() == DK::kInSetDesc) ++total_in_sets;
        if (inst.GetDerivedKind() == DK::kLikeDesc) ++total_likes;
      } else {
        CountVarCharCmp(*p, inst, use_opt_facts, str_cmps);
      }
    }
    total_in_cols += seen_cols.size();
  };
  count_shape(filter);
  for (const LambScalar* p : programs) count_shape(p);
  const bool defer_in_ptrs = total_in_cols >= 6U;

  StageOptResult filter_opt;
  std::vector<StageOptResult> proj_opts;
  if (use_opt_facts) {
    if ((!filter || precomputed_filter_opt != nullptr) &&
        precomputed_proj_opts.size() == programs.size()) {
      if (precomputed_filter_opt != nullptr) {
        filter_opt = *precomputed_filter_opt;
      }
      proj_opts.assign(precomputed_proj_opts.begin(),
                       precomputed_proj_opts.end());
    } else {
      AnalyzeStageFrames(filter, programs, /*packed=*/false, {}, {}, {},
                         wp_all_unchecked, &filter_opt, &proj_opts);
    }
  }

  LambSsaBuilder b(cfg.sym_name, SsaType::I64(), "tinylamb.stage");
  b.Program().is_explicit_simd = vec;
  b.Program().disable_loop_vec = vec;
  if (!any_call) {
    b.Program().fn_mem_mode = 6U;  // Ref / ModRef
    b.Program().no_sync_no_free = true;
  }

  const uint8_t in_a = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t state_a = b.AddAliasDomain("reduce.state", /*readonly=*/false);

  const bool hoist_ptrs =
      vec && !defer_in_ptrs && na <= 6U &&
      !(filter == nullptr && !is_sel_simd && any_sum_double && na >= 5U);
  const bool hoist_w0 =
      vec && (hoist_ptrs ||
              std::ranges::count_if(reduce_aggs, [](const StageAggBinding& ab) {
                return ab.spec.kind == kSumDouble;
              }) <= 4);

  const SsaValueId reduce_desc = b.AddParam({
      .name = "reduce_desc",
      .type = SsaType::Ptr(in_a),
      .align = alignof(ReduceDesc),
      .deref_bytes =
          hoist_ptrs ? static_cast<uint32_t>(sizeof(ReduceDesc)) : 0U,
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId start_arg =
      b.AddParam({.name = "start", .type = SsaType::I64(), .no_undef = true});
  const SsaValueId count_arg =
      b.AddParam({.name = "count", .type = SsaType::I64(), .no_undef = true});

  const SsaValueId z64 = b.ConstI64(0);
  const SsaValueId one64 = b.ConstI64(1);
  const SsaValueId ovf_ret = b.ConstI64(-1);
  const SsaValueId deopt_ret = b.ConstI64(-2);
  const SsaValueId btrue = b.ConstBool(true);

  auto load_rdesc = [&](size_t off, SsaType ty) {
    return b.DescLoad(reduce_desc, static_cast<uint32_t>(off), ty);
  };
  auto r_byte = [&](SsaValueId base, uint32_t off) {
    return off == 0U ? base : b.Gep(base, b.ConstI64(off), 1);
  };
  auto r_bit_ptr = [&](SsaValueId rec, uint16_t bit) {
    return r_byte(rec, reduce_layout.non_empty_offset +
                           (static_cast<uint32_t>(bit >> 6) * 8U));
  };
  auto r_set_bit = [&](SsaValueId rec, uint16_t bit, SsaValueId cond) {
    const SsaValueId p = r_bit_ptr(rec, bit);
    b.Store(p,
            b.Or(b.Load(p, SsaType::I64()),
                 b.Select(cond, b.ConstI64(int64_t{1} << (bit & 63U)), z64)));
  };

  auto checked_counts = [&](SsaValueId st_ptr, span<const SsaValueId> add,
                            const std::function<void(SsaValueId)>& bail_fn) {
    std::vector<SsaValueId> out(na, kInvalidSsaValue);
    for (size_t a = 0; a < na; ++a) {
      const auto& f = reduce_layout.fields[a];
      if (!f.has_count) continue;
      const SsaValueId c0 =
          b.Load(r_byte(st_ptr, f.count_offset), SsaType::I64());
      const SsaValueId nc = b.Add(c0, add[a], SsaCheckMode::kCheckedOvf);
      const SsaValueId ovf = b.RegionResult(nc, 1, SsaType::Bool());
      bail_fn(ovf);
      out[a] = nc;
    }
    return out;
  };
  auto commit_count = [&](size_t a, SsaValueId st_ptr, SsaValueId new_cnt,
                          SsaValueId any) {
    const auto& f = reduce_layout.fields[a];
    if (f.has_count) {
      b.Store(r_byte(st_ptr, f.count_offset), new_cnt);
    } else if (f.needs_non_empty_bit) {
      r_set_bit(st_ptr, f.non_empty_bit, any);
    }
  };

  // P0-2a: unfiltered COUNT(*)-only reduce needs no row loop (pinned by
  // jit_test.cpp checking absence of `r.vec` / `rs.row`).
  if (!filter && programs.empty() && !reduce_aggs.empty() &&
      std::ranges::all_of(reduce_aggs, [](const StageAggBinding& ab) {
        return ab.spec.kind == kCountStar;
      })) {
    const SsaValueId total =
        b.Select(b.ICmp(SsaCmpPred::kULt, start_arg, count_arg),
                 b.Sub(count_arg, start_arg), z64);
    const SsaValueId st_ptr =
        load_rdesc(offsetof(ReduceDesc, state_buf), SsaType::Ptr(state_a));
    const std::vector<SsaValueId> add_all(na, total);
    const auto new_cnt = checked_counts(
        st_ptr, add_all, [&](SsaValueId bad) { EmitBailIf(b, bad, ovf_ret); });
    const SsaValueId any_rows = b.ICmp(SsaCmpPred::kNe, total, z64);
    for (size_t a = 0; a < na; ++a) {
      commit_count(a, st_ptr, new_cnt[a], any_rows);
    }
    b.Return(total);
    return std::move(b).Finish();
  }

  SsaExprEnv senv{.b = b};
  senv.in_alias = in_a;
  senv.arena_val = b.ConstNullPtr();
  senv.bail_ret = ovf_ret;
  senv.deopt_ret = deopt_ret;
  senv.inline_like_desc = total_likes <= 1U && programs.size() <= 1U;
  senv.inline_str_cmp = str_cmps.InlineGeneral();
  senv.inline_lit_str_eq = str_cmps.InlineLitEq();
  senv.is_any_agg = true;
  senv.use_opt_facts = use_opt_facts;
  senv.simd_width = vec ? W : uint8_t{0};
  senv.total_in_sets = total_in_sets;

  SsaVecExprEnv venv{.senv = senv,
                     .b = b,
                     .W = W,
                     .deopt_ret = deopt_ret,
                     .filter = filter,
                     .programs = programs};

  const SsaValueId selection_arg =
      (is_sel_simd || is_gen)
          ? load_rdesc(offsetof(ReduceDesc, selection), SsaType::Ptr(in_a))
          : kInvalidSsaValue;

  const SsaValueId filter_literals =
      (filter && filter->RequiredBindings().query)
          ? load_rdesc(offsetof(ReduceDesc, filter_literals),
                       SsaType::Ptr(in_a))
          : kInvalidSsaValue;
  const std::vector<SsaInputBinding> filter_cols =
      (filter && filter->RequiredBindings().row)
          ? senv.LoadInputs(*filter,
                            load_rdesc(offsetof(ReduceDesc, filter_inputs),
                                       SsaType::Ptr(in_a)),
                            {}, {}, defer_in_ptrs, assume_nn)
          : std::vector<SsaInputBinding>{};
  const std::vector<SsaValueId> filter_imm_str_globals =
      filter ? senv.InitImmStrGlobals(*filter) : std::vector<SsaValueId>{};
  const std::vector<SsaHoistedNumLit> filter_hoisted_num_lits =
      filter ? senv.InitHoistedNumLits(*filter, filter_literals)
             : std::vector<SsaHoistedNumLit>{};
  const SsaDerivedMap filter_derived =
      filter ? senv.InitDerived(*filter, filter_literals) : SsaDerivedMap{};
  const std::vector<SsaExprVal> filter_cache =
      (!vec && filter)
          ? senv.PrecomputeScalar(*filter, filter_literals,
                                  use_opt_facts ? &filter_opt : nullptr)
          : std::vector<SsaExprVal>{};

  bool any_er = false;
  bool any_el = false;
  for (const LambScalar* p : programs) {
    const auto req = p->RequiredBindings();
    any_er |= req.row;
    any_el |= req.query;
  }
  const SsaValueId expr_in_arr =
      any_er ? load_rdesc(offsetof(ReduceDesc, expr_inputs), SsaType::Ptr(in_a))
             : kInvalidSsaValue;
  const SsaValueId expr_lit_arr =
      any_el
          ? load_rdesc(offsetof(ReduceDesc, expr_literals), SsaType::Ptr(in_a))
          : kInvalidSsaValue;

  struct ReduceFrame {
    std::vector<SsaInputBinding> cols;
    SsaValueId literals{kInvalidSsaValue};
    SsaDerivedMap derived;
    std::vector<SsaValueId> imm_str_globals;
    std::vector<SsaHoistedNumLit> hoisted_num_lits;
    std::vector<SsaExprVal> precomputed;
    SsaSimdSliceFrame slice_frame;
  };
  std::vector<ReduceFrame> frames(programs.size());
  for (size_t i = 0; i < programs.size(); ++i) {
    const auto req = programs[i]->RequiredBindings();
    frames[i].imm_str_globals = senv.InitImmStrGlobals(*programs[i]);
    if (req.row) {
      const SsaValueId ei = b.LoadAt(
          expr_in_arr, b.ConstI64(static_cast<int64_t>(i)), SsaType::Ptr(in_a));
      frames[i].cols =
          senv.LoadInputs(*programs[i], ei, {}, {}, defer_in_ptrs, assume_nn);
    }
    if (req.query) {
      frames[i].literals =
          b.LoadAt(expr_lit_arr, b.ConstI64(static_cast<int64_t>(i)),
                   SsaType::Ptr(in_a));
      frames[i].hoisted_num_lits =
          senv.InitHoistedNumLits(*programs[i], frames[i].literals);
      frames[i].derived = senv.InitDerived(*programs[i], frames[i].literals);
    }
    if (!vec) {
      frames[i].precomputed =
          senv.PrecomputeScalar(*programs[i], frames[i].literals,
                                use_opt_facts ? &proj_opts[i] : nullptr);
    } else {
      frames[i].slice_frame = venv.BuildSimdSliceFrame(
          static_cast<uint32_t>(i + 1U), *programs[i], frames[i].literals,
          frames[i].derived, frames[i].imm_str_globals);
    }
  }
  const SsaSimdSliceFrame filter_slice_frame =
      (vec && filter)
          ? venv.BuildSimdSliceFrame(0U, *filter, filter_literals,
                                     filter_derived, filter_imm_str_globals)
          : SsaSimdSliceFrame{};

  auto load_dvals = [&](size_t a) {
    return load_rdesc(offsetof(ReduceDesc, dvals) + a * sizeof(void*),
                      SsaType::Ptr(in_a));
  };
  auto load_dnulls = [&](size_t a) {
    return load_rdesc(offsetof(ReduceDesc, dnulls) + a * sizeof(void*),
                      SsaType::Ptr(in_a));
  };
  auto load_window = [&](size_t a) {
    return b.SExt(load_rdesc(offsetof(ReduceDesc, w0) + a * sizeof(int32_t),
                             SsaType::I32()),
                  SsaType::I64());
  };

  auto ci = [&](uint64_t v) {
    return b.ConstI64(std::bit_cast<int64_t>(v), W);
  };
  const SsaValueId no_lane = b.ConstBool(false, W);
  const SsaValueId all_lane = b.ConstBool(true, W);
  auto lane_bits = [&](SsaValueId mask) {
    return vec ? b.BitMask(mask, SsaType::I64()) : b.ZExt(mask, SsaType::I64());
  };
  auto lane_count = [&](SsaValueId mask) {
    return vec ? b.Popcnt(b.BitMask(mask, SsaType::I64()))
               : b.ZExt(mask, SsaType::I64());
  };
  auto sum_lanes = [&](SsaValueId v) { return vec ? b.ReduceAdd(v) : v; };

  static_assert(1U + 3U * kMaxReduceStageAggs <= 64U);
  constexpr uint64_t kErrBit = uint64_t{1};
  auto flag_bit = [](size_t a, unsigned which) constexpr -> uint64_t {
    return uint64_t{1} << (1U + 3U * a + which);
  };
  constexpr unsigned kSeen = 0;
  constexpr unsigned kWinSeen = 1;
  constexpr unsigned kWinNnz = 2;
  auto set_flag = [&](SsaValueId flags, SsaValueId cond, uint64_t mask) {
    return IsConstFalse(b.Program(), cond)
               ? flags
               : b.Select(cond, b.Or(flags, ci(mask)), flags);
  };

  struct SlotInfo {
    bool needs_cnt{false};
    bool needs_seen{false};
    size_t cnt_ord{0};
    size_t s0{0};
    std::vector<size_t> extra_s0{};
  };
  std::vector<SlotInfo> sinfo(na);
  size_t num_cnts = 0;
  for (size_t a = 0; a < na; ++a) {
    const auto& ab = reduce_aggs[a];
    const auto& f = reduce_layout.fields[a];
    const bool may_null =
        ab.expr_index != StageAggBinding::kDirectInput || ab.spec.nullable;
    const bool is_minmax =
        ab.spec.kind == kMinInt64 || ab.spec.kind == kMaxInt64 ||
        ab.spec.kind == kMinDouble || ab.spec.kind == kMaxDouble;
    auto& si = sinfo[a];
    si.needs_cnt = f.has_count && ab.spec.kind != kCountStar && may_null;
    if (si.needs_cnt) si.cnt_ord = num_cnts++;
    si.needs_seen =
        !f.has_count && (f.needs_non_empty_bit || is_minmax) && may_null;
  }
  static_assert(ExactF64Sum::kWindowMaxRows <= 0xFFFFU);

  std::vector<SsaValueId> zero{ci(0)};
  const size_t matched_slot = zero.size();
  if (filter) zero.push_back(z64);
  const size_t cnt_base = zero.size();
  zero.insert(zero.end(), (num_cnts + 3U) / 4U, z64);
  for (size_t a = 0; a < na; ++a) {
    const auto kind = reduce_aggs[a].spec.kind;
    sinfo[a].s0 = zero.size();
    if (kind == kSumInt64 || kind == kSumDouble) {
      const size_t limbs =
          kind == kSumDouble && !cfg.two_limb ? size_t{3} : size_t{2};
      zero.insert(zero.end(), limbs, ci(0));
    } else if (kind == kMinInt64 || kind == kMaxInt64) {
      zero.push_back(ci(U64(kind == kMinInt64 ? kI64Max : kI64Min)));
    } else if (kind == kMinDouble || kind == kMaxDouble) {
      const double inf = std::numeric_limits<double>::infinity();
      zero.push_back(b.ConstF64(kind == kMinDouble ? inf : -inf, W));
    }
  }
  auto cnt_shift = [](size_t ord) {
    return static_cast<int64_t>((ord & 3U) * 16U);
  };
  const size_t first_acc = cnt_base + (num_cnts + 3U) / 4U;
  const size_t base_slots = zero.size();

  const std::vector<std::vector<size_t>> reduce_chunks = [&] {
    if (filter != nullptr || is_sel_simd || !vec || !any_sum_double ||
        na < 5U) {
      return std::vector<std::vector<size_t>>{};
    }
    auto agg_ptr_cost = [&](size_t a) -> size_t {
      const auto& ab = reduce_aggs[a];
      if (ab.expr_index != StageAggBinding::kDirectInput) {
        const auto& ep = *programs[ab.expr_index];
        return std::max<size_t>(size_t{1},
                                ep.num_inputs * size_t{assume_nn ? 1U : 2U});
      }
      return size_t{ab.spec.nullable && !assume_nn &&
                    ab.spec.kind != kCountStar} +
             size_t{ab.spec.kind != kCountStar && ab.spec.kind != kCountExpr};
    };
    return PlanAggPointerChunks(na, 4U, agg_ptr_cost, [&](size_t a) {
      return reduce_aggs[a].spec.kind == kSumDouble &&
             reduce_aggs[a].expr_index != StageAggBinding::kDirectInput;
    });
  }();
  const bool split_reduce = reduce_chunks.size() > 1U;
  size_t na_f64 = 0;
  size_t f64_limbs = 0;
  for (size_t a = 0; a < na; ++a) {
    if (reduce_aggs[a].spec.kind == kSumDouble) {
      ++na_f64;
      f64_limbs += cfg.two_limb ? size_t{2} : size_t{3};
    }
  }
  const size_t ilp_chains = [&]() -> size_t {
    if (filter != nullptr || is_sel_simd || !vec || split_reduce ||
        na_f64 == 0U || na > 3U) {
      return 1U;
    }
    if (na_f64 == 1U) {
      return (cfg.two_limb && na <= 2U) ? 4U : 2U;
    }
    if (na_f64 == 2U && f64_limbs <= 6U) {
      return 2U;
    }
    return 1U;
  }();
  if (ilp_chains > 1U) {
    const size_t limbs = cfg.two_limb ? size_t{2} : size_t{3};
    for (size_t a = 0; a < na; ++a) {
      if (reduce_aggs[a].spec.kind != kSumDouble) continue;
      sinfo[a].extra_s0.reserve(ilp_chains - 1U);
      for (size_t c = 1; c < ilp_chains; ++c) {
        sinfo[a].extra_s0.push_back(zero.size());
        zero.insert(zero.end(), limbs, ci(0));
      }
    }
  }
  SsaValueId saved_miss_cnt = kInvalidSsaValue;
  if (split_reduce) {
    const SsaValueId mb0 =
        load_rdesc(offsetof(ReduceDesc, miss_buf), SsaType::Ptr(state_a));
    saved_miss_cnt = EmitIfElse1(
        b, b.IsNotNullPtr(mb0), "r.mb0", SsaType::U32(),
        [&] {
          return b.Load(r_byte(mb0, offsetof(ExactF64MissBuf, count)),
                        SsaType::U32());
        },
        [&] { return b.ConstI(SsaType::U32(), 0); });
  }
  auto emit_reduce_bail = [&](SsaValueId bad) {
    if (!split_reduce) {
      EmitBailIf(b, bad, ovf_ret);
      return;
    }
    const SsaValueId sc =
        b.Program().insts[bad].type.IsVector() ? b.ReduceOr(bad) : bad;
    EmitIfThen(
        b, sc, "r.err",
        [&] {
          const SsaValueId mbe =
              load_rdesc(offsetof(ReduceDesc, miss_buf), SsaType::Ptr(state_a));
          EmitIfThen(b, b.IsNotNullPtr(mbe), "r.mbr", [&] {
            b.Store(r_byte(mbe, offsetof(ExactF64MissBuf, count)),
                    saved_miss_cnt);
          });
          b.Return(ovf_ret);
        },
        SsaBranchHint::kUnlikely);
  };

  // Hoist invariant direct-input pointers and K5b w0 shifts in SIMD mode when
  // they fit in GPRs.
  std::vector<SsaValueId> hoisted_dvals(na, kInvalidSsaValue);
  std::vector<SsaValueId> hoisted_dnulls(na, kInvalidSsaValue);
  std::vector<SsaValueId> hoisted_w0(na, kInvalidSsaValue);
  for (size_t a = 0; a < na; ++a) {
    const auto& ab = reduce_aggs[a];
    if (hoist_ptrs && ab.expr_index == StageAggBinding::kDirectInput) {
      if (ab.spec.nullable && !assume_nn) hoisted_dnulls[a] = load_dnulls(a);
      if (ab.spec.kind != kCountStar && ab.spec.kind != kCountExpr) {
        hoisted_dvals[a] = load_dvals(a);
      }
    }
    if (hoist_w0 && ab.spec.kind == kSumDouble) {
      hoisted_w0[a] = load_window(a);
    }
  }

  auto get_window = [&](size_t a) {
    return hoisted_w0[a] != kInvalidSsaValue ? hoisted_w0[a] : load_window(a);
  };

  auto append_oow = [&](size_t a, SsaValueId bits, SsaValueId oow) {
    const SsaValueId mask = lane_bits(oow);
    EmitIfThen(
        b, b.ICmp(SsaCmpPred::kNe, mask, z64), "k5b.oow",
        [&] {
          const SsaValueId added = vec ? b.Popcnt(mask) : one64;
          const SsaValueId mb =
              load_rdesc(offsetof(ReduceDesc, miss_buf), SsaType::Ptr(state_a));
          emit_reduce_bail(b.IsNullPtr(mb));
          const SsaValueId cnt =
              b.ZExt(b.Load(r_byte(mb, offsetof(ExactF64MissBuf, count)),
                            SsaType::U32()),
                     SsaType::I64());
          const SsaValueId cap =
              b.ZExt(b.Load(r_byte(mb, offsetof(ExactF64MissBuf, capacity)),
                            SsaType::U32()),
                     SsaType::I64());
          const SsaValueId need = b.Add(cnt, added, SsaCheckMode::kNuw);
          emit_reduce_bail(b.ICmp(SsaCmpPred::kULt, cap, need));
          const SsaValueId bp =
              b.Load(r_byte(mb, offsetof(ExactF64MissBuf, bits)),
                     SsaType::Ptr(state_a));
          const SsaValueId ap =
              b.Load(r_byte(mb, offsetof(ExactF64MissBuf, agg_idx)),
                     SsaType::Ptr(state_a));
          if (vec) {
            (void)b.CompressStore(bp, cnt, bits, oow, /*exact_bounds=*/true);
            (void)b.CompressStore(
                ap, cnt, b.ConstI(SsaType::U16(W), static_cast<int64_t>(a)),
                oow, /*exact_bounds=*/true);
          } else {
            b.StoreAt(bp, cnt, bits);
            b.StoreAt(ap, cnt,
                      b.ConstI(SsaType::U16(), static_cast<int64_t>(a)));
          }
          const SsaValueId mb2 =
              load_rdesc(offsetof(ReduceDesc, miss_buf), SsaType::Ptr(state_a));
          b.Store(r_byte(mb2, offsetof(ExactF64MissBuf, count)),
                  b.Trunc(need, SsaType::U32()));
        },
        SsaBranchHint::kUnlikely);
  };

  const SsaBmWords no_bm_words;
  struct ReduceGroup {
    SsaValueId idx{kInvalidSsaValue};
    SsaValueId rows{kInvalidSsaValue};
    SsaValueId live{kInvalidSsaValue};
  };

  auto open_group = [&](SsaValueId idx) -> ReduceGroup {
    if (vec) {
      if (!is_sel_simd) return {.idx = idx};
      auto [rows, live, _cnt] =
          venv.LoadSelectedRows(selection_arg, idx, count_arg, "rsel");
      return {.idx = idx, .rows = rows, .live = live};
    }
    const SsaValueId row = EmitIfElse1(
        b, b.IsNotNullPtr(selection_arg), "rs.l", SsaType::I64(),
        [&] {
          return b.ZExt(b.LoadAt(selection_arg, idx, SsaType::U32()),
                        SsaType::I64());
        },
        [&] { return idx; });
    return {.idx = idx, .rows = row};
  };

  auto eval_vec_frame = [&](const LambScalar& prog,
                            span<const SsaInputBinding> cols,
                            SsaValueId literals, const SsaDerivedMap& derived,
                            const StageOptResult& facts,
                            const SsaSimdSliceFrame& slices,
                            const ReduceGroup& g, SsaValueId* err) {
    SsaValueId e = no_lane;
    SsaValueId r = no_lane;
    auto vals = venv.EvaluateVec({
        .program = prog,
        .cols = cols,
        .literals = literals,
        .derived = derived,
        .bm_words = no_bm_words,
        .lane_base = g.idx,
        .bit_off = b.And(g.idx, b.ConstI64(63)),
        .all_nn = assume_nn,
        .err_out = &e,
        .replay_out = &r,
        .opt = use_opt_facts ? &facts : nullptr,
        .slice_frame = slices.has_slice ? &slices : nullptr,
        .vec_align = alignof(int64_t),
        .gather_rows = g.rows,
        .gather_mask = g.rows != kInvalidSsaValue ? g.live : kInvalidSsaValue,
    });
    *err = senv.Bor(e, r);
    return vals;
  };

  auto fold_agg = [&](size_t a, const ReduceGroup& g,
                      const std::vector<std::vector<SsaVecChecked>>& v_evals,
                      const std::vector<std::vector<SsaExprVal>>& s_evals,
                      std::vector<SsaValueId>& cur, size_t chain_idx = 0U) {
    const auto& ab = reduce_aggs[a];
    const auto& si = sinfo[a];
    const auto kind = ab.spec.kind;
    if (kind == kCountStar) return;
    SsaValueId x_bits = ci(0);
    SsaValueId x_null = no_lane;
    if (ab.expr_index == StageAggBinding::kDirectInput) {
      const bool want_bits = kind != kCountExpr;
      if (vec) {
        const SsaValueId live = g.live != kInvalidSsaValue ? g.live : all_lane;
        if (ab.spec.nullable && !assume_nn) {
          const SsaValueId bm = hoisted_dnulls[a] != kInvalidSsaValue
                                    ? hoisted_dnulls[a]
                                    : load_dnulls(a);
          x_null = g.rows != kInvalidSsaValue
                       ? venv.GatherBmAt(bm, g.rows, live)
                       : venv.LoadBmSliceAt(bm, g.idx);
        }
        if (want_bits) {
          const SsaValueId dv = hoisted_dvals[a] != kInvalidSsaValue
                                    ? hoisted_dvals[a]
                                    : load_dvals(a);
          x_bits = g.rows != kInvalidSsaValue
                       ? venv.GatherVecLane(false, dv, g.rows, live)
                       : venv.LoadVecLane(false, dv, g.idx);
        }
      } else {
        if (ab.spec.nullable) {
          const SsaValueId bm = load_dnulls(a);
          x_null = b.LoadBit(bm, g.rows, 1, /*maybe_absent=*/true,
                             /*rotate=*/false);
        }
        if (want_bits) {
          x_bits = b.LoadAt(load_dvals(a), g.rows, SsaType::I64());
        }
      }
    } else {
      const auto& prog = *programs[ab.expr_index];
      const uint32_t root_id =
          prog.outputs.empty() ? static_cast<uint32_t>(prog.code.size() - 1U)
                               : prog.outputs[ab.root_index];
      if (vec) {
        const auto& v = v_evals[ab.expr_index][root_id].value;
        x_bits = venv.AsI64(v);
        x_null = v.is_null;
      } else {
        const auto& v = s_evals[ab.expr_index][root_id].value;
        x_bits = v.bits;
        x_null = v.is_null;
      }
    }
    SsaValueId act = senv.Bnot(x_null);
    if (g.live != kInvalidSsaValue) act = b.LAnd(g.live, act);
    const size_t s0 = std::min(si.s0, cur.size() - 1U);
    switch (kind) {
      case kCountStar:
      case kCountExpr:
        break;
      case kSumInt64: {
        const SsaValueId lo = b.Select(act, x_bits, ci(0));
        const SsaValueId sum = b.Add(cur[s0], lo);
        const SsaValueId carry =
            b.ZExt(b.ICmp(SsaCmpPred::kULt, sum, cur[s0]), SsaType::I64(W));
        cur[s0 + 1] = b.Add(b.Add(cur[s0 + 1], b.AShr(lo, ci(63))), carry);
        cur[s0] = sum;
        break;
      }
      case kMinInt64:
      case kMaxInt64: {
        const SsaValueId better =
            b.ICmp(kind == kMinInt64 ? SsaCmpPred::kSLt : SsaCmpPred::kSGt,
                   x_bits, cur[s0]);
        cur[s0] = b.Select(b.LAnd(act, better), x_bits, cur[s0]);
        break;
      }
      case kMinDouble:
      case kMaxDouble: {
        const SsaValueId f = b.BitCast(x_bits, SsaType::F64(W));
        cur[0] = set_flag(cur[0], b.LAnd(act, b.IsNaN(f)), kErrBit);
        const SsaValueId better =
            b.FCmp(kind == kMinDouble ? SsaCmpPred::kOLt : SsaCmpPred::kOGt, f,
                   cur[s0]);
        cur[s0] = b.Select(b.LAnd(act, better), f, cur[s0]);
        break;
      }
      case kSumDouble: {
        const size_t cs0 = (chain_idx == 0U || chain_idx > si.extra_s0.size())
                               ? s0
                               : si.extra_s0[chain_idx - 1U];
        const std::array<SsaValueId, 6> st_in{
            cur[cs0], cur[cs0 + 1], cfg.two_limb ? ci(0) : cur[cs0 + 2],
            no_lane,  no_lane,      no_lane};
        const auto step = b.ExactF64WinStep(x_bits, act, get_window(a), st_in,
                                            cfg.two_limb, /*split_oow=*/true);
        cur[cs0] = step[0];
        cur[cs0 + 1] = step[1];
        if (!cfg.two_limb) cur[cs0 + 2] = step[2];
        cur[0] = set_flag(cur[0], step[3], flag_bit(a, kWinSeen));
        cur[0] = set_flag(cur[0], step[4], flag_bit(a, kWinNnz));
        append_oow(a, x_bits, step[5]);
        break;
      }
    }
    if (si.needs_cnt) {
      SsaValueId& word = cur[cnt_base + (si.cnt_ord >> 2U)];
      word =
          b.Add(word, b.Shl(lane_count(act), b.ConstI64(cnt_shift(si.cnt_ord))),
                SsaCheckMode::kNuw);
    }
    if (si.needs_seen) cur[0] = set_flag(cur[0], act, flag_bit(a, kSeen));
  };

  const size_t filter_off = filter ? 1U : 0U;
  const std::string tag =
      vec ? (filter && !is_sel_simd ? "rflt" : "r.vec") : "rs.row";
  std::vector<SsaValueId> res;

  if (split_reduce) {
    res = zero;
    for (size_t ci_idx = 0; ci_idx < reduce_chunks.size(); ++ci_idx) {
      const auto& chunk = reduce_chunks[ci_idx];
      if (std::ranges::all_of(chunk, [&](size_t a) {
            return reduce_aggs[a].spec.kind == kCountStar;
          })) {
        continue;
      }
      std::vector<uint8_t> in_chunk(na, 0U);
      std::vector<uint8_t> need_expr(programs.size(), 0U);
      std::vector<uint8_t> slot_used(zero.size(), 0U);
      slot_used[0] = 1U;
      for (const size_t a : chunk) {
        in_chunk[a] = 1U;
        if (reduce_aggs[a].expr_index != StageAggBinding::kDirectInput) {
          need_expr[reduce_aggs[a].expr_index] = 1U;
        }
        if (sinfo[a].needs_cnt) {
          slot_used[cnt_base + (sinfo[a].cnt_ord >> 2U)] = 1U;
        }
        const size_t end_s = (a + 1U < na) ? sinfo[a + 1U].s0 : zero.size();
        for (size_t s = sinfo[a].s0; s < end_s; ++s) slot_used[s] = 1U;
      }
      std::vector<size_t> active_slots;
      std::vector<SsaValueId> c_init;
      for (size_t s = 0; s < zero.size(); ++s) {
        if (slot_used[s] != 0U) {
          active_slots.push_back(s);
          c_init.push_back(zero[s]);
        }
      }
      std::vector<StageProgram::Op> c_ops;
      for (const auto& op : stage_ir.ops) {
        if (op.kind == StageProgram::OpKind::kProject &&
            op.scalar_id < need_expr.size() && need_expr[op.scalar_id] != 0U) {
          c_ops.push_back(op);
        } else if (op.kind == StageProgram::OpKind::kAggUpdate &&
                   op.scalar_id < in_chunk.size() &&
                   in_chunk[op.scalar_id] != 0U) {
          c_ops.push_back(op);
        }
      }
      if (c_ops.empty()) continue;
      auto lp = b.BeginLoop(SsaRegionKind::kLoopVec,
                            tag + ".c" + std::to_string(ci_idx), start_arg,
                            count_arg, c_init, W);
      std::vector<SsaValueId> cur = zero;
      for (size_t k = 0; k < active_slots.size(); ++k) {
        cur[active_slots[k]] = lp.carried[k];
      }
      const ReduceGroup g = open_group(lp.iv);
      std::vector<std::vector<SsaVecChecked>> v_evals(programs.size());
      std::vector<std::vector<SsaExprVal>> s_evals(programs.size());
      for (const auto& op : c_ops) {
        if (op.kind == StageProgram::OpKind::kProject) {
          const size_t e = op.scalar_id;
          SsaValueId err = no_lane;
          v_evals[e] = eval_vec_frame(
              *programs[e], frames[e].cols, frames[e].literals,
              frames[e].derived, proj_opts[e], frames[e].slice_frame, g, &err);
          cur[0] = set_flag(cur[0], err, kErrBit);
        } else if (op.kind == StageProgram::OpKind::kAggUpdate) {
          fold_agg(op.scalar_id, g, v_evals, s_evals, cur);
        }
      }
      std::vector<SsaValueId> out(active_slots.size());
      for (size_t k = 0; k < active_slots.size(); ++k) {
        out[k] = cur[active_slots[k]];
      }
      const auto c_res = b.EndLoop(lp, out);
      for (size_t k = 0; k < active_slots.size(); ++k) {
        const size_t s = active_slots[k];
        if (s == 0U) {
          res[0] = b.Or(res[0], c_res[k]);
        } else if (s >= cnt_base && s < first_acc) {
          res[s] = b.Add(res[s], c_res[k]);
        } else {
          res[s] = c_res[k];
        }
      }
      const SsaValueId c_flags = b.ReduceOr(c_res[0]);
      emit_reduce_bail(
          b.ICmp(SsaCmpPred::kNe, b.And(c_flags, b.ConstI64(kErrBit)), z64));
    }
  } else if (ilp_chains > 1U) {
    const uint64_t step_rows = static_cast<uint64_t>(W) * ilp_chains;
    const SsaValueId len =
        b.Select(b.ICmp(SsaCmpPred::kULt, start_arg, count_arg),
                 b.Sub(count_arg, start_arg), z64);
    const SsaValueId main_end = b.Add(
        start_arg, b.And(len, b.ConstI64(-static_cast<int64_t>(step_rows))));
    auto run_step = [&](const ReduceGroup& g_c, std::vector<SsaValueId>& cur,
                        size_t chain_idx) {
      std::vector<std::vector<SsaVecChecked>> v_evals(programs.size());
      std::vector<std::vector<SsaExprVal>> s_evals(programs.size());
      for (const auto& op : stage_ir.ops) {
        if (op.kind == StageProgram::OpKind::kProject) {
          const size_t e = op.scalar_id;
          SsaValueId err = no_lane;
          v_evals[e] =
              eval_vec_frame(*programs[e], frames[e].cols, frames[e].literals,
                             frames[e].derived, proj_opts[e],
                             frames[e].slice_frame, g_c, &err);
          if (!IsConstFalse(b.Program(), err)) {
            cur[0] = set_flag(cur[0], err, kErrBit);
          }
        } else if (op.kind == StageProgram::OpKind::kAggUpdate) {
          fold_agg(op.scalar_id, g_c, v_evals, s_evals, cur, chain_idx);
        }
      }
    };
    auto lp_main = b.BeginLoop(SsaRegionKind::kLoopVec, tag, start_arg,
                               main_end, zero, static_cast<uint8_t>(step_rows));
    std::vector<SsaValueId> cur_main = lp_main.carried;
    for (size_t c = 0; c < ilp_chains; ++c) {
      const SsaValueId iv_c =
          c == 0U ? lp_main.iv
                  : b.Add(lp_main.iv, b.ConstI64(static_cast<int64_t>(c * W)),
                          SsaCheckMode::kNuw);
      run_step(open_group(iv_c), cur_main, c);
    }
    std::vector<SsaValueId> merged = b.EndLoop(lp_main, cur_main);
    // Exact integer pairwise limb merge into chain 0 (zero float
    // reassociation).
    const size_t limbs = cfg.two_limb ? size_t{2} : size_t{3};
    for (size_t a = 0; a < na; ++a) {
      if (reduce_aggs[a].spec.kind != kSumDouble) continue;
      std::vector<size_t> chains;
      chains.reserve(ilp_chains);
      chains.push_back(sinfo[a].s0);
      for (const size_t es : sinfo[a].extra_s0) chains.push_back(es);
      for (size_t stride = 1; stride < chains.size(); stride *= 2U) {
        for (size_t i = 0; i + stride < chains.size(); i += 2U * stride) {
          for (size_t l = 0; l < limbs; ++l) {
            merged[chains[i] + l] =
                b.Add(merged[chains[i] + l], merged[chains[i + stride] + l]);
          }
        }
      }
    }
    merged.resize(base_slots);
    auto lp_tail = b.BeginLoop(SsaRegionKind::kLoopVec, tag + ".t", main_end,
                               count_arg, merged, W);
    std::vector<SsaValueId> cur_tail = lp_tail.carried;
    run_step(open_group(lp_tail.iv), cur_tail, 0U);
    res = b.EndLoop(lp_tail, cur_tail);
  } else {
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, tag, start_arg, count_arg,
                          zero, W);
    std::vector<SsaValueId> cur = lp.carried;
    ReduceGroup g = open_group(lp.iv);
    std::vector<std::vector<SsaVecChecked>> v_evals(programs.size());
    std::vector<std::vector<SsaExprVal>> s_evals(programs.size());

    auto run_post_filter_ops = [&](size_t start_op_idx) {
      for (size_t oi = start_op_idx; oi < stage_ir.ops.size(); ++oi) {
        const auto& op = stage_ir.ops[oi];
        if (op.kind == StageProgram::OpKind::kProject) {
          const size_t e = op.scalar_id - filter_off;
          SsaValueId err = no_lane;
          if (vec) {
            v_evals[e] =
                eval_vec_frame(*programs[e], frames[e].cols, frames[e].literals,
                               frames[e].derived, proj_opts[e],
                               frames[e].slice_frame, g, &err);
          } else {
            s_evals[e] = senv.EvaluateScalar({
                .program = *programs[e],
                .cols = frames[e].cols,
                .literals = frames[e].literals,
                .derived = frames[e].derived,
                .imm_str_globals = frames[e].imm_str_globals,
                .hoisted_num_lits = frames[e].hoisted_num_lits,
                .physical = g.rows,
                .cached = frames[e].precomputed,
                .err_io = &err,
                .assume_nonnull = false,
                .opt = use_opt_facts ? &proj_opts[e] : nullptr,
            });
          }
          if (!IsConstFalse(b.Program(), err)) {
            if (g.live != kInvalidSsaValue) err = b.LAnd(g.live, err);
            cur[0] = set_flag(cur[0], err, kErrBit);
          }
        } else if (op.kind == StageProgram::OpKind::kAggUpdate) {
          fold_agg(op.scalar_id, g, v_evals, s_evals, cur);
        }
      }
    };

    size_t flt_pos = stage_ir.ops.size();
    for (size_t oi = 0; oi < stage_ir.ops.size(); ++oi) {
      if (stage_ir.ops[oi].kind == StageProgram::OpKind::kFilter) {
        flt_pos = oi;
        break;
      }
    }
    if (flt_pos < stage_ir.ops.size()) {
      SsaValueId pass = no_lane;
      SsaValueId err = no_lane;
      if (vec) {
        const auto vals = eval_vec_frame(*filter, filter_cols, filter_literals,
                                         filter_derived, filter_opt,
                                         filter_slice_frame, g, &err);
        const auto& t = vals.back().value;
        pass = b.LAnd(senv.Bnot(t.is_null),
                      b.ICmp(SsaCmpPred::kNe, venv.AsI64(t), ci(0)));
      } else {
        const auto vals = senv.EvaluateScalar({
            .program = *filter,
            .cols = filter_cols,
            .literals = filter_literals,
            .derived = filter_derived,
            .imm_str_globals = filter_imm_str_globals,
            .hoisted_num_lits = filter_hoisted_num_lits,
            .physical = g.rows,
            .cached = filter_cache,
            .err_io = &err,
            .assume_nonnull = false,
            .opt = use_opt_facts ? &filter_opt : nullptr,
        });
        const auto& t = vals.back().value;
        pass =
            b.LAnd(senv.Bnot(t.is_null), b.ICmp(SsaCmpPred::kNe, t.bits, z64));
      }
      if (g.live != kInvalidSsaValue) {
        pass = b.Select(g.live, pass, no_lane);
        err = b.Select(g.live, err, no_lane);
      }
      if (!IsConstFalse(b.Program(), err)) {
        cur[0] = set_flag(cur[0], err, kErrBit);
        pass = b.Select(err, no_lane, pass);
      }
      cur[matched_slot] =
          b.Add(cur[matched_slot], lane_count(pass), SsaCheckMode::kNuw);
      g.live = pass;
      std::vector<SsaType> state_tys;
      state_tys.reserve(cur.size());
      for (const SsaValueId sv : cur) {
        state_tys.push_back(b.Program().insts[sv].type);
      }
      const std::vector<SsaValueId> at_filter = cur;
      auto ih =
          b.BeginIf(tag + ".agg", b.ICmp(SsaCmpPred::kNe, lane_bits(pass), z64),
                    state_tys);
      run_post_filter_ops(flt_pos + 1U);
      b.BeginElse(ih, cur);
      cur = b.EndIf(ih, at_filter);
    } else {
      run_post_filter_ops(0U);
    }
    res = b.EndLoop(lp, cur);
  }

  // Error barrier, then publication.
  const SsaValueId flags = vec ? b.ReduceOr(res[0]) : res[0];
  auto flag_set = [&](uint64_t mask) {
    return b.ICmp(SsaCmpPred::kNe,
                  b.And(flags, b.ConstI64(std::bit_cast<int64_t>(mask))), z64);
  };
  emit_reduce_bail(flag_set(kErrBit));

  const SsaValueId matched =
      filter ? res[matched_slot] : b.Sub(count_arg, start_arg);
  std::vector<SsaValueId> add_cnt(na, matched);
  std::vector<SsaValueId> new_cnt(na, kInvalidSsaValue);
  bool any_has_count = false;
  bool any_state_touch = !all_sum_double;
  for (size_t a = 0; a < na; ++a) {
    const auto& f = reduce_layout.fields[a];
    any_has_count |= f.has_count;
    any_state_touch |= f.has_count || f.needs_non_empty_bit;
    if (sinfo[a].needs_cnt) {
      const size_t ord = sinfo[a].cnt_ord;
      add_cnt[a] =
          b.And(b.LShr(res[cnt_base + (ord >> 2U)], b.ConstI64(cnt_shift(ord))),
                b.ConstI64(0xFFFF));
    }
  }
  const SsaValueId st_ptr =
      any_state_touch
          ? load_rdesc(offsetof(ReduceDesc, state_buf), SsaType::Ptr(state_a))
          : kInvalidSsaValue;
  if (any_has_count && !all_sum_double) {
    new_cnt = checked_counts(st_ptr, add_cnt, emit_reduce_bail);
  } else if (any_has_count) {
    std::vector<size_t> cnt_aggs;
    std::vector<SsaType> rts;
    for (size_t a = 0; a < na; ++a) {
      if (reduce_layout.fields[a].has_count) {
        cnt_aggs.push_back(a);
        rts.push_back(SsaType::I64());
      }
    }
    auto ih = b.BeginIf("r.cst", b.IsNotNullPtr(st_ptr), rts);
    const auto chk = checked_counts(st_ptr, add_cnt, emit_reduce_bail);
    std::vector<SsaValueId> ty;
    ty.reserve(cnt_aggs.size());
    for (const size_t a : cnt_aggs) ty.push_back(chk[a]);
    b.BeginElse(ih, ty);
    const std::vector<SsaValueId> fy(cnt_aggs.size(), z64);
    const auto out = b.EndIf(ih, fy);
    for (size_t k = 0; k < cnt_aggs.size(); ++k) new_cnt[cnt_aggs[k]] = out[k];
  }

  const SsaValueId ko_base =
      any_sum_double
          ? load_rdesc(offsetof(ReduceDesc, k5b_out), SsaType::Ptr(state_a))
          : kInvalidSsaValue;
  for (size_t a = 0; a < na; ++a) {
    const auto kind = reduce_aggs[a].spec.kind;
    const auto& f = reduce_layout.fields[a];
    const size_t s0 = sinfo[a].s0;
    auto any_valid = [&]() -> SsaValueId {
      if (f.has_count) return b.ICmp(SsaCmpPred::kNe, add_cnt[a], z64);
      if (sinfo[a].needs_seen) return flag_set(flag_bit(a, kSeen));
      return b.ICmp(SsaCmpPred::kNe, matched, z64);
    };
    auto prior_valid = [&]() -> SsaValueId {
      if (f.has_count) {
        return b.ICmp(SsaCmpPred::kNe,
                      b.Load(r_byte(st_ptr, f.count_offset), SsaType::I64()),
                      z64);
      }
      return b.ICmp(
          SsaCmpPred::kNe,
          b.And(b.Load(r_bit_ptr(st_ptr, f.non_empty_bit), SsaType::I64()),
                b.ConstI64(int64_t{1} << (f.non_empty_bit & 63U))),
          z64);
    };
    switch (kind) {
      case kCountStar:
      case kCountExpr:
        commit_count(a, st_ptr, new_cnt[a], btrue);
        break;
      case kSumInt64: {
        const SsaValueId sum =
            EmitHorizontalSum128Ssa(b, res[s0], res[s0 + 1], W);
        const SsaValueId lo_p = r_byte(st_ptr, f.value_offset);
        const SsaValueId hi_p = r_byte(st_ptr, f.high_offset);
        const SsaValueId prior =
            EmitPackI128(b, b.Load(lo_p, SsaType::I64()),
                         b.Load(hi_p, SsaType::I64()), /*sext_hi=*/true);
        const SsaValueId tot = b.Add(
            b.Select(prior_valid(), prior, b.ConstI(SsaType::I128(), 0)), sum);
        const auto [tlo, thi] = EmitUnpackI128(b, tot);
        b.Store(lo_p, tlo);
        b.Store(hi_p, thi);
        commit_count(a, st_ptr, new_cnt[a], any_valid());
        break;
      }
      case kMinInt64:
      case kMaxInt64:
      case kMinDouble:
      case kMaxDouble: {
        const bool is_min = kind == kMinInt64 || kind == kMinDouble;
        const bool is_fp = kind == kMinDouble || kind == kMaxDouble;
        const SsaValueId best = EmitHorizontalExtremeSsa(b, kind, res[s0], W);
        const SsaValueId any = any_valid();
        const SsaValueId p = r_byte(st_ptr, f.value_offset);
        const SsaValueId prior = b.Load(p, SsaType::I64());
        const SsaValueId prior_v =
            is_fp ? b.BitCast(prior, SsaType::F64()) : prior;
        const SsaValueId better =
            is_fp ? b.FCmp(is_min ? SsaCmpPred::kOLt : SsaCmpPred::kOGt, best,
                           prior_v)
                  : b.ICmp(is_min ? SsaCmpPred::kSLt : SsaCmpPred::kSGt, best,
                           prior_v);
        const SsaValueId take =
            b.LAnd(any, b.LOr(b.Not(prior_valid()), better));
        b.Store(p,
                b.Select(take, is_fp ? b.BitCast(best, SsaType::I64()) : best,
                         prior));
        commit_count(a, st_ptr, new_cnt[a], any);
        break;
      }
      case kSumDouble: {
        if (f.has_count || f.needs_non_empty_bit) {
          const SsaValueId any = any_valid();
          if (all_sum_double) {
            EmitIfThen(b, b.IsNotNullPtr(st_ptr), "r.ms",
                       [&] { commit_count(a, st_ptr, new_cnt[a], any); });
          } else {
            commit_count(a, st_ptr, new_cnt[a], any);
          }
        }
        const SsaValueId ko =
            r_byte(ko_base, static_cast<uint32_t>(a * sizeof(ReduceK5bOut)));
        const SsaValueId kflg =
            b.Select(flag_set(flag_bit(a, kWinSeen)),
                     b.Select(flag_set(flag_bit(a, kWinNnz)),
                              b.ConstI64(ExactF64Sum::kFlagSeen |
                                         ExactF64Sum::kFlagNonNegativeZero),
                              b.ConstI64(ExactF64Sum::kFlagSeen)),
                     z64);
        b.Store(r_byte(ko, offsetof(ReduceK5bOut, l0)), sum_lanes(res[s0]));
        b.Store(r_byte(ko, offsetof(ReduceK5bOut, l1)), sum_lanes(res[s0 + 1]));
        b.Store(r_byte(ko, offsetof(ReduceK5bOut, l2)),
                cfg.two_limb ? z64 : sum_lanes(res[s0 + 2]));
        b.Store(r_byte(ko, offsetof(ReduceK5bOut, flags)), kflg);
        break;
      }
    }
  }
  b.Return(matched);
  return std::move(b).Finish();
}

// ---------------------------------------------------------------------------
// Step 5B Slice 3: Packed Selection Stage Lowering via LambSSA
// ---------------------------------------------------------------------------

namespace {

LambSsaProgram BuildPackedSelectionSsaImpl(
    const LambScalar& filter, span<const JitPackedLayout> layouts,
    span<const uint8_t> input_columns, const StageProgram& stage_ir,
    unsigned simd_width, bool use_opt_facts, const StageInputGuards* guards,
    LambScalar::Columns frame_columns, bool wp_all_unchecked,
    bool is_packed_edge) {
  using Column = JitInt64Kernels::Impl::PackedColumn;
  using DK = LambScalar::DerivedKind;
  static_assert(sizeof(Column) == 48 && offsetof(Column, nulls) == 8 &&
                offsetof(Column, entries) == 16 &&
                offsetof(Column, base) == 24 && offsetof(Column, first) == 32 &&
                offsetof(Column, null_offset) == 36 &&
                offsetof(Column, bytes) == 40);

  const unsigned eff_simd_w = is_packed_edge ? 0U : simd_width;
  const bool has_slice_lit =
      std::any_of(filter.code.begin(), filter.code.end(), [](const auto& inst) {
        return inst.kind == LK::kFrameSlot && LambScalar::SliceInput(inst.type);
      });
  bool any_call = false;
  size_t total_in_sets = 0;
  size_t total_likes = 0;
  StrCmpCounts str_cmps;
  for (size_t i = 0; i < filter.code.size(); ++i) {
    const auto& inst = filter.code[i];
    if ((inst.kind == LK::kCallBuiltin &&
         !filter.IsInlineBuiltin(static_cast<uint32_t>(i))) ||
        inst.kind == LK::kInSet || inst.type == VT::kNumeric ||
        LambScalar::SliceInput(inst.type)) {
      any_call = true;
    }
    if (inst.kind == LK::kDerivedFrame) {
      if (inst.GetDerivedKind() == DK::kInSetDesc) ++total_in_sets;
      if (inst.GetDerivedKind() == DK::kLikeDesc) ++total_likes;
    } else {
      CountVarCharCmp(filter, inst, use_opt_facts, str_cmps);
    }
  }
  const bool any_fastlanes_packed =
      std::any_of(layouts.begin(), layouts.end(), [](const JitPackedLayout& l) {
        return l.fastlanes && l.bits != 32 && l.bits != 64;
      });
  const bool lazy_packed_cols =
      layouts.size() > 4U ||
      (eff_simd_w >= 2U && (layouts.size() > 1U || any_fastlanes_packed));
  const auto filter_req = filter.RequiredBindings();

  LambSsaBuilder b(is_packed_edge ? "tinylamb_scalar_stage_edge_cold"
                                  : "tinylamb_scalar_stage",
                   SsaType::I64(), "tinylamb.stage");
  const uint8_t in_a = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t rows_a = b.AddAliasDomain("out.rows", /*readonly=*/false);
  b.Program().out_alias_ids = {rows_a};
  if (is_packed_edge) {
    b.Program().is_internal = true;
    b.Program().no_inline = true;
    b.Program().cold = true;
  }
  if (!any_call) {
    b.Program().fn_mem_mode = 7U;
    b.Program().no_sync_no_free = true;
  }
  if (eff_simd_w >= 2U) {
    b.Program().disable_loop_vec = true;
    b.Program().is_explicit_simd = true;
  }

  SsaValueId cols_arg = kInvalidSsaValue;
  SsaValueId lits_arg = kInvalidSsaValue;
  SsaValueId start_arg = kInvalidSsaValue;
  SsaValueId count_arg = kInvalidSsaValue;
  SsaValueId init_cursor_arg = kInvalidSsaValue;
  SsaValueId logical_rows_arg = kInvalidSsaValue;
  if (is_packed_edge) {
    cols_arg = b.AddParam(SsaParam{
        .type = SsaType::Ptr(in_a), .readonly = true, .nocapture = true});
    lits_arg = b.AddParam(SsaParam{.type = SsaType::Ptr(in_a),
                                   .readonly = true,
                                   .nocapture = !has_slice_lit});
    start_arg = b.AddParam(SsaParam{.type = SsaType::I64()});
    count_arg = b.AddParam(SsaParam{.type = SsaType::I64()});
    init_cursor_arg = b.AddParam(SsaParam{.type = SsaType::I64()});
    logical_rows_arg = b.AddParam(SsaParam{.type = SsaType::Ptr(rows_a),
                                           .noalias = true,
                                           .writeonly = true,
                                           .nocapture = true});
  } else {
    cols_arg = b.AddParam(SsaParam{
        .type = SsaType::Ptr(in_a),
        .align = layouts.empty() ? 0U : static_cast<uint32_t>(alignof(Column)),
        .deref_bytes =
            (layouts.empty() || lazy_packed_cols)
                ? 0U
                : static_cast<uint32_t>(sizeof(Column) * layouts.size()),
        .nonnull = !layouts.empty(),
        .readonly = true,
        .nocapture = true,
    });
    lits_arg = b.AddParam(SsaParam{
        .type = SsaType::Ptr(in_a),
        .align =
            filter_req.query ? static_cast<uint32_t>(alignof(int64_t)) : 0U,
        .deref_bytes =
            filter_req.query ? static_cast<uint32_t>(sizeof(int64_t)) : 0U,
        .nonnull = filter_req.query,
        .readonly = true,
        .nocapture = !has_slice_lit,
    });
    count_arg = b.AddParam(SsaParam{.type = SsaType::I64(), .no_undef = true});
    logical_rows_arg = b.AddParam(SsaParam{
        .type = SsaType::Ptr(rows_a),
        .align = static_cast<uint32_t>(alignof(uint32_t)),
        .deref_bytes = static_cast<uint32_t>(sizeof(uint32_t)),
        .nonnull = true,
        .noalias = true,
        .writeonly = true,
        .nocapture = true,
    });
  }

  const SsaValueId z64 = b.ConstI64(0);
  const SsaValueId one64 = b.ConstI64(1);
  const SsaValueId bfalse = b.ConstBool(false);
  const SsaValueId btrue = b.ConstBool(true);
  const SsaValueId bail_ret = b.ConstI64(-1);
  const SsaValueId deopt_ret =
      b.ConstI64(std::bit_cast<int64_t>(UINT64_MAX - 1ULL));

  const bool sink_errors = stage_ir.CanSinkErrors();
  const SsaValueId filter_literals =
      filter_req.query ? lits_arg : kInvalidSsaValue;

  StageOptResult filter_opt;
  vector<StageOptResult> proj_opts;
  if (use_opt_facts) {
    AnalyzeStageFrames(&filter, {}, /*packed=*/true, input_columns,
                       frame_columns,
                       guards ? span<const StageInputGuards>(guards, 1)
                              : span<const StageInputGuards>{},
                       wp_all_unchecked, &filter_opt, &proj_opts);
  }

  SsaExprEnv senv{b};
  senv.in_alias = in_a;
  senv.arena_alias = 0;
  senv.arena_val = senv.NullPtr(0);
  senv.bail_ret = bail_ret;
  senv.deopt_ret = deopt_ret;
  senv.use_opt_facts = use_opt_facts;
  senv.simd_width = eff_simd_w;
  senv.total_in_sets = total_in_sets;
  senv.inline_like_desc = total_likes <= 1U;
  senv.inline_str_cmp = str_cmps.InlineGeneral();
  senv.inline_lit_str_eq = str_cmps.InlineLitEq();

  const auto filter_imm_str_globals = senv.InitImmStrGlobals(filter);
  const auto filter_hoisted_num_lits =
      senv.InitHoistedNumLits(filter, filter_literals);
  const auto filter_derived = senv.InitDerived(filter, filter_literals);

  struct PackedBinding {
    SsaValueId codes{kInvalidSsaValue};
    SsaValueId nulls{kInvalidSsaValue};
    SsaValueId entries{kInvalidSsaValue};
    SsaValueId base{kInvalidSsaValue};
    SsaValueId first{kInvalidSsaValue};
    SsaValueId bytes{kInvalidSsaValue};
  };
  auto read_packed_field = [&](SsaType ty, size_t i, size_t slot) {
    return b.DescLoad(
        cols_arg, static_cast<uint32_t>(i * sizeof(Column) + slot * 8U), ty);
  };
  auto read_packed_u32 = [&](size_t i, size_t sub) {
    return b.DescLoad(cols_arg,
                      static_cast<uint32_t>(i * sizeof(Column) + sub * 4U),
                      SsaType::U32());
  };
  auto read_packed_col = [&](size_t i) {
    const auto& layout = layouts[i];
    PackedBinding col;
    if (layout.bits > 0) {
      col.codes = read_packed_field(SsaType::Ptr(in_a), i, 0);
      col.first = b.ZExt(read_packed_u32(i, 8), SsaType::I64());
      col.bytes = read_packed_field(SsaType::I64(), i, 5);
    }
    col.nulls = read_packed_field(SsaType::Ptr(in_a), i, 1);
    if (layout.dictionary) {
      col.entries = read_packed_field(SsaType::Ptr(in_a), i, 2);
    }
    if (layout.dictionary || !layout.raw_double) {
      col.base = read_packed_field(SsaType::I64(), i, 3);
    }
    return col;
  };
  std::array<PackedBinding, kMaxJitCols> columns{};
  if (!lazy_packed_cols) {
    for (size_t i = 0; i < layouts.size(); ++i) columns[i] = read_packed_col(i);
  }

  std::array<SsaValueId, kMaxJitCols> packed_last{};
  packed_last.fill(kInvalidSsaValue);
  size_t unaligned_packed_count = 0;
  size_t single_unaligned_col = 0;
  for (size_t i = 0; i < layouts.size(); ++i) {
    if (layouts[i].bits > 0) {
      if (!lazy_packed_cols && !layouts[i].fastlanes) {
        packed_last[i] = b.Sub(columns[i].bytes, one64);
      }
      if (!layouts[i].fastlanes && !IsByteAlignedWidth(layouts[i].bits)) {
        single_unaligned_col = i;
        ++unaligned_packed_count;
      }
    }
  }
  auto compute_packed_safe_end = [&]() -> SsaValueId {
    SsaValueId safe_end = count_arg;
    for (size_t i = 0; i < layouts.size(); ++i) {
      const uint8_t w = layouts[i].bits;
      if (w == 0 || layouts[i].fastlanes || IsByteAlignedWidth(w)) continue;
      const uint64_t sb = BitUnpackSafeBytes(w);
      const SsaValueId col_bytes = lazy_packed_cols
                                       ? read_packed_field(SsaType::I64(), i, 5)
                                       : columns[i].bytes;
      const SsaValueId col_first =
          lazy_packed_cols ? b.ZExt(read_packed_u32(i, 8), SsaType::I64())
                           : columns[i].first;
      const SsaValueId has_room = b.ICmp(
          SsaCmpPred::kULe, b.ConstI64(static_cast<int64_t>(sb)), col_bytes);
      const SsaValueId slack =
          b.Select(has_room,
                   b.Sub(col_bytes, b.ConstI64(static_cast<int64_t>(sb))), z64);
      const SsaValueId max_bits =
          b.Add(b.Shl(slack, b.ConstI64(3)), b.ConstI64(7));
      const SsaValueId max_idx =
          b.UDiv(max_bits, b.ConstI64(static_cast<int64_t>(w)));
      const SsaValueId can_start =
          senv.Band(has_room, b.ICmp(SsaCmpPred::kULe, col_first, max_idx));
      const SsaValueId col_safe =
          b.Select(can_start, b.Add(b.Sub(max_idx, col_first), one64), z64);
      safe_end = b.Select(b.ICmp(SsaCmpPred::kULt, col_safe, safe_end),
                          col_safe, safe_end);
    }
    return safe_end;
  };
  uint32_t edge_helper_idx = UINT32_MAX;
  auto ensure_edge_helper = [&]() -> uint32_t {
    if (edge_helper_idx == UINT32_MAX) {
      edge_helper_idx = b.AddHelper(BuildPackedSelectionSsaImpl(
          filter, layouts, input_columns, stage_ir, /*simd_width=*/0U,
          use_opt_facts, guards, frame_columns, wp_all_unchecked,
          /*is_packed_edge=*/true));
    }
    return edge_helper_idx;
  };

  // ---- Explicit SIMD Packed Selection Path ---------------------------------
  if (!is_packed_edge && eff_simd_w >= 2U) {
    const uint8_t W = static_cast<uint8_t>(eff_simd_w);
    constexpr bool native_msb = std::endian::native == std::endian::big;
    SsaVecExprEnv venv{.senv = senv,
                       .b = b,
                       .W = W,
                       .deopt_ret = deopt_ret,
                       .filter = &filter,
                       .input_columns = input_columns};
    const SsaType v64 = SsaType::I64(W);
    const SsaType vf64 = SsaType::F64(W);
    const SsaValueId v_zero = b.ConstI64(0, W);
    const SsaValueId v_false = b.ConstBool(false, W);
    const SsaValueId v_true = b.ConstBool(true, W);

    const SsaValueId safe_end =
        unaligned_packed_count > 0 ? compute_packed_safe_end() : count_arg;
    SsaValueId vec_end =
        b.And(safe_end, b.ConstI64(~static_cast<int64_t>(W - 1U)));

    constexpr size_t kNoFlCol = ~size_t{0};
    size_t fl0_idx = kNoFlCol;
    for (size_t i = 0; i < layouts.size(); ++i) {
      if (layouts[i].fastlanes && layouts[i].bits != 32 &&
          layouts[i].bits != 64) {
        if (fl0_idx == kNoFlCol) fl0_idx = i;
      }
    }
    auto load_first32 = [&](size_t i) -> SsaValueId {
      return lazy_packed_cols ? read_packed_u32(i, 8)
                              : b.Trunc(columns[i].first, SsaType::U32());
    };
    const SsaValueId fl_first0_32 =
        fl0_idx != kNoFlCol ? load_first32(fl0_idx) : kInvalidSsaValue;
    const SsaValueId fl_first0 = fl_first0_32 != kInvalidSsaValue
                                     ? b.ZExt(fl_first0_32, SsaType::I64())
                                     : z64;
    SsaValueId bad_or = kInvalidSsaValue;
    auto or_bad = [&](SsaValueId cond_bits) {
      bad_or = bad_or != kInvalidSsaValue ? b.Or(bad_or, cond_bits) : cond_bits;
    };
    if (fl_first0_32 != kInvalidSsaValue) {
      for (size_t i = fl0_idx + 1U; i < layouts.size(); ++i) {
        if (layouts[i].fastlanes && layouts[i].bits != 32 &&
            layouts[i].bits != 64) {
          or_bad(b.Xor(load_first32(i), fl_first0_32));
        }
      }
      or_bad(b.And(fl_first0_32, b.ConstI(SsaType::U32(), W - 1U)));
    }
    if constexpr (!native_msb) {
      if (W > 8U) {
        vec_end = z64;
      } else {
        for (size_t i = 0; i < layouts.size(); ++i) {
          or_bad(read_packed_u32(i, 9));
        }
      }
    }
    if (bad_or != kInvalidSsaValue) {
      vec_end =
          b.Select(b.ICmp(SsaCmpPred::kEq, bad_or, b.ConstI(SsaType::U32(), 0)),
                   vec_end, z64);
    }
    const bool require_pk_nonnull =
        native_msb || (total_in_sets >= 2U && layouts.size() >= 2U) ||
        (layouts.size() >= 2U && any_fastlanes_packed) || layouts.size() >= 4U;
    if (require_pk_nonnull) {
      SsaValueId all_pk_nn = btrue;
      for (size_t i = 0; i < layouts.size(); ++i) {
        const SsaValueId nulls =
            lazy_packed_cols ? read_packed_field(SsaType::Ptr(in_a), i, 1)
                             : columns[i].nulls;
        all_pk_nn = senv.Band(all_pk_nn, b.IsNullPtr(nulls));
      }
      if (!IsConstTrue(b.Program(), all_pk_nn)) {
        vec_end = b.Select(all_pk_nn, vec_end, z64);
      }
    }

    std::array<SsaValueId, kMaxPackedSimdCols> packed_vbases{};
    packed_vbases.fill(kInvalidSsaValue);
    for (size_t i = 0; i < layouts.size(); ++i) {
      if (layouts[i].dictionary || !layouts[i].raw_double) {
        const SsaValueId base = lazy_packed_cols
                                    ? read_packed_field(SsaType::I64(), i, 3)
                                    : columns[i].base;
        packed_vbases[i] = b.Splat(base, W);
      }
    }
    const bool any_dict =
        std::any_of(layouts.begin(), layouts.end(),
                    [](const JitPackedLayout& l) { return l.dictionary; });
    const bool all_unchecked_pk = use_opt_facts && filter_opt.all_unchecked &&
                                  !any_dict && filter.num_derived == 0;
    const std::unordered_map<SsaValueId, SsaValueId> empty_bmw;

    std::vector<SsaValueId> pk_inits;
    pk_inits.push_back(z64);
    if (!all_unchecked_pk) pk_inits.push_back(v_false);

    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "packed.simd", z64, vec_end,
                          pk_inits, W, 0, 0, /*nuw_step=*/true);
    const SsaValueId lane = lp.iv;
    const SsaValueId cur = lp.carried[0];
    SsaValueId verr = all_unchecked_pk ? v_false : lp.carried[1];

    const SsaValueId fl_base_row =
        fl0_idx != kNoFlCol ? b.Add(fl_first0, lane) : kInvalidSsaValue;
    std::array<SsaValueId, kMaxPackedSimdCols> vcodes{};
    vcodes.fill(kInvalidSsaValue);
    for (size_t i = 0; i < layouts.size(); ++i) {
      const auto& layout = layouts[i];
      const uint8_t bw = layout.bits;
      if (bw == 0) {
        vcodes[i] = v_zero;
        continue;
      }
      const SsaValueId col_codes =
          lazy_packed_cols ? read_packed_field(SsaType::Ptr(in_a), i, 0)
                           : columns[i].codes;
      auto col_first = [&]() {
        return lazy_packed_cols ? b.ZExt(read_packed_u32(i, 8), SsaType::I64())
                                : columns[i].first;
      };
      SsaValueId vcode = kInvalidSsaValue;
      if (layout.fastlanes && bw != 32 && bw != 64) {
        vcode = b.ForBpUnpack(col_codes, fl_base_row, z64, one64, bw,
                              /*fastlanes=*/true, /*msb_first=*/false, v64);
      } else if (IsByteAlignedWidth(bw)) {
        vcode =
            b.ForBpUnpack(col_codes, b.Add(col_first(), lane), z64, one64, bw,
                          /*fastlanes=*/false,
                          /*msb_first=*/layout.msb_first != native_msb, v64);
      } else {
        const SsaValueId bp = b.Mul(b.Iota(b.Add(col_first(), lane), v64),
                                    b.ConstI64(static_cast<int64_t>(bw), W));
        const SsaValueId byte_pos = b.LShr(bp, b.ConstI64(3, W));
        const SsaValueId bit_off = b.And(bp, b.ConstI64(7, W));
        SsaValueId word =
            b.Gather(col_codes, byte_pos, v_true, v_zero, v64, /*align=*/1,
                     /*byte_indexed=*/true);
        if (layout.msb_first != native_msb) {
          word = b.ByteSwap(word);
        }
        SsaValueId carry = kInvalidSsaValue;
        if (BitUnpackSafeBytes(bw) > 8U) {
          // Read 8 bytes at `byte_pos + 1` via a single native i64 gather
          // (`byte_pos + 9 == BitUnpackSafeBytes(bw)`) instead of a scalarized
          // `<W x i8>` gather, then extract byte `byte_pos + 8`.
          const SsaValueId cg64 =
              b.Gather(col_codes, b.Add(byte_pos, b.ConstI64(1, W)), v_true,
                       v_zero, v64, /*align=*/1, /*byte_indexed=*/true);
          if constexpr (!native_msb) {
            carry = layout.msb_first ? cg64 : b.LShr(cg64, b.ConstI64(56, W));
          } else {
            carry = layout.msb_first ? b.Shl(cg64, b.ConstI64(56, W))
                                     : b.And(cg64, b.ConstI64(0xFF, W));
          }
        }
        if (layout.msb_first) {
          const SsaValueId aligned = carry != kInvalidSsaValue
                                         ? b.Fshl(word, carry, bit_off)
                                         : b.Shl(word, bit_off);
          vcode =
              b.LShr(aligned, b.ConstI64(static_cast<int64_t>(64U - bw), W));
        } else {
          const SsaValueId aligned = carry != kInvalidSsaValue
                                         ? b.Fshr(carry, word, bit_off)
                                         : b.LShr(word, bit_off);
          const uint64_t mask =
              bw == 64U ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1U);
          vcode = b.And(aligned, b.ConstI64(std::bit_cast<int64_t>(mask), W));
        }
      }
      vcodes[i] = vcode;
    }

    std::array<SsaVecLane, kMaxPackedSimdCols> decoded{};
    for (size_t i = 0; i < layouts.size(); ++i) {
      const auto& layout = layouts[i];
      const SsaValueId vcode = vcodes[i];
      const SsaValueId col_nulls =
          lazy_packed_cols ? read_packed_field(SsaType::Ptr(in_a), i, 1)
                           : columns[i].nulls;
      const SsaValueId vnull =
          require_pk_nonnull ? v_false : venv.LoadBmSliceAt(col_nulls, lane);
      if (layout.dictionary) {
        const SsaValueId col_entries =
            lazy_packed_cols ? read_packed_field(SsaType::Ptr(in_a), i, 2)
                             : columns[i].entries;
        const SsaValueId oob =
            senv.Band(senv.Bnot(vnull),
                      b.ICmp(SsaCmpPred::kUGe, vcode, packed_vbases[i]));
        verr = senv.Bor(verr, oob);
        const SsaValueId active = senv.Band(senv.Bnot(vnull), senv.Bnot(oob));
        SsaValueId dv =
            b.Gather(col_entries, vcode, active, v_zero, v64, /*align=*/1,
                     /*byte_indexed=*/false);
        if (layout.msb_first != native_msb) {
          dv = b.ByteSwap(dv);
        }
        decoded[i] = {dv, vnull, false};
      } else if (layout.raw_double) {
        decoded[i] = {b.BitCast(vcode, vf64), vnull, true};
      } else {
        decoded[i] = {b.Add(packed_vbases[i], vcode), vnull, false};
      }
    }

    SsaValueId vrep = v_false;
    const auto vals = venv.EvaluateVec({
        .program = filter,
        .cols = {},
        .literals = filter_literals,
        .derived = filter_derived,
        .bm_words = empty_bmw,
        .lane_base = lane,
        .bit_off = z64,
        .all_nn = require_pk_nonnull,
        .err_out = &verr,
        .replay_out = &vrep,
        .opt = use_opt_facts ? &filter_opt : nullptr,
        .packed_decoded =
            span<const SsaVecLane>(decoded.data(), layouts.size()),
    });
    const auto& t = vals.back().value;
    SsaValueId keep = senv.Band(senv.Bnot(t.is_null),
                                b.ICmp(SsaCmpPred::kNe, venv.AsI64(t), v_zero));
    if (!all_unchecked_pk) {
      keep = senv.Band(keep, senv.Bnot(vals.back().failed));
    }
    const SsaValueId row_vec =
        b.Iota(b.Trunc(lane, SsaType::I32()), SsaType::I32(W));
    const SsaValueId ncur = b.CompressStore(logical_rows_arg, cur, row_vec,
                                            keep, /*exact_bounds=*/false);
    std::vector<SsaValueId> next_st;
    next_st.push_back(ncur);
    if (!all_unchecked_pk) next_st.push_back(senv.Bor(verr, vrep));
    const auto res = b.EndLoop(lp, next_st);

    const SsaValueId cur_out = res[0];
    if (!all_unchecked_pk) {
      EmitBailIf(b, b.ReduceOr(res[1]), bail_ret);
    }
    const uint32_t edge_id = ensure_edge_helper();
    auto tail_if = b.BeginIf("packed.tail.call",
                             b.ICmp(SsaCmpPred::kULt, vec_end, count_arg), {},
                             SsaBranchHint::kUnlikely);
    const std::array<SsaValueId, 6> targs{
        cols_arg, lits_arg, vec_end, count_arg, cur_out, logical_rows_arg};
    b.Return(b.CallInternal(edge_id, targs, SsaType::I64(),
                            /*tail_call=*/true));
    (void)b.EndIf(tail_if);
    b.Return(cur_out);
    return std::move(b).Finish();
  }

  // ---- Scalar Packed Selection Path (Entry & `packed_edge_cold`) -----------
  const auto filter_cache = senv.PrecomputeScalar(
      filter, filter_literals, use_opt_facts ? &filter_opt : nullptr);
  const std::vector<SsaType> state_tys =
      sink_errors ? std::vector<SsaType>{SsaType::I64(), SsaType::Bool()}
                  : std::vector<SsaType>{SsaType::I64()};

  auto decode_one_packed_col = [&](LambSsaBuilder& tb, SsaExprEnv& tenv,
                                   SsaValueId t_cols, SsaValueId lane,
                                   uint8_t i, bool bounds_checked,
                                   bool packed_all_nonnull, bool lazy_cols,
                                   SsaValueId* inv_io) -> SsaExprLane {
    const SsaValueId tz64 = tb.ConstI64(0);
    const SsaValueId tone64 = tb.ConstI64(1);
    const SsaValueId tbfalse = tb.ConstBool(false);
    auto rfield = [&](SsaType ty, size_t slot) {
      return tb.DescLoad(
          t_cols, static_cast<uint32_t>(size_t{i} * sizeof(Column) + slot * 8U),
          ty);
    };
    auto ru32 = [&](size_t sub) {
      return tb.DescLoad(
          t_cols, static_cast<uint32_t>(size_t{i} * sizeof(Column) + sub * 4U),
          SsaType::U32());
    };
    const auto& layout = layouts[i];
    SsaValueId c_codes = kInvalidSsaValue;
    SsaValueId c_first = kInvalidSsaValue;
    SsaValueId c_bytes = kInvalidSsaValue;
    SsaValueId c_nulls = kInvalidSsaValue;
    SsaValueId c_entries = kInvalidSsaValue;
    SsaValueId c_base = kInvalidSsaValue;
    if (lazy_cols) {
      if (layout.bits > 0) {
        c_codes = rfield(SsaType::Ptr(tenv.in_alias), 0);
        c_first = tb.ZExt(ru32(8), SsaType::I64());
        c_bytes = rfield(SsaType::I64(), 5);
      }
      if (!packed_all_nonnull) {
        c_nulls = rfield(SsaType::Ptr(tenv.in_alias), 1);
      }
      if (layout.dictionary) {
        c_entries = rfield(SsaType::Ptr(tenv.in_alias), 2);
      }
      if (layout.dictionary || !layout.raw_double) {
        c_base = rfield(SsaType::I64(), 3);
      }
    } else {
      c_codes = columns[i].codes;
      c_first = columns[i].first;
      c_bytes = columns[i].bytes;
      c_nulls = columns[i].nulls;
      c_entries = columns[i].entries;
      c_base = columns[i].base;
    }
    SsaValueId last = tz64;
    if (bounds_checked && layout.bits > 0 && !layout.fastlanes) {
      last = lazy_cols ? tb.Sub(c_bytes, tone64) : packed_last[i];
    }
    const SsaValueId code =
        layout.bits == 0
            ? tz64
            : tb.BitUnpack(c_codes, tb.Add(c_first, lane),
                           bounds_checked ? c_bytes : tz64, last, layout.bits,
                           layout.msb_first, bounds_checked, layout.fastlanes);
    const SsaValueId missing =
        packed_all_nonnull
            ? tbfalse
            : EmitIfElse1(
                  tb, tb.IsNullPtr(c_nulls), "nulls", SsaType::Bool(),
                  [&] { return tbfalse; },
                  [&]() -> SsaValueId {
                    const SsaValueId bit_idx =
                        tb.Add(tb.ZExt(ru32(9), SsaType::I64()), lane);
                    if constexpr (std::endian::native == std::endian::little) {
                      const SsaValueId byte =
                          tb.LoadAt(c_nulls, tb.LShr(bit_idx, tb.ConstI64(3)),
                                    SsaType::U8());
                      const SsaValueId sh = tb.Trunc(
                          tb.And(bit_idx, tb.ConstI64(7)), SsaType::U8());
                      return tb.ICmp(SsaCmpPred::kNe,
                                     tb.And(tb.LShr(byte, sh), tb.ConstU8(1)),
                                     tb.ConstU8(0));
                    } else {
                      const SsaValueId word =
                          tb.LoadAt(c_nulls, tb.LShr(bit_idx, tb.ConstI64(6)),
                                    SsaType::I64());
                      return tb.ICmp(
                          SsaCmpPred::kNe,
                          tb.And(
                              tb.LShr(word, tb.And(bit_idx, tb.ConstI64(63))),
                              tone64),
                          tz64);
                    }
                  });
    if (layout.dictionary) {
      if (*inv_io == kInvalidSsaValue) *inv_io = tbfalse;
      const SsaValueId ok = tb.ICmp(SsaCmpPred::kULt, code, c_base);
      *inv_io = tenv.Bor(*inv_io, tenv.Band(tenv.Bnot(missing), tenv.Bnot(ok)));
      SsaValueId bits = tb.LoadAt(c_entries, tb.Select(ok, code, tz64),
                                  SsaType::I64(), /*align=*/1);
      if (layout.msb_first != (std::endian::native == std::endian::big)) {
        bits = tb.ByteSwap(bits);
      }
      return {bits, missing, false};
    }
    if (layout.raw_double) return {code, missing, true};
    return {tb.Add(c_base, code), missing, false};
  };

  // Wide (>16 physical columns) scalar packed selections outline per-row
  // on-demand evaluation into a loop-free internal helper so LICM never
  // hoists 64+ column fields into a loop preheader and spills them to (%rsp).
  if (!is_packed_edge && layouts.size() > 16U) {
    // Route wide scalar packed modules through the explicit-SIMD Tier A pass
    // pipeline (no SLPVectorizer), preventing SLP from building a `<32 x i1>`
    // error reduction across all 32 outlined null-bit calls and spilling them.
    b.Program().is_explicit_simd = true;
    // Outlined `PreserveMost` null-bit reader keeps the wide per-row evaluator
    // a single straight-line basic block (zero 32-diamond CFG -> zero
    // live-range explosion and near-zero (%rsp) spills).
    LambSsaBuilder nb("tinylamb_packed_null_bit", SsaType::Bool(),
                      "tinylamb.stage");
    const uint8_t n_in = nb.AddAliasDomain("in", /*readonly=*/true);
    nb.Program().is_internal = true;
    nb.Program().no_inline = true;
    nb.Program().preserve_most = true;
    nb.Program().fn_mem_mode = 5U;
    nb.Program().no_sync_no_free = true;
    const SsaValueId n_cols = nb.AddParam(SsaParam{
        .type = SsaType::Ptr(n_in), .readonly = true, .nocapture = true});
    const SsaValueId n_off = nb.AddParam(SsaParam{.type = SsaType::I64()});
    const SsaValueId n_lane = nb.AddParam(SsaParam{.type = SsaType::I64()});
    const SsaValueId n_col = nb.Gep(n_cols, n_off, 1);
    const SsaValueId n_ptr =
        nb.DescLoad(n_col, offsetof(Column, nulls), SsaType::Ptr(n_in));
    const SsaValueId n_bit = EmitIfElse1(
        nb, nb.IsNullPtr(n_ptr), "nulls", SsaType::Bool(),
        [&] { return nb.ConstBool(false); },
        [&]() -> SsaValueId {
          const SsaValueId noff = nb.ZExt(
              nb.DescLoad(n_col, offsetof(Column, null_offset), SsaType::U32()),
              SsaType::I64());
          const SsaValueId bit_idx = nb.Add(noff, n_lane);
          if constexpr (std::endian::native == std::endian::little) {
            const SsaValueId byte = nb.LoadAt(
                n_ptr, nb.LShr(bit_idx, nb.ConstI64(3)), SsaType::U8());
            const SsaValueId sh =
                nb.Trunc(nb.And(bit_idx, nb.ConstI64(7)), SsaType::U8());
            return nb.ICmp(SsaCmpPred::kNe,
                           nb.And(nb.LShr(byte, sh), nb.ConstU8(1)),
                           nb.ConstU8(0));
          } else {
            const SsaValueId word = nb.LoadAt(
                n_ptr, nb.LShr(bit_idx, nb.ConstI64(6)), SsaType::I64());
            return nb.ICmp(
                SsaCmpPred::kNe,
                nb.And(nb.LShr(word, nb.And(bit_idx, nb.ConstI64(63))),
                       nb.ConstI64(1)),
                nb.ConstI64(0));
          }
        });
    nb.Return(n_bit);
    const uint32_t null_fn_idx = b.AddHelper(std::move(nb).Finish());

    LambSsaBuilder rb("tinylamb_scalar_stage_wide_row", SsaType::I64(),
                      "tinylamb.stage");
    const uint8_t r_in = rb.AddAliasDomain("in", /*readonly=*/true);
    rb.Program().is_internal = true;
    rb.Program().no_inline = true;
    if (!any_call) {
      rb.Program().fn_mem_mode = 5U;
      rb.Program().no_sync_no_free = true;
    }
    const SsaValueId r_cols = rb.AddParam(SsaParam{
        .type = SsaType::Ptr(r_in), .readonly = true, .nocapture = true});
    const SsaValueId r_lits =
        rb.AddParam(SsaParam{.type = SsaType::Ptr(r_in),
                             .readonly = true,
                             .nocapture = !has_slice_lit});
    const SsaValueId r_lane = rb.AddParam(SsaParam{.type = SsaType::I64()});
    const SsaValueId rz64 = rb.ConstI64(0);
    const SsaValueId rone64 = rb.ConstI64(1);
    const SsaValueId rbfalse = rb.ConstBool(false);
    const SsaValueId r_bail = rb.ConstI64(2);
    SsaExprEnv renv{rb};
    renv.in_alias = r_in;
    renv.arena_alias = 0;
    renv.arena_val = renv.NullPtr(0);
    renv.bail_ret = r_bail;
    renv.deopt_ret = r_bail;
    renv.use_opt_facts = use_opt_facts;
    renv.simd_width = 0U;
    renv.total_in_sets = total_in_sets;
    renv.inline_like_desc = total_likes <= 1U;
    renv.inline_str_cmp = str_cmps.InlineGeneral();
    renv.inline_lit_str_eq = str_cmps.InlineLitEq();
    const SsaValueId r_flits = filter_req.query ? r_lits : kInvalidSsaValue;
    const auto r_imm = renv.InitImmStrGlobals(filter);
    const auto r_num = renv.InitHoistedNumLits(filter, r_flits);
    const auto r_der = renv.InitDerived(filter, r_flits);
    const auto r_cache = renv.PrecomputeScalar(
        filter, r_flits, use_opt_facts ? &filter_opt : nullptr);
    SsaValueId r_err = rbfalse;
    const auto r_pass = renv.EvaluateScalar({
        .program = filter,
        .cols = {},
        .literals = r_flits,
        .derived = r_der,
        .imm_str_globals = r_imm,
        .hoisted_num_lits = r_num,
        .physical = r_lane,
        .cached = r_cache,
        .decode_packed_col = [&](uint8_t i, SsaValueId* inv_io) -> SsaExprLane {
          const auto& layout = layouts[i];
          const auto byte_off =
              static_cast<uint32_t>(size_t{i} * sizeof(Column));
          const std::array<SsaValueId, 3> nargs{
              r_cols, rb.ConstI64(static_cast<int64_t>(byte_off)), r_lane};
          const SsaValueId missing =
              rb.CallInternal(null_fn_idx, nargs, SsaType::Bool(), false);
          SsaValueId code = rz64;
          if (layout.bits > 0) {
            const SsaValueId c_codes = rb.DescLoad(
                r_cols, byte_off + offsetof(Column, codes), SsaType::Ptr(r_in));
            const SsaValueId c_first =
                rb.ZExt(rb.DescLoad(r_cols, byte_off + offsetof(Column, first),
                                    SsaType::U32()),
                        SsaType::I64());
            const SsaValueId c_bytes = rb.DescLoad(
                r_cols, byte_off + offsetof(Column, bytes), SsaType::I64());
            const SsaValueId last =
                !layout.fastlanes ? rb.Sub(c_bytes, rone64) : rz64;
            code = rb.BitUnpack(c_codes, rb.Add(c_first, r_lane), c_bytes, last,
                                layout.bits, layout.msb_first,
                                /*bounds_checked=*/true, layout.fastlanes);
          }
          if (layout.dictionary) {
            const SsaValueId c_entries =
                rb.DescLoad(r_cols, byte_off + offsetof(Column, entries),
                            SsaType::Ptr(r_in));
            const SsaValueId c_base = rb.DescLoad(
                r_cols, byte_off + offsetof(Column, base), SsaType::I64());
            if (*inv_io == kInvalidSsaValue) *inv_io = rbfalse;
            const SsaValueId ok = rb.ICmp(SsaCmpPred::kULt, code, c_base);
            *inv_io =
                renv.Bor(*inv_io, renv.Band(renv.Bnot(missing), renv.Bnot(ok)));
            SsaValueId bits = rb.LoadAt(c_entries, rb.Select(ok, code, rz64),
                                        SsaType::I64(), 1);
            if (layout.msb_first != (std::endian::native == std::endian::big)) {
              bits = rb.ByteSwap(bits);
            }
            return {bits, missing, false};
          }
          if (layout.raw_double) return {code, missing, true};
          const SsaValueId c_base = rb.DescLoad(
              r_cols, byte_off + offsetof(Column, base), SsaType::I64());
          return {rb.Add(c_base, code), missing, false};
        },
        .input_columns = input_columns,
        .err_io = sink_errors ? &r_err : nullptr,
        .assume_nonnull = false,
        .opt = use_opt_facts ? &filter_opt : nullptr,
    });
    const auto& rt = r_pass.back().value;
    const SsaValueId r_keep = renv.Band(
        renv.Bnot(rt.is_null), rb.ICmp(SsaCmpPred::kNe, rt.bits, rz64));
    const SsaValueId r_code =
        sink_errors
            ? rb.Or(rb.ZExt(r_keep, SsaType::I64()),
                    rb.Shl(rb.ZExt(r_err, SsaType::I64()), rb.ConstI64(1)))
            : rb.ZExt(r_keep, SsaType::I64());
    rb.Return(r_code);
    const uint32_t row_fn_idx = b.AddHelper(std::move(rb).Finish());

    std::vector<SsaValueId> winits{z64};
    if (sink_errors) winits.push_back(bfalse);
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "scalar_stage", z64,
                          count_arg, winits, 1, 0, 0, /*nuw_step=*/true,
                          /*disable_vec_unroll=*/true);
    const std::array<SsaValueId, 3> rargs{cols_arg, lits_arg, lp.iv};
    const SsaValueId rc =
        b.CallInternal(row_fn_idx, rargs, SsaType::I64(), false);
    const SsaValueId row_err =
        b.ICmp(SsaCmpPred::kNe, b.And(rc, b.ConstI64(2)), z64);
    if (!sink_errors) EmitBailIf(b, row_err, bail_ret);
    b.StoreAt(logical_rows_arg, lp.carried[0], b.Trunc(lp.iv, SsaType::I32()),
              alignof(uint32_t));
    const SsaValueId ncur =
        b.Add(lp.carried[0], b.And(rc, one64), SsaCheckMode::kNuw);
    std::vector<SsaValueId> wnxt{ncur};
    if (sink_errors) wnxt.push_back(senv.Bor(lp.carried[1], row_err));
    const auto wend = b.EndLoop(lp, wnxt);
    if (sink_errors) EmitBailIf(b, wend[1], bail_ret);
    b.Return(wend[0]);
    return std::move(b).Finish();
  }

  auto emit_scalar_packed_loop =
      [&](SsaValueId begin_v, SsaValueId end_v,
          span<const SsaValueId> loop_inits, const std::string& tag,
          bool bounds_checked, bool disable_vec_unroll,
          bool packed_all_nonnull) -> std::vector<SsaValueId> {
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, tag, begin_v, end_v, loop_inits, 1,
                    0, 0, /*nuw_step=*/true, disable_vec_unroll);
    const SsaValueId lane = lp.iv;
    const SsaValueId cursor = lp.carried[0];
    const SsaValueId err_acc = sink_errors ? lp.carried[1] : kInvalidSsaValue;

    SsaValueId filter_err = bfalse;
    const auto passing = senv.EvaluateScalar({
        .program = filter,
        .cols = {},
        .literals = filter_literals,
        .derived = filter_derived,
        .imm_str_globals = filter_imm_str_globals,
        .hoisted_num_lits = filter_hoisted_num_lits,
        .physical = lane,
        .cached = filter_cache,
        .decode_packed_col = [&](uint8_t cidx, SsaValueId* inv_io) {
          return decode_one_packed_col(b, senv, cols_arg, lane, cidx,
                                       bounds_checked, packed_all_nonnull,
                                       lazy_packed_cols, inv_io);
        },
        .input_columns = input_columns,
        .err_io = sink_errors ? &filter_err : nullptr,
        .assume_nonnull = false,
        .opt = use_opt_facts ? &filter_opt : nullptr,
    });
    const auto& test = passing.back().value;
    const SsaValueId keep = senv.Band(senv.Bnot(test.is_null),
                                      b.ICmp(SsaCmpPred::kNe, test.bits, z64));
    b.StoreAt(logical_rows_arg, cursor, b.Trunc(lane, SsaType::I32()),
              alignof(uint32_t));
    const SsaValueId next_cursor =
        b.Add(cursor, b.ZExt(keep, SsaType::I64()), SsaCheckMode::kNuw);
    std::vector<SsaValueId> next_st{next_cursor};
    if (sink_errors) next_st.push_back(senv.Bor(err_acc, filter_err));
    return b.EndLoop(lp, next_st);
  };

  auto emit_packed_loop =
      [&](SsaValueId begin_v, SsaValueId end_v,
          span<const SsaValueId> loop_inits, const std::string& tag,
          bool bounds_checked,
          bool disable_vec_unroll) -> std::vector<SsaValueId> {
    if (is_packed_edge || layouts.size() > 16U) {
      return emit_scalar_packed_loop(begin_v, end_v, loop_inits, tag,
                                     bounds_checked, disable_vec_unroll,
                                     /*packed_all_nonnull=*/false);
    }
    SsaValueId all_pk_nn = btrue;
    for (size_t i = 0; i < layouts.size(); ++i) {
      const SsaValueId nptr = lazy_packed_cols
                                  ? read_packed_field(SsaType::Ptr(in_a), i, 1)
                                  : columns[i].nulls;
      all_pk_nn = senv.Band(all_pk_nn, b.IsNullPtr(nptr));
    }
    auto ih =
        b.BeginIf(tag + ".nn", all_pk_nn, state_tys, SsaBranchHint::kLikely);
    const auto nn_end = emit_scalar_packed_loop(
        begin_v, end_v, loop_inits, tag + ".nn", bounds_checked,
        disable_vec_unroll, /*packed_all_nonnull=*/true);
    b.BeginElse(ih, nn_end);
    const auto null_end = emit_scalar_packed_loop(
        begin_v, end_v, loop_inits, tag + ".null", bounds_checked,
        disable_vec_unroll, /*packed_all_nonnull=*/false);
    return b.EndIf(ih, null_end);
  };

  std::vector<SsaValueId> inits{is_packed_edge ? init_cursor_arg : z64};
  if (sink_errors) inits.push_back(bfalse);

  if (!is_packed_edge && !lazy_packed_cols && unaligned_packed_count > 0) {
    const SsaValueId safe_end = compute_packed_safe_end();
    SsaValueId head_end = z64;
    SsaValueId body_end = safe_end;
    std::vector<SsaValueId> cur = inits;
    const uint32_t edge_id = ensure_edge_helper();
    if (unaligned_packed_count == 1U) {
      const uint64_t step =
          8U / std::gcd(8U, unsigned{layouts[single_unaligned_col].bits});
      const SsaValueId rem = b.And(columns[single_unaligned_col].first,
                                   b.ConstI64(static_cast<int64_t>(step - 1U)));
      const SsaValueId need =
          b.Select(b.ICmp(SsaCmpPred::kEq, rem, z64), z64,
                   b.Sub(b.ConstI64(static_cast<int64_t>(step)), rem));
      head_end =
          b.Select(b.ICmp(SsaCmpPred::kULt, need, safe_end), need, safe_end);
      body_end = b.Add(head_end,
                       b.And(b.Sub(safe_end, head_end),
                             b.ConstI64(static_cast<int64_t>(~(step - 1U)))));
      cur[0] = EmitIfElse1(
          b, b.ICmp(SsaCmpPred::kNe, head_end, z64), "packed.head",
          SsaType::I64(),
          [&]() -> SsaValueId {
            const std::array<SsaValueId, 6> hargs{
                cols_arg, lits_arg, z64, head_end, cur[0], logical_rows_arg};
            const SsaValueId hc =
                b.CallInternal(edge_id, hargs, SsaType::I64(), false);
            EmitBailIf(b, b.ICmp(SsaCmpPred::kEq, hc, bail_ret), bail_ret);
            return hc;
          },
          [&] { return cur[0]; }, SsaBranchHint::kUnlikely);
    }
    cur = emit_packed_loop(head_end, body_end, cur, "packed.body",
                           /*bounds_checked=*/false,
                           /*disable_vec_unroll=*/false);
    if (sink_errors) EmitBailIf(b, cur[1], bail_ret);
    auto tail_if = b.BeginIf("packed.tail.call",
                             b.ICmp(SsaCmpPred::kULt, body_end, count_arg), {},
                             SsaBranchHint::kUnlikely);
    const std::array<SsaValueId, 6> targs{
        cols_arg, lits_arg, body_end, count_arg, cur[0], logical_rows_arg};
    b.Return(b.CallInternal(edge_id, targs, SsaType::I64(),
                            /*tail_call=*/true));
    (void)b.EndIf(tail_if);
    b.Return(cur[0]);
    return std::move(b).Finish();
  }

  const auto end = emit_packed_loop(
      is_packed_edge ? start_arg : z64, count_arg, inits,
      is_packed_edge ? "packed.edge" : "scalar_stage",
      /*bounds_checked=*/true, /*disable_vec_unroll=*/is_packed_edge);
  if (sink_errors) EmitBailIf(b, end[1], bail_ret);
  b.Return(end[0]);
  return std::move(b).Finish();
}

}  // namespace

LambSsaProgram BuildPackedSelectionSsa(
    const LambScalar& filter, span<const JitPackedLayout> layouts,
    span<const uint8_t> input_columns, const StageProgram& stage_ir,
    unsigned simd_width, bool use_opt_facts, const StageInputGuards* guards,
    LambScalar::Columns frame_columns, bool wp_all_unchecked) {
  ResetPendingDoubleRangeProvenStats();
  return BuildPackedSelectionSsaImpl(filter, layouts, input_columns, stage_ir,
                                     simd_width, use_opt_facts, guards,
                                     frame_columns, wp_all_unchecked,
                                     /*is_packed_edge=*/false);
}

// ---------------------------------------------------------------------------
// Slice 4: Unified LambSSA General Scalar & Explicit-SIMD Stage Builder
// ---------------------------------------------------------------------------

namespace {

using SlotPairs = std::vector<std::pair<uint32_t, uint32_t>>;
struct LeafSlots {
  SlotPairs inputs;
  SlotPairs literals;  // kFrameSlot
};
struct IsomorphicRoots {
  std::vector<size_t> roots;
  std::vector<LeafSlots> leaves;
};

bool PairSlots(uint32_t from, uint32_t to, SlotPairs* pairs) {
  const auto it =
      std::ranges::find(*pairs, from, &std::pair<uint32_t, uint32_t>::first);
  if (it != pairs->end()) return it->second == to;
  pairs->emplace_back(from, to);
  return true;
}

bool MatchUpToLeaves(const LambScalar& prog, const StageOptResult& opt,
                     uint32_t a, uint32_t b, std::vector<uint32_t>* image,
                     LeafSlots* leaves) {
  if ((*image)[a] != UINT32_MAX) return (*image)[a] == b;
  (*image)[a] = b;
  LambScalar::Inst x = prog.code[a];
  LambScalar::Inst y = prog.code[b];
  if (x.type == VT::kNumeric || a >= opt.facts.size() ||
      b >= opt.facts.size() || opt.facts[a] != opt.facts[b]) {
    return false;
  }
  const uint32_t ma = prog.MaskOf(a);
  const uint32_t mb = prog.MaskOf(b);
  if ((ma == LambScalar::kRootMask) != (mb == LambScalar::kRootMask) ||
      (ma != LambScalar::kRootMask &&
       !MatchUpToLeaves(prog, opt, ma - 1U, mb - 1U, image, leaves))) {
    return false;
  }
  if (x.kind != y.kind) return false;
  if (x.kind == LK::kInput || x.kind == LK::kFrameSlot) {
    if (!PairSlots(
            x.lhs, y.lhs,
            x.kind == LK::kInput ? &leaves->inputs : &leaves->literals)) {
      return false;
    }
    x.lhs = y.lhs = 0;
    if (x.kind == LK::kFrameSlot) x.rhs = y.rhs = 0;
    return x == y;
  }
  if (LambScalar::IsLiteralLeaf(x.kind) || x.kind == LK::kNull ||
      x.kind == LK::kDerivedFrame) {
    return x == y;
  }
  std::vector<std::pair<uint32_t, LambScalar::Mask>> xs;
  std::vector<std::pair<uint32_t, LambScalar::Mask>> ys;
  if (x.kind == LK::kMask) {
    xs.emplace_back(x.lhs, LambScalar::Mask::kAll);
    ys.emplace_back(y.lhs, LambScalar::Mask::kAll);
  } else {
    prog.ForEachOperand(
        a, [&](uint32_t c, LambScalar::Mask m) { xs.emplace_back(c, m); });
    prog.ForEachOperand(
        b, [&](uint32_t c, LambScalar::Mask m) { ys.emplace_back(c, m); });
  }
  if (xs.size() != ys.size()) return false;
  for (size_t k = 0; k < xs.size(); ++k) {
    if (xs[k].second != ys[k].second ||
        !MatchUpToLeaves(prog, opt, xs[k].first, ys[k].first, image, leaves)) {
      return false;
    }
  }
  x.lhs = y.lhs = 0;
  if (x.kind == LK::kBinary || x.kind == LK::kNullIf ||
      x.kind == LK::kIfError || x.kind == LK::kCoalesce ||
      x.kind == LK::kSelect || x.kind == LK::kInRange ||
      x.kind == LK::kCallBuiltin) {
    x.rhs = y.rhs = 0;
  }
  return x == y;
}

std::vector<IsomorphicRoots> GroupIsomorphicRoots(const LambScalar& prog,
                                                  const StageOptResult& opt,
                                                  span<const size_t> roots) {
  constexpr size_t kMinIsomorphicRoots = 3U;
  std::vector<IsomorphicRoots> classes;
  auto rebindable = [&](const LeafSlots& leaves) {
    return std::ranges::all_of(leaves.literals, [&](const auto& pr) {
      if (pr.first == pr.second) return true;
      bool from_header = false;
      bool to_header = false;
      for (const LambScalar::Inst& inst : prog.code) {
        if (inst.kind != LK::kDerivedFrame ||
            (inst.rhs != pr.first && inst.rhs != pr.second)) {
          continue;
        }
        if (inst.GetDerivedKind() != DK::kSliceHeader8) return false;
        (inst.rhs == pr.first ? from_header : to_header) = true;
      }
      return from_header == to_header;
    });
  };
  for (const size_t ri : roots) {
    auto match = [&](size_t rep) -> std::optional<LeafSlots> {
      std::vector<uint32_t> image(prog.code.size(), UINT32_MAX);
      LeafSlots leaves;
      if (!MatchUpToLeaves(prog, opt, prog.outputs[rep], prog.outputs[ri],
                           &image, &leaves) ||
          !rebindable(leaves)) {
        return std::nullopt;
      }
      return leaves;
    };
    bool placed = false;
    for (auto& c : classes) {
      if (auto leaves = match(c.roots[0])) {
        c.roots.push_back(ri);
        c.leaves.push_back(std::move(*leaves));
        placed = true;
        break;
      }
    }
    if (placed) continue;
    if (auto leaves = match(ri)) {
      classes.push_back({{ri}, {std::move(*leaves)}});
    }
  }
  std::erase_if(classes, [](const IsomorphicRoots& c) {
    return c.roots.size() < kMinIsomorphicRoots;
  });
  return classes;
}

LambSsaProgram BuildScalarStageSsaImpl(
    span<const LambScalar* const> programs, const LambScalar* filter,
    const LambScalar::Dominance& links,
    LambScalar::DecimalInputs decimal_inputs, const StageProgram& stage_ir,
    unsigned simd_width, bool use_opt_facts, const StageInputGuards* guards,
    LambScalar::Columns frame_columns, ScalarStageVariant variant,
    bool wp_all_unchecked, const StageOptResult* precomputed_filter_opt,
    span<const StageOptResult> precomputed_proj_opts,
    span<const JitInt64Kernels::Impl::DerivedShapeSpec> shape_specs,
    uint16_t prefer_vec_width, uint64_t only_roots_mask,
    bool escape_has_selection, bool escape_assume_nonnull,
    bool escape_elide_nulls,
    span<const LambScalar::DecimalInput> decimal_outputs) {
  using Output = LambScalar::Output;
  static_assert(sizeof(Output) == 4 * sizeof(void*) &&
                offsetof(Output, literals) == sizeof(void*) &&
                offsetof(Output, values) == 2 * sizeof(void*) &&
                offsetof(Output, nulls) == 3 * sizeof(void*));
  static_assert(sizeof(LambScalar::Input) == 2 * sizeof(void*) &&
                offsetof(LambScalar::Input, nulls) == sizeof(void*));

  const bool is_single_hot = variant == ScalarStageVariant::kSingleHot;
  const bool is_single_warm = variant == ScalarStageVariant::kSingleWarm;
  const bool is_single_gen = variant == ScalarStageVariant::kSingleGen;
  const bool is_escape_region = variant == ScalarStageVariant::kEscapeRegion;
  if (!is_escape_region) ResetPendingDoubleRangeProvenStats();
  const size_t filter_offset = filter ? 1U : 0U;
  const size_t output_count = StageOutputCount(programs);
  const StageRegionExecPlan region_plan =
      is_escape_region
          ? StageRegionExecPlan{}
          : BuildStageRegionExecPlan(stage_ir, filter, programs, decimal_inputs,
                                     /*allow_speculative_slice=*/true,
                                     /*is_reduce=*/false, /*packed=*/false,
                                     decimal_outputs);
  const bool use_call_escape_split =
      !is_escape_region && simd_width >= 2U && region_plan.has_call_escape;
  const bool restrict_proj0 =
      (is_escape_region && only_roots_mask != 0ULL && programs.size() == 1U) ||
      (use_call_escape_split && programs.size() == 1U);
  const uint64_t active_root_mask =
      is_escape_region
          ? only_roots_mask
          : (use_call_escape_split ? region_plan.pure_root_mask : 0ULL);

  std::vector<size_t> active_out_slots;
  if (restrict_proj0) {
    active_out_slots = RootIndicesFromMask(output_count, active_root_mask);
  } else {
    active_out_slots.reserve(output_count);
    for (size_t i = 0; i < output_count; ++i) active_out_slots.push_back(i);
  }
  const std::vector<uint8_t> active_proj0_needed =
      restrict_proj0
          ? (active_root_mask != 0ULL
                 ? ComputeRootCone(*programs[0], active_root_mask)
                 : std::vector<uint8_t>(programs[0]->code.size(), 0U))
          : std::vector<uint8_t>{};

  auto is_active_out = [&](size_t out_idx) noexcept -> bool {
    if (!restrict_proj0) return true;
    return out_idx < 64U && ((active_root_mask >> out_idx) & 1ULL) != 0ULL;
  };
  auto needed_of = [&](size_t i,
                       span<const uint8_t> override_needed = {}) noexcept {
    if (!override_needed.empty()) return override_needed;
    return (i == 0 && restrict_proj0) ? span<const uint8_t>{active_proj0_needed}
                                      : span<const uint8_t>{};
  };
  auto only_roots_of = [&](size_t i,
                           span<const size_t> override_roots = {}) noexcept {
    if (programs[i]->outputs.empty()) return span<const size_t>{};
    if (!override_roots.empty()) return override_roots;
    return (i == 0 && restrict_proj0) ? span<const size_t>{active_out_slots}
                                      : span<const size_t>{};
  };
  auto for_each_active_root = [&](size_t i, span<const size_t> roots,
                                  auto&& emit) {
    const auto& p = *programs[i];
    if (p.outputs.empty()) {
      if (!restrict_proj0 || is_active_out(i)) {
        emit(p.code.size() - 1U, i, restrict_proj0 ? 0U : i);
      }
    } else if (!roots.empty()) {
      for (size_t k = 0; k < roots.size(); ++k) {
        emit(p.outputs[roots[k]], roots[k], k);
      }
    } else {
      for (size_t j = 0; j < p.outputs.size(); ++j) emit(p.outputs[j], j, j);
    }
  };
  auto frame_decimals = [&](size_t frame) {
    return FrameDecSpan(decimal_inputs, frame);
  };
  auto decimal_output_at =
      [&](size_t out_idx) noexcept -> LambScalar::DecimalInput {
    return out_idx < decimal_outputs.size() ? decimal_outputs[out_idx]
                                            : LambScalar::DecimalInput{};
  };
  auto proj_out_decimals = [&](size_t i) noexcept {
    return ProjOutDecimals(programs, decimal_outputs, i);
  };

  auto has_slice_literal = [](const LambScalar* program) {
    return program && std::ranges::any_of(program->code, [](const auto& inst) {
             return inst.kind == LK::kFrameSlot &&
                    LambScalar::SliceInput(inst.type);
           });
  };
  auto has_call = [](const LambScalar* program) {
    if (!program) return false;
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
  const bool any_call =
      has_call(filter) || std::ranges::any_of(programs, has_call);

  size_t total_in_sets = 0;
  size_t total_likes = 0;
  size_t total_div_magic = 0;
  StrCmpCounts str_cmps;
  size_t total_in_cols = 0;
  auto count_stage_shape = [&](const LambScalar* p,
                               span<const uint8_t> needed = {}) {
    if (!p) return;
    std::unordered_set<uint32_t> seen_cols;
    for (size_t id = 0; id < p->code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = p->code[id];
      if (inst.kind == LK::kInput) {
        seen_cols.insert(inst.lhs);
      } else if (inst.kind == LK::kDerivedFrame) {
        if (inst.GetDerivedKind() == DK::kInSetDesc) ++total_in_sets;
        if (inst.GetDerivedKind() == DK::kLikeDesc) ++total_likes;
        if (inst.GetDerivedKind() == DK::kDivMagicI64) ++total_div_magic;
      } else {
        CountVarCharCmp(*p, inst, use_opt_facts, str_cmps);
      }
    }
    total_in_cols += seen_cols.size();
  };
  count_stage_shape(filter);
  for (size_t i = 0; i < programs.size(); ++i) {
    count_stage_shape(programs[i], needed_of(i));
  }

  const bool hoist_nonnull_inputs =
      is_single_hot || (is_escape_region && escape_assume_nonnull);

  StageOptResult filter_opt;
  std::vector<StageOptResult> proj_opts;
  if (use_opt_facts) {
    if ((!filter || precomputed_filter_opt != nullptr) &&
        precomputed_proj_opts.size() == programs.size()) {
      if (filter) filter_opt = *precomputed_filter_opt;
      proj_opts.assign(precomputed_proj_opts.begin(),
                       precomputed_proj_opts.end());
    } else {
      AnalyzeStageFrames(filter, programs, /*packed=*/false, {}, frame_columns,
                         guards ? span<const StageInputGuards>(guards, 1)
                                : span<const StageInputGuards>{},
                         wp_all_unchecked, &filter_opt, &proj_opts);
    }
  }

  const bool elide_simd_nulls_pre =
      is_single_hot && !filter && output_count > 0U && use_opt_facts &&
      AllProjOutputsProvenNonNullUnderNonNullInputs(programs);
  const std::vector<MultiRootProjGroup> simd_mr_groups =
      (simd_width >= 2U && !is_single_gen && !is_escape_region && !filter &&
       use_opt_facts && programs.size() == 1U &&
       programs[0]->outputs.size() >= 2U)
          ? BuildMultiRootProjGroups(*programs[0], &proj_opts[0],
                                     /*has_input_bms=*/!is_single_hot,
                                     /*carry_out_nulls=*/!elide_simd_nulls_pre,
                                     active_root_mask)
          : std::vector<MultiRootProjGroup>{};
  // When L19 vertical slicing splits a SIMD projection into per-slice loops
  // inside `simd.l19.tile`, defer hoisting input/output pointers out of entry
  // and load only the active slice's pointers inside each slice.
  const bool defer_simd_l19 = !simd_mr_groups.empty();

  const bool defer_in_ptrs =
      defer_simd_l19 ||
      (simd_width == 0U &&
       (total_in_cols >= 5U || (!hoist_nonnull_inputs && total_in_cols >= 4U) ||
        (any_call && total_in_cols >= 2U) ||
        (filter != nullptr && output_count >= 2U)));
  const bool defer_out_ptrs =
      defer_simd_l19 || defer_in_ptrs ||
      (simd_width == 0U &&
       ((any_call && !active_out_slots.empty()) ||
        active_out_slots.size() >= 4U ||
        (filter != nullptr && active_out_slots.size() >= 2U)));

  const char* fn_name =
      is_escape_region
          ? "tinylamb_scalar_stage_escape"
          : (is_single_warm ? "tinylamb_scalar_stage_warm"
                            : (is_single_gen ? "tinylamb_scalar_stage_gen"
                                             : "tinylamb_scalar_stage"));

  LambSsaBuilder b(fn_name, SsaType::I64(), "tinylamb.stage");
  b.Program().prefer_vec_width = prefer_vec_width;
  b.Program().disable_loop_vec = (simd_width >= 2U && !is_single_gen);
  // Route explicit-SIMD stages through `kTierAVecPipeline` (no SLP/unroll
  // bloat) and scalar stages (including `stage_gen`) through
  // `kTierAScalarPipeline` so SLP vectorizes scalar FP/arithmetic checks
  // instead of spilling GPRs; Tier B ignores this flag.
  b.Program().is_explicit_simd = (simd_width >= 2U && !is_single_gen);
  if (is_escape_region) {
    b.Program().is_internal = true;
    b.Program().no_inline = true;
    b.Program().use_c_cc = true;
  }

  // Disjoint alias domains: `in`, each `out.val.<i>` / `out.null.<i>`,
  // `out.rows`, and `arena`.
  const uint8_t in_a = b.AddAliasDomain("in", /*readonly=*/true);
  std::vector<uint8_t> val_alias(output_count, 0U);
  std::vector<uint8_t> null_alias(output_count, 0U);
  std::vector<uint8_t> out_alias_ids;
  for (size_t i = 0; i < output_count; ++i) {
    if (is_active_out(i) || defer_out_ptrs) {
      val_alias[i] = b.AddAliasDomain("out.val." + std::to_string(i));
      out_alias_ids.push_back(val_alias[i]);
      null_alias[i] = b.AddAliasDomain("out.null." + std::to_string(i));
      out_alias_ids.push_back(null_alias[i]);
    }
  }
  uint8_t rows_a = 0U;
  if (filter != nullptr) {
    rows_a = b.AddAliasDomain("out.rows");
    out_alias_ids.push_back(rows_a);
  }
  uint8_t arena_a = 0U;
  if (any_call) {
    arena_a = b.AddAliasDomain("arena");
    b.Program().arena_alias_id = arena_a;
  }
  b.Program().out_alias_ids = out_alias_ids;

  if (!any_call) {
    b.Program().fn_mem_mode = filter != nullptr ? (output_count > 0 ? 8U : 7U)
                                                : (output_count > 0 ? 6U : 5U);
    b.Program().no_sync_no_free = true;
  }

  // Stage ABI: `(outputs, selection, count, filter_inputs, filter_literals,
  //              logical_rows, arena) -> i64`.
  const auto filter_req =
      filter ? filter->RequiredBindings() : LambScalar::Bindings{};
  const bool needs_arena =
      (filter && filter->NeedsArena()) ||
      std::ranges::any_of(
          programs, [](const LambScalar* p) { return p && p->NeedsArena(); });
  SsaParam p0{.type = SsaType::Ptr(in_a),
              .readonly = !is_escape_region,
              .nocapture = !is_escape_region};
  SsaParam p1{.type = SsaType::Ptr(in_a),
              .readonly = !is_escape_region,
              .nocapture = !is_escape_region};
  SsaParam p2{.type = SsaType::I64(), .no_undef = true};
  SsaParam p3{.type = SsaType::Ptr(in_a),
              .readonly = !is_escape_region,
              .nocapture = !is_escape_region};
  SsaParam p4{.type = SsaType::Ptr(in_a),
              .readonly = !is_escape_region,
              .nocapture = !is_escape_region && !has_slice_literal(filter)};
  SsaParam p5{.type = SsaType::Ptr(rows_a),
              .noalias = !is_escape_region,
              .writeonly = !is_escape_region,
              .nocapture = !is_escape_region};
  SsaParam p6{.type = SsaType::Ptr(arena_a),
              .noalias = !is_escape_region,
              .nocapture = !is_escape_region};
  if (!is_escape_region) {
    if (output_count > 0U) {
      p0.nonnull = true;
      p0.align = alignof(Output);
      if (!defer_out_ptrs) {
        p0.deref_bytes = static_cast<uint32_t>(sizeof(Output) * output_count);
      }
    }
    if (is_single_gen) {
      p1.nonnull = true;
      p1.align = alignof(uint32_t);
      p1.deref_bytes = sizeof(uint32_t);
    }
    if (filter_req.row) {
      p3.nonnull = true;
      p3.align = alignof(LambScalar::Input);
      if (!defer_in_ptrs) {
        p3.deref_bytes = sizeof(LambScalar::Input);
      }
    }
    if (filter_req.query) {
      p4.nonnull = true;
      p4.align = alignof(int64_t);
      p4.deref_bytes = sizeof(int64_t);
    }
    if (filter != nullptr) {
      p5.nonnull = true;
      p5.align = alignof(uint32_t);
      p5.deref_bytes = sizeof(uint32_t);
    }
    if (needs_arena) {
      p6.nonnull = true;
      p6.align = alignof(LambStageArena);
      p6.deref_bytes = sizeof(LambStageArena);
    }
  }
  const SsaValueId outputs_arg = b.AddParam(p0);
  const SsaValueId raw_sel_arg = b.AddParam(p1);
  const SsaValueId count_arg = b.AddParam(p2);
  const SsaValueId filter_in_arg = b.AddParam(p3);
  const SsaValueId raw_flt_lits_arg = b.AddParam(p4);
  const SsaValueId raw_rows_arg = b.AddParam(p5);
  const SsaValueId raw_arena_arg = b.AddParam(p6);

  const SsaValueId z64 = b.ConstI64(0);
  const SsaValueId one64 = b.ConstI64(1);
  const SsaValueId bfalse = b.ConstBool(false);
  const SsaValueId btrue = b.ConstBool(true);
  const SsaValueId bail_ret = b.ConstI64(std::bit_cast<int64_t>(UINT64_MAX));
  const SsaValueId deopt_ret =
      b.ConstI64(std::bit_cast<int64_t>(UINT64_MAX - 1ULL));

  const SsaValueId selection_arg =
      (is_single_gen || (is_escape_region && escape_has_selection))
          ? raw_sel_arg
          : kInvalidSsaValue;
  const SsaValueId logical_rows_arg =
      filter != nullptr ? raw_rows_arg : kInvalidSsaValue;
  const SsaValueId arena_val = any_call ? raw_arena_arg : b.ConstNullPtr(0);
  const SsaValueId filter_literals =
      (filter && filter_req.query) ? raw_flt_lits_arg : kInvalidSsaValue;

  const bool sink_errors = !is_escape_region && stage_ir.CanSinkErrors();
  auto prog_has_s8_derived = [](const LambScalar* prog) noexcept {
    if (!prog || prog->num_derived == 0) return false;
    return std::ranges::any_of(prog->code, [](const auto& inst) {
      if (inst.kind != LK::kDerivedFrame) return false;
      const DK dk = inst.GetDerivedKind();
      return dk == DK::kDivMagicI64 || dk == DK::kLikeDesc ||
             dk == DK::kInSetDesc;
    });
  };
  const bool has_s8_derived =
      prog_has_s8_derived(filter) ||
      std::ranges::any_of(programs, prog_has_s8_derived);
  const bool s8_hoist = !is_escape_region && use_opt_facts && has_s8_derived;
  const bool derived_err_free = s8_hoist && (is_single_hot || is_single_warm);
  const bool dm_normal_only = derived_err_free && simd_width >= 2U;
  const bool defer_num_lits = simd_width == 0U && any_call && defer_in_ptrs;

  SsaExprEnv senv{b};
  senv.in_alias = in_a;
  senv.arena_alias = arena_a;
  senv.arena_val = arena_val;
  senv.outer_outputs = outputs_arg;
  senv.bail_ret = bail_ret;
  senv.deopt_ret = deopt_ret;
  senv.derived_err_free = derived_err_free;
  senv.dm_normal_only = dm_normal_only;
  senv.defer_div_magic = simd_width == 0U && filter != nullptr && defer_in_ptrs;
  senv.defer_num_lits = defer_num_lits;
  senv.inline_like_desc = total_likes <= 1U && output_count <= 1U;
  senv.inline_str_cmp = str_cmps.InlineGeneral();
  senv.inline_lit_str_eq = str_cmps.InlineLitEq();
  senv.is_single_hot = is_single_hot;
  senv.is_single_warm = is_single_warm;
  senv.has_filter = filter != nullptr;
  senv.is_escape_region = is_escape_region;
  senv.use_opt_facts = use_opt_facts;
  senv.simd_width = static_cast<uint8_t>(simd_width);
  senv.total_in_sets = total_in_sets;
  senv.shape_specs = shape_specs;

  auto filter_cols =
      filter ? senv.LoadInputs(*filter, filter_in_arg, {}, frame_decimals(0),
                               defer_in_ptrs, hoist_nonnull_inputs)
             : std::vector<SsaInputBinding>{};

  struct ScalarOutBinding {
    std::vector<SsaInputBinding> cols;
    SsaValueId literals{kInvalidSsaValue};
    SsaValueId values{kInvalidSsaValue};
    SsaValueId nulls{kInvalidSsaValue};
    SsaDerivedMap derived;
    std::vector<SsaValueId> imm_str_globals;
    std::vector<SsaHoistedNumLit> hoisted_num_lits;
    uint8_t val_a{0};
    uint8_t null_a{0};
    size_t output_idx{0};
  };
  std::vector<ScalarOutBinding> bindings;
  bindings.reserve(output_count);
  for (size_t i = 0; i < output_count; ++i) {
    auto field = [&](size_t slot, uint8_t alias) {
      return b.LoadAt(outputs_arg,
                      b.ConstI64(static_cast<int64_t>(4 * i + slot)),
                      SsaType::Ptr(alias));
    };
    const bool load_out = is_active_out(i);
    const SsaValueId out_vals = (defer_out_ptrs || !load_out)
                                    ? kInvalidSsaValue
                                    : field(2, val_alias[i]);
    const SsaValueId out_nulls = (defer_out_ptrs || !load_out)
                                     ? kInvalidSsaValue
                                     : field(3, null_alias[i]);
    if (i >= programs.size()) {
      bindings.push_back({.values = out_vals,
                          .nulls = out_nulls,
                          .val_a = val_alias[i],
                          .null_a = null_alias[i],
                          .output_idx = i});
      continue;
    }
    const span<const uint8_t> needed = needed_of(i);
    bool need_row = false;
    bool need_query = false;
    if (needed.empty()) {
      const auto req = programs[i]->RequiredBindings();
      need_row = req.row;
      need_query = req.query;
    } else {
      for (size_t id = 0; id < programs[i]->code.size(); ++id) {
        if (needed[id] == 0U) continue;
        const auto k = programs[i]->code[id].kind;
        if (k == LK::kInput) need_row = true;
        if (k == LK::kFrameSlot || k == LK::kDerivedFrame || k == LK::kInSet) {
          need_query = true;
        }
      }
    }
    const span<const uint32_t> src =
        links.sources.empty() ? span<const uint32_t>{}
                              : span<const uint32_t>{links.sources[i]};
    const bool defer_out_in =
        defer_out_ptrs && defer_in_ptrs && !defer_simd_l19;
    auto cols =
        need_row
            ? senv.LoadInputs(
                  *programs[i], defer_out_in ? outputs_arg : field(0, in_a),
                  src, frame_decimals(filter_offset + i), defer_in_ptrs,
                  hoist_nonnull_inputs, needed, defer_out_in ? i : SIZE_MAX)
            : std::vector<SsaInputBinding>{};
    const SsaValueId literals = need_query ? field(1, in_a) : kInvalidSsaValue;
    bindings.push_back({.cols = std::move(cols),
                        .literals = literals,
                        .values = out_vals,
                        .nulls = out_nulls,
                        .val_a = val_alias[i],
                        .null_a = null_alias[i],
                        .output_idx = i});
  }

  if (simd_width >= 2U && !links.aliases.empty()) {
    for (const auto& alias : links.aliases) {
      if (alias.frame == 0) continue;
      auto& pcols = bindings[alias.frame - 1U].cols;
      if (alias.slot < pcols.size() &&
          pcols[alias.slot].data == kInvalidSsaValue &&
          pcols[alias.slot].inputs_base == kInvalidSsaValue &&
          alias.filter_slot < filter_cols.size()) {
        pcols[alias.slot] = filter_cols[alias.filter_slot];
      }
    }
  }

  std::vector<SsaValueId> filter_imm_str_globals;
  std::vector<SsaHoistedNumLit> filter_hoisted_num_lits;
  if (filter) {
    filter_imm_str_globals = senv.InitImmStrGlobals(*filter);
    if (!defer_num_lits) {
      filter_hoisted_num_lits =
          senv.InitHoistedNumLits(*filter, filter_literals);
    }
  }
  for (size_t i = 0; i < programs.size(); ++i) {
    const span<const uint8_t> needed = needed_of(i);
    bindings[i].imm_str_globals = senv.InitImmStrGlobals(*programs[i], needed);
    if (!defer_num_lits) {
      bindings[i].hoisted_num_lits =
          senv.InitHoistedNumLits(*programs[i], bindings[i].literals, needed);
    }
  }

  const SsaDerivedMap filter_derived =
      filter ? senv.InitDerived(*filter, filter_literals) : SsaDerivedMap{};
  for (size_t i = 0; i < programs.size(); ++i) {
    bindings[i].derived =
        senv.InitDerived(*programs[i], bindings[i].literals, needed_of(i));
  }

  const auto filter_cache =
      filter ? senv.PrecomputeScalar(*filter, filter_literals,
                                     use_opt_facts ? &filter_opt : nullptr)
             : std::vector<SsaExprVal>{};
  const bool invariant_filter =
      filter != nullptr &&
      filter->InvariantMask().size() == filter->code.size() &&
      IsConstFalse(b.Program(), filter_cache.back().failed);
  std::vector<std::vector<SsaExprVal>> precomputed;
  precomputed.reserve(programs.size());
  for (size_t i = 0; i < programs.size(); ++i) {
    precomputed.push_back(senv.PrecomputeScalar(
        *programs[i], bindings[i].literals,
        use_opt_facts ? &proj_opts[i] : nullptr, needed_of(i)));
  }

  const bool reuse = ((filter && filter->NeedsArena()) ||
                      std::ranges::any_of(
                          programs, [](auto* p) { return p->NeedsArena(); })) &&
                     std::ranges::none_of(
                         programs, [](auto* p) { return p->BorrowsOutput(); });

  auto get_out_values = [&](const ScalarOutBinding& dest) -> SsaValueId {
    if (dest.values != kInvalidSsaValue) return dest.values;
    return b.LoadAt(outputs_arg,
                    b.ConstI64(static_cast<int64_t>(4 * dest.output_idx + 2U)),
                    SsaType::Ptr(dest.val_a), 8, false);
  };
  auto get_out_nulls = [&](const ScalarOutBinding& dest) -> SsaValueId {
    if (dest.nulls != kInvalidSsaValue) return dest.nulls;
    return b.LoadAt(outputs_arg,
                    b.ConstI64(static_cast<int64_t>(4 * dest.output_idx + 3U)),
                    SsaType::Ptr(dest.null_a), 8, false);
  };
  auto store_null_word = [&](SsaValueId word, const ScalarOutBinding& dest,
                             SsaValueId word_idx) {
    b.StoreAt(get_out_nulls(dest), word_idx, word, alignof(uint64_t));
  };
  auto append_null_bit = [&](SsaValueId cur_word, SsaValueId is_null,
                             SsaValueId bit_off) -> SsaValueId {
    if (IsConstFalse(b.Program(), is_null)) return cur_word;
    return b.Or(cur_word, b.Shl(b.ZExt(is_null, SsaType::I64()), bit_off));
  };
  auto flush_pending_if_full = [&](SsaValueId cur_pos, SsaValueId bo,
                                   std::vector<SsaValueId>& nw,
                                   span<const size_t> slots = {}) {
    if (nw.empty()) return;
    const span<const size_t> out_slots =
        slots.empty() ? span<const size_t>{active_out_slots} : slots;
    const std::vector<SsaType> rts(nw.size(), SsaType::I64());
    auto ih = b.BeginIf("nw.flush", b.ICmp(SsaCmpPred::kEq, bo, b.ConstI64(63)),
                        rts, SsaBranchHint::kUnlikely);
    const SsaValueId wi = b.LShr(cur_pos, b.ConstI64(6));
    std::vector<SsaValueId> zeros(nw.size(), z64);
    for (size_t k = 0; k < nw.size(); ++k) {
      store_null_word(nw[k], bindings[out_slots[k]], wi);
    }
    b.BeginElse(ih, zeros);
    nw = b.EndIf(ih, nw);
  };
  auto flush_pending_tail = [&](SsaValueId out_cnt, span<const SsaValueId> nw,
                                span<const size_t> slots = {}) {
    if (nw.empty()) return;
    const span<const size_t> out_slots =
        slots.empty() ? span<const size_t>{active_out_slots} : slots;
    EmitIfThen(b, b.ICmp(SsaCmpPred::kNe, b.And(out_cnt, b.ConstI64(63)), z64),
               "nw.tail", [&] {
                 const SsaValueId wi = b.LShr(out_cnt, b.ConstI64(6));
                 for (size_t k = 0; k < nw.size(); ++k) {
                   store_null_word(nw[k], bindings[out_slots[k]], wi);
                 }
               });
  };

  std::vector<SsaValueId> unique_bitmaps;
  auto collect_bitmaps = [&](span<const SsaInputBinding> cols) {
    for (const auto& c : cols) {
      if (c.bitmap != kInvalidSsaValue &&
          std::ranges::find(unique_bitmaps, c.bitmap) == unique_bitmaps.end()) {
        unique_bitmaps.push_back(c.bitmap);
      }
    }
  };
  if (filter) collect_bitmaps(filter_cols);
  for (const auto& bi : bindings) collect_bitmaps(bi.cols);
  auto can_elide_proj_nulls = [&] {
    return output_count > 0U && use_opt_facts &&
           AllProjOutputsProvenNonNullUnderNonNullInputs(programs);
  };

  auto emit_finish_lane = [&](LambSsaBuilder& tb, SsaExprEnv& tenv,
                              SsaValueId dirty) {
    if (!reuse || IsConstFalse(tb.Program(), dirty)) return;
    EmitIfThen(tb, dirty, "arena.rewind", [&] {
      const uint32_t sp = tenv.GetCallSpec("TinylambFinishLane",
                                           SsaExternalCallSpec{
                                               .name = "TinylambFinishLane",
                                               .ret_type = SsaType::Void(),
                                               .arg_types = {SsaType::Ptr()},
                                               .preserve_most = true,
                                               .no_sync_no_free = false,
                                               .mem_mode = 5U,
                                               .nocapture_args = {0},
                                               .noalias_in_and_out = true,
                                           });
      const std::array<SsaValueId, 1> args{tenv.arena_val};
      (void)tb.CallCold(sp, args);
    });
  };

  // ---- Scalar Loop Emitter (`stage_hot`, `stage_warm`, `stage_gen`,
  //      `stage_escape`) ---------------------------------------------------
  auto emit_scalar_loop = [&](SsaValueId optional_rows, bool assume_nonnull,
                              const std::string& loop_tag) {
    const bool is_dense = optional_rows == kInvalidSsaValue;
    const size_t nw_base = (filter ? 1U : 0U) + (sink_errors ? 1U : 0U);
    const size_t loop_out_count = active_out_slots.size();
    const bool track_nw = loop_out_count > 0U;
    const bool elide_hot_nulls =
        is_escape_region
            ? escape_elide_nulls
            : (!filter && assume_nonnull && can_elide_proj_nulls());
    const bool carry_nw = track_nw && !elide_hot_nulls;
    const size_t nw_count = carry_nw ? loop_out_count : 0U;
    const bool strip_mine_nw = !filter && carry_nw && is_dense && !any_call &&
                               sink_errors && use_opt_facts;
    const bool flat_flush_nw = !filter && carry_nw && !strip_mine_nw;

    auto emit_body_step =
        [&](SsaValueId lane, span<const SsaValueId> state, SsaValueId blk_base,
            span<const std::pair<SsaValueId, SsaValueId>> blk_bm_words,
            span<const size_t> slice_slots, span<const uint8_t> slice_needed,
            int split_pass) -> std::vector<SsaValueId> {
      const bool eff_filter = filter != nullptr && split_pass != 2;
      const bool eff_proj = !programs.empty() && split_pass != 1;
      const bool eff_carry_nw = carry_nw && split_pass != 1;
      const bool eff_flat_flush =
          flat_flush_nw || (carry_nw && split_pass == 2);
      const size_t eff_nw_base =
          (eff_filter ? 1U : 0U) + (sink_errors ? 1U : 0U);
      const bool has_slice = !slice_slots.empty();
      const size_t body_nw_count =
          eff_carry_nw ? (has_slice ? slice_slots.size() : nw_count) : 0U;

      const SsaValueId cursor = eff_filter ? state[0] : lane;
      const SsaValueId err_acc =
          sink_errors ? state[eff_filter ? 1U : 0U] : kInvalidSsaValue;
      std::vector<SsaValueId> cur_nw(body_nw_count);
      for (size_t k = 0; k < body_nw_count; ++k) {
        cur_nw[k] = state[eff_nw_base + k];
      }
      const SsaValueId physical =
          split_pass == 2
              ? b.ZExt(b.LoadAt(logical_rows_arg, lane, SsaType::U32()),
                       SsaType::I64())
              : (optional_rows != kInvalidSsaValue
                     ? b.ZExt(b.LoadAt(optional_rows, lane, SsaType::U32()),
                              SsaType::I64())
                     : lane);
      SsaValueId lane_dirty = bfalse;
      auto record = [&] {
        b.StoreAt(logical_rows_arg, cursor, b.Trunc(lane, SsaType::I32()),
                  alignof(uint32_t));
      };
      std::vector<SsaExprVal> passing;
      auto project = [&](SsaValueId* dirty_io, SsaValueId* err_io,
                         SsaValueId bit_off,
                         std::vector<SsaValueId>& nw_io) -> SsaValueId {
        for (size_t i = 0; i < programs.size(); ++i) {
          const auto& out = bindings[i];
          const auto& program = *programs[i];
          const span<const uint8_t> needed = needed_of(
              i, (i == 0 && has_slice) ? slice_needed : span<const uint8_t>{});
          const span<const size_t> only_r = only_roots_of(
              i, (i == 0 && has_slice) ? slice_slots : span<const size_t>{});
          const auto values = senv.EvaluateScalar({
              .program = program,
              .cols = out.cols,
              .literals = out.literals,
              .derived = out.derived,
              .imm_str_globals = out.imm_str_globals,
              .hoisted_num_lits = out.hoisted_num_lits,
              .physical = physical,
              .cached = precomputed[i],
              .passing = passing,
              .sources = links.sources.empty()
                             ? span<const uint32_t>{}
                             : span<const uint32_t>{links.sources[i]},
              .arena_dirty = dirty_io,
              .err_io = err_io,
              .assume_nonnull = assume_nonnull,
              .opt = use_opt_facts ? &proj_opts[i] : nullptr,
              .blk_bm_words = blk_bm_words,
              .needed = needed,
              .only_roots = only_r,
              .lit_out_slot = defer_num_lits ? i : SIZE_MAX,
              .frame_idx = static_cast<uint32_t>(i + 1U),
          });
          auto store = [&](size_t id, size_t out_idx, size_t nw_pos) {
            const auto& dest = bindings[out_idx];
            const auto& result = values[id].value;
            SsaValueId store_val = result.bits;
            if (LambScalar::SliceInput(program.code[id].type)) {
              store_val =
                  b.Select(result.is_null, b.ConstNullPtr(0), result.bits);
            } else if (program.code[id].type == VT::kNumeric) {
              const SsaValueId live = senv.Bnot(result.is_null);
              const auto& d = values[id].dec;
              const SsaValueId v128 = d.i128_val != kInvalidSsaValue
                                          ? d.i128_val
                                          : b.ConstI(SsaType::I128(), 0);
              const SsaValueId sc64 =
                  d.scale_i64 != kInvalidSsaValue ? d.scale_i64 : z64;
              if (const auto od = decimal_output_at(out_idx);
                  od.layout == DecimalLayout::kDec64) {
                const SsaValueId mag = b.Abs(v128);
                const SsaValueId bad_mag =
                    b.ICmp(SsaCmpPred::kUGe, mag,
                           EmitConstI128(b, U64(kDecimal64MaxUnscaled) + 1ULL));
                EmitBailIf(
                    b,
                    senv.Band(live, senv.Bor(b.ICmp(SsaCmpPred::kNe, sc64,
                                                    b.ConstI64(od.scale)),
                                             bad_mag)),
                    bail_ret);
                store_val = b.Select(live, b.Trunc(v128, SsaType::I64()), z64);
              } else {
                const SsaValueId stored =
                    d.arena_ptr != kInvalidSsaValue
                        ? b.Select(live, d.arena_ptr, b.ConstNullPtr(arena_a))
                        : EmitIfElse1(
                              b, live, "numeric_out", SsaType::Ptr(arena_a),
                              [&] {
                                const auto [lo, hi] = EmitUnpackI128(b, v128);
                                return senv.CallStoreNumericParts(hi, lo, sc64);
                              },
                              [&] { return b.ConstNullPtr(arena_a); });
                EmitBailIf(b, senv.Band(live, b.IsNullPtr(stored)), bail_ret);
                store_val = stored;
              }
            }
            b.StoreAt(get_out_values(dest), cursor, store_val);
            if (eff_carry_nw) {
              nw_io[nw_pos] =
                  append_null_bit(nw_io[nw_pos], result.is_null, bit_off);
            }
          };
          for_each_active_root(i, only_r, store);
        }
        if (eff_filter) record();
        return eff_filter ? b.Add(cursor, one64, SsaCheckMode::kNuw) : cursor;
      };

      if (!eff_filter) {
        SsaValueId lane_err = bfalse;
        const SsaValueId bit_off =
            !eff_carry_nw
                ? kInvalidSsaValue
                : (blk_base != kInvalidSsaValue ? b.Sub(lane, blk_base)
                                                : b.And(lane, b.ConstI64(63)));
        std::vector<SsaValueId> next_nw = cur_nw;
        (void)project(reuse ? &lane_dirty : nullptr,
                      sink_errors ? &lane_err : nullptr, bit_off, next_nw);
        if (eff_flat_flush) {
          flush_pending_if_full(lane, bit_off, next_nw, slice_slots);
        }
        emit_finish_lane(b, senv, lane_dirty);
        std::vector<SsaValueId> ret;
        ret.reserve(eff_nw_base + body_nw_count);
        if (sink_errors) ret.push_back(senv.Bor(err_acc, lane_err));
        for (SsaValueId w : next_nw) ret.push_back(w);
        return ret;
      }

      SsaValueId filter_err = bfalse;
      passing = senv.EvaluateScalar({
          .program = *filter,
          .cols = filter_cols,
          .literals = filter_literals,
          .derived = filter_derived,
          .imm_str_globals = filter_imm_str_globals,
          .hoisted_num_lits = filter_hoisted_num_lits,
          .physical = physical,
          .cached = filter_cache,
          .arena_dirty = reuse ? &lane_dirty : nullptr,
          .err_io = sink_errors ? &filter_err : nullptr,
          .assume_nonnull = assume_nonnull,
          .opt = use_opt_facts ? &filter_opt : nullptr,
          .frame_idx = 0U,
      });
      const auto& test = passing.back().value;
      SsaValueId keep =
          invariant_filter ? btrue
                           : senv.Band(senv.Bnot(test.is_null),
                                       b.ICmp(SsaCmpPred::kNe, test.bits, z64));
      if (!eff_proj) {
        record();
        emit_finish_lane(b, senv, lane_dirty);
        const SsaValueId next_cursor =
            b.Add(cursor, b.ZExt(keep, SsaType::I64()), SsaCheckMode::kNuw);
        if (sink_errors) return {next_cursor, senv.Bor(err_acc, filter_err)};
        return {next_cursor};
      }
      if (sink_errors) keep = senv.Band(senv.Bnot(filter_err), keep);
      std::vector<SsaType> ktys{SsaType::I64()};
      if (sink_errors) ktys.push_back(SsaType::Bool());
      if (reuse) ktys.push_back(SsaType::Bool());
      ktys.insert(ktys.end(), body_nw_count, SsaType::I64());
      auto ih = b.BeginIf("keep", keep, ktys);
      SsaValueId proj_dirty = lane_dirty;
      SsaValueId proj_err = bfalse;
      const SsaValueId bo = b.And(cursor, b.ConstI64(63));
      std::vector<SsaValueId> kept_nw = cur_nw;
      const SsaValueId kept_cursor =
          project(reuse ? &proj_dirty : nullptr,
                  sink_errors ? &proj_err : nullptr, bo, kept_nw);
      flush_pending_if_full(cursor, bo, kept_nw);
      std::vector<SsaValueId> ty_y{kept_cursor};
      if (sink_errors) ty_y.push_back(proj_err);
      if (reuse) ty_y.push_back(proj_dirty);
      ty_y.insert(ty_y.end(), kept_nw.begin(), kept_nw.end());
      b.BeginElse(ih, ty_y);
      std::vector<SsaValueId> fy_y{cursor};
      if (sink_errors) fy_y.push_back(bfalse);
      if (reuse) fy_y.push_back(lane_dirty);
      fy_y.insert(fy_y.end(), cur_nw.begin(), cur_nw.end());
      const auto merged = b.EndIf(ih, fy_y);
      size_t mi = 0;
      const SsaValueId next_cursor = merged[mi++];
      const SsaValueId taken_err = sink_errors ? merged[mi++] : bfalse;
      const SsaValueId merged_dirty = reuse ? merged[mi++] : lane_dirty;
      const SsaValueId merged_err =
          sink_errors ? senv.Bor(err_acc, senv.Bor(filter_err, taken_err))
                      : kInvalidSsaValue;
      if (reuse) emit_finish_lane(b, senv, merged_dirty);
      std::vector<SsaValueId> ret;
      ret.reserve(nw_base + body_nw_count);
      ret.push_back(next_cursor);
      if (sink_errors) ret.push_back(merged_err);
      for (size_t k = 0; k < body_nw_count; ++k) ret.push_back(merged[mi + k]);
      return ret;
    };

    std::vector<SsaValueId> inits;
    if (filter) inits.push_back(z64);
    if (sink_errors) inits.push_back(bfalse);
    std::vector<SsaValueId> end;

    if (strip_mine_nw) {
      auto load_blk_bm_words = [&](SsaValueId wi) {
        std::vector<std::pair<SsaValueId, SsaValueId>> words;
        if (assume_nonnull) return words;
        words.reserve(unique_bitmaps.size());
        for (SsaValueId bm : unique_bitmaps) {
          const SsaValueId w = EmitIfElse1(
              b, b.IsNullPtr(bm), "bm.w", SsaType::I64(), [&] { return z64; },
              [&] { return b.LoadAt(bm, wi, SsaType::I64()); });
          words.emplace_back(bm, w);
        }
        return words;
      };
      auto run_nw_chunk = [&](SsaValueId b_row, SsaValueId e_row, SsaValueId wi,
                              SsaValueId err_in, const std::string& ctag,
                              bool no_unroll) -> std::vector<SsaValueId> {
        const auto bm_words = load_blk_bm_words(wi);
        std::vector<SsaValueId> c_inits;
        c_inits.reserve(nw_base + nw_count);
        if (sink_errors) c_inits.push_back(err_in);
        c_inits.insert(c_inits.end(), nw_count, z64);
        auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, ctag, b_row, e_row,
                              c_inits, 1, 0, 0, /*nuw_step=*/true, no_unroll);
        const auto nxt =
            emit_body_step(lp.iv, lp.carried, b_row, bm_words, {}, {}, 0);
        const auto c_end = b.EndLoop(lp, nxt);
        for (size_t k = 0; k < nw_count; ++k) {
          store_null_word(c_end[nw_base + k], bindings[active_out_slots[k]],
                          wi);
        }
        return c_end;
      };
      const SsaValueId full_end =
          b.And(count_arg, b.ConstI64(std::bit_cast<int64_t>(~uint64_t{63})));
      auto wlp = b.BeginLoop(SsaRegionKind::kLoopWord64, loop_tag + ".w64", z64,
                             full_end, inits, 1, 0, 0, /*nuw_step=*/true);
      const SsaValueId wi = b.LShr(wlp.iv, b.ConstI64(6));
      const auto c_end = run_nw_chunk(
          wlp.iv, b.Add(wlp.iv, b.ConstI64(64), SsaCheckMode::kNuw), wi,
          sink_errors ? wlp.carried[0] : kInvalidSsaValue, loop_tag, false);
      const auto full_res =
          b.EndLoop(wlp, sink_errors ? span<const SsaValueId>(&c_end[0], 1)
                                     : span<const SsaValueId>{});
      const SsaValueId tail_cond =
          b.ICmp(SsaCmpPred::kULt, full_end, count_arg);
      if (sink_errors) {
        end = {EmitIfElse1(
            b, tail_cond, loop_tag + ".tail", SsaType::Bool(),
            [&] {
              return run_nw_chunk(full_end, count_arg,
                                  b.LShr(full_end, b.ConstI64(6)), full_res[0],
                                  loop_tag + ".t", true)[0];
            },
            [&] { return full_res[0]; })};
      } else {
        EmitIfThen(b, tail_cond, loop_tag + ".tail", [&] {
          (void)run_nw_chunk(full_end, count_arg,
                             b.LShr(full_end, b.ConstI64(6)), kInvalidSsaValue,
                             loop_tag + ".t", true);
        });
      }
    } else {
      auto emit_l19_proj = [&](SsaValueId total_rows, int split_pass,
                               const std::string& tag) -> bool {
        std::vector<MultiRootProjGroup> mr_groups = BuildMultiRootProjGroups(
            *programs[0], &proj_opts[0], /*has_input_bms=*/!assume_nonnull,
            /*carry_out_nulls=*/carry_nw, active_root_mask);
        std::vector<IsomorphicRoots> shared;
        if (any_call && !filter && split_pass == 0) {
          std::vector<MultiRootProjGroup> cut = mr_groups;
          if (cut.empty()) {
            cut = BuildMultiRootProjGroups(
                *programs[0], &proj_opts[0], /*has_input_bms=*/!assume_nonnull,
                /*carry_out_nulls=*/carry_nw, active_root_mask,
                /*gpr_budget=*/0U);
            if (std::ranges::any_of(
                    cut, [](const auto& g) { return g.roots.size() != 1U; })) {
              cut.clear();
            }
          }
          std::vector<size_t> roots;
          for (const auto& g : cut) {
            roots.insert(roots.end(), g.roots.begin(), g.roots.end());
          }
          shared = GroupIsomorphicRoots(*programs[0], proj_opts[0], roots);
          if (!shared.empty()) mr_groups = std::move(cut);
        }
        if (split_pass == 0 && shared.empty() &&
            programs[0]->outputs.size() < 4U) {
          return false;
        }
        auto is_shared = [&](size_t ri) {
          return std::ranges::any_of(shared, [&](const auto& c) {
            return std::ranges::find(c.roots, ri) != c.roots.end();
          });
        };
        if ((carry_nw || !shared.empty()) && !mr_groups.empty()) {
          const LambScalar& p0 = *programs[0];
          std::vector<MultiRootProjGroup> single_groups;
          for (const auto& orig : mr_groups) {
            for (const size_t ri : orig.roots) {
              if (is_shared(ri)) continue;
              MultiRootProjGroup g;
              g.roots.push_back(ri);
              const uint32_t rid = p0.outputs[ri];
              (void)CollectInstCone(p0, span<const uint32_t>(&rid, 1), false,
                                    &g.needed);
              single_groups.push_back(std::move(g));
            }
          }
          mr_groups = std::move(single_groups);
        }
        if (mr_groups.empty() && shared.empty()) return false;
        const size_t slice_nw_base = sink_errors ? 1U : 0U;
        const bool flush_tail = flat_flush_nw || (carry_nw && split_pass == 2);

        auto run_slices =
            [&](SsaValueId lo, SsaValueId hi, SsaValueId cur_err,
                span<const MultiRootProjGroup> groups) -> SsaValueId {
          for (const auto& grp : groups) {
            std::vector<SsaValueId> s_inits;
            if (sink_errors) s_inits.push_back(cur_err);
            if (carry_nw) s_inits.insert(s_inits.end(), grp.roots.size(), z64);
            auto slp = b.BeginLoop(SsaRegionKind::kLoopVec, tag, lo, hi,
                                   s_inits, 1, 0, 0, /*nuw_step=*/true, false);
            const auto nxt =
                emit_body_step(slp.iv, slp.carried, kInvalidSsaValue, {},
                               grp.roots, grp.needed, split_pass);
            const auto s_end = b.EndLoop(slp, nxt);
            if (sink_errors) cur_err = s_end[0];
            if (flush_tail) {
              flush_pending_tail(
                  hi, span<const SsaValueId>(s_end).subspan(slice_nw_base),
                  grp.roots);
            }
          }
          return cur_err;
        };

        auto emit_shared = [&](const IsomorphicRoots& c) {
          const LambScalar& prog = *programs[0];
          const size_t rep = c.roots[0];
          const bool has_frame_lits = bindings[0].literals != kInvalidSsaValue;
          auto header_word = [&](uint32_t slot) -> std::optional<uint64_t> {
            for (const auto& inst : prog.code) {
              if (inst.kind == LK::kDerivedFrame && inst.rhs == slot &&
                  inst.GetDerivedKind() == DK::kSliceHeader8) {
                return prog.DerivedWordOffset(inst.lhs);
              }
            }
            return std::nullopt;
          };
          std::vector<uint64_t> words;
          for (size_t k = 0; k < c.roots.size(); ++k) {
            words.push_back(4U * c.roots[k]);
            for (const auto& [from, to] : c.leaves[k].inputs) {
              words.push_back(uint64_t{2} * to);
            }
            for (const auto& [from, to] : c.leaves[k].literals) {
              words.push_back(to);
              words.push_back(header_word(to).value_or(0U));
            }
          }
          const size_t stride = words.size() / c.roots.size();
          auto shared_word = [&](size_t j) {
            for (size_t k = 1; k < c.roots.size(); ++k) {
              if (words[k * stride + j] != words[j]) return false;
            }
            return true;
          };
          auto varies = [&](size_t lo, size_t hi) {
            for (size_t j = lo; j < hi; ++j) {
              if (!shared_word(j)) return true;
            }
            return false;
          };
          constexpr size_t kMaxRegArgs = 6U;
          const size_t cols_end = 1U + c.leaves[0].inputs.size();
          const bool literal_words = varies(cols_end, stride);
          const size_t fixed_args = 3U + size_t{has_frame_lits};
          const bool pass_cols =
              varies(1U, cols_end) &&
              fixed_args + size_t{literal_words} + cols_end - 1U <= kMaxRegArgs;
          const bool pass_words =
              literal_words || (!pass_cols && varies(1U, cols_end));

          // Build internal helper `tinylamb_scalar_stage_slice` with C CC.
          LambSsaBuilder sb("tinylamb_scalar_stage_slice", SsaType::I64(),
                            "tinylamb.stage");
          sb.Program().is_internal = true;
          sb.Program().no_inline = true;
          sb.Program().use_c_cc = true;
          const uint8_t s_in = sb.AddAliasDomain("in", /*readonly=*/true);
          const uint8_t s_ov =
              sb.AddAliasDomain("out.val." + std::to_string(rep));
          const uint8_t s_on =
              sb.AddAliasDomain("out.null." + std::to_string(rep));
          const uint8_t s_ar = sb.AddAliasDomain("arena");
          sb.Program().out_alias_ids = {s_ov, s_on};
          sb.Program().arena_alias_id = s_ar;

          const SsaValueId s_out_desc = sb.AddParam(SsaParam{
              .type = SsaType::Ptr(s_in), .readonly = true, .nocapture = true});
          const SsaValueId s_rows =
              sb.AddParam(SsaParam{.type = SsaType::I64()});
          const SsaValueId s_arena = sb.AddParam(SsaParam{
              .type = SsaType::Ptr(s_ar), .noalias = true, .nocapture = true});
          const SsaValueId s_lits =
              has_frame_lits ? sb.AddParam(SsaParam{.type = SsaType::Ptr(s_in),
                                                    .readonly = true,
                                                    .nocapture = true})
                             : kInvalidSsaValue;
          const SsaValueId s_words =
              pass_words ? sb.AddParam(SsaParam{.type = SsaType::Ptr(s_in),
                                                .readonly = true,
                                                .nocapture = true})
                         : kInvalidSsaValue;
          std::vector<SsaValueId> s_col_params;
          if (pass_cols) {
            for (size_t j = 1; j < cols_end; ++j) {
              s_col_params.push_back(
                  sb.AddParam(SsaParam{.type = SsaType::Ptr(s_in),
                                       .readonly = true,
                                       .nocapture = true}));
            }
          } else if (cols_end > 1U) {
            s_col_params.push_back(
                sb.AddParam(SsaParam{.type = SsaType::Ptr(s_in),
                                     .readonly = true,
                                     .nocapture = true}));
          }

          const SsaValueId sz64 = sb.ConstI64(0);
          const SsaValueId sone64 = sb.ConstI64(1);
          const SsaValueId sbfalse = sb.ConstBool(false);
          SsaExprEnv renv{sb};
          renv.in_alias = s_in;
          renv.arena_alias = s_ar;
          renv.arena_val = s_arena;
          renv.outer_outputs = s_out_desc;
          renv.bail_ret = sz64;
          renv.deopt_ret = sz64;
          renv.derived_err_free = derived_err_free;
          renv.dm_normal_only = dm_normal_only;
          renv.defer_div_magic = senv.defer_div_magic;
          renv.defer_num_lits = false;
          renv.inline_like_desc = senv.inline_like_desc;
          renv.inline_str_cmp = senv.inline_str_cmp;
          renv.inline_lit_str_eq = senv.inline_lit_str_eq;
          renv.in_shared_slice = true;
          renv.is_single_hot = is_single_hot;
          renv.is_single_warm = is_single_warm;
          renv.use_opt_facts = use_opt_facts;
          renv.total_in_sets = total_in_sets;

          auto s_word_at = [&](size_t j) -> SsaValueId {
            if (shared_word(j)) {
              return sb.ConstI64(std::bit_cast<int64_t>(words[j]));
            }
            return sb.LoadAt(s_words, sb.ConstI64(static_cast<int64_t>(j)),
                             SsaType::I64());
          };

          std::vector<uint8_t> s_needed;
          const uint32_t rep_rid = prog.outputs[rep];
          (void)CollectInstCone(prog, span<const uint32_t>(&rep_rid, 1), false,
                                &s_needed);

          std::vector<SsaInputBinding> s_cols(bindings[0].cols.size());
          for (size_t ci = 0; ci < s_cols.size(); ++ci) {
            s_cols[ci] = bindings[0].cols[ci];
            s_cols[ci].data = kInvalidSsaValue;
            s_cols[ci].bitmap = kInvalidSsaValue;
            s_cols[ci].inputs_base = kInvalidSsaValue;
          }
          size_t j = 1;
          for (const auto& [slot, unused] : c.leaves[0].inputs) {
            if (slot >= s_cols.size()) s_cols.resize(slot + 1U);
            auto& col = s_cols[slot];
            col.data = kInvalidSsaValue;
            col.bitmap = kInvalidSsaValue;
            col.inputs_base = pass_cols
                                  ? s_col_params[j - 1U]
                                  : sb.Gep(s_col_params[0], s_word_at(j), 8);
            col.col_idx = 0;
            col.out_slot = SIZE_MAX;
            ++j;
          }
          const auto s_imm = renv.InitImmStrGlobals(prog, s_needed);
          SsaDerivedMap s_derived =
              has_frame_lits ? renv.InitDerived(prog, s_lits) : SsaDerivedMap{};
          for (const auto& [slot, unused] : c.leaves[0].literals) {
            const SsaValueId bits =
                sb.LoadAt(s_lits, s_word_at(j), SsaType::I64());
            const bool is_slice = std::ranges::any_of(
                prog.code, [slot = slot](const LambScalar::Inst& inst) {
                  return inst.kind == LK::kFrameSlot && inst.lhs == slot &&
                         LambScalar::SliceInput(inst.type);
                });
            renv.literal_bits[slot] = is_slice ? sb.Gep(s_lits, bits, 8) : bits;
            if (header_word(slot)) {
              s_derived[LambScalar::DerivedUseKey(DK::kSliceHeader8, slot)] = {
                  .w0 = sb.Gep(s_lits, s_word_at(j + 1U), 8), .w1 = s_lits};
            }
            j += 2U;
          }
          const auto s_precomputed = renv.PrecomputeScalar(
              prog, s_lits, use_opt_facts ? &proj_opts[0] : nullptr, s_needed);

          std::vector<SsaValueId> slp_inits;
          if (sink_errors) slp_inits.push_back(sbfalse);
          if (carry_nw) slp_inits.push_back(sz64);
          auto slp = sb.BeginLoop(SsaRegionKind::kLoopVec, tag, sz64, s_rows,
                                  slp_inits, 1, 0, 0, /*nuw_step=*/true, false);
          const SsaValueId slane = slp.iv;
          const SsaValueId serr_in =
              sink_errors ? slp.carried[0] : kInvalidSsaValue;
          SsaValueId snw =
              carry_nw ? slp.carried[sink_errors ? 1U : 0U] : kInvalidSsaValue;
          SsaValueId sdirty = sbfalse;
          SsaValueId slane_err = sbfalse;
          const size_t rep_arr[1] = {rep};
          const auto svals = renv.EvaluateScalar({
              .program = prog,
              .cols = s_cols,
              .literals = s_lits,
              .derived = s_derived,
              .imm_str_globals = s_imm,
              .physical = slane,
              .cached = s_precomputed,
              .arena_dirty = reuse ? &sdirty : nullptr,
              .err_io = sink_errors ? &slane_err : nullptr,
              .assume_nonnull = assume_nonnull,
              .opt = use_opt_facts ? &proj_opts[0] : nullptr,
              .needed = s_needed,
              .only_roots = rep_arr,
          });
          const auto& sres = svals[rep_rid].value;
          const SsaValueId sstore_v =
              LambScalar::SliceInput(prog.code[rep_rid].type)
                  ? sb.Select(sres.is_null, sb.ConstNullPtr(0), sres.bits)
                  : sres.bits;
          const SsaValueId sout_v =
              sb.LoadAt(s_out_desc, sb.ConstI64(2), SsaType::Ptr(s_ov));
          sb.StoreAt(sout_v, slane, sstore_v);
          if (carry_nw) {
            if (!IsConstFalse(sb.Program(), sres.is_null)) {
              snw = sb.Or(sb.LShr(snw, sone64),
                          sb.Shl(sb.ZExt(sres.is_null, SsaType::I64()),
                                 sb.ConstI64(63)));
            }
            const SsaValueId snext = sb.Add(slane, sone64, SsaCheckMode::kNuw);
            const SsaValueId do_fl = renv.Bor(
                sb.ICmp(SsaCmpPred::kEq, sb.And(snext, sb.ConstI64(63)), sz64),
                sb.ICmp(SsaCmpPred::kUGe, snext, s_rows));
            snw = EmitIfElse1(
                sb, do_fl, "nw.flush", SsaType::I64(),
                [&] {
                  const SsaValueId swi = sb.LShr(slane, sb.ConstI64(6));
                  const SsaValueId aligned =
                      sb.LShr(snw, sb.And(sb.Not(slane), sb.ConstI64(63)));
                  const SsaValueId sout_n =
                      sb.LoadAt(s_out_desc, sb.ConstI64(3), SsaType::Ptr(s_on));
                  sb.StoreAt(sout_n, swi, aligned, alignof(uint64_t));
                  return sz64;
                },
                [&] { return snw; }, SsaBranchHint::kUnlikely);
          }
          emit_finish_lane(sb, renv, sdirty);
          std::vector<SsaValueId> snxt;
          if (sink_errors) snxt.push_back(renv.Bor(serr_in, slane_err));
          if (carry_nw) snxt.push_back(snw);
          const auto slp_end = sb.EndLoop(slp, snxt);
          sb.Return(sink_errors ? sb.Select(slp_end[0], sz64, s_rows) : s_rows);

          const uint32_t slice_fn_id = b.AddHelper(std::move(sb).Finish());
          const uint32_t tbl_id = b.AddConstTable64("l19.roots", words, in_a);
          const SsaValueId tbl_ptr = b.ConstTablePtr(tbl_id, in_a);
          const SsaValueId columns_arr =
              cols_end > 1U ? b.Load(outputs_arg, SsaType::Ptr(in_a))
                            : kInvalidSsaValue;

          auto ilp = b.BeginLoop(
              SsaRegionKind::kLoopVec, tag + ".iso", z64,
              b.ConstI64(static_cast<int64_t>(c.roots.size())), {}, 1, 0, 0,
              /*nuw_step=*/true, /*disable_vec_unroll=*/true);
          const SsaValueId row =
              b.Gep(tbl_ptr,
                    b.Mul(ilp.iv, b.ConstI64(static_cast<int64_t>(stride))), 8);
          auto rword = [&](size_t idx) {
            return b.LoadAt(row, b.ConstI64(static_cast<int64_t>(idx)),
                            SsaType::I64());
          };
          std::vector<SsaValueId> cargs{b.Gep(outputs_arg, rword(0), 8),
                                        total_rows, arena_val};
          if (has_frame_lits) cargs.push_back(bindings[0].literals);
          if (pass_words) cargs.push_back(row);
          if (pass_cols) {
            for (size_t jj = 1; jj < cols_end; ++jj) {
              cargs.push_back(b.Gep(columns_arr, rword(jj), 8));
            }
          } else if (columns_arr != kInvalidSsaValue) {
            cargs.push_back(columns_arr);
          }
          const SsaValueId done =
              b.CallInternal(slice_fn_id, cargs, SsaType::I64(), false);
          EmitBailIf(b, b.ICmp(SsaCmpPred::kNe, done, total_rows), bail_ret);
          (void)b.EndLoop(ilp, {});
        };

        for (const IsomorphicRoots& c : shared) emit_shared(c);
        if (mr_groups.empty()) return true;
        if (split_pass == 2) {
          const SsaValueId final_err =
              run_slices(z64, total_rows,
                         sink_errors ? bfalse : kInvalidSsaValue, mr_groups);
          if (sink_errors) EmitBailIf(b, final_err, bail_ret);
          return true;
        }
        std::vector<SsaValueId> tile_inits;
        if (sink_errors) tile_inits.push_back(bfalse);
        auto tlp = b.BeginLoop(SsaRegionKind::kLoopTile, tag + ".l19", z64,
                               total_rows, tile_inits, 1, 256U, 0,
                               /*nuw_step=*/true);
        const SsaValueId t_next =
            b.Add(tlp.iv, b.ConstI64(256), SsaCheckMode::kNuw);
        const SsaValueId t1 = b.Select(
            b.ICmp(SsaCmpPred::kULt, t_next, total_rows), t_next, total_rows);
        const SsaValueId cerr = run_slices(
            tlp.iv, t1, sink_errors ? tlp.carried[0] : kInvalidSsaValue,
            mr_groups);
        const auto tend =
            b.EndLoop(tlp, sink_errors ? span<const SsaValueId>(&cerr, 1)
                                       : span<const SsaValueId>{});
        if (sink_errors) EmitBailIf(b, tend[0], bail_ret);
        return true;
      };

      if (!filter && is_dense && !is_escape_region && use_opt_facts &&
          programs.size() == 1U &&
          programs[0]->outputs.size() >= (any_call ? 3U : 4U)) {
        if (emit_l19_proj(count_arg, /*split_pass=*/0, loop_tag)) {
          b.Return(count_arg);
          return;
        }
        for (size_t k = 0; k < nw_count; ++k) inits.push_back(z64);
        auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, loop_tag, z64, count_arg,
                              inits, 1, 0, 0, /*nuw_step=*/true, false);
        const auto nxt =
            emit_body_step(lp.iv, lp.carried, kInvalidSsaValue, {}, {}, {}, 0);
        end = b.EndLoop(lp, nxt);
      } else if (filter && is_dense && !is_escape_region && !invariant_filter &&
                 !programs.empty() && active_out_slots.size() >= 3U &&
                 use_opt_facts && !reuse && !filter->NeedsArena() &&
                 std::ranges::all_of(
                     programs,
                     [](const LambScalar* p) { return !p->NeedsArena(); }) &&
                 std::ranges::all_of(links.sources, [](const auto& v) {
                   return std::ranges::all_of(
                       v, [](uint32_t s) { return s == 0U; });
                 })) {
        std::vector<SsaValueId> f_inits{z64};
        if (sink_errors) f_inits.push_back(bfalse);
        auto flp =
            b.BeginLoop(SsaRegionKind::kLoopVec, loop_tag + ".flt", z64,
                        count_arg, f_inits, 1, 0, 0, /*nuw_step=*/true, false);
        const auto fnxt = emit_body_step(flp.iv, flp.carried, kInvalidSsaValue,
                                         {}, {}, {}, /*split_pass=*/1);
        const auto f_end = b.EndLoop(flp, fnxt);
        const SsaValueId out_count = f_end[0];
        if (sink_errors) EmitBailIf(b, f_end[1], bail_ret);
        EmitIfThen(
            b, b.ICmp(SsaCmpPred::kNe, out_count, z64), loop_tag + ".has", [&] {
              if (programs.size() == 1U &&
                  emit_l19_proj(out_count, /*split_pass=*/2,
                                loop_tag + ".prj")) {
                return;
              }
              std::vector<SsaValueId> p_inits;
              if (sink_errors) p_inits.push_back(bfalse);
              if (carry_nw) p_inits.insert(p_inits.end(), nw_count, z64);
              auto plp = b.BeginLoop(SsaRegionKind::kLoopVec, loop_tag + ".prj",
                                     z64, out_count, p_inits, 1, 0, 0,
                                     /*nuw_step=*/true, false);
              const auto pnxt = emit_body_step(plp.iv, plp.carried,
                                               kInvalidSsaValue, {}, {}, {},
                                               /*split_pass=*/2);
              const auto p_end = b.EndLoop(plp, pnxt);
              if (sink_errors) EmitBailIf(b, p_end[0], bail_ret);
              if (carry_nw) {
                flush_pending_tail(out_count,
                                   span<const SsaValueId>(p_end).subspan(
                                       sink_errors ? 1U : 0U));
              }
            });
        b.Return(out_count);
        return;
      } else {
        for (size_t k = 0; k < nw_count; ++k) inits.push_back(z64);
        if (invariant_filter) {
          const auto& pass = filter_cache.back().value;
          const SsaValueId take = senv.Band(
              senv.Bnot(pass.is_null), b.ICmp(SsaCmpPred::kNe, pass.bits, z64));
          std::vector<SsaType> etys;
          etys.reserve(inits.size());
          for (SsaValueId v : inits) etys.push_back(b.Program().insts[v].type);
          auto ih = b.BeginIf(loop_tag + ".run", take, etys);
          auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, loop_tag, z64,
                                count_arg, inits, 1, 0, 0, /*nuw_step=*/true,
                                /*disable_vec_unroll=*/!is_dense);
          const auto nxt = emit_body_step(lp.iv, lp.carried, kInvalidSsaValue,
                                          {}, {}, {}, 0);
          const auto l_end = b.EndLoop(lp, nxt);
          b.BeginElse(ih, l_end, loop_tag + ".skip");
          end = b.EndIf(ih, inits);
        } else {
          auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, loop_tag, z64,
                                count_arg, inits, 1, 0, 0, /*nuw_step=*/true,
                                /*disable_vec_unroll=*/!is_dense);
          const auto nxt = emit_body_step(lp.iv, lp.carried, kInvalidSsaValue,
                                          {}, {}, {}, 0);
          end = b.EndLoop(lp, nxt);
        }
      }
    }

    const SsaValueId out_count = filter ? end[0] : count_arg;
    if (sink_errors) EmitBailIf(b, end[filter ? 1U : 0U], bail_ret);
    if (!elide_hot_nulls && ((filter && track_nw) || flat_flush_nw)) {
      flush_pending_tail(out_count,
                         span<const SsaValueId>(end).subspan(nw_base));
    }
    b.Return(out_count);
  };

  // ---- Explicit Fixed-Width SIMD Emitter (`simd_width >= 2`, dense) --------
  auto emit_simd_dense = [&] {
    const auto W = static_cast<uint8_t>(simd_width);
    const std::string_view tgt_feats =
        SharedOrcJitEngine::Global().TargetFeatures();
    const bool has_avx512f =
        tgt_feats.find("+avx512f") != std::string_view::npos;
    SsaVecExprEnv venv{.senv = senv,
                       .b = b,
                       .W = W,
                       .deopt_ret = deopt_ret,
                       .filter = filter,
                       .programs = programs,
                       .shape_specs = shape_specs};
    const SsaValueId v_zero = venv.Vi64(0);
    const SsaValueId v_false = venv.Vi1(false);

    const SsaSimdDecFrame filter_dec_frame =
        filter ? venv.BuildSimdDecFrame(*filter, filter_cols, filter_literals,
                                        filter_hoisted_num_lits)
               : SsaSimdDecFrame{};
    std::vector<SsaSimdDecFrame> proj_dec_frames(programs.size());
    for (size_t i = 0; i < programs.size(); ++i) {
      proj_dec_frames[i] = venv.BuildSimdDecFrame(
          *programs[i], bindings[i].cols, bindings[i].literals,
          bindings[i].hoisted_num_lits, needed_of(i), proj_out_decimals(i));
    }
    const SsaSimdSliceFrame filter_slice_frame =
        filter
            ? venv.BuildSimdSliceFrame(0U, *filter, filter_literals,
                                       filter_derived, filter_imm_str_globals)
            : SsaSimdSliceFrame{};
    std::vector<SsaSimdSliceFrame> proj_slice_frames(programs.size());
    for (size_t i = 0; i < programs.size(); ++i) {
      proj_slice_frames[i] = venv.BuildSimdSliceFrame(
          static_cast<uint32_t>(i + 1U), *programs[i], bindings[i].literals,
          bindings[i].derived, bindings[i].imm_str_globals, needed_of(i));
    }

    auto store_vec_lane = [&](const SsaVecLane& x, SsaValueId base,
                              SsaValueId idx,
                              uint32_t vec_align = alignof(int64_t)) {
      b.StoreAt(base, idx, x.v, vec_align);
    };
    auto append_vec_null = [&](SsaValueId cur_word, SsaValueId vnull,
                               SsaValueId off) -> SsaValueId {
      if (IsConstFalse(b.Program(), vnull)) return cur_word;
      return b.Or(cur_word, b.Shl(venv.PackMask(vnull), off));
    };
    auto make_row_vec = [&](SsaValueId lane_base) -> SsaValueId {
      return b.Iota(b.Trunc(lane_base, SsaType::I32()), SsaType::I32(W));
    };
    auto store_vec_rows = [&](SsaValueId cursor, SsaValueId lane_base) {
      b.StoreAt(logical_rows_arg, cursor, make_row_vec(lane_base),
                alignof(uint32_t));
    };
    auto emit_compress_rows = [&](SsaValueId cursor, SsaValueId lane_base,
                                  SsaValueId keep_v) -> SsaValueId {
      return b.CompressStore(logical_rows_arg, cursor, make_row_vec(lane_base),
                             keep_v, /*exact_bounds=*/false);
    };
    auto emit_compress_val = [&](const SsaVecLane& x, SsaValueId dst_base,
                                 SsaValueId cursor, SsaValueId keep_v) {
      (void)b.CompressStore(dst_base, cursor, venv.AsBitsV(x.v), keep_v,
                            /*exact_bounds=*/false);
    };
    auto compact_null_bits = [&](SsaValueId keep_bits,
                                 SsaValueId vnull) -> SsaValueId {
      if (IsConstFalse(b.Program(), vnull)) return z64;
      const SsaValueId null_bits = venv.PackMask(vnull);
      SsaValueId out = z64;
      SsaValueId pos = z64;
      for (uint8_t j = 0; j < W; ++j) {
        const SsaValueId kb =
            b.And(j == 0 ? keep_bits : b.LShr(keep_bits, b.ConstI64(j)), one64);
        const SsaValueId nb =
            b.And(j == 0 ? null_bits : b.LShr(null_bits, b.ConstI64(j)), one64);
        out = b.Or(out, b.Shl(b.And(nb, kb), pos));
        pos = b.Add(pos, kb);
      }
      return out;
    };
    auto append_compacted_nulls = [&](SsaValueId cur, SsaValueId k_cnt,
                                      SsaValueId keep_bits,
                                      const std::vector<SsaValueId>& vnulls,
                                      std::vector<SsaValueId>& pending) {
      if (pending.empty()) return;
      const SsaValueId wi = b.LShr(cur, b.ConstI64(6));
      const SsaValueId bo = b.And(cur, b.ConstI64(63));
      const SsaValueId sum = b.Add(bo, k_cnt, SsaCheckMode::kNuw);
      const SsaValueId crosses = b.ICmp(SsaCmpPred::kUGe, sum, b.ConstI64(64));
      const SsaValueId rsh = b.And(b.Sub(b.ConstI64(64), bo), b.ConstI64(63));
      const SsaValueId bo_zero = b.ICmp(SsaCmpPred::kEq, bo, z64);
      std::vector<SsaValueId> comps(pending.size(), z64);
      std::vector<SsaValueId> merged(pending.size(), z64);
      for (size_t o = 0; o < pending.size(); ++o) {
        comps[o] = compact_null_bits(keep_bits, vnulls[o]);
        merged[o] = b.Or(pending[o], b.Shl(comps[o], bo));
      }
      const std::vector<SsaType> rts(pending.size(), SsaType::I64());
      auto ih = b.BeginIf("s7.nfl", crosses, rts, SsaBranchHint::kUnlikely);
      std::vector<SsaValueId> rem(pending.size(), z64);
      for (size_t o = 0; o < pending.size(); ++o) {
        store_null_word(merged[o], bindings[active_out_slots[o]], wi);
        rem[o] = b.Select(bo_zero, z64, b.LShr(comps[o], rsh));
      }
      b.BeginElse(ih, rem);
      pending = b.EndIf(ih, merged);
    };

    auto project_scalar_one =
        [&](SsaValueId lane, SsaValueId cur_pos, bool assume_nn,
            SsaValueId bit_off, std::vector<SsaValueId>& nw_io) -> SsaValueId {
      SsaValueId lane_err = bfalse;
      for (size_t i = 0; i < programs.size(); ++i) {
        const auto& out = bindings[i];
        const auto& program = *programs[i];
        const span<const uint8_t> needed = needed_of(i);
        const span<const size_t> only_r = only_roots_of(i);
        const auto values = senv.EvaluateScalar({
            .program = program,
            .cols = out.cols,
            .literals = out.literals,
            .derived = out.derived,
            .imm_str_globals = out.imm_str_globals,
            .hoisted_num_lits = out.hoisted_num_lits,
            .physical = lane,
            .cached = precomputed[i],
            .err_io = &lane_err,
            .assume_nonnull = assume_nn,
            .opt = use_opt_facts ? &proj_opts[i] : nullptr,
            .needed = needed,
            .only_roots = only_r,
            .frame_idx = static_cast<uint32_t>(i + 1U),
        });
        auto st_one = [&](size_t id, size_t out_idx, size_t nw_pos) {
          const auto& dest = bindings[out_idx];
          const auto& res = values[id].value;
          b.StoreAt(dest.values, cur_pos, res.bits);
          if (!nw_io.empty()) {
            nw_io[nw_pos] =
                append_null_bit(nw_io[nw_pos], res.is_null, bit_off);
          }
        };
        for_each_active_root(i, only_r, st_one);
      }
      if (filter) {
        b.StoreAt(logical_rows_arg, cur_pos, b.Trunc(lane, SsaType::I32()),
                  alignof(uint32_t));
      }
      return lane_err;
    };

    auto emit_cttz_loop = [&](SsaValueId init_w, SsaValueId blk_base,
                              SsaValueId init_cur,
                              span<const SsaValueId> init_nw, bool all_nn)
        -> std::tuple<SsaValueId, SsaValueId, std::vector<SsaValueId>> {
      std::vector<SsaValueId> w_inits{init_w, init_cur, bfalse};
      w_inits.insert(w_inits.end(), init_nw.begin(), init_nw.end());
      auto wh = b.BeginWhile("l10.h", w_inits);
      const SsaValueId w_cur = wh.carried[0];
      const SsaValueId cur_pos = wh.carried[1];
      const SsaValueId err_cur = wh.carried[2];
      b.BreakIf(b.ICmp(SsaCmpPred::kEq, w_cur, z64), wh.carried);
      const SsaValueId lane =
          b.Add(blk_base, b.Cttz(w_cur, true), SsaCheckMode::kNuw);
      std::vector<SsaValueId> step_nw(wh.carried.begin() + 3, wh.carried.end());
      const SsaValueId bo = b.And(cur_pos, b.ConstI64(63));
      const SsaValueId step_err =
          project_scalar_one(lane, cur_pos, all_nn, bo, step_nw);
      flush_pending_if_full(cur_pos, bo, step_nw);
      std::vector<SsaValueId> nxt{b.Blsr(w_cur),
                                  b.Add(cur_pos, one64, SsaCheckMode::kNuw),
                                  senv.Bor(err_cur, step_err)};
      nxt.insert(nxt.end(), step_nw.begin(), step_nw.end());
      const auto done = b.EndLoop(wh, nxt);
      return {done[1], done[2],
              std::vector<SsaValueId>(done.begin() + 3, done.end())};
    };

    const bool simd_all_nn =
        is_single_hot || (!defer_simd_l19 && unique_bitmaps.empty());
    const bool elide_simd_nulls = is_single_hot && can_elide_proj_nulls();
    const size_t simd_out_count = active_out_slots.size();
    const size_t simd_nw_cnt = elide_simd_nulls ? 0U : simd_out_count;
    bool any_dec_deopt = filter_dec_frame.may_deopt_in_loop ||
                         filter_slice_frame.may_deopt_in_loop;
    bool any_proj_slice_deopt = false;
    const bool any_proj_dec64_out = std::ranges::any_of(
        decimal_outputs, [](const LambScalar::DecimalInput& d) {
          return d.layout == DecimalLayout::kDec64;
        });
    for (size_t i = 0; i < programs.size(); ++i) {
      any_dec_deopt |= proj_dec_frames[i].may_deopt_in_loop ||
                       proj_slice_frames[i].may_deopt_in_loop;
      any_proj_slice_deopt |= proj_slice_frames[i].may_deopt_in_loop;
    }
    bool all_frames_unchecked = use_opt_facts && !any_dec_deopt;
    if (filter) {
      all_frames_unchecked &= filter_opt.all_unchecked && !has_s8_derived &&
                              filter->num_derived == 0;
    }
    for (size_t i = 0; i < programs.size(); ++i) {
      if (i == 0 && restrict_proj0) {
        if (active_out_slots.empty()) continue;
        const auto& p = *programs[0];
        const auto meta0 = p.Analyze();
        bool cone_ok = true;
        for (size_t id = 0; id < p.code.size(); ++id) {
          if (active_proj0_needed[id] == 0U) continue;
          const auto& inst = p.code[id];
          if (inst.kind == LK::kDerivedFrame ||
              id >= proj_opts[0].facts.size() || meta0[id].HasFatal() ||
              (meta0[id].MayError() &&
               proj_opts[0].facts[id].unchecked == FS::kNone) ||
              (inst.kind == LK::kBinary && inst.type == VT::kDate &&
               proj_opts[0].facts[id].date_range_check_free == FS::kNone)) {
            cone_ok = false;
            break;
          }
        }
        all_frames_unchecked &= cone_ok;
      } else {
        all_frames_unchecked &=
            proj_opts[i].all_unchecked && programs[i]->num_derived == 0;
      }
    }

    const SsaValueId full_end =
        b.And(count_arg, b.ConstI64(std::bit_cast<int64_t>(~uint64_t{63})));
    const SsaSimdDecFrame* flt_dec_ptr =
        filter_dec_frame.has_numeric ? &filter_dec_frame : nullptr;
    auto proj_dec_ptr = [&](size_t i) -> const SsaSimdDecFrame* {
      return proj_dec_frames[i].has_numeric ? &proj_dec_frames[i] : nullptr;
    };
    const SsaSimdSliceFrame* flt_slice_ptr =
        filter_slice_frame.has_slice ? &filter_slice_frame : nullptr;
    auto proj_slice_ptr = [&](size_t i) -> const SsaSimdSliceFrame* {
      return proj_slice_frames[i].has_slice ? &proj_slice_frames[i] : nullptr;
    };

    const uint32_t full_vec_align = static_cast<uint32_t>(W) * sizeof(int64_t);
    auto collect_aligned_ptrs = [&](bool include_outputs,
                                    std::vector<SsaValueId>* out_ptrs) -> bool {
      if (full_vec_align <= alignof(int64_t)) return false;
      auto add_cols = [&](const LambScalar& p,
                          span<const SsaInputBinding> cols) -> bool {
        if (p.code.size() > 32U) return false;
        for (const auto& inst : p.code) {
          if (inst.kind != LK::kInput) continue;
          if (LambScalar::SliceInput(inst.type) || inst.type == VT::kNumeric) {
            return false;
          }
          if (inst.lhs >= cols.size() ||
              cols[inst.lhs].data == kInvalidSsaValue) {
            return false;
          }
          const SsaValueId d = cols[inst.lhs].data;
          if (std::ranges::find(*out_ptrs, d) == out_ptrs->end()) {
            out_ptrs->push_back(d);
          }
        }
        return true;
      };
      if (filter && !add_cols(*filter, filter_cols)) return false;
      if (include_outputs) {
        size_t total_insts = 0;
        for (size_t i = 0; i < programs.size(); ++i) {
          total_insts += programs[i]->code.size();
          if (total_insts > 32U || !add_cols(*programs[i], bindings[i].cols)) {
            return false;
          }
        }
        for (size_t k = 0; k < simd_out_count; ++k) {
          const size_t out_i = active_out_slots[k];
          if (bindings[out_i].values == kInvalidSsaValue) return false;
          const SsaValueId v = bindings[out_i].values;
          if (std::ranges::find(*out_ptrs, v) == out_ptrs->end()) {
            out_ptrs->push_back(v);
          }
        }
      }
      return !out_ptrs->empty() && out_ptrs->size() <= 8U;
    };
    auto build_aligned_cond = [&](span<const SsaValueId> ptrs) -> SsaValueId {
      SsaValueId acc = z64;
      for (SsaValueId p : ptrs) acc = b.Or(acc, b.PtrToInt(p));
      return b.ICmp(
          SsaCmpPred::kEq,
          b.And(acc, b.ConstI64(static_cast<int64_t>(full_vec_align - 1U))),
          z64);
    };

    struct LaneGroup {
      SsaValueId base{kInvalidSsaValue};
      SsaValueId off{kInvalidSsaValue};
      const SsaBmWords* bmw{nullptr};
      SsaValueId out{kInvalidSsaValue};
      uint32_t align{alignof(int64_t)};
      SsaValueId rows{kInvalidSsaValue};
      SsaValueId live{kInvalidSsaValue};
      SsaValueId keep{kInvalidSsaValue};
      span<const uint8_t> needed{};
      span<const size_t> roots{};
    };
    enum class LaneStore : uint8_t { kDense, kMasked, kCompress };
    struct FlowState {
      SsaValueId cursor{kInvalidSsaValue};
      SsaValueId err{kInvalidSsaValue};
      SsaValueId rep{kInvalidSsaValue};
      std::vector<SsaValueId> nw;
    };
    struct FlowShape {
      bool cursor{false};
      bool errors{true};
      size_t nulls{0};
    };
    const FlowState flow0{z64, v_false, v_false,
                          std::vector<SsaValueId>(simd_nw_cnt, z64)};
    auto pack_flow = [](const FlowShape& sh, const FlowState& fs) {
      std::vector<SsaValueId> out;
      out.reserve(3U + sh.nulls);
      if (sh.cursor) out.push_back(fs.cursor);
      if (sh.errors) {
        out.push_back(fs.err);
        out.push_back(fs.rep);
      }
      out.insert(out.end(), fs.nw.begin(),
                 fs.nw.begin() + static_cast<ptrdiff_t>(sh.nulls));
      return out;
    };
    auto flow_types = [&](const FlowShape& sh) {
      std::vector<SsaType> tys;
      tys.reserve(3U + sh.nulls);
      if (sh.cursor) tys.push_back(SsaType::I64());
      if (sh.errors) {
        tys.push_back(venv.V1());
        tys.push_back(venv.V1());
      }
      tys.insert(tys.end(), sh.nulls, SsaType::I64());
      return tys;
    };
    auto unpack_flow = [&](const FlowShape& sh,
                           span<const SsaValueId> vals) -> FlowState {
      FlowState fs = flow0;
      size_t k = 0;
      if (sh.cursor) fs.cursor = vals[k++];
      if (sh.errors) {
        fs.err = vals[k++];
        fs.rep = vals[k++];
      }
      fs.nw.resize(sh.nulls);
      for (SsaValueId& w : fs.nw) w = vals[k++];
      return fs;
    };

    const auto flt_root =
        filter ? static_cast<uint32_t>(filter->code.size() - 1U) : 0U;
    auto filter_lanes = [&](const LaneGroup& g, FlowState& fs,
                            span<const uint8_t> cone,
                            span<const uint32_t> conjuncts) -> SsaValueId {
      const auto vals = venv.EvaluateVec({
          .program = *filter,
          .cols = filter_cols,
          .literals = filter_literals,
          .derived = filter_derived,
          .bm_words = *g.bmw,
          .lane_base = g.base,
          .bit_off = g.off,
          .all_nn = simd_all_nn,
          .err_out = &fs.err,
          .replay_out = &fs.rep,
          .opt = use_opt_facts ? &filter_opt : nullptr,
          .needed = cone,
          .dec_frame = flt_dec_ptr,
          .slice_frame = flt_slice_ptr,
          .vec_align = g.align,
      });
      SsaValueId keep = kInvalidSsaValue;
      for (const uint32_t id : conjuncts) {
        const auto& t = vals[id].value;
        SsaValueId k =
            senv.Band(senv.Bnot(t.is_null),
                      b.ICmp(SsaCmpPred::kNe, venv.AsI64(t), v_zero));
        if (!all_frames_unchecked) {
          k = senv.Band(k, senv.Bnot(vals[id].failed));
        }
        keep = keep != kInvalidSsaValue ? senv.Band(keep, k) : k;
      }
      return keep;
    };

    auto project_lanes = [&](size_t i, const LaneGroup& g, LaneStore mode,
                             FlowState& fs, std::vector<SsaValueId>& vnulls) {
      const auto& out = bindings[i];
      const auto& prog = *programs[i];
      const span<const uint8_t> needed = needed_of(i, g.needed);
      const span<const size_t> roots = only_roots_of(i, g.roots);
      SsaValueId pe = v_false;
      SsaValueId pr = v_false;
      const auto vals = venv.EvaluateVec({
          .program = prog,
          .cols = out.cols,
          .literals = out.literals,
          .derived = out.derived,
          .bm_words = *g.bmw,
          .lane_base = g.base,
          .bit_off = g.off,
          .all_nn = simd_all_nn,
          .err_out = &pe,
          .replay_out = &pr,
          .opt = use_opt_facts ? &proj_opts[i] : nullptr,
          .needed = needed,
          .active_roots = roots,
          .dec_frame = proj_dec_ptr(i),
          .slice_frame = proj_slice_ptr(i),
          .vec_align = g.align,
          .gather_rows = g.rows,
          .gather_mask = g.rows != kInvalidSsaValue ? g.live : kInvalidSsaValue,
      });
      if (g.live != kInvalidSsaValue) {
        pe = b.Select(g.live, pe, v_false);
        pr = b.Select(g.live, pr, v_false);
      }
      fs.err = senv.Bor(fs.err, pe);
      fs.rep = senv.Bor(fs.rep, pr);
      auto store_root = [&](size_t id, size_t out_idx, size_t nw_pos) {
        const auto& x = vals[id].value;
        const auto& dst = bindings[out_idx];
        if (decimal_output_at(out_idx).layout == DecimalLayout::kDec64) {
          const SsaValueId xv = venv.AsI64(x);
          const SsaValueId mag = b.Abs(xv);
          const SsaValueId oob =
              b.ICmp(SsaCmpPred::kUGe, mag,
                     venv.Vi64(U64(kDecimal64MaxUnscaled) + 1ULL));
          SsaValueId act_nn = senv.Bnot(x.is_null);
          if (g.live != kInvalidSsaValue) act_nn = senv.Band(g.live, act_nn);
          fs.rep = senv.Bor(fs.rep, b.Select(act_nn, oob, v_false));
        }
        switch (mode) {
          case LaneStore::kDense:
            store_vec_lane(x, dst.values, g.out, g.align);
            break;
          case LaneStore::kMasked:
            b.MaskedStore(dst.values, g.out, venv.AsBitsV(x.v), g.live,
                          alignof(int64_t));
            break;
          case LaneStore::kCompress:
            emit_compress_val(x, dst.values, g.out, g.live);
            break;
        }
        if (nw_pos < vnulls.size()) vnulls[nw_pos] = x.is_null;
      };
      for_each_active_root(i, roots, store_root);
    };

    const size_t filter_off = filter ? 1U : 0U;
    const auto first_project = static_cast<uint32_t>(
        std::ranges::find(stage_ir.ops, StageProgram::OpKind::kProject,
                          &StageProgram::Op::kind) -
        stage_ir.ops.begin());
    const auto all_ops = static_cast<uint32_t>(stage_ir.ops.size());
    std::function<SsaValueId(const LaneGroup&, FlowState&)> filter_op =
        [&](const LaneGroup& g, FlowState& fs) {
          return filter_lanes(g, fs, {}, span<const uint32_t>(&flt_root, 1));
        };

    auto run_region = [&](uint32_t op_begin, uint32_t op_end, SsaValueId begin,
                          SsaValueId end, const FlowShape& shape,
                          const FlowState& in, std::string tag, LaneStore mode,
                          auto&& open, auto&& close) -> FlowState {
      auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, std::move(tag), begin, end,
                            pack_flow(shape, in), W, 0, 0, /*nuw_step=*/true,
                            /*disable_vec_unroll=*/true);
      FlowState fs = unpack_flow(shape, lp.carried);
      std::vector<SsaValueId> vnulls(shape.nulls, v_false);
      LaneGroup g = open(lp.iv, fs);
      for (uint32_t k = op_begin; k < op_end; ++k) {
        const auto& op = stage_ir.ops[k];
        if (op.kind == StageProgram::OpKind::kFilter) {
          g.keep = filter_op(g, fs);
        } else if (op.kind == StageProgram::OpKind::kProject) {
          project_lanes(op.scalar_id - filter_off, g, mode, fs, vnulls);
        }
      }
      close(g, fs, vnulls);
      return unpack_flow(shape, b.EndLoop(lp, pack_flow(shape, fs)));
    };

    auto for_words = [&](SsaValueId begin, SsaValueId end,
                         const FlowShape& shape, const FlowState& in,
                         std::string tag, auto&& body_fn) -> FlowState {
      auto lp = b.BeginLoop(SsaRegionKind::kLoopWord64, std::move(tag), begin,
                            end, pack_flow(shape, in), 1, 0, 0,
                            /*nuw_step=*/true);
      FlowState fs = unpack_flow(shape, lp.carried);
      const SsaValueId word_idx = b.LShr(lp.iv, b.ConstI64(6));
      body_fn(lp.iv, word_idx, fs);
      return unpack_flow(shape, b.EndLoop(lp, pack_flow(shape, fs)));
    };

    auto load_bm_words = [&](span<const SsaValueId> bms, SsaValueId word_idx) {
      SsaBmWords words;
      for (SsaValueId bm : bms)
        words.emplace(bm, venv.LoadBmWord(bm, word_idx));
      return words;
    };
    const SsaBmWords no_bm_words;
    auto flat_group = [&](uint32_t align) {
      return [&, align](SsaValueId lane, const FlowState&) {
        return LaneGroup{.base = lane,
                         .off = z64,
                         .bmw = &no_bm_words,
                         .out = lane,
                         .align = align};
      };
    };
    auto word_group = [&](SsaValueId blk, const SsaBmWords& words,
                          SsaValueId out_base) {
      return [&, blk, out_base](SsaValueId off, const FlowState&) {
        return LaneGroup{.base = b.Add(blk, off, SsaCheckMode::kNuw),
                         .off = off,
                         .bmw = &words,
                         .out = b.Add(out_base, off, SsaCheckMode::kNuw)};
      };
    };
    auto keep_rows = [&](const LaneGroup& g, FlowState& fs,
                         const std::vector<SsaValueId>&) {
      fs.cursor = emit_compress_rows(fs.cursor, g.base, g.keep);
    };
    auto dense_nulls = [&](const LaneGroup& g, FlowState& fs,
                           const std::vector<SsaValueId>& vnulls) {
      for (size_t k = 0; k < fs.nw.size(); ++k) {
        fs.nw[k] = append_vec_null(fs.nw[k], vnulls[k], g.off);
      }
    };

    auto version_on_align = [&](bool enable, span<const SsaValueId> ptrs,
                                const FlowShape& shape, const std::string& tag,
                                auto&& emit) -> FlowState {
      if (!enable) return emit(uint32_t{alignof(int64_t)}, tag);
      auto ih = b.BeginIf(tag + ".a64", build_aligned_cond(ptrs),
                          flow_types(shape), SsaBranchHint::kLikely);
      const FlowState al = emit(full_vec_align, tag);
      b.BeginElse(ih, pack_flow(shape, al), tag + ".u");
      const FlowState un = emit(uint32_t{alignof(int64_t)}, tag + ".u");
      return unpack_flow(shape, b.EndIf(ih, pack_flow(shape, un)));
    };

    const auto has_double_inst = [](const LambScalar* p) noexcept {
      return p != nullptr &&
             std::ranges::any_of(p->code, [](const LambScalar::Inst& ins) {
               return ins.type == VT::kDouble;
             });
    };
    const bool any_double_frame =
        has_double_inst(filter) ||
        std::ranges::any_of(programs, has_double_inst);
    const bool may_version_align =
        (all_frames_unchecked || any_double_frame) && !any_dec_deopt;
    const FlowShape err_shape{.errors = !all_frames_unchecked};
    FlowState body = flow0;

    if (filter && simd_out_count == 0U) {
      // S1/S2/S4: predicate cluster gating for pure commutable AND conjuncts.
      std::vector<uint32_t> s2_cheap_ids;
      std::vector<uint32_t> s2_heavy_ids;
      std::vector<uint8_t> s2_cheap_cone;
      std::vector<uint8_t> s2_heavy_cone;
      bool use_s2_cluster_gate = false;
      if (use_opt_facts && filter->outputs.empty() &&
          filter->code.size() >= 3U &&
          filter->code.back().kind == LK::kBinary &&
          filter->code.back().op == BO::kAnd &&
          filter->MaskOf(filter->code.size() - 1U) == LambScalar::kRootMask &&
          ChooseBranchStrategy(/*has_volatile_or_corr=*/false,
                               /*pure_and_light=*/false,
                               0.25) != BranchStrategy::kTrapFreeSelect) {
        const auto root = static_cast<uint32_t>(filter->code.size() - 1U);
        const auto ordered = PlanConjunctOrder(*filter, root);
        const auto clusters = PlanPredicateClusters(*filter, filter_opt);
        if (ordered.size() >= 2U && clusters.emit_empty_mask_check &&
            !clusters.cheap_simd_ids.empty() &&
            !clusters.gated_heavy_ids.empty()) {
          auto in_vec = [](const std::vector<uint32_t>& v,
                           uint32_t id) noexcept {
            return std::ranges::find(v, id) != v.end();
          };
          bool ok = true;
          for (const uint32_t id : ordered) {
            if (id >= filter_opt.facts.size() ||
                filter_opt.facts[id].error_state != ErrorState::kNever ||
                filter->code[id].type != VT::kInt64) {
              ok = false;
              break;
            }
            if (in_vec(clusters.cheap_simd_ids, id)) {
              s2_cheap_ids.push_back(id);
            } else if (in_vec(clusters.gated_heavy_ids, id)) {
              s2_heavy_ids.push_back(id);
            } else {
              ok = false;
              break;
            }
          }
          if (ok && !s2_cheap_ids.empty() && !s2_heavy_ids.empty() &&
              CollectInstCone(*filter, s2_cheap_ids, true, &s2_cheap_cone) &&
              CollectInstCone(*filter, s2_heavy_ids, true, &s2_heavy_cone)) {
            use_s2_cluster_gate = true;
          }
        }
      }
      if (use_s2_cluster_gate) {
        filter_op = [&](const LaneGroup& g, FlowState& fs) -> SsaValueId {
          const SsaValueId cheap_keep =
              filter_lanes(g, fs, s2_cheap_cone, s2_cheap_ids);
          const std::array<SsaType, 3> rts{venv.V1(), venv.V1(), venv.V1()};
          auto ih = b.BeginIf(
              "s2.heavy",
              b.ICmp(SsaCmpPred::kNe, venv.PackMask(cheap_keep), z64), rts);
          FlowState hs = flow0;
          const SsaValueId heavy_keep = senv.Band(
              cheap_keep, filter_lanes(g, hs, s2_heavy_cone, s2_heavy_ids));
          const std::array<SsaValueId, 3> ty{
              heavy_keep, senv.Bor(fs.err, senv.Band(hs.err, cheap_keep)),
              senv.Bor(fs.rep, senv.Band(hs.rep, cheap_keep))};
          b.BeginElse(ih, ty, "s2.skip");
          const std::array<SsaValueId, 3> fy{v_false, fs.err, fs.rep};
          const auto out = b.EndIf(ih, fy);
          fs.err = out[1];
          fs.rep = out[2];
          return out[0];
        };
      }

      FlowShape shape = err_shape;
      shape.cursor = true;
      if (simd_all_nn) {
        // C4: G2-driven wide narrow-lane SIMD filter (`<64/32/16 x i8>`,
        // `<32/16/8 x i16>`, `<16/8/4 x i32>`).
        uint8_t narrow_flt_bits = 0U;
        unsigned narrow_flt_w = 0U;
        if (all_frames_unchecked && !any_dec_deopt &&
            !filter_slice_frame.has_slice && !use_s2_cluster_gate &&
            use_opt_facts && filter_opt.all_unchecked &&
            filter->outputs.empty() && filter->num_inputs <= 4U &&
            filter->code.size() <= 24U) {
          uint8_t max_nb = 0U;
          bool narrow_ok = true;
          bool has_add_sub = false;
          for (const auto& ins : filter->code) {
            if (ins.kind == LK::kBinary &&
                (ins.op == BO::kAdd || ins.op == BO::kSubtract)) {
              has_add_sub = true;
              break;
            }
          }
          for (size_t id = 0; id < filter->code.size(); ++id) {
            const auto& ins = filter->code[id];
            if (ins.kind == LK::kMask) {
              if (ins.GetMaskOp() == LambScalar::MaskOp::kOnError) {
                narrow_ok = false;
                break;
              }
              continue;
            }
            if (ins.type != VT::kInt64 && ins.type != VT::kDate &&
                ins.type != VT::kTime) {
              narrow_ok = false;
              break;
            }
            bool op_ok = false;
            switch (ins.kind) {
              case LK::kImm:
              case LK::kFrameSlot:
              case LK::kInput:
              case LK::kInRange:
              case LK::kSelect:
                op_ok = true;
                break;
              case LK::kUnary:
                op_ok = (ins.unary != UO::kMinus);
                break;
              case LK::kBinary:
                op_ok =
                    (ins.op == BO::kEquals || ins.op == BO::kNotEquals ||
                     ins.op == BO::kLessThan || ins.op == BO::kLessThanEquals ||
                     ins.op == BO::kGreaterThan ||
                     ins.op == BO::kGreaterThanEquals || ins.op == BO::kAnd ||
                     ins.op == BO::kOr || ins.op == BO::kAdd ||
                     ins.op == BO::kSubtract);
                break;
              default:
                break;
            }
            if (!op_ok || id >= filter_opt.facts.size()) {
              narrow_ok = false;
              break;
            }
            if (ins.kind == LK::kFrameSlot && !has_add_sub) continue;
            const auto& ff = filter_opt.facts[id];
            if (ff.range_strength == FS::kNone || ff.narrow_signed_bits == 0U ||
                ff.narrow_signed_bits > 32U) {
              narrow_ok = false;
              break;
            }
            max_nb = std::max(max_nb, ff.narrow_signed_bits);
          }
          if (narrow_ok && max_nb > 0U) {
            const uint8_t eb = max_nb <= 8U ? 8U : (max_nb <= 16U ? 16U : 32U);
            const auto feats_n = TryGetHostTargetFeaturesLE();
            const unsigned wn =
                feats_n
                    ? SimdLaneWidthForBits(*feats_n, eb, PreferJitVectorWidth())
                    : 0U;
            if (wn > W && wn <= 64U) {
              narrow_flt_bits = eb;
              narrow_flt_w = wn;
            }
          }
        }
        SsaValueId flt_start = z64;
        SsaValueId flt_init_cur = z64;
        if (narrow_flt_bits > 0U && narrow_flt_w > W) {
          const auto nw = static_cast<uint8_t>(narrow_flt_w);
          const SsaScalarKind ek =
              narrow_flt_bits == 8U
                  ? SsaScalarKind::kI8
                  : (narrow_flt_bits == 16U ? SsaScalarKind::kI16
                                            : SsaScalarKind::kI32);
          const SsaLaneShape nshape{.width = nw, .elem = ek, .checked = false};
          const int64_t nmax = (int64_t{1} << (narrow_flt_bits - 1U)) - 1;
          SsaValueId can_narrow = btrue;
          std::vector<SsaValueId> lits(filter->num_frame_slots,
                                       kInvalidSsaValue);
          for (const auto& ins : filter->code) {
            if (ins.kind != LK::kFrameSlot ||
                lits[ins.lhs] != kInvalidSsaValue) {
              continue;
            }
            lits[ins.lhs] = b.LoadAt(filter_literals,
                                     b.ConstI64(static_cast<int64_t>(ins.lhs)),
                                     SsaType::I64());
            can_narrow = senv.Band(
                can_narrow,
                senv.Bnot(senv.EmitOutside(lits[ins.lhs], -nmax - 1, nmax)));
          }
          const SsaValueId n_end =
              b.Select(can_narrow,
                       b.And(full_end, b.ConstI64(std::bit_cast<int64_t>(
                                           ~U64(narrow_flt_w - 1U)))),
                       z64);
          std::vector<uint32_t> order(filter->code.size());
          std::iota(order.begin(), order.end(), uint32_t{0});
          const std::array<SsaValueId, 1> ninits{z64};
          auto nlp = b.BeginLoop(SsaRegionKind::kLoopVec, "simd.flt.nar", z64,
                                 n_end, ninits, nw, 0, 0, /*nuw_step=*/true,
                                 /*disable_vec_unroll=*/true);
          std::vector<SsaLaneVal> ninputs(filter->num_inputs);
          const SsaValueId nfalse = b.ConstBool(false, nw);
          for (size_t s = 0; s < filter->num_inputs; ++s) {
            if (s >= filter_cols.size() ||
                filter_cols[s].data == kInvalidSsaValue) {
              continue;
            }
            const SsaValueId raw = b.LoadAt(filter_cols[s].data, nlp.iv,
                                            SsaType::I64(nw), alignof(int64_t));
            ninputs[s] = {b.Trunc(raw, nshape.ElemType()), nfalse, false};
          }
          std::vector<SsaLaneVal> nvals;
          (void)EmitLambScalarToSsa(b, *filter, filter_opt, order, nshape,
                                    ninputs, lits, &nvals);
          const SsaValueId nkeep = b.ICmp(SsaCmpPred::kNe, nvals.back().bits,
                                          b.ConstI(nshape.ElemType(), 0));
          const SsaValueId ncur =
              EmitAppendRowsSsa(b, nkeep, nlp.iv, logical_rows_arg,
                                nlp.carried[0], nw, has_avx512f);
          const std::array<SsaValueId, 1> nnxt{ncur};
          flt_init_cur = b.EndLoop(nlp, nnxt)[0];
          flt_start = n_end;
        }
        std::vector<SsaValueId> align_ptrs;
        const bool do_align_spec =
            may_version_align && !filter_slice_frame.has_slice &&
            narrow_flt_bits == 0U &&
            collect_aligned_ptrs(/*include_outputs=*/false, &align_ptrs);
        FlowState start = flow0;
        start.cursor = flt_init_cur;
        body = version_on_align(
            do_align_spec, align_ptrs, shape, "simd.flt.hot",
            [&](uint32_t align, const std::string& tag) {
              return run_region(0, first_project, flt_start, full_end, shape,
                                start, tag, LaneStore::kDense,
                                flat_group(align), keep_rows);
            });
      } else {
        shape.errors = true;
        body = for_words(
            z64, full_end, shape, flow0, "simd.w64",
            [&](SsaValueId blk, SsaValueId word_idx, FlowState& fs) {
              const SsaBmWords words = load_bm_words(unique_bitmaps, word_idx);
              fs = run_region(0, first_project, z64, b.ConstI64(64), shape, fs,
                              "simd.flt.warm", LaneStore::kDense,
                              word_group(blk, words, z64), keep_rows);
            });
      }
    } else if (!filter) {
      const std::vector<MultiRootProjGroup>& mr_groups = simd_mr_groups;

      auto emit_slice = [&](const MultiRootProjGroup* grp, SsaValueId begin,
                            SsaValueId end, uint32_t align,
                            const std::string& tag) -> FlowState {
        FlowShape shape = err_shape;
        if (grp != nullptr) shape.errors = !grp->unchecked || any_dec_deopt;
        auto sliced = [&](auto open) {
          return [&, open](SsaValueId lane, const FlowState& fs) {
            LaneGroup g = open(lane, fs);
            if (grp != nullptr) {
              g.needed = grp->needed;
              g.roots = grp->roots;
            }
            return g;
          };
        };
        auto run_slice_body = [&]() -> FlowState {
          // Load only this slice's input and output pointers when L19 deferred
          // them out of `entry`, keeping live GPR count minimal across slices.
          struct DeferredSliceGuard {
            std::vector<ScalarOutBinding>& bvec;
            std::vector<uint32_t> cols_loaded;
            std::vector<size_t> outs_loaded;
            ~DeferredSliceGuard() {
              for (const uint32_t s : cols_loaded) {
                bvec[0].cols[s].data = kInvalidSsaValue;
                bvec[0].cols[s].bitmap = kInvalidSsaValue;
              }
              for (const size_t r : outs_loaded) {
                bvec[r].values = kInvalidSsaValue;
                bvec[r].nulls = kInvalidSsaValue;
              }
            }
          } slice_guard{bindings, {}, {}};
          if (defer_simd_l19 && grp != nullptr) {
            const SsaValueId in_base =
                b.LoadAt(outputs_arg, z64, SsaType::Ptr(in_a));
            for (const uint32_t slot : grp->in_slots) {
              if (slot >= bindings[0].cols.size()) continue;
              auto& col = bindings[0].cols[slot];
              if (col.data != kInvalidSsaValue) continue;
              col.data =
                  b.LoadAt(in_base, b.ConstI64(static_cast<int64_t>(slot * 2U)),
                           SsaType::Ptr(in_a));
              if (!hoist_nonnull_inputs) {
                col.bitmap = b.LoadAt(
                    in_base, b.ConstI64(static_cast<int64_t>(slot * 2U + 1U)),
                    SsaType::Ptr(in_a));
              }
              slice_guard.cols_loaded.push_back(slot);
            }
            for (const size_t r : grp->roots) {
              if (r >= bindings.size()) continue;
              bindings[r].values = b.LoadAt(
                  outputs_arg, b.ConstI64(static_cast<int64_t>(4U * r + 2U)),
                  SsaType::Ptr(val_alias[r]));
              bindings[r].nulls = b.LoadAt(
                  outputs_arg, b.ConstI64(static_cast<int64_t>(4U * r + 3U)),
                  SsaType::Ptr(null_alias[r]));
              slice_guard.outs_loaded.push_back(r);
            }
          }
          if (elide_simd_nulls) {
            return run_region(0, all_ops, begin, end, shape, flow0, tag,
                              LaneStore::kDense, sliced(flat_group(align)),
                              dense_nulls);
          }
          std::vector<SsaValueId> bms = unique_bitmaps;
          if (grp != nullptr) {
            bms.clear();
            for (const uint32_t slot : grp->in_slots) {
              const auto& cols = bindings[0].cols;
              const SsaValueId bm =
                  slot < cols.size() ? cols[slot].bitmap : kInvalidSsaValue;
              if (!simd_all_nn && bm != kInvalidSsaValue &&
                  std::ranges::find(bms, bm) == bms.end()) {
                bms.push_back(bm);
              }
            }
          }
          const span<const size_t> slots = grp != nullptr
                                               ? span<const size_t>(grp->roots)
                                               : active_out_slots;
          shape.errors = true;
          return for_words(
              begin, end, shape, flow0, "simd.w64",
              [&](SsaValueId blk, SsaValueId word_idx, FlowState& fs) {
                const SsaBmWords words = load_bm_words(bms, word_idx);
                FlowState in = fs;
                in.nw.assign(slots.size(), z64);
                const FlowState res = run_region(
                    0, all_ops, z64, b.ConstI64(64),
                    {.errors = true, .nulls = slots.size()}, in,
                    simd_all_nn ? "simd.hot" : "simd.warm", LaneStore::kDense,
                    sliced(word_group(blk, words, blk)), dense_nulls);
                for (size_t k = 0; k < slots.size(); ++k) {
                  store_null_word(res.nw[k], bindings[slots[k]], word_idx);
                }
                fs.err = res.err;
                fs.rep = res.rep;
              });
        };
        if (defer_simd_l19 && grp != nullptr) {
          // Guard with `begin < end` so LICM keeps each slice's pointer loads
          // inside the slice rather than hoisting all slices into `entry`.
          FlowShape ret_shape = shape;
          if (!elide_simd_nulls) ret_shape.errors = true;
          const auto def_vals = pack_flow(ret_shape, flow0);
          std::vector<SsaType> rts;
          rts.reserve(def_vals.size());
          for (const SsaValueId v : def_vals) {
            rts.push_back(b.Program().insts[v].type);
          }
          auto sl_if = b.BeginIf("simd.l19.s",
                                 b.ICmp(SsaCmpPred::kULt, begin, end), rts);
          const FlowState res = run_slice_body();
          b.BeginElse(sl_if, pack_flow(ret_shape, res));
          return unpack_flow(ret_shape, b.EndIf(sl_if, def_vals));
        }
        return run_slice_body();
      };

      if (!mr_groups.empty()) {
        // Only wrap vertical slices in an outer L1 tile loop when at least two
        // slices share an input column (L1 reuse). Completely disjoint slices
        // have zero cross-slice reuse, so running them sequentially over
        // [0, full_end) lets each slice's base pointers die before the next
        // slice loads its own (preventing outer-loop LSR pointer-IV spills).
        bool slices_share_input = false;
        if (mr_groups.size() >= 2U) {
          std::vector<uint32_t> seen_slots;
          for (const auto& grp : mr_groups) {
            for (const uint32_t s : grp.in_slots) {
              if (std::ranges::find(seen_slots, s) != seen_slots.end()) {
                slices_share_input = true;
                break;
              }
              seen_slots.push_back(s);
            }
            if (slices_share_input) break;
          }
        }
        if (slices_share_input) {
          const uint32_t l1_tile = std::min(region_plan.tile_rows, 256U);
          const FlowShape shape{
              .errors = !elide_simd_nulls || any_dec_deopt ||
                        !std::ranges::all_of(mr_groups,
                                             &MultiRootProjGroup::unchecked)};
          auto tlp = b.BeginLoop(SsaRegionKind::kLoopTile, "simd.l19.tile", z64,
                                 full_end, pack_flow(shape, flow0), 1, l1_tile,
                                 0, /*nuw_step=*/true);
          FlowState fs = unpack_flow(shape, tlp.carried);
          const SsaValueId t_next =
              b.Add(tlp.iv, b.ConstI64(l1_tile), SsaCheckMode::kNuw);
          const SsaValueId t_end = b.Select(
              b.ICmp(SsaCmpPred::kULt, t_next, full_end), t_next, full_end);
          for (const auto& grp : mr_groups) {
            const FlowState r =
                emit_slice(&grp, tlp.iv, t_end, alignof(int64_t), "simd.hot");
            fs.err = senv.Bor(fs.err, r.err);
            fs.rep = senv.Bor(fs.rep, r.rep);
          }
          body = unpack_flow(shape, b.EndLoop(tlp, pack_flow(shape, fs)));
        } else {
          FlowState fs = flow0;
          for (const auto& grp : mr_groups) {
            const FlowState r =
                emit_slice(&grp, z64, full_end, alignof(int64_t), "simd.hot");
            fs.err = senv.Bor(fs.err, r.err);
            fs.rep = senv.Bor(fs.rep, r.rep);
          }
          body = fs;
        }
      } else {
        std::vector<SsaValueId> align_ptrs;
        const bool do_align_spec =
            elide_simd_nulls && may_version_align && !any_proj_slice_deopt &&
            collect_aligned_ptrs(/*include_outputs=*/true, &align_ptrs);
        const FlowShape shape{.errors =
                                  !elide_simd_nulls || !all_frames_unchecked};
        body = version_on_align(do_align_spec, align_ptrs, shape, "simd.hot",
                                [&](uint32_t align, const std::string& tag) {
                                  return emit_slice(nullptr, z64, full_end,
                                                    align, tag);
                                });
      }
      body.cursor = full_end;
    } else {
      const FlowShape shape{
          .cursor = true, .errors = true, .nulls = simd_nw_cnt};
      bool can_cut2_gather = region_plan.has_selectivity_cut &&
                             !any_dec_deopt && !any_proj_slice_deopt;
      for (size_t i = 0; i < programs.size() && can_cut2_gather; ++i) {
        const auto& prog = *programs[i];
        for (size_t id = 0; id < prog.code.size(); ++id) {
          if (i == 0 && restrict_proj0 && active_proj0_needed[id] == 0U) {
            continue;
          }
          const auto& inst = prog.code[id];
          if (inst.kind == LK::kInput && (LambScalar::SliceInput(inst.type) ||
                                          inst.type == VT::kNumeric)) {
            can_cut2_gather = false;
            break;
          }
        }
      }
      if (can_cut2_gather) {
        const uint32_t cut2_tile = region_plan.tile_rows;
        std::vector<SsaValueId> flt_bms;
        for (const auto& c : filter_cols) {
          if (!simd_all_nn && c.bitmap != kInvalidSsaValue &&
              std::ranges::find(flt_bms, c.bitmap) == flt_bms.end()) {
            flt_bms.push_back(c.bitmap);
          }
        }
        auto tlp = b.BeginLoop(SsaRegionKind::kLoopTile, "rof.sel.tile", z64,
                               full_end, pack_flow(shape, flow0), 1, cut2_tile,
                               0, /*nuw_step=*/true);
        const FlowState at = unpack_flow(shape, tlp.carried);
        const SsaValueId t_next =
            b.Add(tlp.iv, b.ConstI64(cut2_tile), SsaCheckMode::kNuw);
        const SsaValueId tile_end = b.Select(
            b.ICmp(SsaCmpPred::kULt, t_next, full_end), t_next, full_end);
        const FlowShape sel_sh{.cursor = true, .errors = true};
        const FlowState sel = for_words(
            tlp.iv, tile_end, sel_sh, at, "rof.sel.w64",
            [&](SsaValueId blk, SsaValueId word_idx, FlowState& fs) {
              const SsaBmWords words = load_bm_words(flt_bms, word_idx);
              fs = run_region(0, first_project, z64, b.ConstI64(64), sel_sh, fs,
                              "rof.sel.flt", LaneStore::kDense,
                              word_group(blk, words, z64), keep_rows);
            });
        const FlowShape prj_sh{.errors = true, .nulls = simd_nw_cnt};
        auto ih = b.BeginIf("rof.sel.p",
                            b.ICmp(SsaCmpPred::kULt, at.cursor, sel.cursor),
                            flow_types(prj_sh));
        FlowState in = at;
        in.err = sel.err;
        in.rep = sel.rep;
        SsaValueId live_cnt = kInvalidSsaValue;
        const FlowState prj = run_region(
            first_project, all_ops, at.cursor, sel.cursor, prj_sh, in,
            "rof.sel.prj", LaneStore::kMasked,
            [&](SsaValueId k_idx, const FlowState&) {
              auto [rows, live, cnt] = venv.LoadSelectedRows(
                  logical_rows_arg, k_idx, sel.cursor, "rselp");
              live_cnt = cnt;
              return LaneGroup{.base = k_idx,
                               .off = z64,
                               .bmw = &no_bm_words,
                               .out = k_idx,
                               .rows = rows,
                               .live = live};
            },
            [&](const LaneGroup& g, FlowState& fs,
                const std::vector<SsaValueId>& vnulls) {
              append_compacted_nulls(g.out, live_cnt, venv.PackMask(g.live),
                                     vnulls, fs.nw);
            });
        b.BeginElse(ih, pack_flow(prj_sh, prj));
        FlowState skipped = at;
        skipped.err = sel.err;
        skipped.rep = sel.rep;
        FlowState joined =
            unpack_flow(prj_sh, b.EndIf(ih, pack_flow(prj_sh, skipped)));
        joined.cursor = sel.cursor;
        body = unpack_flow(shape, b.EndLoop(tlp, pack_flow(shape, joined)));
      } else {
        // S7 4-band Word64 for filter + project (`s7.skip` / `s7.all` /
        // `s7.sparse` / `s7.mid`).
        constexpr uint64_t kSparseTau = 8ULL;
        const auto s7_tys = flow_types(shape);
        body = for_words(
            z64, full_end, shape, flow0, "simd.w64",
            [&](SsaValueId blk, SsaValueId word_idx, FlowState& at) {
              const SsaBmWords words = load_bm_words(unique_bitmaps, word_idx);
              FlowState in = at;
              in.cursor = z64;
              const FlowShape flt_sh{.cursor = true, .errors = true};
              const FlowState flt = run_region(
                  0, first_project, z64, b.ConstI64(64), flt_sh, in, "simd.flt",
                  LaneStore::kDense, word_group(blk, words, z64),
                  [&](const LaneGroup& g, FlowState& fs,
                      const std::vector<SsaValueId>&) {
                    fs.cursor =
                        b.Or(fs.cursor, b.Shl(venv.PackMask(g.keep), g.off));
                  });
              const SsaValueId pass_word = flt.cursor;
              const SsaValueId cursor = at.cursor;

              auto emit_mid = [&]() -> FlowState {
                FlowState mid_in = at;
                mid_in.err = flt.err;
                mid_in.rep = flt.rep;
                return run_region(
                    first_project, all_ops, z64, b.ConstI64(64), shape, mid_in,
                    "s7.vec", LaneStore::kCompress,
                    [&](SsaValueId off, const FlowState& fs) {
                      LaneGroup g = word_group(blk, words, z64)(off, fs);
                      g.out = fs.cursor;
                      g.live = venv.BmSlice(pass_word, off);
                      return g;
                    },
                    [&](const LaneGroup& g, FlowState& fs,
                        const std::vector<SsaValueId>& vnulls) {
                      const SsaValueId next_cur =
                          emit_compress_rows(fs.cursor, g.base, g.live);
                      const SsaValueId k_cnt = venv.PopcntMask(g.live);
                      append_compacted_nulls(fs.cursor, k_cnt,
                                             venv.PackMask(g.live), vnulls,
                                             fs.nw);
                      fs.cursor = next_cur;
                    });
              };

              auto ih0 = b.BeginIf(
                  "s7.skip", b.ICmp(SsaCmpPred::kEq, pass_word, z64), s7_tys);
              FlowState skip = at;
              skip.err = flt.err;
              skip.rep = flt.rep;
              b.BeginElse(ih0, pack_flow(shape, skip), "s7.non0");

              auto ih1 = b.BeginIf(
                  "s7.all",
                  b.ICmp(SsaCmpPred::kEq, pass_word,
                         b.ConstI64(std::bit_cast<int64_t>(~uint64_t{0}))),
                  s7_tys);
              FlowState prj_in = flt;
              prj_in.nw.assign(simd_nw_cnt, z64);
              const FlowShape all_sh{.errors = true, .nulls = simd_nw_cnt};
              FlowState all = run_region(
                  first_project, all_ops, z64, b.ConstI64(64), all_sh, prj_in,
                  "simd.prj", LaneStore::kDense, word_group(blk, words, cursor),
                  [&](const LaneGroup& g, FlowState& fs,
                      const std::vector<SsaValueId>& vnulls) {
                    dense_nulls(g, fs, vnulls);
                    store_vec_rows(g.out, g.base);
                  });
              if (simd_nw_cnt > 0U) {
                const SsaValueId wi = b.LShr(cursor, b.ConstI64(6));
                const SsaValueId bo = b.And(cursor, b.ConstI64(63));
                const SsaValueId bo_zero = b.ICmp(SsaCmpPred::kEq, bo, z64);
                const SsaValueId rsh =
                    b.And(b.Sub(b.ConstI64(64), bo), b.ConstI64(63));
                for (size_t k = 0; k < simd_nw_cnt; ++k) {
                  const SsaValueId bw = all.nw[k];
                  store_null_word(b.Or(at.nw[k], b.Shl(bw, bo)),
                                  bindings[active_out_slots[k]], wi);
                  all.nw[k] = b.Select(bo_zero, z64, b.LShr(bw, rsh));
                }
              }
              all.cursor = b.Add(cursor, b.ConstI64(64), SsaCheckMode::kNuw);
              b.BeginElse(ih1, pack_flow(shape, all), "s7.part");

              std::vector<SsaValueId> part_res;
              if (any_proj_slice_deopt || any_proj_dec64_out) {
                part_res = pack_flow(shape, emit_mid());
              } else {
                const SsaValueId pop = b.Popcnt(pass_word);
                auto ih2 = b.BeginIf(
                    "s7.sparse",
                    b.ICmp(SsaCmpPred::kULe, pop,
                           b.ConstI64(static_cast<int64_t>(kSparseTau))),
                    s7_tys);
                if (filter_dec_frame.may_deopt_in_loop ||
                    filter_slice_frame.may_deopt_in_loop) {
                  venv.EmitDeoptIf(flt.rep);
                }
                auto [sp_cur, sp_err, sp_nw] =
                    emit_cttz_loop(pass_word, blk, cursor, at.nw, simd_all_nn);
                const FlowState sparse{sp_cur,
                                       senv.Bor(flt.err, venv.Splat1(sp_err)),
                                       flt.rep, std::move(sp_nw)};
                b.BeginElse(ih2, pack_flow(shape, sparse), "s7.mid");
                part_res = b.EndIf(ih2, pack_flow(shape, emit_mid()));
              }
              const auto non0_res = b.EndIf(ih1, part_res);
              at = unpack_flow(shape, b.EndIf(ih0, non0_res));
            });
      }
    }

    auto any_lane = [&](SsaValueId v) -> SsaValueId {
      return IsConstFalse(b.Program(), v) ? bfalse : b.ReduceOr(v);
    };
    const SsaValueId body_err = any_lane(body.err);
    const SsaValueId body_deopt = any_lane(body.rep);
    if (!IsConstFalse(b.Program(), body_deopt)) {
      venv.EmitDeoptIf(body_deopt);
    }
    if (!all_frames_unchecked || !IsConstFalse(b.Program(), body_err)) {
      EmitBailIf(b, body_err, bail_ret);
    }
    const SsaValueId out_count = body.cursor;
    if (!elide_simd_nulls && filter && simd_out_count > 0U) {
      flush_pending_tail(out_count, body.nw);
    }
    if (use_call_escape_split) {
      const LambScalar::Dominance empty_links{};
      const LambScalar::DecimalInputs escape_decimals =
          (!decimal_inputs.empty() && filter_offset < decimal_inputs.size())
              ? decimal_inputs.subspan(filter_offset)
              : LambScalar::DecimalInputs{};
      LambSsaProgram esc_prog = BuildScalarStageSsaImpl(
          programs, nullptr, empty_links, escape_decimals, stage_ir,
          /*simd_width=*/0U, use_opt_facts, nullptr, {},
          ScalarStageVariant::kEscapeRegion, false, nullptr,
          precomputed_proj_opts, {}, 0U, region_plan.escape_root_mask,
          /*escape_has_selection=*/filter != nullptr,
          /*escape_assume_nonnull=*/is_single_hot,
          /*escape_elide_nulls=*/elide_simd_nulls, decimal_outputs);
      const uint32_t esc_fn_id = b.AddHelper(std::move(esc_prog));
      EmitIfThen(
          b, b.ICmp(SsaCmpPred::kNe, out_count, z64), "rof.escape",
          [&] {
            const SsaValueId np = b.ConstNullPtr(0);
            const std::array<SsaValueId, 7> eargs{
                outputs_arg, filter ? logical_rows_arg : np,
                out_count,   np,
                np,          np,
                arena_val};
            const SsaValueId esc_ret =
                b.CallInternal(esc_fn_id, eargs, SsaType::I64(), false);
            EmitBailIf(b, b.ICmp(SsaCmpPred::kEq, esc_ret, bail_ret), bail_ret);
          },
          SsaBranchHint::kLikely);
    }
    b.Return(out_count);
  };

  if (is_escape_region) {
    emit_scalar_loop(selection_arg, escape_assume_nonnull, "stage_escape");
  } else if (is_single_gen) {
    emit_scalar_loop(selection_arg, /*assume_nonnull=*/false, "stage_gen");
  } else if (simd_width >= 2U) {
    emit_simd_dense();
  } else if (is_single_hot) {
    emit_scalar_loop(kInvalidSsaValue, /*assume_nonnull=*/true, "stage_hot");
  } else {
    emit_scalar_loop(kInvalidSsaValue, /*assume_nonnull=*/false, "stage_warm");
  }
  return std::move(b).Finish();
}

}  // namespace

LambSsaProgram BuildScalarStageSsa(
    span<const LambScalar* const> programs, const LambScalar* filter,
    const LambScalar::Dominance& links,
    LambScalar::DecimalInputs decimal_inputs, const StageProgram& stage_ir,
    unsigned simd_width, bool use_opt_facts, const StageInputGuards* guards,
    LambScalar::Columns frame_columns, ScalarStageVariant variant,
    bool wp_all_unchecked, const StageOptResult* precomputed_filter_opt,
    span<const StageOptResult> precomputed_proj_opts,
    span<const JitInt64Kernels::Impl::DerivedShapeSpec> shape_specs,
    uint16_t prefer_vec_width,
    span<const LambScalar::DecimalInput> decimal_outputs) {
  return BuildScalarStageSsaImpl(
      programs, filter, links, decimal_inputs, stage_ir, simd_width,
      use_opt_facts, guards, frame_columns, variant, wp_all_unchecked,
      precomputed_filter_opt, precomputed_proj_opts, shape_specs,
      prefer_vec_width, /*only_roots_mask=*/0ULL,
      /*escape_has_selection=*/false, /*escape_assume_nonnull=*/false,
      /*escape_elide_nulls=*/false, decimal_outputs);
}

}  // namespace jit_detail
#endif  // TINYLAMB_HAS_LLVM

}  // namespace tinylamb
