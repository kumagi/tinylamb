/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/lamb_ssa.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

#include "common/hash.hpp"

namespace tinylamb {

bool SsaInst::HasSideEffect() const noexcept {
  switch (op) {
    case SsaOp::kStore:
    case SsaOp::kStoreAt:
    case SsaOp::kCompressStore:
    case SsaOp::kPrefetch:
    case SsaOp::kRegion:
    case SsaOp::kYield:
    case SsaOp::kBreakIf:
    case SsaOp::kErrorBarrier:
    case SsaOp::kGuardAssume:
    case SsaOp::kCallBc:
    case SsaOp::kCallCold:
    case SsaOp::kCallInternal:
    case SsaOp::kReturn:
      return true;
    default:
      return check_mode == SsaCheckMode::kCheckedOvf;
  }
}

bool SsaInst::IsPure() const noexcept { return !HasSideEffect(); }

// ---------------------------------------------------------------------------
// LambSsaBuilder
// ---------------------------------------------------------------------------

LambSsaBuilder::LambSsaBuilder(std::string fn_name, SsaType ret_type,
                               std::string alias_domain) {
  prog_.fn_name = std::move(fn_name);
  prog_.alias_domain_name = std::move(alias_domain);
  prog_.return_type = ret_type;
  prog_.entry_region =
      CreateRegion(SsaRegionKind::kBlock, kInvalidSsaRegion, "entry");
  cur_reg_ = prog_.entry_region;
}

SsaRegionId LambSsaBuilder::CreateRegion(SsaRegionKind kind, SsaRegionId parent,
                                         std::string tag) {
  const auto id = static_cast<SsaRegionId>(prog_.regions.size());
  SsaRegion reg;
  reg.kind = kind;
  reg.parent = parent;
  reg.tag = std::move(tag);
  prog_.regions.push_back(std::move(reg));
  return id;
}

uint8_t LambSsaBuilder::AddAliasDomain(std::string name, bool readonly,
                                       bool exact_call_group) {
  const auto id = static_cast<uint8_t>(prog_.alias_domains.size() + 1U);
  prog_.alias_domains.push_back(SsaAliasDomain{
      .id = id,
      .name = std::move(name),
      .readonly = readonly,
      .exact_call_group = exact_call_group,
  });
  return id;
}

SsaValueId LambSsaBuilder::AddParam(SsaParam param) {
  const auto idx = static_cast<uint32_t>(prog_.params.size());
  const SsaType ty = param.type;
  prog_.params.push_back(std::move(param));
  const SsaRegionId saved = cur_reg_;
  cur_reg_ = prog_.entry_region;
  const SsaValueId val = Emit(SsaOp::kArg, ty, {}, 0, idx);
  cur_reg_ = saved;
  return val;
}

uint32_t LambSsaBuilder::AddCallSpec(SsaExternalCallSpec spec) {
  const auto id = static_cast<uint32_t>(prog_.call_specs.size());
  prog_.call_specs.push_back(std::move(spec));
  return id;
}

uint32_t LambSsaBuilder::AddConstTable(std::string name,
                                       std::vector<uint32_t> words,
                                       uint8_t alias_set) {
  const auto id = static_cast<uint32_t>(prog_.const_tables.size());
  prog_.const_tables.push_back(SsaConstTable{
      .name = std::move(name),
      .words = std::move(words),
      .alias_set = alias_set,
  });
  return id;
}

uint32_t LambSsaBuilder::AddHelper(LambSsaProgram helper) {
  helper.is_internal = true;
  const auto id = static_cast<uint32_t>(prog_.helpers.size());
  prog_.helpers.push_back(std::move(helper));
  return id;
}

SsaValueId LambSsaBuilder::Emit(SsaOp op, SsaType type,
                                std::span<const SsaValueId> ops, int64_t imm,
                                uint32_t aux, SsaCheckMode check,
                                SsaCmpPred pred, SsaBranchHint hint,
                                uint8_t flags) {
  const auto id = static_cast<SsaValueId>(prog_.insts.size());
  const auto op_begin = static_cast<uint32_t>(prog_.operand_pool.size());
  prog_.operand_pool.insert(prog_.operand_pool.end(), ops.begin(), ops.end());
  SsaInst inst;
  inst.op = op;
  inst.type = type;
  inst.check_mode = check;
  inst.cmp_pred = pred;
  inst.branch_hint = hint;
  inst.flags = flags;
  inst.op_begin = op_begin;
  inst.op_count = static_cast<uint32_t>(ops.size());
  inst.aux = aux;
  inst.imm = imm;
  prog_.insts.push_back(inst);
  prog_.regions[cur_reg_].insts.push_back(id);
  if (type.IsVector()) {
    prog_.is_explicit_simd = true;
  }
  return id;
}

SsaValueId LambSsaBuilder::ConstI(SsaType ty, int64_t v) {
  return Emit(SsaOp::kConstInt, ty, {}, v);
}

SsaValueId LambSsaBuilder::ConstF64(double v, uint8_t w) {
  return Emit(SsaOp::kConstF64, SsaType::F64(w), {}, std::bit_cast<int64_t>(v));
}

SsaValueId LambSsaBuilder::AllocaScratch(SsaType elem_ty, uint32_t count,
                                         uint8_t alias_set) {
  return Emit(SsaOp::kAllocaScratch, SsaType::Ptr(alias_set), {},
              static_cast<int64_t>(elem_ty.ElemBytes()), count);
}

SsaValueId LambSsaBuilder::DescLoad(SsaValueId desc_ptr, uint32_t byte_off,
                                    SsaType ty) {
  const std::array<SsaValueId, 1> ops{desc_ptr};
  return Emit(SsaOp::kDescLoad, ty, ops, static_cast<int64_t>(byte_off));
}

SsaValueId LambSsaBuilder::Gep(SsaValueId base, SsaValueId index,
                               uint32_t stride_bytes) {
  const std::array<SsaValueId, 2> ops{base, index};
  return Emit(SsaOp::kGep, prog_.insts[base].type, ops,
              static_cast<int64_t>(stride_bytes));
}

SsaValueId LambSsaBuilder::Load(SsaValueId ptr, SsaType ty, uint32_t align) {
  const std::array<SsaValueId, 1> ops{ptr};
  return Emit(SsaOp::kLoad, ty, ops, 0, align != 0 ? align : ty.ElemBytes());
}

SsaValueId LambSsaBuilder::LoadAt(SsaValueId base, SsaValueId index, SsaType ty,
                                  uint32_t align) {
  const std::array<SsaValueId, 2> ops{base, index};
  return Emit(SsaOp::kLoadAt, ty, ops, 0, align != 0 ? align : ty.ElemBytes());
}

void LambSsaBuilder::Store(SsaValueId ptr, SsaValueId val, uint32_t align) {
  const std::array<SsaValueId, 2> ops{ptr, val};
  const SsaType vty = prog_.insts[val].type;
  (void)Emit(SsaOp::kStore, SsaType::Void(), ops, 0,
             align != 0 ? align : vty.ElemBytes());
}

void LambSsaBuilder::StoreAt(SsaValueId base, SsaValueId index, SsaValueId val,
                             uint32_t align) {
  const std::array<SsaValueId, 3> ops{base, index, val};
  const SsaType vty = prog_.insts[val].type;
  (void)Emit(SsaOp::kStoreAt, SsaType::Void(), ops, 0,
             align != 0 ? align : vty.ElemBytes());
}

SsaValueId LambSsaBuilder::LoadBit(SsaValueId bm_ptr, SsaValueId row, uint8_t w,
                                   bool maybe_absent) {
  const std::array<SsaValueId, 2> ops{bm_ptr, row};
  return Emit(SsaOp::kLoadBit, SsaType::Bool(w), ops, 0,
              maybe_absent ? 1U : 0U);
}

SsaValueId LambSsaBuilder::IsNullPtr(SsaValueId ptr) {
  const std::array<SsaValueId, 1> ops{ptr};
  return Emit(SsaOp::kIsNullPtr, SsaType::Bool(prog_.insts[ptr].type.lanes),
              ops);
}

SsaValueId LambSsaBuilder::IsNotNullPtr(SsaValueId ptr) {
  const std::array<SsaValueId, 1> ops{ptr};
  return Emit(SsaOp::kIsNotNullPtr, SsaType::Bool(prog_.insts[ptr].type.lanes),
              ops);
}

void LambSsaBuilder::Prefetch(SsaValueId ptr, bool for_write,
                              uint8_t locality) {
  const std::array<SsaValueId, 1> ops{ptr};
  const uint32_t aux =
      (for_write ? 1U : 0U) | (static_cast<uint32_t>(locality) << 1U);
  (void)Emit(SsaOp::kPrefetch, SsaType::Void(), ops, 0, aux);
}

SsaValueId LambSsaBuilder::Add(SsaValueId a, SsaValueId b, SsaCheckMode mode) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kAdd, prog_.insts[a].type, ops, 0, 0, mode);
}

SsaValueId LambSsaBuilder::Sub(SsaValueId a, SsaValueId b, SsaCheckMode mode) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kSub, prog_.insts[a].type, ops, 0, 0, mode);
}

SsaValueId LambSsaBuilder::Mul(SsaValueId a, SsaValueId b, SsaCheckMode mode) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kMul, prog_.insts[a].type, ops, 0, 0, mode);
}

SsaValueId LambSsaBuilder::And(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kAnd, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::Or(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kOr, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::Xor(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kXor, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::Not(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kNot, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::Shl(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kShl, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::LShr(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kLShr, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::AShr(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kAShr, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::ICmp(SsaCmpPred pred, SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kICmp, SsaType::Bool(prog_.insts[a].type.lanes), ops, 0, 0,
              SsaCheckMode::kWrap, pred);
}

SsaValueId LambSsaBuilder::FCmp(SsaCmpPred pred, SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kFCmp, SsaType::Bool(prog_.insts[a].type.lanes), ops, 0, 0,
              SsaCheckMode::kWrap, pred);
}

SsaValueId LambSsaBuilder::Select(SsaValueId cond, SsaValueId t, SsaValueId f) {
  const std::array<SsaValueId, 3> ops{cond, t, f};
  return Emit(SsaOp::kSelect, prog_.insts[t].type, ops);
}

SsaValueId LambSsaBuilder::ZExt(SsaValueId a, SsaType dst) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kZExt, dst, ops);
}

SsaValueId LambSsaBuilder::SExt(SsaValueId a, SsaType dst) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kSExt, dst, ops);
}

SsaValueId LambSsaBuilder::Trunc(SsaValueId a, SsaType dst) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kTrunc, dst, ops);
}

SsaValueId LambSsaBuilder::SIToFP(SsaValueId a, SsaType dst) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kSIToFP, dst, ops);
}

SsaValueId LambSsaBuilder::UIToFP(SsaValueId a, SsaType dst) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kUIToFP, dst, ops);
}

SsaValueId LambSsaBuilder::BitCast(SsaValueId a, SsaType dst) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kBitCast, dst, ops);
}

SsaValueId LambSsaBuilder::FDiv(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kFDiv, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::ByteSwap(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kByteSwap, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::IsFinite(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kIsFinite, SsaType::Bool(prog_.insts[a].type.lanes), ops);
}

SsaValueId LambSsaBuilder::IsNaN(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kIsNaN, SsaType::Bool(prog_.insts[a].type.lanes), ops);
}

SsaValueId LambSsaBuilder::Splat(SsaValueId scalar, uint8_t lanes) {
  const std::array<SsaValueId, 1> ops{scalar};
  return Emit(SsaOp::kSplat, prog_.insts[scalar].type.WithLanes(lanes), ops);
}

SsaValueId LambSsaBuilder::Iota(SsaValueId base, SsaType vec_ty) {
  const std::array<SsaValueId, 1> ops{base};
  return Emit(SsaOp::kIota, vec_ty, ops);
}

SsaValueId LambSsaBuilder::ExtractLane(SsaValueId vec, uint32_t lane,
                                       SsaType elem_ty) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kExtractLane, elem_ty, ops, 0, lane);
}

SsaValueId LambSsaBuilder::InsertLane(SsaValueId vec, SsaValueId elem,
                                      uint32_t lane) {
  const std::array<SsaValueId, 2> ops{vec, elem};
  return Emit(SsaOp::kInsertLane, prog_.insts[vec].type, ops, 0, lane);
}

SsaValueId LambSsaBuilder::BitMask(SsaValueId mask_vec, SsaType dst) {
  const std::array<SsaValueId, 1> ops{mask_vec};
  return Emit(SsaOp::kBitMask, dst, ops);
}

SsaValueId LambSsaBuilder::Cttz(SsaValueId x, bool is_zero_undef) {
  const std::array<SsaValueId, 1> ops{x};
  return Emit(SsaOp::kCttz, prog_.insts[x].type, ops, is_zero_undef ? 1 : 0);
}

SsaValueId LambSsaBuilder::Blsr(SsaValueId x) {
  const std::array<SsaValueId, 1> ops{x};
  return Emit(SsaOp::kBlsr, prog_.insts[x].type, ops);
}

SsaValueId LambSsaBuilder::SwissTagMatch16(SsaValueId ctrl16,
                                           SsaValueId tag16) {
  const std::array<SsaValueId, 2> ops{ctrl16, tag16};
  return Emit(SsaOp::kSwissTagMatch16, SsaType::U16(), ops);
}

SsaValueId LambSsaBuilder::ReduceOr(SsaValueId vec) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kReduceOr, prog_.insts[vec].type.Scalar(), ops);
}

SsaValueId LambSsaBuilder::ReduceAnd(SsaValueId vec) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kReduceAnd, prog_.insts[vec].type.Scalar(), ops);
}

SsaValueId LambSsaBuilder::HashInt64(SsaValueId key) {
  const std::array<SsaValueId, 1> ops{key};
  return Emit(SsaOp::kHashInt64, prog_.insts[key].type, ops);
}

SsaValueId LambSsaBuilder::HashCombine64(SsaValueId h1, SsaValueId h2) {
  const std::array<SsaValueId, 2> ops{h1, h2};
  return Emit(SsaOp::kHashCombine64, prog_.insts[h1].type, ops);
}

SsaValueId LambSsaBuilder::TwoSumAdd(SsaValueId a_f64, SsaValueId b_f64) {
  const std::array<SsaValueId, 2> ops{a_f64, b_f64};
  return Emit(SsaOp::kTwoSumAdd, SsaType::I64(prog_.insts[a_f64].type.lanes),
              ops);
}

SsaValueId LambSsaBuilder::RegionResult(SsaValueId primary_id, uint32_t idx,
                                        SsaType ty) {
  const std::array<SsaValueId, 1> ops{primary_id};
  return Emit(SsaOp::kRegionResult, ty, ops, 0, idx);
}

SsaValueId LambSsaBuilder::CompressStore(SsaValueId dst, SsaValueId cursor,
                                         SsaValueId vec, SsaValueId mask) {
  const std::array<SsaValueId, 4> ops{dst, cursor, vec, mask};
  return Emit(SsaOp::kCompressStore, prog_.insts[cursor].type, ops);
}

SsaValueId LambSsaBuilder::CallBc(uint32_t spec_id,
                                  std::span<const SsaValueId> args) {
  return Emit(SsaOp::kCallBc, prog_.call_specs[spec_id].ret_type, args, 0,
              spec_id);
}

SsaValueId LambSsaBuilder::CallCold(uint32_t spec_id,
                                    std::span<const SsaValueId> args) {
  return Emit(SsaOp::kCallCold, prog_.call_specs[spec_id].ret_type, args, 0,
              spec_id);
}

SsaValueId LambSsaBuilder::CallInternal(uint32_t helper_idx,
                                        std::span<const SsaValueId> args,
                                        SsaType ret_ty) {
  const SsaType rty =
      (ret_ty.kind == SsaScalarKind::kVoid && helper_idx < prog_.helpers.size())
          ? prog_.helpers[helper_idx].return_type
          : ret_ty;
  return Emit(SsaOp::kCallInternal, rty, args, 0, helper_idx);
}

SsaValueId LambSsaBuilder::ConstTablePtr(uint32_t table_idx,
                                         uint8_t alias_set) {
  const uint8_t a = (alias_set == 0 && table_idx < prog_.const_tables.size())
                        ? prog_.const_tables[table_idx].alias_set
                        : alias_set;
  return Emit(SsaOp::kConstTablePtr, SsaType::Ptr(a), {}, 0, table_idx);
}

LambSsaBuilder::LoopHandle LambSsaBuilder::BeginLoop(
    SsaRegionKind kind, std::string tag, SsaValueId begin, SsaValueId end,
    std::span<const SsaValueId> inits, uint8_t lanes, uint32_t tile_rows,
    uint32_t trip_hint, bool nuw_step, bool disable_vec_unroll) {
  const SsaRegionId parent = cur_reg_;
  const SsaRegionId rid = CreateRegion(kind, parent, std::move(tag));
  auto& reg = prog_.regions[rid];
  reg.lanes = lanes;
  reg.tile_rows = tile_rows;
  reg.trip_hint = trip_hint;
  reg.nuw_step = nuw_step;
  reg.disable_vec_unroll = disable_vec_unroll;
  reg.loop_begin = begin;
  reg.loop_end = end;
  reg.carried_inits.assign(inits.begin(), inits.end());
  reg.result_types.reserve(inits.size());
  for (const SsaValueId iv : inits) {
    reg.result_types.push_back(prog_.insts[iv].type);
  }
  if (lanes > 1) prog_.is_explicit_simd = true;

  cur_reg_ = rid;
  LoopHandle h;
  h.region = rid;
  if (kind != SsaRegionKind::kLoopWhile) {
    const SsaType iv_ty =
        begin != kInvalidSsaValue ? prog_.insts[begin].type : SsaType::I64();
    h.iv = Emit(SsaOp::kRegionArg, iv_ty, {}, 0, 0);
  }
  h.carried.reserve(inits.size());
  for (size_t i = 0; i < inits.size(); ++i) {
    h.carried.push_back(Emit(SsaOp::kRegionArg, prog_.insts[inits[i]].type, {},
                             0, static_cast<uint32_t>(i + 1U)));
  }
  return h;
}

std::vector<SsaValueId> LambSsaBuilder::EndLoop(
    const LoopHandle& handle, std::span<const SsaValueId> next_vals) {
  cur_reg_ = handle.region;
  Yield(next_vals);
  const SsaRegionId parent = prog_.regions[handle.region].parent;
  cur_reg_ = parent;

  const auto& res_types = prog_.regions[handle.region].result_types;
  const SsaType primary_ty =
      res_types.empty() ? SsaType::Void() : res_types.front();
  const SsaValueId reg_inst = Emit(SsaOp::kRegion, primary_ty);
  prog_.insts[reg_inst].sub_region = handle.region;

  std::vector<SsaValueId> outs;
  outs.reserve(res_types.size());
  if (!res_types.empty()) {
    outs.push_back(reg_inst);
    for (size_t i = 1; i < res_types.size(); ++i) {
      const std::array<SsaValueId, 1> r_ops{reg_inst};
      outs.push_back(Emit(SsaOp::kRegionResult, res_types[i], r_ops, 0,
                          static_cast<uint32_t>(i)));
    }
  }
  return outs;
}

LambSsaBuilder::IfHandle LambSsaBuilder::BeginIf(
    std::string tag, SsaValueId cond, std::span<const SsaType> result_types,
    SsaBranchHint hint) {
  const SsaRegionId parent = cur_reg_;
  const SsaRegionId then_r = CreateRegion(SsaRegionKind::kIf, parent, tag);
  auto& reg = prog_.regions[then_r];
  reg.loop_begin = cond;
  reg.branch_hint = hint;
  reg.result_types.assign(result_types.begin(), result_types.end());

  IfHandle h;
  h.parent = parent;
  h.then_reg = then_r;
  h.cond = cond;
  h.hint = hint;
  h.result_types.assign(result_types.begin(), result_types.end());
  cur_reg_ = then_r;
  return h;
}

void LambSsaBuilder::BeginElse(IfHandle& handle,
                               std::span<const SsaValueId> then_yields) {
  cur_reg_ = handle.then_reg;
  if (prog_.regions[cur_reg_].insts.empty() ||
      !prog_.insts[prog_.regions[cur_reg_].insts.back()].IsTerminator()) {
    Yield(then_yields);
  }
  const SsaRegionId else_r =
      CreateRegion(SsaRegionKind::kBlock, handle.parent,
                   prog_.regions[handle.then_reg].tag + ".else");
  prog_.regions[handle.then_reg].else_region = else_r;
  handle.else_reg = else_r;
  cur_reg_ = else_r;
}

std::vector<SsaValueId> LambSsaBuilder::EndIf(
    IfHandle& handle, std::span<const SsaValueId> branch_yields) {
  const SsaRegionId active =
      handle.else_reg != kInvalidSsaRegion ? handle.else_reg : handle.then_reg;
  cur_reg_ = active;
  if (prog_.regions[cur_reg_].insts.empty() ||
      !prog_.insts[prog_.regions[cur_reg_].insts.back()].IsTerminator()) {
    Yield(branch_yields);
  }
  cur_reg_ = handle.parent;

  const SsaType primary_ty =
      handle.result_types.empty() ? SsaType::Void() : handle.result_types[0];
  const SsaValueId reg_inst = Emit(SsaOp::kRegion, primary_ty);
  prog_.insts[reg_inst].sub_region = handle.then_reg;

  std::vector<SsaValueId> outs;
  outs.reserve(handle.result_types.size());
  if (!handle.result_types.empty()) {
    outs.push_back(reg_inst);
    for (size_t i = 1; i < handle.result_types.size(); ++i) {
      const std::array<SsaValueId, 1> r_ops{reg_inst};
      outs.push_back(Emit(SsaOp::kRegionResult, handle.result_types[i], r_ops,
                          0, static_cast<uint32_t>(i)));
    }
  }
  return outs;
}

LambSsaBuilder::AmacHandle LambSsaBuilder::BeginAmac(
    std::string tag, SsaValueId begin, SsaValueId end, uint8_t ring_size,
    uint8_t num_stages, std::span<const SsaValueId> inits) {
  const SsaRegionId parent = cur_reg_;
  const SsaRegionId rid =
      CreateRegion(SsaRegionKind::kLoopStateMachine, parent, tag);
  auto& reg = prog_.regions[rid];
  reg.amac_ring_size = ring_size;
  reg.loop_begin = begin;
  reg.loop_end = end;
  reg.carried_inits.assign(inits.begin(), inits.end());
  for (const SsaValueId v : inits) {
    reg.result_types.push_back(prog_.insts[v].type);
  }

  AmacHandle h;
  h.region = rid;
  cur_reg_ = rid;
  for (size_t i = 0; i < inits.size(); ++i) {
    h.carried.push_back(Emit(SsaOp::kRegionArg, prog_.insts[inits[i]].type, {},
                             0, static_cast<uint32_t>(i + 1U)));
  }
  for (uint8_t s = 0; s < num_stages; ++s) {
    const SsaRegionId sr = CreateRegion(SsaRegionKind::kBlock, rid,
                                        tag + ".s" + std::to_string(s));
    prog_.regions[rid].sub_stages.push_back(sr);
    h.stages.push_back(sr);
    cur_reg_ = sr;
    const SsaType iv_ty =
        begin != kInvalidSsaValue ? prog_.insts[begin].type : SsaType::I64();
    h.stage_ivs.push_back(Emit(SsaOp::kRegionArg, iv_ty, {}, 0, 0));
  }
  cur_reg_ = h.stages.empty() ? rid : h.stages[0];
  return h;
}

std::vector<SsaValueId> LambSsaBuilder::EndAmac(
    const AmacHandle& handle, std::span<const SsaValueId> final_yields) {
  cur_reg_ = handle.region;
  Yield(final_yields);
  const SsaRegionId parent = prog_.regions[handle.region].parent;
  cur_reg_ = parent;

  const auto& res_types = prog_.regions[handle.region].result_types;
  const SsaType primary_ty =
      res_types.empty() ? SsaType::Void() : res_types.front();
  const SsaValueId reg_inst = Emit(SsaOp::kRegion, primary_ty);
  prog_.insts[reg_inst].sub_region = handle.region;

  std::vector<SsaValueId> outs;
  outs.reserve(res_types.size());
  if (!res_types.empty()) {
    outs.push_back(reg_inst);
    for (size_t i = 1; i < res_types.size(); ++i) {
      const std::array<SsaValueId, 1> r_ops{reg_inst};
      outs.push_back(Emit(SsaOp::kRegionResult, res_types[i], r_ops, 0,
                          static_cast<uint32_t>(i)));
    }
  }
  return outs;
}

void LambSsaBuilder::Yield(std::span<const SsaValueId> vals) {
  (void)Emit(SsaOp::kYield, SsaType::Void(), vals);
}

void LambSsaBuilder::BreakIf(SsaValueId cond,
                             std::span<const SsaValueId> yields) {
  std::vector<SsaValueId> ops;
  ops.reserve(1U + yields.size());
  ops.push_back(cond);
  ops.insert(ops.end(), yields.begin(), yields.end());
  (void)Emit(SsaOp::kBreakIf, SsaType::Void(), ops);
}

void LambSsaBuilder::Return(SsaValueId val) {
  if (val == kInvalidSsaValue) {
    (void)Emit(SsaOp::kReturn, SsaType::Void());
  } else {
    const std::array<SsaValueId, 1> ops{val};
    (void)Emit(SsaOp::kReturn, SsaType::Void(), ops);
  }
}

void LambSsaBuilder::Return2(SsaValueId v0, SsaValueId v1) {
  const std::array<SsaValueId, 2> ops{v0, v1};
  (void)Emit(SsaOp::kReturn, SsaType::Void(), ops);
}

// ---------------------------------------------------------------------------
// VerifyLambSsa
// ---------------------------------------------------------------------------

namespace {
Status VerifyLambSsaImpl(const LambSsaProgram& prog, size_t shared_const_tables,
                         size_t shared_helpers) {
  if (prog.fn_name.empty()) {
    return StatusError(Status::kInvalidArgument,
                       "LambSSA: empty function name");
  }
  if (prog.regions.empty() || prog.entry_region >= prog.regions.size()) {
    return StatusError(Status::kInvalidArgument,
                       "LambSSA: invalid entry region");
  }
  const size_t total_const_tables =
      shared_const_tables + prog.const_tables.size();
  const size_t total_helpers = shared_helpers + prog.helpers.size();
  // Verify alias domain IDs are unique and non-zero.
  std::unordered_set<uint8_t> seen_alias;
  for (const auto& d : prog.alias_domains) {
    if (d.id == 0 || !seen_alias.insert(d.id).second) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: duplicate or zero alias domain");
    }
  }

  std::vector<uint8_t> reg_visited(prog.regions.size(), 0);
  std::vector<uint8_t> val_defined(prog.insts.size(), 0);
  std::vector<SsaRegionId> active_stack;

  auto check_use = [&](SsaValueId v, std::string_view ctx) -> Status {
    if (v >= prog.insts.size()) {
      return StatusError(
          Status::kInvalidArgument,
          "LambSSA: out-of-range operand in " + std::string(ctx));
    }
    if (!val_defined[v]) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: operand %" + std::to_string(v) +
                             " does not dominate use in " + std::string(ctx));
    }
    return Status::kSuccess;
  };

  auto verify_region = [&](auto&& self, SsaRegionId rid) -> Status {
    if (rid >= prog.regions.size()) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: invalid region id");
    }
    if (reg_visited[rid] != 0) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: region referenced multiple times");
    }
    reg_visited[rid] = 1;
    const SsaRegion& reg = prog.regions[rid];
    if (reg.kind == SsaRegionKind::kLoopVec &&
        !SsaType::I64(reg.lanes).ValidLanes()) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: invalid vector lane width");
    }
    if (reg.kind == SsaRegionKind::kLoopTile &&
        (reg.tile_rows == 0 || reg.tile_rows % 64U != 0)) {
      return StatusError(
          Status::kInvalidArgument,
          "LambSSA: tile_rows must be a positive multiple of 64");
    }
    if (reg.kind == SsaRegionKind::kLoopStateMachine &&
        (reg.amac_ring_size < 2U || reg.sub_stages.size() < 2U)) {
      return StatusError(
          Status::kInvalidArgument,
          "LambSSA: AMAC state machine requires ring_size>=2 and >=2 stages");
    }
    if (reg.loop_begin != kInvalidSsaValue) {
      if (auto st = check_use(reg.loop_begin, "region.loop_begin"); !st.ok()) {
        return st;
      }
    }
    if (reg.loop_end != kInvalidSsaValue) {
      if (auto st = check_use(reg.loop_end, "region.loop_end"); !st.ok()) {
        return st;
      }
    }
    for (const SsaValueId init : reg.carried_inits) {
      if (auto st = check_use(init, "region.carried_inits"); !st.ok()) {
        return st;
      }
    }

    std::vector<SsaValueId> defined_here;
    defined_here.reserve(reg.insts.size());

    auto cleanup = [&]() {
      for (const SsaValueId v : defined_here) val_defined[v] = 0;
    };

    for (const SsaInstId id : reg.insts) {
      if (id >= prog.insts.size()) {
        cleanup();
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: invalid inst id in region");
      }
      const SsaInst& inst = prog.insts[id];
      if (!inst.type.ValidLanes()) {
        cleanup();
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: invalid instruction lanes");
      }
      if (inst.type.kind == SsaScalarKind::kPtr && inst.type.alias_set != 0 &&
          !seen_alias.contains(inst.type.alias_set)) {
        cleanup();
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: unknown alias_set on pointer");
      }
      if (inst.op_begin + inst.op_count > prog.operand_pool.size()) {
        cleanup();
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: operand_pool slice out of bounds");
      }
      for (const SsaValueId op_v : prog.Operands(id)) {
        if (auto st = check_use(op_v, reg.tag); !st.ok()) {
          cleanup();
          return st;
        }
      }
      if (inst.op == SsaOp::kArg && inst.aux >= prog.params.size()) {
        cleanup();
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: kArg out of bounds");
      }
      if ((inst.op == SsaOp::kCallBc || inst.op == SsaOp::kCallCold) &&
          inst.aux >= prog.call_specs.size()) {
        cleanup();
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: call spec index out of bounds");
      }
      if (inst.op == SsaOp::kCallInternal && inst.aux >= total_helpers) {
        cleanup();
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: internal helper index out of bounds");
      }
      if (inst.op == SsaOp::kConstTablePtr && inst.aux >= total_const_tables) {
        cleanup();
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: const table index out of bounds");
      }
      if (inst.op == SsaOp::kRegion) {
        if (auto st = self(self, inst.sub_region); !st.ok()) {
          cleanup();
          return st;
        }
        const SsaRegion& sub = prog.regions[inst.sub_region];
        if (sub.kind == SsaRegionKind::kIf &&
            sub.else_region != kInvalidSsaRegion) {
          if (auto st = self(self, sub.else_region); !st.ok()) {
            cleanup();
            return st;
          }
        }
      }
      if (inst.op == SsaOp::kYield && !reg.result_types.empty() &&
          inst.op_count != reg.result_types.size()) {
        cleanup();
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: yield arity mismatch in " + reg.tag);
      }
      val_defined[id] = 1;
      defined_here.push_back(id);
    }

    // Verify AMAC sub-stages while this region's carried kRegionArgs are in
    // scope so stages can reference `handle.carried`.
    for (const SsaRegionId stg : reg.sub_stages) {
      if (auto st = self(self, stg); !st.ok()) {
        cleanup();
        return st;
      }
    }

    cleanup();
    return Status::kSuccess;
  };

  for (size_t hi = 0; hi < prog.helpers.size(); ++hi) {
    if (auto st = VerifyLambSsaImpl(prog.helpers[hi], total_const_tables,
                                    shared_helpers + hi);
        !st.ok()) {
      return st;
    }
  }
  return verify_region(verify_region, prog.entry_region);
}
}  // namespace

Status VerifyLambSsa(const LambSsaProgram& prog) {
  return VerifyLambSsaImpl(prog, 0, 0);
}

// ---------------------------------------------------------------------------
// Orthogonal IR-to-IR Optimization Passes
// ---------------------------------------------------------------------------

namespace {

// Replaces every operand reference `from` with `to` throughout the program.
void ReplaceAllUses(LambSsaProgram& prog, SsaValueId from, SsaValueId to) {
  if (from == to) return;
  for (SsaValueId& op : prog.operand_pool) {
    if (op == from) op = to;
  }
  for (auto& reg : prog.regions) {
    if (reg.loop_begin == from) reg.loop_begin = to;
    if (reg.loop_end == from) reg.loop_end = to;
    if (reg.loop_step == from) reg.loop_step = to;
    for (SsaValueId& c : reg.carried_inits) {
      if (c == from) c = to;
    }
  }
}

[[nodiscard]] bool IsCommutative(SsaOp op, SsaCmpPred pred) noexcept {
  switch (op) {
    case SsaOp::kAdd:
    case SsaOp::kMul:
    case SsaOp::kAnd:
    case SsaOp::kOr:
    case SsaOp::kXor:
    case SsaOp::kHashCombine64:
      return true;
    case SsaOp::kICmp:
      return pred == SsaCmpPred::kEq || pred == SsaCmpPred::kNe;
    default:
      return false;
  }
}

[[nodiscard]] bool IsPow2Positive(int64_t v, unsigned* shift_out) noexcept {
  if (v <= 0) return false;
  const auto u = static_cast<uint64_t>(v);
  if ((u & (u - 1ULL)) != 0ULL) return false;
  *shift_out = static_cast<unsigned>(std::countr_zero(u));
  return true;
}

// Pass 1: Constant folding, algebraic identities, pow2 strength reduction,
// and IntRange-proven overflow check elimination (A1-2, A1-3, A1-5).
void RunLatticeFoldPass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  std::vector<std::optional<int64_t>> const_i(prog.insts.size());
  std::vector<IntRange> ranges(prog.insts.size(), IntRange::Full());

  auto walk = [&](auto&& self, SsaRegionId rid) -> void {
    SsaRegion& reg = prog.regions[rid];
    for (size_t idx = 0; idx < reg.insts.size(); ++idx) {
      const SsaInstId id = reg.insts[idx];
      SsaInst& inst = prog.insts[id];

      if (inst.op == SsaOp::kConstInt) {
        const_i[id] = inst.imm;
        ranges[id] = IntRange{inst.imm, inst.imm};
        continue;
      }
      if (inst.op == SsaOp::kRegion) {
        self(self, inst.sub_region);
        const SsaRegion& sub = prog.regions[inst.sub_region];
        if (sub.kind == SsaRegionKind::kIf &&
            sub.else_region != kInvalidSsaRegion) {
          self(self, sub.else_region);
        }
        for (const SsaRegionId sr : sub.sub_stages) self(self, sr);
        continue;
      }
      if (inst.op_count == 2U && inst.type.IsInt()) {
        const SsaValueId a = prog.Operand(id, 0);
        const SsaValueId b = prog.Operand(id, 1);
        const auto ca = const_i[a];
        const auto cb = const_i[b];

        // Propagate IntRange and elide proven-safe checked overflow.
        if (inst.op == SsaOp::kAdd && !inst.type.IsUnsigned() &&
            inst.type.ScalarBits() == 64U) {
          __extension__ using I128 = __int128;
          const I128 lo = static_cast<I128>(ranges[a].lo) + ranges[b].lo;
          const I128 hi = static_cast<I128>(ranges[a].hi) + ranges[b].hi;
          if (lo >= INT64_MIN && hi <= INT64_MAX) {
            ranges[id] =
                IntRange{static_cast<int64_t>(lo), static_cast<int64_t>(hi)};
            if (inst.check_mode == SsaCheckMode::kCheckedOvf) {
              inst.check_mode = SsaCheckMode::kNsw;
              ++stats.ovf_checks_elided;
            }
          }
        } else if (inst.op == SsaOp::kSub && !inst.type.IsUnsigned() &&
                   inst.type.ScalarBits() == 64U) {
          __extension__ using I128 = __int128;
          const I128 lo = static_cast<I128>(ranges[a].lo) - ranges[b].hi;
          const I128 hi = static_cast<I128>(ranges[a].hi) - ranges[b].lo;
          if (lo >= INT64_MIN && hi <= INT64_MAX) {
            ranges[id] =
                IntRange{static_cast<int64_t>(lo), static_cast<int64_t>(hi)};
            if (inst.check_mode == SsaCheckMode::kCheckedOvf) {
              inst.check_mode = SsaCheckMode::kNsw;
              ++stats.ovf_checks_elided;
            }
          }
        }

        // Constant folding for scalar & uniform-splat integer ops.
        if (ca && cb && inst.check_mode != SsaCheckMode::kCheckedOvf) {
          std::optional<int64_t> folded;
          const uint64_t ua = static_cast<uint64_t>(*ca);
          const uint64_t ub = static_cast<uint64_t>(*cb);
          switch (inst.op) {
            case SsaOp::kAdd:
              folded = static_cast<int64_t>(ua + ub);
              break;
            case SsaOp::kSub:
              folded = static_cast<int64_t>(ua - ub);
              break;
            case SsaOp::kMul:
              folded = static_cast<int64_t>(ua * ub);
              break;
            case SsaOp::kAnd:
              folded = static_cast<int64_t>(ua & ub);
              break;
            case SsaOp::kOr:
              folded = static_cast<int64_t>(ua | ub);
              break;
            case SsaOp::kXor:
              folded = static_cast<int64_t>(ua ^ ub);
              break;
            case SsaOp::kShl:
              if (ub < inst.type.ScalarBits()) {
                folded = static_cast<int64_t>(ua << ub);
              }
              break;
            case SsaOp::kLShr:
              if (ub < inst.type.ScalarBits()) {
                folded = static_cast<int64_t>(ua >> ub);
              }
              break;
            default:
              break;
          }
          if (folded) {
            inst.op = SsaOp::kConstInt;
            inst.op_count = 0;
            inst.imm = *folded;
            const_i[id] = *folded;
            ranges[id] = IntRange{*folded, *folded};
            ++stats.constants_folded;
            continue;
          }
        }

        // Algebraic identities & power-of-two strength reduction.
        if (inst.check_mode != SsaCheckMode::kCheckedOvf) {
          if (inst.op == SsaOp::kAdd && cb && *cb == 0) {
            ReplaceAllUses(prog, id, a);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kAdd && ca && *ca == 0) {
            ReplaceAllUses(prog, id, b);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kSub && cb && *cb == 0) {
            ReplaceAllUses(prog, id, a);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kMul && cb && *cb == 1) {
            ReplaceAllUses(prog, id, a);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kMul && ca && *ca == 1) {
            ReplaceAllUses(prog, id, b);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kMul && (cb || ca)) {
            const bool from_lhs = !cb && ca.has_value();
            const int64_t factor = from_lhs ? *ca : *cb;
            unsigned sh = 0;
            if (IsPow2Positive(factor, &sh) && sh > 0 &&
                sh < inst.type.ScalarBits()) {
              // Replace `mul x, 2^sh` (or `mul 2^sh, x`) -> `shl x, sh`.
              const auto sh_id = static_cast<SsaValueId>(prog.insts.size());
              SsaInst sh_c;
              sh_c.op = SsaOp::kConstInt;
              sh_c.type = inst.type;
              sh_c.imm = static_cast<int64_t>(sh);
              prog.insts.push_back(sh_c);
              const_i.push_back(static_cast<int64_t>(sh));
              ranges.push_back(
                  IntRange{static_cast<int64_t>(sh), static_cast<int64_t>(sh)});
              reg.insts.insert(reg.insts.begin() + static_cast<ptrdiff_t>(idx),
                               sh_id);
              ++idx;
              prog.insts[id].op = SsaOp::kShl;
              if (from_lhs) {
                prog.operand_pool[prog.insts[id].op_begin] = b;
              }
              prog.operand_pool[prog.insts[id].op_begin + 1U] = sh_id;
              ++stats.strength_reduced;
              continue;
            }
          }
          if (inst.op == SsaOp::kAnd && a == b) {
            ReplaceAllUses(prog, id, a);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kOr && a == b) {
            ReplaceAllUses(prog, id, a);
            ++stats.strength_reduced;
            continue;
          }
        }
      }

      // Select(cond, x, x) -> x; Select(const_bool, t, f) -> t/f.
      if (inst.op == SsaOp::kSelect && inst.op_count == 3U) {
        const SsaValueId c = prog.Operand(id, 0);
        const SsaValueId t = prog.Operand(id, 1);
        const SsaValueId f = prog.Operand(id, 2);
        if (t == f) {
          ReplaceAllUses(prog, id, t);
          ++stats.strength_reduced;
        } else if (const_i[c]) {
          ReplaceAllUses(prog, id, *const_i[c] != 0 ? t : f);
          ++stats.constants_folded;
        }
      }
    }
  };
  walk(walk, prog.entry_region);
}

// Pass 2: Dominator-tree scoped hash-consing GVN + effect-aware DCE (A1-4).
void RunGvnDcePass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  auto is_gvn_eligible = [&](const SsaInst& inst) noexcept -> bool {
    if (inst.op == SsaOp::kArg || inst.op == SsaOp::kRegionArg ||
        inst.op == SsaOp::kAllocaScratch || inst.HasSideEffect()) {
      return false;
    }
    if (inst.op == SsaOp::kLoad || inst.op == SsaOp::kLoadAt ||
        inst.op == SsaOp::kLoadBit) {
      if (inst.op_count == 0) return false;
      const SsaValueId ptr = prog.operand_pool[inst.op_begin];
      const uint8_t alias = prog.insts[ptr].type.alias_set;
      const auto* dom = prog.FindAliasDomain(alias);
      return dom != nullptr && dom->readonly;
    }
    return true;
  };

  struct ExprKey {
    SsaOp op;
    SsaType type;
    SsaCheckMode check;
    SsaCmpPred pred;
    uint32_t aux;
    int64_t imm;
    std::vector<SsaValueId> ops;
    bool operator==(const ExprKey&) const = default;
  };
  struct ExprHash {
    size_t operator()(const ExprKey& k) const noexcept {
      uint64_t h = HashUint64((static_cast<uint64_t>(k.op) << 32U) ^
                              (static_cast<uint64_t>(k.type.kind) << 24U) ^
                              (static_cast<uint64_t>(k.type.lanes) << 16U) ^
                              (static_cast<uint64_t>(k.type.alias_set) << 8U) ^
                              static_cast<uint64_t>(k.pred));
      h = HashUint64(h ^ static_cast<uint64_t>(k.imm) ^
                     (static_cast<uint64_t>(k.aux) << 32U));
      for (const SsaValueId v : k.ops) {
        h = HashUint64(h ^ (static_cast<uint64_t>(v) + 0x9E3779B97F4A7C15ULL));
      }
      return static_cast<size_t>(h);
    }
  };

  std::unordered_map<ExprKey, SsaValueId, ExprHash> table;
  auto gvn_walk = [&](auto&& self, SsaRegionId rid) -> void {
    std::vector<ExprKey> inserted;
    SsaRegion& reg = prog.regions[rid];
    for (const SsaInstId id : reg.insts) {
      SsaInst& inst = prog.insts[id];
      if (inst.op == SsaOp::kRegion) {
        self(self, inst.sub_region);
        const SsaRegion& sub = prog.regions[inst.sub_region];
        if (sub.kind == SsaRegionKind::kIf &&
            sub.else_region != kInvalidSsaRegion) {
          self(self, sub.else_region);
        }
        for (const SsaRegionId sr : sub.sub_stages) self(self, sr);
        continue;
      }
      if (!is_gvn_eligible(inst)) continue;

      if (inst.op_count == 2U && IsCommutative(inst.op, inst.cmp_pred)) {
        SsaValueId& lhs = prog.operand_pool[inst.op_begin];
        SsaValueId& rhs = prog.operand_pool[inst.op_begin + 1U];
        if (lhs > rhs) std::swap(lhs, rhs);
      }
      ExprKey key;
      key.op = inst.op;
      key.type = inst.type;
      key.check = inst.check_mode;
      key.pred = inst.cmp_pred;
      key.aux = inst.aux;
      key.imm = inst.imm;
      const auto ops = prog.Operands(id);
      key.ops.assign(ops.begin(), ops.end());

      if (const auto it = table.find(key); it != table.end()) {
        ReplaceAllUses(prog, id, it->second);
        ++stats.gvn_eliminated;
      } else {
        table.emplace(key, id);
        inserted.push_back(std::move(key));
      }
    }
    for (const auto& k : inserted) table.erase(k);
  };
  gvn_walk(gvn_walk, prog.entry_region);

  // Mark-and-sweep effect-aware DCE.
  std::vector<uint8_t> live(prog.insts.size(), 0);
  std::vector<SsaValueId> worklist;
  auto mark = [&](SsaValueId v) {
    if (v < live.size() && live[v] == 0) {
      live[v] = 1;
      worklist.push_back(v);
    }
  };
  auto seed_roots = [&](auto&& self, SsaRegionId rid) -> void {
    const SsaRegion& reg = prog.regions[rid];
    if (reg.loop_begin != kInvalidSsaValue) mark(reg.loop_begin);
    if (reg.loop_end != kInvalidSsaValue) mark(reg.loop_end);
    if (reg.loop_step != kInvalidSsaValue) mark(reg.loop_step);
    for (const SsaValueId c : reg.carried_inits) mark(c);
    for (const SsaInstId id : reg.insts) {
      const SsaInst& inst = prog.insts[id];
      if (inst.HasSideEffect() || inst.op == SsaOp::kArg ||
          inst.op == SsaOp::kRegionArg || inst.op == SsaOp::kRegionResult) {
        mark(id);
      }
      if (inst.op == SsaOp::kRegion) {
        self(self, inst.sub_region);
        const SsaRegion& sub = prog.regions[inst.sub_region];
        if (sub.kind == SsaRegionKind::kIf &&
            sub.else_region != kInvalidSsaRegion) {
          self(self, sub.else_region);
        }
        for (const SsaRegionId sr : sub.sub_stages) self(self, sr);
      }
    }
  };
  seed_roots(seed_roots, prog.entry_region);

  while (!worklist.empty()) {
    const SsaValueId cur = worklist.back();
    worklist.pop_back();
    for (const SsaValueId op : prog.Operands(cur)) {
      mark(op);
    }
  }

  for (auto& reg : prog.regions) {
    const size_t before = reg.insts.size();
    std::erase_if(reg.insts, [&](SsaInstId id) { return live[id] == 0; });
    stats.dce_eliminated += (before - reg.insts.size());
  }
}

// Pass 3: Loop-Invariant Code Motion (LICM) across structured loops (A2-1).
void RunLicmPass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  auto is_loop = [](SsaRegionKind k) noexcept {
    return k == SsaRegionKind::kLoopTile || k == SsaRegionKind::kLoopWord64 ||
           k == SsaRegionKind::kLoopVec || k == SsaRegionKind::kLoopWhile ||
           k == SsaRegionKind::kLoopStateMachine ||
           k == SsaRegionKind::kLoopRun;
  };
  auto is_hoistable = [&](const SsaInst& inst) noexcept -> bool {
    if (inst.op == SsaOp::kArg || inst.op == SsaOp::kRegionArg ||
        inst.op == SsaOp::kAllocaScratch || inst.op == SsaOp::kDescLoad ||
        inst.HasSideEffect()) {
      return false;
    }
    if (inst.op == SsaOp::kLoad || inst.op == SsaOp::kLoadAt ||
        inst.op == SsaOp::kLoadBit) {
      if (inst.op_count == 0) return false;
      const uint8_t alias =
          prog.insts[prog.operand_pool[inst.op_begin]].type.alias_set;
      const auto* dom = prog.FindAliasDomain(alias);
      return dom != nullptr && dom->readonly;
    }
    return true;
  };

  // Bottom-up walk so nested loops hoist outward one level at a time.
  auto licm = [&](auto&& self, SsaRegionId rid) -> void {
    SsaRegion& reg = prog.regions[rid];
    for (size_t i = 0; i < reg.insts.size(); ++i) {
      const SsaInstId reg_inst_id = reg.insts[i];
      if (prog.insts[reg_inst_id].op != SsaOp::kRegion) continue;
      const SsaRegionId sub_id = prog.insts[reg_inst_id].sub_region;
      self(self, sub_id);
      if (prog.regions[sub_id].kind == SsaRegionKind::kIf &&
          prog.regions[sub_id].else_region != kInvalidSsaRegion) {
        self(self, prog.regions[sub_id].else_region);
      }
      for (const SsaRegionId sr : prog.regions[sub_id].sub_stages) {
        self(self, sr);
      }
      if (!is_loop(prog.regions[sub_id].kind)) continue;

      // Collect all values defined inside `sub_id` (including nested regions).
      std::unordered_set<SsaValueId> defined_inside;
      auto collect_defs = [&](auto&& rec, SsaRegionId r) -> void {
        for (const SsaInstId id : prog.regions[r].insts) {
          defined_inside.insert(id);
          if (prog.insts[id].op == SsaOp::kRegion) {
            rec(rec, prog.insts[id].sub_region);
            const auto& sr = prog.regions[prog.insts[id].sub_region];
            if (sr.kind == SsaRegionKind::kIf &&
                sr.else_region != kInvalidSsaRegion) {
              rec(rec, sr.else_region);
            }
            for (const SsaRegionId ss : sr.sub_stages) rec(rec, ss);
          }
        }
      };
      collect_defs(collect_defs, sub_id);

      std::vector<SsaInstId> hoisted;
      std::vector<SsaInstId> remaining;
      remaining.reserve(prog.regions[sub_id].insts.size());
      for (const SsaInstId id : prog.regions[sub_id].insts) {
        const SsaInst& inst = prog.insts[id];
        bool invariant = is_hoistable(inst);
        if (invariant) {
          for (const SsaValueId op : prog.Operands(id)) {
            if (defined_inside.contains(op)) {
              invariant = false;
              break;
            }
          }
        }
        if (invariant) {
          defined_inside.erase(id);
          hoisted.push_back(id);
        } else {
          remaining.push_back(id);
        }
      }
      if (!hoisted.empty()) {
        prog.regions[sub_id].insts = std::move(remaining);
        reg.insts.insert(reg.insts.begin() + static_cast<ptrdiff_t>(i),
                         hoisted.begin(), hoisted.end());
        i += hoisted.size();
        stats.hoisted_licm += hoisted.size();
      }
    }
  };
  licm(licm, prog.entry_region);
}

// Pass 4: L1 Micro-Buffer Decoupled Fusion (A3-3).
// Recognizes a `kLoopVec(lanes=1)` inside a `kLoopTile(tile_rows<=1024)` that
// computes a pure vectorizable prefix (`LoadAt` from readonly domains + ALU +
// `HashInt64` / `HashCombine64`) followed by a random-access/stateful suffix
// (`Prefetch` / `kLoopWhile` / non-readonly `Store`). Splits the loop inside
// the same L1 tile into a `<W x i64>` SIMD prefix writing cut values into
// disjoint L1 scratch micro-buffers + a tight suffix loop reading those L1
// micro-buffers.
void RunMicroBufferPass(LambSsaProgram& prog, const LambSsaOptOptions& opts,
                        LambSsaOptStats& stats) {
  const uint8_t W = opts.target_vec_lanes_64;
  if (W < 2U) return;

  auto is_vec_op = [&](const SsaInst& inst) noexcept -> bool {
    if (inst.type.kind != SsaScalarKind::kI64 &&
        inst.type.kind != SsaScalarKind::kU64) {
      return false;
    }
    switch (inst.op) {
      case SsaOp::kConstInt:
      case SsaOp::kAdd:
      case SsaOp::kSub:
      case SsaOp::kMul:
      case SsaOp::kAnd:
      case SsaOp::kOr:
      case SsaOp::kXor:
      case SsaOp::kShl:
      case SsaOp::kLShr:
      case SsaOp::kAShr:
      case SsaOp::kHashInt64:
      case SsaOp::kHashCombine64:
        return inst.check_mode != SsaCheckMode::kCheckedOvf;
      case SsaOp::kLoadAt: {
        const SsaValueId base = prog.operand_pool[inst.op_begin];
        const auto* dom = prog.FindAliasDomain(prog.insts[base].type.alias_set);
        return dom != nullptr && dom->readonly;
      }
      default:
        return false;
    }
  };

  const size_t initial_region_count = prog.regions.size();
  for (size_t rid = 0; rid < initial_region_count; ++rid) {
    if (prog.regions[rid].kind != SsaRegionKind::kLoopTile ||
        prog.regions[rid].tile_rows == 0 ||
        prog.regions[rid].tile_rows > 1024U) {
      continue;
    }
    const uint32_t tile_rows = prog.regions[rid].tile_rows;
    SsaValueId tile_iv = kInvalidSsaValue;
    for (const SsaInstId ti : prog.regions[rid].insts) {
      const SsaInst& tin = prog.insts[ti];
      if (tin.op == SsaOp::kRegionArg && tin.aux == 0U) {
        tile_iv = ti;
        break;
      }
    }
    if (tile_iv == kInvalidSsaValue) continue;

    for (size_t pos = 0; pos < prog.regions[rid].insts.size(); ++pos) {
      const SsaInstId r_inst = prog.regions[rid].insts[pos];
      if (prog.insts[r_inst].op != SsaOp::kRegion) continue;
      const SsaRegionId loop_id = prog.insts[r_inst].sub_region;
      if (prog.regions[loop_id].kind != SsaRegionKind::kLoopVec ||
          prog.regions[loop_id].lanes != 1U) {
        continue;
      }
      // Require the inner loop to start at `tile_iv` so `(iv - lb)` is bounded
      // by `tile_rows` and safe to index the L1 stack scratch buffer.
      if (prog.regions[loop_id].loop_begin != tile_iv) continue;
      if (prog.regions[loop_id].insts.size() < 4U) continue;

      const std::string loop_tag = prog.regions[loop_id].tag;
      const SsaValueId lb = prog.regions[loop_id].loop_begin;
      const SsaValueId le = prog.regions[loop_id].loop_end;
      const std::vector<SsaInstId> loop_insts = prog.regions[loop_id].insts;

      // Identify the IV (`kRegionArg` with aux==0) and check for a non-empty
      // vectorizable prefix that includes at least one `kHashInt64` or
      // `kHashCombine64` (highest SIMD-vs-random-access payoff) followed by a
      // stateful/random-access suffix.
      SsaValueId iv = kInvalidSsaValue;
      size_t body_start = 0;
      for (; body_start < loop_insts.size(); ++body_start) {
        const SsaInst& in = prog.insts[loop_insts[body_start]];
        if (in.op != SsaOp::kRegionArg) break;
        if (in.aux == 0U) iv = loop_insts[body_start];
      }
      if (iv == kInvalidSsaValue) continue;

      size_t split_at = body_start;
      bool saw_hash = false;
      std::unordered_set<SsaValueId> prefix_set;
      prefix_set.insert(iv);
      for (; split_at < loop_insts.size(); ++split_at) {
        const SsaInstId iid = loop_insts[split_at];
        const SsaInst& in = prog.insts[iid];
        if (!is_vec_op(in)) break;
        // Require LoadAt to index directly by `iv`, and disallow raw `iv` in
        // vector ALU ops (keeps all vector prefix ops uniformly <W x i64>).
        if (in.op == SsaOp::kLoadAt && prog.Operand(iid, 1) != iv) break;
        bool ops_ok = true;
        const auto ops = prog.Operands(iid);
        for (size_t oi = 0; oi < ops.size(); ++oi) {
          const SsaValueId op = ops[oi];
          if (op == iv && !(in.op == SsaOp::kLoadAt && oi == 1U)) {
            ops_ok = false;
            break;
          }
          bool in_loop = false;
          for (const SsaInstId li : loop_insts) {
            if (li == op) {
              in_loop = true;
              break;
            }
          }
          if (in_loop && !prefix_set.contains(op)) {
            ops_ok = false;
            break;
          }
        }
        if (!ops_ok) break;
        if (in.op == SsaOp::kHashInt64 || in.op == SsaOp::kHashCombine64) {
          saw_hash = true;
        }
        prefix_set.insert(iid);
      }
      if (!saw_hash || split_at >= loop_insts.size() - 1U) continue;

      // Find all prefix values consumed by the suffix (the minimal cut set).
      std::unordered_set<SsaValueId> suffix_uses;
      auto collect_uses = [&](auto&& rec, SsaRegionId r,
                              size_t start_idx) -> void {
        const auto& ins = prog.regions[r].insts;
        for (size_t k = start_idx; k < ins.size(); ++k) {
          const SsaInstId iid = ins[k];
          for (const SsaValueId op : prog.Operands(iid)) {
            if (op != iv && prefix_set.contains(op)) suffix_uses.insert(op);
          }
          if (prog.insts[iid].op == SsaOp::kRegion) {
            const SsaRegionId sub = prog.insts[iid].sub_region;
            const auto& sr = prog.regions[sub];
            if (sr.loop_begin != kInvalidSsaValue && sr.loop_begin != iv &&
                prefix_set.contains(sr.loop_begin)) {
              suffix_uses.insert(sr.loop_begin);
            }
            if (sr.loop_end != kInvalidSsaValue && sr.loop_end != iv &&
                prefix_set.contains(sr.loop_end)) {
              suffix_uses.insert(sr.loop_end);
            }
            for (const SsaValueId c : sr.carried_inits) {
              if (c != iv && prefix_set.contains(c)) suffix_uses.insert(c);
            }
            rec(rec, sub, 0);
            if (sr.kind == SsaRegionKind::kIf &&
                sr.else_region != kInvalidSsaRegion) {
              rec(rec, sr.else_region, 0);
            }
            for (const SsaRegionId ss : sr.sub_stages) rec(rec, ss, 0);
          }
        }
      };
      collect_uses(collect_uses, loop_id, split_at);
      if (suffix_uses.empty() || suffix_uses.size() > 4U) continue;

      // Order cut values deterministically.
      std::vector<SsaValueId> cut_vals;
      for (size_t k = body_start; k < split_at; ++k) {
        if (suffix_uses.contains(loop_insts[k])) {
          cut_vals.push_back(loop_insts[k]);
        }
      }

      // Allocate one disjoint L1 micro-buffer per cut value in entry_region.
      const size_t n_cut = cut_vals.size();
      std::vector<SsaValueId> scratch_ptrs;
      scratch_ptrs.reserve(n_cut);
      for (size_t c = 0; c < n_cut; ++c) {
        const auto alias_id =
            static_cast<uint8_t>(prog.alias_domains.size() + 1U);
        prog.alias_domains.push_back(SsaAliasDomain{
            .id = alias_id,
            .name = "l1_mbuf_" + std::to_string(alias_id),
            .readonly = false,
            .exact_call_group = false,
        });
        const auto alloc_id = static_cast<SsaValueId>(prog.insts.size());
        SsaInst alloc;
        alloc.op = SsaOp::kAllocaScratch;
        alloc.type = SsaType::Ptr(alias_id);
        alloc.aux = tile_rows;
        alloc.imm = 8;
        prog.insts.push_back(alloc);
        // Place alloca at entry_region right after kArg instructions.
        auto& entry_insts = prog.regions[prog.entry_region].insts;
        size_t insert_at = 0;
        while (insert_at < entry_insts.size() &&
               prog.insts[entry_insts[insert_at]].op == SsaOp::kArg) {
          ++insert_at;
        }
        entry_insts.insert(
            entry_insts.begin() + static_cast<ptrdiff_t>(insert_at), alloc_id);
        scratch_ptrs.push_back(alloc_id);
      }

      // Build vectorized prefix loop + scalar tail loop preceding `r_inst` in
      // `rid`, writing cut_vals[c] into scratch_ptrs[c][row - loop_begin].
      const std::vector<SsaInstId> prefix_insts(
          loop_insts.begin() + static_cast<ptrdiff_t>(body_start),
          loop_insts.begin() + static_cast<ptrdiff_t>(split_at));

      auto make_inst = [&](SsaRegionId dst_r, SsaInst inst,
                           std::span<const SsaValueId> ops) -> SsaValueId {
        const auto nid = static_cast<SsaValueId>(prog.insts.size());
        inst.op_begin = static_cast<uint32_t>(prog.operand_pool.size());
        inst.op_count = static_cast<uint32_t>(ops.size());
        prog.operand_pool.insert(prog.operand_pool.end(), ops.begin(),
                                 ops.end());
        prog.insts.push_back(inst);
        prog.regions[dst_r].insts.push_back(nid);
        return nid;
      };

      // Emit `vec_len = ((le - lb) & ~(W-1)) + lb` into tile region before
      // loop.
      std::vector<SsaInstId> tile_prefix_emitted;
      auto emit_in_tile = [&](SsaInst inst,
                              std::span<const SsaValueId> ops) -> SsaValueId {
        const auto nid = static_cast<SsaValueId>(prog.insts.size());
        inst.op_begin = static_cast<uint32_t>(prog.operand_pool.size());
        inst.op_count = static_cast<uint32_t>(ops.size());
        prog.operand_pool.insert(prog.operand_pool.end(), ops.begin(),
                                 ops.end());
        prog.insts.push_back(inst);
        tile_prefix_emitted.push_back(nid);
        return nid;
      };
      const SsaValueId n_rows =
          emit_in_tile(SsaInst{.op = SsaOp::kSub, .type = SsaType::I64()},
                       std::array{le, lb});
      const SsaValueId mask_c =
          emit_in_tile(SsaInst{.op = SsaOp::kConstInt,
                               .type = SsaType::I64(),
                               .imm = ~static_cast<int64_t>(W - 1U)},
                       {});
      const SsaValueId vec_n =
          emit_in_tile(SsaInst{.op = SsaOp::kAnd, .type = SsaType::I64()},
                       std::array{n_rows, mask_c});
      const SsaValueId vec_end =
          emit_in_tile(SsaInst{.op = SsaOp::kAdd, .type = SsaType::I64()},
                       std::array{lb, vec_n});

      auto emit_prefix_loop = [&](uint8_t lane_w, SsaValueId l_begin,
                                  SsaValueId l_end, const std::string& tag) {
        const auto pr_id = static_cast<SsaRegionId>(prog.regions.size());
        SsaRegion pr;
        pr.kind = SsaRegionKind::kLoopVec;
        pr.parent = static_cast<SsaRegionId>(rid);
        pr.tag = tag;
        pr.lanes = lane_w;
        pr.loop_begin = l_begin;
        pr.loop_end = l_end;
        pr.nuw_step = true;
        pr.disable_vec_unroll = true;
        prog.regions.push_back(std::move(pr));

        const SsaValueId p_iv = make_inst(
            pr_id,
            SsaInst{.op = SsaOp::kRegionArg, .type = SsaType::I64(), .aux = 0},
            {});
        const SsaValueId rel_idx =
            make_inst(pr_id, SsaInst{.op = SsaOp::kSub, .type = SsaType::I64()},
                      std::array{p_iv, lb});

        std::unordered_map<SsaValueId, SsaValueId> remap;
        remap[iv] = p_iv;
        for (const SsaInstId old_id : prefix_insts) {
          const SsaInst old_inst = prog.insts[old_id];
          SsaInst cloned = old_inst;
          cloned.type = old_inst.type.WithLanes(lane_w);
          std::vector<SsaValueId> new_ops;
          const auto old_ops = prog.Operands(old_id);
          new_ops.reserve(old_ops.size());
          for (size_t oi = 0; oi < old_ops.size(); ++oi) {
            const SsaValueId ov = old_ops[oi];
            if (const auto it = remap.find(ov); it != remap.end()) {
              new_ops.push_back(it->second);
            } else if (old_inst.op == SsaOp::kLoadAt && oi == 0U) {
              // Base pointer stays scalar.
              new_ops.push_back(ov);
            } else if (lane_w > 1U && prog.insts[ov].type.lanes == 1U &&
                       prog.insts[ov].type.IsInt()) {
              const SsaValueId sp = make_inst(
                  pr_id,
                  SsaInst{.op = SsaOp::kSplat,
                          .type = prog.insts[ov].type.WithLanes(lane_w)},
                  std::array{ov});
              new_ops.push_back(sp);
            } else {
              new_ops.push_back(ov);
            }
          }
          remap[old_id] = make_inst(pr_id, cloned, new_ops);
        }
        for (size_t c = 0; c < n_cut; ++c) {
          (void)make_inst(
              pr_id,
              SsaInst{.op = SsaOp::kStoreAt, .type = SsaType::Void(), .aux = 8},
              std::array{scratch_ptrs[c], rel_idx, remap.at(cut_vals[c])});
        }
        (void)make_inst(
            pr_id, SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()}, {});
        SsaInst reg_op;
        reg_op.op = SsaOp::kRegion;
        reg_op.type = SsaType::Void();
        reg_op.sub_region = pr_id;
        (void)emit_in_tile(reg_op, {});
      };

      emit_prefix_loop(W, lb, vec_end, loop_tag + ".mbuf_v");
      emit_prefix_loop(1U, vec_end, le, loop_tag + ".mbuf_t");
      prog.is_explicit_simd = true;

      // Replace prefix instructions inside the original suffix loop with
      // L1 micro-buffer reads `scratch_ptrs[c][iv - lb]`.
      std::vector<SsaInstId> new_suffix_insts;
      new_suffix_insts.reserve(body_start + n_cut + 1U +
                               (loop_insts.size() - split_at));
      for (size_t k = 0; k < body_start; ++k) {
        new_suffix_insts.push_back(loop_insts[k]);
      }
      const auto suf_rel = static_cast<SsaValueId>(prog.insts.size());
      {
        SsaInst sub_op{.op = SsaOp::kSub, .type = SsaType::I64()};
        sub_op.op_begin = static_cast<uint32_t>(prog.operand_pool.size());
        sub_op.op_count = 2U;
        prog.operand_pool.push_back(iv);
        prog.operand_pool.push_back(lb);
        prog.insts.push_back(sub_op);
        new_suffix_insts.push_back(suf_rel);
      }
      for (size_t c = 0; c < n_cut; ++c) {
        const auto ld_id = static_cast<SsaValueId>(prog.insts.size());
        SsaInst ld{.op = SsaOp::kLoadAt, .type = SsaType::I64(), .aux = 8};
        ld.op_begin = static_cast<uint32_t>(prog.operand_pool.size());
        ld.op_count = 2U;
        prog.operand_pool.push_back(scratch_ptrs[c]);
        prog.operand_pool.push_back(suf_rel);
        prog.insts.push_back(ld);
        new_suffix_insts.push_back(ld_id);
        ReplaceAllUses(prog, cut_vals[c], ld_id);
      }
      for (size_t k = split_at; k < loop_insts.size(); ++k) {
        new_suffix_insts.push_back(loop_insts[k]);
      }
      prog.regions[loop_id].insts = std::move(new_suffix_insts);

      // Insert the vectorized micro-buffer fill before `r_inst` in `rid`.
      prog.regions[rid].insts.insert(
          prog.regions[rid].insts.begin() + static_cast<ptrdiff_t>(pos),
          tile_prefix_emitted.begin(), tile_prefix_emitted.end());
      pos += tile_prefix_emitted.size();
      ++stats.micro_buffers_inserted;
    }
  }
}

// Pass 5: AMAC State-Machine accounting & ring validation (A5-1).
void RunAmacPrepPass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  for (auto& reg : prog.regions) {
    if (reg.kind == SsaRegionKind::kLoopStateMachine) {
      if (reg.amac_ring_size < 4U) reg.amac_ring_size = 8U;
      if (reg.amac_ring_size > 16U) reg.amac_ring_size = 16U;
      ++stats.amac_loops_lowered;
    }
  }
}

// Pass 6: Error-Barrier Sinking (A4-5).
// Upgrades loop-internal `kErrorBarrier(kPerLane)` to `kPostLoop` when the
// enclosing loop has no irreversible side effects before the barrier.
void RunErrorSinkPass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  for (auto& reg : prog.regions) {
    if (reg.kind != SsaRegionKind::kLoopVec &&
        reg.kind != SsaRegionKind::kLoopWord64) {
      continue;
    }
    bool saw_write = false;
    for (const SsaInstId id : reg.insts) {
      SsaInst& inst = prog.insts[id];
      if (inst.op == SsaOp::kStore || inst.op == SsaOp::kStoreAt ||
          inst.op == SsaOp::kCompressStore || inst.op == SsaOp::kCallCold) {
        saw_write = true;
      } else if (inst.op == SsaOp::kErrorBarrier && !saw_write &&
                 inst.aux == static_cast<uint32_t>(
                                 StageProgram::BarrierMode::kPerLane)) {
        inst.aux = static_cast<uint32_t>(StageProgram::BarrierMode::kPostLoop);
        ++stats.error_barriers_sunk;
      }
    }
  }
}

const char* OpName(SsaOp op) noexcept {
  switch (op) {
    case SsaOp::kArg:
      return "arg";
    case SsaOp::kRegionArg:
      return "reg_arg";
    case SsaOp::kConstInt:
      return "const.i";
    case SsaOp::kConstF64:
      return "const.f64";
    case SsaOp::kConstNullPtr:
      return "const.null";
    case SsaOp::kAllocaScratch:
      return "scratch";
    case SsaOp::kDescLoad:
      return "desc.load";
    case SsaOp::kGep:
      return "gep";
    case SsaOp::kLoad:
      return "load";
    case SsaOp::kLoadAt:
      return "load_at";
    case SsaOp::kStore:
      return "store";
    case SsaOp::kStoreAt:
      return "store_at";
    case SsaOp::kLoadBit:
      return "load_bit";
    case SsaOp::kGather:
      return "gather";
    case SsaOp::kCompressStore:
      return "compress_store";
    case SsaOp::kPrefetch:
      return "prefetch";
    case SsaOp::kIsNullPtr:
      return "is_null_ptr";
    case SsaOp::kIsNotNullPtr:
      return "is_not_null_ptr";
    case SsaOp::kAdd:
      return "add";
    case SsaOp::kSub:
      return "sub";
    case SsaOp::kMul:
      return "mul";
    case SsaOp::kSDiv:
      return "sdiv";
    case SsaOp::kSRem:
      return "srem";
    case SsaOp::kUDiv:
      return "udiv";
    case SsaOp::kURem:
      return "urem";
    case SsaOp::kNeg:
      return "neg";
    case SsaOp::kAnd:
      return "and";
    case SsaOp::kOr:
      return "or";
    case SsaOp::kXor:
      return "xor";
    case SsaOp::kNot:
      return "not";
    case SsaOp::kShl:
      return "shl";
    case SsaOp::kLShr:
      return "lshr";
    case SsaOp::kAShr:
      return "ashr";
    case SsaOp::kPopcnt:
      return "popcnt";
    case SsaOp::kCttz:
      return "cttz";
    case SsaOp::kBlsr:
      return "blsr";
    case SsaOp::kByteSwap:
      return "bswap";
    case SsaOp::kFAdd:
      return "fadd";
    case SsaOp::kFSub:
      return "fsub";
    case SsaOp::kFMul:
      return "fmul";
    case SsaOp::kFDiv:
      return "fdiv";
    case SsaOp::kFNeg:
      return "fneg";
    case SsaOp::kFAbs:
      return "fabs";
    case SsaOp::kFSqrt:
      return "fsqrt";
    case SsaOp::kFFloor:
      return "ffloor";
    case SsaOp::kFCeil:
      return "fceil";
    case SsaOp::kFTrunc:
      return "ftrunc";
    case SsaOp::kFRound:
      return "fround";
    case SsaOp::kIsFinite:
      return "is_finite";
    case SsaOp::kIsInf:
      return "is_inf";
    case SsaOp::kIsNaN:
      return "is_nan";
    case SsaOp::kICmp:
      return "icmp";
    case SsaOp::kFCmp:
      return "fcmp";
    case SsaOp::kInRange:
      return "in_range";
    case SsaOp::kSelect:
      return "select";
    case SsaOp::kSExt:
      return "sext";
    case SsaOp::kZExt:
      return "zext";
    case SsaOp::kTrunc:
      return "trunc";
    case SsaOp::kSIToFP:
      return "sitofp";
    case SsaOp::kUIToFP:
      return "uitofp";
    case SsaOp::kFPToSI:
      return "fptosi";
    case SsaOp::kBitCast:
      return "bitcast";
    case SsaOp::kSplat:
      return "splat";
    case SsaOp::kIota:
      return "iota";
    case SsaOp::kExtractLane:
      return "extract";
    case SsaOp::kInsertLane:
      return "insert";
    case SsaOp::kBitMask:
      return "bitmask";
    case SsaOp::kReduceAdd:
      return "reduce.add";
    case SsaOp::kReduceOr:
      return "reduce.or";
    case SsaOp::kReduceAnd:
      return "reduce.and";
    case SsaOp::kReduceSMin:
      return "reduce.smin";
    case SsaOp::kReduceSMax:
      return "reduce.smax";
    case SsaOp::kHashInt64:
      return "hash.i64";
    case SsaOp::kHashCombine64:
      return "hash.combine64";
    case SsaOp::kSwissTagMatch16:
      return "swiss.tag16";
    case SsaOp::kFastLanesUnpack:
      return "fastlanes.unpack";
    case SsaOp::kSimdByteLut16:
      return "simd.lut16";
    case SsaOp::kExactF64WinStep:
      return "exactf64.winstep";
    case SsaOp::kTwoSumAdd:
      return "twosum.add";
    case SsaOp::kRegion:
      return "region";
    case SsaOp::kRegionResult:
      return "region.res";
    case SsaOp::kYield:
      return "yield";
    case SsaOp::kBreakIf:
      return "break_if";
    case SsaOp::kErrorAccum:
      return "err.accum";
    case SsaOp::kErrorBarrier:
      return "err.barrier";
    case SsaOp::kGuardAssume:
      return "guard.assume";
    case SsaOp::kCallBc:
      return "call.bc";
    case SsaOp::kCallCold:
      return "call.cold";
    case SsaOp::kCallInternal:
      return "call.internal";
    case SsaOp::kConstTablePtr:
      return "const.table";
    case SsaOp::kReturn:
      return "ret";
  }
  return "unknown";
}

}  // namespace

StatusOr<LambSsaOptStats> OptimizeLambSsa(LambSsaProgram& prog,
                                          const LambSsaOptOptions& opts) {
  if (auto st = VerifyLambSsa(prog); !st.ok()) return st;
  LambSsaOptStats stats;
  auto opt_one = [&](LambSsaProgram& p) {
    if (opts.enable_lattice_fold) RunLatticeFoldPass(p, stats);
    if (opts.enable_gvn_dce) RunGvnDcePass(p, stats);
    if (opts.enable_licm) RunLicmPass(p, stats);
    if (opts.enable_micro_buffer) RunMicroBufferPass(p, opts, stats);
    if (opts.enable_amac_lower) RunAmacPrepPass(p, stats);
    if (opts.enable_error_sink) RunErrorSinkPass(p, stats);
    if (opts.enable_gvn_dce) RunGvnDcePass(p, stats);
  };
  for (auto& helper : prog.helpers) opt_one(helper);
  opt_one(prog);
  if (auto st = VerifyLambSsa(prog); !st.ok()) return st;
  return stats;
}

std::string ExplainLambSsa(const LambSsaProgram& prog) {
  std::ostringstream out;
  out << "func @" << prog.fn_name
      << (prog.is_explicit_simd ? " [tier=A-Vec]" : " [tier=A-Scalar]")
      << " (aliases=" << prog.alias_domains.size() << ") {\n";
  auto dump_reg = [&](auto&& self, SsaRegionId rid, int indent) -> void {
    const SsaRegion& reg = prog.regions[rid];
    const std::string pad(static_cast<size_t>(indent * 2), ' ');
    out << pad << "region #" << rid << " [" << reg.tag
        << " lanes=" << static_cast<int>(reg.lanes);
    if (reg.tile_rows > 0) out << " tile=" << reg.tile_rows;
    if (reg.amac_ring_size > 0)
      out << " amac_ring=" << static_cast<int>(reg.amac_ring_size);
    out << "]:\n";
    for (const SsaInstId id : reg.insts) {
      const SsaInst& in = prog.insts[id];
      out << pad << "  %" << id << " = " << OpName(in.op);
      if (in.type.IsVector())
        out << "<" << static_cast<int>(in.type.lanes) << ">";
      if (in.type.kind == SsaScalarKind::kPtr && in.type.alias_set != 0) {
        out << "[a" << static_cast<int>(in.type.alias_set) << "]";
      }
      if (in.op_count > 0) {
        out << " (";
        for (uint32_t k = 0; k < in.op_count; ++k) {
          if (k > 0) out << ", ";
          out << "%" << prog.Operand(id, k);
        }
        out << ")";
      }
      if (in.op == SsaOp::kConstInt || in.op == SsaOp::kDescLoad ||
          in.op == SsaOp::kGep) {
        out << " imm=" << in.imm;
      }
      out << "\n";
      if (in.op == SsaOp::kRegion) {
        self(self, in.sub_region, indent + 2);
        const auto& sub = prog.regions[in.sub_region];
        if (sub.kind == SsaRegionKind::kIf &&
            sub.else_region != kInvalidSsaRegion) {
          self(self, sub.else_region, indent + 2);
        }
        for (const SsaRegionId sr : sub.sub_stages) {
          self(self, sr, indent + 2);
        }
      }
    }
  };
  if (!prog.regions.empty()) dump_reg(dump_reg, prog.entry_region, 1);
  out << "}\n";
  return out.str();
}

}  // namespace tinylamb
