/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/lamb_ssa.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

#include "common/hash.hpp"
#include "expression/stage_opt.hpp"

namespace tinylamb {

bool SsaInst::HasSideEffect() const noexcept {
  switch (op) {
    case SsaOp::kStore:
    case SsaOp::kStoreAt:
    case SsaOp::kMaskedStore:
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
                                       bool exact_call_group,
                                       bool immutable_lifetime) {
  const auto id = static_cast<uint8_t>(prog_.alias_domains.size() + 1U);
  prog_.alias_domains.push_back(SsaAliasDomain{
      .id = id,
      .name = std::move(name),
      .readonly = readonly,
      .exact_call_group = exact_call_group,
      .immutable_lifetime = immutable_lifetime,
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
      .words64 = {},
      .alias_set = alias_set,
      .is_mutable = false,
  });
  return id;
}

uint32_t LambSsaBuilder::AddConstTable64(std::string name,
                                         std::vector<uint64_t> words,
                                         uint8_t alias_set, bool is_mutable) {
  const auto id = static_cast<uint32_t>(prog_.const_tables.size());
  prog_.const_tables.push_back(SsaConstTable{
      .name = std::move(name),
      .words = {},
      .words64 = std::move(words),
      .bytes = {},
      .doubles = {},
      .alias_set = alias_set,
      .is_mutable = is_mutable,
  });
  return id;
}

uint32_t LambSsaBuilder::AddConstTableBytes(std::string name,
                                            std::vector<uint8_t> bytes,
                                            uint8_t alias_set) {
  const auto id = static_cast<uint32_t>(prog_.const_tables.size());
  prog_.const_tables.push_back(SsaConstTable{
      .name = std::move(name),
      .words = {},
      .words64 = {},
      .bytes = std::move(bytes),
      .doubles = {},
      .alias_set = alias_set,
      .is_mutable = false,
  });
  return id;
}

uint32_t LambSsaBuilder::AddConstTableF64(std::string name,
                                          std::vector<double> doubles,
                                          uint8_t alias_set) {
  const auto id = static_cast<uint32_t>(prog_.const_tables.size());
  prog_.const_tables.push_back(SsaConstTable{
      .name = std::move(name),
      .words = {},
      .words64 = {},
      .bytes = {},
      .doubles = std::move(doubles),
      .alias_set = alias_set,
      .is_mutable = false,
  });
  return id;
}

uint32_t LambSsaBuilder::AddHelper(LambSsaProgram helper) {
  helper.is_internal = true;
  if (!helper.const_tables.empty()) {
    const auto base = static_cast<uint32_t>(prog_.const_tables.size());
    for (auto& ct : helper.const_tables) {
      prog_.const_tables.push_back(std::move(ct));
    }
    helper.const_tables.clear();
    auto shift_ct = [&](auto&& self, LambSsaProgram& p) -> void {
      for (auto& inst : p.insts) {
        if (inst.op == SsaOp::kConstTablePtr) inst.aux += base;
      }
      for (auto& sub : p.helpers) self(self, sub);
    };
    shift_ct(shift_ct, helper);
  }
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
                                    SsaType ty, bool is_volatile) {
  const std::array<SsaValueId, 1> ops{desc_ptr};
  return Emit(SsaOp::kDescLoad, ty, ops, static_cast<int64_t>(byte_off), 0,
              SsaCheckMode::kWrap, SsaCmpPred::kEq, SsaBranchHint::kNone,
              is_volatile ? uint8_t{1} : uint8_t{0});
}

SsaValueId LambSsaBuilder::Gep(SsaValueId base, SsaValueId index,
                               uint32_t stride_bytes,
                               bool non_inbounds_freeze) {
  const std::array<SsaValueId, 2> ops{base, index};
  return Emit(SsaOp::kGep, prog_.insts[base].type, ops,
              static_cast<int64_t>(stride_bytes), 0, SsaCheckMode::kWrap,
              SsaCmpPred::kEq, SsaBranchHint::kNone,
              non_inbounds_freeze ? uint8_t{1} : uint8_t{0});
}

SsaValueId LambSsaBuilder::Load(SsaValueId ptr, SsaType ty, uint32_t align,
                                bool is_volatile) {
  const std::array<SsaValueId, 1> ops{ptr};
  return Emit(SsaOp::kLoad, ty, ops, 0, align != 0 ? align : ty.ElemBytes(),
              SsaCheckMode::kWrap, SsaCmpPred::kEq, SsaBranchHint::kNone,
              is_volatile ? uint8_t{1} : uint8_t{0});
}

SsaValueId LambSsaBuilder::LoadAt(SsaValueId base, SsaValueId index, SsaType ty,
                                  uint32_t align, bool is_volatile,
                                  bool nofpclass) {
  const std::array<SsaValueId, 2> ops{base, index};
  const uint8_t flags =
      static_cast<uint8_t>((is_volatile ? 1U : 0U) | (nofpclass ? 2U : 0U));
  return Emit(SsaOp::kLoadAt, ty, ops, 0, align != 0 ? align : ty.ElemBytes(),
              SsaCheckMode::kWrap, SsaCmpPred::kEq, SsaBranchHint::kNone,
              flags);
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
                                   bool maybe_absent, bool rotate) {
  const std::array<SsaValueId, 2> ops{bm_ptr, row};
  return Emit(SsaOp::kLoadBit, SsaType::Bool(w), ops, 0,
              (maybe_absent ? 1U : 0U) | (rotate ? 2U : 0U));
}

SsaValueId LambSsaBuilder::Gather(SsaValueId base, SsaValueId idx,
                                  SsaValueId mask, SsaValueId pass_thru,
                                  SsaType out_ty, uint32_t align,
                                  bool byte_indexed) {
  const std::array<SsaValueId, 4> ops{base, idx, mask, pass_thru};
  return Emit(SsaOp::kGather, out_ty, ops, 0,
              align != 0 ? align : out_ty.ElemBytes(), SsaCheckMode::kWrap,
              SsaCmpPred::kEq, SsaBranchHint::kNone,
              byte_indexed ? uint8_t{1} : uint8_t{0});
}

SsaValueId LambSsaBuilder::MaskedLoad(SsaValueId base, SsaValueId index,
                                      SsaValueId mask, SsaValueId pass_thru,
                                      SsaType out_ty, uint32_t align) {
  const std::array<SsaValueId, 4> ops{base, index, mask, pass_thru};
  return Emit(SsaOp::kMaskedLoad, out_ty, ops, 0,
              align != 0 ? align : out_ty.ElemBytes());
}

void LambSsaBuilder::MaskedStore(SsaValueId base, SsaValueId index,
                                 SsaValueId val, SsaValueId mask,
                                 uint32_t align) {
  const std::array<SsaValueId, 4> ops{base, index, val, mask};
  const SsaType vty = prog_.insts[val].type;
  (void)Emit(SsaOp::kMaskedStore, SsaType::Void(), ops, 0,
             align != 0 ? align : vty.ElemBytes());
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

SsaValueId LambSsaBuilder::PtrToInt(SsaValueId ptr) {
  const std::array<SsaValueId, 1> ops{ptr};
  return Emit(SsaOp::kPtrToInt, SsaType::I64(), ops);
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

SsaValueId LambSsaBuilder::SignedMulHi64(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kSignedMulHi64, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::SDiv(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kSDiv, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::SRem(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kSRem, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::UDiv(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kUDiv, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::URem(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kURem, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::Neg(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kNeg, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::Abs(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kAbs, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::And(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kAnd, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::Or(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kOr, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::LAnd(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kAnd, prog_.insts[a].type, ops, 0, 0, SsaCheckMode::kWrap,
              SsaCmpPred::kEq, SsaBranchHint::kNone, /*flags=*/1U);
}

SsaValueId LambSsaBuilder::LOr(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kOr, prog_.insts[a].type, ops, 0, 0, SsaCheckMode::kWrap,
              SsaCmpPred::kEq, SsaBranchHint::kNone, /*flags=*/1U);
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

SsaValueId LambSsaBuilder::Fshl(SsaValueId hi, SsaValueId lo,
                                SsaValueId shift) {
  const std::array<SsaValueId, 3> ops{hi, lo, shift};
  return Emit(SsaOp::kFshl, prog_.insts[hi].type, ops);
}

SsaValueId LambSsaBuilder::Fshr(SsaValueId hi, SsaValueId lo,
                                SsaValueId shift) {
  const std::array<SsaValueId, 3> ops{hi, lo, shift};
  return Emit(SsaOp::kFshr, prog_.insts[hi].type, ops);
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

SsaValueId LambSsaBuilder::InRange(SsaValueId x, SsaValueId lo, SsaValueId hi,
                                   uint8_t flags) {
  const std::array<SsaValueId, 3> ops{x, lo, hi};
  return Emit(SsaOp::kInRange, SsaType::Bool(prog_.insts[x].type.lanes), ops, 0,
              flags);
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

SsaValueId LambSsaBuilder::FPToSI(SsaValueId a, SsaType dst) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kFPToSI, dst, ops);
}

SsaValueId LambSsaBuilder::BitCast(SsaValueId a, SsaType dst) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kBitCast, dst, ops);
}

SsaValueId LambSsaBuilder::FAdd(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kFAdd, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FSub(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kFSub, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FMul(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kFMul, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FDiv(SsaValueId a, SsaValueId b) {
  const std::array<SsaValueId, 2> ops{a, b};
  return Emit(SsaOp::kFDiv, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FNeg(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kFNeg, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FAbs(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kFAbs, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FSqrt(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kFSqrt, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FFloor(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kFFloor, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FCeil(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kFCeil, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FTrunc(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kFTrunc, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::FRound(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kFRound, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::ByteSwap(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kByteSwap, prog_.insts[a].type, ops);
}

SsaValueId LambSsaBuilder::IsFinite(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kIsFinite, SsaType::Bool(prog_.insts[a].type.lanes), ops);
}

SsaValueId LambSsaBuilder::IsInf(SsaValueId a) {
  const std::array<SsaValueId, 1> ops{a};
  return Emit(SsaOp::kIsInf, SsaType::Bool(prog_.insts[a].type.lanes), ops);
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

SsaValueId LambSsaBuilder::Deinterleave(SsaValueId vec_2w, bool odd) {
  const std::array<SsaValueId, 1> ops{vec_2w};
  const SsaType in_ty = prog_.insts[vec_2w].type;
  return Emit(SsaOp::kDeinterleave,
              in_ty.WithLanes(static_cast<uint8_t>(in_ty.lanes / 2U)), ops, 0,
              odd ? 1U : 0U);
}

SsaValueId LambSsaBuilder::BitMask(SsaValueId mask_vec, SsaType dst) {
  const std::array<SsaValueId, 1> ops{mask_vec};
  return Emit(SsaOp::kBitMask, dst, ops);
}

SsaValueId LambSsaBuilder::Popcnt(SsaValueId x) {
  const std::array<SsaValueId, 1> ops{x};
  return Emit(SsaOp::kPopcnt, prog_.insts[x].type, ops);
}

SsaValueId LambSsaBuilder::Cttz(SsaValueId x, bool is_zero_undef) {
  const std::array<SsaValueId, 1> ops{x};
  return Emit(SsaOp::kCttz, prog_.insts[x].type, ops, is_zero_undef ? 1 : 0);
}

SsaValueId LambSsaBuilder::Ctlz(SsaValueId x, bool is_zero_undef) {
  const std::array<SsaValueId, 1> ops{x};
  return Emit(SsaOp::kCtlz, prog_.insts[x].type, ops, is_zero_undef ? 1 : 0);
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

SsaValueId LambSsaBuilder::SimdByteLut16(SsaValueId tbl16, SsaValueId idx) {
  const std::array<SsaValueId, 2> ops{tbl16, idx};
  return Emit(SsaOp::kSimdByteLut16, prog_.insts[idx].type, ops);
}

SsaValueId LambSsaBuilder::FastLanesUnpack(SsaValueId packed, SsaValueId row,
                                           SsaValueId base, SsaValueId stride,
                                           uint8_t bit_width, SsaType out_ty) {
  const std::array<SsaValueId, 4> ops{packed, row, base, stride};
  return Emit(SsaOp::kFastLanesUnpack, out_ty, ops, 0, bit_width);
}

SsaValueId LambSsaBuilder::FastLanesUnpackDynamic(
    SsaValueId packed, SsaValueId row, SsaValueId base, SsaValueId stride,
    SsaValueId bit_width, bool small_fl, SsaType out_ty) {
  const std::array<SsaValueId, 5> ops{packed, row, base, stride, bit_width};
  return Emit(SsaOp::kFastLanesUnpack, out_ty, ops, 0, small_fl ? 1U : 0U,
              SsaCheckMode::kWrap, SsaCmpPred::kEq, SsaBranchHint::kNone,
              /*flags=*/1U);
}

SsaValueId LambSsaBuilder::ForBpUnpack(SsaValueId packed, SsaValueId row,
                                       SsaValueId base, SsaValueId stride,
                                       uint8_t bit_width, bool fastlanes,
                                       bool msb_first, SsaType out_ty) {
  const std::array<SsaValueId, 4> ops{packed, row, base, stride};
  const uint8_t flags =
      static_cast<uint8_t>((fastlanes ? 0U : 2U) | (msb_first ? 4U : 0U));
  return Emit(SsaOp::kFastLanesUnpack, out_ty, ops, 0, bit_width,
              SsaCheckMode::kWrap, SsaCmpPred::kEq, SsaBranchHint::kNone,
              flags);
}

SsaValueId LambSsaBuilder::BitUnpack(SsaValueId codes, SsaValueId idx,
                                     SsaValueId bytes, SsaValueId last,
                                     uint8_t bits, bool msb_first,
                                     bool bounds_checked, bool fastlanes) {
  const std::array<SsaValueId, 4> ops{codes, idx, bytes, last};
  const uint8_t flags =
      static_cast<uint8_t>((msb_first ? 1U : 0U) | (bounds_checked ? 2U : 0U) |
                           (fastlanes ? 4U : 0U));
  return Emit(SsaOp::kBitUnpack, SsaType::I64(), ops, 0, bits,
              SsaCheckMode::kWrap, SsaCmpPred::kEq, SsaBranchHint::kNone,
              flags);
}

SsaValueId LambSsaBuilder::ReduceAdd(SsaValueId vec) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kReduceAdd, prog_.insts[vec].type.Scalar(), ops);
}

SsaValueId LambSsaBuilder::ReduceOr(SsaValueId vec) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kReduceOr, prog_.insts[vec].type.Scalar(), ops);
}

SsaValueId LambSsaBuilder::ReduceAnd(SsaValueId vec) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kReduceAnd, prog_.insts[vec].type.Scalar(), ops);
}

SsaValueId LambSsaBuilder::ReduceSMin(SsaValueId vec) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kReduceSMin, prog_.insts[vec].type.Scalar(), ops);
}

SsaValueId LambSsaBuilder::ReduceSMax(SsaValueId vec) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kReduceSMax, prog_.insts[vec].type.Scalar(), ops);
}

SsaValueId LambSsaBuilder::ReduceFMin(SsaValueId vec) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kReduceFMin, prog_.insts[vec].type.Scalar(), ops);
}

SsaValueId LambSsaBuilder::ReduceFMax(SsaValueId vec) {
  const std::array<SsaValueId, 1> ops{vec};
  return Emit(SsaOp::kReduceFMax, prog_.insts[vec].type.Scalar(), ops);
}

SsaValueId LambSsaBuilder::HashInt64(SsaValueId key) {
  const std::array<SsaValueId, 1> ops{key};
  return Emit(SsaOp::kHashInt64, prog_.insts[key].type, ops);
}

SsaValueId LambSsaBuilder::HashCombine64(SsaValueId h1, SsaValueId h2) {
  const std::array<SsaValueId, 2> ops{h1, h2};
  return Emit(SsaOp::kHashCombine64, prog_.insts[h1].type, ops);
}

std::array<SsaValueId, 6> LambSsaBuilder::ExactF64WinStep(
    SsaValueId bits, SsaValueId keep, SsaValueId w0,
    const std::array<SsaValueId, 6>& st, bool two_limb, bool split_oow) {
  const uint8_t w = prog_.insts[bits].type.lanes;
  const std::array<SsaValueId, 9> ops{bits,  keep,  w0,    st[0], st[1],
                                      st[2], st[3], st[4], st[5]};
  const uint32_t aux = (two_limb ? 1U : 0U) | (split_oow ? 2U : 0U);
  const SsaValueId l0 =
      Emit(SsaOp::kExactF64WinStep, SsaType::I64(w), ops, 0, aux);
  const SsaType i64w = SsaType::I64(w);
  const SsaType b1w = SsaType::Bool(w);
  return {l0,
          RegionResult(l0, 1, i64w),
          RegionResult(l0, 2, i64w),
          RegionResult(l0, 3, b1w),
          RegionResult(l0, 4, b1w),
          RegionResult(l0, 5, b1w)};
}

SsaValueId LambSsaBuilder::TwoSumAdd(SsaValueId a_f64, SsaValueId b_f64) {
  const std::array<SsaValueId, 2> ops{a_f64, b_f64};
  return Emit(SsaOp::kTwoSumAdd, SsaType::I64(prog_.insts[a_f64].type.lanes),
              ops);
}

std::pair<SsaValueId, SsaValueId> LambSsaBuilder::TwoSumAddPair(
    SsaValueId a_f64, SsaValueId b_f64) {
  const SsaValueId bits = TwoSumAdd(a_f64, b_f64);
  const SsaValueId ok =
      RegionResult(bits, 1, SsaType::Bool(prog_.insts[a_f64].type.lanes));
  return {bits, ok};
}

SsaValueId LambSsaBuilder::RegionResult(SsaValueId primary_id, uint32_t idx,
                                        SsaType ty) {
  const std::array<SsaValueId, 1> ops{primary_id};
  return Emit(SsaOp::kRegionResult, ty, ops, 0, idx);
}

SsaValueId LambSsaBuilder::CompressStore(SsaValueId dst, SsaValueId cursor,
                                         SsaValueId vec, SsaValueId mask,
                                         bool exact_bounds) {
  const std::array<SsaValueId, 4> ops{dst, cursor, vec, mask};
  return Emit(SsaOp::kCompressStore, prog_.insts[cursor].type, ops, 0, 0,
              SsaCheckMode::kWrap, SsaCmpPred::kEq, SsaBranchHint::kNone,
              exact_bounds ? uint8_t{1} : uint8_t{0});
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

std::pair<SsaValueId, SsaValueId> LambSsaBuilder::CallCold2(
    uint32_t spec_id, std::span<const SsaValueId> args) {
  const auto& sp = prog_.call_specs[spec_id];
  const SsaValueId v0 = Emit(SsaOp::kCallCold, sp.ret_type, args, 0, spec_id);
  const SsaValueId v1 = RegionResult(v0, 1, sp.ret_type2);
  return {v0, v1};
}

SsaValueId LambSsaBuilder::CallInternal(uint32_t helper_idx,
                                        std::span<const SsaValueId> args,
                                        SsaType ret_ty, bool tail_call) {
  const SsaType rty =
      (ret_ty.kind == SsaScalarKind::kVoid && helper_idx < prog_.helpers.size())
          ? prog_.helpers[helper_idx].return_type
          : ret_ty;
  return Emit(SsaOp::kCallInternal, rty, args, 0, helper_idx,
              SsaCheckMode::kWrap, SsaCmpPred::kEq, SsaBranchHint::kNone,
              tail_call ? uint8_t{1} : uint8_t{0});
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
                               std::span<const SsaValueId> then_yields,
                               std::string else_tag) {
  cur_reg_ = handle.then_reg;
  if (prog_.regions[cur_reg_].insts.empty() ||
      !prog_.insts[prog_.regions[cur_reg_].insts.back()].IsTerminator()) {
    Yield(then_yields);
  }
  const SsaRegionId else_r = CreateRegion(
      SsaRegionKind::kBlock, handle.parent,
      else_tag.empty() ? prog_.regions[handle.then_reg].tag + ".else"
                       : std::move(else_tag));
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

// O(1)-amortized batched RAUW using disjoint-set path compression so passes
// never scan `operand_pool` / `regions` per replacement (replaces O(N^2)
// ReplaceAllUses).
class SsaSubstTable {
 public:
  explicit SsaSubstTable(size_t initial_size = 0) : parent_(initial_size) {
    for (size_t i = 0; i < initial_size; ++i) {
      parent_[i] = static_cast<SsaValueId>(i);
    }
  }

  void Bind(SsaValueId from, SsaValueId to) {
    if (from == to || from == kInvalidSsaValue || to == kInvalidSsaValue) {
      return;
    }
    const size_t need = static_cast<size_t>(std::max(from, to)) + 1U;
    if (need > parent_.size()) {
      const size_t old = parent_.size();
      parent_.resize(need);
      for (size_t i = old; i < need; ++i) {
        parent_[i] = static_cast<SsaValueId>(i);
      }
    }
    const SsaValueId rf = Resolve(from);
    const SsaValueId rt = Resolve(to);
    if (rf == rt) return;
    parent_[rf] = rt;
    touched_.push_back(rf);
    dirty_ = true;
  }

  [[nodiscard]] SsaValueId Resolve(SsaValueId v) {
    if (!dirty_ || v == kInvalidSsaValue || v >= parent_.size()) return v;
    SsaValueId root = v;
    while (parent_[root] != root) {
      root = parent_[root];
    }
    SsaValueId cur = v;
    while (parent_[cur] != root) {
      const SsaValueId next = parent_[cur];
      parent_[cur] = root;
      cur = next;
    }
    return root;
  }

  void Apply(LambSsaProgram& prog) {
    if (!dirty_) return;
    for (SsaValueId& op : prog.operand_pool) {
      op = Resolve(op);
    }
    for (auto& reg : prog.regions) {
      if (reg.loop_begin != kInvalidSsaValue) {
        reg.loop_begin = Resolve(reg.loop_begin);
      }
      if (reg.loop_end != kInvalidSsaValue) {
        reg.loop_end = Resolve(reg.loop_end);
      }
      if (reg.loop_step != kInvalidSsaValue) {
        reg.loop_step = Resolve(reg.loop_step);
      }
      for (SsaValueId& c : reg.carried_inits) {
        c = Resolve(c);
      }
    }
    for (const SsaValueId v : touched_) {
      parent_[v] = v;
    }
    touched_.clear();
    dirty_ = false;
  }

  [[nodiscard]] bool Dirty() const noexcept { return dirty_; }

 private:
  std::vector<SsaValueId> parent_;
  std::vector<SsaValueId> touched_;
  bool dirty_{false};
};

[[nodiscard]] uint64_t MaskToBits(uint64_t u, unsigned bits) noexcept {
  if (bits == 0U || bits >= 64U) return u;
  return u & ((uint64_t{1} << bits) - 1ULL);
}

[[nodiscard]] int64_t SignExtendBits(uint64_t u, unsigned bits) noexcept {
  u = MaskToBits(u, bits);
  if (bits == 0U || bits >= 64U) return static_cast<int64_t>(u);
  const uint64_t sign_bit = uint64_t{1} << (bits - 1U);
  if ((u & sign_bit) != 0ULL) {
    u |= ~((uint64_t{1} << bits) - 1ULL);
  }
  return static_cast<int64_t>(u);
}

[[nodiscard]] bool EvalConstICmp(SsaCmpPred pred, int64_t a, int64_t b,
                                 unsigned bits) noexcept {
  const uint64_t ua = MaskToBits(static_cast<uint64_t>(a), bits);
  const uint64_t ub = MaskToBits(static_cast<uint64_t>(b), bits);
  const int64_t sa = SignExtendBits(ua, bits);
  const int64_t sb = SignExtendBits(ub, bits);
  switch (pred) {
    case SsaCmpPred::kEq:
      return ua == ub;
    case SsaCmpPred::kNe:
      return ua != ub;
    case SsaCmpPred::kSLt:
      return sa < sb;
    case SsaCmpPred::kSLe:
      return sa <= sb;
    case SsaCmpPred::kSGt:
      return sa > sb;
    case SsaCmpPred::kSGe:
      return sa >= sb;
    case SsaCmpPred::kULt:
      return ua < ub;
    case SsaCmpPred::kULe:
      return ua <= ub;
    case SsaCmpPred::kUGt:
      return ua > ub;
    case SsaCmpPred::kUGe:
      return ua >= ub;
    default:
      return false;
  }
}

[[nodiscard]] std::optional<bool> EvalConstFCmp(SsaCmpPred pred,
                                                uint64_t a_bits,
                                                uint64_t b_bits) noexcept {
  const double a = std::bit_cast<double>(a_bits);
  const double b = std::bit_cast<double>(b_bits);
  const bool nan = std::isnan(a) || std::isnan(b);
  switch (pred) {
    case SsaCmpPred::kOEq:
      return !nan && (a == b);
    case SsaCmpPred::kONe:
      return !nan && (a != b);
    case SsaCmpPred::kOLt:
      return !nan && (a < b);
    case SsaCmpPred::kOLe:
      return !nan && (a <= b);
    case SsaCmpPred::kOGt:
      return !nan && (a > b);
    case SsaCmpPred::kOGe:
      return !nan && (a >= b);
    case SsaCmpPred::kUEq:
      return nan || (a == b);
    case SsaCmpPred::kUNe:
      return nan || (a != b);
    case SsaCmpPred::kOrd:
      return !nan;
    case SsaCmpPred::kUno:
      return nan;
    default:
      return std::nullopt;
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

// Pass 1: Constant folding (incl. strict SQL/IEEE icmp/fcmp + bool logic),
// algebraic identities, pow2 strength reduction, and IntRange-proven overflow
// check elimination (A1-2, A1-3, A1-5, E22).
void RunLatticeFoldPass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  std::vector<std::optional<int64_t>> const_i(prog.insts.size());
  std::vector<std::optional<uint64_t>> const_f64(prog.insts.size());
  std::vector<IntRange> ranges(prog.insts.size(), IntRange::Full());
  SsaSubstTable subst(prog.insts.size());

  // Pre-index overflow-bit `kRegionResult(prod, aux=1)` so elision is O(1).
  std::unordered_map<SsaInstId, std::vector<SsaInstId>> ovf_res_of;
  for (size_t k = 0; k < prog.insts.size(); ++k) {
    const auto& ri = prog.insts[k];
    if (ri.op == SsaOp::kRegionResult && ri.op_count == 1U && ri.aux == 1U) {
      ovf_res_of[prog.operand_pool[ri.op_begin]].push_back(
          static_cast<SsaInstId>(k));
    }
  }

  auto walk = [&](auto&& self, SsaRegionId rid) -> void {
    for (size_t idx = 0; idx < prog.regions[rid].insts.size(); ++idx) {
      const SsaInstId id = prog.regions[rid].insts[idx];
      SsaInst& inst = prog.insts[id];

      if (inst.op == SsaOp::kConstInt) {
        const_i[id] = inst.imm;
        ranges[id] = IntRange{inst.imm, inst.imm};
        continue;
      }
      if (inst.op == SsaOp::kConstF64) {
        const_f64[id] = static_cast<uint64_t>(inst.imm);
        continue;
      }
      if (inst.op == SsaOp::kRegion) {
        // Copy `sub_region` before recursing: nested strength reduction may
        // append new shift-constant instructions to `prog.insts`, reallocating
        // its backing storage and invalidating `inst`.
        const SsaRegionId sub_id = inst.sub_region;
        self(self, sub_id);
        const SsaRegionId else_id =
            prog.regions[sub_id].kind == SsaRegionKind::kIf
                ? prog.regions[sub_id].else_region
                : kInvalidSsaRegion;
        if (else_id != kInvalidSsaRegion) {
          self(self, else_id);
        }
        const std::vector<SsaRegionId> stages = prog.regions[sub_id].sub_stages;
        for (const SsaRegionId sr : stages) self(self, sr);
        continue;
      }

      // Constant-fold null-ptr checks against kConstNullPtr (scalar only).
      if ((inst.op == SsaOp::kIsNullPtr || inst.op == SsaOp::kIsNotNullPtr) &&
          inst.op_count == 1U && inst.type.kind == SsaScalarKind::kBool &&
          inst.type.lanes == 1U) {
        const SsaValueId p = subst.Resolve(prog.Operand(id, 0));
        if (prog.insts[p].op == SsaOp::kConstNullPtr) {
          const int64_t val = inst.op == SsaOp::kIsNullPtr ? 1 : 0;
          inst.op = SsaOp::kConstInt;
          inst.op_count = 0;
          inst.imm = val;
          const_i[id] = val;
          ranges[id] = IntRange{val, val};
          ++stats.const_cmp_folded;
          continue;
        }
      }

      // Strict constant folding for scalar/uniform-splat `kICmp` (preserves
      // signed/unsigned semantics and bit-width truncation).
      if (inst.op == SsaOp::kICmp && inst.op_count == 2U) {
        const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
        const SsaValueId b = subst.Resolve(prog.Operand(id, 1));
        const SsaType op_ty = prog.insts[a].type;
        if ((op_ty.kind == SsaScalarKind::kBool ||
             (op_ty.IsInt() && op_ty.ScalarBits() <= 64U)) &&
            const_i[a] && const_i[b]) {
          const bool res = EvalConstICmp(inst.cmp_pred, *const_i[a],
                                         *const_i[b], op_ty.ScalarBits());
          const int64_t iv = res ? 1 : 0;
          inst.op = SsaOp::kConstInt;
          inst.op_count = 0;
          inst.imm = iv;
          const_i[id] = iv;
          ranges[id] = IntRange{iv, iv};
          ++stats.const_cmp_folded;
          continue;
        }
      }

      // Strict IEEE-754 constant folding for scalar/uniform-splat `kFCmp`
      // (preserves NaN ordering and -0.0 == +0.0 without fast-math flags).
      if (inst.op == SsaOp::kFCmp && inst.op_count == 2U) {
        const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
        const SsaValueId b = subst.Resolve(prog.Operand(id, 1));
        if (const_f64[a] && const_f64[b]) {
          if (const auto res =
                  EvalConstFCmp(inst.cmp_pred, *const_f64[a], *const_f64[b])) {
            const int64_t iv = *res ? 1 : 0;
            inst.op = SsaOp::kConstInt;
            inst.op_count = 0;
            inst.imm = iv;
            const_i[id] = iv;
            ranges[id] = IntRange{iv, iv};
            ++stats.const_cmp_folded;
            continue;
          }
        }
      }

      // Constant folding & identities for boolean ops (`kBool`).
      if (inst.type.kind == SsaScalarKind::kBool) {
        if (inst.op == SsaOp::kNot && inst.op_count == 1U) {
          const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
          if (const_i[a]) {
            const int64_t iv = (*const_i[a] == 0) ? 1 : 0;
            inst.op = SsaOp::kConstInt;
            inst.op_count = 0;
            inst.imm = iv;
            const_i[id] = iv;
            ranges[id] = IntRange{iv, iv};
            ++stats.constants_folded;
            continue;
          }
        } else if (inst.op_count == 2U &&
                   (inst.op == SsaOp::kAnd || inst.op == SsaOp::kOr ||
                    inst.op == SsaOp::kXor)) {
          const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
          const SsaValueId b = subst.Resolve(prog.Operand(id, 1));
          const auto ca = const_i[a];
          const auto cb = const_i[b];
          if (ca && cb) {
            const bool ba = *ca != 0;
            const bool bb = *cb != 0;
            const bool res =
                inst.op == SsaOp::kAnd
                    ? (ba && bb)
                    : (inst.op == SsaOp::kOr ? (ba || bb) : (ba != bb));
            const int64_t iv = res ? 1 : 0;
            inst.op = SsaOp::kConstInt;
            inst.op_count = 0;
            inst.imm = iv;
            const_i[id] = iv;
            ranges[id] = IntRange{iv, iv};
            ++stats.constants_folded;
            continue;
          }
          if (inst.op == SsaOp::kAnd) {
            if ((ca && *ca == 0) || (cb && *cb == 0)) {
              const SsaValueId zero_id = (ca && *ca == 0) ? a : b;
              subst.Bind(id, zero_id);
              ++stats.constants_folded;
              continue;
            }
            if (cb && *cb != 0) {
              subst.Bind(id, a);
              ++stats.strength_reduced;
              continue;
            }
            if (ca && *ca != 0) {
              subst.Bind(id, b);
              ++stats.strength_reduced;
              continue;
            }
            if (a == b) {
              subst.Bind(id, a);
              ++stats.strength_reduced;
              continue;
            }
          } else if (inst.op == SsaOp::kOr) {
            if ((ca && *ca != 0) || (cb && *cb != 0)) {
              const SsaValueId one_id = (ca && *ca != 0) ? a : b;
              subst.Bind(id, one_id);
              ++stats.constants_folded;
              continue;
            }
            if (cb && *cb == 0) {
              subst.Bind(id, a);
              ++stats.strength_reduced;
              continue;
            }
            if (ca && *ca == 0) {
              subst.Bind(id, b);
              ++stats.strength_reduced;
              continue;
            }
            if (a == b) {
              subst.Bind(id, a);
              ++stats.strength_reduced;
              continue;
            }
          }
        }
      }

      if (inst.op_count == 2U && inst.type.IsInt()) {
        const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
        const SsaValueId b = subst.Resolve(prog.Operand(id, 1));
        const auto ca = const_i[a];
        const auto cb = const_i[b];

        // Propagate IntRange and elide proven-safe checked overflow.
        auto clear_ovf_results = [&](SsaInstId prod) {
          const auto it = ovf_res_of.find(prod);
          if (it == ovf_res_of.end()) return;
          for (const SsaInstId k : it->second) {
            auto& ri = prog.insts[k];
            ri.op = SsaOp::kConstInt;
            ri.op_count = 0;
            ri.imm = 0;
            const_i[k] = 0;
            ranges[k] = IntRange{0, 0};
          }
        };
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
              clear_ovf_results(id);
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
              clear_ovf_results(id);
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
            subst.Bind(id, a);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kAdd && ca && *ca == 0) {
            subst.Bind(id, b);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kSub && cb && *cb == 0) {
            subst.Bind(id, a);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kMul && cb && *cb == 1) {
            subst.Bind(id, a);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kMul && ca && *ca == 1) {
            subst.Bind(id, b);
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
              const_f64.push_back(std::nullopt);
              ranges.push_back(
                  IntRange{static_cast<int64_t>(sh), static_cast<int64_t>(sh)});
              SsaRegion& reg = prog.regions[rid];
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
            subst.Bind(id, a);
            ++stats.strength_reduced;
            continue;
          }
          if (inst.op == SsaOp::kOr && a == b) {
            subst.Bind(id, a);
            ++stats.strength_reduced;
            continue;
          }
        }
      }

      // Select(cond, x, x) -> x; Select(const_bool, t, f) -> t/f.
      if (inst.op == SsaOp::kSelect && inst.op_count == 3U) {
        const SsaValueId c = subst.Resolve(prog.Operand(id, 0));
        const SsaValueId t = subst.Resolve(prog.Operand(id, 1));
        const SsaValueId f = subst.Resolve(prog.Operand(id, 2));
        if (t == f) {
          subst.Bind(id, t);
          ++stats.strength_reduced;
        } else if (const_i[c]) {
          subst.Bind(id, *const_i[c] != 0 ? t : f);
          ++stats.constants_folded;
        }
      }
    }
  };
  walk(walk, prog.entry_region);
  subst.Apply(prog);
}

// Pass 2: Dominator-tree scoped hash-consing GVN + effect-aware DCE (A1-4).
void RunGvnDcePass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  auto is_gvn_eligible = [&](const SsaInst& inst) noexcept -> bool {
    if (inst.op == SsaOp::kArg || inst.op == SsaOp::kRegionArg ||
        inst.op == SsaOp::kAllocaScratch ||
        inst.op == SsaOp::kFastLanesUnpack || inst.op == SsaOp::kBitUnpack ||
        inst.op == SsaOp::kMaskedLoad || inst.op == SsaOp::kTwoSumAdd ||
        inst.op == SsaOp::kExactF64WinStep || inst.op == SsaOp::kRegionResult ||
        inst.op == SsaOp::kSDiv || inst.op == SsaOp::kSRem ||
        inst.op == SsaOp::kUDiv || inst.op == SsaOp::kURem ||
        inst.HasSideEffect()) {
      return false;
    }
    if ((inst.op == SsaOp::kLoad || inst.op == SsaOp::kLoadAt ||
         inst.op == SsaOp::kDescLoad) &&
        (inst.flags & 1U) != 0U) {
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
    uint8_t flags;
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
                     (static_cast<uint64_t>(k.aux) << 32U) ^
                     (static_cast<uint64_t>(k.flags) << 56U));
      for (const SsaValueId v : k.ops) {
        h = HashUint64(h ^ (static_cast<uint64_t>(v) + 0x9E3779B97F4A7C15ULL));
      }
      return static_cast<size_t>(h);
    }
  };

  std::unordered_map<ExprKey, SsaValueId, ExprHash> table;
  SsaSubstTable subst(prog.insts.size());
  auto gvn_walk = [&](auto&& self, SsaRegionId rid) -> void {
    std::vector<ExprKey> inserted;
    SsaRegion& reg = prog.regions[rid];
    for (const SsaInstId id : reg.insts) {
      SsaInst& inst = prog.insts[id];
      if (inst.op == SsaOp::kRegion) {
        // Copy `sub_region` before recursing: nested passes may mutate storage.
        const SsaRegionId sub_id = inst.sub_region;
        self(self, sub_id);
        const SsaRegion& sub = prog.regions[sub_id];
        if (sub.kind == SsaRegionKind::kIf &&
            sub.else_region != kInvalidSsaRegion) {
          self(self, sub.else_region);
        }
        for (const SsaRegionId sr : sub.sub_stages) self(self, sr);
        continue;
      }
      if (!is_gvn_eligible(inst)) continue;

      ExprKey key;
      key.op = inst.op;
      key.type = inst.type;
      key.check = inst.check_mode;
      key.pred = inst.cmp_pred;
      key.flags = inst.flags;
      key.aux = inst.aux;
      key.imm = inst.imm;
      const auto ops = prog.Operands(id);
      key.ops.reserve(ops.size());
      for (const SsaValueId v : ops) key.ops.push_back(subst.Resolve(v));
      // Logical AND/OR (`flags & 1`) is non-commutative (`select a, b, 0`).
      if (key.ops.size() == 2U && (inst.flags & 1U) == 0U &&
          IsCommutative(inst.op, inst.cmp_pred) && key.ops[0] > key.ops[1]) {
        std::swap(key.ops[0], key.ops[1]);
        std::swap(prog.operand_pool[inst.op_begin],
                  prog.operand_pool[inst.op_begin + 1U]);
      }

      if (const auto it = table.find(key); it != table.end()) {
        subst.Bind(id, it->second);
        ++stats.gvn_eliminated;
      } else {
        table.emplace(key, id);
        inserted.push_back(std::move(key));
      }
    }
    for (const auto& k : inserted) table.erase(k);
  };
  gvn_walk(gvn_walk, prog.entry_region);
  subst.Apply(prog);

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
          inst.op == SsaOp::kRegionArg) {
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

// Pass 3: Loop-Invariant Code Motion (LICM) across structured loops (A2-1,
// M13). Hoists pure ALU ops plus pure `kDescLoad` / readonly `kLoadAt` when
// provably loop-invariant, non-volatile, and either proven dereferenceable
// before loop entry or unconditionally executed on iteration 0 of a
// non-empty counted loop.
void RunLicmPass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  auto is_loop = [](SsaRegionKind k) noexcept {
    return k == SsaRegionKind::kLoopTile || k == SsaRegionKind::kLoopWord64 ||
           k == SsaRegionKind::kLoopVec || k == SsaRegionKind::kLoopWhile ||
           k == SsaRegionKind::kLoopStateMachine ||
           k == SsaRegionKind::kLoopRun;
  };
  auto is_counted_loop = [](SsaRegionKind k) noexcept {
    return k == SsaRegionKind::kLoopTile || k == SsaRegionKind::kLoopWord64 ||
           k == SsaRegionKind::kLoopVec || k == SsaRegionKind::kLoopRun;
  };
  auto is_readonly_domain = [&](SsaValueId ptr_id) noexcept -> bool {
    const SsaInst& pi = prog.insts[ptr_id];
    if (pi.op == SsaOp::kConstTablePtr && pi.aux < prog.const_tables.size()) {
      return !prog.const_tables[pi.aux].is_mutable;
    }
    const auto* dom = prog.FindAliasDomain(pi.type.alias_set);
    return dom != nullptr && dom->readonly;
  };
  auto const_table_bytes = [&](uint32_t tid) noexcept -> uint64_t {
    const SsaConstTable& ct = prog.const_tables[tid];
    if (!ct.bytes.empty()) return ct.bytes.size();
    if (!ct.doubles.empty()) return ct.doubles.size() * sizeof(double);
    if (!ct.words64.empty()) return ct.words64.size() * sizeof(uint64_t);
    return ct.words.size() * sizeof(uint32_t);
  };
  auto is_proven_deref_load = [&](const SsaInst& inst) noexcept -> bool {
    __extension__ using U128 = unsigned __int128;
    if ((inst.flags & 1U) != 0U) return false;
    const uint64_t access_bytes =
        static_cast<uint64_t>(inst.type.ElemBytes()) * inst.type.lanes;
    if (access_bytes == 0U) return false;
    if (inst.op == SsaOp::kDescLoad && inst.op_count == 1U) {
      if (inst.imm < 0) return false;
      const SsaValueId desc_id = prog.operand_pool[inst.op_begin];
      if (!is_readonly_domain(desc_id)) return false;
      const SsaInst& di = prog.insts[desc_id];
      if (di.op != SsaOp::kArg || di.aux >= prog.params.size()) return false;
      const SsaParam& p = prog.params[di.aux];
      if (!p.nonnull || !p.readonly) return false;
      const U128 end_off = static_cast<U128>(inst.imm) + access_bytes;
      return end_off <= p.deref_bytes;
    }
    if (inst.op == SsaOp::kLoadAt && inst.op_count == 2U) {
      const SsaValueId base_id = prog.operand_pool[inst.op_begin];
      const SsaValueId idx_id = prog.operand_pool[inst.op_begin + 1U];
      if (!is_readonly_domain(base_id)) return false;
      const SsaInst& ii = prog.insts[idx_id];
      if (ii.op != SsaOp::kConstInt || ii.imm < 0) return false;
      const U128 end_off =
          (static_cast<U128>(ii.imm) + inst.type.lanes) * inst.type.ElemBytes();
      const SsaInst& bi = prog.insts[base_id];
      if (bi.op == SsaOp::kConstTablePtr && bi.aux < prog.const_tables.size()) {
        return !prog.const_tables[bi.aux].is_mutable &&
               end_off <= const_table_bytes(bi.aux);
      }
      if (bi.op == SsaOp::kArg && bi.aux < prog.params.size()) {
        const SsaParam& p = prog.params[bi.aux];
        return p.nonnull && p.readonly && end_off <= p.deref_bytes;
      }
    }
    return false;
  };
  auto is_pure_hoistable = [&](const SsaInst& inst) noexcept -> bool {
    if (inst.op == SsaOp::kArg || inst.op == SsaOp::kRegionArg ||
        inst.op == SsaOp::kAllocaScratch || inst.op == SsaOp::kDescLoad ||
        inst.op == SsaOp::kLoad || inst.op == SsaOp::kLoadAt ||
        inst.op == SsaOp::kLoadBit || inst.op == SsaOp::kGather ||
        inst.op == SsaOp::kMaskedLoad || inst.op == SsaOp::kFastLanesUnpack ||
        inst.op == SsaOp::kBitUnpack || inst.op == SsaOp::kTwoSumAdd ||
        inst.op == SsaOp::kRegionResult || inst.op == SsaOp::kSDiv ||
        inst.op == SsaOp::kSRem || inst.op == SsaOp::kUDiv ||
        inst.op == SsaOp::kURem || inst.HasSideEffect()) {
      return false;
    }
    return true;
  };
  auto region_may_exit = [&](auto&& self, SsaRegionId r) -> bool {
    for (const SsaInstId id : prog.regions[r].insts) {
      const SsaInst& in = prog.insts[id];
      if (in.op == SsaOp::kReturn || in.op == SsaOp::kErrorBarrier ||
          in.op == SsaOp::kBreakIf || in.op == SsaOp::kSDiv ||
          in.op == SsaOp::kSRem || in.op == SsaOp::kUDiv ||
          in.op == SsaOp::kURem) {
        return true;
      }
      if (in.op == SsaOp::kRegion) {
        const SsaRegionId sub = in.sub_region;
        if (self(self, sub)) return true;
        if (prog.regions[sub].kind == SsaRegionKind::kIf &&
            prog.regions[sub].else_region != kInvalidSsaRegion) {
          if (self(self, prog.regions[sub].else_region)) return true;
        }
        for (const SsaRegionId ss : prog.regions[sub].sub_stages) {
          if (self(self, ss)) return true;
        }
      }
    }
    return false;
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
      const SsaRegion& sub = prog.regions[sub_id];
      if (!is_loop(sub.kind)) continue;

      bool guaranteed_nonempty = false;
      if (is_counted_loop(sub.kind) && sub.loop_begin != kInvalidSsaValue &&
          sub.loop_end != kInvalidSsaValue) {
        const SsaInst& lb = prog.insts[sub.loop_begin];
        const SsaInst& le = prog.insts[sub.loop_end];
        if (lb.op == SsaOp::kConstInt && le.op == SsaOp::kConstInt &&
            static_cast<uint64_t>(lb.imm) < static_cast<uint64_t>(le.imm)) {
          guaranteed_nonempty = true;
        }
      }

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
      remaining.reserve(sub.insts.size());
      bool saw_early_exit = false;
      for (const SsaInstId id : sub.insts) {
        const SsaInst& inst = prog.insts[id];
        bool is_m13_load = false;
        bool hoistable = is_pure_hoistable(inst);
        if (!hoistable &&
            (inst.op == SsaOp::kDescLoad || inst.op == SsaOp::kLoadAt) &&
            (inst.flags & 1U) == 0U && inst.op_count >= 1U) {
          const SsaValueId ptr_id = prog.operand_pool[inst.op_begin];
          const bool ro = is_readonly_domain(ptr_id);
          const bool proven_deref = is_proven_deref_load(inst);
          const bool must_exec_once =
              guaranteed_nonempty && !saw_early_exit && ro;
          if (ro && (proven_deref || must_exec_once)) {
            hoistable = true;
            is_m13_load = true;
          }
        }
        if (hoistable) {
          for (const SsaValueId op : prog.Operands(id)) {
            if (defined_inside.contains(op)) {
              hoistable = false;
              break;
            }
          }
        }
        if (hoistable) {
          defined_inside.erase(id);
          hoisted.push_back(id);
          if (is_m13_load) ++stats.m13_licm_hoisted;
        } else {
          remaining.push_back(id);
          if (inst.op == SsaOp::kBreakIf || inst.op == SsaOp::kReturn ||
              inst.op == SsaOp::kErrorBarrier || inst.op == SsaOp::kSDiv ||
              inst.op == SsaOp::kSRem || inst.op == SsaOp::kUDiv ||
              inst.op == SsaOp::kURem) {
            saw_early_exit = true;
          } else if (inst.op == SsaOp::kRegion) {
            const SsaRegionId sr_id = inst.sub_region;
            bool sub_exits = region_may_exit(region_may_exit, sr_id);
            if (!sub_exits && prog.regions[sr_id].kind == SsaRegionKind::kIf &&
                prog.regions[sr_id].else_region != kInvalidSsaRegion) {
              sub_exits = region_may_exit(region_may_exit,
                                          prog.regions[sr_id].else_region);
            }
            if (!sub_exits) {
              for (const SsaRegionId ss : prog.regions[sr_id].sub_stages) {
                if (region_may_exit(region_may_exit, ss)) {
                  sub_exits = true;
                  break;
                }
              }
            }
            if (sub_exits) {
              saw_early_exit = true;
            }
          }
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

// Pass 3.5 (E22): Structured dead-region elimination (constant `kIf`
// flattening, proven-0-trip / dead effect-free loop removal) and bounded
// structured loop unswitching for provably loop-invariant pure boolean
// conditions in `kLoopTile`/`kLoopVec`/`kLoopWhile`.
void RunUnswitchAndDeadRegionPass(LambSsaProgram& prog,
                                  LambSsaOptStats& stats) {
  constexpr size_t kMaxUnswitchBodyInsts = 48U;
  constexpr uint32_t kMaxUnswitchPerLoop = 2U;

  auto is_unswitchable_loop = [](SsaRegionKind k) noexcept {
    return k == SsaRegionKind::kLoopTile || k == SsaRegionKind::kLoopVec ||
           k == SsaRegionKind::kLoopWhile;
  };
  auto is_counted_loop = [](SsaRegionKind k) noexcept {
    return k == SsaRegionKind::kLoopTile || k == SsaRegionKind::kLoopWord64 ||
           k == SsaRegionKind::kLoopVec || k == SsaRegionKind::kLoopRun;
  };

  auto has_observable_effect = [&](auto&& self, SsaRegionId rid) -> bool {
    const SsaRegion& reg = prog.regions[rid];
    for (const SsaInstId id : reg.insts) {
      const SsaInst& inst = prog.insts[id];
      if (inst.op == SsaOp::kYield || inst.op == SsaOp::kBreakIf) continue;
      if (inst.op == SsaOp::kRegion) {
        const SsaRegionId sub = inst.sub_region;
        if (self(self, sub)) return true;
        if (prog.regions[sub].kind == SsaRegionKind::kIf &&
            prog.regions[sub].else_region != kInvalidSsaRegion) {
          if (self(self, prog.regions[sub].else_region)) return true;
        }
        for (const SsaRegionId ss : prog.regions[sub].sub_stages) {
          if (self(self, ss)) return true;
        }
        continue;
      }
      if (inst.HasSideEffect() || inst.op == SsaOp::kSDiv ||
          inst.op == SsaOp::kSRem || inst.op == SsaOp::kUDiv ||
          inst.op == SsaOp::kURem || inst.op == SsaOp::kLoad ||
          inst.op == SsaOp::kLoadAt || inst.op == SsaOp::kDescLoad ||
          inst.op == SsaOp::kLoadBit || inst.op == SsaOp::kGather ||
          inst.op == SsaOp::kMaskedLoad) {
        return true;
      }
    }
    return false;
  };

  auto count_region_insts = [&](auto&& self, SsaRegionId rid,
                                bool* has_alloca) -> size_t {
    size_t n = 0;
    const SsaRegion& reg = prog.regions[rid];
    for (const SsaInstId id : reg.insts) {
      const SsaInst& inst = prog.insts[id];
      if (inst.op == SsaOp::kAllocaScratch) {
        *has_alloca = true;
      }
      if (inst.op == SsaOp::kRegionArg || inst.op == SsaOp::kYield) continue;
      ++n;
      if (inst.op == SsaOp::kRegion) {
        const SsaRegionId sub = inst.sub_region;
        n += self(self, sub, has_alloca);
        if (prog.regions[sub].kind == SsaRegionKind::kIf &&
            prog.regions[sub].else_region != kInvalidSsaRegion) {
          n += self(self, prog.regions[sub].else_region, has_alloca);
        }
        for (const SsaRegionId ss : prog.regions[sub].sub_stages) {
          n += self(self, ss, has_alloca);
        }
      }
    }
    return n;
  };

  // Pre-compute use counts and secondary `kRegionResult` mappings so dead-loop
  // checks and region flattening stay linear.
  std::vector<uint32_t> use_count(prog.insts.size(), 0);
  std::unordered_map<SsaInstId, std::vector<SsaInstId>> region_results;
  auto rebuild_uses = [&]() {
    use_count.assign(prog.insts.size(), 0);
    region_results.clear();
    auto scan = [&](auto&& self, SsaRegionId rid) -> void {
      const SsaRegion& reg = prog.regions[rid];
      auto bump = [&](SsaValueId v) {
        if (v < use_count.size()) ++use_count[v];
      };
      if (reg.loop_begin != kInvalidSsaValue) bump(reg.loop_begin);
      if (reg.loop_end != kInvalidSsaValue) bump(reg.loop_end);
      if (reg.loop_step != kInvalidSsaValue) bump(reg.loop_step);
      for (const SsaValueId c : reg.carried_inits) bump(c);
      for (const SsaInstId id : reg.insts) {
        const SsaInst& inst = prog.insts[id];
        if (inst.op == SsaOp::kRegionResult && inst.op_count == 1U) {
          region_results[prog.Operand(id, 0)].push_back(id);
        }
        for (const SsaValueId op : prog.Operands(id)) bump(op);
        if (inst.op == SsaOp::kRegion) {
          const SsaRegionId sub = inst.sub_region;
          self(self, sub);
          if (prog.regions[sub].kind == SsaRegionKind::kIf &&
              prog.regions[sub].else_region != kInvalidSsaRegion) {
            self(self, prog.regions[sub].else_region);
          }
          for (const SsaRegionId ss : prog.regions[sub].sub_stages) {
            self(self, ss);
          }
        }
      }
    };
    scan(scan, prog.entry_region);
  };

  auto region_outputs_used = [&](SsaInstId reg_inst_id) -> bool {
    // Secondary kRegionResult nodes themselves count as uses of `reg_inst_id`,
    // so check whether any consumer other than those kRegionResults exists.
    const auto it = region_results.find(reg_inst_id);
    const uint32_t rr_count = it != region_results.end()
                                  ? static_cast<uint32_t>(it->second.size())
                                  : 0U;
    if (use_count[reg_inst_id] > rr_count) return true;
    if (it != region_results.end()) {
      for (const SsaInstId rr : it->second) {
        if (use_count[rr] > 0U) return true;
      }
    }
    return false;
  };

  SsaSubstTable subst(prog.insts.size());

  auto bind_region_outputs = [&](SsaRegionId parent_r, SsaInstId reg_inst_id,
                                 const std::vector<SsaValueId>& vals) {
    if (!vals.empty()) {
      subst.Bind(reg_inst_id, vals[0]);
    }
    const auto it = region_results.find(reg_inst_id);
    if (it != region_results.end()) {
      std::unordered_set<SsaInstId> dead_rr;
      for (const SsaInstId rr : it->second) {
        const uint32_t out_idx = prog.insts[rr].aux;
        if (out_idx < vals.size()) {
          subst.Bind(rr, vals[out_idx]);
        }
        dead_rr.insert(rr);
      }
      std::erase_if(prog.regions[parent_r].insts,
                    [&](SsaInstId x) { return dead_rr.contains(x); });
    }
  };

  auto collect_defs = [&](auto&& rec, SsaRegionId r,
                          std::unordered_set<SsaValueId>& out) -> void {
    for (const SsaInstId id : prog.regions[r].insts) {
      out.insert(id);
      if (prog.insts[id].op == SsaOp::kRegion) {
        const SsaRegionId sub = prog.insts[id].sub_region;
        rec(rec, sub, out);
        if (prog.regions[sub].kind == SsaRegionKind::kIf &&
            prog.regions[sub].else_region != kInvalidSsaRegion) {
          rec(rec, prog.regions[sub].else_region, out);
        }
        for (const SsaRegionId ss : prog.regions[sub].sub_stages) {
          rec(rec, ss, out);
        }
      }
    }
  };

  // Clones a region subtree into fresh regions/instructions. When
  // `forced_if_region` is encountered as a `kRegion`, splices the forced branch
  // (`forced_if_taken`) directly into the enclosing cloned region.
  auto clone_insts =
      [&](auto&& self_insts, auto&& self_reg, SsaRegionId src_r,
          SsaRegionId dst_r, std::unordered_map<SsaValueId, SsaValueId>& vmap,
          SsaRegionId forced_if_region, bool forced_if_taken, bool strip_yield,
          std::vector<SsaValueId>* yield_out) -> void {
    auto remap_val = [&](SsaValueId v) -> SsaValueId {
      if (v == kInvalidSsaValue) return v;
      v = subst.Resolve(v);
      if (const auto it = vmap.find(v); it != vmap.end()) return it->second;
      return v;
    };
    const std::vector<SsaInstId> src_insts = prog.regions[src_r].insts;
    for (const SsaInstId old_id : src_insts) {
      const SsaInst old_inst = prog.insts[old_id];
      if (old_inst.op == SsaOp::kYield && strip_yield) {
        if (yield_out != nullptr) {
          yield_out->clear();
          const auto ops = prog.Operands(old_id);
          yield_out->reserve(ops.size());
          for (const SsaValueId ov : ops) yield_out->push_back(remap_val(ov));
        }
        continue;
      }
      if (old_inst.op == SsaOp::kRegion &&
          old_inst.sub_region == forced_if_region) {
        const SsaRegionId branch_r =
            forced_if_taken ? old_inst.sub_region
                            : prog.regions[old_inst.sub_region].else_region;
        std::vector<SsaValueId> br_yields;
        if (branch_r != kInvalidSsaRegion) {
          self_insts(self_insts, self_reg, branch_r, dst_r, vmap,
                     kInvalidSsaRegion, false, /*strip_yield=*/true,
                     &br_yields);
        }
        if (!br_yields.empty()) {
          vmap[old_id] = br_yields[0];
          const auto it = region_results.find(old_id);
          if (it != region_results.end()) {
            for (const SsaInstId rr : it->second) {
              const uint32_t out_idx = prog.insts[rr].aux;
              if (out_idx < br_yields.size()) vmap[rr] = br_yields[out_idx];
            }
          }
        }
        continue;
      }
      if (old_inst.op == SsaOp::kRegionResult && old_inst.op_count == 1U) {
        const SsaValueId src_reg_inst = subst.Resolve(prog.Operand(old_id, 0));
        if (prog.insts[src_reg_inst].op == SsaOp::kRegion &&
            prog.insts[src_reg_inst].sub_region == forced_if_region) {
          // Already mapped to the forced branch's yielded value above.
          continue;
        }
      }
      SsaInst ni = old_inst;
      if (old_inst.op == SsaOp::kRegion) {
        ni.sub_region =
            self_reg(self_reg, self_insts, old_inst.sub_region, dst_r, vmap,
                     forced_if_region, forced_if_taken);
      }
      const auto ops_span = prog.Operands(old_id);
      std::vector<SsaValueId> new_ops;
      new_ops.reserve(ops_span.size());
      for (const SsaValueId ov : ops_span) new_ops.push_back(remap_val(ov));
      ni.op_begin = static_cast<uint32_t>(prog.operand_pool.size());
      ni.op_count = static_cast<uint32_t>(new_ops.size());
      prog.operand_pool.insert(prog.operand_pool.end(), new_ops.begin(),
                               new_ops.end());
      const auto new_id = static_cast<SsaInstId>(prog.insts.size());
      prog.insts.push_back(ni);
      prog.regions[dst_r].insts.push_back(new_id);
      vmap[old_id] = new_id;
    }
  };

  auto clone_region = [&](auto&& self_reg, auto&& self_insts, SsaRegionId src_r,
                          SsaRegionId new_parent,
                          std::unordered_map<SsaValueId, SsaValueId>& vmap,
                          SsaRegionId forced_if_region,
                          bool forced_if_taken) -> SsaRegionId {
    auto remap_val = [&](SsaValueId v) -> SsaValueId {
      if (v == kInvalidSsaValue) return v;
      v = subst.Resolve(v);
      if (const auto it = vmap.find(v); it != vmap.end()) return it->second;
      return v;
    };
    const SsaRegion src = prog.regions[src_r];
    const auto dst_r = static_cast<SsaRegionId>(prog.regions.size());
    SsaRegion dst;
    dst.kind = src.kind;
    dst.parent = new_parent;
    dst.tag = forced_if_taken ? src.tag : (src.tag + ".uf");
    dst.lanes = src.lanes;
    dst.tile_rows = src.tile_rows;
    dst.trip_hint = src.trip_hint;
    dst.amac_ring_size = src.amac_ring_size;
    dst.loop_role = src.loop_role;
    dst.disable_vec_unroll = src.disable_vec_unroll;
    dst.nuw_step = src.nuw_step;
    dst.branch_hint = src.branch_hint;
    dst.loop_begin = remap_val(src.loop_begin);
    dst.loop_end = remap_val(src.loop_end);
    dst.loop_step = remap_val(src.loop_step);
    dst.carried_inits.reserve(src.carried_inits.size());
    for (const SsaValueId c : src.carried_inits) {
      dst.carried_inits.push_back(remap_val(c));
    }
    dst.result_types = src.result_types;
    prog.regions.push_back(std::move(dst));

    self_insts(self_insts, self_reg, src_r, dst_r, vmap, forced_if_region,
               forced_if_taken, /*strip_yield=*/false, nullptr);
    if (src.kind == SsaRegionKind::kIf &&
        src.else_region != kInvalidSsaRegion) {
      const SsaRegionId new_else =
          self_reg(self_reg, self_insts, src.else_region, dst_r, vmap,
                   forced_if_region, forced_if_taken);
      prog.regions[dst_r].else_region = new_else;
    }
    for (const SsaRegionId ss : src.sub_stages) {
      const SsaRegionId new_ss = self_reg(self_reg, self_insts, ss, dst_r, vmap,
                                          forced_if_region, forced_if_taken);
      prog.regions[dst_r].sub_stages.push_back(new_ss);
    }
    return dst_r;
  };

  auto try_remove_dead_or_empty_loop = [&](SsaRegionId parent_r, size_t idx,
                                           SsaInstId reg_inst_id,
                                           SsaRegionId loop_r) -> bool {
    const SsaRegion& lp = prog.regions[loop_r];
    // Case A: Proven 0 trip count on counted loop (matches codegen `Ult`).
    if (is_counted_loop(lp.kind) && lp.loop_begin != kInvalidSsaValue &&
        lp.loop_end != kInvalidSsaValue) {
      const SsaValueId lb = subst.Resolve(lp.loop_begin);
      const SsaValueId le = subst.Resolve(lp.loop_end);
      if (prog.insts[lb].op == SsaOp::kConstInt &&
          prog.insts[le].op == SsaOp::kConstInt &&
          static_cast<uint64_t>(prog.insts[lb].imm) >=
              static_cast<uint64_t>(prog.insts[le].imm)) {
        std::vector<SsaValueId> inits;
        inits.reserve(lp.carried_inits.size());
        for (const SsaValueId c : lp.carried_inits) {
          inits.push_back(subst.Resolve(c));
        }
        bind_region_outputs(parent_r, reg_inst_id, inits);
        prog.regions[parent_r].insts.erase(
            prog.regions[parent_r].insts.begin() + static_cast<ptrdiff_t>(idx));
        ++stats.dead_regions_removed;
        return true;
      }
    }
    // Case B: Effect-free counted loop with unused outputs or identity yield.
    if (is_counted_loop(lp.kind) &&
        !has_observable_effect(has_observable_effect, loop_r)) {
      bool identity_yield = false;
      if (lp.carried_inits.empty()) {
        identity_yield = true;
      } else {
        std::vector<SsaValueId> carried_args(lp.carried_inits.size(),
                                             kInvalidSsaValue);
        std::vector<SsaValueId> yield_ops;
        for (const SsaInstId iid : lp.insts) {
          const SsaInst& in = prog.insts[iid];
          if (in.op == SsaOp::kRegionArg && in.aux > 0U &&
              in.aux - 1U < carried_args.size()) {
            carried_args[in.aux - 1U] = iid;
          } else if (in.op == SsaOp::kYield) {
            const auto ops = prog.Operands(iid);
            yield_ops.assign(ops.begin(), ops.end());
          }
        }
        if (yield_ops.size() == carried_args.size()) {
          identity_yield = true;
          for (size_t k = 0; k < carried_args.size(); ++k) {
            if (subst.Resolve(yield_ops[k]) != carried_args[k]) {
              identity_yield = false;
              break;
            }
          }
          // Any `kBreakIf` targeting this loop (directly or via nested
          // `kIf`/`kBlock`) must also yield the unmodified carried args.
          if (identity_yield) {
            auto breaks_are_identity = [&](auto&& self, SsaRegionId r) -> bool {
              for (const SsaInstId iid : prog.regions[r].insts) {
                const SsaInst& in = prog.insts[iid];
                if (in.op == SsaOp::kBreakIf) {
                  const auto bops = prog.Operands(iid);
                  if (bops.size() != 1U + carried_args.size()) return false;
                  for (size_t k = 0; k < carried_args.size(); ++k) {
                    if (subst.Resolve(bops[1U + k]) != carried_args[k]) {
                      return false;
                    }
                  }
                } else if (in.op == SsaOp::kRegion) {
                  const SsaRegionId sub = in.sub_region;
                  const SsaRegionKind sk = prog.regions[sub].kind;
                  if (sk == SsaRegionKind::kIf || sk == SsaRegionKind::kBlock) {
                    if (!self(self, sub)) return false;
                    if (sk == SsaRegionKind::kIf &&
                        prog.regions[sub].else_region != kInvalidSsaRegion &&
                        !self(self, prog.regions[sub].else_region)) {
                      return false;
                    }
                  }
                }
              }
              return true;
            };
            identity_yield = breaks_are_identity(breaks_are_identity, loop_r);
          }
        }
      }
      if (identity_yield || !region_outputs_used(reg_inst_id)) {
        std::vector<SsaValueId> inits;
        if (identity_yield) {
          inits.reserve(lp.carried_inits.size());
          for (const SsaValueId c : lp.carried_inits) {
            inits.push_back(subst.Resolve(c));
          }
        }
        // Always erase secondary `kRegionResult`s so outer unswitching cannot
        // clone a dangling `kRegionResult`.
        bind_region_outputs(parent_r, reg_inst_id, inits);
        prog.regions[parent_r].insts.erase(
            prog.regions[parent_r].insts.begin() + static_cast<ptrdiff_t>(idx));
        ++stats.dead_regions_removed;
        return true;
      }
    }
    return false;
  };

  auto try_unswitch_loop = [&](SsaRegionId parent_r, size_t idx,
                               SsaInstId reg_inst_id, SsaRegionId loop_r,
                               uint32_t* budget) -> bool {
    if (*budget == 0U || !is_unswitchable_loop(prog.regions[loop_r].kind)) {
      return false;
    }
    bool has_alloca = false;
    if (count_region_insts(count_region_insts, loop_r, &has_alloca) >
            kMaxUnswitchBodyInsts ||
        has_alloca) {
      return false;
    }
    std::unordered_set<SsaValueId> defs_in_loop;
    collect_defs(collect_defs, loop_r, defs_in_loop);

    SsaRegionId candidate_if = kInvalidSsaRegion;
    SsaValueId candidate_cond = kInvalidSsaValue;
    for (const SsaInstId iid : prog.regions[loop_r].insts) {
      const SsaInst& in = prog.insts[iid];
      if (in.op != SsaOp::kRegion) continue;
      const SsaRegion& sr = prog.regions[in.sub_region];
      if (sr.kind != SsaRegionKind::kIf) continue;
      const SsaValueId cond = subst.Resolve(sr.loop_begin);
      if (cond == kInvalidSsaValue) continue;
      const SsaInst& ci = prog.insts[cond];
      if (ci.type != SsaType::Bool(1) || ci.op == SsaOp::kConstInt) continue;
      if (defs_in_loop.contains(cond)) continue;
      candidate_if = in.sub_region;
      candidate_cond = cond;
      break;
    }
    if (candidate_if == kInvalidSsaRegion) return false;

    const std::vector<SsaType> res_types = prog.regions[loop_r].result_types;
    const std::string unsw_tag = prog.regions[candidate_if].tag;

    const auto if_then_r = static_cast<SsaRegionId>(prog.regions.size());
    SsaRegion if_then;
    if_then.kind = SsaRegionKind::kIf;
    if_then.parent = parent_r;
    if_then.tag = unsw_tag;
    if_then.loop_begin = candidate_cond;
    if_then.result_types = res_types;
    prog.regions.push_back(std::move(if_then));

    const auto if_else_r = static_cast<SsaRegionId>(prog.regions.size());
    SsaRegion if_else;
    if_else.kind = SsaRegionKind::kBlock;
    if_else.parent = if_then_r;
    if_else.tag = unsw_tag + ".else";
    if_else.result_types = res_types;
    prog.regions.push_back(std::move(if_else));
    prog.regions[if_then_r].else_region = if_else_r;

    std::unordered_map<SsaValueId, SsaValueId> map_t;
    const SsaRegionId true_loop_r =
        clone_region(clone_region, clone_insts, loop_r, if_then_r, map_t,
                     candidate_if, /*forced_if_taken=*/true);
    std::unordered_map<SsaValueId, SsaValueId> map_f;
    const SsaRegionId false_loop_r =
        clone_region(clone_region, clone_insts, loop_r, if_else_r, map_f,
                     candidate_if, /*forced_if_taken=*/false);

    auto wrap_loop_in_branch = [&](SsaRegionId br_r, SsaRegionId lp_r) {
      SsaInst lp_inst;
      lp_inst.op = SsaOp::kRegion;
      lp_inst.type = res_types.empty() ? SsaType::Void() : res_types[0];
      lp_inst.sub_region = lp_r;
      const auto lp_id = static_cast<SsaInstId>(prog.insts.size());
      prog.insts.push_back(lp_inst);
      prog.regions[br_r].insts.push_back(lp_id);

      std::vector<SsaValueId> yvals;
      if (!res_types.empty()) {
        yvals.push_back(lp_id);
        for (size_t k = 1; k < res_types.size(); ++k) {
          SsaInst rr;
          rr.op = SsaOp::kRegionResult;
          rr.type = res_types[k];
          rr.aux = static_cast<uint32_t>(k);
          rr.op_begin = static_cast<uint32_t>(prog.operand_pool.size());
          rr.op_count = 1U;
          prog.operand_pool.push_back(lp_id);
          const auto rr_id = static_cast<SsaInstId>(prog.insts.size());
          prog.insts.push_back(rr);
          prog.regions[br_r].insts.push_back(rr_id);
          yvals.push_back(rr_id);
        }
        SsaInst y;
        y.op = SsaOp::kYield;
        y.type = SsaType::Void();
        y.op_begin = static_cast<uint32_t>(prog.operand_pool.size());
        y.op_count = static_cast<uint32_t>(yvals.size());
        prog.operand_pool.insert(prog.operand_pool.end(), yvals.begin(),
                                 yvals.end());
        const auto y_id = static_cast<SsaInstId>(prog.insts.size());
        prog.insts.push_back(y);
        prog.regions[br_r].insts.push_back(y_id);
      }
    };
    wrap_loop_in_branch(if_then_r, true_loop_r);
    wrap_loop_in_branch(if_else_r, false_loop_r);

    // Replace the original loop `kRegion` with the new unswitched `kIf`
    // (and emit fresh `kRegionResult`s for multi-result loops).
    SsaInst if_inst;
    if_inst.op = SsaOp::kRegion;
    if_inst.type = res_types.empty() ? SsaType::Void() : res_types[0];
    if_inst.sub_region = if_then_r;
    const auto new_if_id = static_cast<SsaInstId>(prog.insts.size());
    prog.insts.push_back(if_inst);

    std::vector<SsaValueId> new_outs;
    std::vector<SsaInstId> insert_seq;
    insert_seq.push_back(new_if_id);
    if (!res_types.empty()) {
      new_outs.push_back(new_if_id);
      for (size_t k = 1; k < res_types.size(); ++k) {
        SsaInst rr;
        rr.op = SsaOp::kRegionResult;
        rr.type = res_types[k];
        rr.aux = static_cast<uint32_t>(k);
        rr.op_begin = static_cast<uint32_t>(prog.operand_pool.size());
        rr.op_count = 1U;
        prog.operand_pool.push_back(new_if_id);
        const auto rr_id = static_cast<SsaInstId>(prog.insts.size());
        prog.insts.push_back(rr);
        insert_seq.push_back(rr_id);
        new_outs.push_back(rr_id);
      }
    }
    auto& p_insts = prog.regions[parent_r].insts;
    p_insts.erase(p_insts.begin() + static_cast<ptrdiff_t>(idx));
    p_insts.insert(p_insts.begin() + static_cast<ptrdiff_t>(idx),
                   insert_seq.begin(), insert_seq.end());
    bind_region_outputs(parent_r, reg_inst_id, new_outs);
    --(*budget);
    ++stats.loop_unswitch;
    return true;
  };

  rebuild_uses();
  std::unordered_map<SsaRegionId, uint32_t> loop_budget;

  auto walk = [&](auto&& self, SsaRegionId rid) -> void {
    for (size_t idx = 0; idx < prog.regions[rid].insts.size();) {
      const SsaInstId id = prog.regions[rid].insts[idx];
      if (prog.insts[id].op != SsaOp::kRegion) {
        ++idx;
        continue;
      }
      const SsaRegionId sub_id = prog.insts[id].sub_region;
      const SsaRegionKind sub_kind = prog.regions[sub_id].kind;
      // Recurse into children first (bottom-up).
      self(self, sub_id);
      if (sub_kind == SsaRegionKind::kIf &&
          prog.regions[sub_id].else_region != kInvalidSsaRegion) {
        self(self, prog.regions[sub_id].else_region);
      }
      const std::vector<SsaRegionId> stages = prog.regions[sub_id].sub_stages;
      for (const SsaRegionId ss : stages) self(self, ss);

      // Dead `kIf` flattening for proven-constant scalar boolean condition.
      if (sub_kind == SsaRegionKind::kIf) {
        const SsaValueId cond = subst.Resolve(prog.regions[sub_id].loop_begin);
        if (cond != kInvalidSsaValue &&
            prog.insts[cond].op == SsaOp::kConstInt &&
            prog.insts[cond].type == SsaType::Bool(1)) {
          const bool taken = prog.insts[cond].imm != 0;
          const SsaRegionId chosen =
              taken ? sub_id : prog.regions[sub_id].else_region;
          std::vector<SsaInstId> spliced;
          std::vector<SsaValueId> yield_ops;
          if (chosen != kInvalidSsaRegion) {
            const std::vector<SsaInstId> ch_insts = prog.regions[chosen].insts;
            spliced.reserve(ch_insts.size());
            for (const SsaInstId cid : ch_insts) {
              if (prog.insts[cid].op == SsaOp::kYield) {
                const auto ops = prog.Operands(cid);
                yield_ops.assign(ops.begin(), ops.end());
                for (SsaValueId& yv : yield_ops) yv = subst.Resolve(yv);
              } else {
                if (prog.insts[cid].op == SsaOp::kRegion) {
                  prog.regions[prog.insts[cid].sub_region].parent = rid;
                }
                spliced.push_back(cid);
              }
            }
          }
          auto& p_insts = prog.regions[rid].insts;
          p_insts.erase(p_insts.begin() + static_cast<ptrdiff_t>(idx));
          p_insts.insert(p_insts.begin() + static_cast<ptrdiff_t>(idx),
                         spliced.begin(), spliced.end());
          bind_region_outputs(rid, id, yield_ops);
          ++stats.dead_regions_removed;
          // Re-inspect the newly spliced instructions at `idx`.
          continue;
        }
        ++idx;
        continue;
      }

      if (try_remove_dead_or_empty_loop(rid, idx, id, sub_id)) {
        continue;
      }

      auto [bit, inserted] = loop_budget.emplace(sub_id, kMaxUnswitchPerLoop);
      (void)inserted;
      if (try_unswitch_loop(rid, idx, id, sub_id, &bit->second)) {
        // Carry remaining budget onto the newly cloned loops (already reduced),
        // then re-visit the new `kIf` at `idx` to simplify empty cloned loops.
        const SsaRegionId new_if_r =
            prog.insts[prog.regions[rid].insts[idx]].sub_region;
        const SsaRegionId new_else_r = prog.regions[new_if_r].else_region;
        for (const SsaInstId ti : prog.regions[new_if_r].insts) {
          if (prog.insts[ti].op == SsaOp::kRegion) {
            loop_budget[prog.insts[ti].sub_region] = bit->second;
          }
        }
        if (new_else_r != kInvalidSsaRegion) {
          for (const SsaInstId ei : prog.regions[new_else_r].insts) {
            if (prog.insts[ei].op == SsaOp::kRegion) {
              loop_budget[prog.insts[ei].sub_region] = bit->second;
            }
          }
        }
        // Refresh `region_results` for newly cloned regions before recursing.
        subst.Apply(prog);
        rebuild_uses();
        continue;
      }

      ++idx;
    }
  };
  walk(walk, prog.entry_region);
  subst.Apply(prog);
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
  SsaSubstTable mbuf_subst(prog.insts.size());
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
          // Snapshot operands before emitting splat helpers, which append to
          // `prog.operand_pool` and may invalidate a `std::span` into it.
          const auto old_ops_span = prog.Operands(old_id);
          const std::vector<SsaValueId> old_ops(old_ops_span.begin(),
                                                old_ops_span.end());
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
        mbuf_subst.Bind(cut_vals[c], ld_id);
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
  mbuf_subst.Apply(prog);
}

// Pass 5: AMAC State-Machine accounting & ring validation (A5-1).
void RunAmacPrepPass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  for (auto& reg : prog.regions) {
    if (reg.kind == SsaRegionKind::kLoopStateMachine) {
      if (reg.amac_ring_size < 4U) reg.amac_ring_size = 8U;
      if (reg.amac_ring_size > 16U) reg.amac_ring_size = 16U;
      reg.loop_role = SsaLoopRole::kAmacRing;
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
    case SsaOp::kMaskedLoad:
      return "masked_load";
    case SsaOp::kMaskedStore:
      return "masked_store";
    case SsaOp::kCompressStore:
      return "compress_store";
    case SsaOp::kPrefetch:
      return "prefetch";
    case SsaOp::kIsNullPtr:
      return "is_null_ptr";
    case SsaOp::kIsNotNullPtr:
      return "is_not_null_ptr";
    case SsaOp::kPtrToInt:
      return "ptrtoint";
    case SsaOp::kAdd:
      return "add";
    case SsaOp::kSub:
      return "sub";
    case SsaOp::kMul:
      return "mul";
    case SsaOp::kSignedMulHi64:
      return "smulhi64";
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
    case SsaOp::kAbs:
      return "abs";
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
    case SsaOp::kFshl:
      return "fshl";
    case SsaOp::kFshr:
      return "fshr";
    case SsaOp::kPopcnt:
      return "popcnt";
    case SsaOp::kCttz:
      return "cttz";
    case SsaOp::kCtlz:
      return "ctlz";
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
    case SsaOp::kDeinterleave:
      return "deinterleave";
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
    case SsaOp::kReduceFMin:
      return "reduce.fmin";
    case SsaOp::kReduceFMax:
      return "reduce.fmax";
    case SsaOp::kHashInt64:
      return "hash.i64";
    case SsaOp::kHashCombine64:
      return "hash.combine64";
    case SsaOp::kSwissTagMatch16:
      return "swiss.tag16";
    case SsaOp::kFastLanesUnpack:
      return "fastlanes.unpack";
    case SsaOp::kBitUnpack:
      return "bit.unpack";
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
    if (opts.enable_unswitch) RunUnswitchAndDeadRegionPass(p, stats);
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

// ---------------------------------------------------------------------------
// Shared Lane-Polymorphic Helpers (`EmitAppendRowsSsa`, `EmitLambScalarToSsa`)
// ---------------------------------------------------------------------------

SsaValueId EmitAppendRowsSsa(LambSsaBuilder& b, SsaValueId keep,
                             SsaValueId first_row, SsaValueId out_rows,
                             SsaValueId cursor, uint8_t width,
                             bool has_avx512f) {
  if (width == 1U) {
    // Rejected lanes overwrite only the unpublished tail.
    b.StoreAt(out_rows, cursor, b.Trunc(first_row, SsaType::U32()),
              alignof(uint32_t));
    return b.Add(cursor, b.ZExt(keep, SsaType::I64()), SsaCheckMode::kNuw);
  }
  const bool use_compress = width <= 8U || (width == 16U && has_avx512f);
  if (use_compress) {
    const SsaValueId rows =
        b.Iota(b.Trunc(first_row, SsaType::U32()), SsaType::U32(width));
    return b.CompressStore(out_rows, cursor, rows, keep);
  }
  // C4 narrow groups (16..64 lanes): enumerate set bits with cttz + blsr.
  const SsaValueId bits = b.BitMask(keep, SsaType::I64());
  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId one = b.ConstI64(1);
  const std::array<SsaValueId, 2> inits{bits, cursor};
  auto wh = b.BeginWhile("ar", inits);
  b.BreakIf(b.ICmp(SsaCmpPred::kEq, wh.carried[0], zero), wh.carried);
  const SsaValueId bit = b.Cttz(wh.carried[0], /*is_zero_undef=*/true);
  b.StoreAt(out_rows, wh.carried[1],
            b.Trunc(b.Add(first_row, bit), SsaType::U32()), alignof(uint32_t));
  const std::array<SsaValueId, 2> next{
      b.Blsr(wh.carried[0]),
      b.Add(wh.carried[1], one, SsaCheckMode::kNuw),
  };
  return b.EndLoop(wh, next)[1];
}

SsaValueId EmitLambScalarToSsa(LambSsaBuilder& b, const LambScalar& program,
                               const StageOptResult& opt,
                               std::span<const uint32_t> order,
                               const SsaLaneShape& shape,
                               std::span<const SsaLaneVal> inputs,
                               std::span<const SsaValueId> literals,
                               std::vector<SsaLaneVal>* vals) {
  using LK = LambScalar::Kind;
  using BO = BinaryOperation;
  using UO = UnaryOperation;
  using VT = ValueType;
  using FS = FactStrength;

  const uint8_t w = shape.width;
  const SsaType elem_ty = shape.ElemType();
  const SsaType bool_ty = SsaType::Bool(w);
  const SsaType f64_ty = SsaType::F64(w);
  const SsaType i64_ty = SsaType::I64(w);
  const SsaValueId zero = b.ConstI(elem_ty, 0);
  const SsaValueId one = b.ConstI(elem_ty, 1);
  const SsaValueId none = b.ConstI(bool_ty, 0);
  const SsaValueId all = b.ConstI(bool_ty, 1);
  const SsaValueId fzero = b.ConstF64(0.0, w);
  const SsaValueId fone = b.ConstF64(1.0, w);

  auto band = [&](SsaValueId a, SsaValueId c) -> SsaValueId {
    if (a == none || c == none) return none;
    if (a == all) return c;
    if (c == all) return a;
    return b.And(a, c);
  };
  auto bor = [&](SsaValueId a, SsaValueId c) -> SsaValueId {
    if (a == all || c == all) return all;
    if (a == none) return c;
    if (c == none) return a;
    return b.Or(a, c);
  };
  auto bnot = [&](SsaValueId a) -> SsaValueId {
    if (a == none) return all;
    if (a == all) return none;
    return b.Not(a);
  };
  auto bsel = [&](SsaValueId c, SsaValueId t, SsaValueId f) -> SsaValueId {
    if (c == all || t == f) return t;
    if (c == none) return f;
    return b.Select(c, t, f);
  };
  auto zext_elem = [&](SsaValueId mask) -> SsaValueId {
    if (mask == none) return zero;
    if (mask == all) return one;
    return b.ZExt(mask, elem_ty);
  };
  auto to_f64 = [&](const SsaLaneVal& lane) -> SsaValueId {
    const SsaType lty = b.Program().insts[lane.bits].type;
    if (lty.kind == SsaScalarKind::kF64) return lane.bits;
    if (lane.is_double) return b.BitCast(lane.bits, f64_ty);
    return b.SIToFP(lane.bits, f64_ty);
  };
  auto to_i64_bits = [&](SsaValueId v) -> SsaValueId {
    if (b.Program().insts[v].type.kind == SsaScalarKind::kF64) {
      return b.BitCast(v, i64_ty);
    }
    return v;
  };
  auto outside_i64 = [&](SsaValueId bits, int64_t lo, int64_t hi) {
    return bor(b.ICmp(SsaCmpPred::kSLt, bits, b.ConstI(elem_ty, lo)),
               b.ICmp(SsaCmpPred::kSGt, bits, b.ConstI(elem_ty, hi)));
  };
  auto non_bool = [&](const SsaLaneVal& l) -> SsaValueId {
    return band(bnot(l.is_null), bnot(b.ICmp(SsaCmpPred::kULe, l.bits, one)));
  };
  auto distinct_ssa = [&](BO op, const SsaLaneVal& l, const SsaLaneVal& r,
                          SsaValueId equal) -> SsaLaneVal {
    const SsaValueId same =
        bsel(bor(l.is_null, r.is_null), band(l.is_null, r.is_null), equal);
    return {zext_elem(op == BO::kIsNotDistinctFrom ? same : bnot(same)), none,
            false};
  };
  auto cmp_pred = [&](BO op) -> std::optional<SsaCmpPred> {
    const bool uns = shape.IsUnsigned();
    switch (op) {
      case BO::kEquals:
        return SsaCmpPred::kEq;
      case BO::kNotEquals:
        return SsaCmpPred::kNe;
      case BO::kLessThan:
        return uns ? SsaCmpPred::kULt : SsaCmpPred::kSLt;
      case BO::kLessThanEquals:
        return uns ? SsaCmpPred::kULe : SsaCmpPred::kSLe;
      case BO::kGreaterThan:
        return uns ? SsaCmpPred::kUGt : SsaCmpPred::kSGt;
      case BO::kGreaterThanEquals:
        return uns ? SsaCmpPred::kUGe : SsaCmpPred::kSGe;
      default:
        return std::nullopt;
    }
  };
  auto fcmp_pred = [](BO op) -> SsaCmpPred {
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
  };

  auto emit_unary_int = [&](UO op, const SsaLaneVal& c, bool checked,
                            bool bool_canonical,
                            SsaValueId* err) -> SsaLaneVal {
    const SsaValueId nn = bnot(c.is_null);
    if (op == UO::kIsNull || op == UO::kIsNotNull) {
      return {zext_elem(op == UO::kIsNull ? c.is_null : nn), none, false};
    }
    if (op == UO::kBitwiseNot) {
      return {b.Not(c.bits), c.is_null, false};
    }
    if (op == UO::kMinus) {
      if (!checked) return {b.Neg(c.bits), c.is_null, false};
      const SsaValueId v = b.Sub(zero, c.bits, SsaCheckMode::kCheckedOvf);
      const SsaValueId ovf = b.RegionResult(v, 1, bool_ty);
      *err = band(nn, ovf);
      return {v, c.is_null, false};
    }
    SsaValueId bt = none;
    if (bool_canonical) {
      bt = b.ICmp(SsaCmpPred::kNe, c.bits, zero);
    } else {
      *err = non_bool(c);
      bt = band(b.ICmp(SsaCmpPred::kNe, c.bits, zero),
                b.ICmp(SsaCmpPred::kULe, c.bits, one));
    }
    if (op == UO::kNot) {
      return {zext_elem(bnot(bt)), c.is_null, false};
    }
    const SsaValueId hit =
        band(nn, (op == UO::kIsTrue || op == UO::kIsNotTrue) ? bt : bnot(bt));
    return {
        zext_elem((op == UO::kIsNotTrue || op == UO::kIsNotFalse) ? bnot(hit)
                                                                  : hit),
        none, false};
  };

  auto emit_binary_int = [&](BO op, const SsaLaneVal& l, const SsaLaneVal& r,
                             bool checked, bool l_canon, bool r_canon,
                             SsaValueId* err) -> SsaLaneVal {
    const SsaValueId en = bor(l.is_null, r.is_null);
    const SsaValueId nn = bnot(en);
    if (const auto pred = cmp_pred(op)) {
      return {zext_elem(b.ICmp(*pred, l.bits, r.bits)), en, false};
    }
    if (op == BO::kAnd || op == BO::kOr || op == BO::kXor) {
      const SsaValueId lnz = b.ICmp(SsaCmpPred::kNe, l.bits, zero);
      const SsaValueId rnz = b.ICmp(SsaCmpPred::kNe, r.bits, zero);
      const SsaValueId l_bad = l_canon ? none : non_bool(l);
      if (op == BO::kXor) {
        *err = bor(l_bad, r_canon ? none : non_bool(r));
        return {zext_elem(b.Xor(lnz, rnz)), en, false};
      }
      const bool is_and = op == BO::kAnd;
      if (r_canon) {
        *err = l_bad;
      } else {
        const SsaValueId rhs_act = bor(l.is_null, is_and ? lnz : bnot(lnz));
        *err = bor(l_bad, bsel(rhs_act, non_bool(r), none));
      }
      if (l.is_null == none && r.is_null == none) {
        return {zext_elem(is_and ? band(lnz, rnz) : bor(lnz, rnz)), none,
                false};
      }
      const SsaValueId lt = band(bnot(l.is_null), lnz);
      const SsaValueId rt = band(bnot(r.is_null), rnz);
      const SsaValueId rb = is_and ? band(lt, rt) : bor(lt, rt);
      const SsaValueId rn = is_and ? bor(band(l.is_null, bor(r.is_null, rnz)),
                                         band(lt, r.is_null))
                                   : band(bnot(rb), en);
      return {zext_elem(rb), rn, false};
    }
    if (LambScalar::IsDistinct(op)) {
      return distinct_ssa(op, l, r, b.ICmp(SsaCmpPred::kEq, l.bits, r.bits));
    }
    if (op == BO::kAdd || op == BO::kSubtract || op == BO::kMultiply) {
      if (!checked) {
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
      const SsaValueId ovf = b.RegionResult(v, 1, bool_ty);
      *err = band(nn, ovf);
      return {v, en, false};
    }
    if (op == BO::kShiftLeft || op == BO::kShiftRight) {
      *err = band(nn, b.ICmp(SsaCmpPred::kSLt, r.bits, zero));
      const SsaValueId amt = b.And(r.bits, b.ConstI(elem_ty, 63));
      const SsaValueId sh =
          op == BO::kShiftLeft ? b.Shl(l.bits, amt) : b.LShr(l.bits, amt);
      return {b.Select(b.ICmp(SsaCmpPred::kULt, r.bits, b.ConstI(elem_ty, 64)),
                       sh, zero),
              en, false};
    }
    if (op == BO::kModulo || op == BO::kDivide) {
      const SsaValueId m1 = b.ConstI(elem_ty, -1);
      const SsaValueId min_v =
          b.ConstI(elem_ty, std::numeric_limits<int64_t>::min());
      const SsaValueId bad = bor(b.ICmp(SsaCmpPred::kEq, r.bits, zero),
                                 band(b.ICmp(SsaCmpPred::kEq, l.bits, min_v),
                                      b.ICmp(SsaCmpPred::kEq, r.bits, m1)));
      if (checked) *err = band(nn, bad);
      const SsaValueId divisor = bsel(bor(en, bad), one, r.bits);
      return {
          op == BO::kModulo ? b.SRem(l.bits, divisor) : b.SDiv(l.bits, divisor),
          en, false};
    }
    *err = all;
    return {zero, all, false};
  };

  auto emit_binary_double = [&](BO op, const SsaLaneVal& l, const SsaLaneVal& r,
                                bool unchecked, SsaValueId* err) -> SsaLaneVal {
    const SsaValueId en = bor(l.is_null, r.is_null);
    const SsaValueId nn = bnot(en);
    const SsaValueId lf = to_f64(l);
    const SsaValueId rf = to_f64(r);
    if (LambScalar::IsDistinct(op)) {
      const SsaValueId both_nan = band(b.IsNaN(lf), b.IsNaN(rf));
      return distinct_ssa(op, l, r,
                          bor(b.FCmp(SsaCmpPred::kOEq, lf, rf), both_nan));
    }
    if (IsComparison(op)) {
      return {zext_elem(b.FCmp(fcmp_pred(op), lf, rf)), en, false};
    }
    SsaValueId d = fzero;
    SsaValueId div_zero = none;
    if (op == BO::kAdd) {
      d = b.FAdd(lf, rf);
    } else if (op == BO::kSubtract) {
      d = b.FSub(lf, rf);
    } else if (op == BO::kMultiply) {
      d = b.FMul(lf, rf);
    } else if (op == BO::kDivide) {
      div_zero = b.FCmp(SsaCmpPred::kOEq, rf, fzero);
      const SsaValueId safe_r = bsel(bor(en, div_zero), fone, rf);
      d = b.FDiv(lf, safe_r);
    } else {
      *err = all;
      return {zero, all, true};
    }
    if (unchecked && op != BO::kDivide) {
      return {d, en, true};
    }
    const SsaValueId lfb = to_i64_bits(lf);
    const SsaValueId rfb = to_i64_bits(rf);
    const SsaValueId db = to_i64_bits(d);
    const SsaValueId ovf =
        band(band(b.IsFinite(lfb), b.IsFinite(rfb)), b.IsInf(db));
    *err = band(nn, bor(div_zero, ovf));
    return {d, en, true};
  };

  SsaValueId failed = none;
  std::vector<SsaValueId> masks(program.code.size(), all);
  vals->assign(program.code.size(), SsaLaneVal{zero, none, false});

  for (const uint32_t id : order) {
    const auto& inst = program.code[id];
    const uint32_t mask_id = program.MaskOf(id);
    const SsaValueId active =
        mask_id == LambScalar::kRootMask ? all : masks[mask_id - 1U];
    const bool fp = inst.type == VT::kDouble;
    const ScalarInstFacts* fact =
        id < opt.facts.size() ? &opt.facts[id] : nullptr;
    const bool unchecked =
        !shape.checked || (fact != nullptr && fact->unchecked != FS::kNone);
    auto canonical = [&](uint32_t c) {
      return c < opt.facts.size() && opt.facts[c].bool_canonical != FS::kNone;
    };
    auto promoted = [&](const SsaLaneVal& x) {
      return fp ? to_f64(x) : x.bits;
    };
    auto eval_binary = [&](BO op, SsaValueId* err) -> SsaLaneVal {
      const SsaLaneVal& l = (*vals)[inst.lhs];
      const SsaLaneVal& r = (*vals)[inst.rhs];
      if (fp || l.is_double || r.is_double) {
        return emit_binary_double(op, l, r, unchecked, err);
      }
      return emit_binary_int(op, l, r, !unchecked, canonical(inst.lhs),
                             canonical(inst.rhs), err);
    };

    SsaValueId err = none;
    SsaLaneVal out{zero, none, fp};
    switch (inst.kind) {
      case LK::kMask: {
        const SsaLaneVal& src = (*vals)[inst.lhs];
        SsaValueId cond = none;
        switch (inst.GetMaskOp()) {
          case LambScalar::MaskOp::kIsTrue:
            cond = band(bnot(src.is_null),
                        b.ICmp(SsaCmpPred::kNe, src.bits, zero));
            break;
          case LambScalar::MaskOp::kIsNotTrue:
          case LambScalar::MaskOp::kOrRight:
            cond = bor(src.is_null, b.ICmp(SsaCmpPred::kEq, src.bits, zero));
            break;
          case LambScalar::MaskOp::kIsNull:
            cond = src.is_null;
            break;
          case LambScalar::MaskOp::kAndRight:
            cond = bor(src.is_null, b.ICmp(SsaCmpPred::kNe, src.bits, zero));
            break;
          case LambScalar::MaskOp::kOnOk:
            cond = all;
            break;
          case LambScalar::MaskOp::kOnError:
            cond = none;
            break;
        }
        masks[id] = band(active, cond);
        continue;
      }
      case LK::kImm:
        out.bits = b.ConstI(elem_ty, program.imm_words[inst.lhs]);
        break;
      case LK::kNull:
        out.is_null = all;
        break;
      case LK::kFrameSlot: {
        SsaValueId v = literals[inst.lhs];
        if (shape.ScalarElemType() != SsaType::I64()) {
          v = b.Trunc(v, shape.ScalarElemType());
        }
        out.bits = w > 1U ? b.Splat(v, w) : v;
        break;
      }
      case LK::kInput:
        out = inputs[inst.lhs];
        out.is_double = fp;
        break;
      case LK::kUnary: {
        const SsaLaneVal& c = (*vals)[inst.lhs];
        if (c.is_double || (fp && inst.unary == UO::kMinus)) {
          if (inst.unary == UO::kIsNull || inst.unary == UO::kIsNotNull) {
            out = {zext_elem(inst.unary == UO::kIsNull ? c.is_null
                                                       : bnot(c.is_null)),
                   none, false};
          } else {
            out = {b.FNeg(to_f64(c)), c.is_null, true};
          }
        } else {
          out = emit_unary_int(inst.unary, c, !unchecked, canonical(inst.lhs),
                               &err);
        }
        break;
      }
      case LK::kCast:
      case LK::kSafeCast: {
        const SsaLaneVal& arg = (*vals)[inst.lhs];
        const auto& src_inst = program.code[inst.lhs];
        auto cast_res = [&](SsaValueId bits, SsaValueId invalid) -> SsaLaneVal {
          if (inst.kind == LK::kSafeCast) {
            return {bits, bor(arg.is_null, invalid), false};
          }
          err = invalid;
          return {bits, arg.is_null, false};
        };
        if (inst.predicate_result) {
          SsaValueId nonzero = none;
          if (arg.is_double) {
            nonzero = b.FCmp(SsaCmpPred::kUNe, to_f64(arg), fzero);
          } else {
            nonzero = b.ICmp(SsaCmpPred::kNe, arg.bits, zero);
          }
          out = {zext_elem(nonzero), arg.is_null, false};
        } else if (src_inst.type == inst.type ||
                   (LambScalar::Predicate(src_inst) &&
                    inst.type == VT::kInt64)) {
          out = arg;
        } else if (src_inst.type == VT::kDate || inst.type == VT::kDate) {
          if (inst.type != VT::kDate || unchecked) {
            out = arg;
          } else {
            using namespace std::chrono;
            constexpr int64_t kFirstDateDays =
                sys_days{year{1} / January / 1}.time_since_epoch().count();
            out = cast_res(arg.bits, band(bnot(arg.is_null),
                                          outside_i64(arg.bits, kFirstDateDays,
                                                      kDateMaxDays)));
          }
        } else {
          const SsaValueId number = to_f64(arg);
          if (inst.type == VT::kDouble) {
            out = {number, arg.is_null, true};
          } else {
            const SsaValueId rounded =
                b.FRound(bsel(arg.is_null, fzero, number));
            const SsaValueId valid =
                band(b.FCmp(SsaCmpPred::kOGe, rounded, b.ConstF64(-0x1p63, w)),
                     b.FCmp(SsaCmpPred::kOLt, rounded, b.ConstF64(0x1p63, w)));
            const SsaValueId i_val =
                b.FPToSI(bsel(valid, rounded, fzero), i64_ty);
            out = cast_res(i_val, bnot(valid));
          }
        }
        break;
      }
      case LK::kInRange: {
        const SsaLaneVal& x = (*vals)[inst.lhs];
        const SsaValueId hit =
            b.InRange(x.bits, (*vals)[program.InRangeLo(id)].bits,
                      (*vals)[program.InRangeHi(id)].bits, inst.InRangeFlags());
        out = {zext_elem(hit), x.is_null, false};
        break;
      }
      case LK::kSelect:
      case LK::kCoalesce: {
        const bool is_sel = inst.kind == LK::kSelect;
        const SsaLaneVal& c = (*vals)[inst.lhs];
        const SsaLaneVal& yes = is_sel ? (*vals)[program.SelectThen(id)] : c;
        const SsaLaneVal& no =
            is_sel ? (*vals)[program.SelectElse(id)] : (*vals)[inst.rhs];
        SsaValueId take = bnot(c.is_null);
        if (is_sel) take = band(take, b.ICmp(SsaCmpPred::kNe, c.bits, zero));
        out = {bsel(take, promoted(yes), promoted(no)),
               bsel(take, yes.is_null, no.is_null), fp};
        break;
      }
      case LK::kNullIf: {
        const SsaLaneVal& l = (*vals)[inst.lhs];
        const BO op =
            LambScalar::IsComparisonPredicate(inst.op) ? inst.op : BO::kEquals;
        const SsaLaneVal eq = eval_binary(op, &err);
        out = {promoted(l),
               bor(l.is_null, band(bnot(eq.is_null),
                                   b.ICmp(SsaCmpPred::kNe, eq.bits, zero))),
               fp};
        break;
      }
      case LK::kBinary:
        out = eval_binary(inst.op, &err);
        if (inst.type == VT::kDate &&
            !(fact != nullptr && fact->date_range_check_free != FS::kNone)) {
          err =
              bor(err, band(bnot(out.is_null),
                            outside_i64(out.bits, kDateMinDays, kDateMaxDays)));
        }
        break;
      default:
        CHECK_MSG(false, "instruction not supported by EmitLambScalarToSsa");
    }
    (*vals)[id] = out;
    if (err != none) failed = bor(failed, band(active, err));
  }
  return failed;
}

}  // namespace tinylamb
