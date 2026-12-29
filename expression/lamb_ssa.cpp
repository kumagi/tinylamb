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
// SsaFact / SsaFactTable (S11)
// ---------------------------------------------------------------------------

namespace {

bool IsValidFactStrength(FactStrength s) noexcept {
  return static_cast<uint8_t>(s) <= static_cast<uint8_t>(FactStrength::kProven);
}

bool IsValidNullState(NullState s) noexcept {
  return static_cast<uint8_t>(s) <=
         static_cast<uint8_t>(NullState::kAlwaysNull);
}

bool IsValidSliceLenClass(SsaSliceLenClass c) noexcept {
  return static_cast<uint8_t>(c) <=
         static_cast<uint8_t>(SsaSliceLenClass::kGeneral);
}

DoubleRange IntersectDoubleRange(DoubleRange a, DoubleRange b) noexcept {
  if (a.is_empty || b.is_empty) return DoubleRange::Empty();
  const double lo = DoubleRange::MaxBound(a.lo, b.lo);
  const double hi = DoubleRange::MinBound(a.hi, b.hi);
  if (std::isnan(lo) || std::isnan(hi)) {
    return a.may_be_nan && b.may_be_nan ? DoubleRange::Full()
                                        : DoubleRange::Empty();
  }
  if (lo > hi) {
    return DoubleRange::Empty();
  }
  return {lo, hi, a.may_be_nan && b.may_be_nan, false};
}

}  // namespace

bool SsaFact::HasAny() const noexcept {
  return null_strength != FactStrength::kNone ||
         int_range_strength != FactStrength::kNone ||
         double_range_strength != FactStrength::kNone ||
         slice_strength != FactStrength::kNone ||
         unique_strength != FactStrength::kNone;
}

SsaFact SsaFact::Meet(const SsaFact& a, const SsaFact& b) noexcept {
  SsaFact out;
  if (a.null_strength != FactStrength::kNone &&
      b.null_strength != FactStrength::kNone) {
    const NullState ns = JoinNullState(a.null_state, b.null_state);
    if (ns != NullState::kMayNull) {
      out.null_state = ns;
      out.null_strength = MeetFactStrength(a.null_strength, b.null_strength);
    }
  }
  if (a.int_range_strength != FactStrength::kNone &&
      b.int_range_strength != FactStrength::kNone) {
    const IntRange ir = IntRange::Union(a.int_range, b.int_range);
    if (!ir.IsFull()) {
      out.int_range = ir;
      out.int_range_strength =
          MeetFactStrength(a.int_range_strength, b.int_range_strength);
    }
  }
  if (a.double_range_strength != FactStrength::kNone &&
      b.double_range_strength != FactStrength::kNone) {
    const DoubleRange dr = DoubleRange::Union(a.double_range, b.double_range);
    if (dr != DoubleRange::Full()) {
      out.double_range = dr;
      out.double_range_strength =
          MeetFactStrength(a.double_range_strength, b.double_range_strength);
    }
  }
  if (a.slice_strength != FactStrength::kNone &&
      b.slice_strength != FactStrength::kNone &&
      a.slice_len_class != SsaSliceLenClass::kUnknown &&
      b.slice_len_class != SsaSliceLenClass::kUnknown) {
    const FactStrength ss =
        MeetFactStrength(a.slice_strength, b.slice_strength);
    if (a.slice_len_class == b.slice_len_class &&
        (a.slice_len_class != SsaSliceLenClass::kFixedLen ||
         a.fixed_slice_len == b.fixed_slice_len)) {
      out.slice_len_class = a.slice_len_class;
      out.fixed_slice_len = a.slice_len_class == SsaSliceLenClass::kFixedLen
                                ? a.fixed_slice_len
                                : 0U;
    } else {
      out.slice_len_class = SsaSliceLenClass::kGeneral;
      out.fixed_slice_len = 0U;
    }
    out.slice_strength = ss;
  }
  if (a.unique_strength != FactStrength::kNone &&
      b.unique_strength != FactStrength::kNone && a.unique_keys &&
      b.unique_keys) {
    out.unique_keys = true;
    out.unique_strength =
        MeetFactStrength(a.unique_strength, b.unique_strength);
  }
  return out;
}

void SsaFactTable::SetValueFact(SsaValueId id, const SsaFact& fact) {
  for (auto it = value_facts.begin(); it != value_facts.end(); ++it) {
    if (it->value_id == id) {
      if (!fact.HasAny()) {
        value_facts.erase(it);
      } else {
        it->fact = fact;
      }
      return;
    }
  }
  if (fact.HasAny()) {
    value_facts.push_back(SsaValueFact{.value_id = id, .fact = fact});
  }
}

void SsaFactTable::MeetValueFact(SsaValueId id, const SsaFact& fact) {
  for (auto it = value_facts.begin(); it != value_facts.end(); ++it) {
    if (it->value_id == id) {
      const SsaFact merged = SsaFact::Meet(it->fact, fact);
      if (!merged.HasAny()) {
        value_facts.erase(it);
      } else {
        it->fact = merged;
      }
      return;
    }
  }
  if (fact.HasAny()) {
    value_facts.push_back(SsaValueFact{.value_id = id, .fact = fact});
  }
}

const SsaFact* SsaFactTable::FindValueFact(SsaValueId id) const noexcept {
  for (const auto& vf : value_facts) {
    if (vf.value_id == id) return &vf.fact;
  }
  return nullptr;
}

void SsaFactTable::SetSlotFact(uint32_t param_idx, const SsaFact& fact) {
  for (auto it = slot_facts.begin(); it != slot_facts.end(); ++it) {
    if (it->param_idx == param_idx) {
      if (!fact.HasAny()) {
        slot_facts.erase(it);
      } else {
        it->fact = fact;
      }
      return;
    }
  }
  if (fact.HasAny()) {
    slot_facts.push_back(SsaSlotFact{.param_idx = param_idx, .fact = fact});
  }
}

void SsaFactTable::MeetSlotFact(uint32_t param_idx, const SsaFact& fact) {
  for (auto it = slot_facts.begin(); it != slot_facts.end(); ++it) {
    if (it->param_idx == param_idx) {
      const SsaFact merged = SsaFact::Meet(it->fact, fact);
      if (!merged.HasAny()) {
        slot_facts.erase(it);
      } else {
        it->fact = merged;
      }
      return;
    }
  }
  if (fact.HasAny()) {
    slot_facts.push_back(SsaSlotFact{.param_idx = param_idx, .fact = fact});
  }
}

const SsaFact* SsaFactTable::FindSlotFact(uint32_t param_idx) const noexcept {
  for (const auto& sf : slot_facts) {
    if (sf.param_idx == param_idx) return &sf.fact;
  }
  return nullptr;
}

SsaFactTable SsaFactTable::Meet(const SsaFactTable& a, const SsaFactTable& b) {
  SsaFactTable out;
  for (const auto& av : a.value_facts) {
    if (const SsaFact* bf = b.FindValueFact(av.value_id); bf != nullptr) {
      const SsaFact merged = SsaFact::Meet(av.fact, *bf);
      if (merged.HasAny()) {
        out.value_facts.push_back(
            SsaValueFact{.value_id = av.value_id, .fact = merged});
      }
    }
  }
  for (const auto& as : a.slot_facts) {
    if (const SsaFact* bf = b.FindSlotFact(as.param_idx); bf != nullptr) {
      const SsaFact merged = SsaFact::Meet(as.fact, *bf);
      if (merged.HasAny()) {
        out.slot_facts.push_back(
            SsaSlotFact{.param_idx = as.param_idx, .fact = merged});
      }
    }
  }
  return out;
}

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

uint32_t LambSsaBuilder::AddConstSlice(std::string name,
                                       uint32_t target_table_idx,
                                       uint32_t byte_offset, uint32_t len,
                                       std::span<const uint8_t> prefix4,
                                       uint8_t alias_set) {
  const auto id = static_cast<uint32_t>(prog_.const_tables.size());
  prog_.const_tables.push_back(SsaConstTable{
      .name = std::move(name),
      .words = {},
      .words64 = {},
      .bytes = std::vector<uint8_t>(prefix4.begin(), prefix4.end()),
      .doubles = {},
      .slice_target = target_table_idx,
      .slice_offset = byte_offset,
      .slice_len = len,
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
      if (ct.slice_target != UINT32_MAX) ct.slice_target += base;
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
  SsaType ty = prog_.insts[t].type;
  const SsaType fty = prog_.insts[f].type;
  if (ty.kind == SsaScalarKind::kPtr && fty.kind == SsaScalarKind::kPtr &&
      ty.alias_set != 0U && fty.alias_set != 0U &&
      ty.alias_set != fty.alias_set) {
    ty.alias_set = 0U;
  }
  const std::array<SsaValueId, 3> ops{cond, t, f};
  return Emit(SsaOp::kSelect, ty, ops);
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

SsaValueId LambSsaBuilder::SliceEq16(SsaValueId lhs, SsaValueId rhs) {
  const std::array<SsaValueId, 2> ops{lhs, rhs};
  return Emit(SsaOp::kSliceEq16, SsaType::Bool(prog_.insts[lhs].type.lanes),
              ops);
}

SsaValueId LambSsaBuilder::BloomWordMask(SsaValueId hash) {
  const std::array<SsaValueId, 1> ops{hash};
  return Emit(SsaOp::kBloomWordMask, prog_.insts[hash].type, ops);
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
  for (size_t i = 0; i < prog.const_tables.size(); ++i) {
    const SsaConstTable& ct = prog.const_tables[i];
    if (ct.slice_target == UINT32_MAX) continue;
    const size_t full_idx = shared_const_tables + i;
    if (ct.slice_target < shared_const_tables || ct.slice_target >= full_idx ||
        ct.is_mutable || ct.bytes.size() != 4U || ct.slice_len <= 12U) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: invalid const slice table");
    }
    const auto& tgt = prog.const_tables[ct.slice_target - shared_const_tables];
    if (tgt.is_mutable || tgt.slice_target != UINT32_MAX ||
        ct.slice_offset > tgt.bytes.size() ||
        ct.slice_len > tgt.bytes.size() - ct.slice_offset) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: const slice target out of bounds");
    }
  }
  // Verify alias domain IDs are unique and non-zero.
  std::unordered_set<uint8_t> seen_alias;
  for (const auto& d : prog.alias_domains) {
    if (d.id == 0 || !seen_alias.insert(d.id).second) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: duplicate or zero alias domain");
    }
  }

  auto verify_fact = [](const SsaFact& f) -> Status {
    if (!IsValidFactStrength(f.null_strength) ||
        !IsValidFactStrength(f.int_range_strength) ||
        !IsValidFactStrength(f.double_range_strength) ||
        !IsValidFactStrength(f.slice_strength) ||
        !IsValidFactStrength(f.unique_strength)) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: invalid FactStrength in SsaFactTable");
    }
    if (!IsValidNullState(f.null_state)) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: invalid NullState in SsaFactTable");
    }
    if (!IsValidSliceLenClass(f.slice_len_class)) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: invalid SsaSliceLenClass in SsaFactTable");
    }
    if ((f.null_strength == FactStrength::kNone) !=
        (f.null_state == NullState::kMayNull)) {
      return StatusError(
          Status::kInvalidArgument,
          "LambSSA: null_strength must be kNone iff NullState is kMayNull");
    }
    if ((f.int_range_strength == FactStrength::kNone) != f.int_range.IsFull()) {
      return StatusError(
          Status::kInvalidArgument,
          "LambSSA: int_range_strength must be kNone iff IntRange is full");
    }
    if ((f.double_range_strength == FactStrength::kNone) !=
        (f.double_range == DoubleRange::Full())) {
      return StatusError(
          Status::kInvalidArgument,
          "LambSSA: double_range_strength must be kNone iff DoubleRange is "
          "full");
    }
    if ((f.slice_strength == FactStrength::kNone) !=
        (f.slice_len_class == SsaSliceLenClass::kUnknown)) {
      return StatusError(
          Status::kInvalidArgument,
          "LambSSA: slice_strength must be kNone iff SsaSliceLenClass is "
          "kUnknown");
    }
    if (f.slice_len_class != SsaSliceLenClass::kFixedLen &&
        f.fixed_slice_len != 0U) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: fixed_slice_len must be 0 unless kFixedLen");
    }
    if ((f.unique_strength == FactStrength::kNone) != !f.unique_keys) {
      return StatusError(
          Status::kInvalidArgument,
          "LambSSA: unique_strength must be kNone iff unique_keys is false");
    }
    return Status::kSuccess;
  };
  std::unordered_set<SsaValueId> seen_fact_vals;
  for (const auto& vf : prog.facts.value_facts) {
    if (vf.value_id >= prog.insts.size()) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: out-of-range value_id in SsaFactTable");
    }
    if (!seen_fact_vals.insert(vf.value_id).second) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: duplicate value_id in SsaFactTable");
    }
    if (auto st = verify_fact(vf.fact); !st.ok()) return st;
  }
  std::unordered_set<uint32_t> seen_fact_slots;
  for (const auto& sf : prog.facts.slot_facts) {
    if (sf.param_idx >= prog.params.size()) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: out-of-range param_idx in SsaFactTable");
    }
    if (!seen_fact_slots.insert(sf.param_idx).second) {
      return StatusError(Status::kInvalidArgument,
                         "LambSSA: duplicate param_idx in SsaFactTable");
    }
    if (auto st = verify_fact(sf.fact); !st.ok()) return st;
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
        (reg.amac_ring_size < 2U ||
         (!reg.pre_lowered_ring && reg.sub_stages.size() < 2U))) {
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
    if (reg.working_set_bytes_val != kInvalidSsaValue) {
      if (auto st = check_use(reg.working_set_bytes_val,
                              "region.working_set_bytes_val");
          !st.ok()) {
        return st;
      }
    }
    if (reg.amac_scratch_base != kInvalidSsaValue) {
      if (auto st =
              check_use(reg.amac_scratch_base, "region.amac_scratch_base");
          !st.ok()) {
        return st;
      }
      const SsaType bty = prog.insts[reg.amac_scratch_base].type;
      if (bty.kind != SsaScalarKind::kPtr || bty.lanes != 1U) {
        return StatusError(Status::kInvalidArgument,
                           "LambSSA: amac_scratch_base must be scalar ptr");
      }
      const uint8_t eff_alias =
          reg.amac_scratch_alias != 0U ? reg.amac_scratch_alias : bty.alias_set;
      if (reg.amac_scratch_alias != 0U) {
        if (!seen_alias.contains(reg.amac_scratch_alias)) {
          return StatusError(Status::kInvalidArgument,
                             "LambSSA: unknown amac_scratch_alias");
        }
        if (bty.alias_set != 0U && reg.amac_scratch_alias != bty.alias_set) {
          return StatusError(
              Status::kInvalidArgument,
              "LambSSA: amac_scratch_alias mismatches base alias_set");
        }
      }
      if (eff_alias != 0U) {
        const auto* dom = prog.FindAliasDomain(eff_alias);
        if (dom == nullptr || dom->readonly) {
          return StatusError(
              Status::kInvalidArgument,
              "LambSSA: amac_scratch_alias must refer to mutable domain");
        }
      }
    } else if (reg.amac_scratch_capacity != 0U ||
               reg.amac_scratch_alias != 0U) {
      return StatusError(
          Status::kInvalidArgument,
          "LambSSA: amac_scratch metadata set without amac_scratch_base");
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
      if (inst.op == SsaOp::kSliceEq16) {
        if (inst.op_count != 2U) {
          cleanup();
          return StatusError(Status::kInvalidArgument,
                             "LambSSA: kSliceEq16 requires 2 operands");
        }
        const SsaType lt = prog.insts[prog.Operand(id, 0)].type;
        const SsaType rt = prog.insts[prog.Operand(id, 1)].type;
        if (lt.kind != SsaScalarKind::kI128 ||
            rt.kind != SsaScalarKind::kI128 || lt.lanes != rt.lanes ||
            inst.type != SsaType::Bool(lt.lanes)) {
          cleanup();
          return StatusError(
              Status::kInvalidArgument,
              "LambSSA: kSliceEq16 requires matching I128(W) operands and "
              "Bool(W) result");
        }
      }
      if (inst.op == SsaOp::kBloomWordMask) {
        if (inst.op_count != 1U) {
          cleanup();
          return StatusError(Status::kInvalidArgument,
                             "LambSSA: kBloomWordMask requires 1 operand");
        }
        const SsaType ht = prog.insts[prog.Operand(id, 0)].type;
        const bool ok_h =
            ht.kind == SsaScalarKind::kI64 || ht.kind == SsaScalarKind::kU64;
        const bool ok_r = inst.type.kind == SsaScalarKind::kI64 ||
                          inst.type.kind == SsaScalarKind::kU64;
        if (!ok_h || !ok_r || inst.type.lanes != ht.lanes) {
          cleanup();
          return StatusError(
              Status::kInvalidArgument,
              "LambSSA: kBloomWordMask requires matching I64/U64(W) operand "
              "and result");
        }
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
      if (reg.working_set_bytes_val != kInvalidSsaValue) {
        reg.working_set_bytes_val = Resolve(reg.working_set_bytes_val);
      }
      if (reg.amac_scratch_base != kInvalidSsaValue) {
        reg.amac_scratch_base = Resolve(reg.amac_scratch_base);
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
// algebraic identities, pow2 strength reduction, KnownBits/IntRange/DoubleRange
// lattice propagation (with path-sensitive `kIf` narrowing), and proven
// overflow / FP comparison elimination (A1-2, A1-3, A1-5, E21, E22).
void RunLatticeFoldPass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  const size_t init_n = prog.insts.size();
  std::vector<std::optional<int64_t>> const_i(init_n);
  std::vector<std::optional<uint64_t>> const_f64(init_n);
  std::vector<IntRange> ranges(init_n, IntRange::Full());
  std::vector<KnownBits> known_bits(init_n, KnownBits::Unknown());
  std::vector<DoubleRange> d_ranges(init_n, DoubleRange::Full());
  std::vector<NullState> null_states(init_n, NullState::kMayNull);
  SsaSubstTable subst(init_n);

  auto is_int_up_to_64 = [](SsaType ty) noexcept -> bool {
    return ty.kind == SsaScalarKind::kBool ||
           (ty.IsInt() && ty.ScalarBits() > 0U && ty.ScalarBits() <= 64U);
  };
  auto is_narrow_unsigned_or_64 = [](SsaType ty) noexcept -> bool {
    return ty.kind == SsaScalarKind::kBool ||
           (ty.IsInt() && (ty.ScalarBits() == 64U ||
                           (ty.IsUnsigned() && ty.ScalarBits() < 64U)));
  };
  auto init_type_facts = [&](SsaValueId id, SsaType ty) noexcept {
    switch (ty.kind) {
      case SsaScalarKind::kBool:
        ranges[id] = IntRange::Bounded(0, 1);
        known_bits[id] = {~uint64_t{1}, 0};
        break;
      case SsaScalarKind::kU8:
        ranges[id] = IntRange::Bounded(0, UINT8_MAX);
        known_bits[id] = {~uint64_t{UINT8_MAX}, 0};
        break;
      case SsaScalarKind::kU16:
        ranges[id] = IntRange::Bounded(0, UINT16_MAX);
        known_bits[id] = {~uint64_t{UINT16_MAX}, 0};
        break;
      case SsaScalarKind::kU32:
        ranges[id] = IntRange::Bounded(0, UINT32_MAX);
        known_bits[id] = {~uint64_t{UINT32_MAX}, 0};
        break;
      case SsaScalarKind::kI8:
        ranges[id] = IntRange::Bounded(INT8_MIN, INT8_MAX);
        break;
      case SsaScalarKind::kI16:
        ranges[id] = IntRange::Bounded(INT16_MIN, INT16_MAX);
        break;
      case SsaScalarKind::kI32:
        ranges[id] = IntRange::Bounded(INT32_MIN, INT32_MAX);
        break;
      default:
        break;
    }
  };
  auto make_bool_kb = [](int64_t raw) noexcept -> KnownBits {
    const uint64_t b = static_cast<uint64_t>(raw) & 1ULL;
    return {(~b) | ~uint64_t{1}, b};
  };
  auto make_int_kb = [](SsaType ty, int64_t val) noexcept -> KnownBits {
    const uint32_t bits = ty.ScalarBits();
    if (bits == 0U || bits > 64U) return KnownBits::Unknown();
    const uint64_t mask = MaskToBits(~uint64_t{0}, bits);
    const uint64_t u = MaskToBits(static_cast<uint64_t>(val), bits);
    return {((~u) & mask) | ~mask, u};
  };
  auto masked_kb = [&](SsaValueId v) noexcept -> KnownBits {
    const uint32_t bits = prog.insts[v].type.ScalarBits();
    if (bits == 0U || bits > 64U) return KnownBits::Unknown();
    const uint64_t mask = MaskToBits(~uint64_t{0}, bits);
    KnownBits kb = known_bits[v];
    if ((kb.zero & kb.one) != 0ULL) return {~mask, 0};
    kb.zero = (kb.zero & mask) | ~mask;
    kb.one &= mask;
    return kb;
  };
  auto set_kb_safe = [&](SsaValueId id, KnownBits kb) noexcept {
    if ((kb.zero & kb.one) != 0ULL) {
      known_bits[id] = KnownBits::Unknown();
      return;
    }
    known_bits[id] = kb;
  };
  auto refine_int_from_kb = [&](SsaValueId id, SsaType ty) noexcept {
    if (!is_narrow_unsigned_or_64(ty)) return;
    if (ty.kind == SsaScalarKind::kU64) return;
    const IntRange kbr = masked_kb(id).ToIntRange();
    if (!kbr.is_empty) {
      const IntRange inter = IntRange::Intersect(ranges[id], kbr);
      if (!inter.is_empty) ranges[id] = inter;
    }
  };
  auto is_known_no_nan = [&](SsaValueId v) noexcept -> bool {
    const DoubleRange& dr = d_ranges[v];
    return !dr.is_empty && !dr.may_be_nan && !std::isnan(dr.lo) &&
           !std::isnan(dr.hi);
  };
  auto peek_f64_from_bits = [&](SsaValueId bits_id) noexcept -> SsaValueId {
    const SsaValueId r = subst.Resolve(bits_id);
    const SsaInst& bi = prog.insts[r];
    if (bi.op == SsaOp::kBitCast && bi.op_count == 1U) {
      const SsaValueId src = subst.Resolve(prog.Operand(r, 0));
      if (prog.insts[src].type.kind == SsaScalarKind::kF64) return src;
    }
    return kInvalidSsaValue;
  };
  auto signed_max_for_bits = [](uint32_t bits) noexcept -> uint64_t {
    if (bits == 0U) return 0ULL;
    if (bits >= 64U) return static_cast<uint64_t>(IntRange::kMax);
    return (uint64_t{1} << (bits - 1U)) - 1ULL;
  };
  auto is_signed_icmp_pred = [](SsaCmpPred p) noexcept -> bool {
    return p == SsaCmpPred::kSLt || p == SsaCmpPred::kSLe ||
           p == SsaCmpPred::kSGt || p == SsaCmpPred::kSGe;
  };
  auto eval_range_icmp = [&](SsaCmpPred pred, IntRange ra, IntRange rb,
                             bool allow_unsigned, uint32_t bits,
                             bool is_u) -> std::optional<bool> {
    if (ra.is_empty || rb.is_empty) return std::nullopt;
    // LLVM scalar types for u8/u16/u32/bool are signless i8/i16/i32/i1, so
    // signed predicates treat MSB=1 as negative (matching EvalConstICmp).
    if (is_signed_icmp_pred(pred) && is_u && bits < 64U) {
      const uint64_t smax = signed_max_for_bits(bits);
      if (ra.lo < 0 || rb.lo < 0 || static_cast<uint64_t>(ra.hi) > smax ||
          static_cast<uint64_t>(rb.hi) > smax) {
        return std::nullopt;
      }
    }
    switch (pred) {
      case SsaCmpPred::kEq:
        if (ra.hi < rb.lo || ra.lo > rb.hi) return false;
        if (ra.lo == ra.hi && rb.lo == rb.hi && ra.lo == rb.lo) return true;
        return std::nullopt;
      case SsaCmpPred::kNe:
        if (ra.hi < rb.lo || ra.lo > rb.hi) return true;
        if (ra.lo == ra.hi && rb.lo == rb.hi && ra.lo == rb.lo) return false;
        return std::nullopt;
      case SsaCmpPred::kSLt:
        if (ra.hi < rb.lo) return true;
        if (ra.lo >= rb.hi) return false;
        return std::nullopt;
      case SsaCmpPred::kSLe:
        if (ra.hi <= rb.lo) return true;
        if (ra.lo > rb.hi) return false;
        return std::nullopt;
      case SsaCmpPred::kSGt:
        if (ra.lo > rb.hi) return true;
        if (ra.hi <= rb.lo) return false;
        return std::nullopt;
      case SsaCmpPred::kSGe:
        if (ra.lo >= rb.hi) return true;
        if (ra.hi < rb.lo) return false;
        return std::nullopt;
      case SsaCmpPred::kULt:
        if (!allow_unsigned || ra.lo < 0 || rb.lo < 0) return std::nullopt;
        if (ra.hi < rb.lo) return true;
        if (ra.lo >= rb.hi) return false;
        return std::nullopt;
      case SsaCmpPred::kULe:
        if (!allow_unsigned || ra.lo < 0 || rb.lo < 0) return std::nullopt;
        if (ra.hi <= rb.lo) return true;
        if (ra.lo > rb.hi) return false;
        return std::nullopt;
      case SsaCmpPred::kUGt:
        if (!allow_unsigned || ra.lo < 0 || rb.lo < 0) return std::nullopt;
        if (ra.lo > rb.hi) return true;
        if (ra.hi <= rb.lo) return false;
        return std::nullopt;
      case SsaCmpPred::kUGe:
        if (!allow_unsigned || ra.lo < 0 || rb.lo < 0) return std::nullopt;
        if (ra.lo >= rb.hi) return true;
        if (ra.hi < rb.lo) return false;
        return std::nullopt;
      default:
        return std::nullopt;
    }
  };
  auto eval_range_fcmp = [&](SsaCmpPred pred, SsaValueId a_id,
                             SsaValueId b_id) -> std::optional<bool> {
    const DoubleRange& a = d_ranges[a_id];
    const DoubleRange& b = d_ranges[b_id];
    if (a.is_empty || b.is_empty) return std::nullopt;
    const bool no_nan = is_known_no_nan(a_id) && is_known_no_nan(b_id);
    if (pred == SsaCmpPred::kOrd && no_nan) return true;
    if (pred == SsaCmpPred::kUno && no_nan) return false;
    if (a_id == b_id && no_nan) {
      switch (pred) {
        case SsaCmpPred::kOEq:
        case SsaCmpPred::kUEq:
        case SsaCmpPred::kOLe:
        case SsaCmpPred::kOGe:
          return true;
        case SsaCmpPred::kONe:
        case SsaCmpPred::kUNe:
        case SsaCmpPred::kOLt:
        case SsaCmpPred::kOGt:
          return false;
        default:
          break;
      }
    }
    if (!no_nan) return std::nullopt;
    if (a.hi < b.lo) {
      switch (pred) {
        case SsaCmpPred::kOLt:
        case SsaCmpPred::kOLe:
        case SsaCmpPred::kONe:
        case SsaCmpPred::kUNe:
          return true;
        case SsaCmpPred::kOEq:
        case SsaCmpPred::kUEq:
        case SsaCmpPred::kOGt:
        case SsaCmpPred::kOGe:
          return false;
        default:
          return std::nullopt;
      }
    }
    if (a.lo > b.hi) {
      switch (pred) {
        case SsaCmpPred::kOGt:
        case SsaCmpPred::kOGe:
        case SsaCmpPred::kONe:
        case SsaCmpPred::kUNe:
          return true;
        case SsaCmpPred::kOEq:
        case SsaCmpPred::kUEq:
        case SsaCmpPred::kOLt:
        case SsaCmpPred::kOLe:
          return false;
        default:
          return std::nullopt;
      }
    }
    if (a.lo == a.hi && b.lo == b.hi && a.lo == b.lo) {
      switch (pred) {
        case SsaCmpPred::kOEq:
        case SsaCmpPred::kUEq:
        case SsaCmpPred::kOLe:
        case SsaCmpPred::kOGe:
          return true;
        case SsaCmpPred::kONe:
        case SsaCmpPred::kUNe:
        case SsaCmpPred::kOLt:
        case SsaCmpPred::kOGt:
          return false;
        default:
          return std::nullopt;
      }
    }
    if (a.hi <= b.lo) {
      if (pred == SsaCmpPred::kOLe) return true;
      if (pred == SsaCmpPred::kOGt) return false;
    }
    if (a.lo >= b.hi) {
      if (pred == SsaCmpPred::kOGe) return true;
      if (pred == SsaCmpPred::kOLt) return false;
    }
    return std::nullopt;
  };
  auto flip_cmp_operand_order = [](SsaCmpPred p) noexcept -> SsaCmpPred {
    switch (p) {
      case SsaCmpPred::kSLt:
        return SsaCmpPred::kSGt;
      case SsaCmpPred::kSLe:
        return SsaCmpPred::kSGe;
      case SsaCmpPred::kSGt:
        return SsaCmpPred::kSLt;
      case SsaCmpPred::kSGe:
        return SsaCmpPred::kSLe;
      case SsaCmpPred::kULt:
        return SsaCmpPred::kUGt;
      case SsaCmpPred::kULe:
        return SsaCmpPred::kUGe;
      case SsaCmpPred::kUGt:
        return SsaCmpPred::kULt;
      case SsaCmpPred::kUGe:
        return SsaCmpPred::kULe;
      case SsaCmpPred::kOLt:
        return SsaCmpPred::kOGt;
      case SsaCmpPred::kOLe:
        return SsaCmpPred::kOGe;
      case SsaCmpPred::kOGt:
        return SsaCmpPred::kOLt;
      case SsaCmpPred::kOGe:
        return SsaCmpPred::kOLe;
      default:
        return p;
    }
  };
  auto negate_icmp_pred = [](SsaCmpPred p) noexcept -> SsaCmpPred {
    switch (p) {
      case SsaCmpPred::kEq:
        return SsaCmpPred::kNe;
      case SsaCmpPred::kNe:
        return SsaCmpPred::kEq;
      case SsaCmpPred::kSLt:
        return SsaCmpPred::kSGe;
      case SsaCmpPred::kSLe:
        return SsaCmpPred::kSGt;
      case SsaCmpPred::kSGt:
        return SsaCmpPred::kSLe;
      case SsaCmpPred::kSGe:
        return SsaCmpPred::kSLt;
      case SsaCmpPred::kULt:
        return SsaCmpPred::kUGe;
      case SsaCmpPred::kULe:
        return SsaCmpPred::kUGt;
      case SsaCmpPred::kUGt:
        return SsaCmpPred::kULe;
      case SsaCmpPred::kUGe:
        return SsaCmpPred::kULt;
      default:
        return p;
    }
  };

  struct NarrowUndo {
    SsaValueId id;
    IntRange old_ir;
    KnownBits old_kb;
    DoubleRange old_dr;
  };
  auto save_undo = [&](std::vector<NarrowUndo>& undo, SsaValueId id) {
    undo.push_back({id, ranges[id], known_bits[id], d_ranges[id]});
  };
  auto restore_undo = [&](const std::vector<NarrowUndo>& undo) {
    for (auto it = undo.rbegin(); it != undo.rend(); ++it) {
      ranges[it->id] = it->old_ir;
      known_bits[it->id] = it->old_kb;
      d_ranges[it->id] = it->old_dr;
    }
  };
  auto intersect_dr = [&](std::vector<NarrowUndo>& undo, SsaValueId x,
                          double lo_cap, double hi_cap, bool clear_nan) {
    DoubleRange cur = d_ranges[x];
    if (cur.is_empty) return;
    if (clear_nan) cur.may_be_nan = false;
    if (!std::isnan(lo_cap) && !std::isnan(cur.lo)) {
      cur.lo = DoubleRange::MaxBound(cur.lo, lo_cap);
    }
    if (!std::isnan(hi_cap) && !std::isnan(cur.hi)) {
      cur.hi = DoubleRange::MinBound(cur.hi, hi_cap);
    }
    if (std::isnan(cur.lo) || std::isnan(cur.hi) || cur.lo > cur.hi) return;
    if (cur == d_ranges[x]) return;
    save_undo(undo, x);
    d_ranges[x] = cur;
  };
  auto narrow_for_cond = [&](auto&& self, SsaValueId raw_cond, bool truth,
                             std::vector<NarrowUndo>& undo, int depth) -> void {
    if (depth > 8 || raw_cond == kInvalidSsaValue) return;
    const SsaValueId cond = subst.Resolve(raw_cond);
    const SsaInst& ci = prog.insts[cond];
    if (ci.type != SsaType::Bool(1)) return;
    if (ci.op == SsaOp::kNot && ci.op_count == 1U) {
      self(self, prog.Operand(cond, 0), !truth, undo, depth + 1);
      return;
    }
    if (ci.op == SsaOp::kAnd && ci.op_count == 2U && truth) {
      self(self, prog.Operand(cond, 0), true, undo, depth + 1);
      self(self, prog.Operand(cond, 1), true, undo, depth + 1);
      return;
    }
    if (ci.op == SsaOp::kOr && ci.op_count == 2U && !truth) {
      self(self, prog.Operand(cond, 0), false, undo, depth + 1);
      self(self, prog.Operand(cond, 1), false, undo, depth + 1);
      return;
    }
    if (ci.op == SsaOp::kIsNaN && ci.op_count == 1U && !truth) {
      const SsaValueId x = subst.Resolve(prog.Operand(cond, 0));
      if (!std::isnan(d_ranges[x].lo) && !std::isnan(d_ranges[x].hi)) {
        intersect_dr(undo, x, -DoubleRange::kInf, DoubleRange::kInf,
                     /*clear_nan=*/true);
      }
      return;
    }
    if (ci.op == SsaOp::kIsFinite && ci.op_count == 1U && truth) {
      const SsaValueId fx = peek_f64_from_bits(prog.Operand(cond, 0));
      if (fx != kInvalidSsaValue) {
        constexpr double kMaxF64 = std::numeric_limits<double>::max();
        intersect_dr(undo, fx, -kMaxF64, kMaxF64, /*clear_nan=*/true);
      }
      return;
    }
    if (ci.op == SsaOp::kIsInf && ci.op_count == 1U && !truth) {
      const SsaValueId fx = peek_f64_from_bits(prog.Operand(cond, 0));
      if (fx != kInvalidSsaValue && is_known_no_nan(fx)) {
        constexpr double kMaxF64 = std::numeric_limits<double>::max();
        intersect_dr(undo, fx, -kMaxF64, kMaxF64, /*clear_nan=*/true);
      }
      return;
    }
    if (ci.op == SsaOp::kFCmp && ci.op_count == 2U) {
      const SsaValueId a = subst.Resolve(prog.Operand(cond, 0));
      const SsaValueId b = subst.Resolve(prog.Operand(cond, 1));
      if (a == b) {
        if (truth && (ci.cmp_pred == SsaCmpPred::kOrd ||
                      ci.cmp_pred == SsaCmpPred::kOEq ||
                      ci.cmp_pred == SsaCmpPred::kOLe ||
                      ci.cmp_pred == SsaCmpPred::kOGe)) {
          intersect_dr(undo, a, -DoubleRange::kInf, DoubleRange::kInf,
                       /*clear_nan=*/true);
        } else if (!truth && ci.cmp_pred == SsaCmpPred::kUno) {
          intersect_dr(undo, a, -DoubleRange::kInf, DoubleRange::kInf,
                       /*clear_nan=*/true);
        }
        return;
      }
      SsaValueId x = kInvalidSsaValue;
      double c = 0.0;
      SsaCmpPred pred = ci.cmp_pred;
      if (const_f64[b]) {
        x = a;
        c = std::bit_cast<double>(*const_f64[b]);
      } else if (const_f64[a]) {
        x = b;
        c = std::bit_cast<double>(*const_f64[a]);
        pred = flip_cmp_operand_order(pred);
      } else {
        return;
      }
      if (std::isnan(c)) return;
      const bool x_no_nan = is_known_no_nan(x);
      if (!truth) {
        // NaN takes the false branch of ordered FCmp, so only negate ordered
        // predicates when `x` is already proven non-NaN.
        switch (pred) {
          case SsaCmpPred::kUno:
            intersect_dr(undo, x, -DoubleRange::kInf, DoubleRange::kInf,
                         /*clear_nan=*/true);
            return;
          case SsaCmpPred::kUEq:
            intersect_dr(undo, x, -DoubleRange::kInf, DoubleRange::kInf,
                         /*clear_nan=*/true);
            return;
          case SsaCmpPred::kUNe: {
            const double lo = c == 0.0 ? -0.0 : c;
            const double hi = c == 0.0 ? 0.0 : c;
            intersect_dr(undo, x, lo, hi, /*clear_nan=*/true);
            return;
          }
          case SsaCmpPred::kOEq:
            if (!x_no_nan) return;
            pred = SsaCmpPred::kONe;
            break;
          case SsaCmpPred::kONe:
            if (!x_no_nan) return;
            pred = SsaCmpPred::kOEq;
            break;
          case SsaCmpPred::kOLt:
            if (!x_no_nan) return;
            pred = SsaCmpPred::kOGe;
            break;
          case SsaCmpPred::kOLe:
            if (!x_no_nan) return;
            pred = SsaCmpPred::kOGt;
            break;
          case SsaCmpPred::kOGt:
            if (!x_no_nan) return;
            pred = SsaCmpPred::kOLe;
            break;
          case SsaCmpPred::kOGe:
            if (!x_no_nan) return;
            pred = SsaCmpPred::kOLt;
            break;
          default:
            return;
        }
      }
      switch (pred) {
        case SsaCmpPred::kOEq: {
          const double lo = c == 0.0 ? -0.0 : c;
          const double hi = c == 0.0 ? 0.0 : c;
          intersect_dr(undo, x, lo, hi, /*clear_nan=*/true);
          break;
        }
        case SsaCmpPred::kOLt: {
          if (c == -DoubleRange::kInf) return;
          const double hi = std::nextafter(c, -DoubleRange::kInf);
          intersect_dr(undo, x, -DoubleRange::kInf, hi, /*clear_nan=*/true);
          break;
        }
        case SsaCmpPred::kOLe: {
          const double hi = c == 0.0 ? 0.0 : c;
          intersect_dr(undo, x, -DoubleRange::kInf, hi, /*clear_nan=*/true);
          break;
        }
        case SsaCmpPred::kOGt: {
          if (c == DoubleRange::kInf) return;
          const double lo = std::nextafter(c, DoubleRange::kInf);
          intersect_dr(undo, x, lo, DoubleRange::kInf, /*clear_nan=*/true);
          break;
        }
        case SsaCmpPred::kOGe: {
          const double lo = c == 0.0 ? -0.0 : c;
          intersect_dr(undo, x, lo, DoubleRange::kInf, /*clear_nan=*/true);
          break;
        }
        case SsaCmpPred::kONe:
        case SsaCmpPred::kOrd:
          intersect_dr(undo, x, -DoubleRange::kInf, DoubleRange::kInf,
                       /*clear_nan=*/true);
          break;
        default:
          break;
      }
      return;
    }
    if (ci.op == SsaOp::kICmp && ci.op_count == 2U) {
      const SsaValueId a = subst.Resolve(prog.Operand(cond, 0));
      const SsaValueId b = subst.Resolve(prog.Operand(cond, 1));
      const SsaType op_ty = prog.insts[a].type;
      if (!is_int_up_to_64(op_ty) || op_ty.lanes != 1U) return;
      SsaValueId x = kInvalidSsaValue;
      int64_t raw_c = 0;
      SsaCmpPred pred = ci.cmp_pred;
      if (const_i[b]) {
        x = a;
        raw_c = *const_i[b];
      } else if (const_i[a]) {
        x = b;
        raw_c = *const_i[a];
        pred = flip_cmp_operand_order(pred);
      } else {
        return;
      }
      if (!truth) pred = negate_icmp_pred(pred);
      const uint32_t bits = op_ty.ScalarBits();
      const bool is_u =
          op_ty.IsUnsigned() || op_ty.kind == SsaScalarKind::kBool;
      IntRange bound = IntRange::Full();
      if (pred == SsaCmpPred::kULt || pred == SsaCmpPred::kULe ||
          pred == SsaCmpPred::kUGt || pred == SsaCmpPred::kUGe) {
        const uint64_t uc = MaskToBits(static_cast<uint64_t>(raw_c), bits);
        if (uc > static_cast<uint64_t>(IntRange::kMax)) return;
        const auto sc = static_cast<int64_t>(uc);
        switch (pred) {
          case SsaCmpPred::kULe:
            if (!is_u && uc > signed_max_for_bits(bits)) return;
            bound = IntRange::Bounded(0, sc);
            break;
          case SsaCmpPred::kULt:
            if (uc == 0ULL) return;
            if (!is_u && uc > signed_max_for_bits(bits)) return;
            bound = IntRange::Bounded(0, sc - 1);
            break;
          case SsaCmpPred::kUGe:
            // Negative / MSB=1 values satisfy unsigned >= sc.
            if (ranges[x].is_empty || ranges[x].lo < 0) return;
            bound = IntRange::Bounded(sc, IntRange::kMax);
            break;
          case SsaCmpPred::kUGt:
            if (ranges[x].is_empty || ranges[x].lo < 0 ||
                sc == IntRange::kMax) {
              return;
            }
            bound = IntRange::Bounded(sc + 1, IntRange::kMax);
            break;
          default:
            return;
        }
      } else {
        if (is_u && bits == 64U &&
            (pred == SsaCmpPred::kEq || pred == SsaCmpPred::kNe)) {
          // Signed IntRange cannot represent u64 values >= 2^63 cleanly.
          return;
        }
        if (is_signed_icmp_pred(pred) && is_u && bits < 64U) {
          const uint64_t smax = signed_max_for_bits(bits);
          const uint64_t uc = MaskToBits(static_cast<uint64_t>(raw_c), bits);
          if (ranges[x].is_empty || ranges[x].lo < 0 ||
              static_cast<uint64_t>(ranges[x].hi) > smax || uc > smax) {
            return;
          }
        }
        const int64_t c =
            is_u ? static_cast<int64_t>(
                       MaskToBits(static_cast<uint64_t>(raw_c), bits))
                 : SignExtendBits(static_cast<uint64_t>(raw_c), bits);
        switch (pred) {
          case SsaCmpPred::kEq:
            bound = IntRange::Singleton(c);
            break;
          case SsaCmpPred::kSLe:
            bound = IntRange::Bounded(IntRange::kMin, c);
            break;
          case SsaCmpPred::kSLt:
            if (c == IntRange::kMin) return;
            bound = IntRange::Bounded(IntRange::kMin, c - 1);
            break;
          case SsaCmpPred::kSGe:
            bound = IntRange::Bounded(c, IntRange::kMax);
            break;
          case SsaCmpPred::kSGt:
            if (c == IntRange::kMax) return;
            bound = IntRange::Bounded(c + 1, IntRange::kMax);
            break;
          default:
            return;
        }
      }
      const IntRange inter = IntRange::Intersect(ranges[x], bound);
      if (inter.is_empty || inter == ranges[x]) return;
      save_undo(undo, x);
      ranges[x] = inter;
      if (is_narrow_unsigned_or_64(op_ty) &&
          op_ty.kind != SsaScalarKind::kU64) {
        const KnownBits inter_kb =
            KnownBits::Intersect(masked_kb(x), KnownBits::FromIntRange(inter));
        set_kb_safe(x, inter_kb);
      }
    }
  };

  auto compute_counted_iv_range = [&](SsaRegionId rid) -> IntRange {
    const SsaRegion& reg = prog.regions[rid];
    const bool is_counted = reg.kind == SsaRegionKind::kLoopTile ||
                            reg.kind == SsaRegionKind::kLoopWord64 ||
                            reg.kind == SsaRegionKind::kLoopVec ||
                            reg.kind == SsaRegionKind::kLoopRun;
    if (!is_counted || reg.loop_step != kInvalidSsaValue ||
        reg.loop_begin == kInvalidSsaValue ||
        reg.loop_end == kInvalidSsaValue) {
      return IntRange::Full();
    }
    const SsaValueId lb_id = subst.Resolve(reg.loop_begin);
    const SsaValueId le_id = subst.Resolve(reg.loop_end);
    if (!const_i[lb_id] || !const_i[le_id]) return IntRange::Full();
    const SsaType iv_ty = prog.insts[lb_id].type;
    if (!is_int_up_to_64(iv_ty) || iv_ty.lanes != 1U ||
        iv_ty.ScalarBits() != 64U) {
      return IntRange::Full();
    }
    const uint32_t bits = iv_ty.ScalarBits();
    const uint64_t type_umax = MaskToBits(~uint64_t{0}, bits);
    const uint64_t step =
        reg.kind == SsaRegionKind::kLoopWord64
            ? 64ULL
            : (reg.kind == SsaRegionKind::kLoopTile
                   ? static_cast<uint64_t>(reg.tile_rows)
                   : static_cast<uint64_t>(std::max<uint8_t>(reg.lanes, 1U)));
    const uint64_t lb =
        MaskToBits(static_cast<uint64_t>(*const_i[lb_id]), bits);
    const uint64_t le =
        MaskToBits(static_cast<uint64_t>(*const_i[le_id]), bits);
    if (step == 0ULL || lb >= le ||
        le > static_cast<uint64_t>(IntRange::kMax) || le > type_umax) {
      return IntRange::Full();
    }
    const uint64_t k = (le - 1ULL - lb) / step;
    const uint64_t max_iv = lb + k * step;
    if (max_iv > type_umax || step > type_umax - max_iv) {
      // Next IV increment would wrap past 2^bits.
      return IntRange::Full();
    }
    return IntRange::Bounded(static_cast<int64_t>(lb),
                             static_cast<int64_t>(max_iv));
  };

  // Pre-index overflow-bit `kRegionResult(prod, aux=1)` so elision is O(1).
  std::unordered_map<SsaInstId, std::vector<SsaInstId>> ovf_res_of;
  for (size_t k = 0; k < prog.insts.size(); ++k) {
    const auto& ri = prog.insts[k];
    if (ri.op == SsaOp::kRegionResult && ri.op_count == 1U && ri.aux == 1U) {
      ovf_res_of[prog.operand_pool[ri.op_begin]].push_back(
          static_cast<SsaInstId>(k));
    }
  }

  auto apply_seeded_fact = [&](SsaValueId id, SsaType ty,
                               const SsaFact& f) noexcept {
    if (f.null_strength != FactStrength::kNone &&
        f.null_state != NullState::kMayNull) {
      if (null_states[id] == NullState::kMayNull) {
        null_states[id] = f.null_state;
      } else if (null_states[id] != f.null_state) {
        null_states[id] = NullState::kMayNull;
      }
    }
    if (f.int_range_strength != FactStrength::kNone && is_int_up_to_64(ty) &&
        !f.int_range.is_empty) {
      const IntRange inter = IntRange::Intersect(ranges[id], f.int_range);
      if (!inter.is_empty) {
        ranges[id] = inter;
        if (is_narrow_unsigned_or_64(ty) && ty.kind != SsaScalarKind::kU64) {
          set_kb_safe(id, KnownBits::Intersect(masked_kb(id),
                                               KnownBits::FromIntRange(inter)));
        }
      }
    }
    if (f.double_range_strength != FactStrength::kNone &&
        ty.kind == SsaScalarKind::kF64 && !f.double_range.is_empty) {
      const DoubleRange inter =
          IntersectDoubleRange(d_ranges[id], f.double_range);
      if (!inter.is_empty) {
        d_ranges[id] = inter;
      }
    }
  };
  auto seed_facts_for_inst = [&](SsaValueId id, const SsaInst& inst) noexcept {
    if (prog.facts.Empty()) return;
    if (inst.op == SsaOp::kArg) {
      if (const SsaFact* sf = prog.facts.FindSlotFact(inst.aux);
          sf != nullptr) {
        apply_seeded_fact(id, inst.type, *sf);
      }
    }
    if (const SsaFact* vf = prog.facts.FindValueFact(id); vf != nullptr) {
      apply_seeded_fact(id, inst.type, *vf);
    }
  };

  auto walk = [&](auto&& self, SsaRegionId rid) -> void {
    const IntRange counted_iv_range = compute_counted_iv_range(rid);
    for (size_t idx = 0; idx < prog.regions[rid].insts.size(); ++idx) {
      const SsaInstId id = prog.regions[rid].insts[idx];
      SsaInst& inst = prog.insts[id];
      const SsaType inst_ty = inst.type;

      init_type_facts(id, inst_ty);
      seed_facts_for_inst(id, inst);

      if (inst.op == SsaOp::kRegionArg) {
        // Induction variable (aux==0) gets proven counted bounds; loop-carried
        // values (aux>=1) stay conservatively top (never seeded from inits).
        if (inst.aux == 0U && !counted_iv_range.is_empty &&
            !counted_iv_range.IsFull()) {
          ranges[id] = counted_iv_range;
          if (is_narrow_unsigned_or_64(inst_ty) &&
              inst_ty.kind != SsaScalarKind::kU64) {
            set_kb_safe(id, KnownBits::FromIntRange(counted_iv_range));
          }
          seed_facts_for_inst(id, inst);
        }
        continue;
      }
      if (inst.op == SsaOp::kConstInt) {
        const int64_t val =
            inst_ty.kind == SsaScalarKind::kBool
                ? static_cast<int64_t>(static_cast<uint64_t>(inst.imm) & 1ULL)
                : inst.imm;
        const_i[id] = val;
        if (inst_ty.kind == SsaScalarKind::kBool) {
          ranges[id] = IntRange::Singleton(val);
          known_bits[id] = make_bool_kb(val);
        } else if (is_int_up_to_64(inst_ty)) {
          const uint32_t bits = inst_ty.ScalarBits();
          const int64_t rv =
              inst_ty.IsUnsigned() && bits < 64U
                  ? static_cast<int64_t>(
                        MaskToBits(static_cast<uint64_t>(val), bits))
                  : (bits < 64U
                         ? SignExtendBits(static_cast<uint64_t>(val), bits)
                         : val);
          ranges[id] = IntRange::Singleton(rv);
          known_bits[id] = make_int_kb(inst_ty, val);
        }
        continue;
      }
      if (inst.op == SsaOp::kConstF64) {
        const auto bits = static_cast<uint64_t>(inst.imm);
        const_f64[id] = bits;
        d_ranges[id] = DoubleRange::Singleton(std::bit_cast<double>(bits));
        continue;
      }
      if (inst.op == SsaOp::kLoadAt && inst_ty.kind == SsaScalarKind::kF64 &&
          (inst.flags & 2U) != 0U) {
        constexpr double kMaxF64 = std::numeric_limits<double>::max();
        d_ranges[id] = DoubleRange::Finite(-kMaxF64, kMaxF64);
        seed_facts_for_inst(id, inst);
        continue;
      }
      if (inst.op == SsaOp::kRegion) {
        // Copy `sub_region` before recursing: nested strength reduction may
        // append new shift-constant instructions to `prog.insts`, reallocating
        // its backing storage and invalidating `inst`.
        const SsaRegionId sub_id = inst.sub_region;
        const SsaRegionKind sub_kind = prog.regions[sub_id].kind;
        if (sub_kind == SsaRegionKind::kIf) {
          const SsaValueId cond = prog.regions[sub_id].loop_begin;
          const SsaRegionId else_id = prog.regions[sub_id].else_region;
          std::vector<NarrowUndo> undo_then;
          narrow_for_cond(narrow_for_cond, cond, /*truth=*/true, undo_then, 0);
          self(self, sub_id);
          restore_undo(undo_then);
          if (else_id != kInvalidSsaRegion) {
            std::vector<NarrowUndo> undo_else;
            narrow_for_cond(narrow_for_cond, cond, /*truth=*/false, undo_else,
                            0);
            self(self, else_id);
            restore_undo(undo_else);
          }
          continue;
        }
        self(self, sub_id);
        const std::vector<SsaRegionId> stages = prog.regions[sub_id].sub_stages;
        for (const SsaRegionId sr : stages) self(self, sr);
        continue;
      }

      auto fold_to_bool = [&](bool val, bool via_double_range) {
        const int64_t iv = val ? 1 : 0;
        inst.op = SsaOp::kConstInt;
        inst.op_count = 0;
        inst.imm = iv;
        const_i[id] = iv;
        ranges[id] = IntRange::Singleton(iv);
        known_bits[id] = make_bool_kb(iv);
        ++stats.const_cmp_folded;
        if (via_double_range) ++stats.double_range_proven;
      };
      auto fold_to_int = [&](int64_t val) {
        inst.op = SsaOp::kConstInt;
        inst.op_count = 0;
        inst.imm = val;
        const_i[id] = val;
        const uint32_t bits = inst_ty.ScalarBits();
        const int64_t rv =
            inst_ty.kind == SsaScalarKind::kBool
                ? static_cast<int64_t>(static_cast<uint64_t>(val) & 1ULL)
                : (inst_ty.IsUnsigned() && bits < 64U
                       ? static_cast<int64_t>(
                             MaskToBits(static_cast<uint64_t>(val), bits))
                       : (bits < 64U
                              ? SignExtendBits(static_cast<uint64_t>(val), bits)
                              : val));
        ranges[id] = IntRange::Singleton(rv);
        known_bits[id] = inst_ty.kind == SsaScalarKind::kBool
                             ? make_bool_kb(val)
                             : make_int_kb(inst_ty, val);
        ++stats.constants_folded;
      };
      auto try_fold_from_kb = [&]() -> bool {
        if (!is_int_up_to_64(inst_ty) || inst.op == SsaOp::kConstInt ||
            inst.check_mode == SsaCheckMode::kCheckedOvf) {
          return false;
        }
        const uint32_t bits = inst_ty.ScalarBits();
        const uint64_t mask = MaskToBits(~uint64_t{0}, bits);
        const KnownBits kb = known_bits[id];
        if ((kb.zero & kb.one) != 0ULL || ((kb.zero | kb.one) & mask) != mask) {
          return false;
        }
        const uint64_t uval = kb.one & mask;
        const int64_t sval =
            (inst_ty.IsUnsigned() || inst_ty.kind == SsaScalarKind::kBool ||
             bits == 64U)
                ? static_cast<int64_t>(uval)
                : SignExtendBits(uval, bits);
        fold_to_int(sval);
        return true;
      };

      // Constant-fold null-ptr checks against kConstNullPtr or seeded S11
      // NullState facts (scalar only).
      if ((inst.op == SsaOp::kIsNullPtr || inst.op == SsaOp::kIsNotNullPtr) &&
          inst.op_count == 1U && inst_ty.kind == SsaScalarKind::kBool &&
          inst_ty.lanes == 1U) {
        const SsaValueId p = subst.Resolve(prog.Operand(id, 0));
        if (prog.insts[p].op == SsaOp::kConstNullPtr) {
          fold_to_bool(inst.op == SsaOp::kIsNullPtr,
                       /*via_double_range=*/false);
          continue;
        }
        if (null_states[p] == NullState::kNotNull) {
          fold_to_bool(inst.op == SsaOp::kIsNotNullPtr,
                       /*via_double_range=*/false);
          continue;
        }
        if (null_states[p] == NullState::kAlwaysNull) {
          fold_to_bool(inst.op == SsaOp::kIsNullPtr,
                       /*via_double_range=*/false);
          continue;
        }
      }

      // Constant & DoubleRange folding for kIsNaN / kIsInf / kIsFinite.
      if (inst.op == SsaOp::kIsNaN && inst.op_count == 1U &&
          inst_ty.kind == SsaScalarKind::kBool) {
        const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
        if (const_f64[a]) {
          fold_to_bool(std::isnan(std::bit_cast<double>(*const_f64[a])),
                       /*via_double_range=*/false);
          continue;
        }
        if (is_known_no_nan(a)) {
          fold_to_bool(false, /*via_double_range=*/true);
          continue;
        }
      }
      if ((inst.op == SsaOp::kIsFinite || inst.op == SsaOp::kIsInf) &&
          inst.op_count == 1U && inst_ty.kind == SsaScalarKind::kBool) {
        const SsaValueId fx = peek_f64_from_bits(prog.Operand(id, 0));
        if (fx != kInvalidSsaValue) {
          if (const_f64[fx]) {
            const double dv = std::bit_cast<double>(*const_f64[fx]);
            fold_to_bool(inst.op == SsaOp::kIsFinite ? std::isfinite(dv)
                                                     : std::isinf(dv),
                         /*via_double_range=*/false);
            continue;
          }
          if (d_ranges[fx].IsFiniteNoNan() && !d_ranges[fx].is_empty) {
            fold_to_bool(inst.op == SsaOp::kIsFinite,
                         /*via_double_range=*/true);
            continue;
          }
        }
      }

      // Strict constant, KnownBits, and IntRange folding for `kICmp`.
      if (inst.op == SsaOp::kICmp && inst.op_count == 2U) {
        const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
        const SsaValueId b = subst.Resolve(prog.Operand(id, 1));
        const SsaType op_ty = prog.insts[a].type;
        if (is_int_up_to_64(op_ty)) {
          if (const_i[a] && const_i[b]) {
            fold_to_bool(EvalConstICmp(inst.cmp_pred, *const_i[a], *const_i[b],
                                       op_ty.ScalarBits()),
                         /*via_double_range=*/false);
            continue;
          }
          const uint64_t mask = MaskToBits(~uint64_t{0}, op_ty.ScalarBits());
          const KnownBits ka = masked_kb(a);
          const KnownBits kb = masked_kb(b);
          if (((ka.one & kb.zero) | (ka.zero & kb.one)) & mask) {
            if (inst.cmp_pred == SsaCmpPred::kEq) {
              fold_to_bool(false, /*via_double_range=*/false);
              continue;
            }
            if (inst.cmp_pred == SsaCmpPred::kNe) {
              fold_to_bool(true, /*via_double_range=*/false);
              continue;
            }
          }
          const bool allow_unsigned = op_ty.IsUnsigned() ||
                                      op_ty.kind == SsaScalarKind::kBool ||
                                      (ranges[a].lo >= 0 && ranges[b].lo >= 0);
          const bool is_u =
              op_ty.IsUnsigned() || op_ty.kind == SsaScalarKind::kBool;
          if (const auto res =
                  eval_range_icmp(inst.cmp_pred, ranges[a], ranges[b],
                                  allow_unsigned, op_ty.ScalarBits(), is_u)) {
            fold_to_bool(*res, /*via_double_range=*/false);
            continue;
          }
        }
      }

      // Strict IEEE-754 constant & DoubleRange folding for `kFCmp`
      // (preserves NaN ordering and -0.0 == +0.0 without fast-math flags).
      if (inst.op == SsaOp::kFCmp && inst.op_count == 2U) {
        const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
        const SsaValueId b = subst.Resolve(prog.Operand(id, 1));
        if (const_f64[a] && const_f64[b]) {
          if (const auto res =
                  EvalConstFCmp(inst.cmp_pred, *const_f64[a], *const_f64[b])) {
            fold_to_bool(*res, /*via_double_range=*/false);
            continue;
          }
        } else if (const auto res = eval_range_fcmp(inst.cmp_pred, a, b)) {
          fold_to_bool(*res, /*via_double_range=*/true);
          continue;
        }
      }

      // DoubleRange propagation for floating-point ALU and int->float casts.
      if (inst_ty.kind == SsaScalarKind::kF64) {
        switch (inst.op) {
          case SsaOp::kFAdd:
            if (inst.op_count == 2U) {
              d_ranges[id] = DoubleRange::FromChecked(DoubleRange::Add(
                  d_ranges[subst.Resolve(prog.Operand(id, 0))],
                  d_ranges[subst.Resolve(prog.Operand(id, 1))]));
            }
            break;
          case SsaOp::kFSub:
            if (inst.op_count == 2U) {
              d_ranges[id] = DoubleRange::FromChecked(DoubleRange::Sub(
                  d_ranges[subst.Resolve(prog.Operand(id, 0))],
                  d_ranges[subst.Resolve(prog.Operand(id, 1))]));
            }
            break;
          case SsaOp::kFMul:
            if (inst.op_count == 2U) {
              d_ranges[id] = DoubleRange::FromChecked(DoubleRange::Mul(
                  d_ranges[subst.Resolve(prog.Operand(id, 0))],
                  d_ranges[subst.Resolve(prog.Operand(id, 1))]));
            }
            break;
          case SsaOp::kFDiv:
            if (inst.op_count == 2U) {
              d_ranges[id] = DoubleRange::FromChecked(DoubleRange::Div(
                  d_ranges[subst.Resolve(prog.Operand(id, 0))],
                  d_ranges[subst.Resolve(prog.Operand(id, 1))]));
            }
            break;
          case SsaOp::kFNeg:
            if (inst.op_count == 1U) {
              d_ranges[id] = DoubleRange::Neg(
                  d_ranges[subst.Resolve(prog.Operand(id, 0))]);
            }
            break;
          case SsaOp::kFAbs:
            if (inst.op_count == 1U) {
              d_ranges[id] = DoubleRange::Abs(
                  d_ranges[subst.Resolve(prog.Operand(id, 0))]);
            }
            break;
          case SsaOp::kSIToFP:
            if (inst.op_count == 1U) {
              const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
              if (is_int_up_to_64(prog.insts[a].type)) {
                d_ranges[id] = DoubleRange::FromIntRange(ranges[a]);
              }
            }
            break;
          case SsaOp::kUIToFP:
            if (inst.op_count == 1U) {
              const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
              const SsaType src_ty = prog.insts[a].type;
              if (is_int_up_to_64(src_ty)) {
                if (ranges[a].lo >= 0) {
                  d_ranges[id] = DoubleRange::FromIntRange(ranges[a]);
                } else {
                  const uint64_t umax =
                      MaskToBits(~uint64_t{0}, src_ty.ScalarBits());
                  d_ranges[id] =
                      DoubleRange::Finite(0.0, static_cast<double>(umax));
                }
              }
            }
            break;
          case SsaOp::kSelect:
            if (inst.op_count == 3U) {
              const SsaValueId c = subst.Resolve(prog.Operand(id, 0));
              const SsaValueId t = subst.Resolve(prog.Operand(id, 1));
              const SsaValueId f = subst.Resolve(prog.Operand(id, 2));
              if (t == f) {
                subst.Bind(id, t);
                ++stats.strength_reduced;
              } else if (const_i[c]) {
                subst.Bind(id, *const_i[c] != 0 ? t : f);
                ++stats.constants_folded;
              } else {
                d_ranges[id] = DoubleRange::Union(d_ranges[t], d_ranges[f]);
              }
            }
            break;
          default:
            break;
        }
        continue;
      }

      // Constant folding & identities for boolean ops (`kBool`), masking
      // truthiness to bit 0 to match `lamb_ssa_codegen.cpp` (`raw &= 1ULL`).
      if (inst_ty.kind == SsaScalarKind::kBool) {
        auto bool_val = [](int64_t raw) noexcept {
          return (static_cast<uint64_t>(raw) & 1ULL) != 0ULL;
        };
        auto fold_const_bool = [&](bool val) { fold_to_int(val ? 1 : 0); };
        if (inst.op == SsaOp::kNot && inst.op_count == 1U) {
          const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
          if (const_i[a]) {
            fold_const_bool(!bool_val(*const_i[a]));
            continue;
          }
          set_kb_safe(id, KnownBits::Not(masked_kb(a)));
        } else if (inst.op_count == 2U &&
                   (inst.op == SsaOp::kAnd || inst.op == SsaOp::kOr ||
                    inst.op == SsaOp::kXor)) {
          const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
          const SsaValueId b = subst.Resolve(prog.Operand(id, 1));
          const auto ca = const_i[a];
          const auto cb = const_i[b];
          if (ca && cb) {
            const bool ba = bool_val(*ca);
            const bool bb = bool_val(*cb);
            const bool res =
                inst.op == SsaOp::kAnd
                    ? (ba && bb)
                    : (inst.op == SsaOp::kOr ? (ba || bb) : (ba != bb));
            fold_const_bool(res);
            continue;
          }
          if (inst.op == SsaOp::kAnd) {
            if ((ca && !bool_val(*ca)) || (cb && !bool_val(*cb))) {
              const SsaValueId zero_id = (ca && !bool_val(*ca)) ? a : b;
              if (prog.insts[zero_id].imm == 0) {
                subst.Bind(id, zero_id);
                ++stats.constants_folded;
              } else {
                fold_const_bool(false);
              }
              continue;
            }
            if (cb && bool_val(*cb)) {
              subst.Bind(id, a);
              ++stats.strength_reduced;
              continue;
            }
            if (ca && bool_val(*ca)) {
              subst.Bind(id, b);
              ++stats.strength_reduced;
              continue;
            }
            if (a == b) {
              subst.Bind(id, a);
              ++stats.strength_reduced;
              continue;
            }
            set_kb_safe(id, KnownBits::And(masked_kb(a), masked_kb(b)));
          } else if (inst.op == SsaOp::kOr) {
            if ((ca && bool_val(*ca)) || (cb && bool_val(*cb))) {
              const SsaValueId one_id = (ca && bool_val(*ca)) ? a : b;
              if (prog.insts[one_id].imm == 1) {
                subst.Bind(id, one_id);
                ++stats.constants_folded;
              } else {
                fold_const_bool(true);
              }
              continue;
            }
            if (cb && !bool_val(*cb)) {
              subst.Bind(id, a);
              ++stats.strength_reduced;
              continue;
            }
            if (ca && !bool_val(*ca)) {
              subst.Bind(id, b);
              ++stats.strength_reduced;
              continue;
            }
            if (a == b) {
              subst.Bind(id, a);
              ++stats.strength_reduced;
              continue;
            }
            set_kb_safe(id, KnownBits::Or(masked_kb(a), masked_kb(b)));
          } else if (inst.op == SsaOp::kXor) {
            set_kb_safe(id, KnownBits::Xor(masked_kb(a), masked_kb(b)));
          }
          if (try_fold_from_kb()) continue;
        }
      }

      // Unary integer transfer: `kZExt`.
      if (inst.op == SsaOp::kZExt && inst.op_count == 1U &&
          is_int_up_to_64(inst_ty)) {
        const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
        const SsaType src_ty = prog.insts[a].type;
        const uint32_t src_bits = src_ty.ScalarBits();
        const uint32_t dst_bits = inst_ty.ScalarBits();
        if (is_int_up_to_64(src_ty) && src_bits <= dst_bits) {
          if (const_i[a]) {
            const uint64_t zval =
                MaskToBits(static_cast<uint64_t>(*const_i[a]), src_bits);
            fold_to_int(static_cast<int64_t>(zval));
            continue;
          }
          const KnownBits ka = masked_kb(a);
          set_kb_safe(id, ka);
          if (src_bits < 64U && src_bits < dst_bits) {
            const uint64_t src_mask = MaskToBits(~uint64_t{0}, src_bits);
            IntRange zr = IntRange::Bounded(0, static_cast<int64_t>(src_mask));
            if (!ranges[a].is_empty && ranges[a].lo >= 0 &&
                static_cast<uint64_t>(ranges[a].hi) <= src_mask) {
              const IntRange inter = IntRange::Intersect(zr, ranges[a]);
              if (!inter.is_empty) zr = inter;
            }
            ranges[id] = zr;
          }
          refine_int_from_kb(id, inst_ty);
          if (try_fold_from_kb()) continue;
        }
        continue;
      }

      if (inst.op_count == 2U && inst_ty.IsInt() &&
          inst_ty.ScalarBits() <= 64U) {
        const SsaValueId a = subst.Resolve(prog.Operand(id, 0));
        const SsaValueId b = subst.Resolve(prog.Operand(id, 1));
        const auto ca = const_i[a];
        const auto cb = const_i[b];
        const uint32_t bits = inst_ty.ScalarBits();
        const uint64_t type_mask = MaskToBits(~uint64_t{0}, bits);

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
            ranges[k] = IntRange::Singleton(0);
            known_bits[k] = make_bool_kb(0);
          }
        };
        if (inst.op == SsaOp::kAdd && !inst_ty.IsUnsigned() && bits == 64U) {
          const CheckedIntRange res = IntRange::Add(ranges[a], ranges[b]);
          if (res.overflow_free && !res.is_empty) {
            ranges[id] = IntRange::FromChecked(res);
            set_kb_safe(id, KnownBits::FromIntRange(ranges[id]));
            if (inst.check_mode == SsaCheckMode::kCheckedOvf) {
              inst.check_mode = SsaCheckMode::kNsw;
              clear_ovf_results(id);
              ++stats.ovf_checks_elided;
            }
          }
        } else if (inst.op == SsaOp::kSub && !inst_ty.IsUnsigned() &&
                   bits == 64U) {
          const CheckedIntRange res = IntRange::Sub(ranges[a], ranges[b]);
          if (res.overflow_free && !res.is_empty) {
            ranges[id] = IntRange::FromChecked(res);
            set_kb_safe(id, KnownBits::FromIntRange(ranges[id]));
            if (inst.check_mode == SsaCheckMode::kCheckedOvf) {
              inst.check_mode = SsaCheckMode::kNsw;
              clear_ovf_results(id);
              ++stats.ovf_checks_elided;
            }
          }
        } else if (inst.op == SsaOp::kMul && !inst_ty.IsUnsigned() &&
                   bits == 64U) {
          const CheckedIntRange res = IntRange::Mul(ranges[a], ranges[b]);
          if (res.overflow_free && !res.is_empty) {
            ranges[id] = IntRange::FromChecked(res);
            set_kb_safe(id, KnownBits::FromIntRange(ranges[id]));
            if (inst.check_mode == SsaCheckMode::kCheckedOvf) {
              inst.check_mode = SsaCheckMode::kNsw;
              clear_ovf_results(id);
              ++stats.ovf_checks_elided;
            }
          }
        } else if (inst.op == SsaOp::kAnd) {
          set_kb_safe(id, KnownBits::And(masked_kb(a), masked_kb(b)));
          if (!ranges[a].is_empty && !ranges[b].is_empty) {
            if (ranges[a].lo >= 0 && ranges[b].lo >= 0) {
              ranges[id] =
                  IntRange::Bounded(0, std::min(ranges[a].hi, ranges[b].hi));
            } else if (ranges[b].lo >= 0) {
              ranges[id] = IntRange::Bounded(0, ranges[b].hi);
            } else if (ranges[a].lo >= 0) {
              ranges[id] = IntRange::Bounded(0, ranges[a].hi);
            }
          }
          refine_int_from_kb(id, inst_ty);
        } else if (inst.op == SsaOp::kOr) {
          set_kb_safe(id, KnownBits::Or(masked_kb(a), masked_kb(b)));
          refine_int_from_kb(id, inst_ty);
        } else if (inst.op == SsaOp::kXor) {
          set_kb_safe(id, KnownBits::Xor(masked_kb(a), masked_kb(b)));
          refine_int_from_kb(id, inst_ty);
        } else if (inst.op == SsaOp::kShl && cb) {
          const uint64_t sh = static_cast<uint64_t>(*cb);
          if (sh < bits) {
            set_kb_safe(id, KnownBits::Shl(masked_kb(a), sh));
            refine_int_from_kb(id, inst_ty);
          }
        } else if (inst.op == SsaOp::kLShr && cb) {
          const uint64_t sh = static_cast<uint64_t>(*cb);
          if (sh < bits) {
            set_kb_safe(id, KnownBits::Lshr(masked_kb(a), sh));
            if (!ranges[a].is_empty && ranges[a].lo >= 0 &&
                (bits < 64U ? static_cast<uint64_t>(ranges[a].hi) <= type_mask
                            : true)) {
              ranges[id] =
                  IntRange::Bounded(ranges[a].lo >> sh, ranges[a].hi >> sh);
            } else if (sh > 0U && (type_mask >> sh) <=
                                      static_cast<uint64_t>(IntRange::kMax)) {
              ranges[id] =
                  IntRange::Bounded(0, static_cast<int64_t>(type_mask >> sh));
            }
            refine_int_from_kb(id, inst_ty);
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
              if (ub < bits) {
                folded = static_cast<int64_t>(ua << ub);
              }
              break;
            case SsaOp::kLShr:
              if (ub < bits) {
                folded = static_cast<int64_t>(MaskToBits(ua, bits) >> ub);
              }
              break;
            default:
              break;
          }
          if (folded) {
            fold_to_int(*folded);
            continue;
          }
        }

        // Fold integer ops whose result is fully determined by KnownBits.
        if (try_fold_from_kb()) continue;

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
          if (inst.op == SsaOp::kMul &&
              ((cb && *cb == 0) || (ca && *ca == 0))) {
            fold_to_int(0);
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
            if (IsPow2Positive(factor, &sh) && sh > 0 && sh < bits) {
              // Replace `mul x, 2^sh` (or `mul 2^sh, x`) -> `shl x, sh`.
              const auto sh_id = static_cast<SsaValueId>(prog.insts.size());
              SsaInst sh_c;
              sh_c.op = SsaOp::kConstInt;
              sh_c.type = inst_ty;
              sh_c.imm = static_cast<int64_t>(sh);
              prog.insts.push_back(sh_c);
              const_i.push_back(static_cast<int64_t>(sh));
              const_f64.push_back(std::nullopt);
              ranges.push_back(IntRange::Singleton(static_cast<int64_t>(sh)));
              known_bits.push_back(
                  make_int_kb(inst_ty, static_cast<int64_t>(sh)));
              d_ranges.push_back(DoubleRange::Full());
              null_states.push_back(NullState::kMayNull);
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

      // Select(cond, x, x) -> x; Select(const_bool, t, f) -> t/f; otherwise
      // join IntRange & KnownBits across arms.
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
        } else if (is_int_up_to_64(inst_ty)) {
          ranges[id] = IntRange::Union(ranges[t], ranges[f]);
          set_kb_safe(id, KnownBits::Union(masked_kb(t), masked_kb(f)));
          refine_int_from_kb(id, inst_ty);
          (void)try_fold_from_kb();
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
    if (reg.working_set_bytes_val != kInvalidSsaValue) {
      mark(reg.working_set_bytes_val);
    }
    if (reg.amac_scratch_base != kInvalidSsaValue) {
      mark(reg.amac_scratch_base);
    }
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
    if (ct.slice_target != UINT32_MAX) return 16U;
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

[[nodiscard]] bool IsLoadOp(SsaOp op) noexcept {
  return op == SsaOp::kLoad || op == SsaOp::kLoadAt || op == SsaOp::kDescLoad ||
         op == SsaOp::kLoadBit || op == SsaOp::kGather ||
         op == SsaOp::kMaskedLoad;
}

[[nodiscard]] bool IsTrappingDivRem(SsaOp op) noexcept {
  return op == SsaOp::kSDiv || op == SsaOp::kSRem || op == SsaOp::kUDiv ||
         op == SsaOp::kURem;
}

[[nodiscard]] SsaValueId AppendSsaInst(LambSsaProgram& prog, SsaRegionId dst_r,
                                       SsaInst inst,
                                       std::span<const SsaValueId> ops) {
  const auto nid = static_cast<SsaValueId>(prog.insts.size());
  inst.op_begin = static_cast<uint32_t>(prog.operand_pool.size());
  inst.op_count = static_cast<uint32_t>(ops.size());
  prog.operand_pool.insert(prog.operand_pool.end(), ops.begin(), ops.end());
  prog.insts.push_back(inst);
  if (dst_r != kInvalidSsaRegion) {
    prog.regions[dst_r].insts.push_back(nid);
  }
  return nid;
}

// Pass 3.5 (E22): Structured dead-region elimination (constant `kIf`
// flattening, proven-0-trip / dead effect-free loop removal) and bounded
// structured loop unswitching for provably loop-invariant pure boolean
// conditions in `kLoopTile`/`kLoopVec`/`kLoopWhile`.
void RunUnswitchAndDeadRegionPass(LambSsaProgram& prog, LambSsaOptStats& stats,
                                  bool use_facts = false) {
  constexpr size_t kMaxUnswitchBodyInsts = 48U;
  constexpr uint32_t kMaxUnswitchPerLoop = 1U;
  constexpr uint32_t kMaxUnswitchPerFunction = 2U;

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
      if (reg.working_set_bytes_val != kInvalidSsaValue) {
        bump(reg.working_set_bytes_val);
      }
      if (reg.amac_scratch_base != kInvalidSsaValue) {
        bump(reg.amac_scratch_base);
      }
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
    dst.pre_lowered_ring = src.pre_lowered_ring;
    dst.l25_amac_loop = src.l25_amac_loop;
    dst.l25_mbuf_loop = src.l25_mbuf_loop;
    dst.branch_hint = src.branch_hint;
    dst.loop_begin = remap_val(src.loop_begin);
    dst.loop_end = remap_val(src.loop_end);
    dst.loop_step = remap_val(src.loop_step);
    dst.working_set_bytes_val = remap_val(src.working_set_bytes_val);
    dst.l3_per_core_bytes = src.l3_per_core_bytes;
    dst.amac_scratch_base = remap_val(src.amac_scratch_base);
    dst.amac_scratch_capacity = src.amac_scratch_capacity;
    dst.amac_scratch_alias = src.amac_scratch_alias;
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
          self_reg(self_reg, self_insts, src.else_region, new_parent, vmap,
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
    // Case C: Loop-invariant idempotent OR/AND reduction on a counted loop
    // (e.g. after E22 unswitches `gid == nullptr` on `ga.chk`). Guard with
    // `begin < end` (unsigned, matching codegen `Ult`) so invariant loads
    // never execute on 0-trip loops, and run the body once instead of leaving
    // an empty induction-only loop.
    if (is_counted_loop(lp.kind) && lp.lanes >= 1U && lp.nuw_step &&
        lp.loop_step == kInvalidSsaValue && lp.loop_begin != kInvalidSsaValue &&
        lp.loop_end != kInvalidSsaValue && !lp.carried_inits.empty() &&
        lp.carried_inits.size() == lp.result_types.size()) {
      const SsaValueId lb = subst.Resolve(lp.loop_begin);
      const SsaValueId le = subst.Resolve(lp.loop_end);
      const SsaType iv_ty = prog.insts[lb].type;
      if (!iv_ty.IsInt() || iv_ty != prog.insts[le].type) return false;
      const size_t n_car = lp.carried_inits.size();
      std::vector<SsaValueId> carried_args(n_car, kInvalidSsaValue);
      std::unordered_map<SsaValueId, size_t> carried_idx;
      std::unordered_set<SsaValueId> invariant_insts;
      std::unordered_map<SsaValueId, std::pair<size_t, SsaOp>> chain_of;
      std::vector<std::optional<SsaOp>> carried_op(n_car);
      std::vector<SsaInstId> body_clones;
      std::vector<SsaValueId> yield_ops;
      bool ok = true;
      bool saw_reduction = false;
      bool saw_yield = false;

      std::unordered_set<SsaValueId> loop_defs;
      for (const SsaInstId iid : lp.insts) loop_defs.insert(iid);

      auto is_chain_op_for = [&](SsaValueId raw_v, SsaOp op,
                                 size_t* idx_out) -> bool {
        const SsaValueId v = subst.Resolve(raw_v);
        if (const auto cit = carried_idx.find(v); cit != carried_idx.end()) {
          const size_t k = cit->second;
          if (carried_op[k] && *carried_op[k] != op) return false;
          *idx_out = k;
          return true;
        }
        if (const auto it = chain_of.find(v); it != chain_of.end()) {
          if (it->second.second != op) return false;
          *idx_out = it->second.first;
          return true;
        }
        return false;
      };
      auto is_inv = [&](SsaValueId raw_v) -> bool {
        const SsaValueId v = subst.Resolve(raw_v);
        return !loop_defs.contains(v) || invariant_insts.contains(v);
      };

      for (const SsaInstId iid : lp.insts) {
        const SsaInst& in = prog.insts[iid];
        if (in.op == SsaOp::kRegionArg) {
          if (in.aux == 0U) {
            continue;
          }
          if (in.aux - 1U < n_car) {
            carried_args[in.aux - 1U] = iid;
            carried_idx[iid] = in.aux - 1U;
          } else {
            ok = false;
            break;
          }
          continue;
        }
        if (in.op == SsaOp::kYield) {
          const auto ops = prog.Operands(iid);
          yield_ops.assign(ops.begin(), ops.end());
          saw_yield = true;
          continue;
        }
        if (in.op == SsaOp::kRegion || in.op == SsaOp::kBreakIf ||
            in.op == SsaOp::kErrorBarrier || in.op == SsaOp::kGuardAssume ||
            in.op == SsaOp::kAllocaScratch || in.op == SsaOp::kCallBc ||
            in.op == SsaOp::kCallCold || in.op == SsaOp::kCallInternal ||
            in.op == SsaOp::kReturn || in.HasSideEffect() ||
            IsTrappingDivRem(in.op) ||
            (IsLoadOp(in.op) && (in.flags & 1U) != 0U)) {
          ok = false;
          break;
        }
        const auto ops = prog.Operands(iid);
        bool all_inv = true;
        for (const SsaValueId op : ops) {
          if (!is_inv(op)) {
            all_inv = false;
            break;
          }
        }
        if (all_inv) {
          invariant_insts.insert(iid);
          body_clones.push_back(iid);
          continue;
        }
        if ((in.op == SsaOp::kOr || in.op == SsaOp::kAnd) && ops.size() == 2U) {
          size_t k0 = 0;
          size_t k1 = 0;
          const bool c0 = is_chain_op_for(ops[0], in.op, &k0);
          const bool c1 = is_chain_op_for(ops[1], in.op, &k1);
          const bool i0 = is_inv(ops[0]);
          const bool i1 = is_inv(ops[1]);
          if (c0 && i1 && in.type == lp.result_types[k0]) {
            carried_op[k0] = in.op;
            chain_of[iid] = {k0, in.op};
            body_clones.push_back(iid);
            saw_reduction = true;
            continue;
          }
          if (i0 && c1 && in.type == lp.result_types[k1]) {
            carried_op[k1] = in.op;
            chain_of[iid] = {k1, in.op};
            body_clones.push_back(iid);
            saw_reduction = true;
            continue;
          }
          if (c0 && c1 && k0 == k1 && in.type == lp.result_types[k0]) {
            carried_op[k0] = in.op;
            chain_of[iid] = {k0, in.op};
            body_clones.push_back(iid);
            saw_reduction = true;
            continue;
          }
        }
        ok = false;
        break;
      }
      if (ok && saw_yield && saw_reduction && yield_ops.size() == n_car) {
        for (size_t k = 0; k < n_car; ++k) {
          if (carried_args[k] == kInvalidSsaValue) {
            ok = false;
            break;
          }
          const SsaValueId yv = subst.Resolve(yield_ops[k]);
          if (yv == carried_args[k]) continue;
          const auto it = chain_of.find(yv);
          if (it == chain_of.end() || it->second.first != k) {
            ok = false;
            break;
          }
        }
      } else {
        ok = false;
      }
      if (ok) {
        const std::vector<SsaType> res_types = lp.result_types;
        const std::string lp_tag = lp.tag;
        std::vector<SsaValueId> resolved_inits;
        resolved_inits.reserve(n_car);
        for (const SsaValueId c : lp.carried_inits) {
          resolved_inits.push_back(subst.Resolve(c));
        }
        const SsaValueId cmp_lt =
            AppendSsaInst(prog, kInvalidSsaRegion,
                          SsaInst{.op = SsaOp::kICmp,
                                  .type = SsaType::Bool(1),
                                  .cmp_pred = SsaCmpPred::kULt},
                          std::array{lb, le});
        const auto then_r = static_cast<SsaRegionId>(prog.regions.size());
        SsaRegion tr;
        tr.kind = SsaRegionKind::kIf;
        tr.parent = parent_r;
        tr.tag = lp_tag + ".idem";
        tr.loop_begin = cmp_lt;
        tr.result_types = res_types;
        prog.regions.push_back(std::move(tr));

        const auto else_r = static_cast<SsaRegionId>(prog.regions.size());
        SsaRegion er;
        er.kind = SsaRegionKind::kBlock;
        er.parent = parent_r;
        er.tag = lp_tag + ".idem.empty";
        er.result_types = res_types;
        prog.regions.push_back(std::move(er));
        prog.regions[then_r].else_region = else_r;

        std::unordered_map<SsaValueId, SsaValueId> vmap;
        for (size_t k = 0; k < n_car; ++k) {
          vmap[carried_args[k]] = resolved_inits[k];
        }
        auto remap_v = [&](SsaValueId v) -> SsaValueId {
          v = subst.Resolve(v);
          if (const auto it = vmap.find(v); it != vmap.end()) return it->second;
          return v;
        };
        for (const SsaInstId old_id : body_clones) {
          SsaInst ni = prog.insts[old_id];
          const auto ops = prog.Operands(old_id);
          std::vector<SsaValueId> nops;
          nops.reserve(ops.size());
          for (const SsaValueId ov : ops) nops.push_back(remap_v(ov));
          vmap[old_id] = AppendSsaInst(prog, then_r, ni, nops);
        }
        std::vector<SsaValueId> tyields;
        tyields.reserve(n_car);
        for (const SsaValueId yv : yield_ops) tyields.push_back(remap_v(yv));
        (void)AppendSsaInst(
            prog, then_r, SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
            tyields);
        (void)AppendSsaInst(
            prog, else_r, SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
            resolved_inits);

        SsaInst if_inst;
        if_inst.op = SsaOp::kRegion;
        if_inst.type = res_types[0];
        if_inst.sub_region = then_r;
        const SsaValueId new_if_id =
            AppendSsaInst(prog, kInvalidSsaRegion, if_inst, {});
        std::vector<SsaValueId> new_outs{new_if_id};
        std::vector<SsaInstId> insert_seq{cmp_lt, new_if_id};
        for (size_t k = 1; k < n_car; ++k) {
          const SsaValueId rr_id =
              AppendSsaInst(prog, kInvalidSsaRegion,
                            SsaInst{.op = SsaOp::kRegionResult,
                                    .type = res_types[k],
                                    .aux = static_cast<uint32_t>(k)},
                            std::array{new_if_id});
          insert_seq.push_back(rr_id);
          new_outs.push_back(rr_id);
        }
        auto& p_insts = prog.regions[parent_r].insts;
        p_insts.erase(p_insts.begin() + static_cast<ptrdiff_t>(idx));
        p_insts.insert(p_insts.begin() + static_cast<ptrdiff_t>(idx),
                       insert_seq.begin(), insert_seq.end());
        bind_region_outputs(parent_r, reg_inst_id, new_outs);
        ++stats.dead_regions_removed;
        return true;
      }
    }
    return false;
  };

  uint32_t fn_unswitch_budget = kMaxUnswitchPerFunction;

  auto try_unswitch_loop = [&](SsaRegionId parent_r, size_t idx,
                               SsaInstId reg_inst_id, SsaRegionId loop_r,
                               uint32_t* budget) -> bool {
    if (fn_unswitch_budget == 0U || *budget == 0U ||
        !is_unswitchable_loop(prog.regions[loop_r].kind)) {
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
    if_else.parent = parent_r;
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
    --fn_unswitch_budget;
    ++stats.loop_unswitch;
    return true;
  };

  auto find_merged_fact = [&](SsaValueId v) -> std::optional<SsaFact> {
    if (!use_facts || prog.facts.Empty() || v >= prog.insts.size()) {
      return std::nullopt;
    }
    const SsaFact* vf = prog.facts.FindValueFact(v);
    const SsaFact* sf = prog.insts[v].op == SsaOp::kArg
                            ? prog.facts.FindSlotFact(prog.insts[v].aux)
                            : nullptr;
    if (vf == nullptr && sf == nullptr) return std::nullopt;
    if (vf != nullptr && sf == nullptr) return *vf;
    if (sf != nullptr && vf == nullptr) return *sf;
    SsaFact merged;
    if (sf->null_strength != FactStrength::kNone &&
        vf->null_strength != FactStrength::kNone) {
      if (sf->null_state == vf->null_state) {
        merged.null_state = sf->null_state;
        merged.null_strength =
            MeetFactStrength(sf->null_strength, vf->null_strength);
      }
    } else if (sf->null_strength != FactStrength::kNone) {
      merged.null_state = sf->null_state;
      merged.null_strength = sf->null_strength;
    } else if (vf->null_strength != FactStrength::kNone) {
      merged.null_state = vf->null_state;
      merged.null_strength = vf->null_strength;
    }
    if (sf->int_range_strength != FactStrength::kNone &&
        vf->int_range_strength != FactStrength::kNone) {
      const IntRange inter = IntRange::Intersect(sf->int_range, vf->int_range);
      if (!inter.is_empty && !inter.IsFull()) {
        merged.int_range = inter;
        merged.int_range_strength =
            MeetFactStrength(sf->int_range_strength, vf->int_range_strength);
      }
    } else if (sf->int_range_strength != FactStrength::kNone) {
      merged.int_range = sf->int_range;
      merged.int_range_strength = sf->int_range_strength;
    } else if (vf->int_range_strength != FactStrength::kNone) {
      merged.int_range = vf->int_range;
      merged.int_range_strength = vf->int_range_strength;
    }
    return merged;
  };
  auto resolve_const_bool = [&](SsaValueId cond) -> std::optional<bool> {
    if (cond == kInvalidSsaValue || cond >= prog.insts.size()) {
      return std::nullopt;
    }
    const SsaInst& ci = prog.insts[cond];
    if (ci.type != SsaType::Bool(1)) return std::nullopt;
    if (ci.op == SsaOp::kConstInt) {
      return (static_cast<uint64_t>(ci.imm) & 1ULL) != 0ULL;
    }
    if (!use_facts || prog.facts.Empty()) return std::nullopt;
    if (const auto f = find_merged_fact(cond)) {
      if (f->int_range_strength != FactStrength::kNone &&
          !f->int_range.is_empty && f->int_range.lo == f->int_range.hi) {
        return (static_cast<uint64_t>(f->int_range.lo) & 1ULL) != 0ULL;
      }
    }
    if ((ci.op == SsaOp::kIsNullPtr || ci.op == SsaOp::kIsNotNullPtr) &&
        ci.op_count == 1U) {
      const SsaValueId p = subst.Resolve(prog.Operand(cond, 0));
      if (const auto pf = find_merged_fact(p)) {
        if (pf->null_strength != FactStrength::kNone) {
          if (pf->null_state == NullState::kNotNull) {
            return ci.op == SsaOp::kIsNotNullPtr;
          }
          if (pf->null_state == NullState::kAlwaysNull) {
            return ci.op == SsaOp::kIsNullPtr;
          }
        }
      }
    }
    return std::nullopt;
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

      // Dead `kIf` flattening for proven-constant or fact-seeded scalar
      // boolean condition.
      if (sub_kind == SsaRegionKind::kIf) {
        const SsaValueId cond = subst.Resolve(prog.regions[sub_id].loop_begin);
        if (const auto taken_opt = resolve_const_bool(cond)) {
          const bool taken = *taken_opt;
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

// Pass 4 (L25 Stage B): L1 Micro-Buffer Decoupled Fusion (A3-3).
// Recognizes a `kLoopVec(lanes=1)` inside a `kLoopTile(tile_rows<=1024)` that
// computes a pure vectorizable prefix (`LoadAt` from readonly domains + ALU +
// `HashInt64` / `HashCombine64`, or >=2 ALU ops when the suffix has irregular
// loads) followed by a random-access/stateful suffix (`Prefetch` /
// `kLoopWhile` / non-readonly `Store` / irregular load). Splits the loop
// inside the same L1 tile into a `<W x i64>` SIMD prefix writing cut values
// into disjoint L1 scratch micro-buffers + a tight suffix loop reading those L1
// micro-buffers.
[[nodiscard]] bool IsAliasReadonly(const LambSsaProgram& prog,
                                   uint8_t alias_id) noexcept {
  if (alias_id == 0U) return false;
  const auto* dom = prog.FindAliasDomain(alias_id);
  return dom != nullptr && dom->readonly;
}

[[nodiscard]] bool IsStoreOp(SsaOp op) noexcept {
  return op == SsaOp::kStore || op == SsaOp::kStoreAt ||
         op == SsaOp::kMaskedStore || op == SsaOp::kCompressStore;
}

[[nodiscard]] bool IsRaisingOp(const SsaInst& inst) noexcept {
  return inst.check_mode == SsaCheckMode::kCheckedOvf ||
         inst.op == SsaOp::kSDiv || inst.op == SsaOp::kSRem ||
         inst.op == SsaOp::kUDiv || inst.op == SsaOp::kURem ||
         inst.op == SsaOp::kErrorAccum || inst.op == SsaOp::kErrorBarrier;
}

[[nodiscard]] uint8_t ChooseAmacRingSize(size_t bytes_per_slot,
                                         size_t num_stages) noexcept {
  if (bytes_per_slot <= 16U && num_stages >= 3U) return 32U;
  if (bytes_per_slot > 64U || num_stages >= 4U) return 8U;
  return 16U;
}

[[nodiscard]] bool IsRingStorableType(SsaType ty) noexcept {
  return ty.lanes == 1U && ty.kind != SsaScalarKind::kVoid &&
         ty.kind != SsaScalarKind::kToken;
}

[[nodiscard]] uint32_t MaxAliasDomainId(const LambSsaProgram& prog) noexcept {
  uint32_t mx = 0U;
  for (const auto& d : prog.alias_domains) {
    mx = std::max<uint32_t>(mx, d.id);
  }
  return mx;
}

[[nodiscard]] SsaType ScratchElemType(SsaType ty) noexcept {
  if (ty.kind == SsaScalarKind::kBool) return SsaType::U8();
  return ty.Scalar();
}

constexpr size_t kMaxAmacScratchBytesPerFunction = 2048U;
constexpr size_t kMaxAmacRingsPerFunction = 4U;
constexpr uint32_t kAmacScratchAlignBytes = 64U;

struct AmacScratchArena {
  SsaValueId base{kInvalidSsaValue};
  uint32_t capacity{0U};
  uint32_t offset{0U};
  uint8_t alias_id{0U};
  SsaRegionId insert_region{kInvalidSsaRegion};
  SsaValueId insert_before{kInvalidSsaValue};

  [[nodiscard]] bool Enabled() const noexcept {
    return base != kInvalidSsaValue;
  }
};

[[nodiscard]] bool AlignUpU32(uint32_t val, uint32_t align,
                              uint32_t* out) noexcept {
  if (align == 0U || (align & (align - 1U)) != 0U) return false;
  const uint32_t mask = align - 1U;
  if (val > std::numeric_limits<uint32_t>::max() - mask) return false;
  *out = (val + mask) & ~mask;
  return true;
}

[[nodiscard]] bool ReserveArenaSlice(AmacScratchArena* arena, uint32_t count,
                                     SsaType elem_ty,
                                     uint32_t* slice_off_out) noexcept {
  if (arena == nullptr || !arena->Enabled()) return false;
  const uint32_t eb =
      std::max<uint32_t>(ScratchElemType(elem_ty).ElemBytes(), 1U);
  if (count > std::numeric_limits<uint32_t>::max() / eb) return false;
  const uint32_t raw_bytes = count * eb;
  uint32_t aligned_off = 0U;
  if (!AlignUpU32(arena->offset, kAmacScratchAlignBytes, &aligned_off)) {
    return false;
  }
  if (raw_bytes > std::numeric_limits<uint32_t>::max() - aligned_off) {
    return false;
  }
  const uint32_t end_off = aligned_off + raw_bytes;
  if (end_off > arena->capacity) return false;
  if (slice_off_out != nullptr) *slice_off_out = aligned_off;
  arena->offset = end_off;
  return true;
}

[[nodiscard]] AmacScratchArena MakeAmacScratchArena(
    const LambSsaProgram& prog, const SsaRegion& loop_reg,
    SsaRegionId insert_region, SsaValueId insert_before,
    uint32_t initial_offset) noexcept {
  AmacScratchArena arena;
  if (loop_reg.amac_scratch_base == kInvalidSsaValue) return arena;
  arena.base = loop_reg.amac_scratch_base;
  arena.capacity = loop_reg.amac_scratch_capacity;
  arena.offset = initial_offset;
  arena.alias_id = loop_reg.amac_scratch_alias != 0U
                       ? loop_reg.amac_scratch_alias
                       : prog.insts[loop_reg.amac_scratch_base].type.alias_set;
  arena.insert_region = insert_region;
  arena.insert_before = insert_before;
  return arena;
}

[[nodiscard]] bool SafeAddScratchBytes(size_t* total, uint32_t count,
                                       SsaType elem_ty) noexcept {
  const size_t eb =
      std::max<uint32_t>(ScratchElemType(elem_ty).ElemBytes(), 1U);
  if (count > std::numeric_limits<size_t>::max() / eb) return false;
  const size_t bytes = static_cast<size_t>(count) * eb;
  if (bytes > std::numeric_limits<size_t>::max() - *total) return false;
  *total += bytes;
  return true;
}

[[nodiscard]] bool CanWidenIndexToI64(SsaType ty) noexcept {
  if (ty.lanes != 1U) return false;
  switch (ty.kind) {
    case SsaScalarKind::kI8:
    case SsaScalarKind::kI16:
    case SsaScalarKind::kI32:
    case SsaScalarKind::kI64:
    case SsaScalarKind::kU8:
    case SsaScalarKind::kU16:
    case SsaScalarKind::kU32:
    case SsaScalarKind::kU64:
      return true;
    default:
      return false;
  }
}

[[nodiscard]] SsaValueId WidenIndexToI64(LambSsaProgram& prog,
                                         SsaRegionId dst_r, SsaValueId idx_v) {
  const SsaType ty = prog.insts[idx_v].type;
  if (ty == SsaType::I64() || ty == SsaType::U64()) return idx_v;
  if (!CanWidenIndexToI64(ty)) return kInvalidSsaValue;
  const SsaOp ext = ty.IsUnsigned() ? SsaOp::kZExt : SsaOp::kSExt;
  const SsaType dst_ty = ty.IsUnsigned() ? SsaType::U64() : SsaType::I64();
  return AppendSsaInst(prog, dst_r, SsaInst{.op = ext, .type = dst_ty},
                       std::array{idx_v});
}

[[nodiscard]] bool IsPurePrefetchIndexOp(SsaOp op) noexcept {
  switch (op) {
    case SsaOp::kConstInt:
    case SsaOp::kZExt:
    case SsaOp::kSExt:
    case SsaOp::kTrunc:
    case SsaOp::kAnd:
    case SsaOp::kOr:
    case SsaOp::kXor:
    case SsaOp::kAdd:
    case SsaOp::kSub:
    case SsaOp::kShl:
    case SsaOp::kLShr:
    case SsaOp::kAShr:
    case SsaOp::kICmp:
    case SsaOp::kSelect:
      return true;
    default:
      return false;
  }
}

[[nodiscard]] SsaValueId AllocateEntryScratch(
    LambSsaProgram& prog, std::string name_prefix, SsaType elem_ty,
    uint32_t count, AmacScratchArena* arena = nullptr) {
  if (arena != nullptr && arena->Enabled()) {
    uint32_t slice_off = 0U;
    if (!ReserveArenaSlice(arena, count, elem_ty, &slice_off)) {
      return kInvalidSsaValue;
    }
    const SsaValueId off_v =
        AppendSsaInst(prog, kInvalidSsaRegion,
                      SsaInst{.op = SsaOp::kConstInt,
                              .type = SsaType::I64(),
                              .imm = static_cast<int64_t>(slice_off)},
                      {});
    const SsaValueId gep_v = AppendSsaInst(
        prog, kInvalidSsaRegion,
        SsaInst{
            .op = SsaOp::kGep, .type = SsaType::Ptr(arena->alias_id), .imm = 1},
        std::array{arena->base, off_v});
    auto& dst_insts = prog.regions[arena->insert_region].insts;
    const auto pos_it = std::ranges::find(dst_insts, arena->insert_before);
    const auto insert_it = pos_it != dst_insts.end() ? pos_it : dst_insts.end();
    dst_insts.insert(insert_it, {off_v, gep_v});
    return gep_v;
  }
  const SsaType sty = ScratchElemType(elem_ty);
  const uint32_t next_id = MaxAliasDomainId(prog) + 1U;
  CHECK_MSG(next_id <= 255U, "LambSSA alias domain ID overflow");
  const auto alias_id = static_cast<uint8_t>(next_id);
  prog.alias_domains.push_back(SsaAliasDomain{
      .id = alias_id,
      .name = std::move(name_prefix) + "_" + std::to_string(alias_id),
      .readonly = false,
      .exact_call_group = false,
  });
  SsaInst alloc;
  alloc.op = SsaOp::kAllocaScratch;
  alloc.type = SsaType::Ptr(alias_id);
  alloc.aux = count;
  alloc.imm = static_cast<int64_t>(std::max<uint32_t>(sty.ElemBytes(), 1U));
  const SsaValueId alloc_id = AppendSsaInst(prog, kInvalidSsaRegion, alloc, {});
  auto& entry_insts = prog.regions[prog.entry_region].insts;
  size_t insert_at = 0;
  while (insert_at < entry_insts.size() &&
         prog.insts[entry_insts[insert_at]].op == SsaOp::kArg) {
    ++insert_at;
  }
  entry_insts.insert(entry_insts.begin() + static_cast<ptrdiff_t>(insert_at),
                     alloc_id);
  return alloc_id;
}

[[nodiscard]] SsaValueId StoreRingSlot(LambSsaProgram& prog, SsaRegionId dst_r,
                                       SsaValueId ring_ptr, SsaValueId rpos,
                                       SsaValueId val, SsaType orig_ty) {
  SsaValueId store_val = val;
  SsaType sty = orig_ty.Scalar();
  if (orig_ty.kind == SsaScalarKind::kBool) {
    sty = SsaType::U8();
    store_val = AppendSsaInst(
        prog, dst_r, SsaInst{.op = SsaOp::kZExt, .type = sty}, std::array{val});
  }
  return AppendSsaInst(prog, dst_r,
                       SsaInst{.op = SsaOp::kStoreAt,
                               .type = SsaType::Void(),
                               .aux = std::max<uint32_t>(sty.ElemBytes(), 1U)},
                       std::array{ring_ptr, rpos, store_val});
}

[[nodiscard]] SsaValueId LoadRingSlot(LambSsaProgram& prog, SsaRegionId dst_r,
                                      SsaValueId ring_ptr, SsaValueId rpos,
                                      SsaType orig_ty) {
  const SsaType sty = ScratchElemType(orig_ty);
  const SsaValueId loaded =
      AppendSsaInst(prog, dst_r,
                    SsaInst{.op = SsaOp::kLoadAt,
                            .type = sty,
                            .aux = std::max<uint32_t>(sty.ElemBytes(), 1U)},
                    std::array{ring_ptr, rpos});
  if (orig_ty.kind == SsaScalarKind::kBool) {
    const SsaValueId z = AppendSsaInst(
        prog, dst_r,
        SsaInst{.op = SsaOp::kConstInt, .type = SsaType::U8(), .imm = 0}, {});
    return AppendSsaInst(prog, dst_r,
                         SsaInst{.op = SsaOp::kICmp,
                                 .type = SsaType::Bool(1),
                                 .cmp_pred = SsaCmpPred::kNe},
                         std::array{loaded, z});
  }
  return loaded;
}

[[nodiscard]] SsaValueId EmitZeroValue(LambSsaProgram& prog, SsaRegionId dst_r,
                                       SsaType ty) {
  if (ty.kind == SsaScalarKind::kPtr) {
    return AppendSsaInst(prog, dst_r,
                         SsaInst{.op = SsaOp::kConstNullPtr, .type = ty}, {});
  }
  if (ty.kind == SsaScalarKind::kF64) {
    return AppendSsaInst(
        prog, dst_r, SsaInst{.op = SsaOp::kConstF64, .type = ty, .imm = 0}, {});
  }
  return AppendSsaInst(
      prog, dst_r, SsaInst{.op = SsaOp::kConstInt, .type = ty, .imm = 0}, {});
}

// L25 Stage A: Automatic locality inference and 5-precondition fail-closed
// safety analysis for a loop region.
struct L25LoopAnalysis {
  bool eligible{false};
  bool has_irregular{false};
  bool has_chained_while{false};
  bool has_simd_stage0{false};
  bool has_rmw{false};
  bool has_deferred_error{false};
  uint32_t max_stage{0};
  SsaValueId iv{kInvalidSsaValue};
  std::unordered_set<SsaValueId> defined_inside;
  std::unordered_set<uint8_t> written_aliases;
  std::unordered_set<uint8_t> rmw_aliases;
  std::unordered_map<SsaInstId, SsaMemLocality> locality;
  std::unordered_map<SsaInstId, uint32_t> stage_of;
  SsaInstId chain_while_inst{kInvalidSsaValue};
  SsaRegionId chain_while_reg{kInvalidSsaRegion};
  std::vector<SsaInstId> chain_pre_insts;
  std::vector<SsaInstId> chain_post_insts;
  SsaValueId chain_break_cond{kInvalidSsaValue};
  std::vector<SsaValueId> chain_break_yields;
  std::vector<SsaValueId> chain_next_yields;
};

void CollectRegionDefs(const LambSsaProgram& prog, SsaRegionId rid,
                       std::unordered_set<SsaValueId>& out) {
  for (const SsaInstId id : prog.regions[rid].insts) {
    out.insert(id);
    if (prog.insts[id].op == SsaOp::kRegion) {
      const SsaRegionId sub = prog.insts[id].sub_region;
      CollectRegionDefs(prog, sub, out);
      if (prog.regions[sub].kind == SsaRegionKind::kIf &&
          prog.regions[sub].else_region != kInvalidSsaRegion) {
        CollectRegionDefs(prog, prog.regions[sub].else_region, out);
      }
      for (const SsaRegionId ss : prog.regions[sub].sub_stages) {
        CollectRegionDefs(prog, ss, out);
      }
    }
  }
}

[[nodiscard]] bool IsAffineOfIv(
    const LambSsaProgram& prog, SsaValueId v, SsaValueId iv,
    const std::unordered_set<SsaValueId>& defined_inside, int depth = 0) {
  if (depth > 8 || v == kInvalidSsaValue) return false;
  if (v == iv) return true;
  if (!defined_inside.contains(v)) return false;
  const SsaInst& in = prog.insts[v];
  switch (in.op) {
    case SsaOp::kAdd:
    case SsaOp::kSub: {
      if (in.op_count != 2U) return false;
      const SsaValueId a = prog.Operand(v, 0);
      const SsaValueId b = prog.Operand(v, 1);
      const bool a_inv = !defined_inside.contains(a);
      const bool b_inv = !defined_inside.contains(b);
      if (a_inv && IsAffineOfIv(prog, b, iv, defined_inside, depth + 1)) {
        return true;
      }
      if (b_inv && IsAffineOfIv(prog, a, iv, defined_inside, depth + 1)) {
        return true;
      }
      return false;
    }
    case SsaOp::kMul:
    case SsaOp::kShl: {
      if (in.op_count != 2U) return false;
      const SsaValueId a = prog.Operand(v, 0);
      const SsaValueId b = prog.Operand(v, 1);
      if (prog.insts[b].op == SsaOp::kConstInt &&
          IsAffineOfIv(prog, a, iv, defined_inside, depth + 1)) {
        return true;
      }
      if (in.op == SsaOp::kMul && prog.insts[a].op == SsaOp::kConstInt &&
          IsAffineOfIv(prog, b, iv, defined_inside, depth + 1)) {
        return true;
      }
      return false;
    }
    case SsaOp::kZExt:
    case SsaOp::kSExt:
    case SsaOp::kTrunc:
      return in.op_count == 1U && IsAffineOfIv(prog, prog.Operand(v, 0), iv,
                                               defined_inside, depth + 1);
    default:
      return false;
  }
}

[[nodiscard]] bool DependsOnLoadOrHash(
    const LambSsaProgram& prog, SsaValueId v,
    const std::unordered_set<SsaValueId>& defined_inside,
    std::unordered_set<SsaValueId>& memo_vis) {
  if (v == kInvalidSsaValue || !defined_inside.contains(v)) return false;
  if (!memo_vis.insert(v).second) return false;
  const SsaInst& in = prog.insts[v];
  if (IsLoadOp(in.op) || in.op == SsaOp::kHashInt64 ||
      in.op == SsaOp::kHashCombine64 || in.op == SsaOp::kRegion) {
    return true;
  }
  for (const SsaValueId op : prog.Operands(v)) {
    if (DependsOnLoadOrHash(prog, op, defined_inside, memo_vis)) return true;
  }
  return false;
}

[[nodiscard]] bool DependsOnCarriedArg(
    const LambSsaProgram& prog, SsaValueId v,
    const std::unordered_set<SsaValueId>& carried_args,
    const std::unordered_set<SsaValueId>& defined_inside,
    std::unordered_set<SsaValueId>& memo_vis) {
  if (v == kInvalidSsaValue) return false;
  if (carried_args.contains(v)) return true;
  if (!defined_inside.contains(v) || !memo_vis.insert(v).second) return false;
  for (const SsaValueId op : prog.Operands(v)) {
    if (DependsOnCarriedArg(prog, op, carried_args, defined_inside, memo_vis)) {
      return true;
    }
  }
  return false;
}

[[nodiscard]] bool IsAffinePtrOfIv(
    const LambSsaProgram& prog, SsaValueId ptr, SsaValueId iv,
    const std::unordered_set<SsaValueId>& defined_inside, int depth = 0) {
  if (depth > 8 || ptr == kInvalidSsaValue) return false;
  if (!defined_inside.contains(ptr)) return true;
  const SsaInst& pi = prog.insts[ptr];
  if (pi.op == SsaOp::kGep && pi.op_count == 2U) {
    const SsaValueId base = prog.Operand(ptr, 0);
    const SsaValueId idx = prog.Operand(ptr, 1);
    return IsAffinePtrOfIv(prog, base, iv, defined_inside, depth + 1) &&
           (!defined_inside.contains(idx) ||
            IsAffineOfIv(prog, idx, iv, defined_inside, depth + 1));
  }
  return false;
}

[[nodiscard]] SsaMemLocality ClassifyMemLocality(
    const LambSsaProgram& prog, SsaInstId iid, SsaRegionKind loop_kind,
    SsaValueId iv, const std::unordered_set<SsaValueId>& carried_args,
    const std::unordered_set<SsaValueId>& defined_inside) {
  const SsaInst& inst = prog.insts[iid];
  if (inst.locality != SsaMemLocality::kAuto) return inst.locality;
  if (!IsLoadOp(inst.op)) return SsaMemLocality::kSequential;
  if (inst.op == SsaOp::kDescLoad) return SsaMemLocality::kSequential;
  if (loop_kind == SsaRegionKind::kLoopWhile) {
    std::unordered_set<SsaValueId> vis;
    for (const SsaValueId op : prog.Operands(iid)) {
      if (DependsOnCarriedArg(prog, op, carried_args, defined_inside, vis)) {
        return SsaMemLocality::kChained;
      }
    }
    for (const SsaValueId op : prog.Operands(iid)) {
      if (defined_inside.contains(op)) return SsaMemLocality::kIrregular;
    }
    return SsaMemLocality::kSequential;
  }
  if (inst.op == SsaOp::kGather) {
    return SsaMemLocality::kIrregular;
  }
  if (inst.op == SsaOp::kLoadAt || inst.op == SsaOp::kMaskedLoad ||
      inst.op == SsaOp::kLoadBit) {
    if (inst.op_count < 2U) return SsaMemLocality::kSequential;
    const SsaValueId base = prog.Operand(iid, 0);
    const SsaValueId idx = prog.Operand(iid, 1);
    if (!IsAffinePtrOfIv(prog, base, iv, defined_inside)) {
      return SsaMemLocality::kIrregular;
    }
    if (!defined_inside.contains(idx) ||
        IsAffineOfIv(prog, idx, iv, defined_inside)) {
      return SsaMemLocality::kSequential;
    }
    std::unordered_set<SsaValueId> vis;
    if (DependsOnLoadOrHash(prog, idx, defined_inside, vis) ||
        defined_inside.contains(idx)) {
      return SsaMemLocality::kIrregular;
    }
    return SsaMemLocality::kSequential;
  }
  if (inst.op == SsaOp::kLoad && inst.op_count >= 1U) {
    const SsaValueId ptr = prog.Operand(iid, 0);
    if (IsAffinePtrOfIv(prog, ptr, iv, defined_inside)) {
      return SsaMemLocality::kSequential;
    }
    return SsaMemLocality::kIrregular;
  }
  return SsaMemLocality::kSequential;
}

[[nodiscard]] bool IsUnknownSideEffectCall(const LambSsaProgram& prog,
                                           const SsaInst& inst) noexcept {
  if (inst.op == SsaOp::kCallInternal) return true;
  if (inst.op != SsaOp::kCallBc && inst.op != SsaOp::kCallCold) return false;
  if (inst.aux >= prog.call_specs.size()) return true;
  const SsaExternalCallSpec& spec = prog.call_specs[inst.aux];
  // mem_mode 3/4/5/6 are ModRef writes; only 1 (pure none) and 2 (Ref/Ref) or
  // explicit readonly+mem_mode==0 may appear inside auto-lowered loops.
  if (spec.mem_mode >= 3U) return true;
  if (!spec.readonly && spec.mem_mode == 0U) return true;
  return false;
}

[[nodiscard]] bool IsReadonlyExternalCall(const LambSsaProgram& prog,
                                          const SsaInst& inst) noexcept {
  if (inst.op != SsaOp::kCallBc && inst.op != SsaOp::kCallCold) return false;
  if (inst.aux >= prog.call_specs.size()) return false;
  const SsaExternalCallSpec& spec = prog.call_specs[inst.aux];
  return spec.mem_mode == 2U || (spec.readonly && spec.mem_mode == 0U);
}

[[nodiscard]] bool ExtractCanonicalCollisionWhile(
    const LambSsaProgram& prog, SsaRegionId wr, L25LoopAnalysis& out,
    std::unordered_set<uint8_t>* read_aliases,
    std::unordered_set<uint8_t>* chain_read_aliases, bool* saw_untagged_load,
    bool* saw_readonly_call) {
  const SsaRegion& reg = prog.regions[wr];
  if (reg.kind != SsaRegionKind::kLoopWhile || reg.carried_inits.empty()) {
    return false;
  }
  std::unordered_set<SsaValueId> carried_args;
  std::unordered_set<SsaValueId> w_defs;
  CollectRegionDefs(prog, wr, w_defs);

  size_t body_start = 0;
  for (; body_start < reg.insts.size(); ++body_start) {
    const SsaInst& in = prog.insts[reg.insts[body_start]];
    if (in.op != SsaOp::kRegionArg) break;
    carried_args.insert(reg.insts[body_start]);
  }
  bool saw_chained = false;
  int break_count = 0;
  size_t break_pos = reg.insts.size();
  SsaValueId b_cond = kInvalidSsaValue;
  std::vector<SsaValueId> b_yields;
  std::vector<SsaInstId> pre_insts;
  std::vector<SsaInstId> post_insts;
  std::vector<SsaValueId> next_yields;

  for (size_t k = body_start; k < reg.insts.size(); ++k) {
    const SsaInstId iid = reg.insts[k];
    const SsaInst& in = prog.insts[iid];
    if (IsUnknownSideEffectCall(prog, in) || in.op == SsaOp::kReturn ||
        in.op == SsaOp::kErrorBarrier || in.op == SsaOp::kGuardAssume ||
        in.op == SsaOp::kAllocaScratch || IsStoreOp(in.op) ||
        IsTrappingDivRem(in.op) || in.check_mode == SsaCheckMode::kCheckedOvf ||
        (IsLoadOp(in.op) && (in.flags & 1U) != 0U)) {
      return false;
    }
    if (IsReadonlyExternalCall(prog, in)) {
      *saw_readonly_call = true;
    }
    if (in.op == SsaOp::kBreakIf) {
      if (break_count > 0 || in.op_count != 1U + reg.carried_inits.size()) {
        return false;
      }
      ++break_count;
      break_pos = k;
      b_cond = prog.Operand(iid, 0);
      const auto ops = prog.Operands(iid);
      b_yields.assign(ops.begin() + 1, ops.end());
      continue;
    }
    if (in.op == SsaOp::kRegion) {
      const SsaRegion& sr = prog.regions[in.sub_region];
      // Support shape 2: single `kIf(cond) { kBreakIf(true, yields); }` with
      // no else region and no inner loops/side effects.
      if (sr.kind == SsaRegionKind::kIf &&
          sr.else_region == kInvalidSsaRegion && sr.insts.size() == 1U &&
          prog.insts[sr.insts[0]].op == SsaOp::kBreakIf && break_count == 0) {
        const SsaInstId bi = sr.insts[0];
        const SsaInst& bin = prog.insts[bi];
        const SsaValueId inner_c = prog.Operand(bi, 0);
        if (prog.insts[inner_c].op == SsaOp::kConstInt &&
            (static_cast<uint64_t>(prog.insts[inner_c].imm) & 1ULL) != 0ULL &&
            bin.op_count == 1U + reg.carried_inits.size()) {
          ++break_count;
          break_pos = k;
          b_cond = sr.loop_begin;
          const auto ops = prog.Operands(bi);
          b_yields.assign(ops.begin() + 1, ops.end());
          continue;
        }
      }
      // Support pure/readonly `kIf` subtrees (e.g. sentinel guard around
      // chained salt/key/next loads).
      if (sr.kind == SsaRegionKind::kIf) {
        bool ok = true;
        auto inspect_if = [&](auto&& self, SsaRegionId r) -> void {
          const SsaRegion& rr = prog.regions[r];
          for (const SsaInstId xi : rr.insts) {
            const SsaInst& xin = prog.insts[xi];
            if (IsUnknownSideEffectCall(prog, xin) ||
                xin.op == SsaOp::kReturn || xin.op == SsaOp::kErrorBarrier ||
                xin.op == SsaOp::kGuardAssume ||
                xin.op == SsaOp::kAllocaScratch || xin.op == SsaOp::kBreakIf ||
                IsStoreOp(xin.op) || IsTrappingDivRem(xin.op) ||
                xin.check_mode == SsaCheckMode::kCheckedOvf ||
                (IsLoadOp(xin.op) && (xin.flags & 1U) != 0U)) {
              ok = false;
              return;
            }
            if (IsReadonlyExternalCall(prog, xin)) *saw_readonly_call = true;
            if (IsLoadOp(xin.op)) {
              if (xin.op_count >= 1U) {
                const uint8_t a =
                    prog.insts[prog.Operand(xi, 0)].type.alias_set;
                if (a == 0U) {
                  *saw_untagged_load = true;
                } else {
                  read_aliases->insert(a);
                  chain_read_aliases->insert(a);
                }
              }
              if (ClassifyMemLocality(prog, xi, SsaRegionKind::kLoopWhile,
                                      kInvalidSsaValue, carried_args,
                                      w_defs) == SsaMemLocality::kChained) {
                saw_chained = true;
              }
            }
            if (xin.op == SsaOp::kRegion) {
              const SsaRegion& csr = prog.regions[xin.sub_region];
              if (csr.kind != SsaRegionKind::kIf) {
                ok = false;
                return;
              }
              self(self, xin.sub_region);
              if (!ok) return;
              if (csr.else_region != kInvalidSsaRegion) {
                self(self, csr.else_region);
                if (!ok) return;
              }
            }
          }
        };
        inspect_if(inspect_if, in.sub_region);
        if (ok && sr.else_region != kInvalidSsaRegion) {
          inspect_if(inspect_if, sr.else_region);
        }
        if (!ok) return false;
        if (break_count == 0) {
          pre_insts.push_back(iid);
        } else {
          post_insts.push_back(iid);
        }
        continue;
      }
      return false;
    }
    if (in.op == SsaOp::kYield) {
      if (k != reg.insts.size() - 1U ||
          in.op_count != reg.carried_inits.size()) {
        return false;
      }
      const auto ops = prog.Operands(iid);
      next_yields.assign(ops.begin(), ops.end());
      continue;
    }
    if (IsLoadOp(in.op)) {
      if (in.op_count >= 1U) {
        const uint8_t a = prog.insts[prog.Operand(iid, 0)].type.alias_set;
        if (a == 0U) {
          *saw_untagged_load = true;
        } else {
          read_aliases->insert(a);
          chain_read_aliases->insert(a);
        }
      }
      const SsaMemLocality loc =
          ClassifyMemLocality(prog, iid, SsaRegionKind::kLoopWhile,
                              kInvalidSsaValue, carried_args, w_defs);
      if (loc == SsaMemLocality::kChained) saw_chained = true;
    }
    if (break_count == 0) {
      pre_insts.push_back(iid);
    } else {
      post_insts.push_back(iid);
    }
  }
  if (!saw_chained || break_count != 1 || b_cond == kInvalidSsaValue ||
      break_pos >= reg.insts.size() || next_yields.empty()) {
    return false;
  }
  out.chain_while_reg = wr;
  out.chain_pre_insts = std::move(pre_insts);
  out.chain_post_insts = std::move(post_insts);
  out.chain_break_cond = b_cond;
  out.chain_break_yields = std::move(b_yields);
  out.chain_next_yields = std::move(next_yields);
  return true;
}

[[nodiscard]] L25LoopAnalysis AnalyzeAutoAmacLoop(const LambSsaProgram& prog,
                                                  SsaRegionId loop_r) {
  L25LoopAnalysis res;
  const SsaRegion& reg = prog.regions[loop_r];
  if (reg.kind != SsaRegionKind::kLoopVec || reg.lanes != 1U ||
      reg.insts.size() < 3U) {
    return res;
  }
  CollectRegionDefs(prog, loop_r, res.defined_inside);
  size_t body_start = 0;
  for (; body_start < reg.insts.size(); ++body_start) {
    const SsaInst& in = prog.insts[reg.insts[body_start]];
    if (in.op != SsaOp::kRegionArg) break;
    if (in.aux == 0U) res.iv = reg.insts[body_start];
  }
  if (res.iv == kInvalidSsaValue) return res;
  if (reg.loop_begin == kInvalidSsaValue ||
      (prog.insts[reg.loop_begin].type != SsaType::I64() &&
       prog.insts[reg.loop_begin].type != SsaType::U64())) {
    return res;
  }

  // Pre-scan all alias domains written vs read inside the loop to identify
  // RMW domains and verify precondition 2 (side-effect boundary).
  std::unordered_set<uint8_t> written_aliases;
  std::unordered_set<uint8_t> read_aliases;
  std::unordered_set<uint8_t> chain_read_aliases;
  bool saw_any_error_barrier = false;
  bool saw_trapping_div_rem = false;
  bool saw_untagged_load = false;
  bool saw_readonly_call = false;
  std::unordered_set<SsaValueId> empty_carried;

  auto scan_effects = [&](auto&& self, SsaRegionId rid, bool in_while) -> bool {
    for (const SsaInstId iid : prog.regions[rid].insts) {
      const SsaInst& in = prog.insts[iid];
      if (IsUnknownSideEffectCall(prog, in) || in.op == SsaOp::kReturn ||
          in.op == SsaOp::kGuardAssume || in.op == SsaOp::kAllocaScratch) {
        return false;
      }
      if (IsReadonlyExternalCall(prog, in)) {
        saw_readonly_call = true;
      }
      if (!in_while && in.op == SsaOp::kBreakIf) {
        return false;
      }
      if (IsLoadOp(in.op) && (in.flags & 1U) != 0U) {
        return false;  // Do not split/reorder volatile loads across stages.
      }
      if (IsTrappingDivRem(in.op)) {
        saw_trapping_div_rem = true;
      }
      if (in.op == SsaOp::kErrorBarrier) {
        saw_any_error_barrier = true;
      }
      if (IsStoreOp(in.op)) {
        if (in.op_count == 0U) return false;
        const uint8_t a = prog.insts[prog.Operand(iid, 0)].type.alias_set;
        if (a == 0U) return false;  // Cannot prove disjointness / RMW safety.
        written_aliases.insert(a);
      } else if (IsLoadOp(in.op) && in.op_count >= 1U) {
        const uint8_t a = prog.insts[prog.Operand(iid, 0)].type.alias_set;
        if (a == 0U) {
          saw_untagged_load = true;
        } else {
          read_aliases.insert(a);
        }
      }
      if (in.op == SsaOp::kRegion) {
        const SsaRegion& sr = prog.regions[in.sub_region];
        if (sr.kind == SsaRegionKind::kIf) {
          if (!self(self, in.sub_region, in_while)) return false;
          if (sr.else_region != kInvalidSsaRegion &&
              !self(self, sr.else_region, in_while)) {
            return false;
          }
        } else if (sr.kind == SsaRegionKind::kLoopWhile && !in_while &&
                   rid == loop_r && !res.has_chained_while) {
          res.has_chained_while = true;
          res.chain_while_inst = iid;
          if (!ExtractCanonicalCollisionWhile(
                  prog, in.sub_region, res, &read_aliases, &chain_read_aliases,
                  &saw_untagged_load, &saw_readonly_call)) {
            return false;
          }
        } else {
          return false;
        }
      }
    }
    return true;
  };
  if (!scan_effects(scan_effects, loop_r, /*in_while=*/false)) return res;

  // Reject unguarded trapping div/rem paired with an error barrier (deferring
  // the barrier could expose UB on an error row). Also reject untagged loads
  // or readonly external calls when the loop mutates any alias domain.
  if (saw_any_error_barrier && saw_trapping_div_rem) return res;
  if (!written_aliases.empty() && (saw_untagged_load || saw_readonly_call)) {
    return res;
  }
  for (const uint8_t ca : chain_read_aliases) {
    if (written_aliases.contains(ca)) {
      return res;  // Chain reads run before later rows retire S2 stores.
    }
  }
  res.written_aliases = written_aliases;

  for (const uint8_t a : written_aliases) {
    if (read_aliases.contains(a)) {
      res.rmw_aliases.insert(a);
      res.has_rmw = true;
    }
  }

  // Assign stage numbers `0..K` along def-use + alias ordering edges.
  auto get_alias_of_mem = [&](SsaInstId iid) -> uint8_t {
    if (prog.insts[iid].op_count == 0U) return 0U;
    return prog.insts[prog.Operand(iid, 0)].type.alias_set;
  };

  size_t s0_vec_ops = 0;
  bool s0_has_hash = false;
  std::vector<SsaInstId> deferred_rmw_loads;
  std::vector<SsaInstId> stores_seen;
  std::unordered_map<uint8_t, uint32_t> alias_write_stage;

  // Helper computing the max operand stage across a pure/readonly `kIf`
  // subtree, and rejecting any `kIf` containing side effects/calls/barriers/
  // mutable reads (fail closed — never split stateful conditionals). When
  // `allow_stores` is true (strictly post-chain commit stage S_K with no
  // deferred errors), disjoint non-zero-alias stores are permitted and force
  // the enclosing `kIf` into S_K.
  auto inspect_if = [&](auto&& self, SsaRegionId r, bool allow_stores, bool* ok,
                        bool* has_irreg_in_if, bool* has_store_in_if,
                        std::unordered_set<uint8_t>* if_written_aliases,
                        uint32_t* max_st) -> void {
    const SsaRegion& rr = prog.regions[r];
    if (rr.loop_begin != kInvalidSsaValue) {
      if (const auto it = res.stage_of.find(rr.loop_begin);
          it != res.stage_of.end()) {
        *max_st = std::max(*max_st, it->second);
      }
    }
    for (const SsaInstId x : rr.insts) {
      const SsaInst& xi = prog.insts[x];
      const uint8_t xa = (IsLoadOp(xi.op) && xi.op_count >= 1U)
                             ? prog.insts[prog.Operand(x, 0)].type.alias_set
                             : 0U;
      if (IsStoreOp(xi.op)) {
        if (!allow_stores || xi.op_count == 0U) {
          *ok = false;
          return;
        }
        const uint8_t sa = prog.insts[prog.Operand(x, 0)].type.alias_set;
        if (sa == 0U || read_aliases.contains(sa) ||
            chain_read_aliases.contains(sa)) {
          *ok = false;
          return;
        }
        *has_store_in_if = true;
        if_written_aliases->insert(sa);
      } else if (xi.op == SsaOp::kErrorBarrier || xi.op == SsaOp::kCallBc ||
                 xi.op == SsaOp::kCallCold || xi.op == SsaOp::kCallInternal ||
                 (IsLoadOp(xi.op) && (!IsAliasReadonly(prog, xa) ||
                                      written_aliases.contains(xa)))) {
        *ok = false;
        return;
      }
      if (IsLoadOp(xi.op)) {
        const SsaMemLocality loc = ClassifyMemLocality(
            prog, x, reg.kind, res.iv, empty_carried, res.defined_inside);
        if (loc == SsaMemLocality::kIrregular ||
            loc == SsaMemLocality::kChained) {
          *has_irreg_in_if = true;
        }
      }
      for (const SsaValueId op : prog.Operands(x)) {
        if (const auto it = res.stage_of.find(op); it != res.stage_of.end()) {
          *max_st = std::max(*max_st, it->second);
        }
      }
      if (xi.op == SsaOp::kRegion) {
        const SsaRegionId sub = xi.sub_region;
        if (prog.regions[sub].kind != SsaRegionKind::kIf) {
          *ok = false;
          return;
        }
        self(self, sub, allow_stores, ok, has_irreg_in_if, has_store_in_if,
             if_written_aliases, max_st);
        if (!*ok) return;
        if (prog.regions[sub].else_region != kInvalidSsaRegion) {
          self(self, prog.regions[sub].else_region, allow_stores, ok,
               has_irreg_in_if, has_store_in_if, if_written_aliases, max_st);
          if (!*ok) return;
        }
      }
    }
  };

  bool seen_chain_while = false;
  for (size_t k = body_start; k < reg.insts.size(); ++k) {
    const SsaInstId iid = reg.insts[k];
    const SsaInst& in = prog.insts[iid];
    if (in.op == SsaOp::kYield) continue;

    // A nested `kIf` with stateful/call/barrier ops is rejected (fail closed),
    // except disjoint post-chain commit-stage stores in S_K.
    uint32_t st = 0;
    if (in.op == SsaOp::kRegion &&
        prog.regions[in.sub_region].kind == SsaRegionKind::kIf) {
      bool ok = true;
      bool if_irreg = false;
      bool if_store = false;
      std::unordered_set<uint8_t> if_written;
      const bool allow_if_stores = res.has_chained_while && seen_chain_while &&
                                   !saw_any_error_barrier &&
                                   !saw_untagged_load && !saw_readonly_call;
      inspect_if(inspect_if, in.sub_region, allow_if_stores, &ok, &if_irreg,
                 &if_store, &if_written, &st);
      if (ok && prog.regions[in.sub_region].else_region != kInvalidSsaRegion) {
        inspect_if(inspect_if, prog.regions[in.sub_region].else_region,
                   allow_if_stores, &ok, &if_irreg, &if_store, &if_written,
                   &st);
      }
      if (!ok) return res;
      if (if_irreg) {
        st += 1U;
        res.has_irregular = true;
      }
      if (if_store) {
        deferred_rmw_loads.push_back(iid);
        stores_seen.push_back(iid);
        res.written_aliases.insert(if_written.begin(), if_written.end());
      }
      res.stage_of[iid] = st;
      res.max_stage = std::max(res.max_stage, st);
      continue;
    }

    for (const SsaValueId op : prog.Operands(iid)) {
      if (const auto it = res.stage_of.find(op); it != res.stage_of.end()) {
        st = std::max(st, it->second);
      }
    }
    if (in.op == SsaOp::kRegion && iid == res.chain_while_inst) {
      const SsaRegion& wr = prog.regions[in.sub_region];
      for (const SsaValueId c : wr.carried_inits) {
        if (const auto it = res.stage_of.find(c); it != res.stage_of.end()) {
          st = std::max(st, it->second);
        }
      }
      st += 1U;
      res.has_irregular = true;
      seen_chain_while = true;
      res.stage_of[iid] = st;
      res.max_stage = std::max(res.max_stage, st);
      continue;
    }
    if (in.op == SsaOp::kRegionResult && in.op_count == 1U) {
      if (const auto it = res.stage_of.find(prog.Operand(iid, 0));
          it != res.stage_of.end()) {
        st = it->second;
      }
      res.stage_of[iid] = st;
      continue;
    }

    if (IsLoadOp(in.op)) {
      const uint8_t a = get_alias_of_mem(iid);
      const SsaMemLocality loc = ClassifyMemLocality(
          prog, iid, reg.kind, res.iv, empty_carried, res.defined_inside);
      res.locality[iid] = loc;
      if (a != 0U && res.rmw_aliases.contains(a)) {
        // Precondition 3: keep RMW load paired with its commit store in S_K.
        // Do NOT force `has_irregular` on purely sequential RMW loops.
        if (loc == SsaMemLocality::kIrregular ||
            loc == SsaMemLocality::kChained) {
          res.has_irregular = true;
        }
        if (alias_write_stage.contains(a)) {
          st = std::max(st, alias_write_stage[a]);
        }
        deferred_rmw_loads.push_back(iid);
      } else if (loc == SsaMemLocality::kIrregular ||
                 loc == SsaMemLocality::kChained) {
        st += 1U;
        res.has_irregular = true;
      } else if (a != 0U && alias_write_stage.contains(a)) {
        st = std::max(st, alias_write_stage[a]);
      }
    } else if (IsStoreOp(in.op)) {
      const uint8_t a = get_alias_of_mem(iid);
      stores_seen.push_back(iid);
      alias_write_stage[a] = std::max(alias_write_stage[a], st);
    } else if (st == 0U && !IsRaisingOp(in) && in.op != SsaOp::kPrefetch) {
      if (in.op == SsaOp::kHashInt64 || in.op == SsaOp::kHashCombine64) {
        s0_has_hash = true;
        ++s0_vec_ops;
      } else if (in.type.IsInt() &&
                 (in.op == SsaOp::kAdd || in.op == SsaOp::kSub ||
                  in.op == SsaOp::kMul || in.op == SsaOp::kAnd ||
                  in.op == SsaOp::kOr || in.op == SsaOp::kXor ||
                  in.op == SsaOp::kShl || in.op == SsaOp::kLShr)) {
        ++s0_vec_ops;
      }
    }
    res.stage_of[iid] = st;
    res.max_stage = std::max(res.max_stage, st);
  }

  // Cap stage depth for fixed-depth rings to keep L1 footprint bounded;
  // `kLoopWhile` chains always collapse into a 3-phase (S0 / chain / S2) ring.
  if (!res.has_chained_while && res.max_stage > 4U) return res;

  // Precondition 3: Ensure RMW loads and ALL stores sit in final commit stage
  // S_K (if any non-RMW store landed before S_K when `preserve_order` or
  // deferred errors or RMW exist, fail closed).
  if (res.has_irregular) {
    if (res.max_stage == 0U) {
      res.max_stage = 1U;
    }
    const uint32_t final_stage = res.max_stage;
    for (const SsaInstId rld : deferred_rmw_loads) {
      res.stage_of[rld] = final_stage;
    }
    // Loop-carried accumulators are only valid/updated in the ordered commit
    // stage S_K, so any instruction depending on a carried `kRegionArg` must
    // execute in S_K rather than reading a stale carried value in S_0..S_{K-1}.
    for (size_t k = 0; k < body_start; ++k) {
      const SsaInstId cid = reg.insts[k];
      if (prog.insts[cid].op == SsaOp::kRegionArg && prog.insts[cid].aux > 0U) {
        res.stage_of[cid] = final_stage;
      }
    }
    // Propagate final_stage upward to instructions depending on RMW loads or
    // carried loop-state args.
    for (size_t k = body_start; k < reg.insts.size(); ++k) {
      const SsaInstId iid = reg.insts[k];
      const SsaInst& in = prog.insts[iid];
      if (in.op == SsaOp::kYield) continue;
      uint32_t st = res.stage_of[iid];
      for (const SsaValueId op : prog.Operands(iid)) {
        if (const auto it = res.stage_of.find(op); it != res.stage_of.end()) {
          st = std::max(st, it->second);
        }
      }
      if (in.op == SsaOp::kRegion &&
          prog.regions[in.sub_region].kind == SsaRegionKind::kIf) {
        bool ok = true;
        bool dummy_irreg = false;
        bool dummy_store = false;
        std::unordered_set<uint8_t> dummy_written;
        inspect_if(inspect_if, in.sub_region, /*allow_stores=*/true, &ok,
                   &dummy_irreg, &dummy_store, &dummy_written, &st);
        if (prog.regions[in.sub_region].else_region != kInvalidSsaRegion) {
          inspect_if(inspect_if, prog.regions[in.sub_region].else_region,
                     /*allow_stores=*/true, &ok, &dummy_irreg, &dummy_store,
                     &dummy_written, &st);
        }
      }
      res.stage_of[iid] = st;
      res.max_stage = std::max(res.max_stage, st);
    }
    // Remove carried `kRegionArg`s from `stage_of` so they are never placed in
    // inter-stage ring buffers (they map directly to `kLoopStateMachine`'s
    // carried state in S_K).
    for (size_t k = 0; k < body_start; ++k) {
      const SsaInstId cid = reg.insts[k];
      if (prog.insts[cid].op == SsaOp::kRegionArg && prog.insts[cid].aux > 0U) {
        res.stage_of.erase(cid);
      }
    }
    const uint32_t commit_stage = res.max_stage;
    if (!res.has_chained_while && commit_stage > 4U) return res;
    for (const SsaInstId st_id : stores_seen) {
      if (res.stage_of[st_id] < commit_stage) {
        // Preconditions 3/4/5 & WAW safety: fail closed if any store would
        // execute before the ordered commit stage S_K.
        return res;
      }
    }
    // Precondition 4: if any error barrier exists in s < commit_stage,
    // ordered error retirement defers it to S_K. Fail closed if any memory,
    // call, or trapping op follows a deferred barrier in the same stage
    // (otherwise it would execute unguarded on a faulting row).
    std::unordered_set<uint32_t> barrier_stages;
    for (size_t k = body_start; k < reg.insts.size(); ++k) {
      const SsaInstId iid = reg.insts[k];
      const SsaInst& in = prog.insts[iid];
      if (in.op == SsaOp::kYield) continue;
      const uint32_t st = res.stage_of[iid];
      if (in.op == SsaOp::kErrorBarrier && st < commit_stage) {
        res.has_deferred_error = true;
        barrier_stages.insert(st);
      } else if (barrier_stages.contains(st) &&
                 (IsLoadOp(in.op) || IsStoreOp(in.op) ||
                  in.op == SsaOp::kCallBc || in.op == SsaOp::kCallCold ||
                  in.op == SsaOp::kCallInternal || IsTrappingDivRem(in.op) ||
                  in.op == SsaOp::kRegion)) {
        return res;
      }
    }
    // Also re-check whether a `kLoad` in `s < commit_stage` reads a written
    // alias domain (unsafe read-after-write or write-after-read split).
    for (size_t k = body_start; k < reg.insts.size(); ++k) {
      const SsaInstId iid = reg.insts[k];
      if (!IsLoadOp(prog.insts[iid].op)) continue;
      const uint8_t a = get_alias_of_mem(iid);
      if (a != 0U && written_aliases.contains(a) &&
          res.stage_of[iid] < commit_stage) {
        return res;
      }
    }
    // Ensure a `kPrefetch` stays in the stage of its pointer (never past the
    // load consuming it).
    for (size_t k = body_start; k < reg.insts.size(); ++k) {
      const SsaInstId iid = reg.insts[k];
      if (prog.insts[iid].op == SsaOp::kPrefetch &&
          prog.insts[iid].op_count >= 1U) {
        const SsaValueId ptr = prog.Operand(iid, 0);
        if (const auto it = res.stage_of.find(ptr); it != res.stage_of.end()) {
          res.stage_of[iid] = it->second;
        }
      }
    }
    // Check if an error barrier is inside `kIf` when there is a deferred
    // error -> already rejected above.
    // Disallow `kErrorBarrier` inside a `kLoopVec` with non-const non-scalar
    // return type (wait: only if `has_deferred_error` and return_type is
    // struct return_type2).
    if (res.has_deferred_error &&
        prog.return_type2.kind != SsaScalarKind::kVoid) {
      return res;
    }
  }

  res.has_simd_stage0 = s0_has_hash || s0_vec_ops >= 2U;
  res.eligible = true;
  return res;
}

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
        return IsAliasReadonly(prog, prog.insts[base].type.alias_set);
      }
      default:
        return false;
    }
  };

  // First, wrap standalone `kLoopVec(lanes=1)` loops that combine SIMD-able
  // stage-0 compute with irregular loads into an L1-resident sub-tile
  // `kLoopTile(B=256)` so the splitter below handles them uniformly.
  const size_t pre_tile_regions = prog.regions.size();
  for (size_t rid = 0; rid < pre_tile_regions; ++rid) {
    if (prog.regions[rid].kind == SsaRegionKind::kLoopTile ||
        prog.regions[rid].kind == SsaRegionKind::kLoopStateMachine) {
      continue;
    }
    for (size_t pos = 0; pos < prog.regions[rid].insts.size(); ++pos) {
      const SsaInstId r_inst = prog.regions[rid].insts[pos];
      if (prog.insts[r_inst].op != SsaOp::kRegion) continue;
      const SsaRegionId loop_id = prog.insts[r_inst].sub_region;
      if (prog.regions[loop_id].kind != SsaRegionKind::kLoopVec ||
          prog.regions[loop_id].lanes != 1U) {
        continue;
      }
      const L25LoopAnalysis ana = AnalyzeAutoAmacLoop(prog, loop_id);
      if (!ana.eligible || !ana.has_irregular || !ana.has_simd_stage0 ||
          ana.has_chained_while || ana.has_deferred_error) {
        continue;
      }
      // Verify the loop actually has a vectorizable prefix ending before an
      // irregular load (so tiling doesn't wrap an un-splittable loop).
      const auto& linsts = prog.regions[loop_id].insts;
      size_t bs = 0;
      while (bs < linsts.size() &&
             prog.insts[linsts[bs]].op == SsaOp::kRegionArg) {
        ++bs;
      }
      size_t sp = bs;
      size_t alu_cnt = 0;
      bool saw_h = false;
      std::unordered_set<SsaValueId> pset{ana.iv};
      for (; sp < linsts.size(); ++sp) {
        const SsaInstId iid = linsts[sp];
        const SsaInst& in = prog.insts[iid];
        if (!is_vec_op(in)) break;
        if (in.op == SsaOp::kLoadAt && prog.Operand(iid, 1) != ana.iv) break;
        bool ok = true;
        const auto ops = prog.Operands(iid);
        for (size_t oi = 0; oi < ops.size(); ++oi) {
          const SsaValueId op = ops[oi];
          if (op == ana.iv && !(in.op == SsaOp::kLoadAt && oi == 1U)) {
            ok = false;
            break;
          }
          if (ana.defined_inside.contains(op) && !pset.contains(op)) {
            ok = false;
            break;
          }
        }
        if (!ok) break;
        if (in.op == SsaOp::kHashInt64 || in.op == SsaOp::kHashCombine64) {
          saw_h = true;
        }
        if (in.op != SsaOp::kLoadAt && in.op != SsaOp::kConstInt) ++alu_cnt;
        pset.insert(iid);
      }
      if (!(saw_h || alu_cnt >= 2U) || sp >= linsts.size() - 1U) continue;
      // Only auto-tile loops whose `loop_begin` / `loop_end` are I64/U64 and
      // have <= 4 carried values.
      const SsaValueId orig_lb = prog.regions[loop_id].loop_begin;
      const SsaValueId orig_le = prog.regions[loop_id].loop_end;
      if (orig_lb == kInvalidSsaValue || orig_le == kInvalidSsaValue) continue;
      if (prog.insts[orig_lb].type != SsaType::I64() &&
          prog.insts[orig_lb].type != SsaType::U64()) {
        continue;
      }
      const std::vector<SsaValueId> orig_inits =
          prog.regions[loop_id].carried_inits;
      const std::vector<SsaType> orig_res = prog.regions[loop_id].result_types;
      if (orig_inits.size() > 4U || orig_inits.size() != orig_res.size()) {
        continue;
      }
      std::unordered_set<SsaValueId> cut_set;
      for (size_t k = sp; k < linsts.size(); ++k) {
        for (const SsaValueId op : prog.Operands(linsts[k])) {
          if (op != ana.iv && pset.contains(op)) cut_set.insert(op);
        }
      }
      if (cut_set.empty() || cut_set.size() > 4U) continue;
      const SsaType iv_ty = prog.insts[orig_lb].type;
      constexpr uint32_t kAutoTileRows = 256U;

      const auto tile_r = static_cast<SsaRegionId>(prog.regions.size());
      SsaRegion tile_reg;
      tile_reg.kind = SsaRegionKind::kLoopTile;
      tile_reg.parent = static_cast<SsaRegionId>(rid);
      tile_reg.tag = prog.regions[loop_id].tag + ".tile";
      tile_reg.lanes = 1U;
      tile_reg.tile_rows = kAutoTileRows;
      tile_reg.nuw_step = true;
      tile_reg.loop_begin = orig_lb;
      tile_reg.loop_end = orig_le;
      tile_reg.carried_inits = orig_inits;
      tile_reg.result_types = orig_res;
      prog.regions.push_back(std::move(tile_reg));

      const SsaValueId tile_iv = AppendSsaInst(
          prog, tile_r,
          SsaInst{.op = SsaOp::kRegionArg, .type = iv_ty, .aux = 0}, {});
      std::vector<SsaValueId> tile_carried;
      tile_carried.reserve(orig_inits.size());
      for (size_t c = 0; c < orig_inits.size(); ++c) {
        tile_carried.push_back(
            AppendSsaInst(prog, tile_r,
                          SsaInst{.op = SsaOp::kRegionArg,
                                  .type = orig_res[c],
                                  .aux = static_cast<uint32_t>(c + 1U)},
                          {}));
      }
      const SsaValueId c_tile =
          AppendSsaInst(prog, tile_r,
                        SsaInst{.op = SsaOp::kConstInt,
                                .type = iv_ty,
                                .imm = static_cast<int64_t>(kAutoTileRows)},
                        {});
      const SsaValueId tend_raw =
          AppendSsaInst(prog, tile_r,
                        SsaInst{.op = SsaOp::kAdd,
                                .type = iv_ty,
                                .check_mode = SsaCheckMode::kNuw},
                        std::array{tile_iv, c_tile});
      const SsaValueId tend_cmp =
          AppendSsaInst(prog, tile_r,
                        SsaInst{.op = SsaOp::kICmp,
                                .type = SsaType::Bool(1),
                                .cmp_pred = SsaCmpPred::kULt},
                        std::array{tend_raw, orig_le});
      const SsaValueId tend = AppendSsaInst(
          prog, tile_r, SsaInst{.op = SsaOp::kSelect, .type = iv_ty},
          std::array{tend_cmp, tend_raw, orig_le});

      prog.regions[loop_id].parent = tile_r;
      prog.regions[loop_id].loop_begin = tile_iv;
      prog.regions[loop_id].loop_end = tend;
      prog.regions[loop_id].carried_inits = tile_carried;
      prog.regions[tile_r].insts.push_back(r_inst);

      std::vector<SsaValueId> yvals;
      if (!orig_res.empty()) {
        yvals.push_back(r_inst);
        for (size_t c = 1; c < orig_res.size(); ++c) {
          yvals.push_back(
              AppendSsaInst(prog, tile_r,
                            SsaInst{.op = SsaOp::kRegionResult,
                                    .type = orig_res[c],
                                    .aux = static_cast<uint32_t>(c)},
                            std::array{r_inst}));
        }
      }
      (void)AppendSsaInst(prog, tile_r,
                          SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                          yvals);

      SsaInst tile_inst;
      tile_inst.op = SsaOp::kRegion;
      tile_inst.type = orig_res.empty() ? SsaType::Void() : orig_res[0];
      tile_inst.sub_region = tile_r;
      const SsaValueId tile_reg_id =
          AppendSsaInst(prog, kInvalidSsaRegion, tile_inst, {});
      SsaSubstTable wrap_subst(prog.insts.size());
      if (!orig_res.empty()) {
        wrap_subst.Bind(r_inst, tile_reg_id);
      }
      // `wrap_subst.Apply` rewrites all pre-existing external
      // `kRegionResult(r_inst, aux=c)` operands to `tile_reg_id` in place.
      wrap_subst.Apply(prog);
      // Restore inner `r_inst` inside `tile_r`'s yield operand (since
      // `wrap_subst.Apply` replaced uses of `r_inst` globally).
      if (!orig_res.empty()) {
        for (const SsaInstId tid : prog.regions[tile_r].insts) {
          const SsaInst& tin = prog.insts[tid];
          if (tin.op == SsaOp::kYield && tin.op_count > 0U) {
            prog.operand_pool[tin.op_begin] = r_inst;
          } else if (tin.op == SsaOp::kRegionResult && tin.op_count == 1U &&
                     prog.operand_pool[tin.op_begin] == tile_reg_id) {
            prog.operand_pool[tin.op_begin] = r_inst;
          }
        }
      }
      auto& pinsts = prog.regions[rid].insts;
      pinsts[pos] = tile_reg_id;
    }
  }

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

      // Stage A fail-closed precondition check before any micro-buffer split.
      const L25LoopAnalysis ana = AnalyzeAutoAmacLoop(prog, loop_id);
      if (!ana.eligible) continue;

      const std::string loop_tag = prog.regions[loop_id].tag;
      const SsaValueId lb = prog.regions[loop_id].loop_begin;
      const SsaValueId le = prog.regions[loop_id].loop_end;
      const std::vector<SsaInstId> loop_insts = prog.regions[loop_id].insts;

      // Identify the IV (`kRegionArg` with aux==0) and check for a non-empty
      // vectorizable prefix (containing `kHash*`, or >=2 ALU ops when the
      // suffix has `kIrregular` loads) followed by a stateful/random-access
      // suffix.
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
      size_t alu_count = 0;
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
        if (in.op != SsaOp::kLoadAt && in.op != SsaOp::kConstInt) {
          ++alu_count;
        }
        prefix_set.insert(iid);
      }
      const bool prefix_ok = saw_hash || (ana.has_irregular && alu_count >= 2U);
      if (!prefix_ok || split_at >= loop_insts.size() - 1U) continue;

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
      if (MaxAliasDomainId(prog) + n_cut > 255U) continue;
      std::vector<SsaValueId> scratch_ptrs;
      scratch_ptrs.reserve(n_cut);
      for (size_t c = 0; c < n_cut; ++c) {
        const auto alias_id = static_cast<uint8_t>(MaxAliasDomainId(prog) + 1U);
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
        pr.l25_mbuf_loop = true;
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
        const SsaType cut_ty = prog.insts[cut_vals[c]].type.Scalar();
        const auto ld_id = static_cast<SsaValueId>(prog.insts.size());
        SsaInst ld{.op = SsaOp::kLoadAt, .type = cut_ty, .aux = 8};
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

// L25/L26 helper: clones a structured region subtree (`kIf`/`kLoop*`/`kBlock`)
// into `new_parent` with remapped SSA values and intact `.parent`/`.loop_role`.
SsaRegionId CloneIfSubtree(LambSsaProgram& prog, SsaRegionId src_r,
                           SsaRegionId new_parent,
                           std::unordered_map<SsaValueId, SsaValueId>& vmap) {
  auto remap = [&](SsaValueId v) -> SsaValueId {
    if (v == kInvalidSsaValue) return v;
    if (const auto it = vmap.find(v); it != vmap.end()) return it->second;
    return v;
  };
  const SsaRegion src = prog.regions[src_r];
  const auto dst_r = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion dst;
  dst.kind = src.kind;
  dst.parent = new_parent;
  dst.tag = src.tag;
  dst.lanes = src.lanes;
  dst.tile_rows = src.tile_rows;
  dst.trip_hint = src.trip_hint;
  dst.amac_ring_size = src.amac_ring_size;
  dst.loop_role = src.loop_role;
  dst.disable_vec_unroll = src.disable_vec_unroll;
  dst.nuw_step = src.nuw_step;
  dst.pre_lowered_ring = src.pre_lowered_ring;
  dst.l25_amac_loop = src.l25_amac_loop;
  dst.l25_mbuf_loop = src.l25_mbuf_loop;
  dst.branch_hint = src.branch_hint;
  dst.loop_begin = remap(src.loop_begin);
  dst.loop_end = remap(src.loop_end);
  dst.loop_step = remap(src.loop_step);
  dst.carried_inits.reserve(src.carried_inits.size());
  for (const SsaValueId c : src.carried_inits) {
    dst.carried_inits.push_back(remap(c));
  }
  dst.result_types = src.result_types;
  dst.working_set_bytes_val = kInvalidSsaValue;
  dst.l3_per_core_bytes = src.l3_per_core_bytes;
  dst.amac_scratch_base = remap(src.amac_scratch_base);
  dst.amac_scratch_capacity = src.amac_scratch_capacity;
  dst.amac_scratch_alias = src.amac_scratch_alias;
  prog.regions.push_back(std::move(dst));

  const std::vector<SsaInstId> src_insts = src.insts;
  for (const SsaInstId old_id : src_insts) {
    SsaInst ni = prog.insts[old_id];
    if (ni.op == SsaOp::kRegion) {
      ni.sub_region = CloneIfSubtree(prog, ni.sub_region, dst_r, vmap);
    }
    const auto span = prog.Operands(old_id);
    std::vector<SsaValueId> nops;
    nops.reserve(span.size());
    for (const SsaValueId ov : span) nops.push_back(remap(ov));
    vmap[old_id] = AppendSsaInst(prog, dst_r, ni, nops);
  }
  if (src.kind == SsaRegionKind::kIf && src.else_region != kInvalidSsaRegion) {
    const SsaRegionId new_else =
        CloneIfSubtree(prog, src.else_region, new_parent, vmap);
    prog.regions[dst_r].else_region = new_else;
  }
  for (const SsaRegionId ss : src.sub_stages) {
    const SsaRegionId new_ss = CloneIfSubtree(prog, ss, dst_r, vmap);
    prog.regions[dst_r].sub_stages.push_back(new_ss);
  }
  return dst_r;
}

// L25 Stage C (fixed-depth K >= 1 counted pipelines): lowers a verified
// `kLoopVec(lanes=1)` into `kLoopStateMachine` with per-boundary SoA ring
// buffers, stage-boundary `kPrefetch(addr, locality=0)`, RMW write-prefetch
// separation, and ordered error retirement at S_K. When `dry_run` is true,
// performs all legality, budget, and >=1-prefetch checks with zero mutation.
bool LowerCountedLoopToAmacRing(LambSsaProgram& prog, SsaRegionId parent_r,
                                SsaInstId reg_inst_id, SsaRegionId loop_r,
                                const L25LoopAnalysis& ana,
                                size_t* fn_amac_scratch_bytes,
                                AmacScratchArena* arena, bool dry_run = false) {
  if (!ana.has_irregular || ana.has_chained_while || ana.max_stage == 0U) {
    return false;
  }
  const SsaRegion orig = prog.regions[loop_r];
  if (orig.carried_inits.size() != orig.result_types.size()) return false;
  if (orig.loop_begin == kInvalidSsaValue ||
      (prog.insts[orig.loop_begin].type != SsaType::I64() &&
       prog.insts[orig.loop_begin].type != SsaType::U64())) {
    return false;
  }
  const uint32_t K = ana.max_stage;
  const uint32_t num_stages = K + 1U;
  const std::vector<SsaInstId> orig_insts = orig.insts;

  size_t body_start = 0;
  std::vector<SsaValueId> orig_carried;
  for (; body_start < orig_insts.size(); ++body_start) {
    const SsaInst& in = prog.insts[orig_insts[body_start]];
    if (in.op != SsaOp::kRegionArg) break;
    if (in.aux > 0U) orig_carried.push_back(orig_insts[body_start]);
  }
  std::vector<SsaValueId> yield_ops;
  std::vector<std::vector<SsaInstId>> stage_insts(num_stages);
  for (size_t k = body_start; k < orig_insts.size(); ++k) {
    const SsaInstId iid = orig_insts[k];
    if (prog.insts[iid].op == SsaOp::kYield) {
      const auto ops = prog.Operands(iid);
      yield_ops.assign(ops.begin(), ops.end());
      continue;
    }
    const auto it = ana.stage_of.find(iid);
    if (it == ana.stage_of.end() || it->second >= num_stages) return false;
    stage_insts[it->second].push_back(iid);
  }
  // Compute per-boundary Live(b -> b+1) for forwarding across stages.
  std::vector<std::vector<SsaValueId>> live_out(K);
  std::vector<std::unordered_set<SsaValueId>> live_set(K);
  auto record_use = [&](SsaValueId v, uint32_t use_stage) {
    const auto it = ana.stage_of.find(v);
    if (it == ana.stage_of.end()) return;
    const uint32_t def_stage = it->second;
    for (uint32_t b = def_stage; b < use_stage && b < K; ++b) {
      if (live_set[b].insert(v).second) {
        live_out[b].push_back(v);
      }
    }
  };
  for (uint32_t s = 0; s < num_stages; ++s) {
    for (const SsaInstId iid : stage_insts[s]) {
      const SsaInst& in = prog.insts[iid];
      for (const SsaValueId op : prog.Operands(iid)) record_use(op, s);
      if (in.op == SsaOp::kRegion &&
          prog.regions[in.sub_region].kind == SsaRegionKind::kIf) {
        auto walk_if = [&](auto&& self, SsaRegionId r) -> void {
          const SsaRegion& rr = prog.regions[r];
          if (rr.loop_begin != kInvalidSsaValue) record_use(rr.loop_begin, s);
          for (const SsaInstId xi : rr.insts) {
            for (const SsaValueId op : prog.Operands(xi)) record_use(op, s);
            if (prog.insts[xi].op == SsaOp::kRegion) {
              const SsaRegionId sub = prog.insts[xi].sub_region;
              self(self, sub);
              if (prog.regions[sub].kind == SsaRegionKind::kIf &&
                  prog.regions[sub].else_region != kInvalidSsaRegion) {
                self(self, prog.regions[sub].else_region);
              }
            }
          }
        };
        walk_if(walk_if, in.sub_region);
        if (prog.regions[in.sub_region].else_region != kInvalidSsaRegion) {
          walk_if(walk_if, prog.regions[in.sub_region].else_region);
        }
      }
    }
  }
  for (const SsaValueId yv : yield_ops) record_use(yv, K);

  // Also ensure any pointer/index needed to emit a prefetch at stage `s-1`
  // is live at stage `s-1` (only emit prefetch when all address operands are
  // available in `s-1`).
  size_t max_bytes_per_slot = ana.has_deferred_error ? (1U + 8U) : 0U;
  for (uint32_t b = 0; b < K; ++b) {
    size_t bytes = ana.has_deferred_error ? 9U : 0U;
    for (const SsaValueId v : live_out[b]) {
      bytes += std::max<uint32_t>(
          ScratchElemType(prog.insts[v].type).ElemBytes(), 1U);
    }
    max_bytes_per_slot = std::max(max_bytes_per_slot, bytes);
  }
  const uint8_t R = ChooseAmacRingSize(max_bytes_per_slot, num_stages);
  const int64_t rmask_imm = static_cast<int64_t>(R - 1U);

  const bool has_bail_val = prog.return_type.kind != SsaScalarKind::kVoid;
  const bool use_arena = arena != nullptr && arena->Enabled();
  // Validate storable ring element types and alias-domain ID headroom before
  // mutating `prog`.
  size_t needed_aliases = 0U;
  for (const SsaType rt : orig.result_types) {
    if (!IsRingStorableType(rt)) return false;
  }
  for (uint32_t b = 0; b < K; ++b) {
    for (const SsaValueId v : live_out[b]) {
      if (!IsRingStorableType(prog.insts[v].type)) return false;
      if (!use_arena) ++needed_aliases;
    }
  }
  if (ana.has_deferred_error) {
    if (has_bail_val && !IsRingStorableType(prog.return_type)) return false;
    if (!use_arena) {
      needed_aliases += static_cast<size_t>(K) * (has_bail_val ? 2U : 1U);
    }
  }
  if (!use_arena && MaxAliasDomainId(prog) + needed_aliases > 255U)
    return false;
  size_t ring_scratch_bytes = 0U;
  if (use_arena) {
    AmacScratchArena dry_arena = *arena;
    for (uint32_t b = 0; b < K; ++b) {
      for (const SsaValueId v : live_out[b]) {
        if (!ReserveArenaSlice(&dry_arena, R, prog.insts[v].type, nullptr)) {
          return false;
        }
      }
    }
    if (ana.has_deferred_error) {
      for (uint32_t b = 0; b < K; ++b) {
        if (!ReserveArenaSlice(&dry_arena, R, SsaType::U8(), nullptr)) {
          return false;
        }
        if (has_bail_val &&
            !ReserveArenaSlice(&dry_arena, R, prog.return_type, nullptr)) {
          return false;
        }
      }
    }
  } else {
    for (uint32_t b = 0; b < K; ++b) {
      for (const SsaValueId v : live_out[b]) {
        if (!SafeAddScratchBytes(&ring_scratch_bytes, R, prog.insts[v].type)) {
          return false;
        }
      }
    }
    if (ana.has_deferred_error) {
      for (uint32_t b = 0; b < K; ++b) {
        if (!SafeAddScratchBytes(&ring_scratch_bytes, R, SsaType::U8())) {
          return false;
        }
        if (has_bail_val &&
            !SafeAddScratchBytes(&ring_scratch_bytes, R, prog.return_type)) {
          return false;
        }
      }
    }
    if (ring_scratch_bytes >
        kMaxAmacScratchBytesPerFunction -
            std::min(*fn_amac_scratch_bytes, kMaxAmacScratchBytesPerFunction)) {
      return false;
    }
  }

  // Collect prefetchable targets for stage `s + 1` (including irregular/RMW
  // loads inside `kIf` subtrees) before mutating `prog`, and fail closed if 0
  // prefetches would be emitted across the entire ring.
  struct CountedPrefetchTarget {
    SsaInstId load_id{kInvalidSsaValue};
    bool for_write{false};
  };
  const std::unordered_set<SsaValueId> empty_carried;
  std::vector<std::vector<CountedPrefetchTarget>> stage_pf_targets(K);
  size_t planned_prefetches = 0U;
  auto is_avail_at_stage = [&](SsaValueId v, uint32_t s) {
    if (v == kInvalidSsaValue) return false;
    if (!ana.defined_inside.contains(v) || v == ana.iv) return true;
    const auto it = ana.stage_of.find(v);
    return it != ana.stage_of.end() && it->second <= s;
  };
  for (uint32_t s = 0; s < K; ++s) {
    for (const SsaInstId sid : stage_insts[s]) {
      if (prog.insts[sid].op == SsaOp::kPrefetch) ++planned_prefetches;
    }
    auto scan_next = [&](auto&& self, SsaInstId next_id) -> void {
      const SsaInst& nin = prog.insts[next_id];
      if (nin.op == SsaOp::kRegion &&
          prog.regions[nin.sub_region].kind == SsaRegionKind::kIf) {
        const SsaRegion& ir = prog.regions[nin.sub_region];
        for (const SsaInstId xi : ir.insts) self(self, xi);
        if (ir.else_region != kInvalidSsaRegion) {
          for (const SsaInstId xi : prog.regions[ir.else_region].insts) {
            self(self, xi);
          }
        }
        return;
      }
      if (!IsLoadOp(nin.op) || nin.op_count == 0U) return;
      bool is_target = false;
      bool for_write = false;
      const uint8_t a = prog.insts[prog.Operand(next_id, 0)].type.alias_set;
      if (a != 0U && ana.rmw_aliases.contains(a)) {
        is_target = true;
        for_write = true;
      } else {
        SsaMemLocality loc = SsaMemLocality::kSequential;
        if (const auto lit = ana.locality.find(next_id);
            lit != ana.locality.end()) {
          loc = lit->second;
        } else {
          loc = ClassifyMemLocality(prog, next_id, SsaRegionKind::kLoopVec,
                                    ana.iv, empty_carried, ana.defined_inside);
        }
        if (loc == SsaMemLocality::kIrregular ||
            loc == SsaMemLocality::kChained) {
          is_target = true;
        }
      }
      if (!is_target) return;
      const SsaValueId orig_base = prog.Operand(next_id, 0);
      if (!is_avail_at_stage(orig_base, s)) return;
      if (nin.op == SsaOp::kLoad) {
        stage_pf_targets[s].push_back({next_id, for_write});
        ++planned_prefetches;
      } else if (nin.op == SsaOp::kLoadAt && nin.op_count >= 2U) {
        const SsaValueId orig_idx = prog.Operand(next_id, 1);
        if (!is_avail_at_stage(orig_idx, s)) return;
        if (!CanWidenIndexToI64(prog.insts[orig_idx].type)) return;
        stage_pf_targets[s].push_back({next_id, for_write});
        ++planned_prefetches;
      }
    };
    for (const SsaInstId next_id : stage_insts[s + 1U]) {
      scan_next(scan_next, next_id);
    }
  }
  if (planned_prefetches == 0U) return false;
  if (dry_run) return true;

  // Allocate per-boundary ring buffers (caller arena or entry stack).
  std::vector<std::unordered_map<SsaValueId, SsaValueId>> ring_ptrs(K);
  for (uint32_t b = 0; b < K; ++b) {
    for (const SsaValueId v : live_out[b]) {
      ring_ptrs[b][v] = AllocateEntryScratch(
          prog, "l1_amac", prog.insts[v].type, static_cast<uint32_t>(R), arena);
      if (ring_ptrs[b][v] == kInvalidSsaValue) return false;
    }
  }
  std::vector<SsaValueId> err_ring(K, kInvalidSsaValue);
  std::vector<SsaValueId> bail_ring(K, kInvalidSsaValue);
  if (ana.has_deferred_error) {
    for (uint32_t b = 0; b < K; ++b) {
      err_ring[b] =
          AllocateEntryScratch(prog, "l1_amac_err", SsaType::U8(), R, arena);
      if (err_ring[b] == kInvalidSsaValue) return false;
      if (has_bail_val) {
        bail_ring[b] = AllocateEntryScratch(prog, "l1_amac_bail",
                                            prog.return_type, R, arena);
        if (bail_ring[b] == kInvalidSsaValue) return false;
      }
    }
  }

  // Build `kLoopStateMachine` region replacing `loop_r`.
  const auto amac_r = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion amac_reg;
  amac_reg.kind = SsaRegionKind::kLoopStateMachine;
  amac_reg.parent = parent_r;
  amac_reg.tag = orig.tag;
  amac_reg.lanes = 1U;
  amac_reg.trip_hint = orig.trip_hint;
  amac_reg.amac_ring_size = R;
  amac_reg.loop_role = SsaLoopRole::kAmacRing;
  amac_reg.disable_vec_unroll = true;
  amac_reg.l25_amac_loop = true;
  amac_reg.nuw_step = true;
  amac_reg.loop_begin = orig.loop_begin;
  amac_reg.loop_end = orig.loop_end;
  amac_reg.carried_inits = orig.carried_inits;
  amac_reg.result_types = orig.result_types;
  prog.regions.push_back(std::move(amac_reg));

  std::vector<SsaValueId> new_carried;
  new_carried.reserve(orig.carried_inits.size());
  for (size_t c = 0; c < orig.carried_inits.size(); ++c) {
    new_carried.push_back(
        AppendSsaInst(prog, amac_r,
                      SsaInst{.op = SsaOp::kRegionArg,
                              .type = orig.result_types[c],
                              .aux = static_cast<uint32_t>(c + 1U)},
                      {}));
  }
  const SsaType iv_ty = orig.loop_begin != kInvalidSsaValue
                            ? prog.insts[orig.loop_begin].type
                            : SsaType::I64();
  std::vector<SsaRegionId> stage_rids(num_stages, kInvalidSsaRegion);
  for (uint32_t s = 0; s < num_stages; ++s) {
    const auto sr = static_cast<SsaRegionId>(prog.regions.size());
    SsaRegion sreg;
    sreg.kind = SsaRegionKind::kBlock;
    sreg.parent = amac_r;
    sreg.tag = orig.tag + ".s" + std::to_string(s);
    if (s == K) sreg.result_types = orig.result_types;
    prog.regions.push_back(std::move(sreg));
    prog.regions[amac_r].sub_stages.push_back(sr);
    stage_rids[s] = sr;
  }

  for (uint32_t s = 0; s < num_stages; ++s) {
    const SsaRegionId sr = stage_rids[s];
    const SsaValueId s_iv = AppendSsaInst(
        prog, sr, SsaInst{.op = SsaOp::kRegionArg, .type = iv_ty, .aux = 0},
        {});
    const SsaValueId c_rmask = AppendSsaInst(
        prog, sr,
        SsaInst{.op = SsaOp::kConstInt, .type = iv_ty, .imm = rmask_imm}, {});
    const SsaValueId rpos =
        AppendSsaInst(prog, sr, SsaInst{.op = SsaOp::kAnd, .type = iv_ty},
                      std::array{s_iv, c_rmask});

    std::unordered_map<SsaValueId, SsaValueId> vmap;
    vmap[ana.iv] = s_iv;
    for (size_t c = 0; c < orig_carried.size(); ++c) {
      vmap[orig_carried[c]] = new_carried[c];
    }

    SsaValueId cur_err = kInvalidSsaValue;
    SsaValueId cur_bail = kInvalidSsaValue;
    if (ana.has_deferred_error) {
      if (s == 0U) {
        cur_err = AppendSsaInst(
            prog, sr,
            SsaInst{.op = SsaOp::kConstInt, .type = SsaType::Bool(1), .imm = 0},
            {});
        if (has_bail_val) cur_bail = EmitZeroValue(prog, sr, prog.return_type);
      } else {
        cur_err =
            LoadRingSlot(prog, sr, err_ring[s - 1U], rpos, SsaType::Bool(1));
        if (has_bail_val) {
          cur_bail =
              LoadRingSlot(prog, sr, bail_ring[s - 1U], rpos, prog.return_type);
        }
      }
    }

    // Load boundary inputs from stage `s - 1`.
    if (s > 0U) {
      for (const SsaValueId v : live_out[s - 1U]) {
        vmap[v] = LoadRingSlot(prog, sr, ring_ptrs[s - 1U].at(v), rpos,
                               prog.insts[v].type);
      }
    }

    auto remap_val = [&](SsaValueId v) -> SsaValueId {
      if (v == kInvalidSsaValue) return v;
      if (const auto it = vmap.find(v); it != vmap.end()) return it->second;
      return v;
    };

    // Guard stage `s > 0` execution on `!cur_err` when errors were deferred so
    // an invalid row from an earlier stage never faults on a subsequent load.
    SsaRegionId emit_r = sr;
    SsaRegionId guard_then = kInvalidSsaRegion;
    SsaRegionId guard_else = kInvalidSsaRegion;
    std::vector<SsaValueId> guard_outs;
    std::vector<SsaType> guard_types;
    const SsaValueId in_err = cur_err;
    const SsaValueId in_bail = cur_bail;
    if (ana.has_deferred_error && s > 0U) {
      if (s == K) {
        // S_K retires in strict ascending row order: fire immediately!
        const SsaValueId dummy_bail =
            has_bail_val ? cur_bail : EmitZeroValue(prog, sr, SsaType::I64());
        (void)AppendSsaInst(prog, sr,
                            SsaInst{.op = SsaOp::kErrorBarrier,
                                    .type = SsaType::Void(),
                                    .aux = static_cast<uint32_t>(
                                        StageProgram::BarrierMode::kPerLane)},
                            std::array{cur_err, dummy_bail});
      } else {
        const SsaValueId not_err = AppendSsaInst(
            prog, sr, SsaInst{.op = SsaOp::kNot, .type = SsaType::Bool(1)},
            std::array{cur_err});
        guard_types.push_back(SsaType::Bool(1));
        if (has_bail_val) guard_types.push_back(prog.return_type);
        for (const SsaValueId v : live_out[s]) {
          guard_types.push_back(prog.insts[v].type.Scalar());
        }
        guard_then = static_cast<SsaRegionId>(prog.regions.size());
        SsaRegion gt;
        gt.kind = SsaRegionKind::kIf;
        gt.parent = sr;
        gt.tag = orig.tag + ".s" + std::to_string(s) + ".ok";
        gt.loop_begin = not_err;
        gt.result_types = guard_types;
        prog.regions.push_back(std::move(gt));
        emit_r = guard_then;
      }
    }

    // Track already-prefetched addresses in this stage to avoid duplicates.
    std::unordered_set<SsaValueId> prefetched;
    for (const SsaInstId old_id : stage_insts[s]) {
      const SsaInst old_inst = prog.insts[old_id];
      if (old_inst.op == SsaOp::kErrorBarrier) {
        const SsaValueId ec = remap_val(prog.Operand(old_id, 0));
        const SsaValueId bv = remap_val(prog.Operand(old_id, 1));
        if (ana.has_deferred_error && s < K) {
          if (has_bail_val) {
            const SsaValueId take_new = AppendSsaInst(
                prog, emit_r,
                SsaInst{.op = SsaOp::kAnd, .type = SsaType::Bool(1)},
                std::array{AppendSsaInst(prog, emit_r,
                                         SsaInst{.op = SsaOp::kNot,
                                                 .type = SsaType::Bool(1)},
                                         std::array{cur_err}),
                           ec});
            cur_bail = AppendSsaInst(
                prog, emit_r,
                SsaInst{.op = SsaOp::kSelect, .type = prog.return_type},
                std::array{take_new, bv, cur_bail});
          }
          cur_err = AppendSsaInst(
              prog, emit_r, SsaInst{.op = SsaOp::kOr, .type = SsaType::Bool(1)},
              std::array{cur_err, ec});
        } else {
          (void)AppendSsaInst(prog, emit_r, old_inst, std::array{ec, bv});
        }
        continue;
      }
      if (old_inst.op == SsaOp::kPrefetch && old_inst.op_count >= 1U) {
        const SsaValueId p = remap_val(prog.Operand(old_id, 0));
        prefetched.insert(p);
        (void)AppendSsaInst(prog, emit_r, old_inst, std::array{p});
        continue;
      }
      SsaInst ni = old_inst;
      if (old_inst.op == SsaOp::kRegion) {
        ni.sub_region = CloneIfSubtree(prog, old_inst.sub_region, emit_r, vmap);
      }
      const auto span = prog.Operands(old_id);
      std::vector<SsaValueId> nops;
      nops.reserve(span.size());
      for (const SsaValueId ov : span) nops.push_back(remap_val(ov));
      vmap[old_id] = AppendSsaInst(prog, emit_r, ni, nops);
    }

    // Emit `kPrefetch(addr, locality=0)` at the end of stage `s` for irregular
    // loads and RMW targets executed in stage `s + 1` (incl. `kIf` subtrees and
    // widened narrow integer indices).
    if (s < K) {
      for (const auto& tgt : stage_pf_targets[s]) {
        const SsaInst nin = prog.insts[tgt.load_id];
        const SsaValueId orig_base = prog.Operand(tgt.load_id, 0);
        if (ana.defined_inside.contains(orig_base) &&
            !vmap.contains(orig_base)) {
          continue;
        }
        SsaValueId addr = kInvalidSsaValue;
        if (nin.op == SsaOp::kLoad) {
          addr = remap_val(orig_base);
        } else if (nin.op == SsaOp::kLoadAt && nin.op_count >= 2U) {
          const SsaValueId orig_idx = prog.Operand(tgt.load_id, 1);
          if (ana.defined_inside.contains(orig_idx) &&
              !vmap.contains(orig_idx)) {
            continue;
          }
          const SsaValueId base_v = remap_val(orig_base);
          const SsaValueId idx_v =
              WidenIndexToI64(prog, emit_r, remap_val(orig_idx));
          if (idx_v == kInvalidSsaValue) continue;
          addr = AppendSsaInst(
              prog, emit_r,
              SsaInst{.op = SsaOp::kGep,
                      .type = prog.insts[base_v].type,
                      .flags = uint8_t{1},  // non-inbounds freeze: no poison.
                      .imm = static_cast<int64_t>(
                          std::max<uint32_t>(nin.type.ElemBytes(), 1U))},
              std::array{base_v, idx_v});
        }
        if (addr != kInvalidSsaValue && prefetched.insert(addr).second) {
          const uint32_t aux = tgt.for_write ? 1U : 0U;  // locality = 0.
          (void)AppendSsaInst(
              prog, emit_r,
              SsaInst{
                  .op = SsaOp::kPrefetch, .type = SsaType::Void(), .aux = aux},
              std::array{addr});
        }
      }
    }

    if (guard_then != kInvalidSsaRegion) {
      std::vector<SsaValueId> tyields;
      tyields.push_back(cur_err);
      if (has_bail_val) tyields.push_back(cur_bail);
      for (const SsaValueId v : live_out[s]) tyields.push_back(remap_val(v));
      (void)AppendSsaInst(prog, guard_then,
                          SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                          tyields);

      guard_else = static_cast<SsaRegionId>(prog.regions.size());
      SsaRegion ge;
      ge.kind = SsaRegionKind::kBlock;
      ge.parent = sr;
      ge.tag = orig.tag + ".s" + std::to_string(s) + ".err";
      ge.result_types = guard_types;
      prog.regions.push_back(std::move(ge));
      prog.regions[guard_then].else_region = guard_else;

      std::vector<SsaValueId> eyields;
      eyields.push_back(in_err);
      if (has_bail_val) eyields.push_back(in_bail);
      for (const SsaValueId v : live_out[s]) {
        eyields.push_back(EmitZeroValue(prog, guard_else, prog.insts[v].type));
      }
      (void)AppendSsaInst(prog, guard_else,
                          SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                          eyields);

      const SsaValueId gif = AppendSsaInst(
          prog, sr, SsaInst{.op = SsaOp::kRegion, .type = guard_types[0]}, {});
      prog.insts[gif].sub_region = guard_then;
      size_t ridx = 0;
      cur_err = gif;
      ++ridx;
      if (has_bail_val) {
        cur_bail = AppendSsaInst(prog, sr,
                                 SsaInst{.op = SsaOp::kRegionResult,
                                         .type = prog.return_type,
                                         .aux = static_cast<uint32_t>(ridx)},
                                 std::array{gif});
        ++ridx;
      }
      for (const SsaValueId v : live_out[s]) {
        vmap[v] = AppendSsaInst(prog, sr,
                                SsaInst{.op = SsaOp::kRegionResult,
                                        .type = prog.insts[v].type.Scalar(),
                                        .aux = static_cast<uint32_t>(ridx)},
                                std::array{gif});
        ++ridx;
      }
    }

    if (s < K) {
      if (ana.has_deferred_error) {
        (void)StoreRingSlot(prog, sr, err_ring[s], rpos, cur_err,
                            SsaType::Bool(1));
        if (has_bail_val) {
          (void)StoreRingSlot(prog, sr, bail_ring[s], rpos, cur_bail,
                              prog.return_type);
        }
      }
      for (const SsaValueId v : live_out[s]) {
        (void)StoreRingSlot(prog, sr, ring_ptrs[s].at(v), rpos, remap_val(v),
                            prog.insts[v].type);
      }
      (void)AppendSsaInst(
          prog, sr, SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()}, {});
    } else {
      std::vector<SsaValueId> final_y;
      final_y.reserve(yield_ops.size());
      for (const SsaValueId yv : yield_ops) final_y.push_back(remap_val(yv));
      (void)AppendSsaInst(prog, sr,
                          SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                          final_y);
    }
  }

  (void)AppendSsaInst(prog, amac_r,
                      SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                      new_carried);

  // Replace original loop `kRegion` with the new `kLoopStateMachine` `kRegion`.
  SsaInst amac_inst;
  amac_inst.op = SsaOp::kRegion;
  amac_inst.type =
      orig.result_types.empty() ? SsaType::Void() : orig.result_types[0];
  amac_inst.sub_region = amac_r;
  const SsaValueId new_reg_id =
      AppendSsaInst(prog, kInvalidSsaRegion, amac_inst, {});

  std::vector<SsaInstId> insert_seq{new_reg_id};
  SsaSubstTable subst(prog.insts.size());
  if (!orig.result_types.empty()) {
    subst.Bind(reg_inst_id, new_reg_id);
  }
  for (size_t k = 0; k < prog.insts.size(); ++k) {
    auto& in = prog.insts[k];
    if (in.op == SsaOp::kRegionResult && in.op_count == 1U &&
        prog.operand_pool[in.op_begin] == reg_inst_id) {
      prog.operand_pool[in.op_begin] = new_reg_id;
    }
  }
  subst.Apply(prog);
  auto& pinsts = prog.regions[parent_r].insts;
  const auto erase_it = std::ranges::find(pinsts, reg_inst_id);
  if (erase_it == pinsts.end()) return false;
  const auto next_it = pinsts.erase(erase_it);
  pinsts.insert(next_it, insert_seq.begin(), insert_seq.end());
  if (!use_arena) *fn_amac_scratch_bytes += ring_scratch_bytes;
  return true;
}

// L25 Stage C (variable-length `kLoopWhile` collision chains): lowers a
// counted loop containing one canonical hash/pointer-chase `kLoopWhile` into a
// pre-lowered `kLoopStateMachine` ring (`slot_state[R]`: 0=empty, 1=in-chain,
// 2=done-awaiting-ordered-retire) with prefetch on entry and re-injection on
// non-terminating hops, draining until `active_slots == 0`. When `dry_run` is
// true, verifies all preconditions (incl. >=1 prefetch) with zero mutation.
bool LowerWhileChainToAmacRing(LambSsaProgram& prog, SsaRegionId parent_r,
                               SsaInstId reg_inst_id, SsaRegionId loop_r,
                               const L25LoopAnalysis& ana,
                               size_t* fn_amac_scratch_bytes,
                               AmacScratchArena* arena, bool dry_run = false) {
  if (!ana.has_chained_while || ana.chain_while_reg == kInvalidSsaRegion) {
    return false;
  }
  const SsaRegion orig = prog.regions[loop_r];
  if (orig.carried_inits.size() != orig.result_types.size()) return false;
  if (orig.loop_begin == kInvalidSsaValue ||
      (prog.insts[orig.loop_begin].type != SsaType::I64() &&
       prog.insts[orig.loop_begin].type != SsaType::U64())) {
    return false;
  }
  const SsaRegion worig = prog.regions[ana.chain_while_reg];
  const std::vector<SsaInstId> orig_insts = orig.insts;
  const std::vector<SsaInstId> worig_insts = worig.insts;

  size_t body_start = 0;
  std::vector<SsaValueId> orig_carried;
  for (; body_start < orig_insts.size(); ++body_start) {
    const SsaInst& in = prog.insts[orig_insts[body_start]];
    if (in.op != SsaOp::kRegionArg) break;
    if (in.aux > 0U) orig_carried.push_back(orig_insts[body_start]);
  }
  std::vector<SsaValueId> w_carried;
  for (const SsaInstId wi : worig_insts) {
    if (prog.insts[wi].op != SsaOp::kRegionArg) break;
    w_carried.push_back(wi);
  }
  if (w_carried.size() != worig.carried_inits.size()) return false;

  // Partition outer loop body into S0 (before chain) and S2 (after chain).
  std::vector<SsaInstId> s0_insts;
  std::vector<SsaInstId> s2_insts;
  std::vector<SsaValueId> yield_ops;
  std::vector<SsaValueId> w_results(w_carried.size(), kInvalidSsaValue);
  if (!w_carried.empty()) w_results[0] = ana.chain_while_inst;
  bool after_while = false;
  for (size_t k = body_start; k < orig_insts.size(); ++k) {
    const SsaInstId iid = orig_insts[k];
    const SsaInst& in = prog.insts[iid];
    if (in.op == SsaOp::kYield) {
      const auto ops = prog.Operands(iid);
      yield_ops.assign(ops.begin(), ops.end());
      continue;
    }
    if (iid == ana.chain_while_inst) {
      after_while = true;
      continue;
    }
    if (in.op == SsaOp::kRegionResult && in.op_count == 1U &&
        prog.Operand(iid, 0) == ana.chain_while_inst) {
      if (in.aux < w_results.size()) w_results[in.aux] = iid;
      continue;
    }
    if (!after_while) {
      s0_insts.push_back(iid);
    } else {
      s2_insts.push_back(iid);
    }
  }
  if (!after_while) return false;

  // Reject if S0 writes a store, reads a `written_alias` (or untagged load
  // when writing), or if S0/chain reads `orig_carried` (only valid in S2).
  // Also reject any load/store/call/trapping op after a barrier in S0.
  std::unordered_set<SsaValueId> s0_set(s0_insts.begin(), s0_insts.end());
  std::unordered_set<SsaValueId> orig_carried_set(orig_carried.begin(),
                                                  orig_carried.end());
  bool s0_has_barrier = false;
  auto check_s0_region = [&](auto&& self, SsaRegionId rid) -> bool {
    const SsaRegion& rr = prog.regions[rid];
    if (rr.kind != SsaRegionKind::kIf && rr.kind != SsaRegionKind::kBlock) {
      return false;
    }
    if (rr.loop_begin != kInvalidSsaValue &&
        orig_carried_set.contains(rr.loop_begin)) {
      return false;
    }
    for (const SsaInstId ri : rr.insts) {
      const SsaInst& rin = prog.insts[ri];
      if (IsStoreOp(rin.op) || rin.op == SsaOp::kErrorBarrier) return false;
      if (IsLoadOp(rin.op) && rin.op_count >= 1U) {
        const uint8_t a = prog.insts[prog.Operand(ri, 0)].type.alias_set;
        if (!ana.written_aliases.empty() &&
            (a == 0U || ana.written_aliases.contains(a))) {
          return false;
        }
      }
      for (const SsaValueId op : prog.Operands(ri)) {
        if (orig_carried_set.contains(op)) return false;
      }
      if (rin.op == SsaOp::kRegion && !self(self, rin.sub_region)) {
        return false;
      }
    }
    if (rr.else_region != kInvalidSsaRegion && !self(self, rr.else_region)) {
      return false;
    }
    return true;
  };
  for (const SsaInstId iid : s0_insts) {
    const SsaInst& in = prog.insts[iid];
    if (IsStoreOp(in.op)) return false;
    if (in.op == SsaOp::kErrorBarrier) {
      s0_has_barrier = true;
    } else if (s0_has_barrier &&
               (IsLoadOp(in.op) || IsStoreOp(in.op) ||
                in.op == SsaOp::kCallBc || in.op == SsaOp::kCallCold ||
                in.op == SsaOp::kCallInternal || IsTrappingDivRem(in.op) ||
                in.op == SsaOp::kRegion)) {
      return false;
    }
    if (IsLoadOp(in.op) && in.op_count >= 1U) {
      const uint8_t a = prog.insts[prog.Operand(iid, 0)].type.alias_set;
      if (!ana.written_aliases.empty() &&
          (a == 0U || ana.written_aliases.contains(a))) {
        return false;
      }
    }
    for (const SsaValueId op : prog.Operands(iid)) {
      if (orig_carried_set.contains(op)) return false;
    }
    if (in.op == SsaOp::kRegion &&
        !check_s0_region(check_s0_region, in.sub_region)) {
      return false;
    }
  }
  auto walk_if_values = [&](SsaInstId iid, auto&& visit) -> bool {
    if (prog.insts[iid].op != SsaOp::kRegion) return true;
    const SsaRegionId root_sub = prog.insts[iid].sub_region;
    if (prog.regions[root_sub].kind != SsaRegionKind::kIf) return true;
    auto rec = [&](auto&& self, SsaRegionId r) -> bool {
      const auto& rr = prog.regions[r];
      if (rr.loop_begin != kInvalidSsaValue && !visit(rr.loop_begin)) {
        return false;
      }
      for (const SsaInstId xi : rr.insts) {
        for (const SsaValueId op : prog.Operands(xi)) {
          if (!visit(op)) return false;
        }
        if (prog.insts[xi].op == SsaOp::kRegion) {
          const SsaRegionId sub = prog.insts[xi].sub_region;
          if (!self(self, sub)) return false;
          if (prog.regions[sub].kind == SsaRegionKind::kIf &&
              prog.regions[sub].else_region != kInvalidSsaRegion &&
              !self(self, prog.regions[sub].else_region)) {
            return false;
          }
        }
      }
      return true;
    };
    if (!rec(rec, root_sub)) return false;
    if (prog.regions[root_sub].else_region != kInvalidSsaRegion &&
        !rec(rec, prog.regions[root_sub].else_region)) {
      return false;
    }
    return true;
  };
  auto uses_orig_carried = [&](SsaValueId v) {
    return orig_carried_set.contains(v);
  };
  bool chain_uses_iv = false;
  auto scan_chain_refs = [&](SsaValueId v) -> bool {
    if (uses_orig_carried(v)) return false;
    if (v == ana.iv) chain_uses_iv = true;
    return true;
  };
  for (const SsaValueId c : worig.carried_inits) {
    if (uses_orig_carried(c)) return false;
  }
  for (const SsaInstId iid : ana.chain_pre_insts) {
    for (const SsaValueId op : prog.Operands(iid)) {
      if (!scan_chain_refs(op)) return false;
    }
    if (!walk_if_values(iid, scan_chain_refs)) return false;
  }
  if (!scan_chain_refs(ana.chain_break_cond)) return false;
  for (const SsaValueId yv : ana.chain_break_yields) {
    if (!scan_chain_refs(yv)) return false;
  }
  for (const SsaInstId iid : ana.chain_post_insts) {
    for (const SsaValueId op : prog.Operands(iid)) {
      if (!scan_chain_refs(op)) return false;
    }
    if (!walk_if_values(iid, scan_chain_refs)) return false;
  }
  for (const SsaValueId yv : ana.chain_next_yields) {
    if (!scan_chain_refs(yv)) return false;
  }

  // Compute S0 values live into chain (`worig`) or S2.
  std::vector<SsaValueId> s0_live;
  std::unordered_set<SsaValueId> s0_live_set;
  auto mark_s0 = [&](SsaValueId v) {
    if (s0_set.contains(v) && s0_live_set.insert(v).second) {
      s0_live.push_back(v);
    }
  };
  auto mark_s0_ok = [&](SsaValueId v) -> bool {
    mark_s0(v);
    return true;
  };
  for (const SsaValueId c : worig.carried_inits) mark_s0(c);
  for (const SsaInstId iid : ana.chain_pre_insts) {
    for (const SsaValueId op : prog.Operands(iid)) mark_s0(op);
    (void)walk_if_values(iid, mark_s0_ok);
  }
  mark_s0(ana.chain_break_cond);
  for (const SsaValueId yv : ana.chain_break_yields) mark_s0(yv);
  for (const SsaInstId iid : ana.chain_post_insts) {
    for (const SsaValueId op : prog.Operands(iid)) mark_s0(op);
    (void)walk_if_values(iid, mark_s0_ok);
  }
  for (const SsaValueId yv : ana.chain_next_yields) mark_s0(yv);
  for (const SsaInstId iid : s2_insts) {
    for (const SsaValueId op : prog.Operands(iid)) mark_s0(op);
    (void)walk_if_values(iid, mark_s0_ok);
  }
  for (const SsaValueId yv : yield_ops) mark_s0(yv);

  // Locate the first `kChained` load in `chain_pre_insts` (or inside a
  // single-level `kIf` guard such as `if (cur != nil)`) for prefetching.
  SsaInstId chain_pf_load = kInvalidSsaValue;
  SsaValueId chain_pf_guard_cond = kInvalidSsaValue;
  bool chain_pf_guard_negate = false;
  std::unordered_set<SsaInstId> chain_pf_scope_set;
  std::unordered_set<SsaValueId> w_defs;
  std::unordered_set<SsaValueId> w_carried_set(w_carried.begin(),
                                               w_carried.end());
  CollectRegionDefs(prog, ana.chain_while_reg, w_defs);
  for (const SsaInstId iid : ana.chain_pre_insts) {
    if (IsLoadOp(prog.insts[iid].op) &&
        ClassifyMemLocality(prog, iid, SsaRegionKind::kLoopWhile,
                            kInvalidSsaValue, w_carried_set,
                            w_defs) == SsaMemLocality::kChained) {
      chain_pf_load = iid;
      break;
    }
  }
  if (chain_pf_load == kInvalidSsaValue) {
    auto find_in_branch = [&](SsaRegionId br, SsaValueId cond, bool negate) {
      const auto& binsts = prog.regions[br].insts;
      for (size_t idx = 0; idx < binsts.size(); ++idx) {
        const SsaInstId xi = binsts[idx];
        if (IsLoadOp(prog.insts[xi].op) &&
            ClassifyMemLocality(prog, xi, SsaRegionKind::kLoopWhile,
                                kInvalidSsaValue, w_carried_set,
                                w_defs) == SsaMemLocality::kChained) {
          chain_pf_load = xi;
          chain_pf_guard_cond = cond;
          chain_pf_guard_negate = negate;
          chain_pf_scope_set.insert(
              binsts.begin(), binsts.begin() + static_cast<ptrdiff_t>(idx));
          return true;
        }
      }
      return false;
    };
    for (const SsaInstId iid : ana.chain_pre_insts) {
      if (prog.insts[iid].op != SsaOp::kRegion) continue;
      const SsaRegion& sr = prog.regions[prog.insts[iid].sub_region];
      if (sr.kind != SsaRegionKind::kIf) continue;
      if (find_in_branch(prog.insts[iid].sub_region, sr.loop_begin, false)) {
        break;
      }
      if (sr.else_region != kInvalidSsaRegion &&
          find_in_branch(sr.else_region, sr.loop_begin, true)) {
        break;
      }
    }
  }

  const bool has_bail_val = prog.return_type.kind != SsaScalarKind::kVoid;
  const bool track_err = ana.has_deferred_error || s0_has_barrier;
  // Validate ring storable types and alias-domain ID headroom before mutating.
  for (const SsaType rt : orig.result_types) {
    if (!IsRingStorableType(rt)) return false;
  }
  if (track_err && has_bail_val && !IsRingStorableType(prog.return_type)) {
    return false;
  }
  for (const SsaValueId v : s0_live) {
    if (!IsRingStorableType(prog.insts[v].type)) return false;
  }
  for (const SsaValueId c : w_carried) {
    if (!IsRingStorableType(prog.insts[c].type)) return false;
  }
  const bool use_arena = arena != nullptr && arena->Enabled();
  const size_t needed_aliases = 2U +
                                (track_err ? (has_bail_val ? 2U : 1U) : 0U) +
                                s0_live.size() + 2U * w_carried.size();
  if (!use_arena && MaxAliasDomainId(prog) + needed_aliases > 255U)
    return false;
  size_t slot_bytes = 1U + 8U + (track_err ? (has_bail_val ? 9U : 1U) : 0U);
  for (const SsaValueId v : s0_live) {
    slot_bytes +=
        std::max<uint32_t>(ScratchElemType(prog.insts[v].type).ElemBytes(), 1U);
  }
  for (const SsaValueId c : w_carried) {
    slot_bytes +=
        std::max<uint32_t>(ScratchElemType(prog.insts[c].type).ElemBytes(), 1U);
    slot_bytes +=
        std::max<uint32_t>(ScratchElemType(prog.insts[c].type).ElemBytes(), 1U);
  }
  const uint8_t R = ChooseAmacRingSize(slot_bytes, 3U);
  const SsaType row_ty = orig.loop_begin != kInvalidSsaValue
                             ? prog.insts[orig.loop_begin].type
                             : SsaType::I64();
  size_t ring_scratch_bytes = 0U;
  if (use_arena) {
    AmacScratchArena dry_arena = *arena;
    if (!ReserveArenaSlice(&dry_arena, R, SsaType::U8(), nullptr) ||
        !ReserveArenaSlice(&dry_arena, R, row_ty, nullptr)) {
      return false;
    }
    if (track_err) {
      if (!ReserveArenaSlice(&dry_arena, R, SsaType::U8(), nullptr)) {
        return false;
      }
      if (has_bail_val &&
          !ReserveArenaSlice(&dry_arena, R, prog.return_type, nullptr)) {
        return false;
      }
    }
    for (const SsaValueId v : s0_live) {
      if (!ReserveArenaSlice(&dry_arena, R, prog.insts[v].type, nullptr)) {
        return false;
      }
    }
    for (const SsaValueId c : w_carried) {
      const SsaType ct = prog.insts[c].type;
      if (!ReserveArenaSlice(&dry_arena, R, ct, nullptr) ||
          !ReserveArenaSlice(&dry_arena, R, ct, nullptr)) {
        return false;
      }
    }
  } else {
    if (!SafeAddScratchBytes(&ring_scratch_bytes, R, SsaType::U8()) ||
        !SafeAddScratchBytes(&ring_scratch_bytes, R, row_ty)) {
      return false;
    }
    if (track_err) {
      if (!SafeAddScratchBytes(&ring_scratch_bytes, R, SsaType::U8())) {
        return false;
      }
      if (has_bail_val &&
          !SafeAddScratchBytes(&ring_scratch_bytes, R, prog.return_type)) {
        return false;
      }
    }
    for (const SsaValueId v : s0_live) {
      if (!SafeAddScratchBytes(&ring_scratch_bytes, R, prog.insts[v].type)) {
        return false;
      }
    }
    for (const SsaValueId c : w_carried) {
      const SsaType ct = prog.insts[c].type;
      if (!SafeAddScratchBytes(&ring_scratch_bytes, R, ct) ||
          !SafeAddScratchBytes(&ring_scratch_bytes, R, ct)) {
        return false;
      }
    }
    if (ring_scratch_bytes >
        kMaxAmacScratchBytesPerFunction -
            std::min(*fn_amac_scratch_bytes, kMaxAmacScratchBytesPerFunction)) {
      return false;
    }
  }

  std::unordered_set<SsaInstId> chain_pre_set(ana.chain_pre_insts.begin(),
                                              ana.chain_pre_insts.end());
  auto can_materialize_pf = [&](auto&& self, SsaValueId v,
                                const std::unordered_set<SsaValueId>& avail,
                                const std::unordered_set<SsaInstId>& allowed,
                                std::unordered_set<SsaValueId>& active,
                                std::unordered_set<SsaValueId>& ok_memo,
                                uint32_t depth) -> bool {
    if (depth > 8U) return false;
    if (avail.contains(v) || !w_defs.contains(v) || ok_memo.contains(v)) {
      return true;
    }
    if (!allowed.contains(v) || !active.insert(v).second) return false;
    const SsaInst& in = prog.insts[v];
    if (!IsPurePrefetchIndexOp(in.op)) {
      active.erase(v);
      return false;
    }
    for (const SsaValueId op : prog.Operands(v)) {
      if (!self(self, op, avail, allowed, active, ok_memo, depth + 1U)) {
        active.erase(v);
        return false;
      }
    }
    active.erase(v);
    ok_memo.insert(v);
    return true;
  };
  std::unordered_set<SsaInstId> chain_pf_allowed = chain_pre_set;
  chain_pf_allowed.insert(chain_pf_scope_set.begin(), chain_pf_scope_set.end());
  auto can_emit_chain_pf =
      [&](const std::unordered_set<SsaValueId>& avail) -> bool {
    if (chain_pf_load == kInvalidSsaValue) return false;
    if (chain_pf_guard_cond != kInvalidSsaValue) {
      std::unordered_set<SsaValueId> gactive;
      std::unordered_set<SsaValueId> gok_memo;
      if (!can_materialize_pf(can_materialize_pf, chain_pf_guard_cond, avail,
                              chain_pre_set, gactive, gok_memo, 0U)) {
        return false;
      }
    }
    const SsaInst& pf_in = prog.insts[chain_pf_load];
    if (pf_in.op_count == 0U) return false;
    const SsaValueId obase = prog.Operand(chain_pf_load, 0);
    if (w_defs.contains(obase) && !avail.contains(obase)) return false;
    if (pf_in.op == SsaOp::kLoad) return true;
    if (pf_in.op == SsaOp::kLoadAt && pf_in.op_count >= 2U) {
      const SsaValueId oidx = prog.Operand(chain_pf_load, 1);
      if (!CanWidenIndexToI64(prog.insts[oidx].type)) return false;
      std::unordered_set<SsaValueId> active;
      std::unordered_set<SsaValueId> ok_memo;
      return can_materialize_pf(can_materialize_pf, oidx, avail,
                                chain_pf_allowed, active, ok_memo, 0U);
    }
    return false;
  };
  std::unordered_set<SsaValueId> refill_avail = s0_set;
  refill_avail.insert(ana.iv);
  refill_avail.insert(w_carried_set.begin(), w_carried_set.end());
  std::unordered_set<SsaValueId> reinj_avail = s0_live_set;
  if (chain_uses_iv) reinj_avail.insert(ana.iv);
  reinj_avail.insert(w_carried_set.begin(), w_carried_set.end());
  if (!can_emit_chain_pf(refill_avail) && !can_emit_chain_pf(reinj_avail)) {
    return false;
  }
  if (dry_run) return true;

  const SsaValueId slot_state =
      AllocateEntryScratch(prog, "l1_amac_st", SsaType::U8(), R, arena);
  const SsaValueId slot_row =
      AllocateEntryScratch(prog, "l1_amac_row", row_ty, R, arena);
  if (slot_state == kInvalidSsaValue || slot_row == kInvalidSsaValue) {
    return false;
  }
  SsaValueId slot_err = kInvalidSsaValue;
  SsaValueId slot_bail = kInvalidSsaValue;
  if (track_err) {
    slot_err =
        AllocateEntryScratch(prog, "l1_amac_err", SsaType::U8(), R, arena);
    if (slot_err == kInvalidSsaValue) return false;
    if (has_bail_val) {
      slot_bail = AllocateEntryScratch(prog, "l1_amac_bail", prog.return_type,
                                       R, arena);
      if (slot_bail == kInvalidSsaValue) return false;
    }
  }
  std::unordered_map<SsaValueId, SsaValueId> s0_rings;
  for (const SsaValueId v : s0_live) {
    s0_rings[v] =
        AllocateEntryScratch(prog, "l1_amac_s0", prog.insts[v].type, R, arena);
    if (s0_rings[v] == kInvalidSsaValue) return false;
  }
  std::vector<SsaValueId> c_rings(w_carried.size());
  std::vector<SsaValueId> y_rings(w_carried.size());
  for (size_t j = 0; j < w_carried.size(); ++j) {
    const SsaType ct = prog.insts[w_carried[j]].type;
    c_rings[j] = AllocateEntryScratch(prog, "l1_amac_c", ct, R, arena);
    y_rings[j] = AllocateEntryScratch(prog, "l1_amac_y", ct, R, arena);
    if (c_rings[j] == kInvalidSsaValue || y_rings[j] == kInvalidSsaValue) {
      return false;
    }
  }

  const SsaType iv_ty = orig.loop_begin != kInvalidSsaValue
                            ? prog.insts[orig.loop_begin].type
                            : SsaType::I64();
  const auto amac_r = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion amac_reg;
  amac_reg.kind = SsaRegionKind::kLoopStateMachine;
  amac_reg.parent = parent_r;
  amac_reg.tag = orig.tag;
  amac_reg.lanes = 1U;
  amac_reg.trip_hint = orig.trip_hint;
  amac_reg.amac_ring_size = R;
  amac_reg.loop_role = SsaLoopRole::kAmacRing;
  amac_reg.pre_lowered_ring = true;
  amac_reg.disable_vec_unroll = true;
  amac_reg.l25_amac_loop = true;
  amac_reg.nuw_step = true;
  amac_reg.loop_begin = orig.loop_begin;
  amac_reg.loop_end = orig.loop_end;
  amac_reg.carried_inits = orig.carried_inits;
  amac_reg.result_types = orig.result_types;
  prog.regions.push_back(std::move(amac_reg));

  std::vector<SsaValueId> amac_carried;
  amac_carried.reserve(orig.carried_inits.size());
  for (size_t c = 0; c < orig.carried_inits.size(); ++c) {
    amac_carried.push_back(
        AppendSsaInst(prog, amac_r,
                      SsaInst{.op = SsaOp::kRegionArg,
                              .type = orig.result_types[c],
                              .aux = static_cast<uint32_t>(c + 1U)},
                      {}));
  }

  const SsaValueId c_zero_iv = AppendSsaInst(
      prog, amac_r, SsaInst{.op = SsaOp::kConstInt, .type = iv_ty, .imm = 0},
      {});
  const SsaValueId c_one_iv = AppendSsaInst(
      prog, amac_r, SsaInst{.op = SsaOp::kConstInt, .type = iv_ty, .imm = 1},
      {});
  const SsaValueId c_ring = AppendSsaInst(
      prog, amac_r, SsaInst{.op = SsaOp::kConstInt, .type = iv_ty, .imm = R},
      {});
  const SsaValueId c_rmask = AppendSsaInst(
      prog, amac_r,
      SsaInst{.op = SsaOp::kConstInt, .type = iv_ty, .imm = R - 1}, {});
  const SsaValueId c_st0 = AppendSsaInst(
      prog, amac_r,
      SsaInst{.op = SsaOp::kConstInt, .type = SsaType::U8(), .imm = 0}, {});
  const SsaValueId c_st1 = AppendSsaInst(
      prog, amac_r,
      SsaInst{.op = SsaOp::kConstInt, .type = SsaType::U8(), .imm = 1}, {});
  const SsaValueId c_st2 = AppendSsaInst(
      prog, amac_r,
      SsaInst{.op = SsaOp::kConstInt, .type = SsaType::U8(), .imm = 2}, {});

  // Zero-initialize `slot_state[0]` and `slot_row[0]` directly in `.am.go`
  // (keeps the entry guard block non-empty so SimplifyCFG preserves `.am.go`
  // and avoids reading uninitialized `slot_row` poison), then `[1..R)`.
  (void)AppendSsaInst(
      prog, amac_r,
      SsaInst{.op = SsaOp::kStoreAt, .type = SsaType::Void(), .aux = 1},
      std::array{slot_state, c_zero_iv, c_st0});
  (void)StoreRingSlot(prog, amac_r, slot_row, c_zero_iv, c_zero_iv, iv_ty);
  {
    const auto init_r = static_cast<SsaRegionId>(prog.regions.size());
    SsaRegion ir;
    ir.kind = SsaRegionKind::kLoopVec;
    ir.parent = amac_r;
    ir.tag = orig.tag + ".am.init";
    ir.lanes = 1U;
    ir.loop_role = SsaLoopRole::kTinyConstTrip;
    ir.loop_begin = c_one_iv;
    ir.loop_end = c_ring;
    prog.regions.push_back(std::move(ir));
    const SsaValueId iiv = AppendSsaInst(
        prog, init_r, SsaInst{.op = SsaOp::kRegionArg, .type = iv_ty, .aux = 0},
        {});
    (void)AppendSsaInst(
        prog, init_r,
        SsaInst{.op = SsaOp::kStoreAt, .type = SsaType::Void(), .aux = 1},
        std::array{slot_state, iiv, c_st0});
    (void)StoreRingSlot(prog, init_r, slot_row, iiv, c_zero_iv, iv_ty);
    (void)AppendSsaInst(prog, init_r,
                        SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                        {});
    SsaInst ri{.op = SsaOp::kRegion, .type = SsaType::Void()};
    ri.sub_region = init_r;
    (void)AppendSsaInst(prog, amac_r, ri, {});
  }

  // Build ring state-machine `kLoopWhile`:
  // carried = [next_row, retire_row, active, scan_idx, user_carried...]
  std::vector<SsaValueId> w_inits{orig.loop_begin, orig.loop_begin, c_zero_iv,
                                  c_zero_iv};
  w_inits.insert(w_inits.end(), amac_carried.begin(), amac_carried.end());
  std::vector<SsaType> w_types;
  w_types.reserve(w_inits.size());
  for (const SsaValueId wi : w_inits) w_types.push_back(prog.insts[wi].type);

  const auto ring_r = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion rr;
  rr.kind = SsaRegionKind::kLoopWhile;
  rr.parent = amac_r;
  rr.tag = orig.tag + ".am.ring";
  rr.loop_role = SsaLoopRole::kAmacRing;
  rr.disable_vec_unroll = true;
  rr.l25_amac_loop = true;
  rr.carried_inits = w_inits;
  rr.result_types = w_types;
  prog.regions.push_back(std::move(rr));

  std::vector<SsaValueId> rw;
  rw.reserve(w_inits.size());
  for (size_t k = 0; k < w_inits.size(); ++k) {
    rw.push_back(AppendSsaInst(prog, ring_r,
                               SsaInst{.op = SsaOp::kRegionArg,
                                       .type = w_types[k],
                                       .aux = static_cast<uint32_t>(k + 1U)},
                               {}));
  }
  const SsaValueId next_row = rw[0];
  const SsaValueId retire_row = rw[1];
  const SsaValueId active = rw[2];
  const SsaValueId scan_idx = rw[3];

  // Drain exit: `next_row >= end && active == 0`.
  const SsaValueId no_more_in =
      AppendSsaInst(prog, ring_r,
                    SsaInst{.op = SsaOp::kICmp,
                            .type = SsaType::Bool(1),
                            .cmp_pred = SsaCmpPred::kUGe},
                    std::array{next_row, orig.loop_end});
  const SsaValueId no_active =
      AppendSsaInst(prog, ring_r,
                    SsaInst{.op = SsaOp::kICmp,
                            .type = SsaType::Bool(1),
                            .cmp_pred = SsaCmpPred::kEq},
                    std::array{active, c_zero_iv});
  const SsaValueId done_all = AppendSsaInst(
      prog, ring_r, SsaInst{.op = SsaOp::kAnd, .type = SsaType::Bool(1)},
      std::array{no_more_in, no_active});
  {
    std::vector<SsaValueId> bops{done_all};
    bops.insert(bops.end(), rw.begin(), rw.end());
    (void)AppendSsaInst(prog, ring_r,
                        SsaInst{.op = SsaOp::kBreakIf, .type = SsaType::Void()},
                        bops);
  }

  auto emit_chain_prefetch = [&](SsaRegionId dst_r,
                                 const std::unordered_map<SsaValueId,
                                                          SsaValueId>& map_c) {
    if (chain_pf_load == kInvalidSsaValue) return;
    const SsaInst pf_in = prog.insts[chain_pf_load];
    if (pf_in.op_count == 0U) return;
    const SsaValueId obase = prog.Operand(chain_pf_load, 0);
    if (w_defs.contains(obase) && !map_c.contains(obase)) return;
    const auto resolve_base = [&]() -> SsaValueId {
      if (const auto it = map_c.find(obase); it != map_c.end()) {
        return it->second;
      }
      return obase;
    };
    std::unordered_map<SsaValueId, SsaValueId> mat_cache;
    std::unordered_set<SsaValueId> mat_active;
    auto materialize_pf = [&](auto&& self, SsaRegionId emit_r,
                              const std::unordered_set<SsaInstId>& allowed,
                              SsaValueId v, uint32_t depth) -> SsaValueId {
      if (depth > 8U) return kInvalidSsaValue;
      if (const auto cit = mat_cache.find(v); cit != mat_cache.end()) {
        return cit->second;
      }
      if (const auto mit = map_c.find(v); mit != map_c.end()) {
        return mit->second;
      }
      if (!w_defs.contains(v)) return v;
      if (!allowed.contains(v) || !mat_active.insert(v).second) {
        return kInvalidSsaValue;
      }
      const SsaInst old_in = prog.insts[v];
      if (!IsPurePrefetchIndexOp(old_in.op)) {
        mat_active.erase(v);
        return kInvalidSsaValue;
      }
      const auto span = prog.Operands(v);
      const std::vector<SsaValueId> orig_ops(span.begin(), span.end());
      std::vector<SsaValueId> nops;
      nops.reserve(orig_ops.size());
      for (const SsaValueId ov : orig_ops) {
        const SsaValueId mv = self(self, emit_r, allowed, ov, depth + 1U);
        if (mv == kInvalidSsaValue) {
          mat_active.erase(v);
          return kInvalidSsaValue;
        }
        nops.push_back(mv);
      }
      mat_active.erase(v);
      SsaInst ni = old_in;
      ni.check_mode = SsaCheckMode::kWrap;
      const SsaValueId nid = AppendSsaInst(prog, emit_r, ni, nops);
      mat_cache[v] = nid;
      return nid;
    };
    const SsaValueId base_v = resolve_base();
    auto emit_pf_into = [&](SsaRegionId emit_r) {
      if (pf_in.op == SsaOp::kLoadAt && pf_in.op_count >= 2U) {
        const SsaValueId oidx = prog.Operand(chain_pf_load, 1);
        if (!CanWidenIndexToI64(prog.insts[oidx].type)) return;
        const SsaValueId mat_idx =
            materialize_pf(materialize_pf, emit_r, chain_pf_allowed, oidx, 0U);
        if (mat_idx == kInvalidSsaValue) return;
        const SsaValueId idx_v = WidenIndexToI64(prog, emit_r, mat_idx);
        if (idx_v == kInvalidSsaValue) return;
        const SsaValueId addr = AppendSsaInst(
            prog, emit_r,
            SsaInst{.op = SsaOp::kGep,
                    .type = prog.insts[base_v].type,
                    .flags = uint8_t{1},  // non-inbounds freeze: no poison.
                    .imm = static_cast<int64_t>(
                        std::max<uint32_t>(pf_in.type.ElemBytes(), 1U))},
            std::array{base_v, idx_v});
        (void)AppendSsaInst(
            prog, emit_r,
            SsaInst{.op = SsaOp::kPrefetch, .type = SsaType::Void(), .aux = 0},
            std::array{addr});
      } else if (pf_in.op == SsaOp::kLoad) {
        (void)AppendSsaInst(
            prog, emit_r,
            SsaInst{.op = SsaOp::kPrefetch, .type = SsaType::Void(), .aux = 0},
            std::array{base_v});
      }
    };
    if (chain_pf_guard_cond != kInvalidSsaValue) {
      SsaValueId gcond = materialize_pf(materialize_pf, dst_r, chain_pre_set,
                                        chain_pf_guard_cond, 0U);
      if (gcond == kInvalidSsaValue) return;
      if (chain_pf_guard_negate) {
        gcond = AppendSsaInst(
            prog, dst_r, SsaInst{.op = SsaOp::kNot, .type = SsaType::Bool(1)},
            std::array{gcond});
      }
      const auto pf_then = static_cast<SsaRegionId>(prog.regions.size());
      SsaRegion pfr;
      pfr.kind = SsaRegionKind::kIf;
      pfr.parent = dst_r;
      pfr.tag = orig.tag + ".am.pf";
      pfr.loop_begin = gcond;
      prog.regions.push_back(std::move(pfr));
      emit_pf_into(pf_then);
      (void)AppendSsaInst(prog, pf_then,
                          SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                          {});
      SsaInst pfi{.op = SsaOp::kRegion, .type = SsaType::Void()};
      pfi.sub_region = pf_then;
      (void)AppendSsaInst(prog, dst_r, pfi, {});
    } else {
      emit_pf_into(dst_r);
    }
  };

  const SsaValueId st_cur = AppendSsaInst(
      prog, ring_r,
      SsaInst{.op = SsaOp::kLoadAt, .type = SsaType::U8(), .aux = 1},
      std::array{slot_state, scan_idx});
  const SsaValueId is_empty =
      AppendSsaInst(prog, ring_r,
                    SsaInst{.op = SsaOp::kICmp,
                            .type = SsaType::Bool(1),
                            .cmp_pred = SsaCmpPred::kEq},
                    std::array{st_cur, c_st0});
  const SsaValueId has_more =
      AppendSsaInst(prog, ring_r,
                    SsaInst{.op = SsaOp::kICmp,
                            .type = SsaType::Bool(1),
                            .cmp_pred = SsaCmpPred::kULt},
                    std::array{next_row, orig.loop_end});
  const SsaValueId can_refill = AppendSsaInst(
      prog, ring_r, SsaInst{.op = SsaOp::kAnd, .type = SsaType::Bool(1)},
      std::array{is_empty, has_more});

  // Branch 1: Refill (`st == 0 && next_row < end`) vs Advance (`st == 1`).
  const std::array<SsaType, 2> ref_res_tys{iv_ty, iv_ty};
  const auto refill_then = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion rft;
  rft.kind = SsaRegionKind::kIf;
  rft.parent = ring_r;
  rft.tag = orig.tag + ".am.fill";
  rft.loop_begin = can_refill;
  rft.result_types.assign(ref_res_tys.begin(), ref_res_tys.end());
  prog.regions.push_back(std::move(rft));
  {
    std::unordered_map<SsaValueId, SsaValueId> s0_map;
    s0_map[ana.iv] = next_row;
    SsaValueId cur_err = AppendSsaInst(
        prog, refill_then,
        SsaInst{.op = SsaOp::kConstInt, .type = SsaType::Bool(1), .imm = 0},
        {});
    SsaValueId cur_bail =
        has_bail_val ? EmitZeroValue(prog, refill_then, prog.return_type)
                     : kInvalidSsaValue;
    for (const SsaInstId old_id : s0_insts) {
      const SsaInst old_inst = prog.insts[old_id];
      auto rm = [&](SsaValueId v) -> SsaValueId {
        if (const auto it = s0_map.find(v); it != s0_map.end())
          return it->second;
        return v;
      };
      if (old_inst.op == SsaOp::kErrorBarrier) {
        const SsaValueId ec = rm(prog.Operand(old_id, 0));
        const SsaValueId bv = rm(prog.Operand(old_id, 1));
        if (has_bail_val) {
          const SsaValueId take_new = AppendSsaInst(
              prog, refill_then,
              SsaInst{.op = SsaOp::kAnd, .type = SsaType::Bool(1)},
              std::array{AppendSsaInst(prog, refill_then,
                                       SsaInst{.op = SsaOp::kNot,
                                               .type = SsaType::Bool(1)},
                                       std::array{cur_err}),
                         ec});
          cur_bail = AppendSsaInst(
              prog, refill_then,
              SsaInst{.op = SsaOp::kSelect, .type = prog.return_type},
              std::array{take_new, bv, cur_bail});
        }
        cur_err =
            AppendSsaInst(prog, refill_then,
                          SsaInst{.op = SsaOp::kOr, .type = SsaType::Bool(1)},
                          std::array{cur_err, ec});
        continue;
      }
      if (old_inst.op == SsaOp::kPrefetch) continue;
      SsaInst ni = old_inst;
      if (old_inst.op == SsaOp::kRegion) {
        ni.sub_region =
            CloneIfSubtree(prog, old_inst.sub_region, refill_then, s0_map);
      }
      const auto span = prog.Operands(old_id);
      std::vector<SsaValueId> nops;
      nops.reserve(span.size());
      for (const SsaValueId ov : span) nops.push_back(rm(ov));
      s0_map[old_id] = AppendSsaInst(prog, refill_then, ni, nops);
    }
    (void)StoreRingSlot(prog, refill_then, slot_row, scan_idx, next_row, iv_ty);
    for (const SsaValueId v : s0_live) {
      (void)StoreRingSlot(prog, refill_then, s0_rings.at(v), scan_idx,
                          s0_map.count(v) ? s0_map[v] : v, prog.insts[v].type);
    }
    std::unordered_map<SsaValueId, SsaValueId> pf_map = s0_map;
    for (size_t j = 0; j < w_carried.size(); ++j) {
      const SsaValueId ci = worig.carried_inits[j];
      const SsaValueId init_v = s0_map.count(ci) ? s0_map[ci] : ci;
      (void)StoreRingSlot(prog, refill_then, c_rings[j], scan_idx, init_v,
                          prog.insts[w_carried[j]].type);
      pf_map[w_carried[j]] = init_v;
    }
    if (track_err) {
      (void)StoreRingSlot(prog, refill_then, slot_err, scan_idx, cur_err,
                          SsaType::Bool(1));
      if (has_bail_val) {
        (void)StoreRingSlot(prog, refill_then, slot_bail, scan_idx, cur_bail,
                            prog.return_type);
      }
      const SsaValueId next_st =
          AppendSsaInst(prog, refill_then,
                        SsaInst{.op = SsaOp::kSelect, .type = SsaType::U8()},
                        std::array{cur_err, c_st2, c_st1});
      (void)AppendSsaInst(
          prog, refill_then,
          SsaInst{.op = SsaOp::kStoreAt, .type = SsaType::Void(), .aux = 1},
          std::array{slot_state, scan_idx, next_st});
    } else {
      emit_chain_prefetch(refill_then, pf_map);
      (void)AppendSsaInst(
          prog, refill_then,
          SsaInst{.op = SsaOp::kStoreAt, .type = SsaType::Void(), .aux = 1},
          std::array{slot_state, scan_idx, c_st1});
    }
    if (track_err) {
      emit_chain_prefetch(refill_then, pf_map);
    }
    const SsaValueId next_nr = AppendSsaInst(
        prog, refill_then,
        SsaInst{
            .op = SsaOp::kAdd, .type = iv_ty, .check_mode = SsaCheckMode::kNuw},
        std::array{next_row, c_one_iv});
    const SsaValueId next_act = AppendSsaInst(
        prog, refill_then,
        SsaInst{
            .op = SsaOp::kAdd, .type = iv_ty, .check_mode = SsaCheckMode::kNuw},
        std::array{active, c_one_iv});
    (void)AppendSsaInst(prog, refill_then,
                        SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                        std::array{next_nr, next_act});
  }

  const auto refill_else = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion rfe;
  rfe.kind = SsaRegionKind::kBlock;
  rfe.parent = ring_r;
  rfe.tag = orig.tag + ".am.stepchk";
  rfe.result_types.assign(ref_res_tys.begin(), ref_res_tys.end());
  prog.regions.push_back(std::move(rfe));
  prog.regions[refill_then].else_region = refill_else;
  {
    const SsaValueId is_active =
        AppendSsaInst(prog, refill_else,
                      SsaInst{.op = SsaOp::kICmp,
                              .type = SsaType::Bool(1),
                              .cmp_pred = SsaCmpPred::kEq},
                      std::array{st_cur, c_st1});
    const auto step_r = static_cast<SsaRegionId>(prog.regions.size());
    SsaRegion sr;
    sr.kind = SsaRegionKind::kIf;
    sr.parent = refill_else;
    sr.tag = orig.tag + ".am.step";
    sr.loop_begin = is_active;
    prog.regions.push_back(std::move(sr));
    {
      std::unordered_map<SsaValueId, SsaValueId> cmap;
      if (chain_uses_iv) {
        cmap[ana.iv] = LoadRingSlot(prog, step_r, slot_row, scan_idx, iv_ty);
      }
      for (const SsaValueId v : s0_live) {
        cmap[v] = LoadRingSlot(prog, step_r, s0_rings.at(v), scan_idx,
                               prog.insts[v].type);
      }
      for (size_t j = 0; j < w_carried.size(); ++j) {
        cmap[w_carried[j]] = LoadRingSlot(prog, step_r, c_rings[j], scan_idx,
                                          prog.insts[w_carried[j]].type);
      }
      auto crm = [&](SsaValueId v) -> SsaValueId {
        if (const auto it = cmap.find(v); it != cmap.end()) return it->second;
        return v;
      };
      for (const SsaInstId old_id : ana.chain_pre_insts) {
        const SsaInst old_inst = prog.insts[old_id];
        if (old_inst.op == SsaOp::kPrefetch) continue;
        SsaInst ni = old_inst;
        if (old_inst.op == SsaOp::kRegion) {
          ni.sub_region =
              CloneIfSubtree(prog, old_inst.sub_region, step_r, cmap);
        }
        const auto span = prog.Operands(old_id);
        std::vector<SsaValueId> nops;
        nops.reserve(span.size());
        for (const SsaValueId ov : span) nops.push_back(crm(ov));
        cmap[old_id] = AppendSsaInst(prog, step_r, ni, nops);
      }
      const SsaValueId dcond = crm(ana.chain_break_cond);
      const auto done_r = static_cast<SsaRegionId>(prog.regions.size());
      SsaRegion dr;
      dr.kind = SsaRegionKind::kIf;
      dr.parent = step_r;
      dr.tag = orig.tag + ".am.done";
      dr.loop_begin = dcond;
      prog.regions.push_back(std::move(dr));
      for (size_t j = 0; j < w_carried.size(); ++j) {
        (void)StoreRingSlot(prog, done_r, y_rings[j], scan_idx,
                            crm(ana.chain_break_yields[j]),
                            prog.insts[w_carried[j]].type);
      }
      (void)AppendSsaInst(
          prog, done_r,
          SsaInst{.op = SsaOp::kStoreAt, .type = SsaType::Void(), .aux = 1},
          std::array{slot_state, scan_idx, c_st2});
      (void)AppendSsaInst(prog, done_r,
                          SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                          {});

      const auto reinj_r = static_cast<SsaRegionId>(prog.regions.size());
      SsaRegion ir;
      ir.kind = SsaRegionKind::kBlock;
      ir.parent = step_r;
      ir.tag = orig.tag + ".am.reinj";
      prog.regions.push_back(std::move(ir));
      prog.regions[done_r].else_region = reinj_r;
      std::unordered_map<SsaValueId, SsaValueId> rmap = cmap;
      auto rrm = [&](SsaValueId v) -> SsaValueId {
        if (const auto it = rmap.find(v); it != rmap.end()) return it->second;
        return v;
      };
      for (const SsaInstId old_id : ana.chain_post_insts) {
        const SsaInst old_inst = prog.insts[old_id];
        if (old_inst.op == SsaOp::kPrefetch) continue;
        SsaInst ni = old_inst;
        if (old_inst.op == SsaOp::kRegion) {
          ni.sub_region =
              CloneIfSubtree(prog, old_inst.sub_region, reinj_r, rmap);
        }
        const auto span = prog.Operands(old_id);
        std::vector<SsaValueId> nops;
        nops.reserve(span.size());
        for (const SsaValueId ov : span) nops.push_back(rrm(ov));
        rmap[old_id] = AppendSsaInst(prog, reinj_r, ni, nops);
      }
      // Build `next_pf_map` from only outer/s0_live/iv and the *next* carried
      // values `nv` (omitting `chain_pre_insts`/`chain_post_insts` so
      // `materialize_pf` recomputes the index from `nv` instead of prefetching
      // the already-loaded current hop).
      std::unordered_map<SsaValueId, SsaValueId> next_pf_map;
      if (chain_uses_iv) next_pf_map[ana.iv] = cmap.at(ana.iv);
      for (const SsaValueId v : s0_live) next_pf_map[v] = cmap.at(v);
      for (size_t j = 0; j < w_carried.size(); ++j) {
        const SsaValueId nv = rrm(ana.chain_next_yields[j]);
        (void)StoreRingSlot(prog, reinj_r, c_rings[j], scan_idx, nv,
                            prog.insts[w_carried[j]].type);
        next_pf_map[w_carried[j]] = nv;
      }
      emit_chain_prefetch(reinj_r, next_pf_map);
      (void)AppendSsaInst(prog, reinj_r,
                          SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                          {});
      SsaInst di{.op = SsaOp::kRegion, .type = SsaType::Void()};
      di.sub_region = done_r;
      (void)AppendSsaInst(prog, step_r, di, {});
      (void)AppendSsaInst(prog, step_r,
                          SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                          {});
    }
    SsaInst si{.op = SsaOp::kRegion, .type = SsaType::Void()};
    si.sub_region = step_r;
    (void)AppendSsaInst(prog, refill_else, si, {});
    (void)AppendSsaInst(prog, refill_else,
                        SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                        std::array{next_row, active});
  }

  SsaInst fill_reg{.op = SsaOp::kRegion, .type = iv_ty};
  fill_reg.sub_region = refill_then;
  const SsaValueId fill_id = AppendSsaInst(prog, ring_r, fill_reg, {});
  const SsaValueId next_row_after = fill_id;
  const SsaValueId active_after = AppendSsaInst(
      prog, ring_r,
      SsaInst{.op = SsaOp::kRegionResult, .type = iv_ty, .aux = 1},
      std::array{fill_id});

  // Branch 2: Ordered Retirement (`slot_state[s] == 2 && row[s] ==
  // retire_row`).
  const SsaValueId st_after = AppendSsaInst(
      prog, ring_r,
      SsaInst{.op = SsaOp::kLoadAt, .type = SsaType::U8(), .aux = 1},
      std::array{slot_state, scan_idx});
  const SsaValueId is_done = AppendSsaInst(prog, ring_r,
                                           SsaInst{.op = SsaOp::kICmp,
                                                   .type = SsaType::Bool(1),
                                                   .cmp_pred = SsaCmpPred::kEq},
                                           std::array{st_after, c_st2});
  const SsaValueId s_row =
      LoadRingSlot(prog, ring_r, slot_row, scan_idx, iv_ty);
  const SsaValueId is_head = AppendSsaInst(prog, ring_r,
                                           SsaInst{.op = SsaOp::kICmp,
                                                   .type = SsaType::Bool(1),
                                                   .cmp_pred = SsaCmpPred::kEq},
                                           std::array{s_row, retire_row});
  const SsaValueId can_retire = AppendSsaInst(
      prog, ring_r, SsaInst{.op = SsaOp::kAnd, .type = SsaType::Bool(1)},
      std::array{is_done, is_head});

  std::vector<SsaType> ret_tys{iv_ty, iv_ty};
  ret_tys.insert(ret_tys.end(), orig.result_types.begin(),
                 orig.result_types.end());
  const auto ret_then = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion rt;
  rt.kind = SsaRegionKind::kIf;
  rt.parent = ring_r;
  rt.tag = orig.tag + ".am.ret";
  rt.loop_begin = can_retire;
  rt.result_types = ret_tys;
  prog.regions.push_back(std::move(rt));
  {
    if (track_err) {
      const SsaValueId rerr =
          LoadRingSlot(prog, ret_then, slot_err, scan_idx, SsaType::Bool(1));
      const SsaValueId rbail =
          has_bail_val ? LoadRingSlot(prog, ret_then, slot_bail, scan_idx,
                                      prog.return_type)
                       : EmitZeroValue(prog, ret_then, SsaType::I64());
      (void)AppendSsaInst(prog, ret_then,
                          SsaInst{.op = SsaOp::kErrorBarrier,
                                  .type = SsaType::Void(),
                                  .aux = static_cast<uint32_t>(
                                      StageProgram::BarrierMode::kPerLane)},
                          std::array{rerr, rbail});
    }
    std::unordered_map<SsaValueId, SsaValueId> s2_map;
    s2_map[ana.iv] = s_row;
    for (size_t c = 0; c < orig_carried.size(); ++c) {
      s2_map[orig_carried[c]] = rw[4U + c];
    }
    for (const SsaValueId v : s0_live) {
      s2_map[v] = LoadRingSlot(prog, ret_then, s0_rings.at(v), scan_idx,
                               prog.insts[v].type);
    }
    for (size_t j = 0; j < w_results.size(); ++j) {
      if (w_results[j] != kInvalidSsaValue) {
        s2_map[w_results[j]] =
            LoadRingSlot(prog, ret_then, y_rings[j], scan_idx,
                         prog.insts[w_carried[j]].type);
      }
    }
    auto s2rm = [&](SsaValueId v) -> SsaValueId {
      if (const auto it = s2_map.find(v); it != s2_map.end()) return it->second;
      return v;
    };
    for (const SsaInstId old_id : s2_insts) {
      const SsaInst old_inst = prog.insts[old_id];
      if (old_inst.op == SsaOp::kPrefetch) continue;
      SsaInst ni = old_inst;
      if (old_inst.op == SsaOp::kRegion) {
        ni.sub_region =
            CloneIfSubtree(prog, old_inst.sub_region, ret_then, s2_map);
      }
      const auto span = prog.Operands(old_id);
      std::vector<SsaValueId> nops;
      nops.reserve(span.size());
      for (const SsaValueId ov : span) nops.push_back(s2rm(ov));
      s2_map[old_id] = AppendSsaInst(prog, ret_then, ni, nops);
    }
    (void)AppendSsaInst(
        prog, ret_then,
        SsaInst{.op = SsaOp::kStoreAt, .type = SsaType::Void(), .aux = 1},
        std::array{slot_state, scan_idx, c_st0});
    const SsaValueId next_ret = AppendSsaInst(
        prog, ret_then,
        SsaInst{
            .op = SsaOp::kAdd, .type = iv_ty, .check_mode = SsaCheckMode::kNuw},
        std::array{retire_row, c_one_iv});
    const SsaValueId next_act =
        AppendSsaInst(prog, ret_then, SsaInst{.op = SsaOp::kSub, .type = iv_ty},
                      std::array{active_after, c_one_iv});
    std::vector<SsaValueId> ry{next_ret, next_act};
    for (const SsaValueId yv : yield_ops) ry.push_back(s2rm(yv));
    (void)AppendSsaInst(prog, ret_then,
                        SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                        ry);
  }

  const auto ret_else = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion re;
  re.kind = SsaRegionKind::kBlock;
  re.parent = ring_r;
  re.tag = orig.tag + ".am.ret.skip";
  re.result_types = ret_tys;
  prog.regions.push_back(std::move(re));
  prog.regions[ret_then].else_region = ret_else;
  {
    std::vector<SsaValueId> ey{retire_row, active_after};
    ey.insert(ey.end(), rw.begin() + 4, rw.end());
    (void)AppendSsaInst(prog, ret_else,
                        SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                        ey);
  }
  SsaInst ret_reg{.op = SsaOp::kRegion, .type = ret_tys[0]};
  ret_reg.sub_region = ret_then;
  const SsaValueId ret_id = AppendSsaInst(prog, ring_r, ret_reg, {});
  const SsaValueId ret_row_next = ret_id;
  const SsaValueId active_final = AppendSsaInst(
      prog, ring_r,
      SsaInst{.op = SsaOp::kRegionResult, .type = iv_ty, .aux = 1},
      std::array{ret_id});
  const SsaValueId scan_next = AppendSsaInst(
      prog, ring_r, SsaInst{.op = SsaOp::kAnd, .type = iv_ty},
      std::array{
          AppendSsaInst(prog, ring_r, SsaInst{.op = SsaOp::kAdd, .type = iv_ty},
                        std::array{scan_idx, c_one_iv}),
          c_rmask});
  std::vector<SsaValueId> w_next{next_row_after, ret_row_next, active_final,
                                 scan_next};
  for (size_t c = 0; c < orig.result_types.size(); ++c) {
    w_next.push_back(
        AppendSsaInst(prog, ring_r,
                      SsaInst{.op = SsaOp::kRegionResult,
                              .type = orig.result_types[c],
                              .aux = static_cast<uint32_t>(2U + c)},
                      std::array{ret_id}));
  }
  (void)AppendSsaInst(prog, ring_r,
                      SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                      w_next);

  SsaInst ring_inst{.op = SsaOp::kRegion, .type = w_types[0]};
  ring_inst.sub_region = ring_r;
  const SsaValueId ring_id = AppendSsaInst(prog, amac_r, ring_inst, {});
  std::vector<SsaValueId> final_y;
  final_y.reserve(orig.result_types.size());
  for (size_t c = 0; c < orig.result_types.size(); ++c) {
    final_y.push_back(
        AppendSsaInst(prog, amac_r,
                      SsaInst{.op = SsaOp::kRegionResult,
                              .type = orig.result_types[c],
                              .aux = static_cast<uint32_t>(4U + c)},
                      std::array{ring_id}));
  }
  (void)AppendSsaInst(prog, amac_r,
                      SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                      final_y);

  SsaInst amac_inst{.op = SsaOp::kRegion,
                    .type = orig.result_types.empty() ? SsaType::Void()
                                                      : orig.result_types[0]};
  amac_inst.sub_region = amac_r;
  const SsaValueId new_reg_id =
      AppendSsaInst(prog, kInvalidSsaRegion, amac_inst, {});
  SsaSubstTable subst(prog.insts.size());
  if (!orig.result_types.empty()) {
    subst.Bind(reg_inst_id, new_reg_id);
  }
  for (size_t k = 0; k < prog.insts.size(); ++k) {
    auto& in = prog.insts[k];
    if (in.op == SsaOp::kRegionResult && in.op_count == 1U &&
        prog.operand_pool[in.op_begin] == reg_inst_id) {
      prog.operand_pool[in.op_begin] = new_reg_id;
    }
  }
  subst.Apply(prog);
  auto& pinsts = prog.regions[parent_r].insts;
  const auto erase_it = std::ranges::find(pinsts, reg_inst_id);
  if (erase_it == pinsts.end()) return false;
  const auto next_it = pinsts.erase(erase_it);
  pinsts.insert(next_it, new_reg_id);
  if (!use_arena) *fn_amac_scratch_bytes += ring_scratch_bytes;
  return true;
}

// Pass 5: AMAC State-Machine accounting & ring validation (A5-1 / L25).
void RunAmacPrepPass(LambSsaProgram& prog, LambSsaOptStats& stats) {
  for (auto& reg : prog.regions) {
    if (reg.kind == SsaRegionKind::kLoopStateMachine) {
      if (reg.amac_ring_size < 4U) {
        reg.amac_ring_size = 8U;
      } else if (reg.amac_ring_size > 32U) {
        reg.amac_ring_size = 32U;
      }
      reg.loop_role = SsaLoopRole::kAmacRing;
      ++stats.amac_loops_lowered;
    }
  }
}

// L26 (Stage D of L25): wraps an eligible loop carrying a runtime
// `working_set_bytes_val` in `if (working_set_bytes_val > l3_per_core_bytes)`
// so the AMAC ring runs only when the working set exceeds L3 per core.
bool WrapLoopWithRuntimeRegimeDispatch(LambSsaProgram& prog,
                                       SsaRegionId parent_r,
                                       SsaInstId reg_inst_id,
                                       SsaRegionId loop_r,
                                       SsaRegionId* amac_loop_out) {
  const SsaRegion orig = prog.regions[loop_r];
  if (orig.working_set_bytes_val == kInvalidSsaValue) return false;
  if (orig.carried_inits.size() != orig.result_types.size()) return false;
  const SsaValueId ws_val = orig.working_set_bytes_val;
  const SsaType ws_ty = prog.insts[ws_val].type;
  if (ws_ty != SsaType::I64() && ws_ty != SsaType::U64()) return false;

  const auto erase_it =
      std::ranges::find(prog.regions[parent_r].insts, reg_inst_id);
  if (erase_it == prog.regions[parent_r].insts.end()) return false;
  const size_t insert_pos =
      static_cast<size_t>(erase_it - prog.regions[parent_r].insts.begin());

  const SsaValueId c_thr = AppendSsaInst(
      prog, kInvalidSsaRegion,
      SsaInst{.op = SsaOp::kConstInt,
              .type = ws_ty,
              .imm = static_cast<int64_t>(orig.l3_per_core_bytes)},
      {});
  const SsaValueId cmp_exceeds =
      AppendSsaInst(prog, kInvalidSsaRegion,
                    SsaInst{.op = SsaOp::kICmp,
                            .type = SsaType::Bool(1),
                            .cmp_pred = SsaCmpPred::kUGt},
                    std::array{ws_val, c_thr});

  const auto then_r = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion tr;
  tr.kind = SsaRegionKind::kIf;
  tr.parent = parent_r;
  tr.tag = orig.tag + ".l26_amac";
  tr.loop_begin = cmp_exceeds;
  tr.result_types = orig.result_types;
  prog.regions.push_back(std::move(tr));

  const auto else_r = static_cast<SsaRegionId>(prog.regions.size());
  SsaRegion er;
  er.kind = SsaRegionKind::kBlock;
  er.parent = parent_r;
  er.tag = orig.tag + ".l26_serial";
  er.result_types = orig.result_types;
  prog.regions.push_back(std::move(er));
  prog.regions[then_r].else_region = else_r;

  // Move original loop into `then_r` (to be lowered into AMAC by Stage C).
  prog.regions[loop_r].parent = then_r;
  prog.regions[loop_r].working_set_bytes_val = kInvalidSsaValue;
  prog.regions[then_r].insts.push_back(reg_inst_id);
  std::vector<SsaValueId> then_yields;
  if (!orig.result_types.empty()) {
    then_yields.push_back(reg_inst_id);
    for (size_t c = 1; c < orig.result_types.size(); ++c) {
      then_yields.push_back(
          AppendSsaInst(prog, then_r,
                        SsaInst{.op = SsaOp::kRegionResult,
                                .type = orig.result_types[c],
                                .aux = static_cast<uint32_t>(c)},
                        std::array{reg_inst_id}));
    }
  }
  (void)AppendSsaInst(prog, then_r,
                      SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                      then_yields);

  // Clone original loop into `else_r` (stays tight serial/SIMD, no AMAC).
  std::unordered_map<SsaValueId, SsaValueId> vmap;
  const SsaRegionId serial_loop_r = CloneIfSubtree(prog, loop_r, else_r, vmap);
  prog.regions[serial_loop_r].tag = orig.tag + ".serial";
  SsaInst serial_inst;
  serial_inst.op = SsaOp::kRegion;
  serial_inst.type =
      orig.result_types.empty() ? SsaType::Void() : orig.result_types[0];
  serial_inst.sub_region = serial_loop_r;
  const SsaValueId serial_reg_id = AppendSsaInst(prog, else_r, serial_inst, {});
  std::vector<SsaValueId> else_yields;
  if (!orig.result_types.empty()) {
    else_yields.push_back(serial_reg_id);
    for (size_t c = 1; c < orig.result_types.size(); ++c) {
      else_yields.push_back(
          AppendSsaInst(prog, else_r,
                        SsaInst{.op = SsaOp::kRegionResult,
                                .type = orig.result_types[c],
                                .aux = static_cast<uint32_t>(c)},
                        std::array{serial_reg_id}));
    }
  }
  (void)AppendSsaInst(prog, else_r,
                      SsaInst{.op = SsaOp::kYield, .type = SsaType::Void()},
                      else_yields);

  SsaInst if_inst;
  if_inst.op = SsaOp::kRegion;
  if_inst.type =
      orig.result_types.empty() ? SsaType::Void() : orig.result_types[0];
  if_inst.sub_region = then_r;
  const SsaValueId if_id = AppendSsaInst(prog, kInvalidSsaRegion, if_inst, {});

  SsaSubstTable subst(prog.insts.size());
  if (!orig.result_types.empty()) subst.Bind(reg_inst_id, if_id);
  // `subst.Apply` rewrites all pre-existing external
  // `kRegionResult(reg_inst_id, aux=c)` operands to `if_id` in place.
  const std::array<SsaInstId, 3> insert_seq{c_thr, cmp_exceeds, if_id};
  subst.Apply(prog);
  // Restore internal `then_r` references to `reg_inst_id`.
  if (!orig.result_types.empty()) {
    for (const SsaInstId tid : prog.regions[then_r].insts) {
      const SsaInst& tin = prog.insts[tid];
      if (tin.op == SsaOp::kYield && tin.op_count > 0U) {
        prog.operand_pool[tin.op_begin] = reg_inst_id;
      } else if (tin.op == SsaOp::kRegionResult && tin.op_count == 1U &&
                 prog.operand_pool[tin.op_begin] == if_id) {
        prog.operand_pool[tin.op_begin] = reg_inst_id;
      }
    }
  }

  auto& pinsts = prog.regions[parent_r].insts;
  pinsts.erase(pinsts.begin() + static_cast<ptrdiff_t>(insert_pos));
  pinsts.insert(pinsts.begin() + static_cast<ptrdiff_t>(insert_pos),
                insert_seq.begin(), insert_seq.end());
  *amac_loop_out = then_r;
  return true;
}

// L25 (`RunAutoAmacAndMicroBufferPass`): unified generic loop transformation
// pass replacing hand-written AMAC/micro-buffer lowering.
//   - Stage A: automatic locality classification & 5-precondition fail-closed
//     check (`AnalyzeAutoAmacLoop`).
//   - Stage B: N-stage L1 Micro-Buffer split (`RunMicroBufferPass`).
//   - Stage C: K-stage AMAC ring synthesis (fixed-depth 3-phase pipeline +
//     `kLoopWhile` collision-chain dynamic ring).
//   - Stage D (L26): compile-time & runtime `working_set_bytes >
//     l3_per_core_bytes` regime dispatch.
void RunAutoAmacAndMicroBufferPass(LambSsaProgram& prog,
                                   const LambSsaOptOptions& opts,
                                   LambSsaOptStats& stats) {
  const SsaWorkingSetRegime regime = ResolveWorkingSetRegime(opts.working_set);
  stats.resolved_regime = regime;
  const bool allow_mbuf = opts.enable_micro_buffer &&
                          opts.allow_stack_scratch &&
                          !prog.fn_name.starts_with("tinylamb_scalar_stage");
  const bool allow_amac_any =
      opts.enable_micro_buffer && opts.enable_amac_lower &&
      !prog.fn_name.starts_with("tinylamb_scalar_stage") &&
      opts.working_set.regime != SsaWorkingSetRegime::kFitsL3Serial;
  if (allow_mbuf) {
    // Stage B (N-stage L1 micro-buffer split).
    RunMicroBufferPass(prog, opts, stats);
  }

  if (allow_amac_any) {
    // Stage C + Stage D (L26): fail closed to serial/SIMD when compile-time
    // working set is unknown (0) or fits in L3 per core, unless the loop
    // supplies a runtime `working_set_bytes_val` (and caller did not force
    // `kFitsL3Serial`). Loops with `amac_scratch_base` (L8a) carve 64B-aligned
    // slices from the caller arena without stack allocas; stack-allocated
    // rings still require `opts.allow_stack_scratch` and respect the per-fn
    // scratch cap.
    size_t fn_amac_scratch_bytes = 0U;
    size_t fn_amac_rings = 0U;
    std::unordered_map<SsaValueId, uint32_t> arena_offsets;
    for (const auto& reg : prog.regions) {
      if (reg.kind == SsaRegionKind::kLoopStateMachine) ++fn_amac_rings;
    }
    const size_t initial_regions = prog.regions.size();
    for (size_t rid = 0; rid < initial_regions; ++rid) {
      if (fn_amac_rings >= kMaxAmacRingsPerFunction) {
        break;
      }
      if (prog.regions[rid].kind == SsaRegionKind::kLoopStateMachine) {
        continue;
      }
      // Snapshot because `AllocateEntryScratch` inserts into `entry_region` or
      // `target_parent`.
      const std::vector<SsaInstId> snap = prog.regions[rid].insts;
      for (const SsaInstId r_inst : snap) {
        if (fn_amac_rings >= kMaxAmacRingsPerFunction) {
          break;
        }
        if (prog.insts[r_inst].op != SsaOp::kRegion) continue;
        const SsaRegionId loop_r = prog.insts[r_inst].sub_region;
        if (prog.regions[loop_r].kind != SsaRegionKind::kLoopVec ||
            prog.regions[loop_r].lanes != 1U) {
          continue;
        }
        const bool has_caller_arena =
            prog.regions[loop_r].amac_scratch_base != kInvalidSsaValue;
        if (!has_caller_arena &&
            (!opts.allow_stack_scratch ||
             fn_amac_scratch_bytes >= kMaxAmacScratchBytesPerFunction)) {
          continue;
        }
        const bool has_runtime_ws =
            prog.regions[loop_r].working_set_bytes_val != kInvalidSsaValue;
        if (regime != SsaWorkingSetRegime::kExceedsL3Amac && !has_runtime_ws) {
          continue;
        }
        const L25LoopAnalysis ana = AnalyzeAutoAmacLoop(prog, loop_r);
        if (!ana.eligible || !ana.has_irregular) continue;

        const uint32_t cur_arena_off =
            has_caller_arena
                ? arena_offsets[prog.regions[loop_r].amac_scratch_base]
                : 0U;
        AmacScratchArena arena = MakeAmacScratchArena(
            prog, prog.regions[loop_r], static_cast<SsaRegionId>(rid), r_inst,
            cur_arena_off);

        // Verify AMAC lowerability (incl. >=1 prefetch, alias headroom, and
        // scratch budget / caller-arena capacity) before wrapping with L26 so
        // a failed lowering never leaves duplicate serial clones.
        const bool can_lower =
            ana.has_chained_while
                ? LowerWhileChainToAmacRing(
                      prog, static_cast<SsaRegionId>(rid), r_inst, loop_r, ana,
                      &fn_amac_scratch_bytes, &arena, /*dry_run=*/true)
                : LowerCountedLoopToAmacRing(
                      prog, static_cast<SsaRegionId>(rid), r_inst, loop_r, ana,
                      &fn_amac_scratch_bytes, &arena, /*dry_run=*/true);
        if (!can_lower) continue;

        SsaRegionId target_parent = static_cast<SsaRegionId>(rid);
        if (has_runtime_ws) {
          SsaRegionId dispatch_then = kInvalidSsaRegion;
          if (WrapLoopWithRuntimeRegimeDispatch(
                  prog, static_cast<SsaRegionId>(rid), r_inst, loop_r,
                  &dispatch_then)) {
            target_parent = dispatch_then;
            arena.insert_region = target_parent;
            arena.insert_before = r_inst;
            ++stats.regime_dispatches_inserted;
          } else if (regime != SsaWorkingSetRegime::kExceedsL3Amac) {
            continue;
          }
        }
        const bool lowered =
            ana.has_chained_while
                ? LowerWhileChainToAmacRing(prog, target_parent, r_inst, loop_r,
                                            ana, &fn_amac_scratch_bytes, &arena)
                : LowerCountedLoopToAmacRing(prog, target_parent, r_inst,
                                             loop_r, ana,
                                             &fn_amac_scratch_bytes, &arena);
        if (lowered) {
          ++fn_amac_rings;
          if (arena.Enabled()) {
            arena_offsets[arena.base] = arena.offset;
          }
        }
      }
    }
  }
  if (opts.enable_amac_lower) RunAmacPrepPass(prog, stats);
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
    case SsaOp::kSliceEq16:
      return "slice.eq16";
    case SsaOp::kBloomWordMask:
      return "bloom.word_mask";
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

size_t ApplySpecBits(LambSsaProgram& prog, const SsaSpecBits& spec) {
  if (!spec.Active() || !spec.WithinVariantCap()) {
    return 0;
  }
  if (spec.flags_value != kInvalidSsaValue &&
      spec.flags_value >= prog.insts.size()) {
    return 0;
  }
  const uint64_t masked_vals = spec.MaskedValues();

  auto width_mask = [](SsaType ty) noexcept -> uint64_t {
    const uint32_t bits = ty.ScalarBits();
    return bits >= 64U ? ~uint64_t{0} : ((uint64_t{1} << bits) - 1ULL);
  };
  auto is_scalar_flag_int = [](SsaType ty) noexcept -> bool {
    return ty.lanes == 1U && ty.IsInt() && ty.ScalarBits() > 0U &&
           ty.ScalarBits() <= 64U;
  };
  auto resolve_flags =
      [&](auto&& self, SsaValueId v,
          int depth) -> std::optional<std::pair<uint64_t, uint64_t>> {
    if (depth > 4 || v >= prog.insts.size()) return std::nullopt;
    const SsaInst& in = prog.insts[v];
    if (!is_scalar_flag_int(in.type)) return std::nullopt;
    const uint64_t wmask = width_mask(in.type);
    const bool direct_match =
        spec.flags_value != kInvalidSsaValue
            ? (v == spec.flags_value)
            : (in.op == SsaOp::kArg && in.aux == spec.flags_param);
    if (direct_match) {
      return std::pair<uint64_t, uint64_t>{spec.mask & wmask,
                                           masked_vals & wmask};
    }
    if ((in.op == SsaOp::kZExt || in.op == SsaOp::kTrunc) &&
        in.op_count == 1U) {
      if (const auto src = self(self, prog.Operand(v, 0), depth + 1)) {
        return std::pair<uint64_t, uint64_t>{src->first & wmask,
                                             src->second & wmask};
      }
    }
    return std::nullopt;
  };
  auto match_masked_flags = [&](SsaValueId v)
      -> std::optional<std::tuple<uint64_t, uint64_t, uint64_t>> {
    if (v >= prog.insts.size()) return std::nullopt;
    const SsaInst& in = prog.insts[v];
    if (in.op != SsaOp::kAnd || in.op_count != 2U ||
        !is_scalar_flag_int(in.type)) {
      return std::nullopt;
    }
    const SsaValueId a = prog.Operand(v, 0);
    const SsaValueId b = prog.Operand(v, 1);
    const uint64_t wmask = width_mask(in.type);
    if (const auto fa = resolve_flags(resolve_flags, a, 0);
        fa && prog.insts[b].op == SsaOp::kConstInt) {
      return std::tuple<uint64_t, uint64_t, uint64_t>{
          static_cast<uint64_t>(prog.insts[b].imm) & wmask, fa->first,
          fa->second};
    }
    if (const auto fb = resolve_flags(resolve_flags, b, 0);
        fb && prog.insts[a].op == SsaOp::kConstInt) {
      return std::tuple<uint64_t, uint64_t, uint64_t>{
          static_cast<uint64_t>(prog.insts[a].imm) & wmask, fb->first,
          fb->second};
    }
    return std::nullopt;
  };

  size_t folded = 0;
  for (SsaInstId id = 0; id < prog.insts.size(); ++id) {
    SsaInst& inst = prog.insts[id];
    if (inst.op == SsaOp::kAnd && inst.op_count == 2U &&
        is_scalar_flag_int(inst.type)) {
      if (const auto mf = match_masked_flags(id)) {
        const auto [c, emask, evals] = *mf;
        if ((c & ~emask) == 0ULL) {
          inst.op = SsaOp::kConstInt;
          inst.op_count = 0;
          inst.imm = static_cast<int64_t>(c & evals);
          ++folded;
        }
      }
      continue;
    }
    if (inst.op == SsaOp::kTrunc && inst.op_count == 1U &&
        inst.type == SsaType::Bool(1)) {
      const SsaValueId src_id = prog.Operand(id, 0);
      const SsaInst& src = prog.insts[src_id];
      if (src.op == SsaOp::kLShr && src.op_count == 2U &&
          is_scalar_flag_int(src.type)) {
        const SsaValueId sh_id = prog.Operand(src_id, 1);
        if (prog.insts[sh_id].op == SsaOp::kConstInt) {
          const uint64_t sh = static_cast<uint64_t>(prog.insts[sh_id].imm);
          if (sh < src.type.ScalarBits()) {
            if (const auto rf =
                    resolve_flags(resolve_flags, prog.Operand(src_id, 0), 0)) {
              if (((rf->first >> sh) & 1ULL) != 0ULL) {
                inst.op = SsaOp::kConstInt;
                inst.op_count = 0;
                inst.imm = static_cast<int64_t>((rf->second >> sh) & 1ULL);
                ++folded;
              }
            }
          }
        }
      }
      continue;
    }
    if (inst.op == SsaOp::kICmp && inst.op_count == 2U &&
        inst.type == SsaType::Bool(1) &&
        (inst.cmp_pred == SsaCmpPred::kEq ||
         inst.cmp_pred == SsaCmpPred::kNe)) {
      const SsaValueId a = prog.Operand(id, 0);
      const SsaValueId b = prog.Operand(id, 1);
      auto try_fold_cmp = [&](SsaValueId lhs, SsaValueId rhs) -> bool {
        if (prog.insts[rhs].op != SsaOp::kConstInt) return false;
        const auto mf = match_masked_flags(lhs);
        if (!mf) return false;
        const auto [c, emask, evals] = *mf;
        const uint64_t wmask = width_mask(prog.insts[lhs].type);
        const uint64_t k = static_cast<uint64_t>(prog.insts[rhs].imm) & wmask;
        bool known_eq = false;
        bool known_val = false;
        if ((c & ~emask) == 0ULL) {
          known_eq = true;
          known_val = ((c & evals) == k);
        } else if (k == 0ULL && (c & emask & evals) != 0ULL) {
          known_eq = true;
          known_val = false;
        } else if (k == c && (c & emask & ~evals) != 0ULL) {
          known_eq = true;
          known_val = false;
        }
        if (!known_eq) return false;
        const bool out =
            inst.cmp_pred == SsaCmpPred::kEq ? known_val : !known_val;
        inst.op = SsaOp::kConstInt;
        inst.op_count = 0;
        inst.imm = out ? 1 : 0;
        ++folded;
        return true;
      };
      if (!try_fold_cmp(a, b)) {
        (void)try_fold_cmp(b, a);
      }
    }
  }
  return folded;
}

StatusOr<LambSsaOptStats> OptimizeLambSsa(LambSsaProgram& prog,
                                          const LambSsaOptOptions& opts) {
  if (auto st = VerifyLambSsa(prog); !st.ok()) return st;
  LambSsaOptStats stats;
  auto opt_one = [&](LambSsaProgram& p, bool apply_spec) {
    if (apply_spec && opts.enable_lattice_fold && opts.spec_bits.Active() &&
        opts.spec_bits.WithinVariantCap()) {
      stats.spec_bits_folded += ApplySpecBits(p, opts.spec_bits);
    }
    if (opts.enable_lattice_fold) RunLatticeFoldPass(p, stats);
    if (opts.enable_gvn_dce) RunGvnDcePass(p, stats);
    if (opts.enable_licm) RunLicmPass(p, stats);
    if (opts.enable_unswitch) {
      RunUnswitchAndDeadRegionPass(p, stats, opts.enable_lattice_fold);
    }
    if (opts.enable_micro_buffer || opts.enable_amac_lower) {
      RunAutoAmacAndMicroBufferPass(p, opts, stats);
    }
    if (opts.enable_error_sink) RunErrorSinkPass(p, stats);
    if (opts.enable_gvn_dce) RunGvnDcePass(p, stats);
  };
  for (auto& helper : prog.helpers) opt_one(helper, /*apply_spec=*/false);
  opt_one(prog, /*apply_spec=*/true);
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
    if (reg.pre_lowered_ring) out << " pre_lowered";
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
      if (in.locality == SsaMemLocality::kSequential) out << " loc=seq";
      if (in.locality == SsaMemLocality::kIrregular) out << " loc=irreg";
      if (in.locality == SsaMemLocality::kChained) out << " loc=chain";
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
