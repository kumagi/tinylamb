/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/state_ir.hpp"

namespace tinylamb {
std::vector<LowProbe::Instruction> LowProbe::Lower() const {
  if (!width || width > kMaxKeys || (layout == Layout::kBytes && width != 1))
    return {};
  std::vector<Instruction> ops{{Op::kStart}};
  if (layout == Layout::kGroupId || layout == Layout::kPackedGroup) {
    ops.push_back({Op::kLoadGroup});
    ops.push_back({Op::kCheckHash});
    ops.push_back({Op::kCheckNulls});
  } else {
    ops.push_back({Op::kLoadHead});
  }
  if (layout == Layout::kBytes) {
    ops.push_back({Op::kCompareBytes});
  } else {
    ops.push_back({Op::kKeyOffset, width});
    for (size_t i = 0; i < width; ++i)
      ops.push_back({layout == Layout::kPackedGroup ? Op::kComparePacked
                                                    : Op::kCompareWord,
                     i});
    ops.push_back({Op::kMatch});
  }
  ops.push_back({Op::kAdvance});
  ops.push_back({Op::kReturnBucket});
  if (layout == Layout::kInline && width == 1) {
    ops.push_back({Op::kLinkEntry});
    ops.push_back({Op::kProbeColumn});
  }
  return ops;
}

LowState LowState::Lower(std::span<const JitGroupAggSpec> specs) {
  using Agg = JitStageAggKind;
  using O = LowState::Op;
  LowState p;
  p.stride = specs.size();
  auto head = p.Emit({O::kRunHead, 0});
  auto logical = p.Emit({O::kLogicalRow, 0, head});
  auto physical = p.Emit({O::kPhysicalRow, 0, logical});
  auto weight = p.Emit({O::kMultiplicity, 0, head});
  auto step = p.Emit({O::kRunLength, 0, weight});
  auto gid = p.Emit({O::kGroupId, 0, head});
  std::vector<LowState::Instruction> writes;
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& s = specs[a];
    auto row = s.logical ? logical : physical;
    auto nn =
        p.Emit({O::kValid, a, row, 0, 0, 0,
                static_cast<uint8_t>(s.nullable && s.kind != Agg::kCountStar)});
    auto slot = p.Emit({O::kStateSlot, a, gid});
    auto cnt = p.Emit({O::kLoadCount, a, slot});
    auto next = p.Emit({O::kIncrement, a, cnt, nn, weight});
    writes.push_back({O::kStoreCount, a, slot, next});
    O op;
    switch (s.kind) {
      case Agg::kCountStar:
      case Agg::kCountExpr:
        continue;
      case Agg::kSumInt64:
        op = O::kSumI64;
        break;
      case Agg::kSumDouble:
      case Agg::kAvgDouble:
        op = O::kAddExactF64;
        break;
      case Agg::kMinInt64:
        op = O::kMinI64;
        break;
      case Agg::kMaxInt64:
        op = O::kMaxI64;
        break;
      case Agg::kMinDouble:
        op = O::kMinF64;
        break;
      case Agg::kMaxDouble:
        op = O::kMaxF64;
        break;
      default:
        return {};
    }
    auto val = p.Emit({O::kLoadColumn, a, row});
    if (op == O::kSumI64) val = p.Emit({O::kScaleI64, a, val, weight});
    auto old = p.Emit({O::kLoadValue, a, slot});
    // Mutable exact sums are touched only after every fallible update of
    // this input row has passed. A rejected row can then be replayed once.
    if (op == O::kAddExactF64 && s.lazy_exact_f64) {
      auto cand = p.Emit({O::kTwoSumF64, a, slot, old, val, nn,
                          static_cast<uint8_t>(s.input_is_int64)});
      writes.push_back({O::kAddLazyExactF64, a, slot, val, nn, cand,
                        static_cast<uint8_t>(s.input_is_int64)});
      continue;
    }
    if (op == O::kAddExactF64) {
      writes.push_back(
          {op, a, old, val, nn, 0, static_cast<uint8_t>(s.input_is_int64)});
    } else {
      auto update = p.Emit(
          {op, a, old, val, cnt, nn, static_cast<uint8_t>(s.input_is_int64)});
      writes.push_back({O::kStoreValue, a, slot, update});
    }
    if (s.meta_kind_byte)
      writes.push_back({O::kStoreTag, a, slot, cnt, nn, 0, s.meta_kind_byte});
  }
  bool exact = false;
  for (const auto& w : writes)
    exact |= w.op == O::kAddExactF64 || w.op == O::kAddLazyExactF64;
  p.Emit({O::kCommit, 0, weight, step, 0, 0, static_cast<uint8_t>(exact)});
  for (auto write : writes) p.Emit(write);
  return p;
}

}  // namespace tinylamb
