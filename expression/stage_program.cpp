/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/stage_program.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
#include <string>
#include <string_view>

#include "expression/tile_builtin.hpp"

namespace tinylamb {
namespace {

[[nodiscard]] bool ValidRegime(ErrorRegime regime) noexcept {
  switch (regime) {
    case ErrorRegime::kStrict:
    case ErrorRegime::kPermissiveConj:
    case ErrorRegime::kSuppressed:
      return true;
  }
  return false;
}

[[nodiscard]] std::string_view RegimeName(ErrorRegime regime) noexcept {
  switch (regime) {
    case ErrorRegime::kStrict:
      return "strict";
    case ErrorRegime::kPermissiveConj:
      return "permissive_conj";
    case ErrorRegime::kSuppressed:
      return "suppressed";
  }
  return "unknown";
}

[[nodiscard]] size_t RootCount(const LambScalar& program) noexcept {
  return program.outputs.empty() ? 1U : program.outputs.size();
}

void EmitCallTileOps(const LambScalar& frame, uint32_t domain,
                     ErrorRegime regime, std::vector<StageProgram::Op>& ops) {
  for (size_t i = 0; i < frame.code.size(); ++i) {
    const LambScalar::Inst& inst = frame.code[i];
    if (inst.kind != LambScalar::Kind::kCallBuiltin ||
        frame.IsInlineBuiltin(i) || !SupportsTileBuiltin(inst.builtin)) {
      continue;
    }
    ops.push_back(StageProgram::Op{
        .kind = StageProgram::OpKind::kCallTile,
        .regime = regime,
        .domain_in = domain,
        .domain_out = domain,
        .scalar_id = static_cast<uint32_t>(inst.builtin),
        .aux = inst.arity,
    });
  }
}

[[nodiscard]] bool ValidCutReason(StageProgram::CutReason reason) noexcept {
  using enum StageProgram::CutReason;
  switch (reason) {
    case kNone:
    case kRandomAccess:
    case kSelectivityDrop:
    case kExpand:
    case kExternalOrBarrier:
    case kRegisterOrIcachePressure:
    case kHitMiss:
      return true;
  }
  return false;
}

[[nodiscard]] std::string_view CutReasonName(
    StageProgram::CutReason reason) noexcept {
  using enum StageProgram::CutReason;
  switch (reason) {
    case kNone:
      return "none";
    case kRandomAccess:
      return "rand";
    case kSelectivityDrop:
      return "sel";
    case kExpand:
      return "expand";
    case kExternalOrBarrier:
      return "barrier";
    case kRegisterOrIcachePressure:
      return "pressure";
    case kHitMiss:
      return "hit_miss";
  }
  return "unknown";
}

}  // namespace

StageProgram StageProgram::Build(const LambScalar* filter,
                                 std::span<const LambScalar* const> projections,
                                 std::span<const size_t> in_cols,
                                 std::span<const size_t> out_slots,
                                 std::span<const Passthrough> pass,
                                 ErrorRegime regime) {
  StageProgram stage;
  stage.domains.push_back(Domain{0, DomainKind::kBase, LambScalar::kRootMask});
  stage.input_cols.assign(in_cols.begin(), in_cols.end());
  stage.output_slots.assign(out_slots.begin(), out_slots.end());
  stage.passthrough.assign(pass.begin(), pass.end());
  stage.ops.reserve(in_cols.size() + (filter ? 1U : 0U) + projections.size() +
                    1U);

  for (size_t i = 0; i < in_cols.size(); ++i) {
    stage.ops.push_back(Op{
        .kind = OpKind::kScanCol,
        .regime = regime,
        .domain_in = 0,
        .domain_out = 0,
        .scalar_id = static_cast<uint32_t>(i),
        .aux = kInputAliasSet,
    });
  }

  uint32_t cur_domain = 0;
  bool can_sink = true;
  if (filter != nullptr) {
    can_sink = can_sink && filter->CanSinkErrors();
    EmitCallTileOps(*filter, cur_domain, regime, stage.ops);
    const uint32_t next_domain = static_cast<uint32_t>(stage.domains.size());
    stage.domains.push_back(
        Domain{cur_domain, DomainKind::kSubset, LambScalar::kRootMask});
    const uint32_t root_id =
        filter->code.empty() ? 0U
                             : static_cast<uint32_t>(filter->code.size() - 1U);
    stage.ops.push_back(Op{
        .kind = OpKind::kFilter,
        .regime = regime,
        .domain_in = cur_domain,
        .domain_out = next_domain,
        .scalar_id = 0,
        .aux = root_id,
    });
    cur_domain = next_domain;
  }

  const uint32_t frame_base = filter != nullptr ? 1U : 0U;
  for (size_t i = 0; i < projections.size(); ++i) {
    const LambScalar* proj = projections[i];
    const uint32_t roots =
        proj != nullptr ? static_cast<uint32_t>(RootCount(*proj)) : 0U;
    can_sink = can_sink && (proj != nullptr && proj->CanSinkErrors());
    stage.ops.push_back(Op{
        .kind = OpKind::kProject,
        .regime = regime,
        .domain_in = cur_domain,
        .domain_out = cur_domain,
        .scalar_id = frame_base + static_cast<uint32_t>(i),
        .aux = roots,
    });
    if (proj != nullptr) {
      EmitCallTileOps(*proj, cur_domain, regime, stage.ops);
    }
  }

  const auto mode = can_sink ? BarrierMode::kPostLoop : BarrierMode::kPerLane;
  stage.ops.push_back(Op{
      .kind = OpKind::kErrorBarrier,
      .regime = regime,
      .domain_in = cur_domain,
      .domain_out = cur_domain,
      .scalar_id = 0,
      .aux = static_cast<uint32_t>(mode),
  });
  return stage;
}

StageProgram StageProgram::BuildReduce(
    const LambScalar* filter, std::span<const LambScalar* const> projections,
    std::span<const uint32_t> agg_expr_indices, bool grouped,
    std::span<const size_t> in_cols, size_t key_count, ErrorRegime regime) {
  StageProgram stage = Build(filter, projections, in_cols, {}, {}, regime);
  if (stage.domains.empty() || stage.ops.empty()) return stage;
  const uint32_t cur_dom = static_cast<uint32_t>(stage.domains.size() - 1U);
  Op barrier = stage.ops.back();
  stage.ops.pop_back();
  if (grouped) {
    if (filter == nullptr && projections.empty()) {
      barrier.aux = static_cast<uint32_t>(BarrierMode::kPerLane);
    }
    if (key_count > 0) {
      const uint32_t key_aux = static_cast<uint32_t>(
          std::min<size_t>(key_count, std::numeric_limits<uint32_t>::max()));
      stage.ops.push_back(Op{
          .kind = OpKind::kKeyPack,
          .regime = regime,
          .domain_in = cur_dom,
          .domain_out = cur_dom,
          .scalar_id = 0,
          .aux = key_aux,
      });
      stage.ops.push_back(Op{
          .kind = OpKind::kHash,
          .regime = regime,
          .domain_in = cur_dom,
          .domain_out = cur_dom,
          .scalar_id = 0,
          .aux = key_aux,
      });
    }
    stage.ops.push_back(Op{
        .kind = OpKind::kHtUpsertHit,
        .regime = regime,
        .domain_in = cur_dom,
        .domain_out = cur_dom,
        .scalar_id = 0,
        .aux = 0,
    });
  }
  for (size_t a = 0; a < agg_expr_indices.size(); ++a) {
    stage.ops.push_back(Op{
        .kind = OpKind::kAggUpdate,
        .regime = regime,
        .domain_in = cur_dom,
        .domain_out = cur_dom,
        .scalar_id = static_cast<uint32_t>(a),
        .aux = agg_expr_indices[a],
    });
  }
  stage.ops.push_back(barrier);
  return stage;
}

StageProgram StageProgram::BuildHtProbe(HtLayout layout, HtProbeOut out) {
  StageProgram stage;
  stage.domains.push_back(Domain{0, DomainKind::kBase, LambScalar::kRootMask});
  stage.input_cols.push_back(0);
  const auto push = [&](OpKind kind, uint32_t aux) {
    stage.ops.push_back(Op{.kind = kind,
                           .regime = ErrorRegime::kStrict,
                           .domain_in = 0,
                           .domain_out = 0,
                           .scalar_id = 0,
                           .aux = aux});
  };
  push(OpKind::kScanCol, kInputAliasSet);
  if (layout == HtLayout::kFlatAoS16 || layout == HtLayout::kSwiss16) {
    push(OpKind::kHash, 0);  // K14 canonical seed 0 (HashInt64)
  }
  push(OpKind::kHtProbe, static_cast<uint32_t>(layout));
  if (out == HtProbeOut::kPairs || out == HtProbeOut::kFirstHitExpand ||
      out == HtProbeOut::kStarStep) {
    push(OpKind::kCompact, 0);
  }
  push(OpKind::kOutStore, static_cast<uint32_t>(out));
  push(OpKind::kErrorBarrier, static_cast<uint32_t>(BarrierMode::kPerLane));
  return stage;
}

StageProgram StageProgram::BuildHtInsertBuild(HtLayout layout) {
  StageProgram stage;
  stage.domains.push_back(Domain{0, DomainKind::kBase, LambScalar::kRootMask});
  stage.input_cols.push_back(0);
  const auto push = [&](OpKind kind, uint32_t aux) {
    stage.ops.push_back(Op{.kind = kind,
                           .regime = ErrorRegime::kStrict,
                           .domain_in = 0,
                           .domain_out = 0,
                           .scalar_id = 0,
                           .aux = aux});
  };
  push(OpKind::kScanCol, kInputAliasSet);
  if (layout == HtLayout::kFlatAoS16 || layout == HtLayout::kSwiss16) {
    push(OpKind::kHash, 0);
  }
  push(OpKind::kHtInsertBuild, static_cast<uint32_t>(layout));
  push(OpKind::kErrorBarrier, static_cast<uint32_t>(BarrierMode::kPerLane));
  return stage;
}

StageProgram StageProgram::BuildEncoded(
    const LambScalar* filter, std::span<const LambScalar* const> projections,
    std::span<const EncodedReadSpec> read_specs, ErrorRegime regime,
    std::span<const EncodedRfSpec> rf_specs, bool has_active_mask) {
  StageProgram stage;
  stage.domains.push_back(Domain{0, DomainKind::kBase, LambScalar::kRootMask});
  stage.input_cols.reserve(read_specs.size());
  for (size_t i = 0; i < read_specs.size(); ++i) {
    stage.input_cols.push_back(i);
    stage.ops.push_back(Op{.kind = OpKind::kScanCol,
                           .regime = regime,
                           .domain_in = 0,
                           .domain_out = 0,
                           .scalar_id = static_cast<uint32_t>(i),
                           .aux = kInputAliasSet});
    const EncodedReadSpec& rs = read_specs[i];
    if (rs.kind == EncodedReadKind::kConst) {
      stage.ops.push_back(Op{.kind = OpKind::kConst,
                             .regime = regime,
                             .domain_in = 0,
                             .domain_out = 0,
                             .scalar_id = static_cast<uint32_t>(i),
                             .aux = static_cast<uint32_t>(rs.const_is_null)});
    } else if (rs.kind == EncodedReadKind::kDict ||
               rs.kind == EncodedReadKind::kRle ||
               rs.kind == EncodedReadKind::kForBp) {
      stage.ops.push_back(Op{.kind = OpKind::kDecode,
                             .regime = regime,
                             .domain_in = 0,
                             .domain_out = 0,
                             .scalar_id = static_cast<uint32_t>(i),
                             .aux = static_cast<uint32_t>(rs.kind)});
    } else if (rs.kind == EncodedReadKind::kRowRef) {
      stage.ops.push_back(Op{.kind = OpKind::kGather,
                             .regime = regime,
                             .domain_in = 0,
                             .domain_out = 0,
                             .scalar_id = static_cast<uint32_t>(i),
                             .aux = rs.width_spec});
    }
  }
  uint32_t cur_dom = 0;
  uint32_t frame_idx = 0;
  if (has_active_mask) {
    stage.ops.push_back(Op{.kind = OpKind::kMaskOp,
                           .regime = regime,
                           .domain_in = cur_dom,
                           .domain_out = cur_dom,
                           .scalar_id = 0,
                           .aux = static_cast<uint32_t>(MaskSubOp::kAnd)});
  }
  if (filter != nullptr) {
    const uint32_t next_dom = static_cast<uint32_t>(stage.domains.size());
    stage.domains.push_back(
        Domain{cur_dom, DomainKind::kSubset, LambScalar::kRootMask});
    const uint32_t root_id =
        filter->code.empty() ? 0U
                             : static_cast<uint32_t>(filter->code.size() - 1U);
    stage.ops.push_back(Op{.kind = OpKind::kFilter,
                           .regime = regime,
                           .domain_in = cur_dom,
                           .domain_out = next_dom,
                           .scalar_id = frame_idx++,
                           .aux = root_id});
    cur_dom = next_dom;
    for (size_t i = 0; i < rf_specs.size(); ++i) {
      stage.ops.push_back(Op{.kind = OpKind::kRfApply,
                             .regime = regime,
                             .domain_in = cur_dom,
                             .domain_out = cur_dom,
                             .scalar_id = rf_specs[i].col_idx,
                             .aux = static_cast<uint32_t>(i)});
    }
    stage.ops.push_back(Op{.kind = OpKind::kCompact,
                           .regime = regime,
                           .domain_in = cur_dom,
                           .domain_out = cur_dom,
                           .scalar_id = 0,
                           .aux = 0});
  }
  for (const LambScalar* proj : projections) {
    const uint32_t roots =
        proj == nullptr ? 0U
                        : (proj->outputs.empty()
                               ? 1U
                               : static_cast<uint32_t>(proj->outputs.size()));
    stage.ops.push_back(Op{.kind = OpKind::kProject,
                           .regime = regime,
                           .domain_in = cur_dom,
                           .domain_out = cur_dom,
                           .scalar_id = frame_idx++,
                           .aux = std::max<uint32_t>(1U, roots)});
  }
  stage.ops.push_back(Op{.kind = OpKind::kOutStore,
                         .regime = regime,
                         .domain_in = cur_dom,
                         .domain_out = cur_dom,
                         .scalar_id = 0,
                         .aux = 0});
  stage.ops.push_back(Op{.kind = OpKind::kErrorBarrier,
                         .regime = regime,
                         .domain_in = cur_dom,
                         .domain_out = cur_dom,
                         .scalar_id = 0,
                         .aux = static_cast<uint32_t>(BarrierMode::kPerLane)});
  return stage;
}

bool StageProgram::Valid() const noexcept {
  if (domains.empty() || domains.size() > UINT32_MAX || ops.empty() ||
      input_cols.size() > UINT32_MAX)
    return false;
  if (domains[0].parent != 0 || domains[0].kind != DomainKind::kBase ||
      domains[0].mask_id != LambScalar::kRootMask)
    return false;
  for (size_t d = 1; d < domains.size(); ++d) {
    const DomainKind dk = domains[d].kind;
    if (domains[d].parent >= d ||
        (dk != DomainKind::kSubset && dk != DomainKind::kWeighted &&
         dk != DomainKind::kExpand && dk != DomainKind::kGroup) ||
        domains[d].mask_id != LambScalar::kRootMask)
      return false;
  }

  uint32_t cur_domain = 0;
  uint32_t defined_domains = 1;
  bool saw_filter = false;
  bool saw_project = false;
  bool saw_barrier = false;
  size_t total_roots = 0;
  for (size_t i = 0; i < ops.size(); ++i) {
    const Op& op = ops[i];
    if (!ValidRegime(op.regime) || op.domain_in >= defined_domains ||
        op.domain_out >= domains.size())
      return false;
    switch (op.kind) {
      case OpKind::kScanCol:
        if (saw_filter || saw_project || saw_barrier || cur_domain != 0 ||
            op.domain_in != 0 || op.domain_out != 0 ||
            op.scalar_id >= input_cols.size() ||
            op.aux == ReprFacts::kUnknownAliasSet)
          return false;
        break;
      case OpKind::kFilter:
        if (saw_filter || saw_project || saw_barrier ||
            op.domain_in != cur_domain || op.domain_out != defined_domains ||
            domains[op.domain_out].parent != op.domain_in ||
            domains[op.domain_out].kind != DomainKind::kSubset ||
            op.scalar_id != 0)
          return false;
        cur_domain = op.domain_out;
        ++defined_domains;
        saw_filter = true;
        break;
      case OpKind::kDomainWeight:
      case OpKind::kDomainExpand: {
        const DomainKind want = op.kind == OpKind::kDomainWeight
                                    ? DomainKind::kWeighted
                                    : DomainKind::kExpand;
        if (saw_barrier || op.domain_in != cur_domain ||
            op.domain_out != defined_domains ||
            domains[op.domain_out].parent != op.domain_in ||
            domains[op.domain_out].kind != want)
          return false;
        cur_domain = op.domain_out;
        ++defined_domains;
        break;
      }
      case OpKind::kRfApply:
      case OpKind::kAggFinalize: {
        if (saw_barrier || op.domain_in != cur_domain) return false;
        if (op.domain_out != cur_domain) {
          const DomainKind want = op.kind == OpKind::kRfApply
                                      ? DomainKind::kSubset
                                      : DomainKind::kGroup;
          if (op.domain_out != defined_domains ||
              domains[op.domain_out].parent != op.domain_in ||
              domains[op.domain_out].kind != want)
            return false;
          cur_domain = op.domain_out;
          ++defined_domains;
        }
        break;
      }
      case OpKind::kMaskOp:
        if (saw_barrier || op.domain_in != cur_domain ||
            op.domain_out != cur_domain ||
            op.aux > static_cast<uint32_t>(MaskSubOp::kPhi))
          return false;
        break;
      case OpKind::kCallRow:
        if (saw_barrier || op.domain_in != cur_domain ||
            op.domain_out != cur_domain || op.aux > UINT8_MAX)
          return false;
        break;
      case OpKind::kDecode:
      case OpKind::kGather:
      case OpKind::kCompact:
      case OpKind::kConst:
      case OpKind::kKeyPack:
      case OpKind::kKeyNorm:
      case OpKind::kHash:
      case OpKind::kRfInsert:
      case OpKind::kHtProbe:
      case OpKind::kHtUpsertHit:
      case OpKind::kHtInsertBuild:
      case OpKind::kAggUpdate:
      case OpKind::kTopnFence:
      case OpKind::kTopnOffer:
      case OpKind::kSwcScatter:
      case OpKind::kOutStore:
      case OpKind::kGuardAssume:
        if (saw_barrier || op.domain_in != cur_domain ||
            op.domain_out != cur_domain)
          return false;
        break;
      case OpKind::kProject:
        if (saw_barrier || op.domain_in != cur_domain ||
            op.domain_out != cur_domain || op.aux == 0)
          return false;
        total_roots += op.aux;
        saw_project = true;
        break;
      case OpKind::kCallTile:
        if (saw_barrier || op.domain_in != cur_domain ||
            op.domain_out != cur_domain ||
            op.scalar_id > std::numeric_limits<uint16_t>::max() ||
            !SupportsTileBuiltin(static_cast<ScalarFunctionId>(op.scalar_id)) ||
            op.aux > UINT8_MAX)
          return false;
        break;
      case OpKind::kErrorBarrier:
        if (saw_barrier || op.domain_in != cur_domain ||
            op.domain_out != cur_domain || op.scalar_id != 0 ||
            (op.aux != static_cast<uint32_t>(BarrierMode::kPerLane) &&
             op.aux != static_cast<uint32_t>(BarrierMode::kPostLoop)))
          return false;
        saw_barrier = true;
        break;
      default:
        return false;
    }
  }
  if (!saw_barrier || ops.back().kind != OpKind::kErrorBarrier ||
      defined_domains != domains.size())
    return false;
  if (!output_slots.empty() && output_slots.size() != total_roots) return false;
  if (!output_slots.empty() || !passthrough.empty()) {
    const size_t n = output_slots.size() + passthrough.size();
    constexpr size_t kInlineSlots = 64;
    std::array<size_t, kInlineSlots> small_slots;
    std::unique_ptr<size_t[]> big_slots;
    size_t* slots = small_slots.data();
    if (n > kInlineSlots) {
      big_slots.reset(new (std::nothrow) size_t[n]);
      if (!big_slots) return false;
      slots = big_slots.get();
    }
    size_t k = 0;
    for (const size_t s : output_slots) slots[k++] = s;
    for (const Passthrough& p : passthrough) slots[k++] = p.out_slot;
    std::sort(slots, slots + n);
    for (size_t i = 1; i < n; ++i)
      if (slots[i] == slots[i - 1]) return false;
  }
  if (rof_planned && regions.empty()) return false;
  if (!regions.empty()) {
    constexpr uint32_t kTileAlign = 64;
    constexpr uint32_t kMaxK5bTile = 1024;
    size_t cursor = 0;
    for (size_t i = 0; i < regions.size(); ++i) {
      const KernelRegion& r = regions[i];
      if (r.op_begin != cursor || r.op_end <= r.op_begin ||
          r.op_end > ops.size() || !ValidCutReason(r.entry_cut))
        return false;
      if (i == 0 && r.entry_cut != CutReason::kNone) return false;
      if (i > 0 && r.entry_cut == CutReason::kNone) return false;
      if (r.domain_in != ops[r.op_begin].domain_in ||
          r.domain_out != ops[r.op_end - 1].domain_out)
        return false;
      if (r.tile_rows == 0 || (r.tile_rows % kTileAlign) != 0) return false;
      if (r.uses_k5b_window && r.tile_rows > kMaxK5bTile) return false;
      cursor = r.op_end;
    }
    if (cursor != ops.size()) return false;
  }
  return true;
}

bool StageProgram::ValidFor(const LambScalar* filter,
                            std::span<const LambScalar* const> projections,
                            size_t agg_count, bool grouped) const noexcept {
  if (!Valid()) return false;
  if (grouped && agg_count == 0) return false;
  if (filter != nullptr &&
      (!filter->Valid() || !filter->IsPredicate() || !filter->outputs.empty()))
    return false;
  for (const LambScalar* proj : projections) {
    if (proj == nullptr || !proj->Valid() ||
        (!proj->outputs.empty() && projections.size() != 1U))
      return false;
  }

  const uint32_t frame_base = filter != nullptr ? 1U : 0U;
  bool saw_filter = false;
  bool saw_upsert = false;
  bool saw_agg_finalize = false;
  bool saw_call_row = false;
  bool any_post_loop = false;
  size_t proj_idx = 0;
  size_t agg_ops = 0;
  for (const Op& op : ops) {
    if (op.regime != ErrorRegime::kStrict) return false;
    if (!IsLoopFusable(op.kind)) return false;
    switch (op.kind) {
      case OpKind::kScanCol:
      case OpKind::kCallTile:
      case OpKind::kConst:
      case OpKind::kGather:
      case OpKind::kMaskOp:
      case OpKind::kCompact:
      case OpKind::kRfApply:
        break;
      case OpKind::kDecode:
        if (!input_cols.empty() && op.scalar_id >= input_cols.size())
          return false;
        break;
      case OpKind::kCallRow:
        saw_call_row = true;
        break;
      case OpKind::kFilter:
        if (filter == nullptr || op.aux != filter->code.size() - 1U)
          return false;
        saw_filter = true;
        break;
      case OpKind::kProject:
        if (proj_idx >= projections.size() ||
            op.scalar_id != frame_base + static_cast<uint32_t>(proj_idx) ||
            op.aux != RootCount(*projections[proj_idx]))
          return false;
        ++proj_idx;
        break;
      case OpKind::kKeyPack:
      case OpKind::kHash:
        if (saw_upsert || agg_ops != 0) return false;
        break;
      case OpKind::kKeyNorm:
      case OpKind::kTopnFence:
        if (grouped || agg_ops != 0) return false;
        break;
      case OpKind::kHtProbe:
      case OpKind::kHtInsertBuild:
        if (grouped) return false;
        break;
      case OpKind::kErrorBarrier:
        if (op.aux == static_cast<uint32_t>(BarrierMode::kPostLoop)) {
          any_post_loop = true;
        }
        break;
      case OpKind::kHtUpsertHit:
        if (!grouped || saw_upsert || agg_ops != 0 || op.scalar_id != 0)
          return false;
        saw_upsert = true;
        break;
      case OpKind::kAggUpdate:
        if (agg_count == 0 || saw_agg_finalize || (grouped && !saw_upsert) ||
            op.scalar_id != agg_ops)
          return false;
        ++agg_ops;
        break;
      case OpKind::kAggFinalize:
        if (agg_count == 0 || agg_ops != agg_count || saw_agg_finalize)
          return false;
        saw_agg_finalize = true;
        break;
      case OpKind::kOutStore:
        if (!output_slots.empty() && op.scalar_id >= output_slots.size())
          return false;
        break;
      case OpKind::kGuardAssume:
      case OpKind::kDomainWeight:
      case OpKind::kDomainExpand:
      case OpKind::kRfInsert:
      case OpKind::kTopnOffer:
      case OpKind::kSwcScatter:
        return false;
    }
  }
  if (saw_filter != (filter != nullptr) || proj_idx != projections.size() ||
      agg_ops != agg_count || saw_upsert != grouped)
    return false;

  if (any_post_loop || CanSinkErrors()) {
    if (saw_call_row) return false;
    if (filter != nullptr && !filter->CanSinkErrors()) return false;
    for (const LambScalar* proj : projections)
      if (!proj->CanSinkErrors()) return false;
  }
  return true;
}

bool StageProgram::CanSinkErrors() const noexcept {
  bool saw_barrier = false;
  for (const Op& op : ops) {
    if (op.kind != OpKind::kErrorBarrier) continue;
    saw_barrier = true;
    if (op.aux != static_cast<uint32_t>(BarrierMode::kPostLoop)) return false;
  }
  return saw_barrier;
}

std::string StageProgram::Explain() const {
  size_t scans = 0;
  size_t filters = 0;
  size_t projects = 0;
  size_t call_tiles = 0;
  size_t call_rows = 0;
  size_t compacts = 0;
  size_t keys = 0;
  size_t hashes = 0;
  size_t upserts = 0;
  size_t aggs = 0;
  size_t roots = 0;
  size_t other_ops = 0;
  ErrorRegime regime = ErrorRegime::kStrict;
  for (const Op& op : ops) {
    switch (op.kind) {
      case OpKind::kScanCol:
        ++scans;
        break;
      case OpKind::kFilter:
        ++filters;
        break;
      case OpKind::kProject:
        ++projects;
        roots += op.aux;
        break;
      case OpKind::kCallTile:
        ++call_tiles;
        break;
      case OpKind::kCallRow:
        ++call_rows;
        break;
      case OpKind::kCompact:
        ++compacts;
        break;
      case OpKind::kKeyPack:
        keys += op.aux > 0 ? op.aux : 1U;
        break;
      case OpKind::kHash:
        ++hashes;
        break;
      case OpKind::kHtUpsertHit:
        ++upserts;
        break;
      case OpKind::kAggUpdate:
        ++aggs;
        break;
      case OpKind::kErrorBarrier:
        regime = op.regime;
        break;
      case OpKind::kDecode:
      case OpKind::kGather:
      case OpKind::kMaskOp:
      case OpKind::kDomainWeight:
      case OpKind::kDomainExpand:
      case OpKind::kConst:
      case OpKind::kKeyNorm:
      case OpKind::kRfApply:
      case OpKind::kRfInsert:
      case OpKind::kHtProbe:
      case OpKind::kHtInsertBuild:
      case OpKind::kAggFinalize:
      case OpKind::kTopnFence:
      case OpKind::kTopnOffer:
      case OpKind::kSwcScatter:
      case OpKind::kOutStore:
      case OpKind::kGuardAssume:
        ++other_ops;
        break;
    }
  }
  std::string out = "stage(domains=";
  out += std::to_string(domains.size());
  out += ",scan=";
  out += std::to_string(scans);
  if (filters > 0) {
    out += ",filter=";
    out += std::to_string(filters);
  }
  if (projects > 0) {
    out += ",project=";
    out += std::to_string(roots);
  }
  if (compacts > 0) {
    out += ",compact=";
    out += std::to_string(compacts);
  }
  if (keys > 0) {
    out += ",key=";
    out += std::to_string(keys);
  }
  if (hashes > 0) {
    out += ",hash=";
    out += std::to_string(hashes);
  }
  if (upserts > 0) {
    out += ",upsert=";
    out += std::to_string(upserts);
  }
  if (aggs > 0) {
    out += ",agg=";
    out += std::to_string(aggs);
  }
  if (call_tiles > 0) {
    out += ",call_tile=";
    out += std::to_string(call_tiles);
  }
  if (call_rows > 0) {
    out += ",call_row=";
    out += std::to_string(call_rows);
  }
  if (other_ops > 0) {
    out += ",other=";
    out += std::to_string(other_ops);
  }
  if (!passthrough.empty()) {
    out += ",pass=";
    out += std::to_string(passthrough.size());
  }
  out += ",barrier=";
  out += CanSinkErrors() ? "post_loop" : "per_lane";
  out += ",regime=";
  out += RegimeName(regime);
  out += ')';
  return out;
}

std::string StageProgram::ExplainRegions() const {
  if (regions.empty()) return {};
  uint32_t min_tile = regions.front().tile_rows;
  uint32_t max_tile = min_tile;
  for (const KernelRegion& r : regions) {
    min_tile = std::min(min_tile, r.tile_rows);
    max_tile = std::max(max_tile, r.tile_rows);
  }
  std::string out = "rof(regions=";
  out += std::to_string(regions.size());
  out += ",tile=";
  out += std::to_string(min_tile);
  if (max_tile != min_tile) {
    out += "..";
    out += std::to_string(max_tile);
  }
  if (regions.size() > 1) {
    out += ",cuts=";
    for (size_t i = 1; i < regions.size(); ++i) {
      if (i > 1) out += '+';
      out += CutReasonName(regions[i].entry_cut);
    }
  }
  out += ')';
  return out;
}

}  // namespace tinylamb
