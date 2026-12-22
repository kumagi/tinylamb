/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/ir_editor.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cstring>
#include <utility>

#include "common/hash.hpp"

namespace tinylamb {
namespace {

using Kind = LambScalar::Kind;
using Inst = LambScalar::Inst;
using DerivedKind = LambScalar::DerivedKind;

uint64_t HashBytes64(std::string_view sv) noexcept {
  uint64_t h = SplitMix64(static_cast<uint64_t>(sv.size()));
  size_t i = 0;
  while (i + sizeof(uint64_t) <= sv.size()) {
    uint64_t w = 0;
    std::memcpy(&w, sv.data() + i, sizeof(w));
    h = HashCombine64(h, SplitMix64Finalizer(w));
    i += sizeof(uint64_t);
  }
  if (i < sv.size()) {
    uint64_t tail = 0;
    std::memcpy(&tail, sv.data() + i, sv.size() - i);
    h = HashCombine64(h, SplitMix64Finalizer(tail));
  }
  return h;
}

template <class Visit>
void VisitRawOperands(const Inst& inst,
                      const std::vector<uint32_t>& extra_operands,
                      Visit&& visit) {
  switch (inst.kind) {
    case Kind::kInput:
    case Kind::kFrameSlot:
    case Kind::kImm:
    case Kind::kNull:
    case Kind::kDerivedFrame:
      return;
    case Kind::kSelect:
    case Kind::kInRange:
      visit(inst.lhs);
      visit(extra_operands[inst.rhs]);
      visit(extra_operands[inst.rhs + 1U]);
      return;
    case Kind::kCallBuiltin:
      visit(inst.lhs);
      if (inst.arity == 2) {
        visit(inst.rhs);
      } else if (inst.arity >= 3) {
        for (uint8_t k = 1; k < inst.arity; ++k) {
          visit(extra_operands[inst.rhs + (k - 1U)]);
        }
      }
      return;
    case Kind::kBinary:
    case Kind::kNullIf:
    case Kind::kCoalesce:
    case Kind::kIfError:
      visit(inst.lhs);
      visit(inst.rhs);
      return;
    case Kind::kMask:
    case Kind::kUnary:
    case Kind::kIsError:
    case Kind::kNullIfError:
    case Kind::kCast:
    case Kind::kSafeCast:
    case Kind::kPromoteNumeric:
    case Kind::kInSet:
    case Kind::kEmptyIn:
    case Kind::kCheckBool:
    case Kind::kCaseLut:
      visit(inst.lhs);
      return;
  }
}

AnalysisMask InvalidationForScalar(const Inst& inst) noexcept {
  switch (inst.kind) {
    case Kind::kMask:
      return AnalysisMask::kG1Scope | AnalysisMask::kG2Data |
             AnalysisMask::kG3Demand | AnalysisMask::kG4Error;
    case Kind::kDerivedFrame:
      return AnalysisMask::kG1Scope | AnalysisMask::kG4Error |
             AnalysisMask::kG5Repr;
    case Kind::kInput:
      return AnalysisMask::kG1Scope | AnalysisMask::kG2Data |
             AnalysisMask::kG3Demand | AnalysisMask::kG5Repr;
    default:
      return AnalysisMask::kG1Scope | AnalysisMask::kG2Data |
             AnalysisMask::kG3Demand | AnalysisMask::kG4Error |
             AnalysisMask::kG6Traits;
  }
}

}  // namespace

ScalarEditor::ScalarEditor(Options opts)
    : opts_(opts), explicit_outputs_(opts.preserve_explicit_outputs) {}

std::optional<ScalarEditor> ScalarEditor::FromProgram(
    const LambScalar& program, Options opts, bool preserve_implicit_root_inst) {
  if (!program.Valid()) return std::nullopt;
  ScalarEditor ed(opts);
  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  ed.num_inputs_ = program.num_inputs;
  ed.num_frame_slots_ = program.num_frame_slots;
  ed.num_derived_ = program.num_derived;
  ed.imm_words_ = program.imm_words;
  ed.explicit_outputs_ =
      !program.outputs.empty() || opts.preserve_explicit_outputs;

  if (program.num_derived > 0) {
    for (const Inst& inst : program.code) {
      if (inst.kind == Kind::kDerivedFrame) {
        ed.pinned_slots_.push_back(inst.rhs);
      }
    }
    std::sort(ed.pinned_slots_.begin(), ed.pinned_slots_.end());
    ed.pinned_slots_.erase(
        std::unique(ed.pinned_slots_.begin(), ed.pinned_slots_.end()),
        ed.pinned_slots_.end());
  }

  ed.nodes_.reserve(n);
  ed.fwd_.reserve(n);
  ed.use_head_.reserve(n);
  ed.use_tail_.reserve(n);
  ed.use_count_.reserve(n);
  ed.dirty_seen_.reserve(n);

  std::vector<uint32_t> remap(n, kInvalidId);
  std::vector<uint32_t> extra_buf;
  size_t imported_dead = 0;
  for (size_t i = 0; i < n; ++i) {
    const Inst& orig = program.code[i];
    if (orig.kind == Kind::kDerivedFrame) {
      // Preserve single-root derived descriptors and live explicit-output ones.
      if (program.outputs.empty() || meta[i].IsLive()) {
        remap[i] = ed.Emit(orig, {}, LambScalar::kRootMask, false,
                           /*allow_hash_cons=*/false);
      } else {
        ++imported_dead;
      }
      continue;
    }
    if (!meta[i].IsLive()) {
      ++imported_dead;
      continue;
    }
    const uint32_t raw_m = program.MaskOf(i);
    const uint32_t cur_m = raw_m == LambScalar::kRootMask
                               ? LambScalar::kRootMask
                               : remap[raw_m - 1U] + 1U;
    Inst inst = orig;
    extra_buf.clear();
    switch (inst.kind) {
      case Kind::kInput:
      case Kind::kFrameSlot:
      case Kind::kImm:
      case Kind::kNull:
      case Kind::kDerivedFrame:
        break;
      case Kind::kSelect:
        inst.lhs = remap[inst.lhs];
        extra_buf.push_back(remap[program.SelectThen(i)]);
        extra_buf.push_back(remap[program.SelectElse(i)]);
        break;
      case Kind::kInRange:
        inst.lhs = remap[inst.lhs];
        extra_buf.push_back(remap[program.InRangeLo(i)]);
        extra_buf.push_back(remap[program.InRangeHi(i)]);
        break;
      case Kind::kCallBuiltin:
        inst.lhs = remap[inst.lhs];
        if (inst.arity == 2) {
          inst.rhs = remap[inst.rhs];
        } else if (inst.arity >= 3) {
          extra_buf.reserve(inst.arity - 1U);
          for (uint8_t k = 1; k < inst.arity; ++k) {
            extra_buf.push_back(remap[program.CallArg(i, k)]);
          }
        }
        break;
      case Kind::kBinary:
      case Kind::kNullIf:
      case Kind::kCoalesce:
      case Kind::kIfError:
        inst.lhs = remap[inst.lhs];
        inst.rhs = remap[inst.rhs];
        break;
      case Kind::kMask:
      case Kind::kUnary:
      case Kind::kIsError:
      case Kind::kNullIfError:
      case Kind::kCast:
      case Kind::kSafeCast:
      case Kind::kPromoteNumeric:
      case Kind::kInSet:
      case Kind::kEmptyIn:
      case Kind::kCheckBool:
      case Kind::kCaseLut:
        inst.lhs = remap[inst.lhs];
        break;
    }
    const bool allow_hc =
        !(preserve_implicit_root_inst && program.outputs.empty() && i + 1 == n);
    remap[i] =
        ed.Emit(inst, extra_buf, cur_m, meta[i].NeedsSliceDesc(), allow_hc);
  }

  if (program.outputs.empty()) {
    ed.outputs_ = {remap[n - 1U]};
  } else {
    ed.outputs_.reserve(program.outputs.size());
    for (const uint32_t r : program.outputs) {
      ed.outputs_.push_back(remap[r]);
    }
  }
  ed.imported_dead_ = imported_dead;
  ed.last_dce_eliminated_ = imported_dead;
  ed.dirty_analyses_ = (ed.hash_cons_hits_ > 0 || ed.canonicalized_count_ > 0 ||
                        imported_dead > 0)
                           ? AnalysisMask::kAll
                           : AnalysisMask::kNone;
  ed.ClearDirtyNodes();
  ed.topo_dirty_ = false;
  return ed;
}

uint32_t ScalarEditor::Resolve(uint32_t id) const noexcept {
  assert(id < fwd_.size());
  while (fwd_[id] != id) {
    const uint32_t next = fwd_[id];
    fwd_[id] = fwd_[next];
    id = next;
  }
  return id;
}

uint32_t ScalarEditor::ResolveMask(uint32_t mask_id) const noexcept {
  if (mask_id == LambScalar::kRootMask) return LambScalar::kRootMask;
  return Resolve(mask_id - 1U) + 1U;
}

void ScalarEditor::RecordDirtyNode(uint32_t id) {
  if (id < dirty_seen_.size() && dirty_seen_[id] == 0) {
    dirty_seen_[id] = 1;
    dirty_nodes_.push_back(id);
  }
}

void ScalarEditor::AddUse(uint32_t def, uint32_t user) {
  const uint32_t r = Resolve(def);
  const auto edge_id = static_cast<uint32_t>(use_edges_.size());
  use_edges_.push_back(UseEdge{.user = user, .next = kInvalidId});
  if (use_tail_[r] == kInvalidId) {
    use_head_[r] = edge_id;
  } else {
    use_edges_[use_tail_[r]].next = edge_id;
  }
  use_tail_[r] = edge_id;
  ++use_count_[r];
}

void ScalarEditor::PinFrameSlot(uint32_t slot) {
  const auto it =
      std::lower_bound(pinned_slots_.begin(), pinned_slots_.end(), slot);
  if (it == pinned_slots_.end() || *it != slot) {
    pinned_slots_.insert(it, slot);
  }
}

bool ScalarEditor::IsPinnedSlot(uint32_t slot) const noexcept {
  return std::binary_search(pinned_slots_.begin(), pinned_slots_.end(), slot);
}

std::string_view ScalarEditor::SliceImm(const Inst& inst) const noexcept {
  if (inst.rhs == 0) return {};
  return {reinterpret_cast<const char*>(imm_words_.data() + inst.lhs),
          inst.rhs};
}

bool ScalarEditor::MaskDominates(uint32_t ancestor,
                                 uint32_t node) const noexcept {
  ancestor = ResolveMask(ancestor);
  node = ResolveMask(node);
  if (ancestor == LambScalar::kRootMask) return true;
  size_t steps = 0;
  const size_t limit = nodes_.size() + 1U;
  while (node != ancestor && node != LambScalar::kRootMask && steps < limit) {
    node = ResolveMask(nodes_[node - 1U].mask_id);
    ++steps;
  }
  return node == ancestor;
}

uint64_t ScalarEditor::HashNode(const Inst& inst,
                                std::span<const uint32_t> extra,
                                uint32_t mask_id) const noexcept {
  uint64_t h = SplitMix64((static_cast<uint64_t>(opts_.domain_id) << 32U) |
                          (static_cast<uint64_t>(opts_.regime) << 16U) |
                          (static_cast<uint64_t>(opts_.collation) << 8U) |
                          static_cast<uint64_t>(inst.kind));
  const uint64_t tags =
      static_cast<uint64_t>(inst.op) |
      (static_cast<uint64_t>(inst.type) << 8U) |
      (static_cast<uint64_t>(inst.unary) << 16U) |
      (static_cast<uint64_t>(inst.arity) << 24U) |
      (static_cast<uint64_t>(inst.predicate_result ? 1U : 0U) << 32U) |
      (static_cast<uint64_t>(inst.builtin) << 40U);
  h = HashCombine64(h, SplitMix64Finalizer(tags));
  switch (inst.kind) {
    case Kind::kInput:
      if (inst.lhs < opts_.input_columns.size()) {
        h = HashCombine64(h, 1ULL);
        h = HashCombine64(h, SplitMix64Finalizer(static_cast<uint64_t>(
                                 opts_.input_columns[inst.lhs])));
      } else {
        h = HashCombine64(h, 0ULL);
        h = HashCombine64(h, SplitMix64Finalizer(inst.lhs));
      }
      break;
    case Kind::kFrameSlot:
      if (!opts_.trust_frame_slot_eq_group) {
        h = HashCombine64(h, SplitMix64Finalizer(inst.lhs));
      } else {
        h = HashCombine64(h, SplitMix64Finalizer(inst.rhs));
        if (IsPinnedSlot(inst.lhs)) {
          h = HashCombine64(h, SplitMix64Finalizer(uint64_t{inst.lhs} + 1ULL));
        }
      }
      break;
    case Kind::kImm:
      if (LambScalar::SliceInput(inst.type)) {
        h = HashCombine64(h, HashBytes64(SliceImm(inst)));
      } else {
        const size_t wc = LambScalar::ImmWordCount(inst.type, inst.rhs);
        for (size_t w = 0; w < wc; ++w) {
          h = HashCombine64(h, SplitMix64Finalizer(std::bit_cast<uint64_t>(
                                   imm_words_[inst.lhs + w])));
        }
      }
      break;
    case Kind::kNull:
      break;
    case Kind::kDerivedFrame:
      h = HashCombine64(h, (uint64_t{inst.lhs} << 32U) | inst.rhs);
      break;
    case Kind::kMask:
      h = HashCombine64(h, (uint64_t{inst.lhs} << 32U) | mask_id);
      break;
    case Kind::kSelect:
    case Kind::kInRange:
      h = HashCombine64(h, inst.lhs);
      for (const uint32_t e : extra) h = HashCombine64(h, e);
      break;
    case Kind::kCaseLut: {
      h = HashCombine64(h, inst.lhs);
      const size_t wc = LambScalar::CaseLutWordCount(imm_words_[inst.rhs + 1U]);
      for (size_t w = 0; w < wc; ++w) {
        h = HashCombine64(h, SplitMix64Finalizer(std::bit_cast<uint64_t>(
                                 imm_words_[inst.rhs + w])));
      }
      break;
    }
    case Kind::kCallBuiltin:
      h = HashCombine64(h, inst.lhs);
      if (inst.arity == 2) {
        h = HashCombine64(h, inst.rhs);
      } else if (inst.arity >= 3) {
        for (const uint32_t e : extra) h = HashCombine64(h, e);
      }
      break;
    case Kind::kInSet:
    case Kind::kCast:
    case Kind::kSafeCast:
    case Kind::kPromoteNumeric:
    case Kind::kBinary:
    case Kind::kNullIf:
    case Kind::kCoalesce:
    case Kind::kIfError:
      h = HashCombine64(h, (uint64_t{inst.lhs} << 32U) | inst.rhs);
      break;
    case Kind::kUnary:
    case Kind::kIsError:
    case Kind::kNullIfError:
    case Kind::kEmptyIn:
    case Kind::kCheckBool:
      h = HashCombine64(h, inst.lhs);
      break;
  }
  return h;
}

bool ScalarEditor::SameNode(uint32_t cand_id, const Inst& inst,
                            std::span<const uint32_t> extra,
                            uint32_t mask_id) const noexcept {
  const Node& cn = nodes_[cand_id];
  const Inst& ci = cn.inst;
  if (ci.kind != inst.kind || ci.op != inst.op || ci.type != inst.type ||
      ci.unary != inst.unary || ci.builtin != inst.builtin ||
      ci.arity != inst.arity || ci.predicate_result != inst.predicate_result) {
    return false;
  }
  switch (inst.kind) {
    case Kind::kInput: {
      const bool c_phys = ci.lhs < opts_.input_columns.size();
      const bool i_phys = inst.lhs < opts_.input_columns.size();
      if (c_phys != i_phys) return false;
      return c_phys
                 ? opts_.input_columns[ci.lhs] == opts_.input_columns[inst.lhs]
                 : ci.lhs == inst.lhs;
    }
    case Kind::kFrameSlot: {
      if (!opts_.trust_frame_slot_eq_group) return ci.lhs == inst.lhs;
      if (ci.rhs != inst.rhs) return false;
      const bool cp = IsPinnedSlot(ci.lhs);
      const bool ip = IsPinnedSlot(inst.lhs);
      if (cp != ip) return false;
      return !cp || ci.lhs == inst.lhs;
    }
    case Kind::kImm:
      if (LambScalar::SliceInput(inst.type)) {
        return ci.rhs == inst.rhs && SliceImm(ci) == SliceImm(inst);
      } else {
        const size_t wc = LambScalar::ImmWordCount(inst.type, inst.rhs);
        for (size_t w = 0; w < wc; ++w) {
          if (imm_words_[ci.lhs + w] != imm_words_[inst.lhs + w]) return false;
        }
        return true;
      }
    case Kind::kNull:
      return true;
    case Kind::kDerivedFrame:
      return ci.lhs == inst.lhs && ci.rhs == inst.rhs;
    case Kind::kMask:
      return Resolve(ci.lhs) == inst.lhs && ResolveMask(cn.mask_id) == mask_id;
    case Kind::kSelect:
    case Kind::kInRange:
      return extra.size() == 2 && Resolve(ci.lhs) == inst.lhs &&
             Resolve(extra_operands_[ci.rhs]) == extra[0] &&
             Resolve(extra_operands_[ci.rhs + 1U]) == extra[1];
    case Kind::kCaseLut: {
      if (Resolve(ci.lhs) != inst.lhs) return false;
      const size_t wc = LambScalar::CaseLutWordCount(imm_words_[inst.rhs + 1U]);
      if (LambScalar::CaseLutWordCount(imm_words_[ci.rhs + 1U]) != wc) {
        return false;
      }
      for (size_t w = 0; w < wc; ++w) {
        if (imm_words_[ci.rhs + w] != imm_words_[inst.rhs + w]) return false;
      }
      return true;
    }
    case Kind::kCallBuiltin:
      if (Resolve(ci.lhs) != inst.lhs) return false;
      if (inst.arity == 1) return true;
      if (inst.arity == 2) return Resolve(ci.rhs) == inst.rhs;
      if (extra.size() != static_cast<size_t>(inst.arity) - 1U) return false;
      for (size_t k = 0; k < extra.size(); ++k) {
        if (Resolve(extra_operands_[ci.rhs + k]) != extra[k]) return false;
      }
      return true;
    case Kind::kInSet:
    case Kind::kCast:
    case Kind::kSafeCast:
    case Kind::kPromoteNumeric:
      return Resolve(ci.lhs) == inst.lhs && ci.rhs == inst.rhs;
    case Kind::kBinary:
    case Kind::kNullIf:
    case Kind::kCoalesce:
    case Kind::kIfError:
      return Resolve(ci.lhs) == inst.lhs && Resolve(ci.rhs) == inst.rhs;
    case Kind::kUnary:
    case Kind::kIsError:
    case Kind::kNullIfError:
    case Kind::kEmptyIn:
    case Kind::kCheckBool:
      return Resolve(ci.lhs) == inst.lhs;
  }
  return false;
}

uint32_t ScalarEditor::Emit(Inst inst, std::span<const uint32_t> extra,
                            uint32_t mask_id, bool needs_slice_desc,
                            bool allow_hash_cons) {
  const uint32_t cur_m = ResolveMask(mask_id);
  std::array<uint32_t, UINT8_MAX> resolved_extra_buf{};
  std::span<const uint32_t> resolved_extra;

  switch (inst.kind) {
    case Kind::kInput:
      if (inst.lhs < UINT32_MAX) {
        num_inputs_ = std::max(num_inputs_, inst.lhs + 1U);
      }
      break;
    case Kind::kFrameSlot:
      if (inst.lhs < UINT32_MAX) {
        num_frame_slots_ = std::max(num_frame_slots_, inst.lhs + 1U);
      }
      if (inst.rhs < UINT32_MAX) {
        num_frame_slots_ = std::max(num_frame_slots_, inst.rhs + 1U);
      }
      break;
    case Kind::kDerivedFrame:
      if (inst.lhs < UINT32_MAX) {
        num_derived_ = std::max(num_derived_, inst.lhs + 1U);
      }
      if (inst.rhs < UINT32_MAX) {
        num_frame_slots_ = std::max(num_frame_slots_, inst.rhs + 1U);
      }
      PinFrameSlot(inst.rhs);
      break;
    case Kind::kImm:
    case Kind::kNull:
      break;
    case Kind::kSelect:
    case Kind::kInRange:
      assert(extra.size() == 2);
      inst.lhs = Resolve(inst.lhs);
      resolved_extra_buf[0] = Resolve(extra[0]);
      resolved_extra_buf[1] = Resolve(extra[1]);
      resolved_extra = {resolved_extra_buf.data(), 2};
      break;
    case Kind::kCallBuiltin:
      inst.lhs = Resolve(inst.lhs);
      if (inst.arity == 2) {
        inst.rhs = Resolve(inst.rhs);
        if (opts_.canonicalize_builtin_binary) {
          if (const auto bop = LambScalar::CanonicalBinaryForBuiltin(
                  inst.builtin, nodes_[inst.lhs].inst.type,
                  nodes_[inst.rhs].inst.type)) {
            inst = Inst(Kind::kBinary, inst.lhs, inst.rhs, *bop, inst.type);
            ++canonicalized_count_;
          }
        }
      } else if (inst.arity >= 3) {
        const size_t need = static_cast<size_t>(inst.arity) - 1U;
        assert(extra.size() == need && need <= resolved_extra_buf.size());
        for (size_t k = 0; k < need; ++k) {
          resolved_extra_buf[k] = Resolve(extra[k]);
        }
        resolved_extra = {resolved_extra_buf.data(), need};
      }
      break;
    case Kind::kInSet:
      inst.lhs = Resolve(inst.lhs);
      if (inst.rhs < UINT32_MAX) {
        num_frame_slots_ = std::max(num_frame_slots_, inst.rhs + 1U);
      }
      break;
    case Kind::kBinary:
    case Kind::kNullIf:
    case Kind::kCoalesce:
    case Kind::kIfError:
      inst.lhs = Resolve(inst.lhs);
      inst.rhs = Resolve(inst.rhs);
      break;
    case Kind::kMask:
    case Kind::kUnary:
    case Kind::kIsError:
    case Kind::kNullIfError:
    case Kind::kCast:
    case Kind::kSafeCast:
    case Kind::kPromoteNumeric:
    case Kind::kEmptyIn:
    case Kind::kCheckBool:
    case Kind::kCaseLut:
      inst.lhs = Resolve(inst.lhs);
      break;
  }

  const bool do_hc =
      opts_.hash_cons && allow_hash_cons && inst.kind != Kind::kDerivedFrame;
  uint64_t h = 0;
  if (do_hc) {
    h = HashNode(inst, resolved_extra, cur_m);
    if (const auto it = table_.find(h); it != table_.end()) {
      for (const uint32_t cand : it->second) {
        if (fwd_[cand] != cand) continue;
        if (!SameNode(cand, inst, resolved_extra, cur_m)) continue;
        const uint32_t cand_m = ResolveMask(nodes_[cand].mask_id);
        if (inst.kind != Kind::kMask && !MaskDominates(cand_m, cur_m)) {
          continue;
        }
        // Never force eager LambStageArena slice materialization in a strictly
        // wider mask that did not already materialize the literal.
        if (LambScalar::IsLiteralLeaf(inst.kind) &&
            LambScalar::SliceInput(inst.type) && needs_slice_desc &&
            !nodes_[cand].needs_slice_desc) {
          if (cand_m != cur_m) continue;
          nodes_[cand].needs_slice_desc = true;
        }
        ++hash_cons_hits_;
        return cand;
      }
    }
  }

  if (!resolved_extra.empty()) {
    inst.rhs = static_cast<uint32_t>(extra_operands_.size());
    extra_operands_.insert(extra_operands_.end(), resolved_extra.begin(),
                           resolved_extra.end());
  }
  const auto id = static_cast<uint32_t>(nodes_.size());
  nodes_.push_back(Node{inst, cur_m, needs_slice_desc});
  fwd_.push_back(id);
  use_head_.push_back(kInvalidId);
  use_tail_.push_back(kInvalidId);
  use_count_.push_back(0);
  dirty_seen_.push_back(0);

  if (cur_m != LambScalar::kRootMask) {
    AddUse(cur_m - 1U, id);
  }
  VisitRawOperands(inst, extra_operands_, [&](uint32_t op) { AddUse(op, id); });
  if (do_hc) {
    table_[h].push_back(id);
  }
  dirty_analyses_ |= InvalidationForScalar(inst);
  RecordDirtyNode(id);
  return id;
}

uint32_t ScalarEditor::AddInput(uint32_t slot, ValueType type,
                                bool predicate_result, uint32_t mask_id) {
  Inst inst(Kind::kInput, slot, 0, {}, type);
  inst.predicate_result = predicate_result;
  return Emit(inst, {}, mask_id);
}

uint32_t ScalarEditor::AddFrameSlot(uint32_t slot, uint32_t eq_group,
                                    ValueType type, uint32_t mask_id,
                                    bool needs_slice_desc) {
  return Emit(Inst(Kind::kFrameSlot, slot, eq_group, {}, type), {}, mask_id,
              needs_slice_desc);
}

uint32_t ScalarEditor::AddImmFixed(ValueType type, int64_t bits,
                                   uint32_t mask_id) {
  assert(LambScalar::FixedWidth(type));
  const size_t saved = imm_words_.size();
  const size_t prev_nodes = nodes_.size();
  imm_words_.push_back(bits);
  const uint32_t id = Emit(
      Inst(Kind::kImm, static_cast<uint32_t>(saved), 0, {}, type), {}, mask_id);
  if (nodes_.size() == prev_nodes) {
    imm_words_.resize(saved);
  }
  return id;
}

uint32_t ScalarEditor::AddImmSlice(ValueType type, std::string_view bytes,
                                   uint32_t mask_id, bool needs_slice_desc) {
  assert(LambScalar::SliceInput(type) && bytes.size() <= UINT32_MAX);
  const size_t saved = imm_words_.size();
  const size_t prev_nodes = nodes_.size();
  const auto len = static_cast<uint32_t>(bytes.size());
  const size_t wc = LambScalar::ImmWordCount(type, len);
  if (wc > 0) {
    imm_words_.resize(saved + wc, 0);
    std::memcpy(imm_words_.data() + saved, bytes.data(), bytes.size());
  }
  const uint32_t id =
      Emit(Inst(Kind::kImm, static_cast<uint32_t>(saved), len, {}, type), {},
           mask_id, needs_slice_desc);
  if (nodes_.size() == prev_nodes) {
    imm_words_.resize(saved);
  }
  return id;
}

uint32_t ScalarEditor::AddNull(ValueType type, bool predicate_result,
                               uint32_t mask_id) {
  Inst inst(Kind::kNull, 0, 0, {}, type);
  inst.predicate_result = predicate_result;
  return Emit(inst, {}, mask_id);
}

uint32_t ScalarEditor::AddDerived(DerivedKind dk, uint32_t derived_slot,
                                  uint32_t src_frame_slot, ValueType domain) {
  return Emit(Inst::MakeDerived(dk, derived_slot, src_frame_slot, domain), {},
              LambScalar::kRootMask, false, /*allow_hash_cons=*/false);
}

uint32_t ScalarEditor::AddMask(LambScalar::MaskOp op, uint32_t operand,
                               uint32_t parent_mask) {
  return Emit(Inst::MakeMask(op, operand), {}, parent_mask) + 1U;
}

uint32_t ScalarEditor::AddUnary(UnaryOperation op, uint32_t operand,
                                ValueType type, uint32_t mask_id) {
  return Emit(Inst(Kind::kUnary, operand, 0, {}, type, op), {}, mask_id);
}

uint32_t ScalarEditor::AddBinary(BinaryOperation op, uint32_t lhs, uint32_t rhs,
                                 ValueType type, uint32_t mask_id) {
  return Emit(Inst(Kind::kBinary, lhs, rhs, op, type), {}, mask_id);
}

uint32_t ScalarEditor::AddSelect(uint32_t cond, uint32_t then_id,
                                 uint32_t else_id, ValueType type,
                                 bool predicate_result, uint32_t mask_id) {
  Inst inst(Kind::kSelect, cond, 0, {}, type);
  inst.predicate_result = predicate_result;
  const uint32_t arms[2] = {then_id, else_id};
  return Emit(inst, arms, mask_id);
}

uint32_t ScalarEditor::AddInRange(uint32_t value_id, uint32_t lo_id,
                                  uint32_t hi_id, uint8_t flags,
                                  uint32_t mask_id) {
  const uint32_t bounds[2] = {lo_id, hi_id};
  return Emit(Inst::MakeInRange(value_id, 0, flags), bounds, mask_id);
}

uint32_t ScalarEditor::AddCaseLut(uint32_t key_id,
                                  const LambScalar::CaseLutView& lut,
                                  uint32_t mask_id) {
  assert(lut.span >= 1 && lut.span <= LambScalar::kCaseLutMaxSpan);
  const size_t saved = imm_words_.size();
  const size_t prev_nodes = nodes_.size();
  imm_words_.push_back(lut.base);
  imm_words_.push_back(LambScalar::PackCaseLutMeta(
      lut.span, lut.null_mask, lut.else_is_null, lut.all_byte_values));
  imm_words_.push_back(lut.else_val);
  for (uint8_t s = 0; s < lut.span; ++s) {
    imm_words_.push_back(lut.values[s]);
  }
  const uint32_t id = Emit(
      Inst::MakeCaseLut(key_id, static_cast<uint32_t>(saved)), {}, mask_id);
  if (nodes_.size() == prev_nodes) {
    imm_words_.resize(saved);
  }
  return id;
}

uint32_t ScalarEditor::AddCall(ScalarFunctionId builtin,
                               std::span<const uint32_t> args, ValueType type,
                               uint32_t mask_id) {
  assert(!args.empty() && args.size() <= UINT8_MAX);
  const auto argc = static_cast<uint8_t>(args.size());
  if (argc == 1) {
    return Emit(Inst(Kind::kCallBuiltin, args[0], 0, {}, type, {}, builtin, 1),
                {}, mask_id);
  }
  if (argc == 2) {
    return Emit(
        Inst(Kind::kCallBuiltin, args[0], args[1], {}, type, {}, builtin, 2),
        {}, mask_id);
  }
  return Emit(Inst(Kind::kCallBuiltin, args[0], 0, {}, type, {}, builtin, argc),
              args.subspan(1), mask_id);
}

bool ScalarEditor::ReplaceAllUsesWith(uint32_t old_id, uint32_t new_id) {
  if (old_id >= nodes_.size() || new_id >= nodes_.size()) return false;
  const uint32_t src = Resolve(old_id);
  const uint32_t dst = Resolve(new_id);
  if (src == dst) return false;
  const Inst& si = nodes_[src].inst;
  const Inst& di = nodes_[dst].inst;
  if (si.kind == Kind::kDerivedFrame || di.kind == Kind::kDerivedFrame) {
    return false;
  }
  if ((si.kind == Kind::kMask) != (di.kind == Kind::kMask)) return false;
  if (si.type != di.type) return false;

  // O(1) forwarding + O(1) intrusive use-list splice.
  fwd_[src] = dst;
  if (use_head_[src] != kInvalidId) {
    if (use_tail_[dst] == kInvalidId) {
      use_head_[dst] = use_head_[src];
    } else {
      use_edges_[use_tail_[dst]].next = use_head_[src];
    }
    use_tail_[dst] = use_tail_[src];
    use_count_[dst] += use_count_[src];
    use_head_[src] = kInvalidId;
    use_tail_[src] = kInvalidId;
    use_count_[src] = 0;
  }
  topo_dirty_ = true;
  dirty_analyses_ |= InvalidationForScalar(si) | InvalidationForScalar(di);
  RecordDirtyNode(src);
  RecordDirtyNode(dst);
  return true;
}

void ScalarEditor::SetOutputs(std::span<const uint32_t> roots,
                              bool explicit_outputs) {
  outputs_.assign(roots.begin(), roots.end());
  explicit_outputs_ = explicit_outputs || opts_.preserve_explicit_outputs;
  dirty_analyses_ |= AnalysisMask::kG3Demand;
  topo_dirty_ = true;
}

void ScalarEditor::SetSingleRoot(uint32_t root) {
  outputs_.assign(1, root);
  explicit_outputs_ = opts_.preserve_explicit_outputs;
  dirty_analyses_ |= AnalysisMask::kG3Demand;
  topo_dirty_ = true;
}

void ScalarEditor::MarkClean(AnalysisMask mask) noexcept {
  dirty_analyses_ = static_cast<AnalysisMask>(
      static_cast<uint8_t>(dirty_analyses_) & ~static_cast<uint8_t>(mask));
}

void ScalarEditor::ClearDirtyNodes() noexcept {
  for (const uint32_t id : dirty_nodes_) {
    dirty_seen_[id] = 0;
  }
  dirty_nodes_.clear();
}

std::optional<LambScalar> ScalarEditor::Commit() {
  if (outputs_.empty() || nodes_.empty()) return std::nullopt;
  const size_t n = nodes_.size();
  std::vector<uint32_t> roots;
  roots.reserve(outputs_.size());
  for (const uint32_t r : outputs_) {
    if (r >= n) return std::nullopt;
    const uint32_t rr = Resolve(r);
    if (!LambScalar::IsValueKind(nodes_[rr].inst.kind)) return std::nullopt;
    roots.push_back(rr);
  }

  const bool use_explicit = explicit_outputs_ || roots.size() > 1U;
  std::vector<uint32_t> order;
  order.reserve(n);
  bool emitted_in_order = false;
  if (!topo_dirty_) {
    // Preserve original ascending 0..n-1 sibling order when no RAUW/root edit
    // invalidated topology, avoiding same-row kMayFatal vs kMaySqlError flips
    // and unnecessary JIT cache-key churn.
    std::vector<uint8_t> live(n, 0);
    for (const uint32_t root : roots) live[root] = 1;
    bool in_order = true;
    for (size_t u = n; u-- > 0 && in_order;) {
      if (live[u] == 0) continue;
      const uint32_t m = ResolveMask(nodes_[u].mask_id);
      if (m != LambScalar::kRootMask) {
        const uint32_t d = m - 1U;
        if (d >= u) {
          in_order = false;
          break;
        }
        live[d] = 1;
      }
      VisitRawOperands(nodes_[u].inst, extra_operands_, [&](uint32_t op) {
        const uint32_t d = Resolve(op);
        if (d >= u) {
          in_order = false;
        } else {
          live[d] = 1;
        }
      });
    }
    if (in_order) {
      for (uint32_t u = 0; u < n; ++u) {
        if (live[u] != 0) order.push_back(u);
      }
      if (use_explicit || (!order.empty() && order.back() == roots[0])) {
        emitted_in_order = true;
      } else {
        order.clear();
      }
    }
  }

  if (!emitted_in_order) {
    // Iterative 3-color post-order DFS: 0 = unvisited, 1 = on stack, 2 = done.
    // Guarantees topological order after arbitrary RAUW (including dst > user)
    // and places a single implicit root last.
    std::vector<uint8_t> color(n, 0);
    struct Frame {
      uint32_t id;
      bool expanded;
    };
    std::vector<Frame> stack;
    std::vector<uint32_t> deps;
    for (const uint32_t root : roots) {
      if (color[root] == 2) continue;
      stack.push_back(Frame{root, false});
      while (!stack.empty()) {
        Frame& top = stack.back();
        const uint32_t u = top.id;
        if (top.expanded) {
          stack.pop_back();
          if (color[u] != 2) {
            color[u] = 2;
            order.push_back(u);
          }
          continue;
        }
        if (color[u] == 2) {
          stack.pop_back();
          continue;
        }
        if (color[u] == 1) {
          return std::nullopt;  // Cycle introduced by RAUW.
        }
        color[u] = 1;
        top.expanded = true;
        deps.clear();
        const uint32_t m = ResolveMask(nodes_[u].mask_id);
        if (m != LambScalar::kRootMask) {
          deps.push_back(m - 1U);
        }
        VisitRawOperands(nodes_[u].inst, extra_operands_,
                         [&](uint32_t op) { deps.push_back(Resolve(op)); });
        // Push in reverse so earlier operands are emitted first.
        for (size_t k = deps.size(); k-- > 0;) {
          const uint32_t d = deps[k];
          if (color[d] == 1) return std::nullopt;
          if (color[d] == 0) stack.push_back(Frame{d, false});
        }
      }
    }
  }

  const bool single_leaf_root =
      !use_explicit && order.size() == 1U &&
      (nodes_[order[0]].inst.kind == Kind::kInput ||
       LambScalar::ConstantLeaf(nodes_[order[0]].inst));

  // Collect referenced derived-descriptor keys when pruning is required.
  std::vector<uint64_t> used_derived;
  if (num_derived_ > 0 && use_explicit) {
    const auto lookup = [this](uint32_t id) -> const Inst& {
      return nodes_[Resolve(id)].inst;
    };
    for (const uint32_t u : order) {
      LambScalar::ForEachDerivedUseOf(
          nodes_[u].inst, lookup, [&](DerivedKind dk, uint32_t src_slot) {
            used_derived.push_back(LambScalar::DerivedUseKey(dk, src_slot));
          });
    }
    std::sort(used_derived.begin(), used_derived.end());
  }

  LambScalar out;
  out.num_inputs = num_inputs_;
  out.num_frame_slots = num_frame_slots_;
  out.num_derived = num_derived_;
  out.imm_words = imm_words_;
  out.code.reserve(order.size() + num_derived_);
  out.masks.reserve(order.size() + num_derived_);

  // Emit retained kDerivedFrame nodes first so code.back() is always a value
  // instruction (and the implicit single root stays last).
  size_t kept_derived = 0;
  size_t total_derived = 0;
  if (num_derived_ > 0) {
    for (const Node& nd : nodes_) {
      if (nd.inst.kind != Kind::kDerivedFrame) continue;
      ++total_derived;
      if (single_leaf_root) continue;
      if (use_explicit) {
        const uint64_t key =
            LambScalar::DerivedUseKey(nd.inst.GetDerivedKind(), nd.inst.rhs);
        if (!std::binary_search(used_derived.begin(), used_derived.end(),
                                key)) {
          continue;
        }
      }
      out.code.push_back(nd.inst);
      out.masks.push_back(LambScalar::kRootMask);
      ++kept_derived;
    }
  }

  std::vector<uint32_t> compact(n, kInvalidId);
  bool any_masked = false;
  for (const uint32_t u : order) {
    const auto new_id = static_cast<uint32_t>(out.code.size());
    compact[u] = new_id;
    Inst inst = nodes_[u].inst;
    switch (inst.kind) {
      case Kind::kInput:
      case Kind::kFrameSlot:
      case Kind::kImm:
      case Kind::kNull:
      case Kind::kDerivedFrame:
        break;
      case Kind::kSelect:
      case Kind::kInRange: {
        inst.lhs = compact[Resolve(inst.lhs)];
        const auto off = static_cast<uint32_t>(out.extra_operands.size());
        out.extra_operands.push_back(
            compact[Resolve(extra_operands_[inst.rhs])]);
        out.extra_operands.push_back(
            compact[Resolve(extra_operands_[inst.rhs + 1U])]);
        inst.rhs = off;
        break;
      }
      case Kind::kCallBuiltin:
        inst.lhs = compact[Resolve(inst.lhs)];
        if (inst.arity == 2) {
          inst.rhs = compact[Resolve(inst.rhs)];
        } else if (inst.arity >= 3) {
          const auto off = static_cast<uint32_t>(out.extra_operands.size());
          for (uint8_t k = 1; k < inst.arity; ++k) {
            out.extra_operands.push_back(
                compact[Resolve(extra_operands_[inst.rhs + (k - 1U)])]);
          }
          inst.rhs = off;
        }
        break;
      case Kind::kBinary:
      case Kind::kNullIf:
      case Kind::kCoalesce:
      case Kind::kIfError:
        inst.lhs = compact[Resolve(inst.lhs)];
        inst.rhs = compact[Resolve(inst.rhs)];
        break;
      case Kind::kMask:
      case Kind::kUnary:
      case Kind::kIsError:
      case Kind::kNullIfError:
      case Kind::kCast:
      case Kind::kSafeCast:
      case Kind::kPromoteNumeric:
      case Kind::kInSet:
      case Kind::kEmptyIn:
      case Kind::kCheckBool:
      case Kind::kCaseLut:
        inst.lhs = compact[Resolve(inst.lhs)];
        break;
    }
    const uint32_t rm = ResolveMask(nodes_[u].mask_id);
    const uint32_t nm = rm == LambScalar::kRootMask ? LambScalar::kRootMask
                                                    : compact[rm - 1U] + 1U;
    any_masked = any_masked || nm != LambScalar::kRootMask;
    out.code.push_back(inst);
    out.masks.push_back(nm);
  }
  if (!any_masked) out.masks.clear();
  if (use_explicit) {
    out.outputs.reserve(roots.size());
    for (const uint32_t r : roots) {
      out.outputs.push_back(compact[r]);
    }
  }
  if (!out.Valid()) return std::nullopt;

  const size_t total_non_derived = n - total_derived;
  last_dce_eliminated_ = imported_dead_ + (total_non_derived - order.size()) +
                         (total_derived - kept_derived);
  topo_dirty_ = false;
  return out;
}

// ============================================================================
// StageEditor
// ============================================================================

StageEditor::StageEditor(StageProgram stage) : stage_(std::move(stage)) {
  if (stage_.domains.empty()) {
    stage_.domains.push_back(
        StageProgram::Domain{0, DomainKind::kBase, LambScalar::kRootMask});
  }
}

AnalysisMask StageEditor::InvalidationFor(StageProgram::OpKind kind) noexcept {
  using F = StageProgram::OpFamily;
  switch (StageProgram::FamilyOf(kind)) {
    case F::kScanCol:
    case F::kDecode:
    case F::kGather:
      return AnalysisMask::kG1Scope | AnalysisMask::kG3Demand |
             AnalysisMask::kG5Repr;
    case F::kConst:
      return AnalysisMask::kG1Scope | AnalysisMask::kG2Data;
    case F::kMask:
    case F::kDomain:
    case F::kCompact:
      return AnalysisMask::kG1Scope | AnalysisMask::kG2Data |
             AnalysisMask::kG3Demand | AnalysisMask::kG4Error;
    case F::kBarrier:
      return AnalysisMask::kG2Data | AnalysisMask::kG4Error;
    case F::kOutStore:
    case F::kSwcScatter:
      return AnalysisMask::kG3Demand | AnalysisMask::kG5Repr;
    case F::kKey:
    case F::kHash:
      return AnalysisMask::kG1Scope | AnalysisMask::kG2Data |
             AnalysisMask::kG3Demand | AnalysisMask::kG5Repr;
    case F::kScalar:
    case F::kRuntimeFilter:
    case F::kHashTable:
    case F::kAgg:
    case F::kTopN:
    case F::kCall:
      return AnalysisMask::kAll;
  }
  return AnalysisMask::kAll;
}

void StageEditor::Invalidate(AnalysisMask mask) noexcept {
  dirty_analyses_ |= mask;
  stage_.regions.clear();
  stage_.rof_planned = false;
}

uint32_t StageEditor::EnsureScanCol(size_t phys_col, AliasSetId alias_set,
                                    ErrorRegime regime) {
  for (size_t i = 0; i < stage_.input_cols.size(); ++i) {
    if (stage_.input_cols[i] == phys_col) {
      return static_cast<uint32_t>(i);
    }
  }
  const auto slot = static_cast<uint32_t>(stage_.input_cols.size());
  stage_.input_cols.push_back(phys_col);
  size_t pos = 0;
  while (pos < stage_.ops.size() &&
         stage_.ops[pos].kind == StageProgram::OpKind::kScanCol) {
    ++pos;
  }
  stage_.ops.insert(stage_.ops.begin() + static_cast<ptrdiff_t>(pos),
                    StageProgram::Op{
                        .kind = StageProgram::OpKind::kScanCol,
                        .regime = regime,
                        .domain_in = 0,
                        .domain_out = 0,
                        .scalar_id = slot,
                        .aux = alias_set,
                    });
  Invalidate(InvalidationFor(StageProgram::OpKind::kScanCol));
  return slot;
}

uint32_t StageEditor::AddDomain(uint32_t parent, DomainKind kind) {
  const auto id = static_cast<uint32_t>(stage_.domains.size());
  stage_.domains.push_back(
      StageProgram::Domain{parent, kind, LambScalar::kRootMask});
  Invalidate(AnalysisMask::kG1Scope | AnalysisMask::kG3Demand);
  return id;
}

size_t StageEditor::AppendOpBeforeBarrier(StageProgram::Op op) {
  size_t pos = stage_.ops.size();
  const bool has_barrier =
      pos > 0 && stage_.ops.back().kind == StageProgram::OpKind::kErrorBarrier;
  if (has_barrier) {
    --pos;
  }
  const AnalysisMask mask = InvalidationFor(op.kind);
  const uint32_t new_dom = op.domain_out;
  stage_.ops.insert(stage_.ops.begin() + static_cast<ptrdiff_t>(pos), op);
  if (has_barrier) {
    stage_.ops.back().domain_in = new_dom;
    stage_.ops.back().domain_out = new_dom;
  }
  Invalidate(mask);
  return pos;
}

bool StageEditor::InsertOp(size_t index, StageProgram::Op op) {
  if (index > stage_.ops.size()) return false;
  const AnalysisMask mask = InvalidationFor(op.kind);
  stage_.ops.insert(stage_.ops.begin() + static_cast<ptrdiff_t>(index), op);
  Invalidate(mask);
  return true;
}

bool StageEditor::ReplaceOp(size_t index, StageProgram::Op op) {
  if (index >= stage_.ops.size()) return false;
  const AnalysisMask mask =
      InvalidationFor(stage_.ops[index].kind) | InvalidationFor(op.kind);
  stage_.ops[index] = op;
  Invalidate(mask);
  return true;
}

bool StageEditor::EraseOp(size_t index) {
  if (index >= stage_.ops.size()) return false;
  const AnalysisMask mask = InvalidationFor(stage_.ops[index].kind);
  stage_.ops.erase(stage_.ops.begin() + static_cast<ptrdiff_t>(index));
  Invalidate(mask);
  return true;
}

void StageEditor::SetBarrierMode(StageProgram::BarrierMode mode,
                                 ErrorRegime regime) {
  const auto aux = static_cast<uint32_t>(mode);
  if (!stage_.ops.empty() &&
      stage_.ops.back().kind == StageProgram::OpKind::kErrorBarrier) {
    const uint32_t dom = stage_.ops.size() > 1U
                             ? stage_.ops[stage_.ops.size() - 2U].domain_out
                             : 0U;
    stage_.ops.back().domain_in = dom;
    stage_.ops.back().domain_out = dom;
    stage_.ops.back().aux = aux;
    stage_.ops.back().regime = regime;
  } else {
    const uint32_t dom = stage_.ops.empty() ? 0U : stage_.ops.back().domain_out;
    stage_.ops.push_back(StageProgram::Op{
        .kind = StageProgram::OpKind::kErrorBarrier,
        .regime = regime,
        .domain_in = dom,
        .domain_out = dom,
        .scalar_id = 0,
        .aux = aux,
    });
  }
  Invalidate(InvalidationFor(StageProgram::OpKind::kErrorBarrier));
}

void StageEditor::MarkClean(AnalysisMask mask) noexcept {
  dirty_analyses_ = static_cast<AnalysisMask>(
      static_cast<uint8_t>(dirty_analyses_) & ~static_cast<uint8_t>(mask));
}

std::optional<StageProgram> StageEditor::Commit() const {
  if (!stage_.Valid()) return std::nullopt;
  return stage_;
}

}  // namespace tinylamb
