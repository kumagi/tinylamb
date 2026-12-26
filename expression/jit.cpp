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

JitInt64Kernels::JitInt64Kernels(shared_ptr<Impl> impl, bool cache_hit)
    : impl_(std::move(impl)), cache_hit_(cache_hit) {}
JitInt64Kernels::JitInt64Kernels(JitInt64Kernels&&) noexcept = default;
JitInt64Kernels& JitInt64Kernels::operator=(JitInt64Kernels&&) noexcept =
    default;
JitInt64Kernels::~JitInt64Kernels() = default;
bool JitInt64Kernels::Available() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  return true;
#else
  return false;
#endif
}
bool JitInt64Kernels::WarmStageVariantForTest(uint8_t variant) const noexcept {
#ifdef TINYLAMB_HAS_LLVM
  if (!impl_) return false;
  if (!impl_->is_stage) {
    return impl_->packed_selection != nullptr;
  }
  if (variant >= Impl::kVariantCount) return false;
  auto v = static_cast<Impl::Variant>(variant);
  if (impl_->input_slots.empty() && v == Impl::Variant::kWarm) {
    v = Impl::Variant::kHot;
  }
  const auto vidx = static_cast<size_t>(v);
  if (v == Impl::Variant::kHot && impl_->recipe &&
      impl_->recipe->is_hot_iota_filter) {
    return true;
  }
  if (impl_->variant_fns[vidx].load(std::memory_order_acquire) != nullptr) {
    return true;
  }
  return impl_->EnsureVariant(v, /*block_if_busy=*/true) != nullptr;
#else
  (void)variant;
  return false;
#endif
}
OptK JitInt64Kernels::CompileSelection(
    const LambScalar& filter,
    span<const LambScalar::DecimalInput> decimal_inputs,
    const StageProgram* stage, const StageInputGuards* guards) {
  if (decimal_inputs.empty())
    return CompileStage(span<const LambScalar* const>{}, &filter, {}, {}, stage,
                        guards);
  const span<const LambScalar::DecimalInput> frames[] = {decimal_inputs};
  return CompileStage(span<const LambScalar* const>{}, &filter, {}, frames,
                      stage, guards);
}
OptK JitInt64Kernels::CompileStage(
    const LambScalar& program, const LambScalar* filter,
    LambScalar::DecimalInputs decimal_inputs, const StageProgram* stage,
    const StageInputGuards* guards,
    span<const LambScalar::DecimalInput> decimal_outputs) {
  const LambScalar* programs[] = {&program};
  return CompileStage(programs, filter, {}, decimal_inputs, stage, guards, {},
                      decimal_outputs);
}
OptK JitInt64Kernels::CompileStage(
    span<const LambScalar* const> programs, const LambScalar* filter,
    LambScalar::Columns columns, LambScalar::DecimalInputs decimal_inputs,
    const StageProgram* stage, const StageInputGuards* guards,
    span<const StageInputGuards> frame_guards,
    span<const LambScalar::DecimalInput> decimal_outputs) {
  return Impl::Compile(programs, filter, {}, {}, columns, decimal_inputs,
                       /*compile_on_miss=*/true, stage, guards, {},
                       frame_guards, decimal_outputs);
}
namespace {
bool ValidatePackedSelection(const LambScalar& predicate,
                             span<const JitPackedLayout> layouts,
                             span<const uint8_t> input_columns) noexcept {
  if (layouts.empty() || layouts.size() > kMaxJitCols ||
      input_columns.size() != predicate.num_inputs)
    return false;
  for (const auto& layout : layouts)
    if (layout.bits > 64 ||
        (layout.raw_double && (layout.bits != 64 || layout.dictionary)) ||
        (layout.fastlanes &&
         (layout.bits == 0 || layout.bits > 64 || layout.msb_first ||
          layout.dictionary || layout.raw_double)))
      return false;
  for (const auto col : input_columns)
    if (col >= layouts.size()) return false;
  array<ValueType, kMaxJitCols> used{};
  for (const auto& inst : predicate.code) {
    if (inst.kind != LambScalar::Kind::kInput) continue;
    if (!JitPackedLayout::SupportsSelection(inst.type) ||
        inst.lhs >= input_columns.size())
      return false;
    const auto column = input_columns[inst.lhs];
    if (layouts[column].raw_double != (inst.type == ValueType::kDouble))
      return false;
    auto& type = used[column];
    if (type != ValueType::kNull && type != inst.type) return false;
    type = inst.type;
  }
  return std::find(used.begin(), used.begin() + layouts.size(),
                   ValueType::kNull) == used.begin() + layouts.size();
}
}  // namespace
OptK JitInt64Kernels::CompilePackedSelection(
    const LambScalar& predicate, span<const JitPackedLayout> layouts,
    span<const uint8_t> input_columns) {
  if (!ValidatePackedSelection(predicate, layouts, input_columns))
    return std::nullopt;
  return Impl::Compile({}, &predicate, layouts, input_columns);
}
OptK JitInt64Kernels::LookupSelection(
    const LambScalar& filter,
    span<const LambScalar::DecimalInput> decimal_inputs,
    const StageProgram* stage, const StageInputGuards* guards) {
  if (decimal_inputs.empty())
    return LookupStage(span<const LambScalar* const>{}, &filter, {}, {}, stage,
                       guards);
  const span<const LambScalar::DecimalInput> frames[] = {decimal_inputs};
  return LookupStage(span<const LambScalar* const>{}, &filter, {}, frames,
                     stage, guards);
}
OptK JitInt64Kernels::LookupStage(
    const LambScalar& program, const LambScalar* filter,
    LambScalar::DecimalInputs decimal_inputs, const StageProgram* stage,
    span<const LambScalar::DecimalInput> decimal_outputs) {
  const LambScalar* programs[] = {&program};
  return LookupStage(programs, filter, {}, decimal_inputs, stage, nullptr, {},
                     decimal_outputs);
}
OptK JitInt64Kernels::LookupStage(
    span<const LambScalar* const> programs, const LambScalar* filter,
    LambScalar::Columns columns, LambScalar::DecimalInputs decimal_inputs,
    const StageProgram* stage, const StageInputGuards* guards,
    span<const StageInputGuards> frame_guards,
    span<const LambScalar::DecimalInput> decimal_outputs) {
  return Impl::Compile(programs, filter, {}, {}, columns, decimal_inputs,
                       /*compile_on_miss=*/false, stage, guards, {},
                       frame_guards, decimal_outputs);
}
optional<uint8_t> JitInt64Kernels::InferDec64OutputScale(
    const LambScalar& program, size_t root_id,
    span<const LambScalar::DecimalInput> decimal_inputs,
    span<const int64_t> literals) noexcept {
  using enum LambScalar::Kind;
  using BO = BinaryOperation;
  using UO = UnaryOperation;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  if (root_id >= program.code.size() ||
      program.code[root_id].type != VT::kNumeric) {
    return std::nullopt;
  }
  const size_t n = root_id + 1U;
  try {
    vector<uint8_t> ok(n, 0U);
    vector<uint8_t> scale(n, 0U);
    vector<uint8_t> is_null(n, 0U);
    auto read_op = [&](size_t idx, uint8_t& sc, uint8_t& nul) noexcept -> bool {
      if (idx >= n) return false;
      const auto& c = program.code[idx];
      if (c.type == VT::kNumeric) {
        if (!ok[idx]) return false;
        sc = scale[idx];
        nul = is_null[idx];
        return true;
      }
      if (c.type == VT::kInt64 && !LambScalar::Predicate(c)) {
        sc = 0;
        nul = 0;
        return true;
      }
      return false;
    };
    auto align_sc = [](uint8_t ls, uint8_t ln, uint8_t rs, uint8_t rn,
                       uint8_t& out_sc, uint8_t& out_nul) noexcept -> bool {
      if (ln && rn) {
        out_sc = 0;
        out_nul = 1;
        return true;
      }
      if (ln) {
        out_sc = rs;
        out_nul = 0;
        return true;
      }
      if (rn) {
        out_sc = ls;
        out_nul = 0;
        return true;
      }
      const uint8_t d = ls >= rs ? static_cast<uint8_t>(ls - rs)
                                 : static_cast<uint8_t>(rs - ls);
      if (d > 18U) return false;
      out_sc = std::max(ls, rs);
      out_nul = 0;
      return true;
    };
    for (size_t i = 0; i < n; ++i) {
      const auto& inst = program.code[i];
      if (inst.type != VT::kNumeric) continue;
      switch (inst.kind) {
        case kInput:
          if (inst.lhs < decimal_inputs.size() &&
              decimal_inputs[inst.lhs].layout == DecimalLayout::kDec64 &&
              decimal_inputs[inst.lhs].scale <= Numeric128::kMaxNumericScale) {
            ok[i] = 1U;
            scale[i] = decimal_inputs[inst.lhs].scale;
          }
          break;
        case kImm:
          if (static_cast<size_t>(inst.lhs) + 2U < program.imm_words.size()) {
            const int64_t hi = program.imm_words[inst.lhs];
            const int64_t lo = program.imm_words[inst.lhs + 1U];
            const auto sc =
                static_cast<uint64_t>(program.imm_words[inst.lhs + 2U]);
            if (hi == (lo < 0 ? int64_t{-1} : int64_t{0}) && sc <= 18U) {
              ok[i] = 1U;
              scale[i] = static_cast<uint8_t>(sc);
            }
          }
          break;
        case kFrameSlot:
          if (program.MaskOf(i) == LambScalar::kRootMask &&
              inst.lhs < literals.size()) {
            const int64_t off = literals[inst.lhs];
            if (off >= 0 && static_cast<size_t>(off) + 2U < literals.size()) {
              const auto uoff = static_cast<size_t>(off);
              const int64_t hi = literals[uoff];
              const int64_t lo = literals[uoff + 1U];
              const auto sc = static_cast<uint64_t>(literals[uoff + 2U]);
              if (hi == (lo < 0 ? int64_t{-1} : int64_t{0}) && sc <= 18U) {
                ok[i] = 1U;
                scale[i] = static_cast<uint8_t>(sc);
              }
            }
          }
          break;
        case kNull:
          ok[i] = 1U;
          scale[i] = 0U;
          is_null[i] = 1U;
          break;
        case kPromoteNumeric:
          if (inst.lhs < i && program.code[inst.lhs].type == VT::kInt64) {
            ok[i] = 1U;
            scale[i] = 0U;
          }
          break;
        case kNullIfError:
          if (inst.lhs < i && ok[inst.lhs]) {
            ok[i] = 1U;
            scale[i] = scale[inst.lhs];
            is_null[i] = is_null[inst.lhs];
          }
          break;
        case kUnary:
          if (inst.unary == UO::kMinus && inst.lhs < i && ok[inst.lhs]) {
            ok[i] = 1U;
            scale[i] = scale[inst.lhs];
            is_null[i] = is_null[inst.lhs];
          }
          break;
        case kCallBuiltin:
          if (inst.builtin == SF::kAbs && inst.arity == 1 && inst.lhs < i &&
              ok[inst.lhs]) {
            ok[i] = 1U;
            scale[i] = scale[inst.lhs];
            is_null[i] = is_null[inst.lhs];
          }
          break;
        case kSelect:
        case kCoalesce:
        case kIfError: {
          const uint32_t y_id =
              inst.kind == kSelect ? program.SelectThen(i) : inst.lhs;
          const uint32_t n_id =
              inst.kind == kSelect ? program.SelectElse(i) : inst.rhs;
          if (y_id < i && n_id < i && ok[y_id] && ok[n_id]) {
            uint8_t cs = 0;
            uint8_t cn = 0;
            if (align_sc(scale[y_id], is_null[y_id], scale[n_id], is_null[n_id],
                         cs, cn)) {
              ok[i] = 1U;
              scale[i] = cs;
              is_null[i] = cn;
            }
          }
          break;
        }
        case kBinary: {
          if (inst.op != BO::kAdd && inst.op != BO::kSubtract &&
              inst.op != BO::kMultiply) {
            break;
          }
          uint8_t ls = 0, ln = 0, rs = 0, rn = 0;
          if (!read_op(inst.lhs, ls, ln) || !read_op(inst.rhs, rs, rn)) break;
          if (inst.op == BO::kMultiply) {
            const unsigned sum_sc = static_cast<unsigned>(ls) + rs;
            if (sum_sc <= Numeric128::kMaxScale) {
              ok[i] = 1U;
              scale[i] = static_cast<uint8_t>(sum_sc);
            }
          } else {
            uint8_t cs = 0, cn = 0;
            if (align_sc(ls, ln, rs, rn, cs, cn)) {
              ok[i] = 1U;
              scale[i] = cs;
            }
          }
          break;
        }
        default:
          break;
      }
    }
    if (!ok[root_id] || scale[root_id] > kDecimal64MaxPrecision) {
      return std::nullopt;
    }
    return scale[root_id];
  } catch (...) {
    return std::nullopt;
  }
}
OptK JitInt64Kernels::LookupPackedSelection(const LambScalar& predicate,
                                            span<const JitPackedLayout> layouts,
                                            span<const uint8_t> input_columns) {
  if (!ValidatePackedSelection(predicate, layouts, input_columns))
    return std::nullopt;
  return Impl::Compile({}, &predicate, layouts, input_columns, {}, {},
                       /*compile_on_miss=*/false);
}

#ifdef TINYLAMB_HAS_LLVM
namespace jit_detail {

[[nodiscard]] vector<uint8_t> ComputeRootCone(const LambScalar& program,
                                              uint64_t root_mask) {
  const size_t n = program.code.size();
  const size_t nr = program.outputs.empty() ? 1U : program.outputs.size();
  vector<uint8_t> needed(n, 0U);
  if (n == 0 || root_mask == 0ULL) return needed;
  vector<uint32_t> stack;
  for (size_t ri = 0; ri < nr && ri < 64U; ++ri) {
    if (((root_mask >> ri) & 1ULL) == 0ULL) continue;
    const uint32_t rid = program.outputs.empty() ? static_cast<uint32_t>(n - 1U)
                                                 : program.outputs[ri];
    if (rid < n) stack.push_back(rid);
  }
  while (!stack.empty()) {
    const uint32_t cur = stack.back();
    stack.pop_back();
    if (needed[cur] != 0U) continue;
    needed[cur] = 1U;
    program.ForEachOperand(cur, [&](uint32_t child, LambScalar::Mask) {
      if (child < n && needed[child] == 0U) stack.push_back(child);
    });
    if (const uint32_t m = program.MaskOf(cur); m != LambScalar::kRootMask) {
      const uint32_t mid = m - 1U;
      if (mid < n && needed[mid] == 0U) stack.push_back(mid);
    }
  }
  // Include kDerivedFrame descriptors referenced by any needed instruction.
  for (size_t i = 0; i < n; ++i) {
    if (needed[i] == 0U) continue;
    const auto& inst = program.code[i];
    if (inst.kind == LambScalar::Kind::kInSet) {
      for (size_t d = 0; d < n; ++d) {
        const auto& di = program.code[d];
        if (di.kind == LambScalar::Kind::kDerivedFrame &&
            di.GetDerivedKind() == LambScalar::DerivedKind::kInSetDesc &&
            di.rhs == inst.rhs) {
          needed[d] = 1U;
        }
      }
    } else if (inst.kind == LambScalar::Kind::kFrameSlot) {
      for (size_t d = 0; d < n; ++d) {
        const auto& di = program.code[d];
        if (di.kind == LambScalar::Kind::kDerivedFrame && di.rhs == inst.lhs) {
          needed[d] = 1U;
        }
      }
    }
  }
  return needed;
}

[[nodiscard]] vector<size_t> RootIndicesFromMask(size_t total_roots,
                                                 uint64_t mask) {
  vector<size_t> out;
  for (size_t i = 0; i < total_roots && i < 64U; ++i) {
    if (((mask >> i) & 1ULL) != 0ULL) out.push_back(i);
  }
  return out;
}

[[nodiscard]] bool CanSinkErrorsOnCone(const LambScalar& program,
                                       span<const uint8_t> needed) noexcept {
  const auto meta = program.Analyze();
  for (size_t i = 0; i < program.code.size(); ++i) {
    if (!needed.empty() && needed[i] == 0U) continue;
    if (meta[i].HasFatal()) return false;
  }
  return true;
}

bool CanEmitSimdProgram(
    const LambScalar& program,
    span<const LambScalar::DecimalInput> decimal_specs = {},
    bool allow_speculative_slice = true, uint64_t root_mask = 0ULL,
    span<const LambScalar::DecimalInput> decimal_outputs = {}) noexcept {
  using enum LambScalar::Kind;
  using DK = LambScalar::DerivedKind;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  const vector<uint8_t> needed = root_mask != 0ULL
                                     ? ComputeRootCone(program, root_mask)
                                     : vector<uint8_t>{};
  auto is_needed = [&](size_t idx) noexcept {
    return needed.empty() || needed[idx] != 0U;
  };
  auto is_dec64_out = [&](size_t ri) noexcept {
    return ri < decimal_outputs.size() &&
           decimal_outputs[ri].layout == DecimalLayout::kDec64;
  };
  auto ok_fixed = [](VT t) {
    return t == VT::kInt64 || t == VT::kDate || t == VT::kTime ||
           t == VT::kDouble;
  };
  bool has_numeric = false;
  bool has_slice = false;
  bool has_spec_slice = false;
  bool cone_needs_arena = false;
  for (size_t i = 0; i < program.code.size(); ++i) {
    if (!is_needed(i)) continue;
    const auto& inst = program.code[i];
    if (inst.type == VT::kNumeric) has_numeric = true;
    if (LambScalar::SliceInput(inst.type)) {
      has_slice = true;
      if (inst.kind == kCallBuiltin &&
          (inst.builtin == SF::kLower || inst.builtin == SF::kUpper)) {
        has_spec_slice = true;
      }
    }
    if (inst.kind == kCallBuiltin &&
        !program.IsInlineBuiltin(static_cast<uint32_t>(i))) {
      cone_needs_arena = true;
    }
  }
  if (root_mask == 0ULL && !has_numeric && program.BorrowsOutput())
    return false;
  if (has_spec_slice && !allow_speculative_slice) return false;
  if (root_mask == 0ULL) {
    if (!has_numeric && !has_spec_slice && program.NeedsArena()) return false;
  } else if (!has_numeric && !has_spec_slice && cone_needs_arena) {
    return false;
  }
  if (has_numeric || has_slice) {
    // Escaping boxed kNumeric or SliceInput outputs stay on the scalar path;
    // packed kDec64 outputs run directly in SIMD with i128 replay on overflow.
    auto bad_root = [&](size_t ri, VT t) noexcept {
      if (LambScalar::SliceInput(t)) return true;
      if (t == VT::kNumeric) return !is_dec64_out(ri);
      return false;
    };
    if (program.outputs.empty()) {
      if (!program.code.empty() &&
          (root_mask == 0ULL || (root_mask & 1ULL) != 0ULL) &&
          bad_root(0U, program.code.back().type)) {
        return false;
      }
    } else {
      for (size_t ri = 0; ri < program.outputs.size(); ++ri) {
        if (root_mask != 0ULL && (ri >= 64U || ((root_mask >> ri) & 1ULL) == 0))
          continue;
        const uint32_t out_id = program.outputs[ri];
        if (out_id < program.code.size() &&
            bad_root(ri, program.code[out_id].type)) {
          return false;
        }
      }
    }
  }
  // E18: slice provenance & inline-imm tracking per instruction.
  //   0 = non-slice
  //   1 = memory-backed StringSlice (kInput, kFrameSlot, kImm, kNull)
  //   2 = synthetic in-register ASCII-folded <=12B slice (kLower/kUpper)
  vector<uint8_t> slice_kind;
  vector<uint8_t> slice_inl_imm;
  vector<uint8_t> has_slice_hdr;
  vector<uint8_t> has_like_desc;
  uint32_t dynamic_slice_cmps = 0;
  uint32_t simd_in_sets = 0;
  if (has_slice) {
    slice_kind.assign(program.code.size(), 0U);
    slice_inl_imm.assign(program.code.size(), 0U);
    if (program.num_frame_slots > 0 && program.num_derived > 0) {
      has_slice_hdr.assign(program.num_frame_slots, 0U);
      has_like_desc.assign(program.num_frame_slots, 0U);
      for (const auto& di : program.code) {
        if (di.kind == kDerivedFrame && di.rhs < program.num_frame_slots) {
          if (di.GetDerivedKind() == DK::kSliceHeader8) {
            has_slice_hdr[di.rhs] = 1U;
          } else if (di.GetDerivedKind() == DK::kLikeDesc) {
            has_like_desc[di.rhs] = 1U;
          }
        }
      }
    }
  }
  // E10: packed Dec64 SIMD classification per instruction.
  //   0 = non-numeric
  //   1 = Dec64 i64 vector value (kInput kDec64, kNull, kPromoteNumeric,
  //       fitting kImm, or derived arithmetic/control-flow value)
  //   2 = root-mask kFrameSlot literal (exact prologue cmp, or i64-checked
  //       arith via deopt)
  //   3 = wide kImm literal (> i64 or scale > 18; exact prologue cmp only)
  vector<uint8_t> dec_kind;
  vector<optional<uint8_t>> dec_scale;
  if (has_numeric) {
    dec_kind.assign(program.code.size(), 0U);
    dec_scale.assign(program.code.size(), std::nullopt);
  }
  auto is_dec_i64_or_int = [&](size_t idx) noexcept {
    const auto& c = program.code[idx];
    if (c.type == VT::kNumeric) return dec_kind[idx] == 1U;
    return c.type == VT::kInt64 && !LambScalar::Predicate(c);
  };
  auto is_dec_any_or_int = [&](size_t idx) noexcept {
    const auto& c = program.code[idx];
    if (c.type == VT::kNumeric) return dec_kind[idx] != 0U;
    return c.type == VT::kInt64 && !LambScalar::Predicate(c);
  };
  auto scale_of = [&](size_t idx) noexcept -> optional<uint8_t> {
    return program.code[idx].type == VT::kNumeric ? dec_scale[idx]
                                                  : optional<uint8_t>{0U};
  };
  auto check_align = [&](size_t l_id, size_t r_id,
                         optional<uint8_t>& out_sc) noexcept -> bool {
    if (program.code[l_id].kind == kNull) {
      out_sc = scale_of(r_id);
      return true;
    }
    if (program.code[r_id].kind == kNull) {
      out_sc = scale_of(l_id);
      return true;
    }
    const auto ls = scale_of(l_id);
    const auto rs = scale_of(r_id);
    if (ls.has_value() && rs.has_value()) {
      const uint8_t d = *ls > *rs ? static_cast<uint8_t>(*ls - *rs)
                                  : static_cast<uint8_t>(*rs - *ls);
      if (d > 18U) return false;
      out_sc = std::max(*ls, *rs);
    }
    return true;
  };
  for (size_t i = 0; i < program.code.size(); ++i) {
    if (!is_needed(i)) continue;
    const auto& inst = program.code[i];
    if (inst.kind == kMask) continue;
    if (inst.kind == kDerivedFrame) {
      const DK dk = inst.GetDerivedKind();
      if (dk == DK::kInSetDesc) {
        if (inst.type != VT::kInt64 && inst.type != VT::kDate &&
            inst.type != VT::kTime && inst.type != VT::kVarChar) {
          return false;
        }
        continue;
      }
      if (dk == DK::kLikeDesc) {
        if (!allow_speculative_slice || inst.type != VT::kVarChar) return false;
        continue;
      }
      if (dk != DK::kDivMagicI64 && dk != DK::kSliceHeader8) return false;
      continue;
    }
    const bool touches_slice =
        has_slice &&
        (LambScalar::SliceInput(inst.type) ||
         (inst.kind != kInput && inst.kind != kFrameSlot && inst.kind != kImm &&
          inst.kind != kNull && inst.kind != kEmptyIn && inst.lhs < i &&
          LambScalar::SliceInput(program.code[inst.lhs].type)) ||
         ((inst.kind == kBinary || inst.kind == kNullIf) && inst.rhs < i &&
          LambScalar::SliceInput(program.code[inst.rhs].type)));
    if (touches_slice) {
      switch (inst.kind) {
        case kInput:
          slice_kind[i] = 1U;
          break;
        case kImm:
          slice_kind[i] = 1U;
          if (inst.rhs <= StringSlice::kInlineLimit) slice_inl_imm[i] = 1U;
          break;
        case kFrameSlot: {
          const bool has_desc = (inst.lhs < has_slice_hdr.size() &&
                                 has_slice_hdr[inst.lhs] != 0U) ||
                                (inst.lhs < has_like_desc.size() &&
                                 has_like_desc[inst.lhs] != 0U);
          if (program.MaskOf(i) != LambScalar::kRootMask && !has_desc)
            return false;
          if (!has_desc && !allow_speculative_slice) return false;
          slice_kind[i] = 1U;
          break;
        }
        case kNull:
          slice_kind[i] = 1U;
          break;
        case kUnary:
          if ((inst.unary != UO::kIsNull && inst.unary != UO::kIsNotNull) ||
              slice_kind[inst.lhs] == 0U) {
            return false;
          }
          break;
        case kCallBuiltin: {
          if (inst.arity != 1U || slice_kind[inst.lhs] == 0U) return false;
          const VT src_t = program.code[inst.lhs].type;
          if (!LambScalar::SliceInput(inst.type) &&
              LambScalar::ByteLength(inst.builtin, src_t)) {
            break;
          }
          if (allow_speculative_slice && LambScalar::SliceInput(inst.type) &&
              (inst.builtin == SF::kLower || inst.builtin == SF::kUpper)) {
            slice_kind[i] = 2U;
            break;
          }
          return false;
        }
        case kBinary: {
          if (LambScalar::SliceInput(inst.type)) return false;
          if (slice_kind[inst.lhs] == 0U || slice_kind[inst.rhs] == 0U)
            return false;
          const BO op = inst.op;
          if (LambScalar::IsLike(op)) {
            if constexpr (std::endian::native != std::endian::little) {
              return false;
            }
            if (!allow_speculative_slice) return false;
            const auto& li = program.code[inst.lhs];
            const auto& ri = program.code[inst.rhs];
            if (li.kind != kInput || li.type != VT::kVarChar ||
                ri.type != VT::kVarChar || slice_kind[inst.lhs] != 1U ||
                ri.kind != kFrameSlot || ri.lhs >= has_like_desc.size() ||
                has_like_desc[ri.lhs] == 0U) {
              return false;
            }
            break;
          }
          const bool ok_cmp =
              op == BO::kEquals || op == BO::kNotEquals ||
              op == BO::kLessThan || op == BO::kLessThanEquals ||
              op == BO::kGreaterThan || op == BO::kGreaterThanEquals ||
              op == BO::kIsDistinctFrom || op == BO::kIsNotDistinctFrom;
          if (!ok_cmp) return false;
          const auto& li = program.code[inst.lhs];
          const auto& ri = program.code[inst.rhs];
          if (LambScalar::IsLiteralLeaf(li.kind) &&
              LambScalar::IsLiteralLeaf(ri.kind)) {
            return false;
          }
          const bool is_eq = op == BO::kEquals || op == BO::kNotEquals ||
                             LambScalar::IsDistinct(op);
          const bool zero_call_eq =
              is_eq &&
              (slice_inl_imm[inst.lhs] != 0U || slice_inl_imm[inst.rhs] != 0U ||
               slice_kind[inst.lhs] == 2U || slice_kind[inst.rhs] == 2U);
          if (!zero_call_eq && ++dynamic_slice_cmps > 2U) return false;
          break;
        }
        case kInSet:
          if constexpr (std::endian::native != std::endian::little) {
            return false;
          }
          if (LambScalar::SliceInput(inst.type) || inst.type != VT::kInt64 ||
              program.code[inst.lhs].type != VT::kVarChar ||
              slice_kind[inst.lhs] == 0U || ++simd_in_sets > kMaxSimdInSets) {
            return false;
          }
          break;
        default:
          return false;
      }
      continue;
    }
    if (LambScalar::SliceInput(inst.type)) return false;
    if (!ok_fixed(inst.type) && !(has_numeric && inst.type == VT::kNumeric)) {
      return false;
    }
    const bool touches_num =
        has_numeric &&
        (inst.type == VT::kNumeric ||
         (inst.kind != kInput && inst.kind != kFrameSlot && inst.kind != kImm &&
          inst.kind != kNull && inst.kind != kEmptyIn && inst.lhs < i &&
          program.code[inst.lhs].type == VT::kNumeric) ||
         ((inst.kind == kBinary || inst.kind == kNullIf) && inst.rhs < i &&
          program.code[inst.rhs].type == VT::kNumeric));
    if (touches_num) {
      switch (inst.kind) {
        case kInput:
          if (inst.lhs >= decimal_specs.size() ||
              decimal_specs[inst.lhs].layout != DecimalLayout::kDec64 ||
              decimal_specs[inst.lhs].scale > Numeric128::kMaxNumericScale) {
            return false;
          }
          dec_kind[i] = 1U;
          dec_scale[i] = decimal_specs[inst.lhs].scale;
          break;
        case kImm: {
          const int64_t hi = program.imm_words[inst.lhs];
          const int64_t lo = program.imm_words[inst.lhs + 1];
          const auto sc =
              static_cast<uint64_t>(program.imm_words[inst.lhs + 2]);
          if (sc > Numeric128::kMaxScale) return false;
          const bool fits64 =
              (hi == (lo < 0 ? int64_t{-1} : int64_t{0})) && sc <= 18U;
          dec_kind[i] = fits64 ? 1U : 3U;
          dec_scale[i] = static_cast<uint8_t>(sc);
          break;
        }
        case kFrameSlot:
          if (program.MaskOf(i) != LambScalar::kRootMask) return false;
          dec_kind[i] = 2U;
          break;
        case kNull:
          dec_kind[i] = 1U;
          dec_scale[i] = uint8_t{0};
          break;
        case kPromoteNumeric:
          if (program.code[inst.lhs].type != VT::kInt64) return false;
          dec_kind[i] = 1U;
          dec_scale[i] = uint8_t{0};
          break;
        case kNullIfError:
          if (dec_kind[inst.lhs] == 0U || dec_kind[inst.lhs] == 3U)
            return false;
          dec_kind[i] = 1U;
          dec_scale[i] = dec_scale[inst.lhs];
          break;
        case kIfError:
        case kSelect:
        case kCoalesce: {
          const uint32_t y_id =
              inst.kind == kSelect ? program.SelectThen(i) : inst.lhs;
          const uint32_t n_id =
              inst.kind == kSelect ? program.SelectElse(i) : inst.rhs;
          if (dec_kind[y_id] == 0U || dec_kind[y_id] == 3U ||
              dec_kind[n_id] == 0U || dec_kind[n_id] == 3U) {
            return false;
          }
          if (!check_align(y_id, n_id, dec_scale[i])) return false;
          dec_kind[i] = 1U;
          break;
        }
        case kCast:
        case kSafeCast:
          if (!inst.predicate_result || dec_kind[inst.lhs] == 0U ||
              dec_kind[inst.lhs] == 3U) {
            return false;
          }
          break;
        case kUnary:
          if (inst.unary == UO::kIsNull || inst.unary == UO::kIsNotNull) {
            if (dec_kind[inst.lhs] == 0U) return false;
          } else if (inst.unary == UO::kMinus) {
            if (dec_kind[inst.lhs] == 0U || dec_kind[inst.lhs] == 3U)
              return false;
            dec_kind[i] = 1U;
            dec_scale[i] = dec_scale[inst.lhs];
          } else {
            return false;
          }
          break;
        case kCallBuiltin:
          if (inst.builtin == SF::kAbs && inst.arity == 1 &&
              dec_kind[inst.lhs] != 0U && dec_kind[inst.lhs] != 3U) {
            dec_kind[i] = 1U;
            dec_scale[i] = dec_scale[inst.lhs];
            break;
          }
          return false;
        case kNullIf:
        case kBinary: {
          if (!is_dec_any_or_int(inst.lhs) || !is_dec_any_or_int(inst.rhs))
            return false;
          if (LambScalar::IsComparisonPredicate(inst.op)) {
            const auto& li = program.code[inst.lhs];
            const auto& ri = program.code[inst.rhs];
            const bool l_lit = li.type == VT::kNumeric &&
                               (li.kind == kFrameSlot || li.kind == kImm);
            const bool r_lit = ri.type == VT::kNumeric &&
                               (ri.kind == kFrameSlot || ri.kind == kImm);
            if (l_lit && r_lit) return false;
            if (!l_lit && !r_lit) {
              optional<uint8_t> aligned;
              if (!check_align(inst.lhs, inst.rhs, aligned)) return false;
            }
            if (inst.kind == kNullIf) {
              if (li.type == VT::kNumeric) {
                if (dec_kind[inst.lhs] == 3U) return false;
                dec_kind[i] = 1U;
                dec_scale[i] = dec_scale[inst.lhs];
              }
            }
            break;
          }
          if (inst.kind == kBinary && inst.type == VT::kNumeric &&
              (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
               inst.op == BO::kMultiply)) {
            if ((program.code[inst.lhs].type == VT::kNumeric &&
                 dec_kind[inst.lhs] == 3U) ||
                (program.code[inst.rhs].type == VT::kNumeric &&
                 dec_kind[inst.rhs] == 3U)) {
              return false;
            }
            if (!is_dec_i64_or_int(inst.lhs) && !is_dec_i64_or_int(inst.rhs)) {
              return false;
            }
            if (inst.op == BO::kMultiply) {
              const auto ls = scale_of(inst.lhs);
              const auto rs = scale_of(inst.rhs);
              if (ls.has_value() && rs.has_value()) {
                const unsigned sum_sc = static_cast<unsigned>(*ls) + *rs;
                if (sum_sc > Numeric128::kMaxScale) return false;
                dec_scale[i] = static_cast<uint8_t>(sum_sc);
              }
            } else {
              if (!check_align(inst.lhs, inst.rhs, dec_scale[i])) return false;
            }
            dec_kind[i] = 1U;
            break;
          }
          return false;
        }
        default:
          return false;
      }
      continue;
    }
    switch (inst.kind) {
      case kInput:
      case kFrameSlot:
      case kImm:
      case kNull:
      case kEmptyIn:
      case kCheckBool:
      case kIsError:
      case kNullIfError:
      case kIfError:
      case kSelect:
      case kCoalesce:
      case kInRange:
      case kCaseLut:
        break;
      case kInSet: {
        const VT lt = program.code[inst.lhs].type;
        if (inst.type != VT::kInt64 ||
            (lt != VT::kInt64 && lt != VT::kDate && lt != VT::kTime) ||
            ++simd_in_sets > kMaxSimdInSets) {
          return false;
        }
        break;
      }
      case kCast:
      case kSafeCast: {
        const VT st = program.code[inst.lhs].type;
        if (!ok_fixed(st)) return false;
        if ((st == VT::kTime || inst.type == VT::kTime) && st != inst.type &&
            !inst.predicate_result) {
          return false;
        }
        break;
      }
      case kUnary:
        if (inst.unary != UO::kIsNull && inst.unary != UO::kIsNotNull &&
            inst.unary != UO::kIsTrue && inst.unary != UO::kIsFalse &&
            inst.unary != UO::kIsNotTrue && inst.unary != UO::kIsNotFalse &&
            inst.unary != UO::kMinus && inst.unary != UO::kBitwiseNot &&
            inst.unary != UO::kNot)
          return false;
        break;
      case kNullIf:
      case kBinary: {
        const BO op = inst.op;
        const bool ok_op =
            (op == BO::kAdd || op == BO::kSubtract || op == BO::kMultiply ||
             op == BO::kDivide || op == BO::kModulo || op == BO::kShiftLeft ||
             op == BO::kShiftRight || op == BO::kEquals ||
             op == BO::kNotEquals || op == BO::kLessThan ||
             op == BO::kLessThanEquals || op == BO::kGreaterThan ||
             op == BO::kGreaterThanEquals || op == BO::kIsDistinctFrom ||
             op == BO::kIsNotDistinctFrom || op == BO::kAnd || op == BO::kOr ||
             op == BO::kXor);
        if (!ok_op) return false;
        break;
      }
      case kCallBuiltin: {
        const SF b = inst.builtin;
        const bool ok_round =
            (b == SF::kRound || b == SF::kFloor || b == SF::kCeil ||
             b == SF::kCeiling || b == SF::kTrunc || b == SF::kTruncate) &&
            inst.arity == 1;
        const bool ok_minmax =
            (b == SF::kGreatest || b == SF::kLeast) && inst.arity >= 1;
        const bool ok_date_part =
            inst.arity == 1 &&
            ((IsIntegerDatePart(b) &&
              (program.code[inst.lhs].type == VT::kDate ||
               (program.code[inst.lhs].type == VT::kTime &&
                LambScalar::IsTimeClockPart(b)))) ||
             (b == SF::kUnixDate && program.code[inst.lhs].type == VT::kDate) ||
             (b == SF::kDateFromUnixDate &&
              program.code[inst.lhs].type == VT::kInt64));
        if (!ok_round && !ok_minmax && !ok_date_part && b != SF::kSqrt &&
            b != SF::kIeeeDivide && b != SF::kBitCount && b != SF::kDiv &&
            b != SF::kMod && b != SF::kAbs && b != SF::kSign &&
            b != SF::kIsInf && b != SF::kIsNan && b != SF::kSafeAdd &&
            b != SF::kSafeSubtract && b != SF::kSafeMultiply &&
            b != SF::kSafeDivide && b != SF::kSafeNegate &&
            b != SF::kInternalBitAnd && b != SF::kInternalBitOr &&
            b != SF::kInternalBitXor && b != SF::kInternalShiftLeft &&
            b != SF::kInternalShiftRight)
          return false;
        break;
      }
      default:
        return false;
    }
  }
  if (has_numeric && !decimal_outputs.empty()) {
    auto check_dec_root = [&](size_t ri, size_t out_id) noexcept -> bool {
      if (!is_dec64_out(ri) || out_id >= program.code.size()) return true;
      if (program.code[out_id].type != VT::kNumeric) return false;
      if (dec_kind[out_id] != 1U && dec_kind[out_id] != 2U) return false;
      if (dec_scale[out_id].has_value() &&
          *dec_scale[out_id] != decimal_outputs[ri].scale) {
        return false;
      }
      return true;
    };
    if (program.outputs.empty()) {
      if (!program.code.empty() &&
          (root_mask == 0ULL || (root_mask & 1ULL) != 0ULL) &&
          !check_dec_root(0U, program.code.size() - 1U)) {
        return false;
      }
    } else {
      for (size_t ri = 0; ri < program.outputs.size(); ++ri) {
        if (root_mask != 0ULL && (ri >= 64U || ((root_mask >> ri) & 1ULL) == 0))
          continue;
        if (!check_dec_root(ri, program.outputs[ri])) return false;
      }
    }
  }
  return true;
}

[[maybe_unused]] bool CanEmitSimdStage(
    span<const LambScalar* const> programs, const LambScalar* filter,
    LambScalar::DecimalInputs decimal_inputs = {},
    bool allow_speculative_slice = true,
    span<const LambScalar::DecimalInput> decimal_outputs = {}) noexcept {
  const size_t filter_off = filter ? 1U : 0U;
  auto fdec = [&](size_t frame) -> span<const LambScalar::DecimalInput> {
    return frame < decimal_inputs.size()
               ? decimal_inputs[frame]
               : span<const LambScalar::DecimalInput>{};
  };
  auto p_out_dec = [&](size_t i) -> span<const LambScalar::DecimalInput> {
    if (decimal_outputs.empty()) return {};
    if (programs.size() == 1U && programs[0] && !programs[0]->outputs.empty())
      return decimal_outputs;
    return i < decimal_outputs.size() ? decimal_outputs.subspan(i, 1U)
                                      : span<const LambScalar::DecimalInput>{};
  };
  auto count_in_set_descs = [](const LambScalar& p) noexcept -> size_t {
    size_t cnt = 0;
    for (const auto& inst : p.code) {
      if (inst.kind == LambScalar::Kind::kDerivedFrame &&
          inst.GetDerivedKind() == LambScalar::DerivedKind::kInSetDesc) {
        ++cnt;
      }
    }
    return cnt;
  };
  size_t total_in_set_descs = filter ? count_in_set_descs(*filter) : 0U;
  if (filter && !CanEmitSimdProgram(*filter, fdec(0), allow_speculative_slice))
    return false;
  for (size_t i = 0; i < programs.size(); ++i) {
    if (!programs[i] ||
        !CanEmitSimdProgram(*programs[i], fdec(filter_off + i),
                            allow_speculative_slice, 0ULL, p_out_dec(i)))
      return false;
    total_in_set_descs += count_in_set_descs(*programs[i]);
  }
  if (total_in_set_descs > kMaxSimdInSets) return false;
  return filter != nullptr || !programs.empty();
}

[[nodiscard]] StageRegionExecPlan BuildStageRegionExecPlan(
    const StageProgram& stage_ir, const LambScalar* filter,
    span<const LambScalar* const> programs,
    LambScalar::DecimalInputs decimal_inputs, bool allow_speculative_slice,
    bool is_reduce, bool packed,
    span<const LambScalar::DecimalInput> decimal_outputs) {
  StageRegionExecPlan plan;
  if (!stage_ir.regions.empty()) {
    uint32_t min_tile = TileSizingOptions::kMaxNarrowTileRows;
    for (size_t i = 0; i < stage_ir.regions.size(); ++i) {
      const auto& r = stage_ir.regions[i];
      if (r.tile_rows > 0) min_tile = std::min(min_tile, r.tile_rows);
      if (i > 0 && r.entry_cut == StageProgram::CutReason::kSelectivityDrop) {
        plan.has_selectivity_cut = true;
      }
      plan.pure_root_mask |= r.root_mask;
      plan.escape_root_mask |= r.escape_root_mask;
    }
    plan.tile_rows = min_tile;
  }
  // S3/S4/S5: select active-row representation, branch strategy, and load mode.
  const double sel_est =
      plan.has_selectivity_cut ? 0.03 : (filter != nullptr ? 0.25 : 1.0);
  plan.mask_repr =
      ChooseMaskRepr(plan.tile_rows, sel_est, /*contiguous_run=*/false);
  plan.branch_strategy = ChooseBranchStrategy(
      /*has_volatile_or_corr=*/false,
      /*pure_and_light=*/!plan.has_call_escape && !is_reduce, sel_est);
  plan.load_strategy = ChooseLoadStrategy(
      /*is_flat_initialized_inbounds=*/!packed, /*elem_bytes=*/8U, sel_est);
  if (packed || is_reduce || programs.size() != 1U) {
    plan.pure_root_mask = 0ULL;
    plan.escape_root_mask = 0ULL;
    return plan;
  }
  const size_t total_roots = StageOutputCount(programs);
  if (total_roots == 0 || total_roots > 64U || plan.escape_root_mask == 0ULL) {
    plan.pure_root_mask = 0ULL;
    plan.escape_root_mask = 0ULL;
    return plan;
  }
  const size_t filter_off = filter ? 1U : 0U;
  auto fdec = [&](size_t frame) -> span<const LambScalar::DecimalInput> {
    return frame < decimal_inputs.size()
               ? decimal_inputs[frame]
               : span<const LambScalar::DecimalInput>{};
  };
  if (filter != nullptr &&
      !CanEmitSimdProgram(*filter, fdec(0), allow_speculative_slice)) {
    plan.pure_root_mask = 0ULL;
    plan.escape_root_mask = 0ULL;
    return plan;
  }
  const uint64_t all_mask =
      total_roots == 64U ? ~uint64_t{0} : ((uint64_t{1} << total_roots) - 1U);
  uint64_t verified_pure = 0ULL;
  uint64_t verified_escape = plan.escape_root_mask & all_mask;
  const uint64_t cand_pure =
      (plan.pure_root_mask & all_mask) & ~verified_escape;
  const LambScalar& prog = *programs[0];
  const auto pdec = fdec(filter_off);
  for (size_t ri = 0; ri < total_roots; ++ri) {
    const uint64_t bit = uint64_t{1} << ri;
    if ((cand_pure & bit) == 0ULL) continue;
    if (CanEmitSimdProgram(prog, pdec, allow_speculative_slice, bit,
                           decimal_outputs)) {
      verified_pure |= bit;
    } else {
      verified_escape |= bit;
    }
  }
  // Ensure every output root is accounted for and Region 0 has real SIMD work
  // (either a SIMD filter or at least one SIMD pure projection root), and
  // Region 0's cone is error-sinkable (or uses SIMD-supported Dec64/LIKE/IN).
  verified_escape |= (all_mask & ~(verified_pure | verified_escape));
  if (verified_escape == 0ULL || (filter == nullptr && verified_pure == 0ULL)) {
    plan.pure_root_mask = 0ULL;
    plan.escape_root_mask = 0ULL;
    return plan;
  }
  auto cone_simd_barrier_ok = [](const LambScalar& p,
                                 span<const uint8_t> cone) noexcept {
    if (CanSinkErrorsOnCone(p, cone)) return true;
    for (size_t i = 0; i < p.code.size(); ++i) {
      if (!cone.empty() && cone[i] == 0U) continue;
      const auto& inst = p.code[i];
      if (inst.type == ValueType::kNumeric ||
          inst.kind == LambScalar::Kind::kInSet ||
          (inst.kind == LambScalar::Kind::kBinary &&
           LambScalar::IsLike(inst.op)) ||
          (inst.kind == LambScalar::Kind::kCallBuiltin &&
           LambScalar::SliceInput(inst.type) &&
           (inst.builtin == ScalarFunctionId::kLower ||
            inst.builtin == ScalarFunctionId::kUpper))) {
        return true;
      }
    }
    return false;
  };
  if (filter != nullptr && !cone_simd_barrier_ok(*filter, {})) {
    plan.pure_root_mask = 0ULL;
    plan.escape_root_mask = 0ULL;
    return plan;
  }
  if (verified_pure != 0ULL) {
    const auto pcone = ComputeRootCone(prog, verified_pure);
    if (!CanEmitSimdProgram(prog, pdec, allow_speculative_slice, verified_pure,
                            decimal_outputs) ||
        !cone_simd_barrier_ok(prog, pcone)) {
      plan.pure_root_mask = 0ULL;
      plan.escape_root_mask = 0ULL;
      return plan;
    }
  }
  plan.pure_root_mask = verified_pure;
  plan.escape_root_mask = verified_escape;
  plan.has_call_escape = true;
  return plan;
}

}  // namespace jit_detail
#endif  // TINYLAMB_HAS_LLVM

namespace {
[[nodiscard]] bool ValidReduceStageArgs(span<const StageAggBinding> aggs,
                                        span<const LambScalar* const> exprs,
                                        const LambScalar* filter) noexcept {
  if (aggs.empty() || aggs.size() > kMaxReduceStageAggs) return false;
  if (filter != nullptr && (!filter->outputs.empty() || !filter->Valid() ||
                            !filter->IsPredicate() || filter->NeedsArena())) {
    return false;
  }
  for (const LambScalar* e : exprs) {
    if (e == nullptr || !e->Valid() || e->NeedsArena() ||
        (!e->outputs.empty() && exprs.size() != 1U)) {
      return false;
    }
  }
  using enum JitStageAggKind;
  for (const auto& a : aggs) {
    if (a.spec.polymorphic || !ReduceAggDecomposable(a.spec.kind)) return false;
    if (a.spec.kind == kCountStar) {
      if (a.expr_index != StageAggBinding::kDirectInput || a.root_index != 0)
        return false;
      continue;
    }
    if (a.expr_index == StageAggBinding::kDirectInput) {
      if (a.root_index != 0) return false;
      continue;
    }
    if (a.expr_index >= exprs.size()) return false;
    const LambScalar& prog = *exprs[a.expr_index];
    const size_t nroots = prog.outputs.empty() ? 1U : prog.outputs.size();
    if (a.root_index >= nroots) return false;
    const uint32_t rid = prog.outputs.empty()
                             ? static_cast<uint32_t>(prog.code.size() - 1U)
                             : prog.outputs[a.root_index];
    const ValueType vt = prog.code[rid].type;
    switch (a.spec.kind) {
      case kCountStar:
      case kCountExpr:
        break;
      case kSumInt64:
        if (vt != ValueType::kInt64 && vt != ValueType::kDate) {
          return false;
        }
        break;
      case kMinInt64:
      case kMaxInt64:
        if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
            vt != ValueType::kTime) {
          return false;
        }
        break;
      case kSumDouble:
      case kMinDouble:
      case kMaxDouble:
        if (vt != ValueType::kDouble) return false;
        break;
    }
  }
  return true;
}
[[nodiscard]] bool ValidFusedGroupedAggArgs(
    span<const JitInt64Kernels::StageGroupKeyBinding> keys,
    span<const StageAggBinding> aggs, span<const LambScalar* const> exprs,
    LambScalar::DecimalInputs decimal_inputs,
    span<const JitInt64Kernels::StarProbeStepSpec> star_steps = {},
    span<const uint8_t> expr_col_sources = {},
    span<const uint8_t> direct_agg_sources = {}) noexcept {
  if (keys.empty() || keys.size() > JitInt64Kernels::kMaxFusedGroupKeys ||
      aggs.empty() || aggs.size() > kMaxReduceStageAggs ||
      star_steps.size() > JitInt64Kernels::kMaxFusedStarSteps) {
    return false;
  }
  const size_t k_star = star_steps.size();
  auto valid_src = [&](uint8_t src) noexcept -> bool {
    if (src == 0) return true;
    if (src > k_star) return false;
    const auto& st = star_steps[src - 1U];
    return !st.is_semi && !st.is_anti;
  };
  if (k_star == 0) {
    if (!expr_col_sources.empty() || !direct_agg_sources.empty()) return false;
  } else {
    if (exprs.size() > 1U) return false;
    for (size_t s = 0; s < k_star; ++s) {
      const auto& st = star_steps[s];
      if (st.layout == StageProgram::HtLayout::kSwiss16 ||
          (st.is_semi && st.is_anti) || st.key_source > s ||
          !valid_src(st.key_source)) {
        return false;
      }
    }
    if (direct_agg_sources.size() != aggs.size()) return false;
  }
  if (!decimal_inputs.empty() && decimal_inputs.size() != exprs.size()) {
    return false;
  }
  for (const LambScalar* e : exprs) {
    if (e == nullptr || !e->Valid() || e->NeedsArena() ||
        (!e->outputs.empty() && exprs.size() != 1U)) {
      return false;
    }
  }
  if (k_star > 0) {
    if (exprs.empty()) {
      if (!expr_col_sources.empty()) return false;
    } else {
      if (expr_col_sources.size() != exprs[0]->num_inputs) return false;
      for (const uint8_t src : expr_col_sources) {
        if (!valid_src(src)) return false;
      }
    }
  }
  auto root_type = [&](uint32_t eidx, uint32_t ridx,
                       ValueType* out_vt) noexcept -> bool {
    if (eidx >= exprs.size()) return false;
    const LambScalar& prog = *exprs[eidx];
    const size_t nroots = prog.outputs.empty() ? 1U : prog.outputs.size();
    if (ridx >= nroots || prog.code.empty()) return false;
    const uint32_t rid = prog.outputs.empty()
                             ? static_cast<uint32_t>(prog.code.size() - 1U)
                             : prog.outputs[ridx];
    *out_vt = prog.code[rid].type;
    return true;
  };
  for (const auto& k : keys) {
    if (k.expr_index == JitInt64Kernels::StageGroupKeyBinding::kDirectInput) {
      if (k.root_index != 0 || !valid_src(k.row_source)) return false;
      continue;
    }
    if (k.row_source != 0) return false;
    ValueType vt = ValueType::kNull;
    if (!root_type(k.expr_index, k.root_index, &vt)) return false;
    if (k.is_double) {
      if (vt != ValueType::kDouble) return false;
    } else if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
               vt != ValueType::kTime && vt != ValueType::kTimestamp &&
               vt != ValueType::kDatetime) {
      return false;
    }
  }
  using enum JitStageAggKind;
  for (size_t ai = 0; ai < aggs.size(); ++ai) {
    const auto& a = aggs[ai];
    if (!ReduceAggDecomposable(a.spec.kind)) return false;
    const bool is_dec64 = IsDec64SumSpec(a.spec);
    if (a.spec.needs_scale && !is_dec64) return false;
    if (a.spec.kind == kCountStar) {
      if (a.expr_index != StageAggBinding::kDirectInput || a.root_index != 0 ||
          (k_star > 0 && direct_agg_sources[ai] != 0)) {
        return false;
      }
      continue;
    }
    if (a.expr_index == StageAggBinding::kDirectInput) {
      if (a.root_index != 0 ||
          (k_star > 0 && !valid_src(direct_agg_sources[ai]))) {
        return false;
      }
      continue;
    }
    if (k_star > 0 && direct_agg_sources[ai] != 0) return false;
    ValueType vt = ValueType::kNull;
    if (!root_type(a.expr_index, a.root_index, &vt)) return false;
    switch (a.spec.kind) {
      case kCountStar:
      case kCountExpr:
        break;
      case kSumInt64:
        if (is_dec64 ? (vt != ValueType::kNumeric)
                     : (vt != ValueType::kInt64 && vt != ValueType::kDate)) {
          return false;
        }
        break;
      case kMinInt64:
      case kMaxInt64:
        if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
            vt != ValueType::kTime) {
          return false;
        }
        break;
      case kSumDouble:
      case kMinDouble:
      case kMaxDouble:
        if (vt != ValueType::kDouble) return false;
        break;
    }
  }
  return true;
}
}  // namespace
OptK JitInt64Kernels::CompileReduceStage(
    span<const StageAggBinding> aggs, span<const LambScalar* const> exprs,
    const LambScalar* filter, const StageProgram* stage,
    span<const StageInputGuards> frame_guards) {
  if (!ValidReduceStageArgs(aggs, exprs, filter)) return std::nullopt;
  return Impl::Compile(exprs, filter, {}, {}, {}, {},
                       /*compile_on_miss=*/true, stage, nullptr, aggs,
                       frame_guards);
}
OptK JitInt64Kernels::LookupReduceStage(
    span<const StageAggBinding> aggs, span<const LambScalar* const> exprs,
    const LambScalar* filter, const StageProgram* stage,
    span<const StageInputGuards> frame_guards) {
  if (!ValidReduceStageArgs(aggs, exprs, filter)) return std::nullopt;
  return Impl::Compile(exprs, filter, {}, {}, {}, {},
                       /*compile_on_miss=*/false, stage, nullptr, aggs,
                       frame_guards);
}
OptK JitInt64Kernels::CompileFusedGroupedAggStage(
    span<const StageGroupKeyBinding> keys, span<const StageAggBinding> aggs,
    span<const LambScalar* const> exprs,
    LambScalar::DecimalInputs decimal_inputs,
    span<const StageInputGuards> frame_guards,
    span<const StarProbeStepSpec> star_steps,
    span<const uint8_t> expr_col_sources,
    span<const uint8_t> direct_agg_sources) {
  if (!ValidFusedGroupedAggArgs(keys, aggs, exprs, decimal_inputs, star_steps,
                                expr_col_sources, direct_agg_sources)) {
    return std::nullopt;
  }
  return Impl::Compile(exprs, nullptr, {}, {}, {}, decimal_inputs,
                       /*compile_on_miss=*/true, nullptr, nullptr, aggs,
                       frame_guards, {}, keys, star_steps, expr_col_sources,
                       direct_agg_sources);
}
OptK JitInt64Kernels::LookupFusedGroupedAggStage(
    span<const StageGroupKeyBinding> keys, span<const StageAggBinding> aggs,
    span<const LambScalar* const> exprs,
    LambScalar::DecimalInputs decimal_inputs,
    span<const StageInputGuards> frame_guards,
    span<const StarProbeStepSpec> star_steps,
    span<const uint8_t> expr_col_sources,
    span<const uint8_t> direct_agg_sources) {
  if (!ValidFusedGroupedAggArgs(keys, aggs, exprs, decimal_inputs, star_steps,
                                expr_col_sources, direct_agg_sources)) {
    return std::nullopt;
  }
  return Impl::Compile(exprs, nullptr, {}, {}, {}, decimal_inputs,
                       /*compile_on_miss=*/false, nullptr, nullptr, aggs,
                       frame_guards, {}, keys, star_steps, expr_col_sources,
                       direct_agg_sources);
}
#ifndef TINYLAMB_HAS_LLVM
OptK JitInt64Kernels::Impl::Compile(
    span<const LambScalar* const>, const LambScalar*,
    span<const JitPackedLayout>, span<const uint8_t>, LambScalar::Columns,
    LambScalar::DecimalInputs, bool, const StageProgram*,
    const StageInputGuards*, span<const StageAggBinding>,
    span<const StageInputGuards>, span<const LambScalar::DecimalInput>,
    span<const StageGroupKeyBinding>, span<const StarProbeStepSpec>,
    span<const uint8_t>, span<const uint8_t>) {
  return std::nullopt;
}
#else
namespace jit_detail {
void ApplyPreferVectorWidth(llvm::Module& mod, jit_detail::JitCompileTier tier,
                            uint16_t prefer_bits) {
  if (tier == jit_detail::JitCompileTier::kTierD || prefer_bits == 0U) return;
  const char* val = prefer_bits == 256U ? "256" : "512";
  for (auto& fn : mod) {
    if (!fn.isDeclaration()) fn.addFnAttr("prefer-vector-width", val);
  }
}

uint32_t EffectiveNumInputs(const LambScalar& program) noexcept {
  uint32_t max_plus_one = 0;
  for (const auto& inst : program.code) {
    if (inst.kind == LambScalar::Kind::kInput && inst.lhs >= max_plus_one) {
      max_plus_one = inst.lhs + 1U;
    }
  }
  return max_plus_one;
}

void AppendLambScalarKey(const LambScalar* program, bool canonicalize_inputs,
                         string* key) {
  const auto n = program ? static_cast<uint32_t>(program->code.size()) : 0U;
  key->append(reinterpret_cast<const char*>(&n), sizeof(n));
  if (!program) return;
  const uint32_t eff_inputs =
      canonicalize_inputs ? EffectiveNumInputs(*program) : program->num_inputs;
  key->append(reinterpret_cast<const char*>(&eff_inputs), sizeof(eff_inputs));
  key->append(reinterpret_cast<const char*>(&program->num_frame_slots),
              sizeof(program->num_frame_slots));
  key->append(reinterpret_cast<const char*>(&program->num_derived),
              sizeof(program->num_derived));
  const auto roots = program->outputs.size();
  key->append(reinterpret_cast<const char*>(&roots), sizeof(roots));
  for (auto id : program->outputs)
    key->append(reinterpret_cast<const char*>(&id), sizeof(id));
  const auto mask_count = program->masks.size();
  key->append(reinterpret_cast<const char*>(&mask_count), sizeof(mask_count));
  for (auto m : program->masks)
    key->append(reinterpret_cast<const char*>(&m), sizeof(m));
  const auto extra_count = program->extra_operands.size();
  key->append(reinterpret_cast<const char*>(&extra_count), sizeof(extra_count));
  for (auto id : program->extra_operands)
    key->append(reinterpret_cast<const char*>(&id), sizeof(id));
  const auto imm_count = program->imm_words.size();
  key->append(reinterpret_cast<const char*>(&imm_count), sizeof(imm_count));
  for (auto w : program->imm_words)
    key->append(reinterpret_cast<const char*>(&w), sizeof(w));
  for (const auto& inst : program->code) {
    key->push_back(static_cast<char>(inst.kind));
    key->push_back(static_cast<char>(inst.predicate_result));
    if (inst.kind == LambScalar::Kind::kCallBuiltin) {
      key->push_back(static_cast<char>(inst.arity));
      key->append(reinterpret_cast<const char*>(&inst.builtin),
                  sizeof(inst.builtin));
    }
    key->push_back(static_cast<char>(inst.unary));
    key->push_back(static_cast<char>(inst.op));
    key->push_back(static_cast<char>(inst.type));
    key->append(reinterpret_cast<const char*>(&inst.lhs), sizeof(inst.lhs));
    key->append(reinterpret_cast<const char*>(&inst.rhs), sizeof(inst.rhs));
  }
}

bool IsTriviallyTrueHotExpr(const LambScalar& p, uint32_t root_id) noexcept {
  std::array<uint32_t, 64> stack{};
  size_t sp = 0;
  stack[sp++] = root_id;
  while (sp > 0) {
    const uint32_t id = stack[--sp];
    if (id >= p.code.size()) return false;
    const auto& inst = p.code[id];
    if (inst.kind == LambScalar::Kind::kUnary && inst.unary == UO::kIsNotNull &&
        inst.lhs < p.code.size() &&
        p.code[inst.lhs].kind == LambScalar::Kind::kInput) {
      continue;
    }
    if (inst.kind == LambScalar::Kind::kUnary && inst.unary == UO::kIsTrue &&
        inst.lhs < p.code.size()) {
      if (sp >= stack.size()) return false;
      stack[sp++] = inst.lhs;
      continue;
    }
    if (inst.kind == LambScalar::Kind::kBinary && inst.op == BO::kAnd) {
      if (sp + 2U > stack.size()) return false;
      stack[sp++] = inst.lhs;
      stack[sp++] = inst.rhs;
      continue;
    }
    return false;
  }
  return true;
}

bool IsTriviallyTrueHotFilter(const LambScalar& filter) noexcept {
  if (filter.code.empty() || filter.outputs.size() > 1U) return false;
  const uint32_t root = filter.outputs.empty()
                            ? static_cast<uint32_t>(filter.code.size() - 1U)
                            : filter.outputs[0];
  return IsTriviallyTrueHotExpr(filter, root);
}

bool StripHotIsNotNullFilter(const LambScalar& src, LambScalar* out,
                             vector<uint32_t>* input_map) {
  if (src.code.empty() || src.outputs.size() > 1U ||
      !src.extra_operands.empty()) {
    return false;
  }
  const bool has_masks = !src.masks.empty();
  if (has_masks && src.masks.size() != src.code.size()) return false;
  vector<uint32_t> collapsed_parent;
  if (has_masks) {
    collapsed_parent.resize(src.code.size() + 1U, 0U);
    for (size_t i = 0; i < src.code.size(); ++i) {
      const auto& inst = src.code[i];
      if (inst.kind == LambScalar::Kind::kMask &&
          inst.GetMaskOp() == LambScalar::MaskOp::kAndRight &&
          IsTriviallyTrueHotExpr(src, inst.lhs)) {
        collapsed_parent[i + 1U] = src.MaskOf(i);
      } else {
        collapsed_parent[i + 1U] = static_cast<uint32_t>(i + 1U);
      }
    }
  }
  auto eff_mask = [&](uint32_t m) noexcept -> uint32_t {
    if (!has_masks) return 0U;
    for (size_t step = 0; m != 0U && step <= src.code.size(); ++step) {
      if (m >= collapsed_parent.size() || collapsed_parent[m] == m) return m;
      m = collapsed_parent[m];
    }
    return m;
  };
  auto is_and_right_of = [&](uint32_t rhs_id, uint32_t lhs_id) noexcept {
    if (!has_masks) return true;
    const uint32_t rm = src.MaskOf(rhs_id);
    if (eff_mask(rm) == 0U) return true;
    if (rm == 0U || rm > src.code.size()) return false;
    const auto& minst = src.code[rm - 1U];
    return minst.kind == LambScalar::Kind::kMask &&
           minst.GetMaskOp() == LambScalar::MaskOp::kAndRight &&
           minst.lhs == lhs_id && eff_mask(src.MaskOf(rm - 1U)) == 0U;
  };
  const uint32_t root = src.outputs.empty()
                            ? static_cast<uint32_t>(src.code.size() - 1U)
                            : src.outputs[0];
  if (eff_mask(src.MaskOf(root)) != 0U) return false;
  vector<uint32_t> kept;
  vector<uint8_t> split_and(src.code.size(), 0);
  bool dropped_any = false;
  vector<uint32_t> work{root};
  while (!work.empty()) {
    const uint32_t id = work.back();
    work.pop_back();
    const auto& inst = src.code[id];
    if (inst.kind == LambScalar::Kind::kBinary && inst.op == BO::kAnd &&
        eff_mask(src.MaskOf(id)) == 0U &&
        eff_mask(src.MaskOf(inst.lhs)) == 0U &&
        is_and_right_of(inst.rhs, inst.lhs)) {
      split_and[id] = 1;
      work.push_back(inst.rhs);
      work.push_back(inst.lhs);
      continue;
    }
    if (IsTriviallyTrueHotExpr(src, id)) {
      dropped_any = true;
      continue;
    }
    kept.push_back(id);
  }
  if (!dropped_any || kept.empty()) return false;

  vector<uint8_t> live(src.code.size(), 0);
  vector<uint32_t> stack = kept;
  vector<uint64_t> used_derived;
  while (!stack.empty()) {
    const uint32_t id = stack.back();
    stack.pop_back();
    if (id >= src.code.size() || live[id] != 0) continue;
    if (split_and[id] != 0) return false;
    live[id] = 1;
    const uint32_t em = eff_mask(src.MaskOf(id));
    if (em != 0U && em <= src.code.size() && live[em - 1U] == 0) {
      stack.push_back(em - 1U);
    }
    const auto& inst = src.code[id];
    if (inst.kind == LambScalar::Kind::kCallBuiltin && inst.arity > 2) {
      return false;
    }
    src.ForEachDerivedUse(id, [&](LambScalar::DerivedKind dk, uint32_t slot) {
      used_derived.push_back(LambScalar::DerivedUseKey(dk, slot));
    });
    src.ForEachOperand(id, [&](uint32_t op_id, LambScalar::Mask) {
      if (op_id < src.code.size() && live[op_id] == 0) stack.push_back(op_id);
    });
  }
  if (!used_derived.empty()) {
    std::sort(used_derived.begin(), used_derived.end());
    used_derived.erase(std::unique(used_derived.begin(), used_derived.end()),
                       used_derived.end());
    for (size_t i = 0; i < src.code.size(); ++i) {
      const auto& inst = src.code[i];
      if (inst.kind != LambScalar::Kind::kDerivedFrame) continue;
      const uint64_t dk =
          LambScalar::DerivedUseKey(inst.GetDerivedKind(), inst.rhs);
      if (std::binary_search(used_derived.begin(), used_derived.end(), dk)) {
        if (eff_mask(src.MaskOf(i)) != 0U) return false;
        live[i] = 1;
      }
    }
  }
  vector<uint32_t> used_slots;
  for (size_t i = 0; i < src.code.size(); ++i) {
    if (live[i] != 0 && src.code[i].kind == LambScalar::Kind::kInput) {
      used_slots.push_back(src.code[i].lhs);
    }
  }
  std::sort(used_slots.begin(), used_slots.end());
  used_slots.erase(std::unique(used_slots.begin(), used_slots.end()),
                   used_slots.end());
  if (used_slots.size() > kMaxHotRemapInputs) return false;

  bool any_live_mask = false;
  if (has_masks) {
    for (size_t i = 0; i < src.code.size(); ++i) {
      if (live[i] != 0 && eff_mask(src.MaskOf(i)) != 0U) {
        any_live_mask = true;
        break;
      }
    }
  }

  LambScalar stripped;
  stripped.num_inputs = static_cast<uint32_t>(used_slots.size());
  stripped.num_frame_slots = src.num_frame_slots;
  stripped.num_derived = src.num_derived;
  stripped.imm_words = src.imm_words;

  vector<uint32_t> id_map(src.code.size(), UINT32_MAX);
  for (size_t i = 0; i < src.code.size(); ++i) {
    if (live[i] == 0) continue;
    LambScalar::Inst inst = src.code[i];
    if (inst.kind == LambScalar::Kind::kInput) {
      const auto it =
          std::lower_bound(used_slots.begin(), used_slots.end(), inst.lhs);
      inst.lhs = static_cast<uint32_t>(it - used_slots.begin());
    } else if (inst.kind != LambScalar::Kind::kFrameSlot &&
               inst.kind != LambScalar::Kind::kImm &&
               inst.kind != LambScalar::Kind::kDerivedFrame &&
               inst.kind != LambScalar::Kind::kNull &&
               inst.kind != LambScalar::Kind::kEmptyIn) {
      inst.lhs = id_map[inst.lhs];
      if (inst.kind == LambScalar::Kind::kBinary ||
          inst.kind == LambScalar::Kind::kNullIf ||
          inst.kind == LambScalar::Kind::kCoalesce ||
          inst.kind == LambScalar::Kind::kIfError ||
          (inst.kind == LambScalar::Kind::kCallBuiltin && inst.arity == 2)) {
        inst.rhs = id_map[inst.rhs];
      }
    }
    id_map[i] = static_cast<uint32_t>(stripped.code.size());
    stripped.code.push_back(inst);
    if (any_live_mask) {
      const uint32_t em = eff_mask(src.MaskOf(i));
      stripped.masks.push_back(em == 0U ? 0U : (id_map[em - 1U] + 1U));
    }
  }
  uint32_t acc = id_map[kept[0]];
  for (size_t k = 1; k < kept.size(); ++k) {
    const uint32_t rhs = id_map[kept[k]];
    const uint32_t next_id = static_cast<uint32_t>(stripped.code.size());
    stripped.code.push_back(
        {LambScalar::Kind::kBinary, acc, rhs, BO::kAnd, ValueType::kInt64});
    if (any_live_mask) stripped.masks.push_back(0U);
    acc = next_id;
  }
  if (!stripped.Valid()) return false;
  *out = std::move(stripped);
  *input_map = std::move(used_slots);
  return true;
}

void AnalyzeStageFrames(const LambScalar* filter,
                        span<const LambScalar* const> programs, bool packed,
                        span<const uint8_t> input_columns,
                        LambScalar::Columns frame_columns,
                        span<const StageInputGuards> frame_guards,
                        bool wp_all_unchecked, StageOptResult* filter_opt,
                        vector<StageOptResult>* proj_opts) {
  const size_t filter_offset = filter ? 1U : 0U;
  const bool single_frame = (filter != nullptr && programs.empty()) ||
                            (filter == nullptr && programs.size() == 1);
  const StageInputGuards empty_guards;
  vector<size_t> packed_in_cols;
  if (packed && !input_columns.empty()) {
    packed_in_cols.assign(input_columns.begin(), input_columns.end());
  }
  if (filter) {
    const span<const size_t> f_cols =
        packed ? span<const size_t>{packed_in_cols}
               : (!frame_columns.empty() ? frame_columns[0]
                                         : span<const size_t>{});
    *filter_opt = AnalyzeLambScalar(
        *filter, {.root_true_only = true, .input_columns = f_cols},
        !frame_guards.empty() ? frame_guards[0] : empty_guards);
    jit_detail::RecordStageOptStats(filter_opt->stats);
  }
  proj_opts->resize(programs.size());
  for (size_t i = 0; i < programs.size(); ++i) {
    const span<const size_t> p_cols = (filter_offset + i < frame_columns.size())
                                          ? frame_columns[filter_offset + i]
                                          : span<const size_t>{};
    (*proj_opts)[i] = AnalyzeLambScalar(
        *programs[i], {.root_true_only = false, .input_columns = p_cols},
        (filter_offset + i < frame_guards.size())
            ? frame_guards[filter_offset + i]
            : empty_guards);
    jit_detail::RecordStageOptStats((*proj_opts)[i].stats);
  }
  if (wp_all_unchecked && single_frame) {
    // C14: caller proved `StageWpGuard::SatisfiedBy` with
    // `covers_all_checks == true`, so promote every instruction's own check
    // to `kGuarded` (never `kProven`) for the canonical unchecked kernel.
    StageOptResult& opt = filter ? *filter_opt : (*proj_opts)[0];
    const LambScalar& gp = filter ? *filter : *programs[0];
    const auto meta = gp.Analyze();
    size_t newly_guarded = 0;
    for (size_t i = 0; i < opt.facts.size(); ++i) {
      const auto& inst = gp.code[i];
      if (opt.facts[i].unchecked == FactStrength::kNone) {
        opt.facts[i].unchecked = FactStrength::kGuarded;
        if (i < meta.size() && meta[i].IsLive() &&
            (meta[i].MayError() || (inst.kind == LambScalar::Kind::kBinary &&
                                    inst.type == ValueType::kDate))) {
          ++newly_guarded;
        }
      }
      if (inst.type == ValueType::kDate &&
          inst.kind == LambScalar::Kind::kBinary &&
          (inst.op == BO::kAdd || inst.op == BO::kSubtract) &&
          opt.facts[i].date_range_check_free == FactStrength::kNone) {
        opt.facts[i].date_range_check_free = FactStrength::kGuarded;
      }
    }
    if (newly_guarded > 0) {
      opt.stats.unchecked_guarded += newly_guarded;
      jit_detail::RecordStageOptStats({.unchecked_guarded = newly_guarded});
    }
    opt.all_unchecked = true;
  }
}

[[nodiscard]] bool AllProjOutputsProvenNonNullUnderNonNullInputs(
    span<const LambScalar* const> programs) {
  if (programs.empty()) return false;
  for (const LambScalar* prog : programs) {
    if (prog == nullptr || prog->code.empty()) return false;
    vector<Proven<bool>> all_nn(prog->num_inputs, Proven<bool>{true});
    const StageInputGuards nn_guards{.not_null = all_nn};
    const auto hot_opt =
        AnalyzeLambScalar(*prog, {.root_true_only = false}, nn_guards);
    auto is_proven_nn = [&](size_t id) {
      return id < hot_opt.facts.size() &&
             hot_opt.facts[id].null_state == NullState::kNotNull &&
             hot_opt.facts[id].null_strength == FactStrength::kProven;
    };
    if (prog->outputs.empty()) {
      if (!is_proven_nn(prog->code.size() - 1)) return false;
    } else {
      for (uint32_t out_id : prog->outputs) {
        if (!is_proven_nn(out_id)) return false;
      }
    }
  }
  return true;
}

// Mirrors `kRoleFp` in `CompileStage` so `!nofpclass(nan inf)` is attached
// ONLY to DOUBLE inputs whose `fp_fin` fact was encoded in the cache key.
[[nodiscard]] bool IsFpRoleInput(const LambScalar& program, size_t id) {
  using enum LambScalar::Kind;
  using SF = ScalarFunctionId;
  if (id >= program.code.size()) return false;
  const auto& src = program.code[id];
  if (src.kind != kInput || src.type != ValueType::kDouble) return false;
  for (size_t i = id + 1; i < program.code.size(); ++i) {
    const auto& inst = program.code[i];
    if (inst.kind == kBinary && inst.type == ValueType::kDouble &&
        (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
         inst.op == BO::kMultiply || inst.op == BO::kDivide) &&
        (inst.lhs == id || inst.rhs == id)) {
      return true;
    }
    if (inst.kind == kCallBuiltin) {
      if ((inst.builtin == SF::kIsInf || inst.builtin == SF::kIsNan) &&
          inst.lhs == id) {
        return true;
      }
      if ((inst.builtin == SF::kSafeAdd || inst.builtin == SF::kSafeSubtract ||
           inst.builtin == SF::kSafeMultiply ||
           inst.builtin == SF::kSafeDivide) &&
          inst.arity == 2 && inst.type == ValueType::kDouble &&
          (inst.lhs == id || program.CallArg(i, 1) == id)) {
        return true;
      }
    }
  }
  return false;
}

// L3/L14: partitions a merged multi-root projection-only `LambScalar` DAG
// (`programs.size() == 1 && prog.outputs.size() >= 2`, the canonical shape
// produced by `LambProjectionStage::Merge`) into sequential SIMD loop groups
// when estimated live GPRs exceed `StagePlanOptions::kDefaultMaxLiveGprs`.
// Roots sharing a computed node for which `ShouldRematAcrossCut` returns false
[[nodiscard]] vector<MultiRootProjGroup> BuildMultiRootProjGroups(
    const LambScalar& prog, const StageOptResult* opt, bool has_input_bms,
    bool carry_out_nulls, uint64_t only_roots_mask) {
  const size_t total_nr = prog.outputs.size();
  const size_t n = prog.code.size();
  if (total_nr < 2U || n == 0U) return {};
  vector<size_t> active_roots;
  for (size_t ri = 0; ri < total_nr; ++ri) {
    if (only_roots_mask == 0ULL ||
        (ri < 64U && ((only_roots_mask >> ri) & 1ULL) != 0ULL)) {
      active_roots.push_back(ri);
    }
  }
  const size_t nr = active_roots.size();
  if (nr < 2U) return {};
  const size_t in_w = has_input_bms ? 2U : 1U;
  const size_t out_w = carry_out_nulls ? 2U : 1U;
  constexpr size_t kBudget = StagePlanOptions::kDefaultMaxLiveGprs;
  const size_t base_gprs = 2U + (prog.RequiredBindings().query ? 1U : 0U);
  if (only_roots_mask == 0ULL &&
      base_gprs + static_cast<size_t>(prog.num_inputs) * in_w + nr * out_w <=
          kBudget) {
    return {};
  }

  using Kind = LambScalar::Kind;
  using SF = ScalarFunctionId;
  const auto meta = prog.Analyze();
  vector<vector<uint8_t>> cones(nr, vector<uint8_t>(n, 0U));
  vector<vector<uint32_t>> root_ins(nr);
  vector<uint8_t> covered(n, 0U);
  vector<uint8_t> all_in(prog.num_inputs, 0U);
  size_t distinct_in = 0;
  vector<uint32_t> stack;
  for (size_t li = 0; li < nr; ++li) {
    const uint32_t rid = prog.outputs[active_roots[li]];
    if (rid >= n) return {};
    stack.clear();
    stack.push_back(rid);
    auto& cone = cones[li];
    auto& ins = root_ins[li];
    while (!stack.empty()) {
      const uint32_t cur = stack.back();
      stack.pop_back();
      if (cone[cur] != 0U) continue;
      cone[cur] = 1U;
      covered[cur] = 1U;
      const auto& inst = prog.code[cur];
      if (inst.kind == Kind::kInput) {
        if (inst.lhs < all_in.size() && all_in[inst.lhs] == 0U) {
          all_in[inst.lhs] = 1U;
          ++distinct_in;
        }
        ins.push_back(inst.lhs);
      } else if (inst.kind == Kind::kMask) {
        if (cone[inst.lhs] == 0U) stack.push_back(inst.lhs);
      } else {
        prog.ForEachOperand(cur, [&](uint32_t child, LambScalar::Mask) {
          if (cone[child] == 0U) stack.push_back(child);
        });
      }
      if (const uint32_t m = prog.MaskOf(cur);
          m != LambScalar::kRootMask && cone[m - 1U] == 0U) {
        stack.push_back(m - 1U);
      }
    }
    std::ranges::sort(ins);
    ins.erase(std::unique(ins.begin(), ins.end()), ins.end());
  }
  if (base_gprs + distinct_in * in_w + nr * out_w <= kBudget) return {};
  // Fail closed if any unreachable instruction could raise an error/replay.
  for (size_t id = 0; id < n; ++id) {
    if (covered[id] == 0U && (meta[id].MayError() || meta[id].HasFatal())) {
      return {};
    }
  }

  constexpr double kMaxCost = 1e12;
  vector<double> cost(n, 0.0);
  for (size_t id = 0; id < n; ++id) {
    const auto& inst = prog.code[id];
    if (inst.kind == Kind::kInput) {
      cost[id] = (LambScalar::SliceInput(inst.type) ||
                  inst.type == ValueType::kNumeric)
                     ? 8.0
                     : 1.0;
      continue;
    }
    if (inst.kind == Kind::kImm || inst.kind == Kind::kFrameSlot ||
        inst.kind == Kind::kNull || inst.kind == Kind::kDerivedFrame ||
        inst.kind == Kind::kMask) {
      cost[id] = 0.0;
      continue;
    }
    double c = 1.0;
    if (inst.kind == Kind::kCallBuiltin) {
      if (!prog.IsInlineBuiltin(id)) {
        c = 25.0;
      } else if (inst.builtin == SF::kDiv || inst.builtin == SF::kMod ||
                 inst.builtin == SF::kSafeDivide ||
                 inst.builtin == SF::kIeeeDivide || inst.builtin == SF::kSqrt) {
        c = 8.0;
      } else {
        c = 3.0;
      }
    } else if (inst.kind == Kind::kInSet || inst.type == ValueType::kNumeric ||
               (inst.kind == Kind::kBinary &&
                LambScalar::SliceInput(prog.code[inst.lhs].type))) {
      c = 16.0;
    } else if (inst.kind == Kind::kBinary &&
               (inst.op == BO::kDivide || inst.op == BO::kModulo)) {
      c = 8.0;
    }
    prog.ForEachOperand(static_cast<uint32_t>(id),
                        [&](uint32_t child, LambScalar::Mask) {
                          c = std::min(kMaxCost, c + cost[child]);
                        });
    cost[id] = c;
  }

  vector<size_t> parent(nr);
  for (size_t i = 0; i < nr; ++i) parent[i] = i;
  auto find = [&](size_t x) {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  };
  auto unite = [&](size_t a, size_t b) {
    a = find(a);
    b = find(b);
    if (a != b) parent[std::max(a, b)] = std::min(a, b);
  };

  for (size_t id = 0; id < n; ++id) {
    const auto& inst = prog.code[id];
    if (inst.kind == Kind::kInput || inst.kind == Kind::kImm ||
        inst.kind == Kind::kFrameSlot || inst.kind == Kind::kNull ||
        inst.kind == Kind::kDerivedFrame || inst.kind == Kind::kMask) {
      continue;
    }
    size_t first_r = SIZE_MAX;
    bool shared = false;
    for (size_t ri = 0; ri < nr; ++ri) {
      if (cones[ri][id] == 0U) continue;
      if (first_r == SIZE_MAX) {
        first_r = ri;
      } else {
        shared = true;
        break;
      }
    }
    if (!shared) continue;
    const bool has_fatal = meta[id].HasFatal();
    const bool can_dup =
        !has_fatal && !LambScalar::SliceInput(inst.type) &&
        inst.type != ValueType::kNumeric && inst.kind != Kind::kInSet &&
        !(inst.kind == Kind::kCallBuiltin && !prog.IsInlineBuiltin(id));
    const bool opt_err_never =
        opt != nullptr && id < opt->facts.size() &&
        opt->facts[id].error_state == ErrorState::kNever &&
        opt->facts[id].error_strength != FactStrength::kNone;
    const bool error_free =
        !has_fatal && (!meta[id].MayError() || opt_err_never);
    // `eval_vec` is pure, trap-free, and OR-reduces per-root `failed` masks
    // into one post-loop barrier, so re-evaluating a non-fatal node under its
    // identical `MaskOf(id)` in a second consuming loop cannot introduce a new
    // observable error.
    if (ShouldRematAcrossCut(can_dup, error_free,
                             /*proven_ok_upstream=*/!has_fatal, cost[id],
                             /*scratch_write_cost=*/2.0,
                             /*scratch_read_cost=*/2.0,
                             /*l1_pressure_cost=*/1.0)) {
      continue;
    }
    for (size_t ri = first_r + 1U; ri < nr; ++ri) {
      if (cones[ri][id] != 0U) unite(first_r, ri);
    }
  }

  // Group roots into connected components ordered by lowest root ordinal.
  vector<size_t> comp_of(nr, SIZE_MAX);
  vector<MultiRootProjGroup> comps;
  auto merge_sorted = [](vector<uint32_t>& dst, const vector<uint32_t>& src) {
    vector<uint32_t> out;
    out.reserve(dst.size() + src.size());
    std::ranges::set_union(dst, src, std::back_inserter(out));
    dst = std::move(out);
  };
  auto union_count = [](const vector<uint32_t>& a, const vector<uint32_t>& b) {
    size_t i = 0, j = 0, cnt = 0;
    while (i < a.size() && j < b.size()) {
      if (a[i] < b[j]) {
        ++i;
      } else if (b[j] < a[i]) {
        ++j;
      } else {
        ++i;
        ++j;
      }
      ++cnt;
    }
    return cnt + (a.size() - i) + (b.size() - j);
  };
  for (size_t li = 0; li < nr; ++li) {
    const size_t rep = find(li);
    if (comp_of[rep] == SIZE_MAX) {
      comp_of[rep] = comps.size();
      comps.push_back({{}, vector<uint8_t>(n, 0U), {}, false});
    }
    auto& c = comps[comp_of[rep]];
    c.roots.push_back(active_roots[li]);
    for (size_t id = 0; id < n; ++id) c.needed[id] |= cones[li][id];
    merge_sorted(c.in_slots, root_ins[li]);
  }
  if (comps.size() <= 1U) return {};

  vector<MultiRootProjGroup> groups;
  for (auto& c : comps) {
    if (!groups.empty()) {
      auto& cur = groups.back();
      const size_t m_in = union_count(cur.in_slots, c.in_slots);
      const size_t m_out = cur.roots.size() + c.roots.size();
      if (base_gprs + m_in * in_w + m_out * out_w <= kBudget) {
        cur.roots.insert(cur.roots.end(), c.roots.begin(), c.roots.end());
        for (size_t id = 0; id < n; ++id) cur.needed[id] |= c.needed[id];
        merge_sorted(cur.in_slots, c.in_slots);
        continue;
      }
    }
    groups.push_back(std::move(c));
  }
  if (groups.size() <= 1U) return {};

  for (auto& g : groups) {
    if (opt != nullptr && prog.num_derived == 0U) {
      if (opt->all_unchecked) {
        g.unchecked = true;
      } else {
        // Mirror `AnalyzeImpl`'s `all_unchecked` predicate on this group's
        // needed cone (never looser than whole-program `all_unchecked`).
        bool ok = true;
        for (size_t id = 0; id < n; ++id) {
          if (g.needed[id] == 0U) continue;
          const auto& inst = prog.code[id];
          if (id >= opt->facts.size() || meta[id].HasFatal() ||
              (meta[id].MayError() &&
               opt->facts[id].unchecked == FactStrength::kNone) ||
              (inst.kind == Kind::kBinary && inst.type == ValueType::kDate &&
               opt->facts[id].date_range_check_free == FactStrength::kNone)) {
            ok = false;
            break;
          }
        }
        g.unchecked = ok;
      }
    }
  }
  return groups;
}

uint8_t PreferWidthCacheTag(uint16_t prefer_bits) noexcept {
  return prefer_bits == 256U ? 1U : (prefer_bits == 512U ? 2U : 0U);
}

}  // namespace jit_detail

OptK JitInt64Kernels::Impl::Compile(
    span<const LambScalar* const> programs, const LambScalar* filter,
    span<const JitPackedLayout> layouts, span<const uint8_t> input_columns,
    LambScalar::Columns columns, LambScalar::DecimalInputs decimal_inputs,
    bool compile_on_miss, const StageProgram* stage,
    const StageInputGuards* guards, span<const StageAggBinding> reduce_aggs,
    span<const StageInputGuards> frame_guards,
    span<const LambScalar::DecimalInput> decimal_outputs,
    span<const StageGroupKeyBinding> group_keys,
    span<const StarProbeStepSpec> star_steps,
    span<const uint8_t> expr_col_sources,
    span<const uint8_t> direct_agg_sources) {
  const bool is_fused_grouped = !group_keys.empty();
  const bool is_reduce = !reduce_aggs.empty() && !is_fused_grouped;
  const bool is_any_agg = is_reduce || is_fused_grouped;
  if ((!filter && programs.empty() && !is_any_agg) ||
      (is_fused_grouped && (filter != nullptr || reduce_aggs.empty())) ||
      (filter && (!filter->outputs.empty() || !filter->Valid() ||
                  !filter->IsPredicate())))
    return std::nullopt;
  // Validate original frames, StageProgram, decimal layouts, and same-frame
  // column aliases before execution-only lowering (E15/E7a).
  auto has_unsupported_variadic = [](const LambScalar& p) noexcept {
    for (const auto& inst : p.code) {
      if (inst.kind != LambScalar::Kind::kCallBuiltin) continue;
      if (inst.arity <= 3) continue;
      if (inst.builtin != ScalarFunctionId::kConcat &&
          inst.builtin != ScalarFunctionId::kGreatest &&
          inst.builtin != ScalarFunctionId::kLeast) {
        return true;
      }
    }
    return false;
  };
  if (filter && has_unsupported_variadic(*filter)) return std::nullopt;
  for (const auto* program : programs) {
    if (!program || !program->Valid() || has_unsupported_variadic(*program) ||
        (!program->outputs.empty() && programs.size() != 1))
      return std::nullopt;
  }
  const bool single_frame = (filter != nullptr && programs.empty()) ||
                            (filter == nullptr && programs.size() == 1);
  const size_t filter_offset = filter ? 1U : 0U;
  const size_t total_frames = filter_offset + programs.size();
  // StageInputGuards (`guards`) is indexed by a single frame's kInput slot
  // ordinal; multi-frame stages supply per-frame `frame_guards`.
  if (guards != nullptr && (!single_frame || !frame_guards.empty()))
    return std::nullopt;
  if (!frame_guards.empty() && frame_guards.size() != total_frames)
    return std::nullopt;
  if (stage != nullptr &&
      !stage->ValidFor(filter, programs, reduce_aggs.size(), is_fused_grouped))
    return std::nullopt;
  auto frame_decimals =
      [&](size_t frame) -> span<const LambScalar::DecimalInput> {
    return decimal_inputs.empty() ? span<const LambScalar::DecimalInput>{}
                                  : decimal_inputs[frame];
  };
  auto decimal_at = [](span<const LambScalar::DecimalInput> specs,
                       uint32_t slot) -> LambScalar::DecimalInput {
    return slot < specs.size() ? specs[slot] : LambScalar::DecimalInput{};
  };
  bool has_packed_decimal = false;
  if (!decimal_inputs.empty()) {
    if (!layouts.empty() ||
        decimal_inputs.size() != filter_offset + programs.size())
      return std::nullopt;
    auto validate_frame = [&](const LambScalar& program,
                              span<const LambScalar::DecimalInput> specs) {
      if (specs.empty()) return true;
      if (specs.size() != program.num_inputs) return false;
      vector<uint8_t> is_numeric(specs.size(), 0);
      for (const auto& inst : program.code) {
        if (inst.kind == LambScalar::Kind::kInput &&
            inst.type == ValueType::kNumeric)
          is_numeric[inst.lhs] = 1;
      }
      for (size_t s = 0; s < specs.size(); ++s) {
        const auto& spec = specs[s];
        if (spec.layout == DecimalLayout::kNone) {
          if (spec.scale != kUnspecifiedDecimalScale) return false;
        } else if (spec.layout == DecimalLayout::kDec64 ||
                   spec.layout == DecimalLayout::kDec128) {
          if (!is_numeric[s] || spec.scale > Numeric128::kMaxNumericScale)
            return false;
          has_packed_decimal = true;
        } else {
          return false;
        }
      }
      return true;
    };
    if (filter && !validate_frame(*filter, decimal_inputs[0]))
      return std::nullopt;
    for (size_t i = 0; i < programs.size(); ++i)
      if (!validate_frame(*programs[i], decimal_inputs[filter_offset + i]))
        return std::nullopt;
  }
  bool has_dec64_output = false;
  if (!decimal_outputs.empty()) {
    const size_t n_out = StageOutputCount(programs);
    if (!layouts.empty() || is_any_agg || decimal_outputs.size() != n_out)
      return std::nullopt;
    auto out_type = [&](size_t oi) noexcept -> ValueType {
      if (programs.size() == 1U && !programs[0]->outputs.empty()) {
        return programs[0]->code[programs[0]->outputs[oi]].type;
      }
      return programs[oi]->code.back().type;
    };
    for (size_t oi = 0; oi < n_out; ++oi) {
      const auto& spec = decimal_outputs[oi];
      if (spec.layout == DecimalLayout::kNone) {
        if (spec.scale != kUnspecifiedDecimalScale) return std::nullopt;
      } else if (spec.layout == DecimalLayout::kDec64) {
        if (out_type(oi) != ValueType::kNumeric ||
            spec.scale > kDecimal64MaxPrecision) {
          return std::nullopt;
        }
        has_dec64_output = true;
      } else {
        return std::nullopt;
      }
    }
  }
  // Record same-frame aliases on the original frames so RunStage still checks
  // slot equality even if LowerLambScalarForExec folds `kInput(s)` into
  // `kInput(p)`.
  vector<SameFrameAlias> same_frame_aliases;
  if (!columns.empty()) {
    if (!filter || programs.empty() || columns.size() != programs.size() + 1U)
      return std::nullopt;
    for (size_t f = 0; f < columns.size(); ++f) {
      const LambScalar& fp = f == 0 ? *filter : *programs[f - 1];
      if (columns[f].size() != fp.num_inputs) return std::nullopt;
      vector<uint8_t> used(fp.num_inputs, 0);
      for (const auto& inst : fp.code) {
        if (inst.kind == LambScalar::Kind::kInput && inst.lhs < used.size())
          used[inst.lhs] = 1;
      }
      for (uint32_t s = 0; s < columns[f].size(); ++s) {
        if (!used[s]) continue;
        for (uint32_t p = 0; p < s; ++p) {
          if (used[p] && columns[f][p] == columns[f][s]) {
            same_frame_aliases.push_back({static_cast<uint32_t>(f), s, p});
            break;
          }
        }
      }
    }
  }
  // Lower frames for execution (E15 scalar algebra + direct kInRange, E7a
  // direct kCaseLut, canonicalized builtins) before SIMD routing,
  // LinkPassingRows, and cache-key serialization. Skipped on Tier D so the
  // diagnostic reference tier compiles unlowered IR.
  const bool is_tier_d =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierB) ==
      jit_detail::JitCompileTier::kTierD;
  const bool use_opt_facts = !is_tier_d;
  LambScalar lowered_filter;
  vector<LambScalar> lowered_programs;
  vector<const LambScalar*> lowered_ptrs;
  StageOptStats lower_stats{};
  if (use_opt_facts) {
    vector<size_t> packed_in_cols;
    if (!layouts.empty() && !input_columns.empty()) {
      packed_in_cols.assign(input_columns.begin(), input_columns.end());
    }
    if (filter) {
      lowered_filter = *filter;
      const span<const size_t> f_cols =
          !layouts.empty() ? span<const size_t>{packed_in_cols}
                           : ((!columns.empty() && !has_packed_decimal)
                                  ? columns[0]
                                  : span<const size_t>{});
      const StageOptStats fstats = LowerLambScalarForExec(
          lowered_filter, {.root_true_only = true, .input_columns = f_cols});
      if (compile_on_miss)
        jit_detail::AccumulateStageOptStats(lower_stats, fstats);
      if (!lowered_filter.outputs.empty() || !lowered_filter.Valid() ||
          !lowered_filter.IsPredicate()) {
        return std::nullopt;
      }
      filter = &lowered_filter;
    }
    if (!programs.empty()) {
      lowered_programs.reserve(programs.size());
      lowered_ptrs.reserve(programs.size());
      for (size_t i = 0; i < programs.size(); ++i) {
        lowered_programs.push_back(*programs[i]);
        const span<const size_t> p_cols =
            (!columns.empty() && !has_packed_decimal)
                ? columns[filter_offset + i]
                : span<const size_t>{};
        const StageOptStats pstats = LowerLambScalarForExec(
            lowered_programs.back(),
            {.root_true_only = false, .input_columns = p_cols});
        if (compile_on_miss)
          jit_detail::AccumulateStageOptStats(lower_stats, pstats);
        if (!lowered_programs.back().Valid() ||
            (!lowered_programs.back().outputs.empty() &&
             programs.size() != 1U)) {
          return std::nullopt;
        }
        lowered_ptrs.push_back(&lowered_programs.back());
      }
      programs = span<const LambScalar* const>{lowered_ptrs};
    }
  }
  StageProgram owned_stage;
  const StageProgram* stage_ir = stage;
  if (stage_ir != nullptr) {
    if (use_opt_facts && filter != nullptr) {
      owned_stage = *stage;
      for (auto& op : owned_stage.ops) {
        if (op.kind == StageProgram::OpKind::kFilter) {
          op.aux = static_cast<uint32_t>(filter->code.size() - 1U);
        }
      }
      stage_ir = &owned_stage;
    }
    if (use_opt_facts &&
        !stage_ir->ValidFor(filter, programs, reduce_aggs.size(),
                            is_fused_grouped)) {
      return std::nullopt;
    }
  } else {
    if (is_any_agg) {
      vector<uint32_t> agg_expr_indices;
      agg_expr_indices.reserve(reduce_aggs.size());
      for (const auto& a : reduce_aggs) {
        agg_expr_indices.push_back(a.expr_index);
      }
      owned_stage = StageProgram::BuildReduce(
          filter, programs, agg_expr_indices,
          /*grouped=*/is_fused_grouped, {}, group_keys.size());
    } else {
      owned_stage = StageProgram::Build(filter, programs);
    }
    if (!owned_stage.ValidFor(filter, programs, reduce_aggs.size(),
                              is_fused_grouped))
      return std::nullopt;
    stage_ir = &owned_stage;
  }
  if (!std::ranges::all_of(stage_ir->ops, [](const StageProgram::Op& op) {
        return StageProgram::IsLoopFusable(op.kind);
      })) {
    return std::nullopt;
  }
  // Ensure L3 1-shot ROF regions are always planned (both direct CompileStage
  // callers and HighProgram-planned StagePrograms) so EmitLoopRegion<W>
  // consumes concrete `tile_rows`, Cut 2 selectivity compaction, Cut 3
  // CallEscape fission, and Cut 6 L19 vertical slicing.
  if (layouts.empty() && !is_any_agg && !stage_ir->rof_planned) {
    if (stage_ir != &owned_stage) {
      owned_stage = *stage_ir;
      stage_ir = &owned_stage;
    }
    vector<const LambScalar*> rof_frames;
    rof_frames.reserve((filter ? 1U : 0U) + programs.size());
    if (filter) rof_frames.push_back(filter);
    for (const LambScalar* p : programs) rof_frames.push_back(p);
    PlanStageRegions(owned_stage, rof_frames);
  }
  const span<const LambScalar::DecimalInput> eff_dec_outputs =
      has_dec64_output ? decimal_outputs
                       : span<const LambScalar::DecimalInput>{};
  const StageRegionExecPlan region_plan =
      BuildStageRegionExecPlan(*stage_ir, filter, programs, decimal_inputs,
                               /*allow_speculative_slice=*/!is_any_agg,
                               is_any_agg, !layouts.empty(), eff_dec_outputs);
  // U4d + E10 + E18 + D2: every pure, error-sinkable fixed-width/StringSlice
  // stage, packed Dec64 fixed-output stage, speculative ASCII LOWER/UPPER slice
  // stage (arena-free in SIMD with Tier C0 deopt), Cut-3 CallEscape-split
  // stage (pure SIMD Region 0 + isolated scalar CallEscape Region 1), and
  // compact <=12-column packed selection emits explicit `<W x T>` SIMD at
  // Tier A.
  auto prog_has_spec_slice = [](const LambScalar* prog) noexcept {
    if (!prog) return false;
    for (const auto& inst : prog->code) {
      if (inst.kind == LambScalar::Kind::kCallBuiltin &&
          LambScalar::SliceInput(inst.type) &&
          (inst.builtin == ScalarFunctionId::kLower ||
           inst.builtin == ScalarFunctionId::kUpper)) {
        return true;
      }
    }
    return false;
  };
  const bool has_speculative_slice =
      prog_has_spec_slice(filter) ||
      std::any_of(programs.begin(), programs.end(), prog_has_spec_slice);
  auto prog_has_in_set = [](const LambScalar* prog) noexcept {
    if (!prog) return false;
    return std::ranges::any_of(prog->code, [](const auto& inst) {
      return inst.kind == LambScalar::Kind::kInSet;
    });
  };
  const bool has_in_set =
      prog_has_in_set(filter) ||
      std::any_of(programs.begin(), programs.end(), prog_has_in_set);
  auto prog_has_like = [](const LambScalar* prog) noexcept {
    if (!prog) return false;
    return std::ranges::any_of(prog->code, [](const auto& inst) {
      return inst.kind == LambScalar::Kind::kBinary &&
             LambScalar::IsLike(inst.op);
    });
  };
  const bool has_like_op =
      prog_has_like(filter) ||
      std::any_of(programs.begin(), programs.end(), prog_has_like);
  const bool simd_stage_ok =
      CanEmitSimdStage(programs, filter, decimal_inputs,
                       /*allow_speculative_slice=*/!is_reduce, eff_dec_outputs);
  const bool want_simd =
      !is_fused_grouped &&
      (layouts.empty() || layouts.size() <= kMaxPackedSimdCols) &&
      ((stage_ir->CanSinkErrors() &&
        ((is_reduce && !filter && programs.empty()) || simd_stage_ok)) ||
       ((has_packed_decimal || has_dec64_output || has_speculative_slice ||
         has_in_set || has_like_op) &&
        !is_reduce && simd_stage_ok) ||
       region_plan.has_call_escape);
  // Only explicit <W x T> SIMD stages and fused grouped-agg stages use the
  // lean Tier A pipeline; non-SIMD scalar loops need Tier B (O2).
  const bool lean_stage = want_simd || is_fused_grouped;
  const auto tier = jit_detail::ResolveJitCompileTier(
      lean_stage ? jit_detail::JitCompileTier::kTierA
                 : jit_detail::JitCompileTier::kTierB);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
  unsigned simd_width = 0;
  if (want_simd && tier != jit_detail::JitCompileTier::kTierD) {
    if (compile_on_miss) InitializeLlvm();
    if (const auto feats = jit_detail::TryGetHostTargetFeaturesLE()) {
      simd_width = jit_detail::SimdLaneWidth64(*feats, prefer_w);
    } else if (!compile_on_miss) {
      return std::nullopt;
    }
  }
  string key;
  key.push_back(static_cast<char>(kStageAbiVersion));
  key.push_back(static_cast<char>(tier));
  key.push_back(static_cast<char>(jit_detail::IsJitOptDisabled()));
  key.push_back(static_cast<char>(simd_width));
  key.push_back(static_cast<char>(is_reduce ? 1 : (is_fused_grouped ? 2 : 0)));
  if (is_any_agg) {
    key.push_back(static_cast<char>(reduce_aggs.size()));
    for (const auto& a : reduce_aggs) {
      key.push_back(static_cast<char>(a.spec.kind));
      key.push_back(static_cast<char>(a.spec.meta_kind_byte));
      const uint8_t bits = static_cast<uint8_t>(
          (a.spec.nullable ? 1U : 0U) | (a.spec.logical ? 2U : 0U) |
          (a.spec.lazy_exact_f64 ? 4U : 0U) | (a.spec.needs_count ? 8U : 0U) |
          (a.spec.polymorphic ? 16U : 0U) | (a.spec.needs_scale ? 32U : 0U));
      key.push_back(static_cast<char>(bits));
      key.append(reinterpret_cast<const char*>(&a.expr_index),
                 sizeof(a.expr_index));
      key.append(reinterpret_cast<const char*>(&a.root_index),
                 sizeof(a.root_index));
    }
  }
  if (is_fused_grouped) {
    key.push_back(static_cast<char>(group_keys.size()));
    for (const auto& k : group_keys) {
      key.append(reinterpret_cast<const char*>(&k.expr_index),
                 sizeof(k.expr_index));
      key.append(reinterpret_cast<const char*>(&k.root_index),
                 sizeof(k.root_index));
      const uint8_t kbits = static_cast<uint8_t>((k.nullable ? 1U : 0U) |
                                                 (k.is_double ? 2U : 0U));
      key.push_back(static_cast<char>(kbits));
      key.push_back(static_cast<char>(k.row_source));
    }
    key.push_back(static_cast<char>(star_steps.size()));
    for (const auto& st : star_steps) {
      key.push_back(static_cast<char>(st.layout));
      key.push_back(static_cast<char>(st.key_source));
      const uint8_t sbits =
          static_cast<uint8_t>((st.is_semi ? 1U : 0U) | (st.is_anti ? 2U : 0U) |
                               (st.key_nullable ? 4U : 0U));
      key.push_back(static_cast<char>(sbits));
    }
    key.push_back(static_cast<char>(expr_col_sources.size()));
    for (const uint8_t s : expr_col_sources)
      key.push_back(static_cast<char>(s));
    key.push_back(static_cast<char>(direct_agg_sources.size()));
    for (const uint8_t s : direct_agg_sources) {
      key.push_back(static_cast<char>(s));
    }
  }
  key.push_back(static_cast<char>(PreferWidthCacheTag(prefer_w)));
  bool needs_arena = filter && filter->NeedsArena();
  // A constant FOR input (width zero) still uses the compressed ABI.
  key.push_back(static_cast<char>(layouts.size()));
  for (const auto& layout : layouts) {
    key.push_back(static_cast<char>(layout.bits));
    key.push_back(static_cast<char>(layout.msb_first));
    key.push_back(static_cast<char>(layout.dictionary));
    key.push_back(static_cast<char>(layout.raw_double));
    key.push_back(static_cast<char>(layout.fastlanes));
  }
  // Length-prefix the optional filter, input_columns map, and each projection
  // in order. The full key determines the output count but excludes bindings.
  auto append = [&](const LambScalar* program) {
    const bool canon_inputs =
        program != nullptr && layouts.empty() && program->outputs.size() < 2U;
    AppendLambScalarKey(program, canon_inputs, &key);
  };
  const size_t program_count = programs.size();
  key.append(reinterpret_cast<const char*>(&program_count),
             sizeof(program_count));
  append(filter);
  const size_t input_col_count = input_columns.size();
  key.append(reinterpret_cast<const char*>(&input_col_count),
             sizeof(input_col_count));
  for (auto col : input_columns) key.push_back(static_cast<char>(col));
  for (const auto* program : programs) {
    needs_arena |= program->NeedsArena();
    append(program);
  }
  key.push_back(static_cast<char>(stage_ir->CanSinkErrors()));
  key.append(reinterpret_cast<const char*>(&region_plan.tile_rows),
             sizeof(region_plan.tile_rows));
  key.push_back(static_cast<char>(region_plan.has_selectivity_cut));
  key.push_back(static_cast<char>(region_plan.has_call_escape));
  key.append(reinterpret_cast<const char*>(&region_plan.pure_root_mask),
             sizeof(region_plan.pure_root_mask));
  key.append(reinterpret_cast<const char*>(&region_plan.escape_root_mask),
             sizeof(region_plan.escape_root_mask));
  LambScalar::Dominance links;
  if (!columns.empty()) {
    if (!filter || programs.empty()) return std::nullopt;
    auto result = filter->LinkPassingRows(programs, columns);
    if (!result) return std::nullopt;
    links = std::move(*result);
  }
  if (has_packed_decimal) {
    for (const auto& alias : links.aliases) {
      if (decimal_at(frame_decimals(alias.frame), alias.slot) !=
          decimal_at(frame_decimals(0), alias.filter_slot))
        return std::nullopt;
    }
  }
  // Encode links, never column addresses. The column IDs may change while
  // the same equality constraints still hold on a rebound batch.
  key.push_back(static_cast<char>(!columns.empty()));
  for (const auto& source : links.sources)
    for (auto id : source)
      key.append(reinterpret_cast<const char*>(&id), sizeof(id));
  const size_t alias_count = links.aliases.size();
  key.append(reinterpret_cast<const char*>(&alias_count), sizeof(alias_count));
  for (const auto& alias : links.aliases) {
    key.append(reinterpret_cast<const char*>(&alias.frame),
               sizeof(alias.frame));
    key.append(reinterpret_cast<const char*>(&alias.slot), sizeof(alias.slot));
    key.append(reinterpret_cast<const char*>(&alias.filter_slot),
               sizeof(alias.filter_slot));
  }
  const size_t same_alias_count = same_frame_aliases.size();
  key.append(reinterpret_cast<const char*>(&same_alias_count),
             sizeof(same_alias_count));
  for (const auto& alias : same_frame_aliases) {
    key.append(reinterpret_cast<const char*>(&alias.frame),
               sizeof(alias.frame));
    key.append(reinterpret_cast<const char*>(&alias.slot), sizeof(alias.slot));
    key.append(reinterpret_cast<const char*>(&alias.first_slot),
               sizeof(alias.first_slot));
  }
  // Canonicalize all-kNone decimal specs to the same key as an empty span.
  key.push_back(static_cast<char>(has_packed_decimal));
  if (has_packed_decimal) {
    auto append_decimals = [&](const LambScalar& program,
                               span<const LambScalar::DecimalInput> specs) {
      for (uint32_t s = 0; s < program.num_inputs; ++s) {
        const auto spec = decimal_at(specs, s);
        key.push_back(static_cast<char>(spec.layout));
        key.push_back(static_cast<char>(spec.scale));
        key.push_back(static_cast<char>(ClassifyDecScale(spec.scale)));
      }
    };
    if (filter) append_decimals(*filter, frame_decimals(0));
    for (size_t i = 0; i < programs.size(); ++i)
      append_decimals(*programs[i], frame_decimals(filter_offset + i));
  }
  key.push_back(static_cast<char>(has_dec64_output));
  if (has_dec64_output) {
    for (const auto& spec : eff_dec_outputs) {
      key.push_back(static_cast<char>(spec.layout));
      key.push_back(static_cast<char>(spec.scale));
    }
  }
  // Packed predicates do not receive the stage arena.
  if (needs_arena && !layouts.empty()) return std::nullopt;
  // C14/M8: append derived guard specialization tag at the end of the key
  // (never raw ZoneMap* pointers or exact [min, max]):
  //   0 = unguarded general version (also used when guards add 0 new bits)
  //   1 + guard_bits = per-inst codegen-observable fact bits (partial guards,
  //       or stages with DATE clamp / Proven input guards such as
  //       bool_canonical/not_null that can tighten C8's proven-i32 GM magic)
  //   2 = single canonical WP-satisfied all-unchecked version (EmitStage runs
  //       with `guards = nullptr` and `wp_all_unchecked = true`, eliminating
  //       overflow checks directly from `StageWpGuard::SatisfiedBy`).
  // Cap each stage at kMaxVersionsPerStage (8: 1 general + 7 specialized),
  // falling back to the unguarded version when the budget is full.
  const span<const StageInputGuards> req_frame_guards =
      !frame_guards.empty()
          ? frame_guards
          : (guards != nullptr ? span<const StageInputGuards>(guards, 1)
                               : span<const StageInputGuards>{});
  span<const StageInputGuards> effective_frame_guards{};
  string guard_bits;
  uint8_t guard_tag = 0;
  bool wp_all_unchecked = false;
  bool emit_wp_unchecked = false;
  if (use_opt_facts && !req_frame_guards.empty()) {
    constexpr uint8_t kRoleNarrow = 1U << 0;  // mul operand or div/mod LHS
    constexpr uint8_t kRoleNonNeg = 1U << 1;  // abs / div-mod LHS
    constexpr uint8_t kRoleShift = 1U << 2;   // shift RHS
    constexpr uint8_t kRoleFp = 1U << 3;      // is_inf/is_nan/fp arith
    constexpr uint8_t kRoleBool = 1U << 4;    // bool-canonical consumer
    constexpr uint8_t kRoleErr = 1U << 5;     // err_never consumer
    auto compute_op_role = [&](const LambScalar& gp, bool is_flt,
                               bool* has_role_out) {
      const size_t gn = gp.code.size();
      vector<uint8_t> op_role(gn, 0);
      for (size_t i = 0; i < gn; ++i) {
        using enum LambScalar::Kind;
        using SF = ScalarFunctionId;
        const auto& inst = gp.code[i];
        if (inst.kind == kBinary) {
          if (inst.type == ValueType::kInt64 && inst.op == BO::kMultiply) {
            op_role[inst.lhs] |= kRoleNarrow;
            op_role[inst.rhs] |= kRoleNarrow;
          } else if (inst.type == ValueType::kInt64 &&
                     (inst.op == BO::kDivide || inst.op == BO::kModulo)) {
            op_role[inst.lhs] |= kRoleNarrow | kRoleNonNeg;
          } else if (inst.type == ValueType::kInt64 &&
                     (inst.op == BO::kShiftLeft ||
                      inst.op == BO::kShiftRight)) {
            op_role[inst.rhs] |= kRoleShift;
          } else if (inst.type == ValueType::kDouble &&
                     (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                      inst.op == BO::kMultiply || inst.op == BO::kDivide)) {
            op_role[inst.lhs] |= kRoleFp;
            op_role[inst.rhs] |= kRoleFp;
            op_role[i] |= kRoleFp;
          } else if (inst.op == BO::kAnd || inst.op == BO::kOr ||
                     inst.op == BO::kXor) {
            op_role[inst.lhs] |= kRoleBool;
            op_role[inst.rhs] |= kRoleBool;
            if (inst.op == BO::kAnd) op_role[inst.rhs] |= kRoleErr;
          } else if (is_flt &&
                     (inst.op == BO::kEquals || inst.op == BO::kNotEquals ||
                      inst.op == BO::kLessThan ||
                      inst.op == BO::kLessThanEquals ||
                      inst.op == BO::kGreaterThan ||
                      inst.op == BO::kGreaterThanEquals) &&
                     (gp.code[inst.lhs].type == ValueType::kInt64 ||
                      gp.code[inst.lhs].type == ValueType::kDate ||
                      gp.code[inst.lhs].type == ValueType::kTime)) {
            op_role[inst.lhs] |= kRoleNarrow;
            op_role[inst.rhs] |= kRoleNarrow;
          }
        } else if (inst.kind == kInRange && is_flt &&
                   (gp.code[inst.lhs].type == ValueType::kInt64 ||
                    gp.code[inst.lhs].type == ValueType::kDate ||
                    gp.code[inst.lhs].type == ValueType::kTime)) {
          op_role[inst.lhs] |= kRoleNarrow;
        } else if (inst.kind == kUnary) {
          if (inst.unary == UO::kNot || inst.unary == UO::kIsTrue ||
              inst.unary == UO::kIsNotTrue || inst.unary == UO::kIsFalse ||
              inst.unary == UO::kIsNotFalse) {
            op_role[inst.lhs] |= kRoleBool;
          }
        } else if (inst.kind == kCheckBool) {
          op_role[inst.lhs] |= kRoleBool;
        } else if (inst.kind == kIfError || inst.kind == kIsError ||
                   inst.kind == kNullIfError) {
          op_role[inst.lhs] |= kRoleErr;
          op_role[i] |= kRoleErr;
        } else if (inst.kind == kCoalesce) {
          op_role[i] |= kRoleErr;
        } else if (inst.kind == kCallBuiltin) {
          if ((inst.builtin == SF::kDiv || inst.builtin == SF::kMod) &&
              inst.arity == 2) {
            op_role[inst.lhs] |= kRoleNarrow | kRoleNonNeg;
          } else if (inst.builtin == SF::kAbs &&
                     inst.type == ValueType::kInt64) {
            op_role[inst.lhs] |= kRoleNonNeg;
          } else if ((inst.builtin == SF::kInternalShiftLeft ||
                      inst.builtin == SF::kInternalShiftRight) &&
                     inst.arity == 2) {
            op_role[gp.CallArg(i, 1)] |= kRoleShift;
          } else if (inst.builtin == SF::kIsInf || inst.builtin == SF::kIsNan) {
            op_role[inst.lhs] |= kRoleFp;
          } else if ((inst.builtin == SF::kSafeAdd ||
                      inst.builtin == SF::kSafeSubtract ||
                      inst.builtin == SF::kSafeMultiply ||
                      inst.builtin == SF::kSafeDivide) &&
                     inst.arity == 2 && inst.type == ValueType::kDouble) {
            op_role[inst.lhs] |= kRoleFp;
            op_role[gp.CallArg(i, 1)] |= kRoleFp;
          }
        }
      }
      if (has_role_out != nullptr) {
        bool any = false;
        for (uint8_t r : op_role) any |= (r != 0);
        *has_role_out = any;
      }
      return op_role;
    };
    auto pack_bits = [&](const LambScalar& gp, span<const uint8_t> op_role,
                         const StageOptResult& r, bool promote_wp) {
      string out;
      out.reserve(r.facts.size() * 2U + 1U);
      for (size_t i = 0; i < r.facts.size(); ++i) {
        const auto& f = r.facts[i];
        const auto& inst = gp.code[i];
        const uint8_t role = op_role[i];
        const bool date_add_sub =
            inst.type == ValueType::kDate &&
            inst.kind == LambScalar::Kind::kBinary &&
            (inst.op == BO::kAdd || inst.op == BO::kSubtract);
        const bool has_rng =
            f.range_strength != FactStrength::kNone && !f.int_range.is_empty;
        const uint16_t narrow_bucket =
            ((role & kRoleNarrow) != 0 && f.narrow_signed_bits > 0 &&
             f.narrow_signed_bits <= 32 &&
             f.range_strength != FactStrength::kNone)
                ? static_cast<uint16_t>(
                      f.narrow_signed_bits <= 8U
                          ? 3U
                          : (f.narrow_signed_bits <= 16U ? 2U : 1U))
                : uint16_t{0};
        const bool nonneg =
            (role & kRoleNonNeg) != 0 && has_rng && f.int_range.lo >= 0;
        const bool sh_in_0_63 =
            (role & kRoleShift) != 0 && has_rng && f.int_range.Within(0, 63);
        const bool fp_fin = (role & kRoleFp) != 0 &&
                            f.double_range.IsFiniteNoNan() &&
                            f.range_strength != FactStrength::kNone;
        const bool bool_c =
            (role & kRoleBool) != 0 && f.bool_canonical != FactStrength::kNone;
        const bool err_never = f.error_state == ErrorState::kNever &&
                               f.error_strength != FactStrength::kNone;
        const uint16_t bits = static_cast<uint16_t>(
            ((promote_wp || f.unchecked != FactStrength::kNone) ? 1U : 0U) |
            (((promote_wp && date_add_sub) ||
              f.date_range_check_free != FactStrength::kNone)
                 ? 2U
                 : 0U) |
            (f.date_clamp_redundant != FactStrength::kNone ? 4U : 0U) |
            ((narrow_bucket & 1U) ? 8U : 0U) | (nonneg ? 16U : 0U) |
            (sh_in_0_63 ? 32U : 0U) | (fp_fin ? 64U : 0U) |
            (bool_c ? 128U : 0U) | (err_never ? 256U : 0U) |
            ((narrow_bucket & 2U) ? 512U : 0U));
        out.push_back(static_cast<char>(bits & 0xFFU));
        out.push_back(static_cast<char>((bits >> 8U) & 0xFFU));
      }
      out.push_back(
          static_cast<char>((promote_wp || r.all_unchecked) ? 1U : 0U));
      return out;
    };
    if (single_frame) {
      const LambScalar& gp = filter ? *filter : *programs[0];
      const StageInputGuards& fg = req_frame_guards[0];
      const StageWpGuard wp = ComputeStageWpGuard(gp);
      wp_all_unchecked = wp.covers_all_checks && wp.SatisfiedBy(fg);
      const bool has_date = std::any_of(
          gp.code.begin(), gp.code.end(),
          [](const auto& inst) { return inst.type == ValueType::kDate; });
      bool has_role_op = false;
      const vector<uint8_t> op_role =
          compute_op_role(gp, filter != nullptr, &has_role_op);
      const auto is_true = [](const Proven<bool>& b) noexcept {
        return b.value;
      };
      const bool has_proven_guard =
          std::any_of(fg.bool_canonical.begin(), fg.bool_canonical.end(),
                      is_true) ||
          std::any_of(fg.not_null.begin(), fg.not_null.end(), is_true);
      if (wp_all_unchecked && !has_date && !has_proven_guard && !has_role_op) {
        if (!wp.slots.empty() || !wp.frame_slots.empty() ||
            !wp.param_guards.empty()) {
          guard_tag = 2;
          emit_wp_unchecked = true;
        }
      } else {
        const StageOptOptions g_opts{.root_true_only = filter != nullptr};
        const string base_bits = pack_bits(
            gp, op_role, AnalyzeLambScalar(gp, g_opts), /*promote_wp=*/false);
        string cand_bits =
            pack_bits(gp, op_role, AnalyzeLambScalar(gp, g_opts, fg),
                      /*promote_wp=*/wp_all_unchecked);
        if (cand_bits != base_bits) {
          guard_tag = 1;
          guard_bits = std::move(cand_bits);
          effective_frame_guards = req_frame_guards;
          emit_wp_unchecked = wp_all_unchecked;
        }
      }
    } else {
      bool any_changed = false;
      string all_bits;
      for (size_t fi = 0; fi < total_frames; ++fi) {
        const bool is_flt = (filter != nullptr && fi == 0);
        const LambScalar& gp = is_flt ? *filter : *programs[fi - filter_offset];
        const vector<uint8_t> op_role = compute_op_role(gp, is_flt, nullptr);
        const StageOptOptions g_opts{.root_true_only = is_flt};
        const string base_bits = pack_bits(
            gp, op_role, AnalyzeLambScalar(gp, g_opts), /*promote_wp=*/false);
        const string cand_bits = pack_bits(
            gp, op_role, AnalyzeLambScalar(gp, g_opts, req_frame_guards[fi]),
            /*promote_wp=*/false);
        if (cand_bits != base_bits) any_changed = true;
        all_bits.append(cand_bits);
      }
      if (any_changed) {
        guard_tag = 1;
        guard_bits = std::move(all_bits);
        effective_frame_guards = req_frame_guards;
      }
    }
  }
  // E16 + C14: detect equal fixed-width kFrameSlot literals across sibling
  // masks (e.g. SqlTemplate ParameterSlots sharing the same bound value) and
  // include those pairs in the cache key (bounded by StageVersionBudget) while
  // guarding execution on `lits[a] == lits[b]` in RunStage / RunReduceStage.
  vector<std::pair<uint32_t, uint32_t>> e16_cand_eqs;
  if (use_opt_facts && single_frame && !req_frame_guards.empty() &&
      !req_frame_guards[0].frame_literals.empty()) {
    const LambScalar& gp = filter ? *filter : *programs[0];
    if (!gp.masks.empty()) {
      const auto flits = req_frame_guards[0].frame_literals;
      bool any_nz = false;
      bool all_le = true;
      vector<uint32_t> pinned;
      for (const auto& ins : gp.code) {
        if (ins.kind == LambScalar::Kind::kFrameSlot) {
          any_nz |= (ins.rhs != 0U);
          all_le &= (ins.rhs <= ins.lhs);
        } else if (ins.kind == LambScalar::Kind::kDerivedFrame) {
          pinned.push_back(ins.rhs);
        }
      }
      const bool use_eq = any_nz && all_le;
      std::map<std::pair<uint8_t, int64_t>, uint32_t> lit_canon;
      for (const auto& ins : gp.code) {
        if (ins.kind != LambScalar::Kind::kFrameSlot ||
            !LambScalar::FixedWidth(ins.type) || ins.lhs >= flits.size() ||
            std::ranges::find(pinned, ins.lhs) != pinned.end()) {
          continue;
        }
        const uint32_t sk = use_eq ? ins.rhs : ins.lhs;
        const auto [it, fresh] = lit_canon.try_emplace(
            {static_cast<uint8_t>(ins.type), flits[ins.lhs]}, sk);
        if (!fresh && it->second != sk) {
          e16_cand_eqs.emplace_back(std::min(it->second, ins.lhs),
                                    std::max(it->second, ins.lhs));
        }
      }
      std::ranges::sort(e16_cand_eqs);
      const auto dup = std::ranges::unique(e16_cand_eqs);
      e16_cand_eqs.erase(dup.begin(), dup.end());
    }
  }
  if (guard_tag != 0 || !e16_cand_eqs.empty()) {
    const uint64_t base_hash = SplitMix64Finalizer(std::hash<string>{}(key));
    const size_t base_len = key.size();
    key.push_back(static_cast<char>(guard_tag));
    if (guard_tag == 1) key.append(guard_bits);
    if (!e16_cand_eqs.empty()) {
      key.push_back('E');
      const uint32_t neq = static_cast<uint32_t>(e16_cand_eqs.size());
      key.append(reinterpret_cast<const char*>(&neq), sizeof(neq));
      for (const auto& [a, b] : e16_cand_eqs) {
        key.append(reinterpret_cast<const char*>(&a), sizeof(a));
        key.append(reinterpret_cast<const char*>(&b), sizeof(b));
      }
    }
    const uint64_t spec_hash = SplitMix64Finalizer(
        std::hash<std::string_view>{}(std::string_view(key).substr(base_len)));
    if (compile_on_miss && !Int64KernelsCache().Lookup(key) &&
        !StageVersionBudget::Global().TryAdmit(base_hash, spec_hash,
                                               wp_all_unchecked)) {
      key.resize(base_len);
      key.push_back(0);
      effective_frame_guards = {};
      emit_wp_unchecked = false;
      e16_cand_eqs.clear();
    }
  } else {
    key.push_back(0);
  }
  if (!compile_on_miss) {
    return Impl::Wrap(Int64KernelsCache().Lookup(key), /*cache_hit=*/true);
  }
  bool cache_hit = false;
  auto compiled = Int64KernelsCache().GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        if (use_opt_facts) {
          jit_detail::RecordStageOptStats(lower_stats);
        }
        // E16 + C14: only re-run E16 when `emit_wp_unchecked` (keyed in
        // `Int64KernelsCache`) or equal-literal `kFrameSlot` pairs (keyed via
        // `e16_cand_eqs` and checked at runtime in `RunStage` /
        // `RunReduceStage` / `RunFusedGroupedAggStage`) are active. Never pass
        // raw `ZoneMap`s or `frame_literals` as range guards here because the
        // global cache key does not encode their exact bounds/values.
        LambScalar wp_hoisted_prog;
        const LambScalar* wp_hoisted_ptr = nullptr;
        StageProgram wp_owned_stage;
        vector<std::pair<uint32_t, uint32_t>> e16_slot_eqs;
        LambScalar::Bindings e16_orig_bindings{};
        const LambScalar* e16_pre_filter = filter;
        const span<const LambScalar* const> e16_pre_programs = programs;
        const StageProgram* e16_pre_stage_ir = stage_ir;
        if (use_opt_facts && single_frame &&
            (emit_wp_unchecked || !e16_cand_eqs.empty()) && layouts.empty() &&
            !has_packed_decimal && links.aliases.empty() &&
            links.sources.empty() && same_frame_aliases.empty()) {
          const LambScalar& src = filter != nullptr ? *filter : *programs[0];
          if (!src.masks.empty()) {
            wp_hoisted_prog = src;
            const span<const size_t> f_cols =
                !columns.empty() ? columns[0] : span<const size_t>{};
            const span<const int64_t> eq_lits =
                !e16_cand_eqs.empty() ? req_frame_guards[0].frame_literals
                                      : span<const int64_t>{};
            const StageOptStats hstats = LowerLambScalarForExec(
                wp_hoisted_prog,
                {.root_true_only = filter != nullptr, .input_columns = f_cols},
                /*guards=*/nullptr, /*all_unchecked=*/emit_wp_unchecked,
                !e16_cand_eqs.empty() ? &e16_slot_eqs : nullptr, eq_lits);
            if (hstats.masks_hoisted > 0 && wp_hoisted_prog.Valid() &&
                wp_hoisted_prog.outputs.size() == src.outputs.size()) {
              wp_hoisted_prog.num_frame_slots = std::max(
                  wp_hoisted_prog.num_frame_slots, src.num_frame_slots);
              wp_hoisted_ptr = &wp_hoisted_prog;
              const LambScalar* cand_flt =
                  filter != nullptr ? wp_hoisted_ptr : nullptr;
              const span<const LambScalar* const> cand_progs =
                  filter != nullptr
                      ? programs
                      : span<const LambScalar* const>{&wp_hoisted_ptr, 1};
              if (stage == nullptr && is_any_agg) {
                vector<uint32_t> agg_expr_indices;
                agg_expr_indices.reserve(reduce_aggs.size());
                for (const auto& a : reduce_aggs) {
                  agg_expr_indices.push_back(a.expr_index);
                }
                wp_owned_stage = StageProgram::BuildReduce(
                    cand_flt, cand_progs, agg_expr_indices,
                    /*grouped=*/is_fused_grouped, {}, group_keys.size());
              } else if (stage == nullptr) {
                wp_owned_stage = StageProgram::Build(cand_flt, cand_progs);
              } else {
                wp_owned_stage = *stage_ir;
                if (filter != nullptr) {
                  for (auto& op : wp_owned_stage.ops) {
                    if (op.kind == StageProgram::OpKind::kFilter) {
                      op.aux = static_cast<uint32_t>(
                          wp_hoisted_prog.code.size() - 1U);
                    }
                  }
                }
              }
              if (wp_owned_stage.ValidFor(cand_flt, cand_progs,
                                          reduce_aggs.size(),
                                          is_fused_grouped)) {
                jit_detail::RecordStageOptStats(hstats);
                e16_orig_bindings = src.RequiredBindings();
                filter = cand_flt;
                programs = cand_progs;
                stage_ir = &wp_owned_stage;
              } else {
                wp_hoisted_ptr = nullptr;
                e16_slot_eqs.clear();
              }
            } else {
              e16_slot_eqs.clear();
            }
          }
        }
        InitializeLlvm();
        const auto t0 = Clock::now();
        auto impl = std::make_shared<Impl>();
        impl->needs_arena = needs_arena;
        impl->filtered = filter != nullptr;
        impl->tier = tier;
        impl->simd_width = simd_width;
        if (filter) impl->filter_bindings = filter->RequiredBindings();
        impl->aliases = links.aliases;
        if (!impl->aliases.empty() &&
            !impl->output_charge.TryAdd(impl->aliases.capacity() *
                                        sizeof(LambScalar::Dominance::Alias)))
          return nullptr;
        impl->same_frame_aliases = std::move(same_frame_aliases);
        if (!impl->same_frame_aliases.empty() &&
            !impl->output_charge.TryAdd(impl->same_frame_aliases.capacity() *
                                        sizeof(SameFrameAlias)))
          return nullptr;
        impl->output_bindings.resize(StageOutputCount(programs));
        if (!impl->output_charge.TryAdd(impl->output_bindings.capacity() *
                                        sizeof(LambScalar::Bindings)))
          return nullptr;
        // All roots of a shared DAG consume the first descriptor's frame.
        for (size_t i = 0; i < programs.size(); ++i)
          impl->output_bindings[i] = programs[i]->RequiredBindings();
        if (!e16_slot_eqs.empty()) {
          impl->e16_slot_eqs = std::move(e16_slot_eqs);
          if (filter != nullptr) {
            impl->filter_bindings = e16_orig_bindings;
          } else if (!impl->output_bindings.empty()) {
            impl->output_bindings[0] = e16_orig_bindings;
          }
        }
        if (tier == jit_detail::JitCompileTier::kTierD) {
          size_t diag_bytes = 0;
          if (filter) {
            impl->diag_filter = BuildStageDiagFrame(*filter, frame_decimals(0));
            diag_bytes += impl->diag_filter.input_elem_bytes.capacity();
          }
          impl->diag_frames.reserve(programs.size());
          for (size_t i = 0; i < programs.size(); ++i) {
            impl->diag_frames.push_back(BuildStageDiagFrame(
                *programs[i], frame_decimals(filter_offset + i)));
            diag_bytes += impl->diag_frames.back().input_elem_bytes.capacity();
          }
          diag_bytes += impl->diag_frames.capacity() * sizeof(StageDiagFrame);
          if (diag_bytes > 0 && !impl->output_charge.TryAdd(diag_bytes))
            return nullptr;
        }
        const bool uses_lazy = layouts.empty() && !is_any_agg;
        size_t initial_jit_bytes = 0;
        if (uses_lazy) {
          // L18: snapshot lowered frames + StageOptResult values (never raw
          // ZoneMap* or StageInputGuards*) so remaining variants compile lazily
          // into separate single-function LLVM modules on demand, and
          // RunStageTierC0 handles <64-row SIMD tails, S8 slow paths, and slab
          // exhaustion fallback.
          auto rec = std::make_unique<StageRecipe>();
          if (filter) rec->filter = *filter;
          rec->programs.reserve(programs.size());
          rec->program_ptrs.reserve(programs.size());
          for (const LambScalar* p : programs) {
            rec->programs.push_back(*p);
            rec->program_ptrs.push_back(&rec->programs.back());
          }
          rec->links = std::move(links);
          if (has_packed_decimal) {
            rec->decimal_storage.reserve(decimal_inputs.size());
            rec->decimal_spans.reserve(decimal_inputs.size());
            for (size_t fi = 0; fi < decimal_inputs.size(); ++fi) {
              const auto& sp = decimal_inputs[fi];
              auto& dst =
                  rec->decimal_storage.emplace_back(sp.begin(), sp.end());
              const LambScalar* fp =
                  fi < filter_offset
                      ? (rec->filter ? &*rec->filter : nullptr)
                      : ((fi - filter_offset) < rec->programs.size()
                             ? &rec->programs[fi - filter_offset]
                             : nullptr);
              if (fp != nullptr && !dst.empty()) {
                vector<uint8_t> used(dst.size(), 0);
                for (const auto& inst : fp->code) {
                  if (inst.kind == LambScalar::Kind::kInput &&
                      inst.lhs < used.size()) {
                    used[inst.lhs] = 1;
                  }
                }
                for (size_t s = 0; s < dst.size(); ++s) {
                  if (used[s] == 0) dst[s] = LambScalar::DecimalInput{};
                }
              }
              rec->decimal_spans.emplace_back(dst);
            }
          }
          if (has_dec64_output) {
            rec->decimal_outputs.assign(eff_dec_outputs.begin(),
                                        eff_dec_outputs.end());
            impl->decimal_outputs.assign(eff_dec_outputs.begin(),
                                         eff_dec_outputs.end());
          }
          rec->stage_ir = *stage_ir;
          if (!impl->e16_slot_eqs.empty()) {
            if (e16_pre_filter != nullptr) {
              rec->e16_orig_filter = *e16_pre_filter;
            }
            rec->e16_orig_programs.reserve(e16_pre_programs.size());
            rec->e16_orig_program_ptrs.reserve(e16_pre_programs.size());
            for (const LambScalar* p : e16_pre_programs) {
              rec->e16_orig_programs.push_back(*p);
              rec->e16_orig_program_ptrs.push_back(
                  &rec->e16_orig_programs.back());
            }
            if (e16_pre_stage_ir != nullptr) {
              rec->e16_orig_stage_ir = *e16_pre_stage_ir;
            }
          }
          rec->use_opt_facts = use_opt_facts;
          rec->wp_all_unchecked = emit_wp_unchecked;
          rec->prefer_vector_width = prefer_w;
          if (use_opt_facts && !emit_wp_unchecked &&
              ((filter != nullptr && programs.empty()) ||
               (filter == nullptr && programs.size() == 1U))) {
            const LambScalar& gp = filter ? *filter : *programs[0];
            StageWpGuard fwp = ComputeStageWpGuard(gp);
            if (fwp.covers_all_checks && fwp.slots.empty() &&
                fwp.param_guards.empty() && !fwp.frame_slots.empty()) {
              rec->frame_only_wp = std::move(fwp);
              rec->frame_only_wp_slots = gp.num_frame_slots;
            }
          }
          if (use_opt_facts) {
            AnalyzeStageFrames(filter, programs, /*packed=*/false, {}, columns,
                               effective_frame_guards, emit_wp_unchecked,
                               &rec->filter_opt, &rec->proj_opts);
          }
          if (rec->filter && rec->programs.empty() &&
              rec->links.aliases.empty() && impl->same_frame_aliases.empty() &&
              !has_packed_decimal) {
            if (IsTriviallyTrueHotFilter(*rec->filter)) {
              rec->is_hot_iota_filter = true;
            } else if (guard_tag == 0 && !emit_wp_unchecked) {
              LambScalar stripped;
              vector<uint32_t> remap;
              const LambScalar* hot_src = &*rec->filter;
              if (StripHotIsNotNullFilter(*rec->filter, &stripped, &remap)) {
                rec->hot_filter = std::move(stripped);
                rec->hot_input_map = std::move(remap);
                hot_src = &*rec->hot_filter;
                if (use_opt_facts) {
                  rec->hot_filter_opt = AnalyzeLambScalar(
                      *rec->hot_filter, {.root_true_only = true});
                }
              }
              rec->hot_cache_key.push_back('H');
              rec->hot_cache_key.push_back(static_cast<char>(kStageAbiVersion));
              rec->hot_cache_key.push_back(static_cast<char>(tier));
              rec->hot_cache_key.push_back(
                  static_cast<char>(jit_detail::IsJitOptDisabled()));
              rec->hot_cache_key.push_back(static_cast<char>(simd_width));
              rec->hot_cache_key.push_back(
                  static_cast<char>(PreferWidthCacheTag(prefer_w)));
              rec->hot_cache_key.push_back(
                  static_cast<char>(stage_ir->CanSinkErrors()));
              AppendLambScalarKey(hot_src, /*canonicalize_inputs=*/true,
                                  &rec->hot_cache_key);
            }
          } else if (!rec->filter && rec->programs.size() == 1U &&
                     rec->links.aliases.empty() &&
                     impl->same_frame_aliases.empty() && !has_packed_decimal &&
                     !has_dec64_output && guard_tag == 0 &&
                     !emit_wp_unchecked) {
            const LambScalar& p0 = rec->programs[0];
            const bool uses_input = std::any_of(
                p0.code.begin(), p0.code.end(), [](const LambScalar::Inst& x) {
                  return x.kind == LambScalar::Kind::kInput;
                });
            if (!uses_input) {
              LambScalar canon = p0;
              canon.num_inputs = 0;
              if (canon.Valid()) {
                rec->hot_proj = std::move(canon);
                rec->hot_proj_ptrs.push_back(&*rec->hot_proj);
                if (use_opt_facts) {
                  rec->hot_proj_opts.push_back(
                      AnalyzeLambScalar(*rec->hot_proj, {}));
                }
                rec->hot_cache_key.push_back('P');
                rec->hot_cache_key.push_back(
                    static_cast<char>(kStageAbiVersion));
                rec->hot_cache_key.push_back(static_cast<char>(tier));
                rec->hot_cache_key.push_back(
                    static_cast<char>(jit_detail::IsJitOptDisabled()));
                rec->hot_cache_key.push_back(static_cast<char>(simd_width));
                rec->hot_cache_key.push_back(
                    static_cast<char>(PreferWidthCacheTag(prefer_w)));
                rec->hot_cache_key.push_back(
                    static_cast<char>(stage_ir->CanSinkErrors()));
                AppendLambScalarKey(&*rec->hot_proj,
                                    /*canonicalize_inputs=*/true,
                                    &rec->hot_cache_key);
              }
            }
          }
          const vector<uint8_t> pure_proj0_cone =
              (region_plan.has_call_escape && !rec->programs.empty() &&
               region_plan.pure_root_mask != 0ULL)
                  ? ComputeRootCone(rec->programs[0],
                                    region_plan.pure_root_mask)
                  : vector<uint8_t>{};
          auto collect_frame_meta = [&](uint32_t frame, const LambScalar& p) {
            const bool restrict_derived_to_pure =
                region_plan.has_call_escape && frame == 1U;
            for (size_t id = 0; id < p.code.size(); ++id) {
              const auto& inst = p.code[id];
              if (inst.kind == LambScalar::Kind::kInput) {
                impl->input_slots.push_back({frame, inst.lhs});
              } else if (use_opt_facts &&
                         inst.kind == LambScalar::Kind::kDerivedFrame) {
                if (restrict_derived_to_pure &&
                    (pure_proj0_cone.empty() || pure_proj0_cone[id] == 0U)) {
                  continue;
                }
                using DK = LambScalar::DerivedKind;
                const DK dk = inst.GetDerivedKind();
                const auto woff =
                    static_cast<uint32_t>(p.DerivedWordOffset(inst.lhs));
                if (dk == DK::kDivMagicI64 || dk == DK::kLikeDesc ||
                    dk == DK::kInSetDesc) {
                  impl->s8_derived_refs.push_back({frame, inst.rhs, woff, dk});
                }
                if ((dk == DK::kDivMagicI64 || dk == DK::kLikeDesc ||
                     dk == DK::kInSetDesc || dk == DK::kSliceHeader8) &&
                    impl->shape_refs.size() < Impl::kMaxShapeRefsPerStage) {
                  bool is_str_in = false;
                  if (dk == DK::kInSetDesc) {
                    is_str_in = inst.type == ValueType::kVarChar;
                  }
                  impl->shape_refs.push_back(
                      {frame, inst.rhs, woff, dk, is_str_in});
                }
              }
            }
          };
          if (rec->filter) collect_frame_meta(0U, *rec->filter);
          for (size_t i = 0; i < rec->programs.size(); ++i) {
            collect_frame_meta(static_cast<uint32_t>(i + 1U), rec->programs[i]);
          }
          std::sort(impl->input_slots.begin(), impl->input_slots.end());
          impl->input_slots.erase(
              std::unique(impl->input_slots.begin(), impl->input_slots.end()),
              impl->input_slots.end());
          impl->cache_key = key;
          const size_t meta_bytes =
              rec->EstimateBytes() + impl->cache_key.capacity() +
              impl->input_slots.capacity() * sizeof(StageInputSlot) +
              impl->s8_derived_refs.capacity() * sizeof(S8DerivedRef) +
              impl->shape_refs.capacity() * sizeof(ShapeRef) +
              impl->decimal_outputs.capacity() *
                  sizeof(LambScalar::DecimalInput);
          if (!impl->output_charge.TryAdd(meta_bytes)) return nullptr;
          impl->recipe = std::move(rec);
          impl->all_outputs_nonnull_hot =
              use_opt_facts && !programs.empty() &&
              AllProjOutputsProvenNonNullUnderNonNullInputs(programs);
          impl->is_stage = true;
        } else if (is_reduce) {
          impl->is_reduce = true;
          impl->cache_key = key;
          impl->reduce_expr_count = programs.size();
          impl->reduce_aggs.assign(reduce_aggs.begin(), reduce_aggs.end());
          vector<JitGroupAggSpec> specs;
          specs.reserve(reduce_aggs.size());
          size_t na_f64 = 0;
          bool all_f64 = true;
          for (const auto& a : reduce_aggs) {
            specs.push_back(a.spec);
            if (a.spec.kind == JitStageAggKind::kSumDouble) {
              ++na_f64;
            } else {
              all_f64 = false;
            }
          }
          impl->reduce_layout = AggStateLayout::Build(specs);
          impl->reduce_any_sum_double = na_f64 > 0;
          impl->reduce_all_sum_double = all_f64;
          impl->reduce_default_two_limb = na_f64 >= 3U;
          auto rec = std::make_unique<StageRecipe>();
          if (filter) rec->filter = *filter;
          rec->programs.reserve(programs.size());
          rec->program_ptrs.reserve(programs.size());
          for (const LambScalar* p : programs) {
            rec->programs.push_back(*p);
            rec->program_ptrs.push_back(&rec->programs.back());
          }
          rec->links = links;
          rec->stage_ir = *stage_ir;
          rec->reduce_aggs = impl->reduce_aggs;
          rec->use_opt_facts = use_opt_facts;
          rec->wp_all_unchecked = emit_wp_unchecked;
          rec->prefer_vector_width = prefer_w;
          if (use_opt_facts) {
            AnalyzeStageFrames(filter, programs, /*packed=*/false, {}, columns,
                               effective_frame_guards, emit_wp_unchecked,
                               &rec->filter_opt, &rec->proj_opts);
          }
          auto collect_reduce_inputs = [&](uint32_t frame,
                                           const LambScalar& p) {
            for (const auto& inst : p.code) {
              if (inst.kind == LambScalar::Kind::kInput) {
                impl->input_slots.push_back({frame, inst.lhs});
              }
            }
          };
          if (rec->filter) collect_reduce_inputs(0U, *rec->filter);
          for (size_t i = 0; i < rec->programs.size(); ++i) {
            collect_reduce_inputs(static_cast<uint32_t>(i + 1U),
                                  rec->programs[i]);
          }
          std::sort(impl->input_slots.begin(), impl->input_slots.end());
          impl->input_slots.erase(
              std::unique(impl->input_slots.begin(), impl->input_slots.end()),
              impl->input_slots.end());
          auto has_slice_or_num_input = [](const LambScalar* p) {
            if (!p) return false;
            for (const auto& inst : p->code) {
              if (inst.kind == LambScalar::Kind::kInput &&
                  (LambScalar::SliceInput(inst.type) ||
                   inst.type == ValueType::kNumeric)) {
                return true;
              }
            }
            return false;
          };
          impl->reduce_can_simd_sel = !has_slice_or_num_input(filter);
          for (const LambScalar* p : programs) {
            impl->reduce_can_simd_sel &= !has_slice_or_num_input(p);
          }
          const size_t meta_bytes =
              rec->EstimateBytes() + impl->cache_key.capacity() +
              impl->reduce_aggs.capacity() * sizeof(StageAggBinding) +
              impl->input_slots.capacity() * sizeof(StageInputSlot);
          if (!impl->output_charge.TryAdd(meta_bytes)) return nullptr;
          impl->recipe = std::move(rec);
        } else if (is_fused_grouped) {
          impl->is_fused_grouped = true;
          impl->cache_key = key;
          impl->reduce_expr_count = programs.size();
          impl->reduce_aggs.assign(reduce_aggs.begin(), reduce_aggs.end());
          impl->fused_group_keys.assign(group_keys.begin(), group_keys.end());
          impl->fused_star_steps.assign(star_steps.begin(), star_steps.end());
          vector<JitGroupAggSpec> specs;
          specs.reserve(reduce_aggs.size());
          size_t stride = 0;
          bool uses_two_sum = false;
          bool any_dec64 = false;
          for (const auto& a : reduce_aggs) {
            specs.push_back(a.spec);
            uses_two_sum |= (a.spec.kind == JitStageAggKind::kSumDouble &&
                             a.spec.lazy_exact_f64);
            any_dec64 |= IsDec64SumSpec(a.spec);
            if (a.spec.kind == JitStageAggKind::kSumDouble) {
              stride += 4U;
            } else if (a.spec.kind == JitStageAggKind::kSumInt64) {
              stride += 3U;
            } else if (IsAggExtreme(a.spec.kind)) {
              stride += 2U;
            } else {
              stride += 1U;
            }
          }
          impl->group_agg_layout = AggStateLayout::Build(specs);
          impl->group_agg_uses_two_sum = uses_two_sum;
          impl->fused_grouped_any_dec64 = any_dec64;
          impl->fused_soa_stride = stride;
          auto rec = std::make_unique<StageRecipe>();
          rec->programs.reserve(programs.size());
          rec->program_ptrs.reserve(programs.size());
          for (const LambScalar* p : programs) {
            rec->programs.push_back(*p);
            rec->program_ptrs.push_back(&rec->programs.back());
          }
          if (has_packed_decimal) {
            rec->decimal_storage.reserve(decimal_inputs.size());
            rec->decimal_spans.reserve(decimal_inputs.size());
            for (const auto& sp : decimal_inputs) {
              auto& dst =
                  rec->decimal_storage.emplace_back(sp.begin(), sp.end());
              rec->decimal_spans.emplace_back(dst);
            }
          }
          rec->links = links;
          rec->stage_ir = *stage_ir;
          rec->reduce_aggs = impl->reduce_aggs;
          rec->group_keys = impl->fused_group_keys;
          rec->star_steps = impl->fused_star_steps;
          rec->expr_col_sources.assign(expr_col_sources.begin(),
                                       expr_col_sources.end());
          rec->direct_agg_sources.assign(direct_agg_sources.begin(),
                                         direct_agg_sources.end());
          rec->use_opt_facts = use_opt_facts;
          rec->wp_all_unchecked = emit_wp_unchecked;
          rec->prefer_vector_width = prefer_w;
          if (use_opt_facts) {
            AnalyzeStageFrames(nullptr, programs, /*packed=*/false, {}, columns,
                               effective_frame_guards, emit_wp_unchecked,
                               &rec->filter_opt, &rec->proj_opts);
          }
          const size_t meta_bytes =
              rec->EstimateBytes() + impl->cache_key.capacity() +
              impl->reduce_aggs.capacity() * sizeof(StageAggBinding) +
              impl->fused_group_keys.capacity() * sizeof(StageGroupKeyBinding) +
              impl->fused_star_steps.capacity() * sizeof(StarProbeStepSpec);
          if (!impl->output_charge.TryAdd(meta_bytes)) return nullptr;
          impl->recipe = std::move(rec);
        } else {
          const auto sym = "tinylamb_scalar_stage";
          IrUnit unit(sym);
          CodegenBuilder(unit).EmitStage(
              programs, filter, layouts, input_columns, links, decimal_inputs,
              *stage_ir, simd_width, use_opt_facts,
              effective_frame_guards.empty() ? nullptr
                                             : &effective_frame_guards[0],
              columns, CodegenBuilder::StageVariant::kEntry, nullptr,
              emit_wp_unchecked);
          ApplyPreferVectorWidth(*unit.mod, tier, prefer_w);
          auto jit = unit.Compile(sym, tier);
          if (!jit) return nullptr;
          impl->packed_selection = jit->Lookup<PackedFn>(sym);
          if (!impl->packed_selection) return nullptr;
          impl->column_count = layouts.size();
          std::copy(layouts.begin(), layouts.end(), impl->layouts.begin());
          initial_jit_bytes = jit->ChargedBytes();
          impl->jit = std::move(jit);
        }
        impl->cache_charged_bytes =
            initial_jit_bytes + impl->output_charge.Bytes();
        impl->compile_ms.store(ElapsedMs(t0), std::memory_order_relaxed);
        return impl;
      },
      [](const KernelImplPtr& p) { return p->cache_charged_bytes; },
      &cache_hit);
  return Impl::Wrap(std::move(compiled), cache_hit);
}

#endif  // TINYLAMB_HAS_LLVM
TINYLAMB_JIT_CALL_BOUNDARY
uint64_t JitInt64Kernels::RunPackedSelection(span<const JitPackedInput> columns,
                                             uint64_t count,
                                             const int64_t* literals,
                                             uint32_t* logical) const noexcept {
  if (!impl_ || !impl_->packed_selection || count > UINT32_MAX ||
      columns.size() != impl_->column_count)
    return UINT64_MAX;
  if (!count) return 0;
  if (!logical || (impl_->filter_bindings.query && !literals))
    return UINT64_MAX;
  array<Impl::PackedColumn, kMaxJitCols> args;
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& [codes, first_row, nulls, base, dictionary, null_offset] =
        columns[i];
    const auto& layout = impl_->layouts[i];
    uint64_t bytes = 0;
    if (layout.fastlanes) {
      // FastLanes packs one 1024-value tile in `128 * bits` bytes.
      if (first_row > 1024ULL || count > 1024ULL - first_row) {
        return UINT64_MAX;
      }
      bytes = uint64_t{128} * layout.bits;
      if (codes.size() < bytes) return UINT64_MAX;
    } else {
      // Two 32-bit row counts and a width <= 64 fit in uint64_t.
      bytes = ((first_row + count) * layout.bits + 7) / 8;
      if (bytes > codes.size() || (layout.raw_double && base != 0))
        return UINT64_MAX;
    }
    auto& arg = args[i];
    const uint8_t* adj_nulls = reinterpret_cast<const uint8_t*>(nulls);
    uint32_t adj_null_offset = nulls != nullptr ? null_offset : 0U;
    if constexpr (std::endian::native == std::endian::little) {
      if (adj_nulls != nullptr) {
        adj_nulls += (adj_null_offset >> 3U);
        adj_null_offset &= 7U;
      }
    }
    arg = {codes.data(),    adj_nulls, dictionary.data(), base, first_row,
           adj_null_offset, bytes};
    if (layout.dictionary) {
      if (dictionary.size() % sizeof(int64_t)) return UINT64_MAX;
      arg.base = static_cast<int64_t>(dictionary.size() / sizeof(int64_t));
      // Even an empty dictionary may back a slice containing only NULLs.
      if (!arg.base)
        arg.entries = reinterpret_cast<const uint8_t*>(&kDummyDictZero);
    } else if (!dictionary.empty()) {
      return UINT64_MAX;
    }
  }
  if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
      !CheckPackedSelectionDisjoint(
          columns, span(impl_->layouts.data(), impl_->column_count), count,
          literals, impl_->diag_filter.literal_slots, logical)) {
    return UINT64_MAX;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->jit) impl_->jit->RecordExecution(count);
#endif
  // Peel a short (1..7 row) unaligned prefix through the same kernel (whose
  // prologue immediately tail-calls `packed_edge_fn`) when doing so aligns
  // every sub-word FastLanes column to `simd_width` and every little-endian
  // nullable column's `null_offset` to a byte boundary. This keeps multi-column
  // scans with mismatched chunk boundaries or mid-byte RLE-split null offsets
  // on the SIMD fast path without adding a non-tail call (and caller-saved
  // spills) to the hot SIMD prologue.
  const uint32_t simd_w = impl_->simd_width;
  if (simd_w >= 2U && simd_w <= 8U && impl_->column_count <= 4U &&
      count >= uint64_t{simd_w} * 2U) {
    uint32_t null_cand = 0U;
    uint32_t fl_cand = 0U;
    uint32_t fl_first0 = 0U;
    bool has_fl = false;
    bool fl_same = true;
    bool all_ok = true;
    for (size_t i = 0; i < impl_->column_count; ++i) {
      const auto& layout = impl_->layouts[i];
      const auto& arg = args[i];
      if (arg.nulls != nullptr) {
        if constexpr (std::endian::native == std::endian::little) {
          if (arg.null_offset != 0U) {
            all_ok = false;
            if (null_cand == 0U) null_cand = 8U - arg.null_offset;
          }
        } else {
          all_ok = false;
          null_cand = 0U;
          fl_cand = 0U;
          break;
        }
      }
      if (layout.fastlanes && layout.bits != 32 && layout.bits != 64) {
        if (!has_fl) {
          fl_first0 = arg.first;
          has_fl = true;
        } else if (arg.first != fl_first0) {
          fl_same = false;
        }
        const uint32_t rem = arg.first & (simd_w - 1U);
        if (rem != 0U) {
          all_ok = false;
          if (fl_cand == 0U) fl_cand = simd_w - rem;
        }
      }
    }
    // Prefer the mod-8 nullable candidate because 8 is a multiple of every
    // simd_w in {2, 4, 8}; the verify loop checks all columns together.
    const uint32_t cand = null_cand != 0U ? null_cand : fl_cand;
    if (!all_ok && fl_same && cand > 0U && count >= uint64_t{cand} + simd_w) {
      bool aligns_all = true;
      for (size_t i = 0; i < impl_->column_count; ++i) {
        const auto& layout = impl_->layouts[i];
        const auto& arg = args[i];
        if (layout.bits > 0 && arg.first > UINT32_MAX - cand) {
          aligns_all = false;
          break;
        }
        if (layout.fastlanes && layout.bits != 32 && layout.bits != 64 &&
            ((arg.first + cand) & (simd_w - 1U)) != 0U) {
          aligns_all = false;
          break;
        }
        if (arg.nulls != nullptr) {
          if constexpr (std::endian::native == std::endian::little) {
            if (((arg.null_offset + cand) & 7U) != 0U) {
              aligns_all = false;
              break;
            }
          } else {
            aligns_all = false;
            break;
          }
        }
      }
      if (aligns_all) {
        const uint64_t kept1 =
            impl_->packed_selection(args.data(), literals, cand, logical);
        if (kept1 == UINT64_MAX) return UINT64_MAX;
        for (size_t i = 0; i < impl_->column_count; ++i) {
          if (impl_->layouts[i].bits > 0) args[i].first += cand;
          if (args[i].nulls != nullptr) {
            if constexpr (std::endian::native == std::endian::little) {
              const uint32_t new_off = args[i].null_offset + cand;
              args[i].nulls += (new_off >> 3U);
              args[i].null_offset = new_off & 7U;
            } else {
              args[i].null_offset += cand;
            }
          }
        }
        const uint64_t kept2 = impl_->packed_selection(
            args.data(), literals, count - cand, logical + kept1);
        if (kept2 == UINT64_MAX) return UINT64_MAX;
        for (uint64_t k = 0; k < kept2; ++k) logical[kept1 + k] += cand;
        return kept1 + kept2;
      }
    }
  }
  return impl_->packed_selection(args.data(), literals, count, logical);
}
uint64_t JitInt64Kernels::RunSelection(const LambScalar::Input* inputs,
                                       const int64_t* literals,
                                       const uint32_t* selection,
                                       uint64_t count, uint32_t* logical_rows,
                                       LambStageArena* arena,
                                       bool* ran_llvm) const noexcept {
  CHECK_MSG(impl_ && impl_->is_stage && impl_->output_bindings.empty(),
            "not a selection kernel");
  return RunStage(span<const LambScalar::Output>{}, selection, count, inputs,
                  literals, logical_rows, arena, ran_llvm);
}

uint64_t JitInt64Kernels::RunStage(
    const LambScalar::Input* inputs, const int64_t* literals,
    const uint32_t* selection, uint64_t count, int64_t* output,
    uint64_t* output_nulls, const LambScalar::Input* filter_inputs,
    const int64_t* filter_literals, uint32_t* logical_rows,
    LambStageArena* arena, bool* ran_llvm) const noexcept {
  const LambScalar::Output outputs[] = {
      {inputs, literals, output, output_nulls}};
  return RunStage(outputs, selection, count, filter_inputs, filter_literals,
                  logical_rows, arena, ran_llvm);
}

TINYLAMB_JIT_CALL_BOUNDARY
uint64_t JitInt64Kernels::RunStage(span<const LambScalar::Output> outputs,
                                   const uint32_t* selection, uint64_t count,
                                   const LambScalar::Input* filter_inputs,
                                   const int64_t* filter_literals,
                                   uint32_t* logical_rows,
                                   LambStageArena* arena,
                                   bool* ran_llvm) const noexcept {
  if (ran_llvm != nullptr) *ran_llvm = false;
  CHECK_MSG(impl_ && impl_->is_stage, "not a scalar stage kernel");
  if (outputs.size() != impl_->output_bindings.size() ||
      (impl_->needs_arena && !arena) || count >= UINT64_MAX - 1ULL ||
      (impl_->filtered && (count > UINT32_MAX || (count && !logical_rows))))
    return UINT64_MAX;
  if (!count) return 0;
  if (!impl_->filter_bindings.Accepts(filter_inputs, filter_literals))
    return UINT64_MAX;
  for (size_t i = 0; i < outputs.size(); ++i)
    if (!outputs[i].values || !impl_->output_bindings[i].Accepts(
                                  outputs[i].inputs, outputs[i].literals))
      return UINT64_MAX;
  for (const auto& alias : impl_->aliases) {
    const auto& source = filter_inputs[alias.filter_slot];
    const auto& dest = (alias.frame ? outputs[alias.frame - 1].inputs
                                    : filter_inputs)[alias.slot];
    if (source.values != dest.values || source.nulls != dest.nulls)
      return UINT64_MAX;
  }
  for (const auto& alias : impl_->same_frame_aliases) {
    const auto* frame_inputs =
        alias.frame ? outputs[alias.frame - 1].inputs : filter_inputs;
    if (!frame_inputs ||
        frame_inputs[alias.slot].values !=
            frame_inputs[alias.first_slot].values ||
        frame_inputs[alias.slot].nulls != frame_inputs[alias.first_slot].nulls)
      return UINT64_MAX;
  }
  bool any_null = false;
  bool any_null_ptr = false;
  if (selection == nullptr) {
    for (const auto& s : impl_->input_slots) {
      const auto* ins =
          s.frame == 0 ? filter_inputs : outputs[s.frame - 1U].inputs;
      if (ins[s.slot].values == nullptr) any_null_ptr = true;
      if (ins[s.slot].nulls != nullptr) any_null = true;
    }
  }
  Impl::Variant v = Impl::SelectVariant(selection, any_null);
  if (impl_->input_slots.empty() && v == Impl::Variant::kWarm) {
    v = Impl::Variant::kHot;
  }
  bool bad_derived_err = false;
  bool needs_scalar_llvm = false;
  if (v != Impl::Variant::kGen && !impl_->s8_derived_refs.empty()) {
    using DK = LambScalar::DerivedKind;
    for (const auto& ref : impl_->s8_derived_refs) {
      const int64_t* lits =
          ref.frame == 0 ? filter_literals : outputs[ref.frame - 1U].literals;
      if (lits == nullptr) continue;
      if (ref.kind == DK::kDivMagicI64) {
        const DivClass dc =
            ClassifyDivMagic(static_cast<uint64_t>(lits[ref.word_off + 1U]));
        if (dc == DivClass::kZero || dc == DivClass::kReplay) {
          bad_derived_err = true;
          break;
        }
        if (dc == DivClass::kPosOne || dc == DivClass::kNegOne) {
          needs_scalar_llvm = true;
        }
      } else if (ref.kind == DK::kLikeDesc) {
        const uint64_t w0 = static_cast<uint64_t>(lits[ref.word_off]);
        const uint64_t w1 = static_cast<uint64_t>(lits[ref.word_off + 1U]);
        const int64_t pat_off = lits[ref.src_slot];
        const uint64_t pat_len =
            pat_off >= 0 ? static_cast<uint64_t>(lits[pat_off]) : UINT64_MAX;
        const LikeShape ls = ClassifyLikeDesc(w0, w1, pat_len);
        if (ls == LikeShape::kInvalid) {
          bad_derived_err = true;
          break;
        }
        const bool fast_shape = ls == LikeShape::kExact ||
                                ls == LikeShape::kPrefix ||
                                ls == LikeShape::kSuffix ||
                                (ls == LikeShape::kContains &&
                                 (w1 & kLikeDescAsciiLiteral) != 0ULL);
        if (!fast_shape) needs_scalar_llvm = true;
      } else if (ref.kind == DK::kInSetDesc) {
        const bool valid =
            lits[ref.word_off + 1U] == 0 && lits[ref.word_off] != 0;
        if (!valid) {
          bad_derived_err = true;
          break;
        }
        const auto* set =
            std::bit_cast<const CompiledInConstantSet*>(lits[ref.word_off]);
        const bool is_str = set->domain_type == ValueType::kVarChar;
        const InTier in_tier =
            ClassifyInTier(set->physical_view.kind, is_str, true);
        const bool inline_ok =
            is_str ? (std::endian::native == std::endian::little &&
                      in_tier == InTier::kSmallStr)
                   : (in_tier == InTier::kInline1To8 ||
                      in_tier == InTier::kMask64 || in_tier == InTier::kBitset);
        if (!inline_ok) needs_scalar_llvm = true;
      }
    }
  }
  if (!bad_derived_err && needs_scalar_llvm && impl_->simd_width >= 2U &&
      v != Impl::Variant::kGen) {
    v = Impl::Variant::kDenseScalar;
  }
  const bool simd_dense = impl_->simd_width >= 2U && v != Impl::Variant::kGen &&
                          v != Impl::Variant::kDenseScalar;
  const bool hot_nulls_elided = (v == Impl::Variant::kHot) &&
                                impl_->all_outputs_nonnull_hot &&
                                (simd_dense || !impl_->filtered);
  bool any_out_null_missing = false;
  for (size_t i = 0; i < outputs.size(); ++i) {
    if (outputs[i].nulls == nullptr) {
      if (!hot_nulls_elided) return UINT64_MAX;
      any_out_null_missing = true;
    }
  }
  if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
      !CheckStageDisjoint(outputs, selection, count, impl_->filtered,
                          impl_->diag_filter, impl_->diag_frames, filter_inputs,
                          filter_literals, logical_rows, arena)) {
    return UINT64_MAX;
  }
#ifdef TINYLAMB_HAS_LLVM
  const auto& rec = *impl_->recipe;
  bool e16_eq_ok = true;
  if (!impl_->e16_slot_eqs.empty()) {
    const int64_t* eq_lits =
        impl_->filtered ? filter_literals
                        : (!outputs.empty() ? outputs[0].literals : nullptr);
    e16_eq_ok = eq_lits != nullptr &&
                std::ranges::all_of(impl_->e16_slot_eqs, [&](const auto& p) {
                  return eq_lits[p.first] == eq_lits[p.second];
                });
  }
  const LambScalar* flt = (!e16_eq_ok && rec.e16_orig_filter)
                              ? &*rec.e16_orig_filter
                              : (rec.filter ? &*rec.filter : nullptr);
  const span<const LambScalar* const> c0_progs =
      (!e16_eq_ok && !rec.e16_orig_program_ptrs.empty())
          ? span<const LambScalar* const>(rec.e16_orig_program_ptrs)
          : span<const LambScalar* const>(rec.program_ptrs);
  const StageProgram* c0_stage =
      (!e16_eq_ok && !rec.e16_orig_stage_ir.ops.empty())
          ? &rec.e16_orig_stage_ir
          : &rec.stage_ir;
  auto finish_c0 = [&](span<const LambScalar::Output> eff_outs,
                       uint64_t initial_out_count,
                       uint64_t out_ret) noexcept -> uint64_t {
    if (out_ret == UINT64_MAX || impl_->decimal_outputs.empty()) return out_ret;
    for (size_t i = 0; i < eff_outs.size(); ++i) {
      const auto& od = impl_->decimal_outputs[i];
      if (od.layout != DecimalLayout::kDec64) continue;
      int64_t* vals = eff_outs[i].values;
      const uint64_t* nulls = eff_outs[i].nulls;
      for (uint64_t r = initial_out_count; r < out_ret; ++r) {
        if (nulls != nullptr && ((nulls[r >> 6] >> (r & 63U)) & 1ULL) != 0ULL) {
          vals[r] = 0;
          continue;
        }
        const auto* p = std::bit_cast<const Numeric128*>(vals[r]);
        if (p == nullptr || p->Scale() != od.scale) return UINT64_MAX;
        const auto lo = static_cast<int64_t>(p->RawLo());
        if (p->RawHi() != (lo < 0 ? int64_t{-1} : int64_t{0}) ||
            !IsValidDecimal64Unscaled(lo)) {
          return UINT64_MAX;
        }
        vals[r] = lo;
      }
    }
    return out_ret;
  };
  auto run_c0 = [&](uint64_t start_row,
                    uint64_t initial_out_count) noexcept -> uint64_t {
    if (!any_out_null_missing) {
      return finish_c0(
          outputs, initial_out_count,
          RunStageTierC0(c0_progs, flt, outputs, selection, start_row, count,
                         filter_inputs, filter_literals, logical_rows, arena,
                         rec.decimal_spans, c0_stage, initial_out_count));
    }
    const size_t nwords = static_cast<size_t>((count + 63ULL) >> 6U);
    constexpr size_t kMaxStackOut = 8;
    constexpr size_t kMaxStackWords = 16;
    if (outputs.size() <= kMaxStackOut && nwords <= kMaxStackWords) {
      std::array<LambScalar::Output, kMaxStackOut> patched{};
      std::array<std::array<uint64_t, kMaxStackWords>, kMaxStackOut> scratch{};
      for (size_t i = 0; i < outputs.size(); ++i) {
        patched[i] = outputs[i];
        if (patched[i].nulls == nullptr) patched[i].nulls = scratch[i].data();
      }
      const span<const LambScalar::Output> pspan(patched.data(),
                                                 outputs.size());
      return finish_c0(
          pspan, initial_out_count,
          RunStageTierC0(c0_progs, flt, pspan, selection, start_row, count,
                         filter_inputs, filter_literals, logical_rows, arena,
                         rec.decimal_spans, c0_stage, initial_out_count));
    }
    try {
      vector<LambScalar::Output> patched(outputs.begin(), outputs.end());
      vector<uint64_t> scratch(outputs.size() * nwords, 0);
      for (size_t i = 0; i < outputs.size(); ++i) {
        if (patched[i].nulls == nullptr) {
          patched[i].nulls = scratch.data() + i * nwords;
        }
      }
      return finish_c0(
          patched, initial_out_count,
          RunStageTierC0(c0_progs, flt, patched, selection, start_row, count,
                         filter_inputs, filter_literals, logical_rows, arena,
                         rec.decimal_spans, c0_stage, initial_out_count));
    } catch (...) {
      return UINT64_MAX;
    }
  };
  if (!e16_eq_ok) return run_c0(0ULL, 0ULL);
  if (bad_derived_err) return run_c0(0ULL, 0ULL);
  if (v == Impl::Variant::kHot && rec.is_hot_iota_filter && !any_null_ptr &&
      logical_rows != nullptr) {
    for (uint64_t i = 0; i < count; ++i) {
      logical_rows[i] = static_cast<uint32_t>(i);
    }
    return count;
  }
  const bool use_hot_remap =
      v == Impl::Variant::kHot && !rec.hot_input_map.empty();
  if (use_hot_remap && any_null_ptr) {
    return run_c0(0ULL, 0ULL);
  }
  if ((simd_dense && (count < 64ULL || any_null_ptr)) ||
      (v == Impl::Variant::kDenseScalar && any_null_ptr)) {
    return run_c0(0ULL, 0ULL);
  }
  const auto vidx = static_cast<size_t>(v);
  Impl::StageFn fn = nullptr;
  shared_ptr<const jit_detail::CompiledModuleHandle> shape_jit;
  bool use_shape_fn = false;
  bool rt_wp_ok = false;
  if (simd_dense && v == Impl::Variant::kHot && !rec.wp_all_unchecked &&
      rec.frame_only_wp.covers_all_checks &&
      !impl_->shape_budget_exhausted_.load(std::memory_order_relaxed)) {
    const int64_t* wp_lits = rec.filter ? filter_literals : outputs[0].literals;
    if (wp_lits != nullptr) {
      const StageInputGuards rt_guards{.frame_literals = span<const int64_t>(
                                           wp_lits, rec.frame_only_wp_slots)};
      rt_wp_ok = rec.frame_only_wp.SatisfiedBy(rt_guards);
    }
  }
  if (simd_dense && (!impl_->shape_refs.empty() || rt_wp_ok) &&
      !impl_->shape_budget_exhausted_.load(std::memory_order_relaxed)) {
    using DK = LambScalar::DerivedKind;
    const size_t nrefs = impl_->shape_refs.size();
    std::array<Impl::DerivedShapeSpec, Impl::kMaxShapeRefsPerStage> specs{};
    string tags;
    tags.reserve(2U + nrefs);
    tags.push_back(static_cast<char>(v));
    if (rt_wp_ok) tags.push_back('W');
    bool tags_ok = true;
    for (size_t i = 0; i < nrefs; ++i) {
      const auto& ref = impl_->shape_refs[i];
      const int64_t* lits =
          ref.frame == 0 ? filter_literals : outputs[ref.frame - 1U].literals;
      if (lits == nullptr) {
        tags_ok = false;
        break;
      }
      uint8_t tag = 0xFFU;
      if (ref.kind == DK::kDivMagicI64) {
        tag = static_cast<uint8_t>(
            ClassifyDivMagic(static_cast<uint64_t>(lits[ref.word_off + 1U])));
      } else if (ref.kind == DK::kLikeDesc) {
        const uint64_t w0 = static_cast<uint64_t>(lits[ref.word_off]);
        const uint64_t w1 = static_cast<uint64_t>(lits[ref.word_off + 1U]);
        const int64_t pat_off = lits[ref.src_slot];
        const uint64_t pat_len =
            pat_off >= 0 ? static_cast<uint64_t>(lits[pat_off]) : UINT64_MAX;
        tag = static_cast<uint8_t>(ClassifyLikeDesc(w0, w1, pat_len));
      } else if (ref.kind == DK::kInSetDesc) {
        const bool valid =
            lits[ref.word_off + 1U] == 0 && lits[ref.word_off] != 0;
        const uint64_t pk = valid ? std::bit_cast<const CompiledInConstantSet*>(
                                        lits[ref.word_off])
                                        ->physical_view.kind
                                  : 0ULL;
        tag = static_cast<uint8_t>(ClassifyInTier(pk, ref.is_str_in, valid));
      } else if (ref.kind == DK::kSliceHeader8) {
        const int64_t body_off = lits[ref.src_slot];
        const uint64_t byte_len =
            body_off >= 0 ? static_cast<uint64_t>(lits[body_off]) : UINT64_MAX;
        tag = static_cast<uint8_t>(ClassifySliceLen(byte_len));
      }
      specs[i] = {ref.frame, ref.src_slot, ref.kind, tag};
      tags.push_back(static_cast<char>(tag));
    }
    if (tags_ok) {
      const uint64_t sig = SplitMix64Finalizer(std::hash<string_view>{}(tags));
      const uint8_t nslots =
          impl_->shape_count_.load(std::memory_order_acquire);
      for (uint8_t i = 0; i < nslots; ++i) {
        const auto& s = impl_->shape_slots_[i];
        if (s.sig == sig && s.tags == tags) {
          fn = s.fn;
          shape_jit = s.jit;
          use_shape_fn = (fn != nullptr);
          break;
        }
      }
      if (!use_shape_fn) {
        bool over_budget = false;
        fn = impl_->LookupOrCompileShapeVariant(
            v, sig, tags,
            span<const Impl::DerivedShapeSpec>(specs.data(), nrefs), &shape_jit,
            &over_budget, rt_wp_ok);
        if (fn != nullptr) {
          use_shape_fn = true;
        } else if (!over_budget) {
          return run_c0(0ULL, 0ULL);
        }
      }
    }
  }
  if (!use_shape_fn) {
    fn = impl_->variant_fns[vidx].load(std::memory_order_acquire);
    if (fn == nullptr) {
      if (impl_->variant_in_flight[vidx].load(std::memory_order_acquire)) {
        return run_c0(0ULL, 0ULL);
      }
      if (jit_detail::CanRunAsyncJit()) {
        impl_->ScheduleVariantAsync(v);
      } else {
        fn = impl_->EnsureVariant(v, /*block_if_busy=*/true);
      }
      if (fn == nullptr) return run_c0(0ULL, 0ULL);
    }
  }
  const uint64_t exec_rows = simd_dense ? (count & ~uint64_t{63}) : count;
  if (use_shape_fn) {
    if (shape_jit) shape_jit->RecordExecution(exec_rows);
  } else {
    impl_->variant_jits[vidx]->RecordExecution(exec_rows);
  }
  const LambScalar::Input* call_filter_inputs = filter_inputs;
  std::array<LambScalar::Input, kMaxHotRemapInputs> stack_hot_in{};
  if (use_hot_remap) {
    if (rec.hot_input_map.size() > stack_hot_in.size()) {
      return run_c0(0ULL, 0ULL);
    }
    for (size_t i = 0; i < rec.hot_input_map.size(); ++i) {
      stack_hot_in[i] = filter_inputs[rec.hot_input_map[i]];
    }
    call_filter_inputs = stack_hot_in.data();
  }
  const uint64_t ret = fn(outputs.data(), selection, count, call_filter_inputs,
                          filter_literals, logical_rows, arena);
  if (simd_dense && ret == UINT64_MAX - 1ULL) {
    return run_c0(0ULL, 0ULL);
  }
  if (ran_llvm != nullptr) *ran_llvm = true;
  if (hot_nulls_elided && ret != UINT64_MAX) {
    const size_t zero_bytes =
        static_cast<size_t>((ret + 63ULL) >> 6U) * sizeof(uint64_t);
    if (zero_bytes > 0) {
      for (const auto& out : outputs) {
        if (out.nulls != nullptr) {
          std::memset(out.nulls, 0, zero_bytes);
        }
      }
    }
  }
  if (simd_dense && ret != UINT64_MAX && (count & 63ULL) != 0ULL) {
    return run_c0(count & ~uint64_t{63}, ret);
  }
  return ret;
#else
  (void)outputs;
  (void)selection;
  (void)count;
  (void)filter_inputs;
  (void)filter_literals;
  (void)logical_rows;
  (void)arena;
  return UINT64_MAX;
#endif
}

namespace jit_detail {
[[nodiscard]] int32_t ClampK5bW0(int32_t w0) noexcept {
  return std::clamp(w0, ExactF64Sum::kMinWindowBase,
                    ExactF64Sum::kMaxWindowBase);
}
[[nodiscard]] int32_t AutoPickW0FromDirect(const int64_t* vals,
                                           const uint64_t* nulls,
                                           const uint32_t* selection,
                                           uint64_t count) noexcept {
  if (!vals || count == 0) return -1;
  const uint64_t lim = std::min<uint64_t>(count, 64);
  for (uint64_t i = 0; i < lim; ++i) {
    const uint64_t row = selection != nullptr ? selection[i] : i;
    if (nulls != nullptr && ((nulls[row >> 6] >> (row & 63U)) & 1ULL) != 0ULL) {
      continue;
    }
    const auto bits = static_cast<uint64_t>(vals[row]);
    const uint32_t exp = static_cast<uint32_t>((bits >> 52) & 0x7FFULL);
    if (exp >= 1U && exp <= 2046U) {
      return ClampK5bW0(static_cast<int32_t>((exp - 1U) >> 5));
    }
  }
  return -1;
}

}  // namespace jit_detail
namespace {
bool DrainK5bMissBuf(ExactF64MissBuf* buf, ExactF64Sum* const* dst_exact,
                     uint32_t* miss_counts, int32_t* first_miss_w0) noexcept {
  if (buf == nullptr || buf->count == 0) return true;
  const uint32_t n = buf->count;
  for (uint32_t i = 0; i < n; ++i) {
    const uint16_t a = buf->agg_idx[i];
    const uint64_t b = buf->bits[i];
    ++miss_counts[a];
    if (first_miss_w0[a] < 0) {
      const uint32_t exp = static_cast<uint32_t>((b >> 52) & 0x7FFULL);
      if (exp >= 1U && exp <= 2046U) {
        first_miss_w0[a] = std::clamp(static_cast<int32_t>((exp - 1U) >> 5),
                                      ExactF64Sum::kMinWindowBase,
                                      ExactF64Sum::kMaxWindowBase);
      }
    }
    ExactF64Sum* dst = dst_exact[a];
    if (dst == nullptr || ExactF64Sum::TryAddBits(dst, b, 1) == 0) {
      buf->count = 0;
      return false;
    }
  }
  buf->count = 0;
  return true;
}
#ifdef TINYLAMB_HAS_LLVM
uint64_t RunReduceStageTailC0(const JitInt64Kernels::Impl& impl,
                              const JitInt64Kernels::ReduceStageArgs& args,
                              span<const int32_t> w0_arr, bool want_two_limb,
                              uint8_t* dst_state, ExactF64Sum* const* dst_es,
                              ExactF64MissBuf* usable_miss,
                              uint32_t* miss_counts, int32_t* first_miss_w0,
                              bool* saw_in_win_nz, uint64_t t0, uint64_t t1,
                              bool drain_miss) noexcept {
  using enum JitStageAggKind;
  if (t0 >= t1) return 0;
  const uint64_t tlen = t1 - t0;
  if (tlen > 64ULL || t1 > UINT32_MAX || !impl.recipe) return UINT64_MAX;
  const auto& rec = *impl.recipe;
  const auto& layout = impl.reduce_layout;
  const size_t na = impl.reduce_aggs.size();

  array<uint32_t, 64> matched_rows{};
  uint64_t matched = tlen;
  if (rec.filter) {
    matched = RunStageTierC0({}, &*rec.filter, {}, nullptr, t0, t1,
                             args.filter_inputs, args.filter_literals,
                             matched_rows.data(), nullptr, {}, nullptr, 0);
    if (matched == UINT64_MAX || matched > tlen) return UINT64_MAX;
  } else {
    for (uint64_t k = 0; k < tlen; ++k) {
      matched_rows[k] = static_cast<uint32_t>(t0 + k);
    }
  }
  if (matched == 0) {
    if (drain_miss && usable_miss != nullptr && usable_miss->count > 0 &&
        !DrainK5bMissBuf(usable_miss, dst_es, miss_counts, first_miss_w0)) {
      return UINT64_MAX;
    }
    return 0;
  }

  array<array<int64_t, 64>, kMaxReduceStageAggs> expr_vals{};
  array<uint64_t, kMaxReduceStageAggs> expr_nulls{};
  array<size_t, kMaxReduceStageAggs> expr_slot_base{};
  size_t next_slot = 0;
  for (size_t e = 0; e < rec.programs.size(); ++e) {
    const auto& prog = rec.programs[e];
    const size_t nout = prog.outputs.empty() ? 1U : prog.outputs.size();
    if (next_slot + nout > kMaxReduceStageAggs) return UINT64_MAX;
    expr_slot_base[e] = next_slot;
    array<LambScalar::Output, kMaxReduceStageAggs> outs{};
    const LambScalar::Input* ein =
        args.expr_inputs != nullptr ? args.expr_inputs[e] : nullptr;
    const int64_t* elit =
        args.expr_literals != nullptr ? args.expr_literals[e] : nullptr;
    for (size_t r = 0; r < nout; ++r) {
      expr_nulls[next_slot + r] = 0ULL;
      outs[r] = {ein, elit, expr_vals[next_slot + r].data(),
                 &expr_nulls[next_slot + r]};
    }
    const LambScalar* p_ptr = &prog;
    const uint64_t er = RunStageTierC0(
        span<const LambScalar* const>(&p_ptr, 1), nullptr,
        span<const LambScalar::Output>(outs.data(), nout), matched_rows.data(),
        0, matched, nullptr, nullptr, nullptr, nullptr, {}, nullptr, 0);
    if (er != matched) return UINT64_MAX;
    next_slot += nout;
  }

  const uint32_t win_span = want_two_limb ? 31U : 63U;
  for (uint64_t k = 0; k < matched; ++k) {
    const uint32_t row = matched_rows[k];
    for (size_t a = 0; a < na; ++a) {
      const auto& ab = impl.reduce_aggs[a];
      const auto& f = layout.fields[a];
      bool valid = true;
      int64_t raw = 0;
      if (ab.spec.kind != kCountStar) {
        if (ab.expr_index == StageAggBinding::kDirectInput) {
          if (ab.spec.nullable && args.direct_nulls != nullptr &&
              args.direct_nulls[a] != nullptr) {
            valid = ((args.direct_nulls[a][row >> 6] >> (row & 63U)) & 1ULL) ==
                    0ULL;
          }
          if (ab.spec.kind != kCountExpr && valid) {
            raw = args.direct_vals[a][row];
          }
        } else {
          const size_t slot = expr_slot_base[ab.expr_index] + ab.root_index;
          valid = ((expr_nulls[slot] >> k) & 1ULL) == 0ULL;
          if (ab.spec.kind != kCountExpr && valid) {
            raw = expr_vals[slot][k];
          }
        }
      }
      if (!valid) continue;
      if (f.has_count && dst_state != nullptr) {
        const int64_t c0 = AggStateLayout::LoadI64(dst_state, f.count_offset);
        int64_t nc = 0;
        if (__builtin_add_overflow(c0, int64_t{1}, &nc)) return UINT64_MAX;
        AggStateLayout::StoreI64(dst_state, f.count_offset, nc);
        const bool was_empty = c0 == 0;
        if (ab.spec.kind == kSumInt64) {
          const auto p128 = was_empty
                                ? platform::Int128{0}
                                : AggStateLayout::LoadInt128(dst_state, f);
          AggStateLayout::StoreInt128(
              dst_state, f, p128 + static_cast<platform::Int128>(raw));
        } else if (ab.spec.kind == kMinInt64 || ab.spec.kind == kMaxInt64) {
          const int64_t pv = AggStateLayout::LoadI64(dst_state, f.value_offset);
          const bool take =
              was_empty || (ab.spec.kind == kMinInt64 ? raw < pv : raw > pv);
          if (take) AggStateLayout::StoreI64(dst_state, f.value_offset, raw);
        } else if (ab.spec.kind == kMinDouble || ab.spec.kind == kMaxDouble) {
          const double d = std::bit_cast<double>(raw);
          if (std::isnan(d)) return UINT64_MAX;
          const double pd = std::bit_cast<double>(
              AggStateLayout::LoadI64(dst_state, f.value_offset));
          const bool take =
              was_empty || (ab.spec.kind == kMinDouble ? d < pd : d > pd);
          if (take) AggStateLayout::StoreI64(dst_state, f.value_offset, raw);
        }
      } else if (ab.spec.kind != kSumDouble && ab.spec.kind != kCountStar &&
                 ab.spec.kind != kCountExpr) {
        const bool was_empty = !AggStateLayout::TestBit(
            dst_state, layout.non_empty_offset, f.non_empty_bit);
        if (ab.spec.kind == kSumInt64) {
          const auto p128 = was_empty
                                ? platform::Int128{0}
                                : AggStateLayout::LoadInt128(dst_state, f);
          AggStateLayout::StoreInt128(
              dst_state, f, p128 + static_cast<platform::Int128>(raw));
        } else if (ab.spec.kind == kMinInt64 || ab.spec.kind == kMaxInt64) {
          const int64_t pv = AggStateLayout::LoadI64(dst_state, f.value_offset);
          const bool take =
              was_empty || (ab.spec.kind == kMinInt64 ? raw < pv : raw > pv);
          if (take) AggStateLayout::StoreI64(dst_state, f.value_offset, raw);
        } else if (ab.spec.kind == kMinDouble || ab.spec.kind == kMaxDouble) {
          const double d = std::bit_cast<double>(raw);
          if (std::isnan(d)) return UINT64_MAX;
          const double pd = std::bit_cast<double>(
              AggStateLayout::LoadI64(dst_state, f.value_offset));
          const bool take =
              was_empty || (ab.spec.kind == kMinDouble ? d < pd : d > pd);
          if (take) AggStateLayout::StoreI64(dst_state, f.value_offset, raw);
        }
        if (f.needs_non_empty_bit) {
          AggStateLayout::SetBit(dst_state, layout.non_empty_offset,
                                 f.non_empty_bit);
        }
      }
      if (ab.spec.kind == kSumDouble) {
        if (dst_state != nullptr && !f.has_count && f.needs_non_empty_bit) {
          AggStateLayout::SetBit(dst_state, layout.non_empty_offset,
                                 f.non_empty_bit);
        }
        const auto bits = static_cast<uint64_t>(raw);
        const bool is_zero = (bits & 0x7FFFFFFFFFFFFFFFULL) == 0ULL;
        const uint32_t exp = static_cast<uint32_t>((bits >> 52) & 0x7FFULL);
        const uint32_t base_exp = static_cast<uint32_t>(w0_arr[a] << 5) + 1U;
        const bool in_win = (exp - base_exp) <= win_span;
        if (!is_zero && !in_win) {
          if (usable_miss == nullptr ||
              usable_miss->count >= usable_miss->capacity) {
            return UINT64_MAX;
          }
          usable_miss->bits[usable_miss->count] = bits;
          usable_miss->agg_idx[usable_miss->count] = static_cast<uint16_t>(a);
          ++usable_miss->count;
        } else {
          if (ExactF64Sum::TryAddBits(dst_es[a], bits, 1) == 0) {
            return UINT64_MAX;
          }
          if (!is_zero) saw_in_win_nz[a] = true;
        }
      }
    }
  }
  if (drain_miss && usable_miss != nullptr && usable_miss->count > 0 &&
      !DrainK5bMissBuf(usable_miss, dst_es, miss_counts, first_miss_w0)) {
    return UINT64_MAX;
  }
  return matched;
}
#endif  // TINYLAMB_HAS_LLVM
}  // namespace

TINYLAMB_JIT_CALL_BOUNDARY
uint64_t JitInt64Kernels::RunReduceStage(
    const ReduceStageArgs& args) const noexcept {
  if (!impl_ || !impl_->is_reduce) return UINT64_MAX;
  const size_t na = impl_->reduce_aggs.size();
  if (na == 0 || na > kMaxReduceStageAggs) return UINT64_MAX;
  if (!impl_->reduce_all_sum_double && args.state_buf == nullptr) {
    return UINT64_MAX;
  }
  if (impl_->filtered &&
      !impl_->filter_bindings.Accepts(args.filter_inputs, args.filter_literals))
    return UINT64_MAX;
  for (size_t e = 0; e < impl_->reduce_expr_count; ++e) {
    const auto& req = impl_->output_bindings[e];
    const LambScalar::Input* ein =
        args.expr_inputs != nullptr ? args.expr_inputs[e] : nullptr;
    const int64_t* elit =
        args.expr_literals != nullptr ? args.expr_literals[e] : nullptr;
    if (!req.Accepts(ein, elit)) return UINT64_MAX;
  }
  if (!impl_->e16_slot_eqs.empty()) {
    const int64_t* eq_lits =
        impl_->filtered
            ? args.filter_literals
            : (args.expr_literals != nullptr ? args.expr_literals[0] : nullptr);
    if (eq_lits == nullptr ||
        std::ranges::any_of(impl_->e16_slot_eqs, [&](const auto& p) {
          return eq_lits[p.first] != eq_lits[p.second];
        })) {
      return UINT64_MAX;
    }
  }
  if (args.count == 0) return 0;

  using enum JitStageAggKind;
  const auto& layout = impl_->reduce_layout;
  array<ExactF64Sum*, kMaxReduceStageAggs> dst_exact{};
  array<int32_t, kMaxReduceStageAggs> w0_arr{};
  const bool any_sum_double = impl_->reduce_any_sum_double;
  size_t na_f64 = 0;
  bool any_wants_3 = false;
  bool any_wants_2 = false;
  bool any_null_bm = false;
  bool any_null_ptr = false;
  for (const auto& s : impl_->input_slots) {
    const LambScalar::Input* ins =
        s.frame == 0
            ? args.filter_inputs
            : (args.expr_inputs != nullptr ? args.expr_inputs[s.frame - 1U]
                                           : nullptr);
    if (ins == nullptr || ins[s.slot].values == nullptr) any_null_ptr = true;
    if (ins != nullptr && ins[s.slot].nulls != nullptr) any_null_bm = true;
  }
  for (size_t a = 0; a < na; ++a) {
    const auto& binding = impl_->reduce_aggs[a];
    const auto& spec = binding.spec;
    const bool is_direct = binding.expr_index == StageAggBinding::kDirectInput;
    const int64_t* dval = (is_direct && args.direct_vals != nullptr)
                              ? args.direct_vals[a]
                              : nullptr;
    const uint64_t* dnull = (is_direct && args.direct_nulls != nullptr)
                                ? args.direct_nulls[a]
                                : nullptr;
    if (is_direct && spec.nullable && spec.kind != kCountStar &&
        dnull != nullptr) {
      any_null_bm = true;
    }
    if (is_direct && spec.kind != kCountStar && spec.kind != kCountExpr &&
        dval == nullptr) {
      return UINT64_MAX;
    }
    if (spec.kind == kSumDouble) {
      ExactF64Sum* dst =
          (args.exact_sums != nullptr) ? args.exact_sums[a] : nullptr;
      if (dst == nullptr) {
        if (spec.lazy_exact_f64 || args.state_buf == nullptr) return UINT64_MAX;
        std::memcpy(&dst, args.state_buf + layout.fields[a].value_offset,
                    sizeof(dst));
        if (dst == nullptr) return UINT64_MAX;
      }
      dst_exact[a] = dst;
      ++na_f64;
      int32_t w0 = 31;
      if (args.window_hints != nullptr) {
        auto& h = args.window_hints[a];
        if (h.w0 >= ExactF64Sum::kMinWindowBase &&
            h.w0 <= ExactF64Sum::kMaxWindowBase) {
          w0 = h.w0;
        } else if (is_direct && dval != nullptr) {
          const int32_t picked =
              AutoPickW0FromDirect(dval, spec.nullable ? dnull : nullptr,
                                   args.selection, args.count);
          if (picked > 0) {
            w0 = picked;
            h.w0 = static_cast<int8_t>(picked);
          }
        }
        if (h.limbs == 0U) {
          h.limbs = impl_->reduce_default_two_limb ? 2U : 3U;
        }
        if (h.limbs == 2U) {
          any_wants_2 = true;
        } else {
          any_wants_3 = true;
        }
      }
      w0_arr[a] = ClampK5bW0(w0);
    }
  }
  const bool want_two_limb =
      any_sum_double &&
      (args.window_hints == nullptr ? impl_->reduce_default_two_limb
                                    : (any_wants_2 && !any_wants_3));

  if (args.miss_buf != nullptr) args.miss_buf->count = 0;
  // Check prior NaN before EnsureReduceFn so a 2L->3L promotion on a state
  // that already holds NaN never triggers a dead compile (executed == 0).
  if (args.state_buf != nullptr) {
    for (size_t a = 0; a < na; ++a) {
      const auto& f = layout.fields[a];
      if (f.has_nan_bit && AggStateLayout::TestBit(
                               args.state_buf, layout.nan_offset, f.nan_bit)) {
        return UINT64_MAX;
      }
    }
  }

  const bool is_simd_dense = args.selection == nullptr &&
                             impl_->simd_width >= 2U && !any_null_ptr &&
                             args.count <= UINT32_MAX;
  const uint64_t dense_align =
      impl_->filtered ? 64ULL : uint64_t{impl_->simd_width};
  const bool use_c0_only = is_simd_dense && args.count < dense_align;
  Impl::ReduceVariant rvar = Impl::ReduceVariant::kGen;
  if (args.selection != nullptr) {
    if (impl_->simd_width >= 2U && impl_->reduce_can_simd_sel &&
        !any_null_ptr) {
      rvar = any_null_bm ? Impl::ReduceVariant::kSelWarm
                         : Impl::ReduceVariant::kSelHot;
    }
  } else if (is_simd_dense) {
    rvar = any_null_bm ? Impl::ReduceVariant::kDenseWarm
                       : Impl::ReduceVariant::kDenseHot;
  }
  const size_t slot = Impl::ReduceSlot(rvar, want_two_limb);
  Impl::ReduceFn fn = nullptr;
  if (!use_c0_only) {
    fn = impl_->reduce_fns[slot].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
    if (!fn) {
      const uint64_t failed_ep =
          impl_->reduce_failed_epoch[slot].load(std::memory_order_acquire);
      if (failed_ep == UINT64_MAX ||
          (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                              std::memory_order_acquire))) {
        return UINT64_MAX;
      }
      if (impl_->reduce_in_flight[slot].load(std::memory_order_acquire)) {
        return kReducePending;
      }
      if (jit_detail::CanRunAsyncJit()) {
        return impl_->ScheduleReduceAsync(rvar, want_two_limb) ? kReducePending
                                                               : UINT64_MAX;
      }
      fn = impl_->EnsureReduceFn(rvar, want_two_limb, /*block_if_busy=*/true);
    }
#endif
    if (!fn) return UINT64_MAX;
  }

  array<uint32_t, kMaxReduceStageAggs> miss_counts{};
  array<int32_t, kMaxReduceStageAggs> first_miss_w0{};
  array<bool, kMaxReduceStageAggs> saw_in_win_nz{};
  first_miss_w0.fill(-1);

  alignas(64) array<uint64_t, 8> oow_scratch{};
  array<Impl::ReduceK5bOut, kMaxReduceStageAggs> k5b_out;
  ExactF64MissBuf* usable_miss =
      (args.miss_buf != nullptr && args.miss_buf->bits != nullptr &&
       args.miss_buf->agg_idx != nullptr && args.miss_buf->capacity > 0)
          ? args.miss_buf
          : nullptr;
  Impl::ReduceExecDesc desc{};
  desc.expr_inputs = args.expr_inputs;
  desc.expr_literals = args.expr_literals;
  desc.filter_inputs = args.filter_inputs;
  desc.filter_literals = args.filter_literals;
  desc.selection = args.selection;
  desc.miss_buf = usable_miss;
  desc.k5b_out = any_sum_double ? k5b_out.data() : nullptr;
  desc.oow_scratch = any_sum_double ? oow_scratch.data() : nullptr;
  for (size_t a = 0; a < na; ++a) {
    const auto& binding = impl_->reduce_aggs[a];
    const auto& spec = binding.spec;
    const bool is_direct = binding.expr_index == StageAggBinding::kDirectInput;
    if (is_direct && args.direct_vals != nullptr) {
      desc.dvals[a] = args.direct_vals[a];
    }
    if (is_direct && spec.nullable && spec.kind != kCountStar &&
        args.direct_nulls != nullptr) {
      desc.dnulls[a] = args.direct_nulls[a];
    }
    desc.w0[a] = w0_arr[a];
  }

#ifdef TINYLAMB_HAS_LLVM
  if (!use_c0_only && impl_->reduce_jits[slot]) {
    const uint64_t llvm_rows =
        is_simd_dense ? (args.count & ~(dense_align - 1ULL)) : args.count;
    if (llvm_rows > 0) impl_->reduce_jits[slot]->RecordExecution(llvm_rows);
  }
#endif

  auto update_hints = [&](uint64_t matched_rows) noexcept {
    if (args.window_hints == nullptr || !any_sum_double) return;
    const uint32_t promote_thr = std::max<uint32_t>(
        4U, static_cast<uint32_t>(std::min<uint64_t>(matched_rows, UINT32_MAX) /
                                  50U));
    for (size_t a = 0; a < na; ++a) {
      if (impl_->reduce_aggs[a].spec.kind != kSumDouble) continue;
      auto& h = args.window_hints[a];
      const bool was_unset = h.w0 < ExactF64Sum::kMinWindowBase ||
                             h.w0 > ExactF64Sum::kMaxWindowBase;
      if (was_unset) {
        if (first_miss_w0[a] >= ExactF64Sum::kMinWindowBase &&
            (!saw_in_win_nz[a] || miss_counts[a] > promote_thr)) {
          h.w0 = static_cast<int8_t>(first_miss_w0[a]);
        } else if (saw_in_win_nz[a]) {
          h.w0 = static_cast<int8_t>(w0_arr[a]);
        }
      } else if (want_two_limb && miss_counts[a] > promote_thr) {
        h.limbs = 3U;
      }
    }
  };

  auto run_seg = [&](uint8_t* dst_state, ExactF64Sum* const* dst_es,
                     uint64_t t0, uint64_t t1,
                     bool drain_miss) noexcept -> uint64_t {
    desc.state_buf = dst_state;
    const uint64_t m = CallJit(fn, &desc, t0, t1);
    if (m == UINT64_MAX) return UINT64_MAX;
    if (any_sum_double) {
      for (size_t a = 0; a < na; ++a) {
        if (impl_->reduce_aggs[a].spec.kind != kSumDouble) continue;
        const auto& ko = k5b_out[a];
        if ((ko.flags & ExactF64Sum::kFlagSeen) == 0) continue;
        if ((ko.l0 | ko.l1 | ko.l2) != 0) saw_in_win_nz[a] = true;
        if (ExactF64Sum::TryAddWindow3(dst_es[a], static_cast<int>(w0_arr[a]),
                                       ko.l0, ko.l1, ko.l2,
                                       static_cast<uint8_t>(ko.flags)) == 0) {
          return UINT64_MAX;
        }
      }
      if (drain_miss && usable_miss != nullptr && usable_miss->count > 0 &&
          !DrainK5bMissBuf(usable_miss, dst_es, miss_counts.data(),
                           first_miss_w0.data())) {
        return UINT64_MAX;
      }
    }
    return m;
  };

  auto fail_reset = [&]() noexcept -> uint64_t {
    if (args.miss_buf != nullptr) args.miss_buf->count = 0;
    return UINT64_MAX;
  };

  const bool single_call =
      !use_c0_only && args.count <= ExactF64Sum::kWindowMaxRows &&
      (!is_simd_dense || (args.count & (dense_align - 1ULL)) == 0U);
  // Direct in-place commit is atomic iff there is no `ExactF64Sum` allocation
  // after `fn()` writes `state_buf`, or there is a single `TryAddWindow3` call
  // (which leaves `*dst` untouched on Wide OOM) with no `state_buf`/`miss_buf`.
  const bool direct_single_call =
      single_call &&
      (!any_sum_double ||
       (args.state_buf == nullptr && na_f64 == 1U && usable_miss == nullptr));
  if (direct_single_call) {
    const uint64_t matched = run_seg(args.state_buf, dst_exact.data(), 0,
                                     args.count, /*drain_miss=*/true);
    if (matched == UINT64_MAX) return fail_reset();
    update_hints(matched);
    return matched;
  }

  // Staged commit for: (a) single-segment calls that could otherwise partially
  // commit `state_buf` or `dst_exact[0..a-1]` on Wide OOM, and (b) L20
  // multi-tile (> 1024 rows) or dense+tail splits (aligned SIMD body plus
  // `< dense_align` Tier C0 tail without compiling a separate `_gen` module).
  array<uint64_t, 64> stack_state{};
  uint8_t* local_state = nullptr;
  vector<uint64_t> heap_state;
  if (args.state_buf != nullptr) {
    if (layout.record_bytes <= sizeof(stack_state)) {
      local_state = reinterpret_cast<uint8_t*>(stack_state.data());
    } else {
      try {
        heap_state.assign((layout.record_bytes + 7U) / 8U, 0);
      } catch (...) {
        return UINT64_MAX;
      }
      local_state = reinterpret_cast<uint8_t*>(heap_state.data());
    }
  }
  array<ExactF64Sum, kMaxReduceStageAggs> local_exact;
  array<ExactF64Sum*, kMaxReduceStageAggs> local_exact_ptrs{};
  array<bool, kMaxReduceStageAggs> was_wide{};
  if (any_sum_double) {
    for (size_t a = 0; a < na; ++a) {
      if (impl_->reduce_aggs[a].spec.kind == kSumDouble) {
        local_exact_ptrs[a] = &local_exact[a];
        was_wide[a] = dst_exact[a]->IsWide();
      }
    }
  }
  uint64_t matched = 0;
  if (single_call) {
    desc.state_buf = local_state;
    matched = fn(&desc, 0, args.count);
    if (matched == UINT64_MAX) return fail_reset();
  } else {
    for (uint64_t t0 = 0; t0 < args.count; t0 += ExactF64Sum::kWindowMaxRows) {
      const uint64_t t1 =
          std::min<uint64_t>(t0 + ExactF64Sum::kWindowMaxRows, args.count);
      const uint64_t tlen = t1 - t0;
      if (is_simd_dense) {
        const uint64_t tfull = t0 + (tlen & ~(dense_align - 1ULL));
        if (tfull > t0) {
          const uint64_t m0 = run_seg(local_state, local_exact_ptrs.data(), t0,
                                      tfull, /*drain_miss=*/(tfull == t1));
          if (m0 == UINT64_MAX) return fail_reset();
          matched += m0;
        }
        if (tfull < t1) {
#ifdef TINYLAMB_HAS_LLVM
          const uint64_t m1 = RunReduceStageTailC0(
              *impl_, args, w0_arr, want_two_limb, local_state,
              local_exact_ptrs.data(), usable_miss, miss_counts.data(),
              first_miss_w0.data(), saw_in_win_nz.data(), tfull, t1,
              /*drain_miss=*/true);
          if (m1 == UINT64_MAX) return fail_reset();
          matched += m1;
#else
          return fail_reset();
#endif
        }
      } else {
        const uint64_t m = run_seg(local_state, local_exact_ptrs.data(), t0, t1,
                                   /*drain_miss=*/true);
        if (m == UINT64_MAX) return fail_reset();
        matched += m;
      }
    }
  }
  array<int64_t, kMaxReduceStageAggs> merged_cnt{};
  if (args.state_buf != nullptr) {
    for (size_t a = 0; a < na; ++a) {
      const auto& f = layout.fields[a];
      if (!f.has_count) continue;
      const int64_t c0 =
          AggStateLayout::LoadI64(args.state_buf, f.count_offset);
      const int64_t c1 = AggStateLayout::LoadI64(local_state, f.count_offset);
      if (__builtin_add_overflow(c0, c1, &merged_cnt[a])) return fail_reset();
    }
  }
  if (any_sum_double) {
    // Phase 1 (fallible, zero mutation of `dst_exact` or `args.state_buf`):
    // stage and merge every non-wide destination into `local_exact[a]`. On
    // `single_call`, already-wide destinations stay buffered in `k5b_out` and
    // `usable_miss` so they never request a second Wide allocation.
    if (single_call) {
      for (size_t a = 0; a < na; ++a) {
        if (impl_->reduce_aggs[a].spec.kind != kSumDouble) continue;
        const auto& ko = k5b_out[a];
        if ((ko.flags & ExactF64Sum::kFlagSeen) == 0) continue;
        if ((ko.l0 | ko.l1 | ko.l2) != 0) saw_in_win_nz[a] = true;
        if (!was_wide[a] &&
            ExactF64Sum::TryAddWindow3(
                &local_exact[a], static_cast<int>(w0_arr[a]), ko.l0, ko.l1,
                ko.l2, static_cast<uint8_t>(ko.flags)) == 0) {
          return fail_reset();
        }
      }
      if (usable_miss != nullptr && usable_miss->count > 0) {
        for (uint32_t i = 0; i < usable_miss->count; ++i) {
          const uint16_t a = usable_miss->agg_idx[i];
          const uint64_t b = usable_miss->bits[i];
          ++miss_counts[a];
          if (first_miss_w0[a] < 0) {
            const uint32_t exp = static_cast<uint32_t>((b >> 52) & 0x7FFULL);
            if (exp >= 1U && exp <= 2046U) {
              first_miss_w0[a] =
                  ClampK5bW0(static_cast<int32_t>((exp - 1U) >> 5));
            }
          }
          if (!was_wide[a] &&
              ExactF64Sum::TryAddBits(&local_exact[a], b, 1) == 0) {
            return fail_reset();
          }
        }
      }
    }
    for (size_t a = 0; a < na; ++a) {
      if (impl_->reduce_aggs[a].spec.kind != kSumDouble || was_wide[a] ||
          !local_exact[a].Seen() || !dst_exact[a]->Seen()) {
        continue;
      }
      if (!local_exact[a].TryAddScaled(*dst_exact[a], 1)) return fail_reset();
    }
    // Phase 2 (infallible, zero allocation): commit already-wide destinations
    // in place and `noexcept`-move staged non-wide destinations.
    for (size_t a = 0; a < na; ++a) {
      if (impl_->reduce_aggs[a].spec.kind != kSumDouble) continue;
      if (was_wide[a]) {
        if (single_call) {
          const auto& ko = k5b_out[a];
          if ((ko.flags & ExactF64Sum::kFlagSeen) != 0) {
            [[maybe_unused]] const uint64_t ok = ExactF64Sum::TryAddWindow3(
                dst_exact[a], static_cast<int>(w0_arr[a]), ko.l0, ko.l1, ko.l2,
                static_cast<uint8_t>(ko.flags));
            assert(ok != 0);
          }
        } else if (local_exact[a].Seen()) {
          dst_exact[a]->Merge(local_exact[a]);
        }
      } else if (local_exact[a].Seen()) {
        *dst_exact[a] = std::move(local_exact[a]);
      }
    }
    if (single_call && usable_miss != nullptr && usable_miss->count > 0) {
      for (uint32_t i = 0; i < usable_miss->count; ++i) {
        const uint16_t a = usable_miss->agg_idx[i];
        if (!was_wide[a]) continue;
        [[maybe_unused]] const uint64_t ok =
            ExactF64Sum::TryAddBits(dst_exact[a], usable_miss->bits[i], 1);
        assert(ok != 0);
      }
      usable_miss->count = 0;
    }
  }
  if (args.state_buf != nullptr) {
    for (size_t a = 0; a < na; ++a) {
      const auto& f = layout.fields[a];
      const bool loc_ne =
          f.has_count
              ? AggStateLayout::LoadI64(local_state, f.count_offset) > 0
              : AggStateLayout::TestBit(local_state, layout.non_empty_offset,
                                        f.non_empty_bit);
      const bool dst_ne =
          f.has_count
              ? AggStateLayout::LoadI64(args.state_buf, f.count_offset) > 0
              : AggStateLayout::TestBit(args.state_buf, layout.non_empty_offset,
                                        f.non_empty_bit);
      if (f.has_count) {
        AggStateLayout::StoreI64(args.state_buf, f.count_offset, merged_cnt[a]);
      } else if (f.needs_non_empty_bit && loc_ne) {
        AggStateLayout::SetBit(args.state_buf, layout.non_empty_offset,
                               f.non_empty_bit);
      }
      if (!loc_ne) continue;
      switch (impl_->reduce_aggs[a].spec.kind) {
        case kCountStar:
        case kCountExpr:
        case kSumDouble:
          break;
        case kSumInt64: {
          const auto v1 = AggStateLayout::LoadInt128(local_state, f);
          const auto v0 = dst_ne ? AggStateLayout::LoadInt128(args.state_buf, f)
                                 : platform::Int128{0};
          AggStateLayout::StoreInt128(args.state_buf, f, v0 + v1);
          break;
        }
        case kMinInt64:
        case kMaxInt64: {
          const int64_t v1 =
              AggStateLayout::LoadI64(local_state, f.value_offset);
          const int64_t v0 =
              AggStateLayout::LoadI64(args.state_buf, f.value_offset);
          const bool take =
              !dst_ne ||
              (impl_->reduce_aggs[a].spec.kind == kMinInt64 ? v1 < v0
                                                            : v1 > v0);
          if (take)
            AggStateLayout::StoreI64(args.state_buf, f.value_offset, v1);
          break;
        }
        case kMinDouble:
        case kMaxDouble: {
          const int64_t b1 =
              AggStateLayout::LoadI64(local_state, f.value_offset);
          const int64_t b0 =
              AggStateLayout::LoadI64(args.state_buf, f.value_offset);
          const double d1 = std::bit_cast<double>(b1);
          const double d0 = std::bit_cast<double>(b0);
          const bool take =
              !dst_ne ||
              (impl_->reduce_aggs[a].spec.kind == kMinDouble ? d1 < d0
                                                             : d1 > d0);
          if (take)
            AggStateLayout::StoreI64(args.state_buf, f.value_offset, b1);
          break;
        }
      }
    }
  }
  update_hints(matched);
  return matched;
}

double JitInt64Kernels::CompileMilliseconds() const {
  return impl_ ? impl_->compile_ms.load(std::memory_order_relaxed) : 0.0;
}

#ifdef TINYLAMB_HAS_LLVM
JitInt64Kernels::Impl::StageFn JitInt64Kernels::Impl::CompileVariantUnlocked(
    Variant v, shared_ptr<const jit_detail::CompiledModuleHandle>* out_jit,
    bool* permanent_error, bool* already_charged,
    span<const DerivedShapeSpec> shape_specs, string_view shape_cache_suffix,
    bool wp_override) const {
  *permanent_error = false;
  if (already_charged != nullptr) *already_charged = false;
  if (!recipe) {
    *permanent_error = true;
    return nullptr;
  }
  const StageRecipe& r = *recipe;
  CodegenBuilder::StageVariant sv = CodegenBuilder::StageVariant::kSingleHot;
  const char* sym = "tinylamb_scalar_stage";
  const char* dump_tag = sym;
  if (v == Variant::kWarm) {
    sv = CodegenBuilder::StageVariant::kSingleWarm;
    sym = "tinylamb_scalar_stage_warm";
    dump_tag = sym;
  } else if (v == Variant::kGen) {
    sv = CodegenBuilder::StageVariant::kSingleGen;
    sym = "tinylamb_scalar_stage_gen";
    dump_tag = sym;
  } else if (v == Variant::kDenseScalar) {
    sv = CodegenBuilder::StageVariant::kSingleWarm;
    sym = "tinylamb_scalar_stage_warm";
    dump_tag = "tinylamb_scalar_stage_dense_scalar";
  }
  const unsigned v_simd_w =
      (v == Variant::kGen || v == Variant::kDenseScalar) ? 0U : simd_width;
  const auto v_tier = tier;
  const bool has_shapes = !shape_specs.empty() || wp_override;
  const bool use_hot_cache = v == Variant::kHot && !r.hot_cache_key.empty();
  const LambScalar* flt = use_hot_cache && r.hot_filter
                              ? &*r.hot_filter
                              : (r.filter ? &*r.filter : nullptr);
  const span<const LambScalar* const> progs =
      use_hot_cache && !r.hot_proj_ptrs.empty()
          ? span<const LambScalar* const>{r.hot_proj_ptrs}
          : span<const LambScalar* const>{r.program_ptrs};
  const StageOptResult* flt_opt =
      (r.use_opt_facts && r.filter)
          ? (use_hot_cache && r.hot_filter ? &r.hot_filter_opt : &r.filter_opt)
          : nullptr;
  const span<const StageOptResult> p_opts =
      r.use_opt_facts ? (use_hot_cache && !r.hot_proj_opts.empty()
                             ? span<const StageOptResult>{r.hot_proj_opts}
                             : span<const StageOptResult>{r.proj_opts})
                      : span<const StageOptResult>{};
  StageOptResult wp_flt_opt;
  vector<StageOptResult> wp_p_opts;
  if (wp_override && r.use_opt_facts) {
    auto promote = [](StageOptResult& opt) {
      for (auto& f : opt.facts) {
        if (f.unchecked == FactStrength::kNone) {
          f.unchecked = FactStrength::kGuarded;
        }
      }
      opt.all_unchecked = true;
    };
    if (flt_opt != nullptr) {
      wp_flt_opt = *flt_opt;
      promote(wp_flt_opt);
      flt_opt = &wp_flt_opt;
    }
    if (!p_opts.empty()) {
      wp_p_opts.assign(p_opts.begin(), p_opts.end());
      for (auto& po : wp_p_opts) promote(po);
    }
  }
  const span<const StageOptResult> eff_p_opts =
      (wp_override && !wp_p_opts.empty())
          ? span<const StageOptResult>{wp_p_opts}
          : p_opts;
  const bool eff_wp = r.wp_all_unchecked || wp_override;
  auto compile_mod = [&]() -> CompiledModPtr {
    IrUnit unit(dump_tag);
    CodegenBuilder(unit).EmitStage(
        progs, flt, {}, {}, r.links, r.decimal_spans, r.stage_ir, v_simd_w,
        r.use_opt_facts, nullptr, {}, sv, nullptr, eff_wp, flt_opt, eff_p_opts,
        {}, false, shape_specs, 0ULL, false, false, false, r.decimal_outputs);
    ApplyPreferVectorWidth(*unit.mod, v_tier, r.prefer_vector_width);
    return unit.Compile(dump_tag, v_tier);
  };
  CompiledModPtr handle;
  if (has_shapes && !shape_cache_suffix.empty()) {
    const string& base_key = use_hot_cache ? r.hot_cache_key : cache_key;
    string skey;
    skey.reserve(base_key.size() + 3U + shape_cache_suffix.size());
    skey.append(base_key);
    skey.append("|SC");
    skey.append(shape_cache_suffix);
    bool shape_hit = false;
    handle = HotStageCacheInst().GetOrCompile(
        skey, compile_mod,
        [](const CompiledModPtr& h) { return h ? h->ChargedBytes() : 0; },
        &shape_hit);
    if (already_charged != nullptr) *already_charged = true;
  } else if (use_hot_cache) {
    bool hot_hit = false;
    handle = HotStageCacheInst().GetOrCompile(
        r.hot_cache_key, compile_mod,
        [](const CompiledModPtr& h) { return h ? h->ChargedBytes() : 0; },
        &hot_hit);
    if (already_charged != nullptr) *already_charged = true;
  } else {
    handle = compile_mod();
  }
  if (!handle) return nullptr;
  StageFn fn = handle->Lookup<StageFn>(sym);
  if (!fn) {
    *permanent_error = true;
    return nullptr;
  }
  *out_jit = std::move(handle);
  return fn;
}

JitInt64Kernels::Impl::StageFn
JitInt64Kernels::Impl::LookupOrCompileShapeVariant(
    Variant v, uint64_t sig, string_view tags,
    span<const DerivedShapeSpec> shape_specs,
    shared_ptr<const jit_detail::CompiledModuleHandle>* out_jit,
    bool* out_over_budget, bool wp_override) noexcept {
  *out_over_budget = false;
  if (jit_detail::IsJitProcessExiting()) return nullptr;
  const auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t col_limit = mem_budget.ColumnarPoolLimit();
  if ((col_limit != 0 &&
       col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (mem_budget.Limit() != 0 &&
       mem_budget.Limit() <
           jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return nullptr;
  }
  const auto* cancel_flag = ThreadStatementCancelFlag();
  if (cancel_flag != nullptr && cancel_flag->load(std::memory_order_acquire)) {
    return nullptr;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns != 0 &&
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
              .count() >= deadline_ns) {
    return nullptr;
  }
  const string& shape_base_key =
      (recipe && v == Variant::kHot && !recipe->hot_cache_key.empty())
          ? recipe->hot_cache_key
          : cache_key;
  if (jit_detail::CanRunAsyncJit()) {
    try {
      string skey;
      skey.reserve(shape_base_key.size() + 3U + tags.size());
      skey.append(shape_base_key);
      skey.append("|SC");
      skey.append(tags);
      if (auto hit = HotStageCacheInst().Lookup(skey)) {
        const char* sym = v == Variant::kWarm ? "tinylamb_scalar_stage_warm"
                                              : "tinylamb_scalar_stage";
        if (StageFn fn = hit->Lookup<StageFn>(sym)) {
          std::unique_lock lk(shape_mu_, std::try_to_lock);
          if (lk.owns_lock()) {
            const uint8_t cur = shape_count_.load(std::memory_order_relaxed);
            bool found = false;
            for (uint8_t i = 0; i < cur; ++i) {
              if (shape_slots_[i].sig == sig && shape_slots_[i].tags == tags) {
                found = true;
                break;
              }
            }
            if (!found && cur < kMaxShapeSpecs) {
              shape_slots_[cur] = {sig, string(tags), fn, hit};
              shape_count_.store(static_cast<uint8_t>(cur + 1U),
                                 std::memory_order_release);
            }
          }
          *out_jit = std::move(hit);
          return fn;
        }
      }
      if (!shape_in_flight_.exchange(true, std::memory_order_acq_rel)) {
        shared_ptr<Impl> self = weak_from_this().lock();
        if (self) {
          vector<DerivedShapeSpec> owned_specs(shape_specs.begin(),
                                               shape_specs.end());
          string owned_tags(tags);
          const bool ok = jit_detail::SubmitAsyncJitTask(
              [self = std::move(self), v, sig,
               owned_tags = std::move(owned_tags),
               owned_specs = std::move(owned_specs), wp_override]() noexcept {
                if (!jit_detail::IsJitProcessExiting()) {
                  shared_ptr<const jit_detail::CompiledModuleHandle> tmp;
                  bool ob = false;
                  std::unique_lock lk(self->shape_mu_);
                  const uint8_t cur =
                      self->shape_count_.load(std::memory_order_relaxed);
                  bool exists = false;
                  for (uint8_t i = 0; i < cur; ++i) {
                    if (self->shape_slots_[i].sig == sig &&
                        self->shape_slots_[i].tags == owned_tags) {
                      exists = true;
                      break;
                    }
                  }
                  if (!exists && cur < kMaxShapeSpecs) {
                    const uint64_t base_hash = SplitMix64Finalizer(
                        std::hash<string>{}(self->cache_key));
                    if (StageVersionBudget::Global().TryAdmit(base_hash, sig,
                                                              wp_override)) {
                      bool perm = false;
                      bool charged = false;
                      if (StageFn cfn = self->CompileVariantUnlocked(
                              v, &tmp, &perm, &charged, owned_specs, owned_tags,
                              wp_override)) {
                        self->shape_slots_[cur] = {sig, owned_tags, cfn,
                                                   std::move(tmp)};
                        self->shape_count_.store(static_cast<uint8_t>(cur + 1U),
                                                 std::memory_order_release);
                      }
                    } else {
                      self->shape_budget_exhausted_.store(
                          true, std::memory_order_relaxed);
                    }
                  } else if (!exists) {
                    self->shape_budget_exhausted_.store(
                        true, std::memory_order_relaxed);
                  }
                  (void)ob;
                }
                self->shape_in_flight_.store(false, std::memory_order_release);
              });
          if (!ok) shape_in_flight_.store(false, std::memory_order_release);
        } else {
          shape_in_flight_.store(false, std::memory_order_release);
        }
      }
    } catch (...) {
      shape_in_flight_.store(false, std::memory_order_release);
    }
    return nullptr;
  }
  try {
    std::unique_lock lk(shape_mu_);
    const uint8_t cur = shape_count_.load(std::memory_order_relaxed);
    for (uint8_t i = 0; i < cur; ++i) {
      if (shape_slots_[i].sig == sig && shape_slots_[i].tags == tags) {
        *out_jit = shape_slots_[i].jit;
        return shape_slots_[i].fn;
      }
    }
    if (cur >= kMaxShapeSpecs) {
      shape_budget_exhausted_.store(true, std::memory_order_relaxed);
      *out_over_budget = true;
      return nullptr;
    }
    const uint64_t base_hash =
        SplitMix64Finalizer(std::hash<string>{}(cache_key));
    if (!StageVersionBudget::Global().TryAdmit(base_hash, sig, wp_override)) {
      shape_budget_exhausted_.store(true, std::memory_order_relaxed);
      *out_over_budget = true;
      return nullptr;
    }
    bool perm = false;
    bool charged = false;
    shared_ptr<const jit_detail::CompiledModuleHandle> handle;
    StageFn fn = CompileVariantUnlocked(v, &handle, &perm, &charged,
                                        shape_specs, tags, wp_override);
    if (!fn) return nullptr;
    shape_slots_[cur] = {sig, string(tags), fn, handle};
    shape_count_.store(static_cast<uint8_t>(cur + 1U),
                       std::memory_order_release);
    *out_jit = std::move(handle);
    return fn;
  } catch (...) {
    return nullptr;
  }
}

JitInt64Kernels::Impl::StageFn JitInt64Kernels::Impl::EnsureVariant(
    Variant v, bool block_if_busy) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kVariantCount || jit_detail::IsJitProcessExiting()) {
    return nullptr;
  }
  const auto failed_is_suppressed = [&](uint64_t failed_ep) noexcept {
    return failed_ep == UINT64_MAX ||
           (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                               std::memory_order_acquire));
  };
  if (failed_is_suppressed(
          variant_failed_epoch[vidx].load(std::memory_order_acquire))) {
    return nullptr;
  }
  const auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t col_limit = mem_budget.ColumnarPoolLimit();
  if ((col_limit != 0 &&
       col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (mem_budget.Limit() != 0 &&
       mem_budget.Limit() <
           jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return nullptr;
  }
  const auto* cancel_flag = ThreadStatementCancelFlag();
  if (cancel_flag != nullptr && cancel_flag->load(std::memory_order_acquire)) {
    return nullptr;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns != 0 &&
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
              .count() >= deadline_ns) {
    return nullptr;
  }
  std::unique_lock lk(variant_mu_, std::defer_lock);
  if (block_if_busy) {
    lk.lock();
  } else if (!lk.try_lock()) {
    return nullptr;
  }
  if (jit_detail::IsJitProcessExiting()) return nullptr;
  if (StageFn existing = variant_fns[vidx].load(std::memory_order_relaxed)) {
    return existing;
  }
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  if (failed_is_suppressed(
          variant_failed_epoch[vidx].load(std::memory_order_relaxed))) {
    return nullptr;
  }
  StageFn fn = nullptr;
  size_t charged_bytes = 0;
  try {
    InitializeLlvm();
    shared_ptr<const jit_detail::CompiledModuleHandle> handle;
    bool permanent_error = false;
    bool already_charged = false;
    fn = CompileVariantUnlocked(v, &handle, &permanent_error, &already_charged);
    if (!fn || !handle) {
      variant_failed_epoch[vidx].store(
          permanent_error ? UINT64_MAX : epoch_before,
          std::memory_order_release);
      return nullptr;
    }
    charged_bytes = already_charged ? 0 : handle->ChargedBytes();
    shared_ptr<const jit_detail::CompiledModuleHandle> handle_pin;
    if (charged_bytes > 0) handle_pin = handle;
    variant_jits[vidx] = std::move(handle);
    variant_fns[vidx].store(fn, std::memory_order_release);
    variant_failed_epoch[vidx].store(0, std::memory_order_release);
    lk.unlock();
    if (charged_bytes > 0 && !jit_detail::IsJitProcessExiting()) {
      try {
        if (cache_key.empty() || !Int64KernelsCache().AddEntryBytes(
                                     cache_key, this, charged_bytes)) {
          handle_pin->RecordOrphanBytes(charged_bytes);
        }
      } catch (...) {
        handle_pin->RecordOrphanBytes(charged_bytes);
      }
    }
    return fn;
  } catch (...) {
    variant_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
    return nullptr;
  }
  return fn;
}

void JitInt64Kernels::Impl::ScheduleVariantAsync(Variant v) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kVariantCount || jit_detail::IsJitProcessExiting() ||
      variant_fns[vidx].load(std::memory_order_acquire) != nullptr) {
    return;
  }
  const uint64_t failed_ep =
      variant_failed_epoch[vidx].load(std::memory_order_acquire);
  if (failed_ep == UINT64_MAX ||
      (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                          std::memory_order_acquire))) {
    return;
  }
  const auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t col_limit = mem_budget.ColumnarPoolLimit();
  if ((col_limit != 0 &&
       col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (mem_budget.Limit() != 0 &&
       mem_budget.Limit() <
           jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return;
  }
  const auto* cancel_flag = ThreadStatementCancelFlag();
  if (cancel_flag != nullptr && cancel_flag->load(std::memory_order_acquire)) {
    return;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns != 0 &&
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
              .count() >= deadline_ns) {
    return;
  }
  if (variant_in_flight[vidx].exchange(true, std::memory_order_acq_rel)) {
    return;
  }
  if (variant_fns[vidx].load(std::memory_order_acquire) != nullptr) {
    variant_in_flight[vidx].store(false, std::memory_order_release);
    return;
  }
  shared_ptr<Impl> self = weak_from_this().lock();
  if (!self) {
    variant_in_flight[vidx].store(false, std::memory_order_release);
    return;
  }
  bool submitted = false;
  try {
    submitted = jit_detail::SubmitAsyncJitTask(
        [self = std::move(self), v, vidx]() noexcept {
          if (!jit_detail::IsJitProcessExiting()) {
            (void)self->EnsureVariant(v, /*block_if_busy=*/true);
          }
          self->variant_in_flight[vidx].store(false, std::memory_order_release);
        });
  } catch (...) {
    submitted = false;
  }
  if (submitted) {
    if (auto* submits = ThreadStatementAsyncTierSubmits(); submits != nullptr) {
      submits->fetch_add(1, std::memory_order_relaxed);
    }
  } else {
    variant_in_flight[vidx].store(false, std::memory_order_release);
  }
}

bool JitInt64Kernels::Impl::ScheduleReduceAsync(ReduceVariant var,
                                                bool two_limb) noexcept {
  const size_t slot = ReduceSlot(var, two_limb);
  if (!recipe || !is_reduce) return false;
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  const auto failed_is_suppressed =
      [epoch_before](uint64_t failed_ep) noexcept {
        return failed_ep == UINT64_MAX ||
               (failed_ep != 0 && failed_ep == epoch_before);
      };
  if (failed_is_suppressed(
          reduce_failed_epoch[slot].load(std::memory_order_acquire))) {
    return false;
  }
  const auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t col_limit = mem_budget.ColumnarPoolLimit();
  if ((col_limit != 0 &&
       col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (mem_budget.Limit() != 0 &&
       mem_budget.Limit() <
           jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return false;
  }
  const auto* cancel_flag = ThreadStatementCancelFlag();
  if (cancel_flag != nullptr && cancel_flag->load(std::memory_order_acquire)) {
    return false;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns != 0 &&
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
              .count() >= deadline_ns) {
    return false;
  }
  if (reduce_in_flight[slot].exchange(true, std::memory_order_acq_rel)) {
    return true;
  }
  if (reduce_fns[slot].load(std::memory_order_acquire) != nullptr) {
    reduce_in_flight[slot].store(false, std::memory_order_release);
    return true;
  }
  shared_ptr<Impl> self = weak_from_this().lock();
  if (!self) {
    reduce_in_flight[slot].store(false, std::memory_order_release);
    return false;
  }
  bool submitted = false;
  try {
    submitted = jit_detail::SubmitAsyncJitTask(
        [self = std::move(self), var, two_limb, slot]() noexcept {
          if (!jit_detail::IsJitProcessExiting()) {
            (void)self->EnsureReduceFn(var, two_limb, /*block_if_busy=*/true);
          }
          self->reduce_in_flight[slot].store(false, std::memory_order_release);
        });
  } catch (...) {
    submitted = false;
  }
  if (submitted) {
    reduce_submit_retries[slot].store(0, std::memory_order_relaxed);
    if (auto* submits = ThreadStatementAsyncTierSubmits(); submits != nullptr) {
      submits->fetch_add(1, std::memory_order_relaxed);
    }
    return true;
  }
  constexpr uint8_t kMaxReduceSubmitRetries = 4;
  const uint8_t failures =
      reduce_submit_retries[slot].fetch_add(1, std::memory_order_relaxed) + 1U;
  const bool give_up = failures >= kMaxReduceSubmitRetries;
  if (give_up) {
    reduce_failed_epoch[slot].store(
        epoch_before == 0 ? UINT64_MAX : epoch_before,
        std::memory_order_release);
    reduce_submit_retries[slot].store(0, std::memory_order_relaxed);
  }
  reduce_in_flight[slot].store(false, std::memory_order_release);
  return !give_up;
}

JitInt64Kernels::Impl::ReduceFn JitInt64Kernels::Impl::EnsureReduceFn(
    ReduceVariant var, bool two_limb, bool block_if_busy) noexcept {
  const size_t slot = ReduceSlot(var, two_limb);
  if (!recipe || !is_reduce) return nullptr;
  const auto failed_is_suppressed = [](uint64_t failed_ep) noexcept {
    return failed_ep == UINT64_MAX ||
           (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                               std::memory_order_acquire));
  };
  if (failed_is_suppressed(
          reduce_failed_epoch[slot].load(std::memory_order_acquire))) {
    return nullptr;
  }
  std::unique_lock lk(variant_mu_, std::defer_lock);
  if (block_if_busy) {
    lk.lock();
  } else if (!lk.try_lock()) {
    return nullptr;
  }
  if (ReduceFn existing = reduce_fns[slot].load(std::memory_order_relaxed)) {
    return existing;
  }
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  if (failed_is_suppressed(
          reduce_failed_epoch[slot].load(std::memory_order_relaxed))) {
    return nullptr;
  }
  ReduceFn fn = nullptr;
  size_t charged_bytes = 0;
  try {
    InitializeLlvm();
    const StageRecipe& r = *recipe;
    const char* sym = ReduceSymName(var, two_limb);
    using SV = CodegenBuilder::StageVariant;
    const SV sv =
        var == ReduceVariant::kDenseHot
            ? SV::kReduceDenseHot
            : (var == ReduceVariant::kDenseWarm
                   ? SV::kReduceDenseWarm
                   : (var == ReduceVariant::kSelHot
                          ? SV::kReduceSelHot
                          : (var == ReduceVariant::kSelWarm ? SV::kReduceSelWarm
                                                            : SV::kReduceGen)));
    const unsigned v_simd_w = (var == ReduceVariant::kGen) ? 0U : simd_width;
    const LambScalar* flt = r.filter ? &*r.filter : nullptr;
    const StageOptResult* flt_opt =
        (r.use_opt_facts && flt) ? &r.filter_opt : nullptr;
    const span<const StageOptResult> p_opts =
        r.use_opt_facts ? span<const StageOptResult>{r.proj_opts}
                        : span<const StageOptResult>{};
    IrUnit unit(sym);
    CodegenBuilder(unit).EmitStage(r.program_ptrs, flt, {}, {}, r.links, {},
                                   r.stage_ir, v_simd_w, r.use_opt_facts,
                                   nullptr, {}, sv, nullptr, r.wp_all_unchecked,
                                   flt_opt, p_opts, r.reduce_aggs, two_limb);
    ApplyPreferVectorWidth(*unit.mod, tier, r.prefer_vector_width);
    auto handle = unit.Compile(sym, tier);
    if (!handle) {
      reduce_failed_epoch[slot].store(epoch_before, std::memory_order_release);
      return nullptr;
    }
    fn = handle->Lookup<ReduceFn>(sym);
    if (!fn) {
      reduce_failed_epoch[slot].store(UINT64_MAX, std::memory_order_release);
      return nullptr;
    }
    charged_bytes = handle->ChargedBytes();
    shared_ptr<const jit_detail::CompiledModuleHandle> handle_pin;
    if (charged_bytes > 0) handle_pin = handle;
    reduce_jits[slot] = std::move(handle);
    reduce_fns[slot].store(fn, std::memory_order_release);
    reduce_failed_epoch[slot].store(0, std::memory_order_release);
    lk.unlock();
    if (charged_bytes > 0 && !jit_detail::IsJitProcessExiting()) {
      try {
        if (cache_key.empty() || !Int64KernelsCache().AddEntryBytes(
                                     cache_key, this, charged_bytes)) {
          handle_pin->RecordOrphanBytes(charged_bytes);
        }
      } catch (...) {
        handle_pin->RecordOrphanBytes(charged_bytes);
      }
    }
    return fn;
  } catch (...) {
    reduce_failed_epoch[slot].store(UINT64_MAX, std::memory_order_release);
    return nullptr;
  }
}

JitInt64Kernels::Impl::FusedGroupAggFn
JitInt64Kernels::Impl::EnsureFusedGroupAggFn(FusedGroupAggVariant v,
                                             uint32_t inline_mask) noexcept {
  const size_t slot = static_cast<size_t>(v);
  if (!recipe || !is_fused_grouped || slot >= kFusedGroupVariantCount) {
    return nullptr;
  }
  const auto failed_is_suppressed = [](uint64_t ep) noexcept {
    return ep == UINT64_MAX ||
           (ep != 0 && ep == jit_detail::g_jit_reclaim_epoch.load(
                                 std::memory_order_acquire));
  };
  if (failed_is_suppressed(
          fused_group_failed_epoch[slot].load(std::memory_order_acquire))) {
    return nullptr;
  }
  std::unique_lock lk(variant_mu_);
  if (FusedGroupAggFn existing =
          fused_group_fns[slot].load(std::memory_order_relaxed)) {
    return existing;
  }
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  if (failed_is_suppressed(
          fused_group_failed_epoch[slot].load(std::memory_order_relaxed))) {
    return nullptr;
  }
  try {
    InitializeLlvm();
    const StageRecipe& r = *recipe;
    const char* sym = FusedGroupAggSymName(v);
    const bool is_dense = (v == FusedGroupAggVariant::kDenseSoa ||
                           v == FusedGroupAggVariant::kDenseSoaInl ||
                           v == FusedGroupAggVariant::kDenseSoaNn ||
                           v == FusedGroupAggVariant::kDenseSoaInlNn);
    const bool assume_nonnull = (static_cast<uint8_t>(v) >= 4U);
    const CodegenBuilder::StageGroupedConfig cfg{
        .keys = r.group_keys,
        .sym_name = sym,
        .is_dense = is_dense,
        .assume_nonnull = assume_nonnull,
        .inline_mask = inline_mask,
        .star_steps = r.star_steps,
        .expr_col_sources = r.expr_col_sources,
        .direct_agg_sources = r.direct_agg_sources,
    };
    const span<const StageOptResult> p_opts =
        r.use_opt_facts ? span<const StageOptResult>{r.proj_opts}
                        : span<const StageOptResult>{};
    IrUnit unit(sym);
    CodegenBuilder(unit).EmitStage(
        r.program_ptrs, nullptr, {}, {}, r.links, r.decimal_spans, r.stage_ir,
        /*simd_width=*/0, r.use_opt_facts, nullptr, {},
        CodegenBuilder::StageVariant::kEntry, nullptr, r.wp_all_unchecked,
        nullptr, p_opts, r.reduce_aggs, /*reduce_two_limb=*/false, {}, 0ULL,
        false, false, false, {}, &cfg);
    ApplyPreferVectorWidth(*unit.mod, tier, r.prefer_vector_width);
    auto handle = unit.Compile(sym, tier);
    if (!handle) {
      fused_group_failed_epoch[slot].store(epoch_before,
                                           std::memory_order_release);
      return nullptr;
    }
    FusedGroupAggFn fn = handle->Lookup<FusedGroupAggFn>(sym);
    if (!fn) {
      fused_group_failed_epoch[slot].store(UINT64_MAX,
                                           std::memory_order_release);
      return nullptr;
    }
    const size_t charged = handle->ChargedBytes();
    shared_ptr<const jit_detail::CompiledModuleHandle> pin =
        charged > 0 ? handle : nullptr;
    fused_group_jits[slot] = std::move(handle);
    fused_group_fns[slot].store(fn, std::memory_order_release);
    fused_group_failed_epoch[slot].store(0, std::memory_order_release);
    lk.unlock();
    if (charged > 0 && !jit_detail::IsJitProcessExiting()) {
      try {
        if (cache_key.empty() ||
            !Int64KernelsCache().AddEntryBytes(cache_key, this, charged)) {
          pin->RecordOrphanBytes(charged);
        }
      } catch (...) {
        pin->RecordOrphanBytes(charged);
      }
    }
    return fn;
  } catch (...) {
    fused_group_failed_epoch[slot].store(UINT64_MAX, std::memory_order_release);
    return nullptr;
  }
}

#endif  // TINYLAMB_HAS_LLVM

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
