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

#ifdef TINYLAMB_HAS_LLVM
namespace jit_detail {
void CodegenBuilder::EmitStage(
    span<const LambScalar* const> programs, const LambScalar* filter,
    span<const JitPackedLayout> layouts, span<const uint8_t> input_columns,
    const LambScalar::Dominance& links,
    LambScalar::DecimalInputs decimal_inputs, const StageProgram& stage_ir,
    unsigned simd_width, bool use_opt_facts, const StageInputGuards* guards,
    LambScalar::Columns frame_columns, StageVariant variant,
    LFn* precreated_outer, bool wp_all_unchecked,
    const StageOptResult* precomputed_filter_opt,
    span<const StageOptResult> precomputed_proj_opts,
    span<const StageAggBinding> reduce_aggs, bool reduce_two_limb,
    span<const JitInt64Kernels::Impl::DerivedShapeSpec> shape_specs,
    uint64_t only_roots_mask, bool escape_has_selection,
    bool escape_assume_nonnull, bool escape_elide_nulls,
    span<const LambScalar::DecimalInput> decimal_outputs,
    const StageGroupedConfig* grouped) {
  auto find_shape_tag =
      [&](uint32_t frame, uint32_t src_slot,
          LambScalar::DerivedKind dk) noexcept -> optional<uint8_t> {
    for (const auto& s : shape_specs) {
      if (s.frame == frame && s.src_slot == src_slot && s.kind == dk) {
        return s.shape_tag;
      }
    }
    return std::nullopt;
  };
  const bool packed = !layouts.empty();
  const bool is_fused_grouped = grouped != nullptr;
  const bool is_reduce = !reduce_aggs.empty() && !is_fused_grouped;
  const bool is_any_agg = is_reduce || is_fused_grouped;
  const bool is_reduce_dense_hot = variant == StageVariant::kReduceDenseHot;
  const bool is_reduce_dense_warm = variant == StageVariant::kReduceDenseWarm;
  const bool is_reduce_sel_hot = variant == StageVariant::kReduceSelHot;
  const bool is_reduce_sel_warm = variant == StageVariant::kReduceSelWarm;
  const bool is_reduce_gen = variant == StageVariant::kReduceGen;
  const bool is_reduce_sel_simd = is_reduce_sel_hot || is_reduce_sel_warm;
  const bool is_reduce_simd =
      is_reduce_dense_hot || is_reduce_dense_warm || is_reduce_sel_simd;
  const bool reduce_assume_nn = is_reduce_dense_hot || is_reduce_sel_hot;
  const bool is_single_hot = variant == StageVariant::kSingleHot;
  const bool is_single_warm = variant == StageVariant::kSingleWarm;
  const bool is_single_gen = variant == StageVariant::kSingleGen;
  const bool is_packed_edge = variant == StageVariant::kPackedEdge;
  const bool is_escape_region = variant == StageVariant::kEscapeRegion;
  const size_t filter_offset = filter ? 1U : 0U;
  const size_t output_count = StageOutputCount(programs);
  const StageRegionExecPlan region_plan =
      is_escape_region
          ? StageRegionExecPlan{}
          : BuildStageRegionExecPlan(stage_ir, filter, programs, decimal_inputs,
                                     /*allow_speculative_slice=*/!is_any_agg,
                                     is_any_agg, packed, decimal_outputs);
  const bool use_call_escape_split = !is_escape_region && !packed &&
                                     !is_any_agg && simd_width >= 2U &&
                                     region_plan.has_call_escape;
  const bool restrict_proj0 =
      (is_escape_region && only_roots_mask != 0ULL && programs.size() == 1U) ||
      (use_call_escape_split && programs.size() == 1U);
  const uint64_t active_root_mask =
      is_escape_region
          ? only_roots_mask
          : (use_call_escape_split ? region_plan.pure_root_mask : 0ULL);
  vector<size_t> active_out_slots;
  if (restrict_proj0) {
    active_out_slots = RootIndicesFromMask(output_count, active_root_mask);
  } else {
    active_out_slots.reserve(output_count);
    for (size_t i = 0; i < output_count; ++i) active_out_slots.push_back(i);
  }
  const vector<uint8_t> active_proj0_needed =
      restrict_proj0 ? (active_root_mask != 0ULL
                            ? ComputeRootCone(*programs[0], active_root_mask)
                            : vector<uint8_t>(programs[0]->code.size(), 0U))
                     : vector<uint8_t>{};
  auto is_active_out = [&](size_t out_idx) noexcept -> bool {
    if (!restrict_proj0) return true;
    return out_idx < 64U && ((active_root_mask >> out_idx) & 1ULL) != 0ULL;
  };
  auto frame_decimals =
      [&](size_t frame) -> span<const LambScalar::DecimalInput> {
    return decimal_inputs.empty() ? span<const LambScalar::DecimalInput>{}
                                  : decimal_inputs[frame];
  };
  auto decimal_output_at =
      [&](size_t out_idx) noexcept -> LambScalar::DecimalInput {
    return out_idx < decimal_outputs.size() ? decimal_outputs[out_idx]
                                            : LambScalar::DecimalInput{};
  };
  auto proj_out_decimals =
      [&](size_t i) noexcept -> span<const LambScalar::DecimalInput> {
    if (decimal_outputs.empty()) return {};
    if (programs.size() == 1U && !programs[0]->outputs.empty())
      return decimal_outputs;
    return i < decimal_outputs.size() ? decimal_outputs.subspan(i, 1U)
                                      : span<const LambScalar::DecimalInput>{};
  };
  auto has_slice_literal = [](const LambScalar* program) {
    return program &&
           std::any_of(program->code.begin(), program->code.end(),
                       [](const auto& inst) {
                         return inst.kind == LambScalar::Kind::kFrameSlot &&
                                LambScalar::SliceInput(inst.type);
                       });
  };
  vector<unsigned> outer_nc;
  if (is_reduce) {
    outer_nc = {0};
  } else if (is_fused_grouped) {
    outer_nc = {0, 1};
  } else if (packed) {
    outer_nc = {0, 3};
    if (!has_slice_literal(filter)) outer_nc.push_back(1);
  } else {
    outer_nc = {0, 1, 3, 5, 6};
    if (!has_slice_literal(filter)) outer_nc.push_back(4);
  }
  LFn* outer = precreated_outer;
  if (outer == nullptr) {
    if (is_reduce) {
      using RV = JitInt64Kernels::Impl::ReduceVariant;
      const RV rv =
          is_reduce_dense_hot
              ? RV::kDenseHot
              : (is_reduce_dense_warm
                     ? RV::kDenseWarm
                     : (is_reduce_sel_hot
                            ? RV::kSelHot
                            : (is_reduce_sel_warm ? RV::kSelWarm : RV::kGen)));
      const char* rsym =
          JitInt64Kernels::Impl::ReduceSymName(rv, reduce_two_limb);
      outer = u.CreateFn(u.i64, {u.ptr, u.i64, u.i64}, rsym,
                         LFn::ExternalLinkage, {0}, {0}, {}, outer_nc);
    } else if (is_fused_grouped) {
      outer = u.CreateFn(u.i64, {u.ptr, u.ptr, u.i64}, grouped->sym_name,
                         LFn::ExternalLinkage, {1}, {0}, {}, outer_nc);
    } else if (packed) {
      outer = u.CreateFn(u.i64, {u.ptr, u.ptr, u.i64, u.ptr},
                         "tinylamb_scalar_stage", LFn::ExternalLinkage, {3},
                         {0, 1}, {3}, outer_nc);
    } else {
      const char* stage_sym = is_single_warm
                                  ? "tinylamb_scalar_stage_warm"
                                  : (is_single_gen ? "tinylamb_scalar_stage_gen"
                                                   : "tinylamb_scalar_stage");
      outer = u.CreateFn(
          u.i64, {u.ptr, u.ptr, u.i64, u.ptr, u.ptr, u.ptr, u.ptr}, stage_sym,
          LFn::ExternalLinkage, {5, 6}, {0, 1, 3, 4}, {5}, outer_nc);
    }
    outer->addFnAttr(llvm::Attribute::NoUnwind);
    outer->addFnAttr(llvm::Attribute::WillReturn);
  }
  u.Entry(outer);
  auto has_call = [](const LambScalar* program) {
    if (!program) return false;
    for (size_t i = 0; i < program->code.size(); ++i) {
      const auto& inst = program->code[i];
      if ((inst.kind == LambScalar::Kind::kCallBuiltin &&
           !program->IsInlineBuiltin(static_cast<uint32_t>(i))) ||
          inst.kind == LambScalar::Kind::kInSet ||
          inst.type == ValueType::kNumeric ||
          LambScalar::SliceInput(inst.type)) {
        return true;
      }
    }
    return false;
  };
  const bool any_call = has_call(filter) ||
                        std::any_of(programs.begin(), programs.end(), has_call);
  auto* word_res_ty = llvm::StructType::get(*u.ctx, {u.i64, u.i64});
  auto* ptr_res_ty = llvm::StructType::get(*u.ctx, {u.ptr, u.i64});
  auto* null_ptr = llvm::ConstantPointerNull::get(u.b.getPtrTy());
  auto word_res_const = [&](uint64_t tag) -> Val* {
    return llvm::ConstantStruct::get(word_res_ty, {u.I64(0), u.I64(tag)});
  };
  auto ptr_res_const = [&](uint64_t tag) -> Val* {
    return llvm::ConstantStruct::get(ptr_res_ty, {null_ptr, u.I64(tag)});
  };
  const auto read_all_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::Ref, llvm::ModRefInfo::Ref);
  const auto write_arg_read_other_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::Ref, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef);
  const auto numeric_ptr_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::Ref,
      llvm::ModRefInfo::ModRef);
  // LambStageArena bump-allocates and writes into fresh slab bytes reachable
  // through `arena` (non-argument heap memory), so allocating helpers MUST
  // declare Other=ModRef (never Ref/NoModRef). Omit `noalias` on returned
  // pointers so BasicAA never moves a lane's load across TinylambFinishLane's
  // Other=ModRef barrier; omit NoSync/NoFree because slab growth/release
  // touches ProcessMemoryBudget atomics and heap. Output alias disjointness
  // is preserved via explicit `!noalias` tags against `all_out_md`.
  const auto arena_alloc_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef);
  const auto arena_alloc_errno_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef);
  const auto arena_finish_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef);
  auto literal_like = [](const LambScalar& program,
                         const LambScalar::Inst& inst) {
    return inst.kind == LambScalar::Kind::kBinary &&
           LambScalar::IsLike(inst.op) &&
           program.code[inst.rhs].kind == LambScalar::Kind::kFrameSlot;
  };
  struct DerivedBinding {
    Val* w0{};  // kLikeDesc: len; kInSetDesc: set ptr; kSliceHeader8: slot ptr
    Val* w1{};  // kLikeDesc / kInSetDesc: deferred err_tag;
                // kDivMagicI64: flags; kSliceHeader8: literals base ptr
    Val* in_view{};  // kInSetDesc: precomputed CompiledInPhysicalView*
    uint64_t
        lazy_off{};  // kInSetDesc: deferred literals word offset when w0==0
    // Unpacked prologue invariants for kDivMagicI64 (E4).
    Val *shift{}, *is_zero{}, *is_err_replay{}, *is_add{}, *is_sub{},
        *is_pos1{}, *is_neg1{}, *is_pow2{};
  };
  using DerivedMap = std::unordered_map<uint64_t, DerivedBinding>;
  struct InputBinding {
    Val* data{};
    Val* bitmap{};
    Val* inputs_base{};
    uint32_t col_idx{};
    bool is_slice{};
    LambScalar::DecimalInput decimal{};
  };
  size_t total_in_sets = 0;
  size_t total_likes = 0;
  size_t total_str_cmps = 0;
  size_t total_in_cols = 0;
  auto count_stage_shape = [&](const LambScalar* p,
                               span<const uint8_t> needed = {}) {
    if (!p) return;
    using DK = LambScalar::DerivedKind;
    std::unordered_set<uint32_t> seen_cols;
    for (size_t id = 0; id < p->code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = p->code[id];
      if (inst.kind == LambScalar::Kind::kInput) {
        seen_cols.insert(inst.lhs);
      } else if (inst.kind == LambScalar::Kind::kDerivedFrame) {
        if (inst.GetDerivedKind() == DK::kInSetDesc) ++total_in_sets;
        if (inst.GetDerivedKind() == DK::kLikeDesc) ++total_likes;
      } else if (inst.kind == LambScalar::Kind::kBinary &&
                 p->code[inst.lhs].type == ValueType::kVarChar &&
                 IsComparison(inst.op) && !LambScalar::IsLike(inst.op)) {
        ++total_str_cmps;
      }
    }
    total_in_cols += seen_cols.size();
  };
  count_stage_shape(filter);
  for (size_t i = 0; i < programs.size(); ++i) {
    count_stage_shape(programs[i],
                      (i == 0 && restrict_proj0)
                          ? span<const uint8_t>{active_proj0_needed}
                          : span<const uint8_t>{});
  }
  // Wide scalar/reduce stages load Input {values, nulls} descriptors on demand
  // via `inputs_base` instead of hoisting many pointers into `entry` and
  // spilling them to `(%rsp)`.
  const bool fg_assume_nn = is_fused_grouped && grouped->assume_nonnull;
  const bool defer_in_ptrs =
      (is_reduce && total_in_cols >= 6U) || is_fused_grouped ||
      (!is_any_agg && !packed && simd_width == 0 && total_in_cols >= 5U);
  // Hoist Input {values, nulls} descriptors once in the outer entry block when
  // they fit in GPRs, or record `inputs_base` + `col_idx` for deferred loads.
  const bool hoist_nonnull_inputs =
      is_single_hot || (is_escape_region && escape_assume_nonnull) ||
      reduce_assume_nn || fg_assume_nn;
  auto load_inputs = [&](const LambScalar& program, Val* inputs_ptr,
                         span<const uint32_t> sources,
                         span<const LambScalar::DecimalInput> dec_specs,
                         span<const uint8_t> needed = {}) {
    using Input = LambScalar::Input;
    static_assert(sizeof(Input) == 2 * sizeof(void*) &&
                  offsetof(Input, nulls) == sizeof(void*));
    vector<InputBinding> cols;
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (inst.kind != LambScalar::Kind::kInput) continue;
      if (inst.lhs >= cols.size()) cols.resize(inst.lhs + 1);
      if (!sources.empty() && sources[id]) continue;
      if (cols[inst.lhs].data || cols[inst.lhs].inputs_base) continue;
      const auto dec = inst.lhs < dec_specs.size() ? dec_specs[inst.lhs]
                                                   : LambScalar::DecimalInput{};
      if (defer_in_ptrs) {
        cols[inst.lhs] = {nullptr,
                          nullptr,
                          inputs_ptr,
                          inst.lhs,
                          LambScalar::SliceInput(inst.type),
                          dec};
      } else {
        const auto base = uint64_t{inst.lhs} * 2;
        Val* bm = hoist_nonnull_inputs
                      ? nullptr
                      : u.LoadAt(u.ptr, inputs_ptr, u.I64(base + 1));
        cols[inst.lhs] = {
            u.LoadAt(u.ptr, inputs_ptr, u.I64(base)), bm, nullptr, inst.lhs,
            LambScalar::SliceInput(inst.type),        dec};
      }
    }
    return cols;
  };
  using ReduceDesc = JitInt64Kernels::Impl::ReduceExecDesc;
  using ReduceK5bOut = JitInt64Kernels::Impl::ReduceK5bOut;
  using FgDesc = JitInt64Kernels::Impl::FusedGroupAggDesc;
  Val* count_arg = is_packed_edge ? outer->getArg(3) : outer->getArg(2);
  Val* start_arg = (is_packed_edge || is_reduce)
                       ? outer->getArg(is_packed_edge ? 2 : 1)
                       : nullptr;
  Val* init_cursor_arg = is_packed_edge ? outer->getArg(4) : nullptr;
  LFn* packed_edge_fn = nullptr;
  LFn* escape_fn = nullptr;
  bool escape_elide_nulls_for_child = false;
  Val* reduce_desc = is_reduce ? outer->getArg(0) : nullptr;
  Val* fg_desc = is_fused_grouped ? outer->getArg(0) : nullptr;
  Val* fg_soa_buf = is_fused_grouped ? outer->getArg(1) : nullptr;
  auto load_fg_raw = [&](Ty* ty, size_t off) -> llvm::LoadInst* {
    return u.b.CreateLoad(ty, u.b.CreateInBoundsGEP(u.i8, fg_desc, u.I64(off)));
  };
  auto load_rdesc_raw = [&](Ty* ty, size_t off) -> llvm::LoadInst* {
    return u.b.CreateLoad(ty,
                          u.b.CreateInBoundsGEP(u.i8, reduce_desc, u.I64(off)));
  };
  Val* selection_arg =
      (is_reduce && (is_reduce_sel_simd || is_reduce_gen))
          ? static_cast<Val*>(
                load_rdesc_raw(u.ptr, offsetof(ReduceDesc, selection)))
          : ((!packed && !is_fused_grouped &&
              (is_single_gen || (is_escape_region && escape_has_selection)))
                 ? static_cast<Val*>(outer->getArg(1))
                 : nullptr);
  Val* logical_rows_arg =
      is_any_agg
          ? nullptr
          : (is_packed_edge
                 ? static_cast<Val*>(outer->getArg(5))
                 : (filter ? static_cast<Val*>(outer->getArg(packed ? 3 : 5))
                           : nullptr));
  Val* arena_arg =
      (!is_any_agg && !packed && any_call) ? outer->getArg(6) : nullptr;
  Val* filter_literals =
      (filter && filter->RequiredBindings().query)
          ? (is_reduce ? static_cast<Val*>(load_rdesc_raw(
                             u.ptr, offsetof(ReduceDesc, filter_literals)))
                       : static_cast<Val*>(outer->getArg(packed ? 1 : 4)))
          : nullptr;
  auto filter_cols =
      (filter && !packed && (!is_reduce || filter->RequiredBindings().row))
          ? load_inputs(*filter,
                        is_reduce
                            ? static_cast<Val*>(load_rdesc_raw(
                                  u.ptr, offsetof(ReduceDesc, filter_inputs)))
                            : static_cast<Val*>(outer->getArg(3)),
                        {}, frame_decimals(0))
          : vector<InputBinding>{};
  // Load descriptors once, outside both the dense and selected loops.
  using Output = LambScalar::Output;
  static_assert(sizeof(Output) == 4 * sizeof(void*) &&
                offsetof(Output, literals) == sizeof(void*) &&
                offsetof(Output, values) == 2 * sizeof(void*) &&
                offsetof(Output, nulls) == 3 * sizeof(void*));
  struct HoistedNumLit {
    Val* i128_val{};
    Val* scale_i64{};
    Val* bad_scale{};
  };
  struct Binding {
    vector<InputBinding> cols;
    Val *literals{}, *values{}, *nulls{};
    DerivedMap derived;
    vector<Val*> imm_str_globals;
    vector<HoistedNumLit> hoisted_num_lits;
    AliasTag val_alias{}, null_alias{};
    size_t output_idx{};
  };
  vector<Binding> bindings;
  // Defer output descriptor pointer loads when a scalar stage has enough
  // outputs to spill them into `(%rsp)` if hoisted in `entry`.
  const bool defer_out_ptrs = !is_any_agg && !packed && simd_width == 0 &&
                              active_out_slots.size() >= 2U &&
                              (any_call || active_out_slots.size() >= 4U);
  Val* reduce_expr_in_arr = nullptr;
  Val* reduce_expr_lit_arr = nullptr;
  if (is_any_agg) {
    bool any_er = false;
    bool any_el = false;
    for (const LambScalar* p : programs) {
      const auto req = p->RequiredBindings();
      any_er |= req.row;
      any_el |= req.query;
    }
    if (any_er) {
      reduce_expr_in_arr =
          is_reduce ? load_rdesc_raw(u.ptr, offsetof(ReduceDesc, expr_inputs))
                    : load_fg_raw(u.ptr, offsetof(FgDesc, expr_inputs));
    }
    if (any_el) {
      reduce_expr_lit_arr =
          is_reduce ? load_rdesc_raw(u.ptr, offsetof(ReduceDesc, expr_literals))
                    : load_fg_raw(u.ptr, offsetof(FgDesc, expr_literals));
    }
  }
  bindings.reserve(output_count);
  for (size_t i = 0; i < output_count; ++i) {
    if (is_any_agg) {
      if (i >= programs.size()) {
        bindings.push_back({.output_idx = i});
        continue;
      }
      const auto req = programs[i]->RequiredBindings();
      Val* ei =
          req.row ? u.LoadAt(u.ptr, reduce_expr_in_arr, u.I64(i)) : nullptr;
      auto cols =
          req.row ? load_inputs(*programs[i], ei, {},
                                is_fused_grouped
                                    ? frame_decimals(i)
                                    : span<const LambScalar::DecimalInput>{})
                  : vector<InputBinding>{};
      Val* literals =
          req.query ? u.LoadAt(u.ptr, reduce_expr_lit_arr, u.I64(i)) : nullptr;
      bindings.push_back(
          {.cols = std::move(cols), .literals = literals, .output_idx = i});
      continue;
    }
    auto field = [&](size_t slot) {
      return u.LoadAt(u.ptr, outer->getArg(0), u.I64(4 * i + slot));
    };
    const bool load_out = is_active_out(i);
    Val* out_vals = (defer_out_ptrs || !load_out) ? nullptr : field(2);
    Val* out_nulls = (defer_out_ptrs || !load_out) ? nullptr : field(3);
    // Only the first output binds operands for a multi-root graph.
    if (i >= programs.size()) {
      bindings.push_back(
          {.values = out_vals, .nulls = out_nulls, .output_idx = i});
      continue;
    }
    const span<const uint8_t> needed =
        (i == 0 && restrict_proj0) ? span<const uint8_t>{active_proj0_needed}
                                   : span<const uint8_t>{};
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
        if (k == LambScalar::Kind::kInput) need_row = true;
        if (k == LambScalar::Kind::kFrameSlot ||
            k == LambScalar::Kind::kDerivedFrame ||
            k == LambScalar::Kind::kInSet) {
          need_query = true;
        }
      }
    }
    const span<const uint32_t> src =
        links.sources.empty() ? span<const uint32_t>{}
                              : span<const uint32_t>{links.sources[i]};
    auto cols = need_row
                    ? load_inputs(*programs[i], field(0), src,
                                  frame_decimals(filter_offset + i), needed)
                    : vector<InputBinding>{};
    Val* literals = need_query ? field(1) : nullptr;
    bindings.push_back({.cols = std::move(cols),
                        .literals = literals,
                        .values = out_vals,
                        .nulls = out_nulls,
                        .output_idx = i});
  }
  using Column = JitInt64Kernels::Impl::PackedColumn;
  static_assert(sizeof(Column) == 48 && offsetof(Column, nulls) == 8 &&
                offsetof(Column, entries) == 16 &&
                offsetof(Column, base) == 24 && offsetof(Column, first) == 32 &&
                offsetof(Column, null_offset) == 36 &&
                offsetof(Column, bytes) == 40);
  struct PackedBinding {
    Val *codes{}, *nulls{}, *entries{}, *base{}, *first{}, *bytes{};
  };
  auto read_packed_field = [&](Ty* type, size_t i, size_t slot) {
    return u.LoadAt(type, outer->getArg(0), u.I64(6 * i + slot));
  };
  auto read_packed_u32 = [&](size_t i, size_t sub) {
    return u.LoadAt(u.i32, outer->getArg(0), u.I64(12 * i + sub));
  };
  // Loaded lazily inside non-null branches so `null_offset` never consumes a
  // live GPR across packed SIMD loops.
  auto read_packed_null_offset = [&](size_t i) -> Val* {
    return u.b.CreateZExt(read_packed_u32(i, 9), u.i64);
  };
  const bool any_fastlanes_packed =
      std::any_of(layouts.begin(), layouts.end(), [](const JitPackedLayout& l) {
        return l.fastlanes && l.bits != 32 && l.bits != 64;
      });
  // Wide packed selections (>4 columns, up to 32) and SIMD packed selections
  // with >1 column or sub-word FastLanes unpack (which needs 3 extra address
  // GPRs per step) read descriptors lazily from `outer->getArg(0)` (already
  // kept live for the `packed_edge_fn` tail call) so `DisableFnLoopLicm` keeps
  // `codes`/`nulls` folded against `arg0` instead of hoisting and immediately
  // spilling them to `(%rsp)`.
  const bool lazy_packed_cols =
      packed &&
      (layouts.size() > 4U ||
       (simd_width >= 2U && (layouts.size() > 1U || any_fastlanes_packed)));
  array<PackedBinding, kMaxJitCols> columns{};
  auto read_packed_col = [&](size_t i) {
    const auto& layout = layouts[i];
    PackedBinding col{};
    if (layout.bits > 0) {
      col.codes = read_packed_field(u.ptr, i, 0);
      col.first = u.b.CreateZExt(read_packed_u32(i, 8), u.i64);
      col.bytes = read_packed_field(u.i64, i, 5);
    }
    col.nulls = read_packed_field(u.ptr, i, 1);
    if (layout.dictionary) col.entries = read_packed_field(u.ptr, i, 2);
    if (layout.dictionary || !layout.raw_double) {
      col.base = read_packed_field(u.i64, i, 3);
    }
    return col;
  };
  if (!lazy_packed_cols) {
    for (size_t i = 0; i < layouts.size(); ++i) columns[i] = read_packed_col(i);
  }

  const bool sink_errors = !is_escape_region && stage_ir.CanSinkErrors();
  // L18 + S8: RunStage checks query-scoped derived-descriptor `err_tag` (and
  // `kDivMagicI64` special-divisor / null `kInSetDesc`) and routes to
  // `RunStageTierC0` before entering dense `kSingleHot`/`kSingleWarm` modules,
  // keeping their loops completely free of `err_tag` branches and special
  // divisor guards. `kSingleGen` handles deferred `err_tag` per lane.
  auto prog_has_s8_derived = [](const LambScalar* prog) noexcept {
    if (!prog || prog->num_derived == 0) return false;
    using DK = LambScalar::DerivedKind;
    return std::any_of(prog->code.begin(), prog->code.end(),
                       [](const auto& inst) {
                         if (inst.kind != LambScalar::Kind::kDerivedFrame)
                           return false;
                         const DK dk = inst.GetDerivedKind();
                         return dk == DK::kDivMagicI64 || dk == DK::kLikeDesc ||
                                dk == DK::kInSetDesc;
                       });
  };
  const bool has_s8_derived =
      prog_has_s8_derived(filter) ||
      std::any_of(programs.begin(), programs.end(), prog_has_s8_derived);
  const bool s8_hoist = !is_escape_region && !is_any_agg && !packed &&
                        use_opt_facts && has_s8_derived;
  const bool derived_err_free = s8_hoist && (is_single_hot || is_single_warm);
  const bool dm_normal_only = derived_err_free && simd_width >= 2U;

  AggStateLayout reduce_layout;
  bool reduce_any_sum_double = false;
  bool reduce_all_sum_double = is_any_agg;
  vector<JitGroupAggSpec> fg_specs;
  if (is_any_agg) {
    using enum JitStageAggKind;
    vector<JitGroupAggSpec> specs;
    specs.reserve(reduce_aggs.size());
    for (const auto& a : reduce_aggs) {
      specs.push_back(a.spec);
      if (a.spec.kind == kSumDouble) {
        reduce_any_sum_double = true;
      } else {
        reduce_all_sum_double = false;
      }
    }
    reduce_layout = AggStateLayout::Build(specs);
    if (is_fused_grouped) fg_specs = std::move(specs);
  }

  // M11: attach proven nonnull/align/dereferenceable directly to `outer`'s
  // ExternalLinkage parameters (never to internal helpers where DAE/inlining
  // could drop them). RunStage and RunPackedSelection return early on
  // count == 0 and validate these pointers at the boundary.
  if (is_reduce) outer->addParamAttr(1, llvm::Attribute::NoUndef);
  outer->addParamAttr(2, llvm::Attribute::NoUndef);
  if (outer->hasExternalLinkage()) {
    using jit_detail::SetParamNonNullAlignDeref;
    const auto filter_req =
        filter ? filter->RequiredBindings() : LambScalar::Bindings{};
    if (is_reduce) {
      SetParamNonNullAlignDeref(outer, 0, alignof(ReduceDesc),
                                sizeof(ReduceDesc));
    } else if (is_fused_grouped) {
      // Omit `dereferenceable(sizeof(FgDesc))` on arg 0 so LICM does not
      // speculatively hoist cold `miss`/`table`/`agg` descriptor loads across
      // the fused row loop and spill them to `(%rsp)`.
      outer->addParamAttr(0, llvm::Attribute::NonNull);
      outer->addParamAttr(0, llvm::Attribute::getWithAlignment(
                                 *u.ctx, llvm::Align(alignof(FgDesc))));
      SetParamNonNullAlignDeref(outer, 1, /*align_bytes=*/64,
                                fg_specs.size() * sizeof(uint64_t));
    } else if (packed) {
      if (!layouts.empty()) {
        SetParamNonNullAlignDeref(outer, 0, alignof(Column),
                                  sizeof(Column) * layouts.size());
      }
      if (filter_req.query) {
        SetParamNonNullAlignDeref(outer, 1, alignof(int64_t), sizeof(int64_t));
      }
      SetParamNonNullAlignDeref(outer, 3, alignof(uint32_t), sizeof(uint32_t));
    } else {
      if (output_count > 0) {
        if (defer_out_ptrs && output_count >= 4U) {
          // Omit `dereferenceable` on wide deferred-output descriptors so LICM
          // does not hoist every output's `values`/`nulls` pointer into entry
          // and spill them across L19 slices.
          outer->addParamAttr(0, llvm::Attribute::NonNull);
          outer->addParamAttr(0, llvm::Attribute::getWithAlignment(
                                     *u.ctx, llvm::Align(alignof(Output))));
        } else {
          SetParamNonNullAlignDeref(outer, 0, alignof(Output),
                                    sizeof(Output) * output_count);
        }
      }
      if (is_single_gen) {
        SetParamNonNullAlignDeref(outer, 1, alignof(uint32_t),
                                  sizeof(uint32_t));
      }
      if (filter_req.row) {
        SetParamNonNullAlignDeref(outer, 3, alignof(LambScalar::Input),
                                  sizeof(LambScalar::Input));
      }
      if (filter_req.query) {
        SetParamNonNullAlignDeref(outer, 4, alignof(int64_t), sizeof(int64_t));
      }
      if (filter) {
        SetParamNonNullAlignDeref(outer, 5, alignof(uint32_t),
                                  sizeof(uint32_t));
      }
      const bool needs_arena =
          (filter && filter->NeedsArena()) ||
          std::any_of(programs.begin(), programs.end(),
                      [](const LambScalar* p) { return p && p->NeedsArena(); });
      if (needs_arena) {
        SetParamNonNullAlignDeref(outer, 6, alignof(LambStageArena),
                                  sizeof(LambStageArena));
      }
    }
  }

  // M11: emit `!alias.scope` / `!noalias` directly on `outer` (inputs share one
  // `in` scope because they may alias each other; each output value/null array,
  // `logical_rows`, `reduce_state`, and `arena` gets a distinct disjoint
  // scope).
  LFn* fn = outer;
  if (is_fused_grouped) {
    // SOA init/commit (including ExactF64Sum::TryAddWindow3) run in C++ in
    // RunFusedGroupedAggStage, so the JIT kernel stays a leaf when !any_call.
    if (!any_call) {
      jit_detail::SetFunctionMemoryEffects(
          fn, jit_detail::HelperMemoryEffects(llvm::ModRefInfo::ModRef,
                                              llvm::ModRefInfo::ModRef,
                                              llvm::ModRefInfo::NoModRef));
      fn->addFnAttr(llvm::Attribute::NoSync);
      fn->addFnAttr(llvm::Attribute::NoFree);
    }
  } else if (is_reduce) {
    if (!any_call) {
      jit_detail::SetFunctionMemoryEffects(
          fn, jit_detail::HelperMemoryEffects(llvm::ModRefInfo::Ref,
                                              llvm::ModRefInfo::ModRef));
      fn->addFnAttr(llvm::Attribute::NoSync);
      fn->addFnAttr(llvm::Attribute::NoFree);
    }
  } else if (!any_call) {
    jit_detail::SetFunctionMemoryEffects(
        fn, jit_detail::HelperMemoryEffects(
                filter ? llvm::ModRefInfo::ModRef : llvm::ModRefInfo::Ref,
                output_count > 0 ? llvm::ModRefInfo::ModRef
                                 : llvm::ModRefInfo::Ref));
    fn->addFnAttr(llvm::Attribute::NoSync);
    fn->addFnAttr(llvm::Attribute::NoFree);
  }
  BB* overflow = u.BB(fn, "overflow");
  llvm::MDNode* in_scope_md = nullptr;
  llvm::MDNode* in_noalias_md = nullptr;
  llvm::MDNode* all_out_md = nullptr;
  llvm::MDNode* in_and_out_md = nullptr;
  llvm::MDNode* arena_scope_md = nullptr;
  AliasTag rows_alias{};
  AliasTag reduce_state_alias{};
  {
    // Group 0 is the inputs, then every output, then the arena.
    vector<string> names{"in"};
    vector<AliasTag*> dest{nullptr};
    auto add = [&](string name, AliasTag* tag) {
      names.push_back(std::move(name));
      dest.push_back(tag);
    };
    for (size_t i = 0; i < output_count; ++i) {
      if (bindings[i].values || defer_out_ptrs)
        add("out.val." + Str(i), &bindings[i].val_alias);
      if (bindings[i].nulls || defer_out_ptrs)
        add("out.null." + Str(i), &bindings[i].null_alias);
    }
    if (logical_rows_arg) add("out.rows", &rows_alias);
    if (is_reduce) add("reduce.state", &reduce_state_alias);
    const size_t outs = names.size() - 1U;
    AliasTag arena_alias{};
    if (arena_arg) add("arena", &arena_alias);
    if (names.size() > 1U && !is_fused_grouped) {
      vector<llvm::Metadata*> scopes;
      const auto tags = DisjointTags(u, "tinylamb.stage", names, &scopes);
      in_scope_md = tags[0].scope;
      in_noalias_md = tags[0].noalias;
      for (size_t i = 1; i < tags.size(); ++i) *dest[i] = tags[i];
      if (outs > 0U) {
        all_out_md =
            llvm::MDNode::get(*u.ctx, llvm::ArrayRef(scopes).slice(1, outs));
      }
      arena_scope_md = arena_alias.scope;
      in_and_out_md = arena_alias.noalias;
    }
  }
  // Explicit SIMD evaluates projection frames directly without scalar
  // `passing` forwarding, so mirror `kInput` bindings skipped via
  // `links.sources` from `filter_cols` after the inner-kernel trampoline
  // (avoids duplicate inner-kernel pointer args; RunStage verifies equality).
  if (simd_width >= 2U && !links.aliases.empty()) {
    for (const auto& alias : links.aliases) {
      if (alias.frame == 0) continue;
      auto& pcols = bindings[alias.frame - 1].cols;
      if (alias.slot < pcols.size() && !pcols[alias.slot].data &&
          !pcols[alias.slot].inputs_base &&
          alias.filter_slot < filter_cols.size()) {
        pcols[alias.slot] = filter_cols[alias.filter_slot];
      }
    }
  }
  Val* const arena_val = arena_arg ? arena_arg : static_cast<Val*>(null_ptr);
  auto load_in = [&](Ty* ty, Val* base, Val* idx, bool inbounds = false) {
    auto* ld = u.LoadAt(ty, base, idx, 0, inbounds);
    TagAlias(ld, in_scope_md, in_noalias_md);
    return ld;
  };
  auto init_imm_str_globals = [&](const LambScalar& program,
                                  vector<Val*>& str_globals,
                                  span<const uint8_t> needed = {}) {
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (inst.kind != LambScalar::Kind::kImm ||
          !LambScalar::SliceInput(inst.type))
        continue;
      if (str_globals.empty()) str_globals.resize(program.code.size());
      // Match the frame-literal {int64_t len, bytes...} layout so
      // EmitSliceView and StageTextView read kImm slices uniformly.
      const auto text = program.ImmText(inst);
      vector<uint8_t> buf(sizeof(int64_t) + text.size(), 0);
      const auto len = static_cast<int64_t>(text.size());
      std::memcpy(buf.data(), &len, sizeof(len));
      if (!text.empty())
        std::memcpy(buf.data() + sizeof(len), text.data(), text.size());
      auto* init = llvm::ConstantDataArray::get(*u.ctx, buf);
      auto* gv = new llvm::GlobalVariable(
          *fn->getParent(), init->getType(), /*isConstant=*/true,
          llvm::GlobalValue::PrivateLinkage, init, "lamb.imm.str");
      gv->setAlignment(llvm::Align(alignof(int64_t)));
      gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      str_globals[id] = gv;
    }
  };
  // E10: hoist root-mask query-invariant kFrameSlot kNumeric literals once in
  // the prologue into SSA registers (deferring any corrupt-scale error to
  // active lanes so empty/filtered batches preserve exact error semantics).
  auto init_hoisted_num_lits = [&](const LambScalar& program, Val* lits,
                                   vector<HoistedNumLit>& out_lits,
                                   span<const uint8_t> needed = {}) {
    if (lits == nullptr) return;
    std::unordered_map<uint32_t, HoistedNumLit> by_slot;
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (inst.kind != LambScalar::Kind::kFrameSlot ||
          inst.type != ValueType::kNumeric ||
          program.MaskOf(id) != LambScalar::kRootMask) {
        continue;
      }
      if (out_lits.empty()) out_lits.resize(program.code.size());
      auto [it, fresh] = by_slot.try_emplace(inst.lhs);
      if (fresh) {
        auto* offset = load_in(u.i64, lits, u.I64(inst.lhs));
        auto* body = Gep(u, u.i64, lits, offset);
        auto* hi = load_in(u.i64, body, u.I64(0));
        auto* lo = load_in(u.i64, body, u.I64(1));
        auto* sc = load_in(u.i64, body, u.I64(2));
        Val* v128 = u.b.CreateOr(u.b.CreateShl(u.b.CreateZExt(hi, u.i128), 64),
                                 u.b.CreateZExt(lo, u.i128));
        Val* bad = u.Ult(u.I64(Numeric128::kMaxScale), sc);
        it->second = HoistedNumLit{v128, sc, bad};
      }
      out_lits[id] = it->second;
    }
  };
  vector<Val*> filter_imm_str_globals;
  vector<HoistedNumLit> filter_hoisted_num_lits;
  if (filter) {
    init_imm_str_globals(*filter, filter_imm_str_globals);
    init_hoisted_num_lits(*filter, filter_literals, filter_hoisted_num_lits);
  }
  for (size_t i = 0; i < programs.size(); ++i) {
    const span<const uint8_t> needed =
        (i == 0 && restrict_proj0) ? span<const uint8_t>{active_proj0_needed}
                                   : span<const uint8_t>{};
    init_imm_str_globals(*programs[i], bindings[i].imm_str_globals, needed);
    init_hoisted_num_lits(*programs[i], bindings[i].literals,
                          bindings[i].hoisted_num_lits, needed);
  }
  auto call_store_numeric_parts = [&](Val* hi, Val* lo, Val* scale) -> Val* {
    auto* callee = u.DeclareHelper("TinylambStoreNumericParts", u.ptr,
                                   {u.ptr, u.i64, u.i64, u.i64},
                                   arena_alloc_mem, {}, {0}, false, true);
    auto* call = u.b.CreateCall(callee, {arena_val, hi, lo, scale});
    TagAlias(call, nullptr, all_out_md);
    return call;
  };
  // Hoist precomputed kDerivedFrame descriptors (C8) once in fn's prologue,
  // before both dense and selected loops. No runtime bind helpers are called
  // and no deferred err_tag is acted on until an active non-NULL lane.
  // Avoid inflating stack frames and live-register pressure with multiple
  // IN-set physical-view switches, string kInlineSmallStr invariant loads,
  // multiple inlined LIKE state machines, or many inlined slice-compare CFGs;
  // delegate to PreserveMost runtime helpers instead.
  const bool inline_like_desc = total_likes <= 1U && output_count <= 1U;
  const bool inline_str_cmp = total_str_cmps <= 2U;
  auto init_derived = [&](const LambScalar& program, Val* literals,
                          span<const uint8_t> needed = {}) {
    DerivedMap out;
    if (program.num_derived == 0 || !literals) return out;
    using DK = LambScalar::DerivedKind;
    for (size_t id = 0; id < program.code.size(); ++id) {
      if (!needed.empty() && needed[id] == 0U) continue;
      const auto& inst = program.code[id];
      if (inst.kind != LambScalar::Kind::kDerivedFrame) continue;
      const DK dk = inst.GetDerivedKind();
      const uint64_t key = LambScalar::DerivedUseKey(dk, inst.rhs);
      if (out.contains(key)) continue;
      const uint64_t off = program.DerivedWordOffset(inst.lhs);
      if (dk == DK::kSliceHeader8) {
        // Point directly at the 8B-aligned `{w0, w1}` pair in `literals` and
        // keep `literals` in `w1` to resolve `>12B` body word offsets with pure
        // pointer provenance (no mixed i64/ptr alloca -> zero SROA inttoptr).
        Val* slot = Gep(u, u.i64, literals, u.I64(off));
        out.emplace(key, DerivedBinding{slot, literals});
      } else if (dk == DK::kDivMagicI64) {
        Val* w0 = load_in(u.i64, literals, u.I64(off));
        Val* w1 = load_in(u.i64, literals, u.I64(off + 1));
        DerivedBinding db;
        db.w0 = w0;
        db.w1 = w1;
        db.shift = u.And(w1, u.I64(LambScalar::kDivMagicShiftMask));
        if (!dm_normal_only) {
          Val* err_tag = u.And(w1, u.I64(LambScalar::kDivMagicErrMask));
          db.is_zero = u.Eq(err_tag, u.I64(uint64_t{LambScalar::kDerivedErrSql}
                                           << LambScalar::kDivMagicErrShift));
          // Any non-zero error tag other than kDerivedErrSql routes to replay.
          db.is_err_replay = u.And(u.Ne(err_tag, u.I64(0)), u.Not(db.is_zero));
          db.is_pos1 =
              u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicPosOne)), u.I64(0));
          db.is_neg1 =
              u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicNegOne)), u.I64(0));
        } else {
          db.is_zero = BFalse(u);
          db.is_err_replay = BFalse(u);
          db.is_pos1 = BFalse(u);
          db.is_neg1 = BFalse(u);
        }
        db.is_add = u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicAdd)), u.I64(0));
        db.is_sub = u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicSub)), u.I64(0));
        db.is_pow2 =
            u.And(u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicPow2)), u.I64(0)),
                  u.Ule(db.shift, u.I64(62)));
        out.emplace(key, db);
      } else if (dk == DK::kInSetDesc) {
        bool is_str_set = false;
        for (const auto& ci : program.code) {
          if (ci.kind == LambScalar::Kind::kInSet && ci.rhs == inst.rhs &&
              program.code[ci.lhs].type == ValueType::kVarChar) {
            is_str_set = true;
            break;
          }
        }
        if ((total_in_sets <= 1U && !is_str_set) ||
            (simd_width >= 2U && total_in_sets <= kMaxSimdInSets)) {
          Val* w0 = load_in(u.ptr, literals, u.I64(off));
          Val* w1 = load_in(u.i64, literals, u.I64(off + 1));
          DerivedBinding db{w0, w1};
          // Returns `&set->physical_view` (pure offset, zero stack alloca).
          auto* view_fn = u.DeclareHelper(
              "TinylambInSetView", u.ptr, {u.ptr}, llvm::MemoryEffects::none(),
              {}, {}, /*no_sync_no_free=*/true, /*preserve_most=*/true);
          if (derived_err_free) {
            db.in_view = u.b.CreateCall(view_fn, {w0});
          } else {
            auto* valid = u.And(u.Eq(w1, u.I64(0)), u.b.CreateIsNotNull(w0));
            db.in_view = u.IfElse(
                valid, "inview",
                [&]() -> Val* { return u.b.CreateCall(view_fn, {w0}); },
                [&]() -> Val* { return null_ptr; });
          }
          out.emplace(key, db);
        } else {
          // Defer loading `set` / `err_tag` from `literals` until the kInSet
          // probe so multi-IN filters do not spill dozens of pointers in entry.
          DerivedBinding db{};
          db.lazy_off = off;
          out.emplace(key, db);
        }
      } else {
        Val* w0 = load_in(u.i64, literals, u.I64(off));
        Val* w1 = load_in(u.i64, literals, u.I64(off + 1));
        out.emplace(key, DerivedBinding{w0, w1});
      }
    }
    return out;
  };
  const DerivedMap filter_derived =
      filter ? init_derived(*filter, filter_literals) : DerivedMap{};
  for (size_t i = 0; i < programs.size(); ++i) {
    const span<const uint8_t> needed =
        (i == 0 && restrict_proj0) ? span<const uint8_t>{active_proj0_needed}
                                   : span<const uint8_t>{};
    bindings[i].derived =
        init_derived(*programs[i], bindings[i].literals, needed);
  }
  const DerivedMap empty_derived;
  // E10: register-resident Numeric128 value (zero stack alloca, zero ptrtoint).
  struct DecReg {
    Val* i128_val{};
    Val* scale_i64{};
    optional<uint8_t> static_scale{};
    Val* i64_val{};    // non-null iff i128_val == sext(i64_val, i128)
    Val* arena_ptr{};  // optional live Numeric128* in arena (reused on escape)
  };
  struct Checked {
    SsaLane value;
    Val* failed{};
    DecReg dec{};
    optional<Proven<IntRange>> range{};
  };
  StageOptResult filter_opt;
  vector<StageOptResult> proj_opts;
  if (use_opt_facts) {
    if ((!filter || precomputed_filter_opt != nullptr) &&
        precomputed_proj_opts.size() == programs.size()) {
      if (filter) filter_opt = *precomputed_filter_opt;
      proj_opts.assign(precomputed_proj_opts.begin(),
                       precomputed_proj_opts.end());
    } else {
      AnalyzeStageFrames(filter, programs, packed, input_columns, frame_columns,
                         guards ? span<const StageInputGuards>(guards, 1)
                                : span<const StageInputGuards>{},
                         wp_all_unchecked, &filter_opt, &proj_opts);
    }
  }
  auto const_shift_width = [](const LambScalar& program,
                              const StageOptResult* opt,
                              uint32_t rhs_id) noexcept -> optional<uint64_t> {
    if (!opt) return std::nullopt;
    const auto& ri = program.code[rhs_id];
    if (ri.kind != LambScalar::Kind::kImm || ri.type != ValueType::kInt64)
      return std::nullopt;
    const int64_t v = program.imm_words[ri.lhs];
    if (v < 0 || v >= 64) return std::nullopt;
    return static_cast<uint64_t>(v);
  };
  auto evaluate = [&](const LambScalar& program, span<const InputBinding> cols,
                      Val* literals, const DerivedMap& derived,
                      span<Val* const> imm_str_globals,
                      span<const HoistedNumLit> hoisted_num_lits, Val* physical,
                      span<const Checked> cached, span<const uint8_t> hoist,
                      const SsaLane* decoded = nullptr,
                      Val* invalid_code = nullptr,
                      span<const Checked> passing = {},
                      span<const uint32_t> sources = {},
                      Val** arena_dirty = nullptr, Val** err_io = nullptr,
                      bool dense_inbounds = false, bool assume_nonnull = false,
                      const StageOptResult* opt = nullptr,
                      span<const std::pair<Val*, Val*>> blk_bm_words = {},
                      span<const uint8_t> needed = {},
                      span<const size_t> only_roots = {},
                      span<Val* const> col_rows = {}) {
    // Unified explicit-mask SSA error model: every instruction carries its own
    // catchable SQL error bit in values[id].failed (fatal/arena failures live
    // separately in runtime_failure and are never absorbed by IFERROR).
    // `uncaught_error` prevents a later arena/helper call from shadowing an
    // earlier uncaught SQL error (any op in a pure eager DAG, or an already
    // completed output root in a multi-root DAG).
    auto try_div_mod_magic =
        [&](bool is_mod, uint32_t lhs_id, uint32_t rhs_id, const SsaLane& lv,
            const SsaLane& rv, Val** err_out,
            Val** replay_out = nullptr) -> optional<SsaLane> {
      using enum LambScalar::Kind;
      using DK = LambScalar::DerivedKind;
      const auto& li = program.code[lhs_id];
      const auto& ri = program.code[rhs_id];
      if (li.type != ValueType::kInt64 || ri.type != ValueType::kInt64)
        return std::nullopt;
      Val* en = u.Or(lv.is_null, rv.is_null);
      Val* nn = u.Not(en);
      if (ri.kind == kImm) {
        const ScalarInstFacts* lf = opt != nullptr && lhs_id < opt->facts.size()
                                        ? &opt->facts[lhs_id]
                                        : nullptr;
        const bool lhs_nn = lf != nullptr &&
                            lf->range_strength != FactStrength::kNone &&
                            !lf->int_range.is_empty && lf->int_range.lo >= 0;
        const bool lhs_i32 = lf != nullptr && lf->narrow_signed_bits > 0 &&
                             lf->narrow_signed_bits <= 32 &&
                             lf->range_strength == FactStrength::kProven;
        return EmitDivModByImm(u, is_mod, program.imm_words[ri.lhs], lv, en,
                               lhs_nn, lhs_i32, err_out);
      }
      if (ri.kind == kFrameSlot) {
        const auto it =
            derived.find(LambScalar::DerivedUseKey(DK::kDivMagicI64, ri.lhs));
        if (it == derived.end()) return std::nullopt;
        const auto& dm = it->second;
        Val* prod = u.b.CreateMul(u.b.CreateSExt(lv.bits, u.i128),
                                  u.b.CreateSExt(dm.w0, u.i128));
        Val* q = u.b.CreateTrunc(u.b.CreateLShr(prod, 64), u.i64);
        q = u.Sel(dm.is_add, u.Add(q, lv.bits), q);
        q = u.Sel(dm.is_sub, u.Sub(q, lv.bits), q);
        q = u.b.CreateAShr(q, dm.shift);
        q = u.Add(q, u.LShr(q, u.I64(63)));
        q = u.Sel(dm.is_pos1, lv.bits, q);
        q = u.Sel(dm.is_neg1, u.b.CreateNeg(lv.bits), q);
        Val* neg1_ovf = u.And(dm.is_neg1, u.Eq(lv.bits, u.I64(U64(kI64Min))));
        *err_out = u.And(nn, u.Or(dm.is_zero, neg1_ovf));
        if (replay_out) *replay_out = u.And(nn, dm.is_err_replay);
        return SsaLane{is_mod ? u.Sub(lv.bits, u.Mul(q, rv.bits)) : q, en};
      }
      return std::nullopt;
    };
    const bool has_sc = program.HasShortCircuit();
    Val* uncaught_error = BFalse(u);
    const auto meta =
        has_call(&program) ? program.Analyze() : vector<LambScalar::InstMeta>{};
    vector<uint8_t> is_root;
    if (!program.outputs.empty() && has_call(&program)) {
      is_root.assign(program.code.size(), 0);
      for (const uint32_t r : program.outputs) is_root[r] = 1;
    }
    auto note_uncaught = [&](size_t id, Val* err) {
      if (!has_sc || (!is_root.empty() && is_root[id]))
        uncaught_error = u.Or(uncaught_error, err);
    };
    auto raw_literal = [&](uint32_t operand) {
      return LambScalar::IsLiteralLeaf(program.code[operand].kind) &&
             (meta.empty() || !meta[operand].NeedsSliceDesc());
    };
    Val* runtime_failure = BFalse(u);
    // Side-effect-free replay requests (e.g. deferred kDivMagicI64 err_tag)
    // still bypass IFERROR/ISERROR via `failed`, without blocking S6 post-loop
    // error sinking like fatal arena/OOM `runtime_failure` does.
    Val* pure_replay = BFalse(u);
    const auto count = hoist.empty() ? program.code.size() : hoist.size();
    // E12: count uses so single-use kConcat(kConcat(a, b), c) fuses to 1 alloc.
    vector<uint32_t> use_counts;
    vector<uint8_t> fused_inner_concat;
    if (hoist.empty()) {
      const bool has_concat =
          std::ranges::any_of(program.code, [](const auto& ins) {
            return ins.kind == LambScalar::Kind::kCallBuiltin &&
                   ins.builtin == ScalarFunctionId::kConcat && ins.arity == 2;
          });
      if (has_concat) {
        use_counts.assign(count, 0);
        if (program.outputs.empty()) {
          use_counts[count - 1] += 2;  // Implicit root cannot be skipped.
        } else {
          for (const uint32_t r : program.outputs) use_counts[r] += 2;
        }
        for (uint32_t i = 0; i < count; ++i) {
          program.ForEachOperand(i, [&](uint32_t child, LambScalar::Mask) {
            ++use_counts[child];
          });
        }
        fused_inner_concat.assign(count, 0);
        for (uint32_t i = 0; i < count; ++i) {
          const auto& outer_c = program.code[i];
          if (outer_c.kind != LambScalar::Kind::kCallBuiltin ||
              outer_c.builtin != ScalarFunctionId::kConcat ||
              outer_c.arity != 2 || fused_inner_concat[i])
            continue;
          const auto& inner_c = program.code[outer_c.lhs];
          if (inner_c.kind == LambScalar::Kind::kCallBuiltin &&
              inner_c.builtin == ScalarFunctionId::kConcat &&
              inner_c.arity == 2 && use_counts[outer_c.lhs] == 1 &&
              !fused_inner_concat[outer_c.lhs] &&
              !fused_inner_concat[outer_c.rhs] &&
              !fused_inner_concat[inner_c.lhs] &&
              !fused_inner_concat[inner_c.rhs] &&
              program.MaskOf(i) == program.MaskOf(outer_c.lhs) &&
              inner_c.type == outer_c.type &&
              program.code[outer_c.rhs].type == outer_c.type) {
            fused_inner_concat[outer_c.lhs] = 1;
          }
        }
      }
    }
    // E13: cache civil_from_days per (mask, DATE SSA ID) inside evaluate().
    CivilCache civil_cache;
    vector<Checked> values;
    values.reserve(count);
    vector<Val*> mask_vals(program.masks.empty() ? 0 : count, nullptr);
    auto mask_of = [&](size_t id) -> Val* {
      const uint32_t m = program.MaskOf(id);
      return m == LambScalar::kRootMask ? BTrue(u) : mask_vals[m - 1];
    };
    auto call_active = [&](Val* missing_arg, Val* child_failed) {
      auto* active =
          u.And(mask_of(values.size()),
                u.Not(u.Or(missing_arg, u.Or(child_failed, uncaught_error))));
      active = u.And(active, u.Not(runtime_failure));
      if (invalid_code) active = u.And(active, u.Not(invalid_code));
      return active;
    };
    auto mark_arena_dirty = [&](Val* active) {
      if (arena_dirty) *arena_dirty = u.Or(*arena_dirty, active);
    };
    auto* ptr_res_ty =
        llvm::StructType::get(*u.ctx, {u.ptr, u.i64}, /*isPacked=*/false);
    auto clamp_scale_6 = [&](Val* sc) -> Val* {
      return u.Sel(u.Ule(sc, u.I64(Numeric128::kMaxScale)), sc, u.I64(63));
    };
    auto unpack_dec_args =
        [&](const DecReg& d) -> std::tuple<Val*, Val*, Val*> {
      if (d.i128_val == nullptr) return {u.I64(0), u.I64(0), u.I64(0)};
      Val* hi = u.b.CreateTrunc(u.b.CreateLShr(d.i128_val, 64), u.i64);
      Val* lo = u.b.CreateTrunc(d.i128_val, u.i64);
      return {hi, lo, clamp_scale_6(d.scale_i64)};
    };
    auto load_num128 = [&](Val* ptr) -> pair<Val*, Val*> {
      Val* hi = u.b.CreateZExt(u.Load(u.i64, ptr), u.i128);
      Val* lo =
          u.b.CreateZExt(u.Load(u.i64, Gep(u, u.i8, ptr, u.I64(8))), u.i128);
      Val* sc = u.Z64(u.Load(u.i8, Gep(u, u.i8, ptr, u.I64(16))));
      Val* v = u.b.CreateOr(u.b.CreateShl(hi, 64), lo);
      return {v, sc};
    };
    auto unpack_ptr_dec = [&](Val* ptr_val, Val* code_val,
                              string_view tag) -> DecReg {
      Val* z128 = llvm::ConstantInt::get(u.i128, 0);
      Val* is_ok =
          u.And(u.Eq(code_val, u.I64(0)), u.b.CreateIsNotNull(ptr_val));
      BB* pre_bb = u.b.GetInsertBlock();
      BB* ok_bb = u.BB(fn, string(tag) + ".ok");
      BB* done_bb = u.BB(fn, string(tag) + ".d");
      CBr(u, is_ok, ok_bb, done_bb, u.LikelyWeights());
      SetIP(u, ok_bb);
      const auto [rv128, rsc64] = load_num128(ptr_val);
      Br(u, done_bb);
      SetIP(u, done_bb);
      Val* v_p = u.Phi2(u.i128, rv128, ok_bb, z128, pre_bb);
      Val* s_p = u.Phi2(u.i64, rsc64, ok_bb, u.I64(0), pre_bb);
      return DecReg{v_p, s_p, std::nullopt, nullptr,
                    u.Sel(is_ok, ptr_val, null_ptr)};
    };
    auto read_numeric_leaf = [&](Val* base, Val* index,
                                 Val* missing) -> pair<SsaLane, DecReg> {
      auto* active = call_active(missing, BFalse(u));
      auto* zero128 = llvm::ConstantInt::get(u.i128, 0);
      auto* cur_bb = u.b.GetInsertBlock();
      auto* ld_bb = u.BB(fn, "numeric_leaf");
      auto* ok_bb = u.BB(fn, "numeric_leaf.ok");
      auto* done_bb = u.BB(fn, "numeric_leaf.m");
      CBr(u, active, ld_bb, done_bb);
      SetIP(u, ld_bb);
      auto* callee = u.DeclareHelper("TinylambReadNumericLeaf", u.ptr,
                                     {u.ptr, u.ptr, u.i64}, numeric_ptr_mem,
                                     {1}, {0}, false, true);
      auto* num_ptr = u.b.CreateCall(callee, {arena_val, base, index});
      TagAlias(num_ptr, nullptr, all_out_md);
      auto* ok_i1 = u.b.CreateIsNotNull(num_ptr);
      CBr(u, ok_i1, ok_bb, done_bb, u.LikelyWeights());
      SetIP(u, ok_bb);
      const auto [v128, sc] = load_num128(num_ptr);
      Br(u, done_bb);
      SetIP(u, done_bb);
      auto* fail_p = u.b.CreatePHI(u.i1, 3, "nl.fail");
      fail_p->addIncoming(BFalse(u), cur_bb);
      fail_p->addIncoming(BTrue(u), ld_bb);
      fail_p->addIncoming(BFalse(u), ok_bb);
      auto* v_p = u.b.CreatePHI(u.i128, 3, "nl.v");
      v_p->addIncoming(zero128, cur_bb);
      v_p->addIncoming(zero128, ld_bb);
      v_p->addIncoming(v128, ok_bb);
      auto* sc_p = u.b.CreatePHI(u.i64, 3, "nl.sc");
      sc_p->addIncoming(u.I64(0), cur_bb);
      sc_p->addIncoming(u.I64(0), ld_bb);
      sc_p->addIncoming(sc, ok_bb);
      runtime_failure = u.Or(runtime_failure, fail_p);
      return {SsaLane{u.I64(0), u.Or(missing, fail_p), false},
              DecReg{v_p, sc_p, std::nullopt, nullptr, nullptr}};
    };
    const auto pure_no_mem = jit_detail::HelperMemoryEffects(
        llvm::ModRefInfo::NoModRef, llvm::ModRefInfo::NoModRef);
    auto get_pow10_f64 = [&](Val* exp_i64) -> Val* {
      // 10^0 .. 10^22 are all bit-exact in IEEE-754 double (5^22 < 2^53).
      static constexpr array<double, 23> kPow10F64 = {
          1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,
          1e8,  1e9,  1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
          1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
      auto* gv = fn->getParent()->getGlobalVariable("lamb.pow10.f64", true);
      if (!gv) {
        auto* init = llvm::ConstantDataArray::get(*u.ctx, kPow10F64);
        gv = new llvm::GlobalVariable(
            *fn->getParent(), init->getType(), /*isConstant=*/true,
            llvm::GlobalValue::PrivateLinkage, init, "lamb.pow10.f64");
        gv->setAlignment(llvm::Align(alignof(double)));
        gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      }
      return u.LoadAt(u.b.getDoubleTy(), gv, exp_i64);
    };
    // Exact IEEE-754 Numeric128 -> double: for |unscaled| <= 2^53 and
    // scale <= 22, both `double(unscaled)` and `10^scale` are bit-exact so a
    // single hardware `fdiv` is correctly rounded to nearest-even with zero
    // double-rounding; falls back to TinylambNumericToDouble outside that band.
    auto emit_dec_to_double = [&](const DecReg& dreg, Val* skip) -> Val* {
      Ty* f64 = u.b.getDoubleTy();
      Val* lo = dreg.i64_val != nullptr ? dreg.i64_val
                                        : u.b.CreateTrunc(dreg.i128_val, u.i64);
      Val* hi = u.b.CreateTrunc(u.b.CreateLShr(dreg.i128_val, 64), u.i64);
      Val* fits64 = dreg.i64_val != nullptr
                        ? static_cast<Val*>(BTrue(u))
                        : u.Eq(hi, u.b.CreateAShr(lo, u.I64(63)));
      constexpr uint64_t kHalf54 = uint64_t{1} << 53U;
      constexpr uint64_t kSpan54 = uint64_t{1} << 54U;
      Val* in_53 = u.Ule(u.Add(lo, u.I64(kHalf54)), u.I64(kSpan54));
      const bool static_sc = dreg.static_scale.has_value();
      Val* sc_ok =
          static_sc ? static_cast<Val*>(*dreg.static_scale <= 22U ? BTrue(u)
                                                                  : BFalse(u))
                    : u.Ule(dreg.scale_i64, u.I64(22));
      Val* fast = u.b.CreateLogicalOr(
          skip,
          u.b.CreateLogicalAnd(u.b.CreateLogicalAnd(fits64, in_53), sc_ok));
      auto call_slow = [&]() -> Val* {
        auto* callee = u.DeclareHelper(
            "TinylambNumericToDouble", f64, {u.i64, u.i64, u.i64}, pure_no_mem,
            {}, {}, /*no_sync_no_free=*/true, /*preserve_most=*/true);
        return u.b.CreateCall(callee, {hi, lo, dreg.scale_i64});
      };
      if (fast == BFalse(u)) {
        return call_slow();
      }
      BB* fast_bb = u.BB(fn, "dec2dbl.fast");
      BB* slow_bb = u.BB(fn, "dec2dbl.slow");
      BB* join_bb = u.BB(fn, "dec2dbl.j");
      CBr(u, fast, fast_bb, slow_bb, u.LikelyWeights());
      SetIP(u, fast_bb);
      Val* safe_lo = u.Sel(skip, u.I64(0), lo);
      Val* df = u.b.CreateSIToFP(safe_lo, f64);
      Val* fast_res = df;
      if (static_sc) {
        if (*dreg.static_scale > 0U && *dreg.static_scale <= 22U) {
          double p10 = 1.0;
          for (uint8_t k = 0; k < *dreg.static_scale; ++k) p10 *= 10.0;
          fast_res = u.b.CreateFDiv(df, llvm::ConstantFP::get(f64, p10));
        }
      } else {
        Val* safe_sc = u.Sel(skip, u.I64(0), dreg.scale_i64);
        Val* denom = get_pow10_f64(safe_sc);
        fast_res = u.b.CreateFDiv(df, denom);
      }
      BB* fast_end = u.b.GetInsertBlock();
      Br(u, join_bb);
      SetIP(u, slow_bb);
      Val* slow_res = call_slow();
      BB* slow_end = u.b.GetInsertBlock();
      Br(u, join_bb);
      SetIP(u, join_bb);
      return u.Phi2(f64, fast_res, fast_end, slow_res, slow_end);
    };
    auto pow10_i128 = [&](uint8_t exp) -> Val* {
      __uint128_t v = 1;
      for (uint8_t k = 0; k < exp; ++k) v *= 10;
      return llvm::ConstantInt::get(
          u.i128, llvm::APInt(128, {static_cast<uint64_t>(v),
                                    static_cast<uint64_t>(v >> 64)}));
    };
    // E10: constant 10^0..10^18 table for inline register scale alignment.
    auto get_pow10_i64 = [&](Val* exp_i64) -> Val* {
      static constexpr array<uint64_t, 19> kPow10 = [] {
        array<uint64_t, 19> t{};
        uint64_t v = 1;
        for (uint64_t& slot : t) {
          slot = v;
          v *= 10;
        }
        return t;
      }();
      auto* gv = fn->getParent()->getGlobalVariable("lamb.pow10.i64", true);
      if (!gv) {
        auto* init = llvm::ConstantDataArray::get(*u.ctx, kPow10);
        gv = new llvm::GlobalVariable(
            *fn->getParent(), init->getType(), /*isConstant=*/true,
            llvm::GlobalValue::PrivateLinkage, init, "lamb.pow10.i64");
        gv->setAlignment(llvm::Align(alignof(uint64_t)));
        gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      }
      return u.b.CreateZExt(u.LoadAt(u.i64, gv, exp_i64), u.i128);
    };
    Val* num_bound = pow10_i128(Numeric128::kMaxPrecision);
    Val* zero128 = llvm::ConstantInt::get(u.i128, 0);
    auto align_i128_pair = [&](Val* lv, Val* lsc, Val* rv,
                               Val* rsc) -> array<Val*, 4> {
      // Returns {ok_i1, aligned_l, aligned_r, common_scale_i64}.
      Val* l_ge_r = u.b.CreateICmpUGE(lsc, rsc);
      Val* common = u.Sel(l_ge_r, lsc, rsc);
      Val* diff = u.Sel(l_ge_r, u.Sub(lsc, rsc), u.Sub(rsc, lsc));
      Val* small_diff = u.Ule(diff, u.I64(18));
      auto* do_bb = u.BB(fn, "num.align");
      auto* done_bb = u.BB(fn, "num.aligned");
      auto* cur_bb = u.b.GetInsertBlock();
      CBr(u, small_diff, do_bb, done_bb);
      SetIP(u, do_bb);
      Val* fac = get_pow10_i64(diff);
      Val* target = u.Sel(l_ge_r, rv, lv);
      // `fac = 10^diff <= 10^18 < 2^63`, so any signed `i64` `target` scales
      // without overflowing `i128` (`|target| * fac < 2^123 < 2^127`).
      Val* t_ext = u.b.CreateSExt(u.b.CreateTrunc(target, u.i64), u.i128);
      Val* prod = u.b.CreateNSWMul(t_ext, fac);
      Val* ok = u.Eq(t_ext, target);
      Val* al = u.Sel(l_ge_r, lv, prod);
      Val* ar = u.Sel(l_ge_r, prod, rv);
      Br(u, done_bb);
      SetIP(u, done_bb);
      Val* ok_p = u.Phi2(u.i1, ok, do_bb, BFalse(u), cur_bb);
      Val* al_p = u.Phi2(u.i128, al, do_bb, lv, cur_bb);
      Val* ar_p = u.Phi2(u.i128, ar, do_bb, rv, cur_bb);
      return {ok_p, al_p, ar_p, common};
    };
    for (size_t id = 0; id < count; ++id) {
      if (!needed.empty() && needed[id] == 0U) {
        values.push_back({{u.I64(0), BFalse(u)}, BFalse(u)});
        continue;
      }
      if (!hoist.empty() && !hoist[id]) {
        // Preserve definition IDs. No hoisted operation can read this slot.
        values.push_back({});
        continue;
      }
      if (id < cached.size() && cached[id].failed) {
        values.push_back(cached[id]);
        note_uncaught(id, cached[id].failed);
        continue;
      }
      const auto& inst = program.code[id];
      using enum LambScalar::Kind;
      if (!fused_inner_concat.empty() && fused_inner_concat[id]) {
        values.push_back({});
        continue;
      }
      if (!sources.empty() && sources[values.size()]) {
        values.push_back(passing[sources[values.size()] - 1]);
        continue;
      }
      SsaLane value;
      Val* failed = BFalse(u);
      DecReg dec{};
      optional<Proven<IntRange>> range;
      bool date_in_range = false;
      auto apply_nullif = [&] {
        // Equality determines only nullability. Preserve the original lane,
        // including its type, decimal scale and signed zero.
        auto* equal = u.And(u.Not(value.is_null), u.Ne(value.bits, u.I64(0)));
        value = values[inst.lhs].value;
        value.is_null = u.Or(value.is_null, equal);
        dec = values[inst.lhs].dec;
      };
      const bool two_args = inst.kind == kBinary || inst.kind == kNullIf ||
                            (inst.kind == kCallBuiltin && inst.arity == 2);
      if ((two_args || inst.kind == kUnary || LambScalar::IsCast(inst.kind) ||
           inst.kind == kCallBuiltin) &&
          program.code[inst.lhs].type != ValueType::kVarChar &&
          (inst.type == ValueType::kNumeric ||
           program.code[inst.lhs].type == ValueType::kNumeric ||
           (two_args && program.code[inst.rhs].type == ValueType::kNumeric))) {
        const auto& left = values[inst.lhs];
        const auto& right = two_args ? values[inst.rhs] : left;
        auto* child_failed = u.Or(left.failed, right.failed);
        const ValueType l_ty = program.code[inst.lhs].type;
        const ValueType r_ty =
            two_args ? program.code[inst.rhs].type : ValueType::kNull;

        // E10: inline register-resident unary/cast/promote/abs numeric ops
        // (zero stack allocas, zero helper calls, zero arena allocation).
        if (inst.kind == kUnary &&
            (inst.unary == UO::kIsNull || inst.unary == UO::kIsNotNull)) {
          value = {u.Z64(inst.unary == UO::kIsNull ? left.value.is_null
                                                   : u.Not(left.value.is_null)),
                   BFalse(u), false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if (inst.kind == kUnary && inst.unary == UO::kMinus &&
            l_ty == ValueType::kNumeric && left.dec.i128_val != nullptr) {
          // |unscaled| < 10^38 guarantees exact negation with zero overflow.
          Val* neg_v = u.b.CreateNeg(left.dec.i128_val);
          dec = DecReg{neg_v, left.dec.scale_i64, left.dec.static_scale,
                       nullptr, nullptr};
          value = {u.I64(0), left.value.is_null, false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if (inst.kind == kCallBuiltin &&
            inst.builtin == ScalarFunctionId::kAbs && inst.arity == 1 &&
            l_ty == ValueType::kNumeric && left.dec.i128_val != nullptr) {
          Val* lv = left.dec.i128_val;
          Val* av =
              u.Sel(u.b.CreateICmpSLT(lv, zero128), u.b.CreateNeg(lv), lv);
          dec = DecReg{av, left.dec.scale_i64, left.dec.static_scale, nullptr,
                       nullptr};
          value = {u.I64(0), left.value.is_null, false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if (inst.kind == kPromoteNumeric && l_ty == ValueType::kInt64) {
          Val* lo = left.value.bits;
          Val* v128 = u.b.CreateSExt(lo, u.i128);
          dec = DecReg{v128, u.I64(0), uint8_t{0}, lo, nullptr};
          value = {u.I64(0), left.value.is_null, false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kCast || inst.kind == kSafeCast) &&
            inst.predicate_result && l_ty == ValueType::kNumeric &&
            left.dec.i128_val != nullptr) {
          Val* nz = u.b.CreateICmpNE(left.dec.i128_val, zero128);
          value = {u.Z64(nz), left.value.is_null, false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kCast || inst.kind == kSafeCast) &&
            inst.type == ValueType::kNumeric && l_ty == ValueType::kInt64) {
          const NumericCastSpec spec = NumericCastSpec::Decode(inst.rhs);
          const uint8_t p = spec.precision;
          const uint8_t s = spec.scale;
          const uint8_t int_digits = static_cast<uint8_t>(p - s);
          Val* x64 = left.value.bits;
          Val* x128 = u.b.CreateSExt(x64, u.i128);
          Val* valid = BTrue(u);
          if (int_digits == 0) {
            valid = u.Eq(x64, u.I64(0));
          } else if (int_digits < 20) {
            Val* mag = u.Sel(u.b.CreateICmpSLT(x128, zero128),
                             u.b.CreateNeg(x128), x128);
            valid = u.b.CreateICmpULT(mag, pow10_i128(int_digits));
          }
          Val* safe_x = u.Sel(valid, x128, zero128);
          Val* unscaled =
              s == 0 ? safe_x : u.b.CreateMul(safe_x, pow10_i128(s));
          Val* inv = u.And(u.Not(left.value.is_null), u.Not(valid));
          if (inst.kind == kSafeCast) {
            value = {u.I64(0), u.Or(left.value.is_null, inv), false};
            failed = left.failed;
          } else {
            value = {u.I64(0), left.value.is_null, false};
            failed = u.Or(left.failed, inv);
          }
          dec = DecReg{unscaled, u.I64(s), s,
                       s == 0 ? u.Sel(valid, x64, u.I64(0)) : nullptr, nullptr};
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kCast || inst.kind == kSafeCast) &&
            !inst.predicate_result && inst.type == ValueType::kDouble &&
            l_ty == ValueType::kNumeric && left.dec.i128_val != nullptr) {
          Val* d = emit_dec_to_double(left.dec,
                                      u.Or(left.value.is_null, left.failed));
          value = {u.b.CreateBitCast(d, u.i64), left.value.is_null, true};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if (inst.kind == kBinary && inst.type == ValueType::kDouble &&
            (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
             inst.op == BO::kMultiply || inst.op == BO::kDivide) &&
            ((l_ty == ValueType::kNumeric && r_ty == ValueType::kDouble &&
              left.dec.i128_val != nullptr) ||
             (l_ty == ValueType::kDouble && r_ty == ValueType::kNumeric &&
              right.dec.i128_val != nullptr))) {
          Val* en = u.Or(left.value.is_null, right.value.is_null);
          Val* skip_op = u.Or(en, child_failed);
          SsaLane dl = left.value;
          SsaLane dr = right.value;
          if (l_ty == ValueType::kNumeric) {
            Val* d = emit_dec_to_double(left.dec, skip_op);
            dl = {u.b.CreateBitCast(d, u.i64), left.value.is_null, true};
          } else {
            Val* d = emit_dec_to_double(right.dec, skip_op);
            dr = {u.b.CreateBitCast(d, u.i64), right.value.is_null, true};
          }
          Val* op_err = BFalse(u);
          value = EmitBinaryDoubleSsa(u, inst.op, dl, dr, &op_err);
          failed = u.Or(child_failed, op_err);
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kBinary || inst.kind == kNullIf) &&
            LambScalar::IsComparisonPredicate(inst.op) &&
            ((l_ty == ValueType::kNumeric && r_ty == ValueType::kDouble &&
              left.dec.i128_val != nullptr) ||
             (l_ty == ValueType::kDouble && r_ty == ValueType::kNumeric &&
              right.dec.i128_val != nullptr))) {
          const bool l_dbl = (l_ty == ValueType::kDouble);
          const DecReg& ndec = l_dbl ? right.dec : left.dec;
          Val* dv = EmitLaneToF64(u, l_dbl ? left.value : right.value);
          Val* en = u.Or(left.value.is_null, right.value.is_null);
          Val* skip_cmp = u.Or(en, child_failed);
          Val* nv = emit_dec_to_double(ndec, skip_cmp);
          Val* d_nan = u.b.CreateFCmpUNO(dv, dv);
          Val* lt = u.b.CreateFCmpOLT(nv, dv);
          Val* gt = u.b.CreateFCmpOGT(nv, dv);
          Val* need_tie = u.b.CreateLogicalAnd(
              u.Not(skip_cmp),
              u.b.CreateLogicalAnd(u.Not(d_nan), u.Not(u.Or(lt, gt))));
          Val* fast_cmp = u.Sel(lt, u.I64(U64(int64_t{-1})), u.I64(1));
          BB* pre_bb = u.b.GetInsertBlock();
          BB* tie_bb = u.BB(fn, "num.cmp.tie");
          BB* join_bb = u.BB(fn, "num.cmp.j");
          CBr(u, need_tie, tie_bb, join_bb, u.UnlikelyWeights());
          SetIP(u, tie_bb);
          Val* hi = u.b.CreateTrunc(u.b.CreateLShr(ndec.i128_val, 64), u.i64);
          Val* lo = ndec.i64_val != nullptr
                        ? ndec.i64_val
                        : u.b.CreateTrunc(ndec.i128_val, u.i64);
          auto* callee = u.DeclareHelper(
              "TinylambNumericCmpDouble", u.i64,
              {u.i64, u.i64, u.i64, u.b.getDoubleTy()}, pure_no_mem, {}, {},
              /*no_sync_no_free=*/true, /*preserve_most=*/true);
          Val* tie_cmp = u.b.CreateCall(callee, {hi, lo, ndec.scale_i64, dv});
          BB* tie_end = u.b.GetInsertBlock();
          Br(u, join_bb);
          SetIP(u, join_bb);
          Val* num_vs_d = u.Phi2(u.i64, tie_cmp, tie_end, fast_cmp, pre_bb);
          Val* cmp = l_dbl ? u.b.CreateNeg(num_vs_d) : num_vs_d;
          if (LambScalar::IsDistinct(inst.op)) {
            Val* eq = u.And(u.Not(d_nan), u.Eq(cmp, u.I64(0)));
            Val* same =
                u.Sel(en, u.And(left.value.is_null, right.value.is_null), eq);
            value = {
                u.Z64(inst.op == BO::kIsNotDistinctFrom ? same : u.Not(same)),
                BFalse(u), false};
          } else {
            const auto pred = *CmpPred(inst.op);
            Val* ord = u.b.CreateICmp(pred, cmp, u.I64(0));
            Val* res_b =
                u.Sel(d_nan,
                      inst.op == BO::kNotEquals ? static_cast<Val*>(BTrue(u))
                                                : static_cast<Val*>(BFalse(u)),
                      ord);
            value = {u.Z64(res_b), en, false};
          }
          failed = child_failed;
          if (inst.kind == kNullIf) apply_nullif();
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kCast || inst.kind == kSafeCast) &&
            inst.type == ValueType::kNumeric && l_ty == ValueType::kNumeric &&
            left.dec.i128_val != nullptr && left.dec.static_scale.has_value()) {
          const NumericCastSpec spec = NumericCastSpec::Decode(inst.rhs);
          if (*left.dec.static_scale == spec.scale) {
            Val* lv = left.dec.i128_val;
            Val* valid = BTrue(u);
            if (spec.precision < Numeric128::kMaxPrecision) {
              Val* mag =
                  u.Sel(u.b.CreateICmpSLT(lv, zero128), u.b.CreateNeg(lv), lv);
              valid = u.b.CreateICmpULT(mag, pow10_i128(spec.precision));
            }
            Val* inv = u.And(u.Not(left.value.is_null), u.Not(valid));
            if (inst.kind == kSafeCast) {
              value = {u.I64(0), u.Or(left.value.is_null, inv), false};
              failed = left.failed;
            } else {
              value = {u.I64(0), left.value.is_null, false};
              failed = u.Or(left.failed, inv);
            }
            dec = DecReg{lv, left.dec.scale_i64, left.dec.static_scale,
                         left.dec.i64_val, left.dec.arena_ptr};
            note_uncaught(id, failed);
            values.push_back({value, failed, dec});
            continue;
          }
        }

        // Lift non-predicate INT64 operand to scale-0 DecReg for mixed
        // NUMERIC <-> INT64 comparisons and arithmetic.
        auto as_dec_reg = [&](size_t op_id,
                              const Checked& ch) -> optional<DecReg> {
          const auto& op_inst = program.code[op_id];
          if (op_inst.type == ValueType::kNumeric) {
            if (ch.dec.i128_val != nullptr) return ch.dec;
            return std::nullopt;
          }
          if (op_inst.type == ValueType::kInt64 &&
              !LambScalar::Predicate(op_inst)) {
            return DecReg{u.b.CreateSExt(ch.value.bits, u.i128), u.I64(0),
                          uint8_t{0}, ch.value.bits, nullptr};
          }
          return std::nullopt;
        };
        const bool is_num_bin = (inst.kind == kBinary || inst.kind == kNullIf);
        const bool is_num_cmp =
            is_num_bin && LambScalar::IsComparisonPredicate(inst.op);
        const bool is_num_arith =
            inst.kind == kBinary && inst.type == ValueType::kNumeric &&
            (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
             inst.op == BO::kMultiply);
        optional<DecReg> ldec = (is_num_cmp || is_num_arith)
                                    ? as_dec_reg(inst.lhs, left)
                                    : std::nullopt;
        optional<DecReg> rdec = (is_num_cmp || is_num_arith)
                                    ? as_dec_reg(inst.rhs, right)
                                    : std::nullopt;
        if (ldec.has_value() && rdec.has_value()) {
          auto* missing_lr = u.Or(left.value.is_null, right.value.is_null);
          // Subcase 1: both operands have compile-time known static_scale.
          if (ldec->static_scale.has_value() &&
              rdec->static_scale.has_value()) {
            const uint8_t lsc = *ldec->static_scale;
            const uint8_t rsc = *rdec->static_scale;
            const uint8_t common_sc = std::max(lsc, rsc);
            const uint8_t diff = lsc >= rsc ? static_cast<uint8_t>(lsc - rsc)
                                            : static_cast<uint8_t>(rsc - lsc);
            const bool small_fits_i64 =
                diff == 0 || (lsc < rsc ? ldec->i64_val != nullptr
                                        : rdec->i64_val != nullptr);
            if (is_num_cmp && (diff == 0 || (diff <= 18 && small_fits_i64))) {
              const BO cmp_op =
                  LambScalar::IsDistinct(inst.op) ? BO::kEquals : inst.op;
              Val* c_i1 = nullptr;
              if (diff == 0 && ldec->i64_val && rdec->i64_val) {
                c_i1 = u.b.CreateICmp(*CmpPred(cmp_op), ldec->i64_val,
                                      rdec->i64_val);
              } else {
                Val* al = lsc < rsc
                              ? u.b.CreateMul(ldec->i128_val, pow10_i128(diff))
                              : ldec->i128_val;
                Val* ar = rsc < lsc
                              ? u.b.CreateMul(rdec->i128_val, pow10_i128(diff))
                              : rdec->i128_val;
                c_i1 = u.b.CreateICmp(*CmpPred(cmp_op), al, ar);
              }
              failed = child_failed;
              if (LambScalar::IsDistinct(inst.op)) {
                value =
                    EmitDistinctSsa(u, inst.op, left.value, right.value, c_i1);
              } else {
                value = {u.Z64(c_i1), missing_lr, false};
              }
              if (inst.kind == kNullIf) apply_nullif();
              note_uncaught(id, failed);
              values.push_back({value, failed, dec});
              continue;
            }
            if (is_num_arith &&
                (inst.op == BO::kAdd || inst.op == BO::kSubtract) &&
                ldec->i64_val != nullptr && rdec->i64_val != nullptr &&
                lsc <= Numeric128::kMaxNumericScale &&
                rsc <= Numeric128::kMaxNumericScale) {
              // |x|,|y| <= 2^63 and diff <= 9 => |al +- ar| <= 1.85e28 < 10^38.
              Val* al = lsc < rsc
                            ? u.b.CreateMul(ldec->i128_val, pow10_i128(diff))
                            : ldec->i128_val;
              Val* ar = rsc < lsc
                            ? u.b.CreateMul(rdec->i128_val, pow10_i128(diff))
                            : rdec->i128_val;
              Val* sum = inst.op == BO::kAdd ? u.b.CreateAdd(al, ar)
                                             : u.b.CreateSub(al, ar);
              dec = DecReg{sum, u.I64(common_sc), common_sc, nullptr, nullptr};
              value = {u.I64(0), missing_lr, false};
              failed = child_failed;
              note_uncaught(id, failed);
              values.push_back({value, failed, dec});
              continue;
            }
            if (is_num_arith && inst.op == BO::kMultiply &&
                ldec->i64_val != nullptr && rdec->i64_val != nullptr &&
                static_cast<unsigned>(lsc) + rsc <= Numeric128::kMaxScale) {
              // |x|*|y| <= 2^126 ~= 8.507e37 < 10^38; sum_sc <= 38 exact.
              const auto sum_sc = static_cast<uint8_t>(lsc + rsc);
              Val* prod = u.b.CreateMul(ldec->i128_val, rdec->i128_val);
              dec = DecReg{prod, u.I64(sum_sc), sum_sc, nullptr, nullptr};
              value = {u.I64(0), missing_lr, false};
              failed = child_failed;
              note_uncaught(id, failed);
              values.push_back({value, failed, dec});
              continue;
            }
          }

          // Subcase 2: register-resident fast path with cold helper fallback
          // (no stack allocas on the fast path; NULL lanes skip both paths).
          auto* active = call_active(missing_lr, child_failed);
          auto* skip_bb = u.b.GetInsertBlock();
          auto* fast_bb = u.BB(fn, "num.fast");
          auto* fb_bb = u.BB(fn, "num.fb");
          auto* join_bb = u.BB(fn, "num.join");
          CBr(u, active, fast_bb, join_bb);

          SetIP(u, fast_bb);
          Val* lv = ldec->i128_val;
          Val* lsc = ldec->scale_i64;
          Val* rv = rdec->i128_val;
          Val* rsc = rdec->scale_i64;
          Val* fast_ok = BFalse(u);
          Val* fast_bits = u.I64(0);
          Val* fast_v128 = zero128;
          Val* fast_sc = u.I64(0);
          auto align_regs = [&]() -> array<Val*, 4> {
            if (ldec->static_scale.has_value() &&
                rdec->static_scale.has_value()) {
              const uint8_t ls = *ldec->static_scale;
              const uint8_t rs = *rdec->static_scale;
              const uint8_t cs = std::max(ls, rs);
              const uint8_t d = ls >= rs ? static_cast<uint8_t>(ls - rs)
                                         : static_cast<uint8_t>(rs - ls);
              if (d == 0) return {BTrue(u), lv, rv, u.I64(cs)};
              if (d <= 18) {
                const bool l_small = ls < rs;
                Val* target = l_small ? lv : rv;
                Val* t_ext =
                    u.b.CreateSExt(u.b.CreateTrunc(target, u.i64), u.i128);
                Val* prod = u.b.CreateNSWMul(t_ext, pow10_i128(d));
                return {u.Eq(t_ext, target), l_small ? prod : lv,
                        l_small ? rv : prod, u.I64(cs)};
              }
              return {BFalse(u), lv, rv, u.I64(cs)};
            }
            return align_i128_pair(lv, lsc, rv, rsc);
          };
          if (is_num_cmp) {
            const auto [al_ok, al, ar, _] = align_regs();
            const BO cmp_op =
                LambScalar::IsDistinct(inst.op) ? BO::kEquals : inst.op;
            fast_ok = al_ok;
            fast_bits = u.Z64(u.b.CreateICmp(*CmpPred(cmp_op), al, ar));
          } else if (inst.op == BO::kAdd || inst.op == BO::kSubtract) {
            const auto [al_ok, al, ar, common] = align_regs();
            auto* ovf_call = u.b.CreateCall(
                u.Intrinsic(inst.op == BO::kAdd ? Intr::sadd_with_overflow
                                                : Intr::ssub_with_overflow,
                            {u.i128}),
                {al, ar});
            Val* sum = u.b.CreateExtractValue(ovf_call, 0);
            Val* ovf = u.b.CreateExtractValue(ovf_call, 1);
            Val* mag =
                u.Sel(u.b.CreateICmpSLT(sum, zero128), u.b.CreateNeg(sum), sum);
            fast_ok = u.And(
                al_ok, u.And(u.Not(ovf), u.b.CreateICmpULT(mag, num_bound)));
            fast_v128 = sum;
            fast_sc = common;
          } else {
            // kMultiply: when both operands fit in signed `i64` and `sum_sc <=
            // 38`, `|lv| * |rv| <= 2^126 < 10^38 < 2^127` cannot overflow
            // `Numeric128` or `i128` (single `imulq` instead of 12-GPR
            // 128x128->256 `smul.with.overflow.i128`). Wider operands or
            // `sum_sc > 38` fall back to `TinylambNumericOpRegsArith`.
            Val* sum_sc = u.Add(lsc, rsc);
            Val* sc_ok = u.Ule(sum_sc, u.I64(Numeric128::kMaxScale));
            Val* l64 = u.b.CreateTrunc(lv, u.i64);
            Val* r64 = u.b.CreateTrunc(rv, u.i64);
            Val* l_ext = u.b.CreateSExt(l64, u.i128);
            Val* r_ext = u.b.CreateSExt(r64, u.i128);
            Val* fits64 = u.And(u.Eq(l_ext, lv), u.Eq(r_ext, rv));
            fast_ok = u.And(sc_ok, fits64);
            fast_v128 = u.b.CreateNSWMul(l_ext, r_ext);
            fast_sc = sum_sc;
          }
          BB* fast_end = u.b.GetInsertBlock();
          CBr(u, fast_ok, join_bb, fb_bb, u.LikelyWeights());

          SetIP(u, fb_bb);
          const auto [l_hi, l_lo, l_sc6] = unpack_dec_args(*ldec);
          const auto [r_hi, r_lo, r_sc6] = unpack_dec_args(*rdec);
          const BO fb_op = (is_num_cmp && LambScalar::IsDistinct(inst.op))
                               ? BO::kEquals
                               : inst.op;
          const auto opcode = static_cast<uint32_t>(fb_op);
          const auto kind = inst.kind == kNullIf ? kBinary : inst.kind;
          const auto tags = static_cast<uint32_t>(kind) | (opcode << 8);
          const auto signature =
              FixedSignature(
                  ValueType::kNumeric, ValueType::kNumeric,
                  inst.kind == kNullIf ? ValueType::kInt64 : inst.type) |
              (inst.predicate_result ? kPredicateCast : 0U);
          // fb_bb is reached only when `active` holds (both operands non-NULL).
          const uint64_t base_meta =
              uint64_t{tags & 0xffffu} | (uint64_t{signature} << 32);
          Val* reg_meta = u.Or(u.I64(base_meta), u.Or(u.Shl(l_sc6, u.I64(16)),
                                                      u.Shl(r_sc6, u.I64(26))));
          Val* fb_bits = u.I64(0);
          Val* fb_code = u.I64(0);
          Val* fb_v128 = zero128;
          Val* fb_sc = u.I64(0);
          if (is_num_arith) {
            auto* callee =
                u.DeclareHelper("TinylambNumericOpRegsArith", ptr_res_ty,
                                {u.i64, u.i64, u.i64, u.i64, u.i64, u.ptr},
                                arena_alloc_mem, {}, {5}, false, true);
            auto* call = u.b.CreateCall(
                callee, {reg_meta, l_hi, l_lo, r_hi, r_lo, arena_val});
            call->addFnAttr(llvm::Attribute::Cold);
            TagAlias(call, nullptr, all_out_md);
            Val* fb_ptr = u.b.CreateExtractValue(call, 0);
            fb_code = u.b.CreateExtractValue(call, 1);
            const DecReg fb_dec = unpack_ptr_dec(fb_ptr, fb_code, "num.fb");
            fb_v128 = fb_dec.i128_val;
            fb_sc = fb_dec.scale_i64;
          } else {
            auto* callee =
                u.DeclareHelper("TinylambNumericOpRegs", word_res_ty,
                                {u.i64, u.i64, u.i64, u.i64, u.i64, u.ptr},
                                numeric_ptr_mem, {}, {5}, false, true);
            auto* call = u.b.CreateCall(
                callee, {reg_meta, l_hi, l_lo, r_hi, r_lo, arena_val});
            call->addFnAttr(llvm::Attribute::Cold);
            TagAlias(call, nullptr, all_out_md);
            fb_bits = u.b.CreateExtractValue(call, 0);
            fb_code = u.b.CreateExtractValue(call, 1);
          }
          BB* fb_end = u.b.GetInsertBlock();
          Br(u, join_bb);

          SetIP(u, join_bb);
          auto* b_phi = u.b.CreatePHI(u.i64, 3, "num.bits");
          auto* c_phi = u.b.CreatePHI(u.i64, 3, "num.code");
          b_phi->addIncoming(u.I64(0), skip_bb);
          c_phi->addIncoming(u.I64(3), skip_bb);
          b_phi->addIncoming(fast_bits, fast_end);
          c_phi->addIncoming(u.I64(0), fast_end);
          b_phi->addIncoming(fb_bits, fb_end);
          c_phi->addIncoming(fb_code, fb_end);
          if (is_num_arith) {
            auto* dirty_phi = u.b.CreatePHI(u.i1, 3, "num.dirty");
            dirty_phi->addIncoming(BFalse(u), skip_bb);
            dirty_phi->addIncoming(BFalse(u), fast_end);
            dirty_phi->addIncoming(BTrue(u), fb_end);
            auto* v_phi = u.b.CreatePHI(u.i128, 3, "num.v");
            auto* s_phi = u.b.CreatePHI(u.i64, 3, "num.sc");
            v_phi->addIncoming(zero128, skip_bb);
            s_phi->addIncoming(u.I64(0), skip_bb);
            v_phi->addIncoming(fast_v128, fast_end);
            s_phi->addIncoming(fast_sc, fast_end);
            v_phi->addIncoming(fb_v128, fb_end);
            s_phi->addIncoming(fb_sc, fb_end);
            mark_arena_dirty(dirty_phi);
            dec = DecReg{v_phi, s_phi, std::nullopt, nullptr, nullptr};
          }

          runtime_failure = u.Or(runtime_failure, u.Eq(c_phi, u.I64(2)));
          failed = u.Or(child_failed, u.Eq(c_phi, u.I64(1)));
          value = {b_phi, u.Eq(c_phi, u.I64(3)), false};
          if (is_num_cmp && LambScalar::IsDistinct(inst.op)) {
            value = EmitDistinctSsa(u, inst.op, left.value, right.value,
                                    u.Eq(b_phi, u.I64(1)));
          }
          if (inst.kind == kNullIf) apply_nullif();
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        const auto opcode =
            LambScalar::IsCast(inst.kind) ? inst.rhs
            : inst.kind == kCallBuiltin   ? static_cast<uint32_t>(inst.builtin)
            : inst.kind == kUnary         ? static_cast<uint32_t>(inst.unary)
                                          : static_cast<uint32_t>(inst.op);
        const auto kind = inst.kind == kNullIf ? kBinary : inst.kind;
        const auto tags = static_cast<uint32_t>(kind) | (opcode << 8);
        const auto signature =
            FixedSignature(
                l_ty, two_args ? r_ty : ValueType::kNull,
                inst.kind == kNullIf ? ValueType::kInt64 : inst.type) |
            (inst.predicate_result ? kPredicateCast : 0U);
        const bool allocates_numeric =
            inst.kind != kNullIf && inst.type == ValueType::kNumeric;
        auto* active = call_active(BFalse(u), child_failed);
        if (allocates_numeric) mark_arena_dirty(active);
        Val* l_hi = u.I64(0);
        Val* l_lo = left.value.bits;
        Val* l_sc6 = u.I64(0);
        if (l_ty == ValueType::kNumeric) {
          std::tie(l_hi, l_lo, l_sc6) = unpack_dec_args(left.dec);
        }
        Val* r_hi = u.I64(0);
        Val* r_lo = two_args ? right.value.bits : u.I64(0);
        Val* r_sc6 = u.I64(0);
        if (two_args && r_ty == ValueType::kNumeric) {
          std::tie(r_hi, r_lo, r_sc6) = unpack_dec_args(right.dec);
        }
        const uint64_t base_meta =
            uint64_t{tags & 0xffffu} | (uint64_t{signature} << 32);
        Val* reg_meta = u.Or(
            u.I64(base_meta),
            u.Or(u.Shl(l_sc6, u.I64(16)),
                 u.Or(u.Shl(r_sc6, u.I64(26)),
                      u.Or(u.Shl(u.Z64(left.value.is_null), u.I64(24)),
                           u.Shl(u.Z64(right.value.is_null), u.I64(25))))));
        Val* code = nullptr;
        if (allocates_numeric) {
          auto* res = u.IfElse(
              active, "numeric_op",
              [&]() -> Val* {
                auto* callee =
                    u.DeclareHelper("TinylambNumericOpRegsArith", ptr_res_ty,
                                    {u.i64, u.i64, u.i64, u.i64, u.i64, u.ptr},
                                    arena_alloc_mem, {}, {5}, false, true);
                auto* call = u.b.CreateCall(
                    callee, {reg_meta, l_hi, l_lo, r_hi, r_lo, arena_val});
                TagAlias(call, nullptr, all_out_md);
                return call;
              },
              [&] { return ptr_res_const(3); });
          Val* ptr_val = u.b.CreateExtractValue(res, 0);
          code = u.b.CreateExtractValue(res, 1);
          dec = unpack_ptr_dec(ptr_val, code, "numop");
          value = {u.I64(0), u.Eq(code, u.I64(3)), false};
        } else {
          auto* res = u.IfElse(
              active, "numeric_op",
              [&]() -> Val* {
                auto* callee =
                    u.DeclareHelper("TinylambNumericOpRegs", word_res_ty,
                                    {u.i64, u.i64, u.i64, u.i64, u.i64, u.ptr},
                                    numeric_ptr_mem, {}, {5}, false, true);
                auto* call = u.b.CreateCall(
                    callee, {reg_meta, l_hi, l_lo, r_hi, r_lo, arena_val});
                TagAlias(call, nullptr, all_out_md);
                return call;
              },
              [&] { return word_res_const(3); });
          code = u.b.CreateExtractValue(res, 1);
          value = {u.b.CreateExtractValue(res, 0), u.Eq(code, u.I64(3)),
                   inst.type == ValueType::kDouble};
        }
        runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
        failed = u.Or(child_failed, u.Eq(code, u.I64(1)));
        if (inst.kind == kNullIf) apply_nullif();
        note_uncaught(id, failed);
        values.push_back({value, failed, dec});
        continue;
      }
      switch (inst.kind) {
        case kInput: {
          if (decoded) {
            value = decoded[input_columns[inst.lhs]];
            break;
          }
          const auto& in_col = cols[inst.lhs];
          Val* data = in_col.data;
          Val* bitmap = in_col.bitmap;
          if (data == nullptr && in_col.inputs_base != nullptr) {
            const uint64_t base_slot = uint64_t{in_col.col_idx} * 2;
            data = load_in(u.ptr, in_col.inputs_base, u.I64(base_slot));
            if (!assume_nonnull) {
              bitmap = load_in(u.ptr, in_col.inputs_base, u.I64(base_slot + 1));
            }
          }
          Val* hoisted_bm_word = nullptr;
          if (!assume_nonnull && !blk_bm_words.empty()) {
            for (const auto& [bm, word] : blk_bm_words) {
              if (bm == bitmap) {
                hoisted_bm_word = word;
                break;
              }
            }
          }
          Val* in_row = (!col_rows.empty() && inst.lhs < col_rows.size() &&
                         col_rows[inst.lhs] != nullptr)
                            ? col_rows[inst.lhs]
                            : physical;
          Val* missing =
              assume_nonnull
                  ? static_cast<Val*>(BFalse(u))
                  : (hoisted_bm_word != nullptr
                         ? u.b.CreateTrunc(
                               u.b.CreateLShr(hoisted_bm_word,
                                              u.b.CreateAnd(in_row, u.I64(63))),
                               u.i1)
                         : u.IfElse(
                               u.b.CreateIsNull(bitmap), "nulls",
                               [&] { return BFalse(u); },
                               [&] {
                                 return IsNull(bitmap, in_row, in_scope_md,
                                               all_out_md, dense_inbounds);
                               }));
          if (inst.type == ValueType::kNumeric) {
            const auto& col = cols[inst.lhs];
            if (col.decimal.layout == DecimalLayout::kNone) {
              auto [lane, dreg] = read_numeric_leaf(data, in_row, missing);
              value = lane;
              dec = dreg;
            } else if (col.decimal.layout == DecimalLayout::kDec64) {
              Val* lo = nullptr;
              if (assume_nonnull) {
                lo = load_in(u.i64, data, in_row, dense_inbounds);
              } else {
                auto* active = call_active(missing, BFalse(u));
                lo = u.IfElse(
                    active, "dec64.ld",
                    [&]() -> Val* {
                      return load_in(u.i64, data, in_row, dense_inbounds);
                    },
                    [&] { return u.I64(0); });
              }
              dec = DecReg{u.b.CreateSExt(lo, u.i128), u.I64(col.decimal.scale),
                           col.decimal.scale, lo, nullptr};
              value = {u.I64(0), missing, false};
            } else {
              // Decimal128Bits is {lo @0, hi @8}; load straight to i128.
              Val* v128 = nullptr;
              if (assume_nonnull) {
                Val* base_idx = u.Shl(in_row, u.I64(1));
                Val* lo = load_in(u.i64, data, base_idx, dense_inbounds);
                Val* hi = load_in(u.i64, data, u.Or(base_idx, u.I64(1)),
                                  dense_inbounds);
                v128 =
                    u.b.CreateOr(u.b.CreateShl(u.b.CreateZExt(hi, u.i128), 64),
                                 u.b.CreateZExt(lo, u.i128));
              } else {
                auto* active = call_active(missing, BFalse(u));
                v128 = u.IfElse(
                    active, "dec128.ld",
                    [&]() -> Val* {
                      Val* base_idx = u.Shl(in_row, u.I64(1));
                      Val* lo = load_in(u.i64, data, base_idx, dense_inbounds);
                      Val* hi = load_in(u.i64, data, u.Or(base_idx, u.I64(1)),
                                        dense_inbounds);
                      return u.b.CreateOr(
                          u.b.CreateShl(u.b.CreateZExt(hi, u.i128), 64),
                          u.b.CreateZExt(lo, u.i128));
                    },
                    [&] { return zero128; });
              }
              dec = DecReg{v128, u.I64(col.decimal.scale), col.decimal.scale,
                           nullptr, nullptr};
              value = {u.I64(0), missing, false};
            }
            break;
          }
          if (LambScalar::SliceInput(inst.type)) {
            // Never load a slice payload
            // before resolving the input NULL and control-flow masks.
            static_assert(sizeof(StringSlice) == 16 &&
                          offsetof(StringSlice, length) == 0);
            value = {
                Gep(u, u.i8, data, u.Mul(in_row, u.I64(sizeof(StringSlice)))),
                missing};
            break;
          }
          if (assume_nonnull && inst.type == ValueType::kDouble &&
              use_opt_facts && opt && id < opt->facts.size() &&
              opt->facts[id].range_strength != FactStrength::kNone &&
              opt->facts[id].double_range.IsFiniteNoNan() &&
              IsFpRoleInput(program, id)) {
            auto* ld = load_in(u.b.getDoubleTy(), data, in_row, dense_inbounds);
            jit_detail::SetNoFpClassNanInfMetadata(ld);
            value = {u.b.CreateBitCast(ld, u.i64), missing, true};
          } else {
            value = {load_in(u.i64, data, in_row, dense_inbounds), missing,
                     inst.type == ValueType::kDouble};
          }
          break;
        }
        case kFrameSlot:
        case kImm: {
          const bool is_imm = inst.kind == kImm;
          if (inst.type == ValueType::kNumeric) {
            if (is_imm) {
              const auto hi =
                  std::bit_cast<uint64_t>(program.imm_words[inst.lhs]);
              const auto lo =
                  std::bit_cast<uint64_t>(program.imm_words[inst.lhs + 1]);
              const auto sc =
                  static_cast<uint8_t>(program.imm_words[inst.lhs + 2]);
              Val* v128 =
                  llvm::ConstantInt::get(u.i128, llvm::APInt(128, {lo, hi}));
              const bool fits64 =
                  static_cast<int64_t>(hi) ==
                  (static_cast<int64_t>(lo) < 0 ? int64_t{-1} : int64_t{0});
              dec = DecReg{v128, u.I64(sc), sc, fits64 ? u.I64(lo) : nullptr,
                           nullptr};
              value = {u.I64(0), BFalse(u), false};
              break;
            }
            auto* active = call_active(BFalse(u), BFalse(u));
            Val* v128 = zero128;
            Val* sc = u.I64(0);
            Val* bad_active = BFalse(u);
            if (id < hoisted_num_lits.size() &&
                hoisted_num_lits[id].i128_val != nullptr) {
              v128 = hoisted_num_lits[id].i128_val;
              sc = hoisted_num_lits[id].scale_i64;
              bad_active = u.And(active, hoisted_num_lits[id].bad_scale);
            } else {
              auto* cur_bb = u.b.GetInsertBlock();
              auto* ld_bb = u.BB(fn, "numeric_lit");
              auto* done_bb = u.BB(fn, "numeric_lit.m");
              CBr(u, active, ld_bb, done_bb);
              SetIP(u, ld_bb);
              auto* offset = load_in(u.i64, literals, u.I64(inst.lhs));
              auto* body = Gep(u, u.i64, literals, offset);
              auto* hi = load_in(u.i64, body, u.I64(0));
              auto* lo = load_in(u.i64, body, u.I64(1));
              auto* sc_ld = load_in(u.i64, body, u.I64(2));
              Val* v_ld =
                  u.b.CreateOr(u.b.CreateShl(u.b.CreateZExt(hi, u.i128), 64),
                               u.b.CreateZExt(lo, u.i128));
              Val* bad_ld = u.Ult(u.I64(Numeric128::kMaxScale), sc_ld);
              Br(u, done_bb);
              SetIP(u, done_bb);
              v128 = u.Phi2(u.i128, v_ld, ld_bb, zero128, cur_bb);
              sc = u.Phi2(u.i64, sc_ld, ld_bb, u.I64(0), cur_bb);
              bad_active = u.Phi2(u.i1, bad_ld, ld_bb, BFalse(u), cur_bb);
            }
            // Record kCorrupt on arena only when a bad-scale slot is active.
            auto* bad_bb = u.BB(fn, "numeric_lit.bad");
            auto* cont_bb = u.BB(fn, "numeric_lit.ok");
            CBr(u, bad_active, bad_bb, cont_bb, u.UnlikelyWeights());
            SetIP(u, bad_bb);
            (void)call_store_numeric_parts(u.I64(0), u.I64(0), u.I64(0xFF));
            Br(u, cont_bb);
            SetIP(u, cont_bb);
            runtime_failure = u.Or(runtime_failure, bad_active);
            dec = DecReg{v128, sc, std::nullopt, nullptr, nullptr};
            value = {u.I64(0), bad_active, false};
            break;
          }
          if (LambScalar::SliceInput(inst.type)) {
            Val* body = is_imm ? imm_str_globals[id]
                               : Gep(u, u.i64, literals,
                                     load_in(u.i64, literals, u.I64(inst.lhs)));
            value = {body, BFalse(u)};
            if (!meta.empty() && meta[id].NeedsSliceDesc()) {
              auto* active = call_active(value.is_null, failed);
              mark_arena_dirty(active);
              auto* slice = u.IfElse(
                  active, "literal_slice",
                  [&]() -> Val* {
                    // Borrow stores a pointer into `data` for non-inline text,
                    // so arg 1 must NOT be marked nocapture.
                    auto* callee = u.DeclareHelper(
                        "TinylambLiteralSlice", u.ptr, {u.ptr, u.ptr},
                        arena_alloc_mem, {1}, {0}, false, true);
                    auto* call =
                        u.b.CreateCall(callee, {arena_val, value.bits});
                    TagAlias(call, nullptr, all_out_md);
                    return call;
                  },
                  [&] { return null_ptr; });
              auto* absent = u.b.CreateIsNull(slice);
              runtime_failure = u.Or(runtime_failure, u.And(active, absent));
              value = {slice, absent};
            }
            break;
          }
          Val* bits = is_imm ? static_cast<Val*>(u.I64(std::bit_cast<uint64_t>(
                                   program.imm_words[inst.lhs])))
                             : load_in(u.i64, literals, u.I64(inst.lhs));
          value = {bits, BFalse(u), inst.type == ValueType::kDouble};
          break;
        }
        case kNull:
          value = {LambScalar::SliceInput(inst.type)
                       ? llvm::Constant::getNullValue(u.ptr)
                       : u.I64(0),
                   BTrue(u), inst.type == ValueType::kDouble};
          if (inst.type == ValueType::kNumeric) {
            dec = DecReg{zero128, u.I64(0), uint8_t{0}, u.I64(0), nullptr};
          }
          break;
        case kPromoteNumeric:
        case kCast:
        case kSafeCast: {
          const auto& child = values[inst.lhs];
          const auto& arg = child.value;
          failed = child.failed;
          const auto& source = program.code[inst.lhs];
          if (source.type == ValueType::kVarChar) {
            const bool allocates_numeric = inst.type == ValueType::kNumeric;
            auto* active = call_active(arg.is_null, failed);
            const uint32_t target_word =
                static_cast<uint32_t>(inst.type) | (inst.rhs << 8) |
                (inst.predicate_result ? kPredicateCast : 0U);
            Val* code = nullptr;
            if (allocates_numeric) {
              mark_arena_dirty(active);
              auto* res = u.IfElse(
                  active, "cast_text_num",
                  [&]() -> Val* {
                    auto* callee = u.DeclareHelper(
                        "TinylambCastScalarTextNumeric", ptr_res_ty,
                        {u.ptr, u.i32, u.i32, u.ptr}, arena_alloc_errno_mem,
                        {0}, {0, 3}, false, true);
                    auto* call = u.b.CreateCall(
                        callee, {arg.bits, u.I32(raw_literal(inst.lhs)),
                                 u.I32(target_word), arena_val});
                    TagAlias(call, nullptr, all_out_md);
                    return call;
                  },
                  [&] { return ptr_res_const(0); });
              Val* ptr_val = u.b.CreateExtractValue(res, 0);
              code = u.b.CreateExtractValue(res, 1);
              dec = unpack_ptr_dec(ptr_val, code, "castnum");
              value = {u.I64(0), u.Or(arg.is_null, u.Eq(code, u.I64(3))),
                       false};
            } else {
              auto* res = u.IfElse(
                  active, "cast_text",
                  [&]() -> Val* {
                    auto* callee = u.DeclareHelper(
                        "TinylambCastScalarText", word_res_ty,
                        {u.ptr, u.i32, u.i32, u.ptr}, write_arg_read_other_mem,
                        {0}, {0, 3}, false, true);
                    auto* call = u.b.CreateCall(
                        callee, {arg.bits, u.I32(raw_literal(inst.lhs)),
                                 u.I32(target_word), arena_val});
                    call->setMemoryEffects(write_arg_read_other_mem);
                    TagAlias(call, nullptr, all_out_md);
                    return call;
                  },
                  [&] { return word_res_const(0); });
              code = u.b.CreateExtractValue(res, 1);
              value = {u.b.CreateExtractValue(res, 0),
                       u.Or(arg.is_null, u.Eq(code, u.I64(3))),
                       inst.type == ValueType::kDouble};
            }
            runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
            auto* invalid = u.Eq(code, u.I64(1));
            if (inst.kind == kSafeCast)
              value.is_null = u.Or(value.is_null, invalid);
            else
              failed = u.Or(failed, invalid);
            break;
          }
          Val* cast_err = BFalse(u);
          const ScalarInstFacts* sf =
              opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
          date_in_range = inst.type == ValueType::kDate && sf != nullptr &&
                          sf->unchecked != FactStrength::kNone;
          value =
              EmitFixedCastSsa(u, inst, source, arg, date_in_range, &cast_err);
          failed = u.Or(failed, cast_err);
          break;
        }
        case kCallBuiltin: {
          const auto& arg = values[inst.lhs];
          if (IsIntegerDatePart(inst.builtin)) {
            const ScalarInstFacts* sf =
                opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
            value = EmitDatePartSsa(
                u, inst.builtin,
                program.code[inst.lhs].type == ValueType::kTime, arg.value,
                sf != nullptr && sf->unchecked != FactStrength::kNone,
                (uint64_t{program.MaskOf(id)} << 32U) | inst.lhs, civil_cache,
                &failed);
            failed = u.Or(arg.failed, failed);
            break;
          }
          if (inst.builtin == ScalarFunctionId::kUnixDate &&
              program.code[inst.lhs].type == ValueType::kDate) {
            value = {arg.value.bits, arg.value.is_null, false};
            failed = arg.failed;
            break;
          }
          if (inst.builtin == ScalarFunctionId::kDateFromUnixDate &&
              program.code[inst.lhs].type == ValueType::kInt64) {
            Val* nn = u.Not(arg.value.is_null);
            Val* oob = u.Or(u.Slt(arg.value.bits, u.I64(U64(kDateMinDays))),
                            u.Sgt(arg.value.bits, u.I64(U64(kDateMaxDays))));
            Val* safe =
                u.Sel(u.Or(arg.value.is_null, oob), u.I64(0), arg.value.bits);
            value = {safe, arg.value.is_null, false};
            failed = u.Or(arg.failed, u.And(nn, oob));
            break;
          }
          const uint32_t arg1_id =
              inst.arity >= 2 ? program.CallArg(id, 1) : 0U;
          const uint32_t arg2_id =
              inst.arity == 3 ? program.CallArg(id, 2) : 0U;
          // E12: fuse single-use CONCAT(CONCAT(a, b), c) into TinylambConcat3.
          if (!fused_inner_concat.empty() &&
              inst.builtin == ScalarFunctionId::kConcat && inst.arity == 2 &&
              fused_inner_concat[inst.lhs]) {
            const auto& inner_c = program.code[inst.lhs];
            const auto& a = values[inner_c.lhs];
            const auto& b = values[inner_c.rhs];
            const auto& c = values[arg1_id];
            auto* miss3 =
                u.Or(a.value.is_null, u.Or(b.value.is_null, c.value.is_null));
            auto* fail3 = u.Or(a.failed, u.Or(b.failed, c.failed));
            auto* act3 = call_active(miss3, fail3);
            mark_arena_dirty(act3);
            const unsigned flags3 = (raw_literal(inner_c.lhs) ? 1U : 0U) |
                                    (raw_literal(inner_c.rhs) ? 2U : 0U) |
                                    (raw_literal(arg1_id) ? 4U : 0U);
            auto* res3 = u.IfElse(
                act3, "concat3",
                [&]() -> Val* {
                  auto* callee = u.DeclareHelper(
                      "TinylambConcat3", ptr_res_ty,
                      {u.ptr, u.i32, u.ptr, u.ptr, u.ptr}, arena_alloc_mem,
                      {2, 3, 4}, {0}, false, true);
                  auto* call = u.b.CreateCall(
                      callee, {arena_val, u.I32(flags3), a.value.bits,
                               b.value.bits, c.value.bits});
                  TagAlias(call, nullptr, all_out_md);
                  return call;
                },
                [&] { return ptr_res_const(3); });
            auto* code3 = u.b.CreateExtractValue(res3, 1);
            runtime_failure = u.Or(runtime_failure, u.Eq(code3, u.I64(2)));
            failed = u.Or(fail3, u.Eq(code3, u.I64(1)));
            auto* absent3 = u.Ne(code3, u.I64(0));
            value = {u.Sel(absent3, null_ptr, u.b.CreateExtractValue(res3, 0)),
                     absent3};
            break;
          }
          // E12: direct N-ary CONCAT (arity >= 3) via TinylambConcat3 (0
          // allocas) or TinylambConcatN (single entry-block ptr array).
          if (inst.builtin == ScalarFunctionId::kConcat && inst.arity >= 3) {
            Val* miss_n = arg.value.is_null;
            Val* fail_n = arg.failed;
            for (uint8_t k = 1; k < inst.arity; ++k) {
              const auto& ak = values[program.CallArg(id, k)];
              miss_n = u.Or(miss_n, ak.value.is_null);
              fail_n = u.Or(fail_n, ak.failed);
            }
            auto* act_n = call_active(miss_n, fail_n);
            mark_arena_dirty(act_n);
            auto* res_n = u.IfElse(
                act_n, "concat_n",
                [&]() -> Val* {
                  if (inst.arity == 3) {
                    const unsigned flags3 = (raw_literal(inst.lhs) ? 1U : 0U) |
                                            (raw_literal(arg1_id) ? 2U : 0U) |
                                            (raw_literal(arg2_id) ? 4U : 0U);
                    auto* callee = u.DeclareHelper(
                        "TinylambConcat3", ptr_res_ty,
                        {u.ptr, u.i32, u.ptr, u.ptr, u.ptr}, arena_alloc_mem,
                        {2, 3, 4}, {0}, false, true);
                    auto* call = u.b.CreateCall(
                        callee, {arena_val, u.I32(flags3), arg.value.bits,
                                 values[arg1_id].value.bits,
                                 values[arg2_id].value.bits});
                    TagAlias(call, nullptr, all_out_md);
                    return call;
                  }
                  vector<uint8_t> lf(inst.arity, 0U);
                  for (uint8_t k = 0; k < inst.arity; ++k) {
                    lf[k] = raw_literal(program.CallArg(id, k)) ? 1U : 0U;
                  }
                  auto* lf_init = llvm::ConstantDataArray::get(*u.ctx, lf);
                  auto* lf_gv = new llvm::GlobalVariable(
                      *fn->getParent(), lf_init->getType(), /*isConstant=*/true,
                      llvm::GlobalValue::PrivateLinkage, lf_init,
                      "lamb.concat.lf");
                  lf_gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
                  auto* arr_ty = llvm::ArrayType::get(u.ptr, inst.arity);
                  llvm::IRBuilder<> eb(&fn->getEntryBlock(),
                                       fn->getEntryBlock().begin());
                  auto* ptr_buf = eb.CreateAlloca(arr_ty);
                  ptr_buf->setAlignment(llvm::Align(alignof(void*)));
                  for (uint8_t k = 0; k < inst.arity; ++k) {
                    const uint32_t aid = program.CallArg(id, k);
                    u.StoreAt(u.ptr, values[aid].value.bits, ptr_buf, u.I64(k),
                              alignof(void*), /*inbounds=*/true);
                  }
                  auto* callee = u.DeclareHelper("TinylambConcatN", ptr_res_ty,
                                                 {u.ptr, u.i32, u.ptr, u.ptr},
                                                 arena_alloc_mem, {2, 3},
                                                 {0, 2, 3}, false, true);
                  auto* call = u.b.CreateCall(
                      callee, {arena_val, u.I32(inst.arity), lf_gv, ptr_buf});
                  TagAlias(call, nullptr, all_out_md);
                  return call;
                },
                [&] { return ptr_res_const(3); });
            auto* code_n = u.b.CreateExtractValue(res_n, 1);
            runtime_failure = u.Or(runtime_failure, u.Eq(code_n, u.I64(2)));
            failed = u.Or(fail_n, u.Eq(code_n, u.I64(1)));
            auto* absent_n = u.Ne(code_n, u.I64(0));
            value = {
                u.Sel(absent_n, null_ptr, u.b.CreateExtractValue(res_n, 0)),
                absent_n};
            break;
          }
          if (inst.builtin == ScalarFunctionId::kGreatest ||
              inst.builtin == ScalarFunctionId::kLeast) {
            const bool flt_mm = inst.type == ValueType::kDouble;
            Val* mm_fail = arg.failed;
            SsaLane acc = *EmitNumericBuiltin(u, inst.builtin, arg.value,
                                              nullptr, flt_mm, &failed);
            for (uint8_t k = 1; k < inst.arity; ++k) {
              const auto& rk = values[program.CallArg(id, k)];
              mm_fail = u.Or(mm_fail, rk.failed);
              acc = *EmitNumericBuiltin(u, inst.builtin, acc, &rk.value, flt_mm,
                                        &failed);
            }
            value = acc;
            failed = mm_fail;
            break;
          }
          auto* missing_arg = arg.value.is_null;
          auto* child_failed = arg.failed;
          if (inst.arity >= 2) {
            const auto& right = values[arg1_id];
            if (inst.builtin != ScalarFunctionId::kDateTrunc)
              missing_arg = u.Or(missing_arg, right.value.is_null);
            child_failed = u.Or(child_failed, right.failed);
          }
          const auto* third = inst.arity == 3 ? &values[arg2_id] : nullptr;
          if (third) {
            if (inst.builtin != ScalarFunctionId::kDateDiff)
              missing_arg = u.Or(missing_arg, third->value.is_null);
            child_failed = u.Or(child_failed, third->failed);
          }
          if (inst.arity == 2 && (inst.builtin == ScalarFunctionId::kDiv ||
                                  inst.builtin == ScalarFunctionId::kMod)) {
            Val* replay = BFalse(u);
            if (auto magic_res = try_div_mod_magic(
                    inst.builtin == ScalarFunctionId::kMod, inst.lhs, arg1_id,
                    arg.value, values[arg1_id].value, &failed, &replay)) {
              pure_replay =
                  u.Or(pure_replay,
                       u.And(mask_of(id), u.And(u.Not(child_failed), replay)));
              value = *magic_res;
              failed = u.Or(child_failed, failed);
              break;
            }
          }
          if (inst.arity == 2 &&
              (inst.builtin == ScalarFunctionId::kInternalShiftLeft ||
               inst.builtin == ScalarFunctionId::kInternalShiftRight)) {
            if (const auto sh = const_shift_width(program, opt, arg1_id)) {
              Val* amt = u.I64(*sh);
              Val* shifted =
                  inst.builtin == ScalarFunctionId::kInternalShiftLeft
                      ? u.Shl(arg.value.bits, amt)
                      : u.LShr(arg.value.bits, amt);
              value = SsaLane{shifted, u.Or(arg.value.is_null,
                                            values[arg1_id].value.is_null)};
              failed = child_failed;
              break;
            }
          }
          if (auto direct = EmitNumericBuiltin(
                  u, inst.builtin, arg.value,
                  inst.arity >= 2 ? &values[arg1_id].value : nullptr,
                  inst.type == ValueType::kDouble, &failed)) {
            value = *direct;
            failed = u.Or(child_failed, failed);
            break;
          }
          auto* active = call_active(missing_arg, child_failed);
          const auto source = program.code[inst.lhs].type;
          auto fixed_call = [&] {
            Val* arena = arena_val;
            auto* res = u.IfElse(
                active, "call_builtin",
                [&]() -> Val* {
                  uint32_t tag = static_cast<uint32_t>(inst.builtin);
                  const uint32_t ids[] = {inst.lhs, arg1_id, arg2_id};
                  Val* words[] = {u.I64(0), u.I64(0), u.I64(0)};
                  Ty* arg_tys[] = {u.i64, u.i64, u.i64};
                  llvm::SmallVector<unsigned, 3> ro_args;
                  llvm::SmallVector<unsigned, 4> nc_args{4};
                  unsigned ptr_mask = 0;
                  for (unsigned i = 0; i < inst.arity; ++i) {
                    const auto& lane = values[ids[i]].value;
                    words[i] = lane.bits;
                    if (!LambScalar::SliceInput(program.code[ids[i]].type))
                      continue;
                    if (raw_literal(ids[i])) tag |= 1u << (16 + i);
                    ptr_mask |= 1u << i;
                    arg_tys[i] = u.ptr;
                    ro_args.push_back(i + 1u);
                    nc_args.push_back(i + 1u);
                    words[i] = u.Sel(lane.is_null, null_ptr, lane.bits);
                  }
                  static constexpr const char* kFbNames[8] = {
                      "TinylambFixedBuiltin",   "TinylambFixedBuiltinP1",
                      "TinylambFixedBuiltinP2", "TinylambFixedBuiltinP3",
                      "TinylambFixedBuiltinP4", "TinylambFixedBuiltinP5",
                      "TinylambFixedBuiltinP6", "TinylambFixedBuiltinP7",
                  };
                  auto* callee = u.DeclareHelper(
                      kFbNames[ptr_mask], word_res_ty,
                      {u.i64, arg_tys[0], arg_tys[1], arg_tys[2], u.ptr},
                      write_arg_read_other_mem, ro_args, nc_args, false, true);
                  const auto second = inst.arity >= 2
                                          ? program.code[arg1_id].type
                                          : ValueType::kNull;
                  const auto last =
                      third ? program.code[arg2_id].type : ValueType::kNull;
                  const auto signature =
                      FixedSignature(source, second, inst.type) |
                      (static_cast<uint32_t>(last) << 24);
                  const uint64_t tag_and_sig =
                      uint64_t{tag} | (uint64_t{signature} << 32);
                  return u.b.CreateCall(callee, {u.I64(tag_and_sig), words[0],
                                                 words[1], words[2], arena});
                },
                [&] { return word_res_const(3); });
            auto* code = u.b.CreateExtractValue(res, 1);
            runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
            failed = u.Or(child_failed, u.Eq(code, u.I64(1)));
            value = {u.b.CreateExtractValue(res, 0), u.Ne(code, u.I64(0)),
                     inst.type == ValueType::kDouble};
          };
          if (LambScalar::SliceInput(source)) {
            const unsigned flags =
                (raw_literal(inst.lhs) ? 1 : 0) |
                (inst.arity >= 2 && raw_literal(arg1_id) ? 2 : 0) |
                (source == ValueType::kBytes ? 4 : 0);
            if (LambScalar::SliceInput(inst.type)) {
              const bool text_rhs =
                  inst.arity >= 2 &&
                  LambScalar::SliceInput(program.code[arg1_id].type);
              const bool text_third =
                  third && LambScalar::SliceInput(program.code[arg2_id].type);
              const unsigned third_flags = text_third
                                               ? (raw_literal(arg2_id) ? 16 : 0)
                                               : (third ? 8 : 0);
              mark_arena_dirty(active);
              auto* res = u.IfElse(
                  active, "text_result",
                  [&]() -> Val* {
                    // kConcat/Borrow can return or store pointers derived from
                    // data/rhs/replacement, so only `arena` (arg 0) is
                    // nocapture.
                    auto* callee = u.DeclareHelper(
                        "TinylambTextResult", ptr_res_ty,
                        {u.ptr, u.i32, u.i32, u.ptr, u.ptr, u.i64, u.i64,
                         u.ptr},
                        arena_alloc_errno_mem, {3, 4, 7}, {0}, false, true);
                    auto* call = u.b.CreateCall(
                        callee,
                        {arena_val, u.I32(static_cast<uint32_t>(inst.builtin)),
                         u.I32(flags | third_flags), arg.value.bits,
                         text_rhs ? values[arg1_id].value.bits : null_ptr,
                         inst.arity >= 2 && !text_rhs
                             ? values[arg1_id].value.bits
                             : u.I64(0),
                         third && !text_third ? third->value.bits : u.I64(0),
                         text_third ? third->value.bits : null_ptr});
                    TagAlias(call, nullptr, all_out_md);
                    return call;
                  },
                  [&] { return ptr_res_const(3); });
              auto* code = u.b.CreateExtractValue(res, 1);
              runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
              failed = u.Or(child_failed, u.Eq(code, u.I64(1)));
              auto* absent = u.Ne(code, u.I64(0));
              value = {u.Sel(absent, null_ptr, u.b.CreateExtractValue(res, 0)),
                       absent};
              break;
            }
            using enum ScalarFunctionId;
            const bool byte_length =
                LambScalar::ByteLength(inst.builtin, source);
            const bool characters = inst.builtin == kLength ||
                                    inst.builtin == kCharLength ||
                                    inst.builtin == kCharacterLength;
            const bool affix =
                inst.builtin == kStartsWith || inst.builtin == kEndsWith;
            if (!byte_length && !characters && !affix &&
                inst.builtin != kAscii) {
              fixed_call();
              break;
            }
            auto* result = u.IfElse(
                active, "slice_builtin",
                [&]() -> Val* {
                  auto text = EmitSliceView(u, arg.value.bits, flags & 1);
                  if (byte_length) return text.length;
                  if (characters) return EmitCharacterCount(u, text);
                  if (affix)
                    return EmitAffixMatch(
                        u, text,
                        EmitSliceView(u, values[inst.rhs].value.bits,
                                      flags & 2),
                        inst.builtin == kEndsWith);
                  return u.IfElse(
                      u.Eq(text.length, u.I64(0)), "ascii.empty",
                      [&] { return u.I64(0); },
                      [&]() -> Val* { return u.Z64(u.Load(u.i8, text.data)); });
                },
                [&] { return u.I64(0); });
            value = {result, missing_arg, false};
            failed = child_failed;
            if (inst.builtin == kAscii && source != ValueType::kBytes)
              failed = u.Or(failed, u.Ult(u.I64(127), result));
            break;
          }
          fixed_call();
          break;
        }
        case kUnary: {
          const auto& child = values[inst.lhs];
          const ScalarInstFacts* sf =
              opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
          if (!child.value.is_double && inst.unary == UO::kMinus && sf &&
              sf->unchecked != FactStrength::kNone) {
            const bool root_nonnull =
                program.MaskOf(static_cast<uint32_t>(id)) ==
                    LambScalar::kRootMask &&
                child.value.is_null == BFalse(u);
            value = {u.b.CreateSub(u.I64(0), child.value.bits, "",
                                   /*HasNUW=*/false, root_nonnull),
                     child.value.is_null, false};
          } else {
            value =
                child.value.is_double
                    ? EmitUnaryDoubleSsa(u, inst.unary, child.value)
                    : EmitUnarySsa(u, inst.unary, child.value, true, &failed);
          }
          failed = u.Or(child.failed, failed);
          break;
        }
        case kDerivedFrame:
          values.push_back({{u.I64(0), BFalse(u)}, BFalse(u)});
          continue;
        case kMask: {
          if (!mask_vals.empty()) {
            const auto& src = values[inst.lhs];
            mask_vals[id] =
                u.And(mask_of(id),
                      EmitMaskCond(u, inst.GetMaskOp(), src.value, src.failed));
          }
          values.push_back({{u.I64(0), BFalse(u)}, BFalse(u)});
          continue;
        }
        case kCheckBool: {
          const auto& input = values[inst.lhs];
          failed = u.Or(input.failed, EmitNonBool(u, input.value));
          // Keep the failure on this child. A skipped right operand must
          // not fail the parent's eager validation of its value bits.
          value = {u.And(input.value.bits, u.I64(1)), input.value.is_null};
          break;
        }
        case kEmptyIn:
          value = {u.I64(0), BFalse(u)};
          failed = values[inst.lhs].failed;
          break;
        case kInSet: {
          const auto& child = values[inst.lhs];
          const auto& db = derived.at(LambScalar::DerivedUseKey(
              LambScalar::DerivedKind::kInSetDesc, inst.rhs));
          Val* set = db.w0;
          Val* err_tag = db.w1;
          Val* view = db.in_view;
          const bool is_str =
              program.code[inst.lhs].type == ValueType::kVarChar;
          auto* hit = u.IfElse(
              call_active(child.value.is_null, child.failed), "probe_in",
              [&]() -> Val* {
                Val* probe_set =
                    set ? set : load_in(u.ptr, literals, u.I64(db.lazy_off));
                BB* bad_bb = nullptr;
                BB* join_bb = nullptr;
                if (!derived_err_free) {
                  Val* probe_err = err_tag ? err_tag
                                           : load_in(u.i64, literals,
                                                     u.I64(db.lazy_off + 1));
                  auto* bad = u.Or(u.Ne(probe_err, u.I64(0)),
                                   u.b.CreateIsNull(probe_set));
                  bad_bb = u.BB(fn, "probe_in.replay");
                  auto* ok_bb = u.BB(fn, "probe_in.ok");
                  join_bb = u.BB(fn, "probe_in.m");
                  CBr(u, bad, bad_bb, ok_bb, u.UnlikelyWeights());
                  SetIP(u, bad_bb);
                  Br(u, join_bb);
                  SetIP(u, ok_bb);
                }
                auto call_probe = [&]() -> Val* {
                  if (is_str) {
                    auto* callee = u.DeclareHelper(
                        "TinylambProbeInSlice", u.i64, {u.ptr, u.ptr},
                        read_all_mem, {0, 1}, {0, 1}, /*no_sync_no_free=*/true,
                        /*preserve_most=*/true);
                    return u.b.CreateCall(callee,
                                          {probe_set, child.value.bits});
                  }
                  auto* callee = u.DeclareHelper(
                      "TinylambProbeIn", u.i64, {u.ptr, u.i64}, read_all_mem,
                      {0}, {0}, /*no_sync_no_free=*/true,
                      /*preserve_most=*/true);
                  return u.b.CreateCall(callee, {probe_set, child.value.bits});
                };
                Val* res = nullptr;
                if (view == nullptr) {
                  res = call_probe();
                } else {
                  const InViewIr in{u, fn, view};
                  using IV = CompiledInPhysicalView;
                  Val* x = child.value.bits;
                  Val* miss = u.Sel(in.HasNull(), u.I64(UINT64_MAX), u.I64(0));
                  auto result = [&](Val* found) {
                    return u.Sel(found, u.I64(1), miss);
                  };
                  if (is_str) {
                    res = in.Dispatch(
                        {{IV::kInlineSmallStr,
                          [&] {
                            Val* len = u.Z64(u.Load(u.i32, x));
                            Val* prefix =
                                Gep(u, u.i8, x,
                                    u.I64(offsetof(StringSlice, prefix)));
                            return result(
                                in.SmallStrings(len, u.Load(u.i64, prefix, 1)));
                          }}},
                        call_probe);
                  } else {
                    // Integer / DATE physical tiers (E9).
                    auto load_word = [&](Val* words, Val* index, Val* ok) {
                      return u.IfElse(
                          ok, "pin.bs",
                          [&]() -> Val* {
                            return u.LoadAt(u.i64, words, index);
                          },
                          [&]() -> Val* { return u.I64(0); });
                    };
                    res = in.Dispatch(
                        {{IV::kInlineInt,
                          [&] { return result(in.InlineInts(x)); }},
                         {IV::kMask64, [&] { return result(in.Mask64(x)); }},
                         {IV::kBitset,
                          [&] { return result(in.Bitset(x, load_word)); }},
                         {IV::kIntHash, [&] { return result(in.IntHash(x)); }}},
                        call_probe);
                  }
                }
                if (derived_err_free) return res;
                BB* ok_end = u.b.GetInsertBlock();
                Br(u, join_bb);
                SetIP(u, join_bb);
                return u.Phi2(u.i64, u.I64(2), bad_bb, res, ok_end);
              },
              [&] { return u.I64(UINT64_MAX); });
          if (!derived_err_free) {
            runtime_failure = u.Or(runtime_failure, u.Eq(hit, u.I64(2)));
          }
          value = {u.Z64(u.Eq(hit, u.I64(1))), u.Eq(hit, u.I64(UINT64_MAX))};
          failed = child.failed;
          break;
        }
        case kIsError:
          value = {u.Z64(values[inst.lhs].failed), BFalse(u), false};
          break;
        case kNullIfError: {
          const auto& input = values[inst.lhs];
          value = input.value;
          value.is_null = u.Or(value.is_null, input.failed);
          dec = input.dec;
          break;
        }
        case kInRange: {
          const auto& xv = values[inst.lhs].value;
          const auto& lov = values[program.InRangeLo(id)].value;
          const auto& hiv = values[program.InRangeHi(id)].value;
          Val* in_rng = EmitInRangeCmp(u, xv.bits, lov.bits, hiv.bits,
                                       inst.InRangeFlags(), u.I64(1));
          value = SsaLane{u.Z64(in_rng), xv.is_null};
          failed = values[inst.lhs].failed;
          break;
        }
        case kCaseLut: {
          value = EmitCaseLut(u, program.DecodeCaseLut(inst),
                              values[inst.lhs].value);
          failed = values[inst.lhs].failed;
          break;
        }
        case kIfError:
        case kSelect:
        case kCoalesce: {
          const auto& lhs = values[inst.lhs];
          const bool select = inst.kind == kSelect;
          const bool recover = inst.kind == kIfError;
          const auto& yes = select ? values[program.SelectThen(id)] : lhs;
          const auto& no =
              select ? values[program.SelectElse(id)] : values[inst.rhs];
          auto* take = u.Not(recover ? lhs.failed : lhs.value.is_null);
          if (select) take = u.And(take, u.Ne(lhs.value.bits, u.I64(0)));
          const bool floating = inst.type == ValueType::kDouble;
          auto bits = [&](const SsaLane& arm) {
            return floating && !arm.is_double
                       ? u.b.CreateBitCast(EmitLaneToF64(u, arm), u.i64)
                       : arm.bits;
          };
          if (inst.type == ValueType::kNumeric) {
            Val* yv = yes.dec.i128_val ? yes.dec.i128_val : zero128;
            Val* nv = no.dec.i128_val ? no.dec.i128_val : zero128;
            Val* ys = yes.dec.scale_i64 ? yes.dec.scale_i64 : u.I64(0);
            Val* ns = no.dec.scale_i64 ? no.dec.scale_i64 : u.I64(0);
            const bool same_sc = yes.dec.static_scale.has_value() &&
                                 no.dec.static_scale.has_value() &&
                                 *yes.dec.static_scale == *no.dec.static_scale;
            Val* shared_ptr =
                (yes.dec.arena_ptr && no.dec.arena_ptr)
                    ? u.Sel(take, yes.dec.arena_ptr, no.dec.arena_ptr)
                    : nullptr;
            dec = DecReg{u.Sel(take, yv, nv), u.Sel(take, ys, ns),
                         same_sc ? yes.dec.static_scale : std::nullopt,
                         (yes.dec.i64_val && no.dec.i64_val)
                             ? u.Sel(take, yes.dec.i64_val, no.dec.i64_val)
                             : nullptr,
                         shared_ptr};
            value = {u.I64(0), u.Sel(take, yes.value.is_null, no.value.is_null),
                     false};
          } else {
            value = {u.Sel(take, bits(yes.value), bits(no.value)),
                     u.Sel(take, yes.value.is_null, no.value.is_null),
                     floating};
          }
          // IFERROR alone consumes a failure in its first argument.
          failed = recover
                       ? u.And(lhs.failed, no.failed)
                       : u.Or(lhs.failed, u.Sel(take, yes.failed, no.failed));
          break;
        }
        case kNullIf:
        case kBinary: {
          const auto& lhs = values[inst.lhs].value;
          const auto& rhs = values[inst.rhs].value;
          if (LambScalar::SliceInput(program.code[inst.lhs].type)) {
            auto* missing = u.Or(lhs.is_null, rhs.is_null);
            auto* child_failed =
                u.Or(values[inst.lhs].failed, values[inst.rhs].failed);
            auto* active = call_active(missing, child_failed);
            const unsigned mask = (raw_literal(inst.lhs) ? 1 : 0) |
                                  (raw_literal(inst.rhs) ? 2 : 0);
            const bool distinct = LambScalar::IsDistinct(inst.op);
            const auto compare = distinct ? BO::kEquals : inst.op;
            auto runtime_compare_op = [&](BO cmp_op) -> Val* {
              // LIKE/NOT LIKE reaches EscapedLikeMatch, which reads an atomic
              // flag, mutates a thread_local pattern cache, and may allocate
              // (potentially setting errno on OOM before catching). Plain
              // relational comparisons call EvalOrdered on string_views only.
              const bool is_ord =
                  IsComparison(cmp_op) && !LambScalar::IsLike(cmp_op);
              const auto cmp_mem =
                  is_ord
                      ? jit_detail::HelperMemoryEffects(llvm::ModRefInfo::Ref,
                                                        llvm::ModRefInfo::Ref)
                      : jit_detail::HelperMemoryEffects(
                            llvm::ModRefInfo::Ref, llvm::ModRefInfo::Ref,
                            llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef);
              auto* callee = u.DeclareHelper(
                  is_ord ? "TinylambCompareTextOrd" : "TinylambCompareText",
                  u.i64, {u.i32, u.ptr, u.ptr}, cmp_mem, {1, 2}, {1, 2},
                  /*no_sync_no_free=*/is_ord, /*preserve_most=*/true);
              const uint32_t op_and_mask =
                  (static_cast<uint32_t>(cmp_op) & 0xffffu) | (mask << 16);
              return u.b.CreateCall(callee,
                                    {u.I32(op_and_mask), lhs.bits, rhs.bits});
            };
            auto runtime_compare = [&]() -> Val* {
              return runtime_compare_op(compare);
            };
            auto runtime_compare_pos = [&]() -> Val* {
              return runtime_compare_op(BO::kLike);
            };
            using DK = LambScalar::DerivedKind;
            Val* like_length = nullptr;
            Val* like_err = nullptr;
            if (inline_like_desc && literal_like(program, inst)) {
              if (auto it = derived.find(LambScalar::DerivedUseKey(
                      DK::kLikeDesc, program.code[inst.rhs].lhs));
                  it != derived.end()) {
                like_length = it->second.w0;
                like_err = it->second.w1;
              }
            }
            // EmitStage only binds Collation::kNone, non-JSON, non-interval
            // VARCHAR slices (enforced by BindStageInputs / high_program).
            // LIKE/NOT LIKE and stages with >= 3 VARCHAR comparisons (which set
            // `inline_str_cmp = false` to bound CFG/register pressure) call
            // TinylambCompareText.
            const bool direct_slice_cmp =
                program.code[inst.lhs].type == ValueType::kBytes ||
                (inline_str_cmp && !LambScalar::IsLike(compare));
            auto* result = u.IfElse(
                active, "compare_text",
                [&]() -> Val* {
                  if (direct_slice_cmp) {
                    const auto& ri = program.code[inst.rhs];
                    if (opt != nullptr && inst.kind == kBinary &&
                        (compare == BO::kEquals || compare == BO::kNotEquals) &&
                        ri.kind == kImm &&
                        ClassifySliceLen(ri.rhs) != SliceLenClass::kLong &&
                        LambScalar::SliceInput(ri.type)) {
                      return EmitFixedLenBytesEq(
                          u, EmitSliceView(u, lhs.bits, mask & 1),
                          program.ImmText(program.code[inst.rhs]),
                          compare == BO::kNotEquals);
                    }
                    Val* cmp_lhs = lhs.bits;
                    Val* cmp_rhs = rhs.bits;
                    Val* lhs_ext = nullptr;
                    Val* rhs_ext = nullptr;
                    unsigned cmp_mask = mask;
                    auto try_hdr = [&](uint32_t operand, unsigned bit,
                                       Val*& ptr, Val*& ext_base) {
                      if ((cmp_mask & bit) &&
                          program.code[operand].kind == kFrameSlot) {
                        if (auto it = derived.find(LambScalar::DerivedUseKey(
                                DK::kSliceHeader8, program.code[operand].lhs));
                            it != derived.end()) {
                          ptr = it->second.w0;
                          ext_base = it->second.w1;
                          cmp_mask &= ~bit;
                        }
                      }
                    };
                    try_hdr(inst.lhs, 1U, cmp_lhs, lhs_ext);
                    try_hdr(inst.rhs, 2U, cmp_rhs, rhs_ext);
                    if (cmp_mask == 0)
                      return EmitStringSliceComparison(
                          u, compare, cmp_lhs, cmp_rhs, lhs_ext, rhs_ext);
                    return EmitBytesComparison(
                        u, compare, EmitSliceView(u, lhs.bits, mask & 1),
                        EmitSliceView(u, rhs.bits, mask & 2));
                  }
                  if (!like_length) return runtime_compare();
                  Val* like_kind = u.And(
                      u.LShr(like_err, u.I64(kLikeDescKindShift)), u.I64(3));
                  BB* err_bb = nullptr;
                  BB* join_bb = nullptr;
                  Val* err_code = nullptr;
                  if (!derived_err_free) {
                    Val* like_err_tag = u.And(like_err, u.I64(3));
                    err_bb = u.BB(fn, "like.err");
                    auto* ok_bb = u.BB(fn, "like.ok");
                    join_bb = u.BB(fn, "like.m");
                    CBr(u, u.Ne(like_err_tag, u.I64(0)), err_bb, ok_bb,
                        u.UnlikelyWeights());
                    SetIP(u, err_bb);
                    err_code = u.Sel(
                        u.Eq(like_err_tag, u.I64(LambScalar::kDerivedErrSql)),
                        u.I64(3), u.I64(2));
                    Br(u, join_bb);
                    SetIP(u, ok_bb);
                  }
                  Val* ok_val = u.IfElse(
                      u.Eq(like_length, u.I64(UINT64_MAX)), "like.runtime",
                      runtime_compare, [&]() -> Val* {
                        auto text = EmitSliceView(u, lhs.bits, mask & 1);
                        auto pattern = EmitSliceView(u, rhs.bits, mask & 2);
                        auto* ep_bb = u.BB(fn, "like.ep");
                        auto* suf_bb = u.BB(fn, "like.suf");
                        auto* cnt_bb = u.BB(fn, "like.cnt");
                        auto* aff_bb = u.BB(fn, "like.aff");
                        auto* lk_done = u.BB(fn, "like.kdone");
                        auto* sw = u.b.CreateSwitch(like_kind, ep_bb, 3);
                        sw->addCase(u.I64(kLikeDescKindSuffix), suf_bb);
                        sw->addCase(u.I64(kLikeDescKindContains), cnt_bb);
                        sw->addCase(u.I64(kLikeDescKindAffix), aff_bb);
                        auto* kphi =
                            llvm::PHINode::Create(u.i64, 4, "like.h", lk_done);

                        SetIP(u, ep_bb);
                        Val* ep_hit = EmitAffixMatch(
                            u, text, {like_length, pattern.data}, false,
                            u.Eq(like_length, pattern.length));
                        kphi->addIncoming(ep_hit, u.b.GetInsertBlock());
                        Br(u, lk_done);

                        SetIP(u, suf_bb);
                        Val* suf_data = Gep(u, u.i8, pattern.data,
                                            u.Sub(pattern.length, like_length));
                        Val* suf_hit =
                            EmitAffixMatch(u, text, {like_length, suf_data},
                                           /*suffix=*/true);
                        kphi->addIncoming(suf_hit, u.b.GetInsertBlock());
                        Br(u, lk_done);

                        SetIP(u, cnt_bb);
                        Val* b0 =
                            u.And(u.LShr(like_err, u.I64(16)), u.I64(0xFF));
                        Val* b1 =
                            u.And(u.LShr(like_err, u.I64(24)), u.I64(0xFF));
                        Val* od =
                            u.And(u.LShr(like_err, u.I64(32)), u.I64(0xFF));
                        Val* is_ascii_lit =
                            u.Ne(u.And(like_err, u.I64(kLikeDescAsciiLiteral)),
                                 u.I64(0));
                        Val* cnt_hit = u.IfElse(
                            is_ascii_lit, "like.cnt.ascii",
                            [&]() -> Val* {
                              Val* lo = u.LShr(
                                  like_err, u.I64(kLikeDescContainsOffShift));
                              Val* ndata = Gep(u, u.i8, pattern.data, lo);
                              Val* non_ascii = nullptr;
                              Val* fast = EmitContainsExactMatch(
                                  u, text, {like_length, ndata}, b0, b1, od,
                                  &non_ascii);
                              return u.IfElse(non_ascii, "like.cnt.utf8",
                                              runtime_compare_pos,
                                              [&] { return fast; });
                            },
                            [&]() -> Val* {
                              Val* cand = EmitRare2ByteContainsPrefilter(
                                  u, text, b0, b1, od, like_length);
                              return u.IfElse(u.Ne(cand, u.I64(0)),
                                              "like.cnt.exact",
                                              runtime_compare_pos,
                                              [&] { return u.I64(0); });
                            });
                        kphi->addIncoming(cnt_hit, u.b.GetInsertBlock());
                        Br(u, lk_done);

                        SetIP(u, aff_bb);
                        Val* hlen = u.And(like_length, u.I64(0xFFFFFFFFULL));
                        Val* tlen = u.LShr(like_length, u.I64(32));
                        Val* fits_ht =
                            u.b.CreateICmpUGE(text.length, u.Add(hlen, tlen));
                        Val* both_ok = u.IfElse(
                            fits_ht, "like.aff.ht",
                            [&]() -> Val* {
                              Val* hhit = EmitAffixMatch(
                                  u, text, {hlen, pattern.data}, false);
                              return u.IfElse(
                                  u.Ne(hhit, u.I64(0)), "like.aff.t",
                                  [&]() -> Val* {
                                    Val* tdata =
                                        Gep(u, u.i8, pattern.data,
                                            u.Sub(pattern.length, tlen));
                                    return EmitAffixMatch(u, text,
                                                          {tlen, tdata}, true);
                                  },
                                  [&] { return u.I64(0); });
                            },
                            [&] { return u.I64(0); });
                        Val* has_int = u.Ne(
                            u.And(like_err, u.I64(kLikeDescAffixHasInterior)),
                            u.I64(0));
                        Val* aff_hit =
                            u.IfElse(u.And(u.Ne(both_ok, u.I64(0)), has_int),
                                     "like.aff.int", runtime_compare_pos,
                                     [&] { return both_ok; });
                        kphi->addIncoming(aff_hit, u.b.GetInsertBlock());
                        Br(u, lk_done);

                        SetIP(u, lk_done);
                        return compare == BO::kNotLike
                                   ? u.Sel(u.Ult(kphi, u.I64(2)),
                                           u.Xor(kphi, u.I64(1)), kphi)
                                   : static_cast<Val*>(kphi);
                      });
                  if (derived_err_free) return ok_val;
                  BB* ok_end = u.b.GetInsertBlock();
                  Br(u, join_bb);
                  SetIP(u, join_bb);
                  return u.Phi2(u.i64, err_code, err_bb, ok_val, ok_end);
                },
                [&] { return u.I64(0); });
            if (direct_slice_cmp) {
              // Direct bytewise comparison is total and only returns 0 or 1.
              failed = child_failed;
            } else {
              runtime_failure = u.Or(runtime_failure, u.Eq(result, u.I64(2)));
              failed = u.Or(child_failed, u.Eq(result, u.I64(3)));
            }
            value = distinct ? EmitDistinctSsa(u, inst.op, lhs, rhs,
                                               u.Eq(result, u.I64(1)))
                             : SsaLane{u.And(result, u.I64(1)), missing};
            break;
          }
          if (inst.op == BO::kShiftLeft || inst.op == BO::kShiftRight) {
            if (const auto sh = const_shift_width(program, opt, inst.rhs)) {
              Val* amt = u.I64(*sh);
              Val* shifted = inst.op == BO::kShiftLeft ? u.Shl(lhs.bits, amt)
                                                       : u.LShr(lhs.bits, amt);
              value = SsaLane{shifted, u.Or(lhs.is_null, rhs.is_null)};
              failed = u.Or(values[inst.lhs].failed, values[inst.rhs].failed);
              break;
            }
            const ScalarInstFacts* sh_sf =
                opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
            if (sh_sf && sh_sf->unchecked != FactStrength::kNone) {
              Val* amt = u.And(rhs.bits, u.I64(63));
              Val* shifted = inst.op == BO::kShiftLeft ? u.Shl(lhs.bits, amt)
                                                       : u.LShr(lhs.bits, amt);
              value = SsaLane{shifted, u.Or(lhs.is_null, rhs.is_null)};
              failed = u.Or(values[inst.lhs].failed, values[inst.rhs].failed);
              break;
            }
          }
          if (inst.op == BO::kModulo) {
            Val* replay = BFalse(u);
            if (auto magic_res = try_div_mod_magic(
                    /*is_mod=*/true, inst.lhs, inst.rhs, lhs, rhs, &failed,
                    &replay)) {
              Val* child_failed =
                  u.Or(values[inst.lhs].failed, values[inst.rhs].failed);
              pure_replay =
                  u.Or(pure_replay,
                       u.And(mask_of(id), u.And(u.Not(child_failed), replay)));
              value = *magic_res;
              failed = u.Or(failed, child_failed);
              break;
            }
          }
          const bool floating =
              inst.type == ValueType::kDouble || lhs.is_double || rhs.is_double;
          const ScalarInstFacts* sf =
              opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
          // Emit poison-safe `nsw` (skipping *.with.overflow) only on unmasked
          // kRootMask lanes with proven non-NULL, non-overflowing operand
          // ranges (M3; stripped in Tier D).
          const bool root_nonnull = program.MaskOf(static_cast<uint32_t>(id)) ==
                                        LambScalar::kRootMask &&
                                    lhs.is_null == BFalse(u) &&
                                    rhs.is_null == BFalse(u);
          bool handled_arith = false;
          if (!floating && (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                            inst.op == BO::kMultiply)) {
            optional<Proven<IntRange>> proven;
            if (root_nonnull && values[inst.lhs].range &&
                values[inst.rhs].range) {
              const IntRange& lr = values[inst.lhs].range->value;
              const IntRange& rr = values[inst.rhs].range->value;
              const CheckedIntRange cr =
                  inst.op == BO::kAdd        ? IntRange::Add(lr, rr)
                  : inst.op == BO::kSubtract ? IntRange::Sub(lr, rr)
                                             : IntRange::Mul(lr, rr);
              if (cr.overflow_free && !cr.is_empty)
                proven = Proven<IntRange>{IntRange::FromChecked(cr)};
            }
            if (proven || (sf && sf->unchecked != FactStrength::kNone)) {
              Val* res =
                  inst.op == BO::kAdd
                      ? u.b.CreateAdd(lhs.bits, rhs.bits, "", /*HasNUW=*/false,
                                      /*HasNSW=*/root_nonnull)
                  : inst.op == BO::kSubtract
                      ? u.b.CreateSub(lhs.bits, rhs.bits, "", /*HasNUW=*/false,
                                      /*HasNSW=*/root_nonnull)
                      : u.b.CreateMul(lhs.bits, rhs.bits, "", /*HasNUW=*/false,
                                      /*HasNSW=*/root_nonnull);
              value = SsaLane{res, u.Or(lhs.is_null, rhs.is_null)};
              range = proven;
              handled_arith = true;
              if (inst.type == ValueType::kDate &&
                  ((proven &&
                    proven->value.Within(kDateMinDays, kDateMaxDays)) ||
                   (sf && sf->date_range_check_free != FactStrength::kNone))) {
                date_in_range = true;
              }
            }
          }
          if (!handled_arith) {
            const bool dbl_unchecked = floating && sf != nullptr &&
                                       sf->unchecked != FactStrength::kNone;
            value = floating ? EmitBinaryDoubleSsa(u, inst.op, lhs, rhs,
                                                   &failed, dbl_unchecked)
                             : EmitBinarySsa(u, inst.op, lhs, rhs, {}, &failed);
          }
          if (inst.type == ValueType::kDate && !date_in_range) {
            // A day offset may fit in i64 but exceed the DATE domain.
            // Record the error before normalizing the payload below.
            auto* outside = u.Or(u.Slt(value.bits, u.I64(U64(kDateMinDays))),
                                 u.Sgt(value.bits, u.I64(U64(kDateMaxDays))));
            failed = u.Or(failed, u.And(u.Not(value.is_null), outside));
          }
          auto* right_error = values[inst.rhs].failed;
          if (LambScalar::IsLogical(inst.op)) {
            // NeedsBooleanRight: NULL on the left still evaluates the
            // right subtree. Suppress errors only on short-circuited lanes.
            auto* active = u.Or(lhs.is_null, inst.op == BO::kAnd
                                                 ? u.Ne(lhs.bits, u.I64(0))
                                                 : u.Eq(lhs.bits, u.I64(0)));
            right_error = u.And(active, right_error);
          }
          failed = u.Or(failed, u.Or(values[inst.lhs].failed, right_error));
          break;
        }
      }
      // Lanes cross instructions as i64 words in this scalar evaluator.
      if (value.bits != nullptr && value.bits->getType()->isDoubleTy()) {
        value.bits = u.b.CreateBitCast(value.bits, u.i64);
      }
      if (inst.kind == kNullIf) apply_nullif();
      // Match Value::DateFromDays for both literal
      // bindings and raw column words before comparing signed day counts.
      if (inst.type == ValueType::kDate) {
        const ScalarInstFacts* sf =
            opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
        const bool skip_clamp =
            date_in_range ||
            (sf && sf->date_clamp_redundant != FactStrength::kNone);
        if (!skip_clamp) {
          auto* lo = u.I64(U64(kDateMinDays));
          auto* hi = u.I64(U64(kDateMaxDays));
          value.bits = u.Sel(u.Slt(value.bits, lo), lo,
                             u.Sel(u.Sgt(value.bits, hi), hi, value.bits));
        }
        if (value.is_null == BFalse(u) && !range)
          range =
              Proven<IntRange>{IntRange::Bounded(kDateMinDays, kDateMaxDays)};
      } else if (value.is_null == BFalse(u) && !range) {
        if (inst.kind == kImm && inst.type == ValueType::kInt64) {
          const int64_t v = program.imm_words[inst.lhs];
          range = Proven<IntRange>{IntRange::Singleton(v)};
        } else if (inst.kind == kCallBuiltin &&
                   inst.builtin == ScalarFunctionId::kBitCount) {
          range = Proven<IntRange>{IntRange::Bounded(0, 64)};
        }
      }
      note_uncaught(id, failed);
      values.push_back({value, failed, dec, range});
    }
    // The preheader computes facts only. A rejected row must never
    // observe an overflow in its projection.
    if (!hoist.empty()) return values;
    // Invalid non-NULL input codes invalidate the slice independently of
    // short-circuit suppression of arithmetic errors inside the predicate.
    Val* sql_failed = BFalse(u);
    if (program.outputs.empty()) {
      sql_failed = values.back().failed;
    } else if (!only_roots.empty()) {
      for (const size_t ri : only_roots)
        sql_failed = u.Or(sql_failed, values[program.outputs[ri]].failed);
    } else {
      for (const uint32_t root : program.outputs)
        sql_failed = u.Or(sql_failed, values[root].failed);
    }
    auto* failed = u.Or(u.Or(runtime_failure, pure_replay), sql_failed);
    auto* row_failed = invalid_code ? u.Or(failed, invalid_code) : failed;
    // Sink the error barrier out of the loop only for pure, replayable stages
    // with no fatal runtime_failure channel (S6). Callers discard all output
    // on UINT64_MAX and replay sequentially for exact first-error order.
    if (err_io && runtime_failure == BFalse(u)) {
      *err_io = u.Or(*err_io, row_failed);
      return values;
    }
    auto* valid = u.BB(fn, "valid");
    CBr(u, row_failed, overflow, valid, u.UnlikelyWeights());
    SetIP(u, valid);
    return values;
  };
  auto precompute = [&](const LambScalar& program, Val* literals,
                        const StageOptResult* opt,
                        span<const uint8_t> needed = {}) {
    auto mask = program.InvariantMask();
    if (!mask.empty() && !needed.empty()) {
      for (size_t id = 0; id < mask.size() && id < needed.size(); ++id) {
        if (needed[id] == 0U) mask[id] = 0U;
      }
    }
    return !mask.empty() ? evaluate(program, {}, literals, empty_derived, {},
                                    {}, nullptr, {}, mask, nullptr, nullptr, {},
                                    {}, nullptr, nullptr, false, false, opt)
                         : vector<Checked>{};
  };
  const auto filter_cache =
      filter ? precompute(*filter, filter_literals,
                          use_opt_facts ? &filter_opt : nullptr)
             : vector<Checked>{};
  // A predicate over literals only is decided once in the preheader: branch
  // around the loop instead of testing it per row, so a rejecting predicate
  // never leaves an empty induction-only loop behind.
  const bool invariant_filter =
      !packed && filter != nullptr &&
      filter->InvariantMask().size() == filter->code.size() &&
      filter_cache.back().failed == BFalse(u);
  vector<vector<Checked>> precomputed;
  for (size_t i = 0; i < programs.size(); ++i) {
    const span<const uint8_t> needed =
        (i == 0 && restrict_proj0) ? span<const uint8_t>{active_proj0_needed}
                                   : span<const uint8_t>{};
    precomputed.push_back(precompute(*programs[i], bindings[i].literals,
                                     use_opt_facts ? &proj_opts[i] : nullptr,
                                     needed));
  }
  // Only fixed-width results can release intermediates before publication.
  const bool reuse = ((filter && filter->NeedsArena()) ||
                      std::ranges::any_of(
                          programs, [](auto* p) { return p->NeedsArena(); })) &&
                     std::ranges::none_of(
                         programs, [](auto* p) { return p->BorrowsOutput(); });
  array<Val*, kMaxJitCols> packed_last{};
  size_t unaligned_packed_count = 0;
  size_t single_unaligned_col = 0;
  for (size_t i = 0; i < layouts.size(); ++i) {
    if (layouts[i].bits > 0) {
      if (!lazy_packed_cols && !layouts[i].fastlanes) {
        packed_last[i] = u.Sub(columns[i].bytes, u.I64(1));
      }
      if (!layouts[i].fastlanes && !IsByteAlignedWidth(layouts[i].bits)) {
        single_unaligned_col = i;
        ++unaligned_packed_count;
      }
    }
  }
  auto compute_packed_safe_end = [&]() -> Val* {
    Val* safe_end = count_arg;
    for (size_t i = 0; i < layouts.size(); ++i) {
      const uint8_t w = layouts[i].bits;
      if (w == 0 || layouts[i].fastlanes || IsByteAlignedWidth(w)) continue;
      const uint64_t sb = BitUnpackSafeBytes(w);
      Val* col_bytes =
          lazy_packed_cols ? read_packed_field(u.i64, i, 5) : columns[i].bytes;
      Val* col_first = lazy_packed_cols
                           ? u.b.CreateZExt(read_packed_u32(i, 8), u.i64)
                           : columns[i].first;
      Val* has_room = u.Ule(u.I64(sb), col_bytes);
      Val* slack = u.Sel(has_room, u.Sub(col_bytes, u.I64(sb)), u.I64(0));
      Val* max_bits = u.Add(u.Shl(slack, u.I64(3)), u.I64(7));
      Val* max_idx = u.b.CreateUDiv(max_bits, u.I64(w));
      Val* can_start = u.And(has_room, u.Ule(col_first, max_idx));
      Val* col_safe = u.Sel(
          can_start, u.Add(u.Sub(max_idx, col_first), u.I64(1)), u.I64(0));
      safe_end = u.Sel(u.Ult(col_safe, safe_end), col_safe, safe_end);
    }
    return safe_end;
  };
  auto ensure_packed_edge_fn = [&]() -> LFn* {
    if (packed_edge_fn != nullptr) return packed_edge_fn;
    vector<unsigned> edge_nc = {0, 5};
    if (!has_slice_literal(filter)) edge_nc.push_back(1);
    packed_edge_fn =
        u.CreateFn(u.i64, {u.ptr, u.ptr, u.i64, u.i64, u.i64, u.ptr},
                   "tinylamb_scalar_stage_edge_cold", LFn::InternalLinkage, {5},
                   {0, 1}, {5}, edge_nc);
    packed_edge_fn->addFnAttr(llvm::Attribute::NoInline);
    packed_edge_fn->addFnAttr(llvm::Attribute::Cold);
    packed_edge_fn->addFnAttr(llvm::Attribute::NoUnwind);
    packed_edge_fn->addFnAttr(llvm::Attribute::WillReturn);
    return packed_edge_fn;
  };
  auto get_out_values = [&](const Binding& dest) -> Val* {
    if (dest.values != nullptr) return dest.values;
    auto* ld =
        u.LoadAt(u.ptr, outer->getArg(0), u.I64(4 * dest.output_idx + 2));
    TagAlias(ld, in_scope_md, all_out_md);
    return ld;
  };
  auto get_out_nulls = [&](const Binding& dest) -> Val* {
    if (dest.nulls != nullptr) return dest.nulls;
    auto* ld =
        u.LoadAt(u.ptr, outer->getArg(0), u.I64(4 * dest.output_idx + 3));
    TagAlias(ld, in_scope_md, all_out_md);
    return ld;
  };
  // C9: write-only u64 register accumulation for output null bitmaps (zero
  // per-row/per-vector bitmap loads or RMW branches; 1 store per 64 rows).
  auto store_null_word = [&](Val* word, const Binding& dest, Val* word_idx) {
    auto* st = u.StoreAt(u.i64, word, get_out_nulls(dest), word_idx,
                         alignof(uint64_t), /*inbounds=*/true);
    TagAlias(st, dest.null_alias.scope, dest.null_alias.noalias);
  };
  auto append_null_bit = [&](Val* cur_word, Val* is_null,
                             Val* bit_off) -> Val* {
    if (is_null == BFalse(u)) return cur_word;
    return u.Or(cur_word, u.Shl(u.Z64(is_null), bit_off));
  };
  auto flush_pending_if_full = [&](Val* cur_pos, Val* bo, vector<Val*>& nw,
                                   span<const size_t> slots = {}) {
    if (nw.empty()) return;
    const span<const size_t> out_slots =
        slots.empty() ? span<const size_t>{active_out_slots} : slots;
    BB* pre = u.b.GetInsertBlock();
    BB* fl = u.BB(fn, "nw.flush");
    BB* dn = u.BB(fn, "nw.cont");
    CBr(u, u.Eq(bo, u.I64(63)), fl, dn, u.UnlikelyWeights());
    SetIP(u, fl);
    Val* wi = u.LShr(cur_pos, u.I64(6));
    for (size_t k = 0; k < nw.size(); ++k)
      store_null_word(nw[k], bindings[out_slots[k]], wi);
    Br(u, dn);
    SetIP(u, dn);
    for (size_t k = 0; k < nw.size(); ++k)
      nw[k] = u.Phi2(u.i64, u.I64(0), fl, nw[k], pre);
  };
  auto flush_pending_tail = [&](Val* out_cnt, span<Val* const> nw,
                                span<const size_t> slots = {}) {
    if (nw.empty()) return;
    const span<const size_t> out_slots =
        slots.empty() ? span<const size_t>{active_out_slots} : slots;
    BB* fl = u.BB(fn, "nw.tail");
    BB* dn = u.BB(fn, "nw.done");
    CBr(u, u.Ne(u.And(out_cnt, u.I64(63)), u.I64(0)), fl, dn);
    SetIP(u, fl);
    Val* wi = u.LShr(out_cnt, u.I64(6));
    for (size_t k = 0; k < nw.size(); ++k)
      store_null_word(nw[k], bindings[out_slots[k]], wi);
    Br(u, dn);
    SetIP(u, dn);
  };
  vector<Val*> unique_bitmaps;
  auto collect_bitmaps = [&](span<const InputBinding> cols) {
    for (const auto& c : cols) {
      if (c.bitmap &&
          std::ranges::find(unique_bitmaps, c.bitmap) == unique_bitmaps.end())
        unique_bitmaps.push_back(c.bitmap);
    }
  };
  if (filter) collect_bitmaps(filter_cols);
  for (const auto& b : bindings) collect_bitmaps(b.cols);
  auto can_elide_proj_nulls = [&] {
    return output_count > 0 && use_opt_facts &&
           AllProjOutputsProvenNonNullUnderNonNullInputs(programs);
  };
  auto emit_loop = [&](Val* optional_rows, bool assume_nonnull,
                       const std::string& loop_tag) {
    const bool is_dense = optional_rows == nullptr;
    const size_t nw_base = (filter ? 1U : 0U) + (sink_errors ? 1U : 0U);
    const size_t loop_out_count = active_out_slots.size();
    const bool track_nw = loop_out_count > 0;
    // In `stage_hot` (all input bitmaps verified nullptr at entry), when every
    // projection root is proven non-null under all-nonnull inputs, skip
    // per-row null-word PHIs and `.w64` strip-mining and zero each output null
    // bitmap once after `stage.ok`.
    const bool elide_hot_nulls =
        is_escape_region ? escape_elide_nulls
                         : (!filter && assume_nonnull && start_arg == nullptr &&
                            can_elide_proj_nulls());
    const bool carry_nw = track_nw && !elide_hot_nulls;
    const size_t nw_count = carry_nw ? loop_out_count : 0;
    // Keep `.w64` strip-mining only for optimized, dense, call-free,
    // error-sunk loops where Tier B LoopVectorize can turn the word into an
    // OR-reduction; on Tier D (O0), helper-calling, early-exit, or
    // selected-row loops a single flat loop avoids holding `blk`/`blk_end`/`wi`
    // live across calls or inflating frame spills while remaining strictly
    // write-only (zero bitmap RMW).
    const bool strip_mine_nw = !filter && carry_nw && is_dense && !any_call &&
                               sink_errors && use_opt_facts &&
                               start_arg == nullptr;
    const bool flat_flush_nw = !filter && carry_nw && !strip_mine_nw;
    vector<Val*> inits;
    if (filter) inits.push_back(init_cursor_arg ? init_cursor_arg : u.I64(0));
    if (sink_errors) inits.push_back(BFalse(u));
    auto make_body = [&](bool bounds_checked, Val* blk_base = nullptr,
                         span<const std::pair<Val*, Val*>> blk_bm_words = {},
                         bool packed_all_nonnull = false,
                         span<const size_t> slice_slots = {},
                         span<const uint8_t> slice_needed = {}) {
      const bool has_slice = !slice_slots.empty();
      const size_t body_nw_count =
          carry_nw ? (has_slice ? slice_slots.size() : nw_count) : 0U;
      return [&, bounds_checked, blk_base, blk_bm_words, packed_all_nonnull,
              is_dense, assume_nonnull, nw_base, carry_nw, has_slice,
              slice_slots, slice_needed, body_nw_count,
              flat_flush_nw](Val* lane, const auto& state) -> vector<Val*> {
        Val* cursor = filter ? static_cast<Val*>(state[0]) : lane;
        Val* err_acc =
            sink_errors ? static_cast<Val*>(state[filter ? 1 : 0]) : nullptr;
        vector<Val*> cur_nw(body_nw_count);
        for (size_t k = 0; k < body_nw_count; ++k)
          cur_nw[k] = static_cast<Val*>(state[nw_base + k]);
        Val* physical = PhysicalRow(optional_rows, lane, in_scope_md,
                                    all_out_md, /*inbounds=*/true);
        Val* lane_dirty = BFalse(u);
        auto finish_lane = [&](Val* dirty) {
          // Rewind only when an arena-allocating helper actually ran on this
          // lane (LambStageArena owns private multi-slab storage + grant
          // release, so the rewind itself stays in TinylambFinishLane).
          if (!reuse || dirty == BFalse(u)) return;
          auto* rewind = u.BB(fn, "arena.rewind");
          auto* cont = u.BB(fn, "arena.done");
          CBr(u, dirty, rewind, cont);
          SetIP(u, rewind);
          auto* callee =
              u.DeclareHelper("TinylambFinishLane", u.void_ty, {u.ptr},
                              arena_finish_mem, {}, {0}, false, true);
          auto* call = u.b.CreateCall(callee, {arena_val});
          TagAlias(call, arena_scope_md, in_and_out_md);
          Br(u, cont);
          SetIP(u, cont);
        };
        auto record = [&] {
          u.StoreAt(u.i32, u.b.CreateTrunc(lane, u.i32), logical_rows_arg,
                    cursor, 0, /*inbounds=*/true);
        };
        vector<Checked> passing;
        auto project = [&](Val** dirty_io, Val** err_io, Val* bit_off,
                           vector<Val*>& nw_io) {
          for (size_t i = 0; i < programs.size(); ++i) {
            const auto& out = bindings[i];
            const auto& program = *programs[i];
            const span<const uint8_t> needed =
                (i == 0 && has_slice)
                    ? slice_needed
                    : ((i == 0 && restrict_proj0)
                           ? span<const uint8_t>{active_proj0_needed}
                           : span<const uint8_t>{});
            const span<const size_t> only_r =
                (i == 0 && has_slice && !program.outputs.empty())
                    ? slice_slots
                    : ((i == 0 && restrict_proj0 && !program.outputs.empty())
                           ? span<const size_t>{active_out_slots}
                           : span<const size_t>{});
            const auto values = evaluate(
                program, out.cols, out.literals, out.derived,
                out.imm_str_globals, out.hoisted_num_lits, physical,
                precomputed[i], {}, nullptr, nullptr, passing,
                links.sources.empty() ? span<const uint32_t>{}
                                      : span<const uint32_t>{links.sources[i]},
                dirty_io, err_io, is_dense, assume_nonnull,
                use_opt_facts ? &proj_opts[i] : nullptr, blk_bm_words, needed,
                only_r);
            auto store = [&](size_t id, size_t out_idx, size_t nw_pos) {
              const Binding& dest = bindings[out_idx];
              auto result = values[id].value;
              if (LambScalar::SliceInput(program.code[id].type)) {
                Val* stored = u.Sel(result.is_null, null_ptr, result.bits);
                TagAlias(u.StoreAt(u.ptr, stored, get_out_values(dest), cursor,
                                   0, /*inbounds=*/true),
                         dest.val_alias.scope, dest.val_alias.noalias);
                if (carry_nw) {
                  nw_io[nw_pos] =
                      append_null_bit(nw_io[nw_pos], result.is_null, bit_off);
                }
                return;
              } else if (program.code[id].type == ValueType::kNumeric) {
                auto* live = u.Not(result.is_null);
                const auto& d = values[id].dec;
                if (const auto od = decimal_output_at(out_idx);
                    od.layout == DecimalLayout::kDec64) {
                  Val* v128 = d.i128_val ? d.i128_val
                                         : llvm::ConstantInt::get(u.i128, 0);
                  Val* sc64 = d.scale_i64 ? d.scale_i64 : u.I64(0);
                  Val* mag = u.b.CreateCall(u.Intrinsic(Intr::abs, {u.i128}),
                                            {v128, BFalse(u)});
                  Val* bad_sc = u.Ne(sc64, u.I64(od.scale));
                  Val* bad_mag = u.b.CreateICmpUGE(
                      mag,
                      llvm::ConstantInt::get(
                          u.i128,
                          static_cast<uint64_t>(kDecimal64MaxUnscaled) + 1ULL));
                  auto* ok = u.BB(fn, "dec64_out.ok");
                  CBr(u, u.And(live, u.Or(bad_sc, bad_mag)), overflow, ok,
                      u.UnlikelyWeights());
                  SetIP(u, ok);
                  result.bits =
                      u.Sel(live, u.b.CreateTrunc(v128, u.i64), u.I64(0));
                } else {
                  Val* stored = nullptr;
                  if (d.arena_ptr != nullptr) {
                    stored = u.Sel(live, d.arena_ptr, null_ptr);
                  } else {
                    Val* v128 = d.i128_val ? d.i128_val
                                           : llvm::ConstantInt::get(u.i128, 0);
                    Val* sc64 = d.scale_i64 ? d.scale_i64 : u.I64(0);
                    stored = u.IfElse(
                        live, "numeric_out",
                        [&]() -> Val* {
                          Val* hi =
                              u.b.CreateTrunc(u.b.CreateLShr(v128, 64), u.i64);
                          Val* lo = u.b.CreateTrunc(v128, u.i64);
                          return call_store_numeric_parts(hi, lo, sc64);
                        },
                        [&] { return null_ptr; });
                  }
                  auto* ok = u.BB(fn, "numeric_out.ok");
                  CBr(u, u.And(live, u.b.CreateIsNull(stored)), overflow, ok,
                      u.UnlikelyWeights());
                  SetIP(u, ok);
                  TagAlias(u.StoreAt(u.ptr, stored, get_out_values(dest),
                                     cursor, 0, /*inbounds=*/true),
                           dest.val_alias.scope, dest.val_alias.noalias);
                  if (carry_nw) {
                    nw_io[nw_pos] =
                        append_null_bit(nw_io[nw_pos], result.is_null, bit_off);
                  }
                  return;
                }
              }
              TagAlias(u.StoreAt(u.i64, result.bits, get_out_values(dest),
                                 cursor, 0, /*inbounds=*/true),
                       dest.val_alias.scope, dest.val_alias.noalias);
              if (carry_nw) {
                nw_io[nw_pos] =
                    append_null_bit(nw_io[nw_pos], result.is_null, bit_off);
              }
            };
            if (program.outputs.empty()) {
              if (!restrict_proj0 || is_active_out(i)) {
                store(values.size() - 1, i, restrict_proj0 ? 0U : i);
              }
            } else if (has_slice || restrict_proj0) {
              const span<const size_t> rs =
                  has_slice ? slice_slots
                            : span<const size_t>{active_out_slots};
              for (size_t k = 0; k < rs.size(); ++k) {
                const size_t ri = rs[k];
                store(program.outputs[ri], ri, k);
              }
            } else {
              for (size_t j = 0; j < program.outputs.size(); ++j)
                store(program.outputs[j], j, j);
            }
          }
          if (filter) record();
          return filter ? u.b.CreateAdd(cursor, u.I64(1), "", /*HasNUW=*/true,
                                        /*HasNSW=*/false)
                        : cursor;
        };
        if (!filter) {
          Val* lane_err = BFalse(u);
          Val* bit_off = !carry_nw ? nullptr
                                   : (blk_base ? u.Sub(lane, blk_base)
                                               : u.And(lane, u.I64(63)));
          vector<Val*> next_nw = cur_nw;
          (void)project(reuse ? &lane_dirty : nullptr,
                        sink_errors ? &lane_err : nullptr, bit_off, next_nw);
          if (flat_flush_nw)
            flush_pending_if_full(lane, bit_off, next_nw, slice_slots);
          finish_lane(lane_dirty);
          vector<Val*> ret;
          ret.reserve(nw_base + body_nw_count);
          if (sink_errors) ret.push_back(u.Or(err_acc, lane_err));
          for (Val* w : next_nw) ret.push_back(w);
          return ret;
        }
        array<SsaLane, kMaxJitCols> decoded;
        Val* invalid_code = nullptr;
        // Reconstruct each physical column once, including repeated references.
        for (size_t i = 0; i < layouts.size(); ++i) {
          const PackedBinding col =
              lazy_packed_cols ? read_packed_col(i) : columns[i];
          const auto& layout = layouts[i];
          Val* last = nullptr;
          if (bounds_checked && layout.bits > 0 && !layout.fastlanes) {
            last =
                lazy_packed_cols ? u.Sub(col.bytes, u.I64(1)) : packed_last[i];
          }
          Val* code =
              layout.bits == 0
                  ? u.I64(0)
                  : EmitBitUnpackCode(u, col.codes, u.Add(col.first, lane),
                                      bounds_checked ? col.bytes : nullptr,
                                      last, layout.bits, layout.msb_first,
                                      bounds_checked, layout.fastlanes);
          auto* missing =
              packed_all_nonnull
                  ? static_cast<Val*>(BFalse(u))
                  : u.IfElse(
                        u.b.CreateIsNull(col.nulls), "nulls",
                        [&] { return BFalse(u); },
                        [&] {
                          Val* bit_idx =
                              u.Add(read_packed_null_offset(i), lane);
                          if constexpr (std::endian::native ==
                                        std::endian::little) {
                            // RunPackedSelection pre-shifted `col.nulls` by
                            // `null_offset >> 3` and reduced `null_offset` to
                            // `[0, 7]`.
                            Val* byte = load_in(u.i8, col.nulls,
                                                u.LShr(bit_idx, u.I64(3)),
                                                /*inbounds=*/true);
                            Val* sh =
                                u.b.CreateTrunc(u.And(bit_idx, u.I64(7)), u.i8);
                            return u.Ne(u.And(u.LShr(byte, sh), I8(u, 1)),
                                        I8(u, 0));
                          } else {
                            Val* word = load_in(u.i64, col.nulls,
                                                u.LShr(bit_idx, u.I64(6)),
                                                /*inbounds=*/true);
                            return u.Ne(
                                u.And(u.LShr(word, u.And(bit_idx, u.I64(63))),
                                      u.I64(1)),
                                u.I64(0));
                          }
                        });
          if (layout.dictionary) {
            if (!invalid_code) invalid_code = BFalse(u);
            decoded[i] =
                EmitDictionaryLookup(u, col.entries, col.base, code, missing,
                                     layout.msb_first, &invalid_code);
          } else if (layout.raw_double) {
            decoded[i] = {code, missing, true};
          } else {
            decoded[i] = {u.Add(col.base, code), missing};
          }
        }
        Val* filter_err = BFalse(u);
        passing =
            evaluate(*filter, filter_cols, filter_literals, filter_derived,
                     filter_imm_str_globals, filter_hoisted_num_lits, physical,
                     filter_cache, {}, packed ? decoded.data() : nullptr,
                     invalid_code, {}, {}, reuse ? &lane_dirty : nullptr,
                     sink_errors ? &filter_err : nullptr, is_dense,
                     assume_nonnull, use_opt_facts ? &filter_opt : nullptr);
        auto test = passing.back().value;
        Val* keep = invariant_filter
                        ? static_cast<Val*>(BTrue(u))
                        : u.And(u.Not(test.is_null), u.Ne(test.bits, u.I64(0)));
        if (programs.empty()) {
          // Rejected lanes overwrite only the unpublished tail.
          record();
          finish_lane(lane_dirty);
          auto* next_cursor = u.b.CreateAdd(cursor, u.Z64(keep), "",
                                            /*HasNUW=*/true, /*HasNSW=*/false);
          if (sink_errors) return {next_cursor, u.Or(err_acc, filter_err)};
          return {next_cursor};
        }
        // Projection errors are only observable on passing lanes.
        if (sink_errors) keep = u.And(u.Not(filter_err), keep);
        auto* keep_bb = u.BB(fn, "keep.t");
        auto* skip_bb = u.BB(fn, "keep.f");
        auto* merge_bb = u.BB(fn, "keep.m");
        CBr(u, keep, keep_bb, skip_bb);
        SetIP(u, keep_bb);
        Val* proj_dirty = lane_dirty;
        Val* proj_err = BFalse(u);
        Val* bo = u.And(cursor, u.I64(63));
        vector<Val*> kept_nw = cur_nw;
        auto* kept_cursor =
            project(reuse ? &proj_dirty : nullptr,
                    sink_errors ? &proj_err : nullptr, bo, kept_nw);
        flush_pending_if_full(cursor, bo, kept_nw);
        auto* keep_end = u.b.GetInsertBlock();
        Br(u, merge_bb);
        SetIP(u, skip_bb);
        Br(u, merge_bb);
        SetIP(u, merge_bb);
        auto* next_cursor =
            u.Phi2(u.i64, kept_cursor, keep_end, cursor, skip_bb);
        Val* taken_err =
            (sink_errors && proj_err != BFalse(u))
                ? u.Phi2(u.i1, proj_err, keep_end, BFalse(u), skip_bb)
                : BFalse(u);
        Val* merged_dirty =
            (reuse && proj_dirty != lane_dirty)
                ? u.Phi2(u.i1, proj_dirty, keep_end, lane_dirty, skip_bb)
                : lane_dirty;
        vector<Val*> next_nw(body_nw_count);
        for (size_t k = 0; k < body_nw_count; ++k) {
          next_nw[k] =
              kept_nw[k] == cur_nw[k]
                  ? cur_nw[k]
                  : u.Phi2(u.i64, kept_nw[k], keep_end, cur_nw[k], skip_bb);
        }
        Val* merged_err =
            sink_errors ? u.Or(err_acc, u.Or(filter_err, taken_err)) : nullptr;
        if (reuse) finish_lane(merged_dirty);
        vector<Val*> ret;
        ret.reserve(nw_base + body_nw_count);
        ret.push_back(next_cursor);
        if (sink_errors) ret.push_back(merged_err);
        for (Val* w : next_nw) ret.push_back(w);
        return ret;
      };
    };
    auto emit_packed_loop = [&](Val* begin_val, Val* end_val,
                                const vector<Val*>& loop_inits,
                                const std::string& tag, bool bounds_checked,
                                bool disable_vec_unroll) -> vector<Val*> {
      if (is_packed_edge || layouts.size() > 16) {
        return EmitLoopRegion<1U>(fn, begin_val, end_val, loop_inits, tag,
                                  make_body(bounds_checked), /*nuw_step=*/true,
                                  disable_vec_unroll);
      }
      // Check all column null pointers once in the prologue so all-nonnull
      // scalar packed loops skip per-row `col.nulls == nullptr` checks even
      // under `DisableFnLoopLicm`.
      Val* all_pk_nn = BTrue(u);
      for (size_t i = 0; i < layouts.size(); ++i) {
        Val* nptr = lazy_packed_cols ? read_packed_field(u.ptr, i, 1)
                                     : columns[i].nulls;
        all_pk_nn = u.And(all_pk_nn, u.b.CreateIsNull(nptr));
      }
      BB* nn_bb = u.BB(fn, tag + ".nn");
      BB* null_bb = u.BB(fn, tag + ".null");
      BB* done_bb = u.BB(fn, tag + ".m");
      CBr(u, all_pk_nn, nn_bb, null_bb, u.LikelyWeights());
      SetIP(u, nn_bb);
      auto nn_end =
          EmitLoopRegion<1U>(fn, begin_val, end_val, loop_inits, tag + ".nn",
                             make_body(bounds_checked, nullptr, {}, true),
                             /*nuw_step=*/true, disable_vec_unroll);
      BB* nn_exit = u.b.GetInsertBlock();
      Br(u, done_bb);
      SetIP(u, null_bb);
      auto null_end =
          EmitLoopRegion<1U>(fn, begin_val, end_val, loop_inits, tag + ".null",
                             make_body(bounds_checked, nullptr, {}, false),
                             /*nuw_step=*/true, disable_vec_unroll);
      BB* null_exit = u.b.GetInsertBlock();
      Br(u, done_bb);
      SetIP(u, done_bb);
      vector<Val*> merged;
      merged.reserve(nn_end.size());
      for (size_t i = 0; i < nn_end.size(); ++i) {
        merged.push_back(u.Phi2(nn_end[i]->getType(), nn_end[i], nn_exit,
                                null_end[i], null_exit));
      }
      return merged;
    };
    vector<Val*> end;
    if (packed && !is_packed_edge && !lazy_packed_cols &&
        unaligned_packed_count > 0) {
      // L5b + L18: keep only the safe word-level `packed.body` loop inline in
      // `outer`; delegate the optional byte-alignment head and clamped tail to
      // one shared `internal noinline cold` `packed_edge_fn` helper.
      Val* safe_end = compute_packed_safe_end();
      Val* head_end = u.I64(0);
      Val* body_end = safe_end;
      vector<Val*> cur = inits;
      LFn* edge = ensure_packed_edge_fn();
      if (unaligned_packed_count == 1) {
        const uint64_t step =
            8U / std::gcd(8U, unsigned{layouts[single_unaligned_col].bits});
        Val* rem = u.And(columns[single_unaligned_col].first, u.I64(step - 1U));
        Val* need =
            u.Sel(u.Eq(rem, u.I64(0)), u.I64(0), u.Sub(u.I64(step), rem));
        head_end = u.Sel(u.Ult(need, safe_end), need, safe_end);
        body_end = u.Add(head_end,
                         u.And(u.Sub(safe_end, head_end), u.I64(~(step - 1U))));
        BB* pre_h = u.b.GetInsertBlock();
        BB* run_h = u.BB(fn, "packed.head.call");
        BB* ok_h = u.BB(fn, "packed.head.ok");
        BB* done_h = u.BB(fn, "packed.head.done");
        CBr(u, u.Ne(head_end, u.I64(0)), run_h, done_h, u.UnlikelyWeights());
        SetIP(u, run_h);
        Val* hc =
            u.b.CreateCall(edge, {outer->getArg(0), outer->getArg(1), u.I64(0),
                                  head_end, cur[0], logical_rows_arg});
        CBr(u, u.Eq(hc, u.I64(UINT64_MAX)), overflow, ok_h,
            u.UnlikelyWeights());
        SetIP(u, ok_h);
        Br(u, done_h);
        SetIP(u, done_h);
        cur[0] = u.Phi2(u.i64, cur[0], pre_h, hc, ok_h);
      }
      cur = emit_packed_loop(head_end, body_end, cur, "packed.body",
                             /*bounds_checked=*/false,
                             /*disable_vec_unroll=*/false);
      if (sink_errors) {
        BB* ok_b = u.BB(fn, "stage.ok");
        CBr(u, cur[1], overflow, ok_b, u.UnlikelyWeights());
        SetIP(u, ok_b);
      }
      BB* run_t = u.BB(fn, "packed.tail.call");
      BB* ret_t = u.BB(fn, "packed.tail.ret");
      CBr(u, u.Ult(body_end, count_arg), run_t, ret_t, u.UnlikelyWeights());
      SetIP(u, run_t);
      auto* tc =
          u.b.CreateCall(edge, {outer->getArg(0), outer->getArg(1), body_end,
                                count_arg, cur[0], logical_rows_arg});
      tc->setTailCallKind(llvm::CallInst::TCK_Tail);
      Ret(u, tc);
      SetIP(u, ret_t);
      Ret(u, cur[0]);
      return;
    } else if (strip_mine_nw) {
      // Strip-mine full 64-row blocks (constant inner trip count 64, peeling
      // the <64 tail outside) and hoist each input null-bitmap word once per
      // 64 rows so Tier B LV avoids per-block epilogue loops and masked
      // gathers of the same bitmap word.
      auto load_blk_bm_words = [&](Val* wi) {
        vector<std::pair<Val*, Val*>> words;
        if (assume_nonnull) return words;
        words.reserve(unique_bitmaps.size());
        for (Val* bm : unique_bitmaps) {
          Val* w = u.IfElse(
              u.b.CreateIsNull(bm), "bm.w", [&] { return u.I64(0); },
              [&] { return load_in(u.i64, bm, wi, /*inbounds=*/true); });
          words.emplace_back(bm, w);
        }
        return words;
      };
      Val* full_end = u.And(count_arg, u.I64(~uint64_t{63}));
      auto full_res = EmitWord64LoopRegion(
          fn, u.I64(0), full_end, inits, loop_tag + ".w64",
          [&](Val* blk, Val* wi, const auto& ost) -> vector<Val*> {
            const auto bm_words = load_blk_bm_words(wi);
            Val* blk_end = u.b.CreateAdd(blk, u.I64(64), "", /*HasNUW=*/true,
                                         /*HasNSW=*/false);
            vector<Val*> inner_inits;
            inner_inits.reserve(nw_base + nw_count);
            if (sink_errors) inner_inits.push_back(ost[0]);
            for (size_t k = 0; k < nw_count; ++k)
              inner_inits.push_back(u.I64(0));
            auto inner_end = EmitLoopRegion<1U>(
                fn, blk, blk_end, inner_inits, loop_tag,
                make_body(/*bounds_checked=*/true, blk, bm_words),
                /*nuw_step=*/true);
            for (size_t k = 0; k < nw_count; ++k)
              store_null_word(inner_end[nw_base + k],
                              bindings[active_out_slots[k]], wi);
            if (sink_errors) return {inner_end[0]};
            return {};
          },
          /*nuw_step=*/true);
      BB* pre_tail = u.b.GetInsertBlock();
      BB* tail_bb = u.BB(fn, loop_tag + ".tail");
      BB* done_bb = u.BB(fn, loop_tag + ".done");
      CBr(u, u.Ult(full_end, count_arg), tail_bb, done_bb);
      SetIP(u, tail_bb);
      Val* tail_wi = u.LShr(full_end, u.I64(6));
      const auto tail_bm_words = load_blk_bm_words(tail_wi);
      vector<Val*> tail_inits;
      tail_inits.reserve(nw_base + nw_count);
      if (sink_errors) tail_inits.push_back(full_res[0]);
      for (size_t k = 0; k < nw_count; ++k) tail_inits.push_back(u.I64(0));
      auto tail_end = EmitLoopRegion<1U>(
          fn, full_end, count_arg, tail_inits, loop_tag + ".t",
          make_body(/*bounds_checked=*/true, full_end, tail_bm_words),
          /*nuw_step=*/true, /*disable_vec_unroll=*/true);
      for (size_t k = 0; k < nw_count; ++k)
        store_null_word(tail_end[nw_base + k], bindings[active_out_slots[k]],
                        tail_wi);
      BB* tail_exit = u.b.GetInsertBlock();
      Br(u, done_bb);
      SetIP(u, done_bb);
      if (sink_errors) {
        end = {u.Phi2(u.i1, tail_end[0], tail_exit, full_res[0], pre_tail)};
      }
    } else if (!filter && !packed && is_dense && start_arg == nullptr &&
               !is_escape_region && use_opt_facts && programs.size() == 1U &&
               programs[0]->outputs.size() >= 4U) {
      // L19 vertical slicing for wide scalar multi-root projections (e.g.
      // 7-way CASE WHEN with string calls) inside 256-row L1-hot tiles so only
      // a handful of output pointers and null-word PHIs are live per loop.
      vector<MultiRootProjGroup> mr_groups = BuildMultiRootProjGroups(
          *programs[0], &proj_opts[0], /*has_input_bms=*/!assume_nonnull,
          /*carry_out_nulls=*/carry_nw, active_root_mask);
      if (carry_nw && !mr_groups.empty()) {
        // Split validated L19 groups to 1 output per slice inside the 256-row
        // L1 tile so only 1 output pointer, 1 deferred null-bitmap pointer, and
        // 1 null-word PHI stay live per scalar loop.
        const LambScalar& p0 = *programs[0];
        const size_t n = p0.code.size();
        vector<MultiRootProjGroup> single_groups;
        vector<uint32_t> stk;
        for (const auto& orig : mr_groups) {
          for (const size_t ri : orig.roots) {
            MultiRootProjGroup g;
            g.roots.push_back(ri);
            g.needed.assign(n, 0U);
            stk.clear();
            stk.push_back(p0.outputs[ri]);
            while (!stk.empty()) {
              const uint32_t cur = stk.back();
              stk.pop_back();
              if (cur >= n || g.needed[cur] != 0U) continue;
              g.needed[cur] = 1U;
              p0.ForEachOperand(cur, [&](uint32_t ch, LambScalar::Mask) {
                if (ch < n && g.needed[ch] == 0U) stk.push_back(ch);
              });
              if (const uint32_t m = p0.MaskOf(cur);
                  m != LambScalar::kRootMask && g.needed[m - 1U] == 0U) {
                stk.push_back(m - 1U);
              }
            }
            single_groups.push_back(std::move(g));
          }
        }
        mr_groups = std::move(single_groups);
      }
      if (!mr_groups.empty()) {
        vector<Val*> tile_inits;
        if (sink_errors) tile_inits.push_back(BFalse(u));
        const auto tile_end = EmitTiledLoopRegion(
            fn, u.I64(0), count_arg, 256U, tile_inits, loop_tag + ".l19",
            [&](Val* t0, Val* t1, Val*, const auto& st) -> vector<Val*> {
              Val* cur_err = sink_errors ? static_cast<Val*>(st[0]) : nullptr;
              for (const auto& grp : mr_groups) {
                vector<Val*> s_inits;
                if (sink_errors) s_inits.push_back(cur_err);
                if (carry_nw) {
                  s_inits.insert(s_inits.end(), grp.roots.size(), u.I64(0));
                }
                const auto s_end = EmitLoopRegion<1U>(
                    fn, t0, t1, s_inits, loop_tag,
                    make_body(/*bounds_checked=*/true, nullptr, {}, false,
                              grp.roots, grp.needed),
                    /*nuw_step=*/true, /*disable_vec_unroll=*/false);
                if (sink_errors) cur_err = s_end[0];
                if (flat_flush_nw) {
                  flush_pending_tail(
                      t1, span<Val* const>(s_end).subspan(nw_base), grp.roots);
                }
              }
              if (sink_errors) return {cur_err};
              return {};
            });
        if (sink_errors) {
          auto* ok = u.BB(fn, "stage.ok");
          CBr(u, tile_end[0], overflow, ok, u.UnlikelyWeights());
          SetIP(u, ok);
        }
        Ret(u, count_arg);
        return;
      }
      for (size_t k = 0; k < nw_count; ++k) inits.push_back(u.I64(0));
      end = EmitLoopRegion<1U>(fn, u.I64(0), count_arg, inits, loop_tag,
                               make_body(/*bounds_checked=*/true),
                               /*nuw_step=*/true, /*disable_vec_unroll=*/false);
    } else {
      for (size_t k = 0; k < nw_count; ++k) inits.push_back(u.I64(0));
      // Keep the selected-row gather fallback (`stage_gen`) scalar so Tier B
      // does not emit a bloated gather-vectorized loop + epilogue in the same
      // function frame as the dense fast path.
      Val* loop_begin = start_arg != nullptr ? start_arg : u.I64(0);
      BB* pre_loop = u.b.GetInsertBlock();
      BB* skip_loop = nullptr;
      if (invariant_filter) {
        const auto& pass = filter_cache.back().value;
        BB* run_loop = u.BB(fn, loop_tag + ".run");
        skip_loop = u.BB(fn, loop_tag + ".skip");
        CBr(u, u.And(u.Not(pass.is_null), u.Ne(pass.bits, u.I64(0))), run_loop,
            skip_loop);
        SetIP(u, run_loop);
      }
      end = packed
                ? emit_packed_loop(
                      loop_begin, count_arg, inits, loop_tag,
                      /*bounds_checked=*/true,
                      /*disable_vec_unroll=*/!is_dense || start_arg != nullptr)
                : EmitLoopRegion<1U>(
                      fn, loop_begin, count_arg, inits, loop_tag,
                      make_body(/*bounds_checked=*/true), /*nuw_step=*/true,
                      /*disable_vec_unroll=*/!is_dense || start_arg != nullptr);
      if (skip_loop != nullptr) {
        BB* loop_exit = u.b.GetInsertBlock();
        Br(u, skip_loop);
        SetIP(u, skip_loop);
        for (size_t k = 0; k < end.size(); ++k) {
          end[k] =
              u.Phi2(end[k]->getType(), end[k], loop_exit, inits[k], pre_loop);
        }
      }
    }
    Val* out_count = filter ? end[0] : count_arg;
    if (sink_errors) {
      Val* end_err = end[filter ? 1 : 0];
      auto* ok = u.BB(fn, "stage.ok");
      CBr(u, end_err, overflow, ok, u.UnlikelyWeights());
      SetIP(u, ok);
    }
    if (elide_hot_nulls) {
      // Output null bitmap is elided in hot IR (`outputs[i].nulls` may be
      // nullptr; RunStage zeroes caller-supplied bitmaps in C++).
    } else if ((filter && track_nw) || flat_flush_nw) {
      flush_pending_tail(out_count, span<Val* const>(end).subspan(nw_base));
    }
    Ret(u, out_count);
  };
  // Ungrouped reduce (L9) for any lane width: folds one region of `W`-lane
  // groups into registers and, only after the error barrier, commits every
  // aggregate to its state once. `lanes` evaluates frames and direct inputs of
  // a group: `open`, `filter`, `frame`, `root`, `direct`.
  struct ReduceGroup {
    Val* idx{};   // Input ordinal of the first lane.
    Val* rows{};  // Physical rows when selected (null: contiguous from `idx`).
    Val* live{};  // Lanes observed so far (null: all W).
  };
  auto emit_reduce = [&](unsigned W, const std::string& tag, auto&& lanes) {
    using enum JitStageAggKind;
    const size_t na = reduce_aggs.size();
    const bool vec = W > 1U;
    auto* f64_ty = u.b.getDoubleTy();
    auto* i128_ty = u.b.getInt128Ty();
    auto lane_ty = [&](Ty* t) -> Ty* {
      return vec ? llvm::FixedVectorType::get(t, W) : t;
    };
    auto ci = [&](uint64_t v) -> Val* {
      return llvm::ConstantInt::get(lane_ty(u.i64), v);
    };
    Val* no_lane = llvm::ConstantInt::getFalse(lane_ty(u.i1));
    auto lane_bits = [&](Val* mask) -> Val* {
      return vec ? u.Z64(u.b.CreateBitCast(mask, u.b.getIntNTy(W)))
                 : u.Z64(mask);
    };
    auto lane_count = [&](Val* mask) -> Val* {
      if (!vec) return u.Z64(mask);
      Ty* mt = u.b.getIntNTy(W);
      return u.Z64(u.b.CreateCall(u.Intrinsic(Intr::ctpop, {mt}),
                                  {u.b.CreateBitCast(mask, mt)}));
    };
    auto lane_at = [&](Val* v, unsigned k) -> Val* {
      return vec ? u.b.CreateExtractElement(v, u.I64(k)) : v;
    };
    auto sum_lanes = [&](Val* v) -> Val* {
      return vec ? static_cast<Val*>(u.b.CreateAddReduce(v)) : v;
    };
    auto r_byte = [&](Val* base, uint32_t off) -> Val* {
      return off == 0 ? base : u.b.CreateInBoundsGEP(u.i8, base, u.I64(off));
    };
    auto load_rdesc = [&](Ty* ty, size_t off) -> Val* {
      auto* ld = u.b.CreateLoad(
          ty, u.b.CreateInBoundsGEP(u.i8, reduce_desc, u.I64(off)));
      TagAlias(ld, in_scope_md, in_noalias_md);
      return ld;
    };
    auto r_load = [&](Ty* ty, Val* ptr) -> Val* {
      auto* ld = u.b.CreateLoad(ty, ptr);
      TagAlias(ld, reduce_state_alias.scope, reduce_state_alias.noalias);
      return ld;
    };
    auto r_store = [&](Val* v, Val* ptr, unsigned align = 0) {
      auto* st = u.b.CreateStore(v, ptr);
      if (align > 0) st->setAlignment(llvm::Align(align));
      TagAlias(st, reduce_state_alias.scope, reduce_state_alias.noalias);
    };
    auto r_bit_ptr = [&](Val* rec, uint16_t bit) {
      return r_byte(rec, reduce_layout.non_empty_offset +
                             (static_cast<uint32_t>(bit >> 6) * 8U));
    };
    auto r_set_bit = [&](Val* rec, uint16_t bit, Val* cond) {
      Val* p = r_bit_ptr(rec, bit);
      r_store(u.Or(r_load(u.i64, p),
                   u.Sel(cond, u.I64(uint64_t{1} << (bit & 63U)), u.I64(0))),
              p);
    };
    // Adds `add[a]` to every COUNT of the state (exiting on overflow before
    // anything is published) and returns the new values.
    auto checked_counts = [&](Val* st_ptr, span<Val* const> add) {
      vector<Val*> out(na, nullptr);
      for (size_t a = 0; a < na; ++a) {
        const auto& f = reduce_layout.fields[a];
        if (!f.has_count) continue;
        Val* c0 = r_load(u.i64, r_byte(st_ptr, f.count_offset));
        auto [nc, ovf] = EmitOvf(u, Intr::sadd_with_overflow, c0, add[a]);
        out[a] = nc;
        BB* cok = u.BB(fn, "r.cok");
        CBr(u, ovf, overflow, cok, u.UnlikelyWeights());
        SetIP(u, cok);
      }
      return out;
    };
    auto commit_count = [&](size_t a, Val* st_ptr, Val* new_cnt, Val* any) {
      const auto& f = reduce_layout.fields[a];
      if (f.has_count) {
        r_store(new_cnt, r_byte(st_ptr, f.count_offset));
      } else if (f.needs_non_empty_bit) {
        r_set_bit(st_ptr, f.non_empty_bit, any);
      }
    };
    // P0-2a: an unfiltered COUNT(*)-only reduce needs no row loop.
    if (!filter && programs.empty() && !reduce_aggs.empty() &&
        std::ranges::all_of(reduce_aggs, [](const StageAggBinding& ab) {
          return ab.spec.kind == kCountStar;
        })) {
      Val* total = u.Sel(u.Ult(start_arg, count_arg),
                         u.Sub(count_arg, start_arg), u.I64(0));
      Val* st_ptr = load_rdesc(u.ptr, offsetof(ReduceDesc, state_buf));
      const auto new_cnt = checked_counts(st_ptr, vector<Val*>(na, total));
      for (size_t a = 0; a < na; ++a)
        commit_count(a, st_ptr, new_cnt[a], u.Ne(total, u.I64(0)));
      Ret(u, total);
      return;
    }
    // Loop state [0] packs one error bit plus seen/wseen/wnnz per aggregate
    // (na <= kMaxReduceStageAggs == 16 => 49 bits) into a single accumulator:
    // on AVX-512 each update is one masked `vporq`, with no loop-carried
    // k-masks and no i1 GPR pressure across the cold out-of-window blocks.
    static_assert(1U + 3U * kMaxReduceStageAggs <= 64U);
    constexpr uint64_t kErrBit = uint64_t{1};
    auto flag_bit = [](size_t a, unsigned which) constexpr -> uint64_t {
      return uint64_t{1} << (1U + 3U * a + which);
    };
    constexpr unsigned kSeen = 0;
    constexpr unsigned kWinSeen = 1;
    constexpr unsigned kWinNnz = 2;
    auto set_flag = [&](Val* flags, Val* cond, uint64_t mask) -> Val* {
      return cond == no_lane ? flags
                             : u.Sel(cond, u.Or(flags, ci(mask)), flags);
    };
    struct SlotInfo {
      bool needs_cnt{false};
      bool needs_seen{false};
      size_t cnt_ord{0};
      size_t s0{0};
    };
    vector<SlotInfo> sinfo(na);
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
    // Each tile holds <= kWindowMaxRows (1024) rows, so four 16-bit non-null
    // counters share one GPR without carry.
    static_assert(ExactF64Sum::kWindowMaxRows <= 0xFFFFU);
    vector<Val*> zero{ci(0)};
    const size_t matched_slot = zero.size();
    if (filter) zero.push_back(u.I64(0));
    const size_t cnt_base = zero.size();
    zero.insert(zero.end(), (num_cnts + 3U) / 4U, u.I64(0));
    for (size_t a = 0; a < na; ++a) {
      const auto kind = reduce_aggs[a].spec.kind;
      sinfo[a].s0 = zero.size();
      if (kind == kSumInt64 || kind == kSumDouble) {
        // SUM(INT64): 128-bit lo/hi. SUM(DOUBLE): two or three K5b limbs.
        const size_t limbs =
            kind == kSumDouble && !reduce_two_limb ? size_t{3} : size_t{2};
        zero.insert(zero.end(), limbs, ci(0));
      } else if (kind == kMinInt64 || kind == kMaxInt64) {
        zero.push_back(ci(U64(kind == kMinInt64 ? kI64Max : kI64Min)));
      } else if (kind == kMinDouble || kind == kMaxDouble) {
        const double inf = std::numeric_limits<double>::infinity();
        zero.push_back(llvm::ConstantFP::get(lane_ty(f64_ty),
                                             kind == kMinDouble ? inf : -inf));
      }
    }
    auto cnt_shift = [](size_t ord) { return uint64_t{(ord & 3U) * 16U}; };
    // Appends the out-of-window lanes of a SUM(DOUBLE) to the miss buffer. All
    // inline (no calls), so live ZMM accumulators are never clobbered.
    auto append_oow = [&](size_t a, Val* bits, Val* oow) {
      Val* mask = lane_bits(oow);
      BB* ob = u.BB(fn, "k5b.oow");
      BB* okb = u.BB(fn, "k5b.ok");
      CBr(u, u.Ne(mask, u.I64(0)), ob, okb, u.UnlikelyWeights());
      SetIP(u, ob);
      Val* mb = load_rdesc(u.ptr, offsetof(ReduceDesc, miss_buf));
      BB* ob_chk = u.BB(fn, "k5b.chk");
      CBr(u, u.b.CreateIsNull(mb), overflow, ob_chk, u.UnlikelyWeights());
      SetIP(u, ob_chk);
      Val* cnt_p = r_byte(mb, offsetof(ExactF64MissBuf, count));
      Val* cnt = u.Z64(r_load(u.i32, cnt_p));
      Val* cap =
          u.Z64(r_load(u.i32, r_byte(mb, offsetof(ExactF64MissBuf, capacity))));
      Val* need = u.b.CreateAdd(
          cnt, u.b.CreateCall(u.Intrinsic(Intr::ctpop, {u.i64}), {mask}), "",
          true, false);
      BB* ob_wr = u.BB(fn, "k5b.wr");
      CBr(u, u.Ult(cap, need), overflow, ob_wr, u.UnlikelyWeights());
      SetIP(u, ob_wr);
      Val* scr = load_rdesc(u.ptr, offsetof(ReduceDesc, oow_scratch));
      r_store(bits, scr, 64);
      Val* bp = r_load(u.ptr, r_byte(mb, offsetof(ExactF64MissBuf, bits)));
      Val* ap = r_load(u.ptr, r_byte(mb, offsetof(ExactF64MissBuf, agg_idx)));
      BB* lp = u.BB(fn, "k5b.lp");
      BB* ld_bb = u.BB(fn, "k5b.ld");
      Br(u, lp);
      SetIP(u, lp);
      auto* mp = u.b.CreatePHI(u.i64, 2);
      auto* cp = u.b.CreatePHI(u.i64, 2);
      mp->addIncoming(mask, ob_wr);
      cp->addIncoming(cnt, ob_wr);
      Val* v = r_load(u.i64, u.b.CreateInBoundsGEP(u.i64, scr, u.Cttz(mp)));
      r_store(v, u.b.CreateInBoundsGEP(u.i64, bp, cp));
      r_store(u.b.getInt16(static_cast<uint16_t>(a)),
              u.b.CreateInBoundsGEP(u.i16, ap, cp));
      Val* nm = u.And(mp, u.Sub(mp, u.I64(1)));
      Val* nc = u.b.CreateAdd(cp, u.I64(1), "", true, false);
      mp->addIncoming(nm, lp);
      cp->addIncoming(nc, lp);
      CBr(u, u.Ne(nm, u.I64(0)), lp, ld_bb);
      SetIP(u, ld_bb);
      Val* mb2 = load_rdesc(u.ptr, offsetof(ReduceDesc, miss_buf));
      r_store(u.b.CreateTrunc(nc, u.i32),
              r_byte(mb2, offsetof(ExactF64MissBuf, count)));
      Br(u, okb);
      SetIP(u, okb);
    };

    vector<Val*> cur;
    vector<Val*> at_filter;
    ReduceGroup g;
    BB* pre_agg = nullptr;
    BB* done_agg = nullptr;
    auto fold = [&](size_t a) {
      const auto& ab = reduce_aggs[a];
      const auto& si = sinfo[a];
      const auto kind = ab.spec.kind;
      if (kind == kCountStar) return;
      SsaLane x;
      if (ab.expr_index == StageAggBinding::kDirectInput) {
        x = lanes.direct(a, g, kind != kCountExpr);
      } else {
        const auto& prog = *programs[ab.expr_index];
        x = lanes.root(ab.expr_index,
                       prog.outputs.empty()
                           ? static_cast<uint32_t>(prog.code.size() - 1U)
                           : prog.outputs[ab.root_index]);
      }
      Val* act = u.Not(x.is_null);
      if (g.live != nullptr) act = u.b.CreateLogicalAnd(g.live, act);
      Val** acc = &cur[std::min(si.s0, cur.size() - 1U)];
      switch (kind) {
        case kCountStar:
        case kCountExpr:
          break;
        case kSumInt64: {
          Val* lo = u.Sel(act, x.bits, ci(0));
          Val* sum = u.Add(acc[0], lo);
          Val* carry = LaneZ(u, u.Ult(sum, acc[0]), sum);
          acc[1] = u.Add(u.Add(acc[1], u.b.CreateAShr(lo, ci(63))), carry);
          acc[0] = sum;
          break;
        }
        case kMinInt64:
        case kMaxInt64: {
          Val* better =
              kind == kMinInt64 ? u.Slt(x.bits, acc[0]) : u.Sgt(x.bits, acc[0]);
          acc[0] = u.Sel(u.b.CreateLogicalAnd(act, better), x.bits, acc[0]);
          break;
        }
        case kMinDouble:
        case kMaxDouble: {
          Val* f = u.b.CreateBitCast(x.bits, lane_ty(f64_ty));
          cur[0] = set_flag(cur[0],
                            u.b.CreateLogicalAnd(act, u.b.CreateFCmpUNO(f, f)),
                            kErrBit);
          Val* better = kind == kMinDouble ? u.b.CreateFCmpOLT(f, acc[0])
                                           : u.b.CreateFCmpOGT(f, acc[0]);
          acc[0] = u.Sel(u.b.CreateLogicalAnd(act, better), f, acc[0]);
          break;
        }
        case kSumDouble: {
          const auto step = EmitK5bWindowStep(
              u, W, x.bits, act, lanes.window(a),
              {acc[0], acc[1], reduce_two_limb ? nullptr : acc[2], no_lane,
               no_lane, nullptr},
              reduce_two_limb, /*split_oow=*/true);
          acc[0] = step.l0;
          acc[1] = step.l1;
          if (!reduce_two_limb) acc[2] = step.l2;
          cur[0] = set_flag(cur[0], step.seen, flag_bit(a, kWinSeen));
          cur[0] = set_flag(cur[0], step.nnz, flag_bit(a, kWinNnz));
          append_oow(a, x.bits, step.oow);
          break;
        }
      }
      if (si.needs_cnt) {
        Val*& word = cur[cnt_base + (si.cnt_ord >> 2U)];
        word = u.b.CreateAdd(
            word, u.Shl(lane_count(act), u.I64(cnt_shift(si.cnt_ord))), "",
            true, false);
      }
      if (si.needs_seen) cur[0] = set_flag(cur[0], act, flag_bit(a, kSeen));
    };
    const size_t filter_off = filter ? 1U : 0U;
    // P1-2(a): the predicate mask feeds the masked aggregate updates directly
    // (no selection vector, no gathers); all-false groups skip them. Any error
    // latches kErrBit and the caller replays the batch.
    vector<Val*> res = EmitRegion(
        W, fn, stage_ir, 0, static_cast<uint32_t>(stage_ir.ops.size()),
        start_arg, count_arg, zero, tag,
        RegionHooks{
            .begin = [&](Val* idx, const auto& st) {
              cur.assign(st.begin(), st.end());
              g = lanes.open(idx);
              done_agg = nullptr;
            },
            .filter = [&](const StageProgram::Op&) {
              auto [pass, err] = lanes.filter(g);
              if (g.live != nullptr) {
                pass = u.Sel(g.live, pass, no_lane);
                err = u.Sel(g.live, err, no_lane);
              }
              if (err != no_lane) {
                cur[0] = set_flag(cur[0], err, kErrBit);
                pass = u.Sel(err, no_lane, pass);
              }
              cur[matched_slot] = u.b.CreateAdd(
                  cur[matched_slot], lane_count(pass), "", true, false);
              g.live = pass;
              at_filter = cur;
              pre_agg = u.b.GetInsertBlock();
              BB* do_agg = u.BB(fn, tag + ".agg");
              done_agg = u.BB(fn, tag + ".next");
              CBr(u, u.Ne(lane_bits(pass), u.I64(0)), do_agg, done_agg);
              SetIP(u, do_agg);
            },
            .project = [&](const StageProgram::Op& op) {
              Val* err = lanes.frame(op.scalar_id - filter_off, g);
              if (err == no_lane) return;
              if (g.live != nullptr) err = u.b.CreateLogicalAnd(g.live, err);
              cur[0] = set_flag(cur[0], err, kErrBit);
            },
            .agg_update = [&](const StageProgram::Op& op) {
              fold(op.scalar_id);
            },
            .end = [&] {
              if (done_agg == nullptr) return cur;
              BB* agg_end = u.b.GetInsertBlock();
              Br(u, done_agg);
              SetIP(u, done_agg);
              for (size_t k = 0; k < cur.size(); ++k) {
                if (cur[k] == at_filter[k]) continue;
                cur[k] = u.Phi2(cur[k]->getType(), at_filter[k], pre_agg,
                                cur[k], agg_end);
              }
              return cur;
            },
        });

    // Error barrier, then publication.
    Val* flags = vec ? static_cast<Val*>(u.b.CreateOrReduce(res[0])) : res[0];
    auto flag_set = [&](uint64_t mask) {
      return u.Ne(u.And(flags, u.I64(mask)), u.I64(0));
    };
    BB* ok_err = u.BB(fn, "r.ok");
    CBr(u, flag_set(kErrBit), overflow, ok_err, u.UnlikelyWeights());
    SetIP(u, ok_err);
    Val* matched = filter ? res[matched_slot] : u.Sub(count_arg, start_arg);
    vector<Val*> add_cnt(na, matched);
    vector<Val*> new_cnt(na, nullptr);
    bool any_has_count = false;
    bool any_state_touch = !reduce_all_sum_double;
    for (size_t a = 0; a < na; ++a) {
      const auto& f = reduce_layout.fields[a];
      any_has_count |= f.has_count;
      any_state_touch |= f.has_count || f.needs_non_empty_bit;
      if (sinfo[a].needs_cnt) {
        const size_t ord = sinfo[a].cnt_ord;
        add_cnt[a] =
            u.And(u.LShr(res[cnt_base + (ord >> 2U)], u.I64(cnt_shift(ord))),
                  u.I64(0xFFFFU));
      }
    }
    Val* st_ptr = any_state_touch
                      ? load_rdesc(u.ptr, offsetof(ReduceDesc, state_buf))
                      : nullptr;
    if (any_has_count && !reduce_all_sum_double) {
      new_cnt = checked_counts(st_ptr, add_cnt);
    } else if (any_has_count) {
      // SUM(DOUBLE)-only stages may run without a state buffer.
      BB* pre = u.b.GetInsertBlock();
      BB* chk = u.BB(fn, "r.cst");
      BB* skip = u.BB(fn, "r.cst.d");
      CBr(u, u.b.CreateIsNotNull(st_ptr), chk, skip);
      SetIP(u, chk);
      new_cnt = checked_counts(st_ptr, add_cnt);
      BB* chk_end = u.b.GetInsertBlock();
      Br(u, skip);
      SetIP(u, skip);
      for (Val*& c : new_cnt) {
        if (c != nullptr) c = u.Phi2(u.i64, c, chk_end, u.I64(0), pre);
      }
    }
    Val* ko_base = reduce_any_sum_double
                       ? load_rdesc(u.ptr, offsetof(ReduceDesc, k5b_out))
                       : nullptr;
    for (size_t a = 0; a < na; ++a) {
      const auto kind = reduce_aggs[a].spec.kind;
      const auto& f = reduce_layout.fields[a];
      const size_t s0 = sinfo[a].s0;
      auto any_valid = [&]() -> Val* {
        if (f.has_count) return u.Ne(add_cnt[a], u.I64(0));
        if (sinfo[a].needs_seen) return flag_set(flag_bit(a, kSeen));
        return u.Ne(matched, u.I64(0));
      };
      // True iff earlier batches already fed this state.
      auto prior_valid = [&]() -> Val* {
        if (f.has_count) {
          return u.Ne(r_load(u.i64, r_byte(st_ptr, f.count_offset)), u.I64(0));
        }
        return u.Ne(u.And(r_load(u.i64, r_bit_ptr(st_ptr, f.non_empty_bit)),
                          u.I64(uint64_t{1} << (f.non_empty_bit & 63U))),
                    u.I64(0));
      };
      switch (kind) {
        case kCountStar:
        case kCountExpr:
          commit_count(a, st_ptr, new_cnt[a], BTrue(u));
          break;
        case kSumInt64: {
          auto wide = [&](Val* lo, Val* hi) {
            return u.Or(u.b.CreateZExt(lo, i128_ty),
                        u.Shl(u.b.CreateSExt(hi, i128_ty),
                              llvm::ConstantInt::get(i128_ty, 64)));
          };
          Val* sum = llvm::ConstantInt::get(i128_ty, 0);
          for (unsigned k = 0; k < W; ++k)
            sum =
                u.Add(sum, wide(lane_at(res[s0], k), lane_at(res[s0 + 1], k)));
          Val* lo_p = r_byte(st_ptr, f.value_offset);
          Val* hi_p = r_byte(st_ptr, f.high_offset);
          Val* prior = wide(r_load(u.i64, lo_p), r_load(u.i64, hi_p));
          Val* tot = u.Add(
              u.Sel(prior_valid(), prior, llvm::ConstantInt::get(i128_ty, 0)),
              sum);
          r_store(u.b.CreateTrunc(tot, u.i64), lo_p);
          r_store(u.b.CreateTrunc(u.b.CreateLShr(tot, 64), u.i64), hi_p);
          commit_count(a, st_ptr, new_cnt[a], any_valid());
          break;
        }
        case kMinInt64:
        case kMaxInt64:
        case kMinDouble:
        case kMaxDouble: {
          const bool is_min = kind == kMinInt64 || kind == kMinDouble;
          const bool is_fp = kind == kMinDouble || kind == kMaxDouble;
          auto better = [&](Val* x, Val* y) {
            if (is_fp)
              return is_min ? u.b.CreateFCmpOLT(x, y) : u.b.CreateFCmpOGT(x, y);
            return is_min ? u.Slt(x, y) : u.Sgt(x, y);
          };
          Val* best = lane_at(res[s0], 0);
          for (unsigned k = 1; k < W; ++k) {
            Val* x = lane_at(res[s0], k);
            best = u.Sel(better(x, best), x, best);
          }
          Val* any = any_valid();
          Val* p = r_byte(st_ptr, f.value_offset);
          Val* prior = r_load(u.i64, p);
          Val* prior_v = is_fp ? u.b.CreateBitCast(prior, f64_ty) : prior;
          Val* take = u.b.CreateLogicalAnd(
              any,
              u.b.CreateLogicalOr(u.Not(prior_valid()), better(best, prior_v)));
          r_store(
              u.Sel(take, is_fp ? u.b.CreateBitCast(best, u.i64) : best, prior),
              p);
          commit_count(a, st_ptr, new_cnt[a], any);
          break;
        }
        case kSumDouble: {
          if (f.has_count || f.needs_non_empty_bit) {
            Val* any = any_valid();
            BB* ms = u.BB(fn, "r.ms");
            BB* md = u.BB(fn, "r.md");
            CBr(u,
                reduce_all_sum_double ? u.b.CreateIsNotNull(st_ptr) : BTrue(u),
                ms, md);
            SetIP(u, ms);
            commit_count(a, st_ptr, new_cnt[a], any);
            Br(u, md);
            SetIP(u, md);
          }
          Val* ko =
              r_byte(ko_base, static_cast<uint32_t>(a * sizeof(ReduceK5bOut)));
          Val* kflg = u.Sel(flag_set(flag_bit(a, kWinSeen)),
                            u.Sel(flag_set(flag_bit(a, kWinNnz)),
                                  u.I64(ExactF64Sum::kFlagSeen |
                                        ExactF64Sum::kFlagNonNegativeZero),
                                  u.I64(ExactF64Sum::kFlagSeen)),
                            u.I64(0));
          r_store(sum_lanes(res[s0]), r_byte(ko, offsetof(ReduceK5bOut, l0)));
          r_store(sum_lanes(res[s0 + 1]),
                  r_byte(ko, offsetof(ReduceK5bOut, l1)));
          r_store(reduce_two_limb ? static_cast<Val*>(u.I64(0))
                                  : sum_lanes(res[s0 + 2]),
                  r_byte(ko, offsetof(ReduceK5bOut, l2)));
          r_store(kflg, r_byte(ko, offsetof(ReduceK5bOut, flags)));
          break;
        }
      }
    }
    Ret(u, matched);
  };
  // Per-aggregate fields of the reduce descriptor.
  auto load_reduce_field = [&](Ty* ty, size_t off) -> Val* {
    auto* ld = u.b.CreateLoad(
        ty, u.b.CreateInBoundsGEP(u.i8, reduce_desc, u.I64(off)));
    TagAlias(ld, in_scope_md, in_noalias_md);
    return ld;
  };
  auto load_dvals = [&](size_t a) {
    return load_reduce_field(u.ptr,
                             offsetof(ReduceDesc, dvals) + a * sizeof(void*));
  };
  auto load_dnulls = [&](size_t a) {
    return load_reduce_field(u.ptr,
                             offsetof(ReduceDesc, dnulls) + a * sizeof(void*));
  };
  auto load_window = [&](size_t a) -> Val* {
    return u.b.CreateSExt(load_reduce_field(u.i32, offsetof(ReduceDesc, w0) +
                                                       a * sizeof(int32_t)),
                          u.i64);
  };
  // M1 explicit fixed-width SIMD (<W x T>, W ∈ {2,4,8} divisor of 64) with
  // L10 Word64MaskSkip per 64-row block. Routes through Tier A with
  // `llvm.loop.vectorize.enable = false`, zero fast-math flags, zero
  // `!invariant.load`, trap-sanitized inactive lanes, and a single post-loop
  // error exit. Selected (`selection != nullptr`) reuses `stage_gen`.
  auto emit_simd_dense = [&] {
    using enum LambScalar::Kind;
    using DK = LambScalar::DerivedKind;
    using SF = ScalarFunctionId;
    const unsigned W = simd_width;
    const string_view tgt_feats =
        jit_detail::SharedOrcJitEngine::Global().TargetFeatures();
    Ty* v64 = llvm::FixedVectorType::get(u.i64, W);
    Ty* v32 = llvm::FixedVectorType::get(u.i32, W);
    Ty* vf64 = llvm::FixedVectorType::get(u.b.getDoubleTy(), W);
    Ty* v1 = llvm::FixedVectorType::get(u.i1, W);
    Ty* mask_int_ty = u.b.getIntNTy(W);
    auto splat64 = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto splat32 = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto splat1 = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto splatf = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto vi64 = [&](uint64_t c) { return splat64(u.I64(c)); };
    auto vi32 = [&](uint32_t c) { return splat32(u.I32(c)); };
    auto vi1 = [&](bool c) { return splat1(c ? BTrue(u) : BFalse(u)); };
    auto vf = [&](double c) {
      return splatf(llvm::ConstantFP::get(u.b.getDoubleTy(), c));
    };
    Val* vf_inf =
        splatf(llvm::ConstantFP::getInfinity(u.b.getDoubleTy(), false));
    llvm::SmallVector<llvm::Constant*, 8> ramp_elems;
    llvm::SmallVector<int, 8> slice_lo_mask;
    llvm::SmallVector<int, 8> slice_hi_mask;
    for (unsigned k = 0; k < W; ++k) {
      ramp_elems.push_back(u.I32(k));
      slice_lo_mask.push_back(static_cast<int>(2U * k));
      slice_hi_mask.push_back(static_cast<int>(2U * k + 1U));
    }
    Val* ramp32 = llvm::ConstantVector::get(ramp_elems);
    Ty* v2w64 = llvm::FixedVectorType::get(u.i64, W * 2U);

    // E20 + E18: typed lane (`v` is `<W x double>` when `is_double`, `<W x
    // i64>`
    // `{len, pfx4}` when `is_slice` with `slice_hi` holding `{inlined_tail8 |
    // ptr_bits}` and `slice_base` preserving pure pointer provenance with zero
    // `inttoptr`, else `<W x i64>`). Strictly zero fast-math flags.
    struct VecLane {
      Val* v{};
      Val* is_null{};
      bool is_double{};
      bool is_slice{};
      Val* slice_hi{};
      Val* slice_base{};
      Val* slice_lit_inl{};
      bool slice_always_inl{};
      bool slice_never_inl{};
    };
    struct VecChecked {
      VecLane value;
      Val* failed{};
    };
    auto to_vf64 = [&](const VecLane& x) -> Val* {
      return x.is_double ? x.v : u.b.CreateSIToFP(x.v, vf64);
    };
    // Bridges to the shared lane-width-agnostic operator core.
    auto to_ssa = [](const VecLane& x) -> SsaLane {
      return {x.v, x.is_null, x.is_double};
    };
    auto from_ssa = [&](const SsaLane& x) -> VecLane {
      const bool as_fp = x.is_double && !x.bits->getType()->isFPOrFPVectorTy();
      return {as_fp ? u.b.CreateBitCast(x.bits, vf64) : x.bits, x.is_null,
              x.is_double};
    };
    auto as_i64 = [&](const VecLane& x) -> Val* {
      return x.is_double ? u.b.CreateBitCast(x.v, v64) : x.v;
    };
    auto as_bits_v = [&](Val* x) -> Val* {
      return x->getType()->isFPOrFPVectorTy() ? u.b.CreateBitCast(x, v64) : x;
    };
    auto fabs_v = [&](Val* f) -> Val* {
      return u.b.CreateCall(u.Intrinsic(Intr::fabs, {vf64}), {f});
    };
    auto is_inf_f = [&](Val* f) -> Val* {
      return u.b.CreateFCmpOEQ(fabs_v(f), vf_inf);
    };
    auto is_fin_f = [&](Val* f) -> Val* {
      return u.b.CreateFCmpOLT(fabs_v(f), vf_inf);
    };
    auto is_i1_false = [&](Val* x) -> bool { return x == vi1(false); };
    auto load_bm_word = [&](Val* bm, Val* word_idx) -> Val* {
      return u.IfElse(
          u.b.CreateIsNull(bm), "vbm.null", [&]() -> Val* { return u.I64(0); },
          [&]() -> Val* {
            return load_in(u.i64, bm, word_idx, /*inbounds=*/true);
          });
    };
    auto bm_slice = [&](Val* bm_word, Val* bit_off) -> Val* {
      if (!bm_word) return vi1(false);
      Val* shifted = u.LShr(bm_word, bit_off);
      return u.b.CreateBitCast(u.b.CreateTrunc(shifted, mask_int_ty), v1);
    };
    auto load_bm_slice_at = [&](Val* bm, Val* lane_base) -> Val* {
      return u.IfElse(
          u.b.CreateIsNull(bm), "rbm.0", [&]() -> Val* { return vi1(false); },
          [&]() -> Val* {
            if (W <= 8U) {
              Val* b = load_in(u.i8, bm, u.LShr(lane_base, u.I64(3)),
                               /*inbounds=*/true);
              if (W < 8U) {
                Val* sh = u.b.CreateTrunc(u.And(lane_base, u.I64(7)), u.i8);
                b = u.b.CreateLShr(b, sh);
              }
              Val* m = (W == 8U) ? b : u.b.CreateTrunc(b, mask_int_ty);
              return u.b.CreateBitCast(m, v1);
            }
            Val* w = load_in(u.i64, bm, u.LShr(lane_base, u.I64(6)),
                             /*inbounds=*/true);
            return bm_slice(w, u.And(lane_base, u.I64(63)));
          });
    };
    auto pack_mask = [&](Val* vkeep) -> Val* {
      return u.b.CreateZExt(u.b.CreateBitCast(vkeep, mask_int_ty), u.i64);
    };
    auto popcnt_mask = [&](Val* vkeep) -> Val* {
      Val* mi = u.b.CreateBitCast(vkeep, mask_int_ty);
      return u.b.CreateZExt(
          u.b.CreateCall(u.Intrinsic(Intr::ctpop, {mask_int_ty}), {mi}), u.i64);
    };
    auto load_vec_lane = [&](bool flt, Val* base, Val* idx,
                             unsigned vec_align = alignof(int64_t)) -> Val* {
      Val* p = u.b.CreateInBoundsGEP(u.i64, base, idx);
      auto* ld = u.b.CreateLoad(flt ? vf64 : v64, p);
      ld->setAlignment(llvm::Align(vec_align));
      return ld;
    };
    auto gather_vec_lane = [&](bool flt, Val* base, Val* rows,
                               Val* mask) -> Val* {
      Val* ptrs = u.b.CreateInBoundsGEP(u.i64, base, rows);
      Val* passthru = flt ? vf(0.0) : vi64(0);
      auto* g =
          u.b.CreateMaskedGather(flt ? vf64 : v64, ptrs,
                                 llvm::Align(alignof(int64_t)), mask, passthru);
      TagAlias(g, in_scope_md, in_noalias_md);
      return g;
    };
    auto gather_bm_at = [&](Val* bm, Val* rows, Val* mask) -> Val* {
      return u.IfElse(
          u.b.CreateIsNull(bm), "gbm.0", [&]() -> Val* { return vi1(false); },
          [&]() -> Val* {
            Val* widx = u.b.CreateLShr(rows, vi64(6));
            Val* bidx = u.b.CreateAnd(rows, vi64(63));
            Val* ptrs = u.b.CreateInBoundsGEP(u.i64, bm, widx);
            auto* words = u.b.CreateMaskedGather(
                v64, ptrs, llvm::Align(alignof(uint64_t)), mask, vi64(0));
            TagAlias(words, in_scope_md, in_noalias_md);
            Val* bit = u.b.CreateAnd(u.b.CreateLShr(words, bidx), vi64(1));
            return u.b.CreateICmpNE(bit, vi64(0));
          });
    };
    auto store_vec_lane = [&](const VecLane& x, Val* base, Val* idx,
                              unsigned vec_align = alignof(int64_t)) {
      Val* p = u.b.CreateInBoundsGEP(u.i64, base, idx);
      auto* st = u.b.CreateStore(x.v, p);
      st->setAlignment(llvm::Align(vec_align));
    };
    auto append_vec_null = [&](Val* cur_word, Val* vnull, Val* off) -> Val* {
      if (is_i1_false(vnull)) return cur_word;
      return u.Or(cur_word, u.Shl(pack_mask(vnull), off));
    };
    auto make_row_vec = [&](Val* lane_base) -> Val* {
      return u.b.CreateAdd(splat32(u.b.CreateTrunc(lane_base, u.i32)), ramp32);
    };
    auto store_vec_rows = [&](Val* cursor, Val* lane_base) {
      Val* p = u.b.CreateInBoundsGEP(u.i32, logical_rows_arg, cursor);
      auto* st = u.b.CreateStore(make_row_vec(lane_base), p);
      st->setAlignment(llvm::Align(alignof(uint32_t)));
    };
    auto emit_compress_rows = [&](Val* cursor, Val* lane_base, Val* keep_v) {
      // `cursor <= lane_base` and `lane_base + W <= full_end <= count_arg`.
      EmitCompressStore(u, fn, make_row_vec(lane_base), logical_rows_arg,
                        cursor, keep_v, W, /*is_64=*/false, tgt_feats);
    };
    auto emit_compress_val = [&](const VecLane& x, Val* dst_base, Val* cursor,
                                 Val* keep_v) {
      EmitCompressStore(u, fn, as_bits_v(x.v), dst_base, cursor, keep_v, W,
                        /*is_64=*/true, tgt_feats);
    };
    // Portable branchless compaction of `W` null bits under `keep_mask` into
    // the low `popcnt(keep_mask)` bits of a uint64_t word (S7 band 2).
    auto compact_null_bits = [&](Val* keep_bits, Val* vnull) -> Val* {
      if (is_i1_false(vnull)) return u.I64(0);
      Val* null_bits = pack_mask(vnull);
      Val* out = u.I64(0);
      Val* pos = u.I64(0);
      for (unsigned j = 0; j < W; ++j) {
        Val* kb =
            u.And(j == 0 ? keep_bits : u.LShr(keep_bits, u.I64(j)), u.I64(1));
        Val* nb =
            u.And(j == 0 ? null_bits : u.LShr(null_bits, u.I64(j)), u.I64(1));
        out = u.Or(out, u.Shl(u.And(nb, kb), pos));
        pos = u.Add(pos, kb);
      }
      return out;
    };
    // Appends `k` (in [0, W], W <= 8) packed bits into `pending[o]` at `cur`,
    // flushing the full 64-bit word whenever `bo + k >= 64`.
    auto append_compacted_nulls = [&](Val* cur, Val* k_cnt, Val* keep_bits,
                                      const vector<Val*>& vnulls,
                                      vector<Val*>& pending) {
      if (pending.empty()) return;
      Val* wi = u.LShr(cur, u.I64(6));
      Val* bo = u.And(cur, u.I64(63));
      Val* sum = u.b.CreateAdd(bo, k_cnt, "", true, false);
      Val* crosses = u.b.CreateICmpUGE(sum, u.I64(64));
      Val* rsh = u.And(u.Sub(u.I64(64), bo), u.I64(63));
      Val* bo_zero = u.Eq(bo, u.I64(0));
      vector<Val*> comps(pending.size(), u.I64(0));
      vector<Val*> merged(pending.size(), u.I64(0));
      for (size_t o = 0; o < pending.size(); ++o) {
        comps[o] = compact_null_bits(keep_bits, vnulls[o]);
        merged[o] = u.Or(pending[o], u.Shl(comps[o], bo));
      }
      BB* pre = u.b.GetInsertBlock();
      BB* fl = u.BB(fn, "s7.nfl");
      BB* dn = u.BB(fn, "s7.ndn");
      CBr(u, crosses, fl, dn, u.UnlikelyWeights());
      SetIP(u, fl);
      vector<Val*> rem(pending.size(), u.I64(0));
      for (size_t o = 0; o < pending.size(); ++o) {
        store_null_word(merged[o], bindings[active_out_slots[o]], wi);
        rem[o] = u.Sel(bo_zero, u.I64(0), u.LShr(comps[o], rsh));
      }
      Br(u, dn);
      SetIP(u, dn);
      for (size_t o = 0; o < pending.size(); ++o) {
        pending[o] = u.Phi2(u.i64, rem[o], fl, merged[o], pre);
      }
    };

    // E10: lazy deopt exit for speculative <W x i64> Dec64 SIMD (i64 overflow
    // or bad kFrameSlot scale -> RunStage delegates transparently to Tier C0).
    BB* deopt_bb = nullptr;
    auto get_deopt_bb = [&]() -> BB* {
      if (!deopt_bb) {
        auto saved = u.b.saveIP();
        deopt_bb = u.BB(fn, "simd.deopt");
        SetIP(u, deopt_bb);
        Ret(u, u.I64(UINT64_MAX - 1ULL));
        u.b.restoreIP(saved);
      }
      return deopt_bb;
    };
    auto get_simd_pow10_i64 = [&](Val* exp_i64) -> Val* {
      static constexpr array<uint64_t, 19> kPow10 = [] {
        array<uint64_t, 19> t{};
        uint64_t v = 1;
        for (uint64_t& slot : t) {
          slot = v;
          v *= 10;
        }
        return t;
      }();
      auto* gv = fn->getParent()->getGlobalVariable("lamb.pow10.i64", true);
      if (!gv) {
        auto* init = llvm::ConstantDataArray::get(*u.ctx, kPow10);
        gv = new llvm::GlobalVariable(
            *fn->getParent(), init->getType(), /*isConstant=*/true,
            llvm::GlobalValue::PrivateLinkage, init, "lamb.pow10.i64");
        gv->setAlignment(llvm::Align(alignof(uint64_t)));
        gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      }
      return u.LoadAt(u.i64, gv, exp_i64);
    };
    auto const_pow10_u64 = [](uint8_t exp) noexcept -> uint64_t {
      uint64_t v = 1;
      for (uint8_t k = 0; k < exp; ++k) v *= 10;
      return v;
    };
    struct SimdDecCmp {
      Val* bound_vec{};
      Val* is_const{};
      Val* const_val{};
      llvm::CmpInst::Predicate pred{llvm::CmpInst::ICMP_EQ};
      bool lit_on_rhs{};
      bool prepared{};
    };
    struct SimdDecOp {
      Val* scale_i64{};
      optional<uint8_t> static_scale{};
      Val* lit_vec{};
      SimdDecCmp cmp{};
      Val* l_mul_vec{};
      Val* r_mul_vec{};
      bool needs_l_mul{};
      bool needs_r_mul{};
      bool is_dec_op{};
    };
    struct SimdDecFrame {
      vector<SimdDecOp> ops;
      bool has_numeric{false};
      bool may_deopt_in_loop{false};
    };
    const auto prep_cmp_mem = jit_detail::HelperMemoryEffects(
        llvm::ModRefInfo::Ref, llvm::ModRefInfo::NoModRef);
    const auto prep_parts_mem = jit_detail::HelperMemoryEffects(
        llvm::ModRefInfo::NoModRef, llvm::ModRefInfo::NoModRef);
    auto cmp_pred_for_dec = [](BO eff_op) noexcept -> llvm::CmpInst::Predicate {
      switch (eff_op) {
        case BO::kEquals:
          return llvm::CmpInst::ICMP_EQ;
        case BO::kNotEquals:
          return llvm::CmpInst::ICMP_NE;
        case BO::kLessThan:
        case BO::kLessThanEquals:
          return llvm::CmpInst::ICMP_SLE;
        case BO::kGreaterThan:
        case BO::kGreaterThanEquals:
          return llvm::CmpInst::ICMP_SGT;
        default:
          return llvm::CmpInst::ICMP_EQ;
      }
    };
    auto emit_deopt_if = [&](Val* cond, const char* tag) {
      if (cond == BFalse(u)) return;
      BB* ok = u.BB(fn, tag);
      CBr(u, cond, get_deopt_bb(), ok, u.UnlikelyWeights());
      SetIP(u, ok);
    };
    auto build_simd_dec_frame =
        [&](const LambScalar& program, span<const InputBinding> cols,
            Val* literals, span<const HoistedNumLit> hoisted_lits,
            span<const uint8_t> needed = {},
            span<const LambScalar::DecimalInput> out_dec = {}) -> SimdDecFrame {
      SimdDecFrame fr;
      const size_t n = program.code.size();
      for (size_t id = 0; id < n; ++id) {
        if (!needed.empty() && needed[id] == 0U) continue;
        if (program.code[id].type == ValueType::kNumeric) {
          fr.has_numeric = true;
          break;
        }
      }
      if (!fr.has_numeric) return fr;
      fr.ops.resize(n);
      // Determine which kFrameSlot/kImm kNumeric leaves are used strictly in
      // comparisons (so they use exact TinylambPrepareDec64Cmp without needing
      // to fit in i64) vs also in arithmetic/control-flow.
      vector<uint8_t> non_cmp_user(n, 0);
      for (size_t i = 0; i < n; ++i) {
        if (!needed.empty() && needed[i] == 0U) continue;
        const auto& inst = program.code[i];
        if (inst.kind == kMask || inst.kind == kDerivedFrame) continue;
        const bool is_cmp_bin =
            (inst.kind == kBinary || inst.kind == kNullIf) &&
            LambScalar::IsComparisonPredicate(inst.op);
        if (is_cmp_bin) {
          if (inst.kind == kNullIf) non_cmp_user[inst.lhs] = 1;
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
          for (size_t ri = 0; ri < program.outputs.size(); ++ri)
            mark_root(ri, program.outputs[ri]);
        }
      }
      auto scale_of = [&](size_t idx) -> std::pair<Val*, optional<uint8_t>> {
        const auto& c = program.code[idx];
        if (c.type == ValueType::kNumeric) {
          return {fr.ops[idx].scale_i64, fr.ops[idx].static_scale};
        }
        return {u.I64(0), uint8_t{0}};
      };
      auto prepare_align = [&](size_t l_id, size_t r_id, SimdDecOp& dst) {
        const auto [lsc, lstat] = scale_of(l_id);
        const auto [rsc, rstat] = scale_of(r_id);
        if (program.code[l_id].kind == kNull) {
          dst.scale_i64 = rsc;
          dst.static_scale = rstat;
          return;
        }
        if (program.code[r_id].kind == kNull) {
          dst.scale_i64 = lsc;
          dst.static_scale = lstat;
          return;
        }
        if (lstat.has_value() && rstat.has_value()) {
          const uint8_t ls = *lstat;
          const uint8_t rs = *rstat;
          const uint8_t cs = std::max(ls, rs);
          dst.scale_i64 = u.I64(cs);
          dst.static_scale = cs;
          if (ls < rs) {
            const auto d = static_cast<uint8_t>(rs - ls);
            if (d > 18U) {
              emit_deopt_if(BTrue(u), "dec.align.ok");
              return;
            }
            dst.l_mul_vec = vi64(const_pow10_u64(d));
            dst.needs_l_mul = true;
            fr.may_deopt_in_loop = true;
          } else if (rs < ls) {
            const auto d = static_cast<uint8_t>(ls - rs);
            if (d > 18U) {
              emit_deopt_if(BTrue(u), "dec.align.ok");
              return;
            }
            dst.r_mul_vec = vi64(const_pow10_u64(d));
            dst.needs_r_mul = true;
            fr.may_deopt_in_loop = true;
          }
          return;
        }
        Val* l_ge_r = u.b.CreateICmpUGE(lsc, rsc);
        Val* common = u.Sel(l_ge_r, lsc, rsc);
        Val* diff = u.Sel(l_ge_r, u.Sub(lsc, rsc), u.Sub(rsc, lsc));
        emit_deopt_if(u.Ult(u.I64(18), diff), "dec.align.ok");
        Val* fac = get_simd_pow10_i64(diff);
        Val* lm = u.Sel(l_ge_r, u.I64(1), fac);
        Val* rm = u.Sel(l_ge_r, fac, u.I64(1));
        dst.scale_i64 = common;
        dst.l_mul_vec = splat64(lm);
        dst.r_mul_vec = splat64(rm);
        dst.needs_l_mul = true;
        dst.needs_r_mul = true;
        fr.may_deopt_in_loop = true;
      };
      for (size_t i = 0; i < n; ++i) {
        if (!needed.empty() && needed[i] == 0U) continue;
        const auto& inst = program.code[i];
        auto& op = fr.ops[i];
        if (inst.kind == kMask || inst.kind == kDerivedFrame) continue;
        const bool touches_num =
            inst.type == ValueType::kNumeric ||
            (inst.kind != kInput && inst.kind != kFrameSlot &&
             inst.kind != kImm && inst.kind != kNull && inst.kind != kEmptyIn &&
             inst.lhs < i &&
             program.code[inst.lhs].type == ValueType::kNumeric) ||
            ((inst.kind == kBinary || inst.kind == kNullIf) && inst.rhs < i &&
             program.code[inst.rhs].type == ValueType::kNumeric);
        if (!touches_num) continue;
        op.is_dec_op = true;
        switch (inst.kind) {
          case kInput: {
            const uint8_t sc = cols[inst.lhs].decimal.scale;
            op.scale_i64 = u.I64(sc);
            op.static_scale = sc;
            break;
          }
          case kNull:
          case kPromoteNumeric:
            op.scale_i64 = u.I64(0);
            op.static_scale = uint8_t{0};
            break;
          case kImm: {
            const int64_t hi = program.imm_words[inst.lhs];
            const int64_t lo = program.imm_words[inst.lhs + 1];
            const auto sc =
                static_cast<uint8_t>(program.imm_words[inst.lhs + 2]);
            op.scale_i64 = u.I64(sc);
            op.static_scale = sc;
            if (hi == (lo < 0 ? int64_t{-1} : int64_t{0}) && sc <= 18U) {
              op.lit_vec = vi64(U64(lo));
            }
            break;
          }
          case kFrameSlot: {
            if (non_cmp_user[i]) {
              Val* v128 = hoisted_lits[i].i128_val;
              Val* sc = hoisted_lits[i].scale_i64;
              Val* lo = u.b.CreateTrunc(v128, u.i64);
              Val* hi = u.b.CreateTrunc(u.b.CreateLShr(v128, 64), u.i64);
              Val* sign = u.b.CreateAShr(lo, u.I64(63));
              Val* bad = u.Or(u.Ne(hi, sign), u.Ult(u.I64(18), sc));
              emit_deopt_if(bad, "dec.lit.ok");
              op.scale_i64 = sc;
              op.lit_vec = splat64(lo);
            } else if (i < hoisted_lits.size() &&
                       hoisted_lits[i].bad_scale != nullptr) {
              emit_deopt_if(hoisted_lits[i].bad_scale, "dec.lit.bad");
            }
            break;
          }
          case kNullIfError:
          case kUnary:
          case kCallBuiltin:
            if (inst.type == ValueType::kNumeric) {
              op.scale_i64 = fr.ops[inst.lhs].scale_i64;
              op.static_scale = fr.ops[inst.lhs].static_scale;
              if ((inst.kind == kUnary && inst.unary == UO::kMinus) ||
                  (inst.kind == kCallBuiltin && inst.builtin == SF::kAbs)) {
                fr.may_deopt_in_loop = true;
              }
            }
            break;
          case kIfError:
          case kSelect:
          case kCoalesce: {
            const uint32_t y_id =
                inst.kind == kSelect ? program.SelectThen(i) : inst.lhs;
            const uint32_t n_id =
                inst.kind == kSelect ? program.SelectElse(i) : inst.rhs;
            prepare_align(y_id, n_id, op);
            break;
          }
          case kNullIf:
          case kBinary: {
            if (LambScalar::IsComparisonPredicate(inst.op)) {
              const auto& li = program.code[inst.lhs];
              const auto& ri = program.code[inst.rhs];
              const bool l_lit = li.type == ValueType::kNumeric &&
                                 (li.kind == kFrameSlot || li.kind == kImm);
              const bool r_lit = ri.type == ValueType::kNumeric &&
                                 (ri.kind == kFrameSlot || ri.kind == kImm);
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
                Val* bound_val = nullptr;
                Val* mode_val = nullptr;
                if (lit_inst.kind == kImm && col_stat.has_value()) {
                  const auto r = PrepareDec64CmpExact(
                      program.imm_words[lit_inst.lhs],
                      std::bit_cast<uint64_t>(
                          program.imm_words[lit_inst.lhs + 1]),
                      static_cast<uint64_t>(
                          program.imm_words[lit_inst.lhs + 2]),
                      *col_stat, eff_op);
                  bound_val = u.I64(r.bits);
                  mode_val = u.I64(r.tag);
                } else if (lit_inst.kind == kImm) {
                  auto* callee = u.DeclareHelper(
                      "TinylambPrepareDec64CmpParts", word_res_ty,
                      {u.i64, u.i64, u.i64, u.i64, u.i32}, prep_parts_mem, {},
                      {}, /*no_sync_no_free=*/true, /*preserve_most=*/true);
                  auto* call = u.b.CreateCall(
                      callee, {u.I64(U64(program.imm_words[lit_inst.lhs])),
                               u.I64(U64(program.imm_words[lit_inst.lhs + 1])),
                               u.I64(U64(program.imm_words[lit_inst.lhs + 2])),
                               col_sc, u.I32(static_cast<uint32_t>(eff_op))});
                  bound_val = u.b.CreateExtractValue(call, 0);
                  mode_val = u.b.CreateExtractValue(call, 1);
                } else {
                  auto* callee = u.DeclareHelper(
                      "TinylambPrepareDec64Cmp", word_res_ty,
                      {u.ptr, u.i64, u.i64, u.i32}, prep_cmp_mem, {0}, {0},
                      /*no_sync_no_free=*/true, /*preserve_most=*/true);
                  auto* call = u.b.CreateCall(
                      callee, {literals, u.I64(lit_inst.lhs), col_sc,
                               u.I32(static_cast<uint32_t>(eff_op))});
                  bound_val = u.b.CreateExtractValue(call, 0);
                  mode_val = u.b.CreateExtractValue(call, 1);
                }
                emit_deopt_if(u.Eq(mode_val, u.I64(kDec64CmpInvalid)),
                              "dec.cmp.ok");
                op.cmp.bound_vec = splat64(bound_val);
                op.cmp.is_const =
                    splat1(u.Ule(mode_val, u.I64(kDec64CmpAlwaysTrue)));
                op.cmp.const_val =
                    splat1(u.Eq(mode_val, u.I64(kDec64CmpAlwaysTrue)));
                op.cmp.pred = cmp_pred_for_dec(eff_op);
                op.cmp.lit_on_rhs = lit_rhs;
                op.cmp.prepared = true;
              } else {
                prepare_align(inst.lhs, inst.rhs, op);
              }
              if (inst.kind == kNullIf && inst.type == ValueType::kNumeric) {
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
                  emit_deopt_if(BTrue(u), "dec.mulsc.ok");
                }
                op.scale_i64 = u.I64(sum_sc);
                op.static_scale = static_cast<uint8_t>(sum_sc);
              } else {
                Val* sum_sc = u.Add(lsc, rsc);
                emit_deopt_if(u.Ult(u.I64(Numeric128::kMaxScale), sum_sc),
                              "dec.mulsc.ok");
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
              emit_deopt_if(BTrue(u), "dec.outsc.ok");
            }
          } else if (rop.scale_i64 != nullptr) {
            emit_deopt_if(u.Ne(rop.scale_i64, u.I64(out_dec[ri].scale)),
                          "dec.outsc.ok");
          } else {
            emit_deopt_if(BTrue(u), "dec.outsc.ok");
          }
          fr.may_deopt_in_loop = true;
        };
        if (program.outputs.empty()) {
          if (n > 0) check_out_root(0U, n - 1U);
        } else {
          for (size_t ri = 0; ri < program.outputs.size(); ++ri)
            check_out_root(ri, program.outputs[ri]);
        }
      }
      return fr;
    };
    const SimdDecFrame filter_dec_frame =
        filter ? build_simd_dec_frame(*filter, filter_cols, filter_literals,
                                      filter_hoisted_num_lits)
               : SimdDecFrame{};
    vector<SimdDecFrame> proj_dec_frames(programs.size());
    for (size_t i = 0; i < programs.size(); ++i) {
      const span<const uint8_t> needed =
          (i == 0 && restrict_proj0) ? span<const uint8_t>{active_proj0_needed}
                                     : span<const uint8_t>{};
      proj_dec_frames[i] = build_simd_dec_frame(
          *programs[i], bindings[i].cols, bindings[i].literals,
          bindings[i].hoisted_num_lits, needed, proj_out_decimals(i));
    }

    // E18: hoist kImm and kFrameSlot slice literals once in fn's prologue into
    // `<W x i64>` `{len, pfx4}` + `{tail8}` splats plus pure byte-buffer
    // pointer provenance (zero stack allocas, zero `inttoptr`).
    struct SimdSliceLit {
      Val* lo_vec{};
      Val* hi_vec{};
      Val* body_ptr{};
      Val* is_inl_i1{};
      bool always_inl{};
      bool never_inl{};
      bool valid{};
    };
    struct SimdLikeInfo {
      optional<LikeShape> spec_shape;
      Val* needle_len{};
      Val* needle_len32_v{};
      Val* w1{};
      Val* pat_len{};
      Val* pat_data{};
      Val* pfx_val_v{};
      Val* pfx_mask_v{};
      Val* hi_val_v{};
      Val* hi_mask_v{};
      Val* needle_le4{};
      Val* needle_le12{};
      Val* suf_data{};
      Val* suf_val_v{};
      Val* suf_mask_v{};
      Val* needle_le8{};
      Val* cnt_data{};
      Val* b0{};
      Val* b1{};
      Val* off_diff{};
      Val* like_kind{};
      Val* is_exact{};
      Val* pat_lo_vec{};
      Val* pat_hi_vec{};
      Val* pat_is_inl{};
    };
    struct SimdSliceFrame {
      vector<SimdSliceLit> lits;
      std::unordered_map<uint32_t, SimdLikeInfo> likes;
      bool has_slice{false};
      bool may_deopt_in_loop{false};
    };
    auto build_simd_slice_frame =
        [&](uint32_t frame_idx, const LambScalar& program, Val* literals,
            const DerivedMap& derived, span<Val* const> imm_str_globals,
            span<const uint8_t> needed = {}) -> SimdSliceFrame {
      SimdSliceFrame fr;
      for (size_t id = 0; id < program.code.size(); ++id) {
        if (!needed.empty() && needed[id] == 0U) continue;
        const auto& inst = program.code[id];
        if (LambScalar::SliceInput(inst.type)) {
          fr.has_slice = true;
          if (inst.kind == kCallBuiltin &&
              (inst.builtin == SF::kLower || inst.builtin == SF::kUpper)) {
            fr.may_deopt_in_loop = true;
          }
        }
      }
      if (!fr.has_slice) return fr;
      fr.lits.resize(program.code.size());
      std::unordered_map<uint32_t, SimdSliceLit> by_slot;
      for (size_t id = 0; id < program.code.size(); ++id) {
        if (!needed.empty() && needed[id] == 0U) continue;
        const auto& inst = program.code[id];
        if (!LambScalar::SliceInput(inst.type)) continue;
        if (inst.kind == kImm) {
          const std::string_view text = program.ImmText(inst);
          uint64_t w0 = 0;
          uint64_t w1 = 0;
          SimdSliceLit lit;
          if (text.size() <= StringSlice::kInlineLimit) {
            const StringSlice s = StringSlice::MakeInline(text);
            std::memcpy(&w0, &s, sizeof(w0));
            std::memcpy(&w1, reinterpret_cast<const char*>(&s) + 8, sizeof(w1));
            lit.always_inl = true;
            lit.is_inl_i1 = BTrue(u);
          } else {
            const StringSlice s = StringSlice::MakePointer(
                text.data(), static_cast<uint32_t>(text.size()));
            std::memcpy(&w0, &s, sizeof(w0));
            lit.never_inl = true;
            lit.is_inl_i1 = BFalse(u);
          }
          lit.lo_vec = vi64(w0);
          lit.hi_vec = vi64(w1);
          lit.body_ptr = imm_str_globals[id];
          lit.valid = true;
          fr.lits[id] = lit;
        } else if (inst.kind == kFrameSlot) {
          auto [it, fresh] = by_slot.try_emplace(inst.lhs);
          if (fresh) {
            SimdSliceLit lit;
            Val* body_off = load_in(u.i64, literals, u.I64(inst.lhs));
            Val* body = Gep(u, u.i64, literals, body_off);
            lit.body_ptr = body;
            Val* w0 = nullptr;
            Val* w1 = nullptr;
            Val* len32 = nullptr;
            if (auto dit = derived.find(
                    LambScalar::DerivedUseKey(DK::kSliceHeader8, inst.lhs));
                dit != derived.end()) {
              Val* hdr_slot = dit->second.w0;
              w0 = load_in(u.i64, hdr_slot, u.I64(0));
              w1 = load_in(u.i64, hdr_slot, u.I64(1));
              if constexpr (std::endian::native == std::endian::little) {
                len32 = u.b.CreateTrunc(w0, u.i32);
              } else {
                len32 = u.b.CreateTrunc(u.LShr(w0, u.I64(32)), u.i32);
              }
              if (const auto st =
                      find_shape_tag(frame_idx, inst.lhs, DK::kSliceHeader8)) {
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
              Val* len64 = load_in(u.i64, body, u.I64(0));
              emit_deopt_if(u.Ult(u.I64(UINT32_MAX), len64), "sl.lit.ok");
              auto* pack_fn = u.DeclareHelper(
                  "TinylambPackSliceHeader", word_res_ty, {u.ptr},
                  llvm::MemoryEffects::argMemOnly(llvm::ModRefInfo::Ref), {0},
                  {0}, /*no_sync_no_free=*/true, /*preserve_most=*/true);
              Val* packed_res = u.b.CreateCall(pack_fn, {body});
              w0 = u.b.CreateExtractValue(packed_res, 0);
              w1 = u.b.CreateExtractValue(packed_res, 1);
              len32 = u.b.CreateTrunc(len64, u.i32);
            }
            lit.lo_vec = splat64(w0);
            lit.hi_vec = splat64(w1);
            lit.is_inl_i1 =
                lit.always_inl
                    ? BTrue(u)
                    : (lit.never_inl
                           ? BFalse(u)
                           : u.Ule(len32, u.I32(StringSlice::kInlineLimit)));
            lit.valid = true;
            it->second = lit;
          }
          fr.lits[id] = it->second;
        }
      }
      // B1: pre-hoist LIKE pattern descriptors once per batch in fn's prologue
      // (zero per-row descriptor reloads or TinylambCompareText calls).
      auto pack_needle_u64 = [&](Val* ptr,
                                 Val* nbytes) -> std::pair<Val*, Val*> {
        auto res = u.ForLoop(
            fn, u.I64(0), nbytes, u.I64(1), {u.I64(0)}, nullptr, "lk.pack",
            [&](Val* k, const auto& st) -> array<Val*, 1> {
              Val* b = u.Z64(u.LoadAt(u.i8, ptr, k));
              return {u.Or(st[0], u.Shl(b, u.Shl(k, u.I64(3))))};
            },
            /*nuw_step=*/true);
        Val* sh_bits = u.And(u.Shl(nbytes, u.I64(3)), u.I64(63));
        Val* mask = u.Sel(u.Eq(nbytes, u.I64(8)), u.I64(~uint64_t{0}),
                          u.Sub(u.Shl(u.I64(1), sh_bits), u.I64(1)));
        return {res[0], mask};
      };
      for (const auto& inst : program.code) {
        if (inst.kind != kDerivedFrame ||
            inst.GetDerivedKind() != DK::kLikeDesc) {
          continue;
        }
        const uint32_t src_slot = inst.rhs;
        if (fr.likes.contains(src_slot)) continue;
        const auto dit =
            derived.find(LambScalar::DerivedUseKey(DK::kLikeDesc, src_slot));
        const auto sit = by_slot.find(src_slot);
        if (dit == derived.end() || sit == by_slot.end()) continue;
        SimdLikeInfo info;
        if (const auto st =
                find_shape_tag(frame_idx, src_slot, DK::kLikeDesc)) {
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
        info.needle_len32_v = splat32(u.b.CreateTrunc(info.needle_len, u.i32));
        Val* body = sit->second.body_ptr;
        info.pat_len = load_in(u.i64, body, u.I64(0));
        info.pat_data = Gep(u, u.i8, body, u.I64(8));
        info.pat_lo_vec = sit->second.lo_vec;
        info.pat_hi_vec = sit->second.hi_vec;
        info.pat_is_inl = sit->second.is_inl_i1;
        if (!info.spec_shape.has_value()) {
          // Guard unspecialized LIKE kernel against General/Affix/Invalid.
          Val* err_tag = u.And(info.w1, u.I64(3));
          Val* kind =
              u.And(u.LShr(info.w1, u.I64(kLikeDescKindShift)), u.I64(3));
          Val* is_cnt = u.Eq(kind, u.I64(kLikeDescKindContains));
          Val* cnt_non_ascii = u.And(
              is_cnt,
              u.Eq(u.And(info.w1, u.I64(kLikeDescAsciiLiteral)), u.I64(0)));
          Val* bad_shape = u.Or(
              u.Ne(err_tag, u.I64(0)),
              u.Or(u.Eq(info.needle_len, u.I64(UINT64_MAX)),
                   u.Or(u.Eq(kind, u.I64(kLikeDescKindAffix)), cnt_non_ascii)));
          emit_deopt_if(bad_shape, "lk.shape.ok");
          info.like_kind = kind;
          info.is_exact = u.Eq(info.needle_len, info.pat_len);
        }
        const bool need_pfx = !info.spec_shape.has_value() ||
                              *info.spec_shape == LikeShape::kPrefix;
        const bool need_suf = !info.spec_shape.has_value() ||
                              *info.spec_shape == LikeShape::kSuffix;
        const bool need_cnt = !info.spec_shape.has_value() ||
                              *info.spec_shape == LikeShape::kContains;
        if (need_pfx) {
          Val* safe_len = u.Sel(u.Ule(info.needle_len, info.pat_len),
                                info.needle_len, u.I64(0));
          Val* pfx_n = u.Sel(u.Ult(safe_len, u.I64(4)), safe_len, u.I64(4));
          auto [pv, pm] = pack_needle_u64(info.pat_data, pfx_n);
          info.pfx_val_v = splat64(u.Shl(pv, u.I64(32)));
          info.pfx_mask_v = splat64(u.Shl(pm, u.I64(32)));
          Val* has_hi =
              u.And(u.Ult(u.I64(4), safe_len),
                    u.Ule(safe_len, u.I64(StringSlice::kInlineLimit)));
          Val* hi_n = u.Sel(has_hi, u.Sub(safe_len, u.I64(4)), u.I64(0));
          auto [hv, hm] =
              pack_needle_u64(Gep(u, u.i8, info.pat_data, u.I64(4)), hi_n);
          info.hi_val_v = splat64(hv);
          info.hi_mask_v = splat64(hm);
          info.needle_le4 = u.Ule(info.needle_len, u.I64(4));
          info.needle_le12 =
              u.Ule(info.needle_len, u.I64(StringSlice::kInlineLimit));
        }
        if (need_suf) {
          Val* fits = u.Ule(info.needle_len, info.pat_len);
          Val* suf_off =
              u.Sel(fits, u.Sub(info.pat_len, info.needle_len), u.I64(0));
          info.suf_data = Gep(u, u.i8, info.pat_data, suf_off);
          Val* suf_n = u.Sel(u.And(fits, u.Ule(info.needle_len, u.I64(8))),
                             info.needle_len, u.I64(0));
          auto [sv, sm] = pack_needle_u64(info.suf_data, suf_n);
          info.suf_val_v = splat64(sv);
          info.suf_mask_v = splat64(sm);
          info.needle_le8 = u.Ule(info.needle_len, u.I64(8));
        }
        if (need_cnt) {
          Val* lo = u.LShr(info.w1, u.I64(kLikeDescContainsOffShift));
          info.cnt_data = Gep(u, u.i8, info.pat_data, lo);
          info.b0 = u.And(u.LShr(info.w1, u.I64(16)), u.I64(0xFF));
          info.b1 = u.And(u.LShr(info.w1, u.I64(24)), u.I64(0xFF));
          info.off_diff = u.And(u.LShr(info.w1, u.I64(32)), u.I64(0xFF));
        }
        fr.likes.emplace(src_slot, info);
      }
      return fr;
    };
    const SimdSliceFrame filter_slice_frame =
        filter ? build_simd_slice_frame(0U, *filter, filter_literals,
                                        filter_derived, filter_imm_str_globals)
               : SimdSliceFrame{};
    vector<SimdSliceFrame> proj_slice_frames(programs.size());
    for (size_t i = 0; i < programs.size(); ++i) {
      const span<const uint8_t> needed =
          (i == 0 && restrict_proj0) ? span<const uint8_t>{active_proj0_needed}
                                     : span<const uint8_t>{};
      proj_slice_frames[i] = build_simd_slice_frame(
          static_cast<uint32_t>(i + 1U), *programs[i], bindings[i].literals,
          bindings[i].derived, bindings[i].imm_str_globals, needed);
    }

    auto eval_vec =
        [&](const LambScalar& program, span<const InputBinding> cols,
            Val* literals, const DerivedMap& derived,
            const std::unordered_map<Val*, Val*>& bm_words, Val* lane_base,
            Val* bit_off, bool all_nn, Val** err_out, Val** replay_out,
            const StageOptResult* opt = nullptr,
            span<const VecLane> packed_decoded = {},
            span<const uint8_t> needed = {},
            span<const size_t> active_roots = {},
            const SimdDecFrame* dec_frame = nullptr,
            const SimdSliceFrame* slice_frame = nullptr,
            unsigned vec_align = alignof(int64_t), Val* gather_rows = nullptr,
            Val* gather_mask = nullptr) -> vector<VecChecked> {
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
        return (opt != nullptr && id < opt->facts.size()) ? &opt->facts[id]
                                                          : nullptr;
      };
      const auto is_bool_canon = [&](size_t id) noexcept {
        // Do NOT trust `LambScalar::Predicate(inst)` here: a raw `kInput` with
        // `predicate_result = true` may carry non-canonical payloads like `2`
        // unless `stage_opt` proved/guarded `bool_canonical != kNone`.
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->bool_canonical != FactStrength::kNone;
      };
      const auto is_err_never = [&](size_t id) noexcept {
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->error_state == ErrorState::kNever &&
               f->error_strength != FactStrength::kNone;
      };
      const auto is_known_fin = [&](size_t id) noexcept {
        const ValueType t = program.code[id].type;
        if (t == ValueType::kInt64 || t == ValueType::kDate ||
            t == ValueType::kTime) {
          return true;
        }
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->double_range.IsFiniteNoNan() &&
               f->range_strength != FactStrength::kNone;
      };
      const auto is_narrow_i32 = [&](size_t id) noexcept {
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->narrow_signed_bits > 0 &&
               f->narrow_signed_bits <= 32 &&
               f->range_strength != FactStrength::kNone;
      };
      const auto is_nonneg = [&](size_t id) noexcept {
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->range_strength != FactStrength::kNone &&
               !f->int_range.is_empty && f->int_range.lo >= 0;
      };
      auto is_fp_chain_op = [](const LambScalar::Inst& inst) noexcept {
        return inst.kind == kBinary && inst.type == ValueType::kDouble &&
               (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                inst.op == BO::kMultiply);
      };

      // E20: precompute single-use, same-mask, non-NULL finite-no-NaN FP
      // overflow-check coalescing (mandatory boundary at fdiv/comparisons/
      // casts/roots/multi-use/nullable siblings).
      vector<uint8_t> can_defer_fp_ovf(n, 0);
      if (opt != nullptr) {
        vector<uint32_t> use_cnt(n, 0);
        vector<uint32_t> sole_user(n, UINT32_MAX);
        vector<uint8_t> is_root(n, 0);
        vector<uint8_t> static_nn(n, 0);
        vector<uint8_t> fin_or_def(n, 0);
        if (program.outputs.empty()) {
          if (n > 0) is_root[n - 1] = 1;
        } else {
          for (uint32_t r : program.outputs) is_root[r] = 1;
        }
        for (size_t i = 0; i < n; ++i) {
          const auto& inst = program.code[i];
          if (inst.kind == kMask) {
            ++use_cnt[inst.lhs];
            is_root[inst.lhs] = 1;
            continue;
          }
          if (uint32_t m = program.MaskOf(i); m != LambScalar::kRootMask) {
            ++use_cnt[m - 1U];
          }
          program.ForEachOperand(static_cast<uint32_t>(i),
                                 [&](uint32_t c, LambScalar::Mask) {
                                   ++use_cnt[c];
                                   sole_user[c] = static_cast<uint32_t>(i);
                                 });
          if (inst.kind == kInput) {
            static_nn[i] = all_nn ? 1 : 0;
          } else if (inst.kind == kImm || inst.kind == kFrameSlot ||
                     inst.kind == kEmptyIn || inst.kind == kIsError) {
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
              !static_nn[i] || (sf && sf->unchecked != FactStrength::kNone) ||
              !fin_or_def[inst.lhs] || !fin_or_def[inst.rhs]) {
            continue;
          }
          const uint32_t uid = sole_user[i];
          if (uid >= n || program.MaskOf(uid) != program.MaskOf(i)) continue;
          const auto& ui = program.code[uid];
          const ScalarInstFacts* uf = fact_at(uid);
          if (!is_fp_chain_op(ui) || !static_nn[uid] || is_err_never(uid) ||
              (uf && (uf->unchecked != FactStrength::kNone ||
                      uf->error_suppressed))) {
            continue;
          }
          const uint32_t other = (ui.lhs == i) ? ui.rhs : ui.lhs;
          if (!fin_or_def[other]) continue;
          can_defer_fp_ovf[i] = 1;
        }
      }

      vector<VecChecked> vals;
      vals.reserve(n);
      CivilCache vec_civil_cache;
      vector<Val*> masks(program.masks.empty() ? 0 : n, nullptr);
      auto mask_of = [&](size_t id) -> Val* {
        const uint32_t m = program.MaskOf(id);
        return m == LambScalar::kRootMask ? vi1(true) : masks[m - 1];
      };
      Val* replay_v = vi1(false);

      auto emit_div_magic_i32_v = [&](Val* x64, Val* mul32_64, Val* s32_v,
                                      Val* add_flag, Val* sub_flag) -> Val* {
        Val* x32 = u.b.CreateTrunc(x64, v32);
        Val* prod = u.b.CreateMul(u.b.CreateSExt(x32, v64), mul32_64);
        Val* q32 = u.b.CreateTrunc(u.b.CreateLShr(prod, vi64(32)), v32);
        q32 = u.b.CreateSelect(add_flag, u.b.CreateAdd(q32, x32), q32);
        q32 = u.b.CreateSelect(sub_flag, u.b.CreateSub(q32, x32), q32);
        q32 = u.b.CreateAShr(q32, s32_v);
        q32 = u.b.CreateAdd(q32, u.b.CreateLShr(q32, vi32(31)));
        return u.b.CreateSExt(q32, v64);
      };

      auto try_div_mod_v = [&](bool is_mod, uint32_t lhs_id, uint32_t rhs_id,
                               const VecLane& lv, const VecLane& rv,
                               Val** e_out) -> optional<VecLane> {
        const auto& ri = program.code[rhs_id];
        Val* en = u.b.CreateOr(lv.is_null, rv.is_null);
        Val* nn = u.b.CreateNot(en);
        const bool lhs_i32 = is_narrow_i32(lhs_id);
        const bool lhs_nn = is_nonneg(lhs_id);
        if (ri.kind == kImm) {
          return from_ssa(EmitDivModByImm(u, is_mod, program.imm_words[ri.lhs],
                                          to_ssa(lv), en, lhs_nn, lhs_i32,
                                          e_out));
        }
        if (ri.kind == kFrameSlot) {
          const auto it =
              derived.find(LambScalar::DerivedUseKey(DK::kDivMagicI64, ri.lhs));
          if (it == derived.end()) return std::nullopt;
          const auto& dm = it->second;
          const optional<uint8_t> spec_div_tag =
              find_shape_tag(frame_idx, ri.lhs, DK::kDivMagicI64);
          // Reuse a single `splat64(dm.shift)` across both the pow2 and
          // Granlund-Montgomery branches (shifting by `dm.shift` then `1` and
          // deriving `(neg << (shift + 1)) - neg` avoids hoisting two extra
          // per-divisor `%zmm` broadcasts that spill under 4+ divisors).
          Val* sh_v = splat64(dm.shift);
          auto emit_pow2_pos = [&]() -> Val* {
            if (lhs_nn) {
              if (is_mod) {
                return u.b.CreateAnd(lv.v, u.b.CreateSub(rv.v, vi64(1)));
              }
              return u.b.CreateLShr(u.b.CreateLShr(lv.v, sh_v), vi64(1));
            }
            Val* neg = u.b.CreateLShr(lv.v, vi64(63));
            Val* adj = u.b.CreateSub(
                u.b.CreateShl(u.b.CreateShl(neg, sh_v), vi64(1)), neg);
            Val* q = u.b.CreateAShr(
                u.b.CreateAShr(u.b.CreateAdd(lv.v, adj), sh_v), vi64(1));
            return is_mod ? u.b.CreateSub(
                                lv.v,
                                u.b.CreateShl(u.b.CreateShl(q, sh_v), vi64(1)))
                          : q;
          };
          auto emit_gm64 = [&]() -> Val* {
            Val* q = EmitSignedMulHi64Vec(u, lv.v, splat64(dm.w0), W);
            q = u.b.CreateSelect(dm.is_add, u.b.CreateAdd(q, lv.v), q);
            q = u.b.CreateSelect(dm.is_sub, u.b.CreateSub(q, lv.v), q);
            q = u.b.CreateAShr(q, sh_v);
            q = u.b.CreateAdd(q, u.b.CreateLShr(q, vi64(63)));
            if (!dm_normal_only) {
              q = u.b.CreateSelect(dm.is_pos1, lv.v, q);
              q = u.b.CreateSelect(dm.is_neg1, u.b.CreateNeg(lv.v), q);
            }
            return is_mod ? u.b.CreateSub(lv.v, u.b.CreateMul(q, rv.v)) : q;
          };
          auto emit_gm32 = [&]() -> Val* {
            Val* mul32_s = u.b.CreateSExt(
                u.b.CreateTrunc(
                    u.LShr(dm.w1, u.I64(LambScalar::kDivMagicI32MulOff)),
                    u.i32),
                u.i64);
            Val* s32_s = u.b.CreateTrunc(
                u.LShr(u.And(dm.w1, u.I64(LambScalar::kDivMagicI32ShiftMask)),
                       u.I64(LambScalar::kDivMagicI32ShiftOff)),
                u.i32);
            Val* add32 = u.Ne(u.And(dm.w1, u.I64(LambScalar::kDivMagicI32Add)),
                              u.I64(0));
            Val* sub32 = u.Ne(u.And(dm.w1, u.I64(LambScalar::kDivMagicI32Sub)),
                              u.I64(0));
            Val* q = emit_div_magic_i32_v(lv.v, splat64(mul32_s),
                                          splat32(s32_s), add32, sub32);
            return is_mod ? u.b.CreateSub(lv.v, u.b.CreateMul(q, rv.v)) : q;
          };
          Val* out_bits = nullptr;
          if (spec_div_tag.has_value() &&
              static_cast<DivClass>(*spec_div_tag) == DivClass::kPow2Pos) {
            out_bits = emit_pow2_pos();
          } else if (spec_div_tag.has_value() &&
                     static_cast<DivClass>(*spec_div_tag) ==
                         DivClass::kI32Magic &&
                     lhs_i32) {
            out_bits = emit_gm32();
          } else if (spec_div_tag.has_value() &&
                     static_cast<DivClass>(*spec_div_tag) ==
                         DivClass::kI64Magic) {
            out_bits = emit_gm64();
          } else {
            out_bits =
                u.IfElse(dm.is_pow2, "dm.pow2", emit_pow2_pos, [&]() -> Val* {
                  if (!lhs_i32) return emit_gm64();
                  Val* has_i32 =
                      u.Ne(u.And(dm.w1, u.I64(LambScalar::kDivMagicHasI32)),
                           u.I64(0));
                  return u.IfElse(has_i32, "dm.i32", emit_gm32, emit_gm64);
                });
          }
          if (dm_normal_only) {
            *e_out = vi1(false);
          } else {
            Val* neg1_ovf = u.b.CreateSelect(
                dm.is_neg1, u.b.CreateICmpEQ(lv.v, vi64(U64(kI64Min))),
                vi1(false));
            *e_out = u.b.CreateAnd(
                nn, u.b.CreateSelect(dm.is_zero, vi1(true), neg1_ovf));
            replay_v = u.b.CreateOr(
                replay_v,
                u.b.CreateSelect(dm.is_err_replay,
                                 u.b.CreateAnd(mask_of(vals.size()), nn),
                                 vi1(false)));
          }
          return VecLane{out_bits, en, false};
        }
        return std::nullopt;
      };

      // Multiplies a Dec64 lane by a rescale factor; an i64 overflow on an
      // `active` lane requests an exact Tier C0 replay.
      auto mul_or_replay = [&](Val* v, Val* factor, Val* active) -> Val* {
        Val* lo = u.b.CreateMul(v, factor);
        Val* hi = EmitSignedMulHi64Vec(u, v, factor, W);
        Val* ovf = u.b.CreateICmpNE(hi, u.b.CreateAShr(lo, vi64(63)));
        replay_v = u.b.CreateOr(replay_v, u.b.CreateAnd(active, ovf));
        return lo;
      };

      auto emit_checked_fp_bin =
          [&](BO op, const VecLane& l, const VecLane& r, Val* en, Val* nn,
              Val** e_out, bool skip_check = false, bool defer_check = false,
              bool has_deferred_child = false, bool l_known_fin = false,
              bool r_known_fin = false) -> VecLane {
        Val* lf = to_vf64(l);
        Val* rf = to_vf64(r);
        Val* d = nullptr;
        Val* div0 = vi1(false);
        if (op == BO::kAdd) {
          d = u.b.CreateFAdd(lf, rf);
        } else if (op == BO::kSubtract) {
          d = u.b.CreateFSub(lf, rf);
        } else if (op == BO::kMultiply) {
          d = u.b.CreateFMul(lf, rf);
        } else {
          div0 = u.b.CreateFCmpOEQ(rf, vf(0.0));
          Val* safe_r = skip_check ? rf
                                   : u.b.CreateSelect(u.b.CreateOr(en, div0),
                                                      vf(1.0), rf);
          d = u.b.CreateFDiv(lf, safe_r);
        }
        if ((skip_check && !has_deferred_child) || defer_check) {
          *e_out = vi1(false);
        } else if (has_deferred_child && op != BO::kDivide) {
          // Catches both +-Inf and NaN produced by Inf*0 or Inf-Inf on a
          // chain whose leaf inputs are all known finite-no-NaN.
          *e_out = u.b.CreateAnd(nn, u.b.CreateNot(is_fin_f(d)));
        } else {
          Val* lf_ok = l_known_fin ? vi1(true) : is_fin_f(lf);
          Val* rf_ok = r_known_fin ? vi1(true) : is_fin_f(rf);
          Val* ovf = u.b.CreateAnd(u.b.CreateAnd(lf_ok, rf_ok), is_inf_f(d));
          *e_out = u.b.CreateAnd(nn, u.b.CreateOr(div0, ovf));
        }
        return {d, en, true};
      };

      auto slice_len32_v = [&](Val* lo_v) -> Val* {
        if constexpr (std::endian::native == std::endian::little) {
          return u.b.CreateTrunc(lo_v, v32);
        } else {
          return u.b.CreateTrunc(u.b.CreateLShr(lo_v, vi64(32)), v32);
        }
      };
      auto slice_pfx_be32_v = [&](Val* lo_v) -> Val* {
        if constexpr (std::endian::native == std::endian::little) {
          Val* raw_pfx = u.b.CreateTrunc(u.b.CreateLShr(lo_v, vi64(32)), v32);
          return u.b.CreateCall(u.Intrinsic(Intr::bswap, {v32}), {raw_pfx});
        } else {
          return u.b.CreateTrunc(lo_v, v32);
        }
      };
      auto slice_tail_be64_v = [&](Val* hi_v) -> Val* {
        if constexpr (std::endian::native == std::endian::little) {
          return u.b.CreateCall(u.Intrinsic(Intr::bswap, {v64}), {hi_v});
        } else {
          return hi_v;
        }
      };
      auto swar_ascii_case_v = [&](Val* w, bool upper,
                                   uint64_t hi_mask) -> Val* {
        Val* w_lo = u.b.CreateAnd(w, vi64(0x7F7F7F7F7F7F7F7FULL));
        Val* add_c =
            vi64(upper ? 0x1F1F1F1F1F1F1F1FULL : 0x3F3F3F3F3F3F3F3FULL);
        Val* sub_c =
            vi64(upper ? 0xFAFAFAFAFAFAFAFAULL : 0xDADADADADADADADAULL);
        Val* is_hit = u.b.CreateAnd(
            u.b.CreateAnd(
                u.b.CreateAnd(u.b.CreateNot(w), u.b.CreateAdd(w_lo, add_c)),
                u.b.CreateSub(sub_c, w_lo)),
            vi64(hi_mask));
        Val* bit = u.b.CreateLShr(is_hit, vi64(2));
        return upper ? u.b.CreateXor(w, bit) : u.b.CreateOr(w, bit);
      };
      auto call_compare_slice_mask = [&](Val* cand_mask, const VecLane& l,
                                         const VecLane& r, BO eff_op) -> Val* {
        const auto mem = jit_detail::HelperMemoryEffects(llvm::ModRefInfo::Ref,
                                                         llvm::ModRefInfo::Ref);
        auto* callee = u.DeclareHelper(
            "TinylambCompareSliceMask", u.i64,
            {u.i64, u.ptr, u.ptr, u.i64, u.i64}, mem, {1, 2}, {1, 2},
            /*no_sync_no_free=*/true, /*preserve_most=*/true);
        const uint64_t op_flags =
            (static_cast<uint64_t>(eff_op) & 0xFFFFULL) |
            (l.slice_lit_inl != nullptr ? (uint64_t{1} << 16U) : 0ULL) |
            (r.slice_lit_inl != nullptr ? (uint64_t{1} << 17U) : 0ULL);
        return u.b.CreateCall(callee, {cand_mask, l.slice_base, r.slice_base,
                                       lane_base, u.I64(op_flags)});
      };

      for (size_t id = 0; id < n; ++id) {
        if (!needed.empty() && needed[id] == 0U) {
          vals.push_back({{vi64(0), vi1(false), false}, vi1(false)});
          continue;
        }
        const auto& inst = program.code[id];
        if (inst.kind == kDerivedFrame) {
          vals.push_back({{vi64(0), vi1(false), false}, vi1(false)});
          continue;
        }
        if (inst.kind == kMask) {
          if (!masks.empty()) {
            const auto& src = vals[inst.lhs];
            masks[id] = u.b.CreateAnd(
                mask_of(id),
                EmitMaskCond(u, inst.GetMaskOp(),
                             {as_i64(src.value), src.value.is_null},
                             src.failed));
          }
          vals.push_back({{vi64(0), vi1(false), false}, vi1(false)});
          continue;
        }
        const bool flt_ty = inst.type == ValueType::kDouble;
        VecLane value{flt_ty ? vf(0.0) : vi64(0), vi1(false), flt_ty};
        Val* failed = vi1(false);
        bool date_in_range = false;
        const ScalarInstFacts* sf = fact_at(id);
        switch (inst.kind) {
          case kInput: {
            if (!packed_decoded.empty()) {
              value = packed_decoded[input_columns[inst.lhs]];
              break;
            }
            const auto& col = cols[inst.lhs];
            Val* data = col.data;
            Val* vnull = vi1(false);
            if (gather_rows != nullptr) {
              Val* bm = col.bitmap;
              if (data == nullptr && col.inputs_base != nullptr) {
                const uint64_t base_slot = uint64_t{col.col_idx} * 2;
                data = load_in(u.ptr, col.inputs_base, u.I64(base_slot));
                if (!all_nn) {
                  bm = load_in(u.ptr, col.inputs_base, u.I64(base_slot + 1));
                }
              }
              Val* active_m = gather_mask ? gather_mask : vi1(true);
              if (!all_nn && bm != nullptr) {
                vnull = gather_bm_at(bm, gather_rows, active_m);
              }
              Val* lv = gather_vec_lane(flt_ty, data, gather_rows, active_m);
              value = {lv, vnull, flt_ty};
              break;
            }
            if (data == nullptr && col.inputs_base != nullptr) {
              const uint64_t base_slot = uint64_t{col.col_idx} * 2;
              data = load_in(u.ptr, col.inputs_base, u.I64(base_slot));
              if (!all_nn) {
                Val* bm = load_in(u.ptr, col.inputs_base, u.I64(base_slot + 1));
                vnull = load_bm_slice_at(bm, lane_base);
              }
            } else if (!all_nn) {
              if (const auto it = bm_words.find(col.bitmap);
                  it != bm_words.end()) {
                vnull = bm_slice(it->second, bit_off);
              } else if (col.bitmap != nullptr) {
                vnull = load_bm_slice_at(col.bitmap, lane_base);
              }
            }
            if (LambScalar::SliceInput(inst.type)) {
              Val* p = u.b.CreateInBoundsGEP(u.i64, data,
                                             u.Shl(lane_base, u.I64(1)));
              auto* raw = u.b.CreateLoad(v2w64, p);
              raw->setAlignment(llvm::Align(alignof(StringSlice)));
              if (col.data == nullptr) {
                TagAlias(raw, in_scope_md, in_noalias_md);
              }
              Val* poison2w = llvm::PoisonValue::get(v2w64);
              Val* v_lo = u.b.CreateShuffleVector(raw, poison2w, slice_lo_mask);
              Val* v_hi = u.b.CreateShuffleVector(raw, poison2w, slice_hi_mask);
              value = VecLane{
                  .v = v_lo,
                  .is_null = vnull,
                  .is_double = false,
                  .is_slice = true,
                  .slice_hi = v_hi,
                  .slice_base = data,
              };
              break;
            }
            Val* lv = load_vec_lane(flt_ty, data, lane_base, vec_align);
            if (col.data == nullptr) {
              TagAlias(llvm::cast<llvm::Instruction>(lv), in_scope_md,
                       in_noalias_md);
            }
            if (all_nn && flt_ty && use_opt_facts && sf != nullptr &&
                sf->range_strength != FactStrength::kNone &&
                sf->double_range.IsFiniteNoNan() &&
                IsFpRoleInput(program, id)) {
              jit_detail::SetNoFpClassNanInfMetadata(
                  llvm::cast<llvm::Instruction>(lv));
            }
            value = {lv, vnull, flt_ty};
            break;
          }
          case kFrameSlot: {
            if (LambScalar::SliceInput(inst.type)) {
              const auto& sl = slice_frame->lits[id];
              value = VecLane{
                  .v = sl.lo_vec,
                  .is_null = vi1(false),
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
            if (inst.type == ValueType::kNumeric) {
              Val* lv = (dec_frame != nullptr && id < dec_frame->ops.size() &&
                         dec_frame->ops[id].lit_vec != nullptr)
                            ? dec_frame->ops[id].lit_vec
                            : vi64(0);
              value = {lv, vi1(false), false};
              break;
            }
            Val* s = load_in(flt_ty ? u.b.getDoubleTy() : u.i64, literals,
                             u.I64(inst.lhs));
            value = {flt_ty ? splatf(s) : splat64(s), vi1(false), flt_ty};
            break;
          }
          case kImm: {
            if (LambScalar::SliceInput(inst.type)) {
              const auto& sl = slice_frame->lits[id];
              value = VecLane{
                  .v = sl.lo_vec,
                  .is_null = vi1(false),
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
            if (inst.type == ValueType::kNumeric) {
              Val* lv = (dec_frame != nullptr && id < dec_frame->ops.size() &&
                         dec_frame->ops[id].lit_vec != nullptr)
                            ? dec_frame->ops[id].lit_vec
                            : vi64(0);
              value = {lv, vi1(false), false};
              break;
            }
            const uint64_t raw = U64(program.imm_words[inst.lhs]);
            value = {flt_ty ? vf(std::bit_cast<double>(raw)) : vi64(raw),
                     vi1(false), flt_ty};
            break;
          }
          case kPromoteNumeric:
            value = vals[inst.lhs].value;
            failed = vals[inst.lhs].failed;
            break;
          case kNull:
            if (LambScalar::SliceInput(inst.type)) {
              value = VecLane{
                  .v = vi64(0),
                  .is_null = vi1(true),
                  .is_double = false,
                  .is_slice = true,
                  .slice_hi = vi64(0),
                  .slice_always_inl = true,
              };
            } else {
              value = {flt_ty ? vf(0.0) : vi64(0), vi1(true), flt_ty};
            }
            break;
          case kEmptyIn:
            value = {vi64(0), vi1(false), false};
            break;
          case kInSet: {
            const auto& child = vals[inst.lhs];
            const auto& db = derived.at(LambScalar::DerivedUseKey(
                LambScalar::DerivedKind::kInSetDesc, inst.rhs));
            const bool is_str =
                program.code[inst.lhs].type == ValueType::kVarChar;
            Val* act = u.b.CreateAnd(
                mask_of(id), u.b.CreateAnd(u.b.CreateNot(child.value.is_null),
                                           u.b.CreateNot(child.failed)));
            failed = child.failed;
            if (db.in_view == nullptr) {
              replay_v = u.b.CreateOr(replay_v, act);
              value = {vi64(0), vi1(true), false};
              break;
            }
            // Lanes that hit; a layout without a vector form replays.
            auto emit_in_view = [&]() -> std::tuple<Val*, Val*, Val*> {
              const InViewIr in{u, fn, db.in_view};
              using IV = CompiledInPhysicalView;
              Val* x = child.value.v;
              Val* miss_null = splat1(in.HasNull());
              auto null_of = [&](Val* found) {
                return u.Or(child.value.is_null,
                            u.And(u.Not(found), miss_null));
              };
              auto load_word = [&](Val* words, Val* index, Val* ok) -> Val* {
                return u.b.CreateMaskedGather(
                    v64, u.b.CreateGEP(u.i64, words, index),
                    llvm::Align(alignof(uint64_t)), u.And(act, ok), vi64(0));
              };
              auto small_str = [&] {
                Val* len = u.b.CreateZExt(slice_len32_v(x), v64);
                Val* raw8 = u.Or(u.LShr(x, vi64(32)),
                                 u.Shl(child.value.slice_hi, vi64(32)));
                return in.SmallStrings(len, raw8);
              };
              if constexpr (std::endian::native != std::endian::little) {
                if (is_str) return {vi1(false), vi1(true), act};
              }
              const optional<uint8_t> tag =
                  find_shape_tag(frame_idx, inst.rhs, DK::kInSetDesc);
              if (tag.has_value()) {
                // Compiled for one layout.
                Val* found = nullptr;
                switch (static_cast<InTier>(*tag)) {
                  case InTier::kSmallStr:
                    if (is_str) found = small_str();
                    break;
                  case InTier::kInline1To8:
                    if (!is_str) found = in.InlineInts(x);
                    break;
                  case InTier::kMask64:
                    if (!is_str) found = in.Mask64(x);
                    break;
                  case InTier::kBitset:
                    if (!is_str) found = in.Bitset(x, load_word);
                    break;
                  default:
                    break;
                }
                if (found != nullptr)
                  return {found, null_of(found), vi1(false)};
              }
              Val* known = nullptr;
              Val* kind = in.Kind();
              auto none = [&] { return vi1(false); };
              Val* found = nullptr;
              if (is_str) {
                known = u.Eq(kind, u.I64(IV::kInlineSmallStr));
                found = in.Dispatch({{IV::kInlineSmallStr, small_str}}, none);
              } else {
                known = u.Ult(u.Sub(kind, u.I64(IV::kInlineInt)), u.I64(3));
                found = in.Dispatch(
                    {{IV::kInlineInt, [&] { return in.InlineInts(x); }},
                     {IV::kMask64, [&] { return in.Mask64(x); }},
                     {IV::kBitset, [&] { return in.Bitset(x, load_word); }}},
                    none);
              }
              return {found, null_of(found), u.And(act, splat1(u.Not(known)))};
            };
            Val* hit = nullptr;
            Val* is_null = nullptr;
            Val* rep = nullptr;
            if (derived_err_free) {
              std::tie(hit, is_null, rep) = emit_in_view();
            } else {
              BB* valid_bb = u.BB(fn, "vpin.valid");
              BB* bad_bb = u.BB(fn, "vpin.bad");
              BB* m_bb = u.BB(fn, "vpin.m");
              CBr(u, u.b.CreateIsNotNull(db.in_view), valid_bb, bad_bb,
                  u.LikelyWeights());
              SetIP(u, valid_bb);
              auto [vh, vn, vr] = emit_in_view();
              BB* valid_end = u.b.GetInsertBlock();
              Br(u, m_bb);
              SetIP(u, bad_bb);
              Br(u, m_bb);
              SetIP(u, m_bb);
              hit = u.Phi2(v1, vh, valid_end, vi1(false), bad_bb);
              is_null = u.Phi2(v1, vn, valid_end, vi1(true), bad_bb);
              rep = u.Phi2(v1, vr, valid_end, act, bad_bb);
            }
            replay_v = u.b.CreateOr(replay_v, rep);
            value = {u.b.CreateSelect(hit, vi64(1), vi64(0)), is_null, false};
            break;
          }
          case kCheckBool: {
            const auto& in = vals[inst.lhs];
            if (is_bool_canon(inst.lhs)) {
              value = in.value;
              failed = in.failed;
            } else {
              failed =
                  u.b.CreateOr(in.failed, EmitNonBool(u, to_ssa(in.value)));
              value = {u.b.CreateAnd(in.value.v, vi64(1)), in.value.is_null,
                       false};
            }
            break;
          }
          case kIsError:
            value = {is_err_never(inst.lhs)
                         ? vi64(0)
                         : u.b.CreateZExt(vals[inst.lhs].failed, v64),
                     vi1(false), false};
            break;
          case kNullIfError: {
            const auto& in = vals[inst.lhs];
            Val* nf = (is_err_never(inst.lhs) ||
                       (sf && !sf->error_suppressed && is_i1_false(in.failed)))
                          ? in.value.is_null
                          : u.b.CreateOr(in.value.is_null, in.failed);
            value = {in.value.v, nf, in.value.is_double};
            break;
          }
          case kInRange: {
            const auto& xv = vals[inst.lhs].value;
            const auto& lov = vals[program.InRangeLo(id)].value;
            const auto& hiv = vals[program.InRangeHi(id)].value;
            Val* in_rng = EmitInRangeCmp(u, xv.v, lov.v, hiv.v,
                                         inst.InRangeFlags(), vi64(1));
            value = {u.b.CreateZExt(in_rng, v64), xv.is_null, false};
            failed = vals[inst.lhs].failed;
            break;
          }
          case kCaseLut: {
            const auto h = program.DecodeCaseLut(inst);
            const auto& kv = vals[inst.lhs].value;
            Val* rel = u.b.CreateSub(kv.v, vi64(U64(h.base)));
            Val* in_rng = u.b.CreateAnd(
                u.b.CreateNot(kv.is_null),
                u.b.CreateICmpULT(rel, vi64(static_cast<uint64_t>(h.span))));
            Val* safe_idx = u.b.CreateSelect(in_rng, rel, vi64(16));
            array<uint64_t, 17> table{};
            for (uint8_t s = 0; s < 16; ++s) table[s] = U64(h.values[s]);
            table[16] = U64(h.else_val);
            auto* init = llvm::ConstantDataArray::get(*u.ctx, table);
            auto* gv = new llvm::GlobalVariable(
                *fn->getParent(), init->getType(), /*isConstant=*/true,
                llvm::GlobalValue::PrivateLinkage, init, "lamb.case.lut64");
            gv->setAlignment(llvm::Align(alignof(int64_t)));
            gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
            Val* ptrs = u.b.CreateInBoundsGEP(u.i64, gv, safe_idx);
            Val* out_v =
                u.b.CreateMaskedGather(v64, ptrs, llvm::Align(alignof(int64_t)),
                                       vi1(true), llvm::PoisonValue::get(v64));
            const uint64_t nm = static_cast<uint64_t>(h.null_mask) |
                                (h.else_is_null ? (uint64_t{1} << 16U) : 0ULL);
            Val* out_n = u.b.CreateICmpNE(
                u.b.CreateAnd(u.b.CreateLShr(vi64(nm), safe_idx), vi64(1)),
                vi64(0));
            value = {flt_ty ? u.b.CreateBitCast(out_v, vf64) : out_v, out_n,
                     flt_ty};
            failed = vals[inst.lhs].failed;
            break;
          }
          case kIfError:
          case kSelect:
          case kCoalesce: {
            const auto& lhs = vals[inst.lhs];
            const bool is_sel = inst.kind == kSelect;
            const bool is_rec = inst.kind == kIfError;
            if (is_rec && is_err_never(inst.lhs) &&
                inst.type != ValueType::kNumeric) {
              Val* v = flt_ty ? to_vf64(lhs.value) : lhs.value.v;
              value = {v, lhs.value.is_null, flt_ty};
              failed = vi1(false);
              break;
            }
            const auto& yes = is_sel ? vals[program.SelectThen(id)] : lhs;
            const auto& no =
                is_sel ? vals[program.SelectElse(id)] : vals[inst.rhs];
            Val* take = u.b.CreateNot(is_rec ? lhs.failed : lhs.value.is_null);
            if (is_sel)
              take =
                  u.b.CreateAnd(take, u.b.CreateICmpNE(lhs.value.v, vi64(0)));
            auto lane_of = [&](const VecLane& arm) -> Val* {
              return flt_ty ? to_vf64(arm) : arm.v;
            };
            Val* yv = lane_of(yes.value);
            Val* nv = lane_of(no.value);
            if (inst.type == ValueType::kNumeric && dec_frame != nullptr &&
                id < dec_frame->ops.size()) {
              const auto& dop = dec_frame->ops[id];
              if (dop.needs_l_mul) {
                yv = mul_or_replay(
                    yv, dop.l_mul_vec,
                    u.b.CreateAnd(
                        mask_of(id),
                        u.b.CreateAnd(take, u.b.CreateNot(yes.value.is_null))));
              }
              if (dop.needs_r_mul) {
                nv = mul_or_replay(
                    nv, dop.r_mul_vec,
                    u.b.CreateAnd(
                        mask_of(id),
                        u.b.CreateAnd(u.b.CreateNot(take),
                                      u.b.CreateNot(no.value.is_null))));
              }
            }
            value = {
                u.b.CreateSelect(take, yv, nv),
                u.b.CreateSelect(take, yes.value.is_null, no.value.is_null),
                flt_ty};
            failed = is_rec ? u.b.CreateAnd(lhs.failed, no.failed)
                            : u.b.CreateOr(lhs.failed,
                                           u.b.CreateSelect(take, yes.failed,
                                                            no.failed));
            break;
          }
          case kCast:
          case kSafeCast: {
            const auto& src = program.code[inst.lhs];
            const auto& arg = vals[inst.lhs];
            Val* e = vi1(false);
            date_in_range = inst.type == ValueType::kDate &&
                            src.type != ValueType::kDate && sf != nullptr &&
                            sf->unchecked != FactStrength::kNone;
            value = from_ssa(EmitFixedCastSsa(u, inst, src, to_ssa(arg.value),
                                              date_in_range, &e));
            failed = u.b.CreateOr(arg.failed, e);
            break;
          }
          case kUnary: {
            const auto& ch = vals[inst.lhs];
            const auto& c = ch.value;
            Val* nn = u.b.CreateNot(c.is_null);
            Val* e = vi1(false);
            if (inst.unary == UO::kMinus && inst.type == ValueType::kNumeric) {
              auto [neg, ovf] =
                  EmitOvf(u, Intr::ssub_with_overflow, vi64(0), c.v);
              replay_v = u.b.CreateOr(
                  replay_v, u.b.CreateAnd(mask_of(id), u.b.CreateAnd(nn, ovf)));
              value = {neg, c.is_null, false};
            } else if (inst.unary == UO::kMinus && !c.is_double &&
                       sf != nullptr && sf->unchecked != FactStrength::kNone) {
              const bool has_nsw =
                  all_nn && program.MaskOf(id) == LambScalar::kRootMask &&
                  is_i1_false(c.is_null);
              value = {
                  u.b.CreateSub(vi64(0), c.v, "", /*HasNUW=*/false, has_nsw),
                  c.is_null, false};
            } else {
              value = from_ssa(
                  c.is_double ? EmitUnaryDoubleSsa(u, inst.unary, to_ssa(c))
                              : EmitUnarySsa(u, inst.unary, to_ssa(c), true, &e,
                                             is_bool_canon(inst.lhs)));
            }
            failed = u.b.CreateOr(ch.failed, e);
            break;
          }
          case kCallBuiltin: {
            const auto& a = vals[inst.lhs];
            const uint32_t rhs_id =
                inst.arity >= 2 ? program.CallArg(id, 1) : 0;
            const auto* b = inst.arity >= 2 ? &vals[rhs_id] : nullptr;
            Val* child_f = b ? u.b.CreateOr(a.failed, b->failed) : a.failed;
            Val* e = vi1(false);
            if (a.value.is_slice) {
              const ValueType src_t = program.code[inst.lhs].type;
              if (LambScalar::ByteLength(inst.builtin, src_t)) {
                Val* len64 = u.b.CreateZExt(slice_len32_v(a.value.v), v64);
                value = {len64, a.value.is_null, false};
              } else {
                // E18: speculative <=12B ASCII SWAR SIMD LOWER/UPPER with
                // transparent Tier C0 deopt on >12B or non-ASCII kVarChar.
                const bool upper = inst.builtin == SF::kUpper;
                const uint64_t pfx_hi_mask =
                    std::endian::native == std::endian::little
                        ? 0x8080808000000000ULL
                        : 0x0000000080808080ULL;
                Val* len32 = slice_len32_v(a.value.v);
                Val* too_long =
                    u.b.CreateICmpUGT(len32, vi32(StringSlice::kInlineLimit));
                Val* bad = too_long;
                if (src_t == ValueType::kVarChar) {
                  Val* hi_bits =
                      u.b.CreateOr(u.b.CreateAnd(a.value.v, vi64(pfx_hi_mask)),
                                   u.b.CreateAnd(a.value.slice_hi,
                                                 vi64(0x8080808080808080ULL)));
                  Val* non_ascii = u.b.CreateICmpNE(hi_bits, vi64(0));
                  bad = u.b.CreateOr(bad, non_ascii);
                }
                Val* act_nn =
                    u.b.CreateAnd(mask_of(id), u.b.CreateNot(a.value.is_null));
                replay_v = u.b.CreateOr(replay_v, u.b.CreateAnd(act_nn, bad));
                Val* new_lo = swar_ascii_case_v(a.value.v, upper, pfx_hi_mask);
                Val* new_hi = swar_ascii_case_v(a.value.slice_hi, upper,
                                                0x8080808080808080ULL);
                value = VecLane{
                    .v = new_lo,
                    .is_null = a.value.is_null,
                    .is_double = false,
                    .is_slice = true,
                    .slice_hi = new_hi,
                    .slice_always_inl = true,
                };
              }
              failed = child_f;
              break;
            }
            const bool unchecked =
                sf != nullptr && sf->unchecked != FactStrength::kNone;
            if (IsIntegerDatePart(inst.builtin)) {
              value = from_ssa(EmitDatePartSsa(
                  u, inst.builtin,
                  program.code[inst.lhs].type == ValueType::kTime,
                  to_ssa(a.value), unchecked,
                  (uint64_t{program.MaskOf(id)} << 32U) | inst.lhs,
                  vec_civil_cache, &e));
            } else if (inst.builtin == SF::kUnixDate) {
              value = {a.value.v, a.value.is_null, false};
            } else if (inst.builtin == SF::kDateFromUnixDate) {
              Val* oob = unchecked ? vi1(false)
                                   : EmitOutside(u, a.value.v, kDateMinDays,
                                                 kDateMaxDays);
              e = u.b.CreateAnd(u.b.CreateNot(a.value.is_null), oob);
              Val* safe = u.b.CreateSelect(u.b.CreateOr(a.value.is_null, oob),
                                           vi64(0), a.value.v);
              value = {safe, a.value.is_null, false};
            } else if (inst.builtin == SF::kAbs &&
                       inst.type == ValueType::kNumeric) {
              Val* ovf = u.b.CreateAnd(
                  mask_of(id),
                  u.b.CreateAnd(
                      u.b.CreateNot(a.value.is_null),
                      u.b.CreateICmpEQ(a.value.v, vi64(U64(kI64Min)))));
              replay_v = u.b.CreateOr(replay_v, ovf);
              value = from_ssa(*EmitNumericBuiltin(
                  u, inst.builtin, to_ssa(a.value), nullptr, false, &e,
                  /*checked=*/false));
            } else if (inst.builtin == SF::kAbs && !a.value.is_double &&
                       is_nonneg(inst.lhs)) {
              value = {a.value.v, a.value.is_null, false};
            } else if ((inst.builtin == SF::kIsInf ||
                        inst.builtin == SF::kIsNan) &&
                       is_known_fin(inst.lhs)) {
              value = {vi64(0), a.value.is_null, false};
            } else if (inst.builtin == SF::kGreatest ||
                       inst.builtin == SF::kLeast) {
              SsaLane acc = to_ssa(a.value);
              for (uint8_t k = 1; k < inst.arity; ++k) {
                const auto& rk = vals[program.CallArg(id, k)];
                if (k >= 2) child_f = u.b.CreateOr(child_f, rk.failed);
                const SsaLane rv = to_ssa(rk.value);
                acc =
                    *EmitNumericBuiltin(u, inst.builtin, acc, &rv, flt_ty, &e);
              }
              if (flt_ty) acc = {EmitLaneToF64(u, acc), acc.is_null, true};
              value = from_ssa(acc);
            } else {
              optional<VecLane> magic;
              if (inst.builtin == SF::kDiv || inst.builtin == SF::kMod) {
                magic = try_div_mod_v(inst.builtin == SF::kMod, inst.lhs,
                                      rhs_id, a.value, b->value, &e);
              }
              const SsaLane bv = b != nullptr ? to_ssa(b->value) : SsaLane{};
              value = magic ? *magic
                            : from_ssa(*EmitNumericBuiltin(
                                  u, inst.builtin, to_ssa(a.value),
                                  b != nullptr ? &bv : nullptr, flt_ty, &e,
                                  /*checked=*/!unchecked));
            }
            failed = u.b.CreateOr(child_f, e);
            break;
          }
          case kNullIf:
          case kBinary: {
            const auto& l = vals[inst.lhs].value;
            const auto& r = vals[inst.rhs].value;
            Val* en = u.b.CreateOr(l.is_null, r.is_null);
            Val* nn = u.b.CreateNot(en);
            Val* e = vi1(false);
            if (l.is_slice) {
              Val* act_nn = u.b.CreateAnd(mask_of(id), nn);
              if (LambScalar::IsLike(inst.op)) {
                // B1: Tier A inline SIMD LIKE / NOT LIKE (Exact / Prefix /
                // Suffix / Contains) with zero @TinylambCompareText calls and
                // non-ASCII deopt to Tier C0 for Suffix/Contains.
                const auto& lk =
                    slice_frame->likes.at(program.code[inst.rhs].lhs);
                Val* l_len = slice_len32_v(l.v);
                Val* l_inl =
                    u.b.CreateICmpULE(l_len, vi32(StringSlice::kInlineLimit));
                auto run_cand_lanes =
                    [&](Val* cand_mask, Val* base_mask,
                        auto&& lane_fn) -> std::pair<Val*, Val*> {
                  BB* pre_bb = u.b.GetInsertBlock();
                  BB* loop_bb = u.BB(fn, "vlk.loop");
                  BB* done_bb = u.BB(fn, "vlk.done");
                  CBr(u, u.Ne(cand_mask, u.I64(0)), loop_bb, done_bb,
                      u.UnlikelyWeights());
                  SetIP(u, loop_bb);
                  auto* rem_phi = u.b.CreatePHI(u.i64, 2, "vlk.rem");
                  auto* acc_phi = u.b.CreatePHI(u.i64, 2, "vlk.acc");
                  auto* na_phi = u.b.CreatePHI(u.i1, 2, "vlk.na");
                  rem_phi->addIncoming(cand_mask, pre_bb);
                  acc_phi->addIncoming(base_mask, pre_bb);
                  na_phi->addIncoming(BFalse(u), pre_bb);
                  Val* bit = u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}),
                                            {rem_phi, BTrue(u)});
                  Val* row_i = u.Add(lane_base, bit);
                  Val* slice_ptr =
                      Gep(u, u.i8, l.slice_base, u.Shl(row_i, u.I64(4)));
                  SliceViewIr sv = EmitSliceView(u, slice_ptr, false);
                  auto [hit64, lane_na] = lane_fn(sv);
                  Val* bit_mask = u.Shl(u.And(hit64, u.I64(1)), bit);
                  Val* next_acc = u.Or(acc_phi, bit_mask);
                  Val* next_na = u.Or(na_phi, lane_na);
                  Val* next_rem = u.And(rem_phi, u.Sub(rem_phi, u.I64(1)));
                  BB* loop_end = u.b.GetInsertBlock();
                  rem_phi->addIncoming(next_rem, loop_end);
                  acc_phi->addIncoming(next_acc, loop_end);
                  na_phi->addIncoming(next_na, loop_end);
                  CBr(u, u.Ne(next_rem, u.I64(0)), loop_bb, done_bb);
                  SetIP(u, done_bb);
                  Val* final_mask =
                      u.Phi2(u.i64, next_acc, loop_end, base_mask, pre_bb);
                  Val* any_na =
                      u.Phi2(u.i1, next_na, loop_end, BFalse(u), pre_bb);
                  return {u.b.CreateBitCast(
                              u.b.CreateTrunc(final_mask, mask_int_ty), v1),
                          any_na};
                };
                auto emit_like_exact = [&]() -> std::pair<Val*, Val*> {
                  Val* head_eq = u.b.CreateICmpEQ(l.v, lk.pat_lo_vec);
                  Val* hi_eq = u.b.CreateICmpEQ(l.slice_hi, lk.pat_hi_vec);
                  Val* inl_v = splat1(lk.pat_is_inl);
                  Val* fast_eq =
                      u.b.CreateAnd(head_eq, u.b.CreateAnd(inl_v, hi_eq));
                  Val* need_long = u.b.CreateAnd(
                      act_nn, u.b.CreateAnd(head_eq, u.b.CreateNot(inl_v)));
                  if (l.slice_base == nullptr) {
                    return {fast_eq, need_long};
                  }
                  auto [mv, _na] = run_cand_lanes(
                      pack_mask(need_long), pack_mask(fast_eq),
                      [&](SliceViewIr sv) -> std::pair<Val*, Val*> {
                        return {EmitAffixMatch(u, sv, {lk.pat_len, lk.pat_data},
                                               false, BTrue(u)),
                                BFalse(u)};
                      });
                  return {mv, vi1(false)};
                };
                auto emit_like_prefix = [&]() -> std::pair<Val*, Val*> {
                  Val* len_ok = u.b.CreateICmpUGE(l_len, lk.needle_len32_v);
                  Val* pfx_ok = u.b.CreateICmpEQ(
                      u.b.CreateAnd(l.v, lk.pfx_mask_v), lk.pfx_val_v);
                  Val* hi_ok = u.b.CreateICmpEQ(
                      u.b.CreateAnd(l.slice_hi, lk.hi_mask_v), lk.hi_val_v);
                  Val* le4_v = splat1(lk.needle_le4);
                  Val* le12_v = splat1(lk.needle_le12);
                  Val* fast_done =
                      u.b.CreateOr(le4_v, u.b.CreateAnd(le12_v, l_inl));
                  Val* fast_hit = u.b.CreateAnd(
                      len_ok,
                      u.b.CreateAnd(pfx_ok,
                                    u.b.CreateAnd(fast_done,
                                                  u.b.CreateOr(le4_v, hi_ok))));
                  Val* need_long = u.b.CreateAnd(
                      act_nn,
                      u.b.CreateAnd(
                          len_ok,
                          u.b.CreateAnd(pfx_ok, u.b.CreateNot(fast_done))));
                  if (l.slice_base == nullptr) {
                    return {fast_hit, need_long};
                  }
                  auto [mv, _na] = run_cand_lanes(
                      pack_mask(need_long), pack_mask(fast_hit),
                      [&](SliceViewIr sv) -> std::pair<Val*, Val*> {
                        return {
                            EmitAffixMatch(u, sv, {lk.needle_len, lk.pat_data},
                                           /*suffix=*/false),
                            BFalse(u)};
                      });
                  return {mv, vi1(false)};
                };
                auto emit_like_suffix = [&]() -> std::pair<Val*, Val*> {
                  constexpr uint64_t kPfxHiMask =
                      std::endian::native == std::endian::little
                          ? 0x8080808000000000ULL
                          : 0x0000000080808080ULL;
                  Val* len_ok = u.b.CreateICmpUGE(l_len, lk.needle_len32_v);
                  Val* inl_hi = u.b.CreateOr(
                      u.b.CreateAnd(l.v, vi64(kPfxHiMask)),
                      u.b.CreateAnd(l.slice_hi, vi64(0x8080808080808080ULL)));
                  Val* inl_na = u.b.CreateAnd(
                      act_nn,
                      u.b.CreateAnd(l_inl, u.b.CreateICmpNE(inl_hi, vi64(0))));
                  Val* le8_v = splat1(lk.needle_le8);
                  Val* fast_ok = u.b.CreateAnd(
                      u.b.CreateAnd(len_ok, l_inl),
                      u.b.CreateAnd(le8_v, u.b.CreateNot(inl_na)));
                  // Extract the last `needle_len` bytes of inline <=12B slice
                  // into low bits of `<W x i64>` via `llvm.fshr`.
                  Val* start_b = u.b.CreateZExt(
                      u.b.CreateSelect(len_ok,
                                       u.b.CreateSub(l_len, lk.needle_len32_v),
                                       vi32(0)),
                      v64);
                  Val* b0_7 = u.b.CreateOr(u.b.CreateLShr(l.v, vi64(32)),
                                           u.b.CreateShl(l.slice_hi, vi64(32)));
                  Val* b8_11 = u.b.CreateLShr(l.slice_hi, vi64(32));
                  Val* lt8 = u.b.CreateICmpULT(start_b, vi64(8));
                  Val* sh_lo = u.b.CreateShl(
                      u.b.CreateSelect(lt8, start_b, vi64(0)), vi64(3));
                  Val* sh_hi = u.b.CreateShl(
                      u.b.CreateSelect(lt8, vi64(0),
                                       u.b.CreateSub(start_b, vi64(8))),
                      vi64(3));
                  Val* from_lo = u.b.CreateCall(u.Intrinsic(Intr::fshr, {v64}),
                                                {b8_11, b0_7, sh_lo});
                  Val* from_hi = u.b.CreateLShr(b8_11, sh_hi);
                  Val* got = u.b.CreateSelect(lt8, from_lo, from_hi);
                  Val* fast_hit = u.b.CreateAnd(
                      fast_ok,
                      u.b.CreateICmpEQ(u.b.CreateAnd(got, lk.suf_mask_v),
                                       lk.suf_val_v));
                  Val* need_long = u.b.CreateAnd(
                      act_nn, u.b.CreateAnd(len_ok, u.b.CreateNot(fast_ok)));
                  if (l.slice_base == nullptr) {
                    return {fast_hit, u.b.CreateOr(inl_na, need_long)};
                  }
                  auto [mv, long_na] = run_cand_lanes(
                      pack_mask(need_long), pack_mask(fast_hit),
                      [&](SliceViewIr sv) -> std::pair<Val*, Val*> {
                        Val* is_ascii = EmitIsAllAsciiView(u, sv);
                        Val* hit =
                            EmitAffixMatch(u, sv, {lk.needle_len, lk.suf_data},
                                           /*suffix=*/true);
                        return {hit, u.Not(is_ascii)};
                      });
                  return {mv, u.b.CreateOr(inl_na, splat1(long_na))};
                };
                auto emit_like_contains = [&]() -> std::pair<Val*, Val*> {
                  Val* len_ok = u.b.CreateICmpUGE(l_len, lk.needle_len32_v);
                  Val* cand = u.b.CreateAnd(act_nn, len_ok);
                  if (l.slice_base == nullptr) {
                    return {vi1(false), cand};
                  }
                  auto [mv, long_na] = run_cand_lanes(
                      pack_mask(cand), u.I64(0),
                      [&](SliceViewIr sv) -> std::pair<Val*, Val*> {
                        Val* na = nullptr;
                        Val* hit = EmitContainsExactMatch(
                            u, sv, {lk.needle_len, lk.cnt_data}, lk.b0, lk.b1,
                            lk.off_diff, &na);
                        return {hit, na};
                      });
                  return {mv, splat1(long_na)};
                };
                Val* res_b = nullptr;
                Val* lk_rep = vi1(false);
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
                      res_b = vi1(false);
                      lk_rep = act_nn;
                      break;
                  }
                } else {
                  BB* ep_bb = u.BB(fn, "vlk.ep");
                  BB* ex_bb = u.BB(fn, "vlk.ex");
                  BB* pf_bb = u.BB(fn, "vlk.pf");
                  BB* sf_bb = u.BB(fn, "vlk.sf");
                  BB* cn_bb = u.BB(fn, "vlk.cn");
                  BB* mg_bb = u.BB(fn, "vlk.mg");
                  auto* sw = u.b.CreateSwitch(lk.like_kind, ep_bb, 2);
                  sw->addCase(u.I64(kLikeDescKindSuffix), sf_bb);
                  sw->addCase(u.I64(kLikeDescKindContains), cn_bb);
                  auto* res_p = llvm::PHINode::Create(v1, 4, "vlk.res", mg_bb);
                  auto* rep_p = llvm::PHINode::Create(v1, 4, "vlk.rep", mg_bb);

                  SetIP(u, ep_bb);
                  CBr(u, lk.is_exact, ex_bb, pf_bb);
                  SetIP(u, ex_bb);
                  auto [ex_r, ex_d] = emit_like_exact();
                  res_p->addIncoming(ex_r, u.b.GetInsertBlock());
                  rep_p->addIncoming(ex_d, u.b.GetInsertBlock());
                  Br(u, mg_bb);

                  SetIP(u, pf_bb);
                  auto [pf_r, pf_d] = emit_like_prefix();
                  res_p->addIncoming(pf_r, u.b.GetInsertBlock());
                  rep_p->addIncoming(pf_d, u.b.GetInsertBlock());
                  Br(u, mg_bb);

                  SetIP(u, sf_bb);
                  auto [sf_r, sf_d] = emit_like_suffix();
                  res_p->addIncoming(sf_r, u.b.GetInsertBlock());
                  rep_p->addIncoming(sf_d, u.b.GetInsertBlock());
                  Br(u, mg_bb);

                  SetIP(u, cn_bb);
                  auto [cn_r, cn_d] = emit_like_contains();
                  res_p->addIncoming(cn_r, u.b.GetInsertBlock());
                  rep_p->addIncoming(cn_d, u.b.GetInsertBlock());
                  Br(u, mg_bb);

                  SetIP(u, mg_bb);
                  res_b = res_p;
                  lk_rep = rep_p;
                }
                replay_v = u.b.CreateOr(replay_v, lk_rep);
                if (inst.op == BO::kNotLike) res_b = u.b.CreateNot(res_b);
                value = {u.b.CreateZExt(res_b, v64), en, false};
                failed =
                    u.b.CreateOr(vals[inst.lhs].failed, vals[inst.rhs].failed);
                break;
              }
              const bool is_eq_kind = inst.op == BO::kEquals ||
                                      inst.op == BO::kNotEquals ||
                                      LambScalar::IsDistinct(inst.op);
              if (is_eq_kind) {
                Val* head_eq = u.b.CreateICmpEQ(l.v, r.v);
                Val* hi_eq = u.b.CreateICmpEQ(l.slice_hi, r.slice_hi);
                const bool always_inl =
                    l.slice_always_inl || r.slice_always_inl;
                Val* eq_v = nullptr;
                if (always_inl) {
                  eq_v = u.b.CreateAnd(head_eq, hi_eq);
                } else {
                  Val* inl_v = nullptr;
                  if (l.slice_never_inl || r.slice_never_inl) {
                    inl_v = vi1(false);
                  } else if (l.slice_lit_inl != nullptr) {
                    inl_v = splat1(l.slice_lit_inl);
                  } else if (r.slice_lit_inl != nullptr) {
                    inl_v = splat1(r.slice_lit_inl);
                  } else {
                    inl_v = u.b.CreateICmpULE(slice_len32_v(l.v),
                                              vi32(StringSlice::kInlineLimit));
                  }
                  Val* base_eq =
                      u.b.CreateAnd(head_eq, u.b.CreateAnd(inl_v, hi_eq));
                  Val* need_long = u.b.CreateAnd(
                      act_nn, u.b.CreateAnd(head_eq, u.b.CreateNot(inl_v)));
                  Val* base_mask = pack_mask(base_eq);
                  Val* cand_mask = pack_mask(need_long);
                  BB* pre = u.b.GetInsertBlock();
                  BB* slow = u.BB(fn, "sl.eq.long");
                  BB* done = u.BB(fn, "sl.eq.done");
                  CBr(u, u.Ne(cand_mask, u.I64(0)), slow, done,
                      u.UnlikelyWeights());
                  SetIP(u, slow);
                  Val* long_mask =
                      call_compare_slice_mask(cand_mask, l, r, BO::kEquals);
                  Val* merged_mask = u.Or(base_mask, long_mask);
                  Br(u, done);
                  SetIP(u, done);
                  Val* final_mask =
                      u.Phi2(u.i64, merged_mask, slow, base_mask, pre);
                  eq_v = u.b.CreateBitCast(
                      u.b.CreateTrunc(final_mask, mask_int_ty), v1);
                }
                if (LambScalar::IsDistinct(inst.op)) {
                  Val* same = u.b.CreateSelect(
                      en, u.b.CreateAnd(l.is_null, r.is_null), eq_v);
                  value = {u.b.CreateZExt(inst.op == BO::kIsNotDistinctFrom
                                              ? same
                                              : u.b.CreateNot(same),
                                          v64),
                           vi1(false), false};
                } else {
                  Val* res_b =
                      inst.op == BO::kEquals ? eq_v : u.b.CreateNot(eq_v);
                  value = {u.b.CreateZExt(res_b, v64), en, false};
                }
              } else {
                const auto upred = *UCmpPred(inst.op);
                Val* l_len = slice_len32_v(l.v);
                Val* r_len = slice_len32_v(r.v);
                Val* l_pfx = slice_pfx_be32_v(l.v);
                Val* r_pfx = slice_pfx_be32_v(r.v);
                Val* pfx_eq = u.b.CreateICmpEQ(l_pfx, r_pfx);
                Val* pfx_cmp = u.b.CreateICmp(upred, l_pfx, r_pfx);
                Val* len_cmp = u.b.CreateICmp(upred, l_len, r_len);
                Val* min_len = u.b.CreateSelect(u.b.CreateICmpULE(l_len, r_len),
                                                l_len, r_len);
                Val* short_cmp = u.b.CreateICmpULE(min_len, vi32(4));
                Val* l_inl = l.slice_always_inl  ? vi1(true)
                             : l.slice_never_inl ? vi1(false)
                             : l.slice_lit_inl
                                 ? splat1(l.slice_lit_inl)
                                 : u.b.CreateICmpULE(
                                       l_len, vi32(StringSlice::kInlineLimit));
                Val* r_inl = r.slice_always_inl  ? vi1(true)
                             : r.slice_never_inl ? vi1(false)
                             : r.slice_lit_inl
                                 ? splat1(r.slice_lit_inl)
                                 : u.b.CreateICmpULE(
                                       r_len, vi32(StringSlice::kInlineLimit));
                Val* both_inl = u.b.CreateAnd(l_inl, r_inl);
                Val* l_t = slice_tail_be64_v(l.slice_hi);
                Val* r_t = slice_tail_be64_v(r.slice_hi);
                Val* tail_res =
                    u.b.CreateSelect(u.b.CreateICmpEQ(l_t, r_t), len_cmp,
                                     u.b.CreateICmp(upred, l_t, r_t));
                Val* fast_res = u.b.CreateSelect(
                    pfx_eq, u.b.CreateSelect(short_cmp, len_cmp, tail_res),
                    pfx_cmp);
                Val* need_long = u.b.CreateAnd(
                    act_nn,
                    u.b.CreateAnd(pfx_eq,
                                  u.b.CreateAnd(u.b.CreateNot(short_cmp),
                                                u.b.CreateNot(both_inl))));
                Val* res_v = fast_res;
                if (l.slice_base == nullptr || r.slice_base == nullptr) {
                  replay_v = u.b.CreateOr(replay_v, need_long);
                } else if (!is_i1_false(need_long)) {
                  Val* fast_mask = pack_mask(fast_res);
                  Val* cand_mask = pack_mask(need_long);
                  BB* pre = u.b.GetInsertBlock();
                  BB* slow = u.BB(fn, "sl.ord.long");
                  BB* done = u.BB(fn, "sl.ord.done");
                  CBr(u, u.Ne(cand_mask, u.I64(0)), slow, done,
                      u.UnlikelyWeights());
                  SetIP(u, slow);
                  Val* long_mask =
                      call_compare_slice_mask(cand_mask, l, r, inst.op);
                  Val* merged_mask =
                      u.Or(u.And(fast_mask, u.Not(cand_mask)), long_mask);
                  Br(u, done);
                  SetIP(u, done);
                  Val* final_mask =
                      u.Phi2(u.i64, merged_mask, slow, fast_mask, pre);
                  res_v = u.b.CreateBitCast(
                      u.b.CreateTrunc(final_mask, mask_int_ty), v1);
                }
                value = {u.b.CreateZExt(res_v, v64), en, false};
              }
              failed =
                  u.b.CreateOr(vals[inst.lhs].failed, vals[inst.rhs].failed);
              break;
            }
            if (dec_frame != nullptr && id < dec_frame->ops.size() &&
                dec_frame->ops[id].is_dec_op) {
              const auto& dop = dec_frame->ops[id];
              Val* act_nn = u.b.CreateAnd(mask_of(id), nn);
              if (dop.cmp.prepared) {
                Val* xv = dop.cmp.lit_on_rhs ? l.v : r.v;
                Val* raw_c =
                    u.b.CreateICmp(dop.cmp.pred, xv, dop.cmp.bound_vec);
                Val* res_c = u.b.CreateSelect(dop.cmp.is_const,
                                              dop.cmp.const_val, raw_c);
                if (LambScalar::IsDistinct(inst.op)) {
                  Val* same = u.b.CreateSelect(
                      en, u.b.CreateAnd(l.is_null, r.is_null), res_c);
                  value = {u.b.CreateZExt(inst.op == BO::kIsNotDistinctFrom
                                              ? same
                                              : u.b.CreateNot(same),
                                          v64),
                           vi1(false), false};
                } else {
                  value = {u.b.CreateZExt(res_c, v64), en, false};
                }
              } else if (inst.op == BO::kMultiply) {
                value = {mul_or_replay(l.v, r.v, act_nn), en, false};
              } else {
                Val* al = l.v;
                Val* ar = r.v;
                if (dop.needs_l_mul)
                  al = mul_or_replay(al, dop.l_mul_vec, act_nn);
                if (dop.needs_r_mul)
                  ar = mul_or_replay(ar, dop.r_mul_vec, act_nn);
                if (inst.op == BO::kAdd || inst.op == BO::kSubtract) {
                  auto [v, ovf] =
                      EmitOvf(u,
                              inst.op == BO::kAdd ? Intr::sadd_with_overflow
                                                  : Intr::ssub_with_overflow,
                              al, ar);
                  replay_v = u.b.CreateOr(replay_v, u.b.CreateAnd(act_nn, ovf));
                  value = {v, en, false};
                } else {
                  value = from_ssa(EmitBinarySsa(u, inst.op, {al, l.is_null},
                                                 {ar, r.is_null}, {}, &e));
                }
              }
              failed =
                  u.b.CreateOr(vals[inst.lhs].failed, vals[inst.rhs].failed);
              break;
            }
            const bool flt =
                inst.type == ValueType::kDouble || l.is_double || r.is_double;
            if (inst.op == BO::kModulo && !flt) {
              if (auto mr = try_div_mod_v(true, inst.lhs, inst.rhs, l, r, &e)) {
                value = *mr;
                failed = u.b.CreateOr(e, u.b.CreateOr(vals[inst.lhs].failed,
                                                      vals[inst.rhs].failed));
                break;
              }
            }
            if (flt) {
              if (LambScalar::IsComparisonPredicate(inst.op)) {
                value = from_ssa(
                    EmitBinaryDoubleSsa(u, inst.op, to_ssa(l), to_ssa(r), &e));
              } else {
                const bool has_def_child = can_defer_fp_ovf[inst.lhs] != 0 ||
                                           can_defer_fp_ovf[inst.rhs] != 0;
                const bool skip_chk =
                    sf != nullptr && sf->unchecked != FactStrength::kNone;
                value = emit_checked_fp_bin(
                    inst.op, l, r, en, nn, &e, skip_chk,
                    can_defer_fp_ovf[id] != 0, has_def_child,
                    is_known_fin(inst.lhs), is_known_fin(inst.rhs));
              }
            } else if (const auto pred = CmpPred(inst.op)) {
              const auto narrow_bits_of = [&](size_t cid) noexcept -> uint8_t {
                const ScalarInstFacts* cf = fact_at(cid);
                if (cf == nullptr ||
                    cf->range_strength == FactStrength::kNone ||
                    cf->narrow_signed_bits == 0U ||
                    cf->narrow_signed_bits > 32U) {
                  return 64U;
                }
                return cf->narrow_signed_bits;
              };
              const uint8_t ncmp_b =
                  std::max(narrow_bits_of(inst.lhs), narrow_bits_of(inst.rhs));
              if (ncmp_b <= 32U) {
                Ty* net = ncmp_b <= 8U ? u.i8 : (ncmp_b <= 16U ? u.i16 : u.i32);
                Ty* nvt = llvm::FixedVectorType::get(net, W);
                Val* cmp_v = u.b.CreateICmp(*pred, u.b.CreateTrunc(l.v, nvt),
                                            u.b.CreateTrunc(r.v, nvt));
                value = {u.b.CreateZExt(cmp_v, v64), en, false};
              } else {
                value = {u.b.CreateZExt(u.b.CreateICmp(*pred, l.v, r.v), v64),
                         en, false};
              }
            } else if (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                       inst.op == BO::kMultiply) {
              // Every kDate operand is clamped to [kDateMinDays, kDateMaxDays]
              // (~[-11M, +11M]) upon production, so DATE - DATE -> INT64 can
              // never overflow i64 (matching scalar evaluate's range proof).
              const bool date_sub_safe =
                  inst.op == BO::kSubtract && inst.type == ValueType::kInt64 &&
                  program.code[inst.lhs].type == ValueType::kDate &&
                  program.code[inst.rhs].type == ValueType::kDate;
              if (date_sub_safe ||
                  (sf && sf->unchecked != FactStrength::kNone)) {
                const bool has_nsw =
                    all_nn &&
                    program.MaskOf(static_cast<uint32_t>(id)) ==
                        LambScalar::kRootMask &&
                    is_i1_false(l.is_null) && is_i1_false(r.is_null);
                Val* res = nullptr;
                if (inst.op == BO::kAdd) {
                  res = u.b.CreateAdd(l.v, r.v, "", /*HasNUW=*/false, has_nsw);
                } else if (inst.op == BO::kSubtract) {
                  res = u.b.CreateSub(l.v, r.v, "", /*HasNUW=*/false, has_nsw);
                } else if (sf->pow2_shift != ScalarInstFacts::kNoPow2Shift &&
                           inst.type == ValueType::kInt64) {
                  // Shift the operand that is NOT the power-of-two factor
                  // stage_opt proved (a kImm or a singleton-range operand
                  // such as a guarded kFrameSlot literal).
                  Val* var = sf->pow2_from_lhs ? r.v : l.v;
                  res = u.b.CreateShl(var, vi64(sf->pow2_shift), "",
                                      /*HasNUW=*/false, has_nsw);
                } else if (is_narrow_i32(inst.lhs) && is_narrow_i32(inst.rhs) &&
                           inst.type == ValueType::kInt64) {
                  if (sf->narrow_signed_bits > 0U &&
                      sf->narrow_signed_bits <= 32U &&
                      sf->range_strength != FactStrength::kNone) {
                    const uint8_t mb =
                        std::max({sf->narrow_signed_bits,
                                  fact_at(inst.lhs)->narrow_signed_bits,
                                  fact_at(inst.rhs)->narrow_signed_bits});
                    Ty* mty =
                        mb <= 16U ? llvm::FixedVectorType::get(u.i16, W) : v32;
                    Val* lm = u.b.CreateTrunc(l.v, mty);
                    Val* rm = u.b.CreateTrunc(r.v, mty);
                    res = u.b.CreateSExt(
                        u.b.CreateMul(lm, rm, "", /*HasNUW=*/false, has_nsw),
                        v64);
                  } else {
                    Val* l32 = u.b.CreateSExt(u.b.CreateTrunc(l.v, v32), v64);
                    Val* r32 = u.b.CreateSExt(u.b.CreateTrunc(r.v, v32), v64);
                    res =
                        u.b.CreateMul(l32, r32, "", /*HasNUW=*/false, has_nsw);
                  }
                } else {
                  res = u.b.CreateMul(l.v, r.v, "", /*HasNUW=*/false, has_nsw);
                }
                value = {res, en, false};
                if (inst.type == ValueType::kDate &&
                    sf->date_range_check_free != FactStrength::kNone) {
                  date_in_range = true;
                }
              } else {
                value = from_ssa(
                    EmitBinarySsa(u, inst.op, to_ssa(l), to_ssa(r), {}, &e));
              }
            } else {
              const ScalarInstFacts* rf = fact_at(inst.rhs);
              const LaneOpFacts facts{
                  .l_canonical = is_bool_canon(inst.lhs),
                  .r_canonical = is_bool_canon(inst.rhs),
                  .true_only = sf != nullptr && sf->true_only,
                  .shift_in_range =
                      (sf != nullptr && sf->unchecked != FactStrength::kNone) ||
                      (rf != nullptr &&
                       rf->range_strength != FactStrength::kNone &&
                       !rf->int_range.is_empty && rf->int_range.Within(0, 63)),
              };
              value = from_ssa(
                  EmitBinarySsa(u, inst.op, to_ssa(l), to_ssa(r), facts, &e));
            }
            if (inst.type == ValueType::kDate && !date_in_range) {
              e = u.b.CreateOr(
                  e, u.b.CreateAnd(
                         u.b.CreateNot(value.is_null),
                         EmitOutside(u, value.v, kDateMinDays, kDateMaxDays)));
            }
            Val* l_err = vals[inst.lhs].failed;
            Val* r_err = vals[inst.rhs].failed;
            if (LambScalar::IsLogical(inst.op)) {
              Val* lnz = u.b.CreateICmpNE(l.v, vi64(0));
              Val* act = u.b.CreateOr(
                  l.is_null, inst.op == BO::kAnd ? lnz : u.b.CreateNot(lnz));
              r_err = u.b.CreateAnd(act, r_err);
            }
            failed = u.b.CreateOr(e, u.b.CreateOr(l_err, r_err));
            break;
          }
          default:
            break;
        }
        if (inst.kind == kNullIf) {
          Val* hit = u.b.CreateAnd(u.b.CreateNot(value.is_null),
                                   u.b.CreateICmpNE(value.v, vi64(0)));
          const auto& src = vals[inst.lhs].value;
          value = {src.v, u.b.CreateOr(src.is_null, hit), src.is_double};
        }
        if (inst.type == ValueType::kDate && !date_in_range &&
            !(sf && sf->date_clamp_redundant != FactStrength::kNone)) {
          Val* lo = vi64(U64(kDateMinDays));
          Val* hi = vi64(U64(kDateMaxDays));
          value.v = u.b.CreateSelect(
              u.b.CreateICmpSLT(value.v, lo), lo,
              u.b.CreateSelect(u.b.CreateICmpSGT(value.v, hi), hi, value.v));
        }
        if (is_err_never(id) && can_defer_fp_ovf[id] == 0) {
          failed = vi1(false);
        }
        vals.push_back({value, failed});
      }
      if (!(opt != nullptr && opt->all_unchecked)) {
        Val* sql_f = vi1(false);
        if (program.outputs.empty()) {
          sql_f = vals.back().failed;
        } else if (!active_roots.empty()) {
          for (const size_t ri : active_roots)
            sql_f = u.b.CreateOr(sql_f, vals[program.outputs[ri]].failed);
        } else {
          for (const uint32_t root : program.outputs)
            sql_f = u.b.CreateOr(sql_f, vals[root].failed);
        }
        *err_out = u.b.CreateOr(*err_out, sql_f);
      }
      *replay_out = u.b.CreateOr(*replay_out, replay_v);
      return vals;
    };
    auto project_scalar_one = [&](Val* lane, Val* cur_pos, bool assume_nn,
                                  Val* bit_off, vector<Val*>& nw_io) -> Val* {
      Val* lane_err = BFalse(u);
      for (size_t i = 0; i < programs.size(); ++i) {
        const auto& out = bindings[i];
        const auto& program = *programs[i];
        const span<const uint8_t> needed =
            (i == 0 && restrict_proj0)
                ? span<const uint8_t>{active_proj0_needed}
                : span<const uint8_t>{};
        const span<const size_t> only_r =
            (i == 0 && restrict_proj0 && !program.outputs.empty())
                ? span<const size_t>{active_out_slots}
                : span<const size_t>{};
        const auto values = evaluate(
            program, out.cols, out.literals, out.derived, out.imm_str_globals,
            out.hoisted_num_lits, lane, precomputed[i], {}, nullptr, nullptr,
            {}, {}, nullptr, &lane_err, /*dense_inbounds=*/true, assume_nn,
            use_opt_facts ? &proj_opts[i] : nullptr, {}, needed, only_r);
        auto st_one = [&](size_t id, size_t out_idx, size_t nw_pos) {
          const Binding& dest = bindings[out_idx];
          auto res = values[id].value;
          TagAlias(u.StoreAt(u.i64, res.bits, dest.values, cur_pos, 0,
                             /*inbounds=*/true),
                   dest.val_alias.scope, dest.val_alias.noalias);
          if (!nw_io.empty()) {
            nw_io[nw_pos] =
                append_null_bit(nw_io[nw_pos], res.is_null, bit_off);
          }
        };
        if (program.outputs.empty()) {
          if (!restrict_proj0 || is_active_out(i)) {
            st_one(values.size() - 1, i, restrict_proj0 ? 0U : i);
          }
        } else if (restrict_proj0) {
          for (size_t k = 0; k < active_out_slots.size(); ++k) {
            const size_t ri = active_out_slots[k];
            st_one(program.outputs[ri], ri, k);
          }
        } else {
          for (size_t j = 0; j < program.outputs.size(); ++j)
            st_one(program.outputs[j], j, j);
        }
      }
      if (filter)
        u.StoreAt(u.i32, u.b.CreateTrunc(lane, u.i32), logical_rows_arg,
                  cur_pos, 0, /*inbounds=*/true);
      return lane_err;
    };
    auto emit_cttz_loop =
        [&](Val* init_w, Val* blk_base, Val* init_cur, span<Val* const> init_nw,
            bool all_nn) -> std::tuple<Val*, Val*, vector<Val*>> {
      BB* pre = u.b.GetInsertBlock();
      BB* hdr = u.BB(fn, "l10.h");
      BB* body = u.BB(fn, "l10.b");
      BB* done = u.BB(fn, "l10.d");
      Br(u, hdr);
      SetIP(u, hdr);
      auto* w_phi = u.b.CreatePHI(u.i64, 2, "l10.w");
      auto* cur_phi = u.b.CreatePHI(u.i64, 2, "l10.cur");
      auto* err_phi = u.b.CreatePHI(u.i1, 2, "l10.err");
      w_phi->addIncoming(init_w, pre);
      cur_phi->addIncoming(init_cur, pre);
      err_phi->addIncoming(BFalse(u), pre);
      vector<Phi*> nw_phis;
      vector<Val*> nw_out;
      for (Val* w : init_nw) {
        auto* p = u.b.CreatePHI(u.i64, 2, "l10.nw");
        p->addIncoming(w, pre);
        nw_phis.push_back(p);
        nw_out.push_back(p);
      }
      // Guard cttz(w, is_zero_undef=true) so w == 0 never invokes cttz(0).
      CBr(u, u.Ne(w_phi, u.I64(0)), body, done);
      SetIP(u, body);
      Val* lane =
          u.b.CreateAdd(blk_base, u.Cttz(w_phi), "", /*HasNUW=*/true, false);
      vector<Val*> step_nw = nw_out;
      Val* bo = u.And(cur_phi, u.I64(63));
      Val* step_err = project_scalar_one(lane, cur_phi, all_nn, bo, step_nw);
      flush_pending_if_full(cur_phi, bo, step_nw);
      Val* next_w = u.And(w_phi, u.Sub(w_phi, u.I64(1)));
      Val* next_cur = u.b.CreateAdd(cur_phi, u.I64(1), "", true, false);
      Val* next_err = u.Or(err_phi, step_err);
      BB* latch = u.b.GetInsertBlock();
      w_phi->addIncoming(next_w, latch);
      cur_phi->addIncoming(next_cur, latch);
      err_phi->addIncoming(next_err, latch);
      for (size_t k = 0; k < nw_phis.size(); ++k)
        nw_phis[k]->addIncoming(step_nw[k], latch);
      Br(u, hdr);
      SetIP(u, done);
      return {cur_phi, err_phi, std::move(nw_out)};
    };
    // Loads W selected physical rows at ordinal `idx`, masking the final
    // partial group: {rows, live lanes, live count}.
    auto load_selected_rows =
        [&](Val* rows_ptr, Val* idx, Val* end, AliasTag alias,
            const std::string& tag) -> std::tuple<Val*, Val*, Val*> {
      Val* rem = u.Sub(end, idx);
      Val* is_full = u.b.CreateICmpUGE(rem, u.I64(W));
      Val* ptr = u.b.CreateInBoundsGEP(u.i32, rows_ptr, idx);
      BB* full_bb = u.BB(fn, tag + ".f");
      BB* tail_bb = u.BB(fn, tag + ".t");
      BB* mg_bb = u.BB(fn, tag + ".m");
      CBr(u, is_full, full_bb, tail_bb, u.LikelyWeights());
      SetIP(u, full_bb);
      auto* full = u.Load(v32, ptr, alignof(uint32_t));
      TagAlias(full, alias.scope, alias.noalias);
      Br(u, mg_bb);
      SetIP(u, tail_bb);
      Val* tail_mask =
          u.b.CreateICmpULT(ramp32, splat32(u.b.CreateTrunc(rem, u.i32)));
      auto* tail = u.b.CreateMaskedLoad(
          v32, ptr, llvm::Align(alignof(uint32_t)), tail_mask, vi32(0));
      TagAlias(tail, alias.scope, alias.noalias);
      Br(u, mg_bb);
      SetIP(u, mg_bb);
      Val* rows = u.Phi2(v32, full, full_bb, tail, tail_bb);
      Val* live = u.Phi2(v1, vi1(true), full_bb, tail_mask, tail_bb);
      return {u.b.CreateZExt(rows, v64), live, u.Sel(is_full, u.I64(W), rem)};
    };

    if (packed) {
      // Explicit `<W x T>` SIMD packed selection for compact (<=12-column)
      // bit-packed/FOR/raw-double/dictionary predicates, reusing `eval_vec` and
      // `emit_compress_rows` (M9). Outlines the `<W` / clamped remainder to
      // `packed_edge_fn` so RegAllocGreedy isolates the SIMD body.
      constexpr bool native_msb = std::endian::native == std::endian::big;
      Val* safe_end =
          unaligned_packed_count > 0 ? compute_packed_safe_end() : count_arg;
      Val* vec_end = u.And(safe_end, u.I64(~uint64_t{W - 1U}));
      // Check once in the prologue that all sub-word FastLanes columns share
      // the same `first_row` (always `r0 % kRowGroupSize` for PaxChunk's
      // 1024-row FastLanes row groups) and satisfy `fl_first0 % W == 0`, and
      // (on LE with W <= 8) that every column's pre-shifted `null_offset & 7
      // == 0` (RunPackedSelection already sets `null_offset` to 0 when
      // `nulls == nullptr` and peels compatible 1..7-row prefixes). Sharing
      // `fl_first0` computes `step`/`lane0` once across FastLanes columns
      // (avoiding per-column `first*4` IV spills), while non-FastLanes columns
      // (e.g. multi-row-group kDict/kPlain/kForBp tails) read their own
      // `first_row` independently so mixed-codec scans stay on the SIMD path.
      constexpr size_t kNoFlCol = ~size_t{0};
      size_t fl0_idx = kNoFlCol;
      for (size_t i = 0; i < layouts.size(); ++i) {
        if (layouts[i].fastlanes && layouts[i].bits != 32 &&
            layouts[i].bits != 64) {
          if (fl0_idx == kNoFlCol) fl0_idx = i;
        }
      }
      auto load_first32 = [&](size_t i) -> Val* {
        return lazy_packed_cols ? read_packed_u32(i, 8)
                                : u.b.CreateTrunc(columns[i].first, u.i32);
      };
      Val* fl_first0_32 = fl0_idx != kNoFlCol ? load_first32(fl0_idx) : nullptr;
      Val* fl_first0 = fl_first0_32 != nullptr
                           ? u.b.CreateZExt(fl_first0_32, u.i64)
                           : u.I64(0);
      Val* bad_or = nullptr;
      auto or_bad = [&](Val* cond_bits) {
        bad_or = bad_or != nullptr ? u.Or(bad_or, cond_bits) : cond_bits;
      };
      if (fl_first0_32 != nullptr) {
        for (size_t i = fl0_idx + 1U; i < layouts.size(); ++i) {
          if (layouts[i].fastlanes && layouts[i].bits != 32 &&
              layouts[i].bits != 64) {
            or_bad(u.b.CreateXor(load_first32(i), fl_first0_32));
          }
        }
        or_bad(u.And(fl_first0_32, u.b.getInt32(W - 1U)));
      }
      if constexpr (!native_msb) {
        if (W > 8U) {
          vec_end = u.I64(0);
        } else {
          for (size_t i = 0; i < layouts.size(); ++i) {
            or_bad(read_packed_u32(i, 9));
          }
        }
      }
      if (bad_or != nullptr) {
        vec_end = u.Sel(u.Eq(bad_or, u.b.getInt32(0)), vec_end, u.I64(0));
      }
      if constexpr (native_msb) {
        Val* all_be_nonnull = BTrue(u);
        for (size_t i = 0; i < layouts.size(); ++i) {
          Val* nulls = lazy_packed_cols ? read_packed_field(u.ptr, i, 1)
                                        : columns[i].nulls;
          all_be_nonnull = u.And(all_be_nonnull, u.b.CreateIsNull(nulls));
        }
        if (all_be_nonnull != BTrue(u)) {
          vec_end = u.Sel(all_be_nonnull, vec_end, u.I64(0));
        }
      }
      // Pre-broadcast scalar FOR/dictionary base integers into vector
      // registers in the prologue so `DisableFnLoopLicm` on wide lazy packed
      // stages still keeps constant splats out of `packed.simd`.
      array<Val*, kMaxPackedSimdCols> packed_vbases{};
      for (size_t i = 0; i < layouts.size(); ++i) {
        if (layouts[i].dictionary || !layouts[i].raw_double) {
          Val* base = lazy_packed_cols ? read_packed_field(u.i64, i, 3)
                                       : columns[i].base;
          packed_vbases[i] = splat64(base);
        }
      }
      const bool any_dict =
          std::any_of(layouts.begin(), layouts.end(),
                      [](const JitPackedLayout& l) { return l.dictionary; });
      const bool all_unchecked_pk = use_opt_facts && filter_opt.all_unchecked &&
                                    !any_dict && filter->num_derived == 0;
      const std::unordered_map<Val*, Val*> empty_bmw;
      auto decode_and_step = [&](Val* lane, Val* cur, Val* verr,
                                 Val* vrep) -> std::tuple<Val*, Val*, Val*> {
        // Decode all column payloads straight-line before branching on NULL
        // bitmaps so LLVM does not hoist all columns' unpack address GPRs
        // across interleaved `rbm.0` checks.
        Val* fl_base_row =
            fl0_idx != kNoFlCol ? u.Add(fl_first0, lane) : nullptr;
        array<Val*, kMaxPackedSimdCols> vcodes{};
        for (size_t i = 0; i < layouts.size(); ++i) {
          const auto& layout = layouts[i];
          const uint8_t bw = layout.bits;
          if (bw == 0) {
            vcodes[i] = vi64(0);
            continue;
          }
          Val* col_codes = lazy_packed_cols ? read_packed_field(u.ptr, i, 0)
                                            : columns[i].codes;
          struct {
            Val* codes;
          } col{col_codes};
          Val* vcode = nullptr;
          auto col_first = [&] {
            return lazy_packed_cols
                       ? u.b.CreateZExt(read_packed_u32(i, 8), u.i64)
                       : columns[i].first;
          };
          if (layout.fastlanes && bw != 32 && bw != 64) {
            vcode = u.b.CreateZExt(
                EmitFastLanesCodes(u, col.codes, fl_base_row, u.I64(bw),
                                   bw <= 31U, W, in_scope_md, in_noalias_md),
                v64);
          } else if (IsByteAlignedWidth(bw)) {
            vcode = u.b.CreateZExt(
                EmitByteAlignedCodes(u, col.codes, u.Add(col_first(), lane), bw,
                                     W, layout.msb_first != native_msb,
                                     in_scope_md, in_noalias_md),
                v64);
          } else {
            Val* base_idx = splat64(u.Add(col_first(), lane));
            Val* ramp64 = u.b.CreateZExt(ramp32, v64);
            Val* bp = u.b.CreateMul(u.b.CreateAdd(base_idx, ramp64), vi64(bw));
            Val* byte_pos = u.b.CreateLShr(bp, vi64(3));
            Val* bit_off = u.b.CreateAnd(bp, vi64(7));
            Val* ptrs = u.b.CreateInBoundsGEP(u.i8, col.codes, byte_pos);
            auto* word_g =
                u.b.CreateMaskedGather(v64, ptrs, llvm::Align(1), vi1(true),
                                       llvm::PoisonValue::get(v64));
            TagAlias(word_g, in_scope_md, in_noalias_md);
            Val* word = word_g;
            if (layout.msb_first != native_msb) {
              word = u.b.CreateCall(u.Intrinsic(Intr::bswap, {v64}), {word});
            }
            Val* carry = nullptr;
            if (BitUnpackSafeBytes(bw) > 8U) {
              Ty* v8 = llvm::FixedVectorType::get(u.i8, W);
              Val* c_ptrs = u.b.CreateInBoundsGEP(
                  u.i8, col.codes, u.b.CreateAdd(byte_pos, vi64(8)));
              auto* cg =
                  u.b.CreateMaskedGather(v8, c_ptrs, llvm::Align(1), vi1(true),
                                         llvm::PoisonValue::get(v8));
              TagAlias(cg, in_scope_md, in_noalias_md);
              Val* c64 = u.b.CreateZExt(cg, v64);
              carry = layout.msb_first ? u.b.CreateShl(c64, vi64(56)) : c64;
            }
            if (layout.msb_first) {
              Val* aligned =
                  carry ? u.b.CreateCall(u.Intrinsic(Intr::fshl, {v64}),
                                         {word, carry, bit_off})
                        : u.b.CreateShl(word, bit_off);
              vcode = u.b.CreateLShr(aligned, vi64(64U - bw));
            } else {
              Val* aligned =
                  carry ? u.b.CreateCall(u.Intrinsic(Intr::fshr, {v64}),
                                         {carry, word, bit_off})
                        : u.b.CreateLShr(word, bit_off);
              const uint64_t mask =
                  bw == 64U ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1U);
              vcode = u.b.CreateAnd(aligned, vi64(mask));
            }
          }
          vcodes[i] = vcode;
        }
        array<VecLane, kMaxPackedSimdCols> decoded{};
        for (size_t i = 0; i < layouts.size(); ++i) {
          const auto& layout = layouts[i];
          Val* vcode = vcodes[i];
          Val* col_nulls = lazy_packed_cols ? read_packed_field(u.ptr, i, 1)
                                            : columns[i].nulls;
          Val* vnull =
              native_msb ? vi1(false) : load_bm_slice_at(col_nulls, lane);
          if (layout.dictionary) {
            Val* col_entries = lazy_packed_cols ? read_packed_field(u.ptr, i, 2)
                                                : columns[i].entries;
            Val* oob =
                u.b.CreateAnd(u.b.CreateNot(vnull),
                              u.b.CreateICmpUGE(vcode, packed_vbases[i]));
            verr = u.b.CreateOr(verr, oob);
            Val* active =
                u.b.CreateAnd(u.b.CreateNot(vnull), u.b.CreateNot(oob));
            Val* ptrs = u.b.CreateGEP(u.i64, col_entries, vcode);
            Val* dv = u.b.CreateMaskedGather(v64, ptrs, llvm::Align(1), active,
                                             vi64(0));
            if (layout.msb_first != native_msb) {
              dv = u.b.CreateCall(u.Intrinsic(Intr::bswap, {v64}), {dv});
            }
            decoded[i] = {dv, vnull, false};
          } else if (layout.raw_double) {
            decoded[i] = {u.b.CreateBitCast(vcode, vf64), vnull, true};
          } else {
            decoded[i] = {u.b.CreateAdd(packed_vbases[i], vcode), vnull, false};
          }
        }
        auto vals =
            eval_vec(*filter, filter_cols, filter_literals, filter_derived,
                     empty_bmw, lane, u.I64(0), /*all_nn=*/false, &verr, &vrep,
                     use_opt_facts ? &filter_opt : nullptr,
                     span<const VecLane>(decoded.data(), layouts.size()));
        const auto& t = vals.back().value;
        Val* keep = u.b.CreateAnd(u.b.CreateNot(t.is_null),
                                  u.b.CreateICmpNE(as_i64(t), vi64(0)));
        if (!all_unchecked_pk) {
          keep = u.b.CreateAnd(keep, u.b.CreateNot(vals.back().failed));
        }
        emit_compress_rows(cur, lane, keep);
        Val* ncur = u.b.CreateAdd(cur, popcnt_mask(keep), "", true, false);
        return {ncur, verr, vrep};
      };
      Val* cur_out = nullptr;
      Val* any_err = BFalse(u);
      if (all_unchecked_pk) {
        auto res = EmitLoopRegion(
            W, fn, u.I64(0), vec_end, {u.I64(0)}, "packed.simd",
            [&](Val* lane, const auto& st) -> vector<Val*> {
              auto [nc, _e, _r] =
                  decode_and_step(lane, st[0], vi1(false), vi1(false));
              return {nc};
            },
            /*nuw_step=*/true);
        cur_out = res[0];
      } else {
        auto res = EmitLoopRegion(
            W, fn, u.I64(0), vec_end, {u.I64(0), vi1(false), vi1(false)},
            "packed.simd",
            [&](Val* lane, const auto& st) -> vector<Val*> {
              auto [nc, ne, nr] = decode_and_step(lane, st[0], st[1], st[2]);
              return {nc, ne, nr};
            },
            /*nuw_step=*/true);
        cur_out = res[0];
        any_err = u.Or(u.b.CreateOrReduce(res[1]), u.b.CreateOrReduce(res[2]));
      }
      if (!all_unchecked_pk || any_err != BFalse(u)) {
        BB* ok = u.BB(fn, "stage.ok");
        CBr(u, any_err, overflow, ok, u.UnlikelyWeights());
        SetIP(u, ok);
      }
      LFn* edge = ensure_packed_edge_fn();
      BB* run_t = u.BB(fn, "packed.tail.call");
      BB* ret_t = u.BB(fn, "packed.tail.ret");
      CBr(u, u.Ult(vec_end, count_arg), run_t, ret_t, u.UnlikelyWeights());
      SetIP(u, run_t);
      auto* tc =
          u.b.CreateCall(edge, {outer->getArg(0), outer->getArg(1), vec_end,
                                count_arg, cur_out, logical_rows_arg});
      tc->setTailCallKind(llvm::CallInst::TCK_Tail);
      Ret(u, tc);
      SetIP(u, ret_t);
      Ret(u, cur_out);
      return;
    }

    if (is_reduce) {
      CHECK_MSG(W <= 8U, "reduce oow_scratch holds at most 8 i64 lanes");
      const size_t na = reduce_aggs.size();
      // G1: hoist invariant direct-input pointers, null bitmaps, and K5b `w0`
      // shifts into the preheader while they fit comfortably in GPRs. The
      // all-nonnull version is a separate variant (`reduce_assume_nn`).
      const bool hoist_ptrs = !defer_in_ptrs && na <= 6U;
      const bool hoist_w0 =
          hoist_ptrs ||
          std::ranges::count_if(reduce_aggs, [](const StageAggBinding& ab) {
            return ab.spec.kind == JitStageAggKind::kSumDouble;
          }) <= 4;
      vector<Val*> dvals(na, nullptr);
      vector<Val*> dnulls(na, nullptr);
      vector<Val*> w0(na, nullptr);
      for (size_t a = 0; a < na; ++a) {
        const auto& ab = reduce_aggs[a];
        if (hoist_ptrs && ab.expr_index == StageAggBinding::kDirectInput) {
          if (ab.spec.nullable && !reduce_assume_nn) dnulls[a] = load_dnulls(a);
          if (ab.spec.kind != JitStageAggKind::kCountStar &&
              ab.spec.kind != JitStageAggKind::kCountExpr) {
            dvals[a] = load_dvals(a);
          }
        }
        if (hoist_w0 && ab.spec.kind == JitStageAggKind::kSumDouble)
          w0[a] = load_window(a);
      }
      const std::unordered_map<Val*, Val*> no_bm_words;
      vector<vector<VecChecked>> evals(programs.size());
      auto run_frame = [&](const LambScalar& prog,
                           span<const InputBinding> cols, Val* literals,
                           const DerivedMap& derived,
                           const StageOptResult& facts,
                           const SimdSliceFrame& slices, const ReduceGroup& g,
                           Val** err) {
        Val* e = vi1(false);
        Val* r = vi1(false);
        auto vals =
            eval_vec(prog, cols, literals, derived, no_bm_words, g.idx,
                     u.And(g.idx, u.I64(63)), /*all_nn=*/reduce_assume_nn, &e,
                     &r, use_opt_facts ? &facts : nullptr, {}, {}, {}, nullptr,
                     slices.has_slice ? &slices : nullptr, alignof(int64_t),
                     g.rows, g.rows != nullptr ? g.live : nullptr);
        *err =
            is_i1_false(e) && is_i1_false(r) ? vi1(false) : u.b.CreateOr(e, r);
        return vals;
      };
      struct {
        std::function<ReduceGroup(Val*)> open;
        std::function<std::pair<Val*, Val*>(const ReduceGroup&)> filter;
        std::function<Val*(size_t, const ReduceGroup&)> frame;
        std::function<SsaLane(size_t, uint32_t)> root;
        std::function<SsaLane(size_t, const ReduceGroup&, bool)> direct;
        std::function<Val*(size_t)> window;
      } lanes{
          .open = [&](Val* idx) -> ReduceGroup {
            if (!is_reduce_sel_simd) return {.idx = idx};
            auto [rows, live, _] =
                load_selected_rows(selection_arg, idx, count_arg,
                                   {in_scope_md, in_noalias_md}, "rsel");
            return {.idx = idx, .rows = rows, .live = live};
          },
          .filter = [&](const ReduceGroup& g) -> std::pair<Val*, Val*> {
            Val* err = nullptr;
            const auto vals =
                run_frame(*filter, filter_cols, filter_literals, filter_derived,
                          filter_opt, filter_slice_frame, g, &err);
            const auto& t = vals.back().value;
            return {u.b.CreateLogicalAnd(u.b.CreateNot(t.is_null),
                                         u.b.CreateICmpNE(as_i64(t), vi64(0))),
                    err};
          },
          .frame = [&](size_t e, const ReduceGroup& g) -> Val* {
            Val* err = nullptr;
            evals[e] = run_frame(*programs[e], bindings[e].cols,
                                 bindings[e].literals, bindings[e].derived,
                                 proj_opts[e], proj_slice_frames[e], g, &err);
            return err;
          },
          .root = [&](size_t e, uint32_t id) -> SsaLane {
            const auto& v = evals[e][id].value;
            return {as_i64(v), v.is_null};
          },
          .direct = [&](size_t a, const ReduceGroup& g,
                        bool want_bits) -> SsaLane {
            SsaLane x{vi64(0), vi1(false)};
            Val* live = g.live != nullptr ? g.live : vi1(true);
            if (reduce_aggs[a].spec.nullable && !reduce_assume_nn) {
              Val* bm = dnulls[a] != nullptr ? dnulls[a] : load_dnulls(a);
              x.is_null = g.rows != nullptr ? gather_bm_at(bm, g.rows, live)
                                            : load_bm_slice_at(bm, g.idx);
            }
            if (!want_bits) return x;
            Val* dv = dvals[a] != nullptr ? dvals[a] : load_dvals(a);
            if (g.rows != nullptr) {
              x.bits = gather_vec_lane(/*flt=*/false, dv, g.rows, live);
            } else {
              x.bits = load_vec_lane(/*flt=*/false, dv, g.idx);
              TagAlias(llvm::cast<llvm::Instruction>(x.bits), in_scope_md,
                       in_noalias_md);
            }
            return x;
          },
          .window = [&](size_t a) {
            return w0[a] != nullptr ? w0[a] : load_window(a);
          },
      };
      emit_reduce(W, filter && !is_reduce_sel_simd ? "rflt" : "r.vec", lanes);
      return;
    }

    // Main 64-row Word64MaskSkip block loop (single post-loop error exit).
    // L17 + C9 + M9 + S7: full 64-row SIMD body with `<W x i1>` error/replay
    // accumulators deferred to loop exit (and omitted entirely when every
    // frame is `all_unchecked`), `M9` masked compressstore, and `S7` 4-band
    // Word64 dispatch (`0` / `1..8` / `9..63` / `64`) for filter+project.
    const bool simd_all_nn = is_single_hot || unique_bitmaps.empty();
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
          if (inst.kind == LambScalar::Kind::kDerivedFrame ||
              id >= proj_opts[0].facts.size() || meta0[id].HasFatal() ||
              (meta0[id].MayError() &&
               proj_opts[0].facts[id].unchecked == FactStrength::kNone) ||
              (inst.kind == LambScalar::Kind::kBinary &&
               inst.type == ValueType::kDate &&
               proj_opts[0].facts[id].date_range_check_free ==
                   FactStrength::kNone)) {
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
    Val* full_end = u.And(count_arg, u.I64(~uint64_t{63}));
    const SimdDecFrame* flt_dec_ptr =
        filter_dec_frame.has_numeric ? &filter_dec_frame : nullptr;
    auto proj_dec_ptr = [&](size_t i) -> const SimdDecFrame* {
      return proj_dec_frames[i].has_numeric ? &proj_dec_frames[i] : nullptr;
    };
    const SimdSliceFrame* flt_slice_ptr =
        filter_slice_frame.has_slice ? &filter_slice_frame : nullptr;
    auto proj_slice_ptr = [&](size_t i) -> const SimdSliceFrame* {
      return proj_slice_frames[i].has_slice ? &proj_slice_frames[i] : nullptr;
    };

    // Safe runtime alignment specialization (W * 8B == 64B on AVX-512, 32B on
    // AVX2, 16B on NEON) for compact hot loops so 64B-aligned `TileView`
    // arrays emit `align 64` vector loads/stores while 8B-aligned test/caller
    // buffers stay 100% SIGSEGV-free.
    const unsigned full_vec_align = W * sizeof(int64_t);
    auto collect_aligned_ptrs = [&](bool include_outputs,
                                    vector<Val*>* out_ptrs) -> bool {
      if (full_vec_align <= alignof(int64_t)) return false;
      auto add_cols = [&](const LambScalar& p,
                          span<const InputBinding> cols) -> bool {
        if (p.code.size() > 32U) return false;
        for (const auto& inst : p.code) {
          if (inst.kind != kInput) continue;
          if (LambScalar::SliceInput(inst.type) ||
              inst.type == ValueType::kNumeric) {
            return false;
          }
          if (inst.lhs >= cols.size() || cols[inst.lhs].data == nullptr) {
            return false;
          }
          Val* d = cols[inst.lhs].data;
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
          if (bindings[out_i].values == nullptr) return false;
          Val* v = bindings[out_i].values;
          if (std::ranges::find(*out_ptrs, v) == out_ptrs->end()) {
            out_ptrs->push_back(v);
          }
        }
      }
      return !out_ptrs->empty() && out_ptrs->size() <= 8U;
    };
    auto build_aligned_cond = [&](span<Val* const> ptrs) -> Val* {
      Val* acc = u.I64(0);
      for (Val* p : ptrs) {
        acc = u.Or(acc, u.b.CreatePtrToInt(p, u.i64));
      }
      return u.Eq(u.And(acc, u.I64(full_vec_align - 1U)), u.I64(0));
    };

    // ---- P1-1: region bindings over flat columns ---------------------------
    // One `<W x T>` lane group of a fused region.
    using BmWords = std::unordered_map<Val*, Val*>;
    struct LaneGroup {
      Val* base{};           // First physical lane.
      Val* off{};            // Lane offset inside its Word64 block.
      const BmWords* bmw{};  // Input null-bitmap words of that block.
      Val* out{};            // Output ordinal of the first stored lane.
      unsigned align{alignof(int64_t)};
      Val* rows{};  // Selected physical rows to gather (null: contiguous).
      Val* live{};  // Lanes whose projection is observed (null: all W).
      Val* keep{};  // Set by `kFilter`: lanes that pass.
      span<const uint8_t> needed{};  // L19 slice: instructions of its cone...
      span<const size_t> roots{};    // ...and the output roots it stores.
    };
    enum class LaneStore : uint8_t { kDense, kMasked, kCompress };
    // Loop-carried values of a region; `FlowShape` selects which become PHIs.
    struct FlowState {
      Val* cursor{};
      Val* err{};
      Val* rep{};
      vector<Val*> nw;
    };
    struct FlowShape {
      bool cursor{false};
      bool errors{true};
      size_t nulls{0};
    };
    const FlowState flow0{u.I64(0), vi1(false), vi1(false),
                          vector<Val*>(simd_nw_cnt, u.I64(0))};
    auto pack_flow = [](const FlowShape& sh, const FlowState& fs) {
      vector<Val*> out;
      out.reserve(3 + sh.nulls);
      if (sh.cursor) out.push_back(fs.cursor);
      if (sh.errors) {
        out.push_back(fs.err);
        out.push_back(fs.rep);
      }
      out.insert(out.end(), fs.nw.begin(),
                 fs.nw.begin() + static_cast<ptrdiff_t>(sh.nulls));
      return out;
    };
    auto unpack_flow = [&](const FlowShape& sh, const auto& vals) {
      FlowState fs = flow0;
      size_t k = 0;
      if (sh.cursor) fs.cursor = vals[k++];
      if (sh.errors) {
        fs.err = vals[k++];
        fs.rep = vals[k++];
      }
      fs.nw.resize(sh.nulls);
      for (Val*& w : fs.nw) w = vals[k++];
      return fs;
    };
    // `kFilter`: lanes of `g` passing every conjunct in `conjuncts` (default:
    // the whole predicate). Errors accumulate in `fs`.
    const auto flt_root =
        filter ? static_cast<uint32_t>(filter->code.size() - 1U) : 0U;
    auto filter_lanes = [&](const LaneGroup& g, FlowState& fs,
                            span<const uint8_t> cone,
                            span<const uint32_t> conjuncts) -> Val* {
      auto vals =
          eval_vec(*filter, filter_cols, filter_literals, filter_derived,
                   *g.bmw, g.base, g.off, simd_all_nn, &fs.err, &fs.rep,
                   use_opt_facts ? &filter_opt : nullptr, {}, cone, {},
                   flt_dec_ptr, flt_slice_ptr, g.align);
      Val* keep = nullptr;
      for (const uint32_t id : conjuncts) {
        const auto& t = vals[id].value;
        Val* k = u.b.CreateAnd(u.b.CreateNot(t.is_null),
                               u.b.CreateICmpNE(as_i64(t), vi64(0)));
        if (!all_frames_unchecked) {
          k = u.b.CreateAnd(k, u.b.CreateNot(vals[id].failed));
        }
        keep = keep != nullptr ? u.b.CreateAnd(keep, k) : k;
      }
      return keep;
    };
    // `kProject` + implicit out.store: evaluates frame `i` and stores its roots
    // at `g.out`, leaving their null lanes in `vnulls` (skipped when elided).
    auto project_lanes = [&](size_t i, const LaneGroup& g, LaneStore mode,
                             FlowState& fs, vector<Val*>& vnulls) {
      const auto& out = bindings[i];
      const auto& prog = *programs[i];
      const bool restricted = i == 0 && restrict_proj0;
      span<const uint8_t> needed = g.needed;
      span<const size_t> roots = g.roots;
      if (restricted && needed.empty()) needed = active_proj0_needed;
      if (restricted && roots.empty() && !prog.outputs.empty())
        roots = active_out_slots;
      Val* pe = vi1(false);
      Val* pr = vi1(false);
      auto vals = eval_vec(prog, out.cols, out.literals, out.derived, *g.bmw,
                           g.base, g.off, simd_all_nn, &pe, &pr,
                           use_opt_facts ? &proj_opts[i] : nullptr, {}, needed,
                           roots, proj_dec_ptr(i), proj_slice_ptr(i), g.align,
                           g.rows, g.rows != nullptr ? g.live : nullptr);
      if (g.live != nullptr) {
        // Projection errors are observable only on live lanes; `select` (not
        // `and`) keeps poison on dead lanes out of the OR-reduced branch.
        pe = u.b.CreateSelect(g.live, pe, vi1(false));
        pr = u.b.CreateSelect(g.live, pr, vi1(false));
      }
      fs.err = u.b.CreateOr(fs.err, pe);
      fs.rep = u.b.CreateOr(fs.rep, pr);
      auto store_root = [&](size_t id, size_t out_idx, size_t nw_pos) {
        const VecLane& x = vals[id].value;
        const Binding& dst = bindings[out_idx];
        if (decimal_output_at(out_idx).layout == DecimalLayout::kDec64) {
          Val* xv = as_i64(x);
          Val* mag =
              u.b.CreateCall(u.Intrinsic(Intr::abs, {v64}), {xv, BFalse(u)});
          Val* oob = u.b.CreateICmpUGE(
              mag, vi64(static_cast<uint64_t>(kDecimal64MaxUnscaled) + 1ULL));
          Val* act_nn = u.b.CreateNot(x.is_null);
          if (g.live != nullptr) act_nn = u.b.CreateAnd(g.live, act_nn);
          fs.rep =
              u.b.CreateOr(fs.rep, u.b.CreateSelect(act_nn, oob, vi1(false)));
        }
        switch (mode) {
          case LaneStore::kDense:
            store_vec_lane(x, dst.values, g.out, g.align);
            break;
          case LaneStore::kMasked:
            TagAlias(u.b.CreateMaskedStore(
                         as_bits_v(x.v),
                         u.b.CreateInBoundsGEP(u.i64, dst.values, g.out),
                         llvm::Align(alignof(int64_t)), g.live),
                     dst.val_alias.scope, dst.val_alias.noalias);
            break;
          case LaneStore::kCompress:
            emit_compress_val(x, dst.values, g.out, g.live);
            break;
        }
        if (nw_pos < vnulls.size()) vnulls[nw_pos] = x.is_null;
      };
      if (prog.outputs.empty()) {
        if (!restrict_proj0 || is_active_out(i))
          store_root(vals.size() - 1, i, restrict_proj0 ? 0U : i);
      } else if (!roots.empty()) {
        for (size_t k = 0; k < roots.size(); ++k)
          store_root(prog.outputs[roots[k]], roots[k], k);
      } else {
        for (size_t j = 0; j < prog.outputs.size(); ++j)
          store_root(prog.outputs[j], j, j);
      }
    };
    // Emits ops [op_begin, op_end) of `stage_ir` as one W-lane loop. `open`
    // binds the group for a lane ordinal; `close` publishes its survivors.
    const size_t filter_off = filter ? 1U : 0U;
    const auto first_project = static_cast<uint32_t>(
        std::ranges::find(stage_ir.ops, StageProgram::OpKind::kProject,
                          &StageProgram::Op::kind) -
        stage_ir.ops.begin());
    const auto all_ops = static_cast<uint32_t>(stage_ir.ops.size());
    std::function<Val*(const LaneGroup&, FlowState&)> filter_op =
        [&](const LaneGroup& g, FlowState& fs) {
          return filter_lanes(g, fs, {}, span<const uint32_t>(&flt_root, 1));
        };
    auto run_region = [&](uint32_t op_begin, uint32_t op_end, Val* begin,
                          Val* end, const FlowShape& shape, const FlowState& in,
                          string_view tag, LaneStore mode, auto&& open,
                          auto&& close) -> FlowState {
      LaneGroup g;
      FlowState fs;
      vector<Val*> vnulls;
      auto res = EmitRegion(W, fn, stage_ir, op_begin, op_end, begin, end,
                            pack_flow(shape, in), tag,
                            RegionHooks{
                                .begin = [&](Val* lane, const auto& st) {
                                  fs = unpack_flow(shape, st);
                                  vnulls.assign(shape.nulls, vi1(false));
                                  g = open(lane, fs);
                                },
                                .filter = [&](const StageProgram::Op&) {
                                  g.keep = filter_op(g, fs);
                                },
                                .project = [&](const StageProgram::Op& op) {
                                  project_lanes(op.scalar_id - filter_off, g,
                                                mode, fs, vnulls);
                                },
                                .end = [&] {
                                  close(g, fs, vnulls);
                                  return pack_flow(shape, fs);
                                },
                            });
      return unpack_flow(shape, res);
    };
    // Word64 strip-mined outer loop: `body(blk, word_idx, fs)`.
    auto for_words = [&](Val* begin, Val* end, const FlowShape& shape,
                         const FlowState& in, string_view tag, auto&& body) {
      return unpack_flow(shape, EmitWord64LoopRegion(
                                    fn, begin, end, pack_flow(shape, in), tag,
                                    [&](Val* blk, Val* word_idx,
                                        const auto& st) -> vector<Val*> {
                                      FlowState fs = unpack_flow(shape, st);
                                      body(blk, word_idx, fs);
                                      return pack_flow(shape, fs);
                                    },
                                    /*nuw_step=*/true));
    };
    auto load_bm_words = [&](span<Val* const> bms, Val* word_idx) {
      BmWords words;
      for (Val* bm : bms) words.emplace(bm, load_bm_word(bm, word_idx));
      return words;
    };
    const BmWords no_bm_words;
    auto flat_group = [&](unsigned align) {
      return [&, align](Val* lane, const FlowState&) {
        return LaneGroup{.base = lane,
                         .off = u.I64(0),
                         .bmw = &no_bm_words,
                         .out = lane,
                         .align = align};
      };
    };
    auto word_group = [&](Val* blk, const BmWords& words, Val* out_base) {
      return [&, blk, out_base](Val* off, const FlowState&) {
        return LaneGroup{.base = u.b.CreateAdd(blk, off, "", true, false),
                         .off = off,
                         .bmw = &words,
                         .out = u.b.CreateAdd(out_base, off, "", true, false)};
      };
    };
    auto keep_rows = [&](const LaneGroup& g, FlowState& fs,
                         const vector<Val*>&) {
      emit_compress_rows(fs.cursor, g.base, g.keep);
      fs.cursor =
          u.b.CreateAdd(fs.cursor, popcnt_mask(g.keep), "", true, false);
    };
    auto dense_nulls = [&](const LaneGroup& g, FlowState& fs,
                           const vector<Val*>& vnulls) {
      for (size_t k = 0; k < fs.nw.size(); ++k)
        fs.nw[k] = append_vec_null(fs.nw[k], vnulls[k], g.off);
    };
    // L4: runs `emit(align, tag)` in an aligned and an unaligned version,
    // chosen once by the runtime alignment of `ptrs`.
    auto version_on_align = [&](bool enable, span<Val* const> ptrs,
                                const std::string& tag,
                                auto&& emit) -> FlowState {
      if (!enable) return emit(unsigned{alignof(int64_t)}, tag);
      BB* al_bb = u.BB(fn, tag + ".a64");
      BB* un_bb = u.BB(fn, tag + ".u");
      BB* mg_bb = u.BB(fn, tag + ".m");
      CBr(u, build_aligned_cond(ptrs), al_bb, un_bb, u.LikelyWeights());
      SetIP(u, al_bb);
      const FlowState a = emit(full_vec_align, tag);
      BB* al_end = u.b.GetInsertBlock();
      Br(u, mg_bb);
      SetIP(u, un_bb);
      const FlowState b = emit(unsigned{alignof(int64_t)}, tag + ".u");
      BB* un_end = u.b.GetInsertBlock();
      Br(u, mg_bb);
      SetIP(u, mg_bb);
      auto merge = [&](Val* x, Val* y) -> Val* {
        return x == y ? x : u.Phi2(x->getType(), x, al_end, y, un_end);
      };
      return {merge(a.cursor, b.cursor),
              merge(a.err, b.err),
              merge(a.rep, b.rep),
              {}};
    };
    const auto has_double_inst = [](const LambScalar* p) noexcept {
      return p != nullptr &&
             std::ranges::any_of(p->code, [](const LambScalar::Inst& ins) {
               return ins.type == ValueType::kDouble;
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
      // S1/S2/S4: order pure commutable AND conjuncts by cost/P(stop) and gate
      // heavy conjuncts (LIKE/IN/slice/numeric/builtin) behind an early
      // empty-mask check after cheap fixed-width SIMD conjuncts.
      vector<uint32_t> s2_cheap_ids;
      vector<uint32_t> s2_heavy_ids;
      vector<uint8_t> s2_cheap_cone;
      vector<uint8_t> s2_heavy_cone;
      bool use_s2_cluster_gate = false;
      if (use_opt_facts && filter->outputs.empty() &&
          filter->code.size() >= 3U && filter->code.back().kind == kBinary &&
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
          auto in_vec = [](const vector<uint32_t>& v, uint32_t id) noexcept {
            return std::ranges::find(v, id) != v.end();
          };
          bool ok = true;
          for (const uint32_t id : ordered) {
            if (id >= filter_opt.facts.size() ||
                filter_opt.facts[id].error_state != ErrorState::kNever ||
                filter->code[id].type != ValueType::kInt64) {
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
          auto build_cone = [&](span<const uint32_t> roots,
                                vector<uint8_t>* cone) -> bool {
            cone->assign(filter->code.size(), 0U);
            vector<uint32_t> stk(roots.begin(), roots.end());
            while (!stk.empty()) {
              const uint32_t cur_id = stk.back();
              stk.pop_back();
              if ((*cone)[cur_id] != 0U) continue;
              if (filter->MaskOf(cur_id) != LambScalar::kRootMask) return false;
              (*cone)[cur_id] = 1U;
              filter->ForEachOperand(cur_id,
                                     [&](uint32_t ch, LambScalar::Mask) {
                                       if ((*cone)[ch] == 0U) stk.push_back(ch);
                                     });
            }
            return true;
          };
          if (ok && !s2_cheap_ids.empty() && !s2_heavy_ids.empty() &&
              build_cone(s2_cheap_ids, &s2_cheap_cone) &&
              build_cone(s2_heavy_ids, &s2_heavy_cone)) {
            use_s2_cluster_gate = true;
          }
        }
      }
      if (use_s2_cluster_gate) {
        filter_op = [&](const LaneGroup& g, FlowState& fs) -> Val* {
          Val* cheap_keep = filter_lanes(g, fs, s2_cheap_cone, s2_cheap_ids);
          BB* pre_bb = u.b.GetInsertBlock();
          BB* heavy_bb = u.BB(fn, "s2.heavy");
          BB* done_bb = u.BB(fn, "s2.done");
          CBr(u, u.Ne(pack_mask(cheap_keep), u.I64(0)), heavy_bb, done_bb);
          SetIP(u, heavy_bb);
          FlowState hs = flow0;
          Val* heavy_keep = u.b.CreateAnd(
              cheap_keep, filter_lanes(g, hs, s2_heavy_cone, s2_heavy_ids));
          Val* err_m = u.b.CreateOr(fs.err, u.b.CreateAnd(hs.err, cheap_keep));
          Val* rep_m = u.b.CreateOr(fs.rep, u.b.CreateAnd(hs.rep, cheap_keep));
          BB* heavy_end = u.b.GetInsertBlock();
          Br(u, done_bb);
          SetIP(u, done_bb);
          Val* keep =
              u.Phi2(v1, vi1(false), pre_bb, heavy_keep, heavy_end, "s2.keep");
          fs.err = u.Phi2(v1, fs.err, pre_bb, err_m, heavy_end, "s2.err");
          fs.rep = u.Phi2(v1, fs.rep, pre_bb, rep_m, heavy_end, "s2.rep");
          return keep;
        };
      }
      // Filter-only SIMD: stream-compact matching 32-bit row ordinals with M9
      // (vpcompressd on AVX-512F/VL). `hot` runs a flat step=W loop with zero
      // bitmap loads and zero error PHIs when `all_frames_unchecked`.
      FlowShape shape = err_shape;
      shape.cursor = true;
      if (simd_all_nn) {
        // C4: G2-driven wide narrow-lane SIMD filter (`<64/32/16 x i8>`,
        // `<32/16/8 x i16>`, `<16/8/4 x i32>`) when all live filter ops are
        // proven narrow INT64/DATE/TIME and unchecked, with O(1) runtime
        // kFrameSlot bounds guard before the loop.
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
            if (ins.kind == kBinary &&
                (ins.op == BO::kAdd || ins.op == BO::kSubtract)) {
              has_add_sub = true;
              break;
            }
          }
          for (size_t id = 0; id < filter->code.size(); ++id) {
            const auto& ins = filter->code[id];
            if (ins.kind == kMask) {
              if (ins.GetMaskOp() == LambScalar::MaskOp::kOnError) {
                narrow_ok = false;
                break;
              }
              continue;
            }
            if (ins.type != ValueType::kInt64 && ins.type != ValueType::kDate &&
                ins.type != ValueType::kTime) {
              narrow_ok = false;
              break;
            }
            bool op_ok = false;
            switch (ins.kind) {
              case kImm:
              case kFrameSlot:
              case kInput:
              case kInRange:
              case kSelect:
                op_ok = true;
                break;
              case kUnary:
                op_ok = (ins.unary != UnaryOperation::kMinus);
                break;
              case kBinary:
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
            if (ins.kind == kFrameSlot && !has_add_sub) {
              // Guarded dynamically in O(1) prologue against [nmin, nmax].
              continue;
            }
            const auto& ff = filter_opt.facts[id];
            if (ff.range_strength == FactStrength::kNone ||
                ff.narrow_signed_bits == 0U || ff.narrow_signed_bits > 32U) {
              narrow_ok = false;
              break;
            }
            max_nb = std::max(max_nb, ff.narrow_signed_bits);
          }
          if (narrow_ok && max_nb > 0U) {
            const uint8_t eb = max_nb <= 8U ? 8U : (max_nb <= 16U ? 16U : 32U);
            const auto feats_n = jit_detail::TryGetHostTargetFeaturesLE();
            const unsigned wn =
                feats_n ? jit_detail::SimdLaneWidthForBits(
                              *feats_n, eb, jit_detail::PreferJitVectorWidth())
                        : 0U;
            if (wn > W && wn <= 64U) {
              narrow_flt_bits = eb;
              narrow_flt_w = wn;
            }
          }
        }
        Val* flt_start = u.I64(0);
        Val* flt_init_cur = u.I64(0);
        if (narrow_flt_bits > 0U && narrow_flt_w > W) {
          const LaneShape narrow{
              .width = narrow_flt_w,
              .elem = u.b.getIntNTy(narrow_flt_bits),
              .checked = false,
          };
          const int64_t nmax = (int64_t{1} << (narrow_flt_bits - 1U)) - 1;
          // O(1) guard: every bound literal must fit the narrow lanes.
          Val* can_narrow = BTrue(u);
          vector<Val*> lits(filter->num_frame_slots, nullptr);
          for (const auto& ins : filter->code) {
            if (ins.kind != kFrameSlot || lits[ins.lhs] != nullptr) continue;
            lits[ins.lhs] = u.LoadAt(u.i64, filter_literals, u.I64(ins.lhs),
                                     alignof(int64_t), true);
            can_narrow =
                u.And(can_narrow,
                      u.Not(EmitOutside(u, lits[ins.lhs], -nmax - 1, nmax)));
          }
          Val* n_end = u.Sel(
              can_narrow,
              u.And(full_end, u.I64(~static_cast<uint64_t>(narrow_flt_w - 1U))),
              u.I64(0));
          vector<uint32_t> order(filter->code.size());
          std::iota(order.begin(), order.end(), uint32_t{0});
          vector<SsaLane> vals;
          Val* lane_base = nullptr;
          Val* cur = nullptr;
          auto nres = EmitRegion(
              narrow_flt_w, fn, stage_ir, 0, first_project, u.I64(0), n_end,
              {u.I64(0)}, "simd.flt.nar",
              RegionHooks{
                  .begin = [&](Val* lane, const auto& st) {
                    lane_base = lane;
                    cur = st[0];
                  },
                  .filter = [&](const StageProgram::Op&) {
                    (void)EmitFrameLanes(
                        u, *filter, filter_opt, order, narrow,
                        [&](uint32_t slot) -> SsaLane {
                          Val* raw = u.Load(
                              llvm::FixedVectorType::get(u.i64, narrow_flt_w),
                              u.b.CreateInBoundsGEP(
                                  u.i64, filter_cols[slot].data, lane_base),
                              alignof(int64_t));
                          Val* v =
                              u.b.CreateTrunc(raw, LaneTy(raw, narrow.elem));
                          return {v, u.b.CreateVectorSplat(narrow_flt_w,
                                                           BFalse(u))};
                        },
                        [&](uint32_t slot) { return lits[slot]; }, vals);
                    cur = EmitAppendRows(
                        u, fn,
                        u.Ne(vals.back().bits, LaneC(vals.back().bits, 0)),
                        lane_base, logical_rows_arg, cur, narrow_flt_w,
                        tgt_feats);
                  },
                  .end = [&] { return vector<Val*>{cur}; },
              });
          flt_start = n_end;
          flt_init_cur = nres[0];
        }
        vector<Val*> align_ptrs;
        const bool do_align_spec =
            may_version_align && !filter_slice_frame.has_slice &&
            narrow_flt_bits == 0U &&
            collect_aligned_ptrs(/*include_outputs=*/false, &align_ptrs);
        FlowState start = flow0;
        start.cursor = flt_init_cur;
        body = version_on_align(do_align_spec, align_ptrs, "simd.flt.hot",
                                [&](unsigned align, const std::string& tag) {
                                  return run_region(
                                      0, first_project, flt_start, full_end,
                                      shape, start, tag, LaneStore::kDense,
                                      flat_group(align), keep_rows);
                                });
      } else {
        shape.errors = true;
        body = for_words(
            u.I64(0), full_end, shape, flow0, "simd.w64",
            [&](Val* blk, Val* word_idx, FlowState& fs) {
              const BmWords words = load_bm_words(unique_bitmaps, word_idx);
              fs = run_region(0, first_project, u.I64(0), u.I64(64), shape, fs,
                              "simd.flt.warm", LaneStore::kDense,
                              word_group(blk, words, u.I64(0)), keep_rows);
            });
      }
    } else if (!filter) {
      // Projection-only SIMD. L3/L14/L19: wide merged multi-root DAGs
      // (`programs.size() == 1 && outputs.size() >= 2`) are sliced vertically
      // into root groups that run as sequential loops inside one L5a tile
      // (`tile_rows` of the planned region), keeping input columns hot in L1
      // and only each slice's cone, bitmaps, and null-word PHIs live.
      const vector<MultiRootProjGroup> mr_groups =
          (use_opt_facts && programs.size() == 1U &&
           programs[0]->outputs.size() >= 2U)
              ? BuildMultiRootProjGroups(*programs[0], &proj_opts[0],
                                         /*has_input_bms=*/!simd_all_nn,
                                         /*carry_out_nulls=*/!elide_simd_nulls,
                                         active_root_mask)
              : vector<MultiRootProjGroup>{};
      // Emits one slice (or, with `grp == nullptr`, every root) over
      // [begin, end) and returns its error/replay accumulators.
      auto emit_slice = [&](const MultiRootProjGroup* grp, Val* begin, Val* end,
                            unsigned align,
                            const std::string& tag) -> FlowState {
        FlowShape shape = err_shape;
        if (grp != nullptr) shape.errors = !grp->unchecked || any_dec_deopt;
        auto sliced = [&](auto open) {
          return [&, open](Val* lane, const FlowState& fs) {
            LaneGroup g = open(lane, fs);
            if (grp != nullptr) {
              g.needed = grp->needed;
              g.roots = grp->roots;
            }
            return g;
          };
        };
        if (elide_simd_nulls) {
          return run_region(0, all_ops, begin, end, shape, flow0, tag,
                            LaneStore::kDense, sliced(flat_group(align)),
                            dense_nulls);
        }
        vector<Val*> bms = unique_bitmaps;
        if (grp != nullptr) {
          bms.clear();
          for (const uint32_t slot : grp->in_slots) {
            const auto& cols = bindings[0].cols;
            Val* bm = slot < cols.size() ? cols[slot].bitmap : nullptr;
            if (!simd_all_nn && bm != nullptr &&
                std::ranges::find(bms, bm) == bms.end()) {
              bms.push_back(bm);
            }
          }
        }
        const span<const size_t> slots =
            grp != nullptr ? span<const size_t>(grp->roots) : active_out_slots;
        shape.errors = true;
        return for_words(
            begin, end, shape, flow0, "simd.w64",
            [&](Val* blk, Val* word_idx, FlowState& fs) {
              const BmWords words = load_bm_words(bms, word_idx);
              FlowState in = fs;
              in.nw.assign(slots.size(), u.I64(0));
              const FlowState res = run_region(
                  0, all_ops, u.I64(0), u.I64(64), {.nulls = slots.size()}, in,
                  simd_all_nn ? "simd.hot" : "simd.warm", LaneStore::kDense,
                  sliced(word_group(blk, words, blk)), dense_nulls);
              for (size_t k = 0; k < slots.size(); ++k)
                store_null_word(res.nw[k], bindings[slots[k]], word_idx);
              fs.err = res.err;
              fs.rep = res.rep;
            });
      };
      if (!mr_groups.empty()) {
        const uint32_t l1_tile = std::min(region_plan.tile_rows, 256U);
        const FlowShape shape{
            .errors = !elide_simd_nulls || any_dec_deopt ||
                      !std::ranges::all_of(mr_groups,
                                           &MultiRootProjGroup::unchecked)};
        body = unpack_flow(shape, EmitTiledLoopRegion(
                                      fn, u.I64(0), full_end, l1_tile,
                                      pack_flow(shape, flow0), "simd.l19.tile",
                                      [&](Val* tile_start, Val* tile_end, Val*,
                                          const auto& st) -> vector<Val*> {
                                        FlowState fs = unpack_flow(shape, st);
                                        for (const auto& grp : mr_groups) {
                                          const FlowState r = emit_slice(
                                              &grp, tile_start, tile_end,
                                              alignof(int64_t), "simd.hot");
                                          fs.err = u.b.CreateOr(fs.err, r.err);
                                          fs.rep = u.b.CreateOr(fs.rep, r.rep);
                                        }
                                        return pack_flow(shape, fs);
                                      },
                                      /*nuw_step=*/true));
      } else {
        vector<Val*> align_ptrs;
        const bool do_align_spec =
            elide_simd_nulls && may_version_align && !any_proj_slice_deopt &&
            collect_aligned_ptrs(/*include_outputs=*/true, &align_ptrs);
        body = version_on_align(do_align_spec, align_ptrs, "simd.hot",
                                [&](unsigned align, const std::string& tag) {
                                  return emit_slice(nullptr, u.I64(0), full_end,
                                                    align, tag);
                                });
      }
      body.cursor = full_end;
    } else {
      const FlowShape shape{.cursor = true, .nulls = simd_nw_cnt};
      // Cut 2 (ROF selectivity-drop compaction + SIMD gather) when planned by
      // `PlanStageRegions` on fixed-width gatherable projections: compact
      // passing rows into `logical_rows` via `vpcompressd` per L1/L2 tile and
      // evaluate the downstream projection ONLY on surviving rows.
      bool can_cut2_gather = region_plan.has_selectivity_cut &&
                             !any_dec_deopt && !any_proj_slice_deopt;
      for (size_t i = 0; i < programs.size() && can_cut2_gather; ++i) {
        const auto& prog = *programs[i];
        for (size_t id = 0; id < prog.code.size(); ++id) {
          if (i == 0 && restrict_proj0 && active_proj0_needed[id] == 0U)
            continue;
          const auto& inst = prog.code[id];
          if (inst.kind == kInput && (LambScalar::SliceInput(inst.type) ||
                                      inst.type == ValueType::kNumeric)) {
            can_cut2_gather = false;
            break;
          }
        }
      }
      if (can_cut2_gather) {
        const uint32_t cut2_tile = region_plan.tile_rows;
        vector<Val*> flt_bms;
        for (const auto& c : filter_cols) {
          if (!simd_all_nn && c.bitmap &&
              std::ranges::find(flt_bms, c.bitmap) == flt_bms.end())
            flt_bms.push_back(c.bitmap);
        }
        auto cut2_body = [&](Val* tile_start, Val* tile_end, Val*,
                             const auto& tst) -> vector<Val*> {
          const FlowState at = unpack_flow(shape, tst);
          // Region 0: SIMD filter + vpcompressd into logical_rows[cur0..).
          const FlowState sel = for_words(
              tile_start, tile_end, {.cursor = true}, at, "rof.sel.w64",
              [&](Val* blk, Val* word_idx, FlowState& fs) {
                const BmWords words = load_bm_words(flt_bms, word_idx);
                fs = run_region(0, first_project, u.I64(0), u.I64(64),
                                {.cursor = true}, fs, "rof.sel.flt",
                                LaneStore::kDense,
                                word_group(blk, words, u.I64(0)), keep_rows);
              });
          BB* pre_p = u.b.GetInsertBlock();
          BB* do_p = u.BB(fn, "rof.sel.p");
          BB* dn_p = u.BB(fn, "rof.sel.d");
          CBr(u, u.Ult(at.cursor, sel.cursor), do_p, dn_p);
          SetIP(u, do_p);
          // Region 1: SIMD gather projection strictly over the new survivors.
          FlowState in = at;
          in.err = sel.err;
          in.rep = sel.rep;
          Val* live_cnt = nullptr;
          FlowState prj = run_region(
              first_project, all_ops, at.cursor, sel.cursor,
              {.nulls = simd_nw_cnt}, in, "rof.sel.prj", LaneStore::kMasked,
              [&](Val* k_idx, const FlowState&) {
                auto [rows, live, cnt] = load_selected_rows(
                    logical_rows_arg, k_idx, sel.cursor, rows_alias, "rselp");
                live_cnt = cnt;
                return LaneGroup{.base = k_idx,
                                 .off = u.I64(0),
                                 .bmw = &no_bm_words,
                                 .out = k_idx,
                                 .rows = rows,
                                 .live = live};
              },
              [&](const LaneGroup& g, FlowState& fs,
                  const vector<Val*>& vnulls) {
                append_compacted_nulls(g.out, live_cnt, pack_mask(g.live),
                                       vnulls, fs.nw);
              });
          BB* p_end = u.b.GetInsertBlock();
          Br(u, dn_p);
          SetIP(u, dn_p);
          prj.cursor = sel.cursor;
          prj.err = u.Phi2(v1, prj.err, p_end, sel.err, pre_p);
          prj.rep = u.Phi2(v1, prj.rep, p_end, sel.rep, pre_p);
          for (size_t k = 0; k < simd_nw_cnt; ++k)
            prj.nw[k] = u.Phi2(u.i64, prj.nw[k], p_end, at.nw[k], pre_p);
          return pack_flow(shape, prj);
        };
        body = unpack_flow(
            shape, EmitTiledLoopRegion(fn, u.I64(0), full_end, cut2_tile,
                                       pack_flow(shape, flow0), "rof.sel.tile",
                                       cut2_body, /*nuw_step=*/true));
      } else {
        // S7 4-band Word64 for filter + project:
        //   0         -> skip all 64 rows
        //   1..8      -> sparse scalar cttz loop
        //   9..63     -> masked SIMD + M9 compressstore (errors masked by
        //                keep_v)
        //   64 (~0)   -> dense unmasked SIMD
        constexpr uint64_t kSparseTau = 8;
        body = for_words(
            u.I64(0), full_end, shape, flow0, "simd.w64",
            [&](Val* blk, Val* word_idx, FlowState& at) {
              const BmWords words = load_bm_words(unique_bitmaps, word_idx);
              FlowState in = at;
              in.cursor = u.I64(0);  // Accumulates the Word64 pass mask.
              const FlowState flt = run_region(
                  0, first_project, u.I64(0), u.I64(64), {.cursor = true}, in,
                  "simd.flt", LaneStore::kDense,
                  word_group(blk, words, u.I64(0)),
                  [&](const LaneGroup& g, FlowState& fs, const vector<Val*>&) {
                    fs.cursor =
                        u.Or(fs.cursor, u.Shl(pack_mask(g.keep), g.off));
                  });
              Val* pass_word = flt.cursor;
              Val* cursor = at.cursor;

              BB* skip_bb = u.BB(fn, "s7.skip");
              BB* non0_bb = u.BB(fn, "s7.non0");
              BB* all_bb = u.BB(fn, "s7.all");
              BB* partial_bb = u.BB(fn, "s7.part");
              BB* sparse_bb = u.BB(fn, "s7.sparse");
              BB* mid_bb = u.BB(fn, "s7.mid");
              BB* join_bb = u.BB(fn, "s7.j");
              CBr(u, u.Eq(pass_word, u.I64(0)), skip_bb, non0_bb);
              SetIP(u, skip_bb);
              Br(u, join_bb);
              SetIP(u, non0_bb);
              CBr(u, u.Eq(pass_word, u.I64(~uint64_t{0})), all_bb, partial_bb);

              // Band 3: all 64 rows pass -> dense unmasked SIMD.
              SetIP(u, all_bb);
              FlowState prj_in = flt;
              prj_in.nw.assign(simd_nw_cnt, u.I64(0));
              FlowState all =
                  run_region(first_project, all_ops, u.I64(0), u.I64(64),
                             {.nulls = simd_nw_cnt}, prj_in, "simd.prj",
                             LaneStore::kDense, word_group(blk, words, cursor),
                             [&](const LaneGroup& g, FlowState& fs,
                                 const vector<Val*>& vnulls) {
                               dense_nulls(g, fs, vnulls);
                               store_vec_rows(g.out, g.base);
                             });
              if (simd_nw_cnt > 0) {
                Val* wi = u.LShr(cursor, u.I64(6));
                Val* bo = u.And(cursor, u.I64(63));
                Val* bo_zero = u.Eq(bo, u.I64(0));
                Val* rsh = u.And(u.Sub(u.I64(64), bo), u.I64(63));
                for (size_t k = 0; k < simd_nw_cnt; ++k) {
                  Val* bw = all.nw[k];
                  store_null_word(u.Or(at.nw[k], u.Shl(bw, bo)),
                                  bindings[active_out_slots[k]], wi);
                  all.nw[k] = u.Sel(bo_zero, u.I64(0), u.LShr(bw, rsh));
                }
              }
              all.cursor = u.b.CreateAdd(cursor, u.I64(64), "", true, false);
              BB* all_end = u.b.GetInsertBlock();
              Br(u, join_bb);

              // Split partial (1..63) into Band 1 (<=8, cttz) vs Band 2
              // (9..63). Skip scalar Band 1 when a projection has speculative
              // arena-backed slice ops so the SIMD kernel stays 100%
              // arena-free.
              SetIP(u, partial_bb);
              if (any_proj_slice_deopt || any_proj_dec64_out) {
                Br(u, mid_bb);
              } else {
                Val* pop = u.b.CreateCall(u.Intrinsic(Intr::ctpop, {u.i64}),
                                          {pass_word});
                CBr(u, u.Ule(pop, u.I64(kSparseTau)), sparse_bb, mid_bb);
              }

              // Band 1: sparse scalar cttz loop.
              SetIP(u, sparse_bb);
              if (filter_dec_frame.may_deopt_in_loop ||
                  filter_slice_frame.may_deopt_in_loop) {
                emit_deopt_if(u.b.CreateOrReduce(flt.rep), "s7.sp.ok");
              }
              auto [sp_cur, sp_err, sp_nw] =
                  emit_cttz_loop(pass_word, blk, cursor, at.nw, simd_all_nn);
              const FlowState sparse{sp_cur,
                                     u.b.CreateOr(flt.err, splat1(sp_err)),
                                     flt.rep, std::move(sp_nw)};
              BB* sp_end = u.b.GetInsertBlock();
              Br(u, join_bb);

              // Band 2: masked SIMD + M9 compressstore.
              SetIP(u, mid_bb);
              FlowState mid_in = at;
              mid_in.err = flt.err;
              mid_in.rep = flt.rep;
              const FlowState mid = run_region(
                  first_project, all_ops, u.I64(0), u.I64(64), shape, mid_in,
                  "s7.vec", LaneStore::kCompress,
                  [&](Val* off, const FlowState& fs) {
                    LaneGroup g = word_group(blk, words, u.I64(0))(off, fs);
                    g.out = fs.cursor;
                    g.live = bm_slice(pass_word, off);
                    return g;
                  },
                  [&](const LaneGroup& g, FlowState& fs,
                      const vector<Val*>& vnulls) {
                    emit_compress_rows(fs.cursor, g.base, g.live);
                    Val* k_cnt = popcnt_mask(g.live);
                    append_compacted_nulls(fs.cursor, k_cnt, pack_mask(g.live),
                                           vnulls, fs.nw);
                    fs.cursor =
                        u.b.CreateAdd(fs.cursor, k_cnt, "", true, false);
                  });
              BB* mid_end = u.b.GetInsertBlock();
              Br(u, join_bb);

              SetIP(u, join_bb);
              FlowState skip = at;
              skip.err = flt.err;
              skip.rep = flt.rep;
              const array<std::pair<const FlowState*, BB*>, 4> preds{
                  {{&skip, skip_bb},
                   {&all, all_end},
                   {&sparse, sp_end},
                   {&mid, mid_end}}};
              auto join = [&](auto&& field) {
                auto* phi = u.b.CreatePHI(field(skip)->getType(), 4);
                for (const auto& [fs, bb] : preds)
                  phi->addIncoming(field(*fs), bb);
                return phi;
              };
              at.cursor = join([](const FlowState& f) { return f.cursor; });
              at.err = join([](const FlowState& f) { return f.err; });
              at.rep = join([](const FlowState& f) { return f.rep; });
              for (size_t k = 0; k < simd_nw_cnt; ++k)
                at.nw[k] = join([k](const FlowState& f) { return f.nw[k]; });
            });
      }
    }
    auto any_lane = [&](Val* v) -> Val* {
      return is_i1_false(v) ? static_cast<Val*>(BFalse(u))
                            : u.b.CreateOrReduce(v);
    };
    Val* body_err = any_lane(body.err);
    Val* body_deopt = any_lane(body.rep);

    // L18 + E10: check deopt before error barrier (RunStage transparently
    // replays on Tier C0 when speculative Dec64 i64 SIMD overflows).
    if (body_deopt != BFalse(u)) {
      BB* no_deopt = u.BB(fn, "stage.nodeopt");
      CBr(u, body_deopt, get_deopt_bb(), no_deopt, u.UnlikelyWeights());
      SetIP(u, no_deopt);
    }
    if (!all_frames_unchecked || body_err != BFalse(u)) {
      BB* ok = u.BB(fn, "stage.ok");
      CBr(u, body_err, overflow, ok, u.UnlikelyWeights());
      SetIP(u, ok);
    }
    Val* out_count = body.cursor;
    if (elide_simd_nulls) {
      // Output null bitmap is elided in hot IR (`outputs[i].nulls` may be
      // nullptr; RunStage zeroes caller-supplied bitmaps in C++).
    } else if (filter && simd_out_count > 0) {
      flush_pending_tail(out_count, body.nw);
    }
    if (use_call_escape_split) {
      // Cut 3 Region 1: run isolated CallEscape root(s) in a separate register
      // frame strictly after Region 0's deopt and post-loop ErrorBarrier pass.
      escape_elide_nulls_for_child = elide_simd_nulls;
      escape_fn = u.CreateFn(
          u.i64, {u.ptr, u.ptr, u.i64, u.ptr, u.ptr, u.ptr, u.ptr},
          "tinylamb_scalar_stage_escape", LFn::InternalLinkage, {}, {}, {}, {});
      escape_fn->addFnAttr(llvm::Attribute::NoInline);
      escape_fn->addFnAttr(llvm::Attribute::NoUnwind);
      escape_fn->addFnAttr(llvm::Attribute::WillReturn);
      BB* esc_bb = u.BB(fn, "rof.escape");
      BB* esc_dn = u.BB(fn, "rof.escape.d");
      CBr(u, u.Ne(out_count, u.I64(0)), esc_bb, esc_dn, u.LikelyWeights());
      SetIP(u, esc_bb);
      Val* esc_ret = u.b.CreateCall(
          escape_fn, {outer->getArg(0),
                      filter ? logical_rows_arg : static_cast<Val*>(null_ptr),
                      out_count, null_ptr, null_ptr, null_ptr, arena_val});
      CBr(u, u.Eq(esc_ret, u.I64(UINT64_MAX)), overflow, esc_dn,
          u.UnlikelyWeights());
      SetIP(u, esc_dn);
    }
    Ret(u, out_count);
  };
  if (is_escape_region) {
    emit_loop(selection_arg, escape_assume_nonnull, "stage_escape");
  } else if (is_packed_edge) {
    emit_loop(nullptr, /*assume_nonnull=*/false, "packed.edge");
  } else if (is_reduce && is_reduce_simd && simd_width >= 2U) {
    emit_simd_dense();
  } else if (is_reduce) {
    vector<vector<Checked>> evals(programs.size());
    struct {
      std::function<ReduceGroup(Val*)> open;
      std::function<std::pair<Val*, Val*>(const ReduceGroup&)> filter;
      std::function<Val*(size_t, const ReduceGroup&)> frame;
      std::function<SsaLane(size_t, uint32_t)> root;
      std::function<SsaLane(size_t, const ReduceGroup&, bool)> direct;
      std::function<Val*(size_t)> window;
    } lanes{
        .open = [&](Val* idx) -> ReduceGroup {
          Val* sel = load_reduce_field(u.ptr, offsetof(ReduceDesc, selection));
          return {.idx = idx,
                  .rows = u.IfElse(
                      u.b.CreateIsNotNull(sel), "rs.l",
                      [&]() -> Val* {
                        return u.Z64(load_in(u.i32, sel, idx, true));
                      },
                      [&]() -> Val* { return idx; })};
        },
        .filter = [&](const ReduceGroup& g) -> std::pair<Val*, Val*> {
          Val* err = BFalse(u);
          const auto vals = evaluate(
              *filter, filter_cols, filter_literals, filter_derived,
              filter_imm_str_globals, filter_hoisted_num_lits, g.rows,
              filter_cache, {}, nullptr, nullptr, {}, {}, nullptr, &err,
              /*dense_inbounds=*/false, false,
              use_opt_facts ? &filter_opt : nullptr);
          const auto& t = vals.back().value;
          return {
              u.b.CreateLogicalAnd(u.Not(t.is_null), u.Ne(t.bits, u.I64(0))),
              err};
        },
        .frame = [&](size_t e, const ReduceGroup& g) -> Val* {
          Val* err = BFalse(u);
          const auto& out = bindings[e];
          evals[e] = evaluate(*programs[e], out.cols, out.literals, out.derived,
                              out.imm_str_globals, out.hoisted_num_lits, g.rows,
                              precomputed[e], {}, nullptr, nullptr, {}, {},
                              nullptr, &err,
                              /*dense_inbounds=*/false, false,
                              use_opt_facts ? &proj_opts[e] : nullptr);
          return err;
        },
        .root = [&](size_t e, uint32_t id) { return evals[e][id].value; },
        .direct = [&](size_t a, const ReduceGroup& g,
                      bool want_bits) -> SsaLane {
          SsaLane x{u.I64(0), BFalse(u)};
          if (reduce_aggs[a].spec.nullable) {
            Val* bm = load_dnulls(a);
            x.is_null = u.IfElse(
                u.b.CreateIsNull(bm), "rsn.0",
                [&]() -> Val* { return BFalse(u); },
                [&]() -> Val* {
                  return IsNull(bm, g.rows, in_scope_md, in_noalias_md, true);
                });
          }
          if (want_bits) x.bits = load_in(u.i64, load_dvals(a), g.rows, true);
          return x;
        },
        .window = load_window,
    };
    emit_reduce(1U, "rs.row", lanes);
  } else if (is_fused_grouped) {
    Ty* i16_ty = u.b.getInt16Ty();
    vector<SoaAggSlot> fg_slots(fg_specs.size());
    size_t fg_stride = 0;
    bool fg_any_expr_dec64 = false;
    for (size_t a = 0; a < fg_specs.size(); ++a) {
      const auto& sp = fg_specs[a];
      fg_any_expr_dec64 |=
          (reduce_aggs[a].expr_index != StageAggBinding::kDirectInput &&
           IsDec64SumSpec(sp));
      SoaAggSlot& s = fg_slots[a];
      s.off = fg_stride;
      if (sp.kind == JitStageAggKind::kSumDouble) {
        s.count_word = 3;
        s.inline_sum =
            sp.lazy_exact_f64 && ((grouped->inline_mask >> a) & 1U) != 0U;
        s.window_sum = !s.inline_sum;
      } else if (sp.kind == JitStageAggKind::kSumInt64) {
        s.count_word = 2;
      } else if (IsAggExtreme(sp.kind)) {
        s.count_word = 1;
      }
      fg_stride += s.count_word + 1U;
    }
    vector<const Val*> fg_in{fg_desc};
    auto add_fg_in = [&](const Val* p) {
      if (p) fg_in.push_back(p);
    };
    add_fg_in(reduce_expr_in_arr);
    add_fg_in(reduce_expr_lit_arr);
    for (const auto& b : bindings) {
      add_fg_in(b.literals);
      for (const auto& c : b.cols) {
        add_fg_in(c.data);
        add_fg_in(c.bitmap);
        add_fg_in(c.inputs_base);
      }
    }
    auto fg_ptr = [&](size_t off, bool is_in = true) -> Val* {
      Val* p = load_fg_raw(u.ptr, off);
      if (is_in) add_fg_in(p);
      return p;
    };
    using FgMiss = JitInt64Kernels::Impl::FusedMissDesc;
    using FgTab = JitInt64Kernels::Impl::FusedTableDesc;
    vector<const Val*> fg_miss;
    Val* soa_buf = fg_soa_buf;
    Val* sel_ptr = fg_ptr(offsetof(FgDesc, selection));
    BB* bail_bb = u.BB(fn, "fg.bail");
    BB* body_bb = u.BB(fn, "fg.body");
    CBr(u, u.Eq(count_arg, u.I64(0)), bail_bb, body_bb, u.UnlikelyWeights());
    SetIP(u, body_bb);
    auto fg_bail_if = [&](Val* cond, const char* tag) {
      BB* ok = u.BB(fn, tag);
      CBr(u, cond, bail_bb, ok, u.UnlikelyWeights());
      SetIP(u, ok);
    };
    const size_t ng = grouped->keys.size();
    const size_t na = fg_specs.size();
    const size_t k_star = grouped->star_steps.size();
    auto get_dk_v = [&](size_t k) -> Val* {
      Val* arr = fg_ptr(offsetof(FgDesc, direct_key_vals));
      Val* p = u.LoadAt(u.ptr, arr, u.I64(k));
      add_fg_in(p);
      return p;
    };
    auto get_dk_n = [&](size_t k) -> Val* {
      if (fg_assume_nn || !grouped->keys[k].nullable) return nullptr;
      Val* arr = fg_ptr(offsetof(FgDesc, direct_key_nulls));
      Val* p = u.LoadAt(u.ptr, arr, u.I64(k));
      add_fg_in(p);
      return p;
    };
    auto get_da_v = [&](size_t a) -> Val* {
      Val* arr = fg_ptr(offsetof(FgDesc, direct_agg_vals));
      Val* p = u.LoadAt(u.ptr, arr, u.I64(a));
      add_fg_in(p);
      return p;
    };
    auto get_da_n = [&](size_t a) -> Val* {
      if (fg_assume_nn || !fg_specs[a].nullable ||
          fg_specs[a].kind == JitStageAggKind::kCountStar) {
        return nullptr;
      }
      Val* arr = fg_ptr(offsetof(FgDesc, direct_agg_nulls));
      Val* p = u.LoadAt(u.ptr, arr, u.I64(a));
      add_fg_in(p);
      return p;
    };
    const platform::UInt128 kDec64Bound = Pow10U128(kDecimal64MaxPrecision);
    Val* dec64_bound128 =
        fg_any_expr_dec64
            ? llvm::ConstantInt::get(
                  u.i128,
                  llvm::APInt(128, {static_cast<uint64_t>(kDec64Bound),
                                    static_cast<uint64_t>(kDec64Bound >> 64)}))
            : nullptr;
    vector<llvm::AllocaInst*> star_hit_a;
    vector<llvm::AllocaInst*> star_nrej_a;
    if (k_star > 0U) {
      llvm::IRBuilder<> eb(&fn->getEntryBlock(),
                           fn->getEntryBlock().getFirstInsertionPt());
      star_hit_a.resize(k_star);
      if (!fg_assume_nn) star_nrej_a.resize(k_star);
      for (size_t s = 0; s < k_star; ++s) {
        star_hit_a[s] = eb.CreateAlloca(u.i64, nullptr, "fg.sh");
        u.Store(u.I64(0), star_hit_a[s]);
        if (!fg_assume_nn) {
          star_nrej_a[s] = eb.CreateAlloca(u.i64, nullptr, "fg.sn");
          u.Store(u.I64(0), star_nrej_a[s]);
        }
      }
    }
    Val* fg_td = fg_ptr(offsetof(FgDesc, table));
    vector<Val*> fg_dk_v(ng, nullptr);
    vector<Val*> fg_dk_n(ng, nullptr);
    if (grouped->is_dense) {
      for (size_t k = 0; k < ng; ++k) {
        if (grouped->keys[k].expr_index ==
            JitInt64Kernels::StageGroupKeyBinding::kDirectInput) {
          fg_dk_v[k] = get_dk_v(k);
          fg_dk_n[k] = get_dk_n(k);
        }
      }
    }
    Val* fg_dense_base = nullptr;
    Val* fg_dense_span = nullptr;
    if (grouped->is_dense && (fg_assume_nn || !grouped->keys[0].nullable)) {
      fg_dense_base = u.Load(
          u.i64, Gep(u, u.i8, fg_td, u.I64(offsetof(FgTab, dense_base))));
      fg_dense_span = u.Load(
          u.i64, Gep(u, u.i8, fg_td, u.I64(offsetof(FgTab, dense_span))));
    }
    vector<vector<Checked>> evals(programs.size());
    EmitLoopRegion<1U>(
        fn, u.I64(0), count_arg, {}, "fg.r",
        [&](Val* i, const auto&) -> vector<Val*> {
          Val* has_sel = u.b.CreateIsNotNull(sel_ptr);
          Val* row = u.IfElse(
              has_sel, "fg.s",
              [&]() -> Val* { return u.Z64(u.LoadAt(u.i32, sel_ptr, i)); },
              [&]() -> Val* { return i; });
          BB* cont_bb = u.BB(fn, "fg.cont");
          auto read_bm_null = [&](Val* bm, Val* r) -> Val* {
            if (bm == nullptr) return BFalse(u);
            return u.IfElse(
                u.b.CreateIsNull(bm), "fg.n",
                [&]() -> Val* { return BFalse(u); },
                [&]() -> Val* {
                  return IsNull(bm, r, nullptr, nullptr, false);
                });
          };
          vector<Val*> row_for_src(k_star + 1U, row);
          if (k_star > 0U) {
            using StRt = JitInt64Kernels::StarProbeStepRuntime;
            Val* star_arr = fg_ptr(offsetof(FgDesc, star_steps));
            for (size_t s = 0; s < k_star; ++s) {
              const auto& step = grouped->star_steps[s];
              Val* st_p = Gep(u, u.i8, star_arr, u.I64(s * sizeof(StRt)));
              Val* krow = row_for_src[step.key_source];
              BB* null_bb = nullptr;
              BB* next_bb = u.BB(fn, "fg.snxt");
              auto ensure_null_bb = [&]() -> BB* {
                if (!null_bb) null_bb = u.BB(fn, "fg.snull");
                return null_bb;
              };
              if (!fg_assume_nn && step.key_source == 0U) {
                BB* k_ok = u.BB(fn, "fg.skok");
                CBr(u, u.And(has_sel, u.Eq(krow, u.I64(kNullRowIndex))),
                    ensure_null_bb(), k_ok, u.UnlikelyWeights());
                SetIP(u, k_ok);
              }
              if (!fg_assume_nn && step.key_nullable) {
                Val* kn = u.Load(u.ptr, Gep(u, u.i8, st_p,
                                            u.I64(offsetof(StRt, key_nulls))));
                add_fg_in(kn);
                BB* k_nn = u.BB(fn, "fg.sknn");
                CBr(u, read_bm_null(kn, krow), ensure_null_bb(), k_nn,
                    u.UnlikelyWeights());
                SetIP(u, k_nn);
              }
              Val* kptr = u.Load(
                  u.ptr, Gep(u, u.i8, st_p, u.I64(offsetof(StRt, keys))));
              add_fg_in(kptr);
              Val* key = u.LoadAt(u.i64, kptr, krow);
              Val* p0 = u.Load(
                  u.i64, Gep(u, u.i8, st_p, u.I64(offsetof(StRt, param0))));
              Val* hit = BFalse(u);
              Val* brow = u.I32(0);
              const bool need_brow = !step.is_semi && !step.is_anti;
              switch (step.layout) {
                case StageProgram::HtLayout::kDirectArray: {
                  Val* p1 = u.Load(
                      u.i64, Gep(u, u.i8, st_p, u.I64(offsetof(StRt, param1))));
                  Val* tbl = u.Load(
                      u.ptr,
                      Gep(u, u.i8, st_p, u.I64(offsetof(StRt, table_ptr))));
                  add_fg_in(tbl);
                  Val* off = u.Sub(key, p0);
                  Val* in = u.b.CreateICmpULE(off, p1);
                  Val* h = u.IfElse(
                      in, "fg.da",
                      [&]() -> Val* { return u.LoadAt(u.i32, tbl, off); },
                      [&]() -> Val* { return u.I32(UINT32_MAX); });
                  hit = u.b.CreateICmpNE(h, u.I32(UINT32_MAX));
                  brow = h;
                  break;
                }
                case StageProgram::HtLayout::kBitset: {
                  Val* p1 = u.Load(
                      u.i64, Gep(u, u.i8, st_p, u.I64(offsetof(StRt, param1))));
                  Val* tbl = u.Load(
                      u.ptr,
                      Gep(u, u.i8, st_p, u.I64(offsetof(StRt, table_ptr))));
                  add_fg_in(tbl);
                  Val* off = u.Sub(key, p0);
                  Val* in = u.b.CreateICmpULE(off, p1);
                  hit = u.IfElse(
                      in, "fg.bs",
                      [&]() -> Val* {
                        Val* w = u.LoadAt(u.i64, tbl, u.LShr(off, u.I64(6)));
                        return u.b.CreateICmpNE(
                            u.And(u.LShr(w, u.And(off, u.I64(63))), u.I64(1)),
                            u.I64(0));
                      },
                      [&]() -> Val* { return BFalse(u); });
                  break;
                }
                case StageProgram::HtLayout::kSingleton: {
                  hit = u.Eq(key, p0);
                  if (need_brow) {
                    Val* p1 = u.Load(u.i64, Gep(u, u.i8, st_p,
                                                u.I64(offsetof(StRt, param1))));
                    brow = u.b.CreateTrunc(p1, u.i32);
                  }
                  break;
                }
                case StageProgram::HtLayout::kFlatAoS16: {
                  static_assert(sizeof(FlatAoS16Slot) == 16 &&
                                offsetof(FlatAoS16Slot, key) == 0 &&
                                offsetof(FlatAoS16Slot, head) == 8);
                  static_assert(sizeof(LowProbe::Entry) == 16 &&
                                offsetof(LowProbe::Entry, row) == 0);
                  Val* tbl = u.Load(
                      u.ptr,
                      Gep(u, u.i8, st_p, u.I64(offsetof(StRt, table_ptr))));
                  add_fg_in(tbl);
                  Val* start_idx = u.And(EmitHashInt64(u, key), p0);
                  BB* pre_bb = u.b.GetInsertBlock();
                  BB* sp_hdr = u.BB(fn, "fg.sph");
                  BB* sp_key = u.BB(fn, "fg.spk");
                  BB* sp_nxt = u.BB(fn, "fg.spn");
                  BB* sp_hit = u.BB(fn, "fg.spx");
                  BB* sp_done = u.BB(fn, "fg.spd");
                  Br(u, sp_hdr);
                  SetIP(u, sp_hdr);
                  auto* sidx = u.b.CreatePHI(u.i64, 2, "fg.si");
                  sidx->addIncoming(start_idx, pre_bb);
                  Val* slot = Gep(u, u.i8, tbl, u.Shl(sidx, u.I64(4)));
                  Val* shead = u.Load(u.i64, Gep(u, u.i8, slot, u.I64(8)));
                  CBr(u, u.Eq(shead, u.I64(FlatAoS16Slot::kEmpty)), sp_done,
                      sp_key, u.UnlikelyWeights());
                  SetIP(u, sp_key);
                  Val* skey = u.Load(u.i64, slot);
                  CBr(u, u.Eq(skey, key), sp_hit, sp_nxt, u.LikelyWeights());
                  SetIP(u, sp_nxt);
                  sidx->addIncoming(u.And(u.Add(sidx, u.I64(1)), p0), sp_nxt);
                  Br(u, sp_hdr);
                  SetIP(u, sp_hit);
                  Val* hit_brow = u.I32(0);
                  if (need_brow) {
                    Val* ents = u.Load(
                        u.ptr,
                        Gep(u, u.i8, st_p, u.I64(offsetof(StRt, entries))));
                    add_fg_in(ents);
                    hit_brow = u.IfElse(
                        u.b.CreateIsNotNull(ents), "fg.spe",
                        [&]() -> Val* {
                          Val* ep = Gep(u, u.i8, ents, u.Shl(shead, u.I64(4)));
                          return u.b.CreateTrunc(u.Load(u.i64, ep), u.i32);
                        },
                        [&]() -> Val* { return u.I32(0); });
                  }
                  BB* sp_hit_end = u.b.GetInsertBlock();
                  Br(u, sp_done);
                  SetIP(u, sp_done);
                  auto* hit_phi = u.b.CreatePHI(u.i1, 2, "fg.shv");
                  hit_phi->addIncoming(BFalse(u), sp_hdr);
                  hit_phi->addIncoming(BTrue(u), sp_hit_end);
                  auto* br_phi = u.b.CreatePHI(u.i32, 2, "fg.sbr");
                  br_phi->addIncoming(u.I32(0), sp_hdr);
                  br_phi->addIncoming(hit_brow, sp_hit_end);
                  hit = hit_phi;
                  brow = br_phi;
                  break;
                }
                case StageProgram::HtLayout::kSwiss16:
                  break;
              }
              Val* keep = step.is_anti ? u.Not(hit) : hit;
              BB* pass_bb = u.BB(fn, "fg.spass");
              CBr(u, keep, pass_bb, cont_bb, u.LikelyWeights());
              SetIP(u, pass_bb);
              u.Store(u.Add(u.Load(u.i64, star_hit_a[s]), u.I64(1)),
                      star_hit_a[s]);
              Br(u, next_bb);
              if (null_bb != nullptr) {
                SetIP(u, null_bb);
                u.Store(u.Add(u.Load(u.i64, star_nrej_a[s]), u.I64(1)),
                        star_nrej_a[s]);
                if (step.is_anti) {
                  u.Store(u.Add(u.Load(u.i64, star_hit_a[s]), u.I64(1)),
                          star_hit_a[s]);
                  Br(u, next_bb);
                } else {
                  Br(u, cont_bb);
                }
              }
              SetIP(u, next_bb);
              if (need_brow) row_for_src[s + 1U] = u.Z64(brow);
            }
          }
          vector<Val*> expr_col_rows;
          if (k_star > 0U && !grouped->expr_col_sources.empty()) {
            expr_col_rows.reserve(grouped->expr_col_sources.size());
            for (const uint8_t src : grouped->expr_col_sources) {
              expr_col_rows.push_back(row_for_src[src]);
            }
          }
          for (size_t e = 0; e < programs.size(); ++e) {
            Val* err = BFalse(u);
            const auto& out = bindings[e];
            evals[e] = evaluate(
                *programs[e], out.cols, out.literals, out.derived,
                out.imm_str_globals, out.hoisted_num_lits, row, precomputed[e],
                {}, nullptr, nullptr, {}, {}, nullptr, &err,
                /*dense_inbounds=*/false, fg_assume_nn,
                use_opt_facts ? &proj_opts[e] : nullptr, {}, {}, {},
                (k_star > 0U && e == 0U) ? span<Val* const>{expr_col_rows}
                                         : span<Val* const>{});
            fg_bail_if(err, "fg.eo");
          }
          auto root_id_of = [&](uint32_t eidx, uint32_t ridx) -> uint32_t {
            const LambScalar& ep = *programs[eidx];
            return ep.outputs.empty()
                       ? static_cast<uint32_t>(ep.code.size() - 1U)
                       : ep.outputs[ridx];
          };
          vector<Val*> kvals(ng, nullptr);
          Val* null_mask = llvm::ConstantInt::get(i16_ty, 0);
          for (size_t k = 0; k < ng; ++k) {
            const auto& kb = grouped->keys[k];
            Val* bits = nullptr;
            Val* is_null = BFalse(u);
            if (kb.expr_index !=
                JitInt64Kernels::StageGroupKeyBinding::kDirectInput) {
              const auto& ln =
                  evals[kb.expr_index][root_id_of(kb.expr_index, kb.root_index)]
                      .value;
              bits = ln.bits;
              is_null = ln.is_null;
            } else {
              Val* kr = (k_star > 0U) ? row_for_src[kb.row_source] : row;
              Val* dkv = fg_dk_v[k] != nullptr ? fg_dk_v[k] : get_dk_v(k);
              Val* dkn = fg_dk_v[k] != nullptr ? fg_dk_n[k] : get_dk_n(k);
              bits = u.LoadAt(u.i64, dkv, kr);
              is_null = read_bm_null(dkn, kr);
            }
            if (kb.is_double) {
              Val* mag = u.And(bits, u.I64(0x7FFFFFFFFFFFFFFFULL));
              Val* is_z = u.Eq(mag, u.I64(0));
              Val* is_nan =
                  u.b.CreateICmpUGT(mag, u.I64(0x7FF0000000000000ULL));
              bits = u.Sel(is_nan, u.I64(kCanonicalNanHashBits),
                           u.Sel(is_z, u.I64(0), bits));
            }
            bits = u.Sel(is_null, u.I64(0), bits);
            Val* bit_k =
                llvm::ConstantInt::get(i16_ty, static_cast<uint16_t>(1U << k));
            null_mask = u.b.CreateOr(
                null_mask,
                u.Sel(is_null, bit_k, llvm::ConstantInt::get(i16_ty, 0)));
            kvals[k] = bits;
          }
          BB* hit_bb = u.BB(fn, "fg.hit");
          BB* miss_bb = u.BB(fn, "fg.miss");
          Val* gid = nullptr;
          Val* td = fg_td;
          if (grouped->is_dense) {
            Val* k0 = kvals[0];
            Val* is_n =
                u.b.CreateICmpNE(null_mask, llvm::ConstantInt::get(i16_ty, 0));
            gid = u.IfElse(
                is_n, "fg.dn",
                [&]() -> Val* {
                  return u.b.CreateTrunc(
                      u.Load(u.i64,
                             Gep(u, u.i8, td,
                                 u.I64(offsetof(FgTab, dense_null_gid)))),
                      u.i32);
                },
                [&]() -> Val* {
                  Val* dense_base =
                      fg_dense_base != nullptr
                          ? fg_dense_base
                          : u.Load(u.i64,
                                   Gep(u, u.i8, td,
                                       u.I64(offsetof(FgTab, dense_base))));
                  Val* dense_span =
                      fg_dense_span != nullptr
                          ? fg_dense_span
                          : u.Load(u.i64,
                                   Gep(u, u.i8, td,
                                       u.I64(offsetof(FgTab, dense_span))));
                  Val* off = u.Sub(k0, dense_base);
                  Val* in_rng = u.And(u.b.CreateICmpSGE(k0, dense_base),
                                      u.Ult(off, dense_span));
                  return u.IfElse(
                      in_rng, "fg.dr",
                      [&]() -> Val* {
                        Val* dense_gids = u.Load(
                            u.ptr, Gep(u, u.i8, td,
                                       u.I64(offsetof(FgTab, dense_gids))));
                        add_fg_in(dense_gids);
                        return u.LoadAt(u.i32, dense_gids, off);
                      },
                      [&]() -> Val* { return u.I32(UINT32_MAX); });
                });
            CBr(u, u.Eq(gid, u.I32(UINT32_MAX)), miss_bb, hit_bb,
                u.UnlikelyWeights());
          } else {
            Val* buckets_ptr = u.Load(
                u.ptr, Gep(u, u.i8, td, u.I64(offsetof(FgTab, buckets))));
            add_fg_in(buckets_ptr);
            Val* bucket_mask = u.Load(
                u.i64, Gep(u, u.i8, td, u.I64(offsetof(FgTab, bucket_mask))));
            Val* h = u.Xor(u.I64(0x9E3779B97F4A7C15ULL), u.Z64(null_mask));
            for (size_t k = 0; k < ng; ++k) {
              h = EmitHashCombine64(u, h, EmitHashInt64(u, kvals[k]));
            }
            h = EmitHashInt64(u, h);
            Val* salt = u.b.CreateTrunc(u.LShr(h, u.I64(32)), i16_ty);
            Val* start_idx = u.And(h, bucket_mask);
            BB* pre_bb = u.b.GetInsertBlock();
            BB* p_hdr = u.BB(fn, "fg.ph");
            BB* p_chk = u.BB(fn, "fg.pc");
            BB* p_key = u.BB(fn, "fg.pk");
            BB* p_nxt = u.BB(fn, "fg.pn");
            Br(u, p_hdr);
            SetIP(u, p_hdr);
            auto* idx_phi = u.b.CreatePHI(u.i64, 2, "fg.idx");
            idx_phi->addIncoming(start_idx, pre_bb);
            Val* ent = u.b.CreateInBoundsGEP(u.i8, buckets_ptr,
                                             u.Shl(idx_phi, u.I64(3)));
            Val* ent_gid = u.Load(u.i32, ent);
            CBr(u, u.Eq(ent_gid, u.I32(UINT32_MAX)), miss_bb, p_chk,
                u.UnlikelyWeights());
            SetIP(u, p_chk);
            Val* ent_salt =
                u.Load(i16_ty, u.b.CreateInBoundsGEP(u.i8, ent, u.I64(4)));
            CBr(u, u.b.CreateICmpEQ(ent_salt, salt), p_key, p_nxt,
                u.LikelyWeights());
            SetIP(u, p_key);
            Val* stored_key_nulls = u.Load(
                u.ptr,
                Gep(u, u.i8, td, u.I64(offsetof(FgTab, stored_key_nulls))));
            Val* stored_keys = u.Load(
                u.ptr, Gep(u, u.i8, td, u.I64(offsetof(FgTab, stored_keys))));
            add_fg_in(stored_key_nulls);
            add_fg_in(stored_keys);
            Val* g64 = u.Z64(ent_gid);
            Val* eq = u.b.CreateICmpEQ(u.LoadAt(i16_ty, stored_key_nulls, g64),
                                       null_mask);
            Val* kbase = u.Mul(g64, u.I64(ng));
            for (size_t k = 0; k < ng; ++k) {
              Val* sk = u.LoadAt(u.i64, stored_keys, u.Add(kbase, u.I64(k)));
              eq = u.And(eq, u.Eq(sk, kvals[k]));
            }
            CBr(u, eq, hit_bb, p_nxt, u.LikelyWeights());
            SetIP(u, p_nxt);
            idx_phi->addIncoming(u.And(u.Add(idx_phi, u.I64(1)), bucket_mask),
                                 p_nxt);
            Br(u, p_hdr);
            gid = ent_gid;
          }
          SetIP(u, miss_bb);
          Val* md = fg_ptr(offsetof(FgDesc, miss));
          fg_bail_if(u.b.CreateIsNull(md), "fg.md");
          Val* miss_rows =
              u.Load(u.ptr, Gep(u, u.i8, md, u.I64(offsetof(FgMiss, rows))));
          Val* miss_count =
              u.Load(u.ptr, Gep(u, u.i8, md, u.I64(offsetof(FgMiss, count))));
          Val* miss_cap =
              u.Load(u.i64, Gep(u, u.i8, md, u.I64(offsetof(FgMiss, cap))));
          fg_miss.push_back(miss_rows);
          fg_miss.push_back(miss_count);
          fg_bail_if(
              u.Or(u.b.CreateIsNull(miss_rows), u.b.CreateIsNull(miss_count)),
              "fg.mb");
          Val* mc = u.Load(u.i32, miss_count);
          Val* mc64 = u.Z64(mc);
          fg_bail_if(u.Or(u.b.CreateICmpUGE(mc64, miss_cap),
                          u.b.CreateICmpUGT(i, u.I64(UINT16_MAX))),
                     "fg.mc");
          u.Store(u.b.CreateTrunc(i, i16_ty), Gep(u, i16_ty, miss_rows, mc64));
          u.Store(u.b.CreateAdd(mc, u.I32(1)), miss_count);
          Br(u, cont_bb);
          SetIP(u, hit_bb);
          Val* group =
              Gep(u, u.i64, soa_buf, u.Mul(u.Z64(gid), u.I64(fg_stride)));
          for (size_t a = 0; a < na; ++a) {
            const auto& ab = reduce_aggs[a];
            const auto& sp = fg_specs[a];
            const auto& sl = fg_slots[a];
            const JitStageAggKind kind = sp.kind;
            auto word = [&](size_t w) {
              return Gep(u, u.i64, group, u.I64(sl.off + w));
            };
            auto bump = [&](size_t w, Val* d) {
              Val* p = word(w);
              u.Store(u.Add(u.Load(u.i64, p), d), p);
            };
            Val* valid = nullptr;
            Val* raw = nullptr;
            if (kind == JitStageAggKind::kCountStar) {
              bump(sl.count_word, u.I64(1));
              continue;
            }
            if (ab.expr_index != StageAggBinding::kDirectInput) {
              const auto& ev = evals[ab.expr_index]
                                    [root_id_of(ab.expr_index, ab.root_index)];
              valid = u.Not(ev.value.is_null);
              if (IsDec64SumSpec(sp)) {
                if (ev.dec.i128_val == nullptr) {
                  fg_bail_if(valid, "fg.dnr");
                  raw = u.I64(0);
                } else {
                  Val* sc_arr = fg_ptr(offsetof(FgDesc, agg_col_scales));
                  Val* exp_sc = u.Z64(u.LoadAt(u.i8, sc_arr, u.I64(a)));
                  Val* sc_ok = u.Eq(ev.dec.scale_i64, exp_sc);
                  Val* mag = u.b.CreateCall(u.Intrinsic(Intr::abs, {u.i128}),
                                            {ev.dec.i128_val, BFalse(u)});
                  Val* fit =
                      u.And(sc_ok, u.b.CreateICmpULT(mag, dec64_bound128));
                  fg_bail_if(u.And(valid, u.Not(fit)), "fg.dof");
                  raw = u.b.CreateTrunc(ev.dec.i128_val, u.i64);
                }
              } else if (ReadsAggValue(kind)) {
                raw = ev.value.bits;
              }
            } else {
              Val* ar = (k_star > 0U && a < grouped->direct_agg_sources.size())
                            ? row_for_src[grouped->direct_agg_sources[a]]
                            : row;
              Val* bm = get_da_n(a);
              if (bm != nullptr) valid = u.Not(read_bm_null(bm, ar));
              if (ReadsAggValue(kind)) raw = u.LoadAt(u.i64, get_da_v(a), ar);
            }
            if (kind == JitStageAggKind::kCountExpr) {
              bump(sl.count_word, valid ? u.Z64(valid) : u.I64(1));
              continue;
            }
            if (sl.window_sum) {
              const K5bWindowState zero = MakeZeroK5bState(u, 1U);
              Val* w0_arr = fg_ptr(offsetof(FgDesc, w0_per_agg));
              Val* w0_val = u.LoadAt(u.i64, w0_arr, u.I64(a));
              const K5bWindowState k5b = EmitK5bWindow3Step(
                  u, 1U, raw, valid ? valid : BTrue(u), w0_val, zero);
              fg_bail_if(k5b.oow, "fg.win");
              Val* meta =
                  u.Or(u.Z64(k5b.seen),
                       u.Sel(k5b.nnz, u.I64(uint64_t{1} << 32), u.I64(0)));
              bump(0, k5b.l0);
              bump(1, k5b.l1);
              bump(2, k5b.l2);
              bump(3, meta);
            } else if (sl.inline_sum) {
              BB* done = valid ? u.BB(fn, "fg.sd") : nullptr;
              if (valid) {
                BB* add = u.BB(fn, "fg.sa");
                CBr(u, valid, add, done, u.LikelyWeights());
                SetIP(u, add);
              }
              const auto [sum, exact] =
                  EmitInlineSumStep(u, u.Load(u.i64, word(0)), raw, nullptr);
              fg_bail_if(u.Not(exact), "fg.sok");
              u.Store(sum, word(0));
              bump(3, u.I64(1));
              if (done != nullptr) {
                Br(u, done);
                SetIP(u, done);
              }
            } else if (kind == JitStageAggKind::kSumInt64) {
              Val* p = word(0);
              const llvm::Align kAlign(alignof(int64_t));
              Val* sum = u.b.CreateAdd(
                  u.b.CreateAlignedLoad(u.i128, p, kAlign),
                  u.b.CreateSExt(valid ? u.Sel(valid, raw, u.I64(0)) : raw,
                                 u.i128));
              u.b.CreateAlignedStore(sum, p, kAlign);
              bump(sl.count_word, valid ? u.Z64(valid) : u.I64(1));
            } else if (IsAggExtreme(kind)) {
              if (AggStateLayout::IsDoubleExtreme(kind)) {
                Val* f = u.b.CreateBitCast(raw, u.b.getDoubleTy());
                Val* nan = u.b.CreateFCmpUNO(f, f);
                fg_bail_if(valid ? u.And(valid, nan) : nan, "fg.ord");
              }
              Val* cur = u.Load(u.i64, word(0));
              Val* take = u.Or(u.Eq(u.Load(u.i64, word(1)), u.I64(0)),
                               EmitExtremeBetter(u, kind, raw, cur));
              u.Store(u.Sel(valid ? u.And(valid, take) : take, raw, cur),
                      word(0));
              bump(sl.count_word, valid ? u.Z64(valid) : u.I64(1));
            }
          }
          Br(u, cont_bb);
          SetIP(u, cont_bb);
          return {};
        });
    if (k_star > 0U) {
      Val* out_h = fg_ptr(offsetof(FgDesc, out_step_hits), false);
      fg_miss.push_back(out_h);
      BB* wh = u.BB(fn, "fg.swh");
      BB* wn_chk = u.BB(fn, "fg.swnc");
      CBr(u, u.b.CreateIsNotNull(out_h), wh, wn_chk);
      SetIP(u, wh);
      for (size_t s = 0; s < k_star; ++s) {
        u.Store(u.Load(u.i64, star_hit_a[s]), Gep(u, u.i64, out_h, u.I64(s)));
      }
      Br(u, wn_chk);
      SetIP(u, wn_chk);
      if (!fg_assume_nn) {
        Val* out_n = fg_ptr(offsetof(FgDesc, out_step_null_rej), false);
        fg_miss.push_back(out_n);
        BB* wn = u.BB(fn, "fg.swn");
        BB* wdone = u.BB(fn, "fg.swd");
        CBr(u, u.b.CreateIsNotNull(out_n), wn, wdone);
        SetIP(u, wn);
        for (size_t s = 0; s < k_star; ++s) {
          u.Store(u.Load(u.i64, star_nrej_a[s]),
                  Gep(u, u.i64, out_n, u.I64(s)));
        }
        Br(u, wdone);
        SetIP(u, wdone);
      }
    }
    Ret(u, count_arg);
    SetIP(u, bail_bb);
    Ret(u, u.I64(0));
    SetIP(u, overflow);
    Br(u, bail_bb);
    TagDisjointMemOps(fn, "tinylamb.group_agg_fused",
                      {{"in", fg_in}, {"scr", {soa_buf}}, {"miss", fg_miss}});
    jit_detail::DisableFnLoopVectorization(*fn);
    return;
  } else if (packed && simd_width >= 2U) {
    emit_simd_dense();
  } else if (packed) {
    emit_loop(nullptr, /*assume_nonnull=*/false, "scalar_stage");
  } else if (is_single_gen) {
    emit_loop(selection_arg, /*assume_nonnull=*/false, "stage_gen");
  } else if (simd_width >= 2U) {
    emit_simd_dense();
  } else if (is_single_hot) {
    emit_loop(nullptr, /*assume_nonnull=*/true, "stage_hot");
  } else {
    emit_loop(nullptr, /*assume_nonnull=*/false, "stage_warm");
  }
  SetIP(u, overflow);
  Ret(u, u.I64(UINT64_MAX));
  if (in_scope_md != nullptr) {
    std::unordered_map<const Val*, AliasTag> alias_bases;
    const AliasTag in_tag{in_scope_md, in_noalias_md};
    auto add_in = [&](const Val* p) {
      if (p) alias_bases.emplace(p, in_tag);
    };
    add_in(selection_arg);
    add_in(filter_literals);
    add_in(reduce_desc);
    add_in(reduce_expr_in_arr);
    add_in(reduce_expr_lit_arr);
    if (packed) {
      add_in(outer->getArg(0));
    } else if (filter && !is_reduce) {
      add_in(outer->getArg(3));
    }
    for (const auto& c : filter_cols) {
      add_in(c.data);
      add_in(c.bitmap);
      add_in(c.inputs_base);
    }
    for (size_t i = 0; i < layouts.size(); ++i) {
      add_in(columns[i].codes);
      add_in(columns[i].nulls);
      add_in(columns[i].entries);
    }
    for (const auto& b : bindings) {
      add_in(b.literals);
      for (const auto& c : b.cols) {
        add_in(c.data);
        add_in(c.bitmap);
        add_in(c.inputs_base);
      }
      if (b.values) alias_bases.emplace(b.values, b.val_alias);
      if (b.nulls) alias_bases.emplace(b.nulls, b.null_alias);
    }
    if (logical_rows_arg) alias_bases.emplace(logical_rows_arg, rows_alias);
    TagUntaggedMemOps(fn, alias_bases);
  }
  if (simd_width >= 2U && !is_single_gen) {
    jit_detail::DisableFnLoopVectorization(*fn);
  }
  if (packed_edge_fn != nullptr) {
    EmitStage(programs, filter, layouts, input_columns, links, decimal_inputs,
              stage_ir, /*simd_width=*/0, use_opt_facts, guards, frame_columns,
              StageVariant::kPackedEdge, packed_edge_fn, wp_all_unchecked);
  }
  if (escape_fn != nullptr) {
    const LambScalar::Dominance empty_links{};
    const LambScalar::DecimalInputs escape_decimals =
        (!decimal_inputs.empty() && filter_offset < decimal_inputs.size())
            ? decimal_inputs.subspan(filter_offset)
            : LambScalar::DecimalInputs{};
    EmitStage(
        programs, nullptr, {}, {}, empty_links, escape_decimals, stage_ir,
        /*simd_width=*/0, use_opt_facts, nullptr, {},
        StageVariant::kEscapeRegion, escape_fn, false, nullptr,
        precomputed_proj_opts, {}, false, {}, region_plan.escape_root_mask,
        /*escape_has_selection=*/filter != nullptr,
        /*escape_assume_nonnull=*/is_single_hot,
        /*escape_elide_nulls=*/escape_elide_nulls_for_child, decimal_outputs);
  }
}

}  // namespace jit_detail
#endif  // TINYLAMB_HAS_LLVM

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
