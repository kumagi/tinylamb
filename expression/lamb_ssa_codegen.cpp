/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/lamb_ssa_codegen.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "expression/jit_internal.hpp"

namespace tinylamb {

#ifdef TINYLAMB_HAS_LLVM
namespace {

using namespace jit_detail;  // NOLINT(google-build-using-namespace)

inline bool HasTerminator(const llvm::BasicBlock* bb) noexcept {
  return bb != nullptr && !bb->empty() && bb->back().isTerminator();
}

llvm::Type* ToLlvmScalarType(IrUnit& u, SsaScalarKind k) {
  switch (k) {
    case SsaScalarKind::kVoid:
    case SsaScalarKind::kToken:
      return u.void_ty;
    case SsaScalarKind::kBool:
      return u.i1;
    case SsaScalarKind::kI8:
    case SsaScalarKind::kU8:
      return u.i8;
    case SsaScalarKind::kI16:
    case SsaScalarKind::kU16:
      return u.b.getInt16Ty();
    case SsaScalarKind::kI32:
    case SsaScalarKind::kU32:
      return u.i32;
    case SsaScalarKind::kI64:
    case SsaScalarKind::kU64:
    case SsaScalarKind::kDec64:
      return u.i64;
    case SsaScalarKind::kI128:
    case SsaScalarKind::kDec128:
      return u.b.getInt128Ty();
    case SsaScalarKind::kF64:
      return u.b.getDoubleTy();
    case SsaScalarKind::kPtr:
      return u.ptr;
  }
  return u.i64;
}

llvm::Type* ToLlvmType(IrUnit& u, SsaType ty) {
  llvm::Type* elem = ToLlvmScalarType(u, ty.kind);
  if (ty.lanes <= 1 || ty.kind == SsaScalarKind::kVoid ||
      ty.kind == SsaScalarKind::kToken) {
    return elem;
  }
  return llvm::FixedVectorType::get(elem, ty.lanes);
}

llvm::CmpInst::Predicate ToICmpPred(SsaCmpPred p) noexcept {
  using P = llvm::CmpInst::Predicate;
  switch (p) {
    case SsaCmpPred::kEq:
      return P::ICMP_EQ;
    case SsaCmpPred::kNe:
      return P::ICMP_NE;
    case SsaCmpPred::kSLt:
      return P::ICMP_SLT;
    case SsaCmpPred::kSLe:
      return P::ICMP_SLE;
    case SsaCmpPred::kSGt:
      return P::ICMP_SGT;
    case SsaCmpPred::kSGe:
      return P::ICMP_SGE;
    case SsaCmpPred::kULt:
      return P::ICMP_ULT;
    case SsaCmpPred::kULe:
      return P::ICMP_ULE;
    case SsaCmpPred::kUGt:
      return P::ICMP_UGT;
    case SsaCmpPred::kUGe:
      return P::ICMP_UGE;
    default:
      return P::ICMP_EQ;
  }
}

llvm::CmpInst::Predicate ToFCmpPred(SsaCmpPred p) noexcept {
  using P = llvm::CmpInst::Predicate;
  switch (p) {
    case SsaCmpPred::kOEq:
      return P::FCMP_OEQ;
    case SsaCmpPred::kONe:
      return P::FCMP_ONE;
    case SsaCmpPred::kOLt:
      return P::FCMP_OLT;
    case SsaCmpPred::kOLe:
      return P::FCMP_OLE;
    case SsaCmpPred::kOGt:
      return P::FCMP_OGT;
    case SsaCmpPred::kOGe:
      return P::FCMP_OGE;
    case SsaCmpPred::kUEq:
      return P::FCMP_UEQ;
    case SsaCmpPred::kUNe:
      return P::FCMP_UNE;
    case SsaCmpPred::kOrd:
      return P::FCMP_ORD;
    case SsaCmpPred::kUno:
      return P::FCMP_UNO;
    default:
      return P::FCMP_OEQ;
  }
}

void AttachLoopMetadata(IrUnit& u, llvm::Instruction* latch_br,
                        SsaLoopRole role, bool disable_vec_unroll,
                        uint32_t trip_hint, uint64_t const_trip_count = 0U,
                        bool l25_amac_loop = false,
                        bool l25_mbuf_loop = false) {
  if (latch_br == nullptr) return;
  const bool emit_unroll_disable =
      disable_vec_unroll &&
      (role == SsaLoopRole::kDefault || role == SsaLoopRole::kAmacRing);
  const bool emit_unroll_full = role == SsaLoopRole::kTinyConstTrip &&
                                const_trip_count > 0U && const_trip_count <= 8U;
  const bool emit_unroll_count =
      (role == SsaLoopRole::kTinyConstTrip && !emit_unroll_full) ||
      role == SsaLoopRole::kReduction;
  if (!disable_vec_unroll && !emit_unroll_disable && !emit_unroll_full &&
      !emit_unroll_count && trip_hint == 0U && !l25_amac_loop &&
      !l25_mbuf_loop) {
    return;
  }
  auto& ctx = *u.ctx;
  llvm::SmallVector<llvm::Metadata*, 8> items;
  items.push_back(nullptr);
  if (disable_vec_unroll) {
    items.push_back(llvm::MDNode::get(
        ctx,
        {llvm::MDString::get(ctx, "llvm.loop.vectorize.enable"),
         llvm::ConstantAsMetadata::get(llvm::ConstantInt::getFalse(ctx))}));
  }
  if (emit_unroll_disable) {
    items.push_back(llvm::MDNode::get(
        ctx, {llvm::MDString::get(ctx, "llvm.loop.unroll.disable")}));
  } else if (emit_unroll_full) {
    items.push_back(llvm::MDNode::get(
        ctx, {llvm::MDString::get(ctx, "llvm.loop.unroll.full")}));
  } else if (emit_unroll_count) {
    const uint32_t factor = role == SsaLoopRole::kTinyConstTrip ? 4U : 2U;
    items.push_back(llvm::MDNode::get(
        ctx, {llvm::MDString::get(ctx, "llvm.loop.unroll.count"),
              llvm::ConstantAsMetadata::get(
                  llvm::ConstantInt::get(u.i32, factor))}));
  }
  if (trip_hint > 0U) {
    items.push_back(llvm::MDNode::get(
        ctx, {llvm::MDString::get(ctx, "llvm.loop.estimated_trip_count"),
              llvm::ConstantAsMetadata::get(
                  llvm::ConstantInt::get(u.i32, trip_hint))}));
  }
  if (l25_amac_loop) {
    items.push_back(llvm::MDNode::get(
        ctx, {llvm::MDString::get(ctx, "tinylamb.l25.amac")}));
  }
  if (l25_mbuf_loop) {
    items.push_back(llvm::MDNode::get(
        ctx, {llvm::MDString::get(ctx, "tinylamb.l25.mbuf")}));
  }
  auto* loop_id = llvm::MDNode::getDistinct(ctx, items);
  loop_id->replaceOperandWith(0, loop_id);
  latch_br->setMetadata(llvm::LLVMContext::MD_loop, loop_id);
}

class LambSsaEmitter {
 public:
  LambSsaEmitter(
      IrUnit& unit, const LambSsaProgram& program, JitCompileTier compile_tier,
      const std::vector<llvm::GlobalVariable*>* shared_const_tables = nullptr,
      const std::vector<llvm::Function*>* shared_helpers = nullptr)
      : u(unit),
        prog(program),
        tier(compile_tier),
        vals(program.insts.size(), nullptr),
        extra_results(program.insts.size()),
        ext_const_tables(shared_const_tables),
        ext_helpers(shared_helpers) {}

  llvm::Function* EmitFunction() {
    if (ext_const_tables == nullptr && ext_helpers == nullptr &&
        !VerifyLambSsa(prog).ok()) {
      return nullptr;
    }

    // Emit module-private constant tables first (shared with internal helpers).
    const size_t total_ct =
        (ext_const_tables != nullptr ? ext_const_tables->size() : 0U) +
        prog.const_tables.size();
    const_table_gvs.reserve(total_ct);
    if (ext_const_tables != nullptr) {
      const_table_gvs.insert(const_table_gvs.end(), ext_const_tables->begin(),
                             ext_const_tables->end());
    }
    for (const SsaConstTable& ct : prog.const_tables) {
      llvm::Constant* init = nullptr;
      uint32_t align = 4U;
      if (ct.slice_target != UINT32_MAX) {
        static_assert(sizeof(StringSlice) == 16 &&
                      offsetof(StringSlice, length) == 0 &&
                      offsetof(StringSlice, prefix) == 4 &&
                      offsetof(StringSlice, tail) == 8);
        if (ct.slice_target >= const_table_gvs.size() ||
            ct.bytes.size() != 4U) {
          return nullptr;
        }
        llvm::Constant* ptr_expr = llvm::ConstantExpr::getInBoundsGetElementPtr(
            u.b.getInt8Ty(), const_table_gvs[ct.slice_target],
            u.I64(ct.slice_offset));
        llvm::Constant* pfx_c = llvm::ConstantDataArray::get(*u.ctx, ct.bytes);
        init = llvm::ConstantStruct::getAnon(
            *u.ctx, {u.I32(ct.slice_len), pfx_c, ptr_expr});
        align = 8U;
      } else if (!ct.bytes.empty()) {
        init = llvm::ConstantDataArray::get(*u.ctx, ct.bytes);
        align = 8U;
      } else if (!ct.doubles.empty()) {
        init = llvm::ConstantDataArray::get(*u.ctx, ct.doubles);
        align = 8U;
      } else if (!ct.words64.empty()) {
        init = llvm::ConstantDataArray::get(*u.ctx, ct.words64);
        align = 8U;
      } else {
        init = llvm::ConstantDataArray::get(*u.ctx, ct.words);
        align = 4U;
      }
      auto* gv = new llvm::GlobalVariable(
          *u.mod, init->getType(), /*isConstant=*/!ct.is_mutable,
          llvm::GlobalValue::PrivateLinkage, init, ct.name);
      gv->setAlignment(llvm::Align(align));
      gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      const_table_gvs.push_back(gv);
    }

    // Emit module-internal helpers before the entry function so `kCallInternal`
    // resolves them directly in the same module.
    const size_t total_helpers =
        (ext_helpers != nullptr ? ext_helpers->size() : 0U) +
        prog.helpers.size();
    helper_fns.reserve(total_helpers);
    if (ext_helpers != nullptr) {
      helper_fns.insert(helper_fns.end(), ext_helpers->begin(),
                        ext_helpers->end());
    }
    for (const LambSsaProgram& hp : prog.helpers) {
      LambSsaEmitter sub(u, hp, tier, &const_table_gvs, &helper_fns);
      llvm::Function* hfn = sub.EmitFunction();
      if (hfn == nullptr) return nullptr;
      helper_fns.push_back(hfn);
    }

    std::vector<llvm::Type*> param_tys;
    param_tys.reserve(prog.params.size());
    for (const auto& p : prog.params) {
      param_tys.push_back(ToLlvmType(u, p.type));
    }
    llvm::Type* ret_ty = prog.return_type2.kind != SsaScalarKind::kVoid
                             ? static_cast<llvm::Type*>(llvm::StructType::get(
                                   *u.ctx,
                                   {ToLlvmType(u, prog.return_type),
                                    ToLlvmType(u, prog.return_type2)},
                                   /*isPacked=*/false))
                             : ToLlvmType(u, prog.return_type);
    const auto linkage = prog.is_internal ? llvm::Function::InternalLinkage
                                          : llvm::Function::ExternalLinkage;
    fn = u.CreateFn(ret_ty, param_tys, prog.fn_name, linkage);
    fn->addFnAttr(llvm::Attribute::NoUnwind);
    fn->addFnAttr(llvm::Attribute::WillReturn);
    if (prog.no_inline) fn->addFnAttr(llvm::Attribute::NoInline);
    if (prog.cold) {
      fn->addFnAttr(llvm::Attribute::Cold);
      fn->addFnAttr(llvm::Attribute::NoInline);
    }
#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
    if (prog.preserve_most && tier != JitCompileTier::kTierD) {
      fn->setCallingConv(llvm::CallingConv::PreserveMost);
    } else if (prog.is_internal && !prog.use_c_cc) {
      fn->setCallingConv(llvm::CallingConv::Fast);
    }
#else
    if (prog.is_internal && !prog.use_c_cc) {
      fn->setCallingConv(llvm::CallingConv::Fast);
    }
#endif

    if (tier != JitCompileTier::kTierD) {
      for (unsigned i = 0; i < prog.params.size(); ++i) {
        const SsaParam& p = prog.params[i];
        if (p.no_undef) fn->addParamAttr(i, llvm::Attribute::NoUndef);
        if (p.type.kind != SsaScalarKind::kPtr) continue;
        if (p.nocapture) AddNoCaptureParamAttr(fn, i);
        if (p.noalias) fn->addParamAttr(i, llvm::Attribute::NoAlias);
        if (p.readonly) fn->addParamAttr(i, llvm::Attribute::ReadOnly);
        if (p.writeonly) fn->addParamAttr(i, llvm::Attribute::WriteOnly);
        if (p.nonnull && p.align > 0 && p.deref_bytes > 0) {
          SetParamNonNullAlignDeref(fn, i, p.align, p.deref_bytes);
        } else if (p.nonnull && p.align > 0) {
          SetParamNonNullAlign(fn, i, p.align);
        } else {
          if (p.nonnull) fn->addParamAttr(i, llvm::Attribute::NonNull);
          if (p.align > 0) {
            fn->addParamAttr(i, llvm::Attribute::getWithAlignment(
                                    *u.ctx, llvm::Align(p.align)));
          }
          if (p.deref_bytes > 0) {
            fn->addParamAttr(i, llvm::Attribute::getWithDereferenceableBytes(
                                    *u.ctx, p.deref_bytes));
          }
        }
      }
      if (prog.fn_mem_mode != 0U) {
        if (prog.fn_mem_mode <= 4U) {
          const bool other_writes =
              prog.fn_mem_mode == 2U || prog.fn_mem_mode == 4U;
          const bool prefetches =
              prog.fn_mem_mode == 3U || prog.fn_mem_mode == 4U;
          SetFunctionMemoryEffects(
              fn, HelperMemoryEffects(MR::ModRef,
                                      other_writes ? MR::ModRef : MR::Ref,
                                      prefetches ? MR::ModRef : MR::NoModRef));
        } else if (prog.fn_mem_mode == 5U) {
          SetFunctionMemoryEffects(fn, HelperMemoryEffects(MR::Ref, MR::Ref));
        } else if (prog.fn_mem_mode == 6U) {
          SetFunctionMemoryEffects(fn,
                                   HelperMemoryEffects(MR::Ref, MR::ModRef));
        } else if (prog.fn_mem_mode == 7U) {
          SetFunctionMemoryEffects(fn,
                                   HelperMemoryEffects(MR::ModRef, MR::Ref));
        } else if (prog.fn_mem_mode == 8U) {
          SetFunctionMemoryEffects(fn,
                                   HelperMemoryEffects(MR::ModRef, MR::ModRef));
        }
      }
      if (prog.no_sync_no_free) {
        fn->addFnAttr(llvm::Attribute::NoSync);
        fn->addFnAttr(llvm::Attribute::NoFree);
      }
      BuildAliasTags();
    }

    u.Entry(fn);
    const std::string_view feats_sv =
        TryGetHostTargetFeaturesLE().value_or(std::string_view{});
    host_features = std::string(feats_sv);

    // Pre-materialize all `kAllocaScratch` instructions in the entry block so
    // LLVM SROA / stack coloring keeps them fixed-size in the frame prologue.
    for (const SsaInstId id : prog.regions[prog.entry_region].insts) {
      const SsaInst& inst = prog.insts[id];
      if (inst.op == SsaOp::kAllocaScratch) {
        const uint64_t elem_b =
            static_cast<uint64_t>(std::max<int64_t>(inst.imm, 1));
        const uint64_t count = std::max<uint32_t>(inst.aux, 1U);
        auto* arr_ty = llvm::ArrayType::get(u.i8, elem_b * count);
        auto* ai = u.b.CreateAlloca(arr_ty, nullptr, "l1.scr");
        ai->setAlignment(llvm::Align(64));
        vals[id] = ai;
      }
    }

    EmitRegionBody(prog.entry_region, nullptr, {}, nullptr);
    if (u.b.GetInsertBlock() != nullptr &&
        !HasTerminator(u.b.GetInsertBlock())) {
      if (prog.return_type.kind == SsaScalarKind::kVoid) {
        u.b.CreateRetVoid();
      } else {
        u.b.CreateRet(llvm::Constant::getNullValue(ret_ty));
      }
    }
    if (prog.disable_loop_vec) {
      DisableFnLoopVectorization(*fn);
    }
    return fn;
  }

  bool Emit() { return EmitFunction() != nullptr; }

 private:
  struct LoopBreakTarget {
    llvm::BasicBlock* exit_bb{nullptr};
    std::vector<llvm::PHINode*> exit_phis;
  };

  void BuildAliasTags() {
    if (prog.alias_domains.empty()) return;
    std::vector<std::string> names;
    names.reserve(prog.alias_domains.size());
    for (const auto& d : prog.alias_domains) names.push_back(d.name);
    std::vector<llvm::Metadata*> scopes;
    const auto tags = jit_detail::DisjointTags(
        u, prog.alias_domain_name.empty() ? "tl_ssa" : prog.alias_domain_name,
        names, &scopes);
    std::unordered_map<uint8_t, llvm::Metadata*> scope_by_id;
    for (size_t i = 0; i < prog.alias_domains.size(); ++i) {
      const uint8_t id = prog.alias_domains[i].id;
      alias_tags[id] = tags[i];
      scope_by_id[id] = scopes[i];
    }
    if (!prog.out_alias_ids.empty()) {
      std::vector<llvm::Metadata*> out_scopes;
      out_scopes.reserve(prog.out_alias_ids.size());
      for (const uint8_t oid : prog.out_alias_ids) {
        if (const auto it = scope_by_id.find(oid); it != scope_by_id.end()) {
          out_scopes.push_back(it->second);
        }
      }
      if (!out_scopes.empty()) {
        all_out_md = llvm::MDNode::get(*u.ctx, out_scopes);
      }
    }
    if (prog.arena_alias_id != 0U) {
      if (const auto it = alias_tags.find(prog.arena_alias_id);
          it != alias_tags.end()) {
        arena_scope_md = it->second.scope;
        in_and_out_md = it->second.noalias;
      }
    }
  }

  void TagMemOp(llvm::Instruction* inst, uint8_t alias_id) const {
    if (tier == JitCompileTier::kTierD || alias_id == 0U) return;
    const auto it = alias_tags.find(alias_id);
    if (it == alias_tags.end()) return;
    jit_detail::TagAlias(inst, it->second.scope, it->second.noalias);
  }

  bool IsImmutableReadonlyLoad(SsaValueId ptr_id, uint8_t flags) const {
    if (tier == JitCompileTier::kTierD || (flags & 1U) != 0U) return false;
    const uint8_t alias_id = prog.insts[ptr_id].type.alias_set;
    if (alias_id == 0U) return false;
    const auto* dom = prog.FindAliasDomain(alias_id);
    // Only emit `!invariant.load` when backing memory is explicitly marked
    // lifetime-immutable; generic `dom->readonly` buffers may be re-bound or
    // mutated between batch invocations (M3/M13). Immutable `const_tables`
    // globals are already marked `constant` in LLVM IR.
    return dom != nullptr && dom->readonly && dom->immutable_lifetime;
  }

  void TagInvariantLoad(llvm::LoadInst* ld, SsaValueId ptr_id,
                        uint8_t flags) const {
    if (IsImmutableReadonlyLoad(ptr_id, flags)) {
      ld->setMetadata(llvm::LLVMContext::MD_invariant_load,
                      llvm::MDNode::get(*u.ctx, {}));
    }
  }

  SsaBranchHint EffectiveBranchHint(const SsaRegion& reg) const {
    if (reg.branch_hint != SsaBranchHint::kNone) return reg.branch_hint;
    if (reg.kind == SsaRegionKind::kIf &&
        reg.else_region == kInvalidSsaRegion) {
      for (const SsaInstId iid : reg.insts) {
        const SsaOp op = prog.insts[iid].op;
        if (op == SsaOp::kCallCold || op == SsaOp::kErrorBarrier) {
          return SsaBranchHint::kUnlikely;
        }
      }
    }
    return SsaBranchHint::kNone;
  }

  std::pair<SsaLoopRole, uint64_t> ClassifyLoopRole(const SsaRegion& reg,
                                                    uint64_t step_val) const {
    uint64_t const_trips = 0U;
    if (reg.loop_begin != kInvalidSsaValue &&
        reg.loop_end != kInvalidSsaValue && step_val > 0U) {
      const SsaInst& lb = prog.insts[reg.loop_begin];
      const SsaInst& le = prog.insts[reg.loop_end];
      if (lb.op == SsaOp::kConstInt && le.op == SsaOp::kConstInt) {
        const uint64_t ubeg = static_cast<uint64_t>(lb.imm);
        const uint64_t uend = static_cast<uint64_t>(le.imm);
        if (uend > ubeg) {
          const uint64_t span = uend - ubeg;
          const_trips = ((span - 1U) / step_val) + 1U;
        }
      }
    }
    if (reg.loop_role != SsaLoopRole::kDefault) {
      return {reg.loop_role, const_trips};
    }
    if (reg.kind == SsaRegionKind::kLoopStateMachine) {
      return {SsaLoopRole::kAmacRing, const_trips};
    }
    if (reg.kind != SsaRegionKind::kLoopTile && const_trips >= 1U &&
        const_trips <= 16U && reg.insts.size() <= 24U) {
      return {SsaLoopRole::kTinyConstTrip, const_trips};
    }
    if (reg.kind != SsaRegionKind::kLoopTile && !reg.carried_inits.empty() &&
        reg.insts.size() <= 24U) {
      bool saw_reduction = false;
      bool disqual = false;
      for (const SsaInstId iid : reg.insts) {
        const SsaOp op = prog.insts[iid].op;
        if (op == SsaOp::kRegion || op == SsaOp::kCallCold ||
            op == SsaOp::kStore || op == SsaOp::kStoreAt ||
            op == SsaOp::kMaskedStore || op == SsaOp::kCompressStore) {
          disqual = true;
          break;
        }
        if (op == SsaOp::kAdd || op == SsaOp::kFAdd || op == SsaOp::kOr ||
            op == SsaOp::kAnd || op == SsaOp::kXor ||
            op == SsaOp::kExactF64WinStep) {
          saw_reduction = true;
        }
      }
      if (!disqual && saw_reduction) {
        return {SsaLoopRole::kReduction, const_trips};
      }
    }
    return {SsaLoopRole::kDefault, const_trips};
  }

  llvm::MDNode* BranchWeightsFor(SsaBranchHint hint) const {
    if (tier == JitCompileTier::kTierD) return nullptr;
    if (hint == SsaBranchHint::kLikely) return u.LikelyWeights();
    if (hint == SsaBranchHint::kUnlikely) return u.UnlikelyWeights();
    return nullptr;
  }

  llvm::Value* V(SsaValueId id) const { return vals[id]; }

  // Emits instructions of `rid`, returning the yielded SSA values (if ended
  // with `kYield`), or empty if ended with `kReturn` / early branch.
  std::vector<llvm::Value*> EmitRegionBody(
      SsaRegionId rid, llvm::Value* iv_val,
      std::span<llvm::Value* const> carried_vals,
      LoopBreakTarget* break_target) {
    const SsaRegion& reg = prog.regions[rid];
    std::vector<llvm::Value*> yielded;

    for (const SsaInstId id : reg.insts) {
      if (HasTerminator(u.b.GetInsertBlock())) break;
      const SsaInst& inst = prog.insts[id];

      if (inst.op == SsaOp::kAllocaScratch) {
        if (vals[id] != nullptr) continue;
        // Fallback if placed outside entry_region.
        llvm::IRBuilder<> eb(&fn->getEntryBlock(),
                             fn->getEntryBlock().getFirstInsertionPt());
        const uint64_t elem_b =
            static_cast<uint64_t>(std::max<int64_t>(inst.imm, 1));
        const uint64_t count = std::max<uint32_t>(inst.aux, 1U);
        auto* ai = eb.CreateAlloca(llvm::ArrayType::get(u.i8, elem_b * count),
                                   nullptr, "l1.scr");
        ai->setAlignment(llvm::Align(64));
        vals[id] = ai;
        continue;
      }

      switch (inst.op) {
        case SsaOp::kArg:
          vals[id] = fn->getArg(inst.aux);
          break;
        case SsaOp::kRegionArg:
          if (inst.aux == 0U) {
            vals[id] = iv_val;
          } else {
            vals[id] = carried_vals[inst.aux - 1U];
          }
          break;
        case SsaOp::kConstInt: {
          llvm::Type* scalar_ty = ToLlvmScalarType(u, inst.type.kind);
          const unsigned bits = inst.type.ScalarBits();
          llvm::Value* c = nullptr;
          if (bits == 128U) {
            c = llvm::ConstantInt::getSigned(scalar_ty, inst.imm);
          } else {
            uint64_t raw = static_cast<uint64_t>(inst.imm);
            if (bits > 0U && bits < 64U) {
              raw &= (uint64_t{1} << bits) - 1ULL;
            }
            c = llvm::ConstantInt::get(
                scalar_ty, raw,
                /*isSigned=*/!inst.type.IsUnsigned() && bits >= 64U);
          }
          vals[id] = inst.type.lanes > 1 ? Splat(u, inst.type.lanes, c) : c;
          break;
        }
        case SsaOp::kConstF64: {
          llvm::Value* c = llvm::ConstantFP::get(
              u.b.getDoubleTy(), std::bit_cast<double>(inst.imm));
          vals[id] = inst.type.lanes > 1 ? Splat(u, inst.type.lanes, c) : c;
          break;
        }
        case SsaOp::kConstNullPtr:
          vals[id] = llvm::ConstantPointerNull::get(u.b.getPtrTy());
          break;
        case SsaOp::kDescLoad: {
          const SsaValueId desc_id = prog.Operand(id, 0);
          llvm::Value* ptr = u.b.CreateInBoundsGEP(
              u.i8, V(desc_id), u.I64(static_cast<uint64_t>(inst.imm)));
          llvm::Type* lty = ToLlvmType(u, inst.type);
          auto* ld = u.b.CreateAlignedLoad(
              lty, ptr,
              llvm::Align(std::max<uint32_t>(inst.type.ElemBytes(), 1U)));
          if ((inst.flags & 1U) != 0U) ld->setVolatile(true);
          TagMemOp(ld, prog.insts[desc_id].type.alias_set);
          TagInvariantLoad(ld, desc_id, inst.flags);
          vals[id] = ld;
          break;
        }
        case SsaOp::kGep: {
          const SsaValueId base_id = prog.Operand(id, 0);
          const SsaValueId idx_id = prog.Operand(id, 1);
          llvm::Value* off =
              inst.imm == 1
                  ? V(idx_id)
                  : u.Mul(V(idx_id), u.I64(static_cast<uint64_t>(inst.imm)));
          if ((inst.flags & 1U) != 0U) {
            vals[id] = u.b.CreateFreeze(u.b.CreateGEP(u.i8, V(base_id), off));
          } else {
            vals[id] = u.b.CreateInBoundsGEP(u.i8, V(base_id), off);
          }
          break;
        }
        case SsaOp::kLoad: {
          const SsaValueId ptr_id = prog.Operand(id, 0);
          llvm::Type* lty = ToLlvmType(u, inst.type);
          const uint32_t align =
              inst.aux != 0 ? inst.aux
                            : std::max<uint32_t>(inst.type.ElemBytes(), 1U);
          auto* ld = u.b.CreateAlignedLoad(lty, V(ptr_id), llvm::Align(align));
          if ((inst.flags & 1U) != 0U) ld->setVolatile(true);
          TagMemOp(ld, prog.insts[ptr_id].type.alias_set);
          TagInvariantLoad(ld, ptr_id, inst.flags);
          vals[id] = ld;
          break;
        }
        case SsaOp::kLoadAt: {
          const SsaValueId base_id = prog.Operand(id, 0);
          const SsaValueId idx_id = prog.Operand(id, 1);
          llvm::Type* elem_ty = ToLlvmScalarType(u, inst.type.kind);
          llvm::Value* elem_ptr =
              u.b.CreateInBoundsGEP(elem_ty, V(base_id), V(idx_id));
          llvm::Type* lty = ToLlvmType(u, inst.type);
          const uint32_t align =
              inst.aux != 0 ? inst.aux
                            : std::max<uint32_t>(inst.type.ElemBytes(), 1U);
          auto* ld = u.b.CreateAlignedLoad(lty, elem_ptr, llvm::Align(align));
          if ((inst.flags & 1U) != 0U) ld->setVolatile(true);
          if ((inst.flags & 2U) != 0U && tier != JitCompileTier::kTierD) {
            SetNoFpClassNanInfMetadata(ld);
          }
          TagMemOp(ld, prog.insts[base_id].type.alias_set);
          TagInvariantLoad(ld, base_id, inst.flags);
          vals[id] = ld;
          break;
        }
        case SsaOp::kStore: {
          const SsaValueId ptr_id = prog.Operand(id, 0);
          const SsaValueId val_id = prog.Operand(id, 1);
          const uint32_t align =
              inst.aux != 0
                  ? inst.aux
                  : std::max<uint32_t>(prog.insts[val_id].type.ElemBytes(), 1U);
          auto* st =
              u.b.CreateAlignedStore(V(val_id), V(ptr_id), llvm::Align(align));
          TagMemOp(st, prog.insts[ptr_id].type.alias_set);
          break;
        }
        case SsaOp::kStoreAt: {
          const SsaValueId base_id = prog.Operand(id, 0);
          const SsaValueId idx_id = prog.Operand(id, 1);
          const SsaValueId val_id = prog.Operand(id, 2);
          const SsaType vty = prog.insts[val_id].type;
          llvm::Type* elem_ty = ToLlvmScalarType(u, vty.kind);
          llvm::Value* elem_ptr =
              u.b.CreateInBoundsGEP(elem_ty, V(base_id), V(idx_id));
          const uint32_t align = inst.aux != 0
                                     ? inst.aux
                                     : std::max<uint32_t>(vty.ElemBytes(), 1U);
          auto* st =
              u.b.CreateAlignedStore(V(val_id), elem_ptr, llvm::Align(align));
          TagMemOp(st, prog.insts[base_id].type.alias_set);
          break;
        }
        case SsaOp::kLoadBit: {
          const SsaValueId bm_id = prog.Operand(id, 0);
          const SsaValueId row_id = prog.Operand(id, 1);
          const bool maybe_absent = (inst.aux & 1U) != 0U;
          const bool rotate = (inst.aux & 2U) != 0U;
          const uint8_t bm_alias = prog.insts[bm_id].type.alias_set;
          if (inst.type.lanes == 1U && !maybe_absent && rotate) {
            llvm::Value* row_v = V(row_id);
            auto* word =
                u.LoadAt(u.i64, V(bm_id), u.LShr(row_v, u.I64(6)), 8, false);
            TagMemOp(word, bm_alias);
            llvm::Value* bit = u.b.CreateCall(u.Intrinsic(Intr::fshr, {u.i64}),
                                              {word, word, row_v});
            vals[id] = Trunc(u, bit, u.i1);
            break;
          }
          llvm::Value* bits = EmitLaneNullsIr(u, inst.type.lanes, V(bm_id),
                                              V(row_id), maybe_absent, rotate);
          if (bm_alias != 0U && tier != JitCompileTier::kTierD) {
            if (auto* bb = u.b.GetInsertBlock()) {
              for (auto it = bb->rbegin(); it != bb->rend(); ++it) {
                if (auto* ld = llvm::dyn_cast<llvm::LoadInst>(&*it)) {
                  if (ld->getMetadata(llvm::LLVMContext::MD_alias_scope) ==
                      nullptr) {
                    TagMemOp(ld, bm_alias);
                  }
                  break;
                }
              }
            }
            if (maybe_absent) {
              for (auto& fn_bb : *fn) {
                for (auto& bi : fn_bb) {
                  if (auto* ld = llvm::dyn_cast<llvm::LoadInst>(&bi)) {
                    if (ld->getMetadata(llvm::LLVMContext::MD_alias_scope) ==
                        nullptr) {
                      const llvm::Value* base_p = ld->getPointerOperand();
                      while (const auto* gep =
                                 llvm::dyn_cast<llvm::GEPOperator>(base_p)) {
                        base_p = gep->getPointerOperand();
                      }
                      if (base_p == V(bm_id)) TagMemOp(ld, bm_alias);
                    }
                  }
                }
              }
            }
          }
          vals[id] = bits;
          break;
        }
        case SsaOp::kGather: {
          const SsaValueId base_id = prog.Operand(id, 0);
          const SsaValueId idx_id = prog.Operand(id, 1);
          const SsaValueId mask_id = prog.Operand(id, 2);
          const SsaValueId pass_id = prog.Operand(id, 3);
          const bool byte_idx = (inst.flags & 1U) != 0U;
          llvm::Type* gep_ty =
              byte_idx ? u.i8 : ToLlvmScalarType(u, inst.type.kind);
          llvm::Value* ptrs =
              u.b.CreateInBoundsGEP(gep_ty, V(base_id), V(idx_id));
          const uint32_t align =
              inst.aux != 0 ? inst.aux
                            : std::max<uint32_t>(inst.type.ElemBytes(), 1U);
          auto* call = u.b.CreateMaskedGather(ToLlvmType(u, inst.type), ptrs,
                                              llvm::Align(align), V(mask_id),
                                              V(pass_id));
          TagMemOp(call, prog.insts[base_id].type.alias_set);
          vals[id] = call;
          break;
        }
        case SsaOp::kMaskedLoad: {
          const SsaValueId base_id = prog.Operand(id, 0);
          const SsaValueId idx_id = prog.Operand(id, 1);
          const SsaValueId mask_id = prog.Operand(id, 2);
          const SsaValueId pass_id = prog.Operand(id, 3);
          llvm::Type* elem_ty = ToLlvmScalarType(u, inst.type.kind);
          llvm::Value* ptr =
              u.b.CreateInBoundsGEP(elem_ty, V(base_id), V(idx_id));
          const uint32_t align =
              inst.aux != 0 ? inst.aux
                            : std::max<uint32_t>(inst.type.ElemBytes(), 1U);
          auto* call =
              u.b.CreateMaskedLoad(ToLlvmType(u, inst.type), ptr,
                                   llvm::Align(align), V(mask_id), V(pass_id));
          TagMemOp(call, prog.insts[base_id].type.alias_set);
          vals[id] = call;
          break;
        }
        case SsaOp::kMaskedStore: {
          const SsaValueId base_id = prog.Operand(id, 0);
          const SsaValueId idx_id = prog.Operand(id, 1);
          const SsaValueId val_id = prog.Operand(id, 2);
          const SsaValueId mask_id = prog.Operand(id, 3);
          const SsaType vty = prog.insts[val_id].type;
          llvm::Type* elem_ty = ToLlvmScalarType(u, vty.kind);
          llvm::Value* ptr =
              u.b.CreateInBoundsGEP(elem_ty, V(base_id), V(idx_id));
          const uint32_t align = inst.aux != 0
                                     ? inst.aux
                                     : std::max<uint32_t>(vty.ElemBytes(), 1U);
          auto* call = u.b.CreateMaskedStore(V(val_id), ptr, llvm::Align(align),
                                             V(mask_id));
          TagMemOp(call, prog.insts[base_id].type.alias_set);
          break;
        }
        case SsaOp::kCompressStore: {
          const SsaValueId dst_id = prog.Operand(id, 0);
          const SsaValueId cur_id = prog.Operand(id, 1);
          const SsaValueId vec_id = prog.Operand(id, 2);
          const SsaValueId mask_id = prog.Operand(id, 3);
          llvm::Value* cursor = V(cur_id);
          const SsaType vty = prog.insts[vec_id].type;
          const bool exact_bounds = (inst.flags & 1U) != 0U;
          if (exact_bounds || vty.ElemBytes() == 2U) {
            llvm::Value* dst_ptr = u.b.CreateInBoundsGEP(
                ToLlvmScalarType(u, vty.kind), V(dst_id), cursor);
            auto* cs = u.b.CreateMaskedCompressStore(
                V(vec_id), dst_ptr,
                llvm::Align(std::max<uint32_t>(vty.ElemBytes(), 1U)),
                V(mask_id));
            TagMemOp(cs, prog.insts[dst_id].type.alias_set);
          } else {
            EmitCompressStore(u, fn, V(vec_id), V(dst_id), cursor, V(mask_id),
                              vty.lanes, vty.ElemBytes() == 8U, host_features);
          }
          // Tag newly emitted compressstore / store instructions (including
          // across helper blocks created by AVX2/NEON compressstore lowering).
          const uint8_t dst_alias = prog.insts[dst_id].type.alias_set;
          if (dst_alias != 0U && tier != JitCompileTier::kTierD) {
            for (auto& fn_bb : *fn) {
              for (auto& bb_inst : fn_bb) {
                if (bb_inst.getMetadata(llvm::LLVMContext::MD_alias_scope) !=
                    nullptr) {
                  continue;
                }
                if (auto* st = llvm::dyn_cast<llvm::StoreInst>(&bb_inst)) {
                  const llvm::Value* bp = st->getPointerOperand();
                  while (const auto* gep =
                             llvm::dyn_cast<llvm::GEPOperator>(bp)) {
                    bp = gep->getPointerOperand();
                  }
                  if (bp == V(dst_id)) TagMemOp(st, dst_alias);
                } else if (auto* cb =
                               llvm::dyn_cast<llvm::CallBase>(&bb_inst)) {
                  if (cb->getIntrinsicID() == Intr::masked_compressstore) {
                    TagMemOp(cb, dst_alias);
                  }
                }
              }
            }
          }
          // Compute updated cursor: cursor + popcnt(bitmask(mask)).
          llvm::Value* mv = V(mask_id);
          const uint8_t w = prog.insts[mask_id].type.lanes;
          llvm::Value* mb =
              w > 1 ? u.b.CreateZExtOrTrunc(
                          u.b.CreateBitCast(mv, u.b.getIntNTy(w)), u.i64)
                    : u.Z64(mv);
          llvm::Value* cnt =
              u.b.CreateCall(u.Intrinsic(Intr::ctpop, {u.i64}), {mb});
          vals[id] = u.b.CreateAdd(cursor, cnt, "", /*HasNUW=*/true);
          break;
        }
        case SsaOp::kPrefetch: {
          const SsaValueId ptr_id = prog.Operand(id, 0);
          const bool for_write = (inst.aux & 1U) != 0U;
          const unsigned locality = (inst.aux >> 1U) & 3U;
          EmitPrefetch(u, V(ptr_id), for_write, locality);
          break;
        }
        case SsaOp::kIsNullPtr: {
          llvm::Value* p = V(prog.Operand(id, 0));
          vals[id] = u.Eq(p, llvm::Constant::getNullValue(p->getType()));
          break;
        }
        case SsaOp::kIsNotNullPtr: {
          llvm::Value* p = V(prog.Operand(id, 0));
          vals[id] = u.Ne(p, llvm::Constant::getNullValue(p->getType()));
          break;
        }
        case SsaOp::kPtrToInt:
          vals[id] = u.b.CreatePtrToInt(V(prog.Operand(id, 0)), u.i64);
          break;

        // --- ALU ---
        case SsaOp::kAdd: {
          llvm::Value* lhs = V(prog.Operand(id, 0));
          llvm::Value* rhs = V(prog.Operand(id, 1));
          if (inst.check_mode == SsaCheckMode::kCheckedOvf) {
            const Intr::ID iid = inst.type.IsUnsigned()
                                     ? Intr::uadd_with_overflow
                                     : Intr::sadd_with_overflow;
            auto [v, o] = EmitOvf(u, iid, lhs, rhs);
            vals[id] = v;
            extra_results[id] = {v, o};
            break;
          }
          const bool nsw = tier != JitCompileTier::kTierD &&
                           (inst.check_mode == SsaCheckMode::kNsw ||
                            inst.check_mode == SsaCheckMode::kNswNuw);
          const bool nuw = tier != JitCompileTier::kTierD &&
                           (inst.check_mode == SsaCheckMode::kNuw ||
                            inst.check_mode == SsaCheckMode::kNswNuw);
          vals[id] = u.b.CreateAdd(lhs, rhs, "", nuw, nsw);
          break;
        }
        case SsaOp::kSub: {
          llvm::Value* lhs = V(prog.Operand(id, 0));
          llvm::Value* rhs = V(prog.Operand(id, 1));
          if (inst.check_mode == SsaCheckMode::kCheckedOvf) {
            const Intr::ID iid = inst.type.IsUnsigned()
                                     ? Intr::usub_with_overflow
                                     : Intr::ssub_with_overflow;
            auto [v, o] = EmitOvf(u, iid, lhs, rhs);
            vals[id] = v;
            extra_results[id] = {v, o};
            break;
          }
          const bool nsw = tier != JitCompileTier::kTierD &&
                           (inst.check_mode == SsaCheckMode::kNsw ||
                            inst.check_mode == SsaCheckMode::kNswNuw);
          const bool nuw = tier != JitCompileTier::kTierD &&
                           (inst.check_mode == SsaCheckMode::kNuw ||
                            inst.check_mode == SsaCheckMode::kNswNuw);
          vals[id] = u.b.CreateSub(lhs, rhs, "", nuw, nsw);
          break;
        }
        case SsaOp::kMul: {
          llvm::Value* lhs = V(prog.Operand(id, 0));
          llvm::Value* rhs = V(prog.Operand(id, 1));
          if (inst.check_mode == SsaCheckMode::kCheckedOvf) {
            if (!inst.type.IsUnsigned() && lhs->getType()->isVectorTy() &&
                inst.type.ScalarBits() == 64U) {
              // E19: `smul.with.overflow.vWi64` scalarizes; derive overflow
              // from the signed high half instead.
              llvm::Value* lo = u.Mul(lhs, rhs);
              llvm::Value* hi = EmitSignedMulHi64(u, lhs, rhs);
              llvm::Value* ovf = u.Ne(hi, AShr(u, lo, LaneC(lo, 63)));
              vals[id] = lo;
              extra_results[id] = {lo, ovf};
              break;
            }
            const Intr::ID iid = inst.type.IsUnsigned()
                                     ? Intr::umul_with_overflow
                                     : Intr::smul_with_overflow;
            auto [v, o] = EmitOvf(u, iid, lhs, rhs);
            vals[id] = v;
            extra_results[id] = {v, o};
            break;
          }
          const bool nsw = tier != JitCompileTier::kTierD &&
                           (inst.check_mode == SsaCheckMode::kNsw ||
                            inst.check_mode == SsaCheckMode::kNswNuw);
          const bool nuw = tier != JitCompileTier::kTierD &&
                           (inst.check_mode == SsaCheckMode::kNuw ||
                            inst.check_mode == SsaCheckMode::kNswNuw);
          vals[id] = u.b.CreateMul(lhs, rhs, "", nuw, nsw);
          break;
        }
        case SsaOp::kSignedMulHi64:
          vals[id] = EmitSignedMulHi64(u, V(prog.Operand(id, 0)),
                                       V(prog.Operand(id, 1)));
          break;
        case SsaOp::kSDiv:
          vals[id] =
              u.b.CreateSDiv(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kSRem:
          vals[id] =
              u.b.CreateSRem(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kUDiv:
          vals[id] =
              u.b.CreateUDiv(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kURem:
          vals[id] =
              u.b.CreateURem(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kNeg:
          vals[id] = u.b.CreateNeg(V(prog.Operand(id, 0)));
          break;
        case SsaOp::kAbs: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] = u.b.CreateCall(u.Intrinsic(Intr::abs, {x->getType()}),
                                    {x, BFalse(u)});
          break;
        }
        case SsaOp::kAnd:
          vals[id] =
              (inst.flags & 1U) != 0U
                  ? u.b.CreateLogicalAnd(V(prog.Operand(id, 0)),
                                         V(prog.Operand(id, 1)))
                  : u.And(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kOr:
          vals[id] = (inst.flags & 1U) != 0U
                         ? u.b.CreateLogicalOr(V(prog.Operand(id, 0)),
                                               V(prog.Operand(id, 1)))
                         : u.Or(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kXor:
          vals[id] = u.Xor(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kNot:
          vals[id] = u.Not(V(prog.Operand(id, 0)));
          break;
        case SsaOp::kShl:
          vals[id] = u.Shl(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kLShr:
          vals[id] = u.LShr(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kAShr:
          vals[id] = AShr(u, V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kFshl: {
          llvm::Value* hi = V(prog.Operand(id, 0));
          vals[id] = u.b.CreateCall(
              u.Intrinsic(Intr::fshl, {hi->getType()}),
              {hi, V(prog.Operand(id, 1)), V(prog.Operand(id, 2))});
          break;
        }
        case SsaOp::kFshr: {
          llvm::Value* hi = V(prog.Operand(id, 0));
          vals[id] = u.b.CreateCall(
              u.Intrinsic(Intr::fshr, {hi->getType()}),
              {hi, V(prog.Operand(id, 1)), V(prog.Operand(id, 2))});
          break;
        }
        case SsaOp::kPopcnt: {
          llvm::Value* x = V(prog.Operand(id, 0));
          auto* call =
              u.b.CreateCall(u.Intrinsic(Intr::ctpop, {x->getType()}), {x});
          if (tier != JitCompileTier::kTierD && x->getType()->isIntegerTy(64)) {
            SetSignedRangeMetadata(call, 0, 64);
          }
          vals[id] = call;
          break;
        }
        case SsaOp::kCttz: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] = u.b.CreateCall(u.Intrinsic(Intr::cttz, {x->getType()}),
                                    {x, inst.imm != 0 ? BTrue(u) : BFalse(u)});
          break;
        }
        case SsaOp::kCtlz: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] = u.b.CreateCall(u.Intrinsic(Intr::ctlz, {x->getType()}),
                                    {x, inst.imm != 0 ? BTrue(u) : BFalse(u)});
          break;
        }
        case SsaOp::kBlsr: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] = u.And(x, u.Sub(x, LaneC(x, 1)));
          break;
        }
        case SsaOp::kByteSwap: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] =
              u.b.CreateCall(u.Intrinsic(Intr::bswap, {x->getType()}), {x});
          break;
        }
        case SsaOp::kFAdd:
          vals[id] =
              u.b.CreateFAdd(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kFSub:
          vals[id] =
              u.b.CreateFSub(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kFMul:
          vals[id] =
              u.b.CreateFMul(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kFDiv:
          vals[id] =
              u.b.CreateFDiv(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        case SsaOp::kFNeg:
          vals[id] = u.b.CreateFNeg(V(prog.Operand(id, 0)));
          break;
        case SsaOp::kFAbs: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] =
              u.b.CreateCall(u.Intrinsic(Intr::fabs, {x->getType()}), {x});
          break;
        }
        case SsaOp::kFSqrt: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] =
              u.b.CreateCall(u.Intrinsic(Intr::sqrt, {x->getType()}), {x});
          break;
        }
        case SsaOp::kFFloor: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] =
              u.b.CreateCall(u.Intrinsic(Intr::floor, {x->getType()}), {x});
          break;
        }
        case SsaOp::kFCeil: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] =
              u.b.CreateCall(u.Intrinsic(Intr::ceil, {x->getType()}), {x});
          break;
        }
        case SsaOp::kFTrunc: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] =
              u.b.CreateCall(u.Intrinsic(Intr::trunc, {x->getType()}), {x});
          break;
        }
        case SsaOp::kFRound: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] =
              u.b.CreateCall(u.Intrinsic(Intr::round, {x->getType()}), {x});
          break;
        }
        case SsaOp::kIsFinite:
          vals[id] = EmitIsFiniteBits(u, V(prog.Operand(id, 0)));
          break;
        case SsaOp::kIsInf:
          vals[id] = EmitIsInfBits(u, V(prog.Operand(id, 0)));
          break;
        case SsaOp::kIsNaN: {
          llvm::Value* x = V(prog.Operand(id, 0));
          vals[id] = u.b.CreateFCmpUNO(x, x);
          break;
        }

        // --- Comparisons, Selection, Casts, Vectors ---
        case SsaOp::kICmp:
          vals[id] =
              u.b.CreateICmp(ToICmpPred(inst.cmp_pred), V(prog.Operand(id, 0)),
                             V(prog.Operand(id, 1)));
          break;
        case SsaOp::kFCmp:
          vals[id] =
              u.b.CreateFCmp(ToFCmpPred(inst.cmp_pred), V(prog.Operand(id, 0)),
                             V(prog.Operand(id, 1)));
          break;
        case SsaOp::kInRange: {
          llvm::Value* x = V(prog.Operand(id, 0));
          llvm::Value* lo = V(prog.Operand(id, 1));
          llvm::Value* hi = V(prog.Operand(id, 2));
          const bool is_unsigned =
              prog.insts[prog.Operand(id, 0)].type.IsUnsigned();
          vals[id] =
              EmitInRangeCmp(u, x, lo, hi, static_cast<uint8_t>(inst.aux),
                             LaneC(x, 1), is_unsigned);
          break;
        }
        case SsaOp::kSelect:
          vals[id] = u.Sel(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)),
                           V(prog.Operand(id, 2)));
          break;
        case SsaOp::kSExt: {
          llvm::Value* v = V(prog.Operand(id, 0));
          llvm::Type* dst = ToLlvmType(u, inst.type);
          vals[id] = v->getType() == dst ? v : SExt(u, v, dst);
          break;
        }
        case SsaOp::kZExt: {
          llvm::Value* v = V(prog.Operand(id, 0));
          llvm::Type* dst = ToLlvmType(u, inst.type);
          vals[id] = v->getType() == dst ? v : ZExt(u, v, dst);
          break;
        }
        case SsaOp::kTrunc: {
          llvm::Value* v = V(prog.Operand(id, 0));
          llvm::Type* dst = ToLlvmType(u, inst.type);
          vals[id] = v->getType() == dst ? v : Trunc(u, v, dst);
          break;
        }
        case SsaOp::kSIToFP:
          vals[id] = u.b.CreateSIToFP(V(prog.Operand(id, 0)),
                                      ToLlvmType(u, inst.type));
          break;
        case SsaOp::kUIToFP:
          vals[id] = u.b.CreateUIToFP(V(prog.Operand(id, 0)),
                                      ToLlvmType(u, inst.type));
          break;
        case SsaOp::kFPToSI:
          vals[id] = u.b.CreateFPToSI(V(prog.Operand(id, 0)),
                                      ToLlvmType(u, inst.type));
          break;
        case SsaOp::kBitCast: {
          llvm::Value* v = V(prog.Operand(id, 0));
          llvm::Type* dst = ToLlvmType(u, inst.type);
          if (inst.type.kind == SsaScalarKind::kBool && inst.type.lanes > 1U &&
              v->getType()->isIntegerTy()) {
            llvm::Type* mask_int_ty = u.b.getIntNTy(inst.type.lanes);
            if (v->getType() != mask_int_ty) {
              v = u.b.CreateTruncOrBitCast(v, mask_int_ty);
            }
          }
          vals[id] = BCast(u, v, dst);
          break;
        }
        case SsaOp::kSplat:
          vals[id] = Splat(u, inst.type.lanes, V(prog.Operand(id, 0)));
          break;
        case SsaOp::kIota: {
          llvm::Value* base = V(prog.Operand(id, 0));
          llvm::Type* scalar_ty = ToLlvmScalarType(u, inst.type.kind);
          if (base->getType() != scalar_ty) {
            base = base->getType()->getIntegerBitWidth() >
                           scalar_ty->getIntegerBitWidth()
                       ? Trunc(u, base, scalar_ty)
                       : ZExt(u, base, scalar_ty);
          }
          llvm::SmallVector<llvm::Constant*, 16> seq;
          seq.reserve(inst.type.lanes);
          for (uint8_t k = 0; k < inst.type.lanes; ++k) {
            seq.push_back(llvm::ConstantInt::get(scalar_ty, k));
          }
          llvm::Value* step_vec = llvm::ConstantVector::get(seq);
          vals[id] = u.b.CreateAdd(Splat(u, inst.type.lanes, base), step_vec,
                                   "", /*HasNUW=*/true);
          break;
        }
        case SsaOp::kExtractLane:
          vals[id] =
              u.b.CreateExtractElement(V(prog.Operand(id, 0)), u.I64(inst.aux));
          break;
        case SsaOp::kInsertLane:
          vals[id] = u.b.CreateInsertElement(
              V(prog.Operand(id, 0)), V(prog.Operand(id, 1)), u.I64(inst.aux));
          break;
        case SsaOp::kDeinterleave: {
          llvm::Value* v = V(prog.Operand(id, 0));
          const unsigned w = inst.type.lanes;
          llvm::SmallVector<int, 16> mask;
          mask.reserve(w);
          for (unsigned k = 0; k < w; ++k) {
            mask.push_back(static_cast<int>(2U * k + (inst.aux & 1U)));
          }
          vals[id] = u.b.CreateShuffleVector(v, v, mask);
          break;
        }
        case SsaOp::kBitMask: {
          llvm::Value* mv = V(prog.Operand(id, 0));
          const uint8_t w = prog.insts[prog.Operand(id, 0)].type.lanes;
          llvm::Value* bits = u.b.CreateBitCast(mv, u.b.getIntNTy(w));
          vals[id] = u.b.CreateZExtOrTrunc(bits, ToLlvmType(u, inst.type));
          break;
        }
        case SsaOp::kReduceAdd:
          vals[id] = u.b.CreateAddReduce(V(prog.Operand(id, 0)));
          break;
        case SsaOp::kReduceOr:
          vals[id] = u.b.CreateOrReduce(V(prog.Operand(id, 0)));
          break;
        case SsaOp::kReduceAnd:
          vals[id] = u.b.CreateAndReduce(V(prog.Operand(id, 0)));
          break;
        case SsaOp::kReduceSMin:
          vals[id] = u.b.CreateIntMinReduce(V(prog.Operand(id, 0)), true);
          break;
        case SsaOp::kReduceSMax:
          vals[id] = u.b.CreateIntMaxReduce(V(prog.Operand(id, 0)), true);
          break;
        case SsaOp::kReduceFMin:
          vals[id] = EmitHorizontalExtreme(
              u, JitStageAggKind::kMinDouble, V(prog.Operand(id, 0)),
              prog.insts[prog.Operand(id, 0)].type.lanes);
          break;
        case SsaOp::kReduceFMax:
          vals[id] = EmitHorizontalExtreme(
              u, JitStageAggKind::kMaxDouble, V(prog.Operand(id, 0)),
              prog.insts[prog.Operand(id, 0)].type.lanes);
          break;

        // --- Unified Database Primitives ---
        case SsaOp::kHashInt64:
          vals[id] = EmitHashInt64(u, V(prog.Operand(id, 0)));
          break;
        case SsaOp::kHashCombine64:
          vals[id] = EmitHashCombine64(u, V(prog.Operand(id, 0)),
                                       V(prog.Operand(id, 1)));
          break;
        case SsaOp::kSliceEq16: {
          static_assert(sizeof(StringSlice) == 16 &&
                        offsetof(StringSlice, length) == 0 &&
                        offsetof(StringSlice, prefix) == 4 &&
                        offsetof(StringSlice, tail) == 8);
          vals[id] =
              u.b.CreateICmpEQ(V(prog.Operand(id, 0)), V(prog.Operand(id, 1)));
          break;
        }
        case SsaOp::kBloomWordMask: {
          llvm::Value* z = V(prog.Operand(id, 0));
          llvm::Value* one = LaneC(z, uint64_t{1});
          llvm::Value* c63 = LaneC(z, uint64_t{63});
          llvm::Value* b0 = u.Shl(one, u.And(z, c63));
          llvm::Value* b1 =
              u.Shl(one, u.And(u.LShr(z, LaneC(z, uint64_t{6})), c63));
          llvm::Value* b2 =
              u.Shl(one, u.And(u.LShr(z, LaneC(z, uint64_t{12})), c63));
          vals[id] = u.Or(u.Or(b0, b1), b2);
          break;
        }
        case SsaOp::kSwissTagMatch16: {
          llvm::Value* ctrl16 = V(prog.Operand(id, 0));
          llvm::Value* target = V(prog.Operand(id, 1));
          llvm::Value* cmp = u.b.CreateICmpEQ(ctrl16, target);
          vals[id] = u.b.CreateBitCast(cmp, u.b.getInt16Ty());
          break;
        }
        case SsaOp::kFastLanesUnpack: {
          const SsaValueId packed_id = prog.Operand(id, 0);
          const SsaValueId row_id = prog.Operand(id, 1);
          const SsaValueId base_id = prog.Operand(id, 2);
          const SsaValueId stride_id = prog.Operand(id, 3);
          const uint8_t w = inst.type.lanes;
          llvm::MDNode* fl_scope = nullptr;
          llvm::MDNode* fl_noalias = nullptr;
          if (const auto it =
                  alias_tags.find(prog.insts[packed_id].type.alias_set);
              it != alias_tags.end() && tier != JitCompileTier::kTierD) {
            fl_scope = it->second.scope;
            fl_noalias = it->second.noalias;
          }
          llvm::Type* elem_ty = ToLlvmScalarType(u, inst.type.kind);
          llvm::Type* out_ty = ToLlvmType(u, inst.type);
          auto splat_elem = [&](llvm::Value* v) -> llvm::Value* {
            llvm::Value* t = u.b.CreateZExtOrTrunc(v, elem_ty);
            return w > 1 ? Splat(u, w, t) : t;
          };
          const bool dynamic_fl = (inst.flags & 1U) != 0U;
          const bool non_fl = (inst.flags & 2U) != 0U;
          const bool msb_first = (inst.flags & 4U) != 0U;
          const uint8_t bw = static_cast<uint8_t>(inst.aux);
          if (!dynamic_fl && bw == 0U) {
            vals[id] = splat_elem(V(base_id));
            break;
          }
          llvm::Value* codes = nullptr;
          if (dynamic_fl) {
            const bool small_fl = (inst.aux & 1U) != 0U;
            codes = EmitFastLanesCodes(u, V(packed_id), V(row_id),
                                       V(prog.Operand(id, 4)), small_fl, w,
                                       fl_scope, fl_noalias);
          } else if (!non_fl && bw != 32U && bw != 64U) {
            codes = EmitFastLanesCodes(u, V(packed_id), V(row_id), u.I64(bw),
                                       /*small=*/bw <= 31U, w, fl_scope,
                                       fl_noalias);
          } else if (IsByteAlignedWidth(bw)) {
            codes = EmitByteAlignedCodes(u, V(packed_id), V(row_id), bw, w,
                                         msb_first, fl_scope, fl_noalias);
          } else {
            codes =
                EmitBitPackedCode(u, V(packed_id), V(row_id), bw, msb_first);
            if (fl_scope != nullptr) {
              if (auto* bb = u.b.GetInsertBlock()) {
                for (auto& bi : *bb) {
                  if (auto* ld = llvm::dyn_cast<llvm::LoadInst>(&bi)) {
                    if (ld->getMetadata(llvm::LLVMContext::MD_alias_scope) ==
                        nullptr) {
                      const llvm::Value* bp = ld->getPointerOperand();
                      while (const auto* gep =
                                 llvm::dyn_cast<llvm::GEPOperator>(bp)) {
                        bp = gep->getPointerOperand();
                      }
                      if (bp == V(packed_id)) {
                        ld->setMetadata(llvm::LLVMContext::MD_alias_scope,
                                        fl_scope);
                        ld->setMetadata(llvm::LLVMContext::MD_noalias,
                                        fl_noalias);
                      }
                    }
                  }
                }
              }
            }
          }
          llvm::Value* ext = u.b.CreateZExtOrTrunc(codes, out_ty);
          llvm::Value* stride_v = V(stride_id);
          const auto* sci = llvm::dyn_cast<llvm::ConstantInt>(stride_v);
          llvm::Value* scaled = (sci != nullptr && sci->isOne())
                                    ? ext
                                    : u.Mul(ext, splat_elem(stride_v));
          llvm::Value* base_v = V(base_id);
          const auto* bci = llvm::dyn_cast<llvm::ConstantInt>(base_v);
          vals[id] = (bci != nullptr && bci->isZero())
                         ? scaled
                         : u.Add(splat_elem(base_v), scaled);
          break;
        }
        case SsaOp::kBitUnpack: {
          const SsaValueId codes_id = prog.Operand(id, 0);
          const SsaValueId idx_id = prog.Operand(id, 1);
          const SsaValueId bytes_id = prog.Operand(id, 2);
          const SsaValueId last_id = prog.Operand(id, 3);
          const bool msb = (inst.flags & 1U) != 0U;
          const bool bounds = (inst.flags & 2U) != 0U;
          const bool fastlanes = (inst.flags & 4U) != 0U;
          vals[id] = EmitBitUnpackCode(
              u, V(codes_id), V(idx_id), bounds ? V(bytes_id) : nullptr,
              bounds ? V(last_id) : nullptr, static_cast<uint8_t>(inst.aux),
              msb, bounds, fastlanes);
          const uint8_t alias_id = prog.insts[codes_id].type.alias_set;
          if (alias_id != 0U && tier != JitCompileTier::kTierD) {
            for (auto& fn_bb : *fn) {
              for (auto& bi : fn_bb) {
                if (auto* ld = llvm::dyn_cast<llvm::LoadInst>(&bi)) {
                  if (ld->getMetadata(llvm::LLVMContext::MD_alias_scope) ==
                      nullptr) {
                    const llvm::Value* bp = ld->getPointerOperand();
                    while (const auto* gep =
                               llvm::dyn_cast<llvm::GEPOperator>(bp)) {
                      bp = gep->getPointerOperand();
                    }
                    if (bp == V(codes_id)) TagMemOp(ld, alias_id);
                  }
                }
              }
            }
          }
          break;
        }
        case SsaOp::kSimdByteLut16: {
          llvm::Value* tbl = V(prog.Operand(id, 0));
          llvm::Value* idx = V(prog.Operand(id, 1));
          const uint8_t w = inst.type.lanes;
          if (prog.insts[prog.Operand(id, 0)].type.lanes == 16U && w > 16U) {
            std::vector<int> repeat;
            repeat.reserve(w);
            for (unsigned j = 0; j < w; ++j) {
              repeat.push_back(static_cast<int>(j & 15U));
            }
            tbl = u.b.CreateShuffleVector(tbl, tbl, repeat);
          }
          llvm::Value* res =
              u.TryEmitSimdByteLutVec(tbl, idx, w, host_features);
          vals[id] =
              res != nullptr
                  ? res
                  : llvm::Constant::getNullValue(ToLlvmType(u, inst.type));
          break;
        }
        case SsaOp::kExactF64WinStep: {
          // Operands: bits, keep, w0, l0, l1, l2, seen, nnz, oow
          const uint8_t w = prog.insts[prog.Operand(id, 0)].type.lanes;
          const bool two_limb = (inst.aux & 1U) != 0U;
          const bool split_oow = (inst.aux & 2U) != 0U;
          K5bWindowState st_in{V(prog.Operand(id, 3)), V(prog.Operand(id, 4)),
                               V(prog.Operand(id, 5)), V(prog.Operand(id, 6)),
                               V(prog.Operand(id, 7)), V(prog.Operand(id, 8))};
          const K5bWindowState st_out = EmitK5bWindowStep(
              u, w, V(prog.Operand(id, 0)), V(prog.Operand(id, 1)),
              V(prog.Operand(id, 2)), st_in, two_limb, split_oow);
          vals[id] = st_out.l0;
          extra_results[id] = {
              st_out.l0,
              st_out.l1,
              st_out.l2 != nullptr ? st_out.l2 : V(prog.Operand(id, 5)),
              st_out.seen,
              st_out.nnz,
              st_out.oow};
          break;
        }
        case SsaOp::kTwoSumAdd: {
          // Strict IEEE-754 Knuth TwoSum (no fast-math flags):
          //   sum = a + b; bb = sum - a; err = (a - (sum - bb)) + (b - bb)
          //   ok  = is_finite(sum) && err == 0.0
          llvm::Value* a = V(prog.Operand(id, 0));
          llvm::Value* b = V(prog.Operand(id, 1));
          llvm::Value* sum = u.b.CreateFAdd(a, b);
          llvm::Value* bb = u.b.CreateFSub(sum, a);
          llvm::Value* e1 = u.b.CreateFSub(a, u.b.CreateFSub(sum, bb));
          llvm::Value* e2 = u.b.CreateFSub(b, bb);
          llvm::Value* err = u.b.CreateFAdd(e1, e2);
          llvm::Value* sum_bits = BCast(u, sum, LaneTy(sum, u.i64));
          llvm::Value* fin = EmitIsFiniteBits(u, sum_bits);
          llvm::Value* exact = u.b.CreateFCmpOEQ(
              err, llvm::ConstantFP::get(err->getType(), 0.0));
          llvm::Value* ok = u.And(fin, exact);
          vals[id] = sum_bits;
          extra_results[id] = {sum_bits, ok};
          break;
        }

        // --- Structured Regions, Control, Error, Calls ---
        case SsaOp::kRegion: {
          std::vector<llvm::Value*> outs =
              EmitSubRegion(inst.sub_region, break_target);
          if (!outs.empty()) {
            vals[id] = outs[0];
            extra_results[id] = std::move(outs);
          }
          break;
        }
        case SsaOp::kRegionResult: {
          const SsaValueId reg_id = prog.Operand(id, 0);
          vals[id] = extra_results[reg_id][inst.aux];
          break;
        }
        case SsaOp::kYield: {
          yielded.reserve(inst.op_count);
          for (uint32_t k = 0; k < inst.op_count; ++k) {
            yielded.push_back(V(prog.Operand(id, k)));
          }
          break;
        }
        case SsaOp::kBreakIf: {
          llvm::Value* cond = V(prog.Operand(id, 0));
          if (break_target != nullptr && break_target->exit_bb != nullptr) {
            auto* cur_bb = u.b.GetInsertBlock();
            for (size_t k = 0; k < break_target->exit_phis.size(); ++k) {
              break_target->exit_phis[k]->addIncoming(
                  V(prog.Operand(id, 1U + k)), cur_bb);
            }
            if (const auto* ci = llvm::dyn_cast<llvm::ConstantInt>(cond);
                ci != nullptr && ci->isOne()) {
              Br(u, break_target->exit_bb);
            } else {
              auto* cont_bb = u.BB(fn, "brk.cont");
              CBr(u, cond, break_target->exit_bb, cont_bb,
                  BranchWeightsFor(inst.branch_hint));
              SetIP(u, cont_bb);
            }
          }
          break;
        }
        case SsaOp::kErrorAccum: {
          vals[id] =
              u.Or(V(prog.Operand(id, 0)),
                   u.And(V(prog.Operand(id, 1)), V(prog.Operand(id, 2))));
          break;
        }
        case SsaOp::kErrorBarrier: {
          llvm::Value* err_flag = V(prog.Operand(id, 0));
          llvm::Value* bail_ret = V(prog.Operand(id, 1));
          auto* bail_bb = u.BB(fn, "err.bail");
          auto* ok_bb = u.BB(fn, (inst.flags & 1U) != 0U ? "valid" : "err.ok");
          CBr(u, err_flag, bail_bb, ok_bb, u.UnlikelyWeights());
          SetIP(u, bail_bb);
          if (prog.return_type.kind == SsaScalarKind::kVoid) {
            u.b.CreateRetVoid();
          } else {
            u.b.CreateRet(bail_ret);
          }
          SetIP(u, ok_bb);
          break;
        }
        case SsaOp::kGuardAssume: {
          if (tier != JitCompileTier::kTierD) {
            u.b.CreateCall(u.Intrinsic(Intr::assume, {}),
                           {V(prog.Operand(id, 0))});
          }
          break;
        }
        case SsaOp::kCallBc:
        case SsaOp::kCallCold: {
          const SsaExternalCallSpec& spec = prog.call_specs[inst.aux];
          std::vector<llvm::Type*> atys;
          atys.reserve(spec.arg_types.size());
          for (const auto& t : spec.arg_types) atys.push_back(ToLlvmType(u, t));
          llvm::MemoryEffects mem =
              spec.readonly
                  ? HelperMemoryEffects(MR::Ref, MR::NoModRef, MR::NoModRef)
                  : HelperMemoryEffects(MR::ModRef, MR::ModRef, MR::ModRef);
          switch (spec.mem_mode) {
            case 1U:
              mem = llvm::MemoryEffects::none();
              break;
            case 2U:
              mem = HelperMemoryEffects(MR::Ref, MR::Ref);
              break;
            case 3U:
              mem = HelperMemoryEffects(MR::ModRef, MR::Ref, MR::ModRef,
                                        MR::ModRef);
              break;
            case 4U:
              mem = HelperMemoryEffects(MR::ModRef, MR::Ref, MR::ModRef);
              break;
            case 5U:
              mem = HelperMemoryEffects(MR::ModRef, MR::ModRef, MR::ModRef);
              break;
            case 6U:
              mem = HelperMemoryEffects(MR::ModRef, MR::ModRef, MR::ModRef,
                                        MR::ModRef);
              break;
            default:
              break;
          }
          const bool use_bc = inst.op == SsaOp::kCallBc &&
                              HasRuntimeBitcode() &&
                              tier != JitCompileTier::kTierD;
          const std::string_view sym_name =
              (!use_bc && !spec.fallback_name.empty())
                  ? std::string_view(spec.fallback_name)
                  : std::string_view(spec.name);
          std::vector<unsigned> ro_args(spec.readonly_args.begin(),
                                        spec.readonly_args.end());
          const auto& nc_src = !spec.nocapture_args.empty()
                                   ? spec.nocapture_args
                                   : spec.nonnull_args;
          std::vector<unsigned> nc_args(nc_src.begin(), nc_src.end());
          llvm::Type* rty =
              spec.ret_type2.kind != SsaScalarKind::kVoid
                  ? static_cast<llvm::Type*>(
                        llvm::StructType::get(*u.ctx,
                                              {ToLlvmType(u, spec.ret_type),
                                               ToLlvmType(u, spec.ret_type2)},
                                              /*isPacked=*/false))
                  : ToLlvmType(u, spec.ret_type);
          auto* callee = u.DeclareHelper(
              sym_name, rty, atys, mem, ro_args, nc_args, spec.no_sync_no_free,
              (inst.op == SsaOp::kCallCold || !use_bc) && spec.preserve_most);
          std::vector<llvm::Value*> args;
          args.reserve(inst.op_count);
          for (uint32_t k = 0; k < inst.op_count; ++k) {
            args.push_back(V(prog.Operand(id, k)));
          }
          auto* call = u.b.CreateCall(callee, args);
          if (inst.op == SsaOp::kCallCold) {
            call->addFnAttr(llvm::Attribute::Cold);
            call->addFnAttr(llvm::Attribute::NoInline);
            if (!spec.is_bc && callee->isDeclaration()) {
              callee->addFnAttr(llvm::Attribute::Cold);
              callee->addFnAttr(llvm::Attribute::NoInline);
            }
          }
          if (tier != JitCompileTier::kTierD) {
            if (spec.noalias_in_and_out) {
              jit_detail::TagAlias(call, arena_scope_md, in_and_out_md);
            } else if (spec.noalias_outputs && all_out_md != nullptr) {
              jit_detail::TagAlias(call, nullptr, all_out_md);
            } else if (spec.alias_group != 0U) {
              TagMemOp(call, spec.alias_group);
            }
          }
          if (spec.ret_type2.kind != SsaScalarKind::kVoid) {
            llvm::Value* v0 = u.b.CreateExtractValue(call, 0);
            llvm::Value* v1 = u.b.CreateExtractValue(call, 1);
            vals[id] = v0;
            extra_results[id] = {v0, v1};
          } else if (spec.ret_type.kind != SsaScalarKind::kVoid) {
            vals[id] = call;
          }
          break;
        }
        case SsaOp::kCallInternal: {
          llvm::Function* callee = helper_fns[inst.aux];
          std::vector<llvm::Value*> args;
          args.reserve(inst.op_count);
          for (uint32_t k = 0; k < inst.op_count; ++k) {
            args.push_back(V(prog.Operand(id, k)));
          }
          auto* call = u.b.CreateCall(callee, args);
          call->setCallingConv(callee->getCallingConv());
          if ((inst.flags & 1U) != 0U) {
            call->setTailCallKind(llvm::CallInst::TCK_Tail);
          }
          if (callee->getReturnType()->isStructTy()) {
            llvm::Value* v0 = u.b.CreateExtractValue(call, 0);
            llvm::Value* v1 = u.b.CreateExtractValue(call, 1);
            vals[id] = v0;
            extra_results[id] = {v0, v1};
          } else if (!callee->getReturnType()->isVoidTy()) {
            vals[id] = call;
          }
          break;
        }
        case SsaOp::kConstTablePtr:
          vals[id] = const_table_gvs[inst.aux];
          break;
        case SsaOp::kReturn: {
          if (prog.return_type2.kind != SsaScalarKind::kVoid &&
              inst.op_count >= 2U) {
            llvm::Type* sty = fn->getReturnType();
            llvm::Value* s0 = u.b.CreateInsertValue(llvm::PoisonValue::get(sty),
                                                    V(prog.Operand(id, 0)), 0);
            llvm::Value* s1 =
                u.b.CreateInsertValue(s0, V(prog.Operand(id, 1)), 1);
            u.b.CreateRet(s1);
          } else if (inst.op_count == 0U ||
                     prog.return_type.kind == SsaScalarKind::kVoid) {
            u.b.CreateRetVoid();
          } else {
            u.b.CreateRet(V(prog.Operand(id, 0)));
          }
          break;
        }
        case SsaOp::kAllocaScratch:
          break;
      }
    }
    return yielded;
  }

  std::vector<llvm::Value*> EmitSubRegion(
      SsaRegionId rid, LoopBreakTarget* outer_break = nullptr) {
    const SsaRegion& reg = prog.regions[rid];
    std::vector<llvm::Value*> inits;
    inits.reserve(reg.carried_inits.size());
    for (const SsaValueId c : reg.carried_inits) inits.push_back(V(c));

    switch (reg.kind) {
      case SsaRegionKind::kBlock:
        return EmitRegionBody(rid, nullptr, inits, outer_break);

      case SsaRegionKind::kIf: {
        llvm::Value* cond = V(reg.loop_begin);
        auto* pre_bb = u.b.GetInsertBlock();
        const bool has_else = reg.else_region != kInvalidSsaRegion;
        const bool custom_else =
            has_else && prog.regions[reg.else_region].tag != reg.tag + ".else";
        auto* then_bb =
            u.BB(fn, (has_else && !custom_else) ? reg.tag + ".t" : reg.tag);
        auto* else_bb =
            has_else ? u.BB(fn, custom_else ? prog.regions[reg.else_region].tag
                                            : reg.tag + ".e")
                     : nullptr;
        auto* merge_bb = u.BB(fn, has_else ? reg.tag + ".m" : reg.tag + ".d");
        CBr(u, cond, then_bb, else_bb ? else_bb : merge_bb,
            BranchWeightsFor(EffectiveBranchHint(reg)));

        SetIP(u, then_bb);
        const auto then_vals = EmitRegionBody(rid, nullptr, {}, outer_break);
        auto* then_end = u.b.GetInsertBlock();
        const bool then_falls = !HasTerminator(then_end);
        if (then_falls) Br(u, merge_bb);

        std::vector<llvm::Value*> else_vals;
        llvm::BasicBlock* else_end = pre_bb;
        bool else_falls = (else_bb == nullptr);
        if (else_bb != nullptr) {
          SetIP(u, else_bb);
          else_vals = EmitRegionBody(reg.else_region, nullptr, {}, outer_break);
          else_end = u.b.GetInsertBlock();
          else_falls = !HasTerminator(else_end);
          if (else_falls) Br(u, merge_bb);
        }

        SetIP(u, merge_bb);
        if (!then_falls && !else_falls) {
          u.b.CreateUnreachable();
          return {};
        }
        std::vector<llvm::Value*> outs;
        if (!reg.result_types.empty() && (then_falls || else_falls)) {
          outs.reserve(reg.result_types.size());
          for (size_t k = 0; k < reg.result_types.size(); ++k) {
            if (then_falls && else_falls && !then_vals.empty() &&
                !else_vals.empty()) {
              outs.push_back(u.Phi2(ToLlvmType(u, reg.result_types[k]),
                                    then_vals[k], then_end, else_vals[k],
                                    else_end, reg.tag + ".phi"));
            } else if (then_falls && k < then_vals.size()) {
              outs.push_back(then_vals[k]);
            } else if (else_falls && k < else_vals.size()) {
              outs.push_back(else_vals[k]);
            } else {
              outs.push_back(llvm::Constant::getNullValue(
                  ToLlvmType(u, reg.result_types[k])));
            }
          }
        }
        return outs;
      }

      case SsaRegionKind::kLoopVec:
      case SsaRegionKind::kLoopWord64:
      case SsaRegionKind::kLoopTile:
      case SsaRegionKind::kLoopRun: {
        llvm::Value* begin = V(reg.loop_begin);
        llvm::Value* end = V(reg.loop_end);
        const uint64_t step_val =
            reg.kind == SsaRegionKind::kLoopWord64
                ? 64ULL
                : (reg.kind == SsaRegionKind::kLoopTile
                       ? static_cast<uint64_t>(reg.tile_rows)
                       : static_cast<uint64_t>(
                             std::max<uint8_t>(reg.lanes, 1U)));
        llvm::Value* step = u.I64(step_val);
        auto* pre_bb = u.b.GetInsertBlock();
        auto* hdr_bb = u.BB(fn, reg.tag + ".h");
        auto* body_bb = u.BB(fn, reg.tag + ".b");
        auto* exit_bb = u.BB(fn, reg.tag + ".x");

        Br(u, hdr_bb);
        SetIP(u, hdr_bb);
        auto* iv_phi = u.b.CreatePHI(begin->getType(), 2, reg.tag + ".iv");
        iv_phi->addIncoming(begin, pre_bb);
        std::vector<llvm::PHINode*> state_phis;
        state_phis.reserve(inits.size());
        for (size_t k = 0; k < inits.size(); ++k) {
          auto* p = u.b.CreatePHI(inits[k]->getType(), 2, reg.tag + ".st");
          p->addIncoming(inits[k], pre_bb);
          state_phis.push_back(p);
        }

        LoopBreakTarget btarget{exit_bb, {}};
        std::vector<llvm::Value*> exit_vals;
        // Guard: `iv < end`.
        CBr(u, u.Ult(iv_phi, end), body_bb, exit_bb);

        // Prepare exit PHIs (normal exit from header + any kBreakIf exits).
        SetIP(u, exit_bb);
        btarget.exit_phis.reserve(state_phis.size());
        for (size_t k = 0; k < state_phis.size(); ++k) {
          auto* ep =
              u.b.CreatePHI(state_phis[k]->getType(), 2, reg.tag + ".out");
          ep->addIncoming(state_phis[k], hdr_bb);
          btarget.exit_phis.push_back(ep);
          exit_vals.push_back(ep);
        }

        SetIP(u, body_bb);
        std::vector<llvm::Value*> carried_ptrs(state_phis.begin(),
                                               state_phis.end());
        const auto next_vals =
            EmitRegionBody(rid, iv_phi, carried_ptrs, &btarget);
        auto* latch_bb = u.b.GetInsertBlock();
        if (!HasTerminator(latch_bb)) {
          llvm::Value* next_iv = u.b.CreateAdd(iv_phi, step, "", reg.nuw_step,
                                               /*HasNSW=*/false);
          iv_phi->addIncoming(next_iv, latch_bb);
          for (size_t k = 0; k < state_phis.size() && k < next_vals.size();
               ++k) {
            state_phis[k]->addIncoming(next_vals[k], latch_bb);
          }
          auto* br = u.b.CreateBr(hdr_bb);
          const auto [role, const_trips] = ClassifyLoopRole(reg, step_val);
          AttachLoopMetadata(
              u, br, role, reg.disable_vec_unroll || reg.lanes > 1U,
              reg.trip_hint, const_trips, reg.l25_amac_loop, reg.l25_mbuf_loop);
        }
        SetIP(u, exit_bb);
        return exit_vals;
      }

      case SsaRegionKind::kLoopWhile: {
        auto* pre_bb = u.b.GetInsertBlock();
        auto* hdr_bb = u.BB(fn, reg.tag);
        auto* exit_bb = u.BB(fn, reg.tag + ".wx");
        Br(u, hdr_bb);

        SetIP(u, exit_bb);
        LoopBreakTarget btarget{exit_bb, {}};
        std::vector<llvm::Value*> exit_vals;
        btarget.exit_phis.reserve(inits.size());
        for (size_t k = 0; k < inits.size(); ++k) {
          auto* ep = u.b.CreatePHI(inits[k]->getType(), 2, reg.tag + ".wout");
          btarget.exit_phis.push_back(ep);
          exit_vals.push_back(ep);
        }

        SetIP(u, hdr_bb);
        std::vector<llvm::PHINode*> state_phis;
        state_phis.reserve(inits.size());
        for (size_t k = 0; k < inits.size(); ++k) {
          auto* p = u.b.CreatePHI(inits[k]->getType(), 2, reg.tag + ".wst");
          p->addIncoming(inits[k], pre_bb);
          state_phis.push_back(p);
        }
        std::vector<llvm::Value*> carried_ptrs(state_phis.begin(),
                                               state_phis.end());
        const auto next_vals =
            EmitRegionBody(rid, nullptr, carried_ptrs, &btarget);
        auto* latch_bb = u.b.GetInsertBlock();
        if (!HasTerminator(latch_bb)) {
          for (size_t k = 0; k < state_phis.size() && k < next_vals.size();
               ++k) {
            state_phis[k]->addIncoming(next_vals[k], latch_bb);
          }
          auto* br = u.b.CreateBr(hdr_bb);
          AttachLoopMetadata(u, br, reg.loop_role, reg.disable_vec_unroll,
                             reg.trip_hint, /*const_trip_count=*/0U,
                             reg.l25_amac_loop, reg.l25_mbuf_loop);
        }
        SetIP(u, exit_bb);
        return exit_vals;
      }

      case SsaRegionKind::kLoopStateMachine: {
        llvm::Value* begin = V(reg.loop_begin);
        llvm::Value* end = V(reg.loop_end);
        if (reg.pre_lowered_ring) {
          auto* pre_bb = u.b.GetInsertBlock();
          auto* non_empty_bb = u.BB(fn, reg.tag + ".am.go");
          auto* exit_bb = u.BB(fn, reg.tag + ".am.x");
          CBr(u, u.Ult(begin, end), non_empty_bb, exit_bb, u.LikelyWeights());
          SetIP(u, non_empty_bb);
          const auto body_outs = EmitRegionBody(rid, nullptr, inits, nullptr);
          auto* go_end = u.b.GetInsertBlock();
          const bool go_falls = !HasTerminator(go_end);
          if (go_falls) Br(u, exit_bb);
          SetIP(u, exit_bb);
          std::vector<llvm::Value*> exit_vals;
          exit_vals.reserve(inits.size());
          for (size_t k = 0; k < inits.size(); ++k) {
            if (go_falls && k < body_outs.size()) {
              exit_vals.push_back(u.Phi2(inits[k]->getType(), body_outs[k],
                                         go_end, inits[k], pre_bb,
                                         reg.tag + ".am.out"));
            } else {
              exit_vals.push_back(inits[k]);
            }
          }
          return exit_vals;
        }
        // A5-1: 3-phase software-pipelined AMAC loop over `[begin, end)` with
        // `D = ring_size` lookahead between consecutive stages:
        //   0. Guard `begin < end` (zero work on empty ranges).
        //   1. Prologue `[begin, min(begin + L, end))`: guarded stages K-2..0.
        //   2. Branch-free Steady-State `[begin + L, end)`: unconditionally
        //      runs S_{K-1}(t-L), ..., S_1(t-D), S_0(t) with zero per-stage
        //      bounds checks, fully hiding L3/DRAM prefetch latency.
        //   3. Epilogue `[end, end + L)`: guarded stages K-1..1 draining all
        //      remaining in-flight rows.
        const uint64_t K = reg.sub_stages.size();
        const uint64_t D = std::max<uint8_t>(reg.amac_ring_size, 4U);
        const uint64_t L = (K - 1U) * D;

        // Collect parent `kRegionArg` IDs representing loop-carried state so
        // every stage body reads up-to-date carried values.
        std::vector<std::pair<SsaValueId, size_t>> carried_arg_ids;
        for (const SsaInstId iid : reg.insts) {
          const SsaInst& in = prog.insts[iid];
          if (in.op == SsaOp::kRegionArg && in.aux > 0U) {
            carried_arg_ids.emplace_back(iid, static_cast<size_t>(in.aux - 1U));
          }
        }
        auto bind_carried = [&](const std::vector<llvm::Value*>& st) {
          for (const auto& [aid, slot] : carried_arg_ids) {
            if (slot < st.size()) vals[aid] = st[slot];
          }
        };

        auto* pre_bb = u.b.GetInsertBlock();
        auto* non_empty_bb = u.BB(fn, reg.tag + ".am.go");
        auto* exit_bb = u.BB(fn, reg.tag + ".am.x");
        CBr(u, u.Ult(begin, end), non_empty_bb, exit_bb, u.LikelyWeights());

        SetIP(u, non_empty_bb);
        llvm::Value* steady_begin =
            u.b.CreateAdd(begin, u.I64(L), "", /*HasNUW=*/true);
        llvm::Value* pro_end =
            u.Sel(u.Ult(steady_begin, end), steady_begin, end);

        // Helper emitting a counted loop `[l_beg, l_end)` updating `state`.
        auto emit_phase = [&](const std::string& ptag, llvm::Value* l_beg,
                              llvm::Value* l_end,
                              std::vector<llvm::Value*> st_in,
                              bool branchless_steady, uint64_t s_lo,
                              uint64_t s_hi_excl) -> std::vector<llvm::Value*> {
          auto* p_pre = u.b.GetInsertBlock();
          auto* p_hdr = u.BB(fn, ptag + ".h");
          auto* p_body = u.BB(fn, ptag + ".b");
          auto* p_done = u.BB(fn, ptag + ".d");
          Br(u, p_hdr);
          SetIP(u, p_hdr);
          auto* t_phi = u.b.CreatePHI(begin->getType(), 2, ptag + ".t");
          t_phi->addIncoming(l_beg, p_pre);
          std::vector<llvm::PHINode*> st_phis;
          st_phis.reserve(st_in.size());
          for (size_t k = 0; k < st_in.size(); ++k) {
            auto* sp = u.b.CreatePHI(st_in[k]->getType(), 2, ptag + ".st");
            sp->addIncoming(st_in[k], p_pre);
            st_phis.push_back(sp);
          }
          CBr(u, u.Ult(t_phi, l_end), p_body, p_done);

          SetIP(u, p_body);
          std::vector<llvm::Value*> cur(st_phis.begin(), st_phis.end());
          for (uint64_t rev = s_hi_excl; rev > s_lo; --rev) {
            const uint64_t s = rev - 1U;
            const uint64_t delay = s * D;
            llvm::Value* stage_iv = delay == 0U
                                        ? static_cast<llvm::Value*>(t_phi)
                                        : u.Sub(t_phi, u.I64(delay));
            if (branchless_steady) {
              bind_carried(cur);
              const auto out =
                  EmitRegionBody(reg.sub_stages[s], stage_iv, cur, nullptr);
              if (out.size() == cur.size()) cur = out;
            } else {
              llvm::Value* row_ok =
                  delay == 0U ? u.Ult(t_phi, end)
                              : u.And(Uge(u, t_phi, u.Add(begin, u.I64(delay))),
                                      u.Ult(stage_iv, end));
              auto* s_pre = u.b.GetInsertBlock();
              auto* s_run = u.BB(fn, ptag + ".s" + std::to_string(s));
              auto* s_join = u.BB(fn, ptag + ".s" + std::to_string(s) + ".j");
              CBr(u, row_ok, s_run, s_join, u.LikelyWeights());
              SetIP(u, s_run);
              bind_carried(cur);
              const auto out =
                  EmitRegionBody(reg.sub_stages[s], stage_iv, cur, nullptr);
              auto* s_end = u.b.GetInsertBlock();
              if (!HasTerminator(s_end)) Br(u, s_join);
              SetIP(u, s_join);
              if (out.size() == cur.size()) {
                for (size_t k = 0; k < cur.size(); ++k) {
                  cur[k] = u.Phi2(cur[k]->getType(), out[k], s_end, cur[k],
                                  s_pre, ptag + ".sp");
                }
              }
            }
          }
          auto* latch = u.b.GetInsertBlock();
          llvm::Value* next_t =
              u.b.CreateAdd(t_phi, u.I64(1), "", /*HasNUW=*/true);
          t_phi->addIncoming(next_t, latch);
          for (size_t k = 0; k < st_phis.size(); ++k) {
            st_phis[k]->addIncoming(cur[k], latch);
          }
          auto* br = u.b.CreateBr(p_hdr);
          AttachLoopMetadata(u, br, SsaLoopRole::kAmacRing,
                             /*disable_vec_unroll=*/true,
                             branchless_steady ? reg.trip_hint : 0U,
                             /*const_trip_count=*/0U, reg.l25_amac_loop,
                             reg.l25_mbuf_loop);
          SetIP(u, p_done);
          return std::vector<llvm::Value*>(st_phis.begin(), st_phis.end());
        };

        // Check whether stage bodies are heavy (nested loops or >16 ops); if
        // so, emit a single compact guarded AMAC loop over `[begin, end + L)`
        // to avoid 3x code duplication, register spills, and compile bloat.
        bool heavy_stages = false;
        for (const SsaRegionId sr : reg.sub_stages) {
          if (prog.regions[sr].insts.size() > 16U) {
            heavy_stages = true;
            break;
          }
          for (const SsaInstId iid : prog.regions[sr].insts) {
            if (prog.insts[iid].op == SsaOp::kRegion) {
              heavy_stages = true;
              break;
            }
          }
          if (heavy_stages) break;
        }

        llvm::Value* epi_end =
            u.b.CreateAdd(end, u.I64(L), "", /*HasNUW=*/true);
        std::vector<llvm::Value*> st3;
        if (heavy_stages) {
          st3 = emit_phase(reg.tag + ".am", begin, epi_end, inits,
                           /*branchless_steady=*/false, 0U, K);
        } else {
          // Phase 1 (Prologue): stages [0, K-1) over [begin, min(begin+L,
          // end)).
          auto st1 = emit_phase(reg.tag + ".pro", begin, pro_end, inits,
                                /*branchless_steady=*/false, 0U, K - 1U);
          // Phase 2 (Branchless Steady-State): stages [0, K) over [begin+L,
          // end).
          auto st2 =
              emit_phase(reg.tag + ".std", steady_begin, end, std::move(st1),
                         /*branchless_steady=*/true, 0U, K);
          // Phase 3 (Epilogue): stages [1, K) over [end, end+L).
          st3 = emit_phase(reg.tag + ".epi", end, epi_end, std::move(st2),
                           /*branchless_steady=*/false, 1U, K);
        }

        auto* go_end = u.b.GetInsertBlock();
        Br(u, exit_bb);
        SetIP(u, exit_bb);
        std::vector<llvm::Value*> exit_vals;
        exit_vals.reserve(inits.size());
        for (size_t k = 0; k < inits.size(); ++k) {
          exit_vals.push_back(u.Phi2(inits[k]->getType(), st3[k], go_end,
                                     inits[k], pre_bb, reg.tag + ".am.out"));
        }
        return exit_vals;
      }
    }
    return {};
  }

  IrUnit& u;
  const LambSsaProgram& prog;
  JitCompileTier tier;
  llvm::Function* fn{nullptr};
  std::string host_features;
  std::vector<llvm::Value*> vals;
  std::vector<std::vector<llvm::Value*>> extra_results;
  std::unordered_map<uint8_t, jit_detail::AliasTag> alias_tags;
  llvm::MDNode* all_out_md{nullptr};
  llvm::MDNode* arena_scope_md{nullptr};
  llvm::MDNode* in_and_out_md{nullptr};
  const std::vector<llvm::GlobalVariable*>* ext_const_tables{nullptr};
  const std::vector<llvm::Function*>* ext_helpers{nullptr};
  std::vector<llvm::GlobalVariable*> const_table_gvs;
  std::vector<llvm::Function*> helper_fns;
};

}  // namespace

bool EmitLambSsaToLlvm(IrUnit& u, const LambSsaProgram& prog,
                       JitCompileTier tier) {
  return LambSsaEmitter(u, prog, tier).Emit();
}

std::shared_ptr<const jit_detail::CompiledModuleHandle> CompileLambSsaProgram(
    const LambSsaProgram& input_prog, jit_detail::JitCompileTier tier,
    std::string_view dump_tag, const LambSsaOptOptions& opt) {
  LambSsaProgram prog = input_prog;
  LambSsaOptOptions eff_opt = opt;
  if (tier == jit_detail::JitCompileTier::kTierD) {
    // Keep diagnostic Tier D free of lattice/range folding and control-flag
    // specialization (matching jit.cpp's skip of LowerLambScalarForExec on
    // kTierD) so it remains an unoptimized reference oracle.
    eff_opt.enable_lattice_fold = false;
    eff_opt.spec_bits = {};
  }
  if (prog.fn_name.starts_with("tinylamb_scalar_stage") ||
      dump_tag.starts_with("tinylamb_scalar_stage")) {
    eff_opt.allow_stack_scratch = false;
  }
  if (eff_opt.target_vec_lanes_64 <= 1U) {
    if (const auto feats = jit_detail::TryGetHostTargetFeaturesLE()) {
      eff_opt.target_vec_lanes_64 =
          static_cast<uint8_t>(jit_detail::SimdLaneWidth64(
              *feats, jit_detail::PreferJitVectorWidth()));
    }
  }
  const auto opt_res = OptimizeLambSsa(prog, eff_opt);
  if (!opt_res.HasValue()) return nullptr;

  jit_detail::IrUnit u(prog.fn_name);
  if (!EmitLambSsaToLlvm(u, prog, tier)) return nullptr;
  if (prog.prefer_vec_width > 0U) {
    jit_detail::ApplyPreferVectorWidth(*u.mod, tier, prog.prefer_vec_width);
  }
  const auto shape = prog.is_explicit_simd
                         ? jit_detail::JitPipelineShape::kExplicitVec
                         : jit_detail::JitPipelineShape::kScalar;
  auto handle =
      u.Compile(dump_tag.empty() ? std::string_view(prog.fn_name) : dump_tag,
                tier, shape);
  if (handle != nullptr) {
    const auto& st = opt_res.Value();
    jit_detail::JitLambSsaStats ls;
    ls.amac_loops_lowered = st.amac_loops_lowered;
    ls.micro_buffers_inserted = st.micro_buffers_inserted;
    ls.double_range_proven += st.double_range_proven;
    ls.loop_unswitch = st.loop_unswitch;
    ls.dead_regions_removed = st.dead_regions_removed;
    ls.m13_licm_hoisted = st.m13_licm_hoisted;
    jit_detail::RecordLambSsaStats(handle, ls);
  }
  return handle;
}
#endif  // TINYLAMB_HAS_LLVM

bool LambSsaJitEnabled() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  return true;
#else
  return false;
#endif
}

bool LambSsaHasRuntimeBitcode() noexcept {
  return jit_detail::HasRuntimeBitcode();
}

void* CompiledLambSsaModule::Address(std::string_view symbol) const noexcept {
#ifdef TINYLAMB_HAS_LLVM
  if (impl_ == nullptr) return nullptr;
  const auto* h =
      static_cast<const jit_detail::CompiledModuleHandle*>(impl_.get());
  return h->Lookup<void*>(symbol);
#else
  (void)symbol;
  return nullptr;
#endif
}

CompiledLambSsaModule CompileLambSsaModule(const LambSsaProgram& input_prog,
                                           jit_detail::JitCompileTier tier,
                                           std::string_view dump_tag,
                                           const LambSsaOptOptions& opt) {
#ifdef TINYLAMB_HAS_LLVM
  auto handle = CompileLambSsaProgram(input_prog, tier, dump_tag, opt);
  if (handle == nullptr) return {};
  return CompiledLambSsaModule(
      std::static_pointer_cast<const void>(std::move(handle)));
#else
  (void)input_prog;
  (void)tier;
  (void)dump_tag;
  (void)opt;
  return {};
#endif
}

}  // namespace tinylamb
