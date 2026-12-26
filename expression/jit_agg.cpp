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
LFn* CodegenBuilder::OpenGroupAggFn(string_view name, size_t desc_bytes,
                                    const AggStateLayout& layout,
                                    bool has_exact_sum, bool other_writes,
                                    bool prefetches) {
  // gids, count, desc, state_buf. `state_buf` is disjoint read-modify-write
  // storage; input arrays may alias each other (SUM(x) and MIN(x)), so inputs
  // get readonly only.
  LFn* fn = u.CreateFn(u.i64, {u.ptr, u.i64, u.ptr, u.ptr}, name,
                       LFn::ExternalLinkage, {3}, {0, 2}, {}, {0, 2, 3});
  fn->addFnAttr(llvm::Attribute::NoUnwind);
  fn->addFnAttr(llvm::Attribute::WillReturn);
  fn->addParamAttr(1, llvm::Attribute::NoUndef);
  if (desc_bytes > 0) {
    jit_detail::SetParamNonNullAlignDeref(fn, 2, alignof(void*), desc_bytes);
  } else {
    fn->addParamAttr(2, llvm::Attribute::NonNull);
    fn->addParamAttr(2, llvm::Attribute::getWithAlignment(
                            *u.ctx, llvm::Align(alignof(void*))));
  }
  // Callers may pass a std::array<uint8_t, N> in tests, so keep align = 1.
  jit_detail::SetParamNonNullAlignDeref(fn, 3, /*align_bytes=*/1,
                                        layout.record_bytes);
  if (!has_exact_sum) {
    using MR = llvm::ModRefInfo;
    jit_detail::SetFunctionMemoryEffects(
        fn, jit_detail::HelperMemoryEffects(
                MR::ModRef, other_writes ? MR::ModRef : MR::Ref,
                prefetches ? MR::ModRef : MR::NoModRef));
    fn->addFnAttr(llvm::Attribute::NoSync);
    fn->addFnAttr(llvm::Attribute::NoFree);
  }
  u.Entry(fn);
  return fn;
}

Val* CodegenBuilder::EmitDenseKeyUpsertHit(
    unsigned W, LFn* fn, Val* count, Val* offset, Val* dense_gids,
    Val* dense_keys, Val* dense_key_nulls, Val* dense_base, Val* dense_span,
    Val* dense_null_gid, Val* tile_gids) {
  // F1: inline SIMD DenseKey lookup / HT.upsert_hit using portable LLVM
  // masked.gather (lowers to AVX-512/AVX2 vpgatherqd, scalarized on NEON) with
  // early exit on the first out-of-range key or UINT32_MAX miss.
  BB* ok_bb = u.BB(fn, "dk.ok");
  BB* miss_bb = u.BB(fn, "dk.miss");
  BB* done_bb = u.BB(fn, "dk.done");
  Val* null_gid = u.b.CreateTrunc(dense_null_gid, u.i32);
  Val* vec_len = u.And(count, u.I64(~uint64_t{W - 1U}));
  auto require = [&](Val* ok) {
    BB* next = u.BB(fn, "dk.in");
    CBr(u, ok->getType()->isVectorTy() ? u.b.CreateAndReduce(ok) : ok, next,
        miss_bb, u.LikelyWeights());
    SetIP(u, next);
  };
  auto probe = [&](unsigned width, bool nullable, Val* begin, Val* end,
                   const char* tag) {
    auto splat = [&](Val* v) {
      return width > 1U ? u.b.CreateVectorSplat(width, v) : v;
    };
    // Without NULLs the row offset folds into the key pointer.
    Val* keys = nullable ? dense_keys : Gep(u, u.i64, dense_keys, offset);
    EmitLoopRegion(
        width, fn, begin, end, {}, tag,
        [&](Val* j, const auto&) -> vector<Val*> {
          Val* row = nullable ? u.Add(offset, j) : j;
          Val* is_null =
              nullable ? EmitLaneNulls(width, dense_key_nulls, row) : nullptr;
          Val* slot =
              u.Sub(EmitLaneLoad(width, u.i64, keys, row), splat(dense_base));
          Val* in_span = u.Ult(slot, splat(dense_span));
          require(is_null ? u.Or(is_null, in_span) : in_span);
          Val* gid = nullptr;
          if (width == 1U) {
            auto load = [&]() -> Val* {
              return u.LoadAt(u.i32, dense_gids, slot);
            };
            gid = is_null ? u.IfElse(
                                is_null, "dk.n",
                                [&]() -> Val* { return null_gid; }, load)
                          : load();
          } else {
            if (is_null) slot = u.Sel(is_null, LaneC(slot, 0), slot);
            gid = u.b.CreateMaskedGather(
                llvm::FixedVectorType::get(u.i32, width),
                u.b.CreateGEP(u.i32, dense_gids, slot),
                llvm::Align(alignof(uint32_t)),
                is_null ? u.Not(is_null) : splat(BTrue(u)),
                splat(is_null ? null_gid : u.I32(UINT32_MAX)));
          }
          require(u.Ne(gid, LaneC(gid, UINT32_MAX)));
          u.b.CreateAlignedStore(gid, Gep(u, u.i32, tile_gids, j),
                                 llvm::Align(alignof(uint32_t)));
          return {};
        });
  };
  BB* dense_bb = u.BB(fn, "dk.fast");
  BB* null_bb = u.BB(fn, "dk.null");
  CBr(u, u.b.CreateIsNotNull(dense_key_nulls), null_bb, dense_bb,
      u.UnlikelyWeights());
  for (const bool nullable : {false, true}) {
    SetIP(u, nullable ? null_bb : dense_bb);
    probe(W, nullable, u.I64(0), vec_len, nullable ? "dk.nv" : "dk.fv");
    probe(1U, nullable, vec_len, count, nullable ? "dk.nt" : "dk.ft");
    Br(u, ok_bb);
  }
  SetIP(u, ok_bb);
  Br(u, done_bb);
  SetIP(u, miss_bb);
  Br(u, done_bb);
  SetIP(u, done_bb);
  return u.Phi2(u.i1, BTrue(u), ok_bb, BFalse(u), miss_bb);
}

bool CodegenBuilder::EmitGroupedAggSoa(span<const JitGroupAggSpec> specs,
                                       const AggStateLayout& layout,
                                       string_view fn_name, unsigned simd_width,
                                       uint32_t inline_mask,
                                       bool is_dense_key) {
  if (simd_width < 2U || simd_width > 8U || specs.empty() ||
      specs.size() > 32U) {
    return false;
  }
  const unsigned W = simd_width;
  // Compact group-major SoA scratch: each group owns `stride` contiguous i64
  // words, so every aggregate accumulates into its own slot before Phase 3
  // commits to `state_buf` (tile-atomic with zero pre-scan passes). Word
  // `count_word` of a slot is its tile row count. `inline_mask` picks the
  // TwoSum or the K5b window for each lazy SUM(DOUBLE) at compile time.
  using Slot = SoaAggSlot;
  vector<Slot> slots(specs.size());
  size_t stride = 0;
  size_t num_k5b = 0;
  size_t num_inl = 0;
  size_t col_ptrs = 0;
  bool any_nullable = false;
  bool any_dec64 = false;
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& sp = specs[a];
    any_dec64 |= IsDec64SumSpec(sp);
    Slot& s = slots[a];
    s.off = stride;
    if (sp.kind == Agg::kSumDouble) {
      s.count_word = 3;  // l0, l1, l2, count | nnz << 32
      s.inline_sum = sp.lazy_exact_f64 && ((inline_mask >> a) & 1U) != 0U;
      s.window_sum = !s.inline_sum;
      ++(s.inline_sum ? num_inl : num_k5b);
      if (s.window_sum) ++col_ptrs;  // w0
    } else if (sp.kind == Agg::kSumInt64) {
      s.count_word = 2;
    } else if (IsAggExtreme(sp.kind)) {
      s.count_word = 1;
    } else if (ReadsAggValue(sp.kind)) {
      return false;
    }
    stride += s.count_word + 1U;
    if (ReadsAggValue(sp.kind)) ++col_ptrs;
    if (sp.nullable && sp.kind != Agg::kCountStar) {
      any_nullable = true;
      ++col_ptrs;
    }
  }

  LFn* fn =
      OpenGroupAggFn(fn_name, sizeof(JitInt64Kernels::Impl::GroupAggSoaDesc),
                     layout, /*has_exact_sum=*/num_k5b > 0U,
                     /*other_writes=*/true, /*prefetches=*/false);
  Val *arg_gids = fn->getArg(0), *count = fn->getArg(1);
  Val *desc = fn->getArg(2), *state_buf = fn->getArg(3);
  vector<const Val*> in_bases{arg_gids, desc};
  vector<const Val*> scratch_bases;

  BB* bail_bb = u.BB(fn, "soa.bail");
  BB* oom_bb = num_k5b > 0U ? u.BB(fn, "soa.oom") : nullptr;
  auto bail_if = [&](Val* bad, const char* tag) {
    BB* ok = u.BB(fn, tag);
    CBr(u, bad->getType()->isVectorTy() ? u.b.CreateOrReduce(bad) : bad,
        bail_bb, ok, u.UnlikelyWeights());
    SetIP(u, ok);
  };
  bail_if(u.Eq(count, u.I64(0)), "soa.body");

  // Phase 0: Inline F1 SIMD DenseKey HT.upsert_hit when requested.
  Val* offset = u.LoadAt(u.i64, desc, u.I64(2));
  Val* gids = arg_gids;
  if (is_dense_key) {
    gids = u.LoadAt(u.ptr, desc, u.I64(6));
    Val* keys = u.LoadAt(u.ptr, desc, u.I64(7));
    Val* key_nulls = u.LoadAt(u.ptr, desc, u.I64(8));
    in_bases.insert(in_bases.end(), {keys, key_nulls});
    scratch_bases.push_back(gids);
    bail_if(
        u.Not(EmitDenseKeyUpsertHit(W, fn, count, offset, arg_gids, keys,
                                    key_nulls, u.LoadAt(u.i64, desc, u.I64(9)),
                                    u.LoadAt(u.i64, desc, u.I64(10)),
                                    u.LoadAt(u.i64, desc, u.I64(11)), gids)),
        "dk.allhit");
  }

  // Phase 1: vector-zero `soa_buf[0 .. ng * stride)` (no libcall) and seed
  // inline sums from the committed records in the same group loop.
  Val* num_groups = u.LoadAt(u.i64, desc, u.I64(3));
  Val* soa_buf = u.LoadAt(u.ptr, desc, u.I64(4));
  scratch_bases.push_back(soa_buf);
  auto scratch_of = [&](Val* g) {
    return Gep(u, u.i64, soa_buf, u.Mul(g, u.I64(stride)));
  };
  EmitSoaInitLoop(fn, num_groups, soa_buf, state_buf, layout, specs, slots,
                  stride, W);

  // Phase 2: one pass over `gids[0..count)`. A row that leaves the K5b window,
  // loses inline exactness, or is NaN under MIN/MAX bails out before
  // `state_buf` is written.
  AggColumnsIr cols{u, desc, specs, in_bases};
  const bool hoist_col_ptrs = col_ptrs <= 3U;
  // Folding `offset` into the value pointers frees its GPR when no NULL bitmap
  // needs `offset + j`.
  const bool folded_offset = hoist_col_ptrs && !any_nullable;
  vector<Val*> w0(specs.size(), nullptr);
  if (hoist_col_ptrs) {
    cols.Hoist();
    for (size_t a = 0; a < specs.size(); ++a) {
      if (folded_offset && cols.val[a] != nullptr)
        cols.val[a] = Gep(u, u.i64, cols.val[a], offset);
      if (slots[a].window_sum) w0[a] = cols.Elem(5, a, u.i64);
    }
  }
  auto window_base = [&](size_t a) {
    return w0[a] != nullptr ? w0[a] : cols.Elem(5, a, u.i64);
  };
  struct Lanes {
    Val* valid{nullptr};  // nullptr: every lane is non-NULL
    Val* raw{nullptr};
    K5bWindowState k5b{};
    Val* meta{nullptr};
  };
  auto read = [&](size_t a, unsigned width, Val* row) -> Lanes {
    Lanes x;
    const Agg kind = specs[a].kind;
    if (cols.HasNulls(a)) {
      x.valid = u.Not(
          EmitLaneNulls(width, cols.Nulls(a), row, /*maybe_absent=*/true));
    }
    if (!ReadsAggValue(kind)) return x;
    x.raw = EmitLaneLoad(width, u.i64, cols.Values(a), row);
    if (AggStateLayout::IsDoubleExtreme(kind)) {
      Val* f = u.b.CreateBitCast(x.raw, LaneTy(x.raw, u.b.getDoubleTy()));
      Val* nan = u.b.CreateFCmpUNO(f, f);
      bail_if(x.valid ? u.And(x.valid, nan) : nan, "soa.ord");
    } else if (slots[a].window_sum) {
      const K5bWindowState zero = MakeZeroK5bState(u, width);
      x.k5b = EmitK5bWindow3Step(u, width, x.raw,
                                 x.valid ? x.valid : u.Not(zero.seen),
                                 window_base(a), zero);
      bail_if(x.k5b.oow, "soa.win");
      x.meta = u.Or(
          LaneZ(u, x.k5b.seen, x.raw),
          u.Sel(x.k5b.nnz, LaneC(x.raw, uint64_t{1} << 32), LaneC(x.raw, 0)));
    }
    return x;
  };
  auto commit = [&](size_t a, const Lanes& x, unsigned k, Val* group) {
    auto lane = [&](Val* v) {
      return v != nullptr && v->getType()->isVectorTy()
                 ? u.b.CreateExtractElement(v, u.I64(k))
                 : v;
    };
    auto word = [&](size_t w) {
      return Gep(u, u.i64, group, u.I64(slots[a].off + w));
    };
    auto bump = [&](size_t w, Val* delta) {
      Val* p = word(w);
      u.Store(u.Add(u.Load(u.i64, p), delta), p);
    };
    const Agg kind = specs[a].kind;
    if (slots[a].window_sum) {
      bump(0, lane(x.k5b.l0));
      bump(1, lane(x.k5b.l1));
      bump(2, lane(x.k5b.l2));
      bump(3, lane(x.meta));
      return;
    }
    Val *valid = lane(x.valid), *raw = lane(x.raw);
    Val* one = valid ? u.Z64(valid) : u.I64(1);
    if (kind == Agg::kSumInt64) {
      Val* p = word(0);
      const llvm::Align kAlign(alignof(int64_t));
      Val* sum = u.b.CreateAdd(
          u.b.CreateAlignedLoad(u.i128, p, kAlign),
          u.b.CreateSExt(valid ? u.Sel(valid, raw, u.I64(0)) : raw, u.i128));
      u.b.CreateAlignedStore(sum, p, kAlign);
    } else if (IsAggExtreme(kind)) {
      Val* cur = u.Load(u.i64, word(0));
      Val* take = u.Or(u.Eq(u.Load(u.i64, word(1)), u.I64(0)),
                       EmitExtremeBetter(u, kind, raw, cur));
      u.Store(u.Sel(valid ? u.And(valid, take) : take, raw, cur), word(0));
    } else if (slots[a].inline_sum) {
      BB* done = valid ? u.BB(fn, "soa.sum.d") : nullptr;
      if (valid) {
        BB* add = u.BB(fn, "soa.sum");
        CBr(u, valid, add, done, u.LikelyWeights());
        SetIP(u, add);
      }
      const auto [sum, exact] =
          EmitInlineSumStep(u, u.Load(u.i64, word(0)), raw, nullptr);
      bail_if(u.Not(exact), "soa.sum.ok");
      u.Store(sum, word(0));
      bump(3, u.I64(1));
      if (done != nullptr) {
        Br(u, done);
        SetIP(u, done);
      }
      return;
    }
    bump(slots[a].count_word, one);
  };
  // Every batch reads its aggregates for `width` rows and then scatters them
  // lane by lane, so only one batch's vectors are live at a time.
  auto accumulate = [&](unsigned width, Val* begin, Val* end, const char* tag,
                        span<const vector<size_t>> batches) {
    EmitLoopRegion(width, fn, begin, end, {}, tag,
                   [&](Val* j, const auto&) -> vector<Val*> {
                     Val* row = folded_offset ? j : u.Add(offset, j);
                     Val* gid = EmitLaneLoad(width, u.i32, gids, j);
                     Val* only = width == 1U ? scratch_of(u.Z64(gid)) : nullptr;
                     for (const auto& batch : batches) {
                       vector<Lanes> x;
                       for (const size_t a : batch)
                         x.push_back(read(a, width, row));
                       for (unsigned k = 0; k < width; ++k) {
                         Val* group =
                             only ? only
                                  : scratch_of(u.Z64(u.b.CreateExtractElement(
                                        gid, u.I64(k))));
                         for (size_t i = 0; i < batch.size(); ++i)
                           commit(batch[i], x[i], k, group);
                       }
                     }
                     return {};
                   });
  };
  if (hoist_col_ptrs) {
    vector<vector<size_t>> singles;
    for (size_t a = 0; a < specs.size(); ++a) singles.push_back({a});
    Val* vec_end = u.I64(0);
    if (num_inl == 0U && num_k5b > 0U) {
      vector<vector<size_t>> batches;
      auto& all = batches.emplace_back();
      for (size_t a = 0; a < specs.size(); ++a) all.push_back(a);
      vec_end = u.And(count, u.I64(~uint64_t{W - 1U}));
      accumulate(W, u.I64(0), vec_end, "soa.v", batches);
    }
    accumulate(1U, vec_end, count, "soa.s", singles);
  } else {
    // Wide aggregate list: partition into column-pointer chunks (<= 3 ptrs,
    // 1 K5b window per chunk) inside L1-resident tiles over `soa_buf` scratch
    // so every inner loop has hoisted column pointers (0 invariant reloads) and
    // low register pressure while remaining atomic on bailout before Phase 3.
    vector<vector<size_t>> chunks;
    size_t cur_ptrs = 0;
    for (size_t a = 0; a < specs.size(); ++a) {
      const size_t ap = size_t{cols.HasNulls(a)} +
                        size_t{ReadsAggValue(specs[a].kind)} +
                        size_t{slots[a].window_sum};
      if (slots[a].window_sum) {
        chunks.push_back({a});
        cur_ptrs = 3U;
        continue;
      }
      if (chunks.empty() || cur_ptrs + ap > 3U) {
        chunks.emplace_back();
        cur_ptrs = 0;
      }
      chunks.back().push_back(a);
      cur_ptrs += ap;
    }
    constexpr uint32_t kSoaTileRows = 256U;
    EmitTiledLoopRegion(
        fn, u.I64(0), count, kSoaTileRows, {}, "soa.tile",
        [&](Val* t0, Val* t1, Val* tlen, const auto&) -> vector<Val*> {
          for (const auto& chunk : chunks) {
            cols.HoistSubset(chunk);
            std::ranges::fill(w0, nullptr);
            bool chunk_inl = false;
            bool chunk_k5b = false;
            for (const size_t a : chunk) {
              chunk_inl |= slots[a].inline_sum;
              chunk_k5b |= slots[a].window_sum;
              if (slots[a].window_sum) w0[a] = cols.Elem(5, a, u.i64);
            }
            Val* cur = t0;
            if (!chunk_inl && chunk_k5b) {
              Val* ve = u.Add(t0, u.And(tlen, u.I64(~uint64_t{W - 1U})));
              const vector<vector<size_t>> vb = {chunk};
              accumulate(W, t0, ve, "soa.v", vb);
              cur = ve;
            }
            vector<vector<size_t>> sb;
            for (const size_t a : chunk) sb.push_back({a});
            accumulate(1U, cur, t1, "soa.s", sb);
          }
          return {};
        });
  }

  Val* col_scales_ptr = any_dec64 ? u.LoadAt(u.ptr, desc, u.I64(12)) : nullptr;
  if (col_scales_ptr != nullptr) in_bases.push_back(col_scales_ptr);
  Val* w0_per_agg = num_k5b > 0U ? u.LoadAt(u.ptr, desc, u.I64(5)) : nullptr;
  if (w0_per_agg != nullptr) in_bases.push_back(w0_per_agg);

  // Phase 3: commit every touched group's tile deltas to its record.
  EmitSoaCommitLoop(fn, num_groups, soa_buf, state_buf, layout, specs, slots,
                    stride, w0_per_agg, col_scales_ptr, oom_bb);
  Ret(u, count);
  SetIP(u, bail_bb);
  Ret(u, u.I64(0));
  if (oom_bb != nullptr) {
    SetIP(u, oom_bb);
    Ret(u, u.I64(UINT64_MAX));
  }
  TagDisjointMemOps(fn, "tinylamb.group_agg_soa",
                    {{"in", in_bases},
                     {"scr", scratch_bases},
                     {"state", {state_buf}},
                     {"exact", {}}},
                    /*exact_call_group=*/3);
  jit_detail::DisableFnLoopVectorization(*fn);
  return true;
}

bool CodegenBuilder::EmitGroupedAggStage(span<const JitGroupAggSpec> specs,
                                         string_view fn_name,
                                         unsigned simd_width, GroupAggMode mode,
                                         uint32_t soa_inline_mask) {
  const AggStateLayout layout = AggStateLayout::Build(specs);
  if (layout.record_bytes == 0 || layout.fields.size() != specs.size()) {
    return false;
  }
  if (mode == GroupAggMode::kSoa || mode == GroupAggMode::kSoaInl ||
      mode == GroupAggMode::kDenseSoa || mode == GroupAggMode::kDenseSoaInl) {
    const uint32_t eff_mask =
        (mode == GroupAggMode::kSoaInl || mode == GroupAggMode::kDenseSoaInl)
            ? soa_inline_mask
            : 0U;
    const bool is_dense =
        mode == GroupAggMode::kDenseSoa || mode == GroupAggMode::kDenseSoaInl;
    return EmitGroupedAggSoa(specs, layout, fn_name, simd_width, eff_mask,
                             is_dense);
  }
  if (mode == GroupAggMode::kSingle)
    return EmitSingleGroupAgg(specs, layout, fn_name, simd_width);

  // L18: each grouped-agg variant compiles into its own standalone
  // single-function LLVM module on first use; `RunGroupedAggStage` dispatches
  // directly in C++ (and resumes `_single` tails via `_gen`).
  const bool is_entry = mode == GroupAggMode::kEntry;
  const bool weighted = mode == GroupAggMode::kWeighted;
  const bool is_dense_mode = mode == GroupAggMode::kDenseKey;
  const bool bail_exact = !is_dense_mode && specs.size() > 4U;
  const bool has_sum_double = std::ranges::any_of(specs, [&](const auto& s) {
    return s.kind == Agg::kSumDouble && !(bail_exact && s.lazy_exact_f64);
  });
  const bool any_dec64 = std::ranges::any_of(specs, IsDec64SumSpec);
  const bool any_lazy_sum = std::ranges::any_of(specs, [](const auto& s) {
    return s.kind == Agg::kSumDouble && s.lazy_exact_f64;
  });
  size_t col_ptrs = 0;
  for (size_t a = 0; a < specs.size(); ++a) {
    col_ptrs += size_t{specs[a].nullable && specs[a].kind != Agg::kCountStar} +
                size_t{ReadsAggValue(specs[a].kind)};
  }
  const bool uniform_lazy_loop = [&] {
    if (is_dense_mode || weighted || specs.size() <= 4U || specs.size() > 32U ||
        layout.non_empty_offset != 0U || layout.exact_offset != 0U ||
        layout.non_empty_words != 1U || layout.exact_words != 0U ||
        layout.nan_words != 0U || layout.any_tag) {
      return false;
    }
    const uint32_t base_off = layout.fields[0].value_offset;
    const uint32_t n = static_cast<uint32_t>(specs.size());
    for (uint32_t a = 0; a < n; ++a) {
      const auto& s = specs[a];
      const auto& f = layout.fields[a];
      if (s.kind != Agg::kSumDouble || !s.lazy_exact_f64 || s.polymorphic ||
          s.nullable != specs[0].nullable ||
          (!is_entry && s.logical != specs[0].logical) || f.has_tag ||
          f.has_count || f.has_high || f.has_scale || f.has_nan_bit ||
          !f.needs_non_empty_bit || !f.has_exact_bit ||
          f.value_offset != base_off + a * 8U || f.non_empty_bit != a ||
          f.exact_bit != n + a) {
        return false;
      }
    }
    return true;
  }();
  LFn* fn = OpenGroupAggFn(fn_name, is_dense_mode ? 0U : 7U * sizeof(uint64_t),
                           layout, has_sum_double,
                           /*other_writes=*/is_dense_mode,
                           /*prefetches=*/!is_dense_mode);
  Val *gids = fn->getArg(0), *count = fn->getArg(1);
  Val *desc = fn->getArg(2), *state_buf = fn->getArg(3);
  vector<const Val*> in_bases{gids, desc};
  vector<const Val*> miss_bases;
  auto desc_word = [&](Ty* ty, uint64_t w) {
    Val* v = u.LoadAt(ty, desc, u.I64(w));
    if (ty == u.ptr) in_bases.push_back(v);
    return v;
  };
  Val* weights = weighted ? desc_word(u.ptr, 3) : nullptr;
  Val* mapping = is_entry ? nullptr : desc_word(u.ptr, 2);
  Val* col_scales_ptr =
      any_dec64 ? desc_word(u.ptr, is_dense_mode ? 14U : 6U) : nullptr;
  const bool any_fp_extreme = std::ranges::any_of(specs, [](const auto& s) {
    return AggStateLayout::IsDoubleExtreme(s.kind);
  });
  AggColumnsIr cols{u, desc, specs, in_bases};
  const bool hoist_all = col_ptrs < (is_dense_mode ? 3U : 4U);
  const bool tile_split = !hoist_all && !weighted && !is_dense_mode &&
                          !any_lazy_sum && !any_dec64 && !any_fp_extreme;
  Val* uniform_vals_arr = uniform_lazy_loop ? desc_word(u.ptr, 0) : nullptr;
  Val* uniform_nulls_arr =
      (uniform_lazy_loop && specs[0].nullable) ? desc_word(u.ptr, 1) : nullptr;
  if (!tile_split && !is_dense_mode && !uniform_lazy_loop) {
    // `dk.hit` does not dominate `latch` in `is_dense_mode`; defer column loads
    // there. `uniform_lazy_loop` indexes hoisted `vals_arr`/`nulls_arr` inside
    // a rolled `a`-loop instead of keeping `2*N` column pointers live.
    cols.Hoist();
  }
  // kDenseKey descriptor words 6..9: keys, key NULLs, base, span. Only
  // `key_nulls` (checked in `row.m`) dominates `latch`; keep keys/base/span
  // loaded inside the conditional `dk.k.f` block.
  array<Val*, 4> dense_word{};
  auto dense_key_word = [&](size_t i) {
    return dense_word[i] ? dense_word[i]
                         : desc_word(i < 2U ? u.ptr : u.i64, 6U + i);
  };
  if (is_dense_mode) {
    dense_word[1] = dense_key_word(1);
  }
  Val* offset = desc_word(u.i64, 4);
  Val* flags = is_dense_mode ? nullptr : desc_word(u.i64, 5);
  Val* packed_runs =
      weighted ? u.Ne(u.And(flags, u.I64(1)), u.I64(0)) : nullptr;
  Val* is_single = (is_entry || is_dense_mode) ? static_cast<Val*>(BFalse(u))
                                               : u.b.CreateIsNull(gids);
  Val* identity_rows =
      is_entry ? static_cast<Val*>(BTrue(u)) : u.b.CreateIsNull(mapping);
  Val* can_pf =
      is_dense_mode || weighted
          ? nullptr
          : u.And(u.Not(is_single), u.Ne(u.And(flags, u.I64(2)), u.I64(0)));
  auto record_of = [&](Val* gid) {
    return AggRecordIr{
        u, layout,
        Gep(u, u.i8, state_buf, u.Mul(gid, u.I64(layout.record_bytes)))};
  };

  if (tile_split) {
    // Wide non-fallible aggregate list: split into <= 3 column-pointer chunks
    // inside L1-resident tiles over `gids[]` after verifying tile-level count
    // headroom (zero invariant reloads inside inner loops, low GPR pressure).
    vector<vector<size_t>> chunks;
    size_t cur_ptrs = 0;
    for (size_t a = 0; a < specs.size(); ++a) {
      const size_t ap =
          size_t{cols.HasNulls(a)} + size_t{ReadsAggValue(specs[a].kind)};
      if (chunks.empty() || cur_ptrs + ap > 3U) {
        chunks.emplace_back();
        cur_ptrs = 0;
      }
      chunks.back().push_back(a);
      cur_ptrs += ap;
    }
    const bool any_has_cnt = std::ranges::any_of(
        layout.fields, [](const auto& f) { return f.has_count; });
    auto load_row_gid = [&](Val* idx) {
      return u.IfElse(
          is_single, "gid", [&]() -> Val* { return u.I64(0); },
          [&] { return u.Z64(u.LoadAt(u.i32, gids, idx)); });
    };
    auto load_phys = [&](Val* logical) {
      return u.IfElse(
          identity_rows, "row", [&] { return logical; },
          [&] { return PhysicalRow(mapping, logical); });
    };
    constexpr uint32_t kGaTileRows = 256U;
    EmitTiledLoopRegion(
        fn, u.I64(0), count, kGaTileRows, {}, "ga.tile",
        [&](Val* t0, Val* t1, Val* tlen, const auto&) -> vector<Val*> {
          if (any_has_cnt) {
            Val* max_ok = u.Sub(u.I64(U64(kI64Max)), tlen);
            const auto chk = EmitLoopRegion<1U>(
                fn, t0, t1, {BFalse(u)}, "ga.chk",
                [&](Val* idx, const auto& st) -> vector<Val*> {
                  const AggRecordIr rec = record_of(load_row_gid(idx));
                  Val* bad = st[0];
                  for (size_t a = 0; a < specs.size(); ++a) {
                    if (layout.fields[a].has_count) {
                      bad = u.Or(
                          bad, u.Sgt(rec.Load64(layout.fields[a].count_offset),
                                     max_ok));
                    }
                  }
                  return {bad};
                });
            BB* rej = u.BB(fn, "ga.tile.rej");
            BB* ok = u.BB(fn, "ga.tile.ok");
            CBr(u, chk[0], rej, ok, u.UnlikelyWeights());
            SetIP(u, rej);
            Ret(u, t0);
            SetIP(u, ok);
          }
          for (const auto& chunk : chunks) {
            cols.HoistSubset(chunk);
            EmitLoopRegion<1U>(
                fn, t0, t1, {}, "ga.ck",
                [&](Val* idx, const auto&) -> vector<Val*> {
                  Val* logical = u.Add(idx, offset);
                  Val* physical = load_phys(logical);
                  const AggRecordIr rec = record_of(load_row_gid(idx));
                  for (const size_t a : chunk) {
                    const auto& spec = specs[a];
                    const auto& f = layout.fields[a];
                    Val* r = spec.logical ? logical : physical;
                    Val* valid = cols.HasNulls(a)
                                     ? u.Not(IsNull(cols.Nulls(a), r))
                                     : static_cast<Val*>(BTrue(u));
                    Val* cnt = nullptr;
                    if (f.has_count) {
                      cnt = rec.Load64(f.count_offset);
                      u.Store(u.Add(cnt, u.Z64(valid)), rec.At(f.count_offset));
                    }
                    if (!ReadsAggValue(spec.kind)) continue;
                    Val* raw = u.LoadAt(u.i64, cols.Values(a), r);
                    if (spec.kind == Agg::kSumDouble) {
                      EmitExactAdd(u, fn, u.Load(u.ptr, rec.At(f.value_offset)),
                                   raw, valid);
                      rec.MarkNonEmpty(f, valid);
                      continue;
                    }
                    Val* tag = rec.Tag(f);
                    Val* first = rec.Empty(f, tag, cnt);
                    if (spec.kind == Agg::kSumInt64) {
                      Val* prior = rec.Load128(f);
                      Val* delta = u.b.CreateSExt(raw, u.i128);
                      rec.Store128(
                          f, u.Sel(valid,
                                   u.b.CreateAdd(
                                       u.Sel(first,
                                             llvm::ConstantInt::get(u.i128, 0),
                                             prior),
                                       delta),
                                   prior));
                    } else if (IsAggExtreme(spec.kind)) {
                      Val* old = rec.Load64(f.value_offset);
                      u.Store(u.Sel(u.b.CreateLogicalAnd(
                                        valid, u.b.CreateLogicalOr(
                                                   first, EmitExtremeBetter(
                                                              u, spec.kind, raw,
                                                              old))),
                                    raw, old),
                              rec.At(f.value_offset));
                    }
                    rec.MarkSeen(f, spec.meta_kind_byte, tag, first, valid);
                  }
                  return {};
                });
          }
          return {};
        });
    Ret(u, count);
    TagDisjointMemOps(fn, "tinylamb.group_agg",
                      {{"in", in_bases}, {"state", {state_buf}}},
                      /*exact_call_group=*/1);
    return true;
  }

  // Loop over logical rows; weighted runs advance by their weight.
  BB* pre = u.b.GetInsertBlock();
  BB* loop = u.BB(fn, weighted ? "loop.w" : "loop");
  BB* body = u.BB(fn, "body");
  BB* store = uniform_lazy_loop ? nullptr : u.BB(fn, "commit");
  BB* error = u.BB(fn, "reject");
  BB* done = u.BB(fn, "done");
  BB* latch = u.BB(fn, "latch");
  Br(u, loop);
  SetIP(u, loop);
  auto* i = u.b.CreatePHI(u.i64, 2, "logical_row");
  i->addIncoming(u.I64(0), pre);
  CBr(u, u.Ult(i, count), body, done);
  SetIP(u, body);
  Val* logical = u.Add(i, offset);
  Val* physical = u.IfElse(
      identity_rows, "row", [&] { return logical; },
      [&] { return PhysicalRow(mapping, logical); });
  Val* weight = u.I64(1);
  Val* step = u.I64(1);
  Val* failed = BFalse(u);
  if (weighted) {
    weight = u.Z64(u.LoadAt(u.i32, weights, i));
    step = u.Sel(packed_runs, u.I64(1), weight);
    failed = u.Or(u.Eq(weight, u.I64(0)), u.Ult(u.Sub(count, i), step));
  }
  Val* gid = nullptr;
  if (is_dense_mode) {
    // 1-pass K2 DenseArray lookup (`gids` arg 0 holds `dense_gids`;
    // `dense_span` is already clamped at `INT64_MAX` in RunGroupedAggStage so a
    // single unsigned `sub + ult` is exact for all `int64_t` keys). L11
    // `miss_*` fields are loaded strictly inside the cold `dk.miss*` BBs.
    BB* dk_miss = u.BB(fn, "dk.miss");
    BB* dk_mchk = u.BB(fn, "dk.mchk");
    BB* dk_mst = u.BB(fn, "dk.mst");
    BB* dk_hit = u.BB(fn, "dk.hit");
    Val* key_nulls = dense_key_word(1);
    Val* key_is_null = u.IfElse(
        u.b.CreateIsNull(key_nulls), "dk.nn",
        [&]() -> Val* { return BFalse(u); },
        [&]() -> Val* { return IsNull(key_nulls, physical); });
    gid = u.IfElse(
        key_is_null, "dk.k",
        [&]() -> Val* { return u.LoadAt(u.i64, desc, u.I64(10)); },
        [&]() -> Val* {
          Val* slot = u.Sub(u.LoadAt(u.i64, dense_key_word(0), physical),
                            dense_key_word(2));
          BB* in = u.BB(fn, "dk.in");
          CBr(u, u.Ult(slot, dense_key_word(3)), in, dk_miss,
              u.LikelyWeights());
          SetIP(u, in);
          return u.Z64(u.LoadAt(u.i32, gids, slot));
        });
    CBr(u, u.Eq(gid, u.I64(UINT32_MAX)), dk_miss, dk_hit, u.UnlikelyWeights());
    SetIP(u, dk_miss);
    Val* miss_cap = u.LoadAt(u.i64, desc, u.I64(13));
    CBr(u, u.And(u.Ule(i, u.I64(UINT16_MAX)), u.Ne(miss_cap, u.I64(0))),
        dk_mchk, error, u.LikelyWeights());
    SetIP(u, dk_mchk);
    Val* miss_count = u.LoadAt(u.ptr, desc, u.I64(12));
    Val* misses = u.Z64(u.Load(u.i32, miss_count));
    CBr(u, u.Ult(misses, miss_cap), dk_mst, error, u.LikelyWeights());
    SetIP(u, dk_mst);
    Val* miss_rows = u.LoadAt(u.ptr, desc, u.I64(11));
    miss_bases = {miss_count, miss_rows};
    u.Store(u.b.CreateTrunc(i, u.i16), Gep(u, u.i16, miss_rows, misses));
    u.Store(u.b.CreateTrunc(u.Add(misses, u.I64(1)), u.i32), miss_count);
    Br(u, latch);
    SetIP(u, dk_hit);
  } else {
    gid = u.IfElse(
        is_single, "gid", [&]() -> Val* { return u.I64(0); },
        [&] { return u.Z64(u.LoadAt(u.i32, gids, i)); });
  }
  const AggRecordIr rec = record_of(gid);
  if (can_pf != nullptr) {
    // Software-prefetch the upcoming group's packed record ahead of `gids` only
    // when `state_bytes > L2`, `gids != nullptr`, and `i + dist < count` (never
    // on weighted runs or L2-resident tables).
    Val* dist = u.I64(8);
    BB* pf_bb = u.BB(fn, "ga.pf");
    BB* pf_cont = u.BB(fn, "ga.pf.cont");
    CBr(u, u.And(can_pf, u.Ult(dist, u.Sub(count, i))), pf_bb, pf_cont);
    SetIP(u, pf_bb);
    const AggRecordIr ahead =
        record_of(u.Z64(u.LoadAt(u.i32, gids, u.Add(i, dist))));
    auto prefetch = [&](Val* p) {
      u.b.CreateCall(u.Intrinsic(Intr::prefetch, {u.ptr}),
                     {p, u.I32(1), u.I32(3), u.I32(1)});
    };
    prefetch(ahead.rec);
    if (layout.record_bytes > 64) prefetch(ahead.At(layout.record_bytes - 1));
    Br(u, pf_cont);
    SetIP(u, pf_cont);
  }

  if (uniform_lazy_loop) {
    // Wide uniform lazy-exact SUM(DOUBLE) list (`5..32` specs): keep only
    // `vals_arr` and `nulls_arr` live and roll Phase 1 (atomic validate/bail)
    // and Phase 2 (commit) over `a = 0..N` instead of keeping `2*N` column
    // pointers and `N` valid flags in GPRs.
    const uint64_t n = specs.size();
    const uint32_t base_off = layout.fields[0].value_offset;
    Val* row = (is_entry || specs[0].logical) ? logical : physical;
    Val* hdr = rec.Load64(0);
    Val* sum_base = rec.At(base_off);
    const auto p1 = EmitLoopRegion<1U>(
        fn, u.I64(0), u.I64(n), {u.I64(0)}, "ga.ul.p1",
        [&](Val* a, llvm::ArrayRef<llvm::PHINode*> st) -> vector<Val*> {
          Val* mask = st[0];
          Val* valid = BTrue(u);
          if (uniform_nulls_arr != nullptr) {
            Val* np = u.LoadAt(u.ptr, uniform_nulls_arr, a);
            in_bases.push_back(np);
            valid = u.Not(IsNull(np, row));
          }
          Val* next_mask = u.IfElse(
              valid, "ga.ul.v",
              [&]() -> Val* {
                Val* is_exact = u.Ne(
                    u.And(u.LShr(hdr, u.Add(a, u.I64(n))), u.I64(1)), u.I64(0));
                BB* chk_bb = u.BB(fn, "ga.ul.chk");
                CBr(u, is_exact, error, chk_bb, u.UnlikelyWeights());
                SetIP(u, chk_bb);
                Val* vp = u.LoadAt(u.ptr, uniform_vals_arr, a);
                in_bases.push_back(vp);
                Val* raw = u.LoadAt(u.i64, vp, row);
                Val* is_empty = u.Eq(u.And(u.LShr(hdr, a), u.I64(1)), u.I64(0));
                BB* emp_bb = u.BB(fn, "ga.ul.emp");
                BB* add_bb = u.BB(fn, "ga.ul.add");
                BB* ok_bb = u.BB(fn, "ga.ul.ok");
                CBr(u, is_empty, emp_bb, add_bb);
                SetIP(u, emp_bb);
                CBr(u, EmitIsFiniteBits(u, raw), ok_bb, error,
                    u.LikelyWeights());
                SetIP(u, add_bb);
                Val* prior = u.LoadAt(u.i64, sum_base, a);
                const auto [cand, exact] =
                    EmitInlineSumStep(u, prior, raw, nullptr);
                (void)cand;
                CBr(u, exact, ok_bb, error, u.LikelyWeights());
                SetIP(u, ok_bb);
                return u.Or(mask, u.b.CreateShl(u.I64(1), a));
              },
              [&]() -> Val* { return mask; });
          return {next_mask};
        },
        /*nuw_step=*/true, /*disable_vec_unroll=*/true);
    Val* valid_mask = p1[0];
    BB* p2_bb = u.BB(fn, "ga.ul.p2e");
    CBr(u, u.Ne(valid_mask, u.I64(0)), p2_bb, latch);
    SetIP(u, p2_bb);
    Ty* f64 = u.b.getDoubleTy();
    EmitLoopRegion<1U>(
        fn, u.I64(0), u.I64(n), {}, "ga.ul.p2",
        [&](Val* a, llvm::ArrayRef<llvm::PHINode*>) -> vector<Val*> {
          Val* active = u.Ne(u.And(u.LShr(valid_mask, a), u.I64(1)), u.I64(0));
          BB* st_bb = u.BB(fn, "ga.ul.st");
          BB* sk_bb = u.BB(fn, "ga.ul.sk");
          CBr(u, active, st_bb, sk_bb);
          SetIP(u, st_bb);
          Val* vp = u.LoadAt(u.ptr, uniform_vals_arr, a);
          in_bases.push_back(vp);
          Val* raw = u.LoadAt(u.i64, vp, row);
          Val* prior = u.LoadAt(u.i64, sum_base, a);
          Val* is_empty = u.Eq(u.And(u.LShr(hdr, a), u.I64(1)), u.I64(0));
          Val* sum_f = u.b.CreateFAdd(u.b.CreateBitCast(prior, f64),
                                      u.b.CreateBitCast(raw, f64));
          Val* bits = u.Sel(is_empty, raw, u.b.CreateBitCast(sum_f, u.i64));
          u.StoreAt(u.i64, bits, sum_base, a);
          Br(u, sk_bb);
          SetIP(u, sk_bb);
          return {};
        },
        /*nuw_step=*/true, /*disable_vec_unroll=*/true);
    // Offset backward from `sum_base` so `rec.rec` is not kept live alongside
    // it across both inner loops.
    u.Store(
        u.Or(hdr, valid_mask),
        Gep(u, u.i8, sum_base, u.I64(U64(-static_cast<int64_t>(base_off)))));
    Br(u, latch);
  } else {
    // Phase 1 validates every fallible transition while keeping one `i1` live,
    // so Phase 2 can update each field in place: a rejected row changes no
    // state.
    auto row_of = [&](size_t a) {
      return specs[a].logical ? logical : physical;
    };
    auto valid_of = [&](size_t a) -> Val* {
      return cols.HasNulls(a) ? u.Not(IsNull(cols.Nulls(a), row_of(a)))
                              : static_cast<Val*>(BTrue(u));
    };
    auto raw_of = [&](size_t a) {
      return u.LoadAt(u.i64, cols.Values(a), row_of(a));
    };
    Val* zero128 = any_dec64 ? llvm::ConstantInt::get(u.i128, 0) : nullptr;
    Val* num_bound128 =
        any_dec64
            ? llvm::ConstantInt::get(
                  u.i128,
                  llvm::APInt(
                      128,
                      {static_cast<uint64_t>(kNumericUnscaledBound128),
                       static_cast<uint64_t>(kNumericUnscaledBound128 >> 64)}))
            : nullptr;
    vector<Val*> inline_sum(specs.size(), nullptr);
    vector<Val*> phase1_valid(specs.size(), nullptr);
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      // Never scale an exact sum.
      if (weighted && spec.kind == Agg::kSumDouble)
        failed = u.Or(failed, u.Ne(weight, u.I64(1)));
      const bool fp_extreme = AggStateLayout::IsDoubleExtreme(spec.kind);
      const bool lazy_sum = spec.kind == Agg::kSumDouble && spec.lazy_exact_f64;
      const bool is_dec64 = IsDec64SumSpec(spec);
      if (!f.has_count && !fp_extreme && !lazy_sum && !is_dec64) continue;
      Val* valid = valid_of(a);
      phase1_valid[a] = valid;
      Val* cnt = nullptr;
      if (f.has_count) {
        cnt = rec.Load64(f.count_offset);
        failed =
            u.Or(failed,
                 u.And(valid, u.Sgt(cnt, u.Sub(u.I64(U64(kI64Max)), weight))));
      }
      if (is_dec64) {
        Val* tag = rec.Tag(f);
        Val* is_empty = rec.Empty(f, tag, cnt);
        Val* is_d64 = rec.TagIs(tag, kAggKindDec64);
        Val* in_sc = u.LoadAt(u.i8, col_scales_ptr, u.I64(a));
        Val* rec_sc = u.Load(u.i8, rec.At(f.scale_offset));
        Val* sc_ok = u.Or(is_empty, u.And(is_d64, u.Eq(rec_sc, in_sc)));
        Val* prior = u.Sel(is_empty, zero128, rec.Load128(f));
        Val* delta = u.b.CreateSExt(raw_of(a), u.i128);
        if (weighted)
          delta = u.b.CreateMul(delta, u.b.CreateZExt(weight, u.i128));
        auto* sadd = u.b.CreateCall(
            u.Intrinsic(Intr::sadd_with_overflow, {u.i128}), {prior, delta});
        Val* next = u.b.CreateExtractValue(sadd, 0);
        Val* ovf = u.b.CreateExtractValue(sadd, 1);
        Val* mag =
            u.b.CreateCall(u.Intrinsic(Intr::abs, {u.i128}), {next, BFalse(u)});
        Val* ok = u.And(
            sc_ok, u.And(u.Not(ovf), u.b.CreateICmpULT(mag, num_bound128)));
        failed = u.Or(failed, u.And(valid, u.Not(ok)));
      } else if (fp_extreme) {
        Val* v = u.b.CreateBitCast(raw_of(a), u.b.getDoubleTy());
        failed = u.Or(failed,
                      u.b.CreateLogicalAnd(
                          valid, u.b.CreateLogicalOr(rec.SawNan(f, rec.Tag(f)),
                                                     u.b.CreateFCmpUNO(v, v))));
      } else if (lazy_sum) {
        Val* tag = rec.Tag(f);
        Val* is_exact = rec.IsExact(f, tag);
        Val* is_empty = rec.Empty(f, tag, cnt);
        if (bail_exact) {
          // Wide aggregate lists (>4): bail to caller's exact path if a group
          // was already promoted to `ExactF64Sum`, keeping
          // `TinylambExactAddBits` calls out of the hot loop so `inline_sum[]`
          // stay in XMM registers.
          failed = u.Or(failed, u.And(valid, is_exact));
        }
        BB* cur_bb = u.b.GetInsertBlock();
        BB* check_bb = u.BB(fn, "twosum.p1");
        BB* merge_bb = u.BB(fn, "twosum.p1m");
        CBr(u, u.And(valid, u.Not(is_exact)), check_bb, merge_bb);
        SetIP(u, check_bb);
        const auto [cand, exact] = EmitInlineSumStep(
            u, rec.Load64(f.value_offset), raw_of(a), is_empty);
        // Carried as `double` (XMM register) into Phase 2, which stores it
        // without reloading or re-adding.
        Val* cand_f = u.b.CreateBitCast(cand, u.b.getDoubleTy());
        Val* bad = u.Or(failed, u.Not(exact));
        Br(u, merge_bb);
        SetIP(u, merge_bb);
        failed = u.Phi2(u.i1, failed, cur_bb, bad, check_bb);
        inline_sum[a] =
            u.Phi2(cand_f->getType(), llvm::PoisonValue::get(cand_f->getType()),
                   cur_bb, cand_f, check_bb);
      }
    }
    CBr(u, failed, error, store, u.UnlikelyWeights());

    SetIP(u, store);
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      Val* valid = phase1_valid[a] != nullptr ? phase1_valid[a] : valid_of(a);
      Val* cnt = nullptr;
      if (f.has_count) {
        cnt = rec.Load64(f.count_offset);
        u.Store(u.Add(cnt, u.Sel(valid, weight, u.I64(0))),
                rec.At(f.count_offset));
      }
      if (!ReadsAggValue(spec.kind)) continue;
      // `ExactF64Sum*` loads as ptr (never via i64 + inttoptr) to keep pointer
      // provenance intact.
      auto exact_add = [&](Val* cond) {
        EmitExactAdd(u, fn, u.Load(u.ptr, rec.At(f.value_offset)), raw_of(a),
                     cond);
      };
      if (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64) {
        exact_add(valid);
        rec.MarkNonEmpty(f, valid);
        continue;
      }
      if (spec.kind == Agg::kSumDouble) {
        BB* inline_bb = u.BB(fn, "lazy.inline");
        BB* done_bb = u.BB(fn, "lazy.done");
        if (bail_exact) {
          CBr(u, valid, inline_bb, done_bb);
          SetIP(u, inline_bb);
          rec.StoreInlineSum(f, inline_sum[a]);
          Br(u, done_bb);
          SetIP(u, done_bb);
          continue;
        }
        BB* valid_bb = u.BB(fn, "lazy.valid");
        BB* exact_bb = u.BB(fn, "lazy.exact");
        Val* is_exact = rec.IsExact(f, rec.Tag(f));
        CBr(u, valid, valid_bb, done_bb);
        SetIP(u, valid_bb);
        CBr(u, is_exact, exact_bb, inline_bb, u.UnlikelyWeights());
        SetIP(u, inline_bb);
        rec.StoreInlineSum(f, inline_sum[a]);
        Br(u, done_bb);
        SetIP(u, exact_bb);
        exact_add(BTrue(u));
        Br(u, done_bb);
        SetIP(u, done_bb);
        continue;
      }
      Val* raw = raw_of(a);
      Val* tag = rec.Tag(f);
      Val* first = rec.Empty(f, tag, cnt);
      if (spec.kind == Agg::kSumInt64) {
        // The checked count bounds the magnitude by INT64_MAX * 2^63. Preserve
        // both words across batches, including weighted updates.
        Val* prior = rec.Load128(f);
        Val* delta = u.b.CreateSExt(raw, u.i128);
        if (weighted)
          delta = u.b.CreateMul(delta, u.b.CreateZExt(weight, u.i128));
        rec.Store128(
            f, u.Sel(valid,
                     u.b.CreateAdd(
                         u.Sel(first, llvm::ConstantInt::get(u.i128, 0), prior),
                         delta),
                     prior));
        if (IsDec64SumSpec(spec)) {
          Val* in_sc = u.LoadAt(u.i8, col_scales_ptr, u.I64(a));
          u.Store(u.Sel(u.And(valid, first), in_sc,
                        u.Load(u.i8, rec.At(f.scale_offset))),
                  rec.At(f.scale_offset));
        }
      } else if (IsAggExtreme(spec.kind)) {
        Val* old = rec.Load64(f.value_offset);
        u.Store(u.Sel(u.b.CreateLogicalAnd(
                          valid, u.b.CreateLogicalOr(
                                     first, EmitExtremeBetter(u, spec.kind, raw,
                                                              old))),
                      raw, old),
                rec.At(f.value_offset));
      } else {
        return false;
      }
      rec.MarkSeen(f, spec.meta_kind_byte, tag, first, valid);
    }
    Br(u, latch);
  }
  SetIP(u, latch);
  i->addIncoming(u.Add(i, step), latch);
  Br(u, loop);
  SetIP(u, error);
  Ret(u, i);
  SetIP(u, done);
  Ret(u, count);
  TagDisjointMemOps(
      fn, "tinylamb.group_agg",
      {{"in", in_bases}, {"state", {state_buf}}, {"miss", miss_bases}},
      /*exact_call_group=*/1);
  return true;
}

// L9/L6/K5a single-group stage (gids == nullptr, unit weight): accumulators
// live in SSA PHIs (one load at entry, one store at exit) over tiles of at most
// 1024 rows. Returns the first uncommitted row; 0 sends the caller to `_gen`.
bool CodegenBuilder::EmitSingleGroupAgg(span<const JitGroupAggSpec> specs,
                                        const AggStateLayout& layout,
                                        string_view fn_name,
                                        unsigned simd_width) {
  constexpr uint32_t kTileRows = 1024;
  const bool has_sum_double = std::ranges::any_of(
      specs, [](const auto& s) { return s.kind == Agg::kSumDouble; });
  LFn* fn = OpenGroupAggFn(fn_name, 7U * sizeof(uint64_t), layout,
                           has_sum_double, /*other_writes=*/false,
                           /*prefetches=*/false);
  Val *count = fn->getArg(1), *desc = fn->getArg(2), *state_buf = fn->getArg(3);
  vector<const Val*> in_bases{fn->getArg(0), desc};
  AggColumnsIr cols{u, desc, specs, in_bases};
  cols.Hoist();
  Val* offset = u.LoadAt(u.i64, desc, u.I64(4));
  const AggRecordIr rec{u, layout, state_buf};
  BB* fallback = u.BB(fn, "single.fallback");
  auto finish = [&] {
    SetIP(u, fallback);
    Ret(u, u.I64(0));
    TagDisjointMemOps(fn, "tinylamb.group_agg",
                      {{"in", in_bases}, {"state", {state_buf}}},
                      /*exact_call_group=*/1);
    jit_detail::DisableFnLoopVectorization(*fn);
    return true;
  };

  struct Prior {
    Val *count{}, *tag{}, *empty{}, *is_exact{}, *value{};
  };
  vector<Prior> prior(specs.size());
  Val* eligible = BTrue(u);
  Val* any_exact = BFalse(u);
  Val* can_reject = BFalse(u);
  size_t non_count_star = 0;
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const auto& f = layout.fields[a];
    Prior& p = prior[a];
    p.count = u.I64(0);
    if (f.has_count) {
      p.count = rec.Load64(f.count_offset);
      eligible = u.And(
          eligible, u.And(u.b.CreateICmpSGE(p.count, u.I64(0)),
                          u.Ule(count, u.Sub(u.I64(U64(kI64Max)), p.count))));
    }
    if (spec.kind == Agg::kCountStar) continue;
    ++non_count_star;
    if (spec.kind == Agg::kCountExpr) continue;
    p.tag = rec.Tag(f);
    p.empty = rec.Empty(f, p.tag, p.count);
    if (spec.kind == Agg::kSumDouble) {
      p.is_exact = spec.lazy_exact_f64 ? rec.IsExact(f, p.tag)
                                       : static_cast<Val*>(BTrue(u));
      any_exact = u.Or(any_exact, p.is_exact);
      can_reject = u.Or(can_reject, u.Not(p.is_exact));
    } else if (spec.kind == Agg::kSumInt64) {
      p.value =
          u.Sel(p.empty, llvm::ConstantInt::get(u.i128, 0), rec.Load128(f));
    } else {
      p.value = rec.Load64(f.value_offset);
    }
    if (AggStateLayout::IsDoubleExtreme(spec.kind)) {
      can_reject = BTrue(u);
      eligible = u.And(eligible, u.Not(rec.SawNan(f, p.tag)));
    }
  }
  // Never mutate an in-place ExactF64Sum* alongside a fallible aggregate in the
  // same uncheckpointed tile.
  eligible = u.And(eligible, u.Not(u.And(any_exact, can_reject)));
  BB* entry = u.BB(fn, "single.entry");
  // A lone SUM(DOUBLE) vectorizes over identity rows of a promoted sum.
  const bool window_sum =
      simd_width >= 2U && specs.size() == 1 && specs[0].kind == Agg::kSumDouble;
  if (window_sum) {
    eligible = u.And(eligible, prior[0].is_exact);
  }
  CBr(u, eligible, entry, fallback, u.LikelyWeights());
  SetIP(u, entry);
  if (window_sum) {
    // K5b: accumulate in 3 <W x i64> limb registers per tile and flush once via
    // ExactF64Sum::TryAddWindow3. A tile with an out-of-window value is left to
    // the caller, resuming at its first row.
    const unsigned W = simd_width;
    const auto& f = layout.fields[0];
    Val* dst = u.Load(u.ptr, rec.At(f.value_offset));
    Val* w0 = u.I64(31);
    BB* oom = u.BB(fn, "ga.k5b.oom");
    auto store_count = [&](Val* rows) {
      if (f.has_count) u.Store(rows, rec.At(f.count_offset));
      rec.MarkNonEmpty(f, u.Ne(rows, u.I64(0)));
    };
    Val* vec_end = u.And(count, u.I64(~uint64_t{W - 1U}));
    const auto total = EmitTiledLoopRegion(
        fn, u.I64(0), vec_end,
        static_cast<uint32_t>(ExactF64Sum::kWindowMaxRows), {prior[0].count},
        "ga.k5b.tile",
        [&](Val* tile_start, Val* tile_end, Val*,
            const auto& rows) -> vector<Val*> {
          const auto z = MakeZeroK5bState(u, W);
          const auto r = EmitLoopRegion(
              W, fn, tile_start, tile_end,
              {u.I64(0), z.l0, z.l1, z.l2, z.seen, z.nnz, z.oow}, "ga.k5b.vec",
              [&](Val* idx, const auto& s) -> vector<Val*> {
                Val* row = u.Add(idx, offset);
                Val* valid = u.Not(z.seen);
                if (cols.HasNulls(0)) {
                  valid = u.Not(EmitLaneNulls(W, cols.Nulls(0), row,
                                              /*maybe_absent=*/true));
                }
                Ty* mask_ty = u.b.getIntNTy(W);
                Val* rows_in =
                    u.Z64(u.b.CreateCall(u.Intrinsic(Intr::ctpop, {mask_ty}),
                                         {u.b.CreateBitCast(valid, mask_ty)}));
                const auto k = EmitK5bWindow3Step(
                    u, W, EmitLaneLoad(W, u.i64, cols.Values(0), row), valid,
                    w0, {s[1], s[2], s[3], s[4], s[5], s[6]});
                return {u.Add(s[0], rows_in),
                        k.l0,
                        k.l1,
                        k.l2,
                        k.seen,
                        k.nnz,
                        k.oow};
              });
          const K5bWindowState sum{
              u.b.CreateAddReduce(r[1]), u.b.CreateAddReduce(r[2]),
              u.b.CreateAddReduce(r[3]), u.b.CreateOrReduce(r[4]),
              u.b.CreateOrReduce(r[5]),  u.b.CreateOrReduce(r[6]),
          };
          BB* partial = u.BB(fn, "ga.k5b.oow.ret");
          EmitK5bWindow3Commit(
              u, fn, dst, w0, sum, oom, [&] { store_count(rows[0]); }, partial);
          BB* committed = u.b.GetInsertBlock();
          SetIP(u, partial);
          Ret(u, tile_start);
          SetIP(u, committed);
          return {u.Add(rows[0], r[0])};
        });
    store_count(total[0]);
    Ret(u, vec_end);
    SetIP(u, oom);
    Ret(u, u.I64(UINT64_MAX));
    return finish();
  }

  // W-lane SIMD single-group reduction for COUNT(*)/COUNT(expr)/SUM(INT64)/
  // MIN/MAX (including mixed multi-agg lists). SUM(INT64) accumulates exact
  // 128-bit (lo, hi) vectors (AVX2/NEON-symmetric, no overflow replay needed);
  // DOUBLE MIN/MAX rejects any batch containing NaN or -0.0 back to `_gen`
  // before mutating `state_buf` so leftmost zero sign and NaN parity stay
  // exact.
  bool any_single_work = false;
  for (size_t a = 0; a < specs.size(); ++a) {
    any_single_work |= cols.HasNulls(a) || ReadsAggValue(specs[a].kind);
  }
  const bool simd_basic =
      simd_width >= 2U && non_count_star >= 1U && any_single_work &&
      std::ranges::all_of(specs, [](const JitGroupAggSpec& s) {
        return s.kind == Agg::kCountStar || s.kind == Agg::kCountExpr ||
               (s.kind == Agg::kSumInt64 && !IsDec64SumSpec(s)) ||
               s.kind == Agg::kMinInt64 || s.kind == Agg::kMaxInt64 ||
               AggStateLayout::IsDoubleExtreme(s.kind);
      });
  if (simd_basic) {
    const unsigned W = simd_width;
    auto* f64_ty = u.b.getDoubleTy();
    auto* i128_ty = u.i128;
    const bool any_fp_ext = std::ranges::any_of(specs, [](const auto& s) {
      return AggStateLayout::IsDoubleExtreme(s.kind);
    });
    struct SimdRes {
      Val* reject{nullptr};
      vector<Val*> count, val, seen;
    };
    auto run_pass = [&](unsigned width, Val* begin, Val* end,
                        string_view tag) -> SimdRes {
      const bool vec = width > 1U;
      auto lty = [&](Ty* t) -> Ty* {
        return vec ? llvm::FixedVectorType::get(t, width) : t;
      };
      auto ci = [&](uint64_t v) -> Val* {
        return llvm::ConstantInt::get(lty(u.i64), v);
      };
      auto lane_at = [&](Val* v, unsigned k) -> Val* {
        return vec ? u.b.CreateExtractElement(v, u.I64(k)) : v;
      };
      vector<Val*> inits;
      const size_t rej_idx = any_fp_ext ? inits.size() : SIZE_MAX;
      if (any_fp_ext) inits.push_back(llvm::ConstantInt::getFalse(lty(u.i1)));
      vector<size_t> cnt_idx(specs.size(), SIZE_MAX);
      vector<size_t> val_idx(specs.size(), SIZE_MAX);
      for (size_t a = 0; a < specs.size(); ++a) {
        const Agg kind = specs[a].kind;
        if (cols.HasNulls(a)) {
          cnt_idx[a] = inits.size();
          inits.push_back(u.I64(0));
        }
        if (kind == Agg::kSumInt64) {
          val_idx[a] = inits.size();
          inits.push_back(ci(0));
          inits.push_back(ci(0));
        } else if (kind == Agg::kMinInt64 || kind == Agg::kMaxInt64) {
          val_idx[a] = inits.size();
          inits.push_back(ci(U64(kind == Agg::kMinInt64 ? kI64Max : kI64Min)));
        } else if (AggStateLayout::IsDoubleExtreme(kind)) {
          val_idx[a] = inits.size();
          const double inf = std::numeric_limits<double>::infinity();
          inits.push_back(llvm::ConstantFP::get(
              lty(f64_ty), kind == Agg::kMinDouble ? inf : -inf));
        }
      }
      const auto out = EmitLoopRegion(
          width, fn, begin, end, inits, tag,
          [&](Val* idx, const auto& phis) -> vector<Val*> {
            vector<Val*> s(phis.begin(), phis.end());
            Val* row = u.Add(idx, offset);
            for (size_t a = 0; a < specs.size(); ++a) {
              const Agg kind = specs[a].kind;
              if (kind == Agg::kCountStar) continue;
              Val* valid = nullptr;
              if (cols.HasNulls(a)) {
                valid = u.Not(EmitLaneNulls(width, cols.Nulls(a), row,
                                            /*maybe_absent=*/true));
                Val* add_c =
                    vec ? u.Z64(u.b.CreateCall(
                              u.Intrinsic(Intr::ctpop, {u.b.getIntNTy(width)}),
                              {u.b.CreateBitCast(valid, u.b.getIntNTy(width))}))
                        : u.Z64(valid);
                s[cnt_idx[a]] = u.b.CreateAdd(s[cnt_idx[a]], add_c, "", true);
              }
              if (!ReadsAggValue(kind)) continue;
              Val* raw = EmitLaneLoad(width, u.i64, cols.Values(a), row);
              const size_t vi = val_idx[a];
              if (kind == Agg::kSumInt64) {
                Val* x = valid ? u.Sel(valid, raw, ci(0)) : raw;
                Val* lo = s[vi];
                Val* sum = u.Add(lo, x);
                Val* carry = LaneZ(u, u.Ult(sum, lo), sum);
                Val* sign = u.Sub(ci(0), u.LShr(x, ci(63)));
                s[vi] = sum;
                s[vi + 1U] = u.Add(u.Add(s[vi + 1U], sign), carry);
              } else if (kind == Agg::kMinInt64 || kind == Agg::kMaxInt64) {
                Val* better = kind == Agg::kMinInt64 ? u.Slt(raw, s[vi])
                                                     : u.Sgt(raw, s[vi]);
                Val* take = valid ? u.And(valid, better) : better;
                s[vi] = u.Sel(take, raw, s[vi]);
              } else {
                Val* f = u.b.CreateBitCast(raw, lty(f64_ty));
                Val* bad = u.Or(u.b.CreateFCmpUNO(f, f),
                                u.Eq(raw, ci(0x8000000000000000ULL)));
                s[rej_idx] = u.Or(s[rej_idx], valid ? u.And(valid, bad) : bad);
                Val* better = kind == Agg::kMinDouble
                                  ? u.b.CreateFCmpOLT(f, s[vi])
                                  : u.b.CreateFCmpOGT(f, s[vi]);
                Val* take = valid ? u.And(valid, better) : better;
                s[vi] = u.Sel(take, f, s[vi]);
              }
            }
            return s;
          },
          /*nuw_step=*/true, /*disable_vec_unroll=*/!vec);
      Val* span_len = u.Sub(end, begin);
      SimdRes r;
      r.reject =
          any_fp_ext
              ? (vec ? static_cast<Val*>(u.b.CreateOrReduce(out[rej_idx]))
                     : out[rej_idx])
              : static_cast<Val*>(BFalse(u));
      r.count.resize(specs.size());
      r.val.resize(specs.size(), nullptr);
      r.seen.resize(specs.size(), nullptr);
      for (size_t a = 0; a < specs.size(); ++a) {
        const Agg kind = specs[a].kind;
        r.count[a] = cols.HasNulls(a) ? out[cnt_idx[a]] : span_len;
        r.seen[a] = u.Ne(r.count[a], u.I64(0));
        if (!ReadsAggValue(kind)) continue;
        const size_t vi = val_idx[a];
        if (kind == Agg::kSumInt64) {
          Val* sum = llvm::ConstantInt::get(i128_ty, 0);
          for (unsigned k = 0; k < width; ++k) {
            Val* lo = u.b.CreateZExt(lane_at(out[vi], k), i128_ty);
            Val* hi =
                u.b.CreateShl(u.b.CreateSExt(lane_at(out[vi + 1U], k), i128_ty),
                              llvm::ConstantInt::get(i128_ty, 64));
            sum = u.Add(sum, u.Or(lo, hi));
          }
          r.val[a] = sum;
        } else {
          Val* best = lane_at(out[vi], 0);
          const bool is_fp = AggStateLayout::IsDoubleExtreme(kind);
          const bool is_min = kind == Agg::kMinInt64 || kind == Agg::kMinDouble;
          for (unsigned k = 1; k < width; ++k) {
            Val* x = lane_at(out[vi], k);
            Val* better = is_fp ? (is_min ? u.b.CreateFCmpOLT(x, best)
                                          : u.b.CreateFCmpOGT(x, best))
                                : (is_min ? u.Slt(x, best) : u.Sgt(x, best));
            best = u.Sel(better, x, best);
          }
          r.val[a] = is_fp ? u.b.CreateBitCast(best, u.i64) : best;
        }
      }
      return r;
    };
    Val* vec_end = u.And(count, u.I64(~uint64_t{W - 1U}));
    const SimdRes vr = run_pass(W, u.I64(0), vec_end, "single.v");
    const SimdRes tr = run_pass(1U, vec_end, count, "single.t");
    BB* commit_bb = u.BB(fn, "single.commit");
    if (any_fp_ext) {
      CBr(u, u.Or(vr.reject, tr.reject), fallback, commit_bb,
          u.UnlikelyWeights());
    } else {
      Br(u, commit_bb);
    }
    SetIP(u, commit_bb);
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      Val* delta = u.Add(vr.count[a], tr.count[a]);
      Val* rows = f.has_count
                      ? u.b.CreateAdd(prior[a].count, delta, "", false, true)
                      : u.Or(prior[a].count, u.Z64(u.Ne(delta, u.I64(0))));
      if (f.has_count) u.Store(rows, rec.At(f.count_offset));
      if (!ReadsAggValue(spec.kind)) continue;
      Val* changed = u.Ne(delta, u.I64(0));
      BB* write = u.BB(fn, "single.store");
      BB* next = u.BB(fn, "single.store.d");
      CBr(u, changed, write, next);
      SetIP(u, write);
      if (spec.kind == Agg::kSumInt64) {
        rec.Store128(f, u.Add(prior[a].value, u.Add(vr.val[a], tr.val[a])));
      } else {
        Val* both = u.Sel(
            u.And(tr.seen[a],
                  u.Or(u.Not(vr.seen[a]),
                       EmitExtremeBetter(u, spec.kind, tr.val[a], vr.val[a]))),
            tr.val[a], vr.val[a]);
        Val* merged =
            u.Sel(u.Or(prior[a].empty,
                       EmitExtremeBetter(u, spec.kind, both, prior[a].value)),
                  both, prior[a].value);
        u.Store(merged, rec.At(f.value_offset));
      }
      rec.MarkSeen(f, spec.meta_kind_byte, prior[a].tag, prior[a].empty,
                   BTrue(u));
      Br(u, next);
      SetIP(u, next);
    }
    Ret(u, count);
    return finish();
  }

  // State carried across tiles: a counter per aggregate (0/1 when the record
  // has none) plus the running value.
  struct Running {
    size_t count{0}, value{0}, empty{0};
  };
  vector<Running> run(specs.size());
  vector<Val*> run_init;
  auto carry = [](vector<Val*>& to, Val* v) {
    to.push_back(v);
    return to.size() - 1U;
  };
  vector<Val*> exact_ptr(specs.size(), nullptr);
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const Prior& p = prior[a];
    run[a].count = carry(run_init, p.count);
    if (!ReadsAggValue(spec.kind)) continue;
    if (spec.kind != Agg::kSumDouble) {
      run[a].value = carry(run_init, p.value);
      continue;
    }
    Val* value_ptr = rec.At(layout.fields[a].value_offset);
    if (!spec.lazy_exact_f64) {
      exact_ptr[a] = u.Load(u.ptr, value_ptr);
      continue;
    }
    exact_ptr[a] = u.IfElse(
        p.is_exact, "exact.ptr",
        [&]() -> Val* { return u.Load(u.ptr, value_ptr); },
        [&]() -> Val* {
          return llvm::ConstantPointerNull::get(u.b.getPtrTy());
        });
    run[a].value =
        carry(run_init,
              u.IfElse(
                  p.is_exact, "inline.lo", [&]() -> Val* { return u.I64(0); },
                  [&]() -> Val* { return u.Load(u.i64, value_ptr); }));
    run[a].empty = carry(run_init, p.empty);
  }

  auto valid_at = [&](size_t a, Val* row) -> Val* {
    return cols.HasNulls(a) ? u.Not(IsNull(cols.Nulls(a), row))
                            : static_cast<Val*>(BTrue(u));
  };
  // K = 2 interleaving only helps a single non-COUNT(*) integer aggregate:
  // >= 2 aggregates already supply independent ILP without doubling PHIs,
  // SUM(double) cannot split ExactF64Sum across two accumulators, and double
  // MIN/MAX must run in row order to keep the first-seen zero sign.
  const bool interleave =
      non_count_star <= 1U &&
      std::ranges::none_of(specs, [](const JitGroupAggSpec& s) {
        return s.kind == Agg::kSumDouble ||
               AggStateLayout::IsDoubleExtreme(s.kind);
      });
  const size_t num_acc = interleave ? 2U : 1U;
  // Per-tile state of one aggregate; [k] is the k-th interleaved accumulator.
  struct Tile {
    array<size_t, 2> count{}, value{}, seen{};
    size_t overflow{0}, empty{0};
  };
  constexpr size_t kReject = 0;
  Val* tile_first = nullptr;
  vector<Val*> state;  // tile-header PHIs
  BB* commit_bb = u.BB(fn, "single.commit");
  EmitTiledLoopRegion(
      fn, u.I64(0), count, kTileRows, run_init, "single.tile",
      [&](Val* tile_start, Val* tile_end, Val* tile_len,
          const auto& st) -> vector<Val*> {
        tile_first = tile_start;
        state.assign(st.begin(), st.end());
        vector<Tile> tile(specs.size());
        vector<Val*> init;
        carry(init, BFalse(u));  // kReject
        for (size_t a = 0; a < specs.size(); ++a) {
          const Agg kind = specs[a].kind;
          Tile& t = tile[a];
          if (kind == Agg::kCountStar) continue;
          for (size_t k = 0; k < num_acc; ++k) {
            t.count[k] = carry(init, u.I64(0));
            if (kind == Agg::kSumInt64) t.value[k] = carry(init, u.I64(0));
            if (!IsAggExtreme(kind)) continue;
            // Only the first accumulator starts from the running extreme.
            t.seen[k] =
                carry(init, k == 0 ? u.Or(u.Not(prior[a].empty),
                                          u.Ne(state[run[a].count], u.I64(0)))
                                   : static_cast<Val*>(BFalse(u)));
            t.value[k] = carry(init, k == 0 ? state[run[a].value] : u.I64(0));
          }
          if (kind == Agg::kSumInt64) t.overflow = carry(init, BFalse(u));
          if (kind == Agg::kSumDouble && specs[a].lazy_exact_f64) {
            t.value[0] = carry(init, state[run[a].value]);
            t.empty = carry(init, state[run[a].empty]);
          }
        }
        auto step = [&](Val* idx, size_t k, vector<Val*>& s) {
          Val* row = u.Add(idx, offset);
          for (size_t a = 0; a < specs.size(); ++a) {
            const auto& spec = specs[a];
            if (spec.kind == Agg::kCountStar) continue;
            const Tile& t = tile[a];
            Val* valid = valid_at(a, row);
            s[t.count[k]] = u.b.CreateAdd(s[t.count[k]], u.Z64(valid), "",
                                          /*HasNUW=*/true, /*HasNSW=*/false);
            if (spec.kind == Agg::kCountExpr) continue;
            Val* raw = u.LoadAt(u.i64, cols.Values(a), row);
            Val*& value = s[t.value[k]];
            if (spec.kind == Agg::kSumInt64) {
              const auto [sum, ovf] =
                  EmitOvf(u, Intr::sadd_with_overflow, value,
                          u.Sel(valid, raw, u.I64(0)));
              value = sum;
              s[t.overflow] = u.Or(s[t.overflow], ovf);
            } else if (IsAggExtreme(spec.kind)) {
              if (AggStateLayout::IsDoubleExtreme(spec.kind)) {
                Val* f = u.b.CreateBitCast(raw, u.b.getDoubleTy());
                s[kReject] =
                    u.Or(s[kReject],
                         u.b.CreateLogicalAnd(valid, u.b.CreateFCmpUNO(f, f)));
              }
              Val*& seen = s[t.seen[k]];
              value = u.Sel(
                  u.b.CreateLogicalAnd(
                      valid, u.b.CreateLogicalOr(
                                 u.Not(seen),
                                 EmitExtremeBetter(u, spec.kind, raw, value))),
                  raw, value);
              seen = u.Or(seen, valid);
            } else if (!spec.lazy_exact_f64) {
              EmitExactAdd(u, fn, exact_ptr[a], raw, valid);
            } else {
              // Strictly in row order (never reassociate raw fadd).
              Val*& empty = s[t.empty];
              BB* exact_bb = u.BB(fn, "slazy.exact");
              BB* inline_bb = u.BB(fn, "slazy.inline");
              BB* merge_bb = u.BB(fn, "slazy.m");
              CBr(u, prior[a].is_exact, exact_bb, inline_bb);
              SetIP(u, exact_bb);
              EmitExactAdd(u, fn, exact_ptr[a], raw, valid);
              BB* exact_end = u.b.GetInsertBlock();
              Br(u, merge_bb);
              SetIP(u, inline_bb);
              const auto [cand, exact] =
                  EmitInlineSumStep(u, value, raw, empty);
              Val* reject =
                  u.Or(s[kReject], u.b.CreateLogicalAnd(valid, u.Not(exact)));
              Val* next = u.Sel(valid, cand, value);
              Val* next_empty = u.And(empty, u.Not(valid));
              Br(u, merge_bb);
              SetIP(u, merge_bb);
              s[kReject] =
                  u.Phi2(u.i1, s[kReject], exact_end, reject, inline_bb);
              value = u.Phi2(u.i64, value, exact_end, next, inline_bb);
              empty = u.Phi2(u.i1, empty, exact_end, next_empty, inline_bb);
            }
          }
        };
        vector<Val*> cur;
        if (!interleave) {
          cur = EmitLoopRegion<1U>(fn, tile_start, tile_end, init, "single.k1",
                                   [&](Val* j, const auto& phis) {
                                     vector<Val*> s(phis.begin(), phis.end());
                                     step(j, 0, s);
                                     return s;
                                   });
        } else {
          Val* pair_end =
              u.Add(tile_start, u.And(tile_len, u.I64(~uint64_t{1})));
          cur = EmitLoopRegion<2U>(
              fn, tile_start, pair_end, init, "single.k2",
              [&](Val* j, const auto& phis) {
                vector<Val*> s(phis.begin(), phis.end());
                step(j, 0, s);
                step(u.b.CreateAdd(j, u.I64(1), "", true, false), 1, s);
                return s;
              });
          // At most one odd row remains: a branch, not a 0..1-trip loop that
          // Tier B would runtime-unroll.
          BB* odd = u.BB(fn, "single.odd");
          BB* joined = u.BB(fn, "single.odd.d");
          BB* from = u.b.GetInsertBlock();
          CBr(u, u.Ult(pair_end, tile_end), odd, joined);
          SetIP(u, odd);
          vector<Val*> s = cur;
          step(pair_end, 0, s);
          BB* odd_end = u.b.GetInsertBlock();
          Br(u, joined);
          SetIP(u, joined);
          for (size_t i = 0; i < cur.size(); ++i)
            cur[i] = u.Phi2(cur[i]->getType(), cur[i], from, s[i], odd_end);
        }
        // A rejected tile stays uncommitted; the row-wise `_gen` loop resumes
        // at its first row and reports the exact failing one.
        BB* tile_ok = u.BB(fn, "single.tile.ok");
        CBr(u, cur[kReject], commit_bb, tile_ok, u.UnlikelyWeights());
        SetIP(u, tile_ok);
        vector<Val*> next = state;
        for (size_t a = 0; a < specs.size(); ++a) {
          const auto& spec = specs[a];
          const Tile& t = tile[a];
          Val*& rows = next[run[a].count];
          Val* delta = tile_len;
          if (spec.kind != Agg::kCountStar) {
            delta = cur[t.count[0]];
            if (interleave) delta = u.Add(delta, cur[t.count[1]]);
          }
          rows = layout.fields[a].has_count
                     ? u.b.CreateAdd(rows, delta, "", /*HasNUW=*/false,
                                     /*HasNSW=*/true)
                     : u.Or(rows, u.Z64(u.Ne(delta, u.I64(0))));
          if (!ReadsAggValue(spec.kind) ||
              (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64)) {
            continue;
          }
          Val*& value = next[run[a].value];
          if (spec.kind == Agg::kSumInt64) {
            Val* sum = u.b.CreateSExt(cur[t.value[0]], u.i128);
            if (interleave) {
              sum = u.b.CreateAdd(sum, u.b.CreateSExt(cur[t.value[1]], u.i128));
            }
            // K5a: an i64 tile sum that overflowed is replayed in Int128.
            Val* before = value;
            value = u.IfElse(
                cur[t.overflow], "k5a.ovf",
                [&]() -> Val* {
                  return EmitLoopRegion<1U>(
                      fn, tile_start, tile_end, {before}, "k5a.replay",
                      [&](Val* j, const auto& phis) -> vector<Val*> {
                        Val* row = u.Add(j, offset);
                        Val* raw = u.LoadAt(u.i64, cols.Values(a), row);
                        return {u.b.CreateAdd(
                            phis[0],
                            u.Sel(valid_at(a, row), u.b.CreateSExt(raw, u.i128),
                                  llvm::ConstantInt::get(u.i128, 0)))};
                      })[0];
                },
                [&]() -> Val* { return u.b.CreateAdd(before, sum); });
          } else if (IsAggExtreme(spec.kind) && interleave) {
            Val *v0 = cur[t.value[0]], *v1 = cur[t.value[1]];
            value = u.Sel(u.b.CreateLogicalAnd(
                              cur[t.seen[1]],
                              u.b.CreateLogicalOr(
                                  u.Not(cur[t.seen[0]]),
                                  EmitExtremeBetter(u, spec.kind, v1, v0))),
                          v1, v0);
          } else {
            value = cur[t.value[0]];
            if (spec.kind == Agg::kSumDouble) next[run[a].empty] = cur[t.empty];
          }
        }
        return next;
      });
  Br(u, commit_bb);

  // Both exits leave the header PHIs holding the committed prefix.
  SetIP(u, commit_bb);
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const auto& f = layout.fields[a];
    Val* rows = state[run[a].count];
    if (f.has_count) u.Store(rows, rec.At(f.count_offset));
    if (!ReadsAggValue(spec.kind)) continue;
    Val* changed = u.Ne(rows, prior[a].count);
    if (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64) {
      rec.MarkNonEmpty(f, changed);
      continue;
    }
    BB* write = u.BB(fn, "single.store");
    BB* next = u.BB(fn, "single.store.d");
    Val* value = state[run[a].value];
    CBr(u,
        spec.kind == Agg::kSumDouble ? u.And(changed, u.Not(prior[a].is_exact))
                                     : changed,
        write, next);
    SetIP(u, write);
    if (spec.kind == Agg::kSumDouble) {
      rec.StoreInlineSum(f, value);
    } else {
      if (spec.kind == Agg::kSumInt64) {
        rec.Store128(f, value);
      } else {
        u.Store(value, rec.At(f.value_offset));
      }
      rec.MarkSeen(f, spec.meta_kind_byte, prior[a].tag, prior[a].empty,
                   BTrue(u));
    }
    Br(u, next);
    SetIP(u, next);
  }
  Ret(u, u.Sel(u.Ult(tile_first, count), tile_first, count));
  return finish();
}

}  // namespace jit_detail
#endif  // TINYLAMB_HAS_LLVM
#ifndef TINYLAMB_HAS_LLVM
optional<JitInt64Kernels> JitInt64Kernels::CompileGroupedAggStage(
    span<const JitGroupAggSpec>) {
  return std::nullopt;
}
optional<JitInt64Kernels> JitInt64Kernels::LookupGroupedAggStage(
    span<const JitGroupAggSpec>) {
  return std::nullopt;
}
#else
namespace {
string BuildGroupAggCacheKey(span<const JitGroupAggSpec> specs,
                             jit_detail::JitCompileTier tier, uint16_t prefer_w,
                             bool include_logical = true) {
  string key = (include_logical ? "GA;t=" : "GAE;t=") + Str(tier) +
               ";no=" + (jit_detail::IsJitOptDisabled() ? '1' : '0') +
               ";pw=" + static_cast<char>('0' + PreferWidthCacheTag(prefer_w)) +
               ";";
  key.reserve(specs.size() * 12 + 16);
  for (const auto& sp : specs) {
    key.append(Str(sp.kind) + ":" + Str(sp.meta_kind_byte) + ":" +
               (sp.nullable ? '1' : '0') +
               (include_logical ? (sp.logical ? '1' : '0') : 'X') +
               (sp.lazy_exact_f64 ? '1' : '0') + (sp.needs_count ? '1' : '0') +
               (sp.polymorphic ? '1' : '0') + (sp.needs_scale ? '1' : '0') +
               ';');
  }
  return key;
}
bool GroupAggEnableSingle(span<const JitGroupAggSpec> specs) noexcept {
  bool has_sum_double = false;
  size_t non_cs_count = 0;
  for (const auto& sp : specs) {
    if (sp.needs_scale) return false;
    has_sum_double |= sp.kind == Agg::kSumDouble;
    if (sp.kind != Agg::kCountStar) ++non_cs_count;
  }
  return non_cs_count <= 1 && (!has_sum_double || specs.size() == 1);
}
}  // namespace

void* JitInt64Kernels::Impl::EnsureGroupAggVariant(
    GroupAggVariant v, uint32_t soa_inline_mask) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kGroupAggVariantCount || jit_detail::IsJitProcessExiting()) {
    return nullptr;
  }
  if (void* existing = group_agg_fns[vidx].load(std::memory_order_acquire)) {
    return existing;
  }
  const auto failed_is_suppressed = [&](uint64_t failed_ep) noexcept {
    return failed_ep == UINT64_MAX ||
           (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                               std::memory_order_acquire));
  };
  if (failed_is_suppressed(
          group_agg_failed_epoch[vidx].load(std::memory_order_acquire))) {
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
  std::unique_lock lk(group_agg_mu_);
  if (jit_detail::IsJitProcessExiting()) return nullptr;
  if (void* existing = group_agg_fns[vidx].load(std::memory_order_relaxed)) {
    return existing;
  }
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  if (failed_is_suppressed(
          group_agg_failed_epoch[vidx].load(std::memory_order_relaxed))) {
    return nullptr;
  }
  const char* sym = "tinylamb_group_agg_exec";
  CodegenBuilder::GroupAggMode mode = CodegenBuilder::GroupAggMode::kEntry;
  unsigned simd_w = 0;
  switch (v) {
    case GroupAggVariant::kExec:
      sym = "tinylamb_group_agg_exec";
      mode = CodegenBuilder::GroupAggMode::kEntry;
      break;
    case GroupAggVariant::kWeighted:
      sym = "tinylamb_group_agg_exec_weighted_cold";
      mode = CodegenBuilder::GroupAggMode::kWeighted;
      break;
    case GroupAggVariant::kGen:
      sym = "tinylamb_group_agg_exec_gen";
      mode = CodegenBuilder::GroupAggMode::kGen;
      break;
    case GroupAggVariant::kSingle:
      sym = "tinylamb_group_agg_exec_single";
      mode = CodegenBuilder::GroupAggMode::kSingle;
      simd_w = group_agg_simd_w;
      break;
    case GroupAggVariant::kDense:
      sym = "tinylamb_group_agg_dense";
      mode = CodegenBuilder::GroupAggMode::kDenseKey;
      break;
    case GroupAggVariant::kSoa:
      sym = "tinylamb_group_agg_soa";
      mode = CodegenBuilder::GroupAggMode::kSoa;
      simd_w = group_agg_simd_w;
      break;
    case GroupAggVariant::kSoaInl:
      sym = "tinylamb_group_agg_soa_inl";
      mode = CodegenBuilder::GroupAggMode::kSoaInl;
      simd_w = group_agg_simd_w;
      break;
    case GroupAggVariant::kDenseSoa:
      sym = "tinylamb_group_agg_dense_soa";
      mode = CodegenBuilder::GroupAggMode::kDenseSoa;
      simd_w = group_agg_simd_w;
      break;
    case GroupAggVariant::kDenseSoaInl:
      sym = "tinylamb_group_agg_dense_soa_inl";
      mode = CodegenBuilder::GroupAggMode::kDenseSoaInl;
      simd_w = group_agg_simd_w;
      break;
  }
  void* fn = nullptr;
  size_t charged_bytes = 0;
  try {
    InitializeLlvm();
    const auto t0 = Clock::now();
    const span<const JitGroupAggSpec> specs(group_agg_specs.data(),
                                            group_agg_count);
    auto compile_ga = [&]() -> CompiledModPtr {
      IrUnit u("tinylamb_group_agg");
      CodegenBuilder cb(u);
      if (!cb.EmitGroupedAggStage(specs, sym, simd_w, mode, soa_inline_mask)) {
        return nullptr;
      }
      ApplyPreferVectorWidth(*u.mod, tier, group_agg_prefer_w);
      return u.Compile("tinylamb_group_agg", tier);
    };
    CompiledModPtr handle;
    if (v == GroupAggVariant::kExec) {
      const string exec_key = BuildGroupAggCacheKey(
          specs, tier, group_agg_prefer_w, /*include_logical=*/false);
      bool exec_hit = false;
      handle = GroupAggExecCacheInst().GetOrCompile(
          exec_key, compile_ga,
          [](const CompiledModPtr& h) { return h ? h->ChargedBytes() : 0; },
          &exec_hit);
    } else {
      handle = compile_ga();
    }
    if (!handle) {
      group_agg_failed_epoch[vidx].store(epoch_before,
                                         std::memory_order_release);
      return nullptr;
    }
    fn =
        (v == GroupAggVariant::kDense)
            ? reinterpret_cast<void*>(handle->Lookup<GroupAggDenseFn>(sym))
            : ((v == GroupAggVariant::kSoa || v == GroupAggVariant::kSoaInl ||
                v == GroupAggVariant::kDenseSoa ||
                v == GroupAggVariant::kDenseSoaInl)
                   ? reinterpret_cast<void*>(handle->Lookup<GroupAggSoaFn>(sym))
                   : reinterpret_cast<void*>(handle->Lookup<GroupAggFn>(sym)));
    if (fn == nullptr) {
      group_agg_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
      return nullptr;
    }
    charged_bytes = v == GroupAggVariant::kExec ? 0 : handle->ChargedBytes();
    shared_ptr<const jit_detail::CompiledModuleHandle> handle_pin;
    if (charged_bytes > 0) handle_pin = handle;
    group_agg_jits[vidx] = std::move(handle);
    group_agg_fns[vidx].store(fn, std::memory_order_release);
    group_agg_failed_epoch[vidx].store(0, std::memory_order_release);
    compile_ms.store(compile_ms.load(std::memory_order_relaxed) + ElapsedMs(t0),
                     std::memory_order_relaxed);
    lk.unlock();
    if (charged_bytes > 0 && !jit_detail::IsJitProcessExiting()) {
      try {
        if (group_agg_cache_key.empty() ||
            !GroupAggCacheInst().AddEntryBytes(group_agg_cache_key, this,
                                               charged_bytes)) {
          handle_pin->RecordOrphanBytes(charged_bytes);
        }
      } catch (...) {
        handle_pin->RecordOrphanBytes(charged_bytes);
      }
    }
    return fn;
  } catch (...) {
    group_agg_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
    return nullptr;
  }
}

optional<JitInt64Kernels> JitInt64Kernels::LookupGroupedAggStage(
    span<const JitGroupAggSpec> specs) {
  if (specs.empty() || specs.size() > 32) {
    return std::nullopt;
  }
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
  auto impl =
      GroupAggCacheInst().Lookup(BuildGroupAggCacheKey(specs, tier, prefer_w));
  return Impl::Wrap(std::move(impl), /*cache_hit=*/true);
}

optional<JitInt64Kernels> JitInt64Kernels::CompileGroupedAggStage(
    span<const JitGroupAggSpec> specs) {
  if (specs.empty() || specs.size() > 32) {
    return std::nullopt;
  }
  for (const auto& sp : specs) {
    if (static_cast<uint8_t>(sp.kind) > static_cast<uint8_t>(Agg::kMaxDouble) ||
        (sp.needs_scale && !IsDec64SumSpec(sp))) {
      return std::nullopt;
    }
  }
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
  const string key = BuildGroupAggCacheKey(specs, tier, prefer_w);
  bool cache_hit = false;
  auto impl = GroupAggCacheInst().GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        vector<uint32_t> direct_exprs(specs.size(),
                                      StageAggBinding::kDirectInput);
        StageProgram stage = StageProgram::BuildReduce(
            nullptr, {}, direct_exprs, /*grouped=*/true);
        if (!stage.ValidFor(nullptr, {}, specs.size(), /*grouped=*/true) ||
            !std::ranges::all_of(stage.ops, [](const StageProgram::Op& op) {
              return StageProgram::IsLoopFusable(op.kind);
            })) {
          return nullptr;
        }
        const AggStateLayout layout = AggStateLayout::Build(specs);
        if (layout.record_bytes == 0 || layout.fields.size() != specs.size()) {
          return nullptr;
        }
        unsigned ga_simd_w = 0;
        if (tier != jit_detail::JitCompileTier::kTierD) {
          InitializeLlvm();
          if (const auto feats = jit_detail::TryGetHostTargetFeaturesLE())
            ga_simd_w = jit_detail::SimdLaneWidth64(*feats, prefer_w);
        }
        auto out = std::make_shared<Impl>();
        out->group_agg_cache_key = key;
        out->group_agg_simd_w = ga_simd_w;
        out->group_agg_prefer_w = prefer_w;
        out->group_agg_enable_single = GroupAggEnableSingle(specs);
        out->group_agg_layout = layout;
        out->group_agg_count = specs.size();
        size_t soa_stride = 0;
        for (const auto& sp : specs)
          soa_stride += Impl::SoaWordsForAgg(sp.kind);
        out->group_agg_soa_stride = soa_stride;
        out->group_agg_uses_two_sum =
            std::ranges::any_of(specs, &JitGroupAggSpec::lazy_exact_f64);
        std::copy(specs.begin(), specs.end(), out->group_agg_specs.begin());
        out->tier = tier;
        return out;
      },
      [](const KernelImplPtr&) { return size_t{0}; }, &cache_hit);
  return Impl::Wrap(std::move(impl), cache_hit);
}
#endif

namespace {
[[nodiscard]] uint64_t PickSoaW0(const int64_t* vals, const uint64_t* nulls,
                                 size_t offset, size_t count) noexcept {
  if (vals == nullptr || count == 0) return 31ULL;
  const size_t lim = std::min<size_t>(count, 64U);
  for (size_t i = 0; i < lim; ++i) {
    const size_t row = offset + i;
    if (nulls != nullptr && ((nulls[row >> 6] >> (row & 63U)) & 1ULL) != 0ULL) {
      continue;
    }
    const auto bits = static_cast<uint64_t>(vals[row]);
    const uint32_t exp = static_cast<uint32_t>((bits >> 52) & 0x7FFULL);
    if (exp >= 1U && exp <= 2046U) {
      return static_cast<uint64_t>(
          ClampK5bW0(static_cast<int32_t>((exp - 1U) >> 5)));
    }
  }
  return 31ULL;
}

// 2-phase row-atomic exact fallback for low/mid-NDV SoA tiles (inline-lazy
// promotion prefix, dense miss tiles, K5b OOW / NaN / Int64-overflow tiles).
// Returns processed row count in `[0, max_rows]`, or `SIZE_MAX` on OOM.
[[nodiscard]] size_t RunGroupedAggExactRowFallback(
    const AggStateLayout& layout, span<const JitGroupAggSpec> specs,
    const JitInt64Kernels::GroupedAggStageArgs& args, size_t start_pos,
    size_t max_rows, bool is_dense_key, uint64_t eff_span,
    uint32_t eff_miss_cap) noexcept {
  const size_t na = specs.size();
  array<double, 32> cand_f{};
  array<uint8_t, 32> row_valid{};
  array<uint8_t, 32> row_is_exact{};
  for (size_t k = 0; k < max_rows; ++k) {
    const size_t idx = start_pos + k;
    const size_t row = args.offset + idx;
    uint32_t gid = 0;
    if (is_dense_key) {
      const bool key_null =
          args.dense_key_nulls != nullptr &&
          ((args.dense_key_nulls[row >> 6] >> (row & 63U)) & 1ULL) != 0ULL;
      if (key_null) {
        gid = args.dense_null_gid;
      } else {
        const uint64_t koff = static_cast<uint64_t>(args.dense_keys[row]) -
                              static_cast<uint64_t>(args.dense_base);
        gid = koff < eff_span ? args.dense_gids[koff] : UINT32_MAX;
      }
      if (gid == UINT32_MAX) {
        if (idx <= UINT16_MAX && eff_miss_cap > 0 &&
            *args.miss_count < eff_miss_cap) {
          args.miss_rows[(*args.miss_count)++] = static_cast<uint16_t>(idx);
          continue;
        }
        return k;
      }
    } else {
      gid = args.gids[idx];
    }
    uint8_t* rec = args.state_buf + size_t{gid} * layout.record_bytes;
    // Phase 1: validate all fallible transitions before mutating `rec`.
    for (size_t a = 0; a < na; ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      bool valid = true;
      if (spec.nullable && spec.kind != Agg::kCountStar &&
          args.col_nulls[a] != nullptr) {
        valid = ((args.col_nulls[a][row >> 6] >> (row & 63U)) & 1ULL) == 0ULL;
      }
      row_valid[a] = valid ? 1U : 0U;
      if (!valid) continue;
      int64_t cnt = 0;
      if (f.has_count) {
        std::memcpy(&cnt, rec + f.count_offset, sizeof(cnt));
        if (cnt == std::numeric_limits<int64_t>::max()) return k;
      }
      if (IsDec64SumSpec(spec)) {
        if (args.col_scales == nullptr) return k;
        const uint8_t in_sc = args.col_scales[a];
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U &&
            (tag != kAggKindDec64 || rec[f.scale_offset] != in_sc)) {
          return k;
        }
        platform::Int128 prior = 0;
        if (tag == kAggKindDec64) {
          uint64_t old_lo = 0, old_hi = 0;
          std::memcpy(&old_lo, rec + f.value_offset, sizeof(old_lo));
          std::memcpy(&old_hi, rec + f.high_offset, sizeof(old_hi));
          prior = static_cast<platform::Int128>(
              (static_cast<platform::UInt128>(old_hi) << 64) |
              static_cast<platform::UInt128>(old_lo));
        }
        platform::Int128 next = 0;
        if (__builtin_add_overflow(
                prior, static_cast<platform::Int128>(args.col_vals[a][row]),
                &next) ||
            AbsInt128(next) >= kNumericUnscaledBound128) {
          return k;
        }
      } else if (spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
        const double x = std::bit_cast<double>(args.col_vals[a][row]);
        const bool prior_nan =
            f.has_nan_bit
                ? AggStateLayout::TestBit(rec, layout.nan_offset, f.nan_bit)
                : (f.has_tag ? ((rec[f.tag_offset] & kAggKindMask) == 4U)
                             : false);
        if (prior_nan || std::isnan(x)) return k;
      } else if (spec.kind == Agg::kSumDouble) {
        const bool is_exact =
            !spec.lazy_exact_f64
                ? true
                : (f.has_tag ? ((rec[f.tag_offset] & kAggKindMask) == 5U)
                             : AggStateLayout::TestBit(rec, layout.exact_offset,
                                                       f.exact_bit));
        row_is_exact[a] = is_exact ? 1U : 0U;
        if (!is_exact) {
          const bool is_empty =
              f.has_tag
                  ? ((rec[f.tag_offset] & kAggKindMask) == 0U)
                  : (f.has_count
                         ? (cnt == 0)
                         : !AggStateLayout::TestBit(
                               rec, layout.non_empty_offset, f.non_empty_bit));
          const double x = std::bit_cast<double>(args.col_vals[a][row]);
          double cur = 0.0;
          std::memcpy(&cur, rec + f.value_offset, sizeof(cur));
          const double sum = cur + x;
          const double bb = sum - cur;
          const double err = (cur - (sum - bb)) + (x - bb);
          const double cand = is_empty ? x : sum;
          if (!std::isfinite(cand) || (!is_empty && err != 0.0)) return k;
          cand_f[a] = cand;
        }
      }
    }
    // Phase 2: commit all validated updates for row `idx`.
    for (size_t a = 0; a < na; ++a) {
      if (row_valid[a] == 0U) continue;
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      int64_t old_cnt = 0;
      if (f.has_count) {
        std::memcpy(&old_cnt, rec + f.count_offset, sizeof(old_cnt));
        const int64_t next_cnt = old_cnt + 1;
        std::memcpy(rec + f.count_offset, &next_cnt, sizeof(next_cnt));
      }
      if (spec.kind == Agg::kCountStar || spec.kind == Agg::kCountExpr) {
        continue;
      }
      const bool first = f.has_tag
                             ? ((rec[f.tag_offset] & kAggKindMask) == 0U)
                             : (f.has_count ? (old_cnt == 0)
                                            : !AggStateLayout::TestBit(
                                                  rec, layout.non_empty_offset,
                                                  f.non_empty_bit));
      if (spec.kind == Agg::kSumInt64) {
        uint64_t old_lo = 0, old_hi = 0;
        std::memcpy(&old_lo, rec + f.value_offset, sizeof(old_lo));
        std::memcpy(&old_hi, rec + f.high_offset, sizeof(old_hi));
        const platform::Int128 prior =
            first ? platform::Int128{0}
                  : static_cast<platform::Int128>(
                        (static_cast<platform::UInt128>(old_hi) << 64) |
                        static_cast<platform::UInt128>(old_lo));
        const platform::Int128 tot =
            prior + static_cast<platform::Int128>(args.col_vals[a][row]);
        const auto u128 = static_cast<platform::UInt128>(tot);
        const uint64_t new_lo = static_cast<uint64_t>(u128);
        const uint64_t new_hi = static_cast<uint64_t>(u128 >> 64);
        std::memcpy(rec + f.value_offset, &new_lo, sizeof(new_lo));
        std::memcpy(rec + f.high_offset, &new_hi, sizeof(new_hi));
        if (IsDec64SumSpec(spec) && first) {
          rec[f.scale_offset] = args.col_scales[a];
        }
      } else if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64) {
        int64_t old_v = 0;
        std::memcpy(&old_v, rec + f.value_offset, sizeof(old_v));
        const int64_t raw = args.col_vals[a][row];
        const bool better =
            spec.kind == Agg::kMinInt64 ? (raw < old_v) : (raw > old_v);
        if (first || better) {
          std::memcpy(rec + f.value_offset, &raw, sizeof(raw));
        }
      } else if (spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
        int64_t old_bits = 0;
        std::memcpy(&old_bits, rec + f.value_offset, sizeof(old_bits));
        const int64_t raw = args.col_vals[a][row];
        const double xf = std::bit_cast<double>(raw);
        const double pf = std::bit_cast<double>(old_bits);
        const bool better =
            spec.kind == Agg::kMinDouble ? (xf < pf) : (xf > pf);
        if (first || better) {
          std::memcpy(rec + f.value_offset, &raw, sizeof(raw));
        }
      } else if (spec.kind == Agg::kSumDouble) {
        if (row_is_exact[a] != 0U) {
          ExactF64Sum* dst = nullptr;
          std::memcpy(&dst, rec + f.value_offset, sizeof(dst));
          if (dst == nullptr ||
              ExactF64Sum::TryAddBits(
                  dst, static_cast<uint64_t>(args.col_vals[a][row]), 1) == 0) {
            return SIZE_MAX;
          }
          if (f.needs_non_empty_bit) {
            AggStateLayout::SetBit(rec, layout.non_empty_offset,
                                   f.non_empty_bit);
          }
        } else {
          const int64_t cbits = std::bit_cast<int64_t>(cand_f[a]);
          std::memcpy(rec + f.value_offset, &cbits, sizeof(cbits));
          if (f.has_tag) {
            rec[f.tag_offset] = 3U;
          } else if (f.needs_non_empty_bit) {
            AggStateLayout::SetBit(rec, layout.non_empty_offset,
                                   f.non_empty_bit);
          }
        }
        continue;
      }
      if (f.has_tag && spec.meta_kind_byte != 0 && first) {
        rec[f.tag_offset] = spec.meta_kind_byte;
      } else if (f.needs_non_empty_bit) {
        AggStateLayout::SetBit(rec, layout.non_empty_offset, f.non_empty_bit);
      }
    }
  }
  return max_rows;
}
}  // namespace

size_t JitInt64Kernels::RunGroupedAggStage(
    const GroupedAggStageArgs& args) const noexcept {
  const auto reset_miss = [&]() noexcept {
    if (args.dense_keys != nullptr && args.miss_count != nullptr) {
      *args.miss_count = 0;
    }
  };
  if (args.count == 0) {
    reset_miss();
    return 0;
  }
  if (!impl_ || impl_->group_agg_count == 0 || args.state_buf == nullptr ||
      (args.state_bytes > 0 &&
       args.state_bytes < impl_->group_agg_layout.record_bytes)) {
    reset_miss();
    return 0;
  }
  // A cached kernel can run on a different worker than the compiler.
  // Reject before the first commit so scalar replay starts at row zero.
  if (impl_->group_agg_uses_two_sum && !ExactF64Sum::CanUseTwoSum()) {
    reset_miss();
    return 0;
  }
  const auto specs =
      span(impl_->group_agg_specs.data(), impl_->group_agg_count);
  for (size_t a = 0; a < specs.size(); ++a) {
    if (IsDec64SumSpec(specs[a]) &&
        (args.col_scales == nullptr ||
         args.col_scales[a] > Numeric128::kMaxScale)) {
      reset_miss();
      return 0;
    }
  }
  auto resolve_fn = [&](Impl::GroupAggVariant v,
                        uint32_t inl_mask = 0) noexcept -> void* {
    const auto idx = static_cast<size_t>(v);
    if (void* fn = impl_->group_agg_fns[idx].load(std::memory_order_acquire)) {
      return fn;
    }
#ifdef TINYLAMB_HAS_LLVM
    return impl_->EnsureGroupAggVariant(v, inl_mask);
#else
    (void)inl_mask;
    return nullptr;
#endif
  };
  auto record_exec = [&](Impl::GroupAggVariant v, size_t rows) noexcept {
#ifdef TINYLAMB_HAS_LLVM
    const auto idx = static_cast<size_t>(v);
    if (impl_->group_agg_jits[idx]) {
      impl_->group_agg_jits[idx]->RecordExecution(rows);
    }
#else
    (void)v;
    (void)rows;
#endif
  };
  // D5 + F1: Low/Mid-NDV SoA Vectorized GroupAgg (`1 <= G <= 256`, Tiny-NDV
  // `G <= W` SSA vector-register promotion, Mid-NDV L1 SoA arrays, and inline
  // SIMD `DenseKey` `HT.upsert_hit`).
  const AggStateLayout& layout = impl_->group_agg_layout;
  const bool is_dense_req = args.dense_keys != nullptr;
  const bool valid_dense_req =
      is_dense_req && args.gids == nullptr && args.multiplicities == nullptr &&
      args.dense_gids != nullptr && args.dense_span > 0;
  const bool valid_gid_req =
      !is_dense_req && args.gids != nullptr && args.multiplicities == nullptr;
  if (impl_->tier != jit_detail::JitCompileTier::kTierD &&
      impl_->group_agg_simd_w >= 2U && args.mapping == nullptr &&
      (valid_dense_req || valid_gid_req) &&
      args.state_bytes >= layout.record_bytes &&
      (args.state_bytes % layout.record_bytes) == 0) {
    const size_t num_groups = args.state_bytes / layout.record_bytes;
    if (num_groups >= 1U && num_groups <= Impl::kSoaMaxGroups &&
        impl_->group_agg_soa_stride > 0U &&
        num_groups * impl_->group_agg_soa_stride <= Impl::kSoaScratchWords) {
      const uint64_t max_nonwrap =
          (args.dense_base == std::numeric_limits<int64_t>::min())
              ? UINT64_MAX
              : (static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) -
                 static_cast<uint64_t>(args.dense_base)) +
                    1ULL;
      const uint64_t eff_span =
          is_dense_req ? std::min<uint64_t>(args.dense_span, max_nonwrap)
                       : 0ULL;
      const uint32_t eff_miss_cap =
          (is_dense_req && args.miss_rows != nullptr &&
           args.miss_count != nullptr)
              ? args.miss_cap
              : 0U;
      bool can_soa = true;
      bool any_mixed_lazy = false;
      uint32_t inline_mask = 0;
      alignas(64) array<uint64_t, 32> w0_arr{};
      for (size_t a = 0; a < specs.size() && can_soa; ++a) {
        const auto& spec = specs[a];
        const auto& f = layout.fields[a];
        bool seen_exact = false;
        bool seen_inline = false;
        const bool is_dec64 = IsDec64SumSpec(spec);
        if (is_dec64 && args.count > 1'000'000'000'000'000'000ULL) {
          can_soa = false;
          break;
        }
        const uint8_t dec_in_sc = is_dec64 ? args.col_scales[a] : uint8_t{0};
        for (size_t g = 0; g < num_groups; ++g) {
          const uint8_t* rec = args.state_buf + g * layout.record_bytes;
          if (f.has_count) {
            int64_t cnt = 0;
            std::memcpy(&cnt, rec + f.count_offset, sizeof(cnt));
            if (cnt < 0 ||
                args.count > static_cast<size_t>(
                                 std::numeric_limits<int64_t>::max() - cnt)) {
              can_soa = false;
              break;
            }
          }
          if (is_dec64) {
            const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
            if (tag != 0U) {
              if (tag != kAggKindDec64 || rec[f.scale_offset] != dec_in_sc) {
                can_soa = false;
                break;
              }
              uint64_t lo = 0, hi = 0;
              std::memcpy(&lo, rec + f.value_offset, sizeof(lo));
              std::memcpy(&hi, rec + f.high_offset, sizeof(hi));
              const auto prior = static_cast<platform::Int128>(
                  (static_cast<platform::UInt128>(hi) << 64) |
                  static_cast<platform::UInt128>(lo));
              if (AbsInt128(prior) >= kNumericSafePriorBound128) {
                can_soa = false;
                break;
              }
            }
          } else if (spec.kind == Agg::kMinDouble ||
                     spec.kind == Agg::kMaxDouble) {
            const bool prior_nan =
                f.has_nan_bit
                    ? AggStateLayout::TestBit(rec, layout.nan_offset, f.nan_bit)
                    : (f.has_tag ? ((rec[f.tag_offset] & kAggKindMask) == 4U)
                                 : false);
            if (prior_nan) {
              can_soa = false;
              break;
            }
          } else if (spec.kind == Agg::kSumDouble) {
            const bool is_exact =
                !spec.lazy_exact_f64
                    ? true
                    : (f.has_tag ? ((rec[f.tag_offset] & kAggKindMask) == 5U)
                                 : AggStateLayout::TestBit(
                                       rec, layout.exact_offset, f.exact_bit));
            seen_exact |= is_exact;
            seen_inline |= !is_exact;
          }
        }
        if (spec.kind == Agg::kSumDouble) {
          if (seen_exact && seen_inline) {
            any_mixed_lazy = true;
          } else if (seen_exact) {
            w0_arr[a] = PickSoaW0(args.col_vals[a],
                                  spec.nullable ? args.col_nulls[a] : nullptr,
                                  args.offset, args.count);
          } else {
            inline_mask |= (uint32_t{1} << a);
          }
        }
      }
      if (can_soa && any_mixed_lazy) {
        // Transiently mixed inline/exact groups (e.g. first ~6 rows while
        // promoting to ExactF64Sum*): handle one bounded slice via exact row
        // fallback without compiling `kExec` / `kDense`.
        reset_miss();
        return RunGroupedAggExactRowFallback(
            layout, specs, args, 0,
            std::min<size_t>(args.count, Impl::kSoaTileRows), is_dense_req,
            eff_span, eff_miss_cap);
      }
      if (can_soa) {
        reset_miss();
        size_t pos = 0;
        uint32_t target_inl_mask = 0;
        bool use_row_fallback = false;
        if (inline_mask != 0U) {
          auto& mask_slot =
              is_dense_req ? impl_->dense_soa_inl_mask : impl_->soa_inl_mask;
          uint32_t compiled_mask = mask_slot.load(std::memory_order_acquire);
          if (compiled_mask == 0U) {
            // Probe up to 64 rows before compiling `kSoaInl`: non-exact decimal
            // inputs fail TwoSum within a few rows and promote to
            // `ExactF64Sum*` so only the K5b variant is ever compiled; exact
            // doubles confirm `inline_mask` and specialize directly to it.
            const size_t probe_len = std::min<size_t>(args.count, 64U);
            const size_t probe_done = RunGroupedAggExactRowFallback(
                layout, specs, args, 0, probe_len, is_dense_req, eff_span,
                eff_miss_cap);
            if (probe_done == SIZE_MAX) return SIZE_MAX;
            if (probe_done < probe_len || probe_done == args.count) {
              return probe_done;
            }
            uint32_t expected = 0U;
            if (mask_slot.compare_exchange_strong(expected, inline_mask,
                                                  std::memory_order_acq_rel,
                                                  std::memory_order_acquire)) {
              compiled_mask = inline_mask;
            } else {
              compiled_mask = expected;
            }
            pos = probe_done;
          }
          if (compiled_mask != inline_mask) {
            use_row_fallback = true;
          } else {
            target_inl_mask = compiled_mask;
          }
        }
        if (use_row_fallback) {
          const size_t fb_len =
              std::min<size_t>(args.count - pos, Impl::kSoaTileRows);
          const size_t fb = RunGroupedAggExactRowFallback(
              layout, specs, args, pos, fb_len, is_dense_req, eff_span,
              eff_miss_cap);
          if (fb == SIZE_MAX) return SIZE_MAX;
          return pos + fb;
        }
        const Impl::GroupAggVariant soa_var =
            is_dense_req
                ? (target_inl_mask != 0U ? Impl::GroupAggVariant::kDenseSoaInl
                                         : Impl::GroupAggVariant::kDenseSoa)
                : (target_inl_mask != 0U ? Impl::GroupAggVariant::kSoaInl
                                         : Impl::GroupAggVariant::kSoa);
        auto soa_fn = reinterpret_cast<Impl::GroupAggSoaFn>(
            resolve_fn(soa_var, target_inl_mask));
        if (soa_fn != nullptr) {
          alignas(64) array<int64_t, Impl::kSoaScratchWords> soa_buf{};
          alignas(64) array<uint32_t, Impl::kSoaTileRows> tile_gids{};
          while (pos < args.count) {
            const size_t chunk =
                std::min<size_t>(args.count - pos, Impl::kSoaTileRows);
            const Impl::GroupAggSoaDesc desc{
                .values = args.col_vals,
                .nulls = args.col_nulls,
                .offset = U64(args.offset + pos),
                .num_groups = U64(num_groups),
                .soa_buf = soa_buf.data(),
                .w0_per_agg = w0_arr.data(),
                .tile_gids = is_dense_req ? tile_gids.data() : nullptr,
                .dense_keys = args.dense_keys,
                .dense_key_nulls = args.dense_key_nulls,
                .dense_base = args.dense_base,
                .dense_span = eff_span,
                .dense_null_gid = uint64_t{args.dense_null_gid},
                .col_scales = args.col_scales,
            };
            record_exec(soa_var, chunk);
            const uint32_t* arg0 =
                is_dense_req ? args.dense_gids : (args.gids + pos);
            const uint64_t done =
                CallJit(soa_fn, arg0, U64(chunk), &desc, args.state_buf);
            if (done == UINT64_MAX) return SIZE_MAX;
            if (done == chunk) {
              pos += chunk;
              continue;
            }
            pos += static_cast<size_t>(done);
            // Exact replay of the failing tile (dense miss, K5b OOW,
            // TwoSum promotion, NaN, or i64 overflow).
            const size_t fb_len = chunk - static_cast<size_t>(done);
            const size_t fb = RunGroupedAggExactRowFallback(
                layout, specs, args, pos, fb_len, is_dense_req, eff_span,
                eff_miss_cap);
            if (fb == SIZE_MAX) return SIZE_MAX;
            pos += fb;
            if (fb < fb_len) return pos;
          }
          return pos;
        }
        if (pos > 0) return pos;
      }
    }
  }
  if (args.dense_keys != nullptr) {
    if (args.gids != nullptr || args.multiplicities != nullptr ||
        (args.dense_span > 0 && args.dense_gids == nullptr)) {
      reset_miss();
      return 0;
    }
    // Clamp `dense_span` at `INT64_MAX` so `uint64_t(key) - uint64_t(base)`
    // cannot wrap `INT64_MIN` into `[0, dense_span)` when `dense_base` sits
    // near `INT64_MAX`.
    const uint64_t max_nonwrap =
        (args.dense_base == std::numeric_limits<int64_t>::min())
            ? UINT64_MAX
            : (static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) -
               static_cast<uint64_t>(args.dense_base)) +
                  1ULL;
    const uint64_t eff_span = std::min<uint64_t>(args.dense_span, max_nonwrap);
    const uint32_t eff_miss_cap =
        (args.miss_rows != nullptr && args.miss_count != nullptr)
            ? args.miss_cap
            : 0U;
    if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
        !CheckGroupAggDenseDisjoint(impl_->group_agg_layout, specs, args,
                                    eff_span, eff_miss_cap)) {
      return 0;
    }
    auto dense_fn = reinterpret_cast<Impl::GroupAggDenseFn>(
        resolve_fn(Impl::GroupAggVariant::kDense));
    if (dense_fn == nullptr) {
      reset_miss();
      return 0;
    }
    reset_miss();
    record_exec(Impl::GroupAggVariant::kDense, args.count);
    const Impl::GroupAggDenseDesc desc{
        .values = args.col_vals,
        .nulls = args.col_nulls,
        .mapping = args.mapping,
        .weights = nullptr,
        .offset = U64(args.offset),
        .flags = 0,
        .dense_keys = args.dense_keys,
        .dense_key_nulls = args.dense_key_nulls,
        .dense_base = args.dense_base,
        .dense_span = eff_span,
        .dense_null_gid = uint64_t{args.dense_null_gid},
        .miss_rows = eff_miss_cap > 0 ? args.miss_rows : nullptr,
        .miss_count = eff_miss_cap > 0 ? args.miss_count : nullptr,
        .miss_cap = uint64_t{eff_miss_cap},
        .col_scales = args.col_scales,
    };
    return static_cast<size_t>(CallJit(dense_fn, args.dense_gids,
                                       U64(args.count), &desc, args.state_buf));
  }
  if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
      !CheckGroupAggDisjoint(impl_->group_agg_layout, specs, args.gids,
                             args.count, args.col_vals, args.col_nulls,
                             args.state_buf, args.mapping, args.offset,
                             args.multiplicities, args.encoding)) {
    return 0;
  }
  const uint64_t pf_flag =
      args.state_bytes > TileSizingOptions::kDefaultL2PerCoreBytes ? 2ULL
                                                                   : 0ULL;
  const uint64_t flags = static_cast<uint64_t>(args.encoding) | pf_flag;
  Impl::GroupAggVariant variant = Impl::GroupAggVariant::kExec;
  if (args.multiplicities != nullptr) {
    variant = Impl::GroupAggVariant::kWeighted;
  } else if (args.gids == nullptr && args.mapping == nullptr &&
             impl_->group_agg_enable_single) {
    variant = Impl::GroupAggVariant::kSingle;
  } else if (args.mapping != nullptr || args.gids == nullptr) {
    variant = Impl::GroupAggVariant::kGen;
  }
  auto fn = reinterpret_cast<Impl::GroupAggFn>(resolve_fn(variant));
  if (fn == nullptr) {
    reset_miss();
    return 0;
  }
  record_exec(variant, args.count);
  const Impl::GroupAggDesc desc{
      args.col_vals,    args.col_nulls, args.mapping,   args.multiplicities,
      U64(args.offset), flags,          args.col_scales};
  const uint64_t done =
      CallJit(fn, args.gids, U64(args.count), &desc, args.state_buf);
  if (variant == Impl::GroupAggVariant::kSingle && done != UINT64_MAX &&
      done < args.count) {
    auto gen_fn = reinterpret_cast<Impl::GroupAggFn>(
        resolve_fn(Impl::GroupAggVariant::kGen));
    if (gen_fn == nullptr) {
      return static_cast<size_t>(done);
    }
    const size_t rem = args.count - static_cast<size_t>(done);
    record_exec(Impl::GroupAggVariant::kGen, rem);
    const Impl::GroupAggDesc gen_desc{
        args.col_vals,       args.col_nulls,          args.mapping,
        args.multiplicities, U64(args.offset + done), flags,
        args.col_scales};
    const uint64_t rem_done =
        CallJit(gen_fn, args.gids, U64(rem), &gen_desc, args.state_buf);
    return rem_done == UINT64_MAX ? SIZE_MAX
                                  : static_cast<size_t>(done + rem_done);
  }
  return static_cast<size_t>(done);
}

const AggStateLayout& JitInt64Kernels::AggLayout() const noexcept {
  static const AggStateLayout kEmpty{};
  return impl_ ? impl_->group_agg_layout : kEmpty;
}

size_t JitInt64Kernels::RunFusedGroupedAggStage(
    const FusedGroupedAggArgs& args) const noexcept {
  auto reset_miss = [&]() noexcept {
    if (args.miss_count != nullptr) *args.miss_count = 0U;
    if (args.out_step_hits != nullptr) {
      std::fill_n(args.out_step_hits, args.num_star_steps, uint64_t{0});
    }
    if (args.out_step_null_rej != nullptr) {
      std::fill_n(args.out_step_null_rej, args.num_star_steps, uint64_t{0});
    }
  };
  reset_miss();
#ifndef TINYLAMB_HAS_LLVM
  (void)args;
  return 0;
#else
  if (!impl_ || !impl_->is_fused_grouped ||
      impl_->tier == jit_detail::JitCompileTier::kTierD || args.count == 0 ||
      args.count > Impl::kSoaTileRows || args.state_buf == nullptr ||
      args.num_groups == 0 || args.num_groups > Impl::kSoaMaxGroups ||
      impl_->fused_soa_stride == 0 ||
      args.num_groups * impl_->fused_soa_stride > Impl::kSoaScratchWords) {
    return 0;
  }
  const auto& keys = impl_->fused_group_keys;
  const auto& aggs = impl_->reduce_aggs;
  const auto& star_specs = impl_->fused_star_steps;
  const AggStateLayout& layout = impl_->group_agg_layout;
  if (args.num_star_steps != star_specs.size()) return 0;
  if (!star_specs.empty()) {
    if (args.star_steps == nullptr) return 0;
    for (size_t s = 0; s < star_specs.size(); ++s) {
      const auto& sp = star_specs[s];
      const auto& rt = args.star_steps[s];
      if (rt.keys == nullptr) return 0;
      if (sp.layout != StageProgram::HtLayout::kSingleton &&
          rt.table_ptr == nullptr) {
        return 0;
      }
      if (sp.layout == StageProgram::HtLayout::kFlatAoS16 &&
          (rt.param0 & (rt.param0 + 1ULL)) != 0ULL) {
        return 0;
      }
    }
  }
  if (impl_->reduce_expr_count > 0 && args.expr_inputs == nullptr &&
      args.expr_literals == nullptr) {
    return 0;
  }
  if (!impl_->e16_slot_eqs.empty()) {
    const int64_t* eq_lits =
        (!impl_->filtered && impl_->reduce_expr_count > 0 &&
         args.expr_literals != nullptr)
            ? args.expr_literals[0]
            : nullptr;
    if (eq_lits == nullptr ||
        std::ranges::any_of(impl_->e16_slot_eqs, [&](const auto& p) {
          return eq_lits[p.first] != eq_lits[p.second];
        })) {
      return 0;
    }
  }
  if (args.is_dense) {
    if (keys.size() != 1U || keys[0].is_double || args.dense_gids == nullptr ||
        args.dense_span == 0) {
      return 0;
    }
  } else {
    if (args.buckets == nullptr || args.bucket_mask == 0 ||
        (args.bucket_mask & (args.bucket_mask + 1ULL)) != 0ULL ||
        args.stored_keys == nullptr || args.stored_key_nulls == nullptr) {
      return 0;
    }
  }
  for (size_t k = 0; k < keys.size(); ++k) {
    if (keys[k].expr_index == StageGroupKeyBinding::kDirectInput) {
      if (args.direct_key_vals == nullptr ||
          args.direct_key_vals[k] == nullptr ||
          (keys[k].nullable && args.direct_key_nulls == nullptr)) {
        return 0;
      }
    }
  }
  for (size_t a = 0; a < aggs.size(); ++a) {
    const auto& sp = aggs[a].spec;
    if (IsDec64SumSpec(sp) &&
        (args.agg_col_scales == nullptr ||
         args.agg_col_scales[a] > Numeric128::kMaxScale)) {
      return 0;
    }
    if (aggs[a].expr_index == StageAggBinding::kDirectInput) {
      if (ReadsAggValue(sp.kind) && (args.direct_agg_vals == nullptr ||
                                     args.direct_agg_vals[a] == nullptr)) {
        return 0;
      }
      if (sp.nullable && sp.kind != JitStageAggKind::kCountStar &&
          args.direct_agg_nulls == nullptr) {
        return 0;
      }
    }
  }
  if (impl_->group_agg_uses_two_sum && !ExactF64Sum::CanUseTwoSum()) {
    return 0;
  }
  uint32_t inline_mask = 0;
  alignas(64) array<uint64_t, kMaxReduceStageAggs> w0_arr{};
  const auto cnt_i64 = static_cast<int64_t>(args.count);
  for (size_t a = 0; a < aggs.size(); ++a) {
    const auto& sp = aggs[a].spec;
    const auto& f = layout.fields[a];
    const bool is_dec64 = IsDec64SumSpec(sp);
    const uint8_t dec_sc = is_dec64 ? args.agg_col_scales[a] : uint8_t{0};
    bool seen_exact = false;
    bool seen_inline = false;
    for (size_t g = 0; g < args.num_groups; ++g) {
      const uint8_t* rec = args.state_buf + g * layout.record_bytes;
      if (f.has_count) {
        int64_t prior_cnt = 0;
        std::memcpy(&prior_cnt, rec + f.count_offset, sizeof(prior_cnt));
        if (prior_cnt > std::numeric_limits<int64_t>::max() - cnt_i64) {
          return 0;
        }
      }
      if (is_dec64) {
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U) {
          if (tag != kAggKindDec64 || rec[f.scale_offset] != dec_sc) return 0;
          uint64_t lo = 0, hi = 0;
          std::memcpy(&lo, rec + f.value_offset, sizeof(lo));
          std::memcpy(&hi, rec + f.high_offset, sizeof(hi));
          const auto prior = static_cast<platform::Int128>(
              (static_cast<platform::UInt128>(hi) << 64) |
              static_cast<platform::UInt128>(lo));
          if (AbsInt128(prior) >= kNumericSafePriorBound128) return 0;
        }
      } else if (AggStateLayout::IsDoubleExtreme(sp.kind)) {
        const uint8_t tag = f.has_tag ? (rec[f.tag_offset] & kAggKindMask) : 0U;
        if (f.has_tag && tag != 0U && tag != sp.meta_kind_byte) return 0;
        const bool prior_nan =
            f.has_nan_bit
                ? AggStateLayout::TestBit(rec, layout.nan_offset, f.nan_bit)
                : (f.has_tag ? ((rec[f.tag_offset] & kAggKindMask) == 4U)
                             : false);
        if (prior_nan) return 0;
      } else if (sp.kind == JitStageAggKind::kSumDouble) {
        if (f.has_tag) {
          const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
          if (tag != 0U && tag != 3U && tag != 5U) return 0;
        }
        const bool is_exact =
            !sp.lazy_exact_f64
                ? true
                : (f.has_tag ? ((rec[f.tag_offset] & kAggKindMask) == 5U)
                             : AggStateLayout::TestBit(rec, layout.exact_offset,
                                                       f.exact_bit));
        seen_exact |= is_exact;
        seen_inline |= !is_exact;
      } else if (f.has_tag && ReadsAggValue(sp.kind)) {
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U && tag != sp.meta_kind_byte) return 0;
      }
    }
    if (sp.kind == JitStageAggKind::kSumDouble) {
      if (seen_exact && seen_inline) return 0;
      if (seen_exact) {
        w0_arr[a] =
            (aggs[a].expr_index == StageAggBinding::kDirectInput &&
             args.selection == nullptr && star_specs.empty())
                ? PickSoaW0(args.direct_agg_vals[a],
                            sp.nullable ? args.direct_agg_nulls[a] : nullptr, 0,
                            args.count)
                : 31ULL;
      } else {
        inline_mask |= (uint32_t{1} << a);
      }
    }
  }
  uint32_t target_inl_mask = 0;
  if (inline_mask != 0U) {
    auto& mask_slot = impl_->fused_group_inl_mask[args.is_dense ? 1U : 0U];
    uint32_t compiled = mask_slot.load(std::memory_order_acquire);
    if (compiled == 0U) {
      uint32_t expected = 0U;
      compiled = mask_slot.compare_exchange_strong(expected, inline_mask,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)
                     ? inline_mask
                     : expected;
    }
    if (compiled != inline_mask) return 0;
    target_inl_mask = compiled;
  }
  bool all_nonnull = true;
  if (impl_->recipe) {
    for (size_t e = 0; e < impl_->reduce_expr_count && all_nonnull; ++e) {
      if (args.expr_inputs == nullptr || args.expr_inputs[e] == nullptr) {
        continue;
      }
      const uint32_t ni = impl_->recipe->programs[e].num_inputs;
      for (uint32_t s = 0; s < ni; ++s) {
        if (args.expr_inputs[e][s].nulls != nullptr) {
          all_nonnull = false;
          break;
        }
      }
    }
  }
  for (size_t k = 0; k < keys.size() && all_nonnull; ++k) {
    if (keys[k].expr_index == StageGroupKeyBinding::kDirectInput &&
        keys[k].nullable && args.direct_key_nulls[k] != nullptr) {
      all_nonnull = false;
    }
  }
  for (size_t a = 0; a < aggs.size() && all_nonnull; ++a) {
    if (aggs[a].expr_index == StageAggBinding::kDirectInput &&
        aggs[a].spec.nullable &&
        aggs[a].spec.kind != JitStageAggKind::kCountStar &&
        args.direct_agg_nulls[a] != nullptr) {
      all_nonnull = false;
    }
  }
  for (size_t s = 0; s < star_specs.size() && all_nonnull; ++s) {
    if (star_specs[s].key_nullable && args.star_steps[s].key_nulls != nullptr) {
      all_nonnull = false;
    }
  }
  if (all_nonnull && args.selection != nullptr && !star_specs.empty()) {
    for (size_t i = 0; i < args.count; ++i) {
      if (args.selection[i] == kNullRowIndex) {
        all_nonnull = false;
        break;
      }
    }
  }
  const uint8_t var_idx =
      static_cast<uint8_t>((all_nonnull ? 4U : 0U) | (args.is_dense ? 2U : 0U) |
                           (target_inl_mask != 0U ? 1U : 0U));
  const auto var = static_cast<Impl::FusedGroupAggVariant>(var_idx);
  const size_t vidx = static_cast<size_t>(var);
  Impl::FusedGroupAggFn fn =
      impl_->fused_group_fns[vidx].load(std::memory_order_acquire);
  if (fn == nullptr) {
    fn = impl_->EnsureFusedGroupAggFn(var, target_inl_mask);
    if (fn == nullptr) return 0;
  }
  if (impl_->fused_group_jits[vidx]) {
    impl_->fused_group_jits[vidx]->RecordExecution(args.count);
  }
  const size_t stride = impl_->fused_soa_stride;
  alignas(64) array<uint64_t, Impl::kSoaScratchWords> soa_buf;
  std::memset(soa_buf.data(), 0, args.num_groups * stride * sizeof(uint64_t));
  array<size_t, kMaxReduceStageAggs> slot_off{};
  array<size_t, kMaxReduceStageAggs> slot_cnt{};
  array<uint8_t, kMaxReduceStageAggs> slot_mode{};  // 0=other, 1=inl, 2=win
  bool any_inline_sum = false;
  {
    size_t off = 0;
    for (size_t a = 0; a < aggs.size(); ++a) {
      const auto& sp = aggs[a].spec;
      slot_off[a] = off;
      if (sp.kind == JitStageAggKind::kSumDouble) {
        slot_cnt[a] = 3;
        const bool is_inl =
            sp.lazy_exact_f64 && ((target_inl_mask >> a) & 1U) != 0U;
        slot_mode[a] = is_inl ? 1U : 2U;
        any_inline_sum |= is_inl;
      } else if (sp.kind == JitStageAggKind::kSumInt64) {
        slot_cnt[a] = 2;
      } else if (IsAggExtreme(sp.kind)) {
        slot_cnt[a] = 1;
      }
      off += slot_cnt[a] + 1U;
    }
  }
  if (any_inline_sum) {
    for (size_t g = 0; g < args.num_groups; ++g) {
      uint64_t* p = soa_buf.data() + g * stride;
      const uint8_t* rec = args.state_buf + g * layout.record_bytes;
      for (size_t a = 0; a < aggs.size(); ++a) {
        if (slot_mode[a] != 1U) continue;
        const auto& f = layout.fields[a];
        const bool empty =
            f.has_tag
                ? ((rec[f.tag_offset] & kAggKindMask) == 0U)
                : (f.has_count
                       ? (AggStateLayout::LoadI64(rec, f.count_offset) == 0)
                       : !AggStateLayout::TestBit(rec, layout.non_empty_offset,
                                                  f.non_empty_bit));
        if (empty) {
          p[slot_off[a]] = 0x8000000000000000ULL;
        } else {
          std::memcpy(&p[slot_off[a]], rec + f.value_offset, sizeof(uint64_t));
        }
      }
    }
  }
  const uint32_t eff_miss_cap =
      (args.miss_rows != nullptr && args.miss_count != nullptr) ? args.miss_cap
                                                                : 0U;
  const Impl::FusedMissDesc miss_desc{
      .rows = eff_miss_cap > 0 ? args.miss_rows : nullptr,
      .count = eff_miss_cap > 0 ? args.miss_count : nullptr,
      .cap = uint64_t{eff_miss_cap},
  };
  const Impl::FusedTableDesc table_desc{
      .dense_gids = args.dense_gids,
      .dense_base = args.dense_base,
      .dense_span = args.dense_span,
      .dense_null_gid = uint64_t{args.dense_null_gid},
      .buckets = args.buckets,
      .bucket_mask = args.bucket_mask,
      .stored_keys = args.stored_keys,
      .stored_key_nulls = args.stored_key_nulls,
  };
  const Impl::FusedGroupAggDesc desc{
      .expr_inputs = args.expr_inputs,
      .expr_literals = args.expr_literals,
      .direct_key_vals = args.direct_key_vals,
      .direct_key_nulls = args.direct_key_nulls,
      .direct_agg_vals = args.direct_agg_vals,
      .direct_agg_nulls = args.direct_agg_nulls,
      .agg_col_scales = args.agg_col_scales,
      .selection = args.selection,
      .table = &table_desc,
      .miss = eff_miss_cap > 0 ? &miss_desc : nullptr,
      .w0_per_agg = w0_arr.data(),
      .star_steps = star_specs.empty() ? nullptr : args.star_steps,
      .out_step_hits = star_specs.empty() ? nullptr : args.out_step_hits,
      .out_step_null_rej =
          star_specs.empty() ? nullptr : args.out_step_null_rej,
  };
  const uint64_t done = CallJit(fn, &desc, soa_buf.data(), U64(args.count));
  if (done != U64(args.count)) {
    reset_miss();
    return 0;
  }
  for (size_t g = 0; g < args.num_groups; ++g) {
    const uint64_t* scratch = soa_buf.data() + g * stride;
    uint8_t* rec = args.state_buf + g * layout.record_bytes;
    for (size_t a = 0; a < aggs.size(); ++a) {
      const auto& sp = aggs[a].spec;
      const auto& f = layout.fields[a];
      const uint64_t* w = scratch + slot_off[a];
      const uint64_t meta = w[slot_cnt[a]];
      const uint64_t rows = slot_mode[a] == 2U ? (meta & UINT32_MAX) : meta;
      uint64_t prior_count = 0;
      if (f.has_count) {
        std::memcpy(&prior_count, rec + f.count_offset, sizeof(prior_count));
        const uint64_t new_count = prior_count + rows;
        std::memcpy(rec + f.count_offset, &new_count, sizeof(new_count));
      }
      if (!ReadsAggValue(sp.kind) || rows == 0ULL) continue;
      if (slot_mode[a] == 1U) {
        std::memcpy(rec + f.value_offset, &w[0], sizeof(uint64_t));
        if (f.has_tag) {
          rec[f.tag_offset] = 3U;
        } else if (f.needs_non_empty_bit) {
          AggStateLayout::SetBit(rec, layout.non_empty_offset, f.non_empty_bit);
        }
      } else if (slot_mode[a] == 2U) {
        const auto flags = static_cast<uint8_t>(
            ExactF64Sum::kFlagSeen |
            ((meta >> 32) != 0ULL ? ExactF64Sum::kFlagNonNegativeZero : 0U));
        ExactF64Sum* dst = nullptr;
        std::memcpy(&dst, rec + f.value_offset, sizeof(dst));
        if (!ExactF64Sum::TryAddWindow3(dst, static_cast<int>(w0_arr[a]),
                                        static_cast<int64_t>(w[0]),
                                        static_cast<int64_t>(w[1]),
                                        static_cast<int64_t>(w[2]), flags)) {
          return SIZE_MAX;
        }
        if (f.needs_non_empty_bit) {
          AggStateLayout::SetBit(rec, layout.non_empty_offset, f.non_empty_bit);
        }
      } else {
        const uint8_t tag = f.has_tag ? rec[f.tag_offset] : 0U;
        const bool first =
            f.has_tag
                ? ((tag & kAggKindMask) == 0U)
                : (f.has_count
                       ? (prior_count == 0ULL)
                       : !AggStateLayout::TestBit(rec, layout.non_empty_offset,
                                                  f.non_empty_bit));
        if (sp.kind == JitStageAggKind::kSumInt64) {
          platform::UInt128 delta = 0;
          std::memcpy(&delta, w, sizeof(delta));
          platform::UInt128 prior = 0;
          if (!first) {
            uint64_t lo = 0, hi = 0;
            std::memcpy(&lo, rec + f.value_offset, sizeof(lo));
            std::memcpy(&hi, rec + f.high_offset, sizeof(hi));
            prior = (static_cast<platform::UInt128>(hi) << 64) | lo;
          }
          const platform::UInt128 total = prior + delta;
          const auto lo = static_cast<uint64_t>(total);
          const auto hi = static_cast<uint64_t>(total >> 64);
          std::memcpy(rec + f.value_offset, &lo, sizeof(lo));
          std::memcpy(rec + f.high_offset, &hi, sizeof(hi));
          if (IsDec64SumSpec(sp) && first) {
            rec[f.scale_offset] = args.agg_col_scales[a];
          }
        } else {
          uint64_t old_bits = 0;
          std::memcpy(&old_bits, rec + f.value_offset, sizeof(old_bits));
          const uint64_t now_bits = w[0];
          bool take = first;
          if (!take) {
            if (sp.kind == JitStageAggKind::kMinInt64) {
              take = static_cast<int64_t>(now_bits) <
                     static_cast<int64_t>(old_bits);
            } else if (sp.kind == JitStageAggKind::kMaxInt64) {
              take = static_cast<int64_t>(now_bits) >
                     static_cast<int64_t>(old_bits);
            } else {
              double af = 0.0, bf = 0.0;
              std::memcpy(&af, &now_bits, sizeof(af));
              std::memcpy(&bf, &old_bits, sizeof(bf));
              take = sp.kind == JitStageAggKind::kMinDouble ? (af < bf)
                                                            : (af > bf);
            }
          }
          if (take) {
            std::memcpy(rec + f.value_offset, &now_bits, sizeof(now_bits));
          }
        }
        if (f.has_tag && sp.meta_kind_byte != 0U) {
          if (first) rec[f.tag_offset] = sp.meta_kind_byte;
        } else if (f.needs_non_empty_bit) {
          AggStateLayout::SetBit(rec, layout.non_empty_offset, f.non_empty_bit);
        }
      }
    }
  }
  return args.count;
#endif
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
