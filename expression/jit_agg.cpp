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
  fn->addFnAttr(Attr::NoUnwind);
  fn->addFnAttr(Attr::WillReturn);
  fn->addParamAttr(1, Attr::NoUndef);
  if (desc_bytes > 0) {
    SetParamNonNullAlignDeref(fn, 2, alignof(void*), desc_bytes);
  } else {
    SetParamNonNullAlign(fn, 2, alignof(void*));
  }
  // Callers may pass a std::array<uint8_t, N> in tests, so keep align = 1.
  SetParamNonNullAlignDeref(fn, 3, /*align_bytes=*/1, layout.record_bytes);
  if (!has_exact_sum) {
    SetFunctionMemoryEffects(
        fn, HelperMemoryEffects(MR::ModRef, other_writes ? MR::ModRef : MR::Ref,
                                prefetches ? MR::ModRef : MR::NoModRef));
    fn->addFnAttr(Attr::NoSync);
    fn->addFnAttr(Attr::NoFree);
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
  Val* null_gid = Trunc(u, dense_null_gid, u.i32);
  Val* vec_len = u.And(count, u.I64(~uint64_t{W - 1U}));
  auto require = [&](Val* ok) {
    BB* next = u.BB(fn, "dk.in");
    CBr(u, ok->getType()->isVectorTy() ? u.b.CreateAndReduce(ok) : ok, next,
        miss_bb, u.LikelyWeights());
    SetIP(u, next);
  };
  auto probe = [&](unsigned width, bool nullable, Val* begin, Val* end,
                   const char* tag) {
    auto splat = [&](Val* v) { return width > 1U ? Splat(u, width, v) : v; };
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
                VecTy(u.i32, width), Gep(u, u.i32, dense_gids, slot),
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
  CBr(u, IsNotNullP(u, dense_key_nulls), null_bb, dense_bb,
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
  vector<SoaAggSlot> slots(specs.size());
  const SoaSlotLayout sl = BuildSoaAggSlots(
      specs.size(), [&](size_t a) -> const auto& { return specs[a]; },
      inline_mask, slots.data());
  if (!sl.ok) return false;
  const size_t stride = sl.stride;
  const size_t num_k5b = sl.num_k5b;
  const size_t num_inl = sl.num_inl;
  const size_t col_ptrs = sl.col_ptrs;
  const bool any_nullable = sl.any_nullable;
  const bool any_dec64 = sl.any_dec64;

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
    EmitBailIf(fn, bad, bail_bb, tag);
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
    EmitSoaCheckAndWindow(fn, width, slots[a], kind, x.valid, x.raw,
                          slots[a].window_sum ? window_base(a) : nullptr,
                          bail_bb, "soa.ord", "soa.win", &x.k5b, &x.meta);
    return x;
  };
  auto commit = [&](size_t a, const Lanes& x, unsigned k, Val* group) {
    auto lane = [&](Val* v) {
      return v != nullptr && v->getType()->isVectorTy()
                 ? u.b.CreateExtractElement(v, u.I64(k))
                 : v;
    };
    if (slots[a].window_sum) {
      const K5bWindowState sk{lane(x.k5b.l0), lane(x.k5b.l1), lane(x.k5b.l2)};
      EmitSoaSlotUpdate(fn, group, slots[a], specs[a].kind, nullptr, nullptr,
                        &sk, lane(x.meta), bail_bb, "soa.sum");
      return;
    }
    EmitSoaSlotUpdate(fn, group, slots[a], specs[a].kind, lane(x.valid),
                      lane(x.raw), nullptr, nullptr, bail_bb, "soa.sum");
  };
  // Every batch reads its aggregates for `width` rows and then scatters them
  // lane by lane, so only one batch's vectors are live at a time.
  static constexpr array<StageProgram::Op, 2> kSoaOps{
      StageProgram::Op{.kind = StageProgram::OpKind::kHtUpsertHit},
      StageProgram::Op{.kind = StageProgram::OpKind::kAggUpdate},
  };
  auto accumulate = [&](unsigned width, Val* begin, Val* end, const char* tag,
                        span<const vector<size_t>> batches) {
    EmitRegion(
        width, fn, kSoaOps, begin, end, {}, tag,
        RegionHooks{
            .begin = [&](RegionValueEnv& env) {
              env.row = folded_offset ? env.lane : u.Add(offset, env.lane);
            },
            .ht_upsert_hit = [&](const StageProgram::Op&, RegionValueEnv& env) {
              env.gid = EmitLaneLoad(width, u.i32, gids, env.lane);
              env.group_ptr =
                  width == 1U ? scratch_of(u.Z64(env.gid)) : nullptr;
            },
            .agg_update = [&](const StageProgram::Op&, RegionValueEnv& env) {
              for (const auto& batch : batches) {
                vector<Lanes> x;
                for (const size_t a : batch)
                  x.push_back(read(a, width, env.row));
                for (unsigned k = 0; k < width; ++k) {
                  Val* group = env.group_ptr
                                   ? env.group_ptr
                                   : scratch_of(u.Z64(u.b.CreateExtractElement(
                                         env.gid, u.I64(k))));
                  for (size_t i = 0; i < batch.size(); ++i)
                    commit(batch[i], x[i], k, group);
                }
              }
            },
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
    // 1 K5b window per chunk) over the caller-tiled slice (`<= kSoaTileRows`)
    // so LICM does not hoist and spill every chunk's column pointers across an
    // outer tile loop while keeping every inner loop free of invariant reloads
    // and atomic on bailout before Phase 3.
    const vector<vector<size_t>> chunks = PlanAggPointerChunks(
        specs.size(), 3U,
        [&](size_t a) {
          return size_t{cols.HasNulls(a)} +
                 size_t{ReadsAggValue(specs[a].kind)} +
                 size_t{slots[a].window_sum};
        },
        [&](size_t a) { return slots[a].window_sum; });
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
      Val* cur = u.I64(0);
      if (!chunk_inl && chunk_k5b) {
        Val* ve = u.And(count, u.I64(~uint64_t{W - 1U}));
        const vector<vector<size_t>> vb = {chunk};
        accumulate(W, u.I64(0), ve, "soa.v", vb);
        cur = ve;
      }
      vector<vector<size_t>> sb;
      for (const size_t a : chunk) sb.push_back({a});
      accumulate(1U, cur, count, "soa.s", sb);
    }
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
  DisableFnLoopVectorization(*fn);
  return true;
}

namespace {
// Adds `raw` to the promoted sum stored at `value_ptr` without inlining the
// digit loop; `TinylambExactAddBits` is `preserve_mostcc`.
void EmitColdExactAdd(IrUnit& u, Val* value_ptr, Val* raw) {
  Val* ok =
      EmitCallExactAddBits(u, u.Load(u.ptr, value_ptr), raw, /*cold=*/true);
  EmitIfThen(
      u, u.Eq(ok, u.I64(0)), "allocation_failed",
      [&] { Ret(u, u.I64(UINT64_MAX)); }, u.UnlikelyWeights());
}

void EmitPrefetchRecord(IrUnit& u, const AggRecordIr& rec) {
  EmitPrefetch(u, rec.rec, true, 3);
  if (rec.layout.record_bytes > 64)
    EmitPrefetch(u, rec.At(rec.layout.record_bytes - 1), true, 3);
}

// Reads a `GroupAggDesc` word that only a cold path of a row loop needs.
// Volatile keeps LICM from hoisting it, which would cost the hot path a
// register or a spill slot.
Val* EmitColdDescWord(IrUnit& u, Val* desc, Ty* ty, uint64_t word) {
  auto* v = u.LoadAt(ty, desc, u.I64(word));
  v->setVolatile(true);
  return v;
}

// Queues the untouched tile row `row` for the caller's scalar path and branches
// to `next`; continues in a new block when there is no fallback list or it is
// full. Adds the list pointers it reads through to `bases`.
void EmitQueueRejectedRow(IrUnit& u, LFn* fn, Val* desc, Val* row, BB* next,
                          vector<const Val*>* bases) {
  BB* push = u.BB(fn, "reject.push");
  BB* stop = u.BB(fn, "reject.stop");
  constexpr uint64_t kMax = JitInt64Kernels::Impl::kMaxFallbackRows;
  Val* list = EmitColdDescWord(u, desc, u.ptr, 8);
  // A missing list reads as a full one.
  Val* used_ptr =
      u.Sel(IsNullP(u, list),
            EmitConstArrayGlobal<uint64_t>(u, "ga.fbmax", kMax), list);
  Val* used = u.Load(u.i64, used_ptr);
  bases->insert(bases->end(), {list, used_ptr});
  CBr(u, u.Ult(used, u.I64(kMax)), push, stop, u.LikelyWeights());
  SetIP(u, push);
  Val* slot = u.Add(used, u.I64(1));
  u.StoreAt(u.i64, row, list, slot);
  u.Store(slot, list);
  Br(u, next);
  SetIP(u, stop);
}

// Longest lazy list whose per-row steps are emitted straight-line.
constexpr size_t kMaxUnrolledLazySums = 8;
}  // namespace

// Row-atomic pass for a list with more lazily exact SUM(DOUBLE)s than the undo
// log covers: applies all of them for each row of `[0, count)`, or none when
// one cannot stay inline (such a row is queued, or ends the pass). Returns the
// logical row after the visited prefix. Each row validates every sum, then
// commits every sum, reading column pointers where they are used so that they
// are never all live at once. Already-promoted sums, whose update calls out,
// come last.
Val* CodegenBuilder::EmitRowAtomicLazySums(span<const JitGroupAggSpec> specs,
                                           const AggStateLayout& layout,
                                           span<const size_t> lazy, Val* count,
                                           Val* gid_base, bool is_entry,
                                           bool has_fallback,
                                           vector<const Val*>* in_bases,
                                           vector<const Val*>* miss_bases) {
  LFn* fn = CurBB(u)->getParent();
  Val *desc = fn->getArg(2), *state_buf = fn->getArg(3);
  auto desc_word = [&](Ty* ty, uint64_t w) {
    Val* v = u.LoadAt(ty, desc, u.I64(w));
    if (ty == u.ptr) in_bases->push_back(v);
    return v;
  };

  // Straight-line while the code stays small, else a loop over the sums.
  const bool unrolled = lazy.size() <= kMaxUnrolledLazySums;
  // A per-sum constant, indexed by the position `j` in `lazy`. A rolled loop
  // computes it when it is affine in `j` and else takes it from bits
  // `[shift, shift + width)` of the sum's `meta` word, which then also holds
  // one bit per `SumSet` below.
  struct PerSum {
    vector<uint64_t> v;
    unsigned shift, width;
    bool affine{true};
  };
  Val* meta = nullptr;  // Of the current sum, null when no loop needs it.
  vector<uint64_t> meta_words(lazy.size(), 0);
  bool use_meta = false;
  auto per_sum = [&](unsigned shift, unsigned width, auto&& of) {
    PerSum c{.v = {}, .shift = shift, .width = width};
    for (const size_t a : lazy) c.v.push_back(of(a));
    for (size_t j = 0; j < c.v.size(); ++j) {
      CHECK_MSG((c.v[j] >> width) == 0U, "per-sum constant out of range");
      meta_words[j] |= c.v[j] << c.shift;
      if (j >= 2U && c.v[j] - c.v[j - 1U] != c.v[1] - c.v[0]) c.affine = false;
    }
    use_meta |= !unrolled && !c.affine;
    return c;
  };
  auto at = [&](const PerSum& c, Val* j) -> Val* {
    if (const auto* k = llvm::dyn_cast<llvm::ConstantInt>(j))
      return u.I64(c.v[k->getZExtValue()]);
    if (c.affine) return u.Add(u.Mul(j, u.I64(c.v[1] - c.v[0])), u.I64(c.v[0]));
    return u.And(u.LShr(meta, u.I64(c.shift)),
                 u.I64((uint64_t{1} << c.width) - 1U));
  };
  const auto& fields = layout.fields;
  const PerSum value_off =
      per_sum(0, 16, [&](size_t a) { return fields[a].value_offset; });
  // Bits 16 to 23 hold the flags, where a 32-bit immediate reaches them.
  unsigned flag_bit = 16;
  // A sum without a count aliases its value, which is loaded but not used.
  const PerSum count_off = per_sum(32, 16, [&](size_t a) {
    return fields[a].has_count ? fields[a].count_offset
                               : fields[a].value_offset;
  });
  const PerSum col = per_sum(48, 16, [](size_t a) { return a; });
  const PerSum non_empty_bit =
      per_sum(24, 8, [&](size_t a) { return fields[a].non_empty_bit; });
  auto test_bit = [&](Val* mask, Val* j) {
    return u.Ne(u.And(u.LShr(mask, j), u.I64(1)), u.I64(0));
  };
  llvm::GlobalVariable* meta_table = nullptr;
  // Runs `body(j, state)` for every sum.
  auto for_each_sum = [&](vector<Val*> state, const char* tag,
                          auto&& body) -> vector<Val*> {
    if (unrolled) {
      for (size_t j = 0; j < lazy.size(); ++j)
        state = body(static_cast<Val*>(u.I64(j)), state);
      return state;
    }
    return EmitLoopRegion<1U>(
        fn, u.I64(0), u.I64(lazy.size()), state, tag,
        [&](Val* j, llvm::ArrayRef<llvm::PHINode*> st) {
          if (meta_table != nullptr) meta = u.LoadAt(u.i64, meta_table, j);
          return body(j, vector<Val*>(st.begin(), st.end()));
        },
        /*nuw_step=*/true, /*disable_vec_unroll=*/true);
  };
  // The column pointer of sum `j`. Volatile keeps LICM from hoisting all of
  // them out of the row loop when `j` is a constant.
  auto load_col_ptr = [&](Val* arr, Val* j) {
    auto* p = u.LoadAt(u.ptr, arr, at(col, j));
    p->setVolatile(unrolled);
    in_bases->push_back(p);
    return p;
  };
  // The sums that satisfy a predicate.
  struct SumSet {
    uint64_t mask{0};
    bool none{true}, all{true};
    unsigned meta_bit{0};
  };
  auto sums_where = [&](auto&& pred) {
    SumSet set;
    set.meta_bit = flag_bit++;
    for (size_t j = 0; j < lazy.size(); ++j) {
      const bool in = pred(lazy[j]);
      set.mask |= uint64_t{in} << j;
      meta_words[j] |= uint64_t{in} << set.meta_bit;
      set.none &= !in;
      set.all &= in;
    }
    return set;
  };
  auto in_set = [&](const SumSet& set, Val* j) -> Val* {
    if (set.none || set.all) return set.all ? BTrue(u) : BFalse(u);
    return use_meta ? test_bit(meta, u.I64(set.meta_bit))
                    : test_bit(u.I64(set.mask), j);
  };
  const SumSet nullable =
      sums_where([&](size_t a) { return specs[a].nullable; });
  const SumSet logical_in =
      sums_where([&](size_t a) { return is_entry || specs[a].logical; });
  const SumSet counted =
      sums_where([&](size_t a) { return fields[a].has_count; });
  // Header bits are allocated in list order, so the sums' non-empty bits are
  // contiguous (and set at once) unless another aggregate or a counted sum sits
  // between them.
  const bool dense_bits = counted.none && non_empty_bit.affine &&
                          non_empty_bit.v[1] - non_empty_bit.v[0] == 1U;
  const bool carry_hdr = !dense_bits && !counted.all;
  if (use_meta) {
    meta_table = EmitConstArrayGlobal<uint64_t>(u, "ga.lz", meta_words);
    // LLVM would turn a flag test of a constant table into a test of `1 << j`
    // against a mask, which needs a register of its own in the loop.
    meta_table->setConstant(false);
    in_bases->push_back(meta_table);
  }

  Val* zero = u.I64(0);
  Val* vals_arr = desc_word(u.ptr, 0);
  Val* nulls_arr = nullable.none ? nullptr : desc_word(u.ptr, 1);
  Val* mapping = logical_in.all ? nullptr : desc_word(u.ptr, 2);
  Val* offset = desc_word(u.i64, 4);
  Val* row_end = u.Add(offset, count);
  Val* pf_end = nullptr;
  if (is_entry) {
    // Prefetch `gids[i + 8]`'s record only when `state_bytes > L2`. The empty
    // range ends at `offset`, not at 0: LLVM would split a select of 0 back
    // into a flag and a bound, both live in the row loop.
    Val* can_pf = u.Ne(u.And(desc_word(u.i64, 5), u.I64(2)), zero);
    pf_end = u.Sel(u.And(can_pf, u.Ult(u.I64(8), count)),
                   u.Sub(row_end, u.I64(8)), offset);
  }
  auto record_of = [&](Val* gid) {
    return AggRecordIr{
        u, layout,
        Gep(u, u.i8, state_buf, u.Mul(gid, u.I64(layout.record_bytes)))};
  };

  BB* pre = CurBB(u);
  BB* loop = u.BB(fn, "ga.ul");
  BB* body = u.BB(fn, "ga.ul.b");
  BB* reject = u.BB(fn, "reject");
  BB* latch = u.BB(fn, "ga.ul.n");
  BB* done = u.BB(fn, "ga.ul.d");
  Br(u, loop);
  SetIP(u, loop);
  auto* logical = u.b.CreatePHI(u.i64, 2, "logical_row");
  logical->addIncoming(offset, pre);
  CBr(u, u.Ne(logical, row_end), body, done);
  SetIP(u, body);
  Val* physical =
      mapping == nullptr
          ? static_cast<Val*>(logical)
          : u.IfElse(
                IsNullP(u, mapping), "row", [&]() -> Val* { return logical; },
                [&] { return PhysicalRow(mapping, logical); });
  auto row_of = [&](Val* j) -> Val* {
    if (logical_in.none) return physical;
    return u.Sel(in_set(logical_in, j), logical, physical);
  };
  auto load_gid = [&](Val* row) {
    return u.Z64(u.LoadAt(u.i32, gid_base, row));
  };
  const AggRecordIr rec = record_of(load_gid(logical));
  if (pf_end != nullptr) {
    EmitIfThen(u, u.Ult(logical, pf_end), "ga.pf", [&] {
      EmitPrefetchRecord(u, record_of(load_gid(u.Add(logical, u.I64(8)))));
    });
  }
  auto field = [&](const PerSum& off, Val* j) {
    return Gep(u, u.i8, rec.rec, at(off, j));
  };
  auto raw_of = [&](Val* j) {
    return u.LoadAt(u.i64, load_col_ptr(vals_arr, j), row_of(j));
  };
  Val* hdr = rec.Load64(0);
  const uint64_t exact_bit0 = fields[lazy[0]].exact_bit;
  auto is_exact = [&](Val* h, Val* j) {
    return test_bit(h, u.Add(j, u.I64(exact_bit0)));
  };
  auto count_of = [&](Val* j) -> Val* {
    return counted.none ? nullptr : u.Load(u.i64, field(count_off, j));
  };
  auto is_empty = [&](Val* h, Val* j, Val* cnt) -> Val* {
    if (counted.all) return u.Eq(cnt, zero);
    Val* unset = u.Not(test_bit(h, at(non_empty_bit, j)));
    if (counted.none) return unset;
    return u.Sel(in_set(counted, j), u.Eq(cnt, zero), unset);
  };
  auto not_null = [&](Val* j) -> Val* {
    return u.Not(IsNull(load_col_ptr(nulls_arr, j), row_of(j), nullptr, nullptr,
                        false, /*rotate=*/!unrolled));
  };
  auto valid_of = [&](Val* j) -> Val* {
    if (nullable.none) return BTrue(u);
    if (nullable.all) return not_null(j);
    return u.IfElse(
        in_set(nullable, j), "ga.ul.nn", [&] { return not_null(j); },
        [&]() -> Val* { return BTrue(u); });
  };
  auto stays_inline = [&](Val* j, Val* cnt) -> Val* {
    Val* raw = raw_of(j);
    return u.IfElse(
        is_empty(hdr, j, cnt), "ga.ul.e",
        [&] { return EmitIsFiniteBits(u, raw); },
        [&] {
          return EmitInlineSumStep(u, u.Load(u.i64, field(value_off, j)), raw,
                                   nullptr)
              .second;
        });
  };
  Val* valid_mask = for_each_sum(
      {zero}, "ga.ul.p1", [&](Val* j, const vector<Val*>& st) -> vector<Val*> {
        return {u.IfElse(
            valid_of(j), "ga.ul.v",
            [&]() -> Val* {
              Val* cnt = count_of(j);
              Val* ok = u.IfElse(
                  is_exact(hdr, j), "ga.ul.x",
                  [&]() -> Val* { return BTrue(u); },
                  [&] { return stays_inline(j, cnt); });
              if (cnt != nullptr) {
                // The count is at INT64_MAX, tested without that constant,
                // which would hold a register across the loop.
                Val* full = u.And(in_set(counted, j),
                                  u.Slt(u.Add(cnt, u.I64(1)), zero));
                ok = u.And(ok, u.Not(full));
              }
              EmitBailIf(fn, u.Not(ok), reject, "ga.ul.ok");
              return u.Or(st[0], u.Shl(u.I64(1), j));
            },
            [&]() -> Val* { return st[0]; })};
      })[0];
  BB* commit = u.BB(fn, "ga.ul.p2e");
  CBr(u, u.Ne(valid_mask, zero), commit, latch);
  SetIP(u, commit);
  // A sum only sets its own non-empty bit, so the header being built still
  // tells whether a later sum is empty and `hdr` need not stay live.
  const auto hdr_out = for_each_sum(
      carry_hdr ? vector<Val*>{hdr} : vector<Val*>{}, "ga.ul.p2",
      [&](Val* j, const vector<Val*>& st) -> vector<Val*> {
        Val* cur = carry_hdr ? st[0] : hdr;
        // Returns the header with the sum's non-empty bit.
        auto apply = [&]() -> Val* {
          Val* cnt = count_of(j);
          EmitIfThen(u, u.Not(is_exact(cur, j)), "ga.ul.st", [&] {
            Ty* f64 = u.b.getDoubleTy();
            Val* raw = raw_of(j);
            Val* p = field(value_off, j);
            Val* sum = u.b.CreateFAdd(u.Load(f64, p), BCast(u, raw, f64));
            u.Store(u.Sel(is_empty(cur, j, cnt), raw, BCast(u, sum, u.i64)), p);
          });
          return u.IfElse(
              in_set(counted, j), "ga.ul.c",
              [&]() -> Val* {
                if (cnt != nullptr)
                  u.Store(u.Add(cnt, u.I64(1)), field(count_off, j));
                return cur;
              },
              [&]() -> Val* {
                return u.Or(cur, u.Shl(u.I64(1), at(non_empty_bit, j)));
              });
        };
        Val* next = u.IfElse(test_bit(valid_mask, j), "ga.ul.a", apply,
                             [&] { return cur; });
        return carry_hdr ? vector<Val*>{next} : vector<Val*>{};
      });
  if (carry_hdr) hdr = hdr_out[0];
  if (dense_bits) {
    u.Store(u.Or(hdr, u.Shl(valid_mask, u.I64(non_empty_bit.v[0]))), rec.rec);
  } else if (carry_hdr) {
    u.Store(hdr, rec.rec);
  }
  Val* exact_mask = u.And(valid_mask, u.LShr(hdr, u.I64(exact_bit0)));
  EmitIfThen(u, u.Ne(exact_mask, zero), "ga.ul.xa", [&] {
    for_each_sum({}, "ga.ul.xa",
                 [&](Val* j, const vector<Val*>&) -> vector<Val*> {
                   EmitIfThen(u, test_bit(exact_mask, j), "ga.ul.xs", [&] {
                     EmitColdExactAdd(u, field(value_off, j), raw_of(j));
                   });
                   return {};
                 });
  });
  Br(u, latch);
  SetIP(u, latch);
  logical->addIncoming(u.Add(logical, u.I64(1)), latch);
  Br(u, loop);
  SetIP(u, reject);
  if (has_fallback) {
    EmitQueueRejectedRow(u, fn, desc,
                         u.Sub(logical, EmitColdDescWord(u, desc, u.i64, 4)),
                         latch, miss_bases);
  }
  Br(u, done);
  SetIP(u, done);
  return logical;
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
  // Wide lists apply already-promoted `ExactF64Sum` rows after every inline
  // update so no XMM candidate is live across `TinylambExactAddBits`.
  const bool defer_exact = specs.size() > 4U;
  const bool has_sum_double = std::ranges::any_of(
      specs, [](const auto& s) { return s.kind == Agg::kSumDouble; });
  const bool any_dec64 = std::ranges::any_of(specs, IsDec64SumSpec);
  vector<size_t> lazy_indices;
  vector<size_t> non_lazy_indices;
  for (size_t a = 0; a < specs.size(); ++a) {
    if (specs[a].kind == Agg::kSumDouble && specs[a].lazy_exact_f64) {
      lazy_indices.push_back(a);
    } else {
      non_lazy_indices.push_back(a);
    }
  }
  const bool any_lazy_sum = !lazy_indices.empty();
  const bool any_fp_extreme = std::ranges::any_of(specs, [](const auto& s) {
    return AggStateLayout::IsDoubleExtreme(s.kind);
  });
  size_t col_ptrs = 0;
  for (size_t a = 0; a < specs.size(); ++a) {
    col_ptrs += size_t{specs[a].nullable && specs[a].kind != Agg::kCountStar} +
                size_t{ReadsAggValue(specs[a].kind)};
  }
  using Impl = JitInt64Kernels::Impl;
  const bool hoist_all = col_ptrs < (is_dense_mode ? 3U : 4U) &&
                         !(!is_entry && !weighted && !is_dense_mode &&
                           specs.size() >= 4U && col_ptrs >= 3U);
  const bool tile_split_lazy = !hoist_all && !weighted && !is_dense_mode &&
                               !any_dec64 && defer_exact && any_lazy_sum &&
                               lazy_indices.size() <= Impl::kMaxTileLazySums;
  // Only wide lists without DOUBLE extremes are ever given a fallback list
  // (see `RunGroupedAggStage`).
  const bool has_fallback =
      defer_exact && !is_dense_mode && !weighted && !any_fp_extreme;
  // More lazy sums than the undo log covers go through `EmitRowAtomicLazySums`,
  // which needs every header bit in the first record word.
  const bool row_atomic_lazy =
      !weighted && !is_dense_mode && !any_dec64 &&
      lazy_indices.size() > Impl::kMaxTileLazySums &&
      layout.non_empty_offset == 0U && layout.exact_offset == 0U &&
      layout.non_empty_words == 1U && layout.exact_words == 0U &&
      std::ranges::none_of(lazy_indices,
                           [&](size_t a) { return layout.fields[a].has_tag; });
  const bool tile_split = !hoist_all && !weighted && !is_dense_mode &&
                          !any_dec64 &&
                          (!is_entry || !any_fp_extreme || specs.size() > 4U) &&
                          (!any_lazy_sum || tile_split_lazy || row_atomic_lazy);
  LFn* fn =
      OpenGroupAggFn(fn_name, is_dense_mode ? 0U : sizeof(Impl::GroupAggDesc),
                     layout, has_sum_double,
                     /*other_writes=*/is_dense_mode || defer_exact,
                     /*prefetches=*/is_entry);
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
  AggColumnsIr cols{u, desc, specs, in_bases};
  // `dk.hit` does not dominate `latch` in `is_dense_mode`; defer column loads
  // there.
  if (!tile_split && !is_dense_mode) cols.Hoist();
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
  Val* flags = (is_entry || weighted) ? desc_word(u.i64, 5) : nullptr;
  Val* packed_runs =
      weighted ? u.Ne(u.And(flags, u.I64(1)), u.I64(0)) : nullptr;
  Val* is_single = (is_entry || is_dense_mode) ? static_cast<Val*>(BFalse(u))
                                               : IsNullP(u, gids);
  Val* identity_rows =
      is_entry ? static_cast<Val*>(BTrue(u)) : IsNullP(u, mapping);
  Val* can_pf = is_entry ? u.Ne(u.And(flags, u.I64(2)), u.I64(0)) : nullptr;
  auto record_of = [&](Val* gid) {
    return AggRecordIr{
        u, layout,
        Gep(u, u.i8, state_buf, u.Mul(gid, u.I64(layout.record_bytes)))};
  };

  if (tile_split) {
    // Wide aggregate list: split into <= 3 column-pointer chunks after
    // verifying count headroom and clamping the tile before the first NaN a
    // DOUBLE extreme has not absorbed yet. When
    // `tile_split_lazy` holds, bounded lazy-exact `SUM(DOUBLE)` columns run
    // one at a time before non-lazy chunks, recording pre-images in a
    // caller-supplied disjoint undo log so an inexact TwoSum rolls back the
    // whole tile atomically (returns 0 and leaves the failing row in
    // `undo_buf[kLazyUndoFailWord]`). Rows of already-promoted groups are
    // applied once no lazy column can fail anymore. When `row_atomic_lazy`
    // holds, one row-atomic pass applies the lazy sums first and the non-lazy
    // chunks then visit only the rows it accepted. `count == 0` guard hoisted
    // once so each sequential chunk loop omits its own empty-loop branch and
    // live-range split.
    EmitIfThen(
        u, u.Eq(count, u.I64(0)), "ga.tile.empty", [&] { Ret(u, u.I64(0)); },
        u.UnlikelyWeights());
    vector<const Val*> undo_bases;
    Val* undo_buf = nullptr;
    if (tile_split_lazy) {
      static_assert(Impl::kLazyUndoWords == 4U);
      undo_buf = u.LoadAt(u.ptr, desc, u.I64(7));
      undo_bases.push_back(undo_buf);
      EmitIfThen(
          u,
          u.Or(IsNullP(u, undo_buf), u.Ult(u.I64(Impl::kLazyUndoRows), count)),
          "ga.tile.undo.rej", [&] { Ret(u, u.I64(0)); }, u.UnlikelyWeights());
    }
    const auto raw_chunks = PlanAggPointerChunks(
        non_lazy_indices.size(), 3U,
        [&](size_t pos) {
          const size_t a = non_lazy_indices[pos];
          return size_t{cols.HasNulls(a)} +
                 size_t{ReadsAggValue(specs[a].kind)};
        },
        [](size_t) { return false; });
    vector<vector<size_t>> chunks;
    chunks.reserve(raw_chunks.size());
    for (const auto& rc : raw_chunks) {
      vector<size_t> c;
      c.reserve(rc.size());
      for (const size_t pos : rc) c.push_back(non_lazy_indices[pos]);
      chunks.push_back(std::move(c));
    }
    // The row-atomic pass checks the counts of its own sums.
    vector<size_t> checked_cnts;
    for (size_t a = 0; a < specs.size(); ++a) {
      if (layout.fields[a].has_count &&
          !(row_atomic_lazy && layout.fields[a].has_exact_bit)) {
        checked_cnts.push_back(a);
      }
    }
    // The row-atomic pass leaves no register for `gids` and `offset`, so every
    // loop then addresses `gids` by logical row.
    // Such kernels are always given `gids` (see `RunGroupedAggStage`).
    // `gid_base` is frozen so that loop strength reduction reuses it instead of
    // keeping its operands live.
    Val* gid_base = nullptr;
    if (row_atomic_lazy) {
      gid_base = u.b.CreateFreeze(Gep(u, u.i32, gids, u.Sub(u.I64(0), offset)));
      in_bases.push_back(gid_base);
    }
    auto load_gid = [&](Val* logical) {
      return u.Z64(u.LoadAt(u.i32, gid_base, logical));
    };
    auto load_row_gid = [&](Val* idx) {
      if (row_atomic_lazy) return load_gid(u.Add(idx, offset));
      return u.IfElse(
          is_single, "gid", [&]() -> Val* { return u.I64(0); },
          [&] { return u.Z64(u.LoadAt(u.i32, gids, idx)); });
    };
    auto emit_tile_loop = [&](Val* id_flag) {
      Val* map_base = (id_flag == BFalse(u))
                          ? static_cast<Val*>(Gep(u, u.i32, mapping, offset))
                          : nullptr;
      auto load_phys = [&](Val* idx, Val* logical) -> Val* {
        if (id_flag == BTrue(u)) return logical;
        if (id_flag == BFalse(u)) return PhysicalRow(map_base, idx);
        return u.IfElse(
            id_flag, "row", [&] { return logical; },
            [&] { return PhysicalRow(mapping, logical); });
      };
      if (!checked_cnts.empty()) {
        Val* max_ok = u.Sub(u.I64(U64(kI64Max)), count);
        const auto chk = EmitLoopRegion<1U>(
            fn, u.I64(0), count, {BFalse(u)}, "ga.chk",
            [&](Val* idx, const auto& st) -> vector<Val*> {
              const AggRecordIr rec = record_of(load_row_gid(idx));
              Val* bad = st[0];
              for (const size_t a : checked_cnts) {
                bad = u.Or(bad, u.Sgt(rec.Load64(layout.fields[a].count_offset),
                                      max_ok));
              }
              return {bad};
            });
        EmitIfThen(
            u, chk[0], "ga.tile.rej", [&] { Ret(u, u.I64(0)); },
            u.UnlikelyWeights());
      }
      // Rows this call commits: the prefix before the first new NaN.
      Val* rows = count;
      if (any_fp_extreme) {
        for (size_t a = 0; a < specs.size(); ++a) {
          if (!AggStateLayout::IsDoubleExtreme(specs[a].kind)) continue;
          const array<size_t, 1> one{a};
          cols.HoistSubset(one);
          const auto& spec = specs[a];
          const auto& f = layout.fields[a];
          rows = EmitLoopRegion<1U>(
              fn, u.I64(0), rows, {rows}, "ga.chk.fp",
              [&](Val* idx, const auto& st) -> vector<Val*> {
                Val* logical = (spec.logical || id_flag != BFalse(u))
                                   ? static_cast<Val*>(u.Add(idx, offset))
                                   : nullptr;
                Val* r = spec.logical ? logical : load_phys(idx, logical);
                Val* valid = cols.HasNulls(a) ? u.Not(IsNull(cols.Nulls(a), r))
                                              : static_cast<Val*>(BTrue(u));
                const AggRecordIr rec = record_of(load_row_gid(idx));
                Val* v = BCast(u, u.LoadAt(u.i64, cols.Values(a), r),
                               u.b.getDoubleTy());
                Val* fresh_nan = LAnd(u, valid,
                                      u.And(u.b.CreateFCmpUNO(v, v),
                                            u.Not(rec.SawNan(f, rec.Tag(f)))));
                return {u.Sel(u.And(fresh_nan, u.Ult(idx, st[0])), idx, st[0])};
              })[0];
        }
        EmitIfThen(
            u, u.Eq(rows, u.I64(0)), "ga.tile.fp.rej",
            [&] { Ret(u, u.I64(0)); }, u.UnlikelyWeights());
      }
      vector<BB*> undo_bbs;
      vector<llvm::PHINode*> undo_ends;
      if (tile_split_lazy) {
        const size_t L = lazy_indices.size();
        undo_bbs.resize(L);
        undo_ends.resize(L);
        BB* saved_bb = CurBB(u);
        for (size_t li = 0; li < L; ++li) {
          undo_bbs[li] = u.BB(fn, "ga.undo");
          SetIP(u, undo_bbs[li]);
          undo_ends[li] = u.b.CreatePHI(u.i64, 2, "undo.end");
        }
        SetIP(u, saved_bb);
        Val* any_exact = BFalse(u);
        for (size_t li = 0; li < L; ++li) {
          const size_t a = lazy_indices[li];
          const array<size_t, 1> one{a};
          cols.HoistSubset(one);
          const auto& spec = specs[a];
          const auto& f = layout.fields[a];
          const uint32_t ne_off =
              layout.non_empty_offset + uint32_t{f.non_empty_bit} / 64U * 8U;
          // Index the undo slice directly by `idx` (writing `UINT64_MAX` on
          // NULL and already-exact rows) so no `ucnt` PHI or per-agg done-count
          // stays live across loops. Store pre-images before
          // `EmitInlineSumStep` to keep GPR pressure minimal; a failing row
          // `idx` is excluded because undo only unwinds `[0, idx)`.
          Val* undo_base =
              li == 0 ? undo_buf
                      : static_cast<Val*>(Gep(u, u.i64, undo_buf,
                                              u.I64(li * Impl::kLazyUndoRows *
                                                    Impl::kLazyUndoWords)));
          any_exact = EmitLoopRegion<1U>(
              fn, u.I64(0), rows, {any_exact}, "ga.lazy",
              [&](Val* idx, const auto& st) -> vector<Val*> {
                Val* logical = (spec.logical || id_flag != BFalse(u))
                                   ? static_cast<Val*>(u.Add(idx, offset))
                                   : nullptr;
                Val* r = spec.logical ? logical : load_phys(idx, logical);
                Val* slot = Gep(u, u.i64, undo_base, u.Shl(idx, u.I64(2)));
                auto skip_row = [&](Val* is_exact) -> Val* {
                  u.Store(u.I64(UINT64_MAX), slot);
                  return is_exact;
                };
                auto inline_row = [&](Val* gid, const AggRecordIr& rec,
                                      Val* tag) -> Val* {
                  Val* old_cnt =
                      f.has_count ? rec.Load64(f.count_offset) : nullptr;
                  Val* is_empty = rec.Empty(f, tag, old_cnt);
                  Val* old_val = rec.Load64(f.value_offset);
                  u.Store(gid, slot);
                  u.Store(old_val, Gep(u, u.i64, slot, u.I64(1)));
                  if (f.has_tag) {
                    u.Store(u.Z64(tag), Gep(u, u.i64, slot, u.I64(2)));
                  } else if (f.needs_non_empty_bit) {
                    u.Store(rec.Load64(ne_off), Gep(u, u.i64, slot, u.I64(2)));
                  }
                  if (f.has_count) {
                    u.Store(old_cnt, Gep(u, u.i64, slot, u.I64(3)));
                  }
                  Val* raw = u.LoadAt(u.i64, cols.Values(a), r);
                  const auto [cand, exact] =
                      EmitInlineSumStep(u, old_val, raw, is_empty);
                  BB* ok_bb = u.BB(fn, "ga.lazy.ok");
                  BB* fail_bb = u.BB(fn, "ga.lazy.fail");
                  CBr(u, exact, ok_bb, fail_bb, u.LikelyWeights());
                  SetIP(u, fail_bb);
                  u.Store(idx, Gep(u, u.i64, undo_buf,
                                   u.I64(Impl::kLazyUndoFailWord)));
                  Br(u, undo_bbs[li]);
                  undo_ends[li]->addIncoming(idx, fail_bb);
                  SetIP(u, ok_bb);
                  if (f.has_count) {
                    u.Store(u.Add(old_cnt, u.I64(1)), rec.At(f.count_offset));
                  }
                  rec.StoreInlineSum(f, BCast(u, cand, u.b.getDoubleTy()));
                  return BFalse(u);
                };
                auto valid_row = [&]() -> Val* {
                  Val* gid = load_row_gid(idx);
                  const AggRecordIr rec = record_of(gid);
                  Val* tag = rec.Tag(f);
                  return u.IfElse(
                      rec.IsExact(f, tag), "ga.lazy.ex",
                      [&] { return skip_row(BTrue(u)); },
                      [&] { return inline_row(gid, rec, tag); });
                };
                Val* is_exact =
                    cols.HasNulls(a)
                        ? u.IfElse(
                              IsNull(cols.Nulls(a), r), "ga.lazy.n",
                              [&] { return skip_row(BFalse(u)); }, valid_row)
                        : valid_row();
                return {u.Or(st[0], is_exact)};
              },
              /*nuw_step=*/true, /*disable_vec_unroll=*/true)[0];
        }
        EmitIfThen(u, any_exact, "ga.lx", [&] {
          for (const size_t a : lazy_indices) {
            const array<size_t, 1> one{a};
            cols.HoistSubset(one);
            const auto& spec = specs[a];
            const auto& f = layout.fields[a];
            EmitLoopRegion<1U>(
                fn, u.I64(0), rows, {}, "ga.lx",
                [&](Val* idx, const auto&) -> vector<Val*> {
                  Val* logical = (spec.logical || id_flag != BFalse(u))
                                     ? static_cast<Val*>(u.Add(idx, offset))
                                     : nullptr;
                  Val* r = spec.logical ? logical : load_phys(idx, logical);
                  const AggRecordIr rec = record_of(load_row_gid(idx));
                  Val* is_exact = rec.IsExact(f, rec.Tag(f));
                  Val* take =
                      cols.HasNulls(a)
                          ? LAnd(u, is_exact, u.Not(IsNull(cols.Nulls(a), r)))
                          : is_exact;
                  EmitIfThen(u, take, "ga.lx.v", [&] {
                    if (f.has_count) {
                      Val* cnt_p = rec.At(f.count_offset);
                      u.Store(u.Add(u.Load(u.i64, cnt_p), u.I64(1)), cnt_p);
                    }
                    EmitColdExactAdd(u, rec.At(f.value_offset),
                                     u.LoadAt(u.i64, cols.Values(a), r));
                  });
                  return {};
                },
                /*nuw_step=*/true, /*disable_vec_unroll=*/true);
          }
        });
      }
      auto cold_word = [&](Ty* ty, uint64_t w, vector<const Val*>& bases) {
        Val* v = EmitColdDescWord(u, desc, ty, w);
        if (ty == u.ptr) bases.push_back(v);
        return v;
      };
      auto tile_offset = [&] { return cold_word(u.i64, 4, in_bases); };
      // Rows the row-atomic pass queues follow the `queued_before` earlier
      // ones, ascending.
      Val* queued_before = nullptr;
      if (row_atomic_lazy) {
        if (has_fallback) {
          Val* list = cold_word(u.ptr, 8, miss_bases);
          Val* used = u.Sel(
              IsNullP(u, list),
              EmitConstArrayGlobal<uint64_t>(u, "ga.fb0", uint64_t{0}), list);
          miss_bases.push_back(used);
          queued_before = u.Load(u.i64, used);
        }
        rows = EmitRowAtomicLazySums(specs, layout, lazy_indices, rows,
                                     gid_base, is_entry, has_fallback,
                                     &in_bases, &miss_bases);
      }
      // Runs `body(begin, end)` for the logical rows `[offset, rows)`, once per
      // run between queued ones. The descriptor is reread for every run instead
      // of being kept live in the loops of `body`.
      auto for_each_run = [&](auto&& body) {
        BB* pre = CurBB(u);
        BB* run = u.BB(fn, "ga.run");
        BB* next = u.BB(fn, "ga.run.n");
        BB* done = u.BB(fn, "ga.run.d");
        Val* first = tile_offset();
        Br(u, run);
        SetIP(u, run);
        auto* begin = u.b.CreatePHI(u.i64, 2, "run_begin");
        auto* k = u.b.CreatePHI(u.i64, 2, "run_k");
        begin->addIncoming(first, pre);
        k->addIncoming(queued_before, pre);
        Val* list = cold_word(u.ptr, 8, miss_bases);
        Val* more = u.IfElse(
            IsNullP(u, list), "ga.run.q", [&]() -> Val* { return BFalse(u); },
            [&]() -> Val* { return u.Ult(k, u.Load(u.i64, list)); });
        Val* end = u.IfElse(
            more, "ga.run.e",
            [&]() -> Val* {
              return u.Add(u.LoadAt(u.i64, list, u.Add(k, u.I64(1))),
                           tile_offset());
            },
            [&]() -> Val* { return rows; });
        cols.cold = true;
        body(begin, end);
        cols.cold = false;
        CBr(u, u.Ult(end, rows), next, done);
        SetIP(u, next);
        begin->addIncoming(u.Add(end, u.I64(1)), next);
        k->addIncoming(u.Add(k, u.I64(1)), next);
        Br(u, run);
        SetIP(u, done);
      };
      const bool any_logical_spec =
          std::ranges::any_of(specs, [](const auto& s) { return s.logical; });
      auto emit_chunk = [&](const vector<size_t>& chunk, Val* begin, Val* end) {
        cols.HoistSubset(chunk);
        if (row_atomic_lazy && !is_entry) {
          mapping = cold_word(u.ptr, 2, in_bases);
          id_flag = IsNullP(u, mapping);
        }
        EmitLoopRegion<1U>(
            fn, begin, end, {}, "ga.ck",
            [&](Val* idx, const auto&) -> vector<Val*> {
              Val* logical = row_atomic_lazy ? idx
                             : (any_logical_spec || id_flag != BFalse(u))
                                 ? static_cast<Val*>(u.Add(idx, offset))
                                 : nullptr;
              Val* physical = load_phys(idx, logical);
              const AggRecordIr rec = record_of(
                  row_atomic_lazy ? load_gid(logical) : load_row_gid(idx));
              for (const size_t a : chunk) {
                const auto& spec = specs[a];
                const auto& f = layout.fields[a];
                Val* r = spec.logical ? logical : physical;
                Val* valid = cols.HasNulls(a) ? u.Not(IsNull(cols.Nulls(a), r))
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
                // NaN absorbs every later MIN/MAX input.
                if (AggStateLayout::IsDoubleExtreme(spec.kind))
                  valid = u.And(valid, u.Not(rec.SawNan(f, tag)));
                rec.StoreSumOrExtreme(f, spec, raw, valid, tag,
                                      rec.Empty(f, tag, cnt));
              }
              return {};
            });
      };
      auto emit_chunks = [&](Val* begin, Val* end) {
        for (const auto& chunk : chunks) emit_chunk(chunk, begin, end);
      };
      if (!row_atomic_lazy) {
        emit_chunks(u.I64(0), rows);
      } else {
        if (queued_before == nullptr) {
          emit_chunks(tile_offset(), rows);
        } else if (!chunks.empty()) {
          for_each_run(emit_chunks);
        }
        rows = u.Sub(rows, tile_offset());
      }
      Ret(u, rows);
      if (tile_split_lazy) {
        for (size_t li = lazy_indices.size(); li-- > 0;) {
          const size_t a = lazy_indices[li];
          const auto& f = layout.fields[a];
          const uint32_t ne_off =
              layout.non_empty_offset + uint32_t{f.non_empty_bit} / 64U * 8U;
          SetIP(u, undo_bbs[li]);
          Val* end_cnt = undo_ends[li];
          Val* undo_base =
              li == 0 ? undo_buf
                      : static_cast<Val*>(Gep(u, u.i64, undo_buf,
                                              u.I64(li * Impl::kLazyUndoRows *
                                                    Impl::kLazyUndoWords)));
          EmitLoopRegion<1U>(
              fn, u.I64(0), end_cnt, {}, "ga.undo.lp",
              [&](Val* k, const auto&) -> vector<Val*> {
                Val* rev = u.Sub(u.Sub(end_cnt, u.I64(1)), k);
                Val* slot = Gep(u, u.i64, undo_base, u.Shl(rev, u.I64(2)));
                Val* gid = u.Load(u.i64, slot);
                auto restore = [&]() {
                  const AggRecordIr rec = record_of(gid);
                  u.Store(u.LoadAt(u.i64, slot, u.I64(1)),
                          rec.At(f.value_offset));
                  if (f.has_tag) {
                    u.Store(Trunc(u, u.LoadAt(u.i64, slot, u.I64(2)), u.i8),
                            rec.At(f.tag_offset));
                  } else if (f.needs_non_empty_bit) {
                    u.Store(u.LoadAt(u.i64, slot, u.I64(2)), rec.At(ne_off));
                  }
                  if (f.has_count) {
                    u.Store(u.LoadAt(u.i64, slot, u.I64(3)),
                            rec.At(f.count_offset));
                  }
                };
                // NULL and already-exact rows were never applied.
                EmitIfThen(u, u.Ne(gid, u.I64(UINT64_MAX)), "ga.undo.v",
                           restore);
                return {};
              },
              /*nuw_step=*/true, /*disable_vec_unroll=*/true);
          if (li == 0) {
            Ret(u, u.I64(0));
          } else {
            BB* exit_bb = CurBB(u);
            Br(u, undo_bbs[li - 1]);
            undo_ends[li - 1]->addIncoming(rows, exit_bb);
          }
        }
      }
    };
    if (row_atomic_lazy || tile_split_lazy) {
      // Lists with lazy sums emit the most loops, so they are not duplicated
      // per mapping kind: the row lookup tests `mapping` instead.
      emit_tile_loop(identity_rows);
    } else if (!is_entry) {
      // Specialize `kGen` tile loops on `mapping == nullptr` so `mapping`,
      // `mapping + offset`, and `offset` are not kept live simultaneously.
      BB* id_bb = u.BB(fn, "ga.tid");
      BB* map_bb = u.BB(fn, "ga.tmap");
      CBr(u, identity_rows, id_bb, map_bb);
      SetIP(u, id_bb);
      emit_tile_loop(BTrue(u));
      SetIP(u, map_bb);
      emit_tile_loop(BFalse(u));
    } else {
      emit_tile_loop(BTrue(u));
    }
    TagDisjointMemOps(fn, "tinylamb.group_agg",
                      {{"in", in_bases},
                       {"state", {state_buf}},
                       {"undo", undo_bases},
                       {"miss", miss_bases}},
                      /*exact_call_group=*/1);
    return true;
  }

  // Loop over logical rows; weighted runs advance by their weight.
  auto emit_main_loop = [&](Val* id_flag) {
    const bool any_logical_spec =
        std::ranges::any_of(specs, [](const auto& s) { return s.logical; });
    const bool dense_id_iv = is_dense_mode && id_flag == BTrue(u);
    Val* map_base = (id_flag == BFalse(u))
                        ? static_cast<Val*>(Gep(u, u.i32, mapping, offset))
                        : nullptr;
    Val* row_end = dense_id_iv ? u.Add(offset, count) : nullptr;
    BB* pre = CurBB(u);
    BB* loop = u.BB(fn, weighted ? "loop.w" : "loop");
    BB* body = u.BB(fn, "body");
    BB* store = u.BB(fn, "commit");
    BB* error = u.BB(fn, "reject");
    BB* done = u.BB(fn, "done");
    BB* latch = u.BB(fn, "latch");
    Br(u, loop);
    SetIP(u, loop);
    auto* iv = u.b.CreatePHI(u.i64, 2, "logical_row");
    iv->addIncoming(dense_id_iv ? offset : u.I64(0), pre);
    CBr(u, dense_id_iv ? u.Ne(iv, row_end) : u.Ult(iv, count), body, done);
    SetIP(u, body);
    auto cur_i = [&]() -> Val* {
      return dense_id_iv ? static_cast<Val*>(u.Sub(iv, offset)) : iv;
    };
    Val* i = dense_id_iv ? nullptr : iv;
    Val* logical = dense_id_iv ? iv
                               : ((any_logical_spec || id_flag != BFalse(u))
                                      ? u.Add(iv, offset)
                                      : nullptr);
    Val* physical =
        id_flag == BTrue(u)
            ? logical
            : (id_flag == BFalse(u)
                   ? PhysicalRow(map_base, iv)
                   : u.IfElse(
                         id_flag, "row", [&] { return logical; },
                         [&] { return PhysicalRow(mapping, logical); }));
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
      // `dense_span` is already clamped at `INT64_MAX` in RunGroupedAggStage so
      // a single unsigned `sub + ult` is exact for all `int64_t` keys). L11
      // `miss_*` fields are loaded strictly inside the cold `dk.miss*` BBs.
      BB* dk_miss = u.BB(fn, "dk.miss");
      BB* dk_hit = u.BB(fn, "dk.hit");
      auto load_nonnull_dense_gid = [&]() -> Val* {
        Val* slot = u.Sub(u.LoadAt(u.i64, dense_key_word(0), physical),
                          dense_key_word(2));
        BB* in = u.BB(fn, "dk.in");
        CBr(u, u.Ult(slot, dense_key_word(3)), in, dk_miss, u.LikelyWeights());
        SetIP(u, in);
        return u.Z64(u.LoadAt(u.i32, gids, slot));
      };
      Val* key_nulls = dense_key_word(1);
      Val* key_is_null = u.IfElse(
          IsNullP(u, key_nulls), "dk.nn", [&]() -> Val* { return BFalse(u); },
          [&]() -> Val* { return IsNull(key_nulls, physical); });
      gid = u.IfElse(
          key_is_null, "dk.k",
          [&]() -> Val* { return u.LoadAt(u.i64, desc, u.I64(10)); },
          load_nonnull_dense_gid);
      CBr(u, u.Eq(gid, u.I64(UINT32_MAX)), dk_miss, dk_hit,
          u.UnlikelyWeights());
      SetIP(u, dk_miss);
      Val* miss_cap = u.LoadAt(u.i64, desc, u.I64(13));
      EmitBailIf(fn, u.Eq(miss_cap, u.I64(0)), error, "dk.mchk");
      Val* miss_count = u.LoadAt(u.ptr, desc, u.I64(12));
      Val* miss_rows = u.LoadAt(u.ptr, desc, u.I64(11));
      miss_bases.insert(miss_bases.end(), {miss_count, miss_rows});
      EmitMissRowAppend(fn, cur_i(), miss_rows, miss_count, miss_cap, error,
                        latch, "dk.mst");
      SetIP(u, dk_hit);
    } else {
      gid = u.IfElse(
          is_single, "gid", [&]() -> Val* { return u.I64(0); },
          [&] { return u.Z64(u.LoadAt(u.i32, gids, i)); });
    }
    const AggRecordIr rec = record_of(gid);
    if (can_pf != nullptr) {
      // Software-prefetch the upcoming group's packed record ahead of `gids`
      // only when `state_bytes > L2`, `is_entry`, and `i + 8 < count`.
      EmitIfThen(
          u, u.And(can_pf, u.Ult(u.I64(8), u.Sub(count, i))), "ga.pf", [&] {
            EmitPrefetchRecord(
                u, record_of(u.Z64(u.LoadAt(u.i32, gids, u.Add(i, u.I64(8))))));
          });
    }

    // Phase 1 validates every fallible transition while keeping one `i1`
    // live, so Phase 2 can update each field in place: a rejected row changes
    // no state.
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
    Val* zero128 = any_dec64 ? CInt(u.i128, 0) : nullptr;
    Val* num_bound128 =
        any_dec64 ? EmitConstI128(u, kNumericUnscaledBound128) : nullptr;
    vector<Val*> inline_sum(specs.size(), nullptr);
    vector<Val*> phase1_fp(specs.size(), nullptr);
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
        Val* delta = SExt(u, raw_of(a), u.i128);
        if (weighted) delta = u.Mul(delta, ZExt(u, weight, u.i128));
        const auto [next, ovf] =
            EmitOvf(u, Intr::sadd_with_overflow, prior, delta);
        Val* mag =
            u.b.CreateCall(u.Intrinsic(Intr::abs, {u.i128}), {next, BFalse(u)});
        Val* ok = u.And(sc_ok, u.And(u.Not(ovf), u.Ult(mag, num_bound128)));
        failed = u.Or(failed, u.And(valid, u.Not(ok)));
      } else if (fp_extreme) {
        // Load and carry as `double` (XMM register) into Phase 2 so wide
        // grouped-agg loops do not pin duplicate GPR copies across commit.
        Val* v = u.LoadAt(u.b.getDoubleTy(), cols.Values(a), row_of(a));
        phase1_fp[a] = v;
        failed = u.Or(failed, LAnd(u, valid,
                                   LOr(u, rec.SawNan(f, rec.Tag(f)),
                                       u.b.CreateFCmpUNO(v, v))));
      } else if (lazy_sum) {
        Val* tag = rec.Tag(f);
        Val* is_exact = rec.IsExact(f, tag);
        Val* is_empty = rec.Empty(f, tag, cnt);
        BB* cur_bb = CurBB(u);
        BB* check_bb = u.BB(fn, "twosum.p1");
        BB* merge_bb = u.BB(fn, "twosum.p1m");
        CBr(u, u.And(valid, u.Not(is_exact)), check_bb, merge_bb);
        SetIP(u, check_bb);
        const auto [cand, exact] = EmitInlineSumStep(
            u, rec.Load64(f.value_offset), raw_of(a), is_empty);
        // Carried as `double` (XMM register) into Phase 2, which stores it
        // without reloading or re-adding.
        Val* cand_f = BCast(u, cand, u.b.getDoubleTy());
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
      // `ExactF64Sum*` loads as ptr (never via i64 + inttoptr) to keep
      // pointer provenance intact.
      auto exact_add = [&](Val* cond) {
        EmitExactAdd(u, fn, u.Load(u.ptr, rec.At(f.value_offset)), raw_of(a),
                     cond);
      };
      if (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64) {
        exact_add(valid);
        rec.MarkNonEmpty(f, valid);
        continue;
      }
      if (spec.kind == Agg::kSumDouble && defer_exact) {
        EmitIfThen(u, u.And(valid, u.Not(rec.IsExact(f, rec.Tag(f)))),
                   "lazy.inline",
                   [&] { rec.StoreInlineSum(f, inline_sum[a]); });
        continue;
      }
      if (spec.kind == Agg::kSumDouble) {
        EmitIfThen(u, valid, "lazy.valid", [&] {
          BB* exact_bb = u.BB(fn, "lazy.exact");
          BB* inline_bb = u.BB(fn, "lazy.inline");
          BB* done_bb = u.BB(fn, "lazy.done");
          CBr(u, rec.IsExact(f, rec.Tag(f)), exact_bb, inline_bb,
              u.UnlikelyWeights());
          SetIP(u, inline_bb);
          rec.StoreInlineSum(f, inline_sum[a]);
          Br(u, done_bb);
          SetIP(u, exact_bb);
          if (is_dense_mode) {
            // Keep the full inline `EmitExactAdd` digit loop out of
            // `kDenseKey`'s cold `lazy.exact` arm so it does not spill the
            // hot loop's GPRs.
            EmitColdExactAdd(u, rec.At(f.value_offset), raw_of(a));
          } else {
            exact_add(BTrue(u));
          }
          Br(u, done_bb);
          SetIP(u, done_bb);
        });
        continue;
      }
      if (spec.kind != Agg::kSumInt64 && !IsAggExtreme(spec.kind)) return false;
      if (phase1_fp[a] != nullptr) {
        Val* tag = rec.Tag(f);
        Val* first = rec.Empty(f, tag, cnt);
        Val* new_f = phase1_fp[a];
        Val* old_f = u.Load(u.b.getDoubleTy(), rec.At(f.value_offset));
        Val* better = EmitExtremeBetter(u, spec.kind, BCast(u, new_f, u.i64),
                                        BCast(u, old_f, u.i64));
        Val* take = LAnd(u, valid, LOr(u, first, better));
        u.Store(u.Sel(take, new_f, old_f), rec.At(f.value_offset));
        rec.MarkSeen(f, spec.meta_kind_byte, tag, first, valid);
        continue;
      }
      Val* tag = rec.Tag(f);
      Val* in_sc = (spec.kind == Agg::kSumInt64 && IsDec64SumSpec(spec))
                       ? u.LoadAt(u.i8, col_scales_ptr, u.I64(a))
                       : nullptr;
      rec.StoreSumOrExtreme(f, spec, raw_of(a), valid, tag,
                            rec.Empty(f, tag, cnt), in_sc,
                            /*is_delta128=*/false, weighted ? weight : nullptr);
    }
    if (defer_exact) {
      for (const size_t a : lazy_indices) {
        const auto& f = layout.fields[a];
        EmitIfThen(
            u, u.And(phase1_valid[a], rec.IsExact(f, rec.Tag(f))), "lazy.exact",
            [&] { EmitColdExactAdd(u, rec.At(f.value_offset), raw_of(a)); },
            u.UnlikelyWeights());
      }
    }
    Br(u, latch);
    SetIP(u, latch);
    iv->addIncoming(u.Add(iv, step), latch);
    Br(u, loop);
    SetIP(u, error);
    if (has_fallback) {
      EmitQueueRejectedRow(u, fn, desc, cur_i(), latch, &miss_bases);
    }
    Ret(u, cur_i());
    SetIP(u, done);
    Ret(u, count);
    return true;
  };
  if (!is_entry && !weighted && (!is_dense_mode || !hoist_all)) {
    // Specialize `kGen` (and non-hoisted `kDenseKey`) on `mapping == nullptr`
    // so the loop does not keep `mapping`, `mapping + offset`, and `offset`
    // simultaneously live.
    BB* id_bb = u.BB(fn, "ga.id");
    BB* map_bb = u.BB(fn, "ga.map");
    CBr(u, identity_rows, id_bb, map_bb);
    SetIP(u, id_bb);
    if (!emit_main_loop(BTrue(u))) return false;
    SetIP(u, map_bb);
    if (!emit_main_loop(BFalse(u))) return false;
  } else {
    if (!emit_main_loop(identity_rows)) return false;
  }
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
  LFn* fn = OpenGroupAggFn(fn_name, sizeof(JitInt64Kernels::Impl::GroupAggDesc),
                           layout, has_sum_double, /*other_writes=*/false,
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
    DisableFnLoopVectorization(*fn);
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
      p.value = u.Sel(p.empty, CInt(u.i128, 0), rec.Load128(f));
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
  if (non_count_star == 0U) {
    // COUNT(*) alone needs no row: `eligible` already ruled out overflow.
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& f = layout.fields[a];
      u.Store(u.Add(prior[a].count, count), rec.At(f.count_offset));
    }
    Ret(u, count);
    return finish();
  }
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
                Val* rows_in = EmitLaneCount(u, valid, W);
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
              u.b.CreateAddReduce(r[1]),
              u.b.CreateAddReduce(r[2]),
              u.b.CreateAddReduce(r[3]),
              OrRed(u, r[4]),
              OrRed(u, r[5]),
              OrRed(u, r[6]),
          };
          BB* partial = u.BB(fn, "ga.k5b.oow.ret");
          EmitK5bWindow3Commit(
              u, fn, dst, w0, sum, oom, [&] { store_count(rows[0]); }, partial);
          BB* committed = CurBB(u);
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
      auto lty = [&](Ty* t) -> Ty* { return vec ? VecTy(t, width) : t; };
      auto ci = [&](uint64_t v) -> Val* { return CInt(lty(u.i64), v); };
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
                s[cnt_idx[a]] = u.b.CreateAdd(
                    s[cnt_idx[a]], EmitLaneCount(u, valid, width), "", true);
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
                Val* f = BCast(u, raw, lty(f64_ty));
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
      r.reject = any_fp_ext ? (vec ? static_cast<Val*>(OrRed(u, out[rej_idx]))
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
          r.val[a] = EmitHorizontalSum128(u, out[vi], out[vi + 1U], width);
        } else {
          Val* best = EmitHorizontalExtreme(u, kind, out[vi], width);
          r.val[a] = AggStateLayout::IsDoubleExtreme(kind)
                         ? BCast(u, best, u.i64)
                         : best;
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
      EmitIfThen(u, u.Ne(delta, u.I64(0)), "single.store", [&] {
        if (spec.kind == Agg::kSumInt64) {
          rec.Store128(f, u.Add(prior[a].value, u.Add(vr.val[a], tr.val[a])));
        } else {
          Val* both = u.Sel(
              u.And(tr.seen[a], u.Or(u.Not(vr.seen[a]),
                                     EmitExtremeBetter(u, spec.kind, tr.val[a],
                                                       vr.val[a]))),
              tr.val[a], vr.val[a]);
          Val* merged =
              u.Sel(u.Or(prior[a].empty,
                         EmitExtremeBetter(u, spec.kind, both, prior[a].value)),
                    both, prior[a].value);
          u.Store(merged, rec.At(f.value_offset));
        }
        rec.MarkSeen(f, spec.meta_kind_byte, prior[a].tag, prior[a].empty,
                     BTrue(u));
      });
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
                Val* f = BCast(u, raw, u.b.getDoubleTy());
                s[kReject] =
                    u.Or(s[kReject], LAnd(u, valid, u.b.CreateFCmpUNO(f, f)));
              }
              Val*& seen = s[t.seen[k]];
              value =
                  u.Sel(LAnd(u, valid,
                             LOr(u, u.Not(seen),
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
              BB* exact_end = CurBB(u);
              Br(u, merge_bb);
              SetIP(u, inline_bb);
              const auto [cand, exact] =
                  EmitInlineSumStep(u, value, raw, empty);
              Val* reject = u.Or(s[kReject], LAnd(u, valid, u.Not(exact)));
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
          BB* from = CurBB(u);
          CBr(u, u.Ult(pair_end, tile_end), odd, joined);
          SetIP(u, odd);
          vector<Val*> s = cur;
          step(pair_end, 0, s);
          BB* odd_end = CurBB(u);
          Br(u, joined);
          SetIP(u, joined);
          for (size_t i = 0; i < cur.size(); ++i)
            cur[i] = u.Phi2(cur[i]->getType(), cur[i], from, s[i], odd_end);
        }
        // A rejected tile stays uncommitted; the row-wise `_gen` loop resumes
        // at its first row and reports the exact failing one.
        EmitBailIf(fn, cur[kReject], commit_bb, "single.tile.ok");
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
            Val* sum = SExt(u, cur[t.value[0]], u.i128);
            if (interleave) {
              sum = u.Add(sum, SExt(u, cur[t.value[1]], u.i128));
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
                        return {u.Add(phis[0], u.Sel(valid_at(a, row),
                                                     SExt(u, raw, u.i128),
                                                     CInt(u.i128, 0)))};
                      })[0];
                },
                [&]() -> Val* { return u.Add(before, sum); });
          } else if (IsAggExtreme(spec.kind) && interleave) {
            Val *v0 = cur[t.value[0]], *v1 = cur[t.value[1]];
            value = u.Sel(LAnd(u, cur[t.seen[1]],
                               LOr(u, u.Not(cur[t.seen[0]]),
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
    EmitIfThen(u,
               spec.kind == Agg::kSumDouble
                   ? u.And(changed, u.Not(prior[a].is_exact))
                   : changed,
               "single.store", [&] {
                 Val* value = state[run[a].value];
                 if (spec.kind == Agg::kSumDouble) {
                   rec.StoreInlineSum(f, value);
                 } else {
                   if (spec.kind == Agg::kSumInt64) {
                     rec.Store128(f, value);
                   } else {
                     u.Store(value, rec.At(f.value_offset));
                   }
                   rec.MarkSeen(f, spec.meta_kind_byte, prior[a].tag,
                                prior[a].empty, BTrue(u));
                 }
               });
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
                             JitCompileTier tier, uint16_t prefer_w,
                             bool include_logical = true) {
  string key = (include_logical ? "GA;t=" : "GAE;t=") + Str(tier) +
               ";no=" + (IsJitOptDisabled() ? '1' : '0') +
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
  if (vidx >= kGroupAggVariantCount) return nullptr;
  using M = CodegenBuilder::GroupAggMode;
  struct Info {
    const char* sym;
    M mode;
    bool uses_simd;
  };
  static constexpr array<Info, kGroupAggVariantCount> kInfo{{
      {"tinylamb_group_agg_exec", M::kEntry, false},
      {"tinylamb_group_agg_exec_weighted_cold", M::kWeighted, false},
      {"tinylamb_group_agg_exec_gen", M::kGen, false},
      {"tinylamb_group_agg_exec_single", M::kSingle, true},
      {"tinylamb_group_agg_dense", M::kDenseKey, false},
      {"tinylamb_group_agg_soa", M::kSoa, true},
      {"tinylamb_group_agg_soa_inl", M::kSoaInl, true},
      {"tinylamb_group_agg_dense_soa", M::kDenseSoa, true},
      {"tinylamb_group_agg_dense_soa_inl", M::kDenseSoaInl, true},
  }};
  const Info& info = kInfo[vidx];
  return EnsureCompiledSlot(
      group_agg_fns[vidx], group_agg_failed_epoch[vidx], group_agg_jits[vidx],
      group_agg_mu_, /*block_if_busy=*/true, /*check_budget_cancel=*/true,
      [&]() -> CompiledSlotResult<void*> {
        const span<const JitGroupAggSpec> specs(group_agg_specs.data(),
                                                group_agg_count);
        const unsigned simd_w = info.uses_simd ? group_agg_simd_w : 0U;
        auto compile_ga = [&]() -> CompiledModPtr {
          IrUnit u("tinylamb_group_agg");
          if (!CodegenBuilder(u).EmitGroupedAggStage(
                  specs, info.sym, simd_w, info.mode, soa_inline_mask)) {
            return nullptr;
          }
          ApplyPreferVectorWidth(*u.mod, tier, group_agg_prefer_w);
          return u.Compile("tinylamb_group_agg", tier,
                           info.uses_simd ? JitPipelineShape::kExplicitVec
                                          : JitPipelineShape::kScalar);
        };
        bool exec_hit = false;
        CompiledModPtr handle =
            v == GroupAggVariant::kExec
                ? GroupAggExecCacheInst().GetOrCompile(
                      BuildGroupAggCacheKey(specs, tier, group_agg_prefer_w,
                                            /*include_logical=*/false),
                      compile_ga, kChargedBytesOf, &exec_hit)
                : compile_ga();
        if (!handle) return {};
        void* fn = v == GroupAggVariant::kDense
                       ? reinterpret_cast<void*>(
                             handle->Lookup<GroupAggDenseFn>(info.sym))
                       : (vidx >= static_cast<size_t>(GroupAggVariant::kSoa)
                              ? reinterpret_cast<void*>(
                                    handle->Lookup<GroupAggSoaFn>(info.sym))
                              : reinterpret_cast<void*>(
                                    handle->Lookup<GroupAggFn>(info.sym)));
        if (fn == nullptr) return {nullptr, {}, 0, true};
        const size_t charged =
            v == GroupAggVariant::kExec ? 0 : handle->ChargedBytes();
        return {fn, std::move(handle), charged, false};
      },
      GroupAggCacheInst(), group_agg_cache_key, this, &compile_ms);
}

optional<JitInt64Kernels> JitInt64Kernels::LookupGroupedAggStage(
    span<const JitGroupAggSpec> specs) {
  if (specs.empty() || specs.size() > 32) {
    return std::nullopt;
  }
  const auto tier = ResolveJitCompileTier(JitCompileTier::kTierA);
  const uint16_t prefer_w = PreferJitVectorWidth();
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
  const auto tier = ResolveJitCompileTier(JitCompileTier::kTierA);
  const uint16_t prefer_w = PreferJitVectorWidth();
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
        if (tier != JitCompileTier::kTierD) {
          InitializeLlvm();
          if (const auto feats = TryGetHostTargetFeaturesLE())
            ga_simd_w = SimdLaneWidth64(*feats, prefer_w);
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
struct SoaInspectResult {
  bool can_soa{true};
  bool any_mixed_lazy{false};
  uint32_t inline_mask{0};
  uint32_t mixed_mask{0};
};
template <typename SpecAt, typename W0Fn>
[[nodiscard]] SoaInspectResult InspectSoaGroupStates(
    const AggStateLayout& layout, size_t na, SpecAt&& spec_at,
    const uint8_t* state_buf, size_t num_groups, size_t count,
    const uint8_t* col_scales, bool check_tags, W0Fn&& pick_w0,
    uint64_t* w0_arr) noexcept {
  SoaInspectResult r;
  for (size_t a = 0; a < na && r.can_soa; ++a) {
    const JitGroupAggSpec& sp = spec_at(a);
    const auto& f = layout.fields[a];
    const bool is_dec64 = IsDec64SumSpec(sp);
    if (is_dec64 && count > 1'000'000'000'000'000'000ULL) {
      r.can_soa = false;
      break;
    }
    const uint8_t dec_sc = is_dec64 ? col_scales[a] : uint8_t{0};
    bool seen_exact = false, seen_inline = false;
    for (size_t g = 0; g < num_groups; ++g) {
      const uint8_t* rec = state_buf + g * layout.record_bytes;
      if (f.has_count) {
        const int64_t cnt = AggStateLayout::LoadI64(rec, f.count_offset);
        if (cnt < 0 || count > static_cast<size_t>(
                                   std::numeric_limits<int64_t>::max() - cnt)) {
          r.can_soa = false;
          break;
        }
      }
      if (is_dec64) {
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U &&
            (tag != kAggKindDec64 || rec[f.scale_offset] != dec_sc ||
             AbsInt128(AggStateLayout::LoadInt128(rec, f)) >=
                 kNumericSafePriorBound128)) {
          r.can_soa = false;
          break;
        }
      } else if (AggStateLayout::IsDoubleExtreme(sp.kind)) {
        const uint8_t tag = f.has_tag ? (rec[f.tag_offset] & kAggKindMask) : 0U;
        if ((check_tags && f.has_tag && tag != 0U &&
             tag != sp.meta_kind_byte) ||
            AggFieldSawNan(layout, f, rec)) {
          r.can_soa = false;
          break;
        }
      } else if (sp.kind == Agg::kSumDouble) {
        if (check_tags && f.has_tag) {
          const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
          if (tag != 0U && tag != 3U && tag != 5U) {
            r.can_soa = false;
            break;
          }
        }
        const bool is_exact = AggFieldIsExact(layout, f, sp, rec);
        seen_exact |= is_exact;
        seen_inline |= !is_exact;
      } else if (check_tags && f.has_tag && ReadsAggValue(sp.kind)) {
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U && tag != sp.meta_kind_byte) {
          r.can_soa = false;
          break;
        }
      }
    }
    if (r.can_soa && sp.kind == Agg::kSumDouble) {
      if (seen_exact && seen_inline) {
        r.any_mixed_lazy = true;
        r.mixed_mask |= (uint32_t{1} << a);
      } else if (seen_exact) {
        w0_arr[a] = pick_w0(a);
      } else {
        r.inline_mask |= (uint32_t{1} << a);
      }
    }
  }
  return r;
}
[[nodiscard]] uint64_t PickSoaW0(const int64_t* vals, const uint64_t* nulls,
                                 size_t offset, size_t count) noexcept {
  const int32_t w0 = AutoPickW0FromDirect(vals, nulls, nullptr, count, offset);
  return w0 >= 0 ? U64(w0) : 31ULL;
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
      if (BitmapBit(args.dense_key_nulls, row)) {
        gid = args.dense_null_gid;
      } else {
        const uint64_t koff = U64(args.dense_keys[row]) - U64(args.dense_base);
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
      const bool valid = !(spec.nullable && spec.kind != Agg::kCountStar &&
                           BitmapBit(args.col_nulls[a], row));
      row_valid[a] = valid ? 1U : 0U;
      if (!valid) continue;
      int64_t cnt = 0;
      if (f.has_count) {
        cnt = AggStateLayout::LoadI64(rec, f.count_offset);
        if (cnt == std::numeric_limits<int64_t>::max()) return k;
      }
      if (IsDec64SumSpec(spec)) {
        if (args.col_scales == nullptr) return k;
        const uint8_t tag = rec[f.tag_offset] & kAggKindMask;
        if (tag != 0U && (tag != kAggKindDec64 ||
                          rec[f.scale_offset] != args.col_scales[a])) {
          return k;
        }
        const platform::Int128 prior = tag == kAggKindDec64
                                           ? AggStateLayout::LoadInt128(rec, f)
                                           : platform::Int128{0};
        platform::Int128 next = 0;
        if (__builtin_add_overflow(
                prior, static_cast<platform::Int128>(args.col_vals[a][row]),
                &next) ||
            AbsInt128(next) >= kNumericUnscaledBound128) {
          return k;
        }
      } else if (AggStateLayout::IsDoubleExtreme(spec.kind)) {
        if (AggFieldSawNan(layout, f, rec) ||
            std::isnan(std::bit_cast<double>(args.col_vals[a][row]))) {
          return k;
        }
      } else if (spec.kind == Agg::kSumDouble) {
        const bool is_exact = AggFieldIsExact(layout, f, spec, rec);
        row_is_exact[a] = is_exact ? 1U : 0U;
        if (!is_exact) {
          const bool is_empty = AggFieldIsEmpty(
              layout, f, rec, static_cast<uint64_t>(cnt), /*have_count=*/true);
          const double x = std::bit_cast<double>(args.col_vals[a][row]);
          const double cur = std::bit_cast<double>(
              AggStateLayout::LoadI64(rec, f.value_offset));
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
        old_cnt = AggStateLayout::LoadI64(rec, f.count_offset);
        AggStateLayout::StoreI64(rec, f.count_offset, old_cnt + 1);
      }
      if (!ReadsAggValue(spec.kind)) continue;
      const bool first = AggFieldIsEmpty(
          layout, f, rec, static_cast<uint64_t>(old_cnt), /*have_count=*/true);
      if (spec.kind == Agg::kSumDouble) {
        if (row_is_exact[a] != 0U) {
          ExactF64Sum* dst = nullptr;
          std::memcpy(&dst, rec + f.value_offset, sizeof(dst));
          if (dst == nullptr || ExactF64Sum::TryAddBits(
                                    dst, U64(args.col_vals[a][row]), 1) == 0) {
            return SIZE_MAX;
          }
          AggFieldMarkNonEmpty(layout, f, rec);
        } else {
          AggFieldStoreInlineSum(layout, f, rec,
                                 std::bit_cast<int64_t>(cand_f[a]));
        }
        continue;
      }
      AggFieldMergeSumOrExtreme(f, spec.kind, rec, first,
                                args.col_vals[a][row]);
      if (IsDec64SumSpec(spec) && first)
        rec[f.scale_offset] = args.col_scales[a];
      AggFieldMarkSeen(layout, f, spec.meta_kind_byte, rec, first);
    }
  }
  return max_rows;
}
#ifdef TINYLAMB_HAS_LLVM
void AggFieldPromoteExact(const AggStateLayout& layout, const AggFieldLayout& f,
                          uint8_t* rec, ExactF64Sum* dst) noexcept {
  std::memcpy(rec + f.value_offset, &dst, sizeof(dst));
  if (f.has_tag) {
    rec[f.tag_offset] = 5U;
    return;
  }
  if (f.needs_non_empty_bit) {
    AggStateLayout::SetBit(rec, layout.non_empty_offset, f.non_empty_bit);
  }
  if (f.has_exact_bit) {
    AggStateLayout::SetBit(rec, layout.exact_offset, f.exact_bit);
  }
  if (f.has_nan_bit) {
    AggStateLayout::ClearBit(rec, layout.nan_offset, f.nan_bit);
  }
}
#endif

}  // namespace

size_t JitInt64Kernels::RunGroupedAggStage(
    const GroupedAggStageArgs& args) const noexcept {
  const auto reset_miss = [&]() noexcept {
    if (args.dense_keys != nullptr && args.miss_count != nullptr) {
      *args.miss_count = 0;
    }
  };
  const auto fail = [&]() noexcept {
    reset_miss();
    return size_t{0};
  };
  if (args.count == 0 || !impl_ || impl_->group_agg_count == 0 ||
      args.state_buf == nullptr ||
      (args.state_bytes > 0 &&
       args.state_bytes < impl_->group_agg_layout.record_bytes)) {
    return fail();
  }
  // A cached kernel can run on a different worker than the compiler.
  // Reject before the first commit so scalar replay starts at row zero.
  if (impl_->group_agg_uses_two_sum && !ExactF64Sum::CanUseTwoSum()) {
    return fail();
  }
  const auto specs =
      span(impl_->group_agg_specs.data(), impl_->group_agg_count);
  for (size_t a = 0; a < specs.size(); ++a) {
    if (IsDec64SumSpec(specs[a]) &&
        (args.col_scales == nullptr ||
         args.col_scales[a] > Numeric128::kMaxScale)) {
      return fail();
    }
  }
  auto resolve_fn = [&](Impl::GroupAggVariant v,
                        uint32_t inl_mask = 0) noexcept -> void* {
    const auto idx = static_cast<size_t>(v);
    if (void* fn = impl_->group_agg_fns[idx].load(kAcq)) {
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
  if (impl_->tier != JitCompileTier::kTierD && impl_->group_agg_simd_w >= 2U &&
      args.mapping == nullptr && (valid_dense_req || valid_gid_req) &&
      args.state_bytes >= layout.record_bytes &&
      (args.state_bytes % layout.record_bytes) == 0) {
    const size_t num_groups = args.state_bytes / layout.record_bytes;
    if (num_groups >= 1U && num_groups <= Impl::kSoaMaxGroups &&
        impl_->group_agg_soa_stride > 0U &&
        num_groups * impl_->group_agg_soa_stride <= Impl::kSoaScratchWords) {
      const uint64_t eff_span =
          is_dense_req ? ClampDenseSpan(args.dense_base, args.dense_span)
                       : 0ULL;
      const uint32_t eff_miss_cap =
          is_dense_req
              ? EffMissCap(args.miss_rows, args.miss_count, args.miss_cap)
              : 0U;
      alignas(64) array<uint64_t, 32> w0_arr{};
      const SoaInspectResult insp = InspectSoaGroupStates(
          layout, specs.size(),
          [&](size_t a) -> const auto& { return specs[a]; }, args.state_buf,
          num_groups, args.count, args.col_scales, /*check_tags=*/false,
          [&](size_t a) {
            return PickSoaW0(args.col_vals[a],
                             specs[a].nullable ? args.col_nulls[a] : nullptr,
                             args.offset, args.count);
          },
          w0_arr.data());
      const bool can_soa = insp.can_soa;
      const bool any_mixed_lazy = insp.any_mixed_lazy;
      const uint32_t inline_mask = insp.inline_mask;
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
          uint32_t compiled_mask = mask_slot.load(kAcq);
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
            compiled_mask = CasInlineMask(mask_slot, inline_mask);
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
  const auto num_lazy =
      static_cast<size_t>(std::ranges::count_if(specs, [](const auto& s) {
        return s.kind == JitStageAggKind::kSumDouble && s.lazy_exact_f64;
      }));
  const bool need_undo = [&] {
    if (args.multiplicities != nullptr || specs.size() <= 4U) return false;
    size_t col_ptrs = 0;
    for (const auto& s : specs) {
      if (IsDec64SumSpec(s)) return false;
      col_ptrs += size_t{s.nullable && s.kind != JitStageAggKind::kCountStar} +
                  size_t{s.kind != JitStageAggKind::kCountStar &&
                         s.kind != JitStageAggKind::kCountExpr};
    }
    return num_lazy > 0U && num_lazy <= Impl::kMaxTileLazySums &&
           col_ptrs >= 3U;
  }();
  // Runs one tile and returns its committed prefix. A `tile_split_lazy` kernel
  // rolls the whole tile back when a lazy SUM must be promoted; replay only the
  // rows before the reported one so a promotion costs O(#lazy sums) calls
  // instead of one call per preceding row.
  auto call_undo_tile = [&](Impl::GroupAggFn f, Impl::GroupAggVariant var,
                            const uint32_t* gids, size_t rows,
                            const Impl::GroupAggDesc& desc) -> uint64_t {
    uint64_t* const fail_row = desc.undo_buf != nullptr
                                   ? desc.undo_buf + Impl::kLazyUndoFailWord
                                   : nullptr;
    for (;;) {
      if (fail_row != nullptr) *fail_row = 0;
      record_exec(var, rows);
      const uint64_t d = CallJit(f, gids, U64(rows), &desc, args.state_buf);
      if (d != 0 || fail_row == nullptr || *fail_row == 0) return d;
      rows = static_cast<size_t>(*fail_row);
    }
  };
  if (args.dense_keys != nullptr) {
    if (args.gids != nullptr || args.multiplicities != nullptr ||
        (args.dense_span > 0 && args.dense_gids == nullptr)) {
      reset_miss();
      return 0;
    }
    const uint64_t eff_span = ClampDenseSpan(args.dense_base, args.dense_span);
    const uint32_t eff_miss_cap =
        EffMissCap(args.miss_rows, args.miss_count, args.miss_cap);
    if (impl_->tier == JitCompileTier::kTierD &&
        !CheckGroupAggDenseDisjoint(impl_->group_agg_layout, specs, args,
                                    eff_span, eff_miss_cap)) {
      return 0;
    }
    if (specs.size() > 4U) {
      // Wide dense-key lists (>4 aggs): resolve dense gids into an L1-resident
      // tile (mirroring `kDenseSoa`) and delegate hits to `kExec`/`kGen` so
      // `dense_*`, `key_nulls`, and `miss_*` do not spill wide agg loops.
      // Expression outputs (`logical`) are indexed by `offset + orig`, so a
      // tile holding them runs maximal miss-free row runs over the caller's
      // own `mapping`/`offset` instead of a compacted `tile_rows`.
      const bool by_runs =
          std::ranges::any_of(specs, &JitGroupAggSpec::logical) ||
          (args.mapping == nullptr &&
           (args.count > UINT32_MAX ||
            args.offset > size_t{UINT32_MAX} - args.count));
      // A row needing scalar fallback (TwoSum promotion, ...) is handed back
      // through `miss_rows` like an unseen key so the tile continues past it.
      // DOUBLE MIN/MAX keep the first-seen zero sign and must stay in row
      // order; the per-tile cap bounds how long a group waits for promotion.
      const bool defer_fallback =
          std::ranges::none_of(specs, [](const JitGroupAggSpec& s) {
            return AggStateLayout::IsDoubleExtreme(s.kind);
          });
      // `[0]` = slots in use, then tile rows (see `GroupAggDesc::fallback`).
      array<uint64_t, 1U + Impl::kMaxFallbackRows> fallback{};
      reset_miss();
      constexpr size_t kTile = Impl::kSoaTileRows;
      const size_t tile_cap = need_undo ? Impl::kLazyUndoRows : kTile;
      alignas(64) array<uint32_t, kTile> tile_gids{};
      alignas(64) array<uint32_t, kTile> tile_rows{};
      array<size_t, kTile> tile_orig{};
      array<size_t, kTile> tile_miss{};
      alignas(64) array<uint64_t, Impl::kLazyUndoBufWords> undo_buf;
      const uint64_t pf_flag =
          args.state_bytes > TileSizingOptions::kDefaultL2PerCoreBytes ? 2ULL
                                                                       : 0ULL;
      size_t pos = 0;
      uint32_t total_miss = 0;
      while (pos < args.count) {
        const size_t chunk = std::min<size_t>(args.count - pos, tile_cap);
        size_t n_hit = 0;
        size_t n_miss = 0;
        size_t stop_local = chunk;
        for (size_t j = 0; j < chunk; ++j) {
          const size_t orig = pos + j;
          const size_t phys = args.mapping != nullptr
                                  ? size_t{args.mapping[args.offset + orig]}
                                  : (args.offset + orig);
          uint32_t gid = UINT32_MAX;
          if (args.dense_key_nulls != nullptr &&
              ((args.dense_key_nulls[phys >> 6U] >> (phys & 63U)) & 1U) != 0U) {
            gid = args.dense_null_gid;
          } else {
            const uint64_t off = U64(args.dense_keys[phys]) - args.dense_base;
            if (off < eff_span) gid = args.dense_gids[off];
          }
          if (gid == UINT32_MAX) {
            if (total_miss + n_miss >= eff_miss_cap || orig > 65535U) {
              stop_local = j;
              break;
            }
            tile_miss[n_miss++] = orig;
          } else {
            tile_gids[n_hit] = gid;
            if (!by_runs) tile_rows[n_hit] = static_cast<uint32_t>(phys);
            tile_orig[n_hit] = orig;
            ++n_hit;
          }
        }
        const bool compact =
            !by_runs && (args.mapping != nullptr || n_miss > 0);
        const Impl::GroupAggVariant var = compact || args.mapping != nullptr
                                              ? Impl::GroupAggVariant::kGen
                                              : Impl::GroupAggVariant::kExec;
        auto fn = n_hit > 0
                      ? reinterpret_cast<Impl::GroupAggFn>(resolve_fn(var))
                      : nullptr;
        size_t done_hits = 0;
        const size_t fallback_room =
            (defer_fallback && pos + chunk <= size_t{UINT16_MAX} + 1U)
                ? std::min<size_t>(Impl::kMaxFallbackRows,
                                   eff_miss_cap - total_miss - n_miss)
                : 0U;
        const size_t fallback_begin = Impl::kMaxFallbackRows - fallback_room;
        fallback[0] = fallback_begin;
        while (fn != nullptr && done_hits < n_hit) {
          const size_t first = tile_orig[done_hits];
          size_t len = n_hit - done_hits;
          if (by_runs) {
            len = 1;
            while (done_hits + len < n_hit &&
                   tile_orig[done_hits + len] == first + len) {
              ++len;
            }
          }
          const Impl::GroupAggDesc desc{
              .values = args.col_vals,
              .nulls = args.col_nulls,
              .mapping = compact ? tile_rows.data() : args.mapping,
              .weights = nullptr,
              // Kernels read `mapping[offset + i]` for the hit at `gids[i]`.
              .offset = U64(compact ? done_hits : args.offset + first),
              .flags = pf_flag,
              .col_scales = args.col_scales,
              .undo_buf = need_undo ? undo_buf.data() : nullptr,
              .fallback = fallback.data(),
          };
          const size_t run_begin = done_hits;
          const size_t queued = fallback[0];
          const uint64_t d =
              call_undo_tile(fn, var, tile_gids.data() + done_hits, len, desc);
          if (d == UINT64_MAX) return SIZE_MAX;
          done_hits += static_cast<size_t>(d);
          for (size_t f = queued; f < fallback[0]; ++f)
            fallback[1U + f] = tile_orig[run_begin + fallback[1U + f]];
          if (d == len) continue;
          if (fallback[0] == Impl::kMaxFallbackRows) break;
          fallback[++fallback[0]] = tile_orig[done_hits++];
        }
        const size_t stop_orig =
            done_hits < n_hit ? tile_orig[done_hits] : (pos + stop_local);
        for (size_t m = 0; m < n_miss && tile_miss[m] < stop_orig; ++m) {
          args.miss_rows[total_miss++] = static_cast<uint16_t>(tile_miss[m]);
        }
        for (size_t f = fallback_begin; f < fallback[0]; ++f) {
          args.miss_rows[total_miss++] =
              static_cast<uint16_t>(fallback[1U + f]);
        }
        if (args.miss_count != nullptr) *args.miss_count = total_miss;
        pos = stop_orig;
        if (done_hits < n_hit || stop_local < chunk) break;
      }
      return pos;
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
  if (impl_->tier == JitCompileTier::kTierD &&
      !CheckGroupAggDisjoint(impl_->group_agg_layout, specs, args.gids,
                             args.count, args.col_vals, args.col_nulls,
                             args.state_buf, args.mapping, args.offset,
                             args.multiplicities, args.encoding)) {
    return 0;
  }
  const uint64_t pf_flag =
      args.state_bytes > TileSizingOptions::kDefaultL2PerCoreBytes ? 2ULL
                                                                   : 0ULL;
  const uint64_t flags = U64(args.encoding) | pf_flag;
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
  alignas(64) array<uint64_t, Impl::kLazyUndoBufWords> undo_buf;
  uint64_t* const undo_ptr = need_undo ? undo_buf.data() : nullptr;
  auto run_non_dense = [&](Impl::GroupAggFn f, Impl::GroupAggVariant var,
                           size_t start, size_t total) -> uint64_t {
    if (undo_ptr == nullptr || (var != Impl::GroupAggVariant::kExec &&
                                var != Impl::GroupAggVariant::kGen)) {
      record_exec(var, total);
      // Row-atomic kernels (`row_atomic_lazy`) index `gids` without a test.
      static constexpr array<uint32_t, 1024> kZeroGids{};
      const bool zero_gids = args.gids == nullptr &&
                             var == Impl::GroupAggVariant::kGen &&
                             num_lazy > Impl::kMaxTileLazySums;
      size_t pos = 0;
      while (true) {
        const size_t chunk =
            zero_gids ? std::min(total - pos, kZeroGids.size()) : total;
        const Impl::GroupAggDesc d{args.col_vals,
                                   args.col_nulls,
                                   args.mapping,
                                   args.multiplicities,
                                   U64(args.offset + start + pos),
                                   flags,
                                   args.col_scales,
                                   nullptr,
                                   nullptr};
        const uint32_t* g = zero_gids              ? kZeroGids.data()
                            : args.gids != nullptr ? args.gids + start
                                                   : nullptr;
        const uint64_t cd = CallJit(f, g, U64(chunk), &d, args.state_buf);
        if (cd == UINT64_MAX) return cd;
        pos += static_cast<size_t>(cd);
        if (cd < chunk || pos >= total) return U64(pos);
      }
    }
    size_t pos = 0;
    while (pos < total) {
      const size_t chunk = std::min<size_t>(total - pos, Impl::kLazyUndoRows);
      const Impl::GroupAggDesc d{args.col_vals,
                                 args.col_nulls,
                                 args.mapping,
                                 args.multiplicities,
                                 U64(args.offset + start + pos),
                                 flags,
                                 args.col_scales,
                                 undo_ptr,
                                 nullptr};
      const uint32_t* g =
          args.gids != nullptr ? (args.gids + start + pos) : nullptr;
      const uint64_t cd = call_undo_tile(f, var, g, chunk, d);
      if (cd == UINT64_MAX) return UINT64_MAX;
      pos += static_cast<size_t>(cd);
      if (cd < chunk) break;
    }
    return U64(pos);
  };
  const uint64_t done = run_non_dense(fn, variant, 0, args.count);
  if (variant == Impl::GroupAggVariant::kSingle && done != UINT64_MAX &&
      done < args.count) {
    auto gen_fn = reinterpret_cast<Impl::GroupAggFn>(
        resolve_fn(Impl::GroupAggVariant::kGen));
    if (gen_fn == nullptr) {
      return static_cast<size_t>(done);
    }
    const size_t rem = args.count - static_cast<size_t>(done);
    const uint64_t rem_done = run_non_dense(gen_fn, Impl::GroupAggVariant::kGen,
                                            static_cast<size_t>(done), rem);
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
      impl_->tier == JitCompileTier::kTierD || args.count == 0 ||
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
      if (sp.nullable && sp.kind != Agg::kCountStar &&
          args.direct_agg_nulls == nullptr) {
        return 0;
      }
    }
  }
  if (impl_->group_agg_uses_two_sum && !ExactF64Sum::CanUseTwoSum()) {
    return 0;
  }
  alignas(64) array<uint64_t, kMaxReduceStageAggs> w0_arr{};
  auto pick_w0 = [&](size_t a) {
    return (aggs[a].expr_index == StageAggBinding::kDirectInput &&
            args.selection == nullptr && star_specs.empty())
               ? PickSoaW0(
                     args.direct_agg_vals[a],
                     aggs[a].spec.nullable ? args.direct_agg_nulls[a] : nullptr,
                     0, args.count)
               : 31ULL;
  };
  const SoaInspectResult insp = InspectSoaGroupStates(
      layout, aggs.size(),
      [&](size_t a) -> const auto& { return aggs[a].spec; }, args.state_buf,
      args.num_groups, args.count, args.agg_col_scales, /*check_tags=*/true,
      pick_w0, w0_arr.data());
  if (!insp.can_soa) return 0;
  if (insp.any_mixed_lazy && args.alloc_exact_sums == nullptr) return 0;
  uint32_t target_inl_mask = 0;
  uint32_t promote_mask = insp.mixed_mask;
  if (insp.inline_mask != 0U) {
    auto& mask_slot = impl_->fused_group_inl_mask[args.is_dense ? 1U : 0U];
    uint32_t compiled = mask_slot.load(kAcq);
    if (compiled == 0U) compiled = CasInlineMask(mask_slot, insp.inline_mask);
    if (compiled != insp.inline_mask) {
      if (args.alloc_exact_sums == nullptr) return 0;
      promote_mask |= insp.inline_mask;
    } else {
      target_inl_mask = compiled;
    }
  }
  if (promote_mask != 0U) {
    for (size_t a = 0; a < aggs.size(); ++a) {
      if ((promote_mask & (uint32_t{1} << a)) != 0U) {
        w0_arr[a] = pick_w0(a);
      }
    }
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
        aggs[a].spec.nullable && aggs[a].spec.kind != Agg::kCountStar &&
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
  Impl::FusedGroupAggFn fn = impl_->fused_group_fns[vidx].load(kAcq);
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
  array<SoaAggSlot, kMaxReduceStageAggs> slots{};
  const SoaSlotLayout sl = BuildSoaAggSlots(
      aggs.size(), [&](size_t a) -> const auto& { return aggs[a].spec; },
      target_inl_mask, slots.data());
  if (sl.num_inl > 0U) {
    for (size_t g = 0; g < args.num_groups; ++g) {
      uint64_t* p = soa_buf.data() + g * stride;
      const uint8_t* rec = args.state_buf + g * layout.record_bytes;
      for (size_t a = 0; a < aggs.size(); ++a) {
        if (!slots[a].inline_sum) continue;
        const auto& f = layout.fields[a];
        p[slots[a].off] =
            AggFieldIsEmpty(layout, f, rec)
                ? 0x8000000000000000ULL
                : U64(AggStateLayout::LoadI64(rec, f.value_offset));
      }
    }
  }
  const uint32_t eff_miss_cap =
      EffMissCap(args.miss_rows, args.miss_count, args.miss_cap);
  const Impl::FusedMissDesc miss_desc{
      .rows = eff_miss_cap > 0 ? args.miss_rows : nullptr,
      .count = eff_miss_cap > 0 ? args.miss_count : nullptr,
      .cap = uint64_t{eff_miss_cap},
  };
  const Impl::FusedTableDesc table_desc{
      .dense_gids = args.dense_gids,
      .dense_base = args.dense_base,
      .dense_span = args.dense_gids != nullptr
                        ? ClampDenseSpan(args.dense_base, args.dense_span)
                        : 0ULL,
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
  array<ExactF64Sum*, 256> inline_promoted{};
  vector<ExactF64Sum*> heap_promoted;
  ExactF64Sum** promoted = nullptr;
  if (promote_mask != 0U) {
    size_t need = 0;
    for (size_t g = 0; g < args.num_groups; ++g) {
      const uint64_t* scratch = soa_buf.data() + g * stride;
      const uint8_t* rec = args.state_buf + g * layout.record_bytes;
      for (size_t a = 0; a < aggs.size(); ++a) {
        if ((promote_mask & (uint32_t{1} << a)) == 0U) continue;
        const uint64_t rows =
            scratch[slots[a].off + slots[a].count_word] & UINT32_MAX;
        if (rows > 0ULL &&
            !AggFieldIsExact(layout, layout.fields[a], aggs[a].spec, rec)) {
          ++need;
        }
      }
    }
    if (need > 0U) {
      if (need <= inline_promoted.size()) {
        promoted = inline_promoted.data();
      } else {
        try {
          heap_promoted.resize(need, nullptr);
        } catch (const std::bad_alloc&) {
          reset_miss();
          return SIZE_MAX;
        }
        promoted = heap_promoted.data();
      }
      if (!args.alloc_exact_sums(args.alloc_exact_sums_ctx, need, promoted)) {
        reset_miss();
        return 0;
      }
      size_t pi = 0;
      for (size_t g = 0; g < args.num_groups; ++g) {
        const uint64_t* scratch = soa_buf.data() + g * stride;
        const uint8_t* rec = args.state_buf + g * layout.record_bytes;
        for (size_t a = 0; a < aggs.size(); ++a) {
          if ((promote_mask & (uint32_t{1} << a)) == 0U) continue;
          const auto& f = layout.fields[a];
          const uint64_t rows =
              scratch[slots[a].off + slots[a].count_word] & UINT32_MAX;
          if (rows == 0ULL || AggFieldIsExact(layout, f, aggs[a].spec, rec)) {
            continue;
          }
          ExactF64Sum* dst = promoted[pi++];
          if (dst == nullptr) {
            reset_miss();
            return 0;
          }
          if (!AggFieldIsEmpty(layout, f, rec)) {
            const uint64_t prior_bits =
                U64(AggStateLayout::LoadI64(rec, f.value_offset));
            if (ExactF64Sum::TryAddBits(dst, prior_bits, 1) == 0) {
              reset_miss();
              return SIZE_MAX;
            }
          }
        }
      }
    }
  }
  size_t promote_idx = 0;
  for (size_t g = 0; g < args.num_groups; ++g) {
    const uint64_t* scratch = soa_buf.data() + g * stride;
    uint8_t* rec = args.state_buf + g * layout.record_bytes;
    for (size_t a = 0; a < aggs.size(); ++a) {
      const auto& sp = aggs[a].spec;
      const auto& f = layout.fields[a];
      const uint64_t* w = scratch + slots[a].off;
      const uint64_t meta = w[slots[a].count_word];
      const uint64_t rows = slots[a].window_sum ? (meta & UINT32_MAX) : meta;
      uint64_t prior_count = 0;
      if (f.has_count) {
        prior_count = U64(AggStateLayout::LoadI64(rec, f.count_offset));
        AggStateLayout::StoreI64(rec, f.count_offset,
                                 static_cast<int64_t>(prior_count + rows));
      }
      if (!ReadsAggValue(sp.kind) || rows == 0ULL) continue;
      if (slots[a].inline_sum) {
        AggFieldStoreInlineSum(layout, f, rec, static_cast<int64_t>(w[0]));
      } else if (slots[a].window_sum) {
        const auto flags = static_cast<uint8_t>(
            ExactF64Sum::kFlagSeen |
            ((meta >> 32) != 0ULL ? ExactF64Sum::kFlagNonNegativeZero : 0U));
        ExactF64Sum* dst = nullptr;
        if ((promote_mask & (uint32_t{1} << a)) != 0U &&
            !AggFieldIsExact(layout, f, sp, rec)) {
          dst = promoted[promote_idx++];
          AggFieldPromoteExact(layout, f, rec, dst);
        } else {
          std::memcpy(&dst, rec + f.value_offset, sizeof(dst));
        }
        if (!ExactF64Sum::TryAddWindow3(dst, static_cast<int>(w0_arr[a]),
                                        static_cast<int64_t>(w[0]),
                                        static_cast<int64_t>(w[1]),
                                        static_cast<int64_t>(w[2]), flags)) {
          return SIZE_MAX;
        }
        AggFieldMarkNonEmpty(layout, f, rec);
      } else {
        const bool first =
            AggFieldIsEmpty(layout, f, rec, prior_count, /*have_count=*/true);
        const bool is_sum = sp.kind == Agg::kSumInt64;
        platform::Int128 delta = 0;
        if (is_sum) std::memcpy(&delta, w, sizeof(delta));
        AggFieldMergeSumOrExtreme(f, sp.kind, rec, first,
                                  static_cast<int64_t>(w[0]), delta, is_sum);
        if (IsDec64SumSpec(sp) && first)
          rec[f.scale_offset] = args.agg_col_scales[a];
        AggFieldMarkSeen(layout, f, sp.meta_kind_byte, rec, first);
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
