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

namespace {
// 1-GPR descriptors shared between the join emitters and `JitHtProbeStage`
// (zero stack args -> low rsp).
struct HtProbeDesc {
  // kFlatAoS16: slots, slot mask. kDirectArray / kBitset: array, min key, key
  // span - 1. kSingleton: -, key, build row. kSwiss16: control bytes, mask.
  const void* table{nullptr};
  uint64_t param0{0};
  uint64_t param1{0};
  const FlatAoS16Slot* swiss_slots{nullptr};
  const LowProbe::Entry* entries{nullptr};
  const int64_t* keys{nullptr};
  // Star-join steps only; each may be null.
  const uint64_t* key_nulls{nullptr};
  const uint32_t* key_row_map{nullptr};
  const uint16_t* active_in{nullptr};
  uint64_t begin{0};
  uint64_t end{0};
  uint64_t invert_anti{0};
  void* out_probe{nullptr};  // uint16_t for star-join steps, else uint32_t
  uint32_t* out_build{nullptr};
  uint64_t* out_heads{nullptr};
  uint32_t* out_cont_probe{nullptr};
  uint64_t* out_cont_next{nullptr};
  uint64_t* out_cont_count{nullptr};
};
struct HtInsertBuildDesc {
  FlatAoS16Slot* slots{nullptr};
  uint64_t mask{0};
  LowProbe::Entry* entries{nullptr};
  const int64_t* flat_keys{nullptr};
  uint64_t begin{0};
  uint64_t end{0};
  uint64_t limit{0};
  uint64_t dedup{0};
  uint64_t* out_meta{nullptr};  // [occupied, dup_0_or_1, deferred_head]
};
struct HtTupleCommonDesc {
  uint64_t mode{0};
  const uint32_t* heads{nullptr};
  const uint32_t* next{nullptr};
  const uint16_t* salt{nullptr};
  const uint8_t* const* build_ptrs{nullptr};
  uint64_t mask{0};
  const uint32_t* sel{nullptr};
  uint64_t begin{0};
  uint64_t end{0};
  uint32_t* out_probe{nullptr};
  uint32_t* out_build{nullptr};
  uint32_t* out_cont_probe{nullptr};
  uint32_t* out_cont_next{nullptr};
  uint64_t* out_cont_count{nullptr};
};
struct HtTupleU128Desc {
  HtTupleCommonDesc c{};
  uint64_t off0{0};
  uint64_t off1{0};
  const int64_t* col0{nullptr};
  const uint64_t* null0{nullptr};
  const int64_t* col1{nullptr};
  const uint64_t* null1{nullptr};
};
struct HtTupleMultiInt64Desc {
  HtTupleCommonDesc c{};
  uint64_t num_keys{0};
  const uint32_t* build_offsets{nullptr};
  const int64_t* const* cols{nullptr};
  const uint64_t* const* nulls{nullptr};
  uint64_t* scratch{nullptr};
};
struct HtTupleCompositeDesc {
  HtTupleCommonDesc c{};
  uint64_t num_keys{0};
  const JitHtProbeStage::CompositeKeyCol* key_cols{nullptr};
  uint64_t* scratch{nullptr};
};
static_assert(offsetof(HtTupleU128Desc, c) == 0 &&
              offsetof(HtTupleMultiInt64Desc, c) == 0 &&
              offsetof(HtTupleCompositeDesc, c) == 0);
}  // namespace

#ifdef TINYLAMB_HAS_LLVM
namespace jit_detail {
namespace {
static_assert(offsetof(FlatAoS16Slot, key) == 0 &&
              offsetof(FlatAoS16Slot, head) == 8 &&
              sizeof(FlatAoS16Slot) == 16);
static_assert(offsetof(LowProbe::Entry, row) == 0 &&
              offsetof(LowProbe::Entry, next) == 8 &&
              sizeof(LowProbe::Entry) == 16);
}  // namespace

// F1/L7/L15: lowers `StageProgram::BuildHtProbe` for all 5 K12 layouts through
// `EmitRegion`. A layout is one lookup from key to head (`kEmpty` on a miss)
// and an output kind one store, so every pairing shares the lane walk, NULL
// handling, prefetch window, and late row gather. Returns false for a
// combination without a kernel (Tier C0 handles it).
bool CodegenBuilder::EmitHtProbeStage(const StageProgram& stage,
                                      string_view fn_name,
                                      JitCompileTier tier) {
  using Op = StageProgram::OpKind;
  using Layout = StageProgram::HtLayout;
  using Out = StageProgram::HtProbeOut;
  using Desc = HtProbeDesc;
  const auto probe_op =
      std::ranges::find(stage.ops, Op::kHtProbe, &StageProgram::Op::kind);
  const auto store_op =
      std::ranges::find(stage.ops, Op::kOutStore, &StageProgram::Op::kind);
  if (probe_op == stage.ops.end() || store_op == stage.ops.end() ||
      probe_op->aux > static_cast<uint32_t>(Layout::kSwiss16) ||
      store_op->aux > static_cast<uint32_t>(Out::kStarStep)) {
    return false;
  }
  const auto layout = static_cast<Layout>(probe_op->aux);
  const auto out = static_cast<Out>(store_op->aux);
  if (!stage.Valid() || !(stage == StageProgram::BuildHtProbe(layout, out)))
    return false;
  const bool flat = layout == Layout::kFlatAoS16;
  const bool direct = layout == Layout::kDirectArray;
  const bool star = out == Out::kStarStep;
  switch (layout) {
    case Layout::kFlatAoS16:
      break;
    case Layout::kDirectArray:
      if (!star && out != Out::kFirstHitExpand) return false;
      break;
    case Layout::kBitset:
    case Layout::kSingleton:
      if (!star && out != Out::kPairs) return false;
      break;
    case Layout::kSwiss16:
      if (out != Out::kHeads) return false;
      break;
  }

  const bool first_hit = out == Out::kFirstHitExpand;
  const bool fused_direct = direct && !star && first_hit;
  constexpr uint64_t kEmpty = FlatAoS16Slot::kEmpty;
  // Keep `fused_direct` at `offsetof(Desc, out_cont_probe)` so LLVM LICM does
  // not hoist all three cold continuation pointers into the small-loop
  // preheader (3 live GPRs instead of 1 `desc` GPR).
  LFn* fn = OpenDescFn(
      u.i64, fn_name,
      fused_direct ? offsetof(Desc, out_cont_probe) : sizeof(Desc), tier);
  auto field = [&](auto Desc::* m) { return DescField(fn->getArg(0), m); };
  Val* table = field(&Desc::table);
  Val* p0 = field(&Desc::param0);
  Val* p1 =
      (direct || layout == Layout::kBitset || layout == Layout::kSingleton)
          ? field(&Desc::param1)
          : nullptr;
  Val* entries = (first_hit || (flat && out != Out::kHeads))
                     ? field(&Desc::entries)
                     : nullptr;
  Val* keys = field(&Desc::keys);
  Val* begin = field(&Desc::begin);
  Val* end = field(&Desc::end);
  Val* out_probe = (out != Out::kHeads) ? field(&Desc::out_probe) : nullptr;
  Val* out_build = (out != Out::kHeads && layout != Layout::kBitset)
                       ? field(&Desc::out_build)
                       : nullptr;
  Val* out_heads = (out == Out::kHeads) ? field(&Desc::out_heads) : nullptr;
  vector<const Val*> ocp_bases, ocn_bases, occ_bases;
  Val* out_cont_probe = nullptr;
  Val* out_cont_next = nullptr;
  Val* out_cont_count = nullptr;
  if (!fused_direct && first_hit) {
    out_cont_probe = field(&Desc::out_cont_probe);
    out_cont_next = field(&Desc::out_cont_next);
    out_cont_count = field(&Desc::out_cont_count);
    ocp_bases.push_back(out_cont_probe);
    ocn_bases.push_back(out_cont_next);
    occ_bases.push_back(out_cont_count);
  }
  Val* key_nulls = star ? field(&Desc::key_nulls) : nullptr;
  Val* row_map = star ? field(&Desc::key_row_map) : nullptr;
  Val* active = star ? field(&Desc::active_in) : nullptr;
  Val* swiss_slots =
      (layout == Layout::kSwiss16) ? field(&Desc::swiss_slots) : nullptr;
  const bool can_invert = star || layout == Layout::kBitset;
  Val* invert = can_invert ? u.Ne(field(&Desc::invert_anti), u.I64(0))
                           : static_cast<Val*>(BFalse(u));
  Val* swiss_mask =
      (layout == Layout::kSwiss16) ? u.And(p0, u.I64(~uint64_t{15})) : nullptr;

  // `(is_null, key)` of lane `p`.
  auto key_at = [&](Val* p) -> pair<Val*, Val*> {
    auto key_of = [&](Val* row) {
      return u.LoadAt(u.i64, keys, row, alignof(int64_t), true);
    };
    if (!star) return {BFalse(u), key_of(p)};
    Val* logical = u.IfElse(
        IsNullP(u, active), "htp.act", [&]() -> Val* { return p; },
        [&]() -> Val* {
          return u.Z64(u.LoadAt(u.i16, active, p, alignof(uint16_t), true));
        });
    Val* has_map = IsNotNullP(u, row_map);
    Val* row = u.IfElse(
        has_map, "htp.map",
        [&]() -> Val* {
          return u.Z64(
              u.LoadAt(u.i32, row_map, logical, alignof(uint32_t), true));
        },
        [&]() -> Val* { return logical; });
    Val* is_nr = u.And(has_map, u.Eq(row, u.I64(uint64_t{kNullRowIndex})));
    Val* is_null = u.IfElse(
        is_nr, "htp.nr", [&]() -> Val* { return BTrue(u); },
        [&]() -> Val* {
          return EmitLaneNulls(1U, key_nulls, row, /*maybe_absent=*/true);
        });
    Val* key = u.IfElse(
        is_null, "htp.k", [&]() -> Val* { return u.I64(0); },
        [&]() -> Val* { return key_of(row); });
    return {is_null, key};
  };
  auto bucket_of = [&](Val* key) { return u.And(EmitHashInt64(u, key), p0); };

  // Portable <16 x i8> 16-way H2 tag match.
  auto lookup_swiss = [&](Val* key, Val* hash) -> Val* {
    auto* v16i8 = VecTy(u.i8, 16);
    Val* tag = Splat(u, 16,
                     Trunc(u,
                           u.And(u.LShr(hash, u.I64(HashSpec::kSaltShift)),
                                 u.I64(HashSpec::kTag7Mask)),
                           u.i8));
    Val* start = u.And(hash, swiss_mask);
    BB* pre = CurBB(u);
    BB* group = u.BB(fn, "sw.grp");
    BB* match = u.BB(fn, "sw.hit");
    BB* check = u.BB(fn, "sw.chk");
    BB* found = u.BB(fn, "sw.ok");
    BB* empty = u.BB(fn, "sw.emp");
    BB* next = u.BB(fn, "sw.nxt");
    BB* done = u.BB(fn, "sw.done");
    Br(u, group);
    SetIP(u, group);
    auto* grp = u.b.CreatePHI(u.i64, 2, "sw.g");
    grp->addIncoming(start, pre);
    Val* ctrl =
        u.b.CreateAlignedLoad(v16i8, IGep(u, u.i8, table, grp), llvm::Align(1));
    Val* tags = u.Z64(BCast(u, u.Eq(ctrl, tag), u.i16));
    Br(u, match);
    SetIP(u, match);
    auto* left = u.b.CreatePHI(u.i64, 2, "sw.hm");
    left->addIncoming(tags, group);
    CBr(u, u.Ne(left, u.I64(0)), check, empty);
    SetIP(u, check);
    Val* slot = u.Add(grp, u.Cttz(left));
    left->addIncoming(u.And(left, u.Sub(left, u.I64(1))), check);
    CBr(u, u.Eq(u.Load(u.i64, EmitRecord16(u, swiss_slots, slot), 16), key),
        found, match);
    SetIP(u, found);
    Val* head = u.Load(u.i64, EmitRecord16(u, swiss_slots, slot, 8), 8);
    Br(u, done);
    SetIP(u, empty);
    Val* has_empty =
        OrRed(u, u.Eq(ctrl, Splat(u, 16, I8(u, SwissGroup16::kEmpty))));
    CBr(u, has_empty, done, next);
    SetIP(u, next);
    Val* wrapped = u.And(u.Add(grp, u.I64(16)), p0);
    grp->addIncoming(wrapped, next);
    CBr(u, u.Eq(wrapped, start), done, group, u.UnlikelyWeights());
    SetIP(u, done);
    return EmitPhi(
        u, u.i64,
        {{head, found}, {u.I64(kEmpty), empty}, {u.I64(kEmpty), next}},
        "sw.res");
  };
  auto lookup = [&](Val* key, Val* hash) -> Val* {
    if (layout == Layout::kSwiss16) return lookup_swiss(key, hash);
    return EmitHtLookupScalar(fn, layout, table, p0, p1, key, hash,
                              /*inbounds=*/true, /*check_wrap=*/true);
  };

  // kOutStore: appends lane `p` at `n` when it survives (kCompact).
  // A head entry index is stored for now; the late gather resolves its row.
  auto append = [&](Val* p, Val* head, Val* n) -> Val* {
    Val* hit = u.Ne(head, u.I64(kEmpty));
    return EmitAppendPair(fn, u.Ne(hit, invert), star ? u.i16 : u.i32, p,
                          out_probe, Trunc(u, head, u.i32),
                          layout == Layout::kBitset ? nullptr : out_build,
                          /*build_optional=*/star, n);
  };

  // L7: warms the state lane `p` will touch.
  auto prefetch_lane = [&](Val* p) {
    const auto [is_null, key] = key_at(p);
    if (direct) {
      Val* slot = u.Sub(key, p0);
      Val* ok = u.And(u.Not(is_null), u.Ule(slot, p1));
      EmitPrefetch(u, IGep(u, u.i32, table, u.Sel(ok, slot, u.I64(0))), false);
    } else if (flat) {
      EmitPrefetch(u, EmitRecord16(u, table, bucket_of(key)), false);
    } else {
      EmitPrefetch(
          u, IGep(u, u.i8, table, u.And(EmitHashInt64(u, key), swiss_mask)),
          false);
    }
  };
  // Lanes at or past `end` re-read lane `p`, which is always in range.
  auto ahead = [&](Val* p, uint64_t distance) {
    Val* q = u.Add(p, u.I64(distance));
    return u.Sel(u.Ult(q, end), q, p);
  };
  // K14 start buckets of the next kRing rows rotate through loop-carried SSA
  // registers (no stack ring), so a hit/miss mispredict on one row never
  // re-exposes the hash latency of the following rows. For `ht_probe_direct`,
  // buffer `(key - p0)` (or `kEmpty` when out of range) across `kDirectRing`
  // SSA registers so `key - base <= span` is evaluated once per row without
  // extra mask/counter register pressure, and fuse `entries[head]` resolution +
  // 1:N continuation capture directly into the 1st pass.
  constexpr unsigned kRing = 2;
  const bool ring = flat && !star;
  auto run = [&](Val* from, Val* n0, bool prefetch, const char* tag) -> Val* {
    if (prefetch) {
      Val* warm = u.Add(from, u.I64(JitHtProbeStage::kPrefetchRows));
      EmitLoopRegion<1U>(
          fn, from, u.Sel(u.Ult(end, warm), end, warm), {},
          string(tag) + ".pf0",
          [&](Val* p, const auto&) -> vector<Val*> {
            prefetch_lane(p);
            return {};
          },
          /*nuw_step=*/true, /*disable_vec_unroll=*/true);
    }
    vector<Val*> init_st{n0};
    for (unsigned k = 0; ring && k < kRing; ++k) {
      Val* q = u.Add(from, u.I64(k));
      init_st.push_back(
          bucket_of(key_at(u.Sel(u.Ult(q, end), q, from)).second));
    }
    const auto out_st = EmitRegion(
        1U, fn, stage, 0, static_cast<uint32_t>(stage.ops.size()), from, end,
        init_st, tag,
        RegionHooks{
            .begin = [&](RegionValueEnv& env) {
              if (prefetch) {
                prefetch_lane(ahead(env.lane, JitHtProbeStage::kPrefetchRows));
              }
            },
            .read = [&](const StageProgram::Op&, RegionValueEnv& env) {
              std::tie(env.is_null, env.key) = key_at(env.lane);
            },
            .hash = [&](const StageProgram::Op&, RegionValueEnv& env) {
              if (!ring) {
                env.hash =
                    flat ? bucket_of(env.key) : EmitHashInt64(u, env.key);
                return;
              }
              env.hash = env.state[1];
              std::rotate(env.state.begin() + 1, env.state.begin() + 2,
                          env.state.end());
              env.state.back() =
                  bucket_of(key_at(ahead(env.lane, kRing)).second);
            },
            .ht_probe = [&](const StageProgram::Op&, RegionValueEnv& env) {
              env.head =
                  star
                      ? u.IfElse(
                            env.is_null, "htp.n",
                            [&]() -> Val* { return u.I64(kEmpty); },
                            [&]() -> Val* { return lookup(env.key, env.hash); })
                      : lookup(env.key, env.hash);
            },
            .out_store = [&](const StageProgram::Op&, RegionValueEnv& env) {
              Val *lane = env.lane, *head = env.head;
              Val*& n_cur = env.state[0];
              if (out == Out::kHeads) {
                u.StoreAt(u.i64, head, out_heads, lane, alignof(uint64_t),
                          true);
              } else if (fused_direct) {
                Val* is_hit = u.Ne(head, u.I64(kEmpty));
                n_cur = u.IfElse(
                    is_hit, "da.hit",
                    [&]() -> Val* {
                      Val* pr32 = Trunc(u, lane, u.i32);
                      u.StoreAt(u.i32, pr32, out_probe, n_cur,
                                alignof(uint32_t), true);
                      // Store `out_build[n_cur]` before the unlikely `da.cont`
                      // block so `brow` is dead across continuation writes and
                      // frees a scratch GPR (zero red-zone spills in da.cont).
                      BB* ent_bb = u.BB(fn, "da.ent.t");
                      BB* raw_bb = u.BB(fn, "da.ent.f");
                      BB* done_bb = u.BB(fn, "da.ent.m");
                      CBr(u, IsNotNullP(u, entries), ent_bb, raw_bb);
                      SetIP(u, ent_bb);
                      Val* brow = Trunc(
                          u, u.Load(u.i64, EmitRecord16(u, entries, head), 16),
                          u.i32);
                      u.StoreAt(u.i32, brow, out_build, n_cur,
                                alignof(uint32_t), true);
                      Val* bnext =
                          u.Load(u.i64, EmitRecord16(u, entries, head, 8), 8);
                      EmitIfThen(
                          u, u.Ne(bnext, u.I64(kEmpty)), "da.cont",
                          [&] {
                            Val* occ = field(&Desc::out_cont_count);
                            occ_bases.push_back(occ);
                            Val* cc = u.Load(u.i64, occ, alignof(uint64_t));
                            u.Store(u.b.CreateAdd(cc, u.I64(1), "", true), occ);
                            Val* ocp = field(&Desc::out_cont_probe);
                            ocp_bases.push_back(ocp);
                            u.StoreAt(u.i32, pr32, ocp, cc, alignof(uint32_t),
                                      true);
                            Val* ocn = field(&Desc::out_cont_next);
                            ocn_bases.push_back(ocn);
                            u.StoreAt(u.i64, bnext, ocn, cc, alignof(uint64_t),
                                      true);
                          },
                          u.UnlikelyWeights());
                      Br(u, done_bb);
                      SetIP(u, raw_bb);
                      u.StoreAt(u.i32, Trunc(u, head, u.i32), out_build, n_cur,
                                alignof(uint32_t), true);
                      Br(u, done_bb);
                      SetIP(u, done_bb);
                      return u.Add(n_cur, u.I64(1));
                    },
                    [&]() -> Val* { return n_cur; });
              } else {
                n_cur = append(lane, head, n_cur);
              }
            },
        });
    return out_st[0];
  };

  BB* entry = CurBB(u);
  BB* body = u.BB(fn, "htp.body");
  BB* exit = u.BB(fn, "htp.exit");
  CBr(u, u.Ult(begin, end), body, exit, u.LikelyWeights());
  SetIP(u, exit);
  auto* n_out = u.b.CreatePHI(u.i64, 3, "htp.out");
  n_out->addIncoming(u.I64(0), entry);
  auto leave = [&](Val* n) {
    n_out->addIncoming(n, CurBB(u));
    Br(u, exit);
  };
  SetIP(u, body);
  const auto feats = tier != JitCompileTier::kTierD
                         ? TryGetHostTargetFeaturesLE()
                         : std::nullopt;
  if (layout == Layout::kSingleton && !star) {
    // Explicit <W x i64> equality + compaction, then the scalar tail.
    const unsigned w =
        feats ? SimdLaneWidth64(*feats, PreferJitVectorWidth()) : 1U;
    Val *from = begin, *n = u.I64(0);
    if (w >= 2U) {
      from = u.Add(begin, u.And(u.Sub(end, begin), u.I64(~uint64_t{w - 1U})));
      Val* row = Splat(u, w, Trunc(u, p1, u.i32));
      n = EmitLoopRegion(
          w, fn, begin, from, {n}, "htp.v",
          [&](Val* p, const auto& st) -> vector<Val*> {
            Val* eq = u.Eq(EmitLaneLoad(w, u.i64, keys, p), Splat(u, w, p0));
            EmitCompressStore(u, fn, row, out_build, st[0], eq, w,
                              /*is_64=*/false, *feats);
            return {EmitAppendRows(u, fn, eq, p, out_probe, st[0], w, *feats)};
          },
          /*nuw_step=*/true, /*disable_vec_unroll=*/true)[0];
    }
    leave(run(from, n, /*prefetch=*/false, "htp.t"));
  } else if (flat || layout == Layout::kSwiss16 || direct) {
    // Prefetch only once the table outgrows L1.
    BB* small = u.BB(fn, "htp.l1");
    BB* big = u.BB(fn, "htp.l2");
    CBr(u,
        direct ? u.Ult(p1, u.I64(16383))
               : u.Ult(p0, u.I64(JitHtProbeStage::kPrefetchMinMask)),
        small, big);
    SetIP(u, small);
    leave(run(begin, u.I64(0), /*prefetch=*/false, "htp.s"));
    SetIP(u, big);
    leave(run(begin, u.I64(0), /*prefetch=*/true, "htp.p"));
  } else {
    leave(run(begin, u.I64(0), /*prefetch=*/false, "htp.s"));
  }

  SetIP(u, exit);
  auto write_cont_count = [&](Val* conts) {
    EmitIfThen(u, IsNotNullP(u, out_cont_count), "htp.wrc",
               [&] { u.Store(conts, out_cont_count); });
  };
  if (!fused_direct && (first_hit || (flat && out != Out::kHeads))) {
    BB* gather = u.BB(fn, "htp.rows");
    BB* done = u.BB(fn, "htp.fin");
    BB* from = CurBB(u);
    Val* resolve = IsNotNullP(u, entries);
    if (star) {
      resolve = u.And(resolve, u.And(IsNotNullP(u, out_build), u.Not(invert)));
    }
    CBr(u, resolve, gather, done, u.LikelyWeights());
    SetIP(u, gather);
    Val* conts = EmitLoopRegion<1U>(
        fn, u.I64(0), n_out, {u.I64(0)}, "htp.g",
        [&](Val* j, const auto& st) -> vector<Val*> {
          Val* head =
              u.Z64(u.LoadAt(u.i32, out_build, j, alignof(uint32_t), true));
          Val* row = u.Load(u.i64, EmitRecord16(u, entries, head), 16);
          u.StoreAt(u.i32, Trunc(u, row, u.i32), out_build, j,
                    alignof(uint32_t), true);
          if (!first_hit) return {st[0]};
          Val* next = u.Load(u.i64, EmitRecord16(u, entries, head, 8), 8);
          Val* has_next = u.Ne(next, u.I64(kEmpty));
          EmitIfThen(
              u, has_next, "htp.cont",
              [&] {
                u.StoreAt(
                    u.i32,
                    u.LoadAt(u.i32, out_probe, j, alignof(uint32_t), true),
                    out_cont_probe, st[0], alignof(uint32_t), true);
                u.StoreAt(u.i64, next, out_cont_next, st[0], alignof(uint64_t),
                          true);
              },
              u.UnlikelyWeights());
          return {u.Add(st[0], u.Z64(has_next))};
        })[0];
    BB* gathered = CurBB(u);
    Br(u, done);
    SetIP(u, done);
    if (first_hit) {
      write_cont_count(u.Phi2(u.i64, u.I64(0), from, conts, gathered));
    }
  }
  Ret(u, n_out);
  if (tier != JitCompileTier::kTierD) {
    TagDisjointMemOps(fn, "tinylamb.ht_probe",
                      {{"desc", {fn->getArg(0)}},
                       {"table", {table}},
                       {"swiss_slots", {swiss_slots}},
                       {"entries", {entries}},
                       {"in", {keys, key_nulls, row_map, active}},
                       {"out_probe", {out_probe}},
                       {"out_build", {out_build}},
                       {"out_heads", {out_heads}},
                       {"out_cont_probe", ocp_bases},
                       {"out_cont_next", ocn_bases},
                       {"out_cont_count", occ_bases}});
  }
  return true;
}

// F2: lowers `StageProgram::BuildHtInsertBuild(kFlatAoS16)` through
// `EmitLoopRegion<1>` with L7 write-intent prefetch.
bool CodegenBuilder::EmitHtInsertBuildStage(const StageProgram& stage,
                                            string_view fn_name,
                                            JitCompileTier tier) {
  using Desc = HtInsertBuildDesc;
  if (!stage.Valid() || !(stage == StageProgram::BuildHtInsertBuild(
                                       StageProgram::HtLayout::kFlatAoS16))) {
    return false;
  }
  constexpr uint64_t kEmpty = FlatAoS16Slot::kEmpty;
  LFn* fn = OpenDescFn(u.void_ty, fn_name, offsetof(Desc, out_meta), tier);
  auto field = [&](auto Desc::* m) { return DescField(fn->getArg(0), m); };
  Val* slots = field(&Desc::slots);
  Val* mask = field(&Desc::mask);
  Val* entries = field(&Desc::entries);
  Val* flat_keys = field(&Desc::flat_keys);
  Val* end = field(&Desc::end);
  Val* limit = field(&Desc::limit);
  Val* dedup = u.Ne(field(&Desc::dedup), u.I64(0));
  vector<const Val*> out_meta_bases;
  auto load_out_meta = [&]() -> Val* {
    Val* om = field(&Desc::out_meta);
    out_meta_bases.push_back(om);
    return om;
  };
  {
    // Stash deferred overflow tail/head in `out_meta[0]` / `out_meta[2]` so
    // the hot loop carries only one packed PHI `(occupied << 1) | any_dup`.
    Val* om0 = load_out_meta();
    u.StoreAt(u.i64, u.I64(kEmpty), om0, u.I64(0), alignof(uint64_t), true);
    u.StoreAt(u.i64, u.I64(kEmpty), om0, u.I64(2), alignof(uint64_t), true);
  }
  auto next_of = [&](Val* entry) { return EmitRecord16(u, entries, entry, 8); };
  auto key_of = [&](Val* entry) {
    Val* row = u.Load(u.i64, EmitRecord16(u, entries, entry), 16);
    return u.LoadAt(u.i64, flat_keys, row, alignof(int64_t), true);
  };
  auto bucket_of = [&](Val* key) { return u.And(EmitHashInt64(u, key), mask); };

  // State: `(occupied << 1) | any_dup`.
  const auto res = EmitLoopRegion<1U>(
      fn, field(&Desc::begin), end, {u.I64(0)}, "htb",
      [&](Val* i, const auto& st) -> vector<Val*> {
        Val* q = u.Add(i, u.I64(8));
        EmitPrefetch(
            u,
            EmitRecord16(u, slots,
                         bucket_of(key_of(u.Sel(u.Ult(q, end), q, i)))),
            /*for_write=*/true);
        Val* key = key_of(i);
        Val* start = bucket_of(key);
        BB* pre = CurBB(u);
        BB* probe = u.BB(fn, "htb.p");
        BB* check = u.BB(fn, "htb.k");
        BB* step = u.BB(fn, "htb.s");
        BB* link_new = u.BB(fn, "htb.new");
        BB* dup = u.BB(fn, "htb.ex");
        BB* link_dup = u.BB(fn, "htb.exd");
        BB* full = u.BB(fn, "htb.ovf");
        BB* join = u.BB(fn, "htb.j");
        vector<pair<BB*, Val*>> exits;
        auto leave = [&](Val* packed) { exits.emplace_back(CurBB(u), packed); };
        Br(u, probe);
        SetIP(u, probe);
        auto* pos = u.b.CreatePHI(u.i64, 2, "htb.pos");
        pos->addIncoming(start, pre);
        Val* slot = EmitRecord16(u, slots, pos);
        Val* head_ptr = EmitRecord16(u, slots, pos, 8);
        Val* head = u.Load(u.i64, head_ptr, 8);
        CBr(u, u.Eq(head, u.I64(kEmpty)), link_new, check);
        SetIP(u, check);
        CBr(u, u.Eq(u.Load(u.i64, slot, 16), key), dup, step);
        SetIP(u, step);
        Val* pos1 = u.Add(pos, u.I64(1));
        Val* wrapped = u.And(pos1, mask);
        pos->addIncoming(wrapped, step);
        CBr(u, u.Or(u.Eq(pos1, limit), u.Eq(wrapped, start)), full, probe,
            u.UnlikelyWeights());

        SetIP(u, link_new);
        u.Store(key, slot);
        u.Store(u.I64(kEmpty), next_of(i));
        u.Store(i, head_ptr);
        leave(u.b.CreateAdd(st[0], u.I64(2), "", /*HasNUW=*/true));
        Br(u, join);
        SetIP(u, dup);
        leave(st[0]);
        CBr(u, dedup, join, link_dup);
        SetIP(u, link_dup);
        u.Store(head, next_of(i));
        u.Store(i, head_ptr);
        leave(u.Or(st[0], u.I64(1)));
        Br(u, join);
        // No slot left within `limit`: chain the row for the caller.
        SetIP(u, full);
        Val* om = load_out_meta();
        Val* cur_tail = u.LoadAt(u.i64, om, u.I64(0), alignof(uint64_t), true);
        u.Store(i, u.Sel(u.Eq(cur_tail, u.I64(kEmpty)),
                         IGep(u, u.i64, om, u.I64(2)), next_of(cur_tail)));
        u.StoreAt(u.i64, i, om, u.I64(0), alignof(uint64_t), true);
        leave(st[0]);
        Br(u, join);

        SetIP(u, join);
        auto* phi = u.b.CreatePHI(u.i64, 4);
        for (const auto& [from, val] : exits) phi->addIncoming(val, from);
        return {phi};
      },
      /*nuw_step=*/true, /*disable_vec_unroll=*/true);

  Val* out_meta = load_out_meta();
  Val* ovf_tail = u.LoadAt(u.i64, out_meta, u.I64(0), alignof(uint64_t), true);
  BB* term = u.BB(fn, "htb.term");
  BB* done = u.BB(fn, "htb.done");
  CBr(u, u.Ne(ovf_tail, u.I64(kEmpty)), term, done, u.UnlikelyWeights());
  SetIP(u, term);
  u.Store(u.I64(kEmpty), next_of(ovf_tail));
  Br(u, done);
  SetIP(u, done);
  u.StoreAt(u.i64, u.LShr(res[0], u.I64(1)), out_meta, u.I64(0),
            alignof(uint64_t), true);
  u.StoreAt(u.i64, u.And(res[0], u.I64(1)), out_meta, u.I64(1),
            alignof(uint64_t), true);
  u.b.CreateRetVoid();
  if (tier != JitCompileTier::kTierD) {
    TagDisjointMemOps(fn, "tinylamb.ht_build",
                      {{"desc", {fn->getArg(0)}},
                       {"slots", {slots}},
                       {"entries", {entries}},
                       {"flat_keys", {flat_keys}},
                       {"out_meta", std::move(out_meta_bases)}});
  }
  return true;
}

// P2-1: lowers composite-key probes over salted open-chaining tuple tables
// (`kTupleU128`, `kTupleMultiInt64`, `kTupleComposite`) as one single-function
// kernel per layout with caller-provided scratch (zero allocas), software
// prefetch, and `!alias.scope` / `!noalias` disjointness tags.
bool CodegenBuilder::EmitHtProbeCompositeStage(JitHtProbeStage::Kernel kernel,
                                               string_view fn_name,
                                               JitCompileTier tier) {
  using K = JitHtProbeStage::Kernel;
  using CCol = JitHtProbeStage::CompositeKeyCol;
  const bool is_u128 = kernel == K::kTupleU128;
  const bool is_multi = kernel == K::kTupleMultiInt64;
  const bool is_comp = kernel == K::kTupleComposite;
  if (!is_u128 && !is_multi && !is_comp) return false;
  // Omit `dereferenceable` on composite probe descriptors so LICM does not
  // hoist cold chain/emit pointer loads into entry and copy them to `(%rsp)`.
  LFn* fn = OpenDescFn(u.i64, fn_name, 0U, tier);
  Val* darg = fn->getArg(0);
  using CDesc = HtTupleCommonDesc;
  auto f = [&](auto CDesc::* m) { return DescField(darg, m); };
  auto fu = [&](auto HtTupleU128Desc::* m) { return DescField(darg, m); };
  auto fm = [&](auto HtTupleMultiInt64Desc::* m) { return DescField(darg, m); };
  auto fc = [&](auto HtTupleCompositeDesc::* m) { return DescField(darg, m); };
  vector<const Val*> ocp_bases, ocn_bases, occ_bases;
  vector<const Val*> heads_bases, scratch_bases, in_ptrs, tuple_ptrs;
  vector<const Val*> next_bases, salt_bases, bptrs_bases, out_probe_bases,
      out_build_bases;
  auto track = [](Val* v, vector<const Val*>& dst) -> Val* {
    dst.push_back(v);
    return v;
  };
  auto load_ocp = [&] { return f(&CDesc::out_cont_probe); };
  auto load_ocn = [&] { return f(&CDesc::out_cont_next); };
  auto load_occ = [&] { return f(&CDesc::out_cont_count); };
  auto load_mode = [&] { return f(&CDesc::mode); };
  auto load_next = [&] { return track(f(&CDesc::next), next_bases); };
  auto load_salt = [&] { return track(f(&CDesc::salt), salt_bases); };
  auto load_bptrs = [&] { return track(f(&CDesc::build_ptrs), bptrs_bases); };
  auto load_out_probe = [&] {
    return track(f(&CDesc::out_probe), out_probe_bases);
  };
  auto load_out_build = [&] {
    return track(f(&CDesc::out_build), out_build_bases);
  };

  const bool defer_desc = !is_u128;
  Val* mode = defer_desc ? nullptr : load_mode();
  Val* heads = defer_desc ? nullptr : track(f(&CDesc::heads), heads_bases);
  Val* mask = defer_desc ? nullptr : f(&CDesc::mask);
  Val* sel = defer_desc ? nullptr : f(&CDesc::sel);
  Val* begin = f(&CDesc::begin);
  Val* end = f(&CDesc::end);

  Val* null0 = is_u128 ? fu(&HtTupleU128Desc::null0) : nullptr;
  Val* null1 = is_u128 ? fu(&HtTupleU128Desc::null1) : nullptr;
  Val* num_keys = defer_desc ? nullptr : u.I64(2);
  Val* key_cols = nullptr;
  Val* scratch = nullptr;

  auto load_sel = [&] { return sel ? sel : f(&CDesc::sel); };

  auto load_heads = [&] {
    return heads ? heads : track(f(&CDesc::heads), heads_bases);
  };
  auto load_mask = [&] { return mask ? mask : f(&CDesc::mask); };
  auto load_num_keys = [&] {
    return num_keys ? num_keys
                    : (is_multi ? fm(&HtTupleMultiInt64Desc::num_keys)
                                : fc(&HtTupleCompositeDesc::num_keys));
  };
  auto load_key_cols = [&] {
    return key_cols ? key_cols
                    : track(fc(&HtTupleCompositeDesc::key_cols), in_ptrs);
  };
  auto load_scratch = [&] {
    return scratch ? scratch
                   : track(is_multi ? fm(&HtTupleMultiInt64Desc::scratch)
                                    : fc(&HtTupleCompositeDesc::scratch),
                           scratch_bases);
  };

  constexpr uint32_t kNil32 = std::numeric_limits<uint32_t>::max();
  Val* nil32 = u.I32(kNil32);
  Val* nil64 = u.I64(kNil32);
  Val* has_sel = sel ? IsNotNullP(u, sel) : nullptr;
  Val* want_pf = is_u128
                     ? Uge(u, mask, u.I64(JitHtProbeStage::kPrefetchMinMask))
                     : static_cast<Val*>(BFalse(u));

  BB* corrupt_bb = is_comp ? u.BB(fn, "htc.corrupt") : nullptr;
  if (corrupt_bb != nullptr) {
    SetIP(u, corrupt_bb);
    Ret(u, u.I64(SIZE_MAX));
    SetIP(u, &fn->getEntryBlock());
  }

  // Track all indirect input pointers in `in_ptrs` and tuple row pointers in
  // `tuple_ptrs` so `!noalias` decouples output stores from every input load.
  if (is_u128) {
    in_ptrs.insert(in_ptrs.end(), {null0, null1});
  }

  auto load_col0 = [&] { return track(fu(&HtTupleU128Desc::col0), in_ptrs); };
  auto load_col1 = [&] { return track(fu(&HtTupleU128Desc::col1), in_ptrs); };
  // Every `MakeTupleCommonDesc` caller initializes `uint64_t ccnt = 0;` so we
  // do not load/store `*out_cont_count` in the entry block (which would CSE
  // with cold `htc.ecw` and spill `out_cont_count` across the whole loop).
  auto map_row = [&](Val* r) -> pair<Val*, Val*> {
    Val* cur_sel = load_sel();
    Val* cur_has_sel = has_sel ? has_sel : IsNotNullP(u, cur_sel);
    Val* pr = u.IfElse(
        cur_has_sel, "htc.sel",
        [&]() -> Val* {
          return u.Z64(u.LoadAt(u.i32, cur_sel, r, alignof(uint32_t), true));
        },
        [&]() -> Val* { return r; });
    return {pr, u.And(cur_has_sel, u.Eq(pr, u.I64(uint64_t{kNullRowIndex})))};
  };

  auto u128_is_null = [&](Val* nr, Val* pr, const char* t0, const char* t1) {
    Val* n0 = u.IfElse(
        nr, t0, [&]() -> Val* { return BTrue(u); },
        [&]() -> Val* { return EmitLaneNulls(1U, null0, pr, true); });
    return u.IfElse(
        n0, t1, [&]() -> Val* { return BTrue(u); },
        [&]() -> Val* { return EmitLaneNulls(1U, null1, pr, true); });
  };
  auto u128_load_hash = [&](Val* pr) -> array<Val*, 3> {
    Val* k0 = u.LoadAt(u.i64, load_col0(), pr, alignof(int64_t), true);
    Val* k1 = u.LoadAt(u.i64, load_col1(), pr, alignof(int64_t), true);
    return {k0, k1,
            EmitHashCombine64(u, EmitHashInt64(u, k0), EmitHashInt64(u, k1))};
  };
  auto load_u64_unaligned = [&](Val* base, Val* off) -> Val* {
    return u.b.CreateAlignedLoad(u.i64, IGep(u, u.i8, base, off),
                                 llvm::Align(1));
  };
  auto emit_u128_prefetch = [&](Val* r) {
    Val* q = u.Add(r, u.I64(8));
    EmitIfThen(u, u.And(want_pf, u.Ult(q, end)), "htc.pfc", [&] {
      const auto [pr, nr] = map_row(q);
      EmitIfThen(
          u, u.Not(u128_is_null(nr, pr, "htc.pn0", "htc.pn1")), "htc.pfd", [&] {
            const auto [pk0, pk1, ph] = u128_load_hash(pr);
            (void)pk0;
            (void)pk1;
            EmitPrefetch(u, IGep(u, u.i32, heads, u.And(ph, mask)), false);
          });
    });
  };

  auto emit_body = [&](Val* r, const auto& st) -> vector<Val*> {
    Val* out_n = st[0];
    if (is_u128) emit_u128_prefetch(r);
    const auto [pr, is_nr] = map_row(r);

    // 1. Decode keys and compute (is_null, is_miss, hash, [k0, k1]).
    Val* is_null = BFalse(u);
    Val* is_miss = BFalse(u);
    Val* h_val = u.I64(0);
    Val* u_k0 = u.I64(0);
    Val* u_k1 = u.I64(0);
    if (is_u128) {
      is_null = u128_is_null(is_nr, pr, "htc.n0", "htc.n1");
      BB* k_load = u.BB(fn, "htc.kl");
      BB* k_done = u.BB(fn, "htc.kd");
      BB* k_pre = CurBB(u);
      CBr(u, is_null, k_done, k_load, u.UnlikelyWeights());
      SetIP(u, k_load);
      const auto [lk0, lk1, lh] = u128_load_hash(pr);
      Br(u, k_done);
      SetIP(u, k_done);
      u_k0 = u.Phi2(u.i64, u.I64(0), k_pre, lk0, k_load);
      u_k1 = u.Phi2(u.i64, u.I64(0), k_pre, lk1, k_load);
      h_val = u.Phi2(u.i64, u.I64(0), k_pre, lh, k_load);
    } else if (is_multi) {
      // Split multi-int64 key probing into (1) optional null scan and (2) hash
      // loop storing into `scratch` so each inner loop stays within x86-64 GPRs
      // and `htc.eq` reads `scratch` without keeping `pr`/`sel`/`cols` live.
      BB* kl_pre = CurBB(u);
      BB* kl_go = u.BB(fn, "htc.kg");
      BB* kn_pre = u.BB(fn, "htc.knp");
      BB* kn_hdr = u.BB(fn, "htc.knh");
      BB* kn_step = u.BB(fn, "htc.kns");
      BB* kn_done = u.BB(fn, "htc.knd");
      BB* kh_hdr = u.BB(fn, "htc.kh");
      BB* kh_body = u.BB(fn, "htc.kb");
      BB* kl_done = u.BB(fn, "htc.kdone");
      CBr(u, is_nr, kl_done, kl_go, u.UnlikelyWeights());
      SetIP(u, kl_go);
      Val* na_k = track(fm(&HtTupleMultiInt64Desc::nulls), in_ptrs);
      CBr(u, IsNullP(u, na_k), kn_done, kn_pre);
      SetIP(u, kn_pre);
      Val* nk_n = load_num_keys();
      Br(u, kn_hdr);
      SetIP(u, kn_hdr);
      auto* ni = u.b.CreatePHI(u.i64, 2, "htc.ni");
      ni->addIncoming(u.I64(0), kn_pre);
      CBr(u, u.Ult(ni, nk_n), kn_step, kn_done);
      SetIP(u, kn_step);
      Val* nbm = u.LoadAt(u.ptr, na_k, ni, alignof(void*), true);
      in_ptrs.push_back(nbm);
      Val* kn = EmitLaneNulls(1U, nbm, pr, true);
      BB* kn_from = CurBB(u);
      BB* kn_nxt = u.BB(fn, "htc.knn");
      CBr(u, kn, kl_done, kn_nxt, u.UnlikelyWeights());
      SetIP(u, kn_nxt);
      ni->addIncoming(u.b.CreateAdd(ni, u.I64(1), "", true), kn_nxt);
      Br(u, kn_hdr);
      SetIP(u, kn_done);
      Val* nk_k = load_num_keys();
      Val* ca_k = track(fm(&HtTupleMultiInt64Desc::cols), in_ptrs);
      Val* sc_k = load_scratch();
      Br(u, kh_hdr);
      SetIP(u, kh_hdr);
      auto* ki = u.b.CreatePHI(u.i64, 2, "htc.ki");
      auto* kh = u.b.CreatePHI(u.i64, 2, "htc.khv");
      ki->addIncoming(u.I64(0), kn_done);
      kh->addIncoming(u.I64(0), kn_done);
      CBr(u, u.Ult(ki, nk_k), kh_body, kl_done);
      SetIP(u, kh_body);
      Val* col_p = u.LoadAt(u.ptr, ca_k, ki, alignof(void*), true);
      in_ptrs.push_back(col_p);
      Val* ev = u.LoadAt(u.i64, col_p, pr, alignof(uint64_t), true);
      u.StoreAt(u.i64, ev, sc_k, ki, alignof(uint64_t), true);
      Val* eh = EmitHashInt64(u, ev);
      Val* next_h = u.Sel(u.Eq(ki, u.I64(0)), eh, EmitHashCombine64(u, kh, eh));
      ki->addIncoming(u.b.CreateAdd(ki, u.I64(1), "", true), kh_body);
      kh->addIncoming(next_h, kh_body);
      Br(u, kh_hdr);
      SetIP(u, kl_done);
      is_null = EmitPhi(
          u, u.i1,
          {{BTrue(u), kl_pre}, {BTrue(u), kn_from}, {BFalse(u), kh_hdr}});
      is_miss = BFalse(u);
      h_val = EmitPhi(u, u.i64,
                      {{u.I64(0), kl_pre}, {u.I64(0), kn_from}, {kh, kh_hdr}});
    } else {
      BB* kl_pre = CurBB(u);
      BB* kl_go = u.BB(fn, "htc.kg");
      BB* kl_hdr = u.BB(fn, "htc.kh");
      BB* kl_step = u.BB(fn, "htc.ks");
      BB* kl_val = u.BB(fn, "htc.kv");
      BB* kl_done = u.BB(fn, "htc.kdone");
      CBr(u, is_nr, kl_done, kl_go, u.UnlikelyWeights());
      // Hoist per-key descriptor pointers into the non-null preheader of
      // `htc.kh` (still conditional on `!is_nr` so entry does not spill them,
      // while avoiding invariant reloads inside the inner `htc.kh` loop).
      SetIP(u, kl_go);
      Val* nk_k = load_num_keys();
      Val* na_k = nullptr;
      Val* ca_k = nullptr;
      Val* kc_k = load_key_cols();
      Val* sc_k = load_scratch();
      Br(u, kl_hdr);
      SetIP(u, kl_hdr);
      auto* ki = u.b.CreatePHI(u.i64, 2, "htc.ki");
      auto* kh = u.b.CreatePHI(u.i64, 2, "htc.khv");
      auto* km = u.b.CreatePHI(u.i1, 2, "htc.km");
      ki->addIncoming(u.I64(0), kl_go);
      kh->addIncoming(u.I64(0), kl_go);
      km->addIncoming(BFalse(u), kl_go);
      CBr(u, u.Ult(ki, nk_k), kl_step, kl_done);
      SetIP(u, kl_step);
      Val* k_nbm = nullptr;
      Val* k_col_ptr = nullptr;
      if (is_multi) {
        Val* has_nulls = IsNotNullP(u, na_k);
        k_nbm = u.IfElse(
            has_nulls, "htc.mnb",
            [&]() -> Val* {
              return u.LoadAt(u.ptr, na_k, ki, alignof(void*), true);
            },
            [&]() -> Val* { return llvm::ConstantPointerNull::get(u.ptr); });
      } else {
        k_col_ptr = IGep(u, u.i8, kc_k, u.Mul(ki, u.I64(sizeof(CCol))));
        k_nbm =
            u.Load(u.ptr, FieldPtr(k_col_ptr, &CCol::null_bm), alignof(void*));
      }
      in_ptrs.push_back(k_nbm);
      Val* col_null = EmitLaneNulls(1U, k_nbm, pr, true);
      BB* kl_null_from = CurBB(u);
      CBr(u, col_null, kl_done, kl_val, u.UnlikelyWeights());
      SetIP(u, kl_val);
      Val* elem_v = nullptr;
      Val* elem_h = nullptr;
      Val* next_miss = km;
      if (is_multi) {
        Val* ck = u.LoadAt(u.ptr, ca_k, ki, alignof(void*), true);
        in_ptrs.push_back(ck);
        elem_v = u.LoadAt(u.i64, ck, pr, alignof(int64_t), true);
        elem_h = EmitHashInt64(u, elem_v);
      } else {
        Val* cb = u.Z64(u.Load(u.i8, FieldPtr(k_col_ptr, &CCol::code_bytes),
                               alignof(uint8_t)));
        Val* kdata =
            u.Load(u.ptr, FieldPtr(k_col_ptr, &CCol::data), alignof(void*));
        in_ptrs.push_back(kdata);
        BB* cv_i64 = u.BB(fn, "htc.ci64");
        BB* cv_dict = u.BB(fn, "htc.cd");
        BB* cv_c1 = u.BB(fn, "htc.c1");
        BB* cv_c24 = u.BB(fn, "htc.c24");
        BB* cv_c2 = u.BB(fn, "htc.c2");
        BB* cv_c4 = u.BB(fn, "htc.c4");
        BB* cv_chk = u.BB(fn, "htc.cchk");
        BB* cv_hit = u.BB(fn, "htc.chit");
        BB* cv_join = u.BB(fn, "htc.cj");
        CBr(u, u.Eq(cb, u.I64(8)), cv_i64, cv_dict);
        SetIP(u, cv_i64);
        Val* iv = u.LoadAt(u.i64, kdata, pr, alignof(int64_t), true);
        Val* ih = u.Sel(km, u.I64(0), EmitHashInt64(u, iv));
        Br(u, cv_join);
        SetIP(u, cv_dict);
        CBr(u, u.Eq(cb, u.I64(1)), cv_c1, cv_c24);
        SetIP(u, cv_c1);
        Val* d1 = u.Z64(u.LoadAt(u.i8, kdata, pr, 1, true));
        Br(u, cv_chk);
        SetIP(u, cv_c24);
        CBr(u, u.Eq(cb, u.I64(2)), cv_c2, cv_c4);
        SetIP(u, cv_c2);
        Val* d2 = u.Z64(u.LoadAt(u.i16, kdata, pr, 2, true));
        Br(u, cv_chk);
        SetIP(u, cv_c4);
        Val* d4 = u.Z64(u.LoadAt(u.i32, kdata, pr, 4, true));
        Br(u, cv_chk);
        SetIP(u, cv_chk);
        Val* raw_c = EmitPhi(u, u.i64, {{d1, cv_c1}, {d2, cv_c2}, {d4, cv_c4}},
                             "htc.rc");
        Val* dsz = u.Z64(u.Load(u.i32, FieldPtr(k_col_ptr, &CCol::dict_size),
                                alignof(uint32_t)));
        EmitBailIf(fn, Uge(u, raw_c, dsz), corrupt_bb, "htc.crm");
        Val* kremap =
            u.Load(u.ptr, FieldPtr(k_col_ptr, &CCol::remap), alignof(void*));
        in_ptrs.push_back(kremap);
        Val* bcode = u.IfElse(
            IsNotNullP(u, kremap), "htc.rm",
            [&]() -> Val* {
              return u.Z64(
                  u.LoadAt(u.i32, kremap, raw_c, alignof(uint32_t), true));
            },
            [&]() -> Val* { return raw_c; });
        Val* c_miss = u.Or(km, u.Eq(bcode, nil64));
        BB* cv_rm_from = CurBB(u);
        CBr(u, c_miss, cv_join, cv_hit);
        SetIP(u, cv_hit);
        Val* kdhash = u.Load(u.ptr, FieldPtr(k_col_ptr, &CCol::dict_hashes),
                             alignof(void*));
        in_ptrs.push_back(kdhash);
        Val* dh = u.LoadAt(u.i64, kdhash, bcode, alignof(uint64_t), true);
        Br(u, cv_join);
        SetIP(u, cv_join);
        elem_v = EmitPhi(u, u.i64,
                         {{iv, cv_i64}, {nil64, cv_rm_from}, {bcode, cv_hit}});
        elem_h = EmitPhi(u, u.i64,
                         {{ih, cv_i64}, {u.I64(0), cv_rm_from}, {dh, cv_hit}});
        next_miss = EmitPhi(
            u, u.i1,
            {{km, cv_i64}, {BTrue(u), cv_rm_from}, {BFalse(u), cv_hit}});
      }
      u.StoreAt(u.i64, elem_v, sc_k, ki, alignof(uint64_t), true);
      Val* next_h =
          u.Sel(u.Eq(ki, u.I64(0)), elem_h, EmitHashCombine64(u, kh, elem_h));
      Val* ki1 = u.b.CreateAdd(ki, u.I64(1), "", true);
      BB* kl_back = CurBB(u);
      ki->addIncoming(ki1, kl_back);
      kh->addIncoming(next_h, kl_back);
      km->addIncoming(next_miss, kl_back);
      Br(u, kl_hdr);
      SetIP(u, kl_done);
      is_null = EmitPhi(
          u, u.i1,
          {{BTrue(u), kl_pre}, {BFalse(u), kl_hdr}, {BTrue(u), kl_null_from}});
      is_miss = EmitPhi(
          u, u.i1,
          {{BFalse(u), kl_pre}, {km, kl_hdr}, {BFalse(u), kl_null_from}});
      h_val =
          EmitPhi(u, u.i64,
                  {{u.I64(0), kl_pre}, {kh, kl_hdr}, {u.I64(0), kl_null_from}});
    }

    // 2. Bucket lookup + chain walk (skipped on NULL or dict miss).
    BB* p_pre = CurBB(u);
    BB* p_probe = u.BB(fn, "htc.pr");
    BB* p_hdr = u.BB(fn, "htc.ch");
    BB* p_cmp = u.BB(fn, "htc.cc");
    BB* p_nxt = u.BB(fn, "htc.cn");
    BB* p_emit = u.BB(fn, "htc.em");
    Val* pre_mask = (is_multi || is_u128)
                        ? static_cast<Val*>(u.I64(0b10100ULL))
                        : u.Sel(is_null, u.I64(0b10100ULL), u.I64(0b11100ULL));
    CBr(u, u.Or(is_null, is_miss), p_emit, p_probe);
    SetIP(u, p_probe);
    Val* bucket = u.And(h_val, load_mask());
    Val* want_salt =
        Trunc(u, u.LShr(h_val, u.I64(HashSpec::kSaltShift)), u.i16);
    Val* head32 =
        u.LoadAt(u.i32, load_heads(), bucket, alignof(uint32_t), true);
    Val* next_p = defer_desc ? nullptr : load_next();
    Val* salt_p = defer_desc ? nullptr : load_salt();
    Val* bptrs_p = defer_desc ? nullptr : load_bptrs();
    Br(u, p_hdr);
    SetIP(u, p_hdr);
    auto* cur32 = u.b.CreatePHI(u.i32, 2, "htc.e");
    cur32->addIncoming(head32, p_probe);
    CBr(u, u.Eq(cur32, nil32), p_emit, p_cmp);
    SetIP(u, p_cmp);
    Val* cur64 = u.Z64(cur32);
    EmitPrefetch(u, IGep(u, u.ptr, bptrs_p ? bptrs_p : load_bptrs(), cur64),
                 false);
    Val* esalt = u.LoadAt(u.i16, salt_p ? salt_p : load_salt(), cur64,
                          alignof(uint16_t), true);
    Val* eq = u.IfElse(
        u.Eq(esalt, want_salt), "htc.eq",
        [&]() -> Val* {
          Val* bptr = nullptr;
          if (!is_comp) {
            bptr = u.LoadAt(u.ptr, bptrs_p ? bptrs_p : load_bptrs(), cur64,
                            alignof(void*), true);
            tuple_ptrs.push_back(bptr);
          }
          if (is_u128) {
            Val* b0 = load_u64_unaligned(bptr, fu(&HtTupleU128Desc::off0));
            Val* b1 = load_u64_unaligned(bptr, fu(&HtTupleU128Desc::off1));
            return u.Eq(u.Or(u.Xor(u_k0, b0), u.Xor(u_k1, b1)), u.I64(0));
          }
          Val* nk_eq = load_num_keys();
          Val* bo_eq =
              is_multi
                  ? track(fm(&HtTupleMultiInt64Desc::build_offsets), in_ptrs)
                  : nullptr;
          Val* sc_eq = load_scratch();
          Val* kc_eq = is_comp ? load_key_cols() : nullptr;
          BB* eq_pre = CurBB(u);
          BB* eq_hdr = u.BB(fn, "htc.eh");
          BB* eq_step = u.BB(fn, "htc.es");
          BB* eq_done = u.BB(fn, "htc.ed");
          Br(u, eq_hdr);
          SetIP(u, eq_hdr);
          auto* ek = u.b.CreatePHI(u.i64, 2);
          ek->addIncoming(u.I64(0), eq_pre);
          CBr(u, u.Ult(ek, nk_eq), eq_step, eq_done);
          SetIP(u, eq_step);
          Val* want_v = u.LoadAt(u.i64, sc_eq, ek, alignof(uint64_t), true);
          Val* got_v = nullptr;
          if (is_multi) {
            got_v = load_u64_unaligned(
                bptr,
                u.Z64(u.LoadAt(u.i32, bo_eq, ek, alignof(uint32_t), true)));
          } else {
            Val* cp = IGep(u, u.i8, kc_eq, u.Mul(ek, u.I64(sizeof(CCol))));
            Val* cb = u.Z64(u.Load(u.i8, FieldPtr(cp, &CCol::code_bytes), 1));
            got_v = u.IfElse(
                u.Eq(cb, u.I64(8)), "htc.cg",
                [&]() -> Val* {
                  Val* bp = u.LoadAt(u.ptr, load_bptrs(), cur64, alignof(void*),
                                     true);
                  tuple_ptrs.push_back(bp);
                  return load_u64_unaligned(
                      bp, u.Z64(u.Load(u.i32, FieldPtr(cp, &CCol::build_offset),
                                       4)));
                },
                [&]() -> Val* {
                  Val* bc = u.Load(u.ptr, FieldPtr(cp, &CCol::build_codes),
                                   alignof(void*));
                  in_ptrs.push_back(bc);
                  return u.Z64(u.LoadAt(u.i32, bc, cur64, 4, true));
                });
          }
          Val* ek1 = u.b.CreateAdd(ek, u.I64(1), "", true);
          BB* eq_from = CurBB(u);
          ek->addIncoming(ek1, eq_from);
          CBr(u, u.Eq(want_v, got_v), eq_hdr, eq_done);
          SetIP(u, eq_done);
          return u.Phi2(u.i1, BTrue(u), eq_hdr, BFalse(u), eq_from);
        },
        [&]() -> Val* { return BFalse(u); });
    BB* p_cmp_from = CurBB(u);
    CBr(u, eq, p_emit, p_nxt);
    SetIP(u, p_nxt);
    Val* nxt32 = u.LoadAt(u.i32, next_p ? next_p : load_next(), cur64,
                          alignof(uint32_t), true);
    cur32->addIncoming(nxt32, p_nxt);
    Br(u, p_hdr);

    // 3. Mode-aware emit via bitmask tests on `mode & 7` (0=inner, 1=semi,
    // 2=anti, 3=na_anti, 4=outer) to avoid keeping 4+ boolean flags spilled.
    SetIP(u, p_emit);
    Val* match32 =
        EmitPhi(u, u.i32, {{nil32, p_pre}, {nil32, p_hdr}, {cur32, p_cmp_from}},
                "htc.m");
    // Pass the mode-keep bitmask directly along each incoming edge (null=20,
    // miss=28, hit=19) so `is_null` dies before `htc.ch` instead of spilling.
    Val* keep_mask = EmitPhi(u, u.i64,
                             {{pre_mask, p_pre},
                              {u.I64(0b11100ULL), p_hdr},
                              {u.I64(0b10011ULL), p_cmp_from}},
                             "htc.km");
    Val* found = u.Ne(match32, nil32);
    auto mode_bit_of = [&](Val* m, Val* bits) {
      return Trunc(u, u.LShr(bits, u.And(m, u.I64(7))), u.i1);
    };
    Val* keep =
        mode != nullptr
            ? mode_bit_of(mode, keep_mask)
            : u.IfElse(
                  found, "htc.mf",
                  [&]() -> Val* {
                    return mode_bit_of(load_mode(), u.I64(0b10011ULL));
                  },
                  [&]() -> Val* {
                    return u.IfElse(
                        u.Eq(keep_mask, u.I64(0b10100ULL)), "htc.mn",
                        [&]() -> Val* {
                          return mode_bit_of(load_mode(), u.I64(0b10100ULL));
                        },
                        [&]() -> Val* {
                          return mode_bit_of(load_mode(), u.I64(0b11100ULL));
                        });
                  });
    Val* r32 = Trunc(u, r, u.i32);
    EmitIfThen(u, keep, "htc.ew", [&] {
      u.StoreAt(u.i32, r32, load_out_probe(), out_n, alignof(uint32_t), true);
      Val* is_pair = mode_bit_of(mode ? mode : load_mode(), u.I64(0b10001ULL));
      EmitIfThen(u, is_pair, "htc.eb", [&] {
        u.StoreAt(u.i32, match32, load_out_build(), out_n, alignof(uint32_t),
                  true);
        EmitIfThen(u, found, "htc.ec", [&] {
          Val* ocp = track(load_ocp(), ocp_bases);
          Val* cnext = u.LoadAt(u.i32, load_next(), u.Z64(match32), 4, true);
          EmitIfThen(
              u, u.And(IsNotNullP(u, ocp), u.Ne(cnext, nil32)), "htc.ecw",
              [&] {
                Val* occ = track(load_occ(), occ_bases);
                Val* cc = u.Load(u.i64, occ, alignof(uint64_t));
                u.Store(u.b.CreateAdd(cc, u.I64(1), "", true), occ);
                u.StoreAt(u.i32, r32, ocp, cc, alignof(uint32_t), true);
                u.StoreAt(u.i32, cnext, track(load_ocn(), ocn_bases), cc,
                          alignof(uint32_t), true);
              },
              u.UnlikelyWeights());
        });
      });
    });
    return {u.Sel(keep, u.b.CreateAdd(out_n, u.I64(1), "", true), out_n)};
  };

  vector<Val*> res =
      EmitLoopRegion<1U>(fn, begin, end, {u.I64(0)}, "htc.r", emit_body,
                         /*nuw_step=*/true, /*disable_vec_unroll=*/true);
  Ret(u, res[0]);

  if (tier != JitCompileTier::kTierD) {
    vector<AliasGroup> groups{
        {"desc", {darg}},
        {"heads", std::move(heads_bases)},
        {"next", std::move(next_bases)},
        {"salt", std::move(salt_bases)},
        {"build_ptrs", std::move(bptrs_bases)},
        {"sel", {sel}},
        {"in", std::move(in_ptrs)},
        {"build_tuple", std::move(tuple_ptrs)},
        {"out_probe", std::move(out_probe_bases)},
        {"out_build", std::move(out_build_bases)},
        {"out_cont_probe", std::move(ocp_bases)},
        {"out_cont_next", std::move(ocn_bases)},
        {"out_cont_count", std::move(occ_bases)},
    };
    if (!scratch_bases.empty())
      groups.push_back({"scratch", std::move(scratch_bases)});
    TagDisjointMemOps(fn, "tinylamb.ht_probe", groups);
  }
  return true;
}

}  // namespace jit_detail
namespace {
constexpr const char* kHtProbeHeadsSym = "tinylamb_ht_probe_heads";
constexpr const char* kHtProbePairsSym = "tinylamb_ht_probe_pairs";
constexpr const char* kHtProbeFirstHitSym = "tinylamb_ht_probe_first_hit";
constexpr const char* kHtProbeDirectSym = "tinylamb_ht_probe_direct";
constexpr const char* kHtProbeBitsetSym = "tinylamb_ht_probe_bitset";
constexpr const char* kHtProbeSingletonSym = "tinylamb_ht_probe_singleton";
constexpr const char* kHtProbeSwiss16Sym = "tinylamb_ht_probe_swiss16";
constexpr const char* kHtBuildFlat16Sym = "tinylamb_ht_build_flat16";
constexpr const char* kHtProbeStarStepSym = "tinylamb_ht_probe_star_step";
constexpr const char* kHtProbeStarDirectSym =
    "tinylamb_ht_probe_star_step_direct";
constexpr const char* kHtProbeStarBitsetSym =
    "tinylamb_ht_probe_star_step_bitset";
constexpr const char* kHtProbeStarSingletonSym =
    "tinylamb_ht_probe_star_step_singleton";
constexpr const char* kHtProbeTupleU128Sym = "tinylamb_ht_probe_u128";
constexpr const char* kHtProbeTupleMultiI64Sym = "tinylamb_ht_probe_multi_i64";
constexpr const char* kHtProbeTupleCompositeSym = "tinylamb_ht_probe_composite";

struct HtKernelSpec {
  StageProgram::HtLayout layout;
  StageProgram::HtProbeOut out;
  bool is_insert_build;
  const char* sym;
};

constexpr array<HtKernelSpec, JitHtProbeStage::kKernelCount> kHtKernelSpecs{{
    {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kHeads,
     false, kHtProbeHeadsSym},
    {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kPairs,
     false, kHtProbePairsSym},
    {StageProgram::HtLayout::kFlatAoS16,
     StageProgram::HtProbeOut::kFirstHitExpand, false, kHtProbeFirstHitSym},
    {StageProgram::HtLayout::kDirectArray,
     StageProgram::HtProbeOut::kFirstHitExpand, false, kHtProbeDirectSym},
    {StageProgram::HtLayout::kBitset, StageProgram::HtProbeOut::kPairs, false,
     kHtProbeBitsetSym},
    {StageProgram::HtLayout::kSingleton, StageProgram::HtProbeOut::kPairs,
     false, kHtProbeSingletonSym},
    {StageProgram::HtLayout::kSwiss16, StageProgram::HtProbeOut::kHeads, false,
     kHtProbeSwiss16Sym},
    {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kHeads, true,
     kHtBuildFlat16Sym},
    {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kStarStep,
     false, kHtProbeStarStepSym},
    {StageProgram::HtLayout::kDirectArray, StageProgram::HtProbeOut::kStarStep,
     false, kHtProbeStarDirectSym},
    {StageProgram::HtLayout::kBitset, StageProgram::HtProbeOut::kStarStep,
     false, kHtProbeStarBitsetSym},
    {StageProgram::HtLayout::kSingleton, StageProgram::HtProbeOut::kStarStep,
     false, kHtProbeStarSingletonSym},
    {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kPairs,
     false, kHtProbeTupleU128Sym},
    {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kPairs,
     false, kHtProbeTupleMultiI64Sym},
    {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kPairs,
     false, kHtProbeTupleCompositeSym},
}};

CompiledModPtr EmitHtProbeKernelModule(uint8_t kernel, JitCompileTier tier) {
  if (IsJitProcessExiting()) return nullptr;
  if (kernel >= JitHtProbeStage::kKernelCount) return nullptr;
  const HtKernelSpec& spec = kHtKernelSpecs[kernel];
  InitializeLlvm();
  IrUnit u(spec.sym);
  CodegenBuilder cb(u);
  const auto k = static_cast<JitHtProbeStage::Kernel>(kernel);
  if (k == JitHtProbeStage::Kernel::kTupleU128 ||
      k == JitHtProbeStage::Kernel::kTupleMultiInt64 ||
      k == JitHtProbeStage::Kernel::kTupleComposite) {
    if (!cb.EmitHtProbeCompositeStage(k, spec.sym, tier)) return nullptr;
  } else if (spec.is_insert_build) {
    const StageProgram build_stage =
        StageProgram::BuildHtInsertBuild(spec.layout);
    if (!cb.EmitHtInsertBuildStage(build_stage, spec.sym, tier)) return nullptr;
  } else {
    const StageProgram stage =
        StageProgram::BuildHtProbe(spec.layout, spec.out);
    if (!cb.EmitHtProbeStage(stage, spec.sym, tier)) return nullptr;
  }
  return u.Compile(spec.sym, tier);
}

constexpr auto kHtKernelSyms = [] {
  array<const char*, JitHtProbeStage::kKernelCount> syms{};
  for (size_t k = 0; k < syms.size(); ++k) syms[k] = kHtKernelSpecs[k].sym;
  return syms;
}();

// All HT probe/build kernels are explicit leaf loops (no inlining or
// auto-vectorization needed); Tier A reuses CompilerPool's prebuilt MPM and
// compiles a single kernel in a few ms instead of O2's ~138ms monolithic pass.
LazyKernelFamily& HtProbeKernels() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const family = new LazyKernelFamily(
      kHtKernelSyms, EmitHtProbeKernelModule, JitCompileTier::kTierA);
  return *family;
}
}  // namespace
optional<JitHtProbeStage> JitHtProbeStage::Lookup(Kernel kernel) noexcept {
  const auto k = static_cast<uint8_t>(kernel);
  CompiledModPtr handle = HtProbeKernels().Lookup(k);
  void* fn = handle ? handle->Lookup<void*>(HtProbeKernels().Sym(k)) : nullptr;
  if (fn == nullptr) return std::nullopt;
  return JitHtProbeStage(std::move(handle), kernel, fn);
}

optional<JitHtProbeStage> JitHtProbeStage::Acquire(
    Kernel kernel, bool allow_async_compile) noexcept {
  const auto k = static_cast<uint8_t>(kernel);
  CompiledModPtr handle = HtProbeKernels().Acquire(k, allow_async_compile);
  void* fn = handle ? handle->Lookup<void*>(HtProbeKernels().Sym(k)) : nullptr;
  if (fn == nullptr) return std::nullopt;
  return JitHtProbeStage(std::move(handle), kernel, fn);
}
#else
optional<JitHtProbeStage> JitHtProbeStage::Lookup(Kernel) noexcept {
  return std::nullopt;
}
optional<JitHtProbeStage> JitHtProbeStage::Acquire(Kernel, bool) noexcept {
  return std::nullopt;
}
#endif

namespace {
#ifdef TINYLAMB_HAS_LLVM
template <typename Pin, typename Desc>
bool TryRunProbeDesc(void* fn, bool match, const Pin& pin, size_t rows,
                     const Desc& desc, size_t* out,
                     const uint64_t* ccnt = nullptr,
                     size_t* out_cont_count = nullptr) noexcept {
  if (fn == nullptr || !match) return false;
  pin->RecordExecution(rows);
  const size_t n =
      static_cast<size_t>(CallJit(reinterpret_cast<DescRetFn>(fn), &desc));
  SetOpt(out, n);
  if (ccnt != nullptr) SetOpt(out_cont_count, static_cast<size_t>(*ccnt));
  return true;
}
#endif
enum class CompositeKeyStatus : uint8_t { kOk, kNull, kMiss, kCorrupt };
HtTupleCommonDesc MakeTupleCommonDesc(
    JitHtProbeStage::CompositeMode mode, const uint32_t* heads,
    const uint32_t* next, const uint16_t* salt,
    const uint8_t* const* build_ptrs, size_t mask, const uint32_t* sel,
    size_t begin, size_t count, uint32_t* out_probe, uint32_t* out_build,
    uint32_t* out_cont_probe, uint32_t* out_cont_next,
    uint64_t* ccnt) noexcept {
  return {U64(mode),     heads,     next,      salt,
          build_ptrs,    mask,      sel,       begin,
          begin + count, out_probe, out_build, out_cont_probe,
          out_cont_next, ccnt};
}
uint64_t LoadUnalignedU64(const uint8_t* p) noexcept {
  uint64_t v = 0;
  std::memcpy(&v, p, sizeof(v));
  return v;
}
template <typename ExtractFn, typename EqFn>
size_t RunCompositeProbeTierC0(const HtTupleCommonDesc& c,
                               JitHtProbeStage::CompositeMode mode,
                               size_t* out_cont_count, ExtractFn&& extract,
                               EqFn&& eq_entry) noexcept {
  constexpr uint32_t kNil32 = std::numeric_limits<uint32_t>::max();
  using M = JitHtProbeStage::CompositeMode;
  const bool is_pair = mode == M::kInner || mode == M::kProbeOuter;
  size_t out_n = 0, cont_n = 0;
  for (uint64_t r = c.begin; r < c.end; ++r) {
    const uint32_t pr = c.sel != nullptr ? c.sel[r] : static_cast<uint32_t>(r);
    CompositeKeyStatus st = (c.sel != nullptr && pr == kNullRowIndex)
                                ? CompositeKeyStatus::kNull
                                : CompositeKeyStatus::kOk;
    uint64_t h = 0;
    if (st == CompositeKeyStatus::kOk) {
      st = extract(pr, &h);
      if (st == CompositeKeyStatus::kCorrupt) return SIZE_MAX;
    }
    uint32_t match = kNil32;
    if (st == CompositeKeyStatus::kOk) {
      const uint16_t ws = HashSpec::Salt16(h);
      for (uint32_t e = c.heads[h & c.mask]; e != kNil32; e = c.next[e]) {
        if (c.salt[e] == ws && eq_entry(e)) {
          match = e;
          break;
        }
      }
    }
    const bool is_null = st == CompositeKeyStatus::kNull;
    const bool found = match != kNil32;
    const bool keep =
        is_null ? (mode == M::kProbeOuter || mode == M::kAnti)
                : (found ? (is_pair || mode == M::kSemi)
                         : (mode == M::kProbeOuter || mode == M::kAnti ||
                            mode == M::kNullAwareAnti));
    if (!keep) continue;
    c.out_probe[out_n] = static_cast<uint32_t>(r);
    if (is_pair) {
      c.out_build[out_n] = match;
      if (found && c.out_cont_probe != nullptr && c.next[match] != kNil32) {
        c.out_cont_probe[cont_n] = static_cast<uint32_t>(r);
        c.out_cont_next[cont_n] = c.next[match];
        ++cont_n;
      }
    }
    ++out_n;
  }
  SetOpt(out_cont_count, cont_n);
  return out_n;
}
}  // namespace

void JitHtProbeStage::ProbeHeads(const FlatAoS16Slot* slots, size_t mask,
                                 const int64_t* keys, size_t count,
                                 size_t* out_heads) const noexcept {
  if (count == 0) return;
#ifdef TINYLAMB_HAS_LLVM
  static_assert(sizeof(size_t) == sizeof(uint64_t));
  if (TryRunProbeDesc(
          fn_, kernel_ == Kernel::kFlatHeads, pin_, count,
          HtProbeDesc{.table = slots,
                      .param0 = mask,
                      .keys = keys,
                      .end = count,
                      .out_heads = reinterpret_cast<uint64_t*>(out_heads)},
          nullptr)) {
    return;
  }
#endif
  ProbeFlatAoS16Batch(slots, mask, keys, nullptr, 0, 0, count, out_heads);
}

size_t JitHtProbeStage::ProbePairs(const FlatAoS16Slot* slots, size_t mask,
                                   const int64_t* keys, size_t begin,
                                   size_t count, const LowProbe::Entry* entries,
                                   uint32_t* out_probe,
                                   uint32_t* out_build) const noexcept {
  if (count == 0) return 0;
#ifdef TINYLAMB_HAS_LLVM
  size_t n = 0;
  if (TryRunProbeDesc(fn_, kernel_ == Kernel::kFlatPairs, pin_, count,
                      HtProbeDesc{.table = slots,
                                  .param0 = mask,
                                  .entries = entries,
                                  .keys = keys,
                                  .begin = begin,
                                  .end = begin + count,
                                  .out_probe = out_probe,
                                  .out_build = out_build},
                      &n)) {
    return n;
  }
#endif
  return ProbeFlatAoS16PairsTierC0(slots, mask, keys, begin, count, entries,
                                   out_probe, out_build);
}

size_t JitHtProbeStage::ProbeFirstHitExpand(
    const FlatAoS16Slot* slots, size_t mask, const int64_t* keys, size_t begin,
    size_t count, const LowProbe::Entry* entries, uint32_t* out_probe,
    uint32_t* out_build, uint32_t* out_cont_probe, uint64_t* out_cont_next,
    size_t* out_cont_count) const noexcept {
  if (count == 0) {
    SetOpt(out_cont_count, size_t{0});
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  uint64_t ccnt = 0;
  size_t n = 0;
  if (TryRunProbeDesc(fn_, kernel_ == Kernel::kFlatFirstHit, pin_, count,
                      HtProbeDesc{.table = slots,
                                  .param0 = mask,
                                  .entries = entries,
                                  .keys = keys,
                                  .begin = begin,
                                  .end = begin + count,
                                  .out_probe = out_probe,
                                  .out_build = out_build,
                                  .out_cont_probe = out_cont_probe,
                                  .out_cont_next = out_cont_next,
                                  .out_cont_count = &ccnt},
                      &n, &ccnt, out_cont_count)) {
    return n;
  }
#endif
  return ProbeFlatAoS16FirstHitTierC0(slots, mask, keys, begin, count, entries,
                                      out_probe, out_build, out_cont_probe,
                                      out_cont_next, out_cont_count);
}

size_t JitHtProbeStage::ProbeDirectArrayPairs(
    const uint32_t* heads, int64_t min_key, uint64_t span_minus_1,
    const int64_t* keys, size_t begin, size_t count,
    const LowProbe::Entry* entries, uint32_t* out_probe, uint32_t* out_build,
    uint32_t* out_cont_probe, uint64_t* out_cont_next,
    size_t* out_cont_count) const noexcept {
  if (count == 0) {
    SetOpt(out_cont_count, size_t{0});
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  uint64_t ccnt = 0;
  size_t n = 0;
  if (TryRunProbeDesc(fn_, kernel_ == Kernel::kDirectFirstHit, pin_, count,
                      HtProbeDesc{.table = heads,
                                  .param0 = U64(min_key),
                                  .param1 = span_minus_1,
                                  .entries = entries,
                                  .keys = keys,
                                  .begin = begin,
                                  .end = begin + count,
                                  .out_probe = out_probe,
                                  .out_build = out_build,
                                  .out_cont_probe = out_cont_probe,
                                  .out_cont_next = out_cont_next,
                                  .out_cont_count = &ccnt},
                      &n, &ccnt, out_cont_count)) {
    return n;
  }
#endif
  return ProbeDirectArrayPairsTierC0(
      heads, min_key, span_minus_1, keys, begin, count, entries, out_probe,
      out_build, out_cont_probe, out_cont_next, out_cont_count);
}

size_t JitHtProbeStage::ProbeBitset(const uint64_t* bits, int64_t min_key,
                                    uint64_t span_minus_1, const int64_t* keys,
                                    size_t begin, size_t count,
                                    bool invert_anti,
                                    uint32_t* out_probe) const noexcept {
  if (count == 0) return 0;
#ifdef TINYLAMB_HAS_LLVM
  size_t n = 0;
  if (TryRunProbeDesc(fn_, kernel_ == Kernel::kBitset, pin_, count,
                      HtProbeDesc{.table = bits,
                                  .param0 = U64(min_key),
                                  .param1 = span_minus_1,
                                  .keys = keys,
                                  .begin = begin,
                                  .end = begin + count,
                                  .invert_anti = invert_anti,
                                  .out_probe = out_probe},
                      &n)) {
    return n;
  }
#endif
  return ProbeBitsetTierC0(bits, min_key, span_minus_1, keys, begin, count,
                           invert_anti, out_probe);
}

size_t JitHtProbeStage::ProbeSingletonPairs(
    int64_t skey, uint32_t srow, const int64_t* keys, size_t begin,
    size_t count, uint32_t* out_probe, uint32_t* out_build) const noexcept {
  if (count == 0) return 0;
#ifdef TINYLAMB_HAS_LLVM
  size_t n = 0;
  if (TryRunProbeDesc(fn_, kernel_ == Kernel::kSingleton, pin_, count,
                      HtProbeDesc{.param0 = U64(skey),
                                  .param1 = srow,
                                  .keys = keys,
                                  .begin = begin,
                                  .end = begin + count,
                                  .out_probe = out_probe,
                                  .out_build = out_build},
                      &n)) {
    return n;
  }
#endif
  return ProbeSingletonPairsTierC0(skey, srow, keys, begin, count, out_probe,
                                   out_build);
}

void JitHtProbeStage::ProbeSwiss16Heads(const uint8_t* ctrl,
                                        const FlatAoS16Slot* slots, size_t mask,
                                        const int64_t* keys, size_t count,
                                        size_t* out_heads) const noexcept {
  if (count == 0) return;
#ifdef TINYLAMB_HAS_LLVM
  static_assert(sizeof(size_t) == sizeof(uint64_t));
  if (TryRunProbeDesc(
          fn_, kernel_ == Kernel::kSwiss16 && mask >= 15U, pin_, count,
          HtProbeDesc{.table = ctrl,
                      .param0 = mask,
                      .swiss_slots = slots,
                      .keys = keys,
                      .end = count,
                      .out_heads = reinterpret_cast<uint64_t*>(out_heads)},
          nullptr)) {
    return;
  }
#endif
  ProbeSwiss16HeadsTierC0(ctrl, slots, mask, keys, count, out_heads);
}

void JitHtProbeStage::InsertBuildFlatAoS16(
    FlatAoS16Slot* slots, size_t mask, LowProbe::Entry* entries,
    const int64_t* flat_keys, size_t begin, size_t end, size_t limit,
    bool dedup, size_t* out_occupied, bool* out_duplicate,
    size_t* out_deferred_head) const noexcept {
  if (begin >= end) {
    SetOpt(out_occupied, size_t{0});
    SetOpt(out_duplicate, false);
    SetOpt(out_deferred_head, SIZE_MAX);
    return;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr && kernel_ == Kernel::kInsertBuildFlat16) {
    pin_->RecordExecution(end - begin);
    array<uint64_t, 3> meta{0, 0, SIZE_MAX};
    const HtInsertBuildDesc desc{slots,      mask, entries, flat_keys,
                                 begin,      end,  limit,   dedup ? 1ULL : 0ULL,
                                 meta.data()};
    CallJit(reinterpret_cast<DescVoidFn>(fn_), &desc);
    SetOpt(out_occupied, static_cast<size_t>(meta[0]));
    SetOpt(out_duplicate, meta[1] != 0U);
    SetOpt(out_deferred_head, static_cast<size_t>(meta[2]));
    return;
  }
#endif
  InsertBuildFlatAoS16TierC0(slots, mask, entries, flat_keys, begin, end, limit,
                             dedup, out_occupied, out_duplicate,
                             out_deferred_head);
}

size_t JitHtProbeStage::ProbeStarStep(
    StageProgram::HtLayout layout, const void* table_ptr, uint64_t param0,
    uint64_t param1, const LowProbe::Entry* entries, const int64_t* keys,
    const uint64_t* key_nulls, const uint32_t* key_row_map,
    const uint16_t* active_in, size_t count, bool invert_anti,
    uint16_t* out_surv_pos, uint32_t* out_build_row) const noexcept {
  if (count == 0) return 0;
#ifdef TINYLAMB_HAS_LLVM
  const auto want_kernel = StarStepKernel(layout);
  size_t n = 0;
  if (TryRunProbeDesc(fn_,
                      want_kernel && kernel_ == *want_kernel && count <= 65536U,
                      pin_, count,
                      HtProbeDesc{.table = table_ptr,
                                  .param0 = param0,
                                  .param1 = param1,
                                  .entries = entries,
                                  .keys = keys,
                                  .key_nulls = key_nulls,
                                  .key_row_map = key_row_map,
                                  .active_in = active_in,
                                  .end = count,
                                  .invert_anti = invert_anti,
                                  .out_probe = out_surv_pos,
                                  .out_build = out_build_row},
                      &n)) {
    return n;
  }
#endif
  return ProbeStarStepTierC0(layout, table_ptr, param0, param1, entries, keys,
                             key_nulls, key_row_map, active_in, count,
                             invert_anti, out_surv_pos, out_build_row);
}

size_t JitHtProbeStage::ProbeTupleU128(
    CompositeMode mode, const uint32_t* heads, const uint32_t* next,
    const uint16_t* salt, const uint8_t* const* build_ptrs, size_t mask,
    uint32_t off0, uint32_t off1, const int64_t* col0, const uint64_t* null0,
    const int64_t* col1, const uint64_t* null1, const uint32_t* sel,
    size_t begin, size_t count, uint32_t* out_probe, uint32_t* out_build,
    uint32_t* out_cont_probe, uint32_t* out_cont_next,
    size_t* out_cont_count) const noexcept {
  if (count == 0) {
    SetOpt(out_cont_count, size_t{0});
    return 0;
  }
  uint64_t ccnt = 0;
  const HtTupleCommonDesc c = MakeTupleCommonDesc(
      mode, heads, next, salt, build_ptrs, mask, sel, begin, count, out_probe,
      out_build, out_cont_probe, out_cont_next, &ccnt);
#ifdef TINYLAMB_HAS_LLVM
  size_t n = 0;
  if (TryRunProbeDesc(fn_, kernel_ == Kernel::kTupleU128, pin_, count,
                      HtTupleU128Desc{c, off0, off1, col0, null0, col1, null1},
                      &n, &ccnt, out_cont_count)) {
    return n;
  }
#endif
  uint64_t k0 = 0, k1 = 0;
  return RunCompositeProbeTierC0(
      c, mode, out_cont_count,
      [&](uint32_t pr, uint64_t* h) noexcept {
        if (BitmapBit(null0, pr) || BitmapBit(null1, pr)) {
          return CompositeKeyStatus::kNull;
        }
        k0 = U64(col0[pr]);
        k1 = U64(col1[pr]);
        *h = HashCombine64(HashInt64(col0[pr]), HashInt64(col1[pr]));
        return CompositeKeyStatus::kOk;
      },
      [&](uint32_t e) noexcept {
        return ((k0 ^ LoadUnalignedU64(build_ptrs[e] + off0)) |
                (k1 ^ LoadUnalignedU64(build_ptrs[e] + off1))) == 0ULL;
      });
}

size_t JitHtProbeStage::ProbeTupleMultiInt64(
    CompositeMode mode, const uint32_t* heads, const uint32_t* next,
    const uint16_t* salt, const uint8_t* const* build_ptrs, size_t mask,
    uint32_t num_keys, const uint32_t* build_offsets,
    const int64_t* const* cols, const uint64_t* const* nulls,
    const uint32_t* sel, size_t begin, size_t count, uint32_t* out_probe,
    uint32_t* out_build, uint32_t* out_cont_probe, uint32_t* out_cont_next,
    size_t* out_cont_count) const noexcept {
  if (count == 0 || num_keys == 0 || num_keys > kMaxCompositeKeys) {
    SetOpt(out_cont_count, size_t{0});
    return 0;
  }
  array<uint64_t, kMaxCompositeKeys> scratch{};
  uint64_t ccnt = 0;
  const HtTupleCommonDesc c = MakeTupleCommonDesc(
      mode, heads, next, salt, build_ptrs, mask, sel, begin, count, out_probe,
      out_build, out_cont_probe, out_cont_next, &ccnt);
#ifdef TINYLAMB_HAS_LLVM
  size_t n = 0;
  if (TryRunProbeDesc(fn_, kernel_ == Kernel::kTupleMultiInt64, pin_, count,
                      HtTupleMultiInt64Desc{c, num_keys, build_offsets, cols,
                                            nulls, scratch.data()},
                      &n, &ccnt, out_cont_count)) {
    return n;
  }
#endif
  return RunCompositeProbeTierC0(
      c, mode, out_cont_count,
      [&](uint32_t pr, uint64_t* h) noexcept {
        for (uint32_t k = 0; k < num_keys; ++k) {
          if (nulls != nullptr && BitmapBit(nulls[k], pr)) {
            return CompositeKeyStatus::kNull;
          }
          const int64_t v = cols[k][pr];
          scratch[k] = U64(v);
          const uint64_t hk = HashInt64(v);
          *h = k == 0 ? hk : HashCombine64(*h, hk);
        }
        return CompositeKeyStatus::kOk;
      },
      [&](uint32_t e) noexcept {
        for (uint32_t k = 0; k < num_keys; ++k) {
          if (LoadUnalignedU64(build_ptrs[e] + build_offsets[k]) !=
              scratch[k]) {
            return false;
          }
        }
        return true;
      });
}

size_t JitHtProbeStage::ProbeTupleComposite(
    CompositeMode mode, const uint32_t* heads, const uint32_t* next,
    const uint16_t* salt, const uint8_t* const* build_ptrs, size_t mask,
    const CompositeKeyCol* key_cols, uint32_t num_keys, const uint32_t* sel,
    size_t begin, size_t count, uint32_t* out_probe, uint32_t* out_build,
    uint32_t* out_cont_probe, uint32_t* out_cont_next,
    size_t* out_cont_count) const noexcept {
  if (count == 0 || num_keys == 0 || num_keys > kMaxCompositeKeys) {
    SetOpt(out_cont_count, size_t{0});
    return 0;
  }
  for (uint32_t k = 0; k < num_keys; ++k) {
    const uint8_t cb = key_cols[k].code_bytes;
    if (cb != 1 && cb != 2 && cb != 4 && cb != 8) return SIZE_MAX;
  }
  array<uint64_t, kMaxCompositeKeys> scratch{};
  uint64_t ccnt = 0;
  const HtTupleCommonDesc c = MakeTupleCommonDesc(
      mode, heads, next, salt, build_ptrs, mask, sel, begin, count, out_probe,
      out_build, out_cont_probe, out_cont_next, &ccnt);
#ifdef TINYLAMB_HAS_LLVM
  size_t n = 0;
  if (TryRunProbeDesc(
          fn_, kernel_ == Kernel::kTupleComposite, pin_, count,
          HtTupleCompositeDesc{c, num_keys, key_cols, scratch.data()}, &n,
          &ccnt, out_cont_count)) {
    return n;
  }
#endif
  constexpr uint32_t kNil32 = std::numeric_limits<uint32_t>::max();
  return RunCompositeProbeTierC0(
      c, mode, out_cont_count,
      [&](uint32_t pr, uint64_t* h) noexcept {
        bool is_miss = false;
        for (uint32_t k = 0; k < num_keys; ++k) {
          const CompositeKeyCol& col = key_cols[k];
          if (BitmapBit(col.null_bm, pr)) return CompositeKeyStatus::kNull;
          uint64_t ev = 0, eh = 0;
          if (col.code_bytes == 8) {
            const int64_t v = static_cast<const int64_t*>(col.data)[pr];
            ev = U64(v);
            eh = is_miss ? 0ULL : HashInt64(v);
          } else {
            const uint32_t raw =
                col.code_bytes == 1
                    ? static_cast<const uint8_t*>(col.data)[pr]
                    : (col.code_bytes == 2
                           ? static_cast<uint32_t>(
                                 static_cast<const uint16_t*>(col.data)[pr])
                           : static_cast<const uint32_t*>(col.data)[pr]);
            if (raw >= col.dict_size) return CompositeKeyStatus::kCorrupt;
            const uint32_t bcode = col.remap != nullptr ? col.remap[raw] : raw;
            if (is_miss || bcode == kNil32) {
              is_miss = true;
              ev = kNil32;
            } else {
              ev = bcode;
              eh = col.dict_hashes[bcode];
            }
          }
          scratch[k] = ev;
          *h = k == 0 ? eh : HashCombine64(*h, eh);
        }
        return is_miss ? CompositeKeyStatus::kMiss : CompositeKeyStatus::kOk;
      },
      [&](uint32_t e) noexcept {
        for (uint32_t k = 0; k < num_keys; ++k) {
          const CompositeKeyCol& col = key_cols[k];
          const uint64_t bv =
              col.code_bytes == 8
                  ? LoadUnalignedU64(build_ptrs[e] + col.build_offset)
                  : col.build_codes[e];
          if (bv != scratch[k]) return false;
        }
        return true;
      });
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
