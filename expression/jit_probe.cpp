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
struct HtTupleU128Desc {
  uint64_t mode{0};
  const uint32_t* heads{nullptr};
  const uint32_t* next{nullptr};
  const uint16_t* salt{nullptr};
  const uint8_t* const* build_ptrs{nullptr};
  uint64_t mask{0};
  uint64_t off0{0};
  uint64_t off1{0};
  const int64_t* col0{nullptr};
  const uint64_t* null0{nullptr};
  const int64_t* col1{nullptr};
  const uint64_t* null1{nullptr};
  const uint32_t* sel{nullptr};
  uint64_t begin{0};
  uint64_t end{0};
  uint32_t* out_probe{nullptr};
  uint32_t* out_build{nullptr};
  uint32_t* out_cont_probe{nullptr};
  uint32_t* out_cont_next{nullptr};
  uint64_t* out_cont_count{nullptr};
};
struct HtTupleMultiInt64Desc {
  uint64_t mode{0};
  const uint32_t* heads{nullptr};
  const uint32_t* next{nullptr};
  const uint16_t* salt{nullptr};
  const uint8_t* const* build_ptrs{nullptr};
  uint64_t mask{0};
  uint64_t num_keys{0};
  const uint32_t* build_offsets{nullptr};
  const int64_t* const* cols{nullptr};
  const uint64_t* const* nulls{nullptr};
  const uint32_t* sel{nullptr};
  uint64_t begin{0};
  uint64_t end{0};
  uint64_t* scratch{nullptr};
  uint32_t* out_probe{nullptr};
  uint32_t* out_build{nullptr};
  uint32_t* out_cont_probe{nullptr};
  uint32_t* out_cont_next{nullptr};
  uint64_t* out_cont_count{nullptr};
};
struct HtTupleCompositeDesc {
  uint64_t mode{0};
  const uint32_t* heads{nullptr};
  const uint32_t* next{nullptr};
  const uint16_t* salt{nullptr};
  const uint8_t* const* build_ptrs{nullptr};
  uint64_t mask{0};
  uint64_t num_keys{0};
  const JitHtProbeStage::CompositeKeyCol* key_cols{nullptr};
  const uint32_t* sel{nullptr};
  uint64_t begin{0};
  uint64_t end{0};
  uint64_t* scratch{nullptr};
  uint32_t* out_probe{nullptr};
  uint32_t* out_build{nullptr};
  uint32_t* out_cont_probe{nullptr};
  uint32_t* out_cont_next{nullptr};
  uint64_t* out_cont_count{nullptr};
};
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
                                      jit_detail::JitCompileTier tier) {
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
  auto key_at = [&](Val* p) -> std::pair<Val*, Val*> {
    auto key_of = [&](Val* row) {
      return u.LoadAt(u.i64, keys, row, alignof(int64_t), true);
    };
    if (!star) return {BFalse(u), key_of(p)};
    Val* logical = u.IfElse(
        u.b.CreateIsNull(active), "htp.act", [&]() -> Val* { return p; },
        [&]() -> Val* {
          return u.Z64(u.LoadAt(u.i16, active, p, alignof(uint16_t), true));
        });
    Val* has_map = u.b.CreateIsNotNull(row_map);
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

  // kHtProbe, scalar lane: the head stored under `key`, or kEmpty.
  auto lookup_flat = [&](Val* key, Val* start) -> Val* {
    // Same control flow as `ProbeFlatAoS16One`: empty head before key compare,
    // miss after a full wrap.
    BB* pre = u.b.GetInsertBlock();
    BB* slot = u.BB(fn, "htp.slot");
    BB* check = u.BB(fn, "htp.key");
    BB* next = u.BB(fn, "htp.next");
    BB* done = u.BB(fn, "htp.done");
    Br(u, slot);
    SetIP(u, slot);
    auto* pos = u.b.CreatePHI(u.i64, 2, "htp.pos");
    pos->addIncoming(start, pre);
    Val* head = u.Load(u.i64, EmitRecord16(u, table, pos, 8), 8);
    CBr(u, u.Eq(head, u.I64(kEmpty)), done, check);
    SetIP(u, check);
    CBr(u, u.Eq(u.Load(u.i64, EmitRecord16(u, table, pos), 16), key), done,
        next);
    SetIP(u, next);
    Val* wrapped = u.And(u.Add(pos, u.I64(1)), p0);
    pos->addIncoming(wrapped, next);
    CBr(u, u.Eq(wrapped, start), done, slot, u.UnlikelyWeights());
    SetIP(u, done);
    auto* res = u.b.CreatePHI(u.i64, 3, "htp.res");
    res->addIncoming(u.I64(kEmpty), slot);
    res->addIncoming(head, check);
    res->addIncoming(u.I64(kEmpty), next);
    return res;
  };
  // Portable <16 x i8> 16-way H2 tag match.
  auto lookup_swiss = [&](Val* key, Val* hash) -> Val* {
    auto* v16i8 = llvm::FixedVectorType::get(u.i8, 16);
    Val* tag = u.b.CreateVectorSplat(
        16, u.b.CreateTrunc(u.And(u.LShr(hash, u.I64(HashSpec::kSaltShift)),
                                  u.I64(HashSpec::kTag7Mask)),
                            u.i8));
    Val* start = u.And(hash, swiss_mask);
    BB* pre = u.b.GetInsertBlock();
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
    Val* ctrl = u.b.CreateAlignedLoad(
        v16i8, u.b.CreateInBoundsGEP(u.i8, table, grp), llvm::Align(1));
    Val* tags = u.Z64(u.b.CreateBitCast(u.b.CreateICmpEQ(ctrl, tag), u.i16));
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
    Val* has_empty = u.b.CreateOrReduce(u.b.CreateICmpEQ(
        ctrl, u.b.CreateVectorSplat(16, I8(u, SwissGroup16::kEmpty))));
    CBr(u, has_empty, done, next);
    SetIP(u, next);
    Val* wrapped = u.And(u.Add(grp, u.I64(16)), p0);
    grp->addIncoming(wrapped, next);
    CBr(u, u.Eq(wrapped, start), done, group, u.UnlikelyWeights());
    SetIP(u, done);
    auto* res = u.b.CreatePHI(u.i64, 3, "sw.res");
    res->addIncoming(head, found);
    res->addIncoming(u.I64(kEmpty), empty);
    res->addIncoming(u.I64(kEmpty), next);
    return res;
  };
  // `load(slot)` when `key` lies in the array's span.
  auto in_span = [&](Val* key, auto&& load) -> Val* {
    Val* slot = u.Sub(key, p0);
    return u.IfElse(
        u.Ule(slot, p1), "htp.in", [&]() -> Val* { return load(slot); },
        [&]() -> Val* { return u.I64(kEmpty); });
  };
  auto lookup = [&](Val* key, Val* hash) -> Val* {
    switch (layout) {
      case Layout::kFlatAoS16:
        return lookup_flat(key, hash);
      case Layout::kSwiss16:
        return lookup_swiss(key, hash);
      case Layout::kDirectArray:
        return in_span(key, [&](Val* slot) -> Val* {
          Val* head = u.LoadAt(u.i32, table, slot, alignof(uint32_t), true);
          // The nil head sign-extends to kEmpty; only the low half of any other
          // head is stored.
          static_assert(kEmpty == ~uint64_t{0});
          return u.b.CreateSExt(head, u.i64);
        });
      case Layout::kBitset:
        return in_span(key, [&](Val* slot) -> Val* {
          return u.Sel(IsNull(table, slot, nullptr, nullptr, true), u.I64(0),
                       u.I64(kEmpty));
        });
      case Layout::kSingleton:
        return u.Sel(u.Eq(key, p0), p1, u.I64(kEmpty));
    }
    return u.I64(kEmpty);
  };

  // kOutStore: appends lane `p` at `n` when it survives (kCompact).
  // A head entry index is stored for now; the late gather resolves its row.
  auto append = [&](Val* p, Val* head, Val* n) -> Val* {
    Val* hit = u.Ne(head, u.I64(kEmpty));
    return EmitAppendPair(fn, u.Ne(hit, invert), star ? u.i16 : u.i32, p,
                          out_probe, u.b.CreateTrunc(head, u.i32),
                          layout == Layout::kBitset ? nullptr : out_build,
                          /*build_optional=*/star, n);
  };

  // L7: warms the state lane `p` will touch.
  auto prefetch_lane = [&](Val* p) {
    const auto [is_null, key] = key_at(p);
    if (direct) {
      Val* slot = u.Sub(key, p0);
      Val* ok = u.And(u.Not(is_null), u.Ule(slot, p1));
      EmitPrefetch(
          u, u.b.CreateInBoundsGEP(u.i32, table, u.Sel(ok, slot, u.I64(0))),
          false);
    } else if (flat) {
      EmitPrefetch(u, EmitRecord16(u, table, bucket_of(key)), false);
    } else {
      EmitPrefetch(u,
                   u.b.CreateInBoundsGEP(
                       u.i8, table, u.And(EmitHashInt64(u, key), swiss_mask)),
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
  constexpr unsigned kDirectRing = 2;
  const bool ring = flat && !star;
  auto direct_slot_and_pf = [&](Val* p) -> Val* {
    Val* slot = u.Sub(key_at(p).second, p0);
    Val* ok = u.Ule(slot, p1);
    EmitPrefetch(u,
                 u.b.CreateInBoundsGEP(u.i32, table, u.Sel(ok, slot, u.I64(0))),
                 false);
    return u.Sel(ok, slot, u.I64(kEmpty));
  };
  auto run = [&](Val* from, Val* n0, bool prefetch, const char* tag) -> Val* {
    // Use plain ahead-prefetch for `fused_direct` instead of keeping 2 extra
    // rotating slot GPRs live across `da.hit`/`da.cont`.
    constexpr bool direct_ring = false;
    if (prefetch && !direct_ring) {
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
    vector<Val*> state{n0};
    for (unsigned k = 0; ring && k < kRing; ++k) {
      Val* q = u.Add(from, u.I64(k));
      state.push_back(bucket_of(key_at(u.Sel(u.Ult(q, end), q, from)).second));
    }
    if (direct_ring) {
      for (unsigned k = 0; k < kDirectRing; ++k) {
        Val* q = u.Add(from, u.I64(k));
        state.push_back(direct_slot_and_pf(u.Sel(u.Ult(q, end), q, from)));
      }
    }
    Val *lane = nullptr, *is_null = nullptr, *key = nullptr;
    Val *hash = nullptr, *head = nullptr;
    const auto out_st = EmitRegion(
        1U, fn, stage, 0, static_cast<uint32_t>(stage.ops.size()), from, end,
        state, tag,
        RegionHooks{
            .begin = [&](Val* p, const auto& st) {
              lane = p;
              state.assign(st.begin(), st.end());
              if (prefetch && !direct_ring) {
                prefetch_lane(ahead(p, JitHtProbeStage::kPrefetchRows));
              }
            },
            .read = [&](const StageProgram::Op&) {
              if (!direct_ring) std::tie(is_null, key) = key_at(lane);
            },
            .hash = [&](const StageProgram::Op&) {
              if (!ring) {
                hash = flat ? bucket_of(key) : EmitHashInt64(u, key);
                return;
              }
              hash = state[1];
              std::rotate(state.begin() + 1, state.begin() + 2, state.end());
              state.back() = bucket_of(key_at(ahead(lane, kRing)).second);
            },
            .ht_probe = [&](const StageProgram::Op&) {
              if (direct_ring) {
                Val* cur_slot = state[1];
                std::rotate(state.begin() + 1, state.begin() + 2, state.end());
                state.back() = direct_slot_and_pf(ahead(lane, kDirectRing));
                head = u.IfElse(
                    u.Ne(cur_slot, u.I64(kEmpty)), "htp.in",
                    [&]() -> Val* {
                      static_assert(kEmpty == ~uint64_t{0});
                      return u.b.CreateSExt(u.LoadAt(u.i32, table, cur_slot,
                                                     alignof(uint32_t), true),
                                            u.i64);
                    },
                    [&]() -> Val* { return u.I64(kEmpty); });
                return;
              }
              head = star ? u.IfElse(
                                is_null, "htp.n",
                                [&]() -> Val* { return u.I64(kEmpty); },
                                [&]() -> Val* { return lookup(key, hash); })
                          : lookup(key, hash);
            },
            .out_store = [&](const StageProgram::Op&) {
              if (out == Out::kHeads) {
                u.StoreAt(u.i64, head, out_heads, lane, alignof(uint64_t),
                          true);
              } else if (fused_direct) {
                BB* pre = u.b.GetInsertBlock();
                BB* on_hit = u.BB(fn, "da.hit");
                BB* on_ent = u.BB(fn, "da.ent");
                BB* on_cont = u.BB(fn, "da.cont");
                BB* on_raw = u.BB(fn, "da.raw");
                BB* on_st = u.BB(fn, "da.st");
                BB* join = u.BB(fn, "da.j");
                CBr(u, u.Ne(head, u.I64(kEmpty)), on_hit, join);
                SetIP(u, on_hit);
                Val* pr32 = u.b.CreateTrunc(lane, u.i32);
                u.StoreAt(u.i32, pr32, out_probe, state[0], alignof(uint32_t),
                          true);
                CBr(u, u.b.CreateIsNotNull(entries), on_ent, on_raw);
                SetIP(u, on_ent);
                Val* brow = u.b.CreateTrunc(
                    u.Load(u.i64, EmitRecord16(u, entries, head), 16), u.i32);
                Val* bnext =
                    u.Load(u.i64, EmitRecord16(u, entries, head, 8), 8);
                CBr(u, u.Ne(bnext, u.I64(kEmpty)), on_cont, on_st,
                    u.UnlikelyWeights());
                SetIP(u, on_cont);
                Val* occ = field(&Desc::out_cont_count);
                occ_bases.push_back(occ);
                Val* cc = u.Load(u.i64, occ, alignof(uint64_t));
                u.Store(u.b.CreateAdd(cc, u.I64(1), "", true), occ);
                Val* ocp = field(&Desc::out_cont_probe);
                ocp_bases.push_back(ocp);
                u.StoreAt(u.i32, pr32, ocp, cc, alignof(uint32_t), true);
                Val* ocn = field(&Desc::out_cont_next);
                ocn_bases.push_back(ocn);
                u.StoreAt(u.i64, bnext, ocn, cc, alignof(uint64_t), true);
                Br(u, on_st);
                SetIP(u, on_raw);
                Val* raw_row = u.b.CreateTrunc(head, u.i32);
                Br(u, on_st);
                SetIP(u, on_st);
                auto* final_row = u.b.CreatePHI(u.i32, 3);
                final_row->addIncoming(brow, on_ent);
                final_row->addIncoming(brow, on_cont);
                final_row->addIncoming(raw_row, on_raw);
                u.StoreAt(u.i32, final_row, out_build, state[0],
                          alignof(uint32_t), true);
                Val* n1 = u.b.CreateAdd(state[0], u.I64(1), "", true);
                Br(u, join);
                SetIP(u, join);
                state[0] = u.Phi2(u.i64, state[0], pre, n1, on_st, "da.n");
              } else {
                state[0] = append(lane, head, state[0]);
              }
            },
            .end = [&] { return state; },
        });
    return out_st[0];
  };

  BB* entry = u.b.GetInsertBlock();
  BB* body = u.BB(fn, "htp.body");
  BB* exit = u.BB(fn, "htp.exit");
  CBr(u, u.Ult(begin, end), body, exit, u.LikelyWeights());
  SetIP(u, exit);
  auto* n_out = u.b.CreatePHI(u.i64, 3, "htp.out");
  n_out->addIncoming(u.I64(0), entry);
  auto leave = [&](Val* n) {
    n_out->addIncoming(n, u.b.GetInsertBlock());
    Br(u, exit);
  };
  SetIP(u, body);
  const auto feats = tier != jit_detail::JitCompileTier::kTierD
                         ? jit_detail::TryGetHostTargetFeaturesLE()
                         : std::nullopt;
  if (layout == Layout::kSingleton && !star) {
    // Explicit <W x i64> equality + compaction, then the scalar tail.
    const unsigned w = feats ? jit_detail::SimdLaneWidth64(
                                   *feats, jit_detail::PreferJitVectorWidth())
                             : 1U;
    Val *from = begin, *n = u.I64(0);
    if (w >= 2U) {
      from = u.Add(begin, u.And(u.Sub(end, begin), u.I64(~uint64_t{w - 1U})));
      Val* row = u.b.CreateVectorSplat(w, u.b.CreateTrunc(p1, u.i32));
      n = EmitLoopRegion(
          w, fn, begin, from, {n}, "htp.v",
          [&](Val* p, const auto& st) -> vector<Val*> {
            Val* eq = u.Eq(EmitLaneLoad(w, u.i64, keys, p),
                           u.b.CreateVectorSplat(w, p0));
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
    BB* write = u.BB(fn, "htp.wrc");
    BB* ret = u.BB(fn, "htp.ret");
    CBr(u, u.b.CreateIsNotNull(out_cont_count), write, ret);
    SetIP(u, write);
    u.Store(conts, out_cont_count);
    Br(u, ret);
    SetIP(u, ret);
  };
  if (!fused_direct && (first_hit || (flat && out != Out::kHeads))) {
    BB* gather = u.BB(fn, "htp.rows");
    BB* done = u.BB(fn, "htp.fin");
    BB* from = u.b.GetInsertBlock();
    Val* resolve = u.b.CreateIsNotNull(entries);
    if (star) {
      resolve =
          u.And(resolve, u.And(u.b.CreateIsNotNull(out_build), u.Not(invert)));
    }
    CBr(u, resolve, gather, done, u.LikelyWeights());
    SetIP(u, gather);
    Val* conts = EmitLoopRegion<1U>(
        fn, u.I64(0), n_out, {u.I64(0)}, "htp.g",
        [&](Val* j, const auto& st) -> vector<Val*> {
          Val* head =
              u.Z64(u.LoadAt(u.i32, out_build, j, alignof(uint32_t), true));
          Val* row = u.Load(u.i64, EmitRecord16(u, entries, head), 16);
          u.StoreAt(u.i32, u.b.CreateTrunc(row, u.i32), out_build, j,
                    alignof(uint32_t), true);
          if (!first_hit) return {st[0]};
          Val* next = u.Load(u.i64, EmitRecord16(u, entries, head, 8), 8);
          BB* pre = u.b.GetInsertBlock();
          BB* cont = u.BB(fn, "htp.cont");
          BB* join = u.BB(fn, "htp.cj");
          CBr(u, u.Ne(next, u.I64(kEmpty)), cont, join, u.UnlikelyWeights());
          SetIP(u, cont);
          u.StoreAt(u.i32,
                    u.LoadAt(u.i32, out_probe, j, alignof(uint32_t), true),
                    out_cont_probe, st[0], alignof(uint32_t), true);
          u.StoreAt(u.i64, next, out_cont_next, st[0], alignof(uint64_t), true);
          Val* n1 = u.b.CreateAdd(st[0], u.I64(1), "", /*HasNUW=*/true);
          Br(u, join);
          SetIP(u, join);
          return {u.Phi2(u.i64, st[0], pre, n1, cont, "htp.cn")};
        })[0];
    BB* gathered = u.b.GetInsertBlock();
    Br(u, done);
    SetIP(u, done);
    if (first_hit) {
      write_cont_count(u.Phi2(u.i64, u.I64(0), from, conts, gathered));
    }
  }
  Ret(u, n_out);
  if (tier != jit_detail::JitCompileTier::kTierD) {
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
                                            jit_detail::JitCompileTier tier) {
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
        BB* pre = u.b.GetInsertBlock();
        BB* probe = u.BB(fn, "htb.p");
        BB* check = u.BB(fn, "htb.k");
        BB* step = u.BB(fn, "htb.s");
        BB* link_new = u.BB(fn, "htb.new");
        BB* dup = u.BB(fn, "htb.ex");
        BB* link_dup = u.BB(fn, "htb.exd");
        BB* full = u.BB(fn, "htb.ovf");
        BB* first_ovf = u.BB(fn, "htb.ovf1");
        BB* chain = u.BB(fn, "htb.ovfa");
        BB* deferred = u.BB(fn, "htb.ovfj");
        BB* join = u.BB(fn, "htb.j");
        vector<std::pair<BB*, Val*>> exits;
        auto leave = [&](Val* packed) {
          exits.emplace_back(u.b.GetInsertBlock(), packed);
        };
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
        CBr(u, u.Eq(cur_tail, u.I64(kEmpty)), first_ovf, chain);
        SetIP(u, first_ovf);
        u.StoreAt(u.i64, i, om, u.I64(2), alignof(uint64_t), true);
        Br(u, deferred);
        SetIP(u, chain);
        u.Store(i, next_of(cur_tail));
        Br(u, deferred);
        SetIP(u, deferred);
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
  if (tier != jit_detail::JitCompileTier::kTierD) {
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
bool CodegenBuilder::EmitHtProbeCompositeStage(
    JitHtProbeStage::Kernel kernel, string_view fn_name,
    jit_detail::JitCompileTier tier) {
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
  auto fu = [&](auto HtTupleU128Desc::* m) { return DescField(darg, m); };
  auto fm = [&](auto HtTupleMultiInt64Desc::* m) { return DescField(darg, m); };
  auto fc = [&](auto HtTupleCompositeDesc::* m) { return DescField(darg, m); };
  vector<const Val*> ocp_bases, ocn_bases, occ_bases;
  vector<const Val*> next_bases, salt_bases, bptrs_bases, out_probe_bases,
      out_build_bases;
  auto track = [](Val* v, vector<const Val*>& dst) -> Val* {
    dst.push_back(v);
    return v;
  };
  auto load_ocp = [&] {
    return is_u128    ? fu(&HtTupleU128Desc::out_cont_probe)
           : is_multi ? fm(&HtTupleMultiInt64Desc::out_cont_probe)
                      : fc(&HtTupleCompositeDesc::out_cont_probe);
  };
  auto load_ocn = [&] {
    return is_u128    ? fu(&HtTupleU128Desc::out_cont_next)
           : is_multi ? fm(&HtTupleMultiInt64Desc::out_cont_next)
                      : fc(&HtTupleCompositeDesc::out_cont_next);
  };
  auto load_occ = [&] {
    return is_u128    ? fu(&HtTupleU128Desc::out_cont_count)
           : is_multi ? fm(&HtTupleMultiInt64Desc::out_cont_count)
                      : fc(&HtTupleCompositeDesc::out_cont_count);
  };
  auto load_mode = [&] {
    return is_u128    ? fu(&HtTupleU128Desc::mode)
           : is_multi ? fm(&HtTupleMultiInt64Desc::mode)
                      : fc(&HtTupleCompositeDesc::mode);
  };
  auto load_next = [&] {
    return track(is_u128    ? fu(&HtTupleU128Desc::next)
                 : is_multi ? fm(&HtTupleMultiInt64Desc::next)
                            : fc(&HtTupleCompositeDesc::next),
                 next_bases);
  };
  auto load_salt = [&] {
    return track(is_u128    ? fu(&HtTupleU128Desc::salt)
                 : is_multi ? fm(&HtTupleMultiInt64Desc::salt)
                            : fc(&HtTupleCompositeDesc::salt),
                 salt_bases);
  };
  auto load_bptrs = [&] {
    return track(is_u128    ? fu(&HtTupleU128Desc::build_ptrs)
                 : is_multi ? fm(&HtTupleMultiInt64Desc::build_ptrs)
                            : fc(&HtTupleCompositeDesc::build_ptrs),
                 bptrs_bases);
  };
  auto load_out_probe = [&] {
    return track(is_u128    ? fu(&HtTupleU128Desc::out_probe)
                 : is_multi ? fm(&HtTupleMultiInt64Desc::out_probe)
                            : fc(&HtTupleCompositeDesc::out_probe),
                 out_probe_bases);
  };
  auto load_out_build = [&] {
    return track(is_u128    ? fu(&HtTupleU128Desc::out_build)
                 : is_multi ? fm(&HtTupleMultiInt64Desc::out_build)
                            : fc(&HtTupleCompositeDesc::out_build),
                 out_build_bases);
  };

  Val* mode = load_mode();
  Val* heads = is_u128    ? fu(&HtTupleU128Desc::heads)
               : is_multi ? fm(&HtTupleMultiInt64Desc::heads)
                          : fc(&HtTupleCompositeDesc::heads);
  Val* mask = is_u128    ? fu(&HtTupleU128Desc::mask)
              : is_multi ? fm(&HtTupleMultiInt64Desc::mask)
                         : fc(&HtTupleCompositeDesc::mask);
  Val* sel = is_u128    ? fu(&HtTupleU128Desc::sel)
             : is_multi ? fm(&HtTupleMultiInt64Desc::sel)
                        : fc(&HtTupleCompositeDesc::sel);
  Val* begin = is_u128    ? fu(&HtTupleU128Desc::begin)
               : is_multi ? fm(&HtTupleMultiInt64Desc::begin)
                          : fc(&HtTupleCompositeDesc::begin);
  Val* end = is_u128    ? fu(&HtTupleU128Desc::end)
             : is_multi ? fm(&HtTupleMultiInt64Desc::end)
                        : fc(&HtTupleCompositeDesc::end);

  Val* null0 = is_u128 ? fu(&HtTupleU128Desc::null0) : nullptr;
  Val* null1 = is_u128 ? fu(&HtTupleU128Desc::null1) : nullptr;
  Val* num_keys = is_multi  ? fm(&HtTupleMultiInt64Desc::num_keys)
                  : is_comp ? fc(&HtTupleCompositeDesc::num_keys)
                            : u.I64(2);
  Val* build_offsets =
      is_multi ? fm(&HtTupleMultiInt64Desc::build_offsets) : nullptr;
  Val* cols_arr = is_multi ? fm(&HtTupleMultiInt64Desc::cols) : nullptr;
  Val* nulls_arr = is_multi ? fm(&HtTupleMultiInt64Desc::nulls) : nullptr;
  Val* key_cols = is_comp ? fc(&HtTupleCompositeDesc::key_cols) : nullptr;
  Val* scratch = is_multi  ? fm(&HtTupleMultiInt64Desc::scratch)
                 : is_comp ? fc(&HtTupleCompositeDesc::scratch)
                           : nullptr;

  constexpr uint32_t kNil32 = std::numeric_limits<uint32_t>::max();
  Val* nil32 = u.b.getInt32(kNil32);
  Val* nil64 = u.I64(kNil32);
  Val* has_sel = u.b.CreateIsNotNull(sel);
  Val* want_pf =
      u.b.CreateICmpUGE(mask, u.I64(JitHtProbeStage::kPrefetchMinMask));

  BB* corrupt_bb = is_comp ? u.BB(fn, "htc.corrupt") : nullptr;
  if (corrupt_bb != nullptr) {
    SetIP(u, corrupt_bb);
    Ret(u, u.I64(SIZE_MAX));
    SetIP(u, &fn->getEntryBlock());
  }

  // Track all indirect input pointers in `in_ptrs` and tuple row pointers in
  // `tuple_ptrs` so `!noalias` decouples output stores from every input load.
  vector<const Val*> in_ptrs;
  vector<const Val*> tuple_ptrs;
  if (is_u128) {
    in_ptrs.insert(in_ptrs.end(), {null0, null1});
  } else if (is_multi) {
    in_ptrs.insert(in_ptrs.end(), {build_offsets, cols_arr, nulls_arr});
  } else {
    in_ptrs.push_back(key_cols);
  }

  auto load_col0 = [&] { return track(fu(&HtTupleU128Desc::col0), in_ptrs); };
  auto load_col1 = [&] { return track(fu(&HtTupleU128Desc::col1), in_ptrs); };
  {
    // Initialize `*out_cont_count = 0` once so the probe loop does not carry a
    // `cont_n` PHI across iterations; only cold `htc.ecw` touches it.
    Val* occ0 = track(load_occ(), occ_bases);
    BB* z_do = u.BB(fn, "htc.zc");
    BB* z_j = u.BB(fn, "htc.zj");
    CBr(u, u.b.CreateIsNotNull(occ0), z_do, z_j);
    SetIP(u, z_do);
    u.Store(u.I64(0), occ0);
    Br(u, z_j);
    SetIP(u, z_j);
  }
  auto map_row = [&](Val* r) -> std::pair<Val*, Val*> {
    Val* pr = u.IfElse(
        has_sel, "htc.sel",
        [&]() -> Val* {
          return u.Z64(u.LoadAt(u.i32, sel, r, alignof(uint32_t), true));
        },
        [&]() -> Val* { return r; });
    return {pr, u.And(has_sel, u.Eq(pr, u.I64(uint64_t{kNullRowIndex})))};
  };

  auto emit_u128_prefetch = [&](Val* r) {
    Val* q = u.Add(r, u.I64(8));
    BB* pf_chk = u.BB(fn, "htc.pfc");
    BB* pf_do = u.BB(fn, "htc.pfd");
    BB* pf_j = u.BB(fn, "htc.pfj");
    CBr(u, u.And(want_pf, u.Ult(q, end)), pf_chk, pf_j);
    SetIP(u, pf_chk);
    const auto [pr, nr] = map_row(q);
    Val* n0 = u.IfElse(
        nr, "htc.pn0", [&]() -> Val* { return BTrue(u); },
        [&]() -> Val* { return EmitLaneNulls(1U, null0, pr, true); });
    Val* n1 = u.IfElse(
        n0, "htc.pn1", [&]() -> Val* { return BTrue(u); },
        [&]() -> Val* { return EmitLaneNulls(1U, null1, pr, true); });
    CBr(u, n1, pf_j, pf_do);
    SetIP(u, pf_do);
    Val* pk0 = u.LoadAt(u.i64, load_col0(), pr, alignof(int64_t), true);
    Val* pk1 = u.LoadAt(u.i64, load_col1(), pr, alignof(int64_t), true);
    Val* pb = u.And(
        EmitHashCombine64(u, EmitHashInt64(u, pk0), EmitHashInt64(u, pk1)),
        mask);
    EmitPrefetch(u, u.b.CreateInBoundsGEP(u.i32, heads, pb), false);
    Br(u, pf_j);
    SetIP(u, pf_j);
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
      Val* n0 = u.IfElse(
          is_nr, "htc.n0", [&]() -> Val* { return BTrue(u); },
          [&]() -> Val* { return EmitLaneNulls(1U, null0, pr, true); });
      is_null = u.IfElse(
          n0, "htc.n1", [&]() -> Val* { return BTrue(u); },
          [&]() -> Val* { return EmitLaneNulls(1U, null1, pr, true); });
      BB* k_load = u.BB(fn, "htc.kl");
      BB* k_done = u.BB(fn, "htc.kd");
      BB* k_pre = u.b.GetInsertBlock();
      CBr(u, is_null, k_done, k_load, u.UnlikelyWeights());
      SetIP(u, k_load);
      Val* lk0 = u.LoadAt(u.i64, load_col0(), pr, alignof(int64_t), true);
      Val* lk1 = u.LoadAt(u.i64, load_col1(), pr, alignof(int64_t), true);
      Val* lh =
          EmitHashCombine64(u, EmitHashInt64(u, lk0), EmitHashInt64(u, lk1));
      Br(u, k_done);
      SetIP(u, k_done);
      u_k0 = u.Phi2(u.i64, u.I64(0), k_pre, lk0, k_load);
      u_k1 = u.Phi2(u.i64, u.I64(0), k_pre, lk1, k_load);
      h_val = u.Phi2(u.i64, u.I64(0), k_pre, lh, k_load);
    } else {
      BB* kl_pre = u.b.GetInsertBlock();
      BB* kl_hdr = u.BB(fn, "htc.kh");
      BB* kl_step = u.BB(fn, "htc.ks");
      BB* kl_val = u.BB(fn, "htc.kv");
      BB* kl_done = u.BB(fn, "htc.kdone");
      CBr(u, is_nr, kl_done, kl_hdr, u.UnlikelyWeights());
      SetIP(u, kl_hdr);
      auto* ki = u.b.CreatePHI(u.i64, 2, "htc.ki");
      auto* kh = u.b.CreatePHI(u.i64, 2, "htc.khv");
      auto* km = u.b.CreatePHI(u.i1, 2, "htc.km");
      ki->addIncoming(u.I64(0), kl_pre);
      kh->addIncoming(u.I64(0), kl_pre);
      km->addIncoming(BFalse(u), kl_pre);
      CBr(u, u.Ult(ki, num_keys), kl_step, kl_done);
      SetIP(u, kl_step);
      Val* k_nbm = nullptr;
      Val* k_col_ptr = nullptr;
      if (is_multi) {
        Val* has_nulls = u.b.CreateIsNotNull(nulls_arr);
        k_nbm = u.IfElse(
            has_nulls, "htc.mnb",
            [&]() -> Val* {
              return u.LoadAt(u.ptr, nulls_arr, ki, alignof(void*), true);
            },
            [&]() -> Val* { return llvm::ConstantPointerNull::get(u.ptr); });
      } else {
        k_col_ptr = u.b.CreateInBoundsGEP(u.i8, key_cols,
                                          u.Mul(ki, u.I64(sizeof(CCol))));
        k_nbm =
            u.Load(u.ptr, FieldPtr(k_col_ptr, &CCol::null_bm), alignof(void*));
      }
      in_ptrs.push_back(k_nbm);
      Val* col_null = EmitLaneNulls(1U, k_nbm, pr, true);
      BB* kl_null_from = u.b.GetInsertBlock();
      CBr(u, col_null, kl_done, kl_val, u.UnlikelyWeights());
      SetIP(u, kl_val);
      Val* elem_v = nullptr;
      Val* elem_h = nullptr;
      Val* next_miss = km;
      if (is_multi) {
        Val* ck = u.LoadAt(u.ptr, cols_arr, ki, alignof(void*), true);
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
        BB* cv_rm = u.BB(fn, "htc.crm");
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
        auto* raw_c = u.b.CreatePHI(u.i64, 3, "htc.rc");
        raw_c->addIncoming(d1, cv_c1);
        raw_c->addIncoming(d2, cv_c2);
        raw_c->addIncoming(d4, cv_c4);
        Val* dsz = u.Z64(u.Load(u.i32, FieldPtr(k_col_ptr, &CCol::dict_size),
                                alignof(uint32_t)));
        CBr(u, u.b.CreateICmpUGE(raw_c, dsz), corrupt_bb, cv_rm,
            u.UnlikelyWeights());
        SetIP(u, cv_rm);
        Val* kremap =
            u.Load(u.ptr, FieldPtr(k_col_ptr, &CCol::remap), alignof(void*));
        in_ptrs.push_back(kremap);
        Val* bcode = u.IfElse(
            u.b.CreateIsNotNull(kremap), "htc.rm",
            [&]() -> Val* {
              return u.Z64(
                  u.LoadAt(u.i32, kremap, raw_c, alignof(uint32_t), true));
            },
            [&]() -> Val* { return raw_c; });
        Val* c_miss = u.Or(km, u.Eq(bcode, nil64));
        BB* cv_rm_from = u.b.GetInsertBlock();
        CBr(u, c_miss, cv_join, cv_hit);
        SetIP(u, cv_hit);
        Val* kdhash = u.Load(u.ptr, FieldPtr(k_col_ptr, &CCol::dict_hashes),
                             alignof(void*));
        in_ptrs.push_back(kdhash);
        Val* dh = u.LoadAt(u.i64, kdhash, bcode, alignof(uint64_t), true);
        Br(u, cv_join);
        SetIP(u, cv_join);
        auto* vp = u.b.CreatePHI(u.i64, 3);
        vp->addIncoming(iv, cv_i64);
        vp->addIncoming(nil64, cv_rm_from);
        vp->addIncoming(bcode, cv_hit);
        auto* hp = u.b.CreatePHI(u.i64, 3);
        hp->addIncoming(ih, cv_i64);
        hp->addIncoming(u.I64(0), cv_rm_from);
        hp->addIncoming(dh, cv_hit);
        auto* mp = u.b.CreatePHI(u.i1, 3);
        mp->addIncoming(km, cv_i64);
        mp->addIncoming(BTrue(u), cv_rm_from);
        mp->addIncoming(BFalse(u), cv_hit);
        elem_v = vp;
        elem_h = hp;
        next_miss = mp;
      }
      u.StoreAt(u.i64, elem_v, scratch, ki, alignof(uint64_t), true);
      Val* next_h =
          u.Sel(u.Eq(ki, u.I64(0)), elem_h, EmitHashCombine64(u, kh, elem_h));
      Val* ki1 = u.b.CreateAdd(ki, u.I64(1), "", true);
      BB* kl_back = u.b.GetInsertBlock();
      ki->addIncoming(ki1, kl_back);
      kh->addIncoming(next_h, kl_back);
      km->addIncoming(next_miss, kl_back);
      Br(u, kl_hdr);
      SetIP(u, kl_done);
      auto* np = u.b.CreatePHI(u.i1, 3);
      np->addIncoming(BTrue(u), kl_pre);
      np->addIncoming(BFalse(u), kl_hdr);
      np->addIncoming(BTrue(u), kl_null_from);
      auto* mp2 = u.b.CreatePHI(u.i1, 3);
      mp2->addIncoming(BFalse(u), kl_pre);
      mp2->addIncoming(km, kl_hdr);
      mp2->addIncoming(BFalse(u), kl_null_from);
      auto* hp2 = u.b.CreatePHI(u.i64, 3);
      hp2->addIncoming(u.I64(0), kl_pre);
      hp2->addIncoming(kh, kl_hdr);
      hp2->addIncoming(u.I64(0), kl_null_from);
      is_null = np;
      is_miss = mp2;
      h_val = hp2;
    }

    // 2. Bucket lookup + chain walk (skipped on NULL or dict miss).
    BB* p_pre = u.b.GetInsertBlock();
    BB* p_probe = u.BB(fn, "htc.pr");
    BB* p_hdr = u.BB(fn, "htc.ch");
    BB* p_cmp = u.BB(fn, "htc.cc");
    BB* p_nxt = u.BB(fn, "htc.cn");
    BB* p_emit = u.BB(fn, "htc.em");
    CBr(u, u.Or(is_null, is_miss), p_emit, p_probe);
    SetIP(u, p_probe);
    Val* bucket = u.And(h_val, mask);
    Val* want_salt =
        u.b.CreateTrunc(u.LShr(h_val, u.I64(HashSpec::kSaltShift)), u.i16);
    Val* head32 = u.LoadAt(u.i32, heads, bucket, alignof(uint32_t), true);
    Val* next_p = load_next();
    Val* salt_p = load_salt();
    Val* bptrs_p = load_bptrs();
    Br(u, p_hdr);
    SetIP(u, p_hdr);
    auto* cur32 = u.b.CreatePHI(u.i32, 2, "htc.e");
    cur32->addIncoming(head32, p_probe);
    CBr(u, u.Eq(cur32, nil32), p_emit, p_cmp);
    SetIP(u, p_cmp);
    Val* cur64 = u.Z64(cur32);
    EmitPrefetch(u, u.b.CreateInBoundsGEP(u.ptr, bptrs_p, cur64), false);
    Val* esalt = u.LoadAt(u.i16, salt_p, cur64, alignof(uint16_t), true);
    Val* eq = u.IfElse(
        u.Eq(esalt, want_salt), "htc.eq",
        [&]() -> Val* {
          Val* bptr = nullptr;
          if (!is_comp) {
            bptr = u.LoadAt(u.ptr, bptrs_p, cur64, alignof(void*), true);
            tuple_ptrs.push_back(bptr);
          }
          if (is_u128) {
            Val* off0 = fu(&HtTupleU128Desc::off0);
            Val* off1 = fu(&HtTupleU128Desc::off1);
            Val* b0 = u.b.CreateAlignedLoad(
                u.i64, u.b.CreateInBoundsGEP(u.i8, bptr, off0), llvm::Align(1));
            Val* b1 = u.b.CreateAlignedLoad(
                u.i64, u.b.CreateInBoundsGEP(u.i8, bptr, off1), llvm::Align(1));
            return u.Eq(u.Or(u.Xor(u_k0, b0), u.Xor(u_k1, b1)), u.I64(0));
          }
          BB* eq_pre = u.b.GetInsertBlock();
          BB* eq_hdr = u.BB(fn, "htc.eh");
          BB* eq_step = u.BB(fn, "htc.es");
          BB* eq_done = u.BB(fn, "htc.ed");
          Br(u, eq_hdr);
          SetIP(u, eq_hdr);
          auto* ek = u.b.CreatePHI(u.i64, 2);
          ek->addIncoming(u.I64(0), eq_pre);
          CBr(u, u.Ult(ek, num_keys), eq_step, eq_done);
          SetIP(u, eq_step);
          Val* want_v = u.LoadAt(u.i64, scratch, ek, alignof(uint64_t), true);
          Val* got_v = nullptr;
          if (is_multi) {
            Val* off = u.Z64(
                u.LoadAt(u.i32, build_offsets, ek, alignof(uint32_t), true));
            got_v = u.b.CreateAlignedLoad(
                u.i64, u.b.CreateInBoundsGEP(u.i8, bptr, off), llvm::Align(1));
          } else {
            Val* cp = u.b.CreateInBoundsGEP(u.i8, key_cols,
                                            u.Mul(ek, u.I64(sizeof(CCol))));
            Val* cb = u.Z64(u.Load(u.i8, FieldPtr(cp, &CCol::code_bytes), 1));
            got_v = u.IfElse(
                u.Eq(cb, u.I64(8)), "htc.cg",
                [&]() -> Val* {
                  Val* bp = u.LoadAt(u.ptr, load_bptrs(), cur64, alignof(void*),
                                     true);
                  tuple_ptrs.push_back(bp);
                  Val* off = u.Z64(
                      u.Load(u.i32, FieldPtr(cp, &CCol::build_offset), 4));
                  return u.b.CreateAlignedLoad(
                      u.i64, u.b.CreateInBoundsGEP(u.i8, bp, off),
                      llvm::Align(1));
                },
                [&]() -> Val* {
                  Val* bc = u.Load(u.ptr, FieldPtr(cp, &CCol::build_codes),
                                   alignof(void*));
                  in_ptrs.push_back(bc);
                  return u.Z64(u.LoadAt(u.i32, bc, cur64, 4, true));
                });
          }
          Val* ek1 = u.b.CreateAdd(ek, u.I64(1), "", true);
          BB* eq_from = u.b.GetInsertBlock();
          ek->addIncoming(ek1, eq_from);
          CBr(u, u.Eq(want_v, got_v), eq_hdr, eq_done);
          SetIP(u, eq_done);
          return u.Phi2(u.i1, BTrue(u), eq_hdr, BFalse(u), eq_from);
        },
        [&]() -> Val* { return BFalse(u); });
    BB* p_cmp_from = u.b.GetInsertBlock();
    CBr(u, eq, p_emit, p_nxt);
    SetIP(u, p_nxt);
    Val* nxt32 = u.LoadAt(u.i32, next_p, cur64, alignof(uint32_t), true);
    cur32->addIncoming(nxt32, p_nxt);
    Br(u, p_hdr);

    // 3. Mode-aware emit via bitmask tests on `mode & 7` (0=inner, 1=semi,
    // 2=anti, 3=na_anti, 4=outer) to avoid keeping 4+ boolean flags spilled.
    SetIP(u, p_emit);
    auto* match32 = u.b.CreatePHI(u.i32, 3, "htc.m");
    match32->addIncoming(nil32, p_pre);
    match32->addIncoming(nil32, p_hdr);
    match32->addIncoming(cur32, p_cmp_from);
    Val* m3 = u.And(mode, u.I64(7));
    auto mode_bit = [&](uint64_t bits) {
      return u.b.CreateTrunc(u.LShr(u.I64(bits), m3), u.i1);
    };
    Val* is_pair = mode_bit(0b10001ULL);
    Val* found = u.Ne(match32, nil32);
    Val* emit_null = mode_bit(0b10100ULL);
    Val* emit_nonnull =
        u.Sel(found, mode_bit(0b10011ULL), mode_bit(0b11100ULL));
    Val* keep = u.Sel(is_null, emit_null, emit_nonnull);
    Val* r32 = u.b.CreateTrunc(r, u.i32);
    BB* em_pre = u.b.GetInsertBlock();
    BB* em_w = u.BB(fn, "htc.ew");
    BB* em_b = u.BB(fn, "htc.eb");
    BB* em_cont = u.BB(fn, "htc.ec");
    BB* em_cont_w = u.BB(fn, "htc.ecw");
    BB* em_j = u.BB(fn, "htc.ej");
    CBr(u, keep, em_w, em_j);
    SetIP(u, em_w);
    u.StoreAt(u.i32, r32, load_out_probe(), out_n, alignof(uint32_t), true);
    Val* out_n1 = u.b.CreateAdd(out_n, u.I64(1), "", true);
    CBr(u, is_pair, em_b, em_j);
    SetIP(u, em_b);
    u.StoreAt(u.i32, match32, load_out_build(), out_n, alignof(uint32_t), true);
    CBr(u, found, em_cont, em_j);
    SetIP(u, em_cont);
    Val* ocp = track(load_ocp(), ocp_bases);
    Val* cnext = u.LoadAt(u.i32, load_next(), u.Z64(match32), 4, true);
    CBr(u, u.And(u.b.CreateIsNotNull(ocp), u.Ne(cnext, nil32)), em_cont_w, em_j,
        u.UnlikelyWeights());
    SetIP(u, em_cont_w);
    Val* occ = track(load_occ(), occ_bases);
    Val* cc = u.Load(u.i64, occ, alignof(uint64_t));
    u.Store(u.b.CreateAdd(cc, u.I64(1), "", true), occ);
    u.StoreAt(u.i32, r32, ocp, cc, alignof(uint32_t), true);
    Val* ocn = track(load_ocn(), ocn_bases);
    u.StoreAt(u.i32, cnext, ocn, cc, alignof(uint32_t), true);
    Br(u, em_j);
    SetIP(u, em_j);
    auto* np_out = u.b.CreatePHI(u.i64, 5);
    np_out->addIncoming(out_n, em_pre);
    np_out->addIncoming(out_n1, em_w);
    np_out->addIncoming(out_n1, em_b);
    np_out->addIncoming(out_n1, em_cont);
    np_out->addIncoming(out_n1, em_cont_w);
    return {np_out};
  };

  vector<Val*> res =
      EmitLoopRegion<1U>(fn, begin, end, {u.I64(0)}, "htc.r", emit_body,
                         /*nuw_step=*/true, /*disable_vec_unroll=*/true);
  Ret(u, res[0]);

  if (tier != jit_detail::JitCompileTier::kTierD) {
    vector<AliasGroup> groups{
        {"desc", {darg}},
        {"heads", {heads}},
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
    if (scratch != nullptr) groups.push_back({"scratch", {scratch}});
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

constexpr std::array<HtKernelSpec, JitHtProbeStage::kKernelCount>
    kHtKernelSpecs{{
        {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kHeads,
         false, kHtProbeHeadsSym},
        {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kPairs,
         false, kHtProbePairsSym},
        {StageProgram::HtLayout::kFlatAoS16,
         StageProgram::HtProbeOut::kFirstHitExpand, false, kHtProbeFirstHitSym},
        {StageProgram::HtLayout::kDirectArray,
         StageProgram::HtProbeOut::kFirstHitExpand, false, kHtProbeDirectSym},
        {StageProgram::HtLayout::kBitset, StageProgram::HtProbeOut::kPairs,
         false, kHtProbeBitsetSym},
        {StageProgram::HtLayout::kSingleton, StageProgram::HtProbeOut::kPairs,
         false, kHtProbeSingletonSym},
        {StageProgram::HtLayout::kSwiss16, StageProgram::HtProbeOut::kHeads,
         false, kHtProbeSwiss16Sym},
        {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kHeads,
         true, kHtBuildFlat16Sym},
        {StageProgram::HtLayout::kFlatAoS16,
         StageProgram::HtProbeOut::kStarStep, false, kHtProbeStarStepSym},
        {StageProgram::HtLayout::kDirectArray,
         StageProgram::HtProbeOut::kStarStep, false, kHtProbeStarDirectSym},
        {StageProgram::HtLayout::kBitset, StageProgram::HtProbeOut::kStarStep,
         false, kHtProbeStarBitsetSym},
        {StageProgram::HtLayout::kSingleton,
         StageProgram::HtProbeOut::kStarStep, false, kHtProbeStarSingletonSym},
        {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kPairs,
         false, kHtProbeTupleU128Sym},
        {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kPairs,
         false, kHtProbeTupleMultiI64Sym},
        {StageProgram::HtLayout::kFlatAoS16, StageProgram::HtProbeOut::kPairs,
         false, kHtProbeTupleCompositeSym},
    }};

CompiledModPtr EmitHtProbeKernelModule(uint8_t kernel,
                                       jit_detail::JitCompileTier tier) {
  if (jit_detail::IsJitProcessExiting()) return nullptr;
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
  std::array<const char*, JitHtProbeStage::kKernelCount> syms{};
  for (size_t k = 0; k < syms.size(); ++k) syms[k] = kHtKernelSpecs[k].sym;
  return syms;
}();

// All HT probe/build kernels are explicit leaf loops (no inlining or
// auto-vectorization needed); Tier A reuses CompilerPool's prebuilt MPM and
// compiles a single kernel in a few ms instead of O2's ~138ms monolithic pass.
LazyKernelFamily& HtProbeKernels() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const family =
      new LazyKernelFamily(kHtKernelSyms, EmitHtProbeKernelModule,
                           jit_detail::JitCompileTier::kTierA);
  return *family;
}
}  // namespace
std::optional<JitHtProbeStage> JitHtProbeStage::Lookup(Kernel kernel) noexcept {
  const auto k = static_cast<uint8_t>(kernel);
  CompiledModPtr handle = HtProbeKernels().Lookup(k);
  void* fn = handle ? handle->Lookup<void*>(HtProbeKernels().Sym(k)) : nullptr;
  if (fn == nullptr) return std::nullopt;
  return JitHtProbeStage(std::move(handle), kernel, fn);
}

std::optional<JitHtProbeStage> JitHtProbeStage::Acquire(
    Kernel kernel, bool allow_async_compile) noexcept {
  const auto k = static_cast<uint8_t>(kernel);
  CompiledModPtr handle = HtProbeKernels().Acquire(k, allow_async_compile);
  void* fn = handle ? handle->Lookup<void*>(HtProbeKernels().Sym(k)) : nullptr;
  if (fn == nullptr) return std::nullopt;
  return JitHtProbeStage(std::move(handle), kernel, fn);
}
#else
std::optional<JitHtProbeStage> JitHtProbeStage::Lookup(Kernel) noexcept {
  return std::nullopt;
}
std::optional<JitHtProbeStage> JitHtProbeStage::Acquire(Kernel, bool) noexcept {
  return std::nullopt;
}
#endif

void JitHtProbeStage::ProbeHeads(const FlatAoS16Slot* slots, size_t mask,
                                 const int64_t* keys, size_t count,
                                 size_t* out_heads) const noexcept {
  if (count == 0) return;
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr && kernel_ == Kernel::kFlatHeads) {
    pin_->RecordExecution(count);
    static_assert(sizeof(size_t) == sizeof(uint64_t));
    const HtProbeDesc desc{.table = slots,
                           .param0 = mask,
                           .keys = keys,
                           .end = count,
                           .out_heads = reinterpret_cast<uint64_t*>(out_heads)};
    CallJit(reinterpret_cast<DescRetFn>(fn_), &desc);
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
  if (fn_ != nullptr && kernel_ == Kernel::kFlatPairs) {
    pin_->RecordExecution(count);
    const HtProbeDesc desc{.table = slots,
                           .param0 = mask,
                           .entries = entries,
                           .keys = keys,
                           .begin = begin,
                           .end = begin + count,
                           .out_probe = out_probe,
                           .out_build = out_build};
    return CallJit(reinterpret_cast<DescRetFn>(fn_), &desc);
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
    if (out_cont_count != nullptr) *out_cont_count = 0;
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr && kernel_ == Kernel::kFlatFirstHit) {
    pin_->RecordExecution(count);
    uint64_t ccnt = 0;
    const HtProbeDesc desc{.table = slots,
                           .param0 = mask,
                           .entries = entries,
                           .keys = keys,
                           .begin = begin,
                           .end = begin + count,
                           .out_probe = out_probe,
                           .out_build = out_build,
                           .out_cont_probe = out_cont_probe,
                           .out_cont_next = out_cont_next,
                           .out_cont_count = &ccnt};
    const size_t n =
        static_cast<size_t>(CallJit(reinterpret_cast<DescRetFn>(fn_), &desc));
    if (out_cont_count != nullptr) *out_cont_count = static_cast<size_t>(ccnt);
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
    if (out_cont_count != nullptr) *out_cont_count = 0;
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr && kernel_ == Kernel::kDirectFirstHit) {
    pin_->RecordExecution(count);
    uint64_t ccnt = 0;
    const HtProbeDesc desc{.table = heads,
                           .param0 = static_cast<uint64_t>(min_key),
                           .param1 = span_minus_1,
                           .entries = entries,
                           .keys = keys,
                           .begin = begin,
                           .end = begin + count,
                           .out_probe = out_probe,
                           .out_build = out_build,
                           .out_cont_probe = out_cont_probe,
                           .out_cont_next = out_cont_next,
                           .out_cont_count = &ccnt};
    const size_t n =
        static_cast<size_t>(CallJit(reinterpret_cast<DescRetFn>(fn_), &desc));
    if (out_cont_count != nullptr) *out_cont_count = static_cast<size_t>(ccnt);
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
  if (fn_ != nullptr && kernel_ == Kernel::kBitset) {
    pin_->RecordExecution(count);
    const HtProbeDesc desc{.table = bits,
                           .param0 = static_cast<uint64_t>(min_key),
                           .param1 = span_minus_1,
                           .keys = keys,
                           .begin = begin,
                           .end = begin + count,
                           .invert_anti = invert_anti,
                           .out_probe = out_probe};
    return static_cast<size_t>(
        CallJit(reinterpret_cast<DescRetFn>(fn_), &desc));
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
  if (fn_ != nullptr && kernel_ == Kernel::kSingleton) {
    pin_->RecordExecution(count);
    const HtProbeDesc desc{.param0 = static_cast<uint64_t>(skey),
                           .param1 = srow,
                           .keys = keys,
                           .begin = begin,
                           .end = begin + count,
                           .out_probe = out_probe,
                           .out_build = out_build};
    return static_cast<size_t>(
        CallJit(reinterpret_cast<DescRetFn>(fn_), &desc));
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
  if (fn_ != nullptr && kernel_ == Kernel::kSwiss16 && mask >= 15U) {
    pin_->RecordExecution(count);
    static_assert(sizeof(size_t) == sizeof(uint64_t));
    const HtProbeDesc desc{.table = ctrl,
                           .param0 = mask,
                           .swiss_slots = slots,
                           .keys = keys,
                           .end = count,
                           .out_heads = reinterpret_cast<uint64_t*>(out_heads)};
    CallJit(reinterpret_cast<DescRetFn>(fn_), &desc);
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
    if (out_occupied != nullptr) *out_occupied = 0;
    if (out_duplicate != nullptr) *out_duplicate = false;
    if (out_deferred_head != nullptr) *out_deferred_head = SIZE_MAX;
    return;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr && kernel_ == Kernel::kInsertBuildFlat16) {
    pin_->RecordExecution(end - begin);
    std::array<uint64_t, 3> meta{0, 0, SIZE_MAX};
    const HtInsertBuildDesc desc{slots,
                                 static_cast<uint64_t>(mask),
                                 entries,
                                 flat_keys,
                                 static_cast<uint64_t>(begin),
                                 static_cast<uint64_t>(end),
                                 static_cast<uint64_t>(limit),
                                 dedup ? uint64_t{1} : uint64_t{0},
                                 meta.data()};
    CallJit(reinterpret_cast<DescVoidFn>(fn_), &desc);
    if (out_occupied != nullptr) *out_occupied = static_cast<size_t>(meta[0]);
    if (out_duplicate != nullptr) *out_duplicate = (meta[1] != 0U);
    if (out_deferred_head != nullptr) {
      *out_deferred_head = static_cast<size_t>(meta[2]);
    }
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
  if (fn_ != nullptr && want_kernel && kernel_ == *want_kernel &&
      count <= 65536U) {
    pin_->RecordExecution(count);
    const HtProbeDesc desc{.table = table_ptr,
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
                           .out_build = out_build_row};
    return static_cast<size_t>(
        CallJit(reinterpret_cast<DescRetFn>(fn_), &desc));
  }
#endif
  return ProbeStarStepTierC0(layout, table_ptr, param0, param1, entries, keys,
                             key_nulls, key_row_map, active_in, count,
                             invert_anti, out_surv_pos, out_build_row);
}

namespace {
size_t EmitCompositeMatch(JitHtProbeStage::CompositeMode mode, uint32_t r,
                          bool is_null, uint32_t match, const uint32_t* next,
                          uint32_t* out_probe, uint32_t* out_build,
                          uint32_t* out_cont_probe, uint32_t* out_cont_next,
                          size_t& out_n, size_t& cont_n) noexcept {
  constexpr uint32_t kNil32 = std::numeric_limits<uint32_t>::max();
  using M = JitHtProbeStage::CompositeMode;
  const bool found = match != kNil32;
  const bool is_pair = mode == M::kInner || mode == M::kProbeOuter;
  const bool keep =
      is_null ? (mode == M::kProbeOuter || mode == M::kAnti)
              : (found ? (is_pair || mode == M::kSemi)
                       : (mode == M::kProbeOuter || mode == M::kAnti ||
                          mode == M::kNullAwareAnti));
  if (!keep) return out_n;
  out_probe[out_n] = r;
  if (is_pair) {
    out_build[out_n] = match;
    if (found && out_cont_probe != nullptr && next[match] != kNil32) {
      out_cont_probe[cont_n] = r;
      out_cont_next[cont_n] = next[match];
      ++cont_n;
    }
  }
  return ++out_n;
}
}  // namespace

size_t JitHtProbeStage::ProbeTupleU128(
    CompositeMode mode, const uint32_t* heads, const uint32_t* next,
    const uint16_t* salt, const uint8_t* const* build_ptrs, size_t mask,
    uint32_t off0, uint32_t off1, const int64_t* col0, const uint64_t* null0,
    const int64_t* col1, const uint64_t* null1, const uint32_t* sel,
    size_t begin, size_t count, uint32_t* out_probe, uint32_t* out_build,
    uint32_t* out_cont_probe, uint32_t* out_cont_next,
    size_t* out_cont_count) const noexcept {
  if (count == 0) {
    if (out_cont_count != nullptr) *out_cont_count = 0;
    return 0;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr && kernel_ == Kernel::kTupleU128) {
    pin_->RecordExecution(count);
    uint64_t ccnt = 0;
    const HtTupleU128Desc desc{.mode = static_cast<uint64_t>(mode),
                               .heads = heads,
                               .next = next,
                               .salt = salt,
                               .build_ptrs = build_ptrs,
                               .mask = mask,
                               .off0 = off0,
                               .off1 = off1,
                               .col0 = col0,
                               .null0 = null0,
                               .col1 = col1,
                               .null1 = null1,
                               .sel = sel,
                               .begin = begin,
                               .end = begin + count,
                               .out_probe = out_probe,
                               .out_build = out_build,
                               .out_cont_probe = out_cont_probe,
                               .out_cont_next = out_cont_next,
                               .out_cont_count = &ccnt};
    const size_t n =
        static_cast<size_t>(CallJit(reinterpret_cast<DescRetFn>(fn_), &desc));
    if (out_cont_count != nullptr) *out_cont_count = static_cast<size_t>(ccnt);
    return n;
  }
#endif
  constexpr uint32_t kNil32 = std::numeric_limits<uint32_t>::max();
  auto bit = [](const uint64_t* bm, size_t i) noexcept {
    return bm != nullptr && ((bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL;
  };
  size_t out_n = 0;
  size_t cont_n = 0;
  for (size_t r = begin; r < begin + count; ++r) {
    const uint32_t pr = sel != nullptr ? sel[r] : static_cast<uint32_t>(r);
    const bool is_null = (sel != nullptr && pr == kNullRowIndex) ||
                         bit(null0, pr) || bit(null1, pr);
    uint32_t match = kNil32;
    if (!is_null) {
      const uint64_t k0 = static_cast<uint64_t>(col0[pr]);
      const uint64_t k1 = static_cast<uint64_t>(col1[pr]);
      const uint64_t h = HashCombine64(HashInt64(static_cast<int64_t>(k0)),
                                       HashInt64(static_cast<int64_t>(k1)));
      const uint16_t ws = HashSpec::Salt16(h);
      for (uint32_t e = heads[h & mask]; e != kNil32; e = next[e]) {
        if (salt[e] != ws) continue;
        uint64_t b0 = 0;
        uint64_t b1 = 0;
        std::memcpy(&b0, build_ptrs[e] + off0, sizeof(b0));
        std::memcpy(&b1, build_ptrs[e] + off1, sizeof(b1));
        if (((k0 ^ b0) | (k1 ^ b1)) == 0ULL) {
          match = e;
          break;
        }
      }
    }
    EmitCompositeMatch(mode, static_cast<uint32_t>(r), is_null, match, next,
                       out_probe, out_build, out_cont_probe, out_cont_next,
                       out_n, cont_n);
  }
  if (out_cont_count != nullptr) *out_cont_count = cont_n;
  return out_n;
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
    if (out_cont_count != nullptr) *out_cont_count = 0;
    return 0;
  }
  std::array<uint64_t, kMaxCompositeKeys> scratch{};
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr && kernel_ == Kernel::kTupleMultiInt64) {
    pin_->RecordExecution(count);
    uint64_t ccnt = 0;
    const HtTupleMultiInt64Desc desc{.mode = static_cast<uint64_t>(mode),
                                     .heads = heads,
                                     .next = next,
                                     .salt = salt,
                                     .build_ptrs = build_ptrs,
                                     .mask = mask,
                                     .num_keys = num_keys,
                                     .build_offsets = build_offsets,
                                     .cols = cols,
                                     .nulls = nulls,
                                     .sel = sel,
                                     .begin = begin,
                                     .end = begin + count,
                                     .scratch = scratch.data(),
                                     .out_probe = out_probe,
                                     .out_build = out_build,
                                     .out_cont_probe = out_cont_probe,
                                     .out_cont_next = out_cont_next,
                                     .out_cont_count = &ccnt};
    const size_t n =
        static_cast<size_t>(CallJit(reinterpret_cast<DescRetFn>(fn_), &desc));
    if (out_cont_count != nullptr) *out_cont_count = static_cast<size_t>(ccnt);
    return n;
  }
#endif
  constexpr uint32_t kNil32 = std::numeric_limits<uint32_t>::max();
  size_t out_n = 0;
  size_t cont_n = 0;
  for (size_t r = begin; r < begin + count; ++r) {
    const uint32_t pr = sel != nullptr ? sel[r] : static_cast<uint32_t>(r);
    bool is_null = sel != nullptr && pr == kNullRowIndex;
    uint64_t h = 0;
    if (!is_null) {
      for (uint32_t k = 0; k < num_keys; ++k) {
        const uint64_t* bm = nulls != nullptr ? nulls[k] : nullptr;
        if (bm != nullptr && ((bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL) {
          is_null = true;
          break;
        }
        const int64_t v = cols[k][pr];
        scratch[k] = static_cast<uint64_t>(v);
        const uint64_t hk = HashInt64(v);
        h = k == 0 ? hk : HashCombine64(h, hk);
      }
    }
    uint32_t match = kNil32;
    if (!is_null) {
      const uint16_t ws = HashSpec::Salt16(h);
      for (uint32_t e = heads[h & mask]; e != kNil32; e = next[e]) {
        if (salt[e] != ws) continue;
        bool eq = true;
        for (uint32_t k = 0; k < num_keys; ++k) {
          uint64_t bv = 0;
          std::memcpy(&bv, build_ptrs[e] + build_offsets[k], sizeof(bv));
          if (bv != scratch[k]) {
            eq = false;
            break;
          }
        }
        if (eq) {
          match = e;
          break;
        }
      }
    }
    EmitCompositeMatch(mode, static_cast<uint32_t>(r), is_null, match, next,
                       out_probe, out_build, out_cont_probe, out_cont_next,
                       out_n, cont_n);
  }
  if (out_cont_count != nullptr) *out_cont_count = cont_n;
  return out_n;
}

size_t JitHtProbeStage::ProbeTupleComposite(
    CompositeMode mode, const uint32_t* heads, const uint32_t* next,
    const uint16_t* salt, const uint8_t* const* build_ptrs, size_t mask,
    const CompositeKeyCol* key_cols, uint32_t num_keys, const uint32_t* sel,
    size_t begin, size_t count, uint32_t* out_probe, uint32_t* out_build,
    uint32_t* out_cont_probe, uint32_t* out_cont_next,
    size_t* out_cont_count) const noexcept {
  if (count == 0 || num_keys == 0 || num_keys > kMaxCompositeKeys) {
    if (out_cont_count != nullptr) *out_cont_count = 0;
    return 0;
  }
  for (uint32_t k = 0; k < num_keys; ++k) {
    const uint8_t cb = key_cols[k].code_bytes;
    if (cb != 1 && cb != 2 && cb != 4 && cb != 8) return SIZE_MAX;
  }
  std::array<uint64_t, kMaxCompositeKeys> scratch{};
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr && kernel_ == Kernel::kTupleComposite) {
    pin_->RecordExecution(count);
    uint64_t ccnt = 0;
    const HtTupleCompositeDesc desc{.mode = static_cast<uint64_t>(mode),
                                    .heads = heads,
                                    .next = next,
                                    .salt = salt,
                                    .build_ptrs = build_ptrs,
                                    .mask = mask,
                                    .num_keys = num_keys,
                                    .key_cols = key_cols,
                                    .sel = sel,
                                    .begin = begin,
                                    .end = begin + count,
                                    .scratch = scratch.data(),
                                    .out_probe = out_probe,
                                    .out_build = out_build,
                                    .out_cont_probe = out_cont_probe,
                                    .out_cont_next = out_cont_next,
                                    .out_cont_count = &ccnt};
    const size_t n =
        static_cast<size_t>(CallJit(reinterpret_cast<DescRetFn>(fn_), &desc));
    if (out_cont_count != nullptr) *out_cont_count = static_cast<size_t>(ccnt);
    return n;
  }
#endif
  constexpr uint32_t kNil32 = std::numeric_limits<uint32_t>::max();
  size_t out_n = 0;
  size_t cont_n = 0;
  for (size_t r = begin; r < begin + count; ++r) {
    const uint32_t pr = sel != nullptr ? sel[r] : static_cast<uint32_t>(r);
    bool is_null = sel != nullptr && pr == kNullRowIndex;
    bool is_miss = false;
    uint64_t h = 0;
    if (!is_null) {
      for (uint32_t k = 0; k < num_keys; ++k) {
        const CompositeKeyCol& c = key_cols[k];
        if (c.null_bm != nullptr &&
            ((c.null_bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL) {
          is_null = true;
          break;
        }
        uint64_t ev = 0;
        uint64_t eh = 0;
        if (c.code_bytes == 8) {
          const int64_t v = static_cast<const int64_t*>(c.data)[pr];
          ev = static_cast<uint64_t>(v);
          eh = is_miss ? 0ULL : HashInt64(v);
        } else {
          const uint32_t raw =
              c.code_bytes == 1
                  ? static_cast<const uint8_t*>(c.data)[pr]
                  : (c.code_bytes == 2
                         ? static_cast<uint32_t>(
                               static_cast<const uint16_t*>(c.data)[pr])
                         : static_cast<const uint32_t*>(c.data)[pr]);
          if (raw >= c.dict_size) return SIZE_MAX;
          const uint32_t bcode = c.remap != nullptr ? c.remap[raw] : raw;
          if (is_miss || bcode == kNil32) {
            is_miss = true;
            ev = kNil32;
            eh = 0;
          } else {
            ev = bcode;
            eh = c.dict_hashes[bcode];
          }
        }
        scratch[k] = ev;
        h = k == 0 ? eh : HashCombine64(h, eh);
      }
    }
    uint32_t match = kNil32;
    if (!is_null && !is_miss) {
      const uint16_t ws = HashSpec::Salt16(h);
      for (uint32_t e = heads[h & mask]; e != kNil32; e = next[e]) {
        if (salt[e] != ws) continue;
        bool eq = true;
        for (uint32_t k = 0; k < num_keys; ++k) {
          const CompositeKeyCol& c = key_cols[k];
          uint64_t bv = 0;
          if (c.code_bytes == 8) {
            std::memcpy(&bv, build_ptrs[e] + c.build_offset, sizeof(bv));
          } else {
            bv = c.build_codes[e];
          }
          if (bv != scratch[k]) {
            eq = false;
            break;
          }
        }
        if (eq) {
          match = e;
          break;
        }
      }
    }
    EmitCompositeMatch(mode, static_cast<uint32_t>(r), is_null, match, next,
                       out_probe, out_build, out_cont_probe, out_cont_next,
                       out_n, cont_n);
  }
  if (out_cont_count != nullptr) *out_cont_count = cont_n;
  return out_n;
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
