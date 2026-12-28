/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/jit_internal.hpp"
#include "expression/lamb_ssa.hpp"
#include "expression/lamb_ssa_codegen.hpp"

#ifdef __clang__
#pragma clang diagnostic push
#if __has_warning("-Wanalyzer-security.ArrayBound")
#pragma clang diagnostic ignored "-Wanalyzer-security.ArrayBound"
#endif
#endif

namespace tinylamb {
using namespace jit_detail;

namespace {

constexpr size_t kProbeMicroBufRows = 256U;

// 1-GPR descriptors shared between the LambSSA probe/build emitters and
// `JitHtProbeStage` (zero stack args -> low rsp, caller-provided L1 scratch
// -> zero JIT allocas).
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
  uint64_t* mbuf{nullptr};  // Caller-provided 256-entry L1 hash micro-buffer.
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
  uint64_t* mbuf{nullptr};      // Caller-provided 16-word L1 AMAC ring buffer.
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
static_assert(offsetof(FlatAoS16Slot, key) == 0 &&
              offsetof(FlatAoS16Slot, head) == 8 &&
              sizeof(FlatAoS16Slot) == 16);
static_assert(offsetof(LowProbe::Entry, row) == 0 &&
              offsetof(LowProbe::Entry, next) == 8 &&
              sizeof(LowProbe::Entry) == 16);

#ifdef TINYLAMB_HAS_LLVM

// ---------------------------------------------------------------------------
// Unified LambSSA Builders for Hash Join Probe & Build Kernels
// (A3-3 L1 Micro-Buffer Decoupled SIMD Hash + A5-1 AMAC + A5-2 Key Unrolling)
// ---------------------------------------------------------------------------

// Builds `StageProgram::BuildHtProbe(layout, out)` as a `LambSsaProgram`.
std::optional<LambSsaProgram> BuildHtProbeSsa(const StageProgram& stage,
                                              string_view fn_name,
                                              uint8_t simd_w) {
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
    return std::nullopt;
  }
  const auto layout = static_cast<Layout>(probe_op->aux);
  const auto out = static_cast<Out>(store_op->aux);
  if (!stage.Valid() || !(stage == StageProgram::BuildHtProbe(layout, out))) {
    return std::nullopt;
  }

  const bool flat = layout == Layout::kFlatAoS16;
  const bool direct = layout == Layout::kDirectArray;
  const bool bitset = layout == Layout::kBitset;
  const bool singleton = layout == Layout::kSingleton;
  const bool swiss = layout == Layout::kSwiss16;
  const bool star = out == Out::kStarStep;
  switch (layout) {
    case Layout::kFlatAoS16:
      break;
    case Layout::kDirectArray:
      if (!star && out != Out::kFirstHitExpand) return std::nullopt;
      break;
    case Layout::kBitset:
    case Layout::kSingleton:
      if (!star && out != Out::kPairs) return std::nullopt;
      break;
    case Layout::kSwiss16:
      if (out != Out::kHeads) return std::nullopt;
      break;
  }

  const bool first_hit = out == Out::kFirstHitExpand;
  const bool fused_direct = direct && !star && first_hit;
  constexpr int64_t kEmpty = static_cast<int64_t>(FlatAoS16Slot::kEmpty);

  LambSsaBuilder b(std::string(fn_name), SsaType::I64(), "tinylamb.ht_probe");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t a_table = b.AddAliasDomain("table", /*readonly=*/true);
  const uint8_t a_swiss = b.AddAliasDomain("swiss_slots", /*readonly=*/true);
  const uint8_t a_entries = b.AddAliasDomain("entries", /*readonly=*/true);
  const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t a_op = b.AddAliasDomain("out_probe", /*readonly=*/false);
  const uint8_t a_ob = b.AddAliasDomain("out_build", /*readonly=*/false);
  const uint8_t a_oh = b.AddAliasDomain("out_heads", /*readonly=*/false);
  const uint8_t a_mbuf = b.AddAliasDomain("mbuf", /*readonly=*/false);
  const uint8_t a_ocp = b.AddAliasDomain("out_cont_probe", /*readonly=*/false);
  const uint8_t a_ocn = b.AddAliasDomain("out_cont_next", /*readonly=*/false);
  const uint8_t a_occ = b.AddAliasDomain("out_cont_count", /*readonly=*/false);

  const SsaValueId desc = b.AddParam(SsaParam{
      .name = "desc",
      .type = SsaType::Ptr(a_desc),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(offsetof(Desc, out_probe)),
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });

  auto load_u64 = [&](uint32_t off) {
    return b.DescLoad(desc, off, SsaType::I64());
  };
  auto load_ptr = [&](uint32_t off, uint8_t alias) {
    return b.DescLoad(desc, off, SsaType::Ptr(alias));
  };

  const SsaValueId table = (star && bitset)
                               ? kInvalidSsaValue
                               : load_ptr(offsetof(Desc, table), a_table);
  const SsaValueId p0 = load_u64(offsetof(Desc, param0));
  const SsaValueId p1 = (direct || bitset || singleton)
                            ? load_u64(offsetof(Desc, param1))
                            : kInvalidSsaValue;
  const SsaValueId keys = load_ptr(offsetof(Desc, keys), a_in);
  const SsaValueId begin = load_u64(offsetof(Desc, begin));
  const SsaValueId end = load_u64(offsetof(Desc, end));
  const bool can_invert = star || bitset;
  const SsaValueId c_zero = b.ConstI64(0);
  const SsaValueId c_one = b.ConstI64(1);
  const SsaValueId c_empty = b.ConstI64(kEmpty);
  const SsaValueId invert =
      can_invert ? b.ICmp(SsaCmpPred::kNe,
                          load_u64(offsetof(Desc, invert_anti)), c_zero)
                 : b.ConstBool(false);
  const SsaValueId swiss_mask =
      swiss ? b.And(p0, b.ConstI64(~int64_t{15})) : kInvalidSsaValue;

  // Reads `(is_null, key)` for lane `p` (cold star pointers loaded on demand).
  auto emit_key_at = [&](SsaValueId p) -> std::pair<SsaValueId, SsaValueId> {
    if (!star) {
      return {b.ConstBool(false), b.LoadAt(keys, p, SsaType::I64(), 8)};
    }
    const SsaValueId active_in = load_ptr(offsetof(Desc, active_in), a_in);
    auto ih_act = b.BeginIf("htp.act", b.IsNullPtr(active_in),
                            std::array{SsaType::I64()});
    b.BeginElse(ih_act, std::array{p});
    const SsaValueId act16 = b.LoadAt(active_in, p, SsaType::U16(), 2);
    const auto logical =
        b.EndIf(ih_act, std::array{b.ZExt(act16, SsaType::I64())});

    const SsaValueId row_map = load_ptr(offsetof(Desc, key_row_map), a_in);
    const SsaValueId has_map = b.IsNotNullPtr(row_map);
    // Compare `r32 == UINT32_MAX` in 32-bit so x86-64 uses `cmp r32, -1`
    // (imm8) instead of burning a GPR on 64-bit `0x00000000FFFFFFFF`, and
    // avoid a second `has_map` branch for `is_nr`.
    auto ih_map = b.BeginIf("htp.map", has_map,
                            std::array{SsaType::I64(), SsaType::Bool()});
    const SsaValueId r32 = b.LoadAt(row_map, logical[0], SsaType::U32(), 4);
    const SsaValueId r32_null =
        b.ICmp(SsaCmpPred::kEq, r32,
               b.ConstI(SsaType::U32(), static_cast<int64_t>(kNullRowIndex)));
    b.BeginElse(ih_map, std::array{b.ZExt(r32, SsaType::I64()), r32_null});
    const auto mapped =
        b.EndIf(ih_map, std::array{logical[0], b.ConstBool(false)});
    const SsaValueId row = mapped[0];
    const SsaValueId is_nr = mapped[1];

    auto ih_nr = b.BeginIf("htp.nr", is_nr, std::array{SsaType::Bool()});
    b.BeginElse(ih_nr, std::array{b.ConstBool(true)});
    const SsaValueId key_nulls = load_ptr(offsetof(Desc, key_nulls), a_in);
    const SsaValueId kbit = b.LoadBit(key_nulls, row, 1, /*maybe_absent=*/true);
    const auto is_null = b.EndIf(ih_nr, std::array{kbit});

    auto ih_k = b.BeginIf("htp.k", is_null[0], std::array{SsaType::I64()});
    b.BeginElse(ih_k, std::array{c_zero});
    const SsaValueId kv = b.LoadAt(keys, row, SsaType::I64(), 8);
    const auto key = b.EndIf(ih_k, std::array{kv});
    return {is_null[0], key[0]};
  };

  // Probes table for `(key, precomputed_bucket_or_hash)` -> `head` (`kEmpty` on
  // miss).
  auto emit_lookup_flat = [&](SsaValueId key,
                              SsaValueId start_bucket) -> SsaValueId {
    auto wl = b.BeginWhile("fp", std::array{start_bucket, c_empty});
    const SsaValueId pos = wl.carried[0];
    const SsaValueId slot_p = b.Gep(table, pos, 16);
    const SsaValueId head_p = b.Gep(slot_p, b.ConstI64(8), 1);
    const SsaValueId head = b.Load(head_p, SsaType::I64(), 8);
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, head, c_empty), std::array{pos, c_empty});
    const SsaValueId skey = b.Load(slot_p, SsaType::I64(), 16);
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, skey, key), std::array{pos, head});
    const SsaValueId next_pos =
        b.And(b.Add(pos, c_one, SsaCheckMode::kNuw), p0);
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, next_pos, start_bucket),
              std::array{next_pos, c_empty});
    const auto out_w = b.EndLoop(wl, std::array{next_pos, c_empty});
    return out_w[1];
  };

  auto emit_lookup_direct = [&](SsaValueId key) -> SsaValueId {
    const SsaValueId slot = b.Sub(key, p0);
    const SsaValueId ok = b.ICmp(SsaCmpPred::kULe, slot, p1);
    auto ih = b.BeginIf("da.rng", ok, std::array{SsaType::I64()},
                        SsaBranchHint::kLikely);
    const SsaValueId h32 = b.LoadAt(table, slot, SsaType::U32(), 4);
    const SsaValueId is_nil =
        b.ICmp(SsaCmpPred::kEq, h32, b.ConstI(SsaType::U32(), -1));
    const SsaValueId h64 =
        b.Select(is_nil, c_empty, b.ZExt(h32, SsaType::I64()));
    b.BeginElse(ih, std::array{h64});
    return b.EndIf(ih, std::array{c_empty})[0];
  };

  auto emit_lookup_bitset = [&](SsaValueId key) -> SsaValueId {
    const SsaValueId slot = b.Sub(key, p0);
    const SsaValueId ok = b.ICmp(SsaCmpPred::kULe, slot, p1);
    auto ih = b.BeginIf("bs.rng", ok, std::array{SsaType::I64()});
    const SsaValueId bs_tbl =
        table != kInvalidSsaValue
            ? table
            : b.DescLoad(desc, offsetof(Desc, table), SsaType::Ptr(a_table),
                         /*is_volatile=*/true);
    const SsaValueId word =
        b.LoadAt(bs_tbl, b.LShr(slot, b.ConstI64(6)), SsaType::I64(), 8);
    const SsaValueId bit =
        b.And(b.LShr(word, b.And(slot, b.ConstI64(63))), c_one);
    const SsaValueId res =
        b.Select(b.ICmp(SsaCmpPred::kNe, bit, c_zero), c_zero, c_empty);
    b.BeginElse(ih, std::array{res});
    return b.EndIf(ih, std::array{c_empty})[0];
  };

  auto emit_lookup_singleton = [&](SsaValueId key) -> SsaValueId {
    return b.Select(b.ICmp(SsaCmpPred::kEq, key, p0), p1, c_empty);
  };

  auto emit_lookup_swiss = [&](SsaValueId key, SsaValueId hash) -> SsaValueId {
    const SsaValueId tag8 =
        b.Trunc(b.And(b.LShr(hash, b.ConstI64(HashSpec::kSaltShift)),
                      b.ConstI64(HashSpec::kTag7Mask)),
                SsaType::U8());
    const SsaValueId tag16 = b.Splat(tag8, 16);
    const SsaValueId emp16 =
        b.ConstI(SsaType::U8(16), static_cast<int64_t>(SwissGroup16::kEmpty));
    const SsaValueId start = b.And(hash, swiss_mask);

    auto wl = b.BeginWhile("sw.g", std::array{start, c_empty});
    const SsaValueId grp = wl.carried[0];
    const SsaValueId ctrl = b.LoadAt(table, grp, SsaType::U8(16), 1);
    const SsaValueId tags_m =
        b.ZExt(b.SwissTagMatch16(ctrl, tag16), SsaType::I64());

    auto ml = b.BeginWhile("sw.m", std::array{tags_m, c_empty});
    const SsaValueId left = ml.carried[0];
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, left, c_zero), std::array{left, c_empty});
    const SsaValueId slot = b.Add(grp, b.Cttz(left, true), SsaCheckMode::kNuw);
    const SsaValueId sptr =
        b.Gep(load_ptr(offsetof(Desc, swiss_slots), a_swiss), slot, 16);
    const SsaValueId skey = b.Load(sptr, SsaType::I64(), 16);
    auto ih_hit = b.BeginIf("sw.ok", b.ICmp(SsaCmpPred::kEq, skey, key));
    const SsaValueId hval =
        b.Load(b.Gep(sptr, b.ConstI64(8), 1), SsaType::I64(), 8);
    b.BreakIf(b.ConstBool(true), std::array{left, hval});
    b.EndIf(ih_hit);
    const auto m_out = b.EndLoop(ml, std::array{b.Blsr(left), c_empty});

    b.BreakIf(b.ICmp(SsaCmpPred::kNe, m_out[1], c_empty),
              std::array{grp, m_out[1]});
    const SsaValueId has_empty =
        b.ReduceOr(b.ICmp(SsaCmpPred::kEq, ctrl, emp16));
    b.BreakIf(has_empty, std::array{grp, c_empty});
    const SsaValueId wrapped =
        b.And(b.Add(grp, b.ConstI64(16), SsaCheckMode::kNuw), p0);
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, wrapped, start),
              std::array{wrapped, c_empty});
    return b.EndLoop(wl, std::array{wrapped, c_empty})[1];
  };

  // Appends surviving `(lane, head)` or fused direct-array entry. Output
  // pointers live beyond `deref_bytes` so cold writes read `%rdi` directly
  // without spilling GPRs across the probe loop.
  auto emit_store_hit = [&](SsaValueId lane, SsaValueId head,
                            SsaValueId n_cur) -> SsaValueId {
    if (out == Out::kHeads) {
      b.StoreAt(load_ptr(offsetof(Desc, out_heads), a_oh), lane, head, 8);
      return n_cur;
    }
    if (fused_direct) {
      const SsaValueId is_hit = b.ICmp(SsaCmpPred::kNe, head, c_empty);
      auto ih = b.BeginIf("da.hit", is_hit, std::array{SsaType::I64()});
      const SsaValueId pr32 = b.Trunc(lane, SsaType::U32());
      b.StoreAt(load_ptr(offsetof(Desc, out_probe), a_op), n_cur, pr32, 4);
      const SsaValueId entries_p = load_ptr(offsetof(Desc, entries), a_entries);
      const SsaValueId ob_p = load_ptr(offsetof(Desc, out_build), a_ob);
      auto ih_ent = b.BeginIf("da.ent", b.IsNotNullPtr(entries_p));
      const SsaValueId ent_p = b.Gep(entries_p, head, 16);
      const SsaValueId brow =
          b.Trunc(b.Load(ent_p, SsaType::I64(), 16), SsaType::U32());
      b.StoreAt(ob_p, n_cur, brow, 4);
      const SsaValueId bnext =
          b.Load(b.Gep(ent_p, b.ConstI64(8), 1), SsaType::I64(), 8);
      auto ih_cont =
          b.BeginIf("da.cont", b.ICmp(SsaCmpPred::kNe, bnext, c_empty), {},
                    SsaBranchHint::kUnlikely);
      const SsaValueId occ = load_ptr(offsetof(Desc, out_cont_count), a_occ);
      const SsaValueId cc = b.Load(occ, SsaType::I64(), 8);
      b.Store(occ, b.Add(cc, c_one, SsaCheckMode::kNuw), 8);
      b.StoreAt(load_ptr(offsetof(Desc, out_cont_probe), a_ocp), cc, pr32, 4);
      b.StoreAt(load_ptr(offsetof(Desc, out_cont_next), a_ocn), cc, bnext, 8);
      b.EndIf(ih_cont);
      b.BeginElse(ih_ent);
      b.StoreAt(ob_p, n_cur, b.Trunc(head, SsaType::U32()), 4);
      b.EndIf(ih_ent);
      const SsaValueId next_n = b.Add(n_cur, c_one, SsaCheckMode::kNuw);
      b.BeginElse(ih, std::array{next_n});
      return b.EndIf(ih, std::array{n_cur})[0];
    }
    const SsaValueId hit = b.ICmp(SsaCmpPred::kNe, head, c_empty);
    const SsaValueId keep = b.ICmp(SsaCmpPred::kNe, hit, invert);
    auto ih = b.BeginIf("htp.ap", keep, std::array{SsaType::I64()});
    const SsaValueId op_p = load_ptr(offsetof(Desc, out_probe), a_op);
    if (star) {
      b.StoreAt(op_p, n_cur, b.Trunc(lane, SsaType::U16()), 2);
    } else {
      b.StoreAt(op_p, n_cur, b.Trunc(lane, SsaType::U32()), 4);
    }
    if (!bitset) {
      const SsaValueId ob_p = load_ptr(offsetof(Desc, out_build), a_ob);
      if (star) {
        auto ih_b = b.BeginIf("htp.apb", b.IsNotNullPtr(ob_p));
        b.StoreAt(ob_p, n_cur, b.Trunc(head, SsaType::U32()), 4);
        b.EndIf(ih_b);
      } else {
        b.StoreAt(ob_p, n_cur, b.Trunc(head, SsaType::U32()), 4);
      }
    }
    const SsaValueId next_n = b.Add(n_cur, c_one, SsaCheckMode::kNuw);
    b.BeginElse(ih, std::array{next_n});
    return b.EndIf(ih, std::array{n_cur})[0];
  };

  // Main dispatch guarded by `begin < end`.
  auto ih_go = b.BeginIf("htp.body", b.ICmp(SsaCmpPred::kULt, begin, end),
                         std::array{SsaType::I64()}, SsaBranchHint::kLikely);
  SsaValueId body_n = c_zero;

  if (singleton && !star) {
    // Explicit <W x i64> SIMD equality + kCompressStore + scalar tail.
    const SsaValueId op_s = load_ptr(offsetof(Desc, out_probe), a_op);
    const SsaValueId ob_s = load_ptr(offsetof(Desc, out_build), a_ob);
    SsaValueId from = begin;
    SsaValueId n_acc = c_zero;
    if (simd_w >= 2U) {
      const SsaValueId vec_len = b.And(
          b.Sub(end, begin), b.ConstI64(~static_cast<int64_t>(simd_w - 1U)));
      from = b.Add(begin, vec_len, SsaCheckMode::kNuw);
      const SsaValueId key_v = b.Splat(p0, simd_w);
      const SsaValueId row_v = b.Splat(b.Trunc(p1, SsaType::U32()), simd_w);
      auto vl = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.v", begin, from,
                            std::array{n_acc}, simd_w, 0, 0, true, true);
      const SsaValueId kv = b.LoadAt(keys, vl.iv, SsaType::I64(simd_w), 8);
      const SsaValueId eq = b.ICmp(SsaCmpPred::kEq, kv, key_v);
      (void)b.CompressStore(ob_s, vl.carried[0], row_v, eq);
      const SsaValueId next_c = b.CompressStore(
          op_s, vl.carried[0], b.Iota(vl.iv, SsaType::U32(simd_w)), eq);
      n_acc = b.EndLoop(vl, std::array{next_c})[0];
    }
    auto tl = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.t", from, end,
                          std::array{n_acc}, 1, 0, 0, true, true);
    const SsaValueId kv = b.LoadAt(keys, tl.iv, SsaType::I64(), 8);
    const SsaValueId nn =
        emit_store_hit(tl.iv, emit_lookup_singleton(kv), tl.carried[0]);
    body_n = b.EndLoop(tl, std::array{nn})[0];
  } else if (!star && (flat || swiss)) {
    // A3-3: Single L1 tile (`end - begin <= kProbeMicroBufRows`, outer tile
    // loop in C++ caller so Pass A's SIMD hash live ranges do not overlap
    // Pass B's probe pointers across a loop backedge -> near-zero %rsp spills).
    const SsaValueId mbuf = load_ptr(offsetof(Desc, mbuf), a_mbuf);

    // Phase A: Explicit <W x i64> SIMD HashInt64 into L1 `mbuf[0..tile_len)`.
    SsaValueId tail_beg = begin;
    if (simd_w >= 2U) {
      const SsaValueId vlen = b.And(
          b.Sub(end, begin), b.ConstI64(~static_cast<int64_t>(simd_w - 1U)));
      tail_beg = b.Add(begin, vlen, SsaCheckMode::kNuw);
      const SsaValueId mask_v = flat ? b.Splat(p0, simd_w) : kInvalidSsaValue;
      auto hv = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.hv", begin, tail_beg,
                            {}, simd_w, 0, 0, true, true);
      const SsaValueId kv = b.LoadAt(keys, hv.iv, SsaType::I64(simd_w), 8);
      SsaValueId h = b.HashInt64(kv);
      if (flat) h = b.And(h, mask_v);
      b.StoreAt(mbuf, b.Sub(hv.iv, begin), h, 8);
      (void)b.EndLoop(hv, {});
    }
    auto ht = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.ht", tail_beg, end, {},
                          1, 0, 0, true, true);
    const SsaValueId ks = b.LoadAt(keys, ht.iv, SsaType::I64(), 8);
    SsaValueId hs = b.HashInt64(ks);
    if (flat) hs = b.And(hs, p0);
    b.StoreAt(mbuf, b.Sub(ht.iv, begin), hs, 8);
    (void)b.EndLoop(ht, {});

    // Phase B: L1-resident tight loop vs L2/L3 lookahead prefetch loop.
    const SsaValueId is_l1 = b.ICmp(
        SsaCmpPred::kULt, p0, b.ConstI64(JitHtProbeStage::kPrefetchMinMask));
    auto emit_probe_phase = [&](bool do_pf, const char* tag) -> SsaValueId {
      auto sl = b.BeginLoop(SsaRegionKind::kLoopVec, tag, begin, end,
                            std::array{c_zero}, 1, 0, 0, true, true);
      const SsaValueId idx = b.Sub(sl.iv, begin);
      if (do_pf) {
        const SsaValueId ahead =
            b.Add(sl.iv, b.ConstI64(JitHtProbeStage::kPrefetchRows));
        const SsaValueId pf_r =
            b.Select(b.ICmp(SsaCmpPred::kULt, ahead, end), ahead, sl.iv);
        const SsaValueId pf_h =
            b.LoadAt(mbuf, b.Sub(pf_r, begin), SsaType::I64(), 8);
        const SsaValueId pf_ptr =
            flat ? b.Gep(table, pf_h, 16)
                 : b.Gep(table, b.And(pf_h, swiss_mask), 1);
        b.Prefetch(pf_ptr, /*for_write=*/false, /*locality=*/1);
      }
      const SsaValueId h = b.LoadAt(mbuf, idx, SsaType::I64(), 8);
      const SsaValueId k = b.LoadAt(keys, sl.iv, SsaType::I64(), 8);
      const SsaValueId head =
          flat ? emit_lookup_flat(k, h) : emit_lookup_swiss(k, h);
      const SsaValueId nn = emit_store_hit(sl.iv, head, sl.carried[0]);
      return b.EndLoop(sl, std::array{nn})[0];
    };
    auto ih_sz = b.BeginIf("htp.l1", is_l1, std::array{SsaType::I64()});
    const SsaValueId s_n = emit_probe_phase(false, "htp.s");
    b.BeginElse(ih_sz, std::array{s_n});
    const SsaValueId p_n = emit_probe_phase(true, "htp.p");
    body_n = b.EndIf(ih_sz, std::array{p_n})[0];
  } else if (direct && !star) {
    // Fused direct-array probe: L1 direct vs L2/L3 single-loop prefetch.
    const SsaValueId is_l1 = b.ICmp(SsaCmpPred::kULt, p1, b.ConstI64(16383));
    auto emit_da = [&](bool do_pf, const char* tag) -> SsaValueId {
      auto sl = b.BeginLoop(SsaRegionKind::kLoopVec, tag, begin, end,
                            std::array{c_zero}, 1, 0, 0, true, true);
      if (do_pf) {
        const SsaValueId ahead =
            b.Add(sl.iv, b.ConstI64(JitHtProbeStage::kPrefetchRows));
        const SsaValueId pf_r =
            b.Select(b.ICmp(SsaCmpPred::kULt, ahead, end), ahead, sl.iv);
        const SsaValueId pk = b.LoadAt(keys, pf_r, SsaType::I64(), 8);
        const SsaValueId pslot = b.Sub(pk, p0);
        const SsaValueId pok = b.ICmp(SsaCmpPred::kULe, pslot, p1);
        b.Prefetch(b.Gep(table, b.Select(pok, pslot, c_zero), 4), false, 1);
      }
      const SsaValueId k = b.LoadAt(keys, sl.iv, SsaType::I64(), 8);
      const SsaValueId nn =
          emit_store_hit(sl.iv, emit_lookup_direct(k), sl.carried[0]);
      return b.EndLoop(sl, std::array{nn})[0];
    };
    auto ih_sz = b.BeginIf("da.l1", is_l1, std::array{SsaType::I64()});
    const SsaValueId s_n = emit_da(false, "da.s");
    b.BeginElse(ih_sz, std::array{s_n});
    const SsaValueId p_n = emit_da(true, "da.p");
    body_n = b.EndIf(ih_sz, std::array{p_n})[0];
  } else {
    // Bitset (non-star) and all 4 StarStep layouts.
    auto emit_star_or_bitset = [&](bool do_pf, const char* tag) -> SsaValueId {
      auto run_one = [&](SsaValueId p, SsaValueId n_cur) -> SsaValueId {
        if (do_pf) {
          const SsaValueId q =
              b.Add(p, b.ConstI64(JitHtProbeStage::kPrefetchRows));
          const SsaValueId lane_pf =
              b.Select(b.ICmp(SsaCmpPred::kULt, q, end), q, p);
          const auto [pnull, pkey] = emit_key_at(lane_pf);
          if (direct) {
            const SsaValueId slot = b.Sub(pkey, p0);
            const SsaValueId ok =
                b.And(b.Not(pnull), b.ICmp(SsaCmpPred::kULe, slot, p1));
            b.Prefetch(b.Gep(table, b.Select(ok, slot, c_zero), 4), false, 1);
          } else if (flat) {
            const SsaValueId bkt = b.And(b.HashInt64(pkey), p0);
            b.Prefetch(b.Gep(table, bkt, 16), false, 1);
          }
        }
        const auto [is_null, key] = emit_key_at(p);
        auto do_lookup = [&]() -> SsaValueId {
          if (flat) return emit_lookup_flat(key, b.And(b.HashInt64(key), p0));
          if (direct) return emit_lookup_direct(key);
          if (bitset) return emit_lookup_bitset(key);
          return emit_lookup_singleton(key);
        };
        SsaValueId head = c_empty;
        if (star) {
          auto ih_n = b.BeginIf("htp.n", is_null, std::array{SsaType::I64()});
          b.BeginElse(ih_n, std::array{c_empty});
          const SsaValueId h = do_lookup();
          head = b.EndIf(ih_n, std::array{h})[0];
        } else {
          head = do_lookup();
        }
        return emit_store_hit(p, head, n_cur);
      };
      auto lh = b.BeginLoop(SsaRegionKind::kLoopVec, tag, begin, end,
                            std::array{c_zero}, 1, 0, 0, true, true);
      const SsaValueId nn = run_one(lh.iv, lh.carried[0]);
      return b.EndLoop(lh, std::array{nn})[0];
    };

    if (flat || direct) {
      const SsaValueId is_l1 =
          direct ? b.ICmp(SsaCmpPred::kULt, p1, b.ConstI64(16383))
                 : b.ICmp(SsaCmpPred::kULt, p0,
                          b.ConstI64(JitHtProbeStage::kPrefetchMinMask));
      auto ih_sz = b.BeginIf("htp.l1", is_l1, std::array{SsaType::I64()});
      const SsaValueId n_s = emit_star_or_bitset(false, "htp.s");
      b.BeginElse(ih_sz, std::array{n_s});
      const SsaValueId n_p = emit_star_or_bitset(true, "htp.p");
      body_n = b.EndIf(ih_sz, std::array{n_p})[0];
    } else {
      body_n = emit_star_or_bitset(false, "htp.s");
    }
  }

  b.BeginElse(ih_go, std::array{body_n});
  const SsaValueId n_out = b.EndIf(ih_go, std::array{c_zero})[0];

  // Late gather `entries[head]` for FlatAoS16 pairs / first-hit / star-step.
  if (!fused_direct && (first_hit || (flat && out != Out::kHeads))) {
    const SsaValueId entries_g = load_ptr(offsetof(Desc, entries), a_entries);
    const SsaValueId ob_g = load_ptr(offsetof(Desc, out_build), a_ob);
    SsaValueId resolve = b.IsNotNullPtr(entries_g);
    if (star) {
      resolve = b.And(resolve, b.And(b.IsNotNullPtr(ob_g), b.Not(invert)));
    }
    auto ih_g = b.BeginIf(
        "htp.rows", resolve,
        first_hit ? std::span<const SsaType>(std::array{SsaType::I64()})
                  : std::span<const SsaType>{},
        SsaBranchHint::kLikely);
    auto gl = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.g", c_zero, n_out,
                          std::array{c_zero}, 1, 0, 0, true, true);
    const SsaValueId head =
        b.ZExt(b.LoadAt(ob_g, gl.iv, SsaType::U32(), 4), SsaType::I64());
    const SsaValueId ent_p = b.Gep(entries_g, head, 16);
    const SsaValueId row64 = b.Load(ent_p, SsaType::I64(), 16);
    b.StoreAt(ob_g, gl.iv, b.Trunc(row64, SsaType::U32()), 4);
    SsaValueId next_c = gl.carried[0];
    if (first_hit) {
      const SsaValueId next =
          b.Load(b.Gep(ent_p, b.ConstI64(8), 1), SsaType::I64(), 8);
      const SsaValueId has_next = b.ICmp(SsaCmpPred::kNe, next, c_empty);
      auto ih_c = b.BeginIf("htp.cont", has_next, {}, SsaBranchHint::kUnlikely);
      const SsaValueId pr = b.LoadAt(load_ptr(offsetof(Desc, out_probe), a_op),
                                     gl.iv, SsaType::U32(), 4);
      b.StoreAt(load_ptr(offsetof(Desc, out_cont_probe), a_ocp), gl.carried[0],
                pr, 4);
      b.StoreAt(load_ptr(offsetof(Desc, out_cont_next), a_ocn), gl.carried[0],
                next, 8);
      b.EndIf(ih_c);
      next_c = b.Add(gl.carried[0], b.ZExt(has_next, SsaType::I64()),
                     SsaCheckMode::kNuw);
    }
    const auto g_out = b.EndLoop(gl, std::array{next_c});
    if (first_hit) {
      b.BeginElse(ih_g, std::array{g_out[0]});
      const auto conts = b.EndIf(ih_g, std::array{c_zero});
      const SsaValueId occ_g = load_ptr(offsetof(Desc, out_cont_count), a_occ);
      auto ih_w = b.BeginIf("htp.wrc", b.IsNotNullPtr(occ_g));
      b.Store(occ_g, conts[0], 8);
      b.EndIf(ih_w);
    } else {
      b.EndIf(ih_g);
    }
  }

  b.Return(n_out);
  return std::move(b).Finish();
}

// Builds `StageProgram::BuildHtInsertBuild(kFlatAoS16)` using A3-3 L1 256-row
// decoupled micro-buffer tiling: Pass 1 gathers keys + SIMD-hashes buckets into
// caller-provided L1 `mbuf`, Pass 2 prefetches `slots[bkt_ahead]` and inserts.
std::optional<LambSsaProgram> BuildHtInsertBuildSsa(const StageProgram& stage,
                                                    string_view fn_name,
                                                    uint8_t simd_w) {
  using Desc = HtInsertBuildDesc;
  if (!stage.Valid() || !(stage == StageProgram::BuildHtInsertBuild(
                                       StageProgram::HtLayout::kFlatAoS16))) {
    return std::nullopt;
  }
  constexpr int64_t kEmpty = static_cast<int64_t>(FlatAoS16Slot::kEmpty);

  LambSsaBuilder b(std::string(fn_name), SsaType::Void(), "tinylamb.ht_build");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t a_slots = b.AddAliasDomain("slots", /*readonly=*/false);
  const uint8_t a_entries = b.AddAliasDomain("entries", /*readonly=*/false);
  const uint8_t a_fkeys = b.AddAliasDomain("flat_keys", /*readonly=*/true);
  const uint8_t a_mbuf = b.AddAliasDomain("mbuf", /*readonly=*/false);
  const uint8_t a_meta = b.AddAliasDomain("out_meta", /*readonly=*/false);

  const SsaValueId desc = b.AddParam(SsaParam{
      .name = "desc",
      .type = SsaType::Ptr(a_desc),
      .align = alignof(void*),
      .deref_bytes = 0,
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });

  const SsaValueId begin =
      b.DescLoad(desc, offsetof(Desc, begin), SsaType::I64());
  const SsaValueId end = b.DescLoad(desc, offsetof(Desc, end), SsaType::I64());
  const SsaValueId c_zero = b.ConstI64(0);
  const SsaValueId c_one = b.ConstI64(1);
  const SsaValueId c_two = b.ConstI64(2);
  const SsaValueId c_three = b.ConstI64(3);
  const SsaValueId c_empty = b.ConstI64(kEmpty);
  const SsaValueId c_tile = b.ConstI64(kProbeMicroBufRows);
  const SsaValueId mbuf =
      b.DescLoad(desc, offsetof(Desc, mbuf), SsaType::Ptr(a_mbuf));
  const SsaValueId tlen = b.Sub(end, begin);

  // Pass 1a: Gather keys into L1 `mbuf[0..tlen)` (flat_keys dead after loop).
  {
    const SsaValueId entries1 =
        b.DescLoad(desc, offsetof(Desc, entries), SsaType::Ptr(a_entries));
    const SsaValueId fkeys =
        b.DescLoad(desc, offsetof(Desc, flat_keys), SsaType::Ptr(a_fkeys));
    auto gl = b.BeginLoop(SsaRegionKind::kLoopVec, "htb.gk", c_zero, tlen, {},
                          1, 0, 0, true, true);
    const SsaValueId row =
        b.Load(b.Gep(entries1, b.Add(begin, gl.iv, SsaCheckMode::kNuw), 16),
               SsaType::I64(), 16);
    const SsaValueId key = b.LoadAt(fkeys, row, SsaType::I64(), 8);
    b.StoreAt(mbuf, gl.iv, key, 8);
    (void)b.EndLoop(gl, {});
  }

  // Pass 1b: Explicit <W x i64> SIMD `HashInt64(key) & mask` into
  // `mbuf[kProbeMicroBufRows..]`.
  {
    const SsaValueId mask1 =
        b.DescLoad(desc, offsetof(Desc, mask), SsaType::I64());
    SsaValueId tail_beg = c_zero;
    if (simd_w >= 2U) {
      tail_beg = b.And(tlen, b.ConstI64(~static_cast<int64_t>(simd_w - 1U)));
      const SsaValueId mask_v = b.Splat(mask1, simd_w);
      auto hv = b.BeginLoop(SsaRegionKind::kLoopVec, "htb.hv", c_zero, tail_beg,
                            {}, simd_w, 0, 0, true, true);
      const SsaValueId kv = b.LoadAt(mbuf, hv.iv, SsaType::I64(simd_w), 8);
      b.StoreAt(mbuf, b.Add(hv.iv, c_tile, SsaCheckMode::kNuw),
                b.And(b.HashInt64(kv), mask_v), 8);
      (void)b.EndLoop(hv, {});
    }
    auto ht = b.BeginLoop(SsaRegionKind::kLoopVec, "htb.ht", tail_beg, tlen, {},
                          1, 0, 0, true, true);
    const SsaValueId ks = b.LoadAt(mbuf, ht.iv, SsaType::I64(), 8);
    b.StoreAt(mbuf, b.Add(ht.iv, c_tile, SsaCheckMode::kNuw),
              b.And(b.HashInt64(ks), mask1), 8);
    (void)b.EndLoop(ht, {});
  }

  // Pass 2: Lookahead write-intent prefetch + linear-probe insert/link/defer.
  const SsaValueId slots =
      b.DescLoad(desc, offsetof(Desc, slots), SsaType::Ptr(a_slots));
  const SsaValueId mask =
      b.DescLoad(desc, offsetof(Desc, mask), SsaType::I64());
  const SsaValueId entries =
      b.DescLoad(desc, offsetof(Desc, entries), SsaType::Ptr(a_entries));
  auto il = b.BeginLoop(SsaRegionKind::kLoopVec, "htb.ins", c_zero, tlen,
                        std::array{c_zero}, 1, 0, 0, true, true);
  const SsaValueId j = il.iv;
  const SsaValueId ahead = b.Add(j, b.ConstI64(JitHtProbeStage::kPrefetchRows));
  const SsaValueId pf_j =
      b.Select(b.ICmp(SsaCmpPred::kULt, ahead, tlen), ahead, j);
  const SsaValueId pf_bkt = b.LoadAt(
      mbuf, b.Add(pf_j, c_tile, SsaCheckMode::kNuw), SsaType::I64(), 8);
  b.Prefetch(b.Gep(slots, pf_bkt, 16), /*for_write=*/true, /*locality=*/1);

  const SsaValueId i = b.Add(begin, j, SsaCheckMode::kNuw);
  const SsaValueId packed = il.carried[0];
  const SsaValueId key = b.LoadAt(mbuf, j, SsaType::I64(), 8);
  const SsaValueId start =
      b.LoadAt(mbuf, b.Add(j, c_tile, SsaCheckMode::kNuw), SsaType::I64(), 8);
  const SsaValueId next_i_ptr = b.Gep(b.Gep(entries, i, 16), b.ConstI64(8), 1);

  auto wl = b.BeginWhile("htb.p", std::array{start, packed});
  const SsaValueId pos = wl.carried[0];
  const SsaValueId slot_p = b.Gep(slots, pos, 16);
  const SsaValueId head_p = b.Gep(slot_p, b.ConstI64(8), 1);
  const SsaValueId head = b.Load(head_p, SsaType::I64(), 8);

  auto ih_new = b.BeginIf("htb.new", b.ICmp(SsaCmpPred::kEq, head, c_empty));
  b.Store(slot_p, key, 16);
  b.Store(next_i_ptr, c_empty, 8);
  b.Store(head_p, i, 8);
  b.BreakIf(b.ConstBool(true),
            std::array{pos, b.Add(packed, c_two, SsaCheckMode::kNuw)});
  b.EndIf(ih_new);

  const SsaValueId skey = b.Load(slot_p, SsaType::I64(), 16);
  auto ih_dup = b.BeginIf("htb.dup", b.ICmp(SsaCmpPred::kEq, skey, key));
  const SsaValueId dedup =
      b.ICmp(SsaCmpPred::kNe,
             b.DescLoad(desc, offsetof(Desc, dedup), SsaType::I64()), c_zero);
  auto ih_dd = b.BeginIf("htb.dd", dedup);
  b.BreakIf(b.ConstBool(true), std::array{pos, packed});
  b.BeginElse(ih_dd);
  b.Store(next_i_ptr, head, 8);
  b.Store(head_p, i, 8);
  b.BreakIf(b.ConstBool(true), std::array{pos, b.Or(packed, c_one)});
  b.EndIf(ih_dd);
  b.EndIf(ih_dup);

  const SsaValueId pos1 = b.Add(pos, c_one, SsaCheckMode::kNuw);
  const SsaValueId wrapped = b.And(pos1, mask);
  const SsaValueId lim =
      b.DescLoad(desc, offsetof(Desc, limit), SsaType::I64());
  const SsaValueId is_full = b.Or(b.ICmp(SsaCmpPred::kEq, pos1, lim),
                                  b.ICmp(SsaCmpPred::kEq, wrapped, start));
  auto ih_full = b.BeginIf("htb.ovf", is_full, {}, SsaBranchHint::kUnlikely);
  const SsaValueId om =
      b.DescLoad(desc, offsetof(Desc, out_meta), SsaType::Ptr(a_meta));
  const SsaValueId cur_tail = b.LoadAt(om, c_zero, SsaType::I64(), 8);
  const SsaValueId dst_next = b.Select(
      b.ICmp(SsaCmpPred::kEq, cur_tail, c_empty), b.Gep(om, b.ConstI64(16), 1),
      b.Gep(b.Gep(entries, cur_tail, 16), b.ConstI64(8), 1));
  b.Store(dst_next, i, 8);
  b.StoreAt(om, c_zero, i, 8);
  b.BreakIf(b.ConstBool(true), std::array{wrapped, packed});
  b.EndIf(ih_full);

  const auto w_out = b.EndLoop(wl, std::array{wrapped, packed});
  const auto res = b.EndLoop(il, std::array{w_out[1]});
  const SsaValueId out_meta =
      b.DescLoad(desc, offsetof(Desc, out_meta), SsaType::Ptr(a_meta));
  const SsaValueId ovf_tail = b.LoadAt(out_meta, c_zero, SsaType::I64(), 8);
  auto ih_term =
      b.BeginIf("htb.term", b.ICmp(SsaCmpPred::kNe, ovf_tail, c_empty), {},
                SsaBranchHint::kUnlikely);
  b.Store(b.Gep(b.Gep(entries, ovf_tail, 16), b.ConstI64(8), 1), c_empty, 8);
  b.EndIf(ih_term);
  b.StoreAt(out_meta, c_three, ovf_tail, 8);
  b.StoreAt(out_meta, c_zero, b.LShr(res[0], c_one), 8);
  b.StoreAt(out_meta, c_one, b.And(res[0], c_one), 8);
  b.Return();
  return std::move(b).Finish();
}

// Builds salted open-chaining composite probe kernels (`kTupleU128`,
// `kTupleMultiInt64`, `kTupleComposite`) via `LambSsaProgram`:
//   - A5-1 2-stage AMAC prefetch on `kTupleU128` (`mask >= kPrefetchMinMask`)
//   - A5-2 compile-time unrolled 2-key / 3-key register paths on
//   `kTupleMultiInt64`
//   - Automatic `!alias.scope` / `!noalias` on every load and store.
std::optional<LambSsaProgram> BuildHtProbeCompositeSsa(
    JitHtProbeStage::Kernel kernel, string_view fn_name) {
  using K = JitHtProbeStage::Kernel;
  using CCol = JitHtProbeStage::CompositeKeyCol;
  using CDesc = HtTupleCommonDesc;

  const bool is_u128 = kernel == K::kTupleU128;
  const bool is_multi = kernel == K::kTupleMultiInt64;
  const bool is_comp = kernel == K::kTupleComposite;
  if (!is_u128 && !is_multi && !is_comp) return std::nullopt;

  LambSsaBuilder b(std::string(fn_name), SsaType::I64(), "tinylamb.ht_probe");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t a_heads = b.AddAliasDomain("heads", /*readonly=*/true);
  const uint8_t a_next = b.AddAliasDomain("next", /*readonly=*/true);
  const uint8_t a_salt = b.AddAliasDomain("salt", /*readonly=*/true);
  const uint8_t a_bptrs = b.AddAliasDomain("build_ptrs", /*readonly=*/true);
  const uint8_t a_sel = b.AddAliasDomain("sel", /*readonly=*/true);
  const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t a_tuple = b.AddAliasDomain("build_tuple", /*readonly=*/true);
  const uint8_t a_op = b.AddAliasDomain("out_probe", /*readonly=*/false);
  const uint8_t a_ob = b.AddAliasDomain("out_build", /*readonly=*/false);
  const uint8_t a_ocp = b.AddAliasDomain("out_cont_probe", /*readonly=*/false);
  const uint8_t a_ocn = b.AddAliasDomain("out_cont_next", /*readonly=*/false);
  const uint8_t a_occ = b.AddAliasDomain("out_cont_count", /*readonly=*/false);
  const uint8_t a_scr = b.AddAliasDomain("scratch", /*readonly=*/false);

  const SsaValueId desc = b.AddParam(SsaParam{
      .name = "desc",
      .type = SsaType::Ptr(a_desc),
      .align = alignof(void*),
      .deref_bytes = 0,  // Omit deref so LICM does not hoist cold pointers.
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });

  auto ld_u64 = [&](uint32_t off) {
    return b.DescLoad(desc, off, SsaType::I64());
  };
  auto ld_ptr = [&](uint32_t off, uint8_t alias) {
    return b.DescLoad(desc, off, SsaType::Ptr(alias));
  };

  const SsaValueId c_zero = b.ConstI64(0);
  const SsaValueId c_one = b.ConstI64(1);
  const SsaValueId c_nil32 = b.ConstI(SsaType::U32(), -1);
  const SsaValueId c_nil64 =
      b.ConstI64(static_cast<int64_t>(std::numeric_limits<uint32_t>::max()));
  const SsaValueId c_null_row = b.ConstI64(static_cast<int64_t>(kNullRowIndex));
  const SsaValueId c_corrupt = b.ConstI64(static_cast<int64_t>(SIZE_MAX));

  const SsaValueId begin = ld_u64(offsetof(CDesc, begin));
  const SsaValueId end = ld_u64(offsetof(CDesc, end));

  auto map_row = [&](SsaValueId r) -> std::pair<SsaValueId, SsaValueId> {
    const SsaValueId sel = ld_ptr(offsetof(CDesc, sel), a_sel);
    const SsaValueId has_sel = b.IsNotNullPtr(sel);
    auto ih = b.BeginIf("htc.sel", has_sel, std::array{SsaType::I64()});
    const SsaValueId sr =
        b.ZExt(b.LoadAt(sel, r, SsaType::U32(), 4), SsaType::I64());
    b.BeginElse(ih, std::array{sr});
    const SsaValueId pr = b.EndIf(ih, std::array{r})[0];
    const SsaValueId is_nr =
        b.And(has_sel, b.ICmp(SsaCmpPred::kEq, pr, c_null_row));
    return {pr, is_nr};
  };

  auto load_unaligned_u64 = [&](SsaValueId base, SsaValueId byte_off) {
    return b.Load(b.Gep(base, byte_off, 1), SsaType::I64(), /*align=*/1);
  };

  auto emit_mode_bit = [&](SsaValueId mode_v, int64_t bitmask) {
    return b.Trunc(b.LShr(b.ConstI64(bitmask), b.And(mode_v, b.ConstI64(7))),
                   SsaType::Bool());
  };

  // Mode-aware emit shared across all 3 composite probe kernels.
  auto emit_mode_out = [&](SsaValueId r, SsaValueId match32, SsaValueId is_null,
                           SsaValueId out_n) -> SsaValueId {
    const SsaValueId found = b.ICmp(SsaCmpPred::kNe, match32, c_nil32);
    const SsaValueId mode_v = ld_u64(offsetof(CDesc, mode));
    const SsaValueId mask_bits = b.Select(
        found, b.ConstI64(0b10011LL),
        b.Select(is_null, b.ConstI64(0b10100LL), b.ConstI64(0b11100LL)));
    const SsaValueId keep = b.Trunc(
        b.LShr(mask_bits, b.And(mode_v, b.ConstI64(7))), SsaType::Bool());
    auto ih_w = b.BeginIf("htc.ew", keep, std::array{SsaType::I64()});
    const SsaValueId r32 = b.Trunc(r, SsaType::U32());
    b.StoreAt(ld_ptr(offsetof(CDesc, out_probe), a_op), out_n, r32, 4);
    const SsaValueId is_pair = emit_mode_bit(mode_v, 0b10001LL);
    auto ih_b = b.BeginIf("htc.eb", is_pair);
    b.StoreAt(ld_ptr(offsetof(CDesc, out_build), a_ob), out_n, match32, 4);
    auto ih_c = b.BeginIf("htc.ec", found);
    const SsaValueId ocp = ld_ptr(offsetof(CDesc, out_cont_probe), a_ocp);
    const SsaValueId cnext =
        b.LoadAt(ld_ptr(offsetof(CDesc, next), a_next),
                 b.ZExt(match32, SsaType::I64()), SsaType::U32(), 4);
    auto ih_cw = b.BeginIf(
        "htc.ecw",
        b.And(b.IsNotNullPtr(ocp), b.ICmp(SsaCmpPred::kNe, cnext, c_nil32)), {},
        SsaBranchHint::kUnlikely);
    const SsaValueId occ = ld_ptr(offsetof(CDesc, out_cont_count), a_occ);
    const SsaValueId cc = b.Load(occ, SsaType::I64(), 8);
    b.Store(occ, b.Add(cc, c_one, SsaCheckMode::kNuw), 8);
    b.StoreAt(ocp, cc, r32, 4);
    b.StoreAt(ld_ptr(offsetof(CDesc, out_cont_next), a_ocn), cc, cnext, 4);
    b.EndIf(ih_cw);
    b.EndIf(ih_c);
    b.EndIf(ih_b);
    const SsaValueId next_n = b.Add(out_n, c_one, SsaCheckMode::kNuw);
    b.BeginElse(ih_w, std::array{next_n});
    return b.EndIf(ih_w, std::array{out_n})[0];
  };

  if (is_u128) {
    // Compact single-pass u128 probe: `deref_bytes = 0` keeps input pointers
    // dead during the salted chain walk and output pointers dead during key
    // extraction -> minimal live GPRs and near-zero `%rsp` spills.
    auto rl = b.BeginLoop(SsaRegionKind::kLoopVec, "u128.r", begin, end,
                          std::array{c_zero}, 1, 0, 0, true, true);
    const SsaValueId r = rl.iv;
    const auto [pr, is_nr] = map_row(r);
    auto ih_n0 = b.BeginIf("htc.n0", is_nr, std::array{SsaType::Bool()});
    b.BeginElse(ih_n0, std::array{b.ConstBool(true)});
    const auto n0 = b.EndIf(
        ih_n0,
        std::array{b.LoadBit(ld_ptr(offsetof(HtTupleU128Desc, null0), a_in), pr,
                             1, true)});
    auto ih_n1 = b.BeginIf("htc.n1", n0[0], std::array{SsaType::Bool()});
    b.BeginElse(ih_n1, std::array{b.ConstBool(true)});
    const auto is_null = b.EndIf(
        ih_n1,
        std::array{b.LoadBit(ld_ptr(offsetof(HtTupleU128Desc, null1), a_in), pr,
                             1, true)});

    auto ih_pr = b.BeginIf("u128.pr", is_null[0], std::array{SsaType::U32()},
                           SsaBranchHint::kUnlikely);
    b.BeginElse(ih_pr, std::array{c_nil32});
    const SsaValueId k0 = b.LoadAt(
        ld_ptr(offsetof(HtTupleU128Desc, col0), a_in), pr, SsaType::I64(), 8);
    const SsaValueId k1 = b.LoadAt(
        ld_ptr(offsetof(HtTupleU128Desc, col1), a_in), pr, SsaType::I64(), 8);
    const SsaValueId h_val = b.HashCombine64(b.HashInt64(k0), b.HashInt64(k1));
    const SsaValueId bucket = b.And(h_val, ld_u64(offsetof(CDesc, mask)));
    const SsaValueId ws = b.Trunc(
        b.LShr(h_val, b.ConstI64(HashSpec::kSaltShift)), SsaType::U16());
    const SsaValueId head32 = b.LoadAt(ld_ptr(offsetof(CDesc, heads), a_heads),
                                       bucket, SsaType::U32(), 4);
    auto wl = b.BeginWhile("htc.ch", std::array{head32, c_nil32});
    const SsaValueId cur32 = wl.carried[0];
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, cur32, c_nil32),
              std::array{cur32, c_nil32});
    const SsaValueId cur64 = b.ZExt(cur32, SsaType::I64());
    const SsaValueId bptrs = ld_ptr(offsetof(CDesc, build_ptrs), a_bptrs);
    b.Prefetch(b.Gep(bptrs, cur64, sizeof(void*)), false, 1);
    const SsaValueId esalt = b.LoadAt(ld_ptr(offsetof(CDesc, salt), a_salt),
                                      cur64, SsaType::U16(), 2);
    auto ih_eq = b.BeginIf("htc.eq", b.ICmp(SsaCmpPred::kEq, esalt, ws));
    const SsaValueId bptr = b.LoadAt(bptrs, cur64, SsaType::Ptr(a_tuple), 8);
    const SsaValueId b0 =
        load_unaligned_u64(bptr, ld_u64(offsetof(HtTupleU128Desc, off0)));
    const SsaValueId b1 =
        load_unaligned_u64(bptr, ld_u64(offsetof(HtTupleU128Desc, off1)));
    const SsaValueId eq =
        b.ICmp(SsaCmpPred::kEq, b.Or(b.Xor(k0, b0), b.Xor(k1, b1)), c_zero);
    b.BreakIf(eq, std::array{cur32, cur32});
    b.EndIf(ih_eq);
    const SsaValueId nxt32 = b.LoadAt(ld_ptr(offsetof(CDesc, next), a_next),
                                      cur64, SsaType::U32(), 4);
    const auto chain_m = b.EndLoop(wl, std::array{nxt32, c_nil32});
    const auto match32 = b.EndIf(ih_pr, std::array{chain_m[1]});

    const SsaValueId nn =
        emit_mode_out(r, match32[0], is_null[0], rl.carried[0]);
    const auto r_out = b.EndLoop(rl, std::array{nn});
    b.Return(r_out[0]);
    return std::move(b).Finish();
  }

  // `kTupleMultiInt64` and `kTupleComposite` row loop.
  auto rl = b.BeginLoop(SsaRegionKind::kLoopVec, "htc.r", begin, end,
                        std::array{c_zero}, 1, 0, 0, true, true);
  const SsaValueId r = rl.iv;
  const auto [pr, is_nr] = map_row(r);

  SsaValueId is_null = b.ConstBool(false);
  SsaValueId is_miss = b.ConstBool(false);
  SsaValueId h_val = c_zero;

  if (is_multi) {
    auto ih_go =
        b.BeginIf("htc.kg", is_nr, std::array{SsaType::Bool(), SsaType::I64()},
                  SsaBranchHint::kUnlikely);
    b.BeginElse(ih_go, std::array{b.ConstBool(true), c_zero});
    const SsaValueId nk = ld_u64(offsetof(HtTupleMultiInt64Desc, num_keys));
    const SsaValueId nulls_arr =
        ld_ptr(offsetof(HtTupleMultiInt64Desc, nulls), a_in);
    const SsaValueId cols_arr =
        ld_ptr(offsetof(HtTupleMultiInt64Desc, cols), a_in);
    const SsaValueId scr =
        ld_ptr(offsetof(HtTupleMultiInt64Desc, scratch), a_scr);

    // Optional null check loop across keys.
    auto ih_na = b.BeginIf("htc.na", b.IsNotNullPtr(nulls_arr),
                           std::array{SsaType::Bool()});
    auto nl = b.BeginLoop(SsaRegionKind::kLoopVec, "htc.kn", c_zero, nk,
                          std::array{b.ConstBool(false)}, 1, 0, 0, true, true);
    const SsaValueId nbm = b.LoadAt(nulls_arr, nl.iv, SsaType::Ptr(a_in), 8);
    const SsaValueId kn = b.LoadBit(nbm, pr, 1, /*maybe_absent=*/true);
    b.BreakIf(kn, std::array{b.ConstBool(true)});
    const auto n_res = b.EndLoop(nl, std::array{b.ConstBool(false)});
    b.BeginElse(ih_na, std::array{n_res[0]});
    const auto any_null = b.EndIf(ih_na, std::array{b.ConstBool(false)});

    auto ih_kh = b.BeginIf("htc.kh", any_null[0], std::array{SsaType::I64()},
                           SsaBranchHint::kUnlikely);
    b.BeginElse(ih_kh, std::array{c_zero});
    // A5-2: unroll 2-key and 3-key hash/store without inner loop overhead.
    auto ih_k2 = b.BeginIf("htc.k2", b.ICmp(SsaCmpPred::kEq, nk, b.ConstI64(2)),
                           std::array{SsaType::I64()});
    {
      const SsaValueId c0 = b.LoadAt(cols_arr, c_zero, SsaType::Ptr(a_in), 8);
      const SsaValueId c1 = b.LoadAt(cols_arr, c_one, SsaType::Ptr(a_in), 8);
      const SsaValueId v0 = b.LoadAt(c0, pr, SsaType::I64(), 8);
      const SsaValueId v1 = b.LoadAt(c1, pr, SsaType::I64(), 8);
      b.StoreAt(scr, c_zero, v0, 8);
      b.StoreAt(scr, c_one, v1, 8);
      const SsaValueId h2 = b.HashCombine64(b.HashInt64(v0), b.HashInt64(v1));
      b.BeginElse(ih_k2, std::array{h2});
    }
    {
      auto kl = b.BeginLoop(SsaRegionKind::kLoopVec, "htc.kl", c_zero, nk,
                            std::array{c_zero}, 1, 0, 0, true, true);
      const SsaValueId cp = b.LoadAt(cols_arr, kl.iv, SsaType::Ptr(a_in), 8);
      const SsaValueId ev = b.LoadAt(cp, pr, SsaType::I64(), 8);
      b.StoreAt(scr, kl.iv, ev, 8);
      const SsaValueId eh = b.HashInt64(ev);
      const SsaValueId nh = b.Select(b.ICmp(SsaCmpPred::kEq, kl.iv, c_zero), eh,
                                     b.HashCombine64(kl.carried[0], eh));
      const auto k_out = b.EndLoop(kl, std::array{nh});
      const auto h_any = b.EndIf(ih_k2, std::array{k_out[0]});
      const auto h_done = b.EndIf(ih_kh, std::array{h_any[0]});
      const auto kg_out = b.EndIf(ih_go, std::array{any_null[0], h_done[0]});
      is_null = kg_out[0];
      h_val = kg_out[1];
    }
  } else {
    // `kTupleComposite`: mixed 8B INT64 + 1/2/4B dictionary codes.
    auto ih_go =
        b.BeginIf("htc.kg", is_nr,
                  std::array{SsaType::Bool(), SsaType::Bool(), SsaType::I64()},
                  SsaBranchHint::kUnlikely);
    b.BeginElse(ih_go,
                std::array{b.ConstBool(true), b.ConstBool(false), c_zero});
    const SsaValueId nk = ld_u64(offsetof(HtTupleCompositeDesc, num_keys));
    const SsaValueId kcols =
        ld_ptr(offsetof(HtTupleCompositeDesc, key_cols), a_in);
    const SsaValueId scr =
        ld_ptr(offsetof(HtTupleCompositeDesc, scratch), a_scr);

    auto kl =
        b.BeginLoop(SsaRegionKind::kLoopVec, "htc.kh", c_zero, nk,
                    std::array{b.ConstBool(false), b.ConstBool(false), c_zero},
                    1, 0, 0, true, true);
    const SsaValueId kcol_p = b.Gep(kcols, kl.iv, sizeof(CCol));
    const SsaValueId knbm =
        b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, null_bm)), 1),
               SsaType::Ptr(a_in), 8);
    const SsaValueId cnull = b.LoadBit(knbm, pr, 1, /*maybe_absent=*/true);
    b.BreakIf(cnull, std::array{b.ConstBool(true), b.ConstBool(false), c_zero});

    const SsaValueId cb =
        b.ZExt(b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, code_bytes)), 1),
                      SsaType::U8(), 1),
               SsaType::I64());
    const SsaValueId kdata =
        b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, data)), 1),
               SsaType::Ptr(a_in), 8);
    const SsaValueId km = kl.carried[1];

    auto ih_i64 =
        b.BeginIf("htc.ci64", b.ICmp(SsaCmpPred::kEq, cb, b.ConstI64(8)),
                  std::array{SsaType::I64(), SsaType::I64(), SsaType::Bool()});
    {
      const SsaValueId iv = b.LoadAt(kdata, pr, SsaType::I64(), 8);
      const SsaValueId ih = b.Select(km, c_zero, b.HashInt64(iv));
      b.BeginElse(ih_i64, std::array{iv, ih, km});
    }
    {
      auto ih_c1 = b.BeginIf("htc.c1", b.ICmp(SsaCmpPred::kEq, cb, c_one),
                             std::array{SsaType::I64()});
      const SsaValueId d1 =
          b.ZExt(b.LoadAt(kdata, pr, SsaType::U8(), 1), SsaType::I64());
      b.BeginElse(ih_c1, std::array{d1});
      auto ih_c2 =
          b.BeginIf("htc.c2", b.ICmp(SsaCmpPred::kEq, cb, b.ConstI64(2)),
                    std::array{SsaType::I64()});
      const SsaValueId d2 =
          b.ZExt(b.LoadAt(kdata, pr, SsaType::U16(), 2), SsaType::I64());
      b.BeginElse(ih_c2, std::array{d2});
      const SsaValueId d4 =
          b.ZExt(b.LoadAt(kdata, pr, SsaType::U32(), 4), SsaType::I64());
      const auto d24 = b.EndIf(ih_c2, std::array{d4});
      const SsaValueId raw_c = b.EndIf(ih_c1, std::array{d24[0]})[0];

      const SsaValueId dsz =
          b.ZExt(b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, dict_size)), 1),
                        SsaType::U32(), 4),
                 SsaType::I64());
      auto ih_cr = b.BeginIf("htc.crm", b.ICmp(SsaCmpPred::kUGe, raw_c, dsz),
                             {}, SsaBranchHint::kUnlikely);
      b.Return(c_corrupt);
      b.EndIf(ih_cr);

      const SsaValueId kremap =
          b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, remap)), 1),
                 SsaType::Ptr(a_in), 8);
      auto ih_rm = b.BeginIf("htc.rm", b.IsNotNullPtr(kremap),
                             std::array{SsaType::I64()});
      const SsaValueId rmc =
          b.ZExt(b.LoadAt(kremap, raw_c, SsaType::U32(), 4), SsaType::I64());
      b.BeginElse(ih_rm, std::array{rmc});
      const SsaValueId bcode = b.EndIf(ih_rm, std::array{raw_c})[0];

      const SsaValueId cm = b.Or(km, b.ICmp(SsaCmpPred::kEq, bcode, c_nil64));
      auto ih_hit = b.BeginIf(
          "htc.chit", cm,
          std::array{SsaType::I64(), SsaType::I64(), SsaType::Bool()});
      b.BeginElse(ih_hit, std::array{c_nil64, c_zero, b.ConstBool(true)});
      const SsaValueId kdhash =
          b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, dict_hashes)), 1),
                 SsaType::Ptr(a_in), 8);
      const SsaValueId dh = b.LoadAt(kdhash, bcode, SsaType::I64(), 8);
      const auto hit_v =
          b.EndIf(ih_hit, std::array{bcode, dh, b.ConstBool(false)});
      const auto cv = b.EndIf(ih_i64, std::array{hit_v[0], hit_v[1], hit_v[2]});

      b.StoreAt(scr, kl.iv, cv[0], 8);
      const SsaValueId nh =
          b.Select(b.ICmp(SsaCmpPred::kEq, kl.iv, c_zero), cv[1],
                   b.HashCombine64(kl.carried[2], cv[1]));
      const auto k_out =
          b.EndLoop(kl, std::array{b.ConstBool(false), cv[2], nh});
      const auto kg_out =
          b.EndIf(ih_go, std::array{k_out[0], k_out[1], k_out[2]});
      is_null = kg_out[0];
      is_miss = kg_out[1];
      h_val = kg_out[2];
    }
  }

  // Bucket lookup + chain walk (skipped on NULL or dict miss).
  auto ih_pr = b.BeginIf("htc.pr", b.Or(is_null, is_miss),
                         std::array{SsaType::U32()}, SsaBranchHint::kUnlikely);
  b.BeginElse(ih_pr, std::array{c_nil32});
  const SsaValueId bucket = b.And(h_val, ld_u64(offsetof(CDesc, mask)));
  const SsaValueId ws =
      b.Trunc(b.LShr(h_val, b.ConstI64(HashSpec::kSaltShift)), SsaType::U16());
  const SsaValueId head32 = b.LoadAt(ld_ptr(offsetof(CDesc, heads), a_heads),
                                     bucket, SsaType::U32(), 4);
  auto wl = b.BeginWhile("htc.ch", std::array{head32, c_nil32});
  const SsaValueId cur32 = wl.carried[0];
  b.BreakIf(b.ICmp(SsaCmpPred::kEq, cur32, c_nil32),
            std::array{cur32, c_nil32});
  const SsaValueId cur64 = b.ZExt(cur32, SsaType::I64());
  const SsaValueId bptrs = ld_ptr(offsetof(CDesc, build_ptrs), a_bptrs);
  b.Prefetch(b.Gep(bptrs, cur64, sizeof(void*)), false, 1);
  const SsaValueId esalt =
      b.LoadAt(ld_ptr(offsetof(CDesc, salt), a_salt), cur64, SsaType::U16(), 2);
  auto ih_eq = b.BeginIf("htc.eq", b.ICmp(SsaCmpPred::kEq, esalt, ws));
  if (is_multi) {
    const SsaValueId bptr = b.LoadAt(bptrs, cur64, SsaType::Ptr(a_tuple), 8);
    const SsaValueId nk_eq = ld_u64(offsetof(HtTupleMultiInt64Desc, num_keys));
    const SsaValueId bo_eq =
        ld_ptr(offsetof(HtTupleMultiInt64Desc, build_offsets), a_in);
    const SsaValueId sc_eq =
        ld_ptr(offsetof(HtTupleMultiInt64Desc, scratch), a_scr);
    auto el = b.BeginLoop(SsaRegionKind::kLoopVec, "htc.eh", c_zero, nk_eq,
                          std::array{b.ConstBool(true)}, 1, 0, 0, true, true);
    const SsaValueId wv = b.LoadAt(sc_eq, el.iv, SsaType::I64(), 8);
    const SsaValueId boff =
        b.ZExt(b.LoadAt(bo_eq, el.iv, SsaType::U32(), 4), SsaType::I64());
    const SsaValueId gv = load_unaligned_u64(bptr, boff);
    b.BreakIf(b.ICmp(SsaCmpPred::kNe, wv, gv), std::array{b.ConstBool(false)});
    const auto eq_ok = b.EndLoop(el, std::array{b.ConstBool(true)});
    b.BreakIf(eq_ok[0], std::array{cur32, cur32});
  } else {
    const SsaValueId nk_eq = ld_u64(offsetof(HtTupleCompositeDesc, num_keys));
    const SsaValueId kc_eq =
        ld_ptr(offsetof(HtTupleCompositeDesc, key_cols), a_in);
    const SsaValueId sc_eq =
        ld_ptr(offsetof(HtTupleCompositeDesc, scratch), a_scr);
    auto el = b.BeginLoop(SsaRegionKind::kLoopVec, "htc.eh", c_zero, nk_eq,
                          std::array{b.ConstBool(true)}, 1, 0, 0, true, true);
    const SsaValueId wv = b.LoadAt(sc_eq, el.iv, SsaType::I64(), 8);
    const SsaValueId cp = b.Gep(kc_eq, el.iv, sizeof(CCol));
    const SsaValueId cb =
        b.ZExt(b.Load(b.Gep(cp, b.ConstI64(offsetof(CCol, code_bytes)), 1),
                      SsaType::U8(), 1),
               SsaType::I64());
    auto ih_cg = b.BeginIf("htc.cg", b.ICmp(SsaCmpPred::kEq, cb, b.ConstI64(8)),
                           std::array{SsaType::I64()});
    const SsaValueId bp = b.LoadAt(bptrs, cur64, SsaType::Ptr(a_tuple), 8);
    const SsaValueId boff =
        b.ZExt(b.Load(b.Gep(cp, b.ConstI64(offsetof(CCol, build_offset)), 1),
                      SsaType::U32(), 4),
               SsaType::I64());
    b.BeginElse(ih_cg, std::array{load_unaligned_u64(bp, boff)});
    const SsaValueId bc =
        b.Load(b.Gep(cp, b.ConstI64(offsetof(CCol, build_codes)), 1),
               SsaType::Ptr(a_in), 8);
    const SsaValueId bcv =
        b.ZExt(b.LoadAt(bc, cur64, SsaType::U32(), 4), SsaType::I64());
    const SsaValueId gv = b.EndIf(ih_cg, std::array{bcv})[0];
    b.BreakIf(b.ICmp(SsaCmpPred::kNe, wv, gv), std::array{b.ConstBool(false)});
    const auto eq_ok = b.EndLoop(el, std::array{b.ConstBool(true)});
    b.BreakIf(eq_ok[0], std::array{cur32, cur32});
  }
  b.EndIf(ih_eq);
  const SsaValueId nxt32 =
      b.LoadAt(ld_ptr(offsetof(CDesc, next), a_next), cur64, SsaType::U32(), 4);
  const auto chain_m = b.EndLoop(wl, std::array{nxt32, c_nil32});
  const auto match32 = b.EndIf(ih_pr, std::array{chain_m[1]});

  const SsaValueId next_n =
      emit_mode_out(r, match32[0], is_null, rl.carried[0]);
  const auto r_out = b.EndLoop(rl, std::array{next_n});
  b.Return(r_out[0]);
  return std::move(b).Finish();
}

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
  const auto feats = tier != JitCompileTier::kTierD
                         ? TryGetHostTargetFeaturesLE()
                         : std::nullopt;
  const uint8_t simd_w = static_cast<uint8_t>(
      feats ? SimdLaneWidth64(*feats, PreferJitVectorWidth()) : 1U);

  const auto k = static_cast<JitHtProbeStage::Kernel>(kernel);
  std::optional<LambSsaProgram> prog;
  if (k == JitHtProbeStage::Kernel::kTupleU128 ||
      k == JitHtProbeStage::Kernel::kTupleMultiInt64 ||
      k == JitHtProbeStage::Kernel::kTupleComposite) {
    prog = BuildHtProbeCompositeSsa(k, spec.sym);
  } else if (spec.is_insert_build) {
    prog = BuildHtInsertBuildSsa(StageProgram::BuildHtInsertBuild(spec.layout),
                                 spec.sym, simd_w);
  } else {
    prog = BuildHtProbeSsa(StageProgram::BuildHtProbe(spec.layout, spec.out),
                           spec.sym, simd_w);
  }
  if (!prog) return nullptr;
  // Micro-buffers are explicitly constructed over caller-provided L1 stack
  // arrays (zero JIT allocas); run all other orthogonal LambSSA passes.
  LambSsaOptOptions opt;
  opt.target_vec_lanes_64 = simd_w;
  opt.enable_micro_buffer = false;
  return CompileLambSsaProgram(*prog, tier, spec.sym, opt);
}

constexpr auto kHtKernelSyms = [] {
  array<const char*, JitHtProbeStage::kKernelCount> syms{};
  for (size_t k = 0; k < syms.size(); ++k) syms[k] = kHtKernelSpecs[k].sym;
  return syms;
}();

LazyKernelFamily& HtProbeKernels() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const family = new LazyKernelFamily(
      kHtKernelSyms, EmitHtProbeKernelModule, JitCompileTier::kTierA);
  return *family;
}
#endif  // TINYLAMB_HAS_LLVM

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

#ifdef TINYLAMB_HAS_LLVM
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

void JitHtProbeStage::ProbeHeads(const FlatAoS16Slot* slots, size_t mask,
                                 const int64_t* keys, size_t count,
                                 size_t* out_heads) const noexcept {
  if (count == 0) return;
#ifdef TINYLAMB_HAS_LLVM
  static_assert(sizeof(size_t) == sizeof(uint64_t));
  if (fn_ != nullptr && kernel_ == Kernel::kFlatHeads) {
    pin_->RecordExecution(count);
    alignas(64) array<uint64_t, kProbeMicroBufRows> mbuf;
    auto* f = reinterpret_cast<DescRetFn>(fn_);
    for (size_t off = 0; off < count; off += kProbeMicroBufRows) {
      const size_t chunk = std::min(count - off, kProbeMicroBufRows);
      const HtProbeDesc desc{
          .table = slots,
          .param0 = mask,
          .keys = keys,
          .begin = off,
          .end = off + chunk,
          .out_heads = reinterpret_cast<uint64_t*>(out_heads),
          .mbuf = mbuf.data()};
      (void)CallJit(f, &desc);
    }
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
    alignas(64) array<uint64_t, kProbeMicroBufRows> mbuf;
    auto* f = reinterpret_cast<DescRetFn>(fn_);
    size_t total_n = 0;
    for (size_t off = 0; off < count; off += kProbeMicroBufRows) {
      const size_t chunk = std::min(count - off, kProbeMicroBufRows);
      const HtProbeDesc desc{.table = slots,
                             .param0 = mask,
                             .entries = entries,
                             .keys = keys,
                             .begin = begin + off,
                             .end = begin + off + chunk,
                             .out_probe = out_probe + total_n,
                             .out_build = out_build + total_n,
                             .mbuf = mbuf.data()};
      total_n += static_cast<size_t>(CallJit(f, &desc));
    }
    return total_n;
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
  if (fn_ != nullptr && kernel_ == Kernel::kFlatFirstHit) {
    pin_->RecordExecution(count);
    alignas(64) array<uint64_t, kProbeMicroBufRows> mbuf;
    auto* f = reinterpret_cast<DescRetFn>(fn_);
    size_t total_n = 0, total_c = 0;
    for (size_t off = 0; off < count; off += kProbeMicroBufRows) {
      const size_t chunk = std::min(count - off, kProbeMicroBufRows);
      uint64_t ccnt = 0;
      const HtProbeDesc desc{
          .table = slots,
          .param0 = mask,
          .entries = entries,
          .keys = keys,
          .begin = begin + off,
          .end = begin + off + chunk,
          .out_probe = out_probe + total_n,
          .out_build = out_build + total_n,
          .mbuf = mbuf.data(),
          .out_cont_probe =
              out_cont_probe != nullptr ? out_cont_probe + total_c : nullptr,
          .out_cont_next =
              out_cont_next != nullptr ? out_cont_next + total_c : nullptr,
          .out_cont_count = &ccnt};
      total_n += static_cast<size_t>(CallJit(f, &desc));
      total_c += static_cast<size_t>(ccnt);
    }
    SetOpt(out_cont_count, total_c);
    return total_n;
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
  if (fn_ != nullptr && kernel_ == Kernel::kSwiss16 && mask >= 15U) {
    pin_->RecordExecution(count);
    alignas(64) array<uint64_t, kProbeMicroBufRows> mbuf;
    auto* f = reinterpret_cast<DescRetFn>(fn_);
    for (size_t off = 0; off < count; off += kProbeMicroBufRows) {
      const size_t chunk = std::min(count - off, kProbeMicroBufRows);
      const HtProbeDesc desc{
          .table = ctrl,
          .param0 = mask,
          .swiss_slots = slots,
          .keys = keys,
          .begin = off,
          .end = off + chunk,
          .out_heads = reinterpret_cast<uint64_t*>(out_heads),
          .mbuf = mbuf.data()};
      (void)CallJit(f, &desc);
    }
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
    alignas(64) array<uint64_t, kProbeMicroBufRows * 2U> mbuf;
    auto* f = reinterpret_cast<DescVoidFn>(fn_);
    size_t total_occ = 0;
    bool any_dup = false;
    size_t def_head = SIZE_MAX, def_tail = SIZE_MAX;
    for (size_t off = begin; off < end; off += kProbeMicroBufRows) {
      const size_t chunk_end = std::min(end, off + kProbeMicroBufRows);
      array<uint64_t, 4> meta{SIZE_MAX, 0, SIZE_MAX, SIZE_MAX};
      const HtInsertBuildDesc desc{
          slots,       mask,       entries, flat_keys,
          off,         chunk_end,  limit,   dedup ? 1ULL : 0ULL,
          mbuf.data(), meta.data()};
      CallJit(f, &desc);
      total_occ += static_cast<size_t>(meta[0]);
      any_dup = any_dup || (meta[1] != 0U);
      const size_t ch = static_cast<size_t>(meta[2]);
      const size_t ct = static_cast<size_t>(meta[3]);
      if (ch != SIZE_MAX) {
        if (def_head == SIZE_MAX) {
          def_head = ch;
        } else {
          entries[def_tail].next = ch;
        }
        def_tail = ct;
      }
    }
    SetOpt(out_occupied, total_occ);
    SetOpt(out_duplicate, any_dup);
    SetOpt(out_deferred_head, def_head);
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
