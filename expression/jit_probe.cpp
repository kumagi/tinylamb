/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <charconv>
#include <unordered_set>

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
#ifdef TINYLAMB_HAS_LLVM
constexpr size_t kFlatPairsAmacScratchBytes = 2048U;
static_assert(kFlatPairsAmacScratchBytes % 64U == 0U);
constexpr size_t kFlatPairsMbufWords =
    kProbeMicroBufRows + (kFlatPairsAmacScratchBytes / sizeof(uint64_t));
// Empirical sweep on FlatAoS16 linear probing (16B slots, 4/cacheline):
// both the legacy AMAC ring and L29 2-stage AoS Group-Prefetch lose to
// `l26_serial` 16-row lookahead at every table size (GP 1.1x-1.9x slower:
// 2 MiB 28.5 vs 16.7, 16 MiB 35.0 vs 18.3, 64 MiB 37.7 vs 23.7, 512 MiB 39.4
// vs 28.0 ns/row at lf=0.45; 64 MiB 84.9 vs 59.5, 512 MiB 96.1 vs 84.6 at
// lf=0.85). Keep the 512 MiB gate; GP wins 1.5x-1.6x on pointer-chasing chains
// above ~48-64 MiB, which waits on Wave S2 K18 colocated chain tables.
constexpr uint64_t kFlatPairsAmacMinBytes = 512ULL * 1024ULL * 1024ULL;
constexpr size_t kTupleU128MbufHOff = 0U;
constexpr size_t kTupleU128MbufPrOff =
    kTupleU128MbufHOff + kProbeMicroBufRows * sizeof(uint64_t);
constexpr size_t kTupleU128MbufH32Off =
    kTupleU128MbufPrOff + kProbeMicroBufRows * sizeof(uint32_t);
constexpr size_t kTupleU128TotalScratchBytes =
    kTupleU128MbufH32Off + kProbeMicroBufRows * sizeof(uint32_t);
static_assert(kTupleU128TotalScratchBytes % 64U == 0U);
constexpr size_t kTupleU128TotalScratchWords =
    kTupleU128TotalScratchBytes / sizeof(uint64_t);
constexpr size_t kStarDirectStateBytes = kProbeMicroBufRows;
constexpr size_t kStarDirectMbufWords =
    kProbeMicroBufRows + (kStarDirectStateBytes / sizeof(uint64_t));
constexpr uint32_t kMaxSpecializedCompositeKeys = 8U;
constexpr size_t kStarDirectSpecCount = 32U;
static_assert(kMaxSpecVariants == 8U);
constexpr uint64_t kU128FlagHasSel = 1ULL << 0;
constexpr uint64_t kU128FlagHasNulls = 1ULL << 1;
constexpr uint64_t kU128FlagDoPf = 1ULL << 2;
constexpr uint64_t kU128SpecMask =
    kU128FlagHasSel | kU128FlagHasNulls | kU128FlagDoPf;
constexpr array<const char*, kMaxSpecVariants> kTupleU128SpecSyms{{
    "tinylamb_ht_probe_u128_s0",
    "tinylamb_ht_probe_u128_s1",
    "tinylamb_ht_probe_u128_s2",
    "tinylamb_ht_probe_u128_s3",
    "tinylamb_ht_probe_u128_s4",
    "tinylamb_ht_probe_u128_s5",
    "tinylamb_ht_probe_u128_s6",
    "tinylamb_ht_probe_u128_s7",
}};

struct CompositeKeySpec {
  uint8_t code_bytes{8};
  bool has_null{false};
  bool has_remap{false};
};

struct CompositeSpec {
  uint8_t tier_opt{0};
  uint8_t num_keys{0};
  JitHtProbeStage::CompositeMode mode{JitHtProbeStage::CompositeMode::kInner};
  bool has_sel{false};
  bool has_cont{false};
  array<CompositeKeySpec, kMaxSpecializedCompositeKeys> keys{};
};

constexpr uint8_t StarStepDirectSpecBits(bool has_active_in, bool has_row_map,
                                         bool has_key_nulls, bool invert_anti,
                                         bool has_out_build) noexcept {
  return static_cast<uint8_t>(
      (has_active_in ? 1U : 0U) | (has_row_map ? 2U : 0U) |
      (has_key_nulls ? 4U : 0U) | (invert_anti ? 8U : 0U) |
      (has_out_build ? 16U : 0U));
}

constexpr uint8_t EncodeCodeBytes2(uint8_t cb) noexcept {
  return cb == 1U ? 1U : (cb == 2U ? 2U : (cb == 4U ? 3U : 0U));
}

constexpr uint8_t DecodeCodeBytes2(uint8_t code) noexcept {
  return code == 1U ? 1U : (code == 2U ? 2U : (code == 3U ? 4U : 8U));
}

// Bijective 43-bit key over every specialized composite-probe dimension:
// tier(2) | opt(1) | num_keys-1(3) | mode(3) | has_sel(1) | has_cont(1) |
// 8 * [code_bytes(2) | has_null(1) | has_remap(1)].
constexpr uint64_t EncodeCompositeSpecKey(const CompositeSpec& s) noexcept {
  uint64_t key = static_cast<uint64_t>(s.tier_opt & 7U);
  key |= static_cast<uint64_t>((s.num_keys - 1U) & 7U) << 3U;
  key |= static_cast<uint64_t>(static_cast<uint8_t>(s.mode) & 7U) << 6U;
  key |= static_cast<uint64_t>(s.has_sel ? 1U : 0U) << 9U;
  key |= static_cast<uint64_t>(s.has_cont ? 1U : 0U) << 10U;
  for (uint32_t k = 0; k < s.num_keys; ++k) {
    const CompositeKeySpec& ks = s.keys[k];
    const uint64_t nibble =
        static_cast<uint64_t>(EncodeCodeBytes2(ks.code_bytes)) |
        (ks.has_null ? 4ULL : 0ULL) |
        ((ks.code_bytes != 8U && ks.has_remap) ? 8ULL : 0ULL);
    key |= nibble << (11U + 4U * k);
  }
  return key;
}

constexpr CompositeSpec DecodeCompositeSpecKey(uint64_t key) noexcept {
  CompositeSpec s{};
  s.tier_opt = static_cast<uint8_t>(key & 7U);
  s.num_keys = static_cast<uint8_t>(((key >> 3U) & 7U) + 1U);
  s.mode = static_cast<JitHtProbeStage::CompositeMode>((key >> 6U) & 7U);
  s.has_sel = ((key >> 9U) & 1U) != 0ULL;
  s.has_cont = ((key >> 10U) & 1U) != 0ULL;
  for (uint32_t k = 0; k < s.num_keys; ++k) {
    const uint64_t nibble = (key >> (11U + 4U * k)) & 0xFU;
    s.keys[k].code_bytes = DecodeCodeBytes2(static_cast<uint8_t>(nibble & 3U));
    s.keys[k].has_null = (nibble & 4ULL) != 0ULL;
    s.keys[k].has_remap =
        s.keys[k].code_bytes != 8U && ((nibble & 8ULL) != 0ULL);
  }
  return s;
}

uint64_t MakeCompositeSpecKey(uint8_t tier_opt,
                              JitHtProbeStage::CompositeMode mode,
                              const JitHtProbeStage::CompositeKeyCol* key_cols,
                              uint32_t num_keys, const uint32_t* sel,
                              const uint32_t* out_cont_probe) noexcept {
  using M = JitHtProbeStage::CompositeMode;
  const bool is_pair = mode == M::kInner || mode == M::kProbeOuter;
  CompositeSpec s{};
  s.tier_opt = tier_opt;
  s.num_keys = static_cast<uint8_t>(num_keys);
  s.mode = mode;
  s.has_sel = sel != nullptr;
  s.has_cont = is_pair && out_cont_probe != nullptr;
  for (uint32_t k = 0; k < num_keys; ++k) {
    const auto& col = key_cols[k];
    s.keys[k] = CompositeKeySpec{
        .code_bytes = col.code_bytes,
        .has_null = col.null_bm != nullptr,
        .has_remap = col.code_bytes != 8U && col.remap != nullptr,
    };
  }
  return EncodeCompositeSpecKey(s);
}

constexpr array<const char*, kStarDirectSpecCount> kStarDirectSpecSyms{{
    "tinylamb_ht_probe_star_step_direct_s00",
    "tinylamb_ht_probe_star_step_direct_s01",
    "tinylamb_ht_probe_star_step_direct_s02",
    "tinylamb_ht_probe_star_step_direct_s03",
    "tinylamb_ht_probe_star_step_direct_s04",
    "tinylamb_ht_probe_star_step_direct_s05",
    "tinylamb_ht_probe_star_step_direct_s06",
    "tinylamb_ht_probe_star_step_direct_s07",
    "tinylamb_ht_probe_star_step_direct_s08",
    "tinylamb_ht_probe_star_step_direct_s09",
    "tinylamb_ht_probe_star_step_direct_s0a",
    "tinylamb_ht_probe_star_step_direct_s0b",
    "tinylamb_ht_probe_star_step_direct_s0c",
    "tinylamb_ht_probe_star_step_direct_s0d",
    "tinylamb_ht_probe_star_step_direct_s0e",
    "tinylamb_ht_probe_star_step_direct_s0f",
    "tinylamb_ht_probe_star_step_direct_s10",
    "tinylamb_ht_probe_star_step_direct_s11",
    "tinylamb_ht_probe_star_step_direct_s12",
    "tinylamb_ht_probe_star_step_direct_s13",
    "tinylamb_ht_probe_star_step_direct_s14",
    "tinylamb_ht_probe_star_step_direct_s15",
    "tinylamb_ht_probe_star_step_direct_s16",
    "tinylamb_ht_probe_star_step_direct_s17",
    "tinylamb_ht_probe_star_step_direct_s18",
    "tinylamb_ht_probe_star_step_direct_s19",
    "tinylamb_ht_probe_star_step_direct_s1a",
    "tinylamb_ht_probe_star_step_direct_s1b",
    "tinylamb_ht_probe_star_step_direct_s1c",
    "tinylamb_ht_probe_star_step_direct_s1d",
    "tinylamb_ht_probe_star_step_direct_s1e",
    "tinylamb_ht_probe_star_step_direct_s1f",
}};

string_view FormatCompositeSpecSym(uint64_t spec_key,
                                   array<char, 64>* buf) noexcept {
  static constexpr string_view kPrefix = "tinylamb_ht_probe_composite_s";
  std::memcpy(buf->data(), kPrefix.data(), kPrefix.size());
  auto [ptr, ec] = std::to_chars(buf->data() + kPrefix.size(),
                                 buf->data() + buf->size(), spec_key, 16);
  if (ec != std::errc{}) return {};
  return string_view(buf->data(), static_cast<size_t>(ptr - buf->data()));
}

uint8_t ResolveProbeTierOpt(JitCompileTier* out_tier) noexcept {
  const JitCompileTier tier = ResolveJitCompileTier(JitCompileTier::kTierA);
  if (out_tier != nullptr) *out_tier = tier;
  return static_cast<uint8_t>((static_cast<unsigned>(tier) << 1U) |
                              (IsJitOptDisabled() ? 1U : 0U));
}

JitCompileTier TierFromTierOpt(uint8_t tier_opt) noexcept {
  const unsigned raw = static_cast<unsigned>(tier_opt >> 1U);
  return raw < kJitCompileTierCount ? static_cast<JitCompileTier>(raw)
                                    : JitCompileTier::kTierA;
}
#endif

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

struct HtInsertBuildHotDesc {
  FlatAoS16Slot* slots{nullptr};
  uint64_t mask{0};
  LowProbe::Entry* entries{nullptr};
  const int64_t* flat_keys{nullptr};
  uint64_t begin{0};
  uint64_t end{0};
  uint64_t limit{0};
  uint64_t* mbuf{nullptr};  // Caller-provided 16-word L1 AMAC ring buffer.
};

struct HtInsertBuildColdCtx {
  uint64_t dedup{0};
  uint64_t* out_meta{nullptr};  // [occupied, dup_0_or_1, def_head, def_tail]
};

struct HtTupleHotCommon {
  const uint32_t* heads{nullptr};
  const uint32_t* next{nullptr};
  const uint16_t* salt{nullptr};
  const uint8_t* const* build_ptrs{nullptr};
  uint64_t mask{0};
  const uint32_t* sel{nullptr};
  uint64_t begin{0};
  uint64_t end{0};
};

struct HtTupleColdCtx {
  uint64_t mode{0};
  uint32_t* out_probe{nullptr};
  uint32_t* out_build{nullptr};
  uint32_t* out_cont_probe{nullptr};
  uint32_t* out_cont_next{nullptr};
  uint64_t* out_cont_count{nullptr};
};

struct HtTupleU128Desc {
  HtTupleHotCommon c{};
  uint64_t off0{0};
  uint64_t off1{0};
  const int64_t* col0{nullptr};
  const uint64_t* null0{nullptr};
  const int64_t* col1{nullptr};
  const uint64_t* null1{nullptr};
  uint8_t* amac_scratch{nullptr};
};

struct HtTupleMultiInt64Desc {
  HtTupleHotCommon c{};
  uint64_t num_keys{0};
  const uint32_t* build_offsets{nullptr};
  const int64_t* const* cols{nullptr};
  const uint64_t* const* nulls{nullptr};
  uint64_t* scratch{nullptr};
};

struct HtTupleCompositeDesc {
  HtTupleHotCommon c{};
  uint64_t num_keys{0};
  const JitHtProbeStage::CompositeKeyCol* key_cols{nullptr};
  uint64_t* scratch{nullptr};
};

static_assert(offsetof(HtTupleU128Desc, c) == 0 &&
              offsetof(HtTupleMultiInt64Desc, c) == 0 &&
              offsetof(HtTupleCompositeDesc, c) == 0);
static_assert(std::is_standard_layout_v<HtTupleU128Desc> &&
              offsetof(HtTupleU128Desc, amac_scratch) ==
                  sizeof(HtTupleHotCommon) + 6 * sizeof(uint64_t) &&
              sizeof(HtTupleU128Desc) ==
                  sizeof(HtTupleHotCommon) + 7 * sizeof(uint64_t));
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
  const bool is_flat_pairs = flat && !star && out == Out::kPairs;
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
      .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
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
  const SsaValueId out_heads_e = out == Out::kHeads
                                     ? load_ptr(offsetof(Desc, out_heads), a_oh)
                                     : kInvalidSsaValue;
  const SsaValueId out_probe_e = out != Out::kHeads
                                     ? load_ptr(offsetof(Desc, out_probe), a_op)
                                     : kInvalidSsaValue;
  const SsaValueId out_build_e = (out != Out::kHeads && !bitset)
                                     ? load_ptr(offsetof(Desc, out_build), a_ob)
                                     : kInvalidSsaValue;
  const SsaValueId entries_e =
      (fused_direct || first_hit || (flat && out != Out::kHeads))
          ? load_ptr(offsetof(Desc, entries), a_entries)
          : kInvalidSsaValue;
  const SsaValueId active_in_e =
      star ? load_ptr(offsetof(Desc, active_in), a_in) : kInvalidSsaValue;
  const SsaValueId row_map_e =
      star ? load_ptr(offsetof(Desc, key_row_map), a_in) : kInvalidSsaValue;
  const SsaValueId key_nulls_e =
      star ? load_ptr(offsetof(Desc, key_nulls), a_in) : kInvalidSsaValue;
  const SsaValueId swiss_slots_e =
      swiss ? load_ptr(offsetof(Desc, swiss_slots), a_swiss) : kInvalidSsaValue;
  const SsaValueId mbuf_e = (!star && (flat || swiss)) || (direct && star)
                                ? load_ptr(offsetof(Desc, mbuf), a_mbuf)
                                : kInvalidSsaValue;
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
    auto ih_act = b.BeginIf("htp.act", b.IsNullPtr(active_in_e),
                            std::array{SsaType::I64()});
    b.BeginElse(ih_act, std::array{p});
    const SsaValueId act16 = b.LoadAt(active_in_e, p, SsaType::U16(), 2);
    const auto logical =
        b.EndIf(ih_act, std::array{b.ZExt(act16, SsaType::I64())});

    const SsaValueId has_map = b.IsNotNullPtr(row_map_e);
    // Compare `r32 == UINT32_MAX` in 32-bit so x86-64 uses `cmp r32, -1`
    // (imm8) instead of burning a GPR on 64-bit `0x00000000FFFFFFFF`, and
    // avoid a second `has_map` branch for `is_nr`.
    auto ih_map = b.BeginIf("htp.map", has_map,
                            std::array{SsaType::I64(), SsaType::Bool()});
    const SsaValueId r32 = b.LoadAt(row_map_e, logical[0], SsaType::U32(), 4);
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
    const SsaValueId kbit =
        b.LoadBit(key_nulls_e, row, 1, /*maybe_absent=*/true);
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

  // Single-`BreakIf`, `kLoadAt`-indexed variant for declarative L25 AMAC
  // collision-chain lowering (`kFlatPairs`).
  auto emit_lookup_flat_single_break =
      [&](SsaValueId key, SsaValueId start_bucket) -> SsaValueId {
    auto wl = b.BeginWhile("fp", std::array{start_bucket, c_empty});
    const SsaValueId pos = wl.carried[0];
    const SsaValueId key_idx = b.Shl(pos, c_one);
    const SsaValueId head_idx = b.Or(key_idx, c_one);
    const SsaValueId head = b.LoadAt(table, head_idx, SsaType::I64(), 8);
    const SsaValueId skey = b.LoadAt(table, key_idx, SsaType::I64(), 8);
    const SsaValueId is_empty = b.ICmp(SsaCmpPred::kEq, head, c_empty);
    const SsaValueId is_hit =
        b.And(b.Not(is_empty), b.ICmp(SsaCmpPred::kEq, skey, key));
    const SsaValueId next_pos =
        b.And(b.Add(pos, c_one, SsaCheckMode::kNuw), p0);
    const SsaValueId wrapped = b.ICmp(SsaCmpPred::kEq, next_pos, start_bucket);
    const SsaValueId done = b.Or(b.Or(is_empty, is_hit), wrapped);
    const SsaValueId out_h = b.Select(is_hit, head, c_empty);
    b.BreakIf(done, std::array{pos, out_h});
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
            : b.DescLoad(desc, offsetof(Desc, table), SsaType::Ptr(a_table));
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
    const SsaValueId sptr = b.Gep(swiss_slots_e, slot, 16);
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

  const uint32_t h_da_cont = [&]() -> uint32_t {
    if (!fused_direct) return 0U;
    LambSsaBuilder cb("da.cont_slow", SsaType::Void(),
                      "tinylamb.ht_probe.cont");
    cb.Program().is_internal = true;
    cb.Program().cold = true;
    cb.Program().preserve_most = true;
    const uint8_t ca_desc = cb.AddAliasDomain("desc", /*readonly=*/true);
    const uint8_t ca_ocp =
        cb.AddAliasDomain("out_cont_probe", /*readonly=*/false);
    const uint8_t ca_ocn =
        cb.AddAliasDomain("out_cont_next", /*readonly=*/false);
    const uint8_t ca_occ =
        cb.AddAliasDomain("out_cont_count", /*readonly=*/false);
    const SsaValueId c_desc = cb.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(ca_desc),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
        .nonnull = true,
        .noalias = true,
        .readonly = true,
        .nocapture = true,
    });
    const SsaValueId c_pr32 =
        cb.AddParam(SsaParam{.name = "pr32", .type = SsaType::U32()});
    const SsaValueId c_bnext =
        cb.AddParam(SsaParam{.name = "bnext", .type = SsaType::I64()});
    const SsaValueId occ = cb.DescLoad(c_desc, offsetof(Desc, out_cont_count),
                                       SsaType::Ptr(ca_occ));
    const SsaValueId cc = cb.Load(occ, SsaType::I64(), 8);
    cb.Store(occ, cb.Add(cc, cb.ConstI64(1), SsaCheckMode::kNuw), 8);
    cb.StoreAt(cb.DescLoad(c_desc, offsetof(Desc, out_cont_probe),
                           SsaType::Ptr(ca_ocp)),
               cc, c_pr32, 4);
    cb.StoreAt(cb.DescLoad(c_desc, offsetof(Desc, out_cont_next),
                           SsaType::Ptr(ca_ocn)),
               cc, c_bnext, 8);
    cb.Return();
    return b.AddHelper(std::move(cb).Finish());
  }();

  // Appends surviving `(lane, head)` or fused direct-array entry.
  auto emit_store_hit = [&](SsaValueId lane, SsaValueId head,
                            SsaValueId n_cur) -> SsaValueId {
    if (out == Out::kHeads) {
      b.StoreAt(out_heads_e, lane, head, 8);
      return n_cur;
    }
    if (fused_direct) {
      const SsaValueId is_hit = b.ICmp(SsaCmpPred::kNe, head, c_empty);
      auto ih = b.BeginIf("da.hit", is_hit, std::array{SsaType::I64()});
      const SsaValueId pr32 = b.Trunc(lane, SsaType::U32());
      b.StoreAt(out_probe_e, n_cur, pr32, 4);
      auto ih_ent = b.BeginIf("da.ent", b.IsNotNullPtr(entries_e));
      const SsaValueId ent_p = b.Gep(entries_e, head, 16);
      const SsaValueId brow =
          b.Trunc(b.Load(ent_p, SsaType::I64(), 16), SsaType::U32());
      b.StoreAt(out_build_e, n_cur, brow, 4);
      const SsaValueId bnext =
          b.Load(b.Gep(ent_p, b.ConstI64(8), 1), SsaType::I64(), 8);
      auto ih_cont =
          b.BeginIf("da.cont", b.ICmp(SsaCmpPred::kNe, bnext, c_empty), {},
                    SsaBranchHint::kUnlikely);
      (void)b.CallInternal(h_da_cont, std::array{desc, pr32, bnext},
                           SsaType::Void());
      b.EndIf(ih_cont);
      b.BeginElse(ih_ent);
      b.StoreAt(out_build_e, n_cur, b.Trunc(head, SsaType::U32()), 4);
      b.EndIf(ih_ent);
      const SsaValueId next_n = b.Add(n_cur, c_one, SsaCheckMode::kNuw);
      b.BeginElse(ih, std::array{next_n});
      return b.EndIf(ih, std::array{n_cur})[0];
    }
    const SsaValueId hit = b.ICmp(SsaCmpPred::kNe, head, c_empty);
    const SsaValueId keep = b.ICmp(SsaCmpPred::kNe, hit, invert);
    auto ih = b.BeginIf("htp.ap", keep, std::array{SsaType::I64()});
    if (star) {
      b.StoreAt(out_probe_e, n_cur, b.Trunc(lane, SsaType::U16()), 2);
    } else {
      b.StoreAt(out_probe_e, n_cur, b.Trunc(lane, SsaType::U32()), 4);
    }
    if (!bitset) {
      if (star) {
        auto ih_b = b.BeginIf("htp.apb", b.IsNotNullPtr(out_build_e));
        b.StoreAt(out_build_e, n_cur, b.Trunc(head, SsaType::U32()), 4);
        b.EndIf(ih_b);
      } else {
        b.StoreAt(out_build_e, n_cur, b.Trunc(head, SsaType::U32()), 4);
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
    const SsaValueId op_s = out_probe_e;
    const SsaValueId ob_s = out_build_e;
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
    const SsaValueId mbuf = mbuf_e;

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

    // Phase B: `kFlatPairs` delegates L3/DRAM-aware AMAC ring dispatch to
    // declarative L25/L26 using caller-supplied L8a scratch immediately
    // following Phase A's hash micro-buffer, gated to full 256-row tiles and
    // tables exceeding `kFlatPairsAmacMinBytes`. L1 tables and short tiles
    // (e.g. partitioned Grace batches) stay on the tight loop / lookahead
    // prefetch path, and `l26_serial` retains lookahead prefetch (stripped
    // automatically from the `l26_amac` clone by L25).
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
    if (is_flat_pairs) {
      const SsaValueId ht_bytes = b.Shl(b.Add(p0, c_one), b.ConstI64(4));
      const SsaValueId amac_tile_ok = b.ICmp(
          SsaCmpPred::kUGe, b.Sub(end, begin), b.ConstI64(kProbeMicroBufRows));
      auto ih_sz = b.BeginIf("htp.l1", is_l1, std::array{SsaType::I64()});
      const SsaValueId s_n = emit_probe_phase(false, "htp.s");
      b.BeginElse(ih_sz, std::array{s_n});
      auto ih_am =
          b.BeginIf("htp.am", amac_tile_ok, std::array{SsaType::I64()});
      const SsaValueId amac_scr =
          b.Gep(mbuf, b.ConstI64(kProbeMicroBufRows), 8);
      auto sl = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.p", begin, end,
                            std::array{c_zero}, 1, 0, 0, true, true);
      const SsaValueId idx = b.Sub(sl.iv, begin);
      const SsaValueId ahead =
          b.Add(sl.iv, b.ConstI64(JitHtProbeStage::kPrefetchRows));
      const SsaValueId pf_r =
          b.Select(b.ICmp(SsaCmpPred::kULt, ahead, end), ahead, sl.iv);
      const SsaValueId pf_h =
          b.LoadAt(mbuf, b.Sub(pf_r, begin), SsaType::I64(), 8);
      b.Prefetch(b.Gep(table, pf_h, 16), /*for_write=*/false, /*locality=*/1);
      const SsaValueId h = b.LoadAt(mbuf, idx, SsaType::I64(), 8);
      const SsaValueId k = b.LoadAt(keys, sl.iv, SsaType::I64(), 8);
      const SsaValueId head = emit_lookup_flat_single_break(k, h);
      const SsaValueId nn = emit_store_hit(sl.iv, head, sl.carried[0]);
      const SsaValueId sl_n = b.EndLoop(sl, std::array{nn})[0];
      auto& sl_reg = b.Program().regions[sl.region];
      sl_reg.working_set_bytes_val = ht_bytes;
      sl_reg.l3_per_core_bytes = kFlatPairsAmacMinBytes;
      sl_reg.amac_scratch_base = amac_scr;
      sl_reg.amac_scratch_capacity =
          static_cast<uint32_t>(kFlatPairsAmacScratchBytes);
      sl_reg.amac_scratch_alias = a_mbuf;
      b.BeginElse(ih_am, std::array{sl_n});
      const SsaValueId p_n = emit_probe_phase(true, "htp.pf");
      const SsaValueId big_n = b.EndIf(ih_am, std::array{p_n})[0];
      body_n = b.EndIf(ih_sz, std::array{big_n})[0];
    } else {
      auto ih_sz = b.BeginIf("htp.l1", is_l1, std::array{SsaType::I64()});
      const SsaValueId s_n = emit_probe_phase(false, "htp.s");
      b.BeginElse(ih_sz, std::array{s_n});
      const SsaValueId p_n = emit_probe_phase(true, "htp.p");
      body_n = b.EndIf(ih_sz, std::array{p_n})[0];
    }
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
  } else if (direct && star) {
    // Eliminate duplicate key extraction on L2/L3 direct-array star steps by
    // computing `(slot, state)` once per row into caller-provided L1 `mbuf`
    // and prefetching `table[mbuf[ahead]]` in Pass 2.
    const SsaValueId is_l1 = b.ICmp(SsaCmpPred::kULt, p1, b.ConstI64(16383));
    auto emit_star_direct_store = [&](SsaValueId p, SsaValueId is_null,
                                      SsaValueId hit, SsaValueId h32,
                                      SsaValueId n_cur) -> SsaValueId {
      const SsaValueId keep =
          b.Select(is_null, invert, b.ICmp(SsaCmpPred::kNe, hit, invert));
      auto ih = b.BeginIf("htp.ap", keep, std::array{SsaType::I64()});
      b.StoreAt(out_probe_e, n_cur, b.Trunc(p, SsaType::U16()), 2);
      auto ih_nb = b.BeginIf("htp.anb", b.Not(is_null));
      auto ih_b = b.BeginIf("htp.apb", b.IsNotNullPtr(out_build_e));
      b.StoreAt(out_build_e, n_cur,
                b.Select(hit, h32, b.ConstI(SsaType::U32(), 0)), 4);
      b.EndIf(ih_b);
      b.EndIf(ih_nb);
      const SsaValueId next_n = b.Add(n_cur, c_one, SsaCheckMode::kNuw);
      b.BeginElse(ih, std::array{next_n});
      return b.EndIf(ih, std::array{n_cur})[0];
    };
    auto ih_sz = b.BeginIf("htp.l1", is_l1, std::array{SsaType::I64()});
    {
      auto sl = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.s", begin, end,
                            std::array{c_zero}, 1, 0, 0, true, true);
      const auto [is_null, key] = emit_key_at(sl.iv);
      auto ih_n = b.BeginIf("htp.n", is_null,
                            std::array{SsaType::Bool(), SsaType::U32()});
      b.BeginElse(ih_n,
                  std::array{b.ConstBool(false), b.ConstI(SsaType::U32(), 0)});
      const SsaValueId slot = b.Sub(key, p0);
      auto ih_rng = b.BeginIf("da.rng", b.ICmp(SsaCmpPred::kULe, slot, p1),
                              std::array{SsaType::Bool(), SsaType::U32()},
                              SsaBranchHint::kLikely);
      const SsaValueId h32 = b.LoadAt(table, slot, SsaType::U32(), 4);
      const SsaValueId hit =
          b.ICmp(SsaCmpPred::kNe, h32, b.ConstI(SsaType::U32(), -1));
      b.BeginElse(ih_rng, std::array{hit, h32});
      const auto rng_res = b.EndIf(
          ih_rng, std::array{b.ConstBool(false), b.ConstI(SsaType::U32(), 0)});
      const auto lk = b.EndIf(ih_n, std::array{rng_res[0], rng_res[1]});
      const SsaValueId nn =
          emit_star_direct_store(sl.iv, is_null, lk[0], lk[1], sl.carried[0]);
      const SsaValueId n_s = b.EndLoop(sl, std::array{nn})[0];
      b.BeginElse(ih_sz, std::array{n_s});
    }
    {
      const SsaValueId mbuf = mbuf_e;
      const SsaValueId mbuf_state =
          b.Gep(mbuf, b.ConstI64(kProbeMicroBufRows), 8);
      auto k1 = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.k1", begin, end, {},
                            1, 0, 0, true, true);
      const SsaValueId k_idx = b.Sub(k1.iv, begin);
      const auto [k_null, key] = emit_key_at(k1.iv);
      const SsaValueId k_slot = b.Sub(key, p0);
      const SsaValueId k_ok =
          b.And(b.Not(k_null), b.ICmp(SsaCmpPred::kULe, k_slot, p1));
      b.StoreAt(mbuf, k_idx, b.Select(k_ok, k_slot, c_zero), 8);
      const SsaValueId k_st =
          b.Select(k_null, b.ConstI(SsaType::U8(), 2),
                   b.Select(k_ok, b.ConstI(SsaType::U8(), 0),
                            b.ConstI(SsaType::U8(), 1)));
      b.StoreAt(mbuf_state, k_idx, k_st, 1);
      (void)b.EndLoop(k1, {});

      auto pl = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.p", begin, end,
                            std::array{c_zero}, 1, 0, 0, true, true);
      const SsaValueId p_idx = b.Sub(pl.iv, begin);
      const SsaValueId ahead =
          b.Add(pl.iv, b.ConstI64(JitHtProbeStage::kPrefetchRows));
      const SsaValueId pf_r =
          b.Select(b.ICmp(SsaCmpPred::kULt, ahead, end), ahead, pl.iv);
      const SsaValueId pf_slot =
          b.LoadAt(mbuf, b.Sub(pf_r, begin), SsaType::I64(), 8);
      b.Prefetch(b.Gep(table, pf_slot, 4), false, 1);
      const SsaValueId st = b.LoadAt(mbuf_state, p_idx, SsaType::U8(), 1);
      const SsaValueId ok =
          b.ICmp(SsaCmpPred::kEq, st, b.ConstI(SsaType::U8(), 0));
      const SsaValueId is_null =
          b.ICmp(SsaCmpPred::kEq, st, b.ConstI(SsaType::U8(), 2));
      auto ih_ok =
          b.BeginIf("da.rng", ok, std::array{SsaType::Bool(), SsaType::U32()},
                    SsaBranchHint::kLikely);
      const SsaValueId slot = b.LoadAt(mbuf, p_idx, SsaType::I64(), 8);
      const SsaValueId h32 = b.LoadAt(table, slot, SsaType::U32(), 4);
      const SsaValueId hit =
          b.ICmp(SsaCmpPred::kNe, h32, b.ConstI(SsaType::U32(), -1));
      b.BeginElse(ih_ok, std::array{hit, h32});
      const auto lk = b.EndIf(
          ih_ok, std::array{b.ConstBool(false), b.ConstI(SsaType::U32(), 0)});
      const SsaValueId nn =
          emit_star_direct_store(pl.iv, is_null, lk[0], lk[1], pl.carried[0]);
      const SsaValueId n_p = b.EndLoop(pl, std::array{nn})[0];
      body_n = b.EndIf(ih_sz, std::array{n_p})[0];
    }
  } else {
    // Bitset (non-star) and remaining StarStep layouts.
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
  using Desc = HtInsertBuildHotDesc;
  using Cold = HtInsertBuildColdCtx;
  if (!stage.Valid() || !(stage == StageProgram::BuildHtInsertBuild(
                                       StageProgram::HtLayout::kFlatAoS16))) {
    return std::nullopt;
  }
  constexpr int64_t kEmpty = static_cast<int64_t>(FlatAoS16Slot::kEmpty);

  LambSsaBuilder b(std::string(fn_name), SsaType::Void(), "tinylamb.ht_build");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t a_cold = b.AddAliasDomain("cold", /*readonly=*/true);
  const uint8_t a_slots = b.AddAliasDomain("slots", /*readonly=*/false);
  const uint8_t a_entries = b.AddAliasDomain("entries", /*readonly=*/false);
  const uint8_t a_fkeys = b.AddAliasDomain("flat_keys", /*readonly=*/true);
  const uint8_t a_mbuf = b.AddAliasDomain("mbuf", /*readonly=*/false);
  const uint8_t a_meta = b.AddAliasDomain("out_meta", /*readonly=*/false);

  const SsaValueId desc = b.AddParam(SsaParam{
      .name = "desc",
      .type = SsaType::Ptr(a_desc),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId cold = b.AddParam(SsaParam{
      .name = "cold",
      .type = SsaType::Ptr(a_cold),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(sizeof(Cold)),
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });

  // Outlined `cold noinline preserve_most` overflow chaining helper so
  // `out_meta` is never loaded inside the hot probe/insert loop.
  LambSsaBuilder ob("htb.ovf_slow", SsaType::Void(), "tinylamb.ht_build.ovf");
  ob.Program().is_internal = true;
  ob.Program().cold = true;
  ob.Program().preserve_most = true;
  const uint8_t oa_cold = ob.AddAliasDomain("cold", /*readonly=*/true);
  const uint8_t oa_entries = ob.AddAliasDomain("entries", /*readonly=*/false);
  const uint8_t oa_meta = ob.AddAliasDomain("out_meta", /*readonly=*/false);
  const SsaValueId o_cold = ob.AddParam(SsaParam{
      .name = "cold",
      .type = SsaType::Ptr(oa_cold),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(sizeof(Cold)),
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId o_entries = ob.AddParam(SsaParam{
      .name = "entries",
      .type = SsaType::Ptr(oa_entries),
      .align = alignof(void*),
      .nonnull = true,
      .noalias = true,
      .nocapture = true,
  });
  const SsaValueId o_i =
      ob.AddParam(SsaParam{.name = "i", .type = SsaType::I64()});
  {
    const SsaValueId o_zero = ob.ConstI64(0);
    const SsaValueId o_empty = ob.ConstI64(kEmpty);
    const SsaValueId o_om =
        ob.DescLoad(o_cold, offsetof(Cold, out_meta), SsaType::Ptr(oa_meta));
    const SsaValueId o_tail = ob.LoadAt(o_om, o_zero, SsaType::I64(), 8);
    const SsaValueId o_dst =
        ob.Select(ob.ICmp(SsaCmpPred::kEq, o_tail, o_empty),
                  ob.Gep(o_om, ob.ConstI64(16), 1),
                  ob.Gep(ob.Gep(o_entries, o_tail, 16), ob.ConstI64(8), 1));
    ob.Store(o_dst, o_i, 8);
    ob.StoreAt(o_om, o_zero, o_i, 8);
    ob.Return();
  }
  const uint32_t h_ovf = b.AddHelper(std::move(ob).Finish());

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
  const SsaValueId lim =
      b.DescLoad(desc, offsetof(Desc, limit), SsaType::I64());
  const SsaValueId dedup_val =
      b.DescLoad(cold, offsetof(Cold, dedup), SsaType::I64());
  const SsaValueId dedup = b.ICmp(SsaCmpPred::kNe, dedup_val, c_zero);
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
  const SsaValueId is_full = b.Or(b.ICmp(SsaCmpPred::kEq, pos1, lim),
                                  b.ICmp(SsaCmpPred::kEq, wrapped, start));
  auto ih_full = b.BeginIf("htb.ovf", is_full, {}, SsaBranchHint::kUnlikely);
  (void)b.CallInternal(h_ovf, std::array{cold, entries, i}, SsaType::Void());
  b.BreakIf(b.ConstBool(true), std::array{wrapped, packed});
  b.EndIf(ih_full);

  const auto w_out = b.EndLoop(wl, std::array{wrapped, packed});
  const auto res = b.EndLoop(il, std::array{w_out[1]});
  const SsaValueId out_meta =
      b.DescLoad(cold, offsetof(Cold, out_meta), SsaType::Ptr(a_meta));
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

// Outlined `cold noinline preserve_most` continuation push helper used by
// specialized `composite_s*` kernels (`BuildHtProbeCompositeSsa` keeps it
// inline to avoid spilling `cold` + `next` inside its 5-array loop).
uint32_t AddTupleContSlowHelper(LambSsaBuilder& parent) {
  using Cold = HtTupleColdCtx;
  LambSsaBuilder cb("htc.cont_slow", SsaType::Void(), "tinylamb.ht_probe.cont");
  cb.Program().is_internal = true;
  cb.Program().cold = true;
  cb.Program().preserve_most = true;
  const uint8_t ca_cold = cb.AddAliasDomain("cold", /*readonly=*/true);
  const uint8_t ca_next = cb.AddAliasDomain("next", /*readonly=*/true);
  const uint8_t ca_ocp =
      cb.AddAliasDomain("out_cont_probe", /*readonly=*/false);
  const uint8_t ca_ocn = cb.AddAliasDomain("out_cont_next", /*readonly=*/false);
  const uint8_t ca_occ =
      cb.AddAliasDomain("out_cont_count", /*readonly=*/false);
  const SsaValueId c_cold = cb.AddParam(SsaParam{
      .name = "cold",
      .type = SsaType::Ptr(ca_cold),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(sizeof(Cold)),
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId c_next = cb.AddParam(SsaParam{
      .name = "next",
      .type = SsaType::Ptr(ca_next),
      .align = alignof(uint32_t),
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId c_r32 =
      cb.AddParam(SsaParam{.name = "r32", .type = SsaType::U32()});
  const SsaValueId c_match32 =
      cb.AddParam(SsaParam{.name = "match32", .type = SsaType::U32()});
  const SsaValueId c_nil32 = cb.ConstI(SsaType::U32(), -1);
  const SsaValueId c_one = cb.ConstI64(1);
  const SsaValueId ocp =
      cb.DescLoad(c_cold, offsetof(Cold, out_cont_probe), SsaType::Ptr(ca_ocp));
  auto ih_ocp = cb.BeginIf("htc.eco", cb.IsNotNullPtr(ocp));
  const SsaValueId cnext =
      cb.LoadAt(c_next, cb.ZExt(c_match32, SsaType::I64()), SsaType::U32(), 4);
  auto ih_cw = cb.BeginIf("htc.ecw", cb.ICmp(SsaCmpPred::kNe, cnext, c_nil32),
                          {}, SsaBranchHint::kUnlikely);
  const SsaValueId occ =
      cb.DescLoad(c_cold, offsetof(Cold, out_cont_count), SsaType::Ptr(ca_occ));
  const SsaValueId ocn =
      cb.DescLoad(c_cold, offsetof(Cold, out_cont_next), SsaType::Ptr(ca_ocn));
  const SsaValueId cc = cb.Load(occ, SsaType::I64(), 8);
  cb.Store(occ, cb.Add(cc, c_one, SsaCheckMode::kNuw), 8);
  cb.StoreAt(ocp, cc, c_r32, 4);
  cb.StoreAt(ocn, cc, cnext, 4);
  cb.EndIf(ih_cw);
  cb.EndIf(ih_ocp);
  cb.Return();
  return parent.AddHelper(std::move(cb).Finish());
}

// Builds salted open-chaining composite probe kernels (`kTupleU128`,
// `kTupleMultiInt64`, `kTupleComposite`) via `LambSsaProgram`:
//   - 3-phase L1 micro-buffer MLP prefetch (`heads`, `salt`, `build_ptrs`) on
//     `kTupleU128` (`mask >= kPrefetchMinMask`, zero allocas)
//   - A5-2 compile-time unrolled 2-key / 3-key register paths on
//   `kTupleMultiInt64`
//   - Automatic `!alias.scope` / `!noalias` on every load and store.
std::optional<LambSsaProgram> BuildHtProbeCompositeSsa(
    JitHtProbeStage::Kernel kernel, string_view fn_name, uint8_t simd_w = 1U,
    bool enable_simd_phase_a = false) {
  using K = JitHtProbeStage::Kernel;
  using CCol = JitHtProbeStage::CompositeKeyCol;
  using CDesc = HtTupleHotCommon;
  using Cold = HtTupleColdCtx;

  const bool is_u128 = kernel == K::kTupleU128;
  const bool is_multi = kernel == K::kTupleMultiInt64;
  const bool is_comp = kernel == K::kTupleComposite;
  if (!is_u128 && !is_multi && !is_comp) return std::nullopt;

  LambSsaBuilder b(std::string(fn_name), SsaType::I64(), "tinylamb.ht_probe");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t a_cold = b.AddAliasDomain("cold", /*readonly=*/true);
  const uint8_t a_heads = b.AddAliasDomain("heads", /*readonly=*/true);
  const uint8_t a_next = b.AddAliasDomain("next", /*readonly=*/true);
  const uint8_t a_salt = b.AddAliasDomain("salt", /*readonly=*/true);
  const uint8_t a_bptrs = b.AddAliasDomain("build_ptrs", /*readonly=*/true);
  const uint8_t a_sel = b.AddAliasDomain("sel", /*readonly=*/true);
  const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t a_tuple = b.AddAliasDomain("build_tuple", /*readonly=*/true);
  const uint8_t a_op = b.AddAliasDomain("out_probe", /*readonly=*/false);
  const uint8_t a_ob = b.AddAliasDomain("out_build", /*readonly=*/false);
  const uint8_t a_scr = b.AddAliasDomain("scratch", /*readonly=*/false);

  const SsaValueId desc = b.AddParam(SsaParam{
      .name = "desc",
      .type = SsaType::Ptr(a_desc),
      .align = alignof(void*),
      // Keep deref_bytes=0: 5-array table layout exceeds 14 x86-64 GPRs when
      // descriptor loads hoist (13-20% %rsp) and LICM strips !alias.scope on
      // cold loads. Wave S2 K18 (2-pointer colocated table) removes this.
      .deref_bytes = 0,
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId cold = b.AddParam(SsaParam{
      .name = "cold",
      .type = SsaType::Ptr(a_cold),
      .align = alignof(void*),
      // Keep deref_bytes=0 here too: hoisting mode/out_probe/out_build across
      // the 5-array chain loop costs 3 GPRs (multi_i64 5.2% -> 13.5% %rsp).
      .deref_bytes = 0,
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId u128_flags =
      is_u128
          ? b.AddParam(SsaParam{.name = "spec_flags", .type = SsaType::I64()})
          : kInvalidSsaValue;

  auto ld_u64 = [&](uint32_t off) {
    return b.DescLoad(desc, off, SsaType::I64());
  };
  auto ld_ptr = [&](uint32_t off, uint8_t alias) {
    return b.DescLoad(desc, off, SsaType::Ptr(alias));
  };
  auto ld_cold_u64 = [&](uint32_t off) {
    return b.DescLoad(cold, off, SsaType::I64());
  };
  auto ld_cold_ptr = [&](uint32_t off, uint8_t alias) {
    return b.DescLoad(cold, off, SsaType::Ptr(alias));
  };
  const uint8_t a_ocp = b.AddAliasDomain("out_cont_probe", /*readonly=*/false);
  const uint8_t a_ocn = b.AddAliasDomain("out_cont_next", /*readonly=*/false);
  const uint8_t a_occ = b.AddAliasDomain("out_cont_count", /*readonly=*/false);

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
    const SsaValueId mode_v = ld_cold_u64(offsetof(Cold, mode));
    const SsaValueId mask_bits = b.Select(
        found, b.ConstI64(0b10011LL),
        b.Select(is_null, b.ConstI64(0b10100LL), b.ConstI64(0b11100LL)));
    const SsaValueId keep = b.Trunc(
        b.LShr(mask_bits, b.And(mode_v, b.ConstI64(7))), SsaType::Bool());
    auto ih_w = b.BeginIf("htc.ew", keep, std::array{SsaType::I64()});
    const SsaValueId r32 = b.Trunc(r, SsaType::U32());
    b.StoreAt(ld_cold_ptr(offsetof(Cold, out_probe), a_op), out_n, r32, 4);
    const SsaValueId is_pair = emit_mode_bit(mode_v, 0b10001LL);
    auto ih_b = b.BeginIf("htc.eb", is_pair);
    b.StoreAt(ld_cold_ptr(offsetof(Cold, out_build), a_ob), out_n, match32, 4);
    auto ih_c = b.BeginIf("htc.ec", found);
    // Keep continuation push inline here: passing `cold` + `next` into a
    // `preserve_most` call inside the 5-array loop spills both pointers
    // (multi_i64 5.2% -> 11.5% %rsp). Wave S2 K18 removes this pressure.
    const SsaValueId ocp = ld_cold_ptr(offsetof(Cold, out_cont_probe), a_ocp);
    auto ih_ocp = b.BeginIf("htc.eco", b.IsNotNullPtr(ocp));
    const SsaValueId cnext =
        b.LoadAt(ld_ptr(offsetof(CDesc, next), a_next),
                 b.ZExt(match32, SsaType::I64()), SsaType::U32(), 4);
    auto ih_cw = b.BeginIf("htc.ecw", b.ICmp(SsaCmpPred::kNe, cnext, c_nil32),
                           {}, SsaBranchHint::kUnlikely);
    const SsaValueId occ = ld_cold_ptr(offsetof(Cold, out_cont_count), a_occ);
    const SsaValueId cc = b.Load(occ, SsaType::I64(), 8);
    b.Store(occ, b.Add(cc, c_one, SsaCheckMode::kNuw), 8);
    b.StoreAt(ocp, cc, r32, 4);
    b.StoreAt(ld_cold_ptr(offsetof(Cold, out_cont_next), a_ocn), cc, cnext, 4);
    b.EndIf(ih_cw);
    b.EndIf(ih_ocp);
    b.EndIf(ih_c);
    b.EndIf(ih_b);
    const SsaValueId next_n = b.Add(out_n, c_one, SsaCheckMode::kNuw);
    b.BeginElse(ih_w, std::array{next_n});
    return b.EndIf(ih_w, std::array{out_n})[0];
  };

  if (is_u128) {
    // Three-phase L1 micro-buffer probe (A3-3 / L7 MLP pipelining) with
    // caller-supplied 4 KiB L1 scratch (zero allocas, zero ring overhead).
    const SsaValueId scr =
        ld_ptr(offsetof(HtTupleU128Desc, amac_scratch), a_scr);
    const SsaValueId mbuf_h = b.Gep(scr, b.ConstI64(kTupleU128MbufHOff), 1);
    const SsaValueId mbuf_pr = b.Gep(scr, b.ConstI64(kTupleU128MbufPrOff), 1);
    const SsaValueId mbuf_h32 = b.Gep(scr, b.ConstI64(kTupleU128MbufH32Off), 1);
    const SsaValueId tile_len = b.Sub(end, begin);
    // L28: 3-bit `SsaSpecBits` control flags (cap 8 variants):
    // bit 0 = has_sel, bit 1 = has_nulls, bit 2 = do_pf.
    const SsaValueId f_has_sel =
        b.ICmp(SsaCmpPred::kNe, b.And(u128_flags, b.ConstI64(kU128FlagHasSel)),
               c_zero);
    const SsaValueId f_has_nulls =
        b.ICmp(SsaCmpPred::kNe,
               b.And(u128_flags, b.ConstI64(kU128FlagHasNulls)), c_zero);
    const SsaValueId do_pf = b.ICmp(
        SsaCmpPred::kNe, b.And(u128_flags, b.ConstI64(kU128FlagDoPf)), c_zero);

    // Pass A: on specialized `SsaSpecBits` variants with `!has_sel &&
    // !has_nulls`, hash with `<W x i64>` SIMD `HashCombine64(HashInt64(k0),
    // HashInt64(k1))` and skip `mbuf_pr` traffic across Passes A/B/C. Generic
    // keeps only the scalar loop so its Tier B compile stays well under 30 ms.
    auto emit_scalar_phase_a = [&]() {
      auto hl = b.BeginLoop(SsaRegionKind::kLoopVec, "u128.h", c_zero, tile_len,
                            {}, 1, 0, 0, true, true);
      const SsaValueId hidx = hl.iv;
      const SsaValueId hr = b.Add(ld_u64(offsetof(CDesc, begin)), hidx);
      auto ih_s = b.BeginIf("htc.sel", f_has_sel, std::array{SsaType::I64()});
      const SsaValueId sr = b.ZExt(
          b.LoadAt(ld_ptr(offsetof(CDesc, sel), a_sel), hr, SsaType::U32(), 4),
          SsaType::I64());
      b.BeginElse(ih_s, std::array{sr});
      const SsaValueId hpr = b.EndIf(ih_s, std::array{hr})[0];
      const SsaValueId his_nr =
          b.And(f_has_sel, b.ICmp(SsaCmpPred::kEq, hpr, c_null_row));
      auto ih_hn =
          b.BeginIf("u128.hn", f_has_nulls, std::array{SsaType::Bool()});
      auto ih_hn0 = b.BeginIf("u128.n0", his_nr, std::array{SsaType::Bool()});
      b.BeginElse(ih_hn0, std::array{b.ConstBool(true)});
      const auto hn0 = b.EndIf(
          ih_hn0,
          std::array{b.LoadBit(ld_ptr(offsetof(HtTupleU128Desc, null0), a_in),
                               hpr, 1, /*maybe_absent=*/true)});
      auto ih_hn1 = b.BeginIf("u128.n1", hn0[0], std::array{SsaType::Bool()});
      b.BeginElse(ih_hn1, std::array{b.ConstBool(true)});
      const auto hn1 = b.EndIf(
          ih_hn1,
          std::array{b.LoadBit(ld_ptr(offsetof(HtTupleU128Desc, null1), a_in),
                               hpr, 1, /*maybe_absent=*/true)});
      b.BeginElse(ih_hn, std::array{hn1[0]});
      const auto his_null = b.EndIf(ih_hn, std::array{his_nr});
      auto ih_hh = b.BeginIf("u128.hh", his_null[0],
                             std::array{SsaType::U32(), SsaType::I64()},
                             SsaBranchHint::kUnlikely);
      b.BeginElse(ih_hh, std::array{c_nil32, c_zero});
      const SsaValueId hk0 =
          b.LoadAt(ld_ptr(offsetof(HtTupleU128Desc, col0), a_in), hpr,
                   SsaType::I64(), 8);
      const SsaValueId hk1 =
          b.LoadAt(ld_ptr(offsetof(HtTupleU128Desc, col1), a_in), hpr,
                   SsaType::I64(), 8);
      const SsaValueId hh = b.HashCombine64(b.HashInt64(hk0), b.HashInt64(hk1));
      auto ih_hpf = b.BeginIf("u128.hpf", do_pf);
      const SsaValueId hbucket = b.And(hh, ld_u64(offsetof(CDesc, mask)));
      b.Prefetch(b.Gep(ld_ptr(offsetof(CDesc, heads), a_heads), hbucket, 4),
                 false, 1);
      b.EndIf(ih_hpf);
      const auto hres =
          b.EndIf(ih_hh, std::array{b.Trunc(hpr, SsaType::U32()), hh});
      b.StoreAt(mbuf_pr, hidx, hres[0], 4);
      b.StoreAt(mbuf_h, hidx, hres[1], 8);
      (void)b.EndLoop(hl, {});
    };
    const SsaValueId any_sel_or_null = b.Or(f_has_sel, f_has_nulls);
    if (enable_simd_phase_a) {
      auto ih_fast = b.BeginIf("u128.fast", b.Not(any_sel_or_null));
      {
        // Guard non-empty tile and load `col0`/`col1` inside each loop so
        // entry never pins `col0`/`col1`/`begin`/`end` across all 4 passes.
        auto ih_ne =
            b.BeginIf("u128.ne", b.ICmp(SsaCmpPred::kNe, tile_len, c_zero));
        SsaValueId tail_beg = c_zero;
        if (simd_w >= 2U) {
          tail_beg =
              b.And(tile_len, b.ConstI64(~static_cast<int64_t>(simd_w - 1U)));
          auto hvl = b.BeginLoop(SsaRegionKind::kLoopVec, "u128.hv", c_zero,
                                 tail_beg, {}, simd_w, 0, 0, true, true);
          const SsaValueId hv_row =
              b.Add(ld_u64(offsetof(CDesc, begin)), hvl.iv);
          const SsaValueId vk0 =
              b.LoadAt(ld_ptr(offsetof(HtTupleU128Desc, col0), a_in), hv_row,
                       SsaType::I64(simd_w), 8);
          const SsaValueId vk1 =
              b.LoadAt(ld_ptr(offsetof(HtTupleU128Desc, col1), a_in), hv_row,
                       SsaType::I64(simd_w), 8);
          const SsaValueId vh =
              b.HashCombine64(b.HashInt64(vk0), b.HashInt64(vk1));
          b.StoreAt(mbuf_h, hvl.iv, vh, 8);
          (void)b.EndLoop(hvl, {});
        }
        auto htl = b.BeginLoop(SsaRegionKind::kLoopVec, "u128.ht", tail_beg,
                               tile_len, {}, 1, 0, 0, true, true);
        const SsaValueId ht_row = b.Add(ld_u64(offsetof(CDesc, begin)), htl.iv);
        const SsaValueId tk0 =
            b.LoadAt(ld_ptr(offsetof(HtTupleU128Desc, col0), a_in), ht_row,
                     SsaType::I64(), 8);
        const SsaValueId tk1 =
            b.LoadAt(ld_ptr(offsetof(HtTupleU128Desc, col1), a_in), ht_row,
                     SsaType::I64(), 8);
        const SsaValueId th =
            b.HashCombine64(b.HashInt64(tk0), b.HashInt64(tk1));
        b.StoreAt(mbuf_h, htl.iv, th, 8);
        (void)b.EndLoop(htl, {});
        auto ih_pf = b.BeginIf("u128.pf", do_pf);
        const SsaValueId pf_mask = ld_u64(offsetof(CDesc, mask));
        const SsaValueId pf_heads = ld_ptr(offsetof(CDesc, heads), a_heads);
        auto pfl = b.BeginLoop(SsaRegionKind::kLoopVec, "u128.hpf", c_zero,
                               tile_len, {}, 1, 0, 0, true, true);
        const SsaValueId ph = b.LoadAt(mbuf_h, pfl.iv, SsaType::I64(), 8);
        b.Prefetch(b.Gep(pf_heads, b.And(ph, pf_mask), 4), false, 1);
        (void)b.EndLoop(pfl, {});
        b.EndIf(ih_pf);
        b.EndIf(ih_ne);
      }
      b.BeginElse(ih_fast);
      emit_scalar_phase_a();
      b.EndIf(ih_fast);
    } else {
      emit_scalar_phase_a();
    }

    // Pass B: resolve `heads[bucket]` and prefetch `salt[h32]` + `bptrs[h32]`.
    auto dl = b.BeginLoop(SsaRegionKind::kLoopVec, "u128.hd", c_zero, tile_len,
                          {}, 1, 0, 0, true, true);
    const SsaValueId didx = dl.iv;
    SsaValueId dskip = kInvalidSsaValue;
    if (enable_simd_phase_a) {
      auto ih_dskip =
          b.BeginIf("u128.hds", any_sel_or_null, std::array{SsaType::Bool()});
      b.BeginElse(ih_dskip,
                  std::array{b.ICmp(SsaCmpPred::kEq,
                                    b.LoadAt(mbuf_pr, didx, SsaType::U32(), 4),
                                    c_nil32)});
      dskip = b.EndIf(ih_dskip, std::array{b.ConstBool(false)})[0];
    } else {
      dskip = b.ICmp(SsaCmpPred::kEq,
                     b.LoadAt(mbuf_pr, didx, SsaType::U32(), 4), c_nil32);
    }
    auto ih_hd = b.BeginIf("u128.hdg", dskip, std::array{SsaType::U32()},
                           SsaBranchHint::kUnlikely);
    b.BeginElse(ih_hd, std::array{c_nil32});
    const SsaValueId dh = b.LoadAt(mbuf_h, didx, SsaType::I64(), 8);
    const SsaValueId dbucket = b.And(dh, ld_u64(offsetof(CDesc, mask)));
    const SsaValueId dh32 = b.LoadAt(ld_ptr(offsetof(CDesc, heads), a_heads),
                                     dbucket, SsaType::U32(), 4);
    auto ih_epf = b.BeginIf(
        "u128.epf", b.And(do_pf, b.ICmp(SsaCmpPred::kNe, dh32, c_nil32)));
    const SsaValueId dh64 = b.ZExt(dh32, SsaType::I64());
    b.Prefetch(b.Gep(ld_ptr(offsetof(CDesc, salt), a_salt), dh64, 2), false, 1);
    b.Prefetch(b.Gep(ld_ptr(offsetof(CDesc, build_ptrs), a_bptrs), dh64,
                     sizeof(void*)),
               false, 1);
    b.EndIf(ih_epf);
    const auto dres = b.EndIf(ih_hd, std::array{dh32});
    b.StoreAt(mbuf_h32, didx, dres[0], 4);
    (void)b.EndLoop(dl, {});

    // Pass C: walk salted chains and emit (zero hash regs live).
    auto rl = b.BeginLoop(SsaRegionKind::kLoopVec, "u128.r", c_zero, tile_len,
                          std::array{c_zero}, 1, 0, 0, true, true);
    const SsaValueId idx = rl.iv;
    SsaValueId pr32 = kInvalidSsaValue;
    SsaValueId is_null = kInvalidSsaValue;
    if (enable_simd_phase_a) {
      auto ih_pr_sel =
          b.BeginIf("u128.ps", any_sel_or_null, std::array{SsaType::U32()});
      b.BeginElse(ih_pr_sel,
                  std::array{b.LoadAt(mbuf_pr, idx, SsaType::U32(), 4)});
      pr32 =
          b.EndIf(ih_pr_sel,
                  std::array{b.Trunc(b.Add(ld_u64(offsetof(CDesc, begin)), idx),
                                     SsaType::U32())})[0];
      is_null = b.And(any_sel_or_null, b.ICmp(SsaCmpPred::kEq, pr32, c_nil32));
    } else {
      pr32 = b.LoadAt(mbuf_pr, idx, SsaType::U32(), 4);
      is_null = b.ICmp(SsaCmpPred::kEq, pr32, c_nil32);
    }
    const SsaValueId h32 = b.LoadAt(mbuf_h32, idx, SsaType::U32(), 4);
    auto ih_pr = b.BeginIf("u128.pr", b.ICmp(SsaCmpPred::kEq, h32, c_nil32),
                           std::array{SsaType::U32()});
    b.BeginElse(ih_pr, std::array{c_nil32});
    const SsaValueId h_val = b.LoadAt(mbuf_h, idx, SsaType::I64(), 8);
    const SsaValueId ws_v = b.Trunc(
        b.LShr(h_val, b.ConstI64(HashSpec::kSaltShift)), SsaType::U16());
    const SsaValueId pr = b.ZExt(pr32, SsaType::I64());
    auto wl = b.BeginWhile("htc.ch", std::array{h32, c_nil32});
    const SsaValueId cur32 = wl.carried[0];
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, cur32, c_nil32),
              std::array{cur32, c_nil32});
    const SsaValueId cur64 = b.ZExt(cur32, SsaType::I64());
    const SsaValueId esalt = b.LoadAt(ld_ptr(offsetof(CDesc, salt), a_salt),
                                      cur64, SsaType::U16(), 2);
    auto ih_eq = b.BeginIf("htc.eq", b.ICmp(SsaCmpPred::kEq, esalt, ws_v));
    const SsaValueId bptr =
        b.LoadAt(ld_ptr(offsetof(CDesc, build_ptrs), a_bptrs), cur64,
                 SsaType::Ptr(a_tuple), 8);
    const SsaValueId b0 =
        load_unaligned_u64(bptr, ld_u64(offsetof(HtTupleU128Desc, off0)));
    const SsaValueId b1 =
        load_unaligned_u64(bptr, ld_u64(offsetof(HtTupleU128Desc, off1)));
    const SsaValueId k0_v = b.LoadAt(
        ld_ptr(offsetof(HtTupleU128Desc, col0), a_in), pr, SsaType::I64(), 8);
    const SsaValueId k1_v = b.LoadAt(
        ld_ptr(offsetof(HtTupleU128Desc, col1), a_in), pr, SsaType::I64(), 8);
    const SsaValueId eq =
        b.ICmp(SsaCmpPred::kEq, b.Or(b.Xor(k0_v, b0), b.Xor(k1_v, b1)), c_zero);
    b.BreakIf(eq, std::array{cur32, cur32});
    b.EndIf(ih_eq);
    const SsaValueId nxt32 = b.LoadAt(ld_ptr(offsetof(CDesc, next), a_next),
                                      cur64, SsaType::U32(), 4);
    const auto chain_m = b.EndLoop(wl, std::array{nxt32, c_nil32});
    const auto match32 = b.EndIf(ih_pr, std::array{chain_m[1]});
    const SsaValueId next_n =
        emit_mode_out(b.Add(ld_u64(offsetof(CDesc, begin)), idx), match32[0],
                      is_null, rl.carried[0]);
    const auto r_out = b.EndLoop(rl, std::array{next_n});
    b.Return(r_out[0]);
    return std::move(b).Finish();
  }

  // `kTupleMultiInt64` and `kTupleComposite` row loop (kept on desc
  // deref_bytes=0 so 5-array fields stay reloaded rather than spilling).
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
  b.Prefetch(
      b.Gep(ld_ptr(offsetof(CDesc, build_ptrs), a_bptrs), cur64, sizeof(void*)),
      false, 1);
  const SsaValueId esalt =
      b.LoadAt(ld_ptr(offsetof(CDesc, salt), a_salt), cur64, SsaType::U16(), 2);
  auto ih_eq = b.BeginIf("htc.eq", b.ICmp(SsaCmpPred::kEq, esalt, ws));
  if (is_multi) {
    const SsaValueId bptr =
        b.LoadAt(ld_ptr(offsetof(CDesc, build_ptrs), a_bptrs), cur64,
                 SsaType::Ptr(a_tuple), 8);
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
    const SsaValueId bp = b.LoadAt(ld_ptr(offsetof(CDesc, build_ptrs), a_bptrs),
                                   cur64, SsaType::Ptr(a_tuple), 8);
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

// K17: Monomorphic `kStarStepDirect` specialized over
// `(has_active_in, has_row_map, has_key_nulls, invert_anti, has_out_build)`.
// Computes each key once per row (via caller-provided L1 `mbuf` on L2/L3) and
// eliminates every runtime pointer/flag branch for absent optional arguments.
std::optional<LambSsaProgram> BuildHtProbeStarStepDirectSpecSsa(
    uint8_t spec_bits, string_view fn_name) {
  using Desc = HtProbeDesc;
  const bool has_active = (spec_bits & 1U) != 0U;
  const bool has_map = (spec_bits & 2U) != 0U;
  const bool has_nulls = (spec_bits & 4U) != 0U;
  const bool invert_anti = (spec_bits & 8U) != 0U;
  const bool has_out_build = (spec_bits & 16U) != 0U;
  const bool may_be_null = has_map || has_nulls;
  const bool track_null_state = may_be_null && has_out_build && invert_anti;

  LambSsaBuilder b(std::string(fn_name), SsaType::I64(), "tinylamb.ht_probe");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t a_table = b.AddAliasDomain("table", /*readonly=*/true);
  const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t a_op = b.AddAliasDomain("out_probe", /*readonly=*/false);
  const uint8_t a_ob = b.AddAliasDomain("out_build", /*readonly=*/false);
  const uint8_t a_mbuf = b.AddAliasDomain("mbuf", /*readonly=*/false);

  const SsaValueId desc = b.AddParam(SsaParam{
      .name = "desc",
      .type = SsaType::Ptr(a_desc),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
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

  const SsaValueId table = load_ptr(offsetof(Desc, table), a_table);
  const SsaValueId p0 = load_u64(offsetof(Desc, param0));
  const SsaValueId p1 = load_u64(offsetof(Desc, param1));
  const SsaValueId keys = load_ptr(offsetof(Desc, keys), a_in);
  const SsaValueId begin = load_u64(offsetof(Desc, begin));
  const SsaValueId end = load_u64(offsetof(Desc, end));
  const SsaValueId out_probe_e = load_ptr(offsetof(Desc, out_probe), a_op);
  const SsaValueId out_build_e = has_out_build
                                     ? load_ptr(offsetof(Desc, out_build), a_ob)
                                     : kInvalidSsaValue;
  const SsaValueId mbuf_e = load_ptr(offsetof(Desc, mbuf), a_mbuf);
  const SsaValueId c_zero = b.ConstI64(0);
  const SsaValueId c_one = b.ConstI64(1);
  const SsaValueId c_nil32 = b.ConstI(SsaType::U32(), -1);
  const SsaValueId c_zero32 = b.ConstI(SsaType::U32(), 0);
  const SsaValueId c_null_row32 =
      b.ConstI(SsaType::U32(), static_cast<int64_t>(kNullRowIndex));
  const SsaValueId active_in =
      has_active ? load_ptr(offsetof(Desc, active_in), a_in) : kInvalidSsaValue;
  const SsaValueId row_map =
      has_map ? load_ptr(offsetof(Desc, key_row_map), a_in) : kInvalidSsaValue;
  const SsaValueId key_nulls =
      has_nulls ? load_ptr(offsetof(Desc, key_nulls), a_in) : kInvalidSsaValue;

  auto emit_key_at = [&](SsaValueId p) -> std::pair<SsaValueId, SsaValueId> {
    const SsaValueId logical =
        has_active
            ? b.ZExt(b.LoadAt(active_in, p, SsaType::U16(), 2), SsaType::I64())
            : p;
    SsaValueId row = logical;
    SsaValueId is_nr = b.ConstBool(false);
    if (has_map) {
      const SsaValueId r32 = b.LoadAt(row_map, logical, SsaType::U32(), 4);
      is_nr = b.ICmp(SsaCmpPred::kEq, r32, c_null_row32);
      row = b.ZExt(r32, SsaType::I64());
    }
    SsaValueId is_null = is_nr;
    if (has_nulls) {
      if (has_map) {
        auto ih_nr = b.BeginIf("htp.nr", is_nr, std::array{SsaType::Bool()});
        b.BeginElse(ih_nr, std::array{b.ConstBool(true)});
        is_null =
            b.EndIf(ih_nr, std::array{b.LoadBit(key_nulls, row, 1, false)})[0];
      } else {
        is_null = b.LoadBit(key_nulls, row, 1, false);
      }
    }
    if (!may_be_null) {
      return {b.ConstBool(false), b.LoadAt(keys, row, SsaType::I64(), 8)};
    }
    auto ih_k = b.BeginIf("htp.k", is_null, std::array{SsaType::I64()});
    b.BeginElse(ih_k, std::array{c_zero});
    const SsaValueId kv = b.LoadAt(keys, row, SsaType::I64(), 8);
    return {is_null, b.EndIf(ih_k, std::array{kv})[0]};
  };

  auto emit_keep_hit = [&](SsaValueId p, SsaValueId h32,
                           SsaValueId n_cur) -> SsaValueId {
    b.StoreAt(out_probe_e, n_cur, b.Trunc(p, SsaType::U16()), 2);
    if (has_out_build) {
      b.StoreAt(out_build_e, n_cur, h32, 4);
    }
    return b.Add(n_cur, c_one, SsaCheckMode::kNuw);
  };

  auto emit_keep_miss = [&](SsaValueId p, bool write_build_zero,
                            SsaValueId n_cur) -> SsaValueId {
    b.StoreAt(out_probe_e, n_cur, b.Trunc(p, SsaType::U16()), 2);
    if (has_out_build && write_build_zero) {
      b.StoreAt(out_build_e, n_cur, c_zero32, 4);
    }
    return b.Add(n_cur, c_one, SsaCheckMode::kNuw);
  };

  auto emit_lookup_and_store = [&](SsaValueId p, SsaValueId slot,
                                   SsaValueId n_cur) -> SsaValueId {
    const SsaValueId h32 = b.LoadAt(table, slot, SsaType::U32(), 4);
    const SsaValueId is_hit = b.ICmp(SsaCmpPred::kNe, h32, c_nil32);
    if (!invert_anti) {
      auto ih = b.BeginIf("htp.hit", is_hit, std::array{SsaType::I64()});
      const SsaValueId nn = emit_keep_hit(p, h32, n_cur);
      b.BeginElse(ih, std::array{nn});
      return b.EndIf(ih, std::array{n_cur})[0];
    }
    auto ih = b.BeginIf("htp.miss", b.Not(is_hit), std::array{SsaType::I64()});
    const SsaValueId nn = emit_keep_miss(p, /*write_build_zero=*/true, n_cur);
    b.BeginElse(ih, std::array{nn});
    return b.EndIf(ih, std::array{n_cur})[0];
  };

  auto ih_go = b.BeginIf("htp.body", b.ICmp(SsaCmpPred::kULt, begin, end),
                         std::array{SsaType::I64()}, SsaBranchHint::kLikely);
  const SsaValueId is_l1 = b.ICmp(SsaCmpPred::kULt, p1, b.ConstI64(16383));
  auto ih_sz = b.BeginIf("htp.l1", is_l1, std::array{SsaType::I64()});
  {
    // L1 path: single pass, one key extraction per row, zero mbuf traffic.
    auto sl = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.s", begin, end,
                          std::array{c_zero}, 1, 0, 0, true, true);
    const auto [is_null, key] = emit_key_at(sl.iv);
    auto emit_nonnull = [&](SsaValueId n_cur) -> SsaValueId {
      const SsaValueId slot = b.Sub(key, p0);
      auto ih_rng =
          b.BeginIf("da.rng", b.ICmp(SsaCmpPred::kULe, slot, p1),
                    std::array{SsaType::I64()}, SsaBranchHint::kLikely);
      const SsaValueId hn = emit_lookup_and_store(sl.iv, slot, n_cur);
      b.BeginElse(ih_rng, std::array{hn});
      const SsaValueId oob_n =
          invert_anti ? emit_keep_miss(sl.iv, /*write_build_zero=*/true, n_cur)
                      : n_cur;
      return b.EndIf(ih_rng, std::array{oob_n})[0];
    };
    SsaValueId nn = sl.carried[0];
    if (may_be_null) {
      auto ih_n = b.BeginIf("htp.n", is_null, std::array{SsaType::I64()},
                            SsaBranchHint::kUnlikely);
      const SsaValueId null_n =
          invert_anti
              ? emit_keep_miss(sl.iv, /*write_build_zero=*/false, sl.carried[0])
              : sl.carried[0];
      b.BeginElse(ih_n, std::array{null_n});
      nn = b.EndIf(ih_n, std::array{emit_nonnull(sl.carried[0])})[0];
    } else {
      nn = emit_nonnull(sl.carried[0]);
    }
    const SsaValueId n_s = b.EndLoop(sl, std::array{nn})[0];
    b.BeginElse(ih_sz, std::array{n_s});
  }
  {
    // L2/L3 path: Pass 1 extracts `(slot[, state])` once per row into L1
    // `mbuf`; Pass 2 prefetches `table[slot_ahead]` and probes.
    const SsaValueId mbuf = mbuf_e;
    const SsaValueId mbuf_state =
        may_be_null ? b.Gep(mbuf, b.ConstI64(kProbeMicroBufRows), 8)
                    : kInvalidSsaValue;
    auto k1 = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.k1", begin, end, {}, 1,
                          0, 0, true, true);
    const SsaValueId k_idx = b.Sub(k1.iv, begin);
    const auto [is_null, key] = emit_key_at(k1.iv);
    const SsaValueId slot = b.Sub(key, p0);
    if (may_be_null) {
      const SsaValueId ok =
          b.And(b.Not(is_null), b.ICmp(SsaCmpPred::kULe, slot, p1));
      b.StoreAt(mbuf, k_idx, b.Select(ok, slot, c_zero), 8);
      const SsaValueId st =
          track_null_state ? b.Select(is_null, b.ConstI(SsaType::U8(), 2),
                                      b.Select(ok, b.ConstI(SsaType::U8(), 0),
                                               b.ConstI(SsaType::U8(), 1)))
                           : b.Select(ok, b.ConstI(SsaType::U8(), 0),
                                      b.ConstI(SsaType::U8(), 1));
      b.StoreAt(mbuf_state, k_idx, st, 1);
    } else {
      b.StoreAt(mbuf, k_idx, slot, 8);
    }
    (void)b.EndLoop(k1, {});

    auto pl = b.BeginLoop(SsaRegionKind::kLoopVec, "htp.p", begin, end,
                          std::array{c_zero}, 1, 0, 0, true, true);
    const SsaValueId idx = b.Sub(pl.iv, begin);
    const SsaValueId ahead =
        b.Add(pl.iv, b.ConstI64(JitHtProbeStage::kPrefetchRows));
    const SsaValueId pf_r =
        b.Select(b.ICmp(SsaCmpPred::kULt, ahead, end), ahead, pl.iv);
    const SsaValueId pf_slot =
        b.LoadAt(mbuf, b.Sub(pf_r, begin), SsaType::I64(), 8);
    SsaValueId nn = pl.carried[0];
    if (may_be_null) {
      b.Prefetch(b.Gep(table, pf_slot, 4), false, 1);
      const SsaValueId st = b.LoadAt(mbuf_state, idx, SsaType::U8(), 1);
      const SsaValueId ok =
          b.ICmp(SsaCmpPred::kEq, st, b.ConstI(SsaType::U8(), 0));
      auto ih_ok = b.BeginIf("da.rng", ok, std::array{SsaType::I64()},
                             SsaBranchHint::kLikely);
      const SsaValueId slot_l = b.LoadAt(mbuf, idx, SsaType::I64(), 8);
      const SsaValueId hn = emit_lookup_and_store(pl.iv, slot_l, pl.carried[0]);
      b.BeginElse(ih_ok, std::array{hn});
      SsaValueId miss_n = pl.carried[0];
      if (invert_anti) {
        if (track_null_state) {
          b.StoreAt(out_probe_e, pl.carried[0], b.Trunc(pl.iv, SsaType::U16()),
                    2);
          auto ih_wn = b.BeginIf("htp.wn", b.ICmp(SsaCmpPred::kNe, st,
                                                  b.ConstI(SsaType::U8(), 2)));
          b.StoreAt(out_build_e, pl.carried[0], c_zero32, 4);
          b.EndIf(ih_wn);
          miss_n = b.Add(pl.carried[0], c_one, SsaCheckMode::kNuw);
        } else {
          miss_n =
              emit_keep_miss(pl.iv, /*write_build_zero=*/false, pl.carried[0]);
        }
      }
      nn = b.EndIf(ih_ok, std::array{miss_n})[0];
    } else {
      const SsaValueId pf_safe =
          b.Select(b.ICmp(SsaCmpPred::kULe, pf_slot, p1), pf_slot, c_zero);
      b.Prefetch(b.Gep(table, pf_safe, 4), false, 1);
      const SsaValueId slot_l = b.LoadAt(mbuf, idx, SsaType::I64(), 8);
      auto ih_ok =
          b.BeginIf("da.rng", b.ICmp(SsaCmpPred::kULe, slot_l, p1),
                    std::array{SsaType::I64()}, SsaBranchHint::kLikely);
      const SsaValueId hn = emit_lookup_and_store(pl.iv, slot_l, pl.carried[0]);
      b.BeginElse(ih_ok, std::array{hn});
      const SsaValueId miss_n =
          invert_anti
              ? emit_keep_miss(pl.iv, /*write_build_zero=*/true, pl.carried[0])
              : pl.carried[0];
      nn = b.EndIf(ih_ok, std::array{miss_n})[0];
    }
    const SsaValueId n_p = b.EndLoop(pl, std::array{nn})[0];
    const SsaValueId body_n = b.EndIf(ih_sz, std::array{n_p})[0];
    b.BeginElse(ih_go, std::array{body_n});
    b.Return(b.EndIf(ih_go, std::array{c_zero})[0]);
  }
  return std::move(b).Finish();
}

// K17: Monomorphic `kTupleComposite` specialized over `num_keys` (1..8),
// per-key `(code_bytes, has_null, has_remap)`, `has_sel`, `mode`, and
// `has_cont`. Unrolls both key extraction and chain-walk equality with zero
// inner loops or `code_bytes` dispatch branches.
std::optional<LambSsaProgram> BuildHtProbeCompositeSpecSsa(
    uint64_t spec_key, string_view fn_name) {
  using M = JitHtProbeStage::CompositeMode;
  using CCol = JitHtProbeStage::CompositeKeyCol;
  using CDesc = HtTupleHotCommon;
  using Cold = HtTupleColdCtx;

  const CompositeSpec spec = DecodeCompositeSpecKey(spec_key);
  if (spec.num_keys == 0U || spec.num_keys > kMaxSpecializedCompositeKeys) {
    return std::nullopt;
  }
  const bool is_pair = spec.mode == M::kInner || spec.mode == M::kProbeOuter;
  const bool need_null_flag = spec.mode == M::kNullAwareAnti;
  const bool use_scratch = spec.num_keys > 4U;
  bool any_i64 = false;
  for (uint32_t k = 0; k < spec.num_keys; ++k) {
    const uint8_t cb = spec.keys[k].code_bytes;
    if (cb != 1U && cb != 2U && cb != 4U && cb != 8U) return std::nullopt;
    if (cb == 8U) any_i64 = true;
  }

  LambSsaBuilder b(std::string(fn_name), SsaType::I64(), "tinylamb.ht_probe");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t a_cold = b.AddAliasDomain("cold", /*readonly=*/true);
  const uint8_t a_heads = b.AddAliasDomain("heads", /*readonly=*/true);
  const uint8_t a_next = b.AddAliasDomain("next", /*readonly=*/true);
  const uint8_t a_salt = b.AddAliasDomain("salt", /*readonly=*/true);
  const uint8_t a_bptrs = b.AddAliasDomain("build_ptrs", /*readonly=*/true);
  const uint8_t a_sel = b.AddAliasDomain("sel", /*readonly=*/true);
  const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t a_tuple = b.AddAliasDomain("build_tuple", /*readonly=*/true);
  const uint8_t a_op = b.AddAliasDomain("out_probe", /*readonly=*/false);
  const uint8_t a_ob = b.AddAliasDomain("out_build", /*readonly=*/false);
  const uint8_t a_scr = b.AddAliasDomain("scratch", /*readonly=*/false);

  const SsaValueId desc = b.AddParam(SsaParam{
      .name = "desc",
      .type = SsaType::Ptr(a_desc),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(sizeof(HtTupleCompositeDesc)),
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId cold = b.AddParam(SsaParam{
      .name = "cold",
      .type = SsaType::Ptr(a_cold),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(sizeof(Cold)),
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });
  const uint32_t h_cont =
      (is_pair && spec.has_cont) ? AddTupleContSlowHelper(b) : 0U;

  auto ld_u64 = [&](uint32_t off) {
    return b.DescLoad(desc, off, SsaType::I64());
  };
  auto ld_ptr = [&](uint32_t off, uint8_t alias) {
    return b.DescLoad(desc, off, SsaType::Ptr(alias));
  };
  auto ld_cold_ptr = [&](uint32_t off, uint8_t alias) {
    return b.DescLoad(cold, off, SsaType::Ptr(alias));
  };

  const SsaValueId c_zero = b.ConstI64(0);
  const SsaValueId c_one = b.ConstI64(1);
  const SsaValueId c_nil32 = b.ConstI(SsaType::U32(), -1);
  const SsaValueId c_nil64 =
      b.ConstI64(static_cast<int64_t>(std::numeric_limits<uint32_t>::max()));
  const SsaValueId c_null_row = b.ConstI64(static_cast<int64_t>(kNullRowIndex));
  const SsaValueId c_corrupt = b.ConstI64(static_cast<int64_t>(SIZE_MAX));

  const SsaValueId heads_e = ld_ptr(offsetof(CDesc, heads), a_heads);
  const SsaValueId next_e = ld_ptr(offsetof(CDesc, next), a_next);
  const SsaValueId salt_e = ld_ptr(offsetof(CDesc, salt), a_salt);
  const SsaValueId bptrs_e = ld_ptr(offsetof(CDesc, build_ptrs), a_bptrs);
  const SsaValueId mask_e = ld_u64(offsetof(CDesc, mask));
  const SsaValueId sel_e =
      spec.has_sel ? ld_ptr(offsetof(CDesc, sel), a_sel) : kInvalidSsaValue;
  const SsaValueId begin = ld_u64(offsetof(CDesc, begin));
  const SsaValueId end = ld_u64(offsetof(CDesc, end));
  const SsaValueId kcols =
      ld_ptr(offsetof(HtTupleCompositeDesc, key_cols), a_in);
  const SsaValueId scr =
      use_scratch ? ld_ptr(offsetof(HtTupleCompositeDesc, scratch), a_scr)
                  : kInvalidSsaValue;
  const SsaValueId out_probe_e = ld_cold_ptr(offsetof(Cold, out_probe), a_op);
  const SsaValueId out_build_e =
      is_pair ? ld_cold_ptr(offsetof(Cold, out_build), a_ob) : kInvalidSsaValue;

  auto emit_spec_mode_out = [&](SsaValueId r, SsaValueId match32,
                                SsaValueId is_null,
                                SsaValueId out_n) -> SsaValueId {
    const SsaValueId found = b.ICmp(SsaCmpPred::kNe, match32, c_nil32);
    auto emit_write = [&](SsaValueId n_cur) -> SsaValueId {
      const SsaValueId r32 = b.Trunc(r, SsaType::U32());
      b.StoreAt(out_probe_e, n_cur, r32, 4);
      if (is_pair) {
        b.StoreAt(out_build_e, n_cur, match32, 4);
        if (spec.has_cont) {
          auto ih_c = b.BeginIf("htc.ec", found);
          (void)b.CallInternal(h_cont, std::array{cold, next_e, r32, match32},
                               SsaType::Void());
          b.EndIf(ih_c);
        }
      }
      return b.Add(n_cur, c_one, SsaCheckMode::kNuw);
    };

    if (spec.mode == M::kProbeOuter) {
      return emit_write(out_n);
    }
    const SsaValueId keep =
        (spec.mode == M::kInner || spec.mode == M::kSemi)
            ? found
            : (spec.mode == M::kAnti ? b.Not(found)
                                     : b.And(b.Not(is_null), b.Not(found)));
    auto ih_w = b.BeginIf("htc.ew", keep, std::array{SsaType::I64()});
    const SsaValueId next_n = emit_write(out_n);
    b.BeginElse(ih_w, std::array{next_n});
    return b.EndIf(ih_w, std::array{out_n})[0];
  };

  array<SsaValueId, kMaxSpecializedCompositeKeys> build_offs_e{};
  array<SsaValueId, kMaxSpecializedCompositeKeys> build_codes_e{};
  for (uint32_t k = 0; k < spec.num_keys; ++k) {
    const CompositeKeySpec& ks = spec.keys[k];
    const SsaValueId cp = b.Gep(kcols, b.ConstI64(k), sizeof(CCol));
    if (ks.code_bytes == 8U) {
      build_offs_e[k] =
          b.ZExt(b.Load(b.Gep(cp, b.ConstI64(offsetof(CCol, build_offset)), 1),
                        SsaType::U32(), 4),
                 SsaType::I64());
    } else {
      build_codes_e[k] =
          b.Load(b.Gep(cp, b.ConstI64(offsetof(CCol, build_codes)), 1),
                 SsaType::Ptr(a_in), 8);
    }
  }

  auto rl = b.BeginLoop(SsaRegionKind::kLoopVec, "htc.r", begin, end,
                        std::array{c_zero}, 1, 0, 0, true, true);
  const SsaValueId r = rl.iv;
  SsaValueId pr = r;
  vector<LambSsaBuilder::IfHandle> null_ifs;
  const array<SsaType, 2> null_res_tys{SsaType::Bool(), SsaType::U32()};
  const array<SsaValueId, 2> null_res_val{b.ConstBool(true), c_nil32};
  const array<SsaType, 1> u32_res_tys{SsaType::U32()};
  const array<SsaValueId, 1> u32_res_val{c_nil32};
  const auto res_tys = need_null_flag ? span<const SsaType>(null_res_tys)
                                      : span<const SsaType>(u32_res_tys);
  const auto res_null = need_null_flag ? span<const SsaValueId>(null_res_val)
                                       : span<const SsaValueId>(u32_res_val);

  if (spec.has_sel) {
    pr = b.ZExt(b.LoadAt(sel_e, r, SsaType::U32(), 4), SsaType::I64());
    auto ih_nr = b.BeginIf("htc.nr", b.ICmp(SsaCmpPred::kEq, pr, c_null_row),
                           res_tys, SsaBranchHint::kUnlikely);
    b.BeginElse(ih_nr, res_null);
    null_ifs.push_back(ih_nr);
  }

  array<SsaValueId, kMaxSpecializedCompositeKeys> key_vals{};
  SsaValueId h_val = c_zero;
  SsaValueId km = b.ConstBool(false);
  bool seen_remap = false;

  for (uint32_t k = 0; k < spec.num_keys; ++k) {
    const CompositeKeySpec& ks = spec.keys[k];
    const SsaValueId kcol_p = b.Gep(kcols, b.ConstI64(k), sizeof(CCol));
    if (ks.has_null) {
      const SsaValueId knbm =
          b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, null_bm)), 1),
                 SsaType::Ptr(a_in), 8);
      const SsaValueId cnull = b.LoadBit(knbm, pr, 1, /*maybe_absent=*/false);
      auto ih_n = b.BeginIf("htc.kn", cnull, res_tys, SsaBranchHint::kUnlikely);
      b.BeginElse(ih_n, res_null);
      null_ifs.push_back(ih_n);
    }

    const SsaValueId kdata =
        b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, data)), 1),
               SsaType::Ptr(a_in), 8);
    SsaValueId val_k = c_zero;
    SsaValueId hash_k = c_zero;
    if (ks.code_bytes == 8U) {
      val_k = b.LoadAt(kdata, pr, SsaType::I64(), 8);
      hash_k = seen_remap ? b.Select(km, c_zero, b.HashInt64(val_k))
                          : b.HashInt64(val_k);
    } else {
      const SsaValueId raw_c =
          ks.code_bytes == 1U
              ? b.ZExt(b.LoadAt(kdata, pr, SsaType::U8(), 1), SsaType::I64())
              : (ks.code_bytes == 2U
                     ? b.ZExt(b.LoadAt(kdata, pr, SsaType::U16(), 2),
                              SsaType::I64())
                     : b.ZExt(b.LoadAt(kdata, pr, SsaType::U32(), 4),
                              SsaType::I64()));
      const SsaValueId dsz =
          b.ZExt(b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, dict_size)), 1),
                        SsaType::U32(), 4),
                 SsaType::I64());
      auto ih_cr = b.BeginIf("htc.crm", b.ICmp(SsaCmpPred::kUGe, raw_c, dsz),
                             {}, SsaBranchHint::kUnlikely);
      b.Return(c_corrupt);
      b.EndIf(ih_cr);

      SsaValueId bcode = raw_c;
      if (ks.has_remap) {
        const SsaValueId kremap =
            b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, remap)), 1),
                   SsaType::Ptr(a_in), 8);
        bcode =
            b.ZExt(b.LoadAt(kremap, raw_c, SsaType::U32(), 4), SsaType::I64());
        const SsaValueId cm =
            seen_remap ? b.Or(km, b.ICmp(SsaCmpPred::kEq, bcode, c_nil64))
                       : b.ICmp(SsaCmpPred::kEq, bcode, c_nil64);
        auto ih_hit = b.BeginIf(
            "htc.chit", cm,
            std::array{SsaType::I64(), SsaType::I64(), SsaType::Bool()},
            SsaBranchHint::kUnlikely);
        b.BeginElse(ih_hit, std::array{c_nil64, c_zero, b.ConstBool(true)});
        const SsaValueId kdhash =
            b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, dict_hashes)), 1),
                   SsaType::Ptr(a_in), 8);
        const SsaValueId dh = b.LoadAt(kdhash, bcode, SsaType::I64(), 8);
        const auto hit_v =
            b.EndIf(ih_hit, std::array{bcode, dh, b.ConstBool(false)});
        val_k = hit_v[0];
        hash_k = hit_v[1];
        km = hit_v[2];
        seen_remap = true;
      } else if (seen_remap) {
        auto ih_hit = b.BeginIf("htc.chit", km,
                                std::array{SsaType::I64(), SsaType::I64()},
                                SsaBranchHint::kUnlikely);
        b.BeginElse(ih_hit, std::array{bcode, c_zero});
        const SsaValueId kdhash =
            b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, dict_hashes)), 1),
                   SsaType::Ptr(a_in), 8);
        const SsaValueId dh = b.LoadAt(kdhash, bcode, SsaType::I64(), 8);
        const auto hit_v = b.EndIf(ih_hit, std::array{bcode, dh});
        val_k = hit_v[0];
        hash_k = hit_v[1];
      } else {
        const SsaValueId kdhash =
            b.Load(b.Gep(kcol_p, b.ConstI64(offsetof(CCol, dict_hashes)), 1),
                   SsaType::Ptr(a_in), 8);
        val_k = bcode;
        hash_k = b.LoadAt(kdhash, bcode, SsaType::I64(), 8);
      }
    }

    if (use_scratch) {
      b.StoreAt(scr, b.ConstI64(k), val_k, 8);
    } else {
      key_vals[k] = val_k;
    }
    h_val = k == 0U ? hash_k : b.HashCombine64(h_val, hash_k);
  }

  auto emit_chain_probe = [&]() -> SsaValueId {
    const SsaValueId bucket = b.And(h_val, mask_e);
    const SsaValueId ws = b.Trunc(
        b.LShr(h_val, b.ConstI64(HashSpec::kSaltShift)), SsaType::U16());
    const SsaValueId head32 = b.LoadAt(heads_e, bucket, SsaType::U32(), 4);
    auto wl = b.BeginWhile("htc.ch", std::array{head32, c_nil32});
    const SsaValueId cur32 = wl.carried[0];
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, cur32, c_nil32),
              std::array{cur32, c_nil32});
    const SsaValueId cur64 = b.ZExt(cur32, SsaType::I64());
    b.Prefetch(b.Gep(bptrs_e, cur64, sizeof(void*)), false, 1);
    const SsaValueId esalt = b.LoadAt(salt_e, cur64, SsaType::U16(), 2);
    auto ih_eq = b.BeginIf("htc.eq", b.ICmp(SsaCmpPred::kEq, esalt, ws));
    const SsaValueId bptr =
        any_i64 ? b.LoadAt(bptrs_e, cur64, SsaType::Ptr(a_tuple), 8)
                : kInvalidSsaValue;
    vector<LambSsaBuilder::IfHandle> eq_ifs;
    for (uint32_t k = 0; k < spec.num_keys; ++k) {
      const CompositeKeySpec& ks = spec.keys[k];
      const SsaValueId wv =
          use_scratch ? b.LoadAt(scr, b.ConstI64(k), SsaType::I64(), 8)
                      : key_vals[k];
      SsaValueId gv = c_zero;
      if (ks.code_bytes == 8U) {
        gv = b.Load(b.Gep(bptr, build_offs_e[k], 1), SsaType::I64(),
                    /*align=*/1);
      } else {
        gv = b.ZExt(b.LoadAt(build_codes_e[k], cur64, SsaType::U32(), 4),
                    SsaType::I64());
      }
      if (k + 1U < spec.num_keys) {
        eq_ifs.push_back(b.BeginIf("htc.eqk", b.ICmp(SsaCmpPred::kEq, wv, gv)));
      } else {
        b.BreakIf(b.ICmp(SsaCmpPred::kEq, wv, gv), std::array{cur32, cur32});
      }
    }
    for (auto it = eq_ifs.rbegin(); it != eq_ifs.rend(); ++it) {
      b.EndIf(*it);
    }
    b.EndIf(ih_eq);
    const SsaValueId nxt32 = b.LoadAt(next_e, cur64, SsaType::U32(), 4);
    return b.EndLoop(wl, std::array{nxt32, c_nil32})[1];
  };

  SsaValueId match32 = c_nil32;
  if (seen_remap) {
    auto ih_pr = b.BeginIf("htc.pr", km, std::array{SsaType::U32()},
                           SsaBranchHint::kUnlikely);
    b.BeginElse(ih_pr, std::array{c_nil32});
    match32 = b.EndIf(ih_pr, std::array{emit_chain_probe()})[0];
  } else {
    match32 = emit_chain_probe();
  }

  SsaValueId is_null = b.ConstBool(false);
  for (auto it = null_ifs.rbegin(); it != null_ifs.rend(); ++it) {
    if (need_null_flag) {
      const auto merged = b.EndIf(*it, std::array{is_null, match32});
      is_null = merged[0];
      match32 = merged[1];
    } else {
      match32 = b.EndIf(*it, std::array{match32})[0];
    }
  }

  const SsaValueId next_n =
      emit_spec_mode_out(r, match32, is_null, rl.carried[0]);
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
    prog = BuildHtProbeCompositeSsa(k, spec.sym, simd_w);
  } else if (spec.is_insert_build) {
    prog = BuildHtInsertBuildSsa(StageProgram::BuildHtInsertBuild(spec.layout),
                                 spec.sym, simd_w);
  } else {
    prog = BuildHtProbeSsa(StageProgram::BuildHtProbe(spec.layout, spec.out),
                           spec.sym, simd_w);
  }
  if (!prog) return nullptr;
  // Micro-buffers are explicitly constructed over caller-provided L1 stack
  // arrays (zero JIT allocas); only `kFlatPairs` currently allocates the
  // 2 KiB `amac_scratch_base` arena (pointer-chasing `u128`/`composite`/
  // `multi_i64` wait on Wave S2 K18). Keeping L25 off elsewhere avoids
  // double-wrapping `star_step_direct`'s hand-built mbuf/prefetch loops
  // (26 allocas, 14.1% rsp) and `u128`'s explicit 3-phase L1 micro-buffer.
  LambSsaOptOptions opt;
  opt.target_vec_lanes_64 = simd_w;
  opt.enable_micro_buffer = (k == JitHtProbeStage::Kernel::kFlatPairs);
  opt.allow_stack_scratch = false;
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

// K17 specialized cache for `kStarStepDirect` (keyed by tier_opt(3) | bits(5),
// completely injective). Runs the already-compiled generic kernel once per
// `(epoch, key)` before compiling the specialized module so cold 1-batch probes
// pay zero extra compile latency and generic never hits `compiled>0&&exec==0`.
class StarStepDirectSpecCache {
 public:
  static constexpr size_t kSlotCount = 256U;

  [[nodiscard]] CompiledModPtr LookupOrAcquire(uint8_t spec_bits) noexcept {
    if (!JitInt64Kernels::Available() || IsJitProcessExiting()) return nullptr;
    try {
      JitCompileTier tier = JitCompileTier::kTierA;
      const uint8_t tier_opt = ResolveProbeTierOpt(&tier);
      const uint16_t key =
          static_cast<uint16_t>((tier_opt << 5U) | (spec_bits & 31U));
      if (CompiledModPtr hit = cache_.Lookup(key)) return hit;
      const uint64_t epoch = g_jit_reclaim_epoch.load(kAcq);
      if (seen_epoch_[key].load(kAcq) != epoch) {
        seen_epoch_[key].store(epoch, kRel);
        return nullptr;
      }
      if (FailedEpochSuppressed(failed_epoch_[key].load(kAcq), epoch) ||
          !HasJitCompileBudget() || IsStatementCanceledOrExpired()) {
        return nullptr;
      }
      auto compile = [this, key, spec_bits, tier, epoch]() -> CompiledModPtr {
        if (IsJitProcessExiting()) return nullptr;
        auto h = cache_.GetOrCompile(
            key,
            [spec_bits, tier]() -> CompiledModPtr {
              InitializeLlvm();
              const auto feats = tier != JitCompileTier::kTierD
                                     ? TryGetHostTargetFeaturesLE()
                                     : std::nullopt;
              const uint8_t simd_w = static_cast<uint8_t>(
                  feats ? SimdLaneWidth64(*feats, PreferJitVectorWidth()) : 1U);
              const string_view sym = kStarDirectSpecSyms[spec_bits & 31U];
              auto prog = BuildHtProbeStarStepDirectSpecSsa(spec_bits, sym);
              if (!prog) return nullptr;
              LambSsaOptOptions opt;
              opt.target_vec_lanes_64 = simd_w;
              auto mod = CompileLambSsaProgram(*prog, tier, sym, opt);
              if (mod && tier != JitCompileTier::kTierD) {
                jit_detail::RecordMonomorphicProbeSpecStats(mod);
              }
              return mod;
            },
            kChargedBytesOf);
        if (!h ||
            h->LookupRaw(kStarDirectSpecSyms[spec_bits & 31U]) == nullptr) {
          if (!IsJitProcessExiting()) {
            failed_epoch_[key].store(epoch, kRel);
          }
          return nullptr;
        }
        return h;
      };
      if (!CanRunAsyncJit()) return compile();
      if (!inflight_[key].exchange(true, std::memory_order_acq_rel)) {
        const bool ok = SubmitAsyncJitTask([this, compile, key]() noexcept {
          try {
            if (!IsJitProcessExiting()) (void)compile();
          } catch (...) {
          }
          inflight_[key].store(false, std::memory_order_release);
        });
        if (!ok) {
          inflight_[key].store(false, std::memory_order_release);
        } else {
          RecordAsyncTierSubmit();
        }
      }
      return nullptr;
    } catch (...) {
      return nullptr;
    }
  }

 private:
  SingleflightJitCache<uint16_t, CompiledModPtr> cache_{64U, size_t{8} << 20};
  array<std::atomic<uint64_t>, kSlotCount> seen_epoch_{};
  array<std::atomic<uint64_t>, kSlotCount> failed_epoch_{};
  array<std::atomic<bool>, kSlotCount> inflight_{};
};

// K17 specialized cache for `kTupleComposite` (1..8 keys, injective 43-bit
// key).
class CompositeSpecCache {
 public:
  static constexpr size_t kMaxSeenEntries = 1024U;

  [[nodiscard]] CompiledModPtr LookupOrAcquire(
      uint64_t spec_key, string_view* out_sym,
      array<char, 64>* sym_buf) noexcept {
    if (!JitInt64Kernels::Available() || IsJitProcessExiting()) return nullptr;
    try {
      const string_view sym = FormatCompositeSpecSym(spec_key, sym_buf);
      if (sym.empty()) return nullptr;
      SetOpt(out_sym, sym);
      if (CompiledModPtr hit = cache_.Lookup(spec_key)) return hit;
      const uint64_t epoch = g_jit_reclaim_epoch.load(kAcq);
      {
        std::scoped_lock lk(mu_);
        if (last_epoch_ != epoch) {
          seen_.clear();
          failed_.clear();
          last_epoch_ = epoch;
        }
        if (!seen_.contains(spec_key)) {
          if (seen_.size() >= kMaxSeenEntries) seen_.clear();
          seen_.insert(spec_key);
          return nullptr;
        }
        if (failed_.contains(spec_key)) return nullptr;
      }
      if (!HasJitCompileBudget() || IsStatementCanceledOrExpired()) {
        return nullptr;
      }
      const CompositeSpec spec = DecodeCompositeSpecKey(spec_key);
      const JitCompileTier tier = TierFromTierOpt(spec.tier_opt);
      auto compile = [this, spec_key, tier, epoch]() -> CompiledModPtr {
        if (IsJitProcessExiting()) return nullptr;
        array<char, 64> local_buf{};
        const string_view local_sym =
            FormatCompositeSpecSym(spec_key, &local_buf);
        if (local_sym.empty()) return nullptr;
        auto h = cache_.GetOrCompile(
            spec_key,
            [spec_key, tier, local_sym]() -> CompiledModPtr {
              InitializeLlvm();
              const auto feats = tier != JitCompileTier::kTierD
                                     ? TryGetHostTargetFeaturesLE()
                                     : std::nullopt;
              const uint8_t simd_w = static_cast<uint8_t>(
                  feats ? SimdLaneWidth64(*feats, PreferJitVectorWidth()) : 1U);
              auto prog = BuildHtProbeCompositeSpecSsa(spec_key, local_sym);
              if (!prog) return nullptr;
              LambSsaOptOptions opt;
              opt.target_vec_lanes_64 = simd_w;
              auto mod = CompileLambSsaProgram(*prog, tier, local_sym, opt);
              if (mod && tier != JitCompileTier::kTierD) {
                jit_detail::RecordMonomorphicProbeSpecStats(mod);
              }
              return mod;
            },
            kChargedBytesOf);
        if (!h || h->LookupRaw(local_sym) == nullptr) {
          if (!IsJitProcessExiting()) {
            std::scoped_lock lk(mu_);
            if (last_epoch_ == epoch) {
              if (failed_.size() >= kMaxSeenEntries) failed_.clear();
              failed_.insert(spec_key);
            }
          }
          return nullptr;
        }
        return h;
      };
      if (!CanRunAsyncJit()) return compile();
      bool submit = false;
      {
        std::scoped_lock lk(mu_);
        if (inflight_.insert(spec_key).second) submit = true;
      }
      if (submit) {
        const bool ok =
            SubmitAsyncJitTask([this, compile, spec_key]() noexcept {
              try {
                if (!IsJitProcessExiting()) (void)compile();
              } catch (...) {
              }
              std::scoped_lock lk(mu_);
              inflight_.erase(spec_key);
            });
        if (!ok) {
          std::scoped_lock lk(mu_);
          inflight_.erase(spec_key);
        } else {
          RecordAsyncTierSubmit();
        }
      }
      return nullptr;
    } catch (...) {
      return nullptr;
    }
  }

 private:
  SingleflightJitCache<uint64_t, CompiledModPtr> cache_{128U, size_t{16} << 20};
  std::mutex mu_;
  uint64_t last_epoch_{0};
  std::unordered_set<uint64_t> seen_;
  std::unordered_set<uint64_t> failed_;
  std::unordered_set<uint64_t> inflight_;
};

// L28 specialized cache for `kTupleU128` using `SsaSpecBits` (cap 8 variants
// over `has_sel | has_nulls | do_pf`, keyed injectively by tier_opt(3) |
// flags(3)). Warms 1 call on the generic kernel per `(epoch, key)` first.
class TupleU128SpecCache {
 public:
  static constexpr size_t kSlotCount = 64U;

  [[nodiscard]] CompiledModPtr LookupOrAcquire(uint8_t spec_flags) noexcept {
    if (!JitInt64Kernels::Available() || IsJitProcessExiting()) return nullptr;
    try {
      JitCompileTier tier = JitCompileTier::kTierA;
      const uint8_t tier_opt = ResolveProbeTierOpt(&tier);
      if (tier == JitCompileTier::kTierD) return nullptr;
      const uint8_t f = spec_flags & static_cast<uint8_t>(kU128SpecMask);
      const uint8_t key = static_cast<uint8_t>((tier_opt << 3U) | f);
      if (CompiledModPtr hit = cache_.Lookup(key)) return hit;
      const uint64_t epoch = g_jit_reclaim_epoch.load(kAcq);
      if (seen_epoch_[key].load(kAcq) != epoch) {
        seen_epoch_[key].store(epoch, kRel);
        return nullptr;
      }
      if (FailedEpochSuppressed(failed_epoch_[key].load(kAcq), epoch) ||
          !HasJitCompileBudget() || IsStatementCanceledOrExpired()) {
        return nullptr;
      }
      auto compile = [this, key, f, tier, epoch]() -> CompiledModPtr {
        if (IsJitProcessExiting()) return nullptr;
        auto h = cache_.GetOrCompile(
            key,
            [f, tier]() -> CompiledModPtr {
              InitializeLlvm();
              const auto feats = TryGetHostTargetFeaturesLE();
              const uint8_t simd_w = static_cast<uint8_t>(
                  feats ? SimdLaneWidth64(*feats, PreferJitVectorWidth()) : 1U);
              const string_view sym = kTupleU128SpecSyms[f];
              auto prog = BuildHtProbeCompositeSsa(
                  JitHtProbeStage::Kernel::kTupleU128, sym, simd_w,
                  /*enable_simd_phase_a=*/true);
              if (!prog) return nullptr;
              LambSsaOptOptions opt;
              opt.target_vec_lanes_64 = simd_w;
              opt.enable_micro_buffer = false;
              opt.allow_stack_scratch = false;
              opt.spec_bits = SsaSpecBits{
                  .flags_param = 2U, .mask = kU128SpecMask, .values = f};
              auto mod = CompileLambSsaProgram(*prog, tier, sym, opt);
              if (mod) {
                jit_detail::RecordMonomorphicProbeSpecStats(mod);
              }
              return mod;
            },
            kChargedBytesOf);
        if (!h || h->LookupRaw(kTupleU128SpecSyms[f]) == nullptr) {
          if (!IsJitProcessExiting()) {
            failed_epoch_[key].store(epoch, kRel);
          }
          return nullptr;
        }
        return h;
      };
      if (!CanRunAsyncJit()) return compile();
      if (!inflight_[key].exchange(true, std::memory_order_acq_rel)) {
        const bool ok = SubmitAsyncJitTask([this, compile, key]() noexcept {
          try {
            if (!IsJitProcessExiting()) (void)compile();
          } catch (...) {
          }
          inflight_[key].store(false, std::memory_order_release);
        });
        if (!ok) {
          inflight_[key].store(false, std::memory_order_release);
        } else {
          RecordAsyncTierSubmit();
        }
      }
      return nullptr;
    } catch (...) {
      return nullptr;
    }
  }

 private:
  SingleflightJitCache<uint8_t, CompiledModPtr> cache_{kSlotCount,
                                                       size_t{4} << 20};
  array<std::atomic<uint64_t>, kSlotCount> seen_epoch_{};
  array<std::atomic<uint64_t>, kSlotCount> failed_epoch_{};
  array<std::atomic<bool>, kSlotCount> inflight_{};
};

TupleU128SpecCache& TupleU128Specs() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const inst = new TupleU128SpecCache();
  return *inst;
}

StarStepDirectSpecCache& StarStepDirectSpecs() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const inst = new StarStepDirectSpecCache();
  return *inst;
}

CompositeSpecCache& CompositeSpecs() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const inst = new CompositeSpecCache();
  return *inst;
}
#endif  // TINYLAMB_HAS_LLVM

#ifdef TINYLAMB_HAS_LLVM
using TupleDescRetFn = uint64_t (*)(const void*, const void*);
using TupleU128DescRetFn = uint64_t (*)(const void*, const void*, uint64_t);
using InsertBuildVoidFn = void (*)(const void*, const void*);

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

template <typename Pin, typename Desc, typename Cold>
bool TryRunTupleProbeDesc(void* fn, bool match, const Pin& pin, size_t rows,
                          const Desc& desc, const Cold& cold, size_t* out,
                          const uint64_t* ccnt = nullptr,
                          size_t* out_cont_count = nullptr) noexcept {
  if (fn == nullptr || !match) return false;
  pin->RecordExecution(rows);
  const size_t n = static_cast<size_t>(
      CallJit(reinterpret_cast<TupleDescRetFn>(fn), &desc, &cold));
  SetOpt(out, n);
  if (ccnt != nullptr) SetOpt(out_cont_count, static_cast<size_t>(*ccnt));
  return true;
}
#endif

enum class CompositeKeyStatus : uint8_t { kOk, kNull, kMiss, kCorrupt };

std::pair<HtTupleHotCommon, HtTupleColdCtx> MakeTupleDescPair(
    JitHtProbeStage::CompositeMode mode, const uint32_t* heads,
    const uint32_t* next, const uint16_t* salt,
    const uint8_t* const* build_ptrs, size_t mask, const uint32_t* sel,
    size_t begin, size_t count, uint32_t* out_probe, uint32_t* out_build,
    uint32_t* out_cont_probe, uint32_t* out_cont_next,
    uint64_t* ccnt) noexcept {
  return {
      {heads, next, salt, build_ptrs, mask, sel, begin, begin + count},
      {U64(mode), out_probe, out_build, out_cont_probe, out_cont_next, ccnt}};
}

uint64_t LoadUnalignedU64(const uint8_t* p) noexcept {
  uint64_t v = 0;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

template <typename ExtractFn, typename EqFn>
size_t RunCompositeProbeTierC0(const HtTupleHotCommon& c,
                               const HtTupleColdCtx& cold,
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
    cold.out_probe[out_n] = static_cast<uint32_t>(r);
    if (is_pair) {
      cold.out_build[out_n] = match;
      if (found && cold.out_cont_probe != nullptr && c.next[match] != kNil32) {
        cold.out_cont_probe[cont_n] = static_cast<uint32_t>(r);
        cold.out_cont_next[cont_n] = c.next[match];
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
    alignas(64) array<uint64_t, kFlatPairsMbufWords> mbuf;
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
    auto* f = reinterpret_cast<InsertBuildVoidFn>(fn_);
    size_t total_occ = 0;
    bool any_dup = false;
    size_t def_head = SIZE_MAX, def_tail = SIZE_MAX;
    for (size_t off = begin; off < end; off += kProbeMicroBufRows) {
      const size_t chunk_end = std::min(end, off + kProbeMicroBufRows);
      array<uint64_t, 4> meta{SIZE_MAX, 0, SIZE_MAX, SIZE_MAX};
      const HtInsertBuildHotDesc desc{slots, mask,      entries, flat_keys,
                                      off,   chunk_end, limit,   mbuf.data()};
      const HtInsertBuildColdCtx cold{dedup ? 1ULL : 0ULL, meta.data()};
      CallJit(f, &desc, &cold);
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
  if (want_kernel && kernel_ == *want_kernel && count <= 65536U) {
    if (fn_ != nullptr && layout == StageProgram::HtLayout::kDirectArray) {
      alignas(64) array<uint64_t, kStarDirectMbufWords> mbuf;
      const uint8_t spec_bits = StarStepDirectSpecBits(
          active_in != nullptr, key_row_map != nullptr, key_nulls != nullptr,
          invert_anti, out_build_row != nullptr);
      CompiledModPtr spec_h = StarStepDirectSpecs().LookupOrAcquire(spec_bits);
      DescRetFn spec_f = spec_h != nullptr
                             ? reinterpret_cast<DescRetFn>(spec_h->LookupRaw(
                                   kStarDirectSpecSyms[spec_bits & 31U]))
                             : nullptr;
      auto* gen_f = reinterpret_cast<DescRetFn>(fn_);
      size_t total_n = 0;
      for (size_t off = 0; off < count; off += kProbeMicroBufRows) {
        const size_t chunk = std::min(count - off, kProbeMicroBufRows);
        const HtProbeDesc desc{.table = table_ptr,
                               .param0 = param0,
                               .param1 = param1,
                               .entries = entries,
                               .keys = keys,
                               .key_nulls = key_nulls,
                               .key_row_map = key_row_map,
                               .active_in = active_in,
                               .begin = off,
                               .end = off + chunk,
                               .invert_anti = invert_anti,
                               .out_probe = out_surv_pos + total_n,
                               .out_build = out_build_row != nullptr
                                                ? out_build_row + total_n
                                                : nullptr,
                               .mbuf = mbuf.data()};
        if (spec_f != nullptr) {
          spec_h->RecordExecution(chunk);
          total_n += static_cast<size_t>(CallJit(spec_f, &desc));
          continue;
        }
        pin_->RecordExecution(chunk);
        total_n += static_cast<size_t>(CallJit(gen_f, &desc));
      }
      return total_n;
    }
    size_t n = 0;
    if (TryRunProbeDesc(fn_, true, pin_, count,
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
  const auto [c, cold] = MakeTupleDescPair(
      mode, heads, next, salt, build_ptrs, mask, sel, begin, count, out_probe,
      out_build, out_cont_probe, out_cont_next, &ccnt);
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr && kernel_ == Kernel::kTupleU128) {
    const uint8_t spec_flags = static_cast<uint8_t>(
        (sel != nullptr ? kU128FlagHasSel : 0U) |
        ((null0 != nullptr || null1 != nullptr) ? kU128FlagHasNulls : 0U) |
        (mask >= JitHtProbeStage::kPrefetchMinMask ? kU128FlagDoPf : 0U));
    CompiledModPtr spec_h = TupleU128Specs().LookupOrAcquire(spec_flags);
    auto* spec_f = spec_h != nullptr
                       ? reinterpret_cast<TupleU128DescRetFn>(
                             spec_h->LookupRaw(kTupleU128SpecSyms[spec_flags]))
                       : nullptr;
    alignas(64) array<uint64_t, kTupleU128TotalScratchWords> scratch;
    auto* gen_f = reinterpret_cast<TupleU128DescRetFn>(fn_);
    size_t total_n = 0;
    for (size_t off = 0; off < count; off += kProbeMicroBufRows) {
      const size_t chunk = std::min(kProbeMicroBufRows, count - off);
      HtTupleHotCommon tile_c = c;
      tile_c.begin = begin + off;
      tile_c.end = begin + off + chunk;
      HtTupleColdCtx tile_cold = cold;
      if (tile_cold.out_probe != nullptr) tile_cold.out_probe += total_n;
      if (tile_cold.out_build != nullptr) tile_cold.out_build += total_n;
      const HtTupleU128Desc desc{
          tile_c, off0, off1,  col0,
          null0,  col1, null1, reinterpret_cast<uint8_t*>(scratch.data())};
      if (spec_f != nullptr) {
        spec_h->RecordExecution(chunk);
        total_n +=
            static_cast<size_t>(CallJit(spec_f, &desc, &tile_cold, spec_flags));
        continue;
      }
      pin_->RecordExecution(chunk);
      total_n +=
          static_cast<size_t>(CallJit(gen_f, &desc, &tile_cold, spec_flags));
    }
    SetOpt(out_cont_count, static_cast<size_t>(ccnt));
    return total_n;
  }
#endif
  uint64_t k0 = 0, k1 = 0;
  return RunCompositeProbeTierC0(
      c, cold, mode, out_cont_count,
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
  const auto [c, cold] = MakeTupleDescPair(
      mode, heads, next, salt, build_ptrs, mask, sel, begin, count, out_probe,
      out_build, out_cont_probe, out_cont_next, &ccnt);
#ifdef TINYLAMB_HAS_LLVM
  size_t n = 0;
  if (TryRunTupleProbeDesc(fn_, kernel_ == Kernel::kTupleMultiInt64, pin_,
                           count,
                           HtTupleMultiInt64Desc{c, num_keys, build_offsets,
                                                 cols, nulls, scratch.data()},
                           cold, &n, &ccnt, out_cont_count)) {
    return n;
  }
#endif
  return RunCompositeProbeTierC0(
      c, cold, mode, out_cont_count,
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
  const auto [c, cold] = MakeTupleDescPair(
      mode, heads, next, salt, build_ptrs, mask, sel, begin, count, out_probe,
      out_build, out_cont_probe, out_cont_next, &ccnt);
#ifdef TINYLAMB_HAS_LLVM
  size_t n = 0;
  const HtTupleCompositeDesc desc{c, num_keys, key_cols, scratch.data()};
  if (fn_ != nullptr && kernel_ == Kernel::kTupleComposite) {
    if (num_keys >= 1U && num_keys <= kMaxSpecializedCompositeKeys) {
      const uint8_t tier_opt = ResolveProbeTierOpt(nullptr);
      const uint64_t spec_key = MakeCompositeSpecKey(
          tier_opt, mode, key_cols, num_keys, sel, out_cont_probe);
      array<char, 64> sym_buf{};
      string_view sym;
      if (CompiledModPtr spec_h =
              CompositeSpecs().LookupOrAcquire(spec_key, &sym, &sym_buf)) {
        if (void* sfn = spec_h->LookupRaw(sym)) {
          if (TryRunTupleProbeDesc(sfn, true, spec_h, count, desc, cold, &n,
                                   &ccnt, out_cont_count)) {
            return n;
          }
        }
      }
    }
    if (TryRunTupleProbeDesc(fn_, true, pin_, count, desc, cold, &n, &ccnt,
                             out_cont_count)) {
      return n;
    }
  }
#endif
  constexpr uint32_t kNil32 = std::numeric_limits<uint32_t>::max();
  return RunCompositeProbeTierC0(
      c, cold, mode, out_cont_count,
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

namespace {

bool IsValidSwcScatterDesc(const SwcScatterDesc& desc) noexcept {
  if (desc.fanout_bits < SwcScatterDesc::kMinFanoutBits ||
      desc.fanout_bits > SwcScatterDesc::kMaxFanoutBits ||
      desc.bit_offset > 64U - desc.fanout_bits || desc.counts == nullptr ||
      desc.cursors == nullptr || desc.swc_lines == nullptr ||
      desc.swc_counts == nullptr) {
    return false;
  }
  return desc.count == 0U ||
         (desc.hashes != nullptr && desc.scattered_out != nullptr);
}

#ifdef TINYLAMB_HAS_LLVM

constexpr array<const char*, JitSwcScatterStage::kKernelCount> kSwcScatterSyms{{
    "tinylamb_swc_scatter_id",
    "tinylamb_swc_scatter_phys",
    "tinylamb_swc_scatter_bloom_id",
    "tinylamb_swc_scatter_bloom_phys",
}};

// L8b/L23: Builds a zero-alloca, zero-volatile, zero-FMF two-pass 64B SWC
// radix scatter kernel over caller-supplied buffers (`SwcScatterDesc`).
std::optional<LambSsaProgram> BuildSwcScatterSsa(bool has_bloom,
                                                 bool has_phys_rows,
                                                 string_view fn_name) {
  using Desc = SwcScatterDesc;
  LambSsaBuilder b(std::string(fn_name), SsaType::I64(), "tinylamb.swc");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t a_hashes = b.AddAliasDomain("hashes", /*readonly=*/true);
  const uint8_t a_phys = b.AddAliasDomain("phys_rows", /*readonly=*/true);
  const uint8_t a_bloom = b.AddAliasDomain("bloom_words", /*readonly=*/true);
  const uint8_t a_counts = b.AddAliasDomain("counts", /*readonly=*/false);
  const uint8_t a_cursors = b.AddAliasDomain("cursors", /*readonly=*/false);
  const uint8_t a_out = b.AddAliasDomain("scattered_out", /*readonly=*/false);
  const uint8_t a_lines = b.AddAliasDomain("swc_lines", /*readonly=*/false);
  const uint8_t a_sc = b.AddAliasDomain("swc_counts", /*readonly=*/false);
  const uint8_t a_rej = b.AddAliasDomain("out_rejected", /*readonly=*/false);

  const SsaValueId desc = b.AddParam(SsaParam{
      .name = "desc",
      .type = SsaType::Ptr(a_desc),
      .align = alignof(void*),
      .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
      .nonnull = true,
      .noalias = true,
      .readonly = true,
      .nocapture = true,
  });

  auto ld_u32_as_i64 = [&](uint32_t off) {
    return b.ZExt(b.DescLoad(desc, off, SsaType::U32()), SsaType::I64());
  };
  auto ld_u64 = [&](uint32_t off) {
    return b.DescLoad(desc, off, SsaType::I64());
  };
  auto ld_ptr = [&](uint32_t off, uint8_t alias) {
    return b.DescLoad(desc, off, SsaType::Ptr(alias));
  };

  const SsaValueId c_zero = b.ConstI64(0);
  const SsaValueId c_one = b.ConstI64(1);
  const SsaValueId c_thirtytwo = b.ConstI64(32);
  const SsaValueId c_zero_u32 = b.ConstI(SsaType::U32(), 0);
  const SsaValueId c_one_u32 = b.ConstI(SsaType::U32(), 1);
  const SsaValueId c_sixteen_u32 = b.ConstI(SsaType::U32(), Desc::kLineSlots);

  const SsaValueId counts = ld_ptr(offsetof(Desc, counts), a_counts);
  const SsaValueId cursors = ld_ptr(offsetof(Desc, cursors), a_cursors);
  const SsaValueId swc_counts = ld_ptr(offsetof(Desc, swc_counts), a_sc);

  {
    const SsaValueId fanout_z =
        b.Shl(c_one, ld_u32_as_i64(offsetof(Desc, fanout_bits)));
    auto zl = b.BeginLoop(SsaRegionKind::kLoopVec, "swc.zero", c_zero, fanout_z,
                          {}, 1, 0, 0, true, true);
    b.StoreAt(counts, zl.iv, c_zero_u32, 4);
    b.StoreAt(cursors, zl.iv, c_zero_u32, 4);
    b.StoreAt(swc_counts, zl.iv, c_zero_u32, 4);
    (void)b.EndLoop(zl, {});
    b.StoreAt(counts, fanout_z, c_zero_u32, 4);
  }

  auto store_rejected = [&](SsaValueId rej_u32) {
    const SsaValueId rej_p = ld_ptr(offsetof(Desc, out_rejected), a_rej);
    auto ih_r = b.BeginIf("swc.rej", b.IsNotNullPtr(rej_p));
    b.Store(rej_p, rej_u32, 4);
    b.EndIf(ih_r);
  };

  const SsaValueId count = ld_u32_as_i64(offsetof(Desc, count));
  auto ih_empty = b.BeginIf("swc.empty", b.ICmp(SsaCmpPred::kEq, count, c_zero),
                            {}, SsaBranchHint::kUnlikely);
  store_rejected(c_zero_u32);
  b.Return(c_zero);
  b.EndIf(ih_empty);

  const SsaValueId fanout =
      b.Shl(c_one, ld_u32_as_i64(offsetof(Desc, fanout_bits)));
  const SsaValueId bucket_mask = b.Sub(fanout, c_one);
  const SsaValueId bit_offset = ld_u32_as_i64(offsetof(Desc, bit_offset));
  const SsaValueId hashes = ld_ptr(offsetof(Desc, hashes), a_hashes);
  const SsaValueId bloom_words =
      has_bloom ? ld_ptr(offsetof(Desc, bloom_words), a_bloom)
                : kInvalidSsaValue;
  const SsaValueId bloom_mask =
      has_bloom ? ld_u64(offsetof(Desc, bloom_mask)) : kInvalidSsaValue;

  auto emit_bloom_ok = [&](SsaValueId h) -> SsaValueId {
    const SsaValueId widx = b.And(b.LShr(h, c_thirtytwo), bloom_mask);
    const SsaValueId w = b.LoadAt(bloom_words, widx, SsaType::I64(), 8);
    const SsaValueId bm = b.BloomWordMask(h);
    return b.ICmp(SsaCmpPred::kEq, b.And(w, bm), bm);
  };

  // Pass 1: per-bucket histogram (`counts[b + 1]++`).
  auto p1 = b.BeginLoop(SsaRegionKind::kLoopVec, "swc.p1", c_zero, count, {}, 1,
                        0, 0, true, true);
  const SsaValueId h1 = b.LoadAt(hashes, p1.iv, SsaType::I64(), 8);
  auto emit_hist = [&]() {
    const SsaValueId bi = b.Add(b.And(b.LShr(h1, bit_offset), bucket_mask),
                                c_one, SsaCheckMode::kNuw);
    const SsaValueId cv = b.LoadAt(counts, bi, SsaType::U32(), 4);
    b.StoreAt(counts, bi, b.Add(cv, c_one_u32, SsaCheckMode::kNuw), 4);
  };
  if (has_bloom) {
    auto ih_ok = b.BeginIf("swc.p1k", emit_bloom_ok(h1));
    emit_hist();
    b.EndIf(ih_ok);
  } else {
    emit_hist();
  }
  (void)b.EndLoop(p1, {});

  // Exclusive prefix sum into `cursors[0..fanout)` and inclusive offsets into
  // `counts[1..fanout]`. `counts[0]` remains 0 from `swc.zero`.
  auto ps = b.BeginLoop(SsaRegionKind::kLoopVec, "swc.ps", c_zero, fanout,
                        std::array{c_zero_u32}, 1, 0, 0, true, true);
  const SsaValueId next_idx = b.Add(ps.iv, c_one, SsaCheckMode::kNuw);
  const SsaValueId next_cnt = b.LoadAt(counts, next_idx, SsaType::U32(), 4);
  const SsaValueId running = ps.carried[0];
  const SsaValueId sum = b.Add(running, next_cnt, SsaCheckMode::kNuw);
  b.StoreAt(cursors, ps.iv, running, 4);
  b.StoreAt(counts, next_idx, sum, 4);
  const auto ps_out = b.EndLoop(ps, std::array{sum});

  const SsaValueId kept_ps = b.ZExt(ps_out[0], SsaType::I64());
  store_rejected(b.Trunc(b.Sub(count, kept_ps), SsaType::U32()));
  if (has_bloom) {
    auto ih_none =
        b.BeginIf("swc.none", b.ICmp(SsaCmpPred::kEq, kept_ps, c_zero), {},
                  SsaBranchHint::kUnlikely);
    b.Return(c_zero);
    b.EndIf(ih_none);
  }

  const SsaValueId phys_rows = has_phys_rows
                                   ? ld_ptr(offsetof(Desc, phys_rows), a_phys)
                                   : kInvalidSsaValue;
  const SsaValueId swc_lines = ld_ptr(offsetof(Desc, swc_lines), a_lines);

  // Pass 2: 64-byte SWC staging & portable 4 x <4 x u32> cache-line flushes.
  // Load all 4 vectors before forming `dst_ptr` so `line_ptr` dies before
  // `scattered_out`/`cursors[bk]` are loaded (keeps spills near 0%).
  auto p2 = b.BeginLoop(SsaRegionKind::kLoopVec, "swc.p2", c_zero, count, {}, 1,
                        0, 0, true, true);
  const SsaValueId h2 = b.LoadAt(hashes, p2.iv, SsaType::I64(), 8);
  auto emit_scatter = [&]() {
    const SsaValueId bk = b.And(b.LShr(h2, bit_offset), bucket_mask);
    const SsaValueId row = has_phys_rows
                               ? b.LoadAt(phys_rows, p2.iv, SsaType::U32(), 4)
                               : b.Trunc(p2.iv, SsaType::U32());
    const SsaValueId sc = b.LoadAt(swc_counts, bk, SsaType::U32(), 4);
    const SsaValueId line_ptr = b.Gep(swc_lines, bk, Desc::kLineSlots * 4U);
    b.StoreAt(line_ptr, b.ZExt(sc, SsaType::I64()), row, 4);
    const SsaValueId next_sc = b.Add(sc, c_one_u32, SsaCheckMode::kNuw);
    auto ih_fl =
        b.BeginIf("swc.fl", b.ICmp(SsaCmpPred::kEq, next_sc, c_sixteen_u32), {},
                  SsaBranchHint::kUnlikely);
    array<SsaValueId, 4> chunks{};
    for (int chunk = 0; chunk < 4; ++chunk) {
      chunks[chunk] =
          b.LoadAt(line_ptr, b.ConstI64(chunk * 4), SsaType::U32(4), 16U);
    }
    const SsaValueId cur =
        b.ZExt(b.LoadAt(cursors, bk, SsaType::U32(), 4), SsaType::I64());
    const SsaValueId dst_ptr =
        b.Gep(ld_ptr(offsetof(Desc, scattered_out), a_out), cur, 4U);
    for (int chunk = 0; chunk < 4; ++chunk) {
      b.StoreAt(dst_ptr, b.ConstI64(chunk * 4), chunks[chunk], 4U);
    }
    b.StoreAt(
        cursors, bk,
        b.Add(b.Trunc(cur, SsaType::U32()), c_sixteen_u32, SsaCheckMode::kNuw),
        4);
    b.StoreAt(swc_counts, bk, c_zero_u32, 4);
    b.BeginElse(ih_fl);
    b.StoreAt(swc_counts, bk, next_sc, 4);
    b.EndIf(ih_fl);
  };
  if (has_bloom) {
    auto ih_ok = b.BeginIf("swc.p2k", emit_bloom_ok(h2));
    emit_scatter();
    b.EndIf(ih_ok);
  } else {
    emit_scatter();
  }
  (void)b.EndLoop(p2, {});

  // Tail flush of partial 64B SWC lines (`0 < swc_counts[b] < 16`).
  const SsaValueId scattered_out_t =
      ld_ptr(offsetof(Desc, scattered_out), a_out);
  auto tf = b.BeginLoop(SsaRegionKind::kLoopVec, "swc.tf", c_zero, fanout, {},
                        1, 0, 0, true, true);
  const SsaValueId sc_t =
      b.ZExt(b.LoadAt(swc_counts, tf.iv, SsaType::U32(), 4), SsaType::I64());
  auto ih_tn = b.BeginIf("swc.tn", b.ICmp(SsaCmpPred::kNe, sc_t, c_zero));
  const SsaValueId cur_t =
      b.ZExt(b.LoadAt(cursors, tf.iv, SsaType::U32(), 4), SsaType::I64());
  const SsaValueId line_t = b.Gep(swc_lines, tf.iv, Desc::kLineSlots * 4U);
  const SsaValueId dst_t = b.Gep(scattered_out_t, cur_t, 4U);
  auto tcopy = b.BeginLoop(SsaRegionKind::kLoopVec, "swc.tc", c_zero, sc_t, {},
                           1, 0, 0, true, true);
  const SsaValueId tv = b.LoadAt(line_t, tcopy.iv, SsaType::U32(), 4);
  b.StoreAt(dst_t, tcopy.iv, tv, 4);
  (void)b.EndLoop(tcopy, {});
  b.StoreAt(cursors, tf.iv,
            b.Add(b.Trunc(cur_t, SsaType::U32()), b.Trunc(sc_t, SsaType::U32()),
                  SsaCheckMode::kNuw),
            4);
  b.StoreAt(swc_counts, tf.iv, c_zero_u32, 4);
  b.EndIf(ih_tn);
  (void)b.EndLoop(tf, {});

  // After `swc.tf`, `cursors[fanout - 1] == counts[fanout] == kept`, so
  // `counts` is dead across Pass 2 and tail flush (frees a callee-saved GPR).
  b.Return(b.ZExt(b.LoadAt(cursors, bucket_mask, SsaType::U32(), 4),
                  SsaType::I64()));
  return std::move(b).Finish();
}

CompiledModPtr EmitSwcScatterKernelModule(uint8_t kernel, JitCompileTier tier) {
  if (IsJitProcessExiting()) return nullptr;
  if (kernel >= JitSwcScatterStage::kKernelCount) return nullptr;
  InitializeLlvm();
  const auto feats = tier != JitCompileTier::kTierD
                         ? TryGetHostTargetFeaturesLE()
                         : std::nullopt;
  const uint8_t simd_w = static_cast<uint8_t>(
      feats ? SimdLaneWidth64(*feats, PreferJitVectorWidth()) : 1U);
  const bool has_bloom = (kernel & 2U) != 0U;
  const bool has_phys_rows = (kernel & 1U) != 0U;
  auto prog =
      BuildSwcScatterSsa(has_bloom, has_phys_rows, kSwcScatterSyms[kernel]);
  if (!prog) return nullptr;
  LambSsaOptOptions opt;
  opt.target_vec_lanes_64 = simd_w;
  opt.enable_micro_buffer = false;
  opt.allow_stack_scratch = false;
  return CompileLambSsaProgram(*prog, tier, kSwcScatterSyms[kernel], opt);
}

LazyKernelFamily& SwcScatterKernels() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const family = new LazyKernelFamily(
      kSwcScatterSyms, EmitSwcScatterKernelModule, JitCompileTier::kTierA);
  return *family;
}

#endif  // TINYLAMB_HAS_LLVM

}  // namespace

#ifdef TINYLAMB_HAS_LLVM
optional<JitSwcScatterStage> JitSwcScatterStage::Lookup(
    Kernel kernel) noexcept {
  const auto k = static_cast<uint8_t>(kernel);
  CompiledModPtr handle = SwcScatterKernels().Lookup(k);
  void* fn =
      handle ? handle->Lookup<void*>(SwcScatterKernels().Sym(k)) : nullptr;
  if (fn == nullptr) return std::nullopt;
  return JitSwcScatterStage(std::move(handle), kernel, fn);
}

optional<JitSwcScatterStage> JitSwcScatterStage::Acquire(
    Kernel kernel, bool allow_async_compile) noexcept {
  const auto k = static_cast<uint8_t>(kernel);
  CompiledModPtr handle = SwcScatterKernels().Acquire(k, allow_async_compile);
  void* fn =
      handle ? handle->Lookup<void*>(SwcScatterKernels().Sym(k)) : nullptr;
  if (fn == nullptr) return std::nullopt;
  return JitSwcScatterStage(std::move(handle), kernel, fn);
}
#else
optional<JitSwcScatterStage> JitSwcScatterStage::Lookup(Kernel) noexcept {
  return std::nullopt;
}
optional<JitSwcScatterStage> JitSwcScatterStage::Acquire(Kernel,
                                                         bool) noexcept {
  return std::nullopt;
}
#endif

size_t JitSwcScatterStage::Scatter(const SwcScatterDesc& desc) const noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const Kernel want = JitSwcScatterStage::SelectKernel(
      desc.bloom_words != nullptr, desc.phys_rows != nullptr);
  if (fn_ != nullptr && kernel_ == want && IsValidSwcScatterDesc(desc) &&
      (reinterpret_cast<uintptr_t>(desc.swc_lines) & 63U) == 0U) {
    pin_->RecordExecution(desc.count);
    return static_cast<size_t>(
        CallJit(reinterpret_cast<DescRetFn>(fn_), &desc));
  }
#endif
  return ScatterRowIndicesTierC0(desc);
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
