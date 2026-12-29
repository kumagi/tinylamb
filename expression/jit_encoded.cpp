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
#ifdef TINYLAMB_HAS_LLVM
struct EncDictFilterDesc {
  uint64_t code_bytes;
  const void* codes;
  const uint64_t* null_bm;
  const uint32_t* sel;
  const uint8_t* bitset;
  uint64_t dict_size;
  uint64_t count;
  uint32_t* out_rows;
};

struct EncDictProbeDesc {
  uint64_t code_bytes;
  const void* codes;
  const uint64_t* null_bm;
  const uint32_t* sel;
  const uint32_t* remap;
  uint64_t p_dict_size;
  const uint32_t* heads;
  uint64_t heads_size;
  uint64_t begin;
  uint64_t end;
  uint64_t invert_anti;
  uint32_t* out_probe;
  uint32_t* out_head;
};

struct EncFlUnpackDesc {
  const uint8_t* packed;
  uint64_t bit_width;
  uint64_t first_row;
  uint64_t base_u;
  uint64_t stride;
  uint64_t count;
  int64_t* out_vals;
};

struct EncRowRefGatherDesc {
  uint64_t ref_bytes;
  const void* refs;
  const uint64_t* ref_null_bm;
  const uint32_t* active_rows;
  const uint64_t* target_data;
  const uint64_t* target_null_bm;
  uint64_t target_rows;
  uint64_t count;
  uint64_t* out_vals;
  uint64_t* out_nulls;
};

struct EncStageRunDesc {
  const EncodedColRuntime* cols;
  const int64_t* lit_vals;
  const uint32_t* sel;
  uint64_t count;
  uint32_t* out_rows;
  uint64_t* out_vals;
  uint64_t* out_nulls;
};

struct EncStageRunExtDesc {
  EncStageRunDesc base;
  const uint64_t* active_mask;
  const EncodedRfRuntime* rfs;
};

constexpr const char* kEncDictU8Sym = "tinylamb_enc_dict_filter_u8";
constexpr const char* kEncDictU16U32Sym = "tinylamb_enc_dict_filter_u16_u32";
constexpr const char* kEncDictProbeSym = "tinylamb_enc_dict_probe";
constexpr const char* kEncFlUnpackSym = "tinylamb_enc_forbp_unpack_fl";
constexpr const char* kEncRowRefSym = "tinylamb_enc_rowref_gather";
constexpr const char* kEncStageSym = "tinylamb_encoded_stage";

struct EncStageCacheKey {
  LambScalar program;
  vector<StageProgram::EncodedReadSpec> specs;
  vector<StageProgram::EncodedRfSpec> rf_specs;
  bool is_filter{false};
  bool has_active_mask{false};
  uint8_t tier_opt{0};
  bool wp_all_unchecked{false};
  string guard_bits;
  bool operator==(const EncStageCacheKey&) const = default;
};

void BuildEncodedGuardKey(const LambScalar& program, bool is_filter,
                          JitCompileTier tier, const StageInputGuards* guards,
                          string* guard_bits, bool* wp_all_unchecked) {
  guard_bits->clear();
  *wp_all_unchecked = false;
  if (guards == nullptr || tier == JitCompileTier::kTierD) return;
  const bool has_nn = std::ranges::any_of(
      guards->not_null, [](const auto& g) noexcept { return g.value; });
  const bool has_bc = std::ranges::any_of(
      guards->bool_canonical, [](const auto& g) noexcept { return g.value; });
  const bool has_zm = std::ranges::any_of(
      guards->zone_maps,
      [](const auto& g) noexcept { return g.value != nullptr; });
  if (!has_nn && !has_bc && !has_zm && guards->frame_literals.empty()) return;
  const StageWpGuard wp = ComputeStageWpGuard(program);
  const bool wp_ok = wp.covers_all_checks && wp.SatisfiedBy(*guards) &&
                     (!wp.slots.empty() || !wp.frame_slots.empty() ||
                      !wp.param_guards.empty());
  auto pack = [](const StageOptResult& r, bool promote_wp) {
    string out;
    out.reserve(r.facts.size() + 1U);
    for (const auto& f : r.facts) {
      const uint8_t nb =
          (f.range_strength != FS::kNone && f.narrow_signed_bits > 0 &&
           f.narrow_signed_bits <= 32)
              ? static_cast<uint8_t>(
                    f.narrow_signed_bits <= 8U
                        ? 3U
                        : (f.narrow_signed_bits <= 16U ? 2U : 1U))
              : uint8_t{0};
      const bool fin_no_nan = f.range_strength != FS::kNone &&
                              !f.double_range.is_empty &&
                              f.double_range.IsFiniteNoNan();
      const bool no_nan = f.range_strength != FS::kNone &&
                          !f.double_range.is_empty &&
                          !f.double_range.may_be_nan;
      const uint8_t b = static_cast<uint8_t>(
          ((promote_wp || f.unchecked != FS::kNone) ? 1U : 0U) |
          ((promote_wp || f.date_range_check_free != FS::kNone) ? 2U : 0U) |
          (f.bool_canonical != FS::kNone ? 4U : 0U) |
          ((f.error_state == ErrorState::kNever &&
            f.error_strength != FS::kNone)
               ? 8U
               : 0U) |
          (nb << 4U) | (fin_no_nan ? 64U : 0U) | (no_nan ? 128U : 0U));
      out.push_back(static_cast<char>(b));
    }
    out.push_back(static_cast<char>((promote_wp || r.all_unchecked) ? 1U : 0U));
    return out;
  };
  const StageOptOptions opts{.root_true_only = is_filter};
  const StageOptResult cand_res = AnalyzeLambScalar(program, opts, *guards);
  if (!wp_ok && !has_nn && !has_bc && !cand_res.used_zone_map_guard) return;
  string cand = pack(cand_res, wp_ok);
  if (wp_ok || cand != pack(AnalyzeLambScalar(program, opts), false)) {
    *guard_bits = std::move(cand);
    *wp_all_unchecked = wp_ok;
  }
}

uint64_t HashEncodedProgram(const LambScalar& prog) noexcept {
  uint64_t h = SplitMix64Finalizer((uint64_t{prog.num_inputs} << 32U) ^
                                   uint64_t{prog.code.size()} ^
                                   (uint64_t{prog.num_frame_slots} << 16U));
  for (const auto& inst : prog.code) {
    const uint64_t w0 = U64(inst.kind) | (U64(inst.op) << 8U) |
                        (U64(inst.unary) << 16U) | (U64(inst.type) << 24U) |
                        (U64(inst.lhs) << 32U);
    h = SplitMix64Finalizer(h ^ w0);
    h = SplitMix64Finalizer(h ^ U64(inst.rhs));
  }
  for (const int64_t w : prog.imm_words) {
    h = SplitMix64Finalizer(h ^ U64(w));
  }
  for (const uint32_t e : prog.extra_operands) {
    h = SplitMix64Finalizer(h ^ U64(e));
  }
  return h;
}

struct EncStageCacheKeyHash {
  size_t operator()(const EncStageCacheKey& k) const noexcept {
    uint64_t h = SplitMix64Finalizer(HashEncodedProgram(k.program) ^
                                     (k.is_filter ? 1ULL : 0ULL) ^
                                     (uint64_t{k.tier_opt} << 2U) ^
                                     (k.wp_all_unchecked ? 1ULL << 10U : 0ULL));
    if (!k.guard_bits.empty()) {
      h = SplitMix64Finalizer(h ^ U64(std::hash<string_view>{}(k.guard_bits)));
    }
    for (const auto& s : k.specs) {
      const uint64_t pack =
          U64(s.kind) | (U64(s.width_spec) << 8U) | (U64(s.is_f64) << 16U) |
          (U64(s.is_slice) << 17U) | (U64(s.is_unsigned) << 18U) |
          (U64(s.fastlanes) << 19U) | (U64(s.msb_first) << 20U) |
          (U64(s.has_nulls) << 21U) | (U64(s.const_is_null) << 22U) |
          (U64(s.unit_stride) << 23U) | (U64(s.zero_first_row) << 24U);
      h = SplitMix64Finalizer(h ^ (pack + 0x9e3779b97f4a7c15ULL));
    }
    if (!k.rf_specs.empty() || k.has_active_mask) {
      h = SplitMix64Finalizer(h ^ (k.has_active_mask ? 0x517cc1b727220a95ULL
                                                     : 0x2545f4914f6cdd1dULL));
      for (const auto& rf : k.rf_specs) {
        const uint64_t rpack = U64(rf.col_idx) | (U64(rf.kind) << 8U) |
                               (U64(rf.has_bounds) << 16U);
        h = SplitMix64Finalizer(h ^ (rpack + 0x94d049bb133111ebULL));
      }
    }
    return static_cast<size_t>(h);
  }
};

using EncStageCache = SingleflightJitCache<EncStageCacheKey, CompiledModPtr,
                                           EncStageCacheKeyHash>;
EncStageCache& EncodedStageJitCache() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new EncStageCache(256, size_t{16} << 20);
  return *cache;
}

bool ValidateEncodedProgram(
    const LambScalar& prog, span<const StageProgram::EncodedReadSpec> specs,
    bool is_filter = false,
    span<const StageProgram::EncodedRfSpec> rf_specs = {}) noexcept {
  if (!prog.Valid() || !prog.outputs.empty() || prog.code.size() > 128U ||
      prog.num_inputs > 32U || specs.size() > 32U ||
      prog.num_frame_slots > 64U) {
    return false;
  }
  if (rf_specs.empty()) {
    if (specs.size() != prog.num_inputs) return false;
  } else {
    if (!is_filter || rf_specs.size() > StageProgram::kMaxEncodedRfs ||
        specs.size() < prog.num_inputs) {
      return false;
    }
  }
  for (const auto& s : specs) {
    if (s.is_slice || s.is_unsigned) return false;
  }
  for (const auto& rf : rf_specs) {
    using RK = StageProgram::EncodedRfKind;
    if (rf.col_idx >= specs.size() || specs[rf.col_idx].is_f64 ||
        specs[rf.col_idx].is_slice || specs[rf.col_idx].is_unsigned) {
      return false;
    }
    if (rf.kind != RK::kMinMax && rf.kind != RK::kBloomWord &&
        rf.kind != RK::kDenseBits) {
      return false;
    }
    if ((rf.kind == RK::kMinMax || rf.kind == RK::kDenseBits) &&
        !rf.has_bounds) {
      return false;
    }
  }
  for (size_t i = 0; i < prog.code.size(); ++i) {
    const auto& inst = prog.code[i];
    using K = LambScalar::Kind;
    if (inst.kind == K::kMask) {
      if (inst.GetMaskOp() == LambScalar::MaskOp::kOnError) return false;
      continue;
    }
    if (inst.type != VT::kInt64 && inst.type != VT::kDate &&
        inst.type != VT::kTime && inst.type != VT::kDouble) {
      return false;
    }
    switch (inst.kind) {
      case K::kImm:
        if (inst.lhs >= prog.imm_words.size()) return false;
        break;
      case K::kNull:
        break;
      case K::kFrameSlot:
        if (inst.lhs >= prog.num_frame_slots) return false;
        break;
      case K::kInput:
        if (inst.lhs >= specs.size()) return false;
        if (inst.type == VT::kDouble) {
          for (const auto& rf : rf_specs) {
            if (rf.col_idx == inst.lhs) return false;
          }
        }
        break;
      case K::kInRange:
        if (inst.rhs + 1U >= prog.extra_operands.size()) return false;
        break;
      case K::kSelect: {
        if (inst.rhs + 1U >= prog.extra_operands.size()) return false;
        if (inst.type != VT::kDouble &&
            (prog.code[prog.SelectThen(i)].type == VT::kDouble ||
             prog.code[prog.SelectElse(i)].type == VT::kDouble)) {
          return false;
        }
        break;
      }
      case K::kNullIf:
        if (inst.type != VT::kDouble &&
            prog.code[inst.lhs].type == VT::kDouble) {
          return false;
        }
        break;
      case K::kCoalesce:
        if (inst.type != VT::kDouble &&
            (prog.code[inst.lhs].type == VT::kDouble ||
             prog.code[inst.rhs].type == VT::kDouble)) {
          return false;
        }
        break;
      case K::kCast:
        break;
      case K::kUnary:
        if ((inst.unary == UO::kBitwiseNot || inst.unary == UO::kNot) &&
            (inst.type == VT::kDouble ||
             prog.code[inst.lhs].type == VT::kDouble)) {
          return false;
        }
        if (inst.type == VT::kDate && inst.unary == UO::kMinus) {
          return false;
        }
        break;
      case K::kBinary: {
        switch (inst.op) {
          case BO::kAdd:
          case BO::kSubtract:
          case BO::kMultiply:
          case BO::kDivide:
          case BO::kModulo:
          case BO::kEquals:
          case BO::kNotEquals:
          case BO::kLessThan:
          case BO::kLessThanEquals:
          case BO::kGreaterThan:
          case BO::kGreaterThanEquals:
          case BO::kAnd:
          case BO::kOr:
          case BO::kXor:
          case BO::kIsDistinctFrom:
          case BO::kIsNotDistinctFrom:
            if (inst.op == BO::kModulo &&
                (inst.type == VT::kDouble ||
                 prog.code[inst.lhs].type == VT::kDouble ||
                 prog.code[inst.rhs].type == VT::kDouble)) {
              return false;
            }
            if (inst.op == BO::kXor &&
                (inst.type == VT::kDouble ||
                 prog.code[inst.lhs].type == VT::kDouble ||
                 prog.code[inst.rhs].type == VT::kDouble)) {
              return false;
            }
            break;
          default:
            return false;
        }
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

CodecDesc CodecDescFromReadSpec(const StageProgram::EncodedReadSpec& s,
                                ValueType vt) noexcept {
  using K = StageProgram::EncodedReadKind;
  TlcsColumnEncoding enc = TlcsColumnEncoding::kRawDouble;
  TlcsDictKind dk = TlcsDictKind::kNone;
  uint8_t wbits = 64;
  switch (s.kind) {
    case K::kFlat:
      enc = TlcsColumnEncoding::kRawDouble;
      break;
    case K::kConst:
      enc = TlcsColumnEncoding::kConstNull;
      break;
    case K::kDict:
      enc = TlcsColumnEncoding::kNarrowDict;
      dk = TlcsDictKind::kCompleteNarrow;
      wbits = static_cast<uint8_t>(s.width_spec * 8U);
      break;
    case K::kRle:
      enc = TlcsColumnEncoding::kRawDouble;
      break;
    case K::kForBp:
      enc = TlcsColumnEncoding::kBitPackedFor;
      wbits = s.width_spec;
      break;
    case K::kRowRef:
      enc = TlcsColumnEncoding::kRawDouble;
      wbits = static_cast<uint8_t>(s.width_spec * 8U);
      break;
  }
  CodecDesc d = BindTlcsCodecDesc(enc, dk, vt, BlockVisibility::kAllVisible,
                                  s.is_unsigned, s.has_nulls, wbits);
  if (s.kind == K::kRle) d.canonical_repr = CanonicalRepr::kRle;
  if (s.kind == K::kRowRef) d.canonical_repr = CanonicalRepr::kRowRef;
  return d;
}
#endif
}  // namespace

#ifdef TINYLAMB_HAS_LLVM
namespace {

std::optional<LambSsaProgram> BuildEncodedCodecSsaProgram(
    JitEncodedCodecStage::Kernel kernel, JitCompileTier tier) {
  (void)tier;
  using CK = JitEncodedCodecStage::Kernel;
  if constexpr (std::endian::native != std::endian::little) {
    return std::nullopt;
  }
  const auto feats_opt = TryGetHostTargetFeaturesLE();
  const string_view feats = feats_opt ? string_view(*feats_opt) : string_view{};
  const bool has_avx512f = feats.find("+avx512f") != string_view::npos;
  auto lanes_of = [&](unsigned bits) -> uint8_t {
    if (!feats_opt) return 1U;
    if (bits == 8U) return static_cast<uint8_t>(SimdLaneWidth8(feats));
    if (bits == 64U) return static_cast<uint8_t>(SimdLaneWidth64(feats));
    return static_cast<uint8_t>(
        SimdLaneWidthForBits(feats, static_cast<uint8_t>(bits)));
  };

  auto open_desc_prog = [&](const char* sym, SsaType ret_ty, size_t desc_bytes,
                            uint8_t* dom_desc_out, uint8_t* dom_in_out,
                            uint8_t* dom_out_out,
                            SsaValueId* d_out) -> LambSsaBuilder {
    LambSsaBuilder b(sym, ret_ty, "tinylamb.enc_codec");
    *dom_desc_out = b.AddAliasDomain("desc", /*readonly=*/true);
    *dom_in_out = b.AddAliasDomain("in", /*readonly=*/true);
    *dom_out_out = b.AddAliasDomain("out", /*readonly=*/false);
    *d_out = b.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(*dom_desc_out),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(desc_bytes),
        .nonnull = true,
        .readonly = true,
        .nocapture = true,
    });
    b.Program().facts.SetSlotFact(
        0, SsaFact{.null_state = NullState::kNotNull,
                   .null_strength = FactStrength::kProven});
    return b;
  };

  auto row_at = [](LambSsaBuilder& b, SsaValueId sel,
                   SsaValueId i) -> SsaValueId {
    auto ifh =
        b.BeginIf("ec.sel", b.IsNullPtr(sel), std::array{SsaType::I64()});
    b.BeginElse(ifh, std::array{i});
    const SsaValueId srow = b.ZExt(
        b.LoadAt(sel, i, SsaType::U32(), alignof(uint32_t)), SsaType::I64());
    return b.EndIf(ifh, std::array{srow})[0];
  };
  auto null_at = [](LambSsaBuilder& b, SsaValueId null_bm,
                    SsaValueId row) -> SsaValueId {
    auto ifh = b.BeginIf(
        "ec.nr",
        b.ICmp(SsaCmpPred::kEq, row,
               b.ConstI64(static_cast<int64_t>(uint64_t{kNullRowIndex}))),
        std::array{SsaType::Bool()});
    b.BeginElse(ifh, std::array{b.ConstI(SsaType::Bool(), 1)});
    const SsaValueId bit = b.LoadBit(null_bm, row, 1, /*maybe_absent=*/true);
    return b.EndIf(ifh, std::array{bit})[0];
  };
  auto code_at = [](LambSsaBuilder& b, unsigned bits, SsaValueId codes,
                    SsaValueId row) -> SsaValueId {
    const SsaType ty = bits == 8U    ? SsaType::U8()
                       : bits == 16U ? SsaType::U16()
                       : bits == 32U ? SsaType::U32()
                                     : SsaType::I64();
    const SsaValueId v = b.LoadAt(codes, row, ty, bits / 8U);
    return bits == 64U ? v : b.ZExt(v, SsaType::I64());
  };
  auto require_or_corrupt = [](LambSsaBuilder& b, SsaValueId ok) {
    auto ifh = b.BeginIf("ec.bad", b.Not(ok), {}, SsaBranchHint::kUnlikely);
    b.Return(b.ConstI64(static_cast<int64_t>(SIZE_MAX)));
    b.EndIf(ifh);
  };

  // 1/2. Dictionary filters: rows whose code's bit is set in `bitset`. An
  // out-of-dictionary code of a non-NULL row fails the whole batch.
  if (kernel == CK::kDictFilterU8 || kernel == CK::kDictFilterU16U32) {
    using Desc = EncDictFilterDesc;
    const bool is_u8 = kernel == CK::kDictFilterU8;
    uint8_t dom_desc = 0;
    uint8_t dom_in = 0;
    uint8_t dom_out = 0;
    SsaValueId d = kInvalidSsaValue;
    LambSsaBuilder b = open_desc_prog(is_u8 ? kEncDictU8Sym : kEncDictU16U32Sym,
                                      SsaType::I64(), sizeof(Desc), &dom_desc,
                                      &dom_in, &dom_out, &d);
    const SsaValueId code_bytes =
        b.DescLoad(d, offsetof(Desc, code_bytes), SsaType::I64());
    const SsaValueId codes =
        b.DescLoad(d, offsetof(Desc, codes), SsaType::Ptr(dom_in));
    const SsaValueId null_bm =
        b.DescLoad(d, offsetof(Desc, null_bm), SsaType::Ptr(dom_in));
    const SsaValueId sel =
        b.DescLoad(d, offsetof(Desc, sel), SsaType::Ptr(dom_in));
    const SsaValueId bitset =
        b.DescLoad(d, offsetof(Desc, bitset), SsaType::Ptr(dom_in));
    const SsaValueId dict_size =
        b.DescLoad(d, offsetof(Desc, dict_size), SsaType::I64());
    const SsaValueId count =
        b.DescLoad(d, offsetof(Desc, count), SsaType::I64());
    const SsaValueId out_rows =
        b.DescLoad(d, offsetof(Desc, out_rows), SsaType::Ptr(dom_out));

    const uint32_t ct_pow2 =
        is_u8
            ? b.AddConstTable(
                  "ec.pow2",
                  {0x08040201U, 0x80402010U, 0x08040201U, 0x80402010U}, dom_in)
            : UINT32_MAX;

    auto test_bit = [&](SsaValueId code) -> SsaValueId {
      const SsaValueId byte = b.ZExt(
          b.LoadAt(bitset, b.LShr(code, b.ConstI64(3)), SsaType::U8(), 1),
          SsaType::I64());
      return b.ICmp(
          SsaCmpPred::kNe,
          b.And(b.LShr(byte, b.And(code, b.ConstI64(7))), b.ConstI64(1)),
          b.ConstI64(0));
    };
    auto emit_scalar_rows = [&](unsigned bits, SsaValueId from, SsaValueId n0,
                                const char* tag) -> SsaValueId {
      auto loop = b.BeginLoop(SsaRegionKind::kLoopVec, tag, from, count,
                              std::array{n0}, /*lanes=*/1);
      const SsaValueId row = row_at(b, sel, loop.iv);
      auto nif = b.BeginIf("ec.n", null_at(b, null_bm, row),
                           std::array{SsaType::Bool()});
      b.BeginElse(nif, std::array{b.ConstI(SsaType::Bool(), 0)});
      const SsaValueId code = code_at(b, bits, codes, row);
      require_or_corrupt(b, b.ICmp(SsaCmpPred::kULt, code, dict_size));
      const SsaValueId hit = test_bit(code);
      const SsaValueId keep = b.EndIf(nif, std::array{hit})[0];
      const SsaValueId n1 = EmitAppendRowsSsa(b, keep, loop.iv, out_rows,
                                              loop.carried[0], 1, has_avx512f);
      return b.EndLoop(loop, std::array{n1})[0];
    };

    auto emit_arm = [&](unsigned bits) -> SsaValueId {
      const uint8_t w = lanes_of(bits);
      if (w < 4U || (is_u8 && w < 16U)) {
        return emit_scalar_rows(bits, b.ConstI64(0), b.ConstI64(0), "ec.t");
      }
      const SsaType elem_ty = bits == 8U    ? SsaType::U8()
                              : bits == 16U ? SsaType::U16()
                                            : SsaType::U32();
      const SsaType vec_ty = elem_ty.WithLanes(w);
      const SsaValueId last = b.Sub(dict_size, b.ConstI64(1));
      const SsaValueId vectorizable = b.And(
          b.IsNullPtr(sel),
          b.ICmp(SsaCmpPred::kULe, last,
                 b.ConstI64(static_cast<int64_t>((uint64_t{1} << bits) - 1U))));
      const SsaValueId vec_end = b.Select(
          vectorizable, b.And(count, b.ConstI64(~static_cast<int64_t>(w - 1U))),
          b.ConstI64(0));
      const SsaValueId limit = b.Splat(b.Trunc(last, elem_ty), w);

      auto v_guard =
          b.BeginIf("ec.vg", b.ICmp(SsaCmpPred::kNe, vec_end, b.ConstI64(0)),
                    std::array{SsaType::I64()});
      SsaValueId lo_tbl = kInvalidSsaValue;
      SsaValueId hi_tbl = kInvalidSsaValue;
      SsaValueId pow2_tbl = kInvalidSsaValue;
      if (is_u8) {
        lo_tbl = b.Load(b.Gep(bitset, b.ConstI64(0), 1), SsaType::U8(16), 1);
        hi_tbl = b.Load(b.Gep(bitset, b.ConstI64(16), 1), SsaType::U8(16), 1);
        pow2_tbl = b.Load(b.ConstTablePtr(ct_pow2, dom_in), SsaType::U8(16), 4);
      }
      auto vloop = b.BeginLoop(SsaRegionKind::kLoopVec, "ec.v", b.ConstI64(0),
                               vec_end, std::array{b.ConstI64(0)}, /*lanes=*/w);
      const SsaValueId code = b.LoadAt(codes, vloop.iv, vec_ty, bits / 8U);
      const SsaValueId valid =
          b.Not(b.LoadBit(null_bm, vloop.iv, w, /*maybe_absent=*/true));
      require_or_corrupt(
          b, b.Not(b.ReduceOr(
                 b.And(valid, b.ICmp(SsaCmpPred::kUGt, code, limit)))));
      SsaValueId n_next = vloop.carried[0];
      if (is_u8) {
        const SsaValueId byte = b.LShr(code, b.ConstI(vec_ty, 3));
        const SsaValueId in_hi = b.Sub(byte, b.ConstI(vec_ty, 16));
#if defined(__x86_64__) || defined(_M_X64)
        // pshufb zeroes lanes with the top bit set instead of index >= 16.
        const SsaValueId in_lo =
            b.Select(b.ICmp(SsaCmpPred::kULt, byte, b.ConstI(vec_ty, 16)), byte,
                     b.ConstI(vec_ty, 0x80));
#else
        const SsaValueId in_lo = byte;
#endif
        const SsaValueId lut_bits =
            b.And(b.Or(b.SimdByteLut16(lo_tbl, in_lo),
                       b.SimdByteLut16(hi_tbl, in_hi)),
                  b.SimdByteLut16(pow2_tbl, b.And(code, b.ConstI(vec_ty, 7))));
        const SsaValueId hits = b.And(
            b.ICmp(SsaCmpPred::kNe, lut_bits, b.ConstI(vec_ty, 0)), valid);
        n_next = EmitAppendRowsSsa(b, hits, vloop.iv, out_rows, n_next, w,
                                   has_avx512f);
      } else {
        const SsaValueId safe = b.Select(valid, code, b.ConstI(vec_ty, 0));
        for (uint8_t k = 0; k < w; ++k) {
          const SsaValueId ck =
              b.ZExt(b.ExtractLane(safe, k, elem_ty), SsaType::I64());
          const SsaValueId hit = test_bit(ck);
          const SsaValueId vk = b.ExtractLane(valid, k, SsaType::Bool());
          n_next = EmitAppendRowsSsa(b, b.And(hit, vk),
                                     b.Add(vloop.iv, b.ConstI64(k)), out_rows,
                                     n_next, 1, has_avx512f);
        }
      }
      const SsaValueId n_vec_body = b.EndLoop(vloop, std::array{n_next})[0];
      b.BeginElse(v_guard, std::array{n_vec_body});
      const SsaValueId n_vec = b.EndIf(v_guard, std::array{b.ConstI64(0)})[0];
      return emit_scalar_rows(bits, vec_end, n_vec, "ec.t");
    };

    if (is_u8) {
      b.Return(emit_arm(8U));
    } else {
      auto if16 = b.BeginIf("ec.arm16",
                            b.ICmp(SsaCmpPred::kEq, code_bytes, b.ConstI64(2)));
      b.Return(emit_arm(16U));
      b.BeginElse(if16);
      auto if32 = b.BeginIf("ec.arm32",
                            b.ICmp(SsaCmpPred::kEq, code_bytes, b.ConstI64(4)));
      b.Return(emit_arm(32U));
      b.BeginElse(if32);
      b.Return(b.ConstI64(static_cast<int64_t>(SIZE_MAX)));
      b.EndIf(if32);
      b.EndIf(if16);
    }
    return std::move(b).Finish();
  }

  // 3. tinylamb_enc_dict_probe: schedule-early dict-code join probe.
  if (kernel == CK::kDictProbe) {
    using Desc = EncDictProbeDesc;
    uint8_t dom_desc = 0;
    uint8_t dom_in = 0;
    uint8_t dom_out = 0;
    SsaValueId d = kInvalidSsaValue;
    LambSsaBuilder b =
        open_desc_prog(kEncDictProbeSym, SsaType::I64(), sizeof(Desc),
                       &dom_desc, &dom_in, &dom_out, &d);
    const SsaValueId code_bytes =
        b.DescLoad(d, offsetof(Desc, code_bytes), SsaType::I64());
    const SsaValueId codes =
        b.DescLoad(d, offsetof(Desc, codes), SsaType::Ptr(dom_in));
    const SsaValueId null_bm =
        b.DescLoad(d, offsetof(Desc, null_bm), SsaType::Ptr(dom_in));
    const SsaValueId sel =
        b.DescLoad(d, offsetof(Desc, sel), SsaType::Ptr(dom_in));
    const SsaValueId remap =
        b.DescLoad(d, offsetof(Desc, remap), SsaType::Ptr(dom_in));
    const SsaValueId dict_size =
        b.DescLoad(d, offsetof(Desc, p_dict_size), SsaType::I64());
    const SsaValueId heads =
        b.DescLoad(d, offsetof(Desc, heads), SsaType::Ptr(dom_in));
    const SsaValueId heads_size =
        b.DescLoad(d, offsetof(Desc, heads_size), SsaType::I64());
    const SsaValueId begin =
        b.DescLoad(d, offsetof(Desc, begin), SsaType::I64());
    const SsaValueId end = b.DescLoad(d, offsetof(Desc, end), SsaType::I64());
    const SsaValueId anti =
        b.ICmp(SsaCmpPred::kNe,
               b.DescLoad(d, offsetof(Desc, invert_anti), SsaType::I64()),
               b.ConstI64(0));
    const SsaValueId out_probe =
        b.DescLoad(d, offsetof(Desc, out_probe), SsaType::Ptr(dom_out));
    const SsaValueId out_head =
        b.DescLoad(d, offsetof(Desc, out_head), SsaType::Ptr(dom_out));
    const SsaValueId nil = b.ConstI(SsaType::U32(), UINT32_MAX);

    auto emit_arm = [&](unsigned bits) -> SsaValueId {
      auto loop = b.BeginLoop(SsaRegionKind::kLoopVec, "edp", begin, end,
                              std::array{b.ConstI64(0)}, /*lanes=*/1);
      const SsaValueId r = loop.iv;
      const SsaValueId n = loop.carried[0];
      const SsaValueId row = row_at(b, sel, r);
      auto nif = b.BeginIf("edp.n", null_at(b, null_bm, row),
                           std::array{SsaType::U32()});
      b.BeginElse(nif, std::array{nil});
      const SsaValueId code = code_at(b, bits, codes, row);
      require_or_corrupt(b, b.ICmp(SsaCmpPred::kULt, code, dict_size));
      auto rm_if =
          b.BeginIf("edp.rm", b.IsNullPtr(remap), std::array{SsaType::I64()});
      b.BeginElse(rm_if, std::array{code});
      const SsaValueId remapped = code_at(b, 32U, remap, code);
      const SsaValueId build = b.EndIf(rm_if, std::array{remapped})[0];
      auto h_if =
          b.BeginIf("edp.h", b.ICmp(SsaCmpPred::kULt, build, heads_size),
                    std::array{SsaType::U32()});
      const SsaValueId hv =
          b.LoadAt(heads, build, SsaType::U32(), alignof(uint32_t));
      b.BeginElse(h_if, std::array{hv});
      const SsaValueId head_nonnull = b.EndIf(h_if, std::array{nil})[0];
      const SsaValueId head = b.EndIf(nif, std::array{head_nonnull})[0];

      const SsaValueId keep =
          b.ICmp(SsaCmpPred::kNe, b.ICmp(SsaCmpPred::kNe, head, nil), anti);
      auto ap_if = b.BeginIf("ap.hit", keep, std::array{SsaType::I64()});
      b.StoreAt(out_probe, n, b.Trunc(r, SsaType::U32()), alignof(uint32_t));
      auto wb_if = b.BeginIf("ap.wb", b.IsNotNullPtr(out_head));
      b.StoreAt(out_head, n, head, alignof(uint32_t));
      b.EndIf(wb_if);
      b.BeginElse(ap_if,
                  std::array{b.Add(n, b.ConstI64(1), SsaCheckMode::kNuw)});
      const SsaValueId n1 = b.EndIf(ap_if, std::array{n})[0];
      return b.EndLoop(loop, std::array{n1})[0];
    };

    auto if8 = b.BeginIf("ec.arm8",
                         b.ICmp(SsaCmpPred::kEq, code_bytes, b.ConstI64(1)));
    b.Return(emit_arm(8U));
    b.BeginElse(if8);
    auto if16 = b.BeginIf("ec.arm16",
                          b.ICmp(SsaCmpPred::kEq, code_bytes, b.ConstI64(2)));
    b.Return(emit_arm(16U));
    b.BeginElse(if16);
    auto if32 = b.BeginIf("ec.arm32",
                          b.ICmp(SsaCmpPred::kEq, code_bytes, b.ConstI64(4)));
    b.Return(emit_arm(32U));
    b.BeginElse(if32);
    b.Return(b.ConstI64(static_cast<int64_t>(SIZE_MAX)));
    b.EndIf(if32);
    b.EndIf(if16);
    b.EndIf(if8);
    return std::move(b).Finish();
  }

  // 4. tinylamb_enc_forbp_unpack_fl: FastLanes 1024-value SIMD FOR unpack.
  if (kernel == CK::kForBpUnpackFl) {
    using Desc = EncFlUnpackDesc;
    uint8_t dom_desc = 0;
    uint8_t dom_in = 0;
    uint8_t dom_out = 0;
    SsaValueId d = kInvalidSsaValue;
    LambSsaBuilder b =
        open_desc_prog(kEncFlUnpackSym, SsaType::Void(), sizeof(Desc),
                       &dom_desc, &dom_in, &dom_out, &d);
    const SsaValueId packed =
        b.DescLoad(d, offsetof(Desc, packed), SsaType::Ptr(dom_in));
    const SsaValueId bits =
        b.DescLoad(d, offsetof(Desc, bit_width), SsaType::I64());
    const SsaValueId first =
        b.DescLoad(d, offsetof(Desc, first_row), SsaType::I64());
    const SsaValueId base =
        b.DescLoad(d, offsetof(Desc, base_u), SsaType::I64());
    const SsaValueId stride =
        b.DescLoad(d, offsetof(Desc, stride), SsaType::I64());
    const SsaValueId count =
        b.DescLoad(d, offsetof(Desc, count), SsaType::I64());
    const SsaValueId out_vals =
        b.DescLoad(d, offsetof(Desc, out_vals), SsaType::Ptr(dom_out));
    const uint8_t w = lanes_of(64U);

    auto emit_arm = [&](bool transposed, auto&& emit_vals) {
      auto loop = [&](uint8_t width, SsaValueId from, SsaValueId to,
                      const char* tag) {
        auto lh = b.BeginLoop(SsaRegionKind::kLoopVec, tag, from, to, {},
                              /*lanes=*/width);
        const SsaValueId vals = emit_vals(width, b.Add(first, lh.iv));
        b.StoreAt(out_vals, lh.iv, vals, alignof(int64_t));
        b.EndLoop(lh, {});
      };
      SsaValueId vec_end = b.ConstI64(0);
      if (w > 1U) {
        vec_end = b.And(count, b.ConstI64(~static_cast<int64_t>(w - 1U)));
        if (transposed) {
          vec_end = b.Select(
              b.ICmp(SsaCmpPred::kEq,
                     b.And(first, b.ConstI64(static_cast<int64_t>(w - 1U))),
                     b.ConstI64(0)),
              vec_end, b.ConstI64(0));
        }
        loop(w, b.ConstI64(0), vec_end, "efl.v");
      }
      loop(1U, vec_end, count, "efl.t");
      b.Return();
    };

    auto if0 =
        b.BeginIf("efl.b0", b.ICmp(SsaCmpPred::kEq, bits, b.ConstI64(0)));
    emit_arm(false, [&](uint8_t width, SsaValueId row) {
      return b.ForBpUnpack(packed, row, base, stride, 0, false, false,
                           SsaType::I64(width));
    });
    b.BeginElse(if0);
    auto if_sm =
        b.BeginIf("efl.sm", b.ICmp(SsaCmpPred::kULt, bits, b.ConstI64(32)));
    emit_arm(true, [&](uint8_t width, SsaValueId row) {
      return b.FastLanesUnpackDynamic(packed, row, base, stride, bits,
                                      /*small_fl=*/true, SsaType::I64(width));
    });
    b.BeginElse(if_sm);
    auto if32 =
        b.BeginIf("efl.b32", b.ICmp(SsaCmpPred::kEq, bits, b.ConstI64(32)));
    emit_arm(false, [&](uint8_t width, SsaValueId row) {
      return b.ForBpUnpack(packed, row, base, stride, 32, false, false,
                           SsaType::I64(width));
    });
    b.BeginElse(if32);
    auto if_lg =
        b.BeginIf("efl.lg", b.ICmp(SsaCmpPred::kULt, bits, b.ConstI64(64)));
    emit_arm(true, [&](uint8_t width, SsaValueId row) {
      return b.FastLanesUnpackDynamic(packed, row, base, stride, bits,
                                      /*small_fl=*/false, SsaType::I64(width));
    });
    b.BeginElse(if_lg);
    emit_arm(false, [&](uint8_t width, SsaValueId row) {
      return b.ForBpUnpack(packed, row, base, stride, 64, false, false,
                           SsaType::I64(width));
    });
    b.EndIf(if_lg);
    b.EndIf(if32);
    b.EndIf(if_sm);
    b.EndIf(if0);
    return std::move(b).Finish();
  }

  // 5. tinylamb_enc_rowref_gather: schedule-late kRowRef gather.
  if (kernel != CK::kRowRefGather) return std::nullopt;
  using Desc = EncRowRefGatherDesc;
  uint8_t dom_desc = 0;
  uint8_t dom_in = 0;
  uint8_t dom_out = 0;
  SsaValueId d = kInvalidSsaValue;
  // Caller always passes a valid stack `EncRowRefGatherDesc`; measured Tier A
  // %rsp is slightly lower with dereferenceable(sizeof(Desc)) (10.53% vs
  // 11.24% with deref_bytes=0; pre-existing >8% tracked for follow-up).
  LambSsaBuilder b = open_desc_prog(kEncRowRefSym, SsaType::Void(),
                                    /*desc_bytes=*/sizeof(Desc), &dom_desc,
                                    &dom_in, &dom_out, &d);
  const SsaValueId active =
      b.DescLoad(d, offsetof(Desc, active_rows), SsaType::Ptr(dom_in));
  const SsaValueId ref_nulls =
      b.DescLoad(d, offsetof(Desc, ref_null_bm), SsaType::Ptr(dom_in));
  const SsaValueId count = b.DescLoad(d, offsetof(Desc, count), SsaType::I64());
  const SsaValueId out_vals =
      b.DescLoad(d, offsetof(Desc, out_vals), SsaType::Ptr(dom_out));

  auto wloop =
      b.BeginLoop(SsaRegionKind::kLoopWord64, "errg.w", b.ConstI64(0), count,
                  {}, /*lanes=*/1, /*tile_rows=*/0, /*trip_hint=*/0,
                  /*nuw_step=*/false);
  const SsaValueId rem = b.Sub(count, wloop.iv);
  const SsaValueId wlen = b.Select(
      b.ICmp(SsaCmpPred::kULt, rem, b.ConstI64(64)), rem, b.ConstI64(64));
  const SsaValueId wend = b.Add(wloop.iv, wlen, SsaCheckMode::kNuw);

  auto iloop = b.BeginLoop(SsaRegionKind::kLoopVec, "errg", wloop.iv, wend,
                           std::array{b.ConstI64(0)}, /*lanes=*/1,
                           /*tile_rows=*/0, /*trip_hint=*/0,
                           /*nuw_step=*/true, /*disable_vec_unroll=*/true);
  const SsaValueId row = row_at(b, active, iloop.iv);
  const std::array<SsaType, 2> kCellTys{SsaType::I64(), SsaType::I64()};
  const std::array<SsaValueId, 2> kNullPair{b.ConstI64(0), b.ConstI64(1)};
  auto if_rn = b.BeginIf("errg.rn", null_at(b, ref_nulls, row), kCellTys);
  b.BeginElse(if_rn, kNullPair);
  const SsaValueId refs =
      b.DescLoad(d, offsetof(Desc, refs), SsaType::Ptr(dom_in));
  const SsaValueId narrow = b.ICmp(
      SsaCmpPred::kEq, b.DescLoad(d, offsetof(Desc, ref_bytes), SsaType::I64()),
      b.ConstI64(4));
  auto if_sz = b.BeginIf("errg.sz", narrow, std::array{SsaType::I64()});
  const SsaValueId r32 = code_at(b, 32U, refs, row);
  b.BeginElse(if_sz, std::array{r32});
  const SsaValueId r64 = code_at(b, 64U, refs, row);
  const SsaValueId ref = b.EndIf(if_sz, std::array{r64})[0];
  const SsaValueId target_rows =
      b.DescLoad(d, offsetof(Desc, target_rows), SsaType::I64());
  const SsaValueId bad_ref =
      b.Or(b.ICmp(SsaCmpPred::kEq, ref,
                  b.ConstI64(static_cast<int64_t>(uint64_t{kNullRowIndex}))),
           b.Not(b.ICmp(SsaCmpPred::kULt, ref, target_rows)));
  auto if_br = b.BeginIf("errg.br", bad_ref, kCellTys);
  b.BeginElse(if_br, kNullPair);
  const SsaValueId target_nulls =
      b.DescLoad(d, offsetof(Desc, target_null_bm), SsaType::Ptr(dom_in));
  auto if_tn =
      b.BeginIf("errg.tn", b.LoadBit(target_nulls, ref, 1, true), kCellTys);
  b.BeginElse(if_tn, kNullPair);
  const SsaValueId target =
      b.DescLoad(d, offsetof(Desc, target_data), SsaType::Ptr(dom_in));
  const SsaValueId val = code_at(b, 64U, target, ref);
  const auto res_tn = b.EndIf(if_tn, std::array{val, b.ConstI64(0)});
  const auto res_br = b.EndIf(if_br, res_tn);
  const auto res_rn = b.EndIf(if_rn, res_br);

  b.StoreAt(out_vals, iloop.iv, res_rn[0], alignof(uint64_t));
  const SsaValueId next_word =
      b.Or(iloop.carried[0], b.Shl(res_rn[1], b.And(iloop.iv, b.ConstI64(63))));
  const SsaValueId word = b.EndLoop(iloop, std::array{next_word})[0];

  const SsaValueId out_nulls =
      b.DescLoad(d, offsetof(Desc, out_nulls), SsaType::Ptr(dom_out));
  auto st_if = b.BeginIf("errg.st", b.IsNotNullPtr(out_nulls));
  b.StoreAt(out_nulls, b.LShr(wloop.iv, b.ConstI64(6)), word,
            alignof(uint64_t));
  b.EndIf(st_if);
  b.EndLoop(wloop, {});
  b.Return();
  return std::move(b).Finish();
}

std::optional<LambSsaProgram> BuildEncodedStageSsaProgram(
    const LambScalar& program,
    span<const StageProgram::EncodedReadSpec> read_specs, bool is_filter,
    string_view fn_name, JitCompileTier tier, const StageInputGuards* guards,
    bool wp_all_unchecked,
    span<const StageProgram::EncodedRfSpec> rf_specs = {},
    bool has_active_mask = false) {
  if constexpr (std::endian::native != std::endian::little) {
    return std::nullopt;
  }
  if (!ValidateEncodedProgram(program, read_specs, is_filter, rf_specs)) {
    return std::nullopt;
  }
  using EK = StageProgram::EncodedReadKind;
  using RK = StageProgram::EncodedRfKind;
  const bool has_ext = has_active_mask || !rf_specs.empty();

  // The canonical StageProgram of this stage, planned into L5a-sized regions.
  const array<const LambScalar*, 1> frames{&program};
  const span<const LambScalar* const> frame_span(frames);
  StageProgram sp = StageProgram::BuildEncoded(
      is_filter ? &program : nullptr,
      is_filter ? span<const LambScalar* const>{} : frame_span, read_specs,
      ErrorRegime::kStrict, rf_specs, has_active_mask);
  if (!sp.Valid()) return std::nullopt;
  PlanStageRegions(sp, frame_span);
  uint32_t tile_rows = TileSizingOptions::kMaxNarrowTileRows;
  for (const auto& r : sp.regions) tile_rows = std::min(tile_rows, r.tile_rows);
  tile_rows = std::max<uint32_t>(64U, (tile_rows / 64U) * 64U);

  vector<ValueType> input_types(read_specs.size(), VT::kInt64);
  for (const auto& inst : program.code) {
    if (inst.kind == LK::kInput) input_types[inst.lhs] = inst.type;
  }
  vector<CodecDesc> codecs;
  codecs.reserve(read_specs.size());
  for (size_t c = 0; c < read_specs.size(); ++c) {
    codecs.push_back(CodecDescFromReadSpec(read_specs[c], input_types[c]));
  }
  const CodecStagePlan codec_plan =
      PlanCodecStage(program, codecs, /*sink_spills=*/false);
  const bool use_guards = tier != JitCompileTier::kTierD && !has_ext;
  const StageOptOptions enc_opt_opts{.root_true_only = is_filter};
  StageOptResult opt = (use_guards && guards != nullptr)
                           ? AnalyzeLambScalar(program, enc_opt_opts, *guards)
                           : AnalyzeLambScalar(program, enc_opt_opts);
  if (use_guards && wp_all_unchecked) {
    (void)PromoteWpAllUnchecked(program, &opt);
  }
  RecordStageOptStats(opt.stats);

  // S11: precompute per-input double-representation flags so guarded/proven
  // `DoubleRange` facts attach to `kF64` SSA values that `RunLatticeFoldPass`
  // matches across `BitCast(f64 -> i64)` in `IsFinite`/`IsInf`/`IsNaN`.
  vector<uint8_t> input_is_always_double(read_specs.size(), 0);
  vector<uint8_t> double_input_finite(read_specs.size(), 0);
  vector<uint8_t> double_input_no_nan(read_specs.size(), 0);
  if (use_guards) {
    vector<uint8_t> saw_double(read_specs.size(), 0);
    vector<uint8_t> saw_other(read_specs.size(), 0);
    for (size_t id = 0; id < program.code.size(); ++id) {
      const auto& inst = program.code[id];
      if (inst.kind != LK::kInput || inst.lhs >= read_specs.size()) continue;
      if (inst.type == VT::kDouble) {
        saw_double[inst.lhs] = 1;
        if (id < opt.facts.size() &&
            opt.facts[id].range_strength != FS::kNone &&
            !opt.facts[id].double_range.is_empty) {
          if (opt.facts[id].double_range.IsFiniteNoNan()) {
            double_input_finite[inst.lhs] = 1;
          }
          if (!opt.facts[id].double_range.may_be_nan) {
            double_input_no_nan[inst.lhs] = 1;
          }
        }
      } else {
        saw_other[inst.lhs] = 1;
      }
    }
    for (size_t c = 0; c < read_specs.size(); ++c) {
      input_is_always_double[c] =
          (read_specs[c].is_f64 && saw_double[c] && !saw_other[c] &&
           !(read_specs[c].kind == EK::kConst && read_specs[c].const_is_null))
              ? 1
              : 0;
    }
  }

  const bool all_const =
      !has_ext && !read_specs.empty() &&
      std::ranges::all_of(read_specs,
                          [](const auto& s) { return s.kind == EK::kConst; }) &&
      !codec_plan.hoist.scopes.empty() &&
      codec_plan.hoist.scopes.back().fiber.kind == IndexFiberKind::kUniform &&
      !codec_plan.hoist.scopes.back().IsRowVarying();
  const bool single_rle =
      !has_ext && read_specs.size() == 1U && read_specs[0].kind == EK::kRle;

  auto mask_to_order = [](span<const uint8_t> seen) {
    vector<uint32_t> order;
    for (uint32_t id = 0; id < seen.size(); ++id) {
      if (seen[id]) order.push_back(id);
    }
    return order;
  };
  auto cone_of = [&](uint32_t root) {
    vector<uint8_t> seen;
    CollectInstCone(program, span<const uint32_t>(&root, 1),
                    /*require_root_mask=*/false, &seen);
    return mask_to_order(seen);
  };
  auto conjunct_cone = [&](uint32_t root) -> vector<uint32_t> {
    const uint32_t root_mask = program.MaskOf(root);
    if (root_mask == LambScalar::kRootMask) return cone_of(root);
    vector<uint8_t> anc(program.code.size(), 0);
    for (uint32_t m = root_mask; m != LambScalar::kRootMask;
         m = program.MaskOf(m - 1U)) {
      anc[m - 1U] = 1;
    }
    vector<uint8_t> seen(program.code.size(), 0);
    vector<uint32_t> stk{root};
    bool total = true;
    while (!stk.empty() && total) {
      const uint32_t cur = stk.back();
      stk.pop_back();
      if (seen[cur]) continue;
      seen[cur] = 1;
      const auto& ins = program.code[cur];
      using K = LambScalar::Kind;
      const bool inst_total =
          cur < opt.facts.size() &&
          opt.facts[cur].error_state == ErrorState::kNever &&
          ins.type != VT::kDouble && [&]() {
            switch (ins.kind) {
              case K::kImm:
              case K::kNull:
              case K::kFrameSlot:
              case K::kInRange:
              case K::kSelect:
              case K::kCoalesce:
                return true;
              case K::kMask:
                return !anc[cur];
              case K::kInput: {
                const auto& s = read_specs[ins.lhs];
                return !s.is_f64 &&
                       (s.kind == EK::kFlat || s.kind == EK::kConst ||
                        s.kind == EK::kForBp);
              }
              case K::kBinary:
                return IsComparison(ins.op) || LambScalar::IsLogical(ins.op);
              case K::kUnary:
                return ins.unary != UO::kMinus;
              default:
                return false;
            }
          }();
      if (!inst_total) {
        total = false;
        break;
      }
      if (const uint32_t m = program.MaskOf(cur);
          m != LambScalar::kRootMask && !anc[m - 1U]) {
        stk.push_back(m - 1U);
      }
      program.ForEachOperand(
          cur, [&](uint32_t ch, LambScalar::Mask) { stk.push_back(ch); });
    }
    if (!total) return cone_of(root);
    return mask_to_order(seen);
  };

  vector<uint32_t> conjuncts;
  const auto root_id = static_cast<uint32_t>(program.code.size() - 1U);
  auto is_and = [&](uint32_t id) {
    return program.code[id].kind == LK::kBinary &&
           program.code[id].op == BO::kAnd;
  };
  if (!has_ext && is_filter && is_and(root_id)) {
    conjuncts = PlanConjunctOrder(program, root_id);
    if (conjuncts.size() < 2U) {
      conjuncts.clear();
      vector<uint32_t> stk{root_id};
      while (!stk.empty()) {
        const uint32_t id = stk.back();
        stk.pop_back();
        if (is_and(id)) {
          stk.push_back(program.code[id].rhs);
          stk.push_back(program.code[id].lhs);
        } else {
          conjuncts.push_back(id);
        }
      }
    }
    const bool all_pure = std::ranges::all_of(conjuncts, [&](uint32_t id) {
      return id < opt.facts.size() &&
             opt.facts[id].error_state == ErrorState::kNever &&
             program.code[id].type == VT::kInt64;
    });
    if (conjuncts.size() < 2U || !all_pure) conjuncts.clear();
    auto lateness = [&](uint32_t root) {
      int rank = 0;
      for (const uint32_t id : conjunct_cone(root)) {
        const auto& ins = program.code[id];
        if (ins.kind != LK::kInput) continue;
        const EK k = read_specs[ins.lhs].kind;
        rank = std::max(rank, k == EK::kRowRef                  ? 2
                              : k == EK::kDict || k == EK::kRle ? 1
                                                                : 0);
      }
      return rank;
    };
    std::ranges::stable_sort(conjuncts, {}, lateness);
  }

  const auto host_feats = TryGetHostTargetFeaturesLE();
  const string_view feats =
      host_feats ? string_view(*host_feats) : string_view{};
  const bool has_avx512f = feats.find("+avx512f") != string_view::npos;
  const uint8_t w64 = host_feats ? static_cast<uint8_t>(SimdLaneWidth64(
                                       *host_feats, PreferJitVectorWidth()))
                                 : uint8_t{1};

  struct Column {
    SsaValueId data{kInvalidSsaValue};
    SsaValueId null_bm{kInvalidSsaValue};
    SsaValueId aux_ptr{kInvalidSsaValue};
    SsaValueId aux_null_bm{kInvalidSsaValue};
    SsaValueId param0{kInvalidSsaValue};
    SsaValueId param1{kInvalidSsaValue};
    SsaValueId first_row{kInvalidSsaValue};
  };
  struct RfState {
    SsaValueId words{kInvalidSsaValue};
    SsaValueId word_mask{kInvalidSsaValue};
    SsaValueId lo{kInvalidSsaValue};
    SsaValueId hi{kInvalidSsaValue};
    SsaValueId rejected_out{kInvalidSsaValue};
  };
  struct FnCtx {
    LambSsaBuilder b;
    uint8_t dom_in{0};
    uint8_t dom_out{0};
    SsaValueId desc{kInvalidSsaValue};
    vector<SsaValueId> extra;
    SsaValueId cols{kInvalidSsaValue};
    SsaValueId lits{kInvalidSsaValue};
    SsaValueId sel{kInvalidSsaValue};
    SsaValueId count{kInvalidSsaValue};
    SsaValueId rows{kInvalidSsaValue};
    SsaValueId vals{kInvalidSsaValue};
    SsaValueId nulls{kInvalidSsaValue};
    SsaValueId active_mask{kInvalidSsaValue};
    SsaValueId rfs{kInvalidSsaValue};
    vector<Column> col;
    vector<RfState> rf_state;
    vector<SsaValueId> lit;
    vector<uint8_t> needed;
    vector<uint8_t> prog_needed;
    vector<uint32_t> order;
    vector<size_t> rle;
    bool is_dec_helper{false};
    bool is_rf_helper{false};

    FnCtx(std::string name, SsaType ret_ty, std::string alias_dom)
        : b(std::move(name), ret_ty, std::move(alias_dom)) {}
  };

  auto is_const_false = [](const LambSsaBuilder& b, SsaValueId v) noexcept {
    if (v == kInvalidSsaValue) return true;
    const auto& in = b.Program().insts[v];
    return in.op == SsaOp::kConstInt && in.imm == 0;
  };
  auto is_const_zero64 = [](const LambSsaBuilder& b, SsaValueId v) noexcept {
    if (v == kInvalidSsaValue) return false;
    const auto& in = b.Program().insts[v];
    return in.op == SsaOp::kConstInt && in.imm == 0;
  };
  auto emit_bail = [](FnCtx& f, SsaValueId bad) {
    if (bad == kInvalidSsaValue) return;
    const auto& in = f.b.Program().insts[bad];
    if (in.op == SsaOp::kConstInt && in.imm == 0) return;
    const SsaValueId any = in.type.IsVector() ? f.b.ReduceOr(bad) : bad;
    auto ifh = f.b.BeginIf("es.err", any, {}, SsaBranchHint::kUnlikely);
    if (f.is_dec_helper) {
      f.b.Return2(f.b.ConstI64(0), f.b.ConstI64(2));
    } else if (f.is_rf_helper) {
      f.b.Return(f.b.ConstI64(2));
    } else {
      f.b.Return(f.b.ConstI64(static_cast<int64_t>(UINT64_MAX)));
    }
    f.b.EndIf(ifh);
  };
  auto hoist_col = [&](FnCtx& f, SsaValueId cols_ptr, size_t c) -> Column {
    const auto& s = read_specs[c];
    const SsaValueId cp = f.b.Gep(
        cols_ptr,
        f.b.ConstI64(static_cast<int64_t>(c * sizeof(EncodedColRuntime))), 1);
    Column h;
    if (s.kind == EK::kConst) {
      if (!s.const_is_null) {
        h.param0 = f.b.DescLoad(cp, offsetof(EncodedColRuntime, param0),
                                SsaType::I64());
      }
      return h;
    }
    h.data = f.b.DescLoad(cp, offsetof(EncodedColRuntime, data),
                          SsaType::Ptr(f.dom_in));
    if (s.has_nulls) {
      h.null_bm = f.b.DescLoad(cp, offsetof(EncodedColRuntime, null_bm),
                               SsaType::Ptr(f.dom_in));
    }
    if (s.kind == EK::kDict || s.kind == EK::kRle || s.kind == EK::kRowRef) {
      h.aux_ptr = f.b.DescLoad(cp, offsetof(EncodedColRuntime, aux_ptr),
                               SsaType::Ptr(f.dom_in));
      h.param1 =
          f.b.DescLoad(cp, offsetof(EncodedColRuntime, param1), SsaType::I64());
    }
    if (s.kind == EK::kRowRef) {
      h.aux_null_bm = f.b.DescLoad(cp, offsetof(EncodedColRuntime, aux_null_bm),
                                   SsaType::Ptr(f.dom_in));
    }
    if (s.kind == EK::kForBp) {
      h.param0 =
          f.b.DescLoad(cp, offsetof(EncodedColRuntime, param0), SsaType::I64());
      h.param1 = s.unit_stride
                     ? f.b.ConstI64(1)
                     : f.b.DescLoad(cp, offsetof(EncodedColRuntime, param1),
                                    SsaType::I64());
      h.first_row =
          s.zero_first_row
              ? f.b.ConstI64(0)
              : f.b.ZExt(
                    f.b.DescLoad(cp, offsetof(EncodedColRuntime, first_row),
                                 SsaType::U32()),
                    SsaType::I64());
    }
    return h;
  };

  // Inline a single RF on an RF-only stage with its column and runtime fields
  // hoisted once before the loop. Outline 2+ RFs or any RF combined with
  // predicate columns to keep hot-loop GPR spills below G5's %rsp limit.
  const bool outline_rf =
      rf_specs.size() > 1U || (!rf_specs.empty() && program.num_inputs > 0U);

  auto open_fn = [&](std::string name, bool is_internal, unsigned extra_args,
                     vector<uint32_t> order) -> FnCtx {
    FnCtx f(std::move(name), SsaType::I64(), "tinylamb.encoded");
    f.b.Program().is_internal = is_internal;
    f.b.Program().no_inline = is_internal;
    f.b.Program().prefer_vec_width = PreferJitVectorWidth();
    f.dom_in = f.b.AddAliasDomain("in", /*readonly=*/true);
    f.dom_out = f.b.AddAliasDomain("out", /*readonly=*/false);
    f.desc = f.b.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(f.dom_in),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(
            has_ext ? sizeof(EncStageRunExtDesc) : sizeof(EncStageRunDesc)),
        .nonnull = true,
        .readonly = true,
        .nocapture = true,
    });
    f.b.Program().facts.SetSlotFact(
        0, SsaFact{.null_state = NullState::kNotNull,
                   .null_strength = FactStrength::kProven});
    f.extra.reserve(extra_args);
    for (unsigned k = 0; k < extra_args; ++k) {
      f.extra.push_back(f.b.AddParam(
          SsaParam{.name = "a" + std::to_string(k), .type = SsaType::I64()}));
    }
    f.cols = f.b.DescLoad(f.desc, offsetof(EncStageRunDesc, cols),
                          SsaType::Ptr(f.dom_in));
    f.lits = f.b.DescLoad(f.desc, offsetof(EncStageRunDesc, lit_vals),
                          SsaType::Ptr(f.dom_in));
    f.sel = f.b.DescLoad(f.desc, offsetof(EncStageRunDesc, sel),
                         SsaType::Ptr(f.dom_in));
    f.count =
        f.b.DescLoad(f.desc, offsetof(EncStageRunDesc, count), SsaType::I64());
    f.rows = f.b.DescLoad(f.desc, offsetof(EncStageRunDesc, out_rows),
                          SsaType::Ptr(f.dom_out));
    f.vals = f.b.DescLoad(f.desc, offsetof(EncStageRunDesc, out_vals),
                          SsaType::Ptr(f.dom_out));
    f.nulls = f.b.DescLoad(f.desc, offsetof(EncStageRunDesc, out_nulls),
                           SsaType::Ptr(f.dom_out));
    if (has_active_mask) {
      f.active_mask =
          f.b.DescLoad(f.desc, offsetof(EncStageRunExtDesc, active_mask),
                       SsaType::Ptr(f.dom_in));
    }
    if (!outline_rf && !rf_specs.empty()) {
      f.rfs = f.b.DescLoad(f.desc, offsetof(EncStageRunExtDesc, rfs),
                           SsaType::Ptr(f.dom_in));
    }
    f.order = std::move(order);
    f.col.resize(read_specs.size());
    f.needed.assign(read_specs.size(), 0);
    f.prog_needed.assign(read_specs.size(), 0);
    f.lit.assign(program.num_frame_slots, kInvalidSsaValue);
    for (const uint32_t id : f.order) {
      const auto& inst = program.code[id];
      if (inst.kind == LK::kInput && !f.prog_needed[inst.lhs]) {
        f.prog_needed[inst.lhs] = 1;
        f.needed[inst.lhs] = 1;
        if (read_specs[inst.lhs].kind == EK::kRle) f.rle.push_back(inst.lhs);
      } else if (inst.kind == LK::kFrameSlot &&
                 f.lit[inst.lhs] == kInvalidSsaValue) {
        f.lit[inst.lhs] = f.b.LoadAt(f.lits, f.b.ConstI64(inst.lhs),
                                     SsaType::I64(), alignof(int64_t));
      }
    }
    if (!outline_rf) {
      for (const auto& rs : rf_specs) {
        f.needed[rs.col_idx] = 1;
      }
    }
    return f;
  };

  auto rle_search = [](LambSsaBuilder& b, const Column& h,
                       SsaValueId pr) -> SsaValueId {
    const std::array<SsaValueId, 2> inits{b.ConstI64(0), h.param1};
    auto wh = b.BeginWhile("es.rb", inits);
    const SsaValueId lo = wh.carried[0];
    const SsaValueId hi = wh.carried[1];
    b.BreakIf(b.Not(b.ICmp(SsaCmpPred::kULt, lo, hi)), wh.carried);
    const SsaValueId mid = b.Add(lo, b.LShr(b.Sub(hi, lo), b.ConstI64(1)));
    const SsaValueId end =
        b.ZExt(b.LoadAt(h.aux_ptr, mid, SsaType::U32(), 4), SsaType::I64());
    const SsaValueId right = b.ICmp(SsaCmpPred::kULe, end, pr);
    const std::array<SsaValueId, 2> next{
        b.Select(right, b.Add(mid, b.ConstI64(1)), lo),
        b.Select(right, hi, mid),
    };
    return b.EndLoop(wh, next)[0];
  };
  auto rle_advance = [](LambSsaBuilder& b, const Column& h, SsaValueId cur,
                        SsaValueId pr) -> SsaValueId {
    auto wh = b.BeginWhile("es.ra", std::array{cur});
    const SsaValueId r = wh.carried[0];
    b.BreakIf(b.Not(b.ICmp(SsaCmpPred::kULt, r, h.param1)), std::array{r});
    const SsaValueId end =
        b.ZExt(b.LoadAt(h.aux_ptr, r, SsaType::U32(), 4), SsaType::I64());
    b.BreakIf(b.Not(b.ICmp(SsaCmpPred::kULe, end, pr)), std::array{r});
    return b.EndLoop(
        wh, std::array{b.Add(r, b.ConstI64(1), SsaCheckMode::kNuw)})[0];
  };
  auto load_byte_aligned = [](LambSsaBuilder& b, SsaValueId ptr, SsaValueId idx,
                              uint8_t width_bytes) -> SsaValueId {
    const SsaType ty = width_bytes == 1U   ? SsaType::U8()
                       : width_bytes == 2U ? SsaType::U16()
                       : width_bytes == 4U ? SsaType::U32()
                                           : SsaType::I64();
    const SsaValueId v = b.LoadAt(ptr, idx, ty, 1);
    return width_bytes == 8U ? v : b.ZExt(v, SsaType::I64());
  };

  auto read_scalar = [&](FnCtx& f, const Column& h, size_t c, SsaValueId pr,
                         bool nullable_row, SsaValueId run) -> SsaLaneVal {
    LambSsaBuilder& b = f.b;
    const auto& s = read_specs[c];
    const SsaValueId bfalse = b.ConstI(SsaType::Bool(), 0);
    const SsaValueId btrue = b.ConstI(SsaType::Bool(), 1);
    if (s.kind == EK::kConst) {
      if (s.const_is_null) return {b.ConstI64(0), btrue, false};
      return {h.param0, bfalse, false};
    }
    auto bit_at = [&](SsaValueId bm, SsaValueId idx) -> SsaValueId {
      if (bm == kInvalidSsaValue) return bfalse;
      return b.LoadBit(bm, idx, 1, /*maybe_absent=*/true);
    };
    const std::array<SsaType, 2> kLaneTys{SsaType::I64(), SsaType::Bool()};
    auto present = [&](SsaValueId absent, const char* tag,
                       auto&& emit_read) -> SsaLaneVal {
      if (is_const_false(b, absent)) return emit_read();
      auto ifh = b.BeginIf(tag, absent, kLaneTys);
      b.BeginElse(ifh, std::array{b.ConstI64(0), btrue});
      const SsaLaneVal x = emit_read();
      const auto res = b.EndIf(ifh, std::array{x.bits, x.is_null});
      return {res[0], res[1], false};
    };
    auto cell = [&](SsaValueId data, SsaValueId bm,
                    SsaValueId idx) -> SsaLaneVal {
      return present(bit_at(bm, idx), "es.cell", [&]() -> SsaLaneVal {
        return {b.LoadAt(data, idx, SsaType::I64(), alignof(uint64_t)), bfalse,
                false};
      });
    };
    const SsaValueId no_row =
        nullable_row
            ? b.ICmp(SsaCmpPred::kEq, pr,
                     b.ConstI64(static_cast<int64_t>(uint64_t{kNullRowIndex})))
            : bfalse;
    return present(no_row, "es.row", [&]() -> SsaLaneVal {
      if (s.kind == EK::kRle) {
        if (run == kInvalidSsaValue) run = rle_search(b, h, pr);
        emit_bail(f, b.ICmp(SsaCmpPred::kUGe, run, h.param1));
        return cell(h.data, h.null_bm, run);
      }
      if (s.kind == EK::kFlat) return cell(h.data, h.null_bm, pr);
      return present(bit_at(h.null_bm, pr), "es.dec", [&]() -> SsaLaneVal {
        if (s.kind == EK::kDict) {
          const SsaValueId code =
              load_byte_aligned(b, h.data, pr, s.width_spec);
          emit_bail(f, b.ICmp(SsaCmpPred::kUGe, code, h.param1));
          return {b.LoadAt(h.aux_ptr, code, SsaType::I64(), alignof(uint64_t)),
                  bfalse, false};
        }
        if (s.kind == EK::kRowRef) {
          const SsaValueId ref = load_byte_aligned(b, h.data, pr, s.width_spec);
          const SsaValueId bad = b.Or(
              b.ICmp(SsaCmpPred::kEq, ref,
                     b.ConstI64(static_cast<int64_t>(uint64_t{kNullRowIndex}))),
              b.ICmp(SsaCmpPred::kUGe, ref, h.param1));
          return present(bad, "es.ref", [&]() -> SsaLaneVal {
            return cell(h.aux_ptr, h.aux_null_bm, ref);
          });
        }
        return {b.ForBpUnpack(h.data, b.Add(h.first_row, pr), h.param0,
                              h.param1, s.width_spec, s.fastlanes, s.msb_first,
                              SsaType::I64()),
                bfalse, false};
      });
    });
  };

  // Module-internal helpers registered on the top-level program in dependency
  // order: `dec_helpers` -> `sel_fn` / `narrow_fn` (or `conj_fns`).
  vector<LambSsaProgram> pending_helpers;
  vector<uint32_t> dec_helper_ids(read_specs.size(), UINT32_MAX);
  auto is_heavy = [&](size_t c) {
    return read_specs[c].kind != EK::kFlat && read_specs[c].kind != EK::kConst;
  };
  auto make_decode_helper = [&](size_t c) -> uint32_t {
    FnCtx f("tinylamb_enc_dec_" + std::to_string(c), SsaType::I64(),
            "tinylamb.encoded");
    f.is_dec_helper = true;
    f.b.Program().return_type2 = SsaType::I64();
    f.b.Program().is_internal = true;
    f.b.Program().no_inline = true;
    f.b.Program().preserve_most = true;
    f.dom_in = f.b.AddAliasDomain("in", /*readonly=*/true);
    const SsaValueId cols_arg = f.b.AddParam(SsaParam{
        .name = "cols",
        .type = SsaType::Ptr(f.dom_in),
        .align = alignof(void*),
        .nonnull = true,
        .readonly = true,
        .nocapture = true,
    });
    f.b.Program().facts.SetSlotFact(
        0, SsaFact{.null_state = NullState::kNotNull,
                   .null_strength = FactStrength::kProven});
    const SsaValueId pr_arg =
        f.b.AddParam(SsaParam{.name = "pr", .type = SsaType::I64()});
    const SsaLaneVal x = read_scalar(f, hoist_col(f, cols_arg, c), c, pr_arg,
                                     /*nullable_row=*/true, kInvalidSsaValue);
    f.b.Return2(x.bits, f.b.ZExt(x.is_null, SsaType::I64()));
    const auto id = static_cast<uint32_t>(pending_helpers.size());
    pending_helpers.push_back(std::move(f.b).Finish());
    return id;
  };

  uint32_t rf_helper_id = UINT32_MAX;
  auto make_rf_helper = [&]() -> uint32_t {
    FnCtx f("tinylamb_enc_rf_check", SsaType::I64(), "tinylamb.encoded");
    f.is_rf_helper = true;
    f.b.Program().is_internal = true;
    f.b.Program().no_inline = true;
    f.b.Program().preserve_most = true;
    f.dom_in = f.b.AddAliasDomain("in", /*readonly=*/true);
    f.dom_out = f.b.AddAliasDomain("out", /*readonly=*/false);
    const SsaValueId desc = f.b.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(f.dom_in),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(EncStageRunExtDesc)),
        .nonnull = true,
        .readonly = true,
        .nocapture = true,
    });
    f.b.Program().facts.SetSlotFact(
        0, SsaFact{.null_state = NullState::kNotNull,
                   .null_strength = FactStrength::kProven});
    const SsaValueId key =
        f.b.AddParam(SsaParam{.name = "key", .type = SsaType::I64()});
    const SsaValueId cols_ptr = f.b.DescLoad(
        desc, offsetof(EncStageRunDesc, cols), SsaType::Ptr(f.dom_in));
    const SsaValueId rfs_ptr = f.b.DescLoad(
        desc, offsetof(EncStageRunExtDesc, rfs), SsaType::Ptr(f.dom_in));
    vector<SsaLaneVal> cached(read_specs.size());
    vector<uint8_t> decoded(read_specs.size(), 0);
    LambSsaBuilder& b = f.b;
    const SsaValueId bfalse = b.ConstI(SsaType::Bool(), 0);
    const SsaValueId btrue = b.ConstI(SsaType::Bool(), 1);
    for (size_t r = 0; r < rf_specs.size(); ++r) {
      const auto& rs = rf_specs[r];
      const size_t c = rs.col_idx;
      if (!decoded[c]) {
        cached[c] = read_scalar(f, hoist_col(f, cols_ptr, c), c, key,
                                /*nullable_row=*/true, kInvalidSsaValue);
        decoded[c] = 1;
      }
      const SsaLaneVal& x = cached[c];
      const SsaValueId rp = b.Gep(
          rfs_ptr,
          b.ConstI64(static_cast<int64_t>(r * sizeof(EncodedRfRuntime))), 1);
      auto check_val = [&]() -> SsaValueId {
        const SsaValueId bits = x.bits;
        auto check_kind = [&]() -> SsaValueId {
          if (rs.kind == RK::kMinMax) return btrue;
          const SsaValueId words = b.DescLoad(
              rp, offsetof(EncodedRfRuntime, words), SsaType::Ptr(f.dom_in));
          const SsaValueId word_mask = b.DescLoad(
              rp, offsetof(EncodedRfRuntime, word_mask), SsaType::I64());
          if (rs.kind == RK::kDenseBits) {
            const SsaValueId lo =
                b.DescLoad(rp, offsetof(EncodedRfRuntime, lo), SsaType::I64());
            const SsaValueId off = b.Sub(bits, lo);
            const SsaValueId widx = b.LShr(off, b.ConstI64(6));
            const SsaValueId word =
                b.LoadAt(words, widx, SsaType::I64(), alignof(uint64_t));
            const SsaValueId bit =
                b.And(b.LShr(word, b.And(off, b.ConstI64(63))), b.ConstI64(1));
            return b.ICmp(SsaCmpPred::kNe, bit, b.ConstI64(0));
          }
          const SsaValueId z = b.HashInt64(bits);
          const SsaValueId widx = b.And(b.LShr(z, b.ConstI64(32)), word_mask);
          const SsaValueId word =
              b.LoadAt(words, widx, SsaType::I64(), alignof(uint64_t));
          const SsaValueId bm = b.BloomWordMask(z);
          return b.ICmp(SsaCmpPred::kEq, b.And(word, bm), bm);
        };
        if (!rs.has_bounds) return check_kind();
        const SsaValueId lo =
            b.DescLoad(rp, offsetof(EncodedRfRuntime, lo), SsaType::I64());
        const SsaValueId hi =
            b.DescLoad(rp, offsetof(EncodedRfRuntime, hi), SsaType::I64());
        const SsaValueId in_bounds = b.And(b.ICmp(SsaCmpPred::kSGe, bits, lo),
                                           b.ICmp(SsaCmpPred::kSLe, bits, hi));
        if (rs.kind == RK::kMinMax) return in_bounds;
        auto bif = b.BeginIf("rf.bd", in_bounds, std::array{SsaType::Bool()});
        const SsaValueId kpass = check_kind();
        b.BeginElse(bif, std::array{kpass});
        return b.EndIf(bif, std::array{bfalse})[0];
      };
      SsaValueId pass = kInvalidSsaValue;
      if (is_const_false(b, x.is_null)) {
        pass = check_val();
      } else {
        auto nif = b.BeginIf("rf.n", x.is_null, std::array{SsaType::Bool()});
        b.BeginElse(nif, std::array{bfalse});
        const SsaValueId ok = check_val();
        pass = b.EndIf(nif, std::array{ok})[0];
      }
      auto rej_if = b.BeginIf("rf.rej", b.Not(pass));
      const SsaValueId rej_out =
          b.DescLoad(rp, offsetof(EncodedRfRuntime, rejected_out),
                     SsaType::Ptr(f.dom_out));
      auto rj_if = b.BeginIf("rf.rj", b.IsNotNullPtr(rej_out));
      const SsaValueId prev =
          b.Load(rej_out, SsaType::I64(), alignof(uint64_t));
      b.Store(rej_out, b.Add(prev, b.ConstI64(1), SsaCheckMode::kNuw),
              alignof(uint64_t));
      b.EndIf(rj_if);
      b.Return(b.ConstI64(0));
      b.EndIf(rej_if);
    }
    b.Return(b.ConstI64(1));
    const auto id = static_cast<uint32_t>(pending_helpers.size());
    pending_helpers.push_back(std::move(f.b).Finish());
    return id;
  };
  if (outline_rf) {
    rf_helper_id = make_rf_helper();
  }

  auto hoist_needed = [&](FnCtx& f, bool all) {
    for (size_t c = 0; c < read_specs.size(); ++c) {
      if (f.needed[c] && (all || dec_helper_ids[c] == UINT32_MAX ||
                          read_specs[c].kind == EK::kRle)) {
        f.col[c] = hoist_col(f, f.cols, c);
      }
    }
    if (!outline_rf && !rf_specs.empty()) {
      f.rf_state.resize(rf_specs.size());
      for (size_t r = 0; r < rf_specs.size(); ++r) {
        const auto& rs = rf_specs[r];
        const SsaValueId rp = f.b.Gep(
            f.rfs,
            f.b.ConstI64(static_cast<int64_t>(r * sizeof(EncodedRfRuntime))),
            1);
        RfState st;
        if (rs.kind != RK::kMinMax) {
          st.words = f.b.DescLoad(rp, offsetof(EncodedRfRuntime, words),
                                  SsaType::Ptr(f.dom_in));
        }
        if (rs.kind == RK::kBloomWord) {
          st.word_mask = f.b.DescLoad(rp, offsetof(EncodedRfRuntime, word_mask),
                                      SsaType::I64());
        }
        if (rs.has_bounds) {
          st.lo =
              f.b.DescLoad(rp, offsetof(EncodedRfRuntime, lo), SsaType::I64());
          st.hi =
              f.b.DescLoad(rp, offsetof(EncodedRfRuntime, hi), SsaType::I64());
        }
        st.rejected_out =
            f.b.DescLoad(rp, offsetof(EncodedRfRuntime, rejected_out),
                         SsaType::Ptr(f.dom_out));
        f.rf_state[r] = st;
      }
    }
  };
  auto lane_bits = [](LambSsaBuilder& b, SsaValueId v) -> SsaValueId {
    const SsaType ty = b.Program().insts[v].type;
    if (ty.kind == SsaScalarKind::kF64) {
      return b.BitCast(v, SsaType::I64(ty.lanes));
    }
    return v;
  };
  auto passes = [&](LambSsaBuilder& b, const SsaLaneVal& x) -> SsaValueId {
    const SsaValueId bits = lane_bits(b, x.bits);
    const SsaType xty = b.Program().insts[bits].type;
    const SsaValueId nz = b.ICmp(SsaCmpPred::kNe, bits, b.ConstI(xty, 0));
    return is_const_false(b, x.is_null) ? nz : b.And(b.Not(x.is_null), nz);
  };
  auto lift_double_input = [&](FnCtx& f, size_t c, const SsaLaneShape& sh,
                               SsaLaneVal* lane) {
    if (!use_guards || sh.width != 1U || c >= read_specs.size() ||
        !input_is_always_double[c] ||
        (!double_input_finite[c] && !double_input_no_nan[c]) ||
        lane->bits == kInvalidSsaValue) {
      return;
    }
    if (f.b.Program().insts[lane->bits].type == SsaType::I64()) {
      lane->bits = f.b.BitCast(lane->bits, SsaType::F64());
    }
  };
  // S11: bridge `StageOptResult` into `LambSsaProgram::facts` using only the
  // widened finite shape classes encoded in `BuildEncodedGuardKey` so global
  // cache hits remain sound (and `kGuarded` is never promoted to `kProven`).
  // Every widened bound contains `0` / `+0.0`, matching NULL-lane payloads.
  auto seed_stage_facts = [&](FnCtx& f, const vector<SsaLaneVal>& vals) {
    if (!use_guards) return;
    LambSsaProgram& ssa = f.b.Program();
    for (const uint32_t id : f.order) {
      if (id >= opt.facts.size() || id >= vals.size()) continue;
      const SsaValueId vid = vals[id].bits;
      if (vid == kInvalidSsaValue || vid >= ssa.insts.size()) continue;
      const SsaInst& sinst = ssa.insts[vid];
      if (sinst.op == SsaOp::kConstInt || sinst.op == SsaOp::kConstF64 ||
          sinst.op == SsaOp::kConstNullPtr || sinst.op == SsaOp::kArg ||
          sinst.op == SsaOp::kRegionArg) {
        continue;
      }
      const ScalarInstFacts& of = opt.facts[id];
      const ValueType vt = program.code[id].type;
      SsaFact sf;
      if (sinst.type.kind == SsaScalarKind::kF64) {
        const DoubleRange& dr = of.double_range;
        if (!dr.is_empty && of.range_strength != FS::kNone) {
          if (dr.IsFiniteNoNan()) {
            constexpr double kMaxF64 = std::numeric_limits<double>::max();
            sf.double_range = DoubleRange::Finite(-kMaxF64, kMaxF64);
            sf.double_range_strength = of.range_strength;
          } else if (!dr.may_be_nan) {
            constexpr double kInf = std::numeric_limits<double>::infinity();
            sf.double_range = DoubleRange{-kInf, kInf, false, false};
            sf.double_range_strength = of.range_strength;
          }
        }
      } else if (sinst.type.kind == SsaScalarKind::kI64 &&
                 (vt == VT::kInt64 || vt == VT::kDate || vt == VT::kTime)) {
        if (of.bool_canonical != FS::kNone) {
          sf.int_range = IntRange::Bounded(0, 1);
          sf.int_range_strength = of.bool_canonical;
        } else if (vt == VT::kDate && of.date_range_check_free != FS::kNone) {
          sf.int_range = IntRange::Bounded(kDateMinDays, kDateMaxDays);
          sf.int_range_strength = of.date_range_check_free;
        } else if (of.range_strength != FS::kNone &&
                   of.narrow_signed_bits > 0U && of.narrow_signed_bits <= 32U) {
          const int64_t lo =
              of.narrow_signed_bits <= 8U
                  ? INT8_MIN
                  : (of.narrow_signed_bits <= 16U ? INT16_MIN : INT32_MIN);
          const int64_t hi =
              of.narrow_signed_bits <= 8U
                  ? INT8_MAX
                  : (of.narrow_signed_bits <= 16U ? INT16_MAX : INT32_MAX);
          sf.int_range = IntRange::Bounded(lo, hi);
          sf.int_range_strength = of.range_strength;
        }
      }
      if (sf.HasAny()) {
        ssa.facts.MeetValueFact(vid, sf);
      }
    }
  };

  struct Group {
    vector<SsaLaneVal> in;
    vector<SsaLaneVal> val;
    SsaValueId err{kInvalidSsaValue};
  };
  auto read_col = [&](FnCtx& f, const SsaLaneShape& sh, size_t c, SsaValueId pr,
                      bool nullable_row, SsaValueId run) -> SsaLaneVal {
    if (!f.needed[c]) return {};
    LambSsaBuilder& b = f.b;
    if (sh.width == 1U) {
      if (dec_helper_ids[c] == UINT32_MAX || run != kInvalidSsaValue) {
        return read_scalar(f, f.col[c], c, pr, nullable_row, run);
      }
      const std::array<SsaValueId, 2> args{f.cols, pr};
      const SsaValueId bits =
          b.CallInternal(dec_helper_ids[c], args, SsaType::I64());
      const SsaValueId status = b.RegionResult(bits, 1, SsaType::I64());
      if (read_specs[c].kind == EK::kDict || read_specs[c].kind == EK::kRle) {
        emit_bail(f, b.ICmp(SsaCmpPred::kEq, status, b.ConstI64(2)));
      }
      return {bits, b.ICmp(SsaCmpPred::kNe, status, b.ConstI64(0)), false};
    }
    const auto& s = read_specs[c];
    const Column& h = f.col[c];
    const SsaType elem_ty = sh.ElemType();
    const SsaValueId no_null = b.ConstI(SsaType::Bool(sh.width), 0);
    if (s.kind == EK::kConst) {
      const SsaValueId v =
          s.const_is_null
              ? b.ConstI(elem_ty, 0)
              : b.Splat(b.Trunc(h.param0, sh.ScalarElemType()), sh.width);
      return {v, b.ConstI(SsaType::Bool(sh.width), s.const_is_null ? 1 : 0),
              false};
    }
    if (s.kind == EK::kFlat) {
      const SsaValueId v64 =
          b.LoadAt(h.data, pr, SsaType::I64(sh.width), alignof(int64_t));
      const SsaValueId v =
          sh.elem == SsaScalarKind::kI64 ? v64 : b.Trunc(v64, elem_ty);
      return {v, no_null, false};
    }
    return {b.ForBpUnpack(h.data, b.Add(h.first_row, pr), h.param0, h.param1,
                          s.width_spec, s.fastlanes, s.msb_first, elem_ty),
            no_null, false};
  };

  auto emit_rows = [&](FnCtx& f, const SsaLaneShape& sh, SsaValueId begin,
                       SsaValueId end, SsaValueId cursor, SsaValueId null_word,
                       bool with_sel, bool in_place, uint32_t root,
                       const string& tag, span<const uint32_t> extra_roots = {})
      -> pair<SsaValueId, SsaValueId> {
    LambSsaBuilder& b = f.b;
    const uint8_t w = sh.width;
    vector<SsaValueId> inits{is_filter ? cursor : null_word};
    const bool carry_rle = w == 1U && !with_sel && !f.rle.empty();
    if (carry_rle) {
      SsaValueId first = begin;
      if (in_place) {
        auto r0_if = b.BeginIf("es.r0", b.ICmp(SsaCmpPred::kULt, begin, end),
                               std::array{SsaType::I64()});
        const SsaValueId row0 =
            b.ZExt(b.LoadAt(f.rows, begin, SsaType::U32(), 4), SsaType::I64());
        b.BeginElse(r0_if, std::array{row0});
        first = b.EndIf(r0_if, std::array{b.ConstI64(0)})[0];
      }
      for (const size_t c : f.rle) {
        inits.push_back(
            is_const_zero64(b, first) ? first : rle_search(b, f.col[c], first));
      }
    }

    auto flush_proj_null = [&](SsaValueId cur_word, SsaValueId row,
                               SsaValueId is_null_bit) -> SsaValueId {
      const SsaValueId bits = w > 1U ? b.BitMask(is_null_bit, SsaType::I64())
                                     : b.ZExt(is_null_bit, SsaType::I64());
      const SsaValueId off = b.And(row, b.ConstI64(63));
      const SsaValueId word = b.Or(cur_word, b.Shl(bits, off));
      const SsaValueId is_flush =
          b.ICmp(SsaCmpPred::kEq, off, b.ConstI64(64U - w));
      auto fl_if = b.BeginIf("es.nfl", is_flush);
      b.StoreAt(f.nulls, b.LShr(row, b.ConstI64(6)), word, 8);
      b.EndIf(fl_if);
      return b.Select(is_flush, b.ConstI64(0), word);
    };

    auto loop = b.BeginLoop(SsaRegionKind::kLoopVec, tag, begin, end, inits,
                            /*lanes=*/w);
    vector<SsaValueId> st = loop.carried;
    const SsaValueId row =
        in_place ? b.ZExt(b.LoadAt(f.rows, loop.iv, SsaType::U32(), 4),
                          SsaType::I64())
                 : loop.iv;
    const SsaValueId key =
        with_sel
            ? b.ZExt(b.LoadAt(f.sel, row, SsaType::U32(), 4), SsaType::I64())
            : row;

    auto emit_body = [&]() {
      Group g;
      g.in.assign(read_specs.size(), {});
      SsaValueId rf_keep = kInvalidSsaValue;
      for (const StageProgram::Op& op : sp.ops) {
        using OK = StageProgram::OpKind;
        switch (op.kind) {
          case OK::kScanCol:
          case OK::kConst:
          case OK::kDecode:
          case OK::kGather: {
            const size_t c = op.scalar_id;
            if (!f.prog_needed[c]) break;
            if (op.kind == OK::kScanCol && read_specs[c].kind != EK::kFlat)
              break;
            SsaValueId run = kInvalidSsaValue;
            if (carry_rle && f.prog_needed[c] &&
                read_specs[c].kind == EK::kRle) {
              const size_t k =
                  1U + static_cast<size_t>(std::ranges::find(f.rle, c) -
                                           f.rle.begin());
              run = st[k] = rle_advance(b, f.col[c], st[k], key);
            }
            g.in[c] = read_col(f, sh, c, key, with_sel, run);
            lift_double_input(f, c, sh, &g.in[c]);
            break;
          }
          case OK::kFilter:
          case OK::kProject:
            g.err = EmitLambScalarToSsa(b, program, opt, f.order, sh, g.in,
                                        f.lit, &g.val);
            seed_stage_facts(f, g.val);
            if (!rf_specs.empty()) {
              emit_bail(f, g.err);
              g.err = kInvalidSsaValue;
              rf_keep = passes(b, g.val[root]);
              for (const uint32_t er : extra_roots) {
                rf_keep = b.And(rf_keep, passes(b, g.val[er]));
              }
            }
            break;
          case OK::kRfApply:
            if (op.aux == 0U && rf_helper_id != UINT32_MAX) {
              auto rf_if =
                  b.BeginIf("es.rf", rf_keep, std::array{SsaType::Bool()});
              const SsaValueId rc = b.CallInternal(
                  rf_helper_id, std::array{f.desc, key}, SsaType::I64());
              emit_bail(f, b.ICmp(SsaCmpPred::kEq, rc, b.ConstI64(2)));
              b.BeginElse(rf_if, std::array{b.ICmp(SsaCmpPred::kNe, rc,
                                                   b.ConstI64(0))});
              rf_keep =
                  b.EndIf(rf_if, std::array{b.ConstI(SsaType::Bool(), 0)})[0];
            } else if (op.aux == 0U && !rf_specs.empty()) {
              // Inline compact RF chains with columns and `rfs` hoisted once
              // before the loop (no `no_inline`/`preserve_most` per-row call).
              vector<SsaLaneVal> rf_vals = g.in;
              vector<uint8_t> rf_ready = f.prog_needed;
              const SsaValueId bfalse = b.ConstI(SsaType::Bool(), 0);
              const SsaValueId btrue = b.ConstI(SsaType::Bool(), 1);
              auto emit_rf_chain = [&](auto&& self, size_t r) -> SsaValueId {
                if (r >= rf_specs.size()) return btrue;
                const auto& rs = rf_specs[r];
                const size_t c = rs.col_idx;
                const bool was_ready = rf_ready[c] != 0;
                if (!was_ready) {
                  rf_vals[c] =
                      read_col(f, sh, c, key, with_sel, kInvalidSsaValue);
                  rf_ready[c] = 1;
                }
                const SsaLaneVal x = rf_vals[c];
                const RfState& rf_st = f.rf_state[r];
                auto check_val = [&]() -> SsaValueId {
                  const SsaValueId bits = x.bits;
                  auto check_kind = [&]() -> SsaValueId {
                    if (rs.kind == RK::kMinMax) return btrue;
                    if (rs.kind == RK::kDenseBits) {
                      const SsaValueId off = b.Sub(bits, rf_st.lo);
                      const SsaValueId widx = b.LShr(off, b.ConstI64(6));
                      const SsaValueId word = b.LoadAt(
                          rf_st.words, widx, SsaType::I64(), alignof(uint64_t));
                      const SsaValueId bit =
                          b.And(b.LShr(word, b.And(off, b.ConstI64(63))),
                                b.ConstI64(1));
                      return b.ICmp(SsaCmpPred::kNe, bit, b.ConstI64(0));
                    }
                    const SsaValueId z = b.HashInt64(bits);
                    const SsaValueId widx =
                        b.And(b.LShr(z, b.ConstI64(32)), rf_st.word_mask);
                    const SsaValueId word = b.LoadAt(
                        rf_st.words, widx, SsaType::I64(), alignof(uint64_t));
                    const SsaValueId bm = b.BloomWordMask(z);
                    return b.ICmp(SsaCmpPred::kEq, b.And(word, bm), bm);
                  };
                  if (!rs.has_bounds) return check_kind();
                  const SsaValueId in_bounds =
                      b.And(b.ICmp(SsaCmpPred::kSGe, bits, rf_st.lo),
                            b.ICmp(SsaCmpPred::kSLe, bits, rf_st.hi));
                  if (rs.kind == RK::kMinMax) return in_bounds;
                  auto bif = b.BeginIf("rf.bd", in_bounds,
                                       std::array{SsaType::Bool()});
                  const SsaValueId kpass = check_kind();
                  b.BeginElse(bif, std::array{kpass});
                  return b.EndIf(bif, std::array{bfalse})[0];
                };
                SsaValueId pass = kInvalidSsaValue;
                if (is_const_false(b, x.is_null)) {
                  pass = check_val();
                } else {
                  auto nif =
                      b.BeginIf("rf.n", x.is_null, std::array{SsaType::Bool()});
                  b.BeginElse(nif, std::array{bfalse});
                  const SsaValueId ok = check_val();
                  pass = b.EndIf(nif, std::array{ok})[0];
                }
                auto pif = b.BeginIf("rf.p", pass, std::array{SsaType::Bool()});
                const SsaValueId rest = self(self, r + 1U);
                b.BeginElse(pif, std::array{rest});
                auto rj_if =
                    b.BeginIf("rf.rj", b.IsNotNullPtr(rf_st.rejected_out));
                const SsaValueId prev = b.Load(
                    rf_st.rejected_out, SsaType::I64(), alignof(uint64_t));
                b.Store(rf_st.rejected_out,
                        b.Add(prev, b.ConstI64(1), SsaCheckMode::kNuw),
                        alignof(uint64_t));
                b.EndIf(rj_if);
                const SsaValueId res = b.EndIf(pif, std::array{bfalse})[0];
                if (!was_ready) {
                  rf_ready[c] = 0;
                }
                return res;
              };
              auto rf_if =
                  b.BeginIf("es.rf", rf_keep, std::array{SsaType::Bool()});
              const SsaValueId chain_ok = emit_rf_chain(emit_rf_chain, 0U);
              b.BeginElse(rf_if, std::array{chain_ok});
              rf_keep = b.EndIf(rf_if, std::array{bfalse})[0];
            }
            break;
          case OK::kErrorBarrier:
            emit_bail(f, g.err);
            break;
          case OK::kOutStore: {
            if (is_filter) {
              SsaValueId keep = rf_keep;
              if (keep == kInvalidSsaValue) {
                keep = passes(b, g.val[root]);
                for (const uint32_t er : extra_roots) {
                  keep = b.And(keep, passes(b, g.val[er]));
                }
              }
              st[0] = EmitAppendRowsSsa(b, keep, row, f.rows, st[0], w,
                                        has_avx512f);
              break;
            }
            const SsaLaneVal& x = g.val[root];
            const SsaValueId raw = lane_bits(b, x.bits);
            const SsaType rty = b.Program().insts[raw].type;
            SsaValueId v = is_const_false(b, x.is_null)
                               ? raw
                               : b.Select(x.is_null, b.ConstI(rty, 0), raw);
            if (w > 1U && sh.elem != SsaScalarKind::kI64) {
              v = sh.IsUnsigned() ? b.ZExt(v, SsaType::I64(w))
                                  : b.SExt(v, SsaType::I64(w));
            }
            b.StoreAt(f.vals, row, v, alignof(uint64_t));
            if (is_const_false(b, x.is_null) && !has_active_mask) break;
            st[0] = flush_proj_null(st[0], row, x.is_null);
            break;
          }
          default:
            break;
        }
      }
    };

    if (has_active_mask) {
      const SsaValueId bfalse = b.ConstI(SsaType::Bool(), 0);
      SsaValueId is_active = kInvalidSsaValue;
      if (with_sel) {
        const SsaValueId valid_row =
            b.ICmp(SsaCmpPred::kNe, key,
                   b.ConstI64(static_cast<int64_t>(uint64_t{kNullRowIndex})));
        auto vrif = b.BeginIf("es.av", valid_row, std::array{SsaType::Bool()});
        const SsaValueId abit =
            b.LoadBit(f.active_mask, key, 1, /*maybe_absent=*/false);
        b.BeginElse(vrif, std::array{abit});
        is_active = b.EndIf(vrif, std::array{bfalse})[0];
      } else {
        is_active = b.LoadBit(f.active_mask, key, 1, /*maybe_absent=*/false);
      }
      const vector<SsaType> st_tys(st.size(), SsaType::I64());
      auto act_if = b.BeginIf("es.act", is_active, st_tys);
      emit_body();
      const vector<SsaValueId> act_yield = st;
      b.BeginElse(act_if, act_yield);
      vector<SsaValueId> inact_yield = loop.carried;
      if (!is_filter) {
        b.StoreAt(f.vals, row, b.ConstI64(0), alignof(uint64_t));
        inact_yield[0] =
            flush_proj_null(loop.carried[0], row, b.ConstI(SsaType::Bool(), 1));
      }
      st = b.EndIf(act_if, inact_yield);
    } else {
      emit_body();
    }

    const auto res = b.EndLoop(loop, st);
    return is_filter ? pair{res[0], null_word} : pair{cursor, res[0]};
  };

  auto finish_rows = [&](FnCtx& f, pair<SsaValueId, SsaValueId> out) {
    if (is_filter) {
      f.b.Return(out.first);
      return;
    }
    auto tfl = f.b.BeginIf(
        "es.tfl", f.b.ICmp(SsaCmpPred::kNe, f.b.And(f.count, f.b.ConstI64(63)),
                           f.b.ConstI64(0)));
    f.b.StoreAt(f.nulls, f.b.LShr(f.count, f.b.ConstI64(6)), out.second, 8);
    f.b.EndIf(tfl);
    f.b.Return(f.count);
  };

  auto emit_null_run = [&](FnCtx& f, SsaValueId begin, SsaValueId end,
                           SsaValueId is_null) {
    LambSsaBuilder& b = f.b;
    if (is_const_false(b, is_null)) return;
    const SsaValueId first = b.LShr(begin, b.ConstI64(6));
    const SsaValueId last = b.LShr(b.Add(end, b.ConstI64(63)), b.ConstI64(6));
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "es.nr", first,
                          b.Select(is_null, last, first), {}, /*lanes=*/1);
    const SsaValueId base = b.Shl(lp.iv, b.ConstI64(6));
    const SsaValueId lo = b.Select(b.ICmp(SsaCmpPred::kULt, begin, base),
                                   b.ConstI64(0), b.Sub(begin, base));
    const SsaValueId room = b.Sub(end, base);
    const SsaValueId hi = b.Select(
        b.ICmp(SsaCmpPred::kULt, room, b.ConstI64(64)), room, b.ConstI64(64));
    const SsaValueId mask =
        b.Shl(b.LShr(b.ConstI64(-1), b.Sub(b.ConstI64(64), b.Sub(hi, lo))), lo);
    const SsaValueId p = b.Gep(f.nulls, lp.iv, 8);
    b.Store(p, b.Or(b.Load(p, SsaType::I64(), 8), mask), 8);
    b.EndLoop(lp, {});
  };

  auto emit_uniform_span = [&](FnCtx& f, SsaValueId begin, SsaValueId end,
                               SsaValueId cursor, const SsaLaneVal& x,
                               const char* fill_tag,
                               const char* proj_tag) -> SsaValueId {
    LambSsaBuilder& b = f.b;
    SsaValueId n = b.Sub(end, begin);
    if (is_filter) {
      n = b.Select(passes(b, x), n, b.ConstI64(0));
      auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, fill_tag, b.ConstI64(0), n,
                            {}, /*lanes=*/1);
      b.StoreAt(f.rows, b.Add(cursor, lp.iv),
                b.Trunc(b.Add(begin, lp.iv), SsaType::U32()), 4);
      b.EndLoop(lp, {});
    } else {
      const SsaValueId raw = lane_bits(b, x.bits);
      const SsaValueId v = is_const_false(b, x.is_null)
                               ? raw
                               : b.Select(x.is_null, b.ConstI64(0), raw);
      auto lp =
          b.BeginLoop(SsaRegionKind::kLoopVec, proj_tag, begin, end, {}, 1);
      b.StoreAt(f.vals, lp.iv, v, 8);
      b.EndLoop(lp, {});
      emit_null_run(f, begin, end, x.is_null);
    }
    return n;
  };

  const SsaLaneShape scalar_shape{.width = 1, .elem = SsaScalarKind::kI64};
  vector<uint32_t> full_order(program.code.size());
  std::iota(full_order.begin(), full_order.end(), uint32_t{0});

  auto is_order_simd_ok = [&](span<const uint32_t> order) -> bool {
    if (single_rle || has_ext || w64 < 2U) return false;
    for (const uint32_t id : order) {
      const auto& ins = program.code[id];
      if (ins.type == VT::kDouble) return false;
      using K = LambScalar::Kind;
      switch (ins.kind) {
        case K::kInput: {
          const auto& s = read_specs[ins.lhs];
          if (s.is_f64 || s.has_nulls) return false;
          if (s.kind != EK::kFlat && s.kind != EK::kConst &&
              !(s.kind == EK::kForBp && (s.fastlanes || s.width_spec == 0U ||
                                         IsByteAlignedWidth(s.width_spec)))) {
            return false;
          }
          break;
        }
        case K::kMask:
        case K::kImm:
        case K::kNull:
        case K::kFrameSlot:
        case K::kInRange:
        case K::kSelect:
        case K::kCoalesce:
          break;
        case K::kUnary:
          if (ins.unary == UO::kMinus) return false;
          break;
        case K::kBinary:
          if (!IsComparison(ins.op) && !LambScalar::IsLogical(ins.op) &&
              ins.op != BO::kAdd && ins.op != BO::kSubtract &&
              ins.op != BO::kMultiply) {
            return false;
          }
          break;
        default:
          return false;
      }
    }
    return true;
  };
  auto pick_narrow = [&](span<const uint32_t> order, int64_t* lo_out,
                         int64_t* hi_out) -> SsaLaneShape {
    SsaLaneShape narrow{
        .width = 1, .elem = SsaScalarKind::kVoid, .checked = false};
    *lo_out = 0;
    *hi_out = 0;
    if (order.size() > 48U || !host_feats) return narrow;
    unsigned add_sub = 0;
    unsigned col_bits = 8U;
    bool fits = true;
    bool any_fl = false;
    bool any_flat = false;
    for (const uint32_t id : order) {
      const auto& ins = program.code[id];
      if (ins.kind == LK::kBinary) {
        fits &= ins.op != BO::kMultiply;
        add_sub += ins.op == BO::kAdd || ins.op == BO::kSubtract;
      }
      if (ins.kind != LK::kInput) continue;
      const auto& s = read_specs[ins.lhs];
      unsigned need = 0U;
      if (s.kind == EK::kForBp && s.fastlanes) {
        any_fl = true;
        fits &= s.width_spec >= 1U && s.width_spec <= 31U;
        need = s.width_spec + 1U;
      } else if (s.kind == EK::kForBp) {
        need = s.width_spec;
      } else if (s.kind == EK::kFlat) {
        any_flat = true;
        const auto* f = id < opt.facts.size() ? &opt.facts[id] : nullptr;
        fits &= f != nullptr && f->range_strength != FS::kNone &&
                f->narrow_signed_bits != 0U;
        need = f != nullptr ? f->narrow_signed_bits : 64U;
      }
      col_bits = std::max(col_bits, need);
    }
    if (any_fl) col_bits = std::max(col_bits, 16U);
    const auto scale = static_cast<int64_t>(add_sub + 1U);
    auto try_lane = [&](unsigned bits, int64_t lo, int64_t hi) {
      if (narrow.elem != SsaScalarKind::kVoid || !fits || col_bits > bits ||
          add_sub > 3U) {
        return;
      }
      for (const uint32_t id : order) {
        const auto& ins = program.code[id];
        if (ins.kind != LK::kImm) continue;
        const int64_t v = program.imm_words[ins.lhs];
        if (v < lo / scale || v > hi / scale) return;
      }
      unsigned w = SimdLaneWidthForBits(*host_feats, static_cast<uint8_t>(bits),
                                        PreferJitVectorWidth());
      if (any_fl) w = std::min(w, 32U);
      if (w <= w64 || w > 64U) return;
      narrow.width = static_cast<uint8_t>(w);
      narrow.elem =
          bits == 8U
              ? (lo == 0 ? SsaScalarKind::kU8 : SsaScalarKind::kI8)
              : (bits == 16U ? SsaScalarKind::kI16 : SsaScalarKind::kI32);
      *lo_out = lo / scale;
      *hi_out = hi / scale;
    };
    if (is_filter && any_fl) try_lane(32U, INT32_MIN, INT32_MAX);
    if (add_sub == 0U && !any_flat) try_lane(8U, 0, UINT8_MAX);
    if (add_sub == 0U) try_lane(8U, INT8_MIN, INT8_MAX);
    try_lane(16U, INT16_MIN, INT16_MAX);
    try_lane(32U, INT32_MIN, INT32_MAX);
    return narrow;
  };

  auto emit_simd_range =
      [&](FnCtx& f, SsaValueId begin, SsaValueId end, SsaValueId cursor,
          uint32_t root, const SsaLaneShape& narrow, int64_t lane_lo,
          int64_t lane_hi, uint32_t narrow_helper_id, const string& pfx,
          span<const uint32_t> extra_roots = {})
      -> pair<SsaValueId, pair<SsaValueId, SsaValueId>> {
    LambSsaBuilder& b = f.b;
    auto emit_wide = [&]() -> std::array<SsaValueId, 3> {
      SsaValueId aligned = b.ConstI(SsaType::Bool(), 1);
      for (size_t c = 0; c < read_specs.size(); ++c) {
        const auto& s = read_specs[c];
        if (f.needed[c] && s.kind == EK::kForBp && s.fastlanes &&
            s.width_spec > 0U && s.width_spec != 32U && s.width_spec != 64U) {
          aligned = b.And(
              aligned, b.ICmp(SsaCmpPred::kEq,
                              b.And(b.Add(f.col[c].first_row, begin),
                                    b.ConstI64(static_cast<int64_t>(w64 - 1U))),
                              b.ConstI64(0)));
        }
      }
      const SsaValueId wide_len =
          b.And(b.Sub(end, begin), b.ConstI64(~static_cast<int64_t>(w64 - 1U)));
      const SsaValueId start = b.Select(aligned, b.Add(begin, wide_len), begin);
      const auto at = emit_rows(f, {.width = w64, .elem = SsaScalarKind::kI64},
                                begin, start, cursor, b.ConstI64(0), false,
                                false, root, pfx + ".v", extra_roots);
      return {start, at.first, at.second};
    };

    if (narrow.elem == SsaScalarKind::kVoid) {
      const auto wres = emit_wide();
      return {wres[0], {wres[1], wres[2]}};
    }

    SsaValueId ok = b.ConstI(SsaType::Bool(), 1);
    auto require_in_lane = [&](SsaValueId v) {
      const SsaValueId out_of_range =
          b.Or(b.ICmp(SsaCmpPred::kSLt, v, b.ConstI64(lane_lo)),
               b.ICmp(SsaCmpPred::kSGt, v, b.ConstI64(lane_hi)));
      ok = b.And(ok, b.Not(out_of_range));
    };
    for (size_t c = 0; c < read_specs.size(); ++c) {
      const auto& s = read_specs[c];
      const Column& h = f.col[c];
      if (!f.needed[c]) continue;
      if (s.kind == EK::kConst && !s.const_is_null) require_in_lane(h.param0);
      if (s.kind != EK::kForBp) continue;
      if (s.fastlanes) {
        ok = b.And(
            ok,
            b.ICmp(SsaCmpPred::kEq,
                   b.And(b.Add(h.first_row, begin),
                         b.ConstI64(static_cast<int64_t>(narrow.width - 1U))),
                   b.ConstI64(0)));
      }
      const uint64_t max_code =
          s.width_spec == 0U ? 0U : (uint64_t{1} << s.width_spec) - 1U;
      const SsaValueId reach =
          b.Mul(b.ConstI(SsaType::U64(), static_cast<int64_t>(max_code)),
                h.param1, SsaCheckMode::kCheckedOvf);
      const SsaValueId ovf = b.RegionResult(reach, 1, SsaType::Bool());
      const SsaValueId top = b.Add(h.param0, reach, SsaCheckMode::kCheckedOvf);
      const SsaValueId top_ovf = b.RegionResult(top, 1, SsaType::Bool());
      ok = b.And(ok,
                 b.And(b.Not(b.Or(ovf, top_ovf)),
                       b.ICmp(SsaCmpPred::kULe, reach, b.ConstI64(INT64_MAX))));
      require_in_lane(h.param0);
      require_in_lane(top);
    }
    for (const SsaValueId lit : f.lit) {
      if (lit != kInvalidSsaValue) require_in_lane(lit);
    }
    const uint64_t step = is_filter ? narrow.width : 64U;
    const SsaValueId span_n =
        b.And(b.Sub(end, begin), b.ConstI64(~static_cast<int64_t>(step - 1U)));
    const SsaValueId narrow_end = b.Add(begin, span_n);
    ok = b.And(ok, b.ICmp(SsaCmpPred::kNe, span_n, b.ConstI64(0)));

    const std::array<SsaType, 3> kResTys{SsaType::I64(), SsaType::I64(),
                                         SsaType::I64()};
    auto nif = b.BeginIf(pfx + ".nar", ok, kResTys);
    SsaValueId narrow_out = kInvalidSsaValue;
    if (narrow_helper_id != UINT32_MAX) {
      const std::array<SsaValueId, 2> args{f.desc, narrow_end};
      narrow_out = b.CallInternal(narrow_helper_id, args, SsaType::I64());
    } else {
      const auto no =
          emit_rows(f, narrow, begin, narrow_end, cursor, b.ConstI64(0), false,
                    false, root, pfx + ".nv", extra_roots);
      narrow_out = is_filter ? no.first : narrow_end;
    }
    b.BeginElse(nif, std::array{narrow_end, narrow_out, b.ConstI64(0)});
    const auto wres = emit_wide();
    const auto merged = b.EndIf(nif, wres);
    return {merged[0], {merged[1], merged[2]}};
  };

  auto attach_helpers = [&](LambSsaProgram& main_prog) {
    bool any_simd = main_prog.is_explicit_simd;
    for (auto& hp : pending_helpers) {
      any_simd |= hp.is_explicit_simd;
      main_prog.helpers.push_back(std::move(hp));
    }
    main_prog.is_explicit_simd = any_simd;
    pending_helpers.clear();
  };

  // Fuse compact all-SIMD multi-conjunct filters into one Path C SIMD pass.
  const bool simd_ok = is_order_simd_ok(full_order);
  if (!all_const && conjuncts.size() >= 2U && simd_ok &&
      program.num_frame_slots <= 8U && program.code.size() <= 40U) {
    vector<uint8_t> seen_col(read_specs.size(), 0);
    size_t distinct_cols = 0;
    for (const auto& ins : program.code) {
      if (ins.kind == LK::kInput && !seen_col[ins.lhs]) {
        seen_col[ins.lhs] = 1;
        ++distinct_cols;
      }
    }
    if (distinct_cols <= 4U) conjuncts.clear();
  }

  // Path S1/S2 + L19 vertical slicing + L5a tiled conjunct chain.
  if (!all_const && conjuncts.size() >= 2U) {
    vector<vector<uint32_t>> conj_cones;
    conj_cones.reserve(conjuncts.size());
    for (const uint32_t r : conjuncts) conj_cones.push_back(conjunct_cone(r));
    size_t simd_prefix = 0U;
    vector<uint32_t> prefix_order;
    if (program.num_frame_slots <= 8U) {
      vector<uint8_t> merged(program.code.size(), 0);
      vector<uint8_t> seen_col(read_specs.size(), 0);
      size_t merged_cnt = 0U;
      size_t distinct_cols = 0U;
      for (size_t ci = 0; ci < conjuncts.size(); ++ci) {
        if (!is_order_simd_ok(conj_cones[ci])) break;
        size_t add_inst = 0U;
        size_t add_col = 0U;
        for (const uint32_t id : conj_cones[ci]) {
          if (merged[id]) continue;
          ++add_inst;
          const auto& ins = program.code[id];
          if (ins.kind == LK::kInput && !seen_col[ins.lhs]) ++add_col;
        }
        if (merged_cnt + add_inst > 40U || distinct_cols + add_col > 4U) break;
        for (const uint32_t id : conj_cones[ci]) {
          if (merged[id]) continue;
          merged[id] = 1;
          ++merged_cnt;
          const auto& ins = program.code[id];
          if (ins.kind == LK::kInput && !seen_col[ins.lhs]) {
            seen_col[ins.lhs] = 1;
            ++distinct_cols;
          }
        }
        ++simd_prefix;
      }
      if (simd_prefix >= 2U) {
        for (uint32_t id = 0; id < merged.size(); ++id) {
          if (merged[id]) prefix_order.push_back(id);
        }
      }
    }

    vector<uint32_t> conj_helper_ids;
    for (size_t ci = 0; ci < conjuncts.size();) {
      const bool is_fused = ci == 0U && simd_prefix >= 2U;
      const size_t step = is_fused ? simd_prefix : 1U;
      const span<const uint32_t> extra =
          is_fused ? span<const uint32_t>(conjuncts.data() + 1U, step - 1U)
                   : span<const uint32_t>{};
      FnCtx cf =
          open_fn("tinylamb_enc_conj_" + std::to_string(conj_helper_ids.size()),
                  /*is_internal=*/true, /*extra_args=*/3U,
                  is_fused ? std::move(prefix_order) : conj_cones[ci]);
      hoist_needed(cf, /*all=*/true);
      const SsaValueId begin = cf.extra[0];
      const SsaValueId end = cf.extra[1];
      const SsaValueId out = cf.extra[2];
      const bool conj_in_place = !conj_helper_ids.empty();
      const bool conj_all_const =
          std::ranges::all_of(cf.order, [&](uint32_t id) {
            const auto& ins = program.code[id];
            return ins.kind != LK::kInput ||
                   read_specs[ins.lhs].kind == EK::kConst;
          });
      if (conj_all_const) {
        // Row-invariant conjunct: evaluate once outside any loop so constant
        // FALSE returns `out` in O(1) without leaving an empty counted loop.
        vector<SsaLaneVal> cin(read_specs.size());
        for (size_t c = 0; c < read_specs.size(); ++c) {
          if (cf.needed[c]) {
            cin[c] = read_col(cf, scalar_shape, c, cf.b.ConstI64(0), false,
                              kInvalidSsaValue);
            lift_double_input(cf, c, scalar_shape, &cin[c]);
          }
        }
        vector<SsaLaneVal> cvals;
        const SsaValueId cerr = EmitLambScalarToSsa(
            cf.b, program, opt, cf.order, scalar_shape, cin, cf.lit, &cvals);
        seed_stage_facts(cf, cvals);
        emit_bail(cf, cerr);
        SsaValueId ckeep = passes(cf.b, cvals[conjuncts[ci]]);
        for (const uint32_t er : extra) {
          ckeep = cf.b.And(ckeep, passes(cf.b, cvals[er]));
        }
        auto ck_if = cf.b.BeginIf("ec.ck", ckeep);
        const SsaValueId n_rows = cf.b.Sub(end, begin);
        auto copy_lp = cf.b.BeginLoop(SsaRegionKind::kLoopVec, "ec.cp", begin,
                                      end, std::array{out}, 1);
        const SsaValueId row =
            conj_in_place ? cf.b.LoadAt(cf.rows, copy_lp.iv, SsaType::U32(), 4)
                          : cf.b.Trunc(copy_lp.iv, SsaType::U32());
        cf.b.StoreAt(cf.rows, copy_lp.carried[0], row, 4);
        const SsaValueId nxt_out =
            cf.b.Add(copy_lp.carried[0], cf.b.ConstI64(1), SsaCheckMode::kNuw);
        (void)cf.b.EndLoop(copy_lp, std::array{nxt_out});
        cf.b.Return(cf.b.Add(out, n_rows, SsaCheckMode::kNuw));
        cf.b.BeginElse(ck_if);
        cf.b.Return(out);
        cf.b.EndIf(ck_if);
      } else {
        auto sel_if = cf.b.BeginIf("ec.sel", cf.b.IsNotNullPtr(cf.sel));
        cf.b.Return(
            emit_rows(cf, scalar_shape, begin, end, out, cf.b.ConstI64(0),
                      /*with_sel=*/true,
                      /*in_place=*/conj_in_place, conjuncts[ci], "ec.sl", extra)
                .first);
        cf.b.BeginElse(sel_if);
        if (ci == 0U && is_order_simd_ok(cf.order)) {
          int64_t clo = 0;
          int64_t chi = 0;
          const SsaLaneShape cnarrow = pick_narrow(cf.order, &clo, &chi);
          const auto [tail, at] =
              emit_simd_range(cf, begin, end, out, conjuncts[0], cnarrow, clo,
                              chi, UINT32_MAX, "ec", extra);
          cf.b.Return(emit_rows(cf, scalar_shape, tail, end, at.first,
                                cf.b.ConstI64(0), false, false, conjuncts[0],
                                "ec.dl", extra)
                          .first);
        } else {
          cf.b.Return(emit_rows(cf, scalar_shape, begin, end, out,
                                cf.b.ConstI64(0), false,
                                /*in_place=*/conj_in_place, conjuncts[ci],
                                "ec.dl", extra)
                          .first);
        }
        cf.b.EndIf(sel_if);
      }
      const auto hid = static_cast<uint32_t>(pending_helpers.size());
      pending_helpers.push_back(std::move(cf.b).Finish());
      conj_helper_ids.push_back(hid);
      ci += step;
    }

    FnCtx f = open_fn(string(fn_name), /*is_internal=*/false, 0U, {});
    auto tile_loop = f.b.BeginLoop(
        SsaRegionKind::kLoopTile, "es.tile", f.b.ConstI64(0), f.count,
        std::array{f.b.ConstI64(0)}, /*lanes=*/1, tile_rows, /*trip_hint=*/0,
        /*nuw_step=*/false);
    const SsaValueId rem = f.b.Sub(f.count, tile_loop.iv);
    const SsaValueId tlen =
        f.b.Select(f.b.ICmp(SsaCmpPred::kULt, rem, f.b.ConstI64(tile_rows)),
                   rem, f.b.ConstI64(tile_rows));
    const SsaValueId tend = f.b.Add(tile_loop.iv, tlen, SsaCheckMode::kNuw);

    auto run_chain = [&](auto&& self, size_t ci, SsaValueId beg,
                         SsaValueId end_v, SsaValueId st0) -> SsaValueId {
      const std::array<SsaValueId, 4> cargs{f.desc, beg, end_v, st0};
      const SsaValueId next_end =
          f.b.CallInternal(conj_helper_ids[ci], cargs, SsaType::I64());
      emit_bail(f, f.b.ICmp(SsaCmpPred::kEq, next_end,
                            f.b.ConstI64(static_cast<int64_t>(UINT64_MAX))));
      if (ci + 1U == conj_helper_ids.size()) return next_end;
      auto stop_if = f.b.BeginIf("es.c" + std::to_string(ci),
                                 f.b.ICmp(SsaCmpPred::kEq, next_end, st0),
                                 std::array{SsaType::I64()});
      f.b.BeginElse(stop_if, std::array{next_end});
      const SsaValueId rest = self(self, ci + 1U, st0, next_end, st0);
      return f.b.EndIf(stop_if, std::array{rest})[0];
    };
    const SsaValueId tile_out =
        run_chain(run_chain, 0U, tile_loop.iv, tend, tile_loop.carried[0]);
    const SsaValueId total_out =
        f.b.EndLoop(tile_loop, std::array{tile_out})[0];
    f.b.Return(total_out);
    LambSsaProgram prog = std::move(f.b).Finish();
    attach_helpers(prog);
    return prog;
  }

  // Path A: all-kConst stage evaluated once in the prologue (kUniform).
  if (all_const) {
    FnCtx f = open_fn(string(fn_name), /*is_internal=*/false, 0U, full_order);
    hoist_needed(f, /*all=*/true);
    auto z_if = f.b.BeginIf(
        "es.cz", f.b.ICmp(SsaCmpPred::kEq, f.count, f.b.ConstI64(0)));
    f.b.Return(f.b.ConstI64(0));
    f.b.EndIf(z_if);
    Group g;
    for (size_t c = 0; c < read_specs.size(); ++c) {
      g.in.push_back(read_col(f, scalar_shape, c, f.b.ConstI64(0), false,
                              kInvalidSsaValue));
      lift_double_input(f, c, scalar_shape, &g.in.back());
    }
    g.err = EmitLambScalarToSsa(f.b, program, opt, f.order, scalar_shape, g.in,
                                f.lit, &g.val);
    seed_stage_facts(f, g.val);
    emit_bail(f, g.err);
    f.b.Return(emit_uniform_span(f, f.b.ConstI64(0), f.count, f.b.ConstI64(0),
                                 g.val.back(), "es.cfl", "es.cp"));
    return std::move(f.b).Finish();
  }

  // Heavy codecs decode in noinline PreserveMost helpers when >= 2 heavy cols.
  if (!single_rle && !has_ext) {
    size_t heavy = 0;
    for (size_t c = 0; c < read_specs.size(); ++c) heavy += is_heavy(c);
    for (size_t c = 0; c < read_specs.size() && heavy >= 2U; ++c) {
      if (is_heavy(c)) dec_helper_ids[c] = make_decode_helper(c);
    }
  }

  FnCtx sel_ctx =
      open_fn("tinylamb_enc_sel", /*is_internal=*/true, 0U, full_order);
  hoist_needed(sel_ctx, /*all=*/false);
  finish_rows(sel_ctx, emit_rows(sel_ctx, scalar_shape, sel_ctx.b.ConstI64(0),
                                 sel_ctx.count, sel_ctx.b.ConstI64(0),
                                 sel_ctx.b.ConstI64(0), /*with_sel=*/true,
                                 /*in_place=*/false, root_id, "es.sl"));
  const auto sel_helper_id = static_cast<uint32_t>(pending_helpers.size());
  pending_helpers.push_back(std::move(sel_ctx.b).Finish());

  int64_t lane_lo = 0;
  int64_t lane_hi = 0;
  const SsaLaneShape narrow =
      simd_ok ? pick_narrow(full_order, &lane_lo, &lane_hi)
              : SsaLaneShape{.width = 1, .elem = SsaScalarKind::kVoid};
  uint32_t narrow_helper_id = UINT32_MAX;
  if (narrow.elem != SsaScalarKind::kVoid) {
    FnCtx nb =
        open_fn("tinylamb_enc_narrow", /*is_internal=*/true, 1U, full_order);
    hoist_needed(nb, /*all=*/true);
    const SsaValueId end_arg = nb.extra[0];
    const auto out =
        emit_rows(nb, narrow, nb.b.ConstI64(0), end_arg, nb.b.ConstI64(0),
                  nb.b.ConstI64(0), false, false, root_id, "es.nv");
    nb.b.Return(is_filter ? out.first : end_arg);
    narrow_helper_id = static_cast<uint32_t>(pending_helpers.size());
    pending_helpers.push_back(std::move(nb.b).Finish());
  }

  FnCtx f = open_fn(string(fn_name), /*is_internal=*/false, 0U, full_order);
  hoist_needed(f, /*all=*/simd_ok || (!outline_rf && !rf_specs.empty()));
  auto sel_if = f.b.BeginIf("es.sel", f.b.IsNotNullPtr(f.sel));
  f.b.Return(
      f.b.CallInternal(sel_helper_id, std::array{f.desc}, SsaType::I64()));
  f.b.EndIf(sel_if);

  // Path B: single RLE column evaluated once per run (FreqScope::kRun).
  if (single_rle) {
    const std::array<SsaValueId, 2> rle_inits{f.b.ConstI64(0), f.b.ConstI64(0)};
    auto lp = f.b.BeginLoop(SsaRegionKind::kLoopRun, "es.rle", f.b.ConstI64(0),
                            f.col[0].param1, rle_inits, /*lanes=*/1);
    const SsaValueId begin = lp.carried[0];
    const SsaValueId raw_end = f.b.ZExt(
        f.b.LoadAt(f.col[0].aux_ptr, lp.iv, SsaType::U32(), 4), SsaType::I64());
    const SsaValueId end = f.b.Select(
        f.b.ICmp(SsaCmpPred::kULt, raw_end, f.count), raw_end, f.count);
    auto run_if = f.b.BeginIf("es.rrun", f.b.ICmp(SsaCmpPred::kULt, begin, end),
                              std::array{SsaType::I64()});
    Group g;
    g.in = {read_col(f, scalar_shape, 0, begin, false, lp.iv)};
    lift_double_input(f, 0, scalar_shape, &g.in[0]);
    g.err = EmitLambScalarToSsa(f.b, program, opt, f.order, scalar_shape, g.in,
                                f.lit, &g.val);
    seed_stage_facts(f, g.val);
    emit_bail(f, g.err);
    const SsaValueId added = f.b.Add(
        lp.carried[1], emit_uniform_span(f, begin, end, lp.carried[1],
                                         g.val.back(), "es.rfill", "es.rpf"));
    f.b.BeginElse(run_if, std::array{added});
    const SsaValueId next_out = f.b.EndIf(run_if, std::array{lp.carried[1]})[0];
    const auto res = f.b.EndLoop(lp, std::array{end, next_out});
    f.b.Return(res[1]);
    LambSsaProgram prog = std::move(f.b).Finish();
    attach_helpers(prog);
    return prog;
  }

  // Path C: [narrow lanes | <W x i64> lanes] + scalar tail.
  SsaValueId start = f.b.ConstI64(0);
  pair<SsaValueId, SsaValueId> at{f.b.ConstI64(0), f.b.ConstI64(0)};
  if (simd_ok) {
    std::tie(start, at) =
        emit_simd_range(f, f.b.ConstI64(0), f.count, f.b.ConstI64(0), root_id,
                        narrow, lane_lo, lane_hi, narrow_helper_id, "es");
  }
  finish_rows(f, emit_rows(f, scalar_shape, start, f.count, at.first, at.second,
                           false, false, root_id, "es.sc"));
  LambSsaProgram prog = std::move(f.b).Finish();
  attach_helpers(prog);
  return prog;
}

constexpr array<const char*, JitEncodedCodecStage::kKernelCount> kEncCodecSyms{
    kEncDictU8Sym, kEncDictU16U32Sym, kEncDictProbeSym, kEncFlUnpackSym,
    kEncRowRefSym};

CompiledModPtr EmitEncodedCodecModule(uint8_t kernel, JitCompileTier tier) {
  if (kernel >= JitEncodedCodecStage::kKernelCount) return nullptr;
  InitializeLlvm();
  const char* sym = kEncCodecSyms[kernel];
  auto prog = BuildEncodedCodecSsaProgram(
      static_cast<JitEncodedCodecStage::Kernel>(kernel), tier);
  if (!prog) return nullptr;
  return CompileLambSsaProgram(*prog, tier, sym);
}

LazyKernelFamily& EncodedCodecKernels() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const family = new LazyKernelFamily(
      kEncCodecSyms, EmitEncodedCodecModule, JitCompileTier::kTierA);
  return *family;
}

optional<pair<CompiledModPtr, DescRetFn>> LookupOrCompileEncodedStage(
    const LambScalar& program,
    span<const StageProgram::EncodedReadSpec> read_specs, bool is_filter,
    const StageInputGuards* guards,
    span<const StageProgram::EncodedRfSpec> rf_specs, bool has_active_mask,
    bool compile_on_miss) noexcept {
  if (!JitInt64Kernels::Available() || IsJitProcessExiting() ||
      !ValidateEncodedProgram(program, read_specs, is_filter, rf_specs)) {
    return std::nullopt;
  }
  try {
    const auto tier = ResolveJitCompileTier(JitCompileTier::kTierA);
    const bool has_ext = has_active_mask || !rf_specs.empty();
    string guard_bits;
    bool wp_all_unchecked = false;
    if (!has_ext) {
      BuildEncodedGuardKey(program, is_filter, tier, guards, &guard_bits,
                           &wp_all_unchecked);
    }
    const StageInputGuards* eff_guards =
        (!has_ext && (!guard_bits.empty() || wp_all_unchecked)) ? guards
                                                                : nullptr;
    EncStageCacheKey key{
        program,
        vector<StageProgram::EncodedReadSpec>(read_specs.begin(),
                                              read_specs.end()),
        vector<StageProgram::EncodedRfSpec>(rf_specs.begin(), rf_specs.end()),
        is_filter,
        has_active_mask,
        static_cast<uint8_t>((static_cast<unsigned>(tier) << 1U) |
                             (IsJitOptDisabled() ? 1U : 0U)),
        wp_all_unchecked,
        std::move(guard_bits)};
    auto handle = EncodedStageJitCache().Lookup(key);
    if (!handle) {
      if (!compile_on_miss || !HasJitCompileBudget()) return std::nullopt;
      handle = EncodedStageJitCache().GetOrCompile(
          key,
          [&]() -> CompiledModPtr {
            InitializeLlvm();
            auto prog = BuildEncodedStageSsaProgram(
                program, read_specs, is_filter, kEncStageSym, tier, eff_guards,
                wp_all_unchecked, rf_specs, has_active_mask);
            return prog ? CompileLambSsaProgram(*prog, tier,
                                                "tinylamb_encoded_stage")
                        : nullptr;
          },
          kChargedBytesOf);
      if (!handle) return std::nullopt;
    }
    auto fn = handle->Lookup<DescRetFn>(kEncStageSym);
    if (!fn) return std::nullopt;
    return pair{std::move(handle), fn};
  } catch (...) {
    return std::nullopt;
  }
}

}  // namespace
optional<JitEncodedCodecStage> JitEncodedCodecStage::Acquire(
    Kernel kernel) noexcept {
  const auto k = static_cast<uint8_t>(kernel);
  CompiledModPtr handle =
      EncodedCodecKernels().Acquire(k, /*allow_async_compile=*/true);
  void* fn =
      handle ? handle->Lookup<void*>(EncodedCodecKernels().Sym(k)) : nullptr;
  if (fn == nullptr) return std::nullopt;
  return JitEncodedCodecStage(std::move(handle), kernel, fn);
}

optional<JitEncodedStage> JitEncodedStage::Lookup(
    const LambScalar& program,
    span<const StageProgram::EncodedReadSpec> read_specs, bool is_filter,
    const StageInputGuards* guards,
    span<const StageProgram::EncodedRfSpec> rf_specs,
    bool has_active_mask) noexcept {
  auto res = LookupOrCompileEncodedStage(program, read_specs, is_filter, guards,
                                         rf_specs, has_active_mask,
                                         /*compile_on_miss=*/false);
  if (!res) return std::nullopt;
  return JitEncodedStage(std::move(res->first), res->second, read_specs.size(),
                         program.num_frame_slots, is_filter, rf_specs,
                         has_active_mask);
}

optional<JitEncodedStage> JitEncodedStage::Compile(
    const LambScalar& program,
    span<const StageProgram::EncodedReadSpec> read_specs, bool is_filter,
    const StageInputGuards* guards,
    span<const StageProgram::EncodedRfSpec> rf_specs,
    bool has_active_mask) noexcept {
  auto res = LookupOrCompileEncodedStage(program, read_specs, is_filter, guards,
                                         rf_specs, has_active_mask,
                                         /*compile_on_miss=*/true);
  if (!res) return std::nullopt;
  return JitEncodedStage(std::move(res->first), res->second, read_specs.size(),
                         program.num_frame_slots, is_filter, rf_specs,
                         has_active_mask);
}

#else
optional<JitEncodedCodecStage> JitEncodedCodecStage::Acquire(Kernel) noexcept {
  return std::nullopt;
}
optional<JitEncodedStage> JitEncodedStage::Lookup(
    const LambScalar&, span<const StageProgram::EncodedReadSpec>, bool,
    const StageInputGuards*, span<const StageProgram::EncodedRfSpec>,
    bool) noexcept {
  return std::nullopt;
}
optional<JitEncodedStage> JitEncodedStage::Compile(
    const LambScalar&, span<const StageProgram::EncodedReadSpec>, bool,
    const StageInputGuards*, span<const StageProgram::EncodedRfSpec>,
    bool) noexcept {
  return std::nullopt;
}

#endif  // TINYLAMB_HAS_LLVM
size_t JitEncodedCodecStage::FilterDictCodes(
    uint8_t code_bytes, const void* codes, const uint64_t* null_bm,
    const uint32_t* sel, const uint8_t* bitset, uint32_t dict_size,
    size_t count, uint32_t* out_rows) const noexcept {
  if (count == 0) return 0;
#ifdef TINYLAMB_HAS_LLVM
  void* fn = FnFor(DictFilterKernel(code_bytes));
  if (fn != nullptr && ((code_bytes == 1U && dict_size <= 256U) ||
                        code_bytes == 2U || code_bytes == 4U)) {
    pin_->RecordExecution(count);
    const EncDictFilterDesc desc{code_bytes, codes,   null_bm,
                                 sel,        bitset,  U64(dict_size),
                                 U64(count), out_rows};
    return static_cast<size_t>(CallJit(reinterpret_cast<DescRetFn>(fn), &desc));
  }
#endif
  return FilterDictCodesTierC0(code_bytes, codes, null_bm, sel, bitset,
                               dict_size, count, out_rows);
}

size_t JitEncodedCodecStage::ProbeDictCodes(
    uint8_t code_bytes, const void* codes, const uint64_t* null_bm,
    const uint32_t* sel, const uint32_t* remap, uint32_t p_dict_size,
    const uint32_t* heads, uint32_t heads_size, size_t begin, size_t count,
    bool invert_anti, uint32_t* out_probe, uint32_t* out_head) const noexcept {
  if (count == 0) return 0;
#ifdef TINYLAMB_HAS_LLVM
  void* fn = FnFor(Kernel::kDictProbe);
  if (fn != nullptr &&
      (code_bytes == 1U || code_bytes == 2U || code_bytes == 4U)) {
    pin_->RecordExecution(count);
    const EncDictProbeDesc desc{code_bytes,
                                codes,
                                null_bm,
                                sel,
                                remap,
                                U64(p_dict_size),
                                heads,
                                U64(heads_size),
                                U64(begin),
                                U64(begin + count),
                                invert_anti ? uint64_t{1} : uint64_t{0},
                                out_probe,
                                out_head};
    return static_cast<size_t>(CallJit(reinterpret_cast<DescRetFn>(fn), &desc));
  }
#endif
  return ProbeDictCodesTierC0(code_bytes, codes, null_bm, sel, remap,
                              p_dict_size, heads, heads_size, begin, count,
                              invert_anti, out_probe, out_head);
}

void JitEncodedCodecStage::UnpackFastLanesForI64(
    const uint8_t* packed, uint8_t bit_width, uint32_t first_row,
    uint64_t base_u, uint64_t stride, size_t count,
    int64_t* out_vals) const noexcept {
  if (count == 0) return;
#ifdef TINYLAMB_HAS_LLVM
  void* fn = FnFor(Kernel::kForBpUnpackFl);
  if (fn != nullptr && bit_width <= 64U &&
      first_row + count <= fastlanes::kTileSize) {
    pin_->RecordExecution(count);
    const EncFlUnpackDesc desc{packed, bit_width,  first_row, base_u,
                               stride, U64(count), out_vals};
    CallJit(reinterpret_cast<DescVoidFn>(fn), &desc);
    return;
  }
#endif
  for (size_t i = 0; i < count; ++i) {
    const uint64_t delta =
        bit_width == 0U
            ? uint64_t{0}
            : fastlanes::UnpackOneFromTile1024(
                  packed, bit_width, first_row + static_cast<uint32_t>(i));
    out_vals[i] = static_cast<int64_t>(base_u + delta * stride);
  }
}

void JitEncodedCodecStage::GatherRowRefFixed8(
    uint8_t ref_bytes, const void* refs, const uint64_t* ref_null_bm,
    const uint32_t* active_rows, const uint64_t* target_data,
    const uint64_t* target_null_bm, uint64_t target_rows, size_t count,
    uint64_t* out_vals, uint64_t* out_nulls) const noexcept {
  if (count == 0) return;
  if (out_nulls != nullptr) {
    std::fill_n(out_nulls, (count + 63U) / 64U, uint64_t{0});
  }
#ifdef TINYLAMB_HAS_LLVM
  void* fn = FnFor(Kernel::kRowRefGather);
  if (fn != nullptr && (ref_bytes == 4U || ref_bytes == 8U)) {
    pin_->RecordExecution(count);
    const EncRowRefGatherDesc desc{
        ref_bytes,      refs,        ref_null_bm, active_rows, target_data,
        target_null_bm, target_rows, U64(count),  out_vals,    out_nulls};
    CallJit(reinterpret_cast<DescVoidFn>(fn), &desc);
    return;
  }
#endif
  GatherRowRefFixed8TierC0(ref_bytes, refs, ref_null_bm, active_rows,
                           target_data, target_null_bm, target_rows, count,
                           out_vals, out_nulls);
}

bool JitEncodedStage::Run(span<const EncodedColRuntime> cols,
                          const int64_t* literals, const uint32_t* sel,
                          size_t count, uint32_t* out_rows, uint64_t* out_vals,
                          uint64_t* out_nulls, size_t* out_count,
                          const uint64_t* active_mask,
                          span<const EncodedRfRuntime> rfs) const noexcept {
  if (out_count == nullptr || cols.size() != num_cols_ ||
      rfs.size() != rf_count_) {
    return false;
  }
  for (const EncodedRfRuntime& rf : rfs) {
    if (rf.rejected_out != nullptr) *rf.rejected_out = 0;
  }
  if (count == 0) {
    *out_count = 0;
    return true;
  }
  if (has_active_mask_ && active_mask == nullptr) return false;
  for (size_t i = 0; i < rfs.size(); ++i) {
    using RK = StageProgram::EncodedRfKind;
    const EncodedRfRuntime& rf = rfs[i];
    if (rf_kinds_[i] == RK::kDenseBits) {
      if (!rf_has_bounds_[i] || rf.words == nullptr || rf.lo > rf.hi ||
          ((static_cast<uint64_t>(rf.hi) - static_cast<uint64_t>(rf.lo)) >>
           6U) >= rf.word_mask) {
        return false;
      }
    } else if (rf_kinds_[i] == RK::kBloomWord) {
      if (rf.words == nullptr || rf.word_mask > UINT32_MAX ||
          ((rf.word_mask + 1ULL) & rf.word_mask) != 0ULL) {
        return false;
      }
    }
  }
  if (!is_filter_ && (out_vals == nullptr || out_nulls == nullptr)) {
    return false;
  }
  if (is_filter_ && count > 0 && out_rows == nullptr) {
    return false;
  }
  if (!is_filter_) {
    std::fill_n(out_nulls, (count + 63U) / 64U, uint64_t{0});
  }
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr) {
    if (num_literals_ > 0U && literals == nullptr) return false;
    pin_->RecordExecution(count);
    const EncStageRunDesc desc{cols.data(), literals, sel,      U64(count),
                               out_rows,    out_vals, out_nulls};
    uint64_t rc = UINT64_MAX;
    if (has_active_mask_ || rf_count_ > 0U) {
      const EncStageRunExtDesc ext_desc{desc, active_mask, rfs.data()};
      rc = CallJit(fn_, &ext_desc);
    } else {
      rc = CallJit(fn_, &desc);
    }
    if (rc == UINT64_MAX) return false;
    *out_count = static_cast<size_t>(rc);
    return true;
  }
#endif
  (void)literals;
  (void)sel;
  (void)out_rows;
  (void)out_vals;
  (void)active_mask;
  return false;
}

optional<uint64_t> JitInt64Kernels::FilterDictCodesU8(
    const uint8_t* codes, const uint64_t* null_bm, const uint8_t* bitset32,
    uint64_t count, uint32_t* out_rows) noexcept {
  if (count == 0) {
    return uint64_t{0};
  }
  if (codes == nullptr || bitset32 == nullptr || out_rows == nullptr ||
      count > uint64_t{UINT32_MAX}) {
    return std::nullopt;
  }
  // Shares the lazily compiled codec `kDictFilterU8` kernel; the 256-entry
  // domain makes its out-of-dictionary check statically dead.
  const auto codec = JitEncodedCodecStage::Acquire(
      JitEncodedCodecStage::Kernel::kDictFilterU8);
  if (!codec) {
    return std::nullopt;
  }
  const size_t n = codec->FilterDictCodes(1, codes, null_bm, nullptr, bitset32,
                                          256, count, out_rows);
  if (n == SIZE_MAX) {
    return std::nullopt;
  }
  return uint64_t{n};
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
